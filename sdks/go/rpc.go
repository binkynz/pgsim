package pgsim

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// ProtocolVersion is the Control RPC protocol version negotiated by Hello.
	ProtocolVersion uint32 = 1
	// SDKVersion is the version string advertised by the Go SDK.
	SDKVersion = "0.1.0-dev"
	// MaxCheckpointLabelBytes caps validated checkpoint labels in UTF-8 bytes.
	MaxCheckpointLabelBytes = 128
	// DefaultRPCTimeout is the default dial and per-RPC deadline.
	DefaultRPCTimeout = 30 * time.Second
	// DefaultMaxLineBytes caps NDJSON response lines to bound memory usage.
	DefaultMaxLineBytes = 16 * 1024 * 1024
)

type rpcConfig struct {
	timeout      time.Duration
	maxLineBytes int
}

// RPCOption configures DialControlRPC, DialHarness, and FromEnv.
type RPCOption func(*rpcConfig) error

// WithRPCTimeout overrides DefaultRPCTimeout. Zero disables per-request deadlines.
// Negative durations return an error.
func WithRPCTimeout(d time.Duration) RPCOption {
	return func(c *rpcConfig) error {
		if d < 0 {
			return fmt.Errorf("RPC timeout must be >= 0, got %v", d)
		}
		c.timeout = d
		return nil
	}
}

// WithRPCMaxLineBytes overrides DefaultMaxLineBytes. Must be >= 1.
func WithRPCMaxLineBytes(n int) RPCOption {
	return func(c *rpcConfig) error {
		if n < 1 {
			return fmt.Errorf("RPC maxLineBytes must be >= 1, got %d", n)
		}
		c.maxLineBytes = n
		return nil
	}
}

// HelloResponse is returned by ControlRPCClient.Hello.
type HelloResponse struct {
	ProtocolVersion uint32
	PgsimVersion    string
	Capabilities    []string
}

// StatusResponse is the snapshot returned by ControlRPCClient.Status.
type StatusResponse struct {
	Workers map[WorkerID]WorkerState
	Step    uint64
}

type helloRequest struct {
	Op              string  `json:"op"`
	ProtocolVersion uint32  `json:"protocol_version"`
	SDK             *string `json:"sdk"`
	SDKVersion      *string `json:"sdk_version"`
}

type workerRequest struct {
	Op     string   `json:"op"`
	Worker WorkerID `json:"worker"`
}

type checkpointRequest struct {
	Op     string   `json:"op"`
	Worker WorkerID `json:"worker"`
	Label  string   `json:"label"`
}

type chooseRequest struct {
	Op        string   `json:"op"`
	Worker    WorkerID `json:"worker"`
	DomainLen int      `json:"domain_len"`
}

type opOnlyRequest struct {
	Op string `json:"op"`
}

type rpcResponse struct {
	Status          string            `json:"status"`
	ProtocolVersion *uint32           `json:"protocol_version,omitempty"`
	PgsimVersion    *string           `json:"pgsim_version,omitempty"`
	Capabilities    []*string         `json:"capabilities,omitempty"`
	Value           *int              `json:"value,omitempty"`
	Workers         map[string]string `json:"workers,omitempty"`
	Step            *uint64           `json:"step,omitempty"`
	Message         *string           `json:"message,omitempty"`
}

func validateAllowedJSONKeys(raw []byte, allowed map[string]struct{}, kind string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("invalid %s JSON object: %v", kind, err)
	}
	for k := range fields {
		if _, ok := allowed[k]; !ok {
			return fmt.Errorf("unexpected field %q in %s", k, kind)
		}
	}
	return nil
}

func isCanonicalDecimalKey(k string) bool {
	if k == "0" {
		return true
	}
	if k == "" || k[0] == '0' {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < '0' || k[i] > '9' {
			return false
		}
	}
	return true
}

var (
	okResponseKeys     = map[string]struct{}{"status": {}}
	helloResponseKeys  = map[string]struct{}{"status": {}, "protocol_version": {}, "pgsim_version": {}, "capabilities": {}}
	choiceResponseKeys = map[string]struct{}{"status": {}, "value": {}}
	statusResponseKeys = map[string]struct{}{"status": {}, "workers": {}, "step": {}}
	errorResponseKeys  = map[string]struct{}{"status": {}, "message": {}}
)

func decodeStrictObject(trimmed []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return fmt.Errorf("unexpected trailing JSON data")
	}
	return nil
}

// ControlRPCClient speaks NDJSON over TCP to the pgsim Control RPC server.
// gate serializes wire request/response pairs without holding stateMu across I/O,
// allowing Close and context cancellation to interrupt both active calls and waiters.
type ControlRPCClient struct {
	gate         chan struct{}
	stateMu      sync.Mutex
	closeCh      chan struct{}
	closed       bool
	conn         net.Conn
	reader       *bufio.Reader
	timeout      time.Duration
	maxLineBytes int
}

// DialControlRPC connects to a running Control RPC server at addr.
//
// If ctx carries a deadline, that deadline governs dialing; otherwise the configured
// timeout (DefaultRPCTimeout by default) applies when non-zero.
func DialControlRPC(ctx context.Context, addr HostPort, opts ...RPCOption) (*ControlRPCClient, error) {
	if addr.IsZero() {
		return nil, fmt.Errorf("%w: empty Control RPC address", ErrInvalidHostPort)
	}

	cfg := rpcConfig{
		timeout:      DefaultRPCTimeout,
		maxLineBytes: DefaultMaxLineBytes,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, newRPCError("dial", "", err.Error(), err)
		}
	}

	var dialer net.Dialer
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && cfg.timeout > 0 {
		dialer.Timeout = cfg.timeout
	}

	target := addr.String()
	conn, err := dialer.DialContext(ctx, "tcp", target)
	if err != nil {
		return nil, newRPCError("dial", "", fmt.Sprintf("connect control RPC %q: %v", target, err), err)
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}

	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	return &ControlRPCClient{
		gate:         gate,
		closeCh:      make(chan struct{}),
		conn:         conn,
		reader:       bufio.NewReaderSize(conn, 64*1024),
		timeout:      cfg.timeout,
		maxLineBytes: cfg.maxLineBytes,
	}, nil
}

// SetTimeout updates the per-request read/write deadline. Zero disables deadlines.
// Negative durations return an error.
func (c *ControlRPCClient) SetTimeout(d time.Duration) error {
	if d < 0 {
		return fmt.Errorf("RPC timeout must be >= 0, got %v", d)
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	c.timeout = d
	return nil
}

// SetMaxLineBytes updates the maximum allowed NDJSON response line length. Must be >= 1.
func (c *ControlRPCClient) SetMaxLineBytes(n int) error {
	if n < 1 {
		return fmt.Errorf("maxLineBytes must be >= 1, got %d", n)
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	c.maxLineBytes = n
	return nil
}

// Close closes the underlying TCP connection. Safe to call multiple times.
func (c *ControlRPCClient) Close() error {
	c.stateMu.Lock()
	if !c.closed {
		c.closed = true
		close(c.closeCh)
	}
	conn := c.conn
	c.conn = nil
	c.stateMu.Unlock()

	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (c *ControlRPCClient) readBoundedLine(op string, maxLineBytes int) ([]byte, error) {
	var line []byte
	for {
		fragment, err := c.reader.ReadSlice('\n')
		if len(line)+len(fragment) > maxLineBytes {
			return nil, newRPCError(
				op,
				"",
				fmt.Sprintf("control RPC response line exceeded %d bytes", maxLineBytes),
				nil,
			)
		}
		line = append(line, fragment...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(line) == 0 {
				return nil, newRPCError(op, "", "unexpected EOF reading control RPC response", io.EOF)
			}
			return line, nil
		}
		return nil, newRPCError(op, "", fmt.Sprintf("read control RPC response: %v", err), err)
	}
}

func (c *ControlRPCClient) send(ctx context.Context, op string, req any) (rpcResponse, error) {
	if err := ctx.Err(); err != nil {
		return rpcResponse{}, newRPCError(op, "", err.Error(), err)
	}

	select {
	case <-ctx.Done():
		return rpcResponse{}, newRPCError(op, "", ctx.Err().Error(), ctx.Err())
	case <-c.closeCh:
		return rpcResponse{}, newRPCError(op, "", ErrClientClosed.Error(), ErrClientClosed)
	case <-c.gate:
	}
	defer func() { c.gate <- struct{}{} }()

	if err := ctx.Err(); err != nil {
		return rpcResponse{}, newRPCError(op, "", err.Error(), err)
	}

	c.stateMu.Lock()
	conn := c.conn
	timeout := c.timeout
	maxLineBytes := c.maxLineBytes
	c.stateMu.Unlock()

	if conn == nil {
		return rpcResponse{}, newRPCError(op, "", ErrClientClosed.Error(), ErrClientClosed)
	}

	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	if ctxDeadline, ok := ctx.Deadline(); ok {
		if deadline.IsZero() || ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
	}
	_ = conn.SetDeadline(deadline)

	var canceled atomic.Bool
	stop := context.AfterFunc(ctx, func() {
		canceled.Store(true)
		_ = conn.SetDeadline(time.Now())
		_ = c.Close()
	})
	defer func() {
		if !stop() || canceled.Load() {
			_ = c.Close()
		}
	}()

	encoded, err := json.Marshal(req)
	if err != nil {
		return rpcResponse{}, newRPCError(op, "", fmt.Sprintf("encode control RPC request: %v", err), err)
	}
	encoded = append(encoded, '\n')

	if _, err := conn.Write(encoded); err != nil {
		_ = c.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return rpcResponse{}, newRPCError(op, "", fmt.Sprintf("write control RPC request canceled: %v", ctxErr), ctxErr)
		}
		return rpcResponse{}, newRPCError(op, "", fmt.Sprintf("write control RPC request: %v", err), err)
	}

	raw, err := c.readBoundedLine(op, maxLineBytes)
	if err != nil {
		_ = c.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return rpcResponse{}, newRPCError(op, "", fmt.Sprintf("read control RPC response canceled: %v", ctxErr), ctxErr)
		}
		return rpcResponse{}, err
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		_ = c.Close()
		return rpcResponse{}, newRPCError(op, "", "control RPC response must be a JSON object", nil)
	}

	var resp rpcResponse
	if err := decodeStrictObject(trimmed, &resp); err != nil {
		_ = c.Close()
		return rpcResponse{}, newRPCError(op, "", fmt.Sprintf("decode control RPC response: %v", err), err)
	}

	var allowed map[string]struct{}
	switch resp.Status {
	case "ok":
		allowed = okResponseKeys
	case "hello":
		allowed = helloResponseKeys
	case "choice":
		allowed = choiceResponseKeys
	case "status":
		allowed = statusResponseKeys
	case "error":
		allowed = errorResponseKeys
	}
	if allowed != nil {
		if err := validateAllowedJSONKeys(trimmed, allowed, resp.Status+" response"); err != nil {
			_ = c.Close()
			return rpcResponse{}, newRPCError(op, "", err.Error(), err)
		}
	}

	if resp.Status == "error" {
		if resp.Message == nil {
			_ = c.Close()
			return rpcResponse{}, newRPCError(op, "", "missing message in error response", nil)
		}
		return rpcResponse{}, newRPCError(op, "error", *resp.Message, nil)
	}

	return resp, nil
}

func (c *ControlRPCClient) expectOk(ctx context.Context, op string, req any) error {
	resp, err := c.send(ctx, op, req)
	if err != nil {
		return err
	}
	if resp.Status != "ok" {
		return newRPCError(
			op,
			resp.Status,
			fmt.Sprintf("expected 'ok' response for %q, got %q", op, resp.Status),
			nil,
		)
	}
	return nil
}

// Hello negotiates protocol version and discovers proxy capabilities.
func (c *ControlRPCClient) Hello(ctx context.Context, sdk, sdkVersion string) (HelloResponse, error) {
	var sdkPtr, verPtr *string
	if sdk != "" {
		s := sdk
		sdkPtr = &s
	}
	if sdkVersion != "" {
		v := sdkVersion
		verPtr = &v
	}
	resp, err := c.send(ctx, "hello", helloRequest{
		Op:              "hello",
		ProtocolVersion: ProtocolVersion,
		SDK:             sdkPtr,
		SDKVersion:      verPtr,
	})
	if err != nil {
		return HelloResponse{}, err
	}
	if resp.Status != "hello" {
		return HelloResponse{}, newRPCError(
			"hello",
			resp.Status,
			fmt.Sprintf("expected 'hello' response, got %q", resp.Status),
			nil,
		)
	}
	if resp.ProtocolVersion == nil {
		return HelloResponse{}, newRPCError("hello", resp.Status, "missing protocol_version in hello response", nil)
	}
	if *resp.ProtocolVersion != ProtocolVersion {
		verErr := &ProtocolVersionError{
			ServerVersion:   *resp.ProtocolVersion,
			ExpectedVersion: ProtocolVersion,
			Source:          "rpc",
		}
		return HelloResponse{}, newRPCError("hello", "protocol_mismatch", verErr.Error(), verErr)
	}
	if resp.PgsimVersion == nil {
		return HelloResponse{}, newRPCError("hello", resp.Status, "missing pgsim_version in hello response", nil)
	}
	if resp.Capabilities == nil {
		return HelloResponse{}, newRPCError("hello", resp.Status, "missing capabilities in hello response", nil)
	}
	caps := make([]string, len(resp.Capabilities))
	for i, capPtr := range resp.Capabilities {
		if capPtr == nil {
			return HelloResponse{}, newRPCError("hello", resp.Status, fmt.Sprintf("null capability at index %d in hello response", i), nil)
		}
		caps[i] = *capPtr
	}
	return HelloResponse{
		ProtocolVersion: *resp.ProtocolVersion,
		PgsimVersion:    *resp.PgsimVersion,
		Capabilities:    caps,
	}, nil
}

// Register registers a logical worker with the broker.
func (c *ControlRPCClient) Register(ctx context.Context, workerID WorkerID) error {
	return c.expectOk(ctx, "register", workerRequest{Op: "register", Worker: workerID})
}

// Checkpoint records a validated non-secret developer checkpoint for workerID.
func (c *ControlRPCClient) Checkpoint(ctx context.Context, workerID WorkerID, label CheckpointLabel) error {
	if label.IsZero() {
		return newRPCError("checkpoint", "", ErrInvalidCheckpointLabel.Error(), ErrInvalidCheckpointLabel)
	}
	return c.expectOk(ctx, "checkpoint", checkpointRequest{Op: "checkpoint", Worker: workerID, Label: label.String()})
}

// Parked marks a worker temporarily parked outside the database.
func (c *ControlRPCClient) Parked(ctx context.Context, workerID WorkerID) error {
	return c.expectOk(ctx, "parked", workerRequest{Op: "parked", Worker: workerID})
}

// Unparked marks a previously parked worker runnable again.
func (c *ControlRPCClient) Unparked(ctx context.Context, workerID WorkerID) error {
	return c.expectOk(ctx, "unparked", workerRequest{Op: "unparked", Worker: workerID})
}

// Done marks a worker finished, releasing any locks it held.
func (c *ControlRPCClient) Done(ctx context.Context, workerID WorkerID) error {
	return c.expectOk(ctx, "done", workerRequest{Op: "done", Worker: workerID})
}

// Choose requests a deterministic choice in [0, domain.Len()) for workerID.
func (c *ControlRPCClient) Choose(ctx context.Context, workerID WorkerID, domain ChoiceDomain) (int, error) {
	if domain.Len() < 1 {
		return 0, newRPCError("choose", "", ErrInvalidChoiceDomain.Error(), ErrInvalidChoiceDomain)
	}
	resp, err := c.send(ctx, "choose", chooseRequest{Op: "choose", Worker: workerID, DomainLen: domain.Len()})
	if err != nil {
		return 0, err
	}
	if resp.Status != "choice" {
		return 0, newRPCError(
			"choose",
			resp.Status,
			fmt.Sprintf("expected 'choice' response, got %q", resp.Status),
			nil,
		)
	}
	if resp.Value == nil {
		return 0, newRPCError("choose", resp.Status, "missing value in choice response", nil)
	}
	val := *resp.Value
	if val < 0 || val >= domain.Len() {
		return 0, newRPCError(
			"choose",
			resp.Status,
			fmt.Sprintf("choice value %d out of bounds for domainLen=%d", val, domain.Len()),
			nil,
		)
	}
	return val, nil
}

// Status queries current worker states and the completed-step counter.
func (c *ControlRPCClient) Status(ctx context.Context) (StatusResponse, error) {
	resp, err := c.send(ctx, "status", opOnlyRequest{Op: "status"})
	if err != nil {
		return StatusResponse{}, err
	}
	if resp.Status != "status" {
		return StatusResponse{}, newRPCError(
			"status",
			resp.Status,
			fmt.Sprintf("expected 'status' response, got %q", resp.Status),
			nil,
		)
	}
	if resp.Workers == nil {
		return StatusResponse{}, newRPCError("status", resp.Status, "missing workers map in status response", nil)
	}
	if resp.Step == nil {
		return StatusResponse{}, newRPCError("status", resp.Status, "missing step counter in status response", nil)
	}

	workers := make(map[WorkerID]WorkerState, len(resp.Workers))
	for k, rawState := range resp.Workers {
		if !isCanonicalDecimalKey(k) {
			return StatusResponse{}, newRPCError("status", resp.Status, fmt.Sprintf("invalid worker id key %q: must be canonical decimal", k), nil)
		}
		id, err := ParseWorkerID(k)
		if err != nil {
			return StatusResponse{}, newRPCError("status", resp.Status, fmt.Sprintf("invalid worker id key %q: %v", k, err), err)
		}
		state, err := ParseWorkerState(rawState)
		if err != nil {
			return StatusResponse{}, newRPCError("status", resp.Status, fmt.Sprintf("worker %d: %v", id, err), err)
		}
		workers[id] = state
	}

	return StatusResponse{
		Workers: workers,
		Step:    *resp.Step,
	}, nil
}

// Shutdown requests graceful proxy and Control RPC server shutdown.
func (c *ControlRPCClient) Shutdown(ctx context.Context) error {
	return c.expectOk(ctx, "shutdown", opOnlyRequest{Op: "shutdown"})
}
