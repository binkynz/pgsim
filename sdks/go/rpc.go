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
	// MaxEffectLabelBytes caps validated external effect labels in UTF-8 bytes.
	MaxEffectLabelBytes = MaxCheckpointLabelBytes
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

type externalStepRequest struct {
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

type advanceClockRequest struct {
	Op      string    `json:"op"`
	Worker  *WorkerID `json:"worker,omitempty"`
	DeltaUs uint64    `json:"delta_us"`
}

// rpcResponse is a sealed union of validated Control RPC response variants.
type rpcResponse interface {
	isRPCResponse()
	statusName() string
}

type okRPCResponse struct{}

func (okRPCResponse) isRPCResponse()     {}
func (okRPCResponse) statusName() string { return "ok" }

type helloRPCResponse struct {
	protocolVersion uint32
	pgsimVersion    string
	capabilities    []string
}

func (helloRPCResponse) isRPCResponse()     {}
func (helloRPCResponse) statusName() string { return "hello" }

type choiceRPCResponse struct {
	value int
}

func (choiceRPCResponse) isRPCResponse()     {}
func (choiceRPCResponse) statusName() string { return "choice" }

type statusRPCResponse struct {
	workers map[WorkerID]WorkerState
	step    uint64
}

func (statusRPCResponse) isRPCResponse()     {}
func (statusRPCResponse) statusName() string { return "status" }

type clockRPCResponse struct {
	nowUs int64
}

func (clockRPCResponse) isRPCResponse()     {}
func (clockRPCResponse) statusName() string { return "clock" }

type externalStepRPCResponse struct {
	fault ExternalFault
}

func (externalStepRPCResponse) isRPCResponse()     {}
func (externalStepRPCResponse) statusName() string { return "external_step" }

type errorRPCResponse struct {
	message string
}

func (errorRPCResponse) isRPCResponse()     {}
func (errorRPCResponse) statusName() string { return "error" }

type unknownRPCResponse struct {
	status string
}

func (unknownRPCResponse) isRPCResponse()       {}
func (r unknownRPCResponse) statusName() string { return r.status }

func validateAllowedMapKeys(fields map[string]json.RawMessage, allowed map[string]struct{}, kind string) error {
	for k := range fields {
		if _, ok := allowed[k]; !ok {
			return fmt.Errorf("unexpected field %q in %s", k, kind)
		}
	}
	return nil
}

func validateAllowedJSONKeys(raw []byte, allowed map[string]struct{}, kind string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("invalid %s JSON object: %v", kind, err)
	}
	return validateAllowedMapKeys(fields, allowed, kind)
}

func decodeStrictObjectMap(trimmed []byte, kind string) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var fields map[string]json.RawMessage
	if err := dec.Decode(&fields); err != nil {
		return nil, fmt.Errorf("invalid %s JSON object: %v", kind, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("unexpected trailing JSON data")
	}
	if fields == nil {
		return nil, fmt.Errorf("invalid %s JSON object: expected object", kind)
	}
	return fields, nil
}

func stripSingleLineEnding(line []byte) []byte {
	if bytes.HasSuffix(line, []byte("\r\n")) {
		return line[:len(line)-2]
	}
	if len(line) > 0 && line[len(line)-1] == '\n' {
		return line[:len(line)-1]
	}
	return line
}

func parseRPCResponse(op string, trimmed []byte) (rpcResponse, bool, error) {
	fields, err := decodeStrictObjectMap(trimmed, "control RPC response")
	if err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode control RPC response: %v", err), err)
	}

	rawStatus, ok := fields["status"]
	if !ok || isJSONNull(rawStatus) {
		return nil, true, newRPCError(op, "", "missing or null status in control RPC response", nil)
	}
	var status string
	if err := json.Unmarshal(rawStatus, &status); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode control RPC response status: %v", err), err)
	}
	if status == "" {
		return nil, true, newRPCError(op, "", "empty status in control RPC response", nil)
	}

	switch status {
	case "ok":
		if err := validateAllowedMapKeys(fields, okResponseKeys, "ok response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		return okRPCResponse{}, false, nil

	case "hello":
		if err := validateAllowedMapKeys(fields, helloResponseKeys, "hello response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		return parseHelloRPCResponse(op, status, fields)

	case "choice":
		if err := validateAllowedMapKeys(fields, choiceResponseKeys, "choice response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		return parseChoiceRPCResponse(op, status, fields)

	case "status":
		if err := validateAllowedMapKeys(fields, statusResponseKeys, "status response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		return parseStatusRPCResponse(op, status, fields)

	case "clock":
		if err := validateAllowedMapKeys(fields, clockResponseKeys, "clock response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		return parseClockRPCResponse(op, status, fields)

	case "external_step":
		if err := validateAllowedMapKeys(fields, externalStepResponseKeys, "external_step response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		return parseExternalStepRPCResponse(op, status, fields)

	case "error":
		if err := validateAllowedMapKeys(fields, errorResponseKeys, "error response"); err != nil {
			return nil, true, newRPCError(op, "", err.Error(), err)
		}
		rawMsg, ok := fields["message"]
		if !ok || isJSONNull(rawMsg) {
			return nil, true, newRPCError(op, "", "missing message in error response", nil)
		}
		var msg string
		if err := json.Unmarshal(rawMsg, &msg); err != nil {
			return nil, true, newRPCError(op, "", fmt.Sprintf("decode error response message: %v", err), err)
		}
		return errorRPCResponse{message: msg}, false, newRPCError(op, "error", msg, nil)

	default:
		// Preserve non-empty unknown status envelopes for forward compatibility.
		return unknownRPCResponse{status: status}, false, nil
	}
}

func parseHelloRPCResponse(op, status string, fields map[string]json.RawMessage) (rpcResponse, bool, error) {
	rawVer, ok := fields["protocol_version"]
	if !ok || isJSONNull(rawVer) {
		return nil, true, newRPCError(op, status, "missing protocol_version in hello response", nil)
	}
	var protoVer uint32
	if err := json.Unmarshal(rawVer, &protoVer); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode hello response protocol_version: %v", err), err)
	}
	if protoVer != ProtocolVersion {
		verErr := &ProtocolVersionError{
			ServerVersion:   protoVer,
			ExpectedVersion: ProtocolVersion,
			Source:          "rpc",
		}
		return nil, true, newRPCError(op, "protocol_mismatch", verErr.Error(), verErr)
	}

	rawPgsimVer, ok := fields["pgsim_version"]
	if !ok || isJSONNull(rawPgsimVer) {
		return nil, true, newRPCError(op, status, "missing pgsim_version in hello response", nil)
	}
	var pgsimVer string
	if err := json.Unmarshal(rawPgsimVer, &pgsimVer); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode hello response pgsim_version: %v", err), err)
	}

	rawCaps, ok := fields["capabilities"]
	if !ok || isJSONNull(rawCaps) {
		return nil, true, newRPCError(op, status, "missing capabilities in hello response", nil)
	}
	var rawCapPtrs []*string
	if err := json.Unmarshal(rawCaps, &rawCapPtrs); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode hello response capabilities: %v", err), err)
	}
	caps := make([]string, len(rawCapPtrs))
	for i, capPtr := range rawCapPtrs {
		if capPtr == nil {
			return nil, true, newRPCError(op, status, fmt.Sprintf("null capability at index %d in hello response", i), nil)
		}
		caps[i] = *capPtr
	}

	return helloRPCResponse{
		protocolVersion: protoVer,
		pgsimVersion:    pgsimVer,
		capabilities:    caps,
	}, false, nil
}

func parseChoiceRPCResponse(op, status string, fields map[string]json.RawMessage) (rpcResponse, bool, error) {
	rawVal, ok := fields["value"]
	if !ok || isJSONNull(rawVal) {
		return nil, true, newRPCError(op, status, "missing value in choice response", nil)
	}
	var val int
	if err := json.Unmarshal(rawVal, &val); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode choice response value: %v", err), err)
	}
	return choiceRPCResponse{value: val}, false, nil
}

func parseStatusRPCResponse(op, status string, fields map[string]json.RawMessage) (rpcResponse, bool, error) {
	rawWorkers, ok := fields["workers"]
	if !ok || isJSONNull(rawWorkers) {
		return nil, true, newRPCError(op, status, "missing workers map in status response", nil)
	}
	var workerMap map[string]string
	if err := json.Unmarshal(rawWorkers, &workerMap); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode status response workers: %v", err), err)
	}

	rawStep, ok := fields["step"]
	if !ok || isJSONNull(rawStep) {
		return nil, true, newRPCError(op, status, "missing step counter in status response", nil)
	}
	var step uint64
	if err := json.Unmarshal(rawStep, &step); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode status response step: %v", err), err)
	}

	workers := make(map[WorkerID]WorkerState, len(workerMap))
	for k, rawState := range workerMap {
		if !isCanonicalDecimalKey(k) {
			return nil, true, newRPCError(op, status, fmt.Sprintf("invalid worker id key %q: must be canonical decimal", k), nil)
		}
		id, err := ParseWorkerID(k)
		if err != nil {
			return nil, true, newRPCError(op, status, fmt.Sprintf("invalid worker id key %q: %v", k, err), err)
		}
		state, err := ParseWorkerState(rawState)
		if err != nil {
			return nil, true, newRPCError(op, status, fmt.Sprintf("worker %d: %v", id, err), err)
		}
		workers[id] = state
	}

	return statusRPCResponse{
		workers: workers,
		step:    step,
	}, false, nil
}

func parseClockRPCResponse(op, status string, fields map[string]json.RawMessage) (rpcResponse, bool, error) {
	rawNow, ok := fields["now_us"]
	if !ok || isJSONNull(rawNow) {
		return nil, true, newRPCError(op, status, "missing now_us in clock response", nil)
	}
	var nowUs int64
	if err := json.Unmarshal(rawNow, &nowUs); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode clock response now_us: %v", err), err)
	}
	if nowUs < MinSimTimestampMicros || nowUs > MaxSimTimestampMicros {
		return nil, true, newRPCError(
			op,
			status,
			fmt.Sprintf("clock response now_us %d out of range [%d, %d]", nowUs, MinSimTimestampMicros, MaxSimTimestampMicros),
			nil,
		)
	}
	return clockRPCResponse{nowUs: nowUs}, false, nil
}

func parseExternalStepRPCResponse(op, status string, fields map[string]json.RawMessage) (rpcResponse, bool, error) {
	rawFault, ok := fields["fault"]
	if !ok || isJSONNull(rawFault) {
		return externalStepRPCResponse{}, false, nil
	}
	var raw string
	if err := json.Unmarshal(rawFault, &raw); err != nil {
		return nil, true, newRPCError(op, "", fmt.Sprintf("decode external_step response fault: %v", err), err)
	}
	fault, err := ParseExternalFault(raw)
	if err != nil {
		return nil, true, newRPCError(op, status, fmt.Sprintf("invalid fault in external_step response: %v", err), err)
	}
	return externalStepRPCResponse{fault: fault}, false, nil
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
	statusResponseKeys       = map[string]struct{}{"status": {}, "workers": {}, "step": {}}
	clockResponseKeys        = map[string]struct{}{"status": {}, "now_us": {}}
	externalStepResponseKeys = map[string]struct{}{"status": {}, "fault": {}}
	errorResponseKeys        = map[string]struct{}{"status": {}, "message": {}}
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
		newLen := len(line) + len(fragment)
		if err == nil {
			line = append(line, fragment...)
			body := stripSingleLineEnding(line)
			if len(body) > maxLineBytes {
				return nil, newRPCError(
					op,
					"",
					fmt.Sprintf("control RPC response line exceeded %d bytes", maxLineBytes),
					nil,
				)
			}
			return body, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			limit := maxLineBytes
			if len(fragment) > 0 && fragment[len(fragment)-1] == '\r' {
				limit = maxLineBytes + 1
			}
			if newLen > limit {
				return nil, newRPCError(
					op,
					"",
					fmt.Sprintf("control RPC response line exceeded %d bytes", maxLineBytes),
					nil,
				)
			}
			line = append(line, fragment...)
			continue
		}
		if errors.Is(err, io.EOF) {
			if newLen == 0 {
				return nil, newRPCError(op, "", "unexpected EOF reading control RPC response", io.EOF)
			}
			if newLen > maxLineBytes {
				return nil, newRPCError(
					op,
					"",
					fmt.Sprintf("control RPC response line exceeded %d bytes", maxLineBytes),
					nil,
				)
			}
			line = append(line, fragment...)
			return line, nil
		}
		return nil, newRPCError(op, "", fmt.Sprintf("read control RPC response: %v", err), err)
	}
}

func (c *ControlRPCClient) send(ctx context.Context, op string, req any) (rpcResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, newRPCError(op, "", err.Error(), err)
	}

	select {
	case <-ctx.Done():
		return nil, newRPCError(op, "", ctx.Err().Error(), ctx.Err())
	case <-c.closeCh:
		return nil, newRPCError(op, "", ErrClientClosed.Error(), ErrClientClosed)
	case <-c.gate:
	}
	defer func() { c.gate <- struct{}{} }()

	if err := ctx.Err(); err != nil {
		return nil, newRPCError(op, "", err.Error(), err)
	}

	c.stateMu.Lock()
	conn := c.conn
	timeout := c.timeout
	maxLineBytes := c.maxLineBytes
	c.stateMu.Unlock()

	if conn == nil {
		return nil, newRPCError(op, "", ErrClientClosed.Error(), ErrClientClosed)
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
		return nil, newRPCError(op, "", fmt.Sprintf("encode control RPC request: %v", err), err)
	}
	encoded = append(encoded, '\n')

	if _, err := conn.Write(encoded); err != nil {
		_ = c.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, newRPCError(op, "", fmt.Sprintf("write control RPC request canceled: %v", ctxErr), ctxErr)
		}
		return nil, newRPCError(op, "", fmt.Sprintf("write control RPC request: %v", err), err)
	}

	raw, err := c.readBoundedLine(op, maxLineBytes)
	if err != nil {
		_ = c.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, newRPCError(op, "", fmt.Sprintf("read control RPC response canceled: %v", ctxErr), ctxErr)
		}
		return nil, err
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		_ = c.Close()
		return nil, newRPCError(op, "", "control RPC response must be a JSON object", nil)
	}

	resp, poison, err := parseRPCResponse(op, trimmed)
	if poison {
		_ = c.Close()
	}
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func (c *ControlRPCClient) expectOk(ctx context.Context, op string, req any) error {
	resp, err := c.send(ctx, op, req)
	if err != nil {
		return err
	}
	if _, ok := resp.(okRPCResponse); !ok {
		return newRPCError(
			op,
			resp.statusName(),
			fmt.Sprintf("expected 'ok' response for %q, got %q", op, resp.statusName()),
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
	hello, ok := resp.(helloRPCResponse)
	if !ok {
		return HelloResponse{}, newRPCError(
			"hello",
			resp.statusName(),
			fmt.Sprintf("expected 'hello' response, got %q", resp.statusName()),
			nil,
		)
	}
	return HelloResponse{
		ProtocolVersion: hello.protocolVersion,
		PgsimVersion:    hello.pgsimVersion,
		Capabilities:    hello.capabilities,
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

// ExternalStep validates label and notifies the broker of a cross-service external side-effect
// step for (worker, label). Returns an empty ExternalFault ("") when no fault is injected.
func (c *ControlRPCClient) ExternalStep(ctx context.Context, worker WorkerID, label string) (ExternalFault, error) {
	if err := ValidateEffectLabel(label); err != nil {
		return "", newRPCError("external_step", "", err.Error(), err)
	}
	resp, err := c.send(ctx, "external_step", externalStepRequest{
		Op:     "external_step",
		Worker: worker,
		Label:  label,
	})
	if err != nil {
		return "", err
	}
	ext, ok := resp.(externalStepRPCResponse)
	if !ok {
		return "", newRPCError(
			"external_step",
			resp.statusName(),
			fmt.Sprintf("expected 'external_step' response, got %q", resp.statusName()),
			nil,
		)
	}
	return ext.fault, nil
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
	choice, ok := resp.(choiceRPCResponse)
	if !ok {
		return 0, newRPCError(
			"choose",
			resp.statusName(),
			fmt.Sprintf("expected 'choice' response, got %q", resp.statusName()),
			nil,
		)
	}
	if choice.value < 0 || choice.value >= domain.Len() {
		return 0, newRPCError(
			"choose",
			resp.statusName(),
			fmt.Sprintf("choice value %d out of bounds for domainLen=%d", choice.value, domain.Len()),
			nil,
		)
	}
	return choice.value, nil
}

// Status queries current worker states and the completed-step counter.
func (c *ControlRPCClient) Status(ctx context.Context) (StatusResponse, error) {
	resp, err := c.send(ctx, "status", opOnlyRequest{Op: "status"})
	if err != nil {
		return StatusResponse{}, err
	}
	st, ok := resp.(statusRPCResponse)
	if !ok {
		return StatusResponse{}, newRPCError(
			"status",
			resp.statusName(),
			fmt.Sprintf("expected 'status' response, got %q", resp.statusName()),
			nil,
		)
	}
	return StatusResponse{
		Workers: st.workers,
		Step:    st.step,
	}, nil
}

// ClockNow queries the current virtual clock timestamp in microseconds since the Unix epoch.
func (c *ControlRPCClient) ClockNow(ctx context.Context) (int64, error) {
	resp, err := c.send(ctx, "clock_now", opOnlyRequest{Op: "clock_now"})
	if err != nil {
		return 0, err
	}
	clk, ok := resp.(clockRPCResponse)
	if !ok {
		return 0, newRPCError(
			"clock_now",
			resp.statusName(),
			fmt.Sprintf("expected 'clock' response, got %q", resp.statusName()),
			nil,
		)
	}
	return clk.nowUs, nil
}

// AdvanceClock advances the virtual clock by deltaUs microseconds and returns the updated
// timestamp in microseconds since the Unix epoch.
func (c *ControlRPCClient) AdvanceClock(ctx context.Context, deltaUs uint64) (int64, error) {
	return c.advanceClock(ctx, nil, deltaUs)
}

func (c *ControlRPCClient) advanceClock(ctx context.Context, worker *WorkerID, deltaUs uint64) (int64, error) {
	resp, err := c.send(ctx, "advance_clock", advanceClockRequest{
		Op:      "advance_clock",
		Worker:  worker,
		DeltaUs: deltaUs,
	})
	if err != nil {
		return 0, err
	}
	clk, ok := resp.(clockRPCResponse)
	if !ok {
		return 0, newRPCError(
			"advance_clock",
			resp.statusName(),
			fmt.Sprintf("expected 'clock' response, got %q", resp.statusName()),
			nil,
		)
	}
	return clk.nowUs, nil
}

// Shutdown requests graceful proxy and Control RPC server shutdown.
func (c *ControlRPCClient) Shutdown(ctx context.Context) error {
	return c.expectOk(ctx, "shutdown", opOnlyRequest{Op: "shutdown"})
}
