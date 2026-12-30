package pgsim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// CLISchemaVersion is the NDJSON server event envelope schema_version emitted by pgsim.
	CLISchemaVersion uint32 = 1
	// DefaultStartupTimeout bounds waiting for the proxy's ready NDJSON event.
	DefaultStartupTimeout = 15 * time.Second
	// DefaultShutdownTimeout bounds graceful exit after RPC Shutdown.
	DefaultShutdownTimeout = 5 * time.Second
	defaultTerminateGrace  = 2 * time.Second
	maxStderrTailBytes     = 8 * 1024
)

type sidecarConfig struct {
	binary          string
	binarySet       bool
	upstream        Endpoint
	listen          string
	rpcListen       string
	seed            *uint64
	maxPreemptions  *uint32
	yieldBudget     *int
	faults          []string
	faultPolicy     FaultPolicy
	resetSQL        string
	traceOut        string
	replayTrace     string
	divergence      DivergenceMode
	extraArgs       []string
	env             []string
	startupTimeout  time.Duration
	shutdownTimeout time.Duration
	maxLineBytes    int
}

// ProxyOption configures StartSidecar.
type ProxyOption interface {
	applyProxy(*sidecarConfig) error
}

// ReplayOption configures ReplaySidecar.
type ReplayOption interface {
	applyReplay(*sidecarConfig) error
}

// CommonOption configures either StartSidecar or ReplaySidecar.
type CommonOption interface {
	ProxyOption
	ReplayOption
}

type commonOptionFunc func(*sidecarConfig) error

func (f commonOptionFunc) applyProxy(c *sidecarConfig) error  { return f(c) }
func (f commonOptionFunc) applyReplay(c *sidecarConfig) error { return f(c) }

type proxyOptionFunc func(*sidecarConfig) error

func (f proxyOptionFunc) applyProxy(c *sidecarConfig) error { return f(c) }

type replayOptionFunc func(*sidecarConfig) error

func (f replayOptionFunc) applyReplay(c *sidecarConfig) error { return f(c) }

// WithBinary overrides the pgsim CLI executable path.
func WithBinary(bin string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		c.binary = bin
		c.binarySet = true
		return nil
	})
}

// WithListenAddr sets the PostgreSQL proxy listen address (allows port 0 for OS assignment).
func WithListenAddr(addr string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		if _, err := parseHostPortInternal(addr, 0, false, true, ErrInvalidHostPort, addr); err != nil {
			return err
		}
		c.listen = addr
		return nil
	})
}

// WithRPCListenAddr sets the Control RPC listen address (allows port 0 for OS assignment).
func WithRPCListenAddr(addr string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		if _, err := parseHostPortInternal(addr, 0, false, true, ErrInvalidHostPort, addr); err != nil {
			return err
		}
		c.rpcListen = addr
		return nil
	})
}

// WithResetSQL sets --reset-sql executed on the control connection before listeners start.
func WithResetSQL(sql string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		c.resetSQL = sql
		return nil
	})
}

// WithTraceOut sets --trace-out for persisting the redacted .trace v1 file.
func WithTraceOut(path string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		c.traceOut = path
		return nil
	})
}

// WithExtraArgs appends raw extra CLI arguments.
func WithExtraArgs(args ...string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		c.extraArgs = append(c.extraArgs, args...)
		return nil
	})
}

// WithEnv appends additional KEY=VALUE environment entries for the sidecar process.
func WithEnv(entries ...string) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		c.env = append(c.env, entries...)
		return nil
	})
}

// WithStartupTimeout overrides DefaultStartupTimeout. Must be > 0.
func WithStartupTimeout(d time.Duration) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		if d <= 0 {
			return fmt.Errorf("startup timeout must be > 0, got %v", d)
		}
		c.startupTimeout = d
		return nil
	})
}

// WithShutdownTimeout overrides DefaultShutdownTimeout. Must be > 0.
func WithShutdownTimeout(d time.Duration) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		if d <= 0 {
			return fmt.Errorf("shutdown timeout must be > 0, got %v", d)
		}
		c.shutdownTimeout = d
		return nil
	})
}

// WithMaxLineBytes overrides DefaultMaxLineBytes for sidecar stdout event lines. Must be >= 1.
func WithMaxLineBytes(n int) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		if n < 1 {
			return fmt.Errorf("maxLineBytes must be >= 1, got %d", n)
		}
		c.maxLineBytes = n
		return nil
	})
}

// WithSeed sets the deterministic PCT seed for proxy mode.
func WithSeed(seed uint64) ProxyOption {
	return proxyOptionFunc(func(c *sidecarConfig) error {
		v := seed
		c.seed = &v
		return nil
	})
}

// WithMaxPreemptions sets the maximum PCT preemption bound for proxy mode.
func WithMaxPreemptions(n uint32) ProxyOption {
	return proxyOptionFunc(func(c *sidecarConfig) error {
		v := n
		c.maxPreemptions = &v
		return nil
	})
}

// WithYieldBudget sets the consecutive-step yield budget for proxy mode. Must be >= 1.
func WithYieldBudget(n int) ProxyOption {
	return proxyOptionFunc(func(c *sidecarConfig) error {
		if n < 1 {
			return fmt.Errorf("yield budget must be >= 1, got %d", n)
		}
		v := n
		c.yieldBudget = &v
		return nil
	})
}

// WithFaults appends fault specifications in <worker:site:kind> format for proxy mode.
func WithFaults(faults ...string) ProxyOption {
	return proxyOptionFunc(func(c *sidecarConfig) error {
		c.faults = append(c.faults, faults...)
		return nil
	})
}

// WithFaultPolicy sets --fault-policy for proxy or replay mode.
func WithFaultPolicy(policy FaultPolicy) CommonOption {
	return commonOptionFunc(func(c *sidecarConfig) error {
		if !policy.Valid() {
			return fmt.Errorf("invalid fault policy %q: expected %q or %q", policy, FaultPolicyStrict, FaultPolicyPermissive)
		}
		c.faultPolicy = policy
		return nil
	})
}

// WithDivergence sets --divergence for replay mode.
func WithDivergence(mode DivergenceMode) ReplayOption {
	return replayOptionFunc(func(c *sidecarConfig) error {
		if !mode.Valid() {
			return fmt.Errorf("invalid divergence mode %q: expected %q or %q", mode, DivergenceStrict, DivergenceFallback)
		}
		c.divergence = mode
		return nil
	})
}

// ReadyEvent is the validated NDJSON ready event emitted by pgsim proxy/replay.
type ReadyEvent struct {
	ProtocolVersion uint32
	PgsimVersion    string
	ProxyEndpoint   HostPort
	RPCEndpoint     HostPort
}

// CompletedEvent is the validated NDJSON completed event emitted on graceful shutdown.
type CompletedEvent struct {
	Trace            json.RawMessage
	ObservedSites    json.RawMessage
	FaultsFired      json.RawMessage
	Deadlocks        [][]WorkerID
	Choices          json.RawMessage
	CoverageFeatures int
	DurationMS       uint64
}

type readyResult struct {
	event ReadyEvent
	err   error
}

type tailBuffer struct {
	mu   sync.Mutex
	data []byte
	max  int
}

func newTailBuffer(maxBytes int) *tailBuffer {
	return &tailBuffer{max: maxBytes}
}

func (tb *tailBuffer) Write(p []byte) (int, error) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.data = append(tb.data, p...)
	if len(tb.data) > tb.max {
		overflow := len(tb.data) - tb.max
		copy(tb.data, tb.data[overflow:])
		tb.data = tb.data[:tb.max]
	}
	return len(p), nil
}

func (tb *tailBuffer) String() string {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return strings.TrimSpace(string(tb.data))
}

var (
	readyEventKeys     = map[string]struct{}{"schema_version": {}, "event": {}, "protocol_version": {}, "pgsim_version": {}, "proxy_listen": {}, "rpc_listen": {}}
	completedEventKeys = map[string]struct{}{"schema_version": {}, "event": {}, "trace": {}, "observed_sites": {}, "faults_fired": {}, "deadlocks": {}, "choices": {}, "coverage_features": {}, "duration_ms": {}}
	errorEventKeys     = map[string]struct{}{"schema_version": {}, "event": {}, "error": {}}
	errorDetailKeys    = map[string]struct{}{"code": {}, "message": {}}
)

func isJSONKind(raw json.RawMessage, prefix byte) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && trimmed[0] == prefix
}

func validateJSONObjectArray(items []json.RawMessage, field string) (json.RawMessage, error) {
	if items == nil {
		return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: %s must be a JSON array", field), "", nil)
	}
	for i, item := range items {
		if !isJSONKind(item, '{') {
			return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: %s[%d] must be a JSON object", field, i), "", nil)
		}
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: %s: %v", field, err), "", err)
	}
	return encoded, nil
}

func parseReadyEvent(line []byte) (ReadyEvent, error) {
	if err := validateAllowedJSONKeys(line, readyEventKeys, "ready event"); err != nil {
		return ReadyEvent{}, newSidecarError("ready", err.Error(), "", err)
	}
	var raw struct {
		SchemaVersion   *uint32 `json:"schema_version"`
		Event           string  `json:"event"`
		ProtocolVersion *uint32 `json:"protocol_version"`
		PgsimVersion    *string `json:"pgsim_version"`
		ProxyListen     *string `json:"proxy_listen"`
		RPCListen       *string `json:"rpc_listen"`
	}
	if err := decodeStrictObject(line, &raw); err != nil {
		return ReadyEvent{}, newSidecarError("ready", fmt.Sprintf("malformed ready event: %v", err), "", err)
	}
	if raw.SchemaVersion == nil || *raw.SchemaVersion != CLISchemaVersion {
		return ReadyEvent{}, newSidecarError("ready", fmt.Sprintf("malformed ready event: missing or unsupported schema_version (expected %d)", CLISchemaVersion), "", nil)
	}
	if raw.ProtocolVersion == nil {
		return ReadyEvent{}, newSidecarError("ready", "malformed ready event: missing protocol_version", "", nil)
	}
	if *raw.ProtocolVersion != ProtocolVersion {
		verErr := &ProtocolVersionError{
			ServerVersion:   *raw.ProtocolVersion,
			ExpectedVersion: ProtocolVersion,
			Source:          "sidecar",
		}
		return ReadyEvent{}, newSidecarError("ready", verErr.Error(), "", verErr)
	}
	if raw.PgsimVersion == nil {
		return ReadyEvent{}, newSidecarError("ready", "malformed ready event: missing pgsim_version", "", nil)
	}
	if raw.ProxyListen == nil || *raw.ProxyListen == "" {
		return ReadyEvent{}, newSidecarError("ready", "malformed ready event: missing proxy_listen", "", nil)
	}
	if raw.RPCListen == nil || *raw.RPCListen == "" {
		return ReadyEvent{}, newSidecarError("ready", "malformed ready event: missing rpc_listen", "", nil)
	}
	proxyEndpoint, err := ParseHostPort(*raw.ProxyListen)
	if err != nil {
		return ReadyEvent{}, newSidecarError("ready", fmt.Sprintf("invalid proxy_listen %q: %v", *raw.ProxyListen, err), "", err)
	}
	rpcEndpoint, err := ParseHostPort(*raw.RPCListen)
	if err != nil {
		return ReadyEvent{}, newSidecarError("ready", fmt.Sprintf("invalid rpc_listen %q: %v", *raw.RPCListen, err), "", err)
	}
	return ReadyEvent{
		ProtocolVersion: *raw.ProtocolVersion,
		PgsimVersion:    *raw.PgsimVersion,
		ProxyEndpoint:   proxyEndpoint,
		RPCEndpoint:     rpcEndpoint,
	}, nil
}

func parseCompletedEvent(line []byte) (*CompletedEvent, error) {
	if err := validateAllowedJSONKeys(line, completedEventKeys, "completed event"); err != nil {
		return nil, newSidecarError("completed", err.Error(), "", err)
	}
	var raw struct {
		SchemaVersion    *uint32           `json:"schema_version"`
		Event            string            `json:"event"`
		Trace            json.RawMessage   `json:"trace"`
		ObservedSites    []json.RawMessage `json:"observed_sites"`
		FaultsFired      []json.RawMessage `json:"faults_fired"`
		Deadlocks        [][]*WorkerID     `json:"deadlocks"`
		Choices          []json.RawMessage `json:"choices"`
		CoverageFeatures *int              `json:"coverage_features"`
		DurationMS       *uint64           `json:"duration_ms"`
	}
	if err := decodeStrictObject(line, &raw); err != nil {
		return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: %v", err), "", err)
	}
	if raw.SchemaVersion == nil || *raw.SchemaVersion != CLISchemaVersion {
		return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: missing or unsupported schema_version (expected %d)", CLISchemaVersion), "", nil)
	}
	if !isJSONKind(raw.Trace, '{') {
		return nil, newSidecarError("completed", "malformed completed event: trace must be a JSON object", "", nil)
	}
	observedSites, err := validateJSONObjectArray(raw.ObservedSites, "observed_sites")
	if err != nil {
		return nil, err
	}
	faultsFired, err := validateJSONObjectArray(raw.FaultsFired, "faults_fired")
	if err != nil {
		return nil, err
	}
	if raw.Deadlocks == nil {
		return nil, newSidecarError("completed", "malformed completed event: missing deadlocks array", "", nil)
	}
	deadlocks := make([][]WorkerID, len(raw.Deadlocks))
	for i, cycle := range raw.Deadlocks {
		if len(cycle) == 0 {
			return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: deadlocks[%d] must be non-empty", i), "", nil)
		}
		parsedCycle := make([]WorkerID, len(cycle))
		for j, entry := range cycle {
			if entry == nil {
				return nil, newSidecarError("completed", fmt.Sprintf("malformed completed event: deadlocks[%d][%d] must be a worker ID integer", i, j), "", nil)
			}
			parsedCycle[j] = *entry
		}
		deadlocks[i] = parsedCycle
	}
	choices, err := validateJSONObjectArray(raw.Choices, "choices")
	if err != nil {
		return nil, err
	}
	if raw.CoverageFeatures == nil || *raw.CoverageFeatures < 0 {
		return nil, newSidecarError("completed", "malformed completed event: missing or negative coverage_features", "", nil)
	}
	if raw.DurationMS == nil {
		return nil, newSidecarError("completed", "malformed completed event: missing duration_ms", "", nil)
	}

	return &CompletedEvent{
		Trace:            bytes.Clone(bytes.TrimSpace(raw.Trace)),
		ObservedSites:    observedSites,
		FaultsFired:      faultsFired,
		Deadlocks:        deadlocks,
		Choices:          choices,
		CoverageFeatures: *raw.CoverageFeatures,
		DurationMS:       *raw.DurationMS,
	}, nil
}

func parseErrorEvent(line []byte) *SidecarError {
	if err := validateAllowedJSONKeys(line, errorEventKeys, "error event"); err != nil {
		return newSidecarError("event", err.Error(), "", err)
	}
	var raw struct {
		SchemaVersion *uint32         `json:"schema_version"`
		Event         string          `json:"event"`
		Error         json.RawMessage `json:"error"`
	}
	if err := decodeStrictObject(line, &raw); err != nil {
		return newSidecarError("event", fmt.Sprintf("malformed error event: %v", err), "", err)
	}
	if raw.SchemaVersion == nil || *raw.SchemaVersion != CLISchemaVersion {
		return newSidecarError("event", fmt.Sprintf("malformed error event: missing or unsupported schema_version (expected %d)", CLISchemaVersion), "", nil)
	}
	if !isJSONKind(raw.Error, '{') {
		return newSidecarError("event", "malformed error event: missing error detail", "", nil)
	}
	if err := validateAllowedJSONKeys(raw.Error, errorDetailKeys, "error event detail"); err != nil {
		return newSidecarError("event", err.Error(), "", err)
	}
	var detail struct {
		Code    *string `json:"code"`
		Message *string `json:"message"`
	}
	if err := decodeStrictObject(raw.Error, &detail); err != nil {
		return newSidecarError("event", fmt.Sprintf("malformed error event detail: %v", err), "", err)
	}
	if detail.Code == nil || *detail.Code == "" {
		return newSidecarError("event", "malformed error event: missing or empty error.code", "", nil)
	}
	if detail.Message == nil {
		return newSidecarError("event", "malformed error event: missing error.message", "", nil)
	}
	msg := fmt.Sprintf("%s: %s", *detail.Code, *detail.Message)
	if *detail.Message == "" {
		msg = *detail.Code
	}
	return newSidecarError("event", msg, "", nil)
}

type stdoutEventWriter struct {
	mu          sync.Mutex
	buf         []byte
	tooLong     bool
	maxLine     int
	readySent   bool
	readyCh     chan<- readyResult
	onCompleted func(raw []byte, ev *CompletedEvent, err error)
	onError     func(err *SidecarError)
}

func (w *stdoutEventWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	remaining := p
	for len(remaining) > 0 {
		nl := bytes.IndexByte(remaining, '\n')
		if nl == -1 {
			if !w.tooLong {
				if len(w.buf)+len(remaining) > w.maxLine {
					w.tooLong = true
					w.buf = nil
				} else {
					w.buf = append(w.buf, remaining...)
				}
			}
			return len(p), nil
		}

		chunk := remaining[:nl]
		remaining = remaining[nl+1:]

		if w.tooLong || len(w.buf)+len(chunk) > w.maxLine {
			w.tooLong = false
			w.buf = nil
			w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("stdout line exceeded %d bytes", w.maxLine), "", nil))
			continue
		}

		line := append(w.buf, chunk...)
		w.buf = w.buf[:0]
		w.handleLineLocked(line)
	}

	return len(p), nil
}

func (w *stdoutEventWriter) finish() {
	w.mu.Lock()
	defer w.mu.Unlock()

	wasTooLong := w.tooLong
	if len(w.buf) > 0 && !w.tooLong {
		w.handleLineLocked(w.buf)
	}
	w.buf = nil
	w.tooLong = false
	if wasTooLong {
		w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("stdout line exceeded %d bytes", w.maxLine), "", nil))
	}
	if !w.readySent {
		w.readySent = true
		w.readyCh <- readyResult{err: newSidecarError("start", "pgsim proxy exited before emitting ready event", "", nil)}
	}
}

func (w *stdoutEventWriter) sendErrLocked(err *SidecarError) {
	if !w.readySent {
		w.readySent = true
		w.readyCh <- readyResult{err: err}
		return
	}
	if w.onError != nil {
		w.onError(err)
	}
}

func (w *stdoutEventWriter) handleLineLocked(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return
	}

	var envelope struct {
		SchemaVersion *uint32 `json:"schema_version"`
		Event         *string `json:"event"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("invalid JSON on stdout: %v: %s", err, trimmed), "", err))
		return
	}
	if envelope.SchemaVersion == nil || *envelope.SchemaVersion != CLISchemaVersion {
		w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("missing or unsupported schema_version (expected %d): %s", CLISchemaVersion, trimmed), "", nil))
		return
	}
	if envelope.Event == nil || *envelope.Event == "" {
		w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("malformed event JSON on stdout (missing string 'event' field): %s", trimmed), "", nil))
		return
	}

	switch *envelope.Event {
	case "ready":
		if w.readySent {
			return
		}
		ev, err := parseReadyEvent(trimmed)
		w.readySent = true
		if err != nil {
			w.readyCh <- readyResult{err: err}
			return
		}
		w.readyCh <- readyResult{event: ev}
	case "completed":
		copied := bytes.Clone(trimmed)
		ev, err := parseCompletedEvent(copied)
		w.onCompleted(copied, ev, err)
	case "error":
		sidecarErr := parseErrorEvent(trimmed)
		w.sendErrLocked(sidecarErr)
	}
}

func buildSidecarArgs(cfg sidecarConfig, listen, rpcListen string) []string {
	var args []string
	if cfg.replayTrace != "" {
		args = []string{
			"replay", cfg.replayTrace, "--json",
			"--listen", listen,
			"--rpc-listen", rpcListen,
			"--upstream", cfg.upstream.String(),
		}
		if cfg.divergence != "" {
			args = append(args, "--divergence", cfg.divergence.String())
		}
	} else {
		args = []string{
			"proxy", "--json",
			"--listen", listen,
			"--rpc-listen", rpcListen,
			"--upstream", cfg.upstream.String(),
		}
		if cfg.seed != nil {
			args = append(args, "--seed", strconv.FormatUint(*cfg.seed, 10))
		}
		if cfg.maxPreemptions != nil {
			args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*cfg.maxPreemptions), 10))
		}
		if cfg.yieldBudget != nil {
			args = append(args, "--yield-budget", strconv.Itoa(*cfg.yieldBudget))
		}
		for _, fault := range cfg.faults {
			args = append(args, "--fault", fault)
		}
	}
	if cfg.faultPolicy != "" {
		args = append(args, "--fault-policy", cfg.faultPolicy.String())
	}
	if cfg.resetSQL != "" {
		args = append(args, "--reset-sql", cfg.resetSQL)
	}
	if cfg.traceOut != "" {
		args = append(args, "--trace-out", cfg.traceOut)
	}
	args = append(args, cfg.extraArgs...)
	return args
}

// ProxySidecar owns a `pgsim proxy --json` or `pgsim replay --json` subprocess and its ControlRPCClient.
type ProxySidecar struct {
	cmd             *exec.Cmd
	rpc             *ControlRPCClient
	rpcPtr          atomic.Pointer[ControlRPCClient]
	upstream        Endpoint
	readyEvent      ReadyEvent
	shutdownTimeout time.Duration

	waitCh         chan error
	stderr         *tailBuffer
	eventMu        sync.Mutex
	completedRaw   []byte
	completedEvent *CompletedEvent
	completedErr   error
	runtimeErr     *SidecarError
	closed         atomic.Bool
	closeOnce      sync.Once
	closeErr       error
}

// StartSidecar launches `pgsim proxy --json` with mode-safe proxy options.
func StartSidecar(ctx context.Context, upstream Endpoint, opts ...ProxyOption) (*ProxySidecar, error) {
	cfg := sidecarConfig{
		upstream:        upstream,
		startupTimeout:  DefaultStartupTimeout,
		shutdownTimeout: DefaultShutdownTimeout,
		maxLineBytes:    DefaultMaxLineBytes,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt.applyProxy(&cfg); err != nil {
			return nil, newSidecarError("config", err.Error(), "", err)
		}
	}
	return launchSidecar(ctx, cfg)
}

// ReplaySidecar launches `pgsim replay <tracePath> --json` with mode-safe replay options.
func ReplaySidecar(ctx context.Context, upstream Endpoint, tracePath string, opts ...ReplayOption) (*ProxySidecar, error) {
	if tracePath == "" {
		return nil, newSidecarError("config", "tracePath must not be empty", "", nil)
	}
	cfg := sidecarConfig{
		upstream:        upstream,
		replayTrace:     tracePath,
		startupTimeout:  DefaultStartupTimeout,
		shutdownTimeout: DefaultShutdownTimeout,
		maxLineBytes:    DefaultMaxLineBytes,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt.applyReplay(&cfg); err != nil {
			return nil, newSidecarError("config", err.Error(), "", err)
		}
	}
	return launchSidecar(ctx, cfg)
}

func launchSidecar(ctx context.Context, cfg sidecarConfig) (*ProxySidecar, error) {
	if cfg.upstream.IsZero() {
		return nil, newSidecarError("config", "upstream endpoint must not be empty", "", ErrInvalidEndpoint)
	}
	if err := ctx.Err(); err != nil {
		return nil, newSidecarError("start", err.Error(), "", err)
	}

	if cfg.binarySet && strings.TrimSpace(cfg.binary) == "" {
		return nil, newSidecarError("config", "sidecar binary path must not be empty", "", nil)
	}
	binary, err := ResolveBinary(cfg.binary)
	if err != nil {
		return nil, newSidecarError("config", err.Error(), "", err)
	}

	listen := cfg.listen
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	rpcListen := cfg.rpcListen
	if rpcListen == "" {
		rpcListen = "127.0.0.1:0"
	}

	args := buildSidecarArgs(cfg, listen, rpcListen)

	s := &ProxySidecar{
		upstream:        cfg.upstream,
		shutdownTimeout: cfg.shutdownTimeout,
		waitCh:          make(chan error, 1),
		stderr:          newTailBuffer(maxStderrTailBytes),
	}

	readyCh := make(chan readyResult, 1)
	stdoutWriter := &stdoutEventWriter{
		maxLine: cfg.maxLineBytes,
		readyCh: readyCh,
		onCompleted: func(raw []byte, ev *CompletedEvent, err error) {
			s.eventMu.Lock()
			s.completedRaw = raw
			s.completedEvent = ev
			s.completedErr = err
			s.eventMu.Unlock()
		},
		onError: func(err *SidecarError) {
			s.eventMu.Lock()
			if s.runtimeErr == nil {
				s.runtimeErr = err
			}
			s.eventMu.Unlock()
			if rpc := s.rpcPtr.Load(); rpc != nil {
				_ = rpc.Close()
			}
		},
	}

	cmd := exec.Command(binary, args...)
	cmd.Stdout = stdoutWriter
	cmd.Stderr = s.stderr
	cmd.WaitDelay = defaultTerminateGrace
	if len(cfg.env) > 0 {
		cmd.Env = append(os.Environ(), cfg.env...)
	}

	if err := cmd.Start(); err != nil {
		return nil, newSidecarError("start", fmt.Sprintf("start %q: %v", binary, err), "", err)
	}
	s.cmd = cmd

	go func() {
		err := cmd.Wait()
		stdoutWriter.finish()
		s.waitCh <- err
	}()

	startupDeadline := time.Now().Add(cfg.startupTimeout)
	waitCtx, cancel := context.WithDeadline(ctx, startupDeadline)
	defer cancel()

	var ready ReadyEvent
	select {
	case res := <-readyCh:
		if res.err != nil {
			s.forceKillAndWait()
			detail := s.stderr.String()
			var se *SidecarError
			if errors.As(res.err, &se) {
				copied := *se
				copied.Stderr = detail
				return nil, &copied
			}
			return nil, newSidecarError("start", res.err.Error(), detail, res.err)
		}
		ready = res.event
	case <-waitCtx.Done():
		s.forceKillAndWait()
		return nil, newSidecarError(
			"start",
			fmt.Sprintf("timed out waiting for pgsim proxy ready event: %v", waitCtx.Err()),
			s.stderr.String(),
			waitCtx.Err(),
		)
	}

	remaining := time.Until(startupDeadline)
	if remaining <= 0 {
		s.forceKillAndWait()
		return nil, newSidecarError("start", "timed out connecting control RPC: startup deadline exceeded", s.stderr.String(), context.DeadlineExceeded)
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, remaining)
	defer dialCancel()
	rpc, err := DialControlRPC(dialCtx, ready.RPCEndpoint, WithRPCMaxLineBytes(cfg.maxLineBytes))
	if err != nil {
		s.forceKillAndWait()
		return nil, newSidecarError("start", fmt.Sprintf("connect control RPC %s: %v", ready.RPCEndpoint, err), s.stderr.String(), err)
	}

	s.readyEvent = ready
	s.rpc = rpc
	s.rpcPtr.Store(rpc)

	s.eventMu.Lock()
	postReadyErr := s.runtimeErr
	completed := s.completedEvent
	s.eventMu.Unlock()
	if postReadyErr != nil && completed == nil {
		_ = rpc.Close()
		s.forceKillAndWait()
		copied := *postReadyErr
		copied.Stderr = s.stderr.String()
		return nil, &copied
	}
	return s, nil
}

// ReadyEvent returns the validated ready event emitted by the sidecar on startup.
func (s *ProxySidecar) ReadyEvent() ReadyEvent { return s.readyEvent }

// ProxyEndpoint returns the bound address of the PostgreSQL proxy listener.
func (s *ProxySidecar) ProxyEndpoint() HostPort { return s.readyEvent.ProxyEndpoint }

// RPCEndpoint returns the bound address of the NDJSON Control RPC listener.
func (s *ProxySidecar) RPCEndpoint() HostPort { return s.readyEvent.RPCEndpoint }

// RPC returns the connected ControlRPCClient for this sidecar.
func (s *ProxySidecar) RPC() *ControlRPCClient { return s.rpc }

// CompletedEventJSON returns a defensive copy of the raw completed event JSON, if emitted.
func (s *ProxySidecar) CompletedEventJSON() []byte {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.completedRaw == nil {
		return nil
	}
	return bytes.Clone(s.completedRaw)
}

// CompletedEvent returns the pre-parsed completed event emitted on shutdown, or (nil, nil) if absent.
func (s *ProxySidecar) CompletedEvent() (*CompletedEvent, error) {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.completedErr != nil {
		return nil, s.completedErr
	}
	return s.completedEvent, nil
}

// ConnectionURL rewrites base to route through this sidecar with appName.
func (s *ProxySidecar) ConnectionURL(base Endpoint, appName string) Endpoint {
	return base.Rewrite(s.readyEvent.ProxyEndpoint, appName)
}

// Worker returns an unregistered Worker handle bound to this sidecar's RPC client, proxy endpoint,
// and upstream URL.
func (s *ProxySidecar) Worker(id WorkerID) *Worker {
	return NewWorkerWithURL(id, s.rpc, s.readyEvent.ProxyEndpoint, s.upstream)
}

// StartWorker constructs and registers a Worker with the broker using ctx.
func (s *ProxySidecar) StartWorker(ctx context.Context, id WorkerID) (*Worker, error) {
	if s.closed.Load() {
		return nil, newSidecarError("worker", ErrSidecarClosed.Error(), "", ErrSidecarClosed)
	}
	w := s.Worker(id)
	if err := w.Register(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func (s *ProxySidecar) forceKillAndWait() {
	select {
	case <-s.waitCh:
		return
	default:
	}

	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Kill()
	}
	<-s.waitCh
}

func (s *ProxySidecar) recordExitErr(graceful bool, waitErr error) {
	s.eventMu.Lock()
	runtimeErr := s.runtimeErr
	completed := s.completedEvent
	s.eventMu.Unlock()
	if runtimeErr != nil && completed == nil {
		copied := *runtimeErr
		copied.Stderr = s.stderr.String()
		s.closeErr = &copied
		return
	}
	if graceful && waitErr != nil && !errors.Is(waitErr, exec.ErrWaitDelay) {
		s.closeErr = newSidecarError("close", fmt.Sprintf("pgsim proxy exited with error: %v", waitErr), s.stderr.String(), waitErr)
	}
}

// Close gracefully requests RPC shutdown within the configured shutdown timeout,
// closes the RPC connection without mutating client timeout settings, and reaps the subprocess.
func (s *ProxySidecar) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		graceful := false
		shutdownDeadline := time.Now().Add(s.shutdownTimeout)
		if rpc := s.rpcPtr.Load(); rpc != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
			err := rpc.Shutdown(shutdownCtx)
			cancel()
			if err == nil {
				graceful = true
			}
			_ = rpc.Close()
		}

		if graceful {
			remaining := time.Until(shutdownDeadline)
			if remaining > 0 {
				timer := time.NewTimer(remaining)
				defer timer.Stop()

				select {
				case err := <-s.waitCh:
					s.recordExitErr(true, err)
					return
				case <-timer.C:
				}
			} else {
				select {
				case err := <-s.waitCh:
					s.recordExitErr(true, err)
					return
				default:
				}
			}
		} else {
			select {
			case err := <-s.waitCh:
				s.recordExitErr(false, err)
				return
			default:
			}
		}

		if s.cmd != nil && s.cmd.Process != nil {
			_ = terminateProcess(s.cmd.Process)
		}

		termTimer := time.NewTimer(defaultTerminateGrace)
		defer termTimer.Stop()

		select {
		case err := <-s.waitCh:
			s.recordExitErr(graceful, err)
			return
		case <-termTimer.C:
		}

		if s.cmd != nil && s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
		}
		err := <-s.waitCh
		s.recordExitErr(graceful, err)
	})
	return s.closeErr
}
