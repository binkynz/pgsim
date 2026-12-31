package pgsim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
)

const maxStderrTailBytes = 8 * 1024

// CLISchemaVersion is the NDJSON server event envelope schema_version emitted by pgsim.
const CLISchemaVersion uint32 = 1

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

type completedOutcome struct {
	raw   []byte
	event *CompletedEvent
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
	onCompleted func(outcome completedOutcome)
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
				newLen := len(w.buf) + len(remaining)
				limit := w.maxLine
				if remaining[len(remaining)-1] == '\r' {
					limit = w.maxLine + 1
				}
				if newLen > limit {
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

		if w.tooLong {
			w.tooLong = false
			w.buf = nil
			w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("stdout line exceeded %d bytes", w.maxLine), "", nil))
			continue
		}

		endsWithCR := (len(chunk) > 0 && chunk[len(chunk)-1] == '\r') ||
			(len(chunk) == 0 && len(w.buf) > 0 && w.buf[len(w.buf)-1] == '\r')
		bodyLen := len(w.buf) + len(chunk)
		if endsWithCR {
			bodyLen--
		}
		if bodyLen > w.maxLine {
			w.tooLong = false
			w.buf = nil
			w.sendErrLocked(newSidecarError("stdout", fmt.Sprintf("stdout line exceeded %d bytes", w.maxLine), "", nil))
			continue
		}

		line := append(w.buf, chunk...)
		if endsWithCR {
			line = line[:len(line)-1]
		}
		w.buf = w.buf[:0]
		w.handleLineLocked(line)
	}

	return len(p), nil
}

func (w *stdoutEventWriter) finish() {
	w.mu.Lock()
	defer w.mu.Unlock()

	wasTooLong := w.tooLong || len(w.buf) > w.maxLine
	if len(w.buf) > 0 && !wasTooLong {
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
		w.onCompleted(completedOutcome{raw: copied, event: ev, err: err})
	case "error":
		sidecarErr := parseErrorEvent(trimmed)
		w.sendErrLocked(sidecarErr)
	}
}
