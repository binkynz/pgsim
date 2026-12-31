package pgsim

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

const asciiWhitespace = " \t\r\n\v\f"

const (
	// MinSimTimestampMicros is the minimum representable virtual clock timestamp
	// (1970-01-01T00:00:00.000000Z) in microseconds since the Unix epoch.
	MinSimTimestampMicros int64 = 0
	// MaxSimTimestampMicros is the maximum representable virtual clock timestamp
	// (9999-12-31T23:59:59.999999Z) in microseconds since the Unix epoch.
	MaxSimTimestampMicros int64 = 253_402_300_799_999_999
)

func validateSimTimestampMicros(us int64) error {
	if us < MinSimTimestampMicros || us > MaxSimTimestampMicros {
		return fmt.Errorf("clock_initial_us must be in [%d, %d], got %d", MinSimTimestampMicros, MaxSimTimestampMicros, us)
	}
	return nil
}

func parsePortNumber(raw string, allowZero bool, sentinel error, context string) (uint16, error) {
	if raw == "" {
		return 0, fmt.Errorf("%w: invalid TCP port %q in %q", sentinel, raw, context)
	}
	if len(raw) > 1 && raw[0] == '0' {
		return 0, fmt.Errorf("%w: invalid TCP port %q in %q (leading zeros not allowed)", sentinel, raw, context)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("%w: invalid TCP port %q in %q", sentinel, raw, context)
		}
	}
	port, err := strconv.Atoi(raw)
	minPort := 1
	if allowZero {
		minPort = 0
	}
	if err != nil || port < minPort || port > 65535 {
		return 0, fmt.Errorf("%w: TCP port out of range (%q) in %q", sentinel, raw, context)
	}
	return uint16(port), nil
}

func parseHostPortInternal(raw string, defaultPort uint16, hasDefault, allowZero bool, sentinel error, context string) (HostPort, error) {
	if raw == "" {
		return HostPort{}, fmt.Errorf("%w: missing host in %q", sentinel, context)
	}

	var host string
	var port uint16
	var err error

	if strings.HasPrefix(raw, "[") {
		closing := strings.IndexByte(raw, ']')
		if closing == -1 {
			return HostPort{}, fmt.Errorf("%w: unclosed IPv6 bracket in %q", sentinel, context)
		}
		host = raw[1:closing]
		after := raw[closing+1:]
		switch {
		case after == "" && hasDefault:
			port = defaultPort
		case strings.HasPrefix(after, ":"):
			port, err = parsePortNumber(after[1:], allowZero, sentinel, context)
			if err != nil {
				return HostPort{}, err
			}
		case after == "":
			return HostPort{}, fmt.Errorf("%w: missing port in %q", sentinel, context)
		default:
			return HostPort{}, fmt.Errorf("%w: unexpected characters after IPv6 host in %q", sentinel, context)
		}
	} else if colon := strings.LastIndexByte(raw, ':'); colon != -1 {
		host = raw[:colon]
		if strings.ContainsRune(host, ':') {
			return HostPort{}, fmt.Errorf("%w: IPv6 host must be bracketed in %q", sentinel, context)
		}
		port, err = parsePortNumber(raw[colon+1:], allowZero, sentinel, context)
		if err != nil {
			return HostPort{}, err
		}
	} else if hasDefault {
		host = raw
		port = defaultPort
	} else {
		return HostPort{}, fmt.Errorf("%w: missing port in %q", sentinel, context)
	}

	if host == "" {
		return HostPort{}, fmt.Errorf("%w: missing host in %q", sentinel, context)
	}
	if strings.ContainsAny(host, "[]") {
		return HostPort{}, fmt.Errorf("%w: invalid IPv6 brackets in %q", sentinel, context)
	}
	return HostPort{host: host, port: port}, nil
}

// listenAddr is an immutable validated TCP listen address allowing port 0 for OS assignment.
type listenAddr struct {
	host string
	port uint16
}

func parseListenAddr(raw string) (listenAddr, error) {
	hp, err := parseHostPortInternal(raw, 0, false, true, ErrInvalidHostPort, raw)
	if err != nil {
		return listenAddr{}, err
	}
	return listenAddr{host: hp.host, port: hp.port}, nil
}

func (a listenAddr) isZero() bool { return a.host == "" }

func (a listenAddr) String() string {
	if a.isZero() {
		return ""
	}
	if strings.ContainsRune(a.host, ':') {
		return fmt.Sprintf("[%s]:%d", a.host, a.port)
	}
	return fmt.Sprintf("%s:%d", a.host, a.port)
}

// HostPort is an immutable validated TCP host and port pair (port 1..=65535).
type HostPort struct {
	host string
	port uint16
}

// ParseHostPort parses an IPv4/hostname "host:port" or bracketed IPv6 "[host]:port" address.
func ParseHostPort(addr string) (HostPort, error) {
	if addr == "" {
		return HostPort{}, fmt.Errorf("%w: socket address must not be empty", ErrInvalidHostPort)
	}
	return parseHostPortInternal(addr, 0, false, false, ErrInvalidHostPort, addr)
}

// NewHostPort constructs a HostPort from host (with or without surrounding IPv6 brackets) and port (1..=65535).
func NewHostPort(host string, port int) (HostPort, error) {
	normalized := host
	if strings.HasPrefix(normalized, "[") && strings.HasSuffix(normalized, "]") {
		normalized = normalized[1 : len(normalized)-1]
	}
	if normalized == "" {
		return HostPort{}, fmt.Errorf("%w: target host must be non-empty", ErrInvalidHostPort)
	}
	if strings.ContainsAny(normalized, "[]") {
		return HostPort{}, fmt.Errorf("%w: invalid IPv6 brackets in %q", ErrInvalidHostPort, host)
	}
	if port < 1 || port > 65535 {
		return HostPort{}, fmt.Errorf("%w: target port must be in 1..=65535, got %d", ErrInvalidHostPort, port)
	}
	return HostPort{host: normalized, port: uint16(port)}, nil
}

// Host returns the unbracketed host string.
func (h HostPort) Host() string { return h.host }

// Port returns the TCP port number.
func (h HostPort) Port() int { return int(h.port) }

// IsZero reports whether h is the uninitialized zero value.
func (h HostPort) IsZero() bool { return h.host == "" || h.port == 0 }

// String formats h canonically as "host:port" or "[ipv6]:port", or "" for the zero value.
func (h HostPort) String() string {
	if h.IsZero() {
		return ""
	}
	if strings.ContainsRune(h.host, ':') {
		return fmt.Sprintf("[%s]:%d", h.host, h.port)
	}
	return fmt.Sprintf("%s:%d", h.host, h.port)
}

// Endpoint is an immutable parsed postgres:// or postgresql:// connection URL.
type Endpoint struct {
	scheme      string
	userinfo    string
	hostPort    HostPort
	path        string
	rawParams   []string
	fragment    string
	hasUserinfo bool
	hasFragment bool
}

// ParseEndpoint parses a postgres:// or postgresql:// URL into an immutable Endpoint.
//
// When the URL omits a port, DefaultPostgresPort (5432) is assumed.
// Scheme, userinfo, path, non-empty query pairs, and #fragment are preserved verbatim.
func ParseEndpoint(raw string) (Endpoint, error) {
	safeURL := redactURLCredentials(raw)
	var scheme, rest string
	switch {
	case strings.HasPrefix(raw, "postgres://"):
		scheme = "postgres"
		rest = strings.TrimPrefix(raw, "postgres://")
	case strings.HasPrefix(raw, "postgresql://"):
		scheme = "postgresql"
		rest = strings.TrimPrefix(raw, "postgresql://")
	default:
		return Endpoint{}, fmt.Errorf("%w: %q expected postgres:// or postgresql:// scheme", ErrInvalidEndpoint, safeURL)
	}

	beforeFragment := rest
	hasFragment := false
	fragment := ""
	if hashIdx := strings.IndexByte(rest, '#'); hashIdx != -1 {
		beforeFragment = rest[:hashIdx]
		fragment = rest[hashIdx+1:]
		hasFragment = true
	}

	beforeQuery := beforeFragment
	hasQuery := false
	query := ""
	if qIdx := strings.IndexByte(beforeFragment, '?'); qIdx != -1 {
		beforeQuery = beforeFragment[:qIdx]
		query = beforeFragment[qIdx+1:]
		hasQuery = true
	}

	authority := beforeQuery
	path := ""
	if slashIdx := strings.IndexByte(beforeQuery, '/'); slashIdx != -1 {
		authority = beforeQuery[:slashIdx]
		path = beforeQuery[slashIdx:]
	}

	hasUserinfo := false
	userinfo := ""
	hostPortRaw := authority
	if atIdx := strings.LastIndexByte(authority, '@'); atIdx != -1 {
		hasUserinfo = true
		userinfo = authority[:atIdx]
		hostPortRaw = authority[atIdx+1:]
	}

	hp, err := parseHostPortInternal(hostPortRaw, DefaultPostgresPort, true, false, ErrInvalidEndpoint, safeURL)
	if err != nil {
		return Endpoint{}, err
	}

	var params []string
	if hasQuery {
		for _, pair := range strings.Split(query, "&") {
			if pair == "" {
				continue
			}
			params = append(params, pair)
		}
	}

	return Endpoint{
		scheme:      scheme,
		userinfo:    userinfo,
		hostPort:    hp,
		path:        path,
		rawParams:   params,
		fragment:    fragment,
		hasUserinfo: hasUserinfo,
		hasFragment: hasFragment,
	}, nil
}

// HostPort returns the endpoint's parsed host and port.
func (e Endpoint) HostPort() HostPort { return e.hostPort }

// IsZero reports whether e is the uninitialized zero value.
func (e Endpoint) IsZero() bool { return e.scheme == "" }

// Rewrite returns a new Endpoint routed through target with application_name set to appName,
// replacing any existing application_name query parameters.
func (e Endpoint) Rewrite(target HostPort, appName string) Endpoint {
	params := make([]string, 0, len(e.rawParams)+1)
	for _, pair := range e.rawParams {
		key := pair
		if eqIdx := strings.IndexByte(pair, '='); eqIdx != -1 {
			key = pair[:eqIdx]
		}
		if key == "application_name" {
			continue
		}
		params = append(params, pair)
	}
	params = append(params, "application_name="+encodeAppName(appName))

	out := e
	out.hostPort = target
	out.rawParams = params
	return out
}

// String renders the endpoint as a PostgreSQL URL, or "" for the zero value.
func (e Endpoint) String() string {
	if e.IsZero() {
		return ""
	}
	var b strings.Builder
	b.WriteString(e.scheme)
	b.WriteString("://")
	if e.hasUserinfo {
		b.WriteString(e.userinfo)
		b.WriteByte('@')
	}
	b.WriteString(e.hostPort.String())
	b.WriteString(e.path)
	if len(e.rawParams) > 0 {
		b.WriteByte('?')
		b.WriteString(strings.Join(e.rawParams, "&"))
	}
	if e.hasFragment {
		b.WriteByte('#')
		b.WriteString(e.fragment)
	}
	return b.String()
}

// WorkerID identifies a logical managed worker within a simulation run (uint32 range).
type WorkerID uint32

// ParseWorkerID parses a strict non-empty ASCII decimal worker ID within uint32 range.
func ParseWorkerID(raw string) (WorkerID, error) {
	if raw == "" {
		return 0, fmt.Errorf("%w: worker ID must not be empty", ErrInvalidWorkerID)
	}
	if len(raw) > 1 && raw[0] == '0' {
		return 0, fmt.Errorf("%w: %q must not have leading zeros", ErrInvalidWorkerID, raw)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("%w: %q must contain only ASCII digits", ErrInvalidWorkerID, raw)
		}
	}
	parsed, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: %q out of uint32 range: %v", ErrInvalidWorkerID, raw, err)
	}
	return WorkerID(parsed), nil
}

// ApplicationName returns the canonical PostgreSQL application_name ("pgsim:<id>").
func (id WorkerID) ApplicationName() string {
	return AppNamePrefix + strconv.FormatUint(uint64(id), 10)
}

// String formats id as a base-10 integer.
func (id WorkerID) String() string {
	return strconv.FormatUint(uint64(id), 10)
}

func validateLabel(label string, sentinel error) error {
	if len(label) == 0 {
		return fmt.Errorf("%w: must not be empty", sentinel)
	}
	if len(label) > MaxCheckpointLabelBytes {
		return fmt.Errorf("%w: exceeds %d UTF-8 bytes (%d)", sentinel, MaxCheckpointLabelBytes, len(label))
	}
	for i := 0; i < len(label); i++ {
		b := label[i]
		if b <= 0x1f || b == 0x7f {
			return fmt.Errorf("%w: must not contain ASCII control characters", sentinel)
		}
	}
	return nil
}

// CheckpointLabel is a validated non-secret developer tag (1..=128 UTF-8 bytes, no ASCII control bytes).
type CheckpointLabel struct {
	value string
}

// ParseCheckpointLabel validates and constructs a CheckpointLabel.
func ParseCheckpointLabel(label string) (CheckpointLabel, error) {
	if err := validateLabel(label, ErrInvalidCheckpointLabel); err != nil {
		return CheckpointLabel{}, err
	}
	return CheckpointLabel{value: label}, nil
}

// String returns the validated checkpoint label text.
func (l CheckpointLabel) String() string { return l.value }

// IsZero reports whether l is the uninitialized zero value.
func (l CheckpointLabel) IsZero() bool { return l.value == "" }

// EffectLabel is a validated non-secret external side-effect label (1..=128 UTF-8 bytes, no ASCII control bytes).
type EffectLabel struct {
	value string
}

// ValidateEffectLabel validates label against the shared 1..=128 byte, zero ASCII control character rule.
func ValidateEffectLabel(label string) error {
	return validateLabel(label, ErrInvalidEffectLabel)
}

// ParseEffectLabel validates and constructs an EffectLabel.
func ParseEffectLabel(label string) (EffectLabel, error) {
	if err := ValidateEffectLabel(label); err != nil {
		return EffectLabel{}, err
	}
	return EffectLabel{value: label}, nil
}

// String returns the validated effect label text.
func (l EffectLabel) String() string { return l.value }

// IsZero reports whether l is the uninitialized zero value.
func (l EffectLabel) IsZero() bool { return l.value == "" }

// ExternalFault identifies a fault class injectable at cross-service external side-effect boundaries.
type ExternalFault string

const (
	// ExternalFaultTimeout indicates an external call timed out before returning a response.
	ExternalFaultTimeout ExternalFault = "timeout"
	// ExternalFaultUnavailable indicates an external service was unreachable or transiently unavailable.
	ExternalFaultUnavailable ExternalFault = "unavailable"
	// ExternalFaultAmbiguousOutcome indicates an external call may or may not have executed its side effect.
	ExternalFaultAmbiguousOutcome ExternalFault = "ambiguous_outcome"
)

// ParseExternalFault validates raw as a snake_case ExternalFault.
func ParseExternalFault(raw string) (ExternalFault, error) {
	f := ExternalFault(raw)
	if err := f.Validate(); err != nil {
		return "", err
	}
	return f, nil
}

// Valid reports whether f is a recognized ExternalFault value.
func (f ExternalFault) Valid() bool {
	switch f {
	case ExternalFaultTimeout,
		ExternalFaultUnavailable,
		ExternalFaultAmbiguousOutcome:
		return true
	default:
		return false
	}
}

// Validate returns an error if f is not a recognized ExternalFault value.
func (f ExternalFault) Validate() error {
	if !f.Valid() {
		return fmt.Errorf("invalid external fault %q: expected %q, %q, or %q", f, ExternalFaultTimeout, ExternalFaultUnavailable, ExternalFaultAmbiguousOutcome)
	}
	return nil
}

// String returns the wire string representation of f.
func (f ExternalFault) String() string { return string(f) }

func parseU32Digits(raw, context, fieldName string) (uint32, error) {
	if len(raw) == 0 {
		return 0, fmt.Errorf("invalid external fault spec %q: %s must be an unsigned integer", context, fieldName)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("invalid external fault spec %q: %s must be an unsigned integer", context, fieldName)
		}
	}
	parsed, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid external fault spec %q: %s overflows u32", context, fieldName)
	}
	return uint32(parsed), nil
}

// ExternalFaultSpec is a parsed --external-fault specification matching
// <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>.
// Fields are unexported so values can only be constructed through ParseExternalFaultSpec.
type ExternalFaultSpec struct {
	worker     WorkerID
	label      EffectLabel
	hasLabel   bool
	occurrence uint32
	fault      ExternalFault
	raw        string
}

// Worker returns the target worker ID.
func (s ExternalFaultSpec) Worker() WorkerID { return s.worker }

// Label returns the effect label and true when the spec targets a specific label,
// or the zero EffectLabel and false when it matches any label at Occurrence.
func (s ExternalFaultSpec) Label() (EffectLabel, bool) { return s.label, s.hasLabel }

// Occurrence returns the zero-based per-worker external-step occurrence index.
func (s ExternalFaultSpec) Occurrence() uint32 { return s.occurrence }

// Fault returns the scheduled external fault class.
func (s ExternalFaultSpec) Fault() ExternalFault { return s.fault }

// ParseExternalFaultSpec parses <worker>:<occurrence>:<fault> or
// <worker>:<label>:<occurrence>:<fault>, preserving colons inside label losslessly.
func ParseExternalFaultSpec(raw string) (ExternalFaultSpec, error) {
	workerRaw, rest, ok := strings.Cut(raw, ":")
	if !ok {
		return ExternalFaultSpec{}, fmt.Errorf("invalid external fault spec %q: expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>", raw)
	}

	faultSep := strings.LastIndexByte(rest, ':')
	if faultSep == -1 {
		return ExternalFaultSpec{}, fmt.Errorf("invalid external fault spec %q: expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>", raw)
	}
	beforeFault := rest[:faultSep]
	faultRaw := rest[faultSep+1:]

	var label EffectLabel
	var hasLabel bool
	occRaw := beforeFault
	if labelSep := strings.LastIndexByte(beforeFault, ':'); labelSep != -1 {
		parsedLabel, err := ParseEffectLabel(beforeFault[:labelSep])
		if err != nil {
			return ExternalFaultSpec{}, fmt.Errorf("invalid external fault spec %q: %w", raw, err)
		}
		label = parsedLabel
		hasLabel = true
		occRaw = beforeFault[labelSep+1:]
	}

	workerDigits := strings.TrimPrefix(workerRaw, "w")
	workerVal, err := parseU32Digits(workerDigits, raw, "worker id")
	if err != nil {
		return ExternalFaultSpec{}, err
	}
	occurrence, err := parseU32Digits(occRaw, raw, "occurrence index")
	if err != nil {
		return ExternalFaultSpec{}, err
	}
	fault, err := ParseExternalFault(faultRaw)
	if err != nil {
		return ExternalFaultSpec{}, fmt.Errorf("invalid external fault spec %q: %w", raw, err)
	}

	return ExternalFaultSpec{
		worker:     WorkerID(workerVal),
		label:      label,
		hasLabel:   hasLabel,
		occurrence: occurrence,
		fault:      fault,
		raw:        raw,
	}, nil
}

// String returns the CLI flag string representation of s.
func (s ExternalFaultSpec) String() string {
	if s.raw != "" {
		return s.raw
	}
	if !s.hasLabel && s.fault == "" {
		return ""
	}
	if s.hasLabel {
		return fmt.Sprintf("w%d:%s:%d:%s", s.worker, s.label, s.occurrence, s.fault)
	}
	return fmt.Sprintf("w%d:%d:%s", s.worker, s.occurrence, s.fault)
}

// ChoiceDomain is a validated positive choice domain size (n >= 1).
type ChoiceDomain struct {
	n int
}

// NewChoiceDomain validates n >= 1 and returns a ChoiceDomain.
func NewChoiceDomain(n int) (ChoiceDomain, error) {
	if n < 1 {
		return ChoiceDomain{}, fmt.Errorf("%w: domain length must be >= 1, got %d", ErrInvalidChoiceDomain, n)
	}
	return ChoiceDomain{n: n}, nil
}

// Len returns the number of choices in the domain.
func (d ChoiceDomain) Len() int { return d.n }

// NewChoiceRange validates a half-open integer range [start, stop) and returns (start, domain, nil).
func NewChoiceRange(start, stop int) (int, ChoiceDomain, error) {
	if stop <= start {
		return 0, ChoiceDomain{}, fmt.Errorf("%w: range requires stop > start, got [%d, %d)", ErrInvalidChoiceDomain, start, stop)
	}
	span := uint64(stop) - uint64(start)
	if span > uint64(math.MaxInt) {
		return 0, ChoiceDomain{}, fmt.Errorf("%w: range span overflows int for [%d, %d)", ErrInvalidChoiceDomain, start, stop)
	}
	return start, ChoiceDomain{n: int(span)}, nil
}

// WorkerFilter represents the active worker subset parsed from PGSIM_WORKERS.
// The zero value (allowed == nil) permits all workers; a non-nil allowed map is always non-empty.
type WorkerFilter struct {
	allowed map[WorkerID]struct{}
}

// ParseWorkerFilter parses a set PGSIM_WORKERS string matching spec/vectors/env-parse.json.
func ParseWorkerFilter(raw string) (WorkerFilter, error) {
	if strings.Trim(raw, asciiWhitespace) == "" {
		return WorkerFilter{}, fmt.Errorf("%w: PGSIM_WORKERS must not be empty or whitespace-only", ErrInvalidEnv)
	}

	allowed := make(map[WorkerID]struct{})
	for _, part := range strings.Split(raw, ",") {
		token := strings.Trim(part, asciiWhitespace)
		if token == "" {
			return WorkerFilter{}, fmt.Errorf("%w: invalid empty worker id in PGSIM_WORKERS=%q", ErrInvalidEnv, raw)
		}
		id, err := ParseWorkerID(token)
		if err != nil {
			return WorkerFilter{}, fmt.Errorf("%w: invalid worker id %q in PGSIM_WORKERS=%q: %w", ErrInvalidEnv, part, raw, err)
		}
		allowed[id] = struct{}{}
	}
	return WorkerFilter{allowed: allowed}, nil
}

// ParseWorkerFilterEnv distinguishes an unset PGSIM_WORKERS (allows all workers) from set values.
func ParseWorkerFilterEnv(lookup func(string) (string, bool)) (WorkerFilter, error) {
	raw, ok := lookup("PGSIM_WORKERS")
	if !ok {
		return WorkerFilter{}, nil
	}
	return ParseWorkerFilter(raw)
}

// Allows reports whether id is included in this filter.
func (f WorkerFilter) Allows(id WorkerID) bool {
	if f.allowed == nil {
		return true
	}
	_, ok := f.allowed[id]
	return ok
}

// IsAll reports whether the filter permits all workers (PGSIM_WORKERS was unset).
func (f WorkerFilter) IsAll() bool { return f.allowed == nil }

// IDs returns a sorted defensive copy of allowed worker IDs, or nil when IsAll is true.
func (f WorkerFilter) IDs() []WorkerID {
	if f.allowed == nil {
		return nil
	}
	ids := make([]WorkerID, 0, len(f.allowed))
	for id := range f.allowed {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// HarnessEnv holds the parsed PGSIM_* environment variables exported by the CLI harness runner.
type HarnessEnv struct {
	rpcAddr     HostPort
	proxyAddr   HostPort
	upstreamURL Endpoint
	proxyURL    Endpoint
	runIndex    int
	phase       string
	workers     WorkerFilter
}

// ParseHarnessEnv reads and validates PGSIM_* variables using lookup.
func ParseHarnessEnv(lookup func(string) (string, bool)) (HarnessEnv, error) {
	require := func(key string) (string, error) {
		val, ok := lookup(key)
		if !ok || val == "" {
			return "", fmt.Errorf("%w: missing required environment variable %s", ErrInvalidEnv, key)
		}
		return val, nil
	}

	rawRPC, err := require("PGSIM_RPC_ADDR")
	if err != nil {
		return HarnessEnv{}, err
	}
	rpcAddr, err := ParseHostPort(rawRPC)
	if err != nil {
		return HarnessEnv{}, fmt.Errorf("%w: PGSIM_RPC_ADDR: %w", ErrInvalidEnv, err)
	}

	rawProxy, err := require("PGSIM_PROXY_ADDR")
	if err != nil {
		return HarnessEnv{}, err
	}
	proxyAddr, err := ParseHostPort(rawProxy)
	if err != nil {
		return HarnessEnv{}, fmt.Errorf("%w: PGSIM_PROXY_ADDR: %w", ErrInvalidEnv, err)
	}

	rawUpstream, err := require("PGSIM_UPSTREAM_URL")
	if err != nil {
		return HarnessEnv{}, err
	}
	upstreamURL, err := ParseEndpoint(rawUpstream)
	if err != nil {
		return HarnessEnv{}, fmt.Errorf("%w: PGSIM_UPSTREAM_URL: %w", ErrInvalidEnv, err)
	}

	proxyURL := upstreamURL
	if rawProxyURL, ok := lookup("PGSIM_PROXY_URL"); ok && rawProxyURL != "" {
		proxyURL, err = ParseEndpoint(rawProxyURL)
		if err != nil {
			return HarnessEnv{}, fmt.Errorf("%w: PGSIM_PROXY_URL: %w", ErrInvalidEnv, err)
		}
	}

	runIndex := 0
	if rawIdx, ok := lookup("PGSIM_RUN_INDEX"); ok {
		if rawIdx == "" {
			return HarnessEnv{}, fmt.Errorf("%w: invalid PGSIM_RUN_INDEX=%q", ErrInvalidEnv, rawIdx)
		}
		for i := 0; i < len(rawIdx); i++ {
			if rawIdx[i] < '0' || rawIdx[i] > '9' {
				return HarnessEnv{}, fmt.Errorf("%w: invalid PGSIM_RUN_INDEX=%q", ErrInvalidEnv, rawIdx)
			}
		}
		parsed, err := strconv.Atoi(rawIdx)
		if err != nil || parsed < 0 {
			return HarnessEnv{}, fmt.Errorf("%w: invalid PGSIM_RUN_INDEX=%q", ErrInvalidEnv, rawIdx)
		}
		runIndex = parsed
	}

	phase, _ := lookup("PGSIM_PHASE")

	workers, err := ParseWorkerFilterEnv(lookup)
	if err != nil {
		return HarnessEnv{}, err
	}

	return HarnessEnv{
		rpcAddr:     rpcAddr,
		proxyAddr:   proxyAddr,
		upstreamURL: upstreamURL,
		proxyURL:    proxyURL,
		runIndex:    runIndex,
		phase:       phase,
		workers:     workers,
	}, nil
}

// RPCAddr returns the parsed PGSIM_RPC_ADDR address.
func (e HarnessEnv) RPCAddr() HostPort { return e.rpcAddr }

// ProxyAddr returns the parsed PGSIM_PROXY_ADDR address.
func (e HarnessEnv) ProxyAddr() HostPort { return e.proxyAddr }

// UpstreamURL returns the parsed PGSIM_UPSTREAM_URL endpoint.
func (e HarnessEnv) UpstreamURL() Endpoint { return e.upstreamURL }

// ProxyURL returns the parsed PGSIM_PROXY_URL endpoint (defaulting to UpstreamURL when unset).
func (e HarnessEnv) ProxyURL() Endpoint { return e.proxyURL }

// RunIndex returns the zero-based PGSIM_RUN_INDEX value.
func (e HarnessEnv) RunIndex() int { return e.runIndex }

// Phase returns the optional PGSIM_PHASE label.
func (e HarnessEnv) Phase() string { return e.phase }

// Workers returns the parsed PGSIM_WORKERS filter.
func (e HarnessEnv) Workers() WorkerFilter { return e.workers }

// FaultPolicy selects how the proxy handles fault specifications.
type FaultPolicy string

const (
	// FaultPolicyStrict fails if scheduled faults do not match observed sites.
	FaultPolicyStrict FaultPolicy = "strict"
	// FaultPolicyPermissive allows unmatched scheduled faults.
	FaultPolicyPermissive FaultPolicy = "permissive"
)

// ParseFaultPolicy validates raw as a FaultPolicy.
func ParseFaultPolicy(raw string) (FaultPolicy, error) {
	p := FaultPolicy(raw)
	if !p.Valid() {
		return "", fmt.Errorf("invalid fault policy %q: expected %q or %q", raw, FaultPolicyStrict, FaultPolicyPermissive)
	}
	return p, nil
}

// Valid reports whether p is a recognized FaultPolicy value.
func (p FaultPolicy) Valid() bool {
	return p == FaultPolicyStrict || p == FaultPolicyPermissive
}

// String returns the CLI flag string value of p.
func (p FaultPolicy) String() string { return string(p) }

// DivergenceMode selects how `pgsim replay` reacts when live traffic diverges from the recorded trace.
type DivergenceMode string

const (
	// DivergenceStrict aborts replay on divergence.
	DivergenceStrict DivergenceMode = "strict"
	// DivergenceFallback falls back to live scheduling on divergence.
	DivergenceFallback DivergenceMode = "fallback"
)

// ParseDivergenceMode validates raw as a DivergenceMode.
func ParseDivergenceMode(raw string) (DivergenceMode, error) {
	m := DivergenceMode(raw)
	if !m.Valid() {
		return "", fmt.Errorf("invalid divergence mode %q: expected %q or %q", raw, DivergenceStrict, DivergenceFallback)
	}
	return m, nil
}

// Valid reports whether m is a recognized DivergenceMode value.
func (m DivergenceMode) Valid() bool {
	return m == DivergenceStrict || m == DivergenceFallback
}

// String returns the CLI flag string value of m.
func (m DivergenceMode) String() string { return string(m) }

// AttributionMode selects how `pgsim-proxy` attributes accepted client connections to logical workers.
type AttributionMode string

const (
	// AttributionModeExplicit manages only connections presenting startup application_name=pgsim:<id>.
	AttributionModeExplicit AttributionMode = "explicit"
	// AttributionModeDynamicSession attaches unbound connections and rebinds them on ParameterStatus.
	AttributionModeDynamicSession AttributionMode = "dynamic_session"
	// AttributionModeAutoAssign deterministically mints a worker ID for unbound connections.
	AttributionModeAutoAssign AttributionMode = "auto_assign"
)

// ParseAttributionMode validates raw as an AttributionMode.
func ParseAttributionMode(raw string) (AttributionMode, error) {
	m := AttributionMode(raw)
	if !m.Valid() {
		return "", fmt.Errorf("invalid attribution mode %q: expected %q, %q, or %q", raw, AttributionModeExplicit, AttributionModeDynamicSession, AttributionModeAutoAssign)
	}
	return m, nil
}

// Valid reports whether m is a recognized AttributionMode value.
func (m AttributionMode) Valid() bool {
	switch m {
	case AttributionModeExplicit,
		AttributionModeDynamicSession,
		AttributionModeAutoAssign:
		return true
	default:
		return false
	}
}

// String returns the CLI flag string value of m.
func (m AttributionMode) String() string { return string(m) }

// UpstreamTlsMode selects the upstream TLS verification mode for proxy-to-PostgreSQL connections.
type UpstreamTlsMode string

const (
	// UpstreamTLSDisabled connects to upstream PostgreSQL over plaintext TCP.
	UpstreamTLSDisabled UpstreamTlsMode = "disabled"
	// UpstreamTLSRequire encrypts upstream traffic without verifying the server certificate.
	UpstreamTLSRequire UpstreamTlsMode = "require"
	// UpstreamTLSVerifyCA verifies the upstream CA chain without matching the hostname or IP.
	UpstreamTLSVerifyCA UpstreamTlsMode = "verify_ca"
	// UpstreamTLSVerifyFull verifies both the upstream CA chain and hostname or IP.
	UpstreamTLSVerifyFull UpstreamTlsMode = "verify_full"
)

// ParseUpstreamTlsMode validates raw as an UpstreamTlsMode.
func ParseUpstreamTlsMode(raw string) (UpstreamTlsMode, error) {
	m := UpstreamTlsMode(raw)
	if !m.Valid() {
		return "", fmt.Errorf("invalid upstream TLS mode %q: expected %q, %q, %q, or %q", raw, UpstreamTLSDisabled, UpstreamTLSRequire, UpstreamTLSVerifyCA, UpstreamTLSVerifyFull)
	}
	return m, nil
}

// Valid reports whether m is a recognized UpstreamTlsMode value.
func (m UpstreamTlsMode) Valid() bool {
	switch m {
	case UpstreamTLSDisabled,
		UpstreamTLSRequire,
		UpstreamTLSVerifyCA,
		UpstreamTLSVerifyFull:
		return true
	default:
		return false
	}
}

// String returns the CLI flag string value of m.
func (m UpstreamTlsMode) String() string { return string(m) }

func validateTLSPath(field, path string) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	if strings.HasPrefix(path, "-") {
		return fmt.Errorf("%s must not start with \"-\": %q", field, path)
	}
	return nil
}

// TLSOptions configures upstream and client-facing TLS flags shared across sidecar and runner APIs.
type TLSOptions struct {
	UpstreamTLS    UpstreamTlsMode
	UpstreamCACert string
	ClientTLSCert  string
	ClientTLSKey   string
}

type parsedTLSOptions struct {
	upstreamTLS    UpstreamTlsMode
	upstreamCACert string
	clientTLSCert  string
	clientTLSKey   string
}

func (t TLSOptions) parse() (parsedTLSOptions, error) {
	if t.UpstreamTLS != "" && !t.UpstreamTLS.Valid() {
		return parsedTLSOptions{}, fmt.Errorf("invalid upstream TLS mode %q: expected %q, %q, %q, or %q", t.UpstreamTLS, UpstreamTLSDisabled, UpstreamTLSRequire, UpstreamTLSVerifyCA, UpstreamTLSVerifyFull)
	}
	if t.UpstreamCACert != "" {
		if err := validateTLSPath("upstream_ca_cert", t.UpstreamCACert); err != nil {
			return parsedTLSOptions{}, err
		}
		if t.UpstreamTLS == "" || t.UpstreamTLS == UpstreamTLSDisabled {
			return parsedTLSOptions{}, fmt.Errorf("upstream_ca_cert cannot be used when upstream_tls is %q", UpstreamTLSDisabled)
		}
		if t.UpstreamTLS == UpstreamTLSRequire {
			return parsedTLSOptions{}, fmt.Errorf("upstream_ca_cert cannot be used when upstream_tls is %q", UpstreamTLSRequire)
		}
	}
	if t.ClientTLSCert != "" {
		if err := validateTLSPath("client_tls_cert", t.ClientTLSCert); err != nil {
			return parsedTLSOptions{}, err
		}
	}
	if t.ClientTLSKey != "" {
		if err := validateTLSPath("client_tls_key", t.ClientTLSKey); err != nil {
			return parsedTLSOptions{}, err
		}
	}
	if (t.ClientTLSCert == "") != (t.ClientTLSKey == "") {
		if t.ClientTLSCert != "" {
			return parsedTLSOptions{}, fmt.Errorf("client_tls_cert requires client_tls_key")
		}
		return parsedTLSOptions{}, fmt.Errorf("client_tls_key requires client_tls_cert")
	}
	return parsedTLSOptions{
		upstreamTLS:    t.UpstreamTLS,
		upstreamCACert: t.UpstreamCACert,
		clientTLSCert:  t.ClientTLSCert,
		clientTLSKey:   t.ClientTLSKey,
	}, nil
}

// Validate checks TLS mode, flag pairing, and path constraints without reading the filesystem.
func (t TLSOptions) Validate() error {
	_, err := t.parse()
	return err
}

func (t parsedTLSOptions) appendArgs(args []string) []string {
	if t.upstreamTLS != "" {
		args = append(args, "--upstream-tls", t.upstreamTLS.String())
	}
	if t.upstreamCACert != "" {
		args = append(args, "--upstream-ca-cert", t.upstreamCACert)
	}
	if t.clientTLSCert != "" {
		args = append(args, "--client-tls-cert", t.clientTLSCert)
	}
	if t.clientTLSKey != "" {
		args = append(args, "--client-tls-key", t.clientTLSKey)
	}
	return args
}

// WorkerState describes a managed worker's lifecycle state reported by Control RPC status.
type WorkerState string

const (
	// WorkerStateRunnable indicates the worker is ready to be scheduled.
	WorkerStateRunnable WorkerState = "runnable"
	// WorkerStateInFlight indicates the worker currently holds the active turn.
	WorkerStateInFlight WorkerState = "in_flight"
	// WorkerStateBlocked indicates the worker is waiting on a PostgreSQL lock.
	WorkerStateBlocked WorkerState = "blocked"
	// WorkerStateParked indicates the worker is parked outside the database.
	WorkerStateParked WorkerState = "parked"
	// WorkerStateTerminating indicates the worker is shutting down.
	WorkerStateTerminating WorkerState = "terminating"
	// WorkerStateDone indicates the worker has finished.
	WorkerStateDone WorkerState = "done"
)

// ParseWorkerState validates raw as a WorkerState matching control-rpc.v1.schema.json.
func ParseWorkerState(raw string) (WorkerState, error) {
	s := WorkerState(raw)
	if !s.Valid() {
		return "", fmt.Errorf("invalid worker state %q", raw)
	}
	return s, nil
}

// Valid reports whether s is a recognized WorkerState value.
func (s WorkerState) Valid() bool {
	switch s {
	case WorkerStateRunnable,
		WorkerStateInFlight,
		WorkerStateBlocked,
		WorkerStateParked,
		WorkerStateTerminating,
		WorkerStateDone:
		return true
	default:
		return false
	}
}

// String returns the wire string representation of s.
func (s WorkerState) String() string { return string(s) }
