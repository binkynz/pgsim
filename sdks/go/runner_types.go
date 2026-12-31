package pgsim

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// FaultKind identifies an injectable fault kind in snake_case wire format.
type FaultKind string

const (
	// FaultKindAmbiguousCommit drops the connection after COMMIT completes server-side.
	FaultKindAmbiguousCommit FaultKind = "ambiguous_commit"
	// FaultKindSerializationFailure injects SQLSTATE 40001.
	FaultKindSerializationFailure FaultKind = "serialization_failure"
	// FaultKindDeadlockDetected injects SQLSTATE 40P01.
	FaultKindDeadlockDetected FaultKind = "deadlock_detected"
	// FaultKindLockNotAvailable injects SQLSTATE 55P03.
	FaultKindLockNotAvailable FaultKind = "lock_not_available"
	// FaultKindStatementTimeout injects SQLSTATE 57014.
	FaultKindStatementTimeout FaultKind = "statement_timeout"
	// FaultKindReadOnlyTransaction injects SQLSTATE 25006.
	FaultKindReadOnlyTransaction FaultKind = "read_only_transaction"
	// FaultKindDisconnect resets the TCP connection.
	FaultKindDisconnect FaultKind = "disconnect"
)

// ParseFaultKind validates raw as a snake_case FaultKind.
func ParseFaultKind(raw string) (FaultKind, error) {
	k := FaultKind(raw)
	if !k.Valid() {
		return "", fmt.Errorf("invalid fault kind %q", raw)
	}
	return k, nil
}

// Valid reports whether k is a recognized FaultKind value.
func (k FaultKind) Valid() bool {
	switch k {
	case FaultKindAmbiguousCommit,
		FaultKindSerializationFailure,
		FaultKindDeadlockDetected,
		FaultKindLockNotAvailable,
		FaultKindStatementTimeout,
		FaultKindReadOnlyTransaction,
		FaultKindDisconnect:
		return true
	default:
		return false
	}
}

// String returns the wire string representation of k.
func (k FaultKind) String() string { return string(k) }

// SiteKind identifies a wire boundary site kind in snake_case wire format.
type SiteKind string

const (
	// SiteKindExecutableQuery matches Query or Execute frontend messages.
	SiteKindExecutableQuery SiteKind = "executable_query"
	// SiteKindCommitBoundary matches transaction commit boundaries.
	SiteKindCommitBoundary SiteKind = "commit_boundary"
	// SiteKindAutocommitDML matches autocommit write-capable DML/COPY boundaries.
	SiteKindAutocommitDML SiteKind = "autocommit_dml"
)

// ParseSiteKind validates raw as a snake_case SiteKind.
func ParseSiteKind(raw string) (SiteKind, error) {
	k := SiteKind(raw)
	if !k.Valid() {
		return "", fmt.Errorf("invalid site kind %q", raw)
	}
	return k, nil
}

// Valid reports whether k is a recognized SiteKind value.
func (k SiteKind) Valid() bool {
	switch k {
	case SiteKindExecutableQuery,
		SiteKindCommitBoundary,
		SiteKindAutocommitDML:
		return true
	default:
		return false
	}
}

// String returns the wire string representation of k.
func (k SiteKind) String() string { return string(k) }

// IsolationLevel identifies a PostgreSQL transaction isolation level in snake_case wire format.
type IsolationLevel string

const (
	// IsolationReadUncommitted corresponds to READ UNCOMMITTED.
	IsolationReadUncommitted IsolationLevel = "read_uncommitted"
	// IsolationReadCommitted corresponds to READ COMMITTED.
	IsolationReadCommitted IsolationLevel = "read_committed"
	// IsolationRepeatableRead corresponds to REPEATABLE READ.
	IsolationRepeatableRead IsolationLevel = "repeatable_read"
	// IsolationSerializable corresponds to SERIALIZABLE.
	IsolationSerializable IsolationLevel = "serializable"
)

// ParseIsolationLevel validates raw as a snake_case IsolationLevel.
func ParseIsolationLevel(raw string) (IsolationLevel, error) {
	l := IsolationLevel(raw)
	if !l.Valid() {
		return "", fmt.Errorf("invalid isolation level %q", raw)
	}
	return l, nil
}

// Valid reports whether l is a recognized IsolationLevel value.
func (l IsolationLevel) Valid() bool {
	switch l {
	case IsolationReadUncommitted,
		IsolationReadCommitted,
		IsolationRepeatableRead,
		IsolationSerializable:
		return true
	default:
		return false
	}
}

// String returns the wire string representation of l.
func (l IsolationLevel) String() string { return string(l) }

// SamplingStrategy selects how `pgsim sweep --max-faults` downsamples candidate faults.
type SamplingStrategy string

const (
	// SamplingUniform selects candidate faults uniformly across sites.
	SamplingUniform SamplingStrategy = "uniform"
	// SamplingPrefix selects the earliest candidate faults.
	SamplingPrefix SamplingStrategy = "prefix"
)

// ParseSamplingStrategy validates raw as a SamplingStrategy.
func ParseSamplingStrategy(raw string) (SamplingStrategy, error) {
	s := SamplingStrategy(raw)
	if !s.Valid() {
		return "", fmt.Errorf("invalid sampling %q: expected %q or %q", raw, SamplingUniform, SamplingPrefix)
	}
	return s, nil
}

// Valid reports whether s is a recognized SamplingStrategy value.
func (s SamplingStrategy) Valid() bool {
	return s == SamplingUniform || s == SamplingPrefix
}

// String returns the CLI flag string value of s.
func (s SamplingStrategy) String() string { return string(s) }

// ExploreDivergence selects how `pgsim explore` handles nondeterministic branch divergence.
type ExploreDivergence string

const (
	// ExploreDivergenceFailFast aborts exploration on divergence.
	ExploreDivergenceFailFast ExploreDivergence = "fail_fast"
	// ExploreDivergenceSkipAndContinue skips divergent branches and continues exploring.
	ExploreDivergenceSkipAndContinue ExploreDivergence = "skip_and_continue"
)

// ParseExploreDivergence validates raw as an ExploreDivergence value.
func ParseExploreDivergence(raw string) (ExploreDivergence, error) {
	d := ExploreDivergence(raw)
	if !d.Valid() {
		return "", fmt.Errorf("invalid divergence %q: expected %q or %q", raw, ExploreDivergenceFailFast, ExploreDivergenceSkipAndContinue)
	}
	return d, nil
}

// Valid reports whether d is a recognized ExploreDivergence value.
func (d ExploreDivergence) Valid() bool {
	return d == ExploreDivergenceFailFast || d == ExploreDivergenceSkipAndContinue
}

// String returns the CLI flag string value of d.
func (d ExploreDivergence) String() string { return string(d) }

// SQLFingerprint is a validated redacted 64-bit FNV-1a SQL fingerprint formatted as
// exactly 16 lowercase hexadecimal characters.
type SQLFingerprint struct {
	value string
}

func isLowerHex16(s string) bool {
	if len(s) != 16 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ParseSQLFingerprint strictly validates a 16-character lowercase hex wire fingerprint.
func ParseSQLFingerprint(raw string) (SQLFingerprint, error) {
	if !isLowerHex16(raw) {
		return SQLFingerprint{}, fmt.Errorf("invalid sql_fingerprint %q: expected 16-char lowercase hex", raw)
	}
	return SQLFingerprint{value: raw}, nil
}

// ParseSQLFingerprintInput parses a CLI fingerprint filter accepting an optional 0x/0X prefix
// and one or more ASCII hex digits fitting in uint64, normalizing to the canonical 16-character
// lowercase hex form.
func ParseSQLFingerprintInput(raw string) (SQLFingerprint, error) {
	trimmed := raw
	if strings.HasPrefix(trimmed, "0x") || strings.HasPrefix(trimmed, "0X") {
		trimmed = trimmed[2:]
	}
	if len(trimmed) == 0 {
		return SQLFingerprint{}, fmt.Errorf("invalid sql_fingerprint %q: expected hexadecimal u64 fingerprint (optional 0x prefix)", raw)
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return SQLFingerprint{}, fmt.Errorf("invalid sql_fingerprint %q: expected hexadecimal u64 fingerprint", raw)
		}
	}
	val, err := strconv.ParseUint(trimmed, 16, 64)
	if err != nil {
		return SQLFingerprint{}, fmt.Errorf("invalid sql_fingerprint %q: %w", raw, err)
	}
	return SQLFingerprint{value: fmt.Sprintf("%016x", val)}, nil
}

// Valid reports whether f holds a validated 16-character lowercase hex fingerprint.
func (f SQLFingerprint) Valid() bool { return isLowerHex16(f.value) }

// IsZero reports whether f is the uninitialized zero value.
func (f SQLFingerprint) IsZero() bool { return f.value == "" }

// String returns the canonical 16-character lowercase hex fingerprint, or "" for the zero value.
func (f SQLFingerprint) String() string { return f.value }

// MarshalJSON encodes f as a JSON string.
func (f SQLFingerprint) MarshalJSON() ([]byte, error) {
	if !f.Valid() {
		return nil, fmt.Errorf("invalid sql_fingerprint %q", f.value)
	}
	return json.Marshal(f.value)
}

// UnmarshalJSON strictly decodes a 16-character lowercase hex JSON string into f.
func (f *SQLFingerprint) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("invalid sql_fingerprint JSON: %w", err)
	}
	parsed, err := ParseSQLFingerprint(raw)
	if err != nil {
		return err
	}
	*f = parsed
	return nil
}

// NonEmptyCommand is a validated harness command slice guaranteed to contain at least one
// element with no empty string entries.
type NonEmptyCommand struct {
	args []string
}

// NewNonEmptyCommand validates cmd and returns a defensive NonEmptyCommand.
func NewNonEmptyCommand(cmd ...string) (NonEmptyCommand, error) {
	return ParseNonEmptyCommand(cmd)
}

// ParseNonEmptyCommand validates cmd and returns a defensive NonEmptyCommand.
func ParseNonEmptyCommand(cmd []string) (NonEmptyCommand, error) {
	if len(cmd) == 0 {
		return NonEmptyCommand{}, errors.New("command must not be empty")
	}
	copied := make([]string, len(cmd))
	for i, part := range cmd {
		if part == "" {
			return NonEmptyCommand{}, fmt.Errorf("command entry %d must not be empty", i)
		}
		copied[i] = part
	}
	return NonEmptyCommand{args: copied}, nil
}

// Valid reports whether c holds a non-empty command with non-empty entries.
func (c NonEmptyCommand) Valid() bool {
	if len(c.args) == 0 {
		return false
	}
	for _, part := range c.args {
		if part == "" {
			return false
		}
	}
	return true
}

// Args returns a defensive copy of the command argv slice.
func (c NonEmptyCommand) Args() []string {
	if len(c.args) == 0 {
		return nil
	}
	out := make([]string, len(c.args))
	copy(out, c.args)
	return out
}

// StepIndex identifies a zero-based simulation step index.
type StepIndex uint64

// ParseStepIndex parses a strict canonical decimal step index.
func ParseStepIndex(raw string) (StepIndex, error) {
	if !isCanonicalDecimalKey(raw) {
		return 0, fmt.Errorf("invalid step key %q: must be canonical decimal", raw)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid step key %q: %w", raw, err)
	}
	return StepIndex(v), nil
}

// String formats s as a canonical base-10 integer.
func (s StepIndex) String() string {
	return strconv.FormatUint(uint64(s), 10)
}

// FaultSpec is a validated proxy fault schedule specification in w<id>:<site>:<kind> format.
type FaultSpec struct {
	worker    WorkerID
	siteIndex int
	kind      FaultKind
}

// ParseFaultSpec parses either "w<id>:<site>:<kind>" or "<id>:<site>:<kind>".
func ParseFaultSpec(raw string) (FaultSpec, error) {
	parts := strings.Split(raw, ":")
	if len(parts) != 3 {
		return FaultSpec{}, fmt.Errorf("invalid fault spec %q: expected <worker:site:kind>", raw)
	}
	workerRaw := strings.TrimPrefix(parts[0], "w")
	worker, err := ParseWorkerID(workerRaw)
	if err != nil {
		return FaultSpec{}, fmt.Errorf("invalid fault spec %q: %w", raw, err)
	}
	if parts[1] == "" {
		return FaultSpec{}, fmt.Errorf("invalid fault spec %q: site index must not be empty", raw)
	}
	for i := 0; i < len(parts[1]); i++ {
		if parts[1][i] < '0' || parts[1][i] > '9' {
			return FaultSpec{}, fmt.Errorf("invalid fault spec %q: site index must be an unsigned integer", raw)
		}
	}
	siteIndex, err := strconv.Atoi(parts[1])
	if err != nil || siteIndex < 0 {
		return FaultSpec{}, fmt.Errorf("invalid fault spec %q: invalid site index %q", raw, parts[1])
	}
	kind, err := ParseFaultKind(parts[2])
	if err != nil {
		return FaultSpec{}, fmt.Errorf("invalid fault spec %q: %w", raw, err)
	}
	return FaultSpec{worker: worker, siteIndex: siteIndex, kind: kind}, nil
}

// Valid reports whether f holds a valid fault kind.
func (f FaultSpec) Valid() bool { return f.kind.Valid() && f.siteIndex >= 0 }

// String formats f canonically as "w<worker>:<site>:<kind>".
func (f FaultSpec) String() string {
	return fmt.Sprintf("w%d:%d:%s", f.worker, f.siteIndex, f.kind)
}

// ChoiceDecision records one deterministic any() choice decision reported in CLI JSON output.
type ChoiceDecision struct {
	Index     int      `json:"index"`
	Worker    WorkerID `json:"worker"`
	DomainLen int      `json:"domain_len"`
	Value     int      `json:"value"`
}

// ShrunkSummary holds the minimized failure summary attached when --auto-shrink runs.
type ShrunkSummary struct {
	Outcome     string            `json:"outcome"`
	InitialSize int               `json:"initial_size"`
	FinalSize   *int              `json:"final_size,omitempty"`
	Evaluations int               `json:"evaluations"`
	Workers     []WorkerID        `json:"workers,omitempty"`
	Faults      []ScheduledFault  `json:"faults,omitempty"`
	Preemptions []PreemptionPoint `json:"preemptions,omitempty"`
	Choices     []ChoiceDecision  `json:"choices,omitempty"`
}

// Reproduced reports whether auto-shrinking reproduced the failure.
func (s ShrunkSummary) Reproduced() bool { return s.Outcome == "reproduced" }

// NextCommands holds suggested follow-up pgsim CLI commands emitted on failure.
type NextCommands struct {
	Inspect string `json:"inspect"`
	Replay  string `json:"replay"`
	Shrink  string `json:"shrink"`
}

// ScheduledFault identifies one fault targeted at a worker site.
type ScheduledFault struct {
	Worker    WorkerID  `json:"worker"`
	SiteIndex int       `json:"site_index"`
	Kind      FaultKind `json:"kind"`
}

// TriggeredFault holds enriched metadata for a fault that triggered failure.
type TriggeredFault struct {
	Worker         WorkerID        `json:"worker"`
	SiteIndex      int             `json:"site_index"`
	Kind           FaultKind       `json:"kind"`
	SiteKind       SiteKind        `json:"site_kind,omitempty"`
	SQLFingerprint *SQLFingerprint `json:"sql_fingerprint,omitempty"`
	Isolation      IsolationLevel  `json:"isolation,omitempty"`
}

// PreemptionPoint records one forced preemption step and target worker reported by `pgsim shrink`.
type PreemptionPoint struct {
	Step       int      `json:"step"`
	NextWorker WorkerID `json:"next_worker"`
}

// EvolutionInput holds the fuzzer genome reported on failure by `pgsim fuzz`.
type EvolutionInput struct {
	Seed                uint64                 `json:"seed"`
	MaxPreemptions      uint32                 `json:"max_preemptions"`
	YieldBudget         int                    `json:"yield_budget"`
	Faults              []ScheduledFault       `json:"faults"`
	ChoicePrefix        []int                  `json:"choice_prefix"`
	PreemptionOverrides map[StepIndex]WorkerID `json:"preemption_overrides"`
}

// ExploreOptions configures Explore (`pgsim explore`).
type ExploreOptions struct {
	Upstream       string
	Binary         string
	SetupSQL       string
	ResetSQL       string
	TraceOut       string
	MaxChoiceDepth *int
	MaxChoiceRuns  int
	MaxPreemptions *uint32
	MaxDporRuns    int
	MaxSteps       int
	Divergence     ExploreDivergence
	Attribution    AttributionMode
	ClockInitialUs *int64
	ClockStepUs    *uint64
	TLS            TLSOptions
	ExternalFaults []string
	AutoShrink     bool
	Dir            string
	Env            []string
	ExtraArgs      []string
}

// ExploreResult is the parsed JSON envelope returned by `pgsim explore`.
type ExploreResult struct {
	OK                bool             `json:"-"`
	ExitCode          int              `json:"-"`
	SchemaVersion     uint32           `json:"schema_version"`
	Command           string           `json:"command"`
	Outcome           string           `json:"outcome"`
	DurationMS        uint64           `json:"duration_ms"`
	RunsExecuted      int              `json:"runs_executed"`
	PrunedBranches    *int             `json:"pruned_branches,omitempty"`
	DivergedBranches  *int             `json:"diverged_branches,omitempty"`
	RunIndex          *int             `json:"run_index,omitempty"`
	Reason            string           `json:"reason,omitempty"`
	Choices           []ChoiceDecision `json:"choices"`
	TraceOut          string           `json:"trace_out,omitempty"`
	ObservedSiteCount int              `json:"observed_site_count"`
	Deadlocks         [][]WorkerID     `json:"deadlocks"`
	CoverageFeatures  int              `json:"coverage_features"`
	HarnessStdoutTail string           `json:"harness_stdout_tail,omitempty"`
	HarnessStderrTail string           `json:"harness_stderr_tail,omitempty"`
	HarnessExitCode   *int             `json:"harness_exit_code,omitempty"`
	NextCommands      *NextCommands    `json:"next_commands,omitempty"`
	Shrunk            *ShrunkSummary   `json:"shrunk,omitempty"`
	Raw               json.RawMessage  `json:"-"`
}

// SweepOptions configures Sweep (`pgsim sweep`).
type SweepOptions struct {
	Upstream         string
	Binary           string
	SetupSQL         string
	ResetSQL         string
	TraceOut         string
	Seed             *uint64
	MaxPreemptions   *uint32
	YieldBudget      int
	FaultKinds       []FaultKind
	FaultPolicy      FaultPolicy
	Attribution      AttributionMode
	ClockInitialUs   *int64
	ClockStepUs      *uint64
	TLS              TLSOptions
	ExternalFaults   []string
	MaxFaults        *int
	Workers          []WorkerID
	SiteKinds        []SiteKind
	Fingerprints     []SQLFingerprint
	Sampling         SamplingStrategy
	IncludeTxControl bool
	AutoShrink       bool
	Dir              string
	Env              []string
	ExtraArgs        []string
}

// SweepResult is the parsed JSON envelope returned by `pgsim sweep`.
type SweepResult struct {
	OK                bool             `json:"-"`
	ExitCode          int              `json:"-"`
	SchemaVersion     uint32           `json:"schema_version"`
	Command           string           `json:"command"`
	Outcome           string           `json:"outcome"`
	DurationMS        uint64           `json:"duration_ms"`
	FaultsTested      int              `json:"faults_tested"`
	Reason            string           `json:"reason,omitempty"`
	Fault             *ScheduledFault  `json:"fault,omitempty"`
	TriggeredFault    *TriggeredFault  `json:"triggered_fault,omitempty"`
	TraceOut          string           `json:"trace_out,omitempty"`
	ObservedSiteCount int              `json:"observed_site_count"`
	FaultsFired       []ScheduledFault `json:"faults_fired"`
	Deadlocks         [][]WorkerID     `json:"deadlocks"`
	CoverageFeatures  int              `json:"coverage_features"`
	HarnessStdoutTail string           `json:"harness_stdout_tail,omitempty"`
	HarnessStderrTail string           `json:"harness_stderr_tail,omitempty"`
	HarnessExitCode   *int             `json:"harness_exit_code,omitempty"`
	NextCommands      *NextCommands    `json:"next_commands,omitempty"`
	Shrunk            *ShrunkSummary   `json:"shrunk,omitempty"`
	Raw               json.RawMessage  `json:"-"`
}

// FuzzOptions configures Fuzz (`pgsim fuzz`).
type FuzzOptions struct {
	Upstream       string
	Binary         string
	SetupSQL       string
	ResetSQL       string
	TraceOut       string
	Seed           *uint64
	MaxIterations  int
	InitialSeeds   *int
	MaxFaults      *int
	FaultKinds     []FaultKind
	FaultPolicy    FaultPolicy
	Attribution    AttributionMode
	ClockInitialUs *int64
	ClockStepUs    *uint64
	TLS            TLSOptions
	ExternalFaults []string
	MaxPreemptions *uint32
	YieldBudget    int
	AutoShrink     bool
	Dir            string
	Env            []string
	ExtraArgs      []string
}

// FuzzResult is the parsed JSON envelope returned by `pgsim fuzz`.
type FuzzResult struct {
	OK                bool             `json:"-"`
	ExitCode          int              `json:"-"`
	SchemaVersion     uint32           `json:"schema_version"`
	Command           string           `json:"command"`
	Outcome           string           `json:"outcome"`
	DurationMS        uint64           `json:"duration_ms"`
	RunsExecuted      int              `json:"runs_executed"`
	RunsAttempted     int              `json:"runs_attempted"`
	CorpusSize        *int             `json:"corpus_size,omitempty"`
	CoverageFeatures  int              `json:"coverage_features"`
	RunIndex          *int             `json:"run_index,omitempty"`
	Reason            string           `json:"reason,omitempty"`
	Input             *EvolutionInput  `json:"input,omitempty"`
	TraceOut          string           `json:"trace_out,omitempty"`
	ObservedSiteCount int              `json:"observed_site_count"`
	FaultsFired       []ScheduledFault `json:"faults_fired"`
	Deadlocks         [][]WorkerID     `json:"deadlocks"`
	Choices           []ChoiceDecision `json:"choices"`
	HarnessStdoutTail string           `json:"harness_stdout_tail,omitempty"`
	HarnessStderrTail string           `json:"harness_stderr_tail,omitempty"`
	HarnessExitCode   *int             `json:"harness_exit_code,omitempty"`
	NextCommands      *NextCommands    `json:"next_commands,omitempty"`
	Shrunk            *ShrunkSummary   `json:"shrunk,omitempty"`
	Raw               json.RawMessage  `json:"-"`
}

// ShrinkOptions configures Shrink (`pgsim shrink`).
type ShrinkOptions struct {
	Upstream       string
	Binary         string
	SetupSQL       string
	ResetSQL       string
	TraceOut       string
	YieldBudget    int
	FaultPolicy    FaultPolicy
	Attribution    AttributionMode
	ClockInitialUs *int64
	ClockStepUs    *uint64
	TLS            TLSOptions
	ExternalFaults []string
	Dir            string
	Env            []string
	ExtraArgs      []string
}

// ShrinkResult is the parsed JSON envelope returned by `pgsim shrink`.
type ShrinkResult struct {
	OK            bool              `json:"-"`
	ExitCode      int               `json:"-"`
	SchemaVersion uint32            `json:"schema_version"`
	Command       string            `json:"command"`
	Outcome       string            `json:"outcome"`
	DurationMS    uint64            `json:"duration_ms"`
	InitialSize   int               `json:"initial_size"`
	FinalSize     *int              `json:"final_size,omitempty"`
	Evaluations   int               `json:"evaluations"`
	Workers       []WorkerID        `json:"workers,omitempty"`
	Faults        []ScheduledFault  `json:"faults,omitempty"`
	Preemptions   []PreemptionPoint `json:"preemptions,omitempty"`
	Choices       []ChoiceDecision  `json:"choices,omitempty"`
	TraceOut      string            `json:"trace_out,omitempty"`
	NextCommands  *NextCommands     `json:"next_commands,omitempty"`
	Raw           json.RawMessage   `json:"-"`
}

// Reproduced reports whether the trace reproduced (derived from Outcome).
func (r ShrinkResult) Reproduced() bool { return r.Outcome == "reproduced" }

// ReplayOptions configures one-shot Replay (`pgsim replay <trace> -- <cmd>`).
type ReplayOptions struct {
	Upstream       string
	Binary         string
	SetupSQL       string
	ResetSQL       string
	TraceOut       string
	Divergence     DivergenceMode
	FaultPolicy    FaultPolicy
	Attribution    AttributionMode
	ClockInitialUs *int64
	ClockStepUs    *uint64
	TLS            TLSOptions
	ExternalFaults []string
	Dir            string
	Env            []string
	ExtraArgs      []string
}

// ReplayResult is the parsed JSON envelope returned by one-shot `pgsim replay <trace> -- <cmd>`.
type ReplayResult struct {
	OK                bool             `json:"-"`
	ExitCode          int              `json:"-"`
	SchemaVersion     uint32           `json:"schema_version"`
	Command           string           `json:"command"`
	Outcome           string           `json:"outcome"`
	DurationMS        uint64           `json:"duration_ms"`
	Reason            string           `json:"reason,omitempty"`
	ObservedSiteCount int              `json:"observed_site_count"`
	FaultsFired       []ScheduledFault `json:"faults_fired"`
	Deadlocks         [][]WorkerID     `json:"deadlocks"`
	Choices           []ChoiceDecision `json:"choices"`
	CoverageFeatures  int              `json:"coverage_features"`
	HarnessStdoutTail string           `json:"harness_stdout_tail,omitempty"`
	HarnessStderrTail string           `json:"harness_stderr_tail,omitempty"`
	HarnessExitCode   *int             `json:"harness_exit_code,omitempty"`
	TraceOut          string           `json:"trace_out,omitempty"`
	NextCommands      *NextCommands    `json:"next_commands,omitempty"`
	Raw               json.RawMessage  `json:"-"`
}

// VerifyTraceStatus identifies the per-trace outcome reported by `pgsim verify`.
type VerifyTraceStatus string

const (
	// VerifyTraceStatusPassed indicates the trace replayed and the harness exited cleanly.
	VerifyTraceStatusPassed VerifyTraceStatus = "passed"
	// VerifyTraceStatusFailed indicates the trace replayed and the harness exited non-zero.
	VerifyTraceStatusFailed VerifyTraceStatus = "failed"
	// VerifyTraceStatusDiverged indicates execution diverged from the trace under strict divergence mode.
	VerifyTraceStatusDiverged VerifyTraceStatus = "diverged"
	// VerifyTraceStatusError indicates an infrastructure or runtime error prevented replay from completing.
	VerifyTraceStatusError VerifyTraceStatus = "error"
)

// ParseVerifyTraceStatus validates raw as a snake_case VerifyTraceStatus.
func ParseVerifyTraceStatus(raw string) (VerifyTraceStatus, error) {
	s := VerifyTraceStatus(raw)
	if !s.Valid() {
		return "", fmt.Errorf("invalid verify trace status %q", raw)
	}
	return s, nil
}

// Valid reports whether s is a recognized VerifyTraceStatus value.
func (s VerifyTraceStatus) Valid() bool {
	switch s {
	case VerifyTraceStatusPassed,
		VerifyTraceStatusFailed,
		VerifyTraceStatusDiverged,
		VerifyTraceStatusError:
		return true
	default:
		return false
	}
}

// String returns the wire string representation of s.
func (s VerifyTraceStatus) String() string { return string(s) }

// VerifyOptions configures Verify (`pgsim verify <trace-dir> -- <cmd>`).
type VerifyOptions struct {
	Upstream       string
	Binary         string
	SetupSQL       string
	ResetSQL       string
	FaultPolicy    FaultPolicy
	Divergence     DivergenceMode
	Attribution    AttributionMode
	ClockInitialUs *int64
	ClockStepUs    *uint64
	TLS            TLSOptions
	ExternalFaults []string
	FailFast       bool
	Dir            string
	Env            []string
	ExtraArgs      []string
}

// VerifyEntryResult holds the replay outcome for a single trace inside VerifyResult.
type VerifyEntryResult struct {
	Name              string            `json:"name"`
	Path              string            `json:"path"`
	Status            VerifyTraceStatus `json:"status"`
	DurationMS        uint64            `json:"duration_ms"`
	Reason            string            `json:"reason,omitempty"`
	ObservedSiteCount int               `json:"observed_site_count"`
	FaultsFired       []ScheduledFault  `json:"faults_fired"`
	Deadlocks         [][]WorkerID      `json:"deadlocks"`
	Choices           []ChoiceDecision  `json:"choices"`
	CoverageFeatures  int               `json:"coverage_features"`
	HarnessStdoutTail string            `json:"harness_stdout_tail,omitempty"`
	HarnessStderrTail string            `json:"harness_stderr_tail,omitempty"`
	HarnessExitCode   *int              `json:"harness_exit_code,omitempty"`
}

// Passed reports whether this trace entry replayed and passed.
func (r VerifyEntryResult) Passed() bool { return r.Status == VerifyTraceStatusPassed }

// VerifyResult is the parsed JSON envelope returned by `pgsim verify <trace-dir> -- <cmd>`.
type VerifyResult struct {
	OK             bool                `json:"-"`
	ExitCode       int                 `json:"-"`
	SchemaVersion  uint32              `json:"schema_version"`
	Command        string              `json:"command"`
	Outcome        string              `json:"outcome"`
	DurationMS     uint64              `json:"duration_ms"`
	TracesReplayed int                 `json:"traces_replayed"`
	PassedCount    int                 `json:"passed_count"`
	FailedCount    int                 `json:"failed_count"`
	Results        []VerifyEntryResult `json:"results"`
	Raw            json.RawMessage     `json:"-"`
}
