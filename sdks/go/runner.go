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
)

// ChoiceDecision records one deterministic any() choice decision reported in CLI JSON output.
type ChoiceDecision struct {
	Index  int      `json:"index"`
	Worker WorkerID `json:"worker"`
	Domain int      `json:"domain"`
	Value  int      `json:"value"`
}

// NextCommands holds suggested follow-up pgsim CLI commands emitted on failure.
type NextCommands struct {
	Inspect string `json:"inspect"`
	Replay  string `json:"replay"`
	Shrink  string `json:"shrink"`
}

// ScheduledFault identifies one fault targeted at a worker site.
type ScheduledFault struct {
	Worker    WorkerID `json:"worker"`
	SiteIndex int      `json:"site_index"`
	Kind      string   `json:"kind"`
}

// TriggeredFault holds enriched metadata for a fault that triggered failure.
type TriggeredFault struct {
	Worker         WorkerID `json:"worker"`
	SiteIndex      int      `json:"site_index"`
	Kind           string   `json:"kind"`
	SiteKind       string   `json:"site_kind,omitempty"`
	SQLFingerprint *uint64  `json:"sql_fingerprint,omitempty"`
	Isolation      string   `json:"isolation,omitempty"`
}

// ExploreOptions configures Explore (`pgsim explore --json`).
type ExploreOptions struct {
	Upstream       string
	Binary         string
	ResetSQL       string
	TraceOut       string
	MaxChoiceDepth *int
	MaxChoiceRuns  *int
	MaxPreemptions *uint32
	MaxDporRuns    *int
	MaxSteps       *int
	Env            []string
	ExtraArgs      []string
}

// ExploreResult is the parsed JSON envelope returned by `pgsim explore --json`.
type ExploreResult struct {
	OK                bool             `json:"-"`
	ExitCode          int              `json:"-"`
	SchemaVersion     uint32           `json:"schema_version"`
	Command           string           `json:"command"`
	Outcome           string           `json:"outcome"`
	Status            string           `json:"status"`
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
	Raw               json.RawMessage  `json:"-"`
}

// SweepOptions configures Sweep (`pgsim sweep --json`).
type SweepOptions struct {
	Upstream         string
	Binary           string
	ResetSQL         string
	TraceOut         string
	Seed             *uint64
	MaxPreemptions   *uint32
	YieldBudget      *int
	FaultKinds       []string
	FaultPolicy      FaultPolicy
	MaxFaults        *int
	Workers          []WorkerID
	SiteKinds        []string
	Fingerprints     []string
	Sampling         string
	IncludeTxControl bool
	Env              []string
	ExtraArgs        []string
}

// SweepResult is the parsed JSON envelope returned by `pgsim sweep --json`.
type SweepResult struct {
	OK                bool             `json:"-"`
	ExitCode          int              `json:"-"`
	SchemaVersion     uint32           `json:"schema_version"`
	Command           string           `json:"command"`
	Outcome           string           `json:"outcome"`
	Status            string           `json:"status"`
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
	Raw               json.RawMessage  `json:"-"`
}

// Explore runs `pgsim explore --json` against command.
//
// On domain failure (non-zero exit code with a valid schema_version=1 explore JSON payload),
// Explore returns (result, nil) with result.OK == false. A non-nil error is returned only
// for invalid options, binary resolution or spawn failures, context cancellation/timeout,
// CLI error envelopes, or invalid JSON output.
func Explore(ctx context.Context, command []string, opts ExploreOptions) (ExploreResult, error) {
	args, err := buildExploreArgs(command, opts)
	if err != nil {
		return ExploreResult{}, err
	}

	stdout, stderr, exitCode, err := runCLICommand(ctx, "explore", opts.Binary, args, opts.Env)
	if err != nil {
		return ExploreResult{}, err
	}

	return parseExploreResult(stdout, stderr, exitCode)
}

// Sweep runs `pgsim sweep --json` against command.
//
// On domain failure (non-zero exit code with a valid schema_version=1 sweep JSON payload),
// Sweep returns (result, nil) with result.OK == false. A non-nil error is returned only
// for invalid options, binary resolution or spawn failures, context cancellation/timeout,
// CLI error envelopes, or invalid JSON output.
func Sweep(ctx context.Context, command []string, opts SweepOptions) (SweepResult, error) {
	args, err := buildSweepArgs(command, opts)
	if err != nil {
		return SweepResult{}, err
	}

	stdout, stderr, exitCode, err := runCLICommand(ctx, "sweep", opts.Binary, args, opts.Env)
	if err != nil {
		return SweepResult{}, err
	}

	return parseSweepResult(stdout, stderr, exitCode)
}

func buildExploreArgs(command []string, opts ExploreOptions) ([]string, error) {
	if len(command) == 0 {
		return nil, errors.New("pgsim explore: command must not be empty")
	}
	if strings.TrimSpace(opts.Upstream) == "" {
		return nil, fmt.Errorf("pgsim explore: %w: upstream must not be empty", ErrInvalidEndpoint)
	}
	if _, err := ParseEndpoint(opts.Upstream); err != nil {
		return nil, fmt.Errorf("pgsim explore: %w", err)
	}
	if opts.MaxChoiceDepth != nil && *opts.MaxChoiceDepth < 0 {
		return nil, fmt.Errorf("pgsim explore: max_choice_depth must be >= 0, got %d", *opts.MaxChoiceDepth)
	}
	if opts.MaxChoiceRuns != nil && *opts.MaxChoiceRuns < 1 {
		return nil, fmt.Errorf("pgsim explore: max_choice_runs must be >= 1, got %d", *opts.MaxChoiceRuns)
	}
	if opts.MaxDporRuns != nil && *opts.MaxDporRuns < 1 {
		return nil, fmt.Errorf("pgsim explore: max_dpor_runs must be >= 1, got %d", *opts.MaxDporRuns)
	}
	if opts.MaxSteps != nil && *opts.MaxSteps < 1 {
		return nil, fmt.Errorf("pgsim explore: max_steps must be >= 1, got %d", *opts.MaxSteps)
	}
	for _, extra := range opts.ExtraArgs {
		if extra == "--" {
			return nil, errors.New("pgsim explore: extra_args must not contain \"--\"")
		}
	}

	args := []string{"explore", "--upstream", opts.Upstream}
	if opts.ResetSQL != "" {
		args = append(args, "--reset-sql", opts.ResetSQL)
	}
	if opts.TraceOut != "" {
		args = append(args, "--trace-out", opts.TraceOut)
	}
	if opts.MaxChoiceDepth != nil {
		args = append(args, "--max-choice-depth", strconv.Itoa(*opts.MaxChoiceDepth))
	}
	if opts.MaxChoiceRuns != nil {
		args = append(args, "--max-choice-runs", strconv.Itoa(*opts.MaxChoiceRuns))
	}
	if opts.MaxPreemptions != nil {
		args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*opts.MaxPreemptions), 10))
	}
	if opts.MaxDporRuns != nil {
		args = append(args, "--max-dpor-runs", strconv.Itoa(*opts.MaxDporRuns))
	}
	if opts.MaxSteps != nil {
		args = append(args, "--max-steps", strconv.Itoa(*opts.MaxSteps))
	}
	args = append(args, opts.ExtraArgs...)
	args = append(args, "--json", "--")
	args = append(args, command...)
	return args, nil
}

func buildSweepArgs(command []string, opts SweepOptions) ([]string, error) {
	if len(command) == 0 {
		return nil, errors.New("pgsim sweep: command must not be empty")
	}
	if strings.TrimSpace(opts.Upstream) == "" {
		return nil, fmt.Errorf("pgsim sweep: %w: upstream must not be empty", ErrInvalidEndpoint)
	}
	if _, err := ParseEndpoint(opts.Upstream); err != nil {
		return nil, fmt.Errorf("pgsim sweep: %w", err)
	}
	if opts.YieldBudget != nil && *opts.YieldBudget < 1 {
		return nil, fmt.Errorf("pgsim sweep: yield_budget must be >= 1, got %d", *opts.YieldBudget)
	}
	if opts.MaxFaults != nil && *opts.MaxFaults < 0 {
		return nil, fmt.Errorf("pgsim sweep: max_faults must be >= 0, got %d", *opts.MaxFaults)
	}
	if opts.FaultPolicy != "" && !opts.FaultPolicy.Valid() {
		return nil, fmt.Errorf("pgsim sweep: invalid fault policy %q: expected %q or %q", opts.FaultPolicy, FaultPolicyStrict, FaultPolicyPermissive)
	}
	if opts.Sampling != "" && opts.Sampling != "uniform" && opts.Sampling != "prefix" {
		return nil, fmt.Errorf("pgsim sweep: invalid sampling %q: expected \"uniform\" or \"prefix\"", opts.Sampling)
	}
	for _, extra := range opts.ExtraArgs {
		if extra == "--" {
			return nil, errors.New("pgsim sweep: extra_args must not contain \"--\"")
		}
	}

	args := []string{"sweep", "--upstream", opts.Upstream}
	if opts.Seed != nil {
		args = append(args, "--seed", strconv.FormatUint(*opts.Seed, 10))
	}
	if opts.MaxPreemptions != nil {
		args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*opts.MaxPreemptions), 10))
	}
	if opts.YieldBudget != nil {
		args = append(args, "--yield-budget", strconv.Itoa(*opts.YieldBudget))
	}
	for _, kind := range opts.FaultKinds {
		args = append(args, "--fault-kind", kind)
	}
	if opts.FaultPolicy != "" {
		args = append(args, "--fault-policy", opts.FaultPolicy.String())
	}
	if opts.MaxFaults != nil {
		args = append(args, "--max-faults", strconv.Itoa(*opts.MaxFaults))
	}
	for _, id := range opts.Workers {
		args = append(args, "--worker", id.String())
	}
	for _, siteKind := range opts.SiteKinds {
		args = append(args, "--site-kind", siteKind)
	}
	for _, fp := range opts.Fingerprints {
		args = append(args, "--fingerprint", fp)
	}
	if opts.Sampling != "" {
		args = append(args, "--sampling", opts.Sampling)
	}
	if opts.IncludeTxControl {
		args = append(args, "--include-tx-control")
	}
	if opts.ResetSQL != "" {
		args = append(args, "--reset-sql", opts.ResetSQL)
	}
	if opts.TraceOut != "" {
		args = append(args, "--trace-out", opts.TraceOut)
	}
	args = append(args, opts.ExtraArgs...)
	args = append(args, "--json", "--")
	args = append(args, command...)
	return args, nil
}

func runCLICommand(ctx context.Context, subcommand, explicitBin string, args, env []string) ([]byte, []byte, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}

	binary, err := ResolveBinary(explicitBin)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}

	cmd := exec.CommandContext(ctx, binary, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if len(env) > 0 {
		cmd.Env = append(os.Environ(), env...)
	}

	exitCode := 0
	if runErr := cmd.Run(); runErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, nil, 0, fmt.Errorf("pgsim %s: %w", subcommand, ctxErr)
		}
		var ee *exec.ExitError
		if !errors.As(runErr, &ee) {
			return nil, nil, 0, fmt.Errorf("pgsim %s: %w", subcommand, runErr)
		}
		exitCode = ee.ExitCode()
	}

	return stdout.Bytes(), stderr.Bytes(), exitCode, nil
}

func checkCLIEnvelope(subcommand string, stdout, stderr []byte, exitCode int) ([]byte, error) {
	trimmed := bytes.TrimSpace(stdout)
	if len(trimmed) == 0 {
		detail := strings.TrimSpace(string(stderr))
		if detail != "" {
			return nil, fmt.Errorf("pgsim %s: empty JSON stdout (exit %d): %s", subcommand, exitCode, detail)
		}
		return nil, fmt.Errorf("pgsim %s: empty JSON stdout (exit %d)", subcommand, exitCode)
	}

	var head struct {
		SchemaVersion *uint32 `json:"schema_version"`
		Command       *string `json:"command"`
		Outcome       *string `json:"outcome"`
		Error         *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(trimmed, &head); err != nil {
		detail := strings.TrimSpace(string(stderr))
		if detail != "" {
			return nil, fmt.Errorf("pgsim %s: invalid JSON stdout (exit %d): %w: %s", subcommand, exitCode, err, detail)
		}
		return nil, fmt.Errorf("pgsim %s: invalid JSON stdout (exit %d): %w", subcommand, exitCode, err)
	}
	if head.SchemaVersion == nil || *head.SchemaVersion != CLISchemaVersion {
		return nil, fmt.Errorf("pgsim %s: missing or unsupported schema_version (expected %d)", subcommand, CLISchemaVersion)
	}
	if head.Command == nil || *head.Command != subcommand {
		return nil, fmt.Errorf("pgsim %s: unexpected command field in JSON output", subcommand)
	}
	if head.Outcome == nil || *head.Outcome == "" {
		return nil, fmt.Errorf("pgsim %s: missing outcome field in JSON output", subcommand)
	}
	if *head.Outcome == "error" {
		if head.Error != nil && head.Error.Code != "" {
			if head.Error.Message != "" {
				return nil, fmt.Errorf("pgsim %s error (%s): %s", subcommand, head.Error.Code, head.Error.Message)
			}
			return nil, fmt.Errorf("pgsim %s error (%s)", subcommand, head.Error.Code)
		}
		return nil, fmt.Errorf("pgsim %s returned error envelope (exit %d)", subcommand, exitCode)
	}

	return trimmed, nil
}

func parseExploreResult(stdout, stderr []byte, exitCode int) (ExploreResult, error) {
	trimmed, err := checkCLIEnvelope("explore", stdout, stderr, exitCode)
	if err != nil {
		return ExploreResult{}, err
	}

	var res ExploreResult
	if err := json.Unmarshal(trimmed, &res); err != nil {
		return ExploreResult{}, fmt.Errorf("pgsim explore: decode result: %w", err)
	}
	if res.Status != "all_passed" && res.Status != "failure_found" {
		return ExploreResult{}, fmt.Errorf("pgsim explore: unexpected status %q", res.Status)
	}
	res.ExitCode = exitCode
	res.OK = exitCode == 0 && res.Status == "all_passed"
	res.Raw = bytes.Clone(trimmed)
	return res, nil
}

func parseSweepResult(stdout, stderr []byte, exitCode int) (SweepResult, error) {
	trimmed, err := checkCLIEnvelope("sweep", stdout, stderr, exitCode)
	if err != nil {
		return SweepResult{}, err
	}

	var res SweepResult
	if err := json.Unmarshal(trimmed, &res); err != nil {
		return SweepResult{}, fmt.Errorf("pgsim sweep: decode result: %w", err)
	}
	if res.Status != "all_passed" && res.Status != "baseline_failed" && res.Status != "failure_found" {
		return SweepResult{}, fmt.Errorf("pgsim sweep: unexpected status %q", res.Status)
	}
	res.ExitCode = exitCode
	res.OK = exitCode == 0 && res.Status == "all_passed"
	res.Raw = bytes.Clone(trimmed)
	return res, nil
}
