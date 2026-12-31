package pgsim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

// Ptr returns a pointer to v for populating optional struct fields such as MaxDporRuns.
func Ptr[T any](v T) *T { return &v }

// Explore runs `pgsim explore` against command.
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

	stdout, stderr, exitCode, err := runCLICommand(ctx, "explore", opts.Binary, opts.Dir, args, opts.Env)
	if err != nil {
		return ExploreResult{}, err
	}

	return parseExploreResult(stdout, stderr, exitCode)
}

// Sweep runs `pgsim sweep` against command.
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

	stdout, stderr, exitCode, err := runCLICommand(ctx, "sweep", opts.Binary, opts.Dir, args, opts.Env)
	if err != nil {
		return SweepResult{}, err
	}

	return parseSweepResult(stdout, stderr, exitCode)
}

// Fuzz runs `pgsim fuzz` against command.
//
// On domain failure (non-zero exit code with a valid schema_version=1 fuzz JSON payload),
// Fuzz returns (result, nil) with result.OK == false. A non-nil error is returned only
// for invalid options, binary resolution or spawn failures, context cancellation/timeout,
// CLI error envelopes, or invalid JSON output.
func Fuzz(ctx context.Context, command []string, opts FuzzOptions) (FuzzResult, error) {
	args, err := buildFuzzArgs(command, opts)
	if err != nil {
		return FuzzResult{}, err
	}

	stdout, stderr, exitCode, err := runCLICommand(ctx, "fuzz", opts.Binary, opts.Dir, args, opts.Env)
	if err != nil {
		return FuzzResult{}, err
	}

	return parseFuzzResult(stdout, stderr, exitCode)
}

// Shrink runs `pgsim shrink` to minimize the failing .trace v1 file at tracePath.
//
// On non-reproduction (non-zero exit code with a valid schema_version=1 shrink JSON payload
// reporting outcome "not_reproduced"), Shrink returns (result, nil)
// with result.OK == false. A non-nil error is returned only for invalid options, binary
// resolution or spawn failures, context cancellation/timeout, CLI error envelopes, or invalid
// JSON output.
func Shrink(ctx context.Context, tracePath string, command []string, opts ShrinkOptions) (ShrinkResult, error) {
	args, err := buildShrinkArgs(tracePath, command, opts)
	if err != nil {
		return ShrinkResult{}, err
	}

	stdout, stderr, exitCode, err := runCLICommand(ctx, "shrink", opts.Binary, opts.Dir, args, opts.Env)
	if err != nil {
		return ShrinkResult{}, err
	}

	return parseShrinkResult(stdout, stderr, exitCode)
}

// Replay runs one-shot `pgsim replay <trace> -- <cmd>` against the recorded .trace v1 file.
//
// On domain failure (non-zero exit code with a valid schema_version=1 replay JSON payload
// reporting outcome "failed"), Replay returns (result, nil) with result.OK == false. A non-nil
// error is returned only for invalid options, binary resolution or spawn failures, context
// cancellation/timeout, divergence/CLI error envelopes, or invalid JSON output.
func Replay(ctx context.Context, tracePath string, command []string, opts ReplayOptions) (ReplayResult, error) {
	args, err := buildReplayArgs(tracePath, command, opts)
	if err != nil {
		return ReplayResult{}, err
	}

	stdout, stderr, exitCode, err := runCLICommand(ctx, "replay", opts.Binary, opts.Dir, args, opts.Env)
	if err != nil {
		return ReplayResult{}, err
	}

	return parseReplayResult(stdout, stderr, exitCode)
}

type parsedRunnerCommon struct {
	command   NonEmptyCommand
	upstream  Endpoint
	setupSQL  string
	resetSQL  string
	traceOut  string
	extraArgs []string
}

func parseRunnerCommon(subcommand string, command []string, upstream, setupSQL, resetSQL, traceOut string, extraArgs []string) (parsedRunnerCommon, error) {
	parsedCmd, err := ParseNonEmptyCommand(command)
	if err != nil {
		return parsedRunnerCommon{}, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}
	if strings.TrimSpace(upstream) == "" {
		return parsedRunnerCommon{}, fmt.Errorf("pgsim %s: %w: upstream must not be empty", subcommand, ErrInvalidEndpoint)
	}
	parsedUpstream, err := ParseEndpoint(upstream)
	if err != nil {
		return parsedRunnerCommon{}, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}
	if traceOut != "" && strings.TrimSpace(traceOut) == "" {
		return parsedRunnerCommon{}, fmt.Errorf("pgsim %s: trace_out must not be whitespace-only", subcommand)
	}
	for _, extra := range extraArgs {
		if extra == "--" {
			return parsedRunnerCommon{}, fmt.Errorf("pgsim %s: extra_args must not contain \"--\"", subcommand)
		}
	}
	return parsedRunnerCommon{
		command:   parsedCmd,
		upstream:  parsedUpstream,
		setupSQL:  setupSQL,
		resetSQL:  resetSQL,
		traceOut:  traceOut,
		extraArgs: extraArgs,
	}, nil
}

func appendCommonRunnerArgs(args []string, common parsedRunnerCommon) []string {
	if common.setupSQL != "" {
		args = append(args, "--setup-sql", common.setupSQL)
	}
	if common.resetSQL != "" {
		args = append(args, "--reset-sql", common.resetSQL)
	}
	if common.traceOut != "" {
		args = append(args, "--trace-out", common.traceOut)
	}
	args = append(args, common.extraArgs...)
	args = append(args, "--")
	args = append(args, common.command.Args()...)
	return args
}

func validateFaultKinds(subcommand string, kinds []FaultKind) error {
	for _, kind := range kinds {
		if !kind.Valid() {
			return fmt.Errorf("pgsim %s: invalid fault kind %q", subcommand, kind)
		}
	}
	return nil
}

func buildExploreArgs(command []string, opts ExploreOptions) ([]string, error) {
	common, err := parseRunnerCommon("explore", command, opts.Upstream, opts.SetupSQL, opts.ResetSQL, opts.TraceOut, opts.ExtraArgs)
	if err != nil {
		return nil, err
	}
	if opts.MaxChoiceDepth != nil && *opts.MaxChoiceDepth < 0 {
		return nil, fmt.Errorf("pgsim explore: max_choice_depth must be >= 0, got %d", *opts.MaxChoiceDepth)
	}
	if opts.MaxChoiceRuns < 0 {
		return nil, fmt.Errorf("pgsim explore: max_choice_runs must be >= 1, got %d", opts.MaxChoiceRuns)
	}
	if opts.MaxDporRuns < 0 {
		return nil, fmt.Errorf("pgsim explore: max_dpor_runs must be >= 1, got %d", opts.MaxDporRuns)
	}
	if opts.MaxSteps < 0 {
		return nil, fmt.Errorf("pgsim explore: max_steps must be >= 1, got %d", opts.MaxSteps)
	}
	if opts.Divergence != "" && !opts.Divergence.Valid() {
		return nil, fmt.Errorf("pgsim explore: invalid divergence %q: expected %q or %q", opts.Divergence, ExploreDivergenceFailFast, ExploreDivergenceSkipAndContinue)
	}

	args := []string{"explore", "--upstream", common.upstream.String()}
	if opts.MaxChoiceDepth != nil {
		args = append(args, "--max-choice-depth", strconv.Itoa(*opts.MaxChoiceDepth))
	}
	if opts.MaxChoiceRuns > 0 {
		args = append(args, "--max-choice-runs", strconv.Itoa(opts.MaxChoiceRuns))
	}
	if opts.MaxPreemptions != nil {
		args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*opts.MaxPreemptions), 10))
	}
	if opts.MaxDporRuns > 0 {
		args = append(args, "--max-dpor-runs", strconv.Itoa(opts.MaxDporRuns))
	}
	if opts.MaxSteps > 0 {
		args = append(args, "--max-steps", strconv.Itoa(opts.MaxSteps))
	}
	if opts.Divergence != "" {
		args = append(args, "--divergence", opts.Divergence.String())
	}
	if opts.AutoShrink {
		args = append(args, "--auto-shrink")
	}
	return appendCommonRunnerArgs(args, common), nil
}

func buildSweepArgs(command []string, opts SweepOptions) ([]string, error) {
	common, err := parseRunnerCommon("sweep", command, opts.Upstream, opts.SetupSQL, opts.ResetSQL, opts.TraceOut, opts.ExtraArgs)
	if err != nil {
		return nil, err
	}
	if opts.YieldBudget < 0 {
		return nil, fmt.Errorf("pgsim sweep: yield_budget must be >= 1, got %d", opts.YieldBudget)
	}
	if opts.MaxFaults != nil && *opts.MaxFaults < 0 {
		return nil, fmt.Errorf("pgsim sweep: max_faults must be >= 0, got %d", *opts.MaxFaults)
	}
	if opts.FaultPolicy != "" && !opts.FaultPolicy.Valid() {
		return nil, fmt.Errorf("pgsim sweep: invalid fault policy %q: expected %q or %q", opts.FaultPolicy, FaultPolicyStrict, FaultPolicyPermissive)
	}
	if opts.Sampling != "" && !opts.Sampling.Valid() {
		return nil, fmt.Errorf("pgsim sweep: invalid sampling %q: expected %q or %q", opts.Sampling, SamplingUniform, SamplingPrefix)
	}
	if err := validateFaultKinds("sweep", opts.FaultKinds); err != nil {
		return nil, err
	}
	for _, sk := range opts.SiteKinds {
		if !sk.Valid() {
			return nil, fmt.Errorf("pgsim sweep: invalid site kind %q", sk)
		}
	}
	for _, fp := range opts.Fingerprints {
		if !fp.Valid() {
			return nil, fmt.Errorf("pgsim sweep: invalid sql_fingerprint %q: expected 16-char lowercase hex", fp.String())
		}
	}

	args := []string{"sweep", "--upstream", common.upstream.String()}
	if opts.Seed != nil {
		args = append(args, "--seed", strconv.FormatUint(*opts.Seed, 10))
	}
	if opts.MaxPreemptions != nil {
		args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*opts.MaxPreemptions), 10))
	}
	if opts.YieldBudget > 0 {
		args = append(args, "--yield-budget", strconv.Itoa(opts.YieldBudget))
	}
	for _, kind := range opts.FaultKinds {
		args = append(args, "--fault-kind", kind.String())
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
		args = append(args, "--site-kind", siteKind.String())
	}
	for _, fp := range opts.Fingerprints {
		args = append(args, "--fingerprint", fp.String())
	}
	if opts.Sampling != "" {
		args = append(args, "--sampling", opts.Sampling.String())
	}
	if opts.IncludeTxControl {
		args = append(args, "--include-tx-control")
	}
	if opts.AutoShrink {
		args = append(args, "--auto-shrink")
	}
	return appendCommonRunnerArgs(args, common), nil
}

func buildFuzzArgs(command []string, opts FuzzOptions) ([]string, error) {
	common, err := parseRunnerCommon("fuzz", command, opts.Upstream, opts.SetupSQL, opts.ResetSQL, opts.TraceOut, opts.ExtraArgs)
	if err != nil {
		return nil, err
	}
	if opts.MaxIterations < 0 {
		return nil, fmt.Errorf("pgsim fuzz: max_iterations must be >= 1, got %d", opts.MaxIterations)
	}
	if opts.InitialSeeds != nil && *opts.InitialSeeds < 0 {
		return nil, fmt.Errorf("pgsim fuzz: initial_seeds must be >= 0, got %d", *opts.InitialSeeds)
	}
	if opts.MaxFaults != nil && *opts.MaxFaults < 0 {
		return nil, fmt.Errorf("pgsim fuzz: max_faults must be >= 0, got %d", *opts.MaxFaults)
	}
	if opts.FaultPolicy != "" && !opts.FaultPolicy.Valid() {
		return nil, fmt.Errorf("pgsim fuzz: invalid fault policy %q: expected %q or %q", opts.FaultPolicy, FaultPolicyStrict, FaultPolicyPermissive)
	}
	if opts.YieldBudget < 0 {
		return nil, fmt.Errorf("pgsim fuzz: yield_budget must be >= 1, got %d", opts.YieldBudget)
	}
	if err := validateFaultKinds("fuzz", opts.FaultKinds); err != nil {
		return nil, err
	}

	args := []string{"fuzz", "--upstream", common.upstream.String()}
	if opts.Seed != nil {
		args = append(args, "--seed", strconv.FormatUint(*opts.Seed, 10))
	}
	if opts.MaxIterations > 0 {
		args = append(args, "--max-iterations", strconv.Itoa(opts.MaxIterations))
	}
	if opts.InitialSeeds != nil {
		args = append(args, "--initial-seeds", strconv.Itoa(*opts.InitialSeeds))
	}
	if opts.MaxFaults != nil {
		args = append(args, "--max-faults", strconv.Itoa(*opts.MaxFaults))
	}
	for _, kind := range opts.FaultKinds {
		args = append(args, "--fault-kind", kind.String())
	}
	if opts.FaultPolicy != "" {
		args = append(args, "--fault-policy", opts.FaultPolicy.String())
	}
	if opts.MaxPreemptions != nil {
		args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*opts.MaxPreemptions), 10))
	}
	if opts.YieldBudget > 0 {
		args = append(args, "--yield-budget", strconv.Itoa(opts.YieldBudget))
	}
	if opts.AutoShrink {
		args = append(args, "--auto-shrink")
	}
	return appendCommonRunnerArgs(args, common), nil
}

func normalizeTracePathArg(tracePath string) string {
	if strings.HasPrefix(tracePath, "-") {
		return "./" + tracePath
	}
	return tracePath
}

func buildShrinkArgs(tracePath string, command []string, opts ShrinkOptions) ([]string, error) {
	if strings.TrimSpace(tracePath) == "" {
		return nil, errors.New("pgsim shrink: trace_path must not be empty")
	}
	common, err := parseRunnerCommon("shrink", command, opts.Upstream, opts.SetupSQL, opts.ResetSQL, opts.TraceOut, opts.ExtraArgs)
	if err != nil {
		return nil, err
	}
	if opts.YieldBudget < 0 {
		return nil, fmt.Errorf("pgsim shrink: yield_budget must be >= 1, got %d", opts.YieldBudget)
	}
	if opts.FaultPolicy != "" && !opts.FaultPolicy.Valid() {
		return nil, fmt.Errorf("pgsim shrink: invalid fault policy %q: expected %q or %q", opts.FaultPolicy, FaultPolicyStrict, FaultPolicyPermissive)
	}

	args := []string{"shrink", normalizeTracePathArg(tracePath), "--upstream", common.upstream.String()}
	if opts.YieldBudget > 0 {
		args = append(args, "--yield-budget", strconv.Itoa(opts.YieldBudget))
	}
	if opts.FaultPolicy != "" {
		args = append(args, "--fault-policy", opts.FaultPolicy.String())
	}
	return appendCommonRunnerArgs(args, common), nil
}

func buildReplayArgs(tracePath string, command []string, opts ReplayOptions) ([]string, error) {
	if strings.TrimSpace(tracePath) == "" {
		return nil, errors.New("pgsim replay: trace_path must not be empty")
	}
	common, err := parseRunnerCommon("replay", command, opts.Upstream, opts.SetupSQL, opts.ResetSQL, opts.TraceOut, opts.ExtraArgs)
	if err != nil {
		return nil, err
	}
	if opts.Divergence != "" && !opts.Divergence.Valid() {
		return nil, fmt.Errorf("pgsim replay: invalid divergence %q: expected %q or %q", opts.Divergence, DivergenceStrict, DivergenceFallback)
	}
	if opts.FaultPolicy != "" && !opts.FaultPolicy.Valid() {
		return nil, fmt.Errorf("pgsim replay: invalid fault policy %q: expected %q or %q", opts.FaultPolicy, FaultPolicyStrict, FaultPolicyPermissive)
	}

	args := []string{"replay", normalizeTracePathArg(tracePath), "--upstream", common.upstream.String()}
	if opts.Divergence != "" {
		args = append(args, "--divergence", opts.Divergence.String())
	}
	if opts.FaultPolicy != "" {
		args = append(args, "--fault-policy", opts.FaultPolicy.String())
	}
	return appendCommonRunnerArgs(args, common), nil
}

func runCLICommand(ctx context.Context, subcommand, explicitBin, dir string, args, env []string) ([]byte, []byte, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}

	binary, err := ResolveBinary(explicitBin)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}

	cmd := exec.CommandContext(ctx, binary, args...)
	configureCommandProcessGroup(cmd)
	if dir != "" {
		cmd.Dir = dir
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if len(env) > 0 {
		cmd.Env = append(os.Environ(), env...)
	}

	exitCode := 0
	runtime.LockOSThread()
	runErr := cmd.Run()
	runtime.UnlockOSThread()
	if cmd.Process != nil {
		reapProcessGroup(cmd.Process.Pid, defaultTerminateGrace)
	}
	if runErr != nil {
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
