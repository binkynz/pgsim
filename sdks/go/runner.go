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

// Verify runs `pgsim verify <traceDir> -- <cmd>` to replay every `.trace` v1 file in traceDir
// in deterministic filename order.
//
// On domain failure or per-trace divergence/runtime error (non-zero exit code 1 or 3 with a valid
// schema_version=1 verify JSON payload reporting outcome "failed"), Verify returns (result, nil)
// with result.OK == false. A non-nil error is returned only for invalid options, binary resolution
// or spawn failures, context cancellation/timeout, CLI error envelopes (such as exit code 2 for
// missing/empty/malformed trace directories), or invalid JSON output.
func Verify(ctx context.Context, traceDir string, cmd []string, opts VerifyOptions) (VerifyResult, error) {
	args, err := buildVerifyArgs(traceDir, cmd, opts)
	if err != nil {
		return VerifyResult{}, err
	}

	stdout, stderr, exitCode, err := runCLICommand(ctx, "verify", opts.Binary, opts.Dir, args, opts.Env)
	if err != nil {
		return VerifyResult{}, err
	}

	return parseVerifyResult(stdout, stderr, exitCode)
}

type parsedRunnerBase struct {
	command   NonEmptyCommand
	setupSQL  string
	resetSQL  string
	extraArgs []string
}

func parseRunnerBase(subcommand string, command []string, setupSQL, resetSQL string, extraArgs []string) (parsedRunnerBase, error) {
	parsedCmd, err := ParseNonEmptyCommand(command)
	if err != nil {
		return parsedRunnerBase{}, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}
	for _, extra := range extraArgs {
		if extra == "--" {
			return parsedRunnerBase{}, fmt.Errorf("pgsim %s: extra_args must not contain \"--\"", subcommand)
		}
	}
	return parsedRunnerBase{
		command:   parsedCmd,
		setupSQL:  setupSQL,
		resetSQL:  resetSQL,
		extraArgs: extraArgs,
	}, nil
}

type parsedRunnerCommon struct {
	parsedRunnerBase
	upstream Endpoint
	traceOut string
}

func parseRunnerCommon(subcommand string, command []string, upstream, setupSQL, resetSQL, traceOut string, extraArgs []string) (parsedRunnerCommon, error) {
	base, err := parseRunnerBase(subcommand, command, setupSQL, resetSQL, extraArgs)
	if err != nil {
		return parsedRunnerCommon{}, err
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
	return parsedRunnerCommon{
		parsedRunnerBase: base,
		upstream:         parsedUpstream,
		traceOut:         traceOut,
	}, nil
}

func appendSQLAndTailArgs(args []string, base parsedRunnerBase, traceOut string) []string {
	if base.setupSQL != "" {
		args = append(args, "--setup-sql", base.setupSQL)
	}
	if base.resetSQL != "" {
		args = append(args, "--reset-sql", base.resetSQL)
	}
	if traceOut != "" {
		args = append(args, "--trace-out", traceOut)
	}
	args = append(args, base.extraArgs...)
	args = append(args, "--")
	args = append(args, base.command.Args()...)
	return args
}

func appendCommonRunnerArgs(args []string, common parsedRunnerCommon) []string {
	return appendSQLAndTailArgs(args, common.parsedRunnerBase, common.traceOut)
}

func appendReplayPolicyArgs(subcommand string, args []string, divergence DivergenceMode, faultPolicy FaultPolicy) ([]string, error) {
	if divergence != "" && !divergence.Valid() {
		return nil, fmt.Errorf("pgsim %s: invalid divergence %q: expected %q or %q", subcommand, divergence, DivergenceStrict, DivergenceFallback)
	}
	if faultPolicy != "" && !faultPolicy.Valid() {
		return nil, fmt.Errorf("pgsim %s: invalid fault policy %q: expected %q or %q", subcommand, faultPolicy, FaultPolicyStrict, FaultPolicyPermissive)
	}
	if divergence != "" {
		args = append(args, "--divergence", divergence.String())
	}
	if faultPolicy != "" {
		args = append(args, "--fault-policy", faultPolicy.String())
	}
	return args, nil
}

func appendAttributionArg(subcommand string, args []string, mode AttributionMode) ([]string, error) {
	if mode == "" {
		return args, nil
	}
	if !mode.Valid() {
		return nil, fmt.Errorf("pgsim %s: invalid attribution mode %q: expected %q, %q, or %q", subcommand, mode, AttributionModeExplicit, AttributionModeDynamicSession, AttributionModeAutoAssign)
	}
	return append(args, "--attribution", mode.String()), nil
}

func appendClockArgs(subcommand string, args []string, clockInitialUs *int64, clockStepUs *uint64) ([]string, error) {
	if clockInitialUs != nil {
		if err := validateSimTimestampMicros(*clockInitialUs); err != nil {
			return nil, fmt.Errorf("pgsim %s: %w", subcommand, err)
		}
		args = append(args, "--clock-initial-us", strconv.FormatInt(*clockInitialUs, 10))
	}
	if clockStepUs != nil {
		args = append(args, "--clock-step-us", strconv.FormatUint(*clockStepUs, 10))
	}
	return args, nil
}

func appendTLSArgs(subcommand string, args []string, opts TLSOptions) ([]string, error) {
	parsed, err := opts.parse()
	if err != nil {
		return nil, fmt.Errorf("pgsim %s: %w", subcommand, err)
	}
	return parsed.appendArgs(args), nil
}

func parseExternalFaultSpecs(subcommand string, faults []string) ([]ExternalFaultSpec, error) {
	parsed := make([]ExternalFaultSpec, 0, len(faults))
	for _, raw := range faults {
		spec, err := ParseExternalFaultSpec(raw)
		if err != nil {
			return nil, fmt.Errorf("pgsim %s: %w", subcommand, err)
		}
		parsed = append(parsed, spec)
	}
	return parsed, nil
}

func appendExternalFaultArgs(subcommand string, args []string, faults []string) ([]string, error) {
	parsed, err := parseExternalFaultSpecs(subcommand, faults)
	if err != nil {
		return nil, err
	}
	for _, spec := range parsed {
		args = append(args, "--external-fault", spec.String())
	}
	return args, nil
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
	args, err = appendAttributionArg("explore", args, opts.Attribution)
	if err != nil {
		return nil, err
	}
	args, err = appendClockArgs("explore", args, opts.ClockInitialUs, opts.ClockStepUs)
	if err != nil {
		return nil, err
	}
	args, err = appendTLSArgs("explore", args, opts.TLS)
	if err != nil {
		return nil, err
	}
	args, err = appendExternalFaultArgs("explore", args, opts.ExternalFaults)
	if err != nil {
		return nil, err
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
	args, err = appendAttributionArg("sweep", args, opts.Attribution)
	if err != nil {
		return nil, err
	}
	args, err = appendClockArgs("sweep", args, opts.ClockInitialUs, opts.ClockStepUs)
	if err != nil {
		return nil, err
	}
	args, err = appendTLSArgs("sweep", args, opts.TLS)
	if err != nil {
		return nil, err
	}
	args, err = appendExternalFaultArgs("sweep", args, opts.ExternalFaults)
	if err != nil {
		return nil, err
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
	args, err = appendAttributionArg("fuzz", args, opts.Attribution)
	if err != nil {
		return nil, err
	}
	args, err = appendClockArgs("fuzz", args, opts.ClockInitialUs, opts.ClockStepUs)
	if err != nil {
		return nil, err
	}
	args, err = appendTLSArgs("fuzz", args, opts.TLS)
	if err != nil {
		return nil, err
	}
	args, err = appendExternalFaultArgs("fuzz", args, opts.ExternalFaults)
	if err != nil {
		return nil, err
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
	args, err = appendAttributionArg("shrink", args, opts.Attribution)
	if err != nil {
		return nil, err
	}
	args, err = appendClockArgs("shrink", args, opts.ClockInitialUs, opts.ClockStepUs)
	if err != nil {
		return nil, err
	}
	args, err = appendTLSArgs("shrink", args, opts.TLS)
	if err != nil {
		return nil, err
	}
	args, err = appendExternalFaultArgs("shrink", args, opts.ExternalFaults)
	if err != nil {
		return nil, err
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

	args := []string{"replay", normalizeTracePathArg(tracePath), "--upstream", common.upstream.String()}
	args, err = appendReplayPolicyArgs("replay", args, opts.Divergence, opts.FaultPolicy)
	if err != nil {
		return nil, err
	}
	args, err = appendAttributionArg("replay", args, opts.Attribution)
	if err != nil {
		return nil, err
	}
	args, err = appendClockArgs("replay", args, opts.ClockInitialUs, opts.ClockStepUs)
	if err != nil {
		return nil, err
	}
	args, err = appendTLSArgs("replay", args, opts.TLS)
	if err != nil {
		return nil, err
	}
	args, err = appendExternalFaultArgs("replay", args, opts.ExternalFaults)
	if err != nil {
		return nil, err
	}
	return appendCommonRunnerArgs(args, common), nil
}

func buildVerifyArgs(traceDir string, command []string, opts VerifyOptions) ([]string, error) {
	if strings.TrimSpace(traceDir) == "" {
		return nil, errors.New("pgsim verify: trace_dir must not be empty")
	}
	base, err := parseRunnerBase("verify", command, opts.SetupSQL, opts.ResetSQL, opts.ExtraArgs)
	if err != nil {
		return nil, err
	}

	args := []string{"verify", normalizeTracePathArg(traceDir)}
	if opts.Upstream != "" {
		parsedUpstream, err := ParseEndpoint(opts.Upstream)
		if err != nil {
			return nil, fmt.Errorf("pgsim verify: %w", err)
		}
		args = append(args, "--upstream", parsedUpstream.String())
	}
	args, err = appendReplayPolicyArgs("verify", args, opts.Divergence, opts.FaultPolicy)
	if err != nil {
		return nil, err
	}
	args, err = appendAttributionArg("verify", args, opts.Attribution)
	if err != nil {
		return nil, err
	}
	args, err = appendClockArgs("verify", args, opts.ClockInitialUs, opts.ClockStepUs)
	if err != nil {
		return nil, err
	}
	args, err = appendTLSArgs("verify", args, opts.TLS)
	if err != nil {
		return nil, err
	}
	args, err = appendExternalFaultArgs("verify", args, opts.ExternalFaults)
	if err != nil {
		return nil, err
	}
	if opts.FailFast {
		args = append(args, "--fail-fast")
	}
	return appendSQLAndTailArgs(args, base, ""), nil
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
