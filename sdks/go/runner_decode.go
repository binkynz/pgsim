package pgsim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

var (
	scheduledFaultKeys  = map[string]struct{}{"worker": {}, "site_index": {}, "kind": {}}
	triggeredFaultKeys  = map[string]struct{}{"worker": {}, "site_index": {}, "kind": {}, "site_kind": {}, "sql_fingerprint": {}, "isolation": {}}
	choiceDecisionKeys      = map[string]struct{}{"index": {}, "worker": {}, "domain_len": {}, "value": {}}
	preemptionPointKeys     = map[string]struct{}{"step": {}, "next_worker": {}}
	nextCommandsKeys        = map[string]struct{}{"inspect": {}, "replay": {}, "shrink": {}}
	shrunkReproducedKeys    = map[string]struct{}{"outcome": {}, "initial_size": {}, "final_size": {}, "evaluations": {}, "workers": {}, "faults": {}, "preemptions": {}, "choices": {}}
	shrunkNotReproducedKeys = map[string]struct{}{"outcome": {}, "initial_size": {}, "evaluations": {}}
	evolutionInputKeys      = map[string]struct{}{"seed": {}, "max_preemptions": {}, "yield_budget": {}, "faults": {}, "choice_prefix": {}, "preemption_overrides": {}}
	verifyEntryKeys         = map[string]struct{}{"name": {}, "path": {}, "status": {}, "duration_ms": {}, "reason": {}, "observed_site_count": {}, "faults_fired": {}, "deadlocks": {}, "choices": {}, "coverage_features": {}, "harness_stdout_tail": {}, "harness_stderr_tail": {}, "harness_exit_code": {}}
)

func checkCLIEnvelope(subcommand string, stdout, stderr []byte, exitCode int) (map[string]json.RawMessage, []byte, string, uint64, error) {
	trimmed := bytes.TrimSpace(stdout)
	if len(trimmed) == 0 {
		detail := strings.TrimSpace(string(stderr))
		if detail != "" {
			return nil, nil, "", 0, fmt.Errorf("pgsim %s: empty JSON stdout (exit %d): %s", subcommand, exitCode, detail)
		}
		return nil, nil, "", 0, fmt.Errorf("pgsim %s: empty JSON stdout (exit %d)", subcommand, exitCode)
	}

	fields, err := parseStrictObjectMap(trimmed, "pgsim "+subcommand)
	if err != nil {
		detail := strings.TrimSpace(string(stderr))
		if detail != "" {
			return nil, nil, "", 0, fmt.Errorf("pgsim %s: invalid JSON stdout (exit %d): %w: %s", subcommand, exitCode, err, detail)
		}
		return nil, nil, "", 0, fmt.Errorf("pgsim %s: invalid JSON stdout (exit %d): %w", subcommand, exitCode, err)
	}

	schemaVersion, err := reqUint32(fields, "schema_version", "pgsim "+subcommand)
	if err != nil {
		return nil, nil, "", 0, fmt.Errorf("pgsim %s: missing or invalid schema_version (expected %d): %w", subcommand, CLISchemaVersion, err)
	}
	if schemaVersion != CLISchemaVersion {
		verErr := &ProtocolVersionError{
			ServerVersion:   schemaVersion,
			ExpectedVersion: CLISchemaVersion,
			Source:          "cli " + subcommand,
		}
		return nil, nil, "", 0, fmt.Errorf("pgsim %s: %w", subcommand, verErr)
	}
	command, err := reqString(fields, "command", "pgsim "+subcommand, true)
	if err != nil || command != subcommand {
		return nil, nil, "", 0, fmt.Errorf("pgsim %s: unexpected command field in JSON output", subcommand)
	}
	outcome, err := reqString(fields, "outcome", "pgsim "+subcommand, true)
	if err != nil {
		return nil, nil, "", 0, fmt.Errorf("pgsim %s: missing outcome field in JSON output", subcommand)
	}
	if outcome == "error" {
		var errBody struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if rawErr, ok := fields["error"]; ok && json.Unmarshal(rawErr, &errBody) == nil && errBody.Code != "" {
			if errBody.Message != "" {
				return nil, nil, "", 0, fmt.Errorf("pgsim %s error (%s): %s", subcommand, errBody.Code, errBody.Message)
			}
			return nil, nil, "", 0, fmt.Errorf("pgsim %s error (%s)", subcommand, errBody.Code)
		}
		return nil, nil, "", 0, fmt.Errorf("pgsim %s returned error envelope (exit %d)", subcommand, exitCode)
	}
	durationMS, err := reqUint64(fields, "duration_ms", "pgsim "+subcommand)
	if err != nil {
		return nil, nil, "", 0, err
	}
	rawData, err := reqField(fields, "data", "pgsim "+subcommand)
	if err != nil {
		return nil, nil, "", 0, err
	}
	dataFields, err := parseStrictObjectMap(rawData, "pgsim "+subcommand+".data")
	if err != nil {
		return nil, nil, "", 0, err
	}

	return dataFields, trimmed, outcome, durationMS, nil
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func parseStrictObjectMap(raw json.RawMessage, context string) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("%s: expected JSON object", context)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return nil, fmt.Errorf("%s: invalid JSON object: %w", context, err)
	}
	return fields, nil
}

func reqField(fields map[string]json.RawMessage, key, context string) (json.RawMessage, error) {
	raw, ok := fields[key]
	if !ok {
		return nil, fmt.Errorf("%s: missing required field %q", context, key)
	}
	if isJSONNull(raw) {
		return nil, fmt.Errorf("%s: field %q must not be null", context, key)
	}
	return raw, nil
}

func reqUint64(fields map[string]json.RawMessage, key, context string) (uint64, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return 0, err
	}
	var v uint64
	if err := json.Unmarshal(raw, &v); err != nil {
		return 0, fmt.Errorf("%s: field %q must be a non-negative integer", context, key)
	}
	return v, nil
}

func reqUint32(fields map[string]json.RawMessage, key, context string) (uint32, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return 0, err
	}
	var v uint32
	if err := json.Unmarshal(raw, &v); err != nil {
		return 0, fmt.Errorf("%s: field %q must be a u32 integer", context, key)
	}
	return v, nil
}

func reqMinInt(fields map[string]json.RawMessage, key, context string, minimum int) (int, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return 0, err
	}
	var v int
	if err := json.Unmarshal(raw, &v); err != nil || v < minimum {
		return 0, fmt.Errorf("%s: field %q must be an integer >= %d", context, key, minimum)
	}
	return v, nil
}

func optMinInt(fields map[string]json.RawMessage, key, context string, minimum int) (*int, error) {
	raw, ok := fields[key]
	if !ok {
		return nil, nil
	}
	if isJSONNull(raw) {
		return nil, fmt.Errorf("%s: field %q must not be null", context, key)
	}
	var v int
	if err := json.Unmarshal(raw, &v); err != nil || v < minimum {
		return nil, fmt.Errorf("%s: field %q must be an integer >= %d", context, key, minimum)
	}
	return &v, nil
}

func optInt32(fields map[string]json.RawMessage, key, context string) (*int, error) {
	raw, ok := fields[key]
	if !ok {
		return nil, nil
	}
	if isJSONNull(raw) {
		return nil, fmt.Errorf("%s: field %q must not be null", context, key)
	}
	var v int32
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("%s: field %q must be an int32 integer", context, key)
	}
	out := int(v)
	return &out, nil
}

func reqString(fields map[string]json.RawMessage, key, context string, nonEmpty bool) (string, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return "", err
	}
	var v string
	if err := json.Unmarshal(raw, &v); err != nil || (nonEmpty && v == "") {
		if nonEmpty {
			return "", fmt.Errorf("%s: field %q must be a non-empty string", context, key)
		}
		return "", fmt.Errorf("%s: field %q must be a string", context, key)
	}
	return v, nil
}

func reqNonBlankString(fields map[string]json.RawMessage, key, context string) (string, error) {
	v, err := reqString(fields, key, context, true)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(v) == "" {
		return "", fmt.Errorf("%s: field %q must not be blank", context, key)
	}
	return v, nil
}

func optString(fields map[string]json.RawMessage, key, context string) (string, bool, error) {
	raw, ok := fields[key]
	if !ok {
		return "", false, nil
	}
	if isJSONNull(raw) {
		return "", false, fmt.Errorf("%s: field %q must not be null", context, key)
	}
	var v string
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", false, fmt.Errorf("%s: field %q must be a string", context, key)
	}
	return v, true, nil
}

func reqParsed[T any](fields map[string]json.RawMessage, key, context string, parse func(string) (T, error)) (T, error) {
	var zero T
	raw, err := reqString(fields, key, context, true)
	if err != nil {
		return zero, err
	}
	parsed, err := parse(raw)
	if err != nil {
		return zero, fmt.Errorf("%s: %w", context, err)
	}
	return parsed, nil
}

func optParsed[T any](fields map[string]json.RawMessage, key, context string, parse func(string) (T, error)) (T, bool, error) {
	var zero T
	raw, ok, err := optString(fields, key, context)
	if err != nil || !ok {
		return zero, false, err
	}
	parsed, err := parse(raw)
	if err != nil {
		return zero, false, fmt.Errorf("%s: %w", context, err)
	}
	return parsed, true, nil
}

func parseStrictArray(raw json.RawMessage, context string) ([]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, fmt.Errorf("%s: expected JSON array", context)
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, fmt.Errorf("%s: invalid JSON array: %w", context, err)
	}
	return items, nil
}

func parseScheduledFault(raw json.RawMessage, context string) (ScheduledFault, error) {
	fields, err := parseStrictObjectMap(raw, context)
	if err != nil {
		return ScheduledFault{}, err
	}
	if err := validateAllowedMapKeys(fields, scheduledFaultKeys, context); err != nil {
		return ScheduledFault{}, err
	}
	worker, err := reqUint32(fields, "worker", context)
	if err != nil {
		return ScheduledFault{}, err
	}
	siteIndex, err := reqMinInt(fields, "site_index", context, 0)
	if err != nil {
		return ScheduledFault{}, err
	}
	kind, err := reqParsed(fields, "kind", context, ParseFaultKind)
	if err != nil {
		return ScheduledFault{}, err
	}
	return ScheduledFault{Worker: WorkerID(worker), SiteIndex: siteIndex, Kind: kind}, nil
}

func parseScheduledFaultArray(fields map[string]json.RawMessage, key, context string) ([]ScheduledFault, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return nil, err
	}
	items, err := parseStrictArray(raw, context+"."+key)
	if err != nil {
		return nil, err
	}
	out := make([]ScheduledFault, 0, len(items))
	for i, item := range items {
		f, err := parseScheduledFault(item, fmt.Sprintf("%s.%s[%d]", context, key, i))
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

func parseTriggeredFault(raw json.RawMessage, context string) (*TriggeredFault, error) {
	fields, err := parseStrictObjectMap(raw, context)
	if err != nil {
		return nil, err
	}
	if err := validateAllowedMapKeys(fields, triggeredFaultKeys, context); err != nil {
		return nil, err
	}
	worker, err := reqUint32(fields, "worker", context)
	if err != nil {
		return nil, err
	}
	siteIndex, err := reqMinInt(fields, "site_index", context, 0)
	if err != nil {
		return nil, err
	}
	kind, err := reqParsed(fields, "kind", context, ParseFaultKind)
	if err != nil {
		return nil, err
	}
	siteKind, _, err := optParsed(fields, "site_kind", context, ParseSiteKind)
	if err != nil {
		return nil, err
	}
	var sqlFP *SQLFingerprint
	if fp, ok, err := optParsed(fields, "sql_fingerprint", context, ParseSQLFingerprint); err != nil {
		return nil, err
	} else if ok {
		fpCopy := fp
		sqlFP = &fpCopy
	}
	isolation, _, err := optParsed(fields, "isolation", context, ParseIsolationLevel)
	if err != nil {
		return nil, err
	}
	return &TriggeredFault{
		Worker:         WorkerID(worker),
		SiteIndex:      siteIndex,
		Kind:           kind,
		SiteKind:       siteKind,
		SQLFingerprint: sqlFP,
		Isolation:      isolation,
	}, nil
}

func parseChoiceDecisionArray(fields map[string]json.RawMessage, key, context string) ([]ChoiceDecision, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return nil, err
	}
	items, err := parseStrictArray(raw, context+"."+key)
	if err != nil {
		return nil, err
	}
	out := make([]ChoiceDecision, 0, len(items))
	for i, item := range items {
		itemCtx := fmt.Sprintf("%s.%s[%d]", context, key, i)
		itemFields, err := parseStrictObjectMap(item, itemCtx)
		if err != nil {
			return nil, err
		}
		if err := validateAllowedMapKeys(itemFields, choiceDecisionKeys, itemCtx); err != nil {
			return nil, err
		}
		idx, err := reqMinInt(itemFields, "index", itemCtx, 0)
		if err != nil {
			return nil, err
		}
		worker, err := reqUint32(itemFields, "worker", itemCtx)
		if err != nil {
			return nil, err
		}
		domainLen, err := reqMinInt(itemFields, "domain_len", itemCtx, 1)
		if err != nil {
			return nil, err
		}
		value, err := reqMinInt(itemFields, "value", itemCtx, 0)
		if err != nil {
			return nil, err
		}
		if value >= domainLen {
			return nil, fmt.Errorf("%s: value (%d) must be < domain_len (%d)", itemCtx, value, domainLen)
		}
		out = append(out, ChoiceDecision{Index: idx, Worker: WorkerID(worker), DomainLen: domainLen, Value: value})
	}
	return out, nil
}

func parsePreemptionPointArray(fields map[string]json.RawMessage, key, context string) ([]PreemptionPoint, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return nil, err
	}
	items, err := parseStrictArray(raw, context+"."+key)
	if err != nil {
		return nil, err
	}
	out := make([]PreemptionPoint, 0, len(items))
	for i, item := range items {
		itemCtx := fmt.Sprintf("%s.%s[%d]", context, key, i)
		itemFields, err := parseStrictObjectMap(item, itemCtx)
		if err != nil {
			return nil, err
		}
		if err := validateAllowedMapKeys(itemFields, preemptionPointKeys, itemCtx); err != nil {
			return nil, err
		}
		step, err := reqMinInt(itemFields, "step", itemCtx, 0)
		if err != nil {
			return nil, err
		}
		nextWorker, err := reqUint32(itemFields, "next_worker", itemCtx)
		if err != nil {
			return nil, err
		}
		out = append(out, PreemptionPoint{Step: step, NextWorker: WorkerID(nextWorker)})
	}
	return out, nil
}

func parseWorkerIDArray(fields map[string]json.RawMessage, key, context string) ([]WorkerID, error) {
	raw, err := reqField(fields, key, context)
	if err != nil {
		return nil, err
	}
	items, err := parseStrictArray(raw, context+"."+key)
	if err != nil {
		return nil, err
	}
	out := make([]WorkerID, 0, len(items))
	for i, item := range items {
		var w uint32
		if err := json.Unmarshal(item, &w); err != nil {
			return nil, fmt.Errorf("%s.%s[%d]: expected u32 worker ID", context, key, i)
		}
		out = append(out, WorkerID(w))
	}
	return out, nil
}

func parseDeadlocks(fields map[string]json.RawMessage, context string) ([][]WorkerID, error) {
	raw, err := reqField(fields, "deadlocks", context)
	if err != nil {
		return nil, err
	}
	items, err := parseStrictArray(raw, context+".deadlocks")
	if err != nil {
		return nil, err
	}
	cycles := make([][]WorkerID, 0, len(items))
	for i, item := range items {
		cycleCtx := fmt.Sprintf("%s.deadlocks[%d]", context, i)
		cycleItems, err := parseStrictArray(item, cycleCtx)
		if err != nil {
			return nil, err
		}
		if len(cycleItems) == 0 {
			return nil, fmt.Errorf("%s: deadlock cycle must not be empty", cycleCtx)
		}
		cycle := make([]WorkerID, 0, len(cycleItems))
		for j, entry := range cycleItems {
			var w uint32
			if err := json.Unmarshal(entry, &w); err != nil {
				return nil, fmt.Errorf("%s[%d]: expected u32 worker ID", cycleCtx, j)
			}
			cycle = append(cycle, WorkerID(w))
		}
		cycles = append(cycles, cycle)
	}
	return cycles, nil
}

func parseNextCommands(raw json.RawMessage, context string) (*NextCommands, error) {
	fields, err := parseStrictObjectMap(raw, context)
	if err != nil {
		return nil, err
	}
	if err := validateAllowedMapKeys(fields, nextCommandsKeys, context); err != nil {
		return nil, err
	}
	inspectCmd, err := reqString(fields, "inspect", context, false)
	if err != nil {
		return nil, err
	}
	replayCmd, err := reqString(fields, "replay", context, false)
	if err != nil {
		return nil, err
	}
	shrinkCmd, err := reqString(fields, "shrink", context, false)
	if err != nil {
		return nil, err
	}
	return &NextCommands{Inspect: inspectCmd, Replay: replayCmd, Shrink: shrinkCmd}, nil
}

func parseEvolutionInput(raw json.RawMessage, context string) (*EvolutionInput, error) {
	fields, err := parseStrictObjectMap(raw, context)
	if err != nil {
		return nil, err
	}
	if err := validateAllowedMapKeys(fields, evolutionInputKeys, context); err != nil {
		return nil, err
	}
	seed, err := reqUint64(fields, "seed", context)
	if err != nil {
		return nil, err
	}
	maxPreemptions, err := reqUint32(fields, "max_preemptions", context)
	if err != nil {
		return nil, err
	}
	yieldBudget, err := reqMinInt(fields, "yield_budget", context, 1)
	if err != nil {
		return nil, err
	}
	faults, err := parseScheduledFaultArray(fields, "faults", context)
	if err != nil {
		return nil, err
	}
	rawChoicePrefix, err := reqField(fields, "choice_prefix", context)
	if err != nil {
		return nil, err
	}
	choiceItems, err := parseStrictArray(rawChoicePrefix, context+".choice_prefix")
	if err != nil {
		return nil, err
	}
	choicePrefix := make([]int, 0, len(choiceItems))
	for i, item := range choiceItems {
		var v int
		if err := json.Unmarshal(item, &v); err != nil || v < 0 {
			return nil, fmt.Errorf("%s.choice_prefix[%d]: expected non-negative integer", context, i)
		}
		choicePrefix = append(choicePrefix, v)
	}
	rawOverrides, err := reqField(fields, "preemption_overrides", context)
	if err != nil {
		return nil, err
	}
	overrideFields, err := parseStrictObjectMap(rawOverrides, context+".preemption_overrides")
	if err != nil {
		return nil, err
	}
	overrides := make(map[StepIndex]WorkerID, len(overrideFields))
	for k, v := range overrideFields {
		step, err := ParseStepIndex(k)
		if err != nil {
			return nil, fmt.Errorf("%s.preemption_overrides: %w", context, err)
		}
		var w uint32
		if err := json.Unmarshal(v, &w); err != nil {
			return nil, fmt.Errorf("%s.preemption_overrides[%q]: expected u32 worker ID", context, k)
		}
		overrides[step] = WorkerID(w)
	}
	return &EvolutionInput{
		Seed:                seed,
		MaxPreemptions:      maxPreemptions,
		YieldBudget:         yieldBudget,
		Faults:              faults,
		ChoicePrefix:        choicePrefix,
		PreemptionOverrides: overrides,
	}, nil
}

func parseShrunkSummary(raw json.RawMessage, context string) (*ShrunkSummary, error) {
	fields, err := parseStrictObjectMap(raw, context)
	if err != nil {
		return nil, err
	}
	outcome, err := reqString(fields, "outcome", context, true)
	if err != nil {
		return nil, err
	}
	if outcome == "not_reproduced" {
		if err := validateAllowedMapKeys(fields, shrunkNotReproducedKeys, context); err != nil {
			return nil, err
		}
		initialSize, err := reqMinInt(fields, "initial_size", context, 0)
		if err != nil {
			return nil, err
		}
		evaluations, err := reqMinInt(fields, "evaluations", context, 0)
		if err != nil {
			return nil, err
		}
		return &ShrunkSummary{
			Outcome:     outcome,
			InitialSize: initialSize,
			Evaluations: evaluations,
		}, nil
	}
	if outcome != "reproduced" {
		return nil, fmt.Errorf("%s: unexpected outcome %q", context, outcome)
	}
	if err := validateAllowedMapKeys(fields, shrunkReproducedKeys, context); err != nil {
		return nil, err
	}
	initialSize, err := reqMinInt(fields, "initial_size", context, 0)
	if err != nil {
		return nil, err
	}
	finalSize, err := reqMinInt(fields, "final_size", context, 0)
	if err != nil {
		return nil, err
	}
	evaluations, err := reqMinInt(fields, "evaluations", context, 0)
	if err != nil {
		return nil, err
	}
	workers, err := parseWorkerIDArray(fields, "workers", context)
	if err != nil {
		return nil, err
	}
	faults, err := parseScheduledFaultArray(fields, "faults", context)
	if err != nil {
		return nil, err
	}
	preemptions, err := parsePreemptionPointArray(fields, "preemptions", context)
	if err != nil {
		return nil, err
	}
	choices, err := parseChoiceDecisionArray(fields, "choices", context)
	if err != nil {
		return nil, err
	}
	return &ShrunkSummary{
		Outcome:     outcome,
		InitialSize: initialSize,
		FinalSize:   &finalSize,
		Evaluations: evaluations,
		Workers:     workers,
		Faults:      faults,
		Preemptions: preemptions,
		Choices:     choices,
	}, nil
}

func parseHarnessDiagnostics(fields map[string]json.RawMessage, context string) (string, string, *int, error) {
	stdoutTail, _, err := optString(fields, "harness_stdout_tail", context)
	if err != nil {
		return "", "", nil, err
	}
	stderrTail, _, err := optString(fields, "harness_stderr_tail", context)
	if err != nil {
		return "", "", nil, err
	}
	exitCode, err := optInt32(fields, "harness_exit_code", context)
	if err != nil {
		return "", "", nil, err
	}
	return stdoutTail, stderrTail, exitCode, nil
}

func parseEnvelopeDiagnostics(fields map[string]json.RawMessage, context string) (string, string, *int, *NextCommands, *ShrunkSummary, error) {
	stdoutTail, stderrTail, exitCode, err := parseHarnessDiagnostics(fields, context)
	if err != nil {
		return "", "", nil, nil, nil, err
	}
	var nextCmds *NextCommands
	if rawNext, ok := fields["next_commands"]; ok {
		if isJSONNull(rawNext) {
			return "", "", nil, nil, nil, fmt.Errorf("%s: field \"next_commands\" must not be null", context)
		}
		nextCmds, err = parseNextCommands(rawNext, context+".next_commands")
		if err != nil {
			return "", "", nil, nil, nil, err
		}
	}
	var shrunk *ShrunkSummary
	if rawShrunk, ok := fields["shrunk"]; ok {
		if isJSONNull(rawShrunk) {
			return "", "", nil, nil, nil, fmt.Errorf("%s: field \"shrunk\" must not be null", context)
		}
		shrunk, err = parseShrunkSummary(rawShrunk, context+".shrunk")
		if err != nil {
			return "", "", nil, nil, nil, err
		}
	}
	return stdoutTail, stderrTail, exitCode, nextCmds, shrunk, nil
}

func validateOutcomeExitCode(ctx, outcome, passOutcome string, exitCode int) error {
	if outcome == passOutcome {
		if exitCode != 0 {
			return fmt.Errorf("%s: outcome %q expects exit code 0, got %d", ctx, outcome, exitCode)
		}
		return nil
	}
	if exitCode == 0 {
		return fmt.Errorf("%s: outcome %q expects non-zero exit code, got 0", ctx, outcome)
	}
	return nil
}

func parseExploreResult(stdout, stderr []byte, exitCode int) (ExploreResult, error) {
	const ctx = "pgsim explore"
	fields, trimmed, outcome, durationMS, err := checkCLIEnvelope("explore", stdout, stderr, exitCode)
	if err != nil {
		return ExploreResult{}, err
	}
	if outcome != "all_passed" && outcome != "failure_found" {
		return ExploreResult{}, fmt.Errorf("%s: unexpected outcome %q", ctx, outcome)
	}
	if err := validateOutcomeExitCode(ctx, outcome, "all_passed", exitCode); err != nil {
		return ExploreResult{}, err
	}
	runsExecuted, err := reqMinInt(fields, "runs_executed", ctx, 0)
	if err != nil {
		return ExploreResult{}, err
	}
	prunedBranches, err := optMinInt(fields, "pruned_branches", ctx, 0)
	if err != nil {
		return ExploreResult{}, err
	}
	divergedBranches, err := optMinInt(fields, "diverged_branches", ctx, 0)
	if err != nil {
		return ExploreResult{}, err
	}
	runIndex, err := optMinInt(fields, "run_index", ctx, 0)
	if err != nil {
		return ExploreResult{}, err
	}
	reason, _, err := optString(fields, "reason", ctx)
	if err != nil {
		return ExploreResult{}, err
	}
	choices, err := parseChoiceDecisionArray(fields, "choices", ctx)
	if err != nil {
		return ExploreResult{}, err
	}
	traceOut, _, err := optString(fields, "trace_out", ctx)
	if err != nil {
		return ExploreResult{}, err
	}
	observedSiteCount, err := reqMinInt(fields, "observed_site_count", ctx, 0)
	if err != nil {
		return ExploreResult{}, err
	}
	deadlocks, err := parseDeadlocks(fields, ctx)
	if err != nil {
		return ExploreResult{}, err
	}
	coverageFeatures, err := reqMinInt(fields, "coverage_features", ctx, 0)
	if err != nil {
		return ExploreResult{}, err
	}
	stdoutTail, stderrTail, harnessExit, nextCmds, shrunk, err := parseEnvelopeDiagnostics(fields, ctx)
	if err != nil {
		return ExploreResult{}, err
	}
	return ExploreResult{
		OK:                exitCode == 0 && outcome == "all_passed",
		ExitCode:          exitCode,
		SchemaVersion:     CLISchemaVersion,
		Command:           "explore",
		Outcome:           outcome,
		DurationMS:        durationMS,
		RunsExecuted:      runsExecuted,
		PrunedBranches:    prunedBranches,
		DivergedBranches:  divergedBranches,
		RunIndex:          runIndex,
		Reason:            reason,
		Choices:           choices,
		TraceOut:          traceOut,
		ObservedSiteCount: observedSiteCount,
		Deadlocks:         deadlocks,
		CoverageFeatures:  coverageFeatures,
		HarnessStdoutTail: stdoutTail,
		HarnessStderrTail: stderrTail,
		HarnessExitCode:   harnessExit,
		NextCommands:      nextCmds,
		Shrunk:            shrunk,
		Raw:               bytes.Clone(trimmed),
	}, nil
}

func parseSweepResult(stdout, stderr []byte, exitCode int) (SweepResult, error) {
	const ctx = "pgsim sweep"
	fields, trimmed, outcome, durationMS, err := checkCLIEnvelope("sweep", stdout, stderr, exitCode)
	if err != nil {
		return SweepResult{}, err
	}
	if outcome != "all_passed" && outcome != "baseline_failed" && outcome != "failure_found" {
		return SweepResult{}, fmt.Errorf("%s: unexpected outcome %q", ctx, outcome)
	}
	if err := validateOutcomeExitCode(ctx, outcome, "all_passed", exitCode); err != nil {
		return SweepResult{}, err
	}
	faultsTested, err := reqMinInt(fields, "faults_tested", ctx, 0)
	if err != nil {
		return SweepResult{}, err
	}
	reason, _, err := optString(fields, "reason", ctx)
	if err != nil {
		return SweepResult{}, err
	}
	var fault *ScheduledFault
	if rawFault, ok := fields["fault"]; ok {
		if isJSONNull(rawFault) {
			return SweepResult{}, fmt.Errorf("%s: field \"fault\" must not be null", ctx)
		}
		f, err := parseScheduledFault(rawFault, ctx+".fault")
		if err != nil {
			return SweepResult{}, err
		}
		fault = &f
	}
	var triggered *TriggeredFault
	if rawTriggered, ok := fields["triggered_fault"]; ok {
		if isJSONNull(rawTriggered) {
			return SweepResult{}, fmt.Errorf("%s: field \"triggered_fault\" must not be null", ctx)
		}
		triggered, err = parseTriggeredFault(rawTriggered, ctx+".triggered_fault")
		if err != nil {
			return SweepResult{}, err
		}
	}
	traceOut, _, err := optString(fields, "trace_out", ctx)
	if err != nil {
		return SweepResult{}, err
	}
	observedSiteCount, err := reqMinInt(fields, "observed_site_count", ctx, 0)
	if err != nil {
		return SweepResult{}, err
	}
	faultsFired, err := parseScheduledFaultArray(fields, "faults_fired", ctx)
	if err != nil {
		return SweepResult{}, err
	}
	deadlocks, err := parseDeadlocks(fields, ctx)
	if err != nil {
		return SweepResult{}, err
	}
	coverageFeatures, err := reqMinInt(fields, "coverage_features", ctx, 0)
	if err != nil {
		return SweepResult{}, err
	}
	stdoutTail, stderrTail, harnessExit, nextCmds, shrunk, err := parseEnvelopeDiagnostics(fields, ctx)
	if err != nil {
		return SweepResult{}, err
	}
	return SweepResult{
		OK:                exitCode == 0 && outcome == "all_passed",
		ExitCode:          exitCode,
		SchemaVersion:     CLISchemaVersion,
		Command:           "sweep",
		Outcome:           outcome,
		DurationMS:        durationMS,
		FaultsTested:      faultsTested,
		Reason:            reason,
		Fault:             fault,
		TriggeredFault:    triggered,
		TraceOut:          traceOut,
		ObservedSiteCount: observedSiteCount,
		FaultsFired:       faultsFired,
		Deadlocks:         deadlocks,
		CoverageFeatures:  coverageFeatures,
		HarnessStdoutTail: stdoutTail,
		HarnessStderrTail: stderrTail,
		HarnessExitCode:   harnessExit,
		NextCommands:      nextCmds,
		Shrunk:            shrunk,
		Raw:               bytes.Clone(trimmed),
	}, nil
}

func parseFuzzResult(stdout, stderr []byte, exitCode int) (FuzzResult, error) {
	const ctx = "pgsim fuzz"
	fields, trimmed, outcome, durationMS, err := checkCLIEnvelope("fuzz", stdout, stderr, exitCode)
	if err != nil {
		return FuzzResult{}, err
	}
	if outcome != "all_passed" && outcome != "failure_found" {
		return FuzzResult{}, fmt.Errorf("%s: unexpected outcome %q", ctx, outcome)
	}
	if err := validateOutcomeExitCode(ctx, outcome, "all_passed", exitCode); err != nil {
		return FuzzResult{}, err
	}
	runsExecuted, err := reqMinInt(fields, "runs_executed", ctx, 0)
	if err != nil {
		return FuzzResult{}, err
	}
	runsAttempted, err := reqMinInt(fields, "runs_attempted", ctx, 0)
	if err != nil {
		return FuzzResult{}, err
	}
	corpusSize, err := optMinInt(fields, "corpus_size", ctx, 0)
	if err != nil {
		return FuzzResult{}, err
	}
	coverageFeatures, err := reqMinInt(fields, "coverage_features", ctx, 0)
	if err != nil {
		return FuzzResult{}, err
	}
	runIndex, err := optMinInt(fields, "run_index", ctx, 0)
	if err != nil {
		return FuzzResult{}, err
	}
	reason, _, err := optString(fields, "reason", ctx)
	if err != nil {
		return FuzzResult{}, err
	}
	var input *EvolutionInput
	if rawInput, ok := fields["input"]; ok {
		if isJSONNull(rawInput) {
			return FuzzResult{}, fmt.Errorf("%s: field \"input\" must not be null", ctx)
		}
		input, err = parseEvolutionInput(rawInput, ctx+".input")
		if err != nil {
			return FuzzResult{}, err
		}
	}
	traceOut, _, err := optString(fields, "trace_out", ctx)
	if err != nil {
		return FuzzResult{}, err
	}
	observedSiteCount, err := reqMinInt(fields, "observed_site_count", ctx, 0)
	if err != nil {
		return FuzzResult{}, err
	}
	faultsFired, err := parseScheduledFaultArray(fields, "faults_fired", ctx)
	if err != nil {
		return FuzzResult{}, err
	}
	deadlocks, err := parseDeadlocks(fields, ctx)
	if err != nil {
		return FuzzResult{}, err
	}
	choices, err := parseChoiceDecisionArray(fields, "choices", ctx)
	if err != nil {
		return FuzzResult{}, err
	}
	stdoutTail, stderrTail, harnessExit, nextCmds, shrunk, err := parseEnvelopeDiagnostics(fields, ctx)
	if err != nil {
		return FuzzResult{}, err
	}
	return FuzzResult{
		OK:                exitCode == 0 && outcome == "all_passed",
		ExitCode:          exitCode,
		SchemaVersion:     CLISchemaVersion,
		Command:           "fuzz",
		Outcome:           outcome,
		DurationMS:        durationMS,
		RunsExecuted:      runsExecuted,
		RunsAttempted:     runsAttempted,
		CorpusSize:        corpusSize,
		CoverageFeatures:  coverageFeatures,
		RunIndex:          runIndex,
		Reason:            reason,
		Input:             input,
		TraceOut:          traceOut,
		ObservedSiteCount: observedSiteCount,
		FaultsFired:       faultsFired,
		Deadlocks:         deadlocks,
		Choices:           choices,
		HarnessStdoutTail: stdoutTail,
		HarnessStderrTail: stderrTail,
		HarnessExitCode:   harnessExit,
		NextCommands:      nextCmds,
		Shrunk:            shrunk,
		Raw:               bytes.Clone(trimmed),
	}, nil
}

func parseShrinkResult(stdout, stderr []byte, exitCode int) (ShrinkResult, error) {
	const ctx = "pgsim shrink"
	fields, trimmed, outcome, durationMS, err := checkCLIEnvelope("shrink", stdout, stderr, exitCode)
	if err != nil {
		return ShrinkResult{}, err
	}
	if outcome != "reproduced" && outcome != "not_reproduced" {
		return ShrinkResult{}, fmt.Errorf("%s: unexpected outcome %q", ctx, outcome)
	}
	if err := validateOutcomeExitCode(ctx, outcome, "reproduced", exitCode); err != nil {
		return ShrinkResult{}, err
	}
	initialSize, err := reqMinInt(fields, "initial_size", ctx, 0)
	if err != nil {
		return ShrinkResult{}, err
	}
	evaluations, err := reqMinInt(fields, "evaluations", ctx, 0)
	if err != nil {
		return ShrinkResult{}, err
	}
	if outcome == "not_reproduced" {
		return ShrinkResult{
			OK:            false,
			ExitCode:      exitCode,
			SchemaVersion: CLISchemaVersion,
			Command:       "shrink",
			Outcome:       outcome,
			DurationMS:    durationMS,
			InitialSize:   initialSize,
			Evaluations:   evaluations,
			Raw:           bytes.Clone(trimmed),
		}, nil
	}
	finalSize, err := reqMinInt(fields, "final_size", ctx, 0)
	if err != nil {
		return ShrinkResult{}, err
	}
	workers, err := parseWorkerIDArray(fields, "workers", ctx)
	if err != nil {
		return ShrinkResult{}, err
	}
	faults, err := parseScheduledFaultArray(fields, "faults", ctx)
	if err != nil {
		return ShrinkResult{}, err
	}
	preemptions, err := parsePreemptionPointArray(fields, "preemptions", ctx)
	if err != nil {
		return ShrinkResult{}, err
	}
	choices, err := parseChoiceDecisionArray(fields, "choices", ctx)
	if err != nil {
		return ShrinkResult{}, err
	}
	traceOut, _, err := optString(fields, "trace_out", ctx)
	if err != nil {
		return ShrinkResult{}, err
	}
	var nextCmds *NextCommands
	if rawNext, ok := fields["next_commands"]; ok {
		if isJSONNull(rawNext) {
			return ShrinkResult{}, fmt.Errorf("%s: field \"next_commands\" must not be null", ctx)
		}
		nextCmds, err = parseNextCommands(rawNext, ctx+".next_commands")
		if err != nil {
			return ShrinkResult{}, err
		}
	}
	return ShrinkResult{
		OK:            exitCode == 0 && outcome == "reproduced",
		ExitCode:      exitCode,
		SchemaVersion: CLISchemaVersion,
		Command:       "shrink",
		Outcome:       outcome,
		DurationMS:    durationMS,
		InitialSize:   initialSize,
		FinalSize:     &finalSize,
		Evaluations:   evaluations,
		Workers:       workers,
		Faults:        faults,
		Preemptions:   preemptions,
		Choices:       choices,
		TraceOut:      traceOut,
		NextCommands:  nextCmds,
		Raw:           bytes.Clone(trimmed),
	}, nil
}

func parseReplayResult(stdout, stderr []byte, exitCode int) (ReplayResult, error) {
	const ctx = "pgsim replay"
	fields, trimmed, outcome, durationMS, err := checkCLIEnvelope("replay", stdout, stderr, exitCode)
	if err != nil {
		return ReplayResult{}, err
	}
	if outcome != "passed" && outcome != "failed" {
		return ReplayResult{}, fmt.Errorf("%s: unexpected outcome %q", ctx, outcome)
	}
	if err := validateOutcomeExitCode(ctx, outcome, "passed", exitCode); err != nil {
		return ReplayResult{}, err
	}
	observedSiteCount, err := reqMinInt(fields, "observed_site_count", ctx, 0)
	if err != nil {
		return ReplayResult{}, err
	}
	faultsFired, err := parseScheduledFaultArray(fields, "faults_fired", ctx)
	if err != nil {
		return ReplayResult{}, err
	}
	deadlocks, err := parseDeadlocks(fields, ctx)
	if err != nil {
		return ReplayResult{}, err
	}
	choices, err := parseChoiceDecisionArray(fields, "choices", ctx)
	if err != nil {
		return ReplayResult{}, err
	}
	coverageFeatures, err := reqMinInt(fields, "coverage_features", ctx, 0)
	if err != nil {
		return ReplayResult{}, err
	}
	if outcome == "passed" {
		return ReplayResult{
			OK:                true,
			ExitCode:          exitCode,
			SchemaVersion:     CLISchemaVersion,
			Command:           "replay",
			Outcome:           outcome,
			DurationMS:        durationMS,
			ObservedSiteCount: observedSiteCount,
			FaultsFired:       faultsFired,
			Deadlocks:         deadlocks,
			Choices:           choices,
			CoverageFeatures:  coverageFeatures,
			Raw:               bytes.Clone(trimmed),
		}, nil
	}
	reason, err := reqString(fields, "reason", ctx, false)
	if err != nil {
		return ReplayResult{}, err
	}
	traceOut, _, err := optString(fields, "trace_out", ctx)
	if err != nil {
		return ReplayResult{}, err
	}
	stdoutTail, stderrTail, harnessExit, nextCmds, _, err := parseEnvelopeDiagnostics(fields, ctx)
	if err != nil {
		return ReplayResult{}, err
	}
	return ReplayResult{
		OK:                false,
		ExitCode:          exitCode,
		SchemaVersion:     CLISchemaVersion,
		Command:           "replay",
		Outcome:           outcome,
		DurationMS:        durationMS,
		Reason:            reason,
		ObservedSiteCount: observedSiteCount,
		FaultsFired:       faultsFired,
		Deadlocks:         deadlocks,
		Choices:           choices,
		CoverageFeatures:  coverageFeatures,
		HarnessStdoutTail: stdoutTail,
		HarnessStderrTail: stderrTail,
		HarnessExitCode:   harnessExit,
		TraceOut:          traceOut,
		NextCommands:      nextCmds,
		Raw:               bytes.Clone(trimmed),
	}, nil
}

func parseVerifyEntryResult(raw json.RawMessage, context string) (VerifyEntryResult, error) {
	fields, err := parseStrictObjectMap(raw, context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	if err := validateAllowedMapKeys(fields, verifyEntryKeys, context); err != nil {
		return VerifyEntryResult{}, err
	}
	name, err := reqNonBlankString(fields, "name", context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	path, err := reqNonBlankString(fields, "path", context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	status, err := reqParsed(fields, "status", context, ParseVerifyTraceStatus)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	durationMS, err := reqUint64(fields, "duration_ms", context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	var reason string
	if status == VerifyTraceStatusPassed {
		for _, forbidden := range []string{"reason", "harness_stdout_tail", "harness_stderr_tail", "harness_exit_code"} {
			if _, present := fields[forbidden]; present {
				return VerifyEntryResult{}, fmt.Errorf("%s: field %q is not allowed when status is %q", context, forbidden, status)
			}
		}
	} else {
		reason, err = reqNonBlankString(fields, "reason", context)
		if err != nil {
			return VerifyEntryResult{}, err
		}
	}
	observedSiteCount, err := reqMinInt(fields, "observed_site_count", context, 0)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	faultsFired, err := parseScheduledFaultArray(fields, "faults_fired", context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	deadlocks, err := parseDeadlocks(fields, context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	choices, err := parseChoiceDecisionArray(fields, "choices", context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	coverageFeatures, err := reqMinInt(fields, "coverage_features", context, 0)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	stdoutTail, stderrTail, harnessExit, err := parseHarnessDiagnostics(fields, context)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	return VerifyEntryResult{
		Name:              name,
		Path:              path,
		Status:            status,
		DurationMS:        durationMS,
		Reason:            reason,
		ObservedSiteCount: observedSiteCount,
		FaultsFired:       faultsFired,
		Deadlocks:         deadlocks,
		Choices:           choices,
		CoverageFeatures:  coverageFeatures,
		HarnessStdoutTail: stdoutTail,
		HarnessStderrTail: stderrTail,
		HarnessExitCode:   harnessExit,
	}, nil
}

func validateVerifyCountsAndExitCode(ctx, outcome string, exitCode, tracesReplayed, passedCount, failedCount int, results []VerifyEntryResult) error {
	if tracesReplayed < 1 || len(results) < 1 {
		return fmt.Errorf("%s: verify envelope must contain at least one trace result (traces_replayed=%d, len(results)=%d)", ctx, tracesReplayed, len(results))
	}
	if tracesReplayed != len(results) {
		return fmt.Errorf("%s: traces_replayed (%d) does not match len(results) (%d)", ctx, tracesReplayed, len(results))
	}
	if passedCount+failedCount != tracesReplayed {
		return fmt.Errorf("%s: passed_count (%d) + failed_count (%d) does not equal traces_replayed (%d)", ctx, passedCount, failedCount, tracesReplayed)
	}
	actualPassed := 0
	actualFailed := 0
	runtimeOrDivergence := 0
	for _, entry := range results {
		if entry.Status == VerifyTraceStatusPassed {
			actualPassed++
		} else {
			actualFailed++
			if entry.Status == VerifyTraceStatusDiverged || entry.Status == VerifyTraceStatusError {
				runtimeOrDivergence++
			}
		}
	}
	if actualPassed != passedCount || actualFailed != failedCount {
		return fmt.Errorf("%s: counts (passed=%d, failed=%d) do not match results (passed=%d, failed=%d)", ctx, passedCount, failedCount, actualPassed, actualFailed)
	}
	if outcome == "passed" && failedCount > 0 {
		return fmt.Errorf("%s: outcome \"passed\" contradicts failed_count %d", ctx, failedCount)
	}
	if outcome == "failed" && failedCount == 0 {
		return fmt.Errorf("%s: outcome \"failed\" expects failed_count > 0", ctx)
	}
	switch exitCode {
	case 0:
		if outcome != "passed" || failedCount != 0 || runtimeOrDivergence > 0 {
			return fmt.Errorf("%s: exit code 0 contradicts outcome %q (failed_count=%d, runtime_or_divergence=%d)", ctx, outcome, failedCount, runtimeOrDivergence)
		}
	case 1:
		if outcome != "failed" || failedCount == 0 || runtimeOrDivergence > 0 {
			return fmt.Errorf("%s: exit code 1 contradicts outcome %q (failed_count=%d, runtime_or_divergence=%d)", ctx, outcome, failedCount, runtimeOrDivergence)
		}
	case 3:
		if outcome != "failed" || failedCount == 0 || runtimeOrDivergence == 0 {
			return fmt.Errorf("%s: exit code 3 contradicts outcome %q (failed_count=%d, runtime_or_divergence=%d)", ctx, outcome, failedCount, runtimeOrDivergence)
		}
	default:
		return fmt.Errorf("%s: unexpected exit code %d for outcome %q", ctx, exitCode, outcome)
	}
	return nil
}

func parseVerifyResult(stdout, stderr []byte, exitCode int) (VerifyResult, error) {
	const ctx = "pgsim verify"
	fields, trimmed, outcome, durationMS, err := checkCLIEnvelope("verify", stdout, stderr, exitCode)
	if err != nil {
		return VerifyResult{}, err
	}
	if outcome != "passed" && outcome != "failed" {
		return VerifyResult{}, fmt.Errorf("%s: unexpected outcome %q", ctx, outcome)
	}
	tracesReplayed, err := reqMinInt(fields, "traces_replayed", ctx, 1)
	if err != nil {
		return VerifyResult{}, err
	}
	passedCount, err := reqMinInt(fields, "passed_count", ctx, 0)
	if err != nil {
		return VerifyResult{}, err
	}
	failedCount, err := reqMinInt(fields, "failed_count", ctx, 0)
	if err != nil {
		return VerifyResult{}, err
	}
	rawResults, err := reqField(fields, "results", ctx)
	if err != nil {
		return VerifyResult{}, err
	}
	items, err := parseStrictArray(rawResults, ctx+".results")
	if err != nil {
		return VerifyResult{}, err
	}
	results := make([]VerifyEntryResult, 0, len(items))
	for i, item := range items {
		itemCtx := fmt.Sprintf("%s.results[%d]", ctx, i)
		entry, err := parseVerifyEntryResult(item, itemCtx)
		if err != nil {
			return VerifyResult{}, err
		}
		results = append(results, entry)
	}
	if err := validateVerifyCountsAndExitCode(ctx, outcome, exitCode, tracesReplayed, passedCount, failedCount, results); err != nil {
		return VerifyResult{}, err
	}
	return VerifyResult{
		OK:             exitCode == 0 && outcome == "passed",
		ExitCode:       exitCode,
		SchemaVersion:  CLISchemaVersion,
		Command:        "verify",
		Outcome:        outcome,
		DurationMS:     durationMS,
		TracesReplayed: tracesReplayed,
		PassedCount:    passedCount,
		FailedCount:    failedCount,
		Results:        results,
		Raw:            bytes.Clone(trimmed),
	}, nil
}
