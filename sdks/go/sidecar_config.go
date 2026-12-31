package pgsim

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultStartupTimeout bounds waiting for the proxy's ready NDJSON event.
	DefaultStartupTimeout = 15 * time.Second
	// DefaultShutdownTimeout bounds graceful exit after RPC Shutdown.
	DefaultShutdownTimeout = 5 * time.Second
	defaultTerminateGrace  = 2 * time.Second
	defaultListenAddr      = "127.0.0.1:0"
)

type commonSidecarConfig struct {
	binary          *string
	upstream        Endpoint
	listen          listenAddr
	rpcListen       listenAddr
	faultPolicy     FaultPolicy
	attribution     AttributionMode
	clockInitialUs  *int64
	clockStepUs     *uint64
	tls             TLSOptions
	externalFaults  []string
	setupSQL        string
	resetSQL        string
	traceOut        string
	extraArgs       []string
	env             []string
	startupTimeout  time.Duration
	shutdownTimeout time.Duration
	maxLineBytes    int
}

func defaultCommonSidecarConfig(upstream Endpoint) commonSidecarConfig {
	return commonSidecarConfig{
		upstream:        upstream,
		startupTimeout:  DefaultStartupTimeout,
		shutdownTimeout: DefaultShutdownTimeout,
		maxLineBytes:    DefaultMaxLineBytes,
	}
}

type sidecarMode interface {
	isSidecarMode()
}

type proxyModeConfig struct {
	seed           *uint64
	maxPreemptions *uint32
	yieldBudget    *int
	faults         []FaultSpec
}

func (*proxyModeConfig) isSidecarMode() {}

type replayModeConfig struct {
	tracePath  string
	divergence DivergenceMode
}

func (*replayModeConfig) isSidecarMode() {}

// ProxyOption configures StartSidecar.
type ProxyOption interface {
	applyProxy(*commonSidecarConfig, *proxyModeConfig) error
}

// ReplayOption configures ReplaySidecar.
type ReplayOption interface {
	applyReplay(*commonSidecarConfig, *replayModeConfig) error
}

// CommonOption configures either StartSidecar or ReplaySidecar.
type CommonOption interface {
	ProxyOption
	ReplayOption
}

type commonOptionFunc func(*commonSidecarConfig) error

func (f commonOptionFunc) applyProxy(c *commonSidecarConfig, _ *proxyModeConfig) error {
	return f(c)
}

func (f commonOptionFunc) applyReplay(c *commonSidecarConfig, _ *replayModeConfig) error {
	return f(c)
}

type proxyOptionFunc func(*proxyModeConfig) error

func (f proxyOptionFunc) applyProxy(_ *commonSidecarConfig, m *proxyModeConfig) error {
	return f(m)
}

type replayOptionFunc func(*replayModeConfig) error

func (f replayOptionFunc) applyReplay(_ *commonSidecarConfig, m *replayModeConfig) error {
	return f(m)
}

// WithBinary overrides the pgsim CLI executable path.
func WithBinary(bin string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		v := bin
		c.binary = &v
		return nil
	})
}

// WithListenAddr sets the PostgreSQL proxy listen address (allows port 0 for OS assignment).
func WithListenAddr(addr string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		parsed, err := parseListenAddr(addr)
		if err != nil {
			return err
		}
		c.listen = parsed
		return nil
	})
}

// WithRPCListenAddr sets the Control RPC listen address (allows port 0 for OS assignment).
func WithRPCListenAddr(addr string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		parsed, err := parseListenAddr(addr)
		if err != nil {
			return err
		}
		c.rpcListen = parsed
		return nil
	})
}

// WithSetupSQL sets --setup-sql executed once on the control connection before --reset-sql and
// before listeners start.
func WithSetupSQL(sql string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		c.setupSQL = sql
		return nil
	})
}

// WithResetSQL sets --reset-sql executed on the control connection before listeners start.
func WithResetSQL(sql string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		c.resetSQL = sql
		return nil
	})
}

// WithTraceOut sets --trace-out for persisting the redacted .trace v1 file.
func WithTraceOut(path string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if strings.TrimSpace(path) == "" {
			return fmt.Errorf("traceOut must not be empty")
		}
		c.traceOut = path
		return nil
	})
}

// WithExtraArgs appends raw extra CLI arguments.
func WithExtraArgs(args ...string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		for _, arg := range args {
			if arg == "--" {
				return fmt.Errorf("extraArgs must not contain \"--\"")
			}
		}
		c.extraArgs = append(c.extraArgs, args...)
		return nil
	})
}

// WithEnv appends additional KEY=VALUE environment entries for the sidecar process.
func WithEnv(entries ...string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		c.env = append(c.env, entries...)
		return nil
	})
}

// WithStartupTimeout overrides DefaultStartupTimeout. Must be > 0.
func WithStartupTimeout(d time.Duration) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if d <= 0 {
			return fmt.Errorf("startup timeout must be > 0, got %v", d)
		}
		c.startupTimeout = d
		return nil
	})
}

// WithShutdownTimeout overrides DefaultShutdownTimeout. Must be > 0.
func WithShutdownTimeout(d time.Duration) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if d <= 0 {
			return fmt.Errorf("shutdown timeout must be > 0, got %v", d)
		}
		c.shutdownTimeout = d
		return nil
	})
}

// WithMaxLineBytes overrides DefaultMaxLineBytes for sidecar stdout event lines. Must be >= 1.
func WithMaxLineBytes(n int) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if n < 1 {
			return fmt.Errorf("maxLineBytes must be >= 1, got %d", n)
		}
		c.maxLineBytes = n
		return nil
	})
}

// WithFaultPolicy sets --fault-policy for proxy or replay mode.
func WithFaultPolicy(policy FaultPolicy) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if !policy.Valid() {
			return fmt.Errorf("invalid fault policy %q: expected %q or %q", policy, FaultPolicyStrict, FaultPolicyPermissive)
		}
		c.faultPolicy = policy
		return nil
	})
}

// WithAttribution sets --attribution for proxy or replay mode.
func WithAttribution(mode AttributionMode) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if !mode.Valid() {
			return fmt.Errorf("invalid attribution mode %q: expected %q, %q, or %q", mode, AttributionModeExplicit, AttributionModeDynamicSession, AttributionModeAutoAssign)
		}
		c.attribution = mode
		return nil
	})
}

// WithClockInitialUs sets --clock-initial-us in microseconds since the Unix epoch.
// Must fall in [MinSimTimestampMicros, MaxSimTimestampMicros]; 0 is a distinct valid value.
func WithClockInitialUs(us int64) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if err := validateSimTimestampMicros(us); err != nil {
			return err
		}
		v := us
		c.clockInitialUs = &v
		return nil
	})
}

// WithClockStepUs sets --clock-step-us for automatic virtual clock advancement per completed step.
// 0 is a distinct valid value enabling virtual clock mode with manual advancement only.
func WithClockStepUs(us uint64) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		v := us
		c.clockStepUs = &v
		return nil
	})
}

// WithUpstreamTLS sets --upstream-tls for proxy or replay mode.
func WithUpstreamTLS(mode UpstreamTlsMode) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if !mode.Valid() {
			return fmt.Errorf("invalid upstream TLS mode %q: expected %q, %q, %q, or %q", mode, UpstreamTLSDisabled, UpstreamTLSRequire, UpstreamTLSVerifyCA, UpstreamTLSVerifyFull)
		}
		c.tls.UpstreamTLS = mode
		return nil
	})
}

// WithUpstreamCACert sets --upstream-ca-cert for proxy or replay mode.
// Requires WithUpstreamTLS set to UpstreamTLSVerifyCA or UpstreamTLSVerifyFull.
func WithUpstreamCACert(path string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if err := validateTLSPath("upstream_ca_cert", path); err != nil {
			return err
		}
		c.tls.UpstreamCACert = path
		return nil
	})
}

// WithClientTLS sets --client-tls-cert and --client-tls-key for client-facing TLS termination.
func WithClientTLS(certPath, keyPath string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if err := validateTLSPath("client_tls_cert", certPath); err != nil {
			return err
		}
		if err := validateTLSPath("client_tls_key", keyPath); err != nil {
			return err
		}
		c.tls.ClientTLSCert = certPath
		c.tls.ClientTLSKey = keyPath
		return nil
	})
}

func validateExternalFaultSpec(spec string) error {
	if strings.TrimSpace(spec) == "" {
		return fmt.Errorf("external_fault must not be empty")
	}
	if strings.HasPrefix(spec, "-") {
		return fmt.Errorf("external_fault must not start with \"-\": %q", spec)
	}
	return nil
}

// WithExternalFault validates and appends one --external-fault specification for proxy or replay mode.
func WithExternalFault(spec string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		if err := validateExternalFaultSpec(spec); err != nil {
			return err
		}
		c.externalFaults = append(c.externalFaults, spec)
		return nil
	})
}

// WithExternalFaults validates and appends --external-fault specifications for proxy or replay mode.
func WithExternalFaults(faults ...string) CommonOption {
	return commonOptionFunc(func(c *commonSidecarConfig) error {
		for _, spec := range faults {
			if err := validateExternalFaultSpec(spec); err != nil {
				return err
			}
		}
		c.externalFaults = append(c.externalFaults, faults...)
		return nil
	})
}

// WithSeed sets the deterministic PCT seed for proxy mode.
func WithSeed(seed uint64) ProxyOption {
	return proxyOptionFunc(func(m *proxyModeConfig) error {
		v := seed
		m.seed = &v
		return nil
	})
}

// WithMaxPreemptions sets the maximum PCT preemption bound for proxy mode.
func WithMaxPreemptions(n uint32) ProxyOption {
	return proxyOptionFunc(func(m *proxyModeConfig) error {
		v := n
		m.maxPreemptions = &v
		return nil
	})
}

// WithYieldBudget sets the consecutive-step yield budget for proxy mode. Must be >= 1.
func WithYieldBudget(n int) ProxyOption {
	return proxyOptionFunc(func(m *proxyModeConfig) error {
		if n < 1 {
			return fmt.Errorf("yield budget must be >= 1, got %d", n)
		}
		v := n
		m.yieldBudget = &v
		return nil
	})
}

// WithFaults parses and appends fault specifications in <worker:site:kind> format for proxy mode.
func WithFaults(faults ...string) ProxyOption {
	return proxyOptionFunc(func(m *proxyModeConfig) error {
		for _, raw := range faults {
			spec, err := ParseFaultSpec(raw)
			if err != nil {
				return err
			}
			m.faults = append(m.faults, spec)
		}
		return nil
	})
}

// WithDivergence sets --divergence for replay mode.
func WithDivergence(mode DivergenceMode) ReplayOption {
	return replayOptionFunc(func(m *replayModeConfig) error {
		if !mode.Valid() {
			return fmt.Errorf("invalid divergence mode %q: expected %q or %q", mode, DivergenceStrict, DivergenceFallback)
		}
		m.divergence = mode
		return nil
	})
}

func buildSidecarArgs(common commonSidecarConfig, mode sidecarMode) []string {
	listen := common.listen.String()
	if listen == "" {
		listen = defaultListenAddr
	}
	rpcListen := common.rpcListen.String()
	if rpcListen == "" {
		rpcListen = defaultListenAddr
	}

	var args []string
	switch m := mode.(type) {
	case *replayModeConfig:
		args = []string{
			"replay", m.tracePath,
			"--listen", listen,
			"--rpc-listen", rpcListen,
			"--upstream", common.upstream.String(),
		}
		if m.divergence != "" {
			args = append(args, "--divergence", m.divergence.String())
		}
	case *proxyModeConfig:
		args = []string{
			"proxy",
			"--listen", listen,
			"--rpc-listen", rpcListen,
			"--upstream", common.upstream.String(),
		}
		if m.seed != nil {
			args = append(args, "--seed", strconv.FormatUint(*m.seed, 10))
		}
		if m.maxPreemptions != nil {
			args = append(args, "--max-preemptions", strconv.FormatUint(uint64(*m.maxPreemptions), 10))
		}
		if m.yieldBudget != nil {
			args = append(args, "--yield-budget", strconv.Itoa(*m.yieldBudget))
		}
		for _, fault := range m.faults {
			args = append(args, "--fault", fault.String())
		}
	}

	if common.faultPolicy != "" {
		args = append(args, "--fault-policy", common.faultPolicy.String())
	}
	if common.attribution != "" {
		args = append(args, "--attribution", common.attribution.String())
	}
	if common.clockInitialUs != nil {
		args = append(args, "--clock-initial-us", strconv.FormatInt(*common.clockInitialUs, 10))
	}
	if common.clockStepUs != nil {
		args = append(args, "--clock-step-us", strconv.FormatUint(*common.clockStepUs, 10))
	}
	args = common.tls.appendArgs(args)
	for _, spec := range common.externalFaults {
		args = append(args, "--external-fault", spec)
	}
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
	return args
}
