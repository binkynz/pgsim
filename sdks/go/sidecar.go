package pgsim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ProxySidecar owns a `pgsim proxy` or `pgsim replay` subprocess and its ControlRPCClient.
type ProxySidecar struct {
	cmd             *exec.Cmd
	rpcPtr          atomic.Pointer[ControlRPCClient]
	upstream        Endpoint
	readyEvent      ReadyEvent
	shutdownTimeout time.Duration

	waitCh     chan error
	stderr     *tailBuffer
	eventMu    sync.Mutex
	completed  completedOutcome
	runtimeErr *SidecarError
	closed     atomic.Bool
	closeOnce  sync.Once
	closeErr   error
}

// StartSidecar launches `pgsim proxy` with mode-safe proxy options.
func StartSidecar(ctx context.Context, upstreamURL string, opts ...ProxyOption) (*ProxySidecar, error) {
	if strings.TrimSpace(upstreamURL) == "" {
		return nil, newSidecarError("config", "upstream endpoint must not be empty", "", ErrInvalidEndpoint)
	}
	upstream, err := ParseEndpoint(upstreamURL)
	if err != nil {
		return nil, newSidecarError("config", err.Error(), "", err)
	}
	common := defaultCommonSidecarConfig(upstream)
	mode := &proxyModeConfig{}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt.applyProxy(&common, mode); err != nil {
			return nil, newSidecarError("config", err.Error(), "", err)
		}
	}
	return launchSidecar(ctx, common, mode)
}

// ReplaySidecar launches `pgsim replay <tracePath>` with mode-safe replay options.
func ReplaySidecar(ctx context.Context, upstreamURL, tracePath string, opts ...ReplayOption) (*ProxySidecar, error) {
	if strings.TrimSpace(upstreamURL) == "" {
		return nil, newSidecarError("config", "upstream endpoint must not be empty", "", ErrInvalidEndpoint)
	}
	upstream, err := ParseEndpoint(upstreamURL)
	if err != nil {
		return nil, newSidecarError("config", err.Error(), "", err)
	}
	if strings.TrimSpace(tracePath) == "" {
		return nil, newSidecarError("config", "tracePath must not be empty", "", nil)
	}
	common := defaultCommonSidecarConfig(upstream)
	mode := &replayModeConfig{tracePath: tracePath}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt.applyReplay(&common, mode); err != nil {
			return nil, newSidecarError("config", err.Error(), "", err)
		}
	}
	return launchSidecar(ctx, common, mode)
}

func launchSidecar(ctx context.Context, common commonSidecarConfig, mode sidecarMode) (*ProxySidecar, error) {
	if common.upstream.IsZero() {
		return nil, newSidecarError("config", "upstream endpoint must not be empty", "", ErrInvalidEndpoint)
	}
	parsedTLS, err := common.tls.parse()
	if err != nil {
		return nil, newSidecarError("config", err.Error(), "", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, newSidecarError("start", err.Error(), "", err)
	}

	explicitBin := ""
	if common.binary != nil {
		if strings.TrimSpace(*common.binary) == "" {
			return nil, newSidecarError("config", "sidecar binary path must not be empty", "", nil)
		}
		explicitBin = *common.binary
	}
	binary, err := ResolveBinary(explicitBin)
	if err != nil {
		return nil, newSidecarError("config", err.Error(), "", err)
	}

	args := buildSidecarArgs(common, mode, parsedTLS)

	s := &ProxySidecar{
		upstream:        common.upstream,
		shutdownTimeout: common.shutdownTimeout,
		waitCh:          make(chan error, 1),
		stderr:          newTailBuffer(maxStderrTailBytes),
	}

	readyCh := make(chan readyResult, 1)
	stdoutWriter := &stdoutEventWriter{
		maxLine: common.maxLineBytes,
		readyCh: readyCh,
		onCompleted: func(outcome completedOutcome) {
			s.eventMu.Lock()
			s.completed = outcome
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

	cmd := exec.CommandContext(context.Background(), binary, args...)
	configureCommandProcessGroup(cmd)
	cmd.Stdout = stdoutWriter
	cmd.Stderr = s.stderr
	if len(common.env) > 0 {
		cmd.Env = append(os.Environ(), common.env...)
	}

	// Keep cmd.Start and cmd.Wait on the same locked OS thread so Linux Pdeathsig fires only
	// when the parent process exits, never when a transient goroutine's thread exits.
	startErrCh := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			startErrCh <- err
			return
		}
		startErrCh <- nil
		err := cmd.Wait()
		stdoutWriter.finish()
		s.waitCh <- err
	}()
	if err := <-startErrCh; err != nil {
		return nil, newSidecarError("start", fmt.Sprintf("start %q: %v", binary, err), "", err)
	}
	s.cmd = cmd

	startupDeadline := time.Now().Add(common.startupTimeout)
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
	rpc, err := DialControlRPC(dialCtx, ready.RPCEndpoint, WithRPCMaxLineBytes(common.maxLineBytes))
	if err != nil {
		s.forceKillAndWait()
		return nil, newSidecarError("start", fmt.Sprintf("connect control RPC %s: %v", ready.RPCEndpoint, err), s.stderr.String(), err)
	}

	s.readyEvent = ready
	s.rpcPtr.Store(rpc)

	s.eventMu.Lock()
	postReadyErr := s.runtimeErr
	completed := s.completed.event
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
func (s *ProxySidecar) RPC() *ControlRPCClient { return s.rpcPtr.Load() }

// CompletedEventJSON returns a defensive copy of the raw completed event JSON, if emitted.
func (s *ProxySidecar) CompletedEventJSON() []byte {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.completed.raw == nil {
		return nil
	}
	return bytes.Clone(s.completed.raw)
}

// CompletedEvent returns the pre-parsed completed event emitted on shutdown, or (nil, nil) if absent.
func (s *ProxySidecar) CompletedEvent() (*CompletedEvent, error) {
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.completed.err != nil {
		return nil, s.completed.err
	}
	return s.completed.event, nil
}

// ConnectionURL rewrites base to route through this sidecar with appName.
func (s *ProxySidecar) ConnectionURL(base Endpoint, appName string) Endpoint {
	return base.Rewrite(s.readyEvent.ProxyEndpoint, appName)
}

// UnregisteredWorker returns an unregistered Worker handle bound to this sidecar's RPC client,
// proxy endpoint, and upstream URL.
func (s *ProxySidecar) UnregisteredWorker(id WorkerID) *Worker {
	return NewWorkerWithURL(id, s.rpcPtr.Load(), s.readyEvent.ProxyEndpoint, s.upstream)
}

// Worker constructs and automatically registers a Worker with the broker using ctx.
func (s *ProxySidecar) Worker(ctx context.Context, id WorkerID) (*Worker, error) {
	if s.closed.Load() {
		return nil, newSidecarError("worker", ErrSidecarClosed.Error(), "", ErrSidecarClosed)
	}
	w := s.UnregisteredWorker(id)
	if err := w.Register(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func (s *ProxySidecar) processGroupID() int {
	if s.cmd != nil && s.cmd.Process != nil {
		return s.cmd.Process.Pid
	}
	return 0
}

func (s *ProxySidecar) forceKillAndWait() {
	pgid := s.processGroupID()
	select {
	case <-s.waitCh:
		reapProcessGroup(pgid, 0)
		return
	default:
	}

	if s.cmd != nil && s.cmd.Process != nil {
		_ = killProcess(s.cmd.Process)
	}
	<-s.waitCh
	reapProcessGroup(pgid, 0)
}

func (s *ProxySidecar) recordExitErr(graceful bool, waitErr error) {
	s.eventMu.Lock()
	runtimeErr := s.runtimeErr
	completed := s.completed.event
	completedErr := s.completed.err
	s.eventMu.Unlock()
	if runtimeErr != nil && completed == nil {
		copied := *runtimeErr
		copied.Stderr = s.stderr.String()
		s.closeErr = &copied
		return
	}
	if runtimeErr == nil && completedErr != nil {
		var se *SidecarError
		if errors.As(completedErr, &se) {
			copied := *se
			copied.Stderr = s.stderr.String()
			s.closeErr = &copied
		} else {
			s.closeErr = newSidecarError("completed", completedErr.Error(), s.stderr.String(), completedErr)
		}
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

		pgid := s.processGroupID()
		if graceful {
			remaining := time.Until(shutdownDeadline)
			if remaining > 0 {
				timer := time.NewTimer(remaining)
				defer timer.Stop()

				select {
				case err := <-s.waitCh:
					reapProcessGroup(pgid, defaultTerminateGrace)
					s.recordExitErr(true, err)
					return
				case <-timer.C:
				}
			} else {
				select {
				case err := <-s.waitCh:
					reapProcessGroup(pgid, defaultTerminateGrace)
					s.recordExitErr(true, err)
					return
				default:
				}
			}
		} else {
			select {
			case err := <-s.waitCh:
				reapProcessGroup(pgid, defaultTerminateGrace)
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
			reapProcessGroup(pgid, defaultTerminateGrace)
			s.recordExitErr(graceful, err)
			return
		case <-termTimer.C:
		}

		if s.cmd != nil && s.cmd.Process != nil {
			_ = killProcess(s.cmd.Process)
		}
		err := <-s.waitCh
		reapProcessGroup(pgid, 0)
		s.recordExitErr(graceful, err)
	})
	return s.closeErr
}
