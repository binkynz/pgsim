package pgsim

import (
	"errors"
	"fmt"
)

// Sentinel errors returned or wrapped by the pgsim Go SDK.
var (
	// ErrClientClosed is returned when a ControlRPCClient operation runs after Close or stream poisoning.
	ErrClientClosed = errors.New("control RPC client is closed")
	// ErrInvalidHostPort is returned when a host:port or [ipv6]:port address is malformed.
	ErrInvalidHostPort = errors.New("invalid host:port address")
	// ErrInvalidEndpoint is returned when a postgres:// or postgresql:// URL is malformed.
	ErrInvalidEndpoint = errors.New("invalid postgres endpoint URL")
	// ErrInvalidCheckpointLabel is returned when a checkpoint label violates length or character rules.
	ErrInvalidCheckpointLabel = errors.New("invalid checkpoint label")
	// ErrInvalidEffectLabel is returned when an external effect label violates length or character rules.
	ErrInvalidEffectLabel = errors.New("invalid effect label")
	// ErrInvalidChoiceDomain is returned when a choice domain length or range is invalid or overflows.
	ErrInvalidChoiceDomain = errors.New("invalid choice domain")
	// ErrInvalidWorkerID is returned when a worker ID string is not a valid uint32 decimal integer.
	ErrInvalidWorkerID = errors.New("invalid worker ID")
	// ErrInvalidEnv is returned when a required or optional PGSIM_* environment variable is missing or malformed.
	ErrInvalidEnv = errors.New("invalid harness environment")
	// ErrNoProxyEndpoint is returned when ConnectionURL is called on a Worker without a proxy endpoint.
	ErrNoProxyEndpoint = errors.New("worker has no proxy endpoint configured")
	// ErrSidecarClosed is returned when a sidecar operation requires an active subprocess that is already closed.
	ErrSidecarClosed = errors.New("sidecar is closed")
)

// ProtocolVersionError reports a Control RPC protocol_version mismatch from either RPC hello or sidecar ready.
type ProtocolVersionError struct {
	ServerVersion   uint32
	ExpectedVersion uint32
	Source          string
}

func (e *ProtocolVersionError) Error() string {
	if e.Source != "" {
		return fmt.Sprintf("pgsim %s protocol_version mismatch: server=%d, expected=%d", e.Source, e.ServerVersion, e.ExpectedVersion)
	}
	return fmt.Sprintf("pgsim protocol_version mismatch: server=%d, expected=%d", e.ServerVersion, e.ExpectedVersion)
}

// ControlRPCError reports a server, transport, framing, validation, or protocol error on the Control RPC stream.
type ControlRPCError struct {
	Op      string
	Status  string
	Message string
	Err     error
}

func (e *ControlRPCError) Error() string {
	msg := e.Message
	if msg == "" && e.Err != nil {
		msg = e.Err.Error()
	}
	if e.Op != "" {
		return fmt.Sprintf("pgsim control RPC %s error: %s", e.Op, msg)
	}
	return fmt.Sprintf("pgsim control RPC error: %s", msg)
}

func (e *ControlRPCError) Unwrap() error {
	return e.Err
}

func newRPCError(op, status, msg string, err error) *ControlRPCError {
	return &ControlRPCError{
		Op:      op,
		Status:  status,
		Message: msg,
		Err:     err,
	}
}

// SidecarError reports a lifecycle, option, framing, protocol, or runtime error from a ProxySidecar.
type SidecarError struct {
	Op      string
	Message string
	Stderr  string
	Err     error
}

func (e *SidecarError) Error() string {
	msg := e.Message
	if msg == "" && e.Err != nil {
		msg = e.Err.Error()
	}
	var base string
	if e.Op != "" {
		base = fmt.Sprintf("pgsim sidecar %s: %s", e.Op, msg)
	} else {
		base = fmt.Sprintf("pgsim sidecar: %s", msg)
	}
	if e.Stderr != "" {
		return base + ": " + e.Stderr
	}
	return base
}

func (e *SidecarError) Unwrap() error {
	return e.Err
}

func newSidecarError(op, msg, stderr string, err error) *SidecarError {
	return &SidecarError{
		Op:      op,
		Message: msg,
		Stderr:  stderr,
		Err:     err,
	}
}
