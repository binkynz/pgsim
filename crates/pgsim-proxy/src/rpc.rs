//! Line-delimited JSON (NDJSON) Control RPC protocol, server, and client.

use std::{collections::BTreeMap, fmt, net::SocketAddr, time::Duration};

use pgsim_core::{choice, clock, coordinator, effect, ids, trace};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::watch,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

use crate::{broker, error};

/// Grace period allowing connected RPC clients to flush in-flight responses on shutdown.
const RPC_SHUTDOWN_GRACE: Duration = Duration::from_millis(500);

/// Per-message read/write timeout enforced on Control RPC server and client sockets.
const DEFAULT_RPC_IO_TIMEOUT: Duration = Duration::from_secs(30);

/// Extra byte allowance for a trailing `\r\n` terminator beyond [`MAX_RPC_LINE_BYTES`].
const MAX_RPC_LINE_TERMINATOR_BYTES: usize = 2;

/// Control RPC protocol version negotiated by [`RpcRequest::Hello`].
pub const PROTOCOL_VERSION: u32 = 1;

/// Capability flags advertised by [`RpcResponse::Hello`].
const RPC_CAPABILITIES: [&str; 5] = [
    "checkpoint",
    "reset_sql",
    "replay",
    "clock",
    "external_effects",
];

/// Maximum accepted NDJSON request line length on [`ControlRpcServer`] in bytes.
///
/// Prevents an unauthenticated local peer from exhausting proxy memory via an unbounded line.
pub const MAX_RPC_LINE_BYTES: usize = 64 * 1024;

/// Request sent from a harness or worker over the local NDJSON Control RPC socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "op", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RpcRequest {
    /// Negotiates the Control RPC protocol version and discovers proxy capabilities.
    Hello {
        /// Client protocol version (must match [`PROTOCOL_VERSION`]).
        protocol_version: u32,
        /// Optional client SDK identifier.
        #[serde(default)]
        sdk: Option<String>,
        /// Optional client SDK version string.
        #[serde(default)]
        sdk_version: Option<String>,
    },
    /// Registers a logical worker with the broker.
    Register {
        /// Worker identifier.
        worker: ids::WorkerId,
    },
    /// Records a validated non-secret developer checkpoint for `worker`.
    Checkpoint {
        /// Worker identifier.
        worker: ids::WorkerId,
        /// Validated non-secret developer label.
        label: trace::CheckpointLabel,
    },
    /// Schedules a cross-service external side-effect step for `(worker, label)`.
    ExternalStep {
        /// Worker identifier.
        worker: ids::WorkerId,
        /// Validated non-secret external effect label.
        label: trace::EffectLabel,
    },
    /// Marks a worker temporarily parked outside the database.
    Parked {
        /// Worker identifier.
        worker: ids::WorkerId,
    },
    /// Marks a previously parked worker runnable again.
    Unparked {
        /// Worker identifier.
        worker: ids::WorkerId,
    },
    /// Marks a worker finished, releasing any locks it held.
    Done {
        /// Worker identifier.
        worker: ids::WorkerId,
    },
    /// Requests a deterministic choice in `0..domain.len()` for `worker`.
    Choose {
        /// Worker identifier.
        worker: ids::WorkerId,
        /// Non-zero domain cardinality (`>= 1`).
        #[serde(rename = "domain_len")]
        domain: choice::ChoiceDomain,
    },
    /// Queries current worker states and the completed-step counter.
    Status,
    /// Queries the current virtual clock timestamp.
    ClockNow,
    /// Advances the virtual clock by `delta_us` and synchronizes PostgreSQL.
    AdvanceClock {
        /// Optional worker requesting the advance.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker: Option<ids::WorkerId>,
        /// Microsecond increment applied to the virtual clock.
        delta_us: clock::ClockDelta,
    },
    /// Requests graceful proxy and RPC server shutdown.
    Shutdown,
}

/// Response returned for each [`RpcRequest`] line over the NDJSON Control RPC socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "status", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RpcResponse {
    /// Request succeeded.
    Ok,
    /// Protocol negotiation reply to [`RpcRequest::Hello`].
    Hello {
        /// Server protocol version ([`PROTOCOL_VERSION`]).
        protocol_version: u32,
        /// Proxy crate version string.
        pgsim_version: String,
        /// Supported capability tags.
        capabilities: Vec<String>,
    },
    /// Value selected in reply to [`RpcRequest::Choose`].
    Choice {
        /// Zero-based value within the requested domain.
        value: choice::ChoiceValue,
    },
    /// Snapshot returned in reply to [`RpcRequest::Status`].
    Status {
        /// Current lifecycle state for each registered worker.
        #[serde(with = "worker_map_serde")]
        #[cfg_attr(
            feature = "schema",
            schemars(schema_with = "worker_map_serde::json_schema")
        )]
        workers: BTreeMap<ids::WorkerId, coordinator::WorkerState>,
        /// Zero-based completed-step counter.
        step: ids::StepIndex,
    },
    /// Current virtual timestamp returned in reply to [`RpcRequest::ClockNow`] or
    /// [`RpcRequest::AdvanceClock`].
    Clock {
        /// Virtual UTC timestamp in microseconds since Unix epoch.
        now_us: clock::SimTimestamp,
    },
    /// Outcome returned in reply to [`RpcRequest::ExternalStep`].
    ExternalStep {
        /// External fault class injected at this step, or omitted when execution may proceed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fault: Option<effect::ExternalFault>,
    },
    /// Request failed with a human-readable error message.
    Error {
        /// Error details.
        message: String,
    },
}

/// Serde adapter allowing `BTreeMap<WorkerId, WorkerState>` to round-trip through JSON object keys.
mod worker_map_serde {
    use std::collections::BTreeMap;

    use pgsim_core::{coordinator, ids};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

    pub(super) fn serialize<S>(
        map: &BTreeMap<ids::WorkerId, coordinator::WorkerState>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let encoded: BTreeMap<String, coordinator::WorkerState> = map
            .iter()
            .map(|(worker, state)| (worker.0.to_string(), *state))
            .collect();

        encoded.serialize(serializer)
    }

    fn is_canonical_decimal(key: &str) -> bool {
        key == "0"
            || (matches!(key.as_bytes().first(), Some(b'1'..=b'9'))
                && key.bytes().all(|b| b.is_ascii_digit()))
    }

    pub(super) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<ids::WorkerId, coordinator::WorkerState>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = BTreeMap::<String, coordinator::WorkerState>::deserialize(deserializer)?;
        let mut decoded = BTreeMap::new();

        for (key, state) in raw {
            if !is_canonical_decimal(&key) {
                return Err(D::Error::custom(format!(
                    "invalid worker id key `{key}`: expected canonical non-negative decimal"
                )));
            }

            let id = key
                .parse::<u32>()
                .map_err(|err| D::Error::custom(format!("invalid worker id key `{key}`: {err}")))?;
            decoded.insert(ids::WorkerId(id), state);
        }

        Ok(decoded)
    }

    #[cfg(feature = "schema")]
    pub(super) fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let value_schema = generator.subschema_for::<coordinator::WorkerState>();

        schemars::json_schema!({
            "type": "object",
            "propertyNames": {
                "pattern": "^(0|[1-9][0-9]*)$"
            },
            "additionalProperties": value_schema,
            "description": "Map of canonical non-negative decimal WorkerId keys (0..=u32::MAX) to WorkerState values."
        })
    }
}

/// TCP server serving NDJSON [`RpcRequest`] / [`RpcResponse`] lines backed by a [`broker::BrokerHandle`].
pub struct ControlRpcServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    broker: broker::BrokerHandle,
}

impl fmt::Debug for ControlRpcServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlRpcServer")
            .field("local_addr", &self.local_addr)
            .field("broker", &self.broker)
            .finish()
    }
}

/// Outcome of reading a single bounded NDJSON line from an RPC socket.
enum LineRead {
    Eof,
    Line(String),
    TooLong,
    InvalidUtf8(std::string::FromUtf8Error),
}

/// Owns the split TCP halves of a live [`ControlRpcClient`] connection.
struct RpcClientConn {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl ControlRpcServer {
    /// Binds a Control RPC listener on `addr` wired to `broker`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] if binding fails.
    pub async fn bind(
        addr: SocketAddr,
        broker: broker::BrokerHandle,
    ) -> Result<Self, error::ProxyError> {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;

        Ok(Self {
            listener,
            local_addr,
            broker,
        })
    }

    /// Returns the actual bound local socket address (useful when binding port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Accepts and serves NDJSON Control RPC connections until shutdown is requested.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] if accepting fails.
    pub async fn serve(self) -> Result<(), error::ProxyError> {
        let mut shutdown_rx = self.broker.subscribe_shutdown();
        let mut clients = JoinSet::new();

        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
                        break;
                    }
                }
                Some(_) = clients.join_next(), if !clients.is_empty() => {}
                accepted = self.listener.accept() => {
                    let (stream, _peer) = accepted?;
                    let handle = self.broker.clone();
                    let client_shutdown = self.broker.subscribe_shutdown();
                    clients.spawn(async move {
                        let _ = Self::handle_client(stream, handle, client_shutdown).await;
                    });
                }
            }
        }

        let drained = timeout(RPC_SHUTDOWN_GRACE, async {
            while clients.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            clients.abort_all();
            while clients.join_next().await.is_some() {}
        }

        Ok(())
    }

    /// Reads one bounded NDJSON line into `buf`, preserving partial bytes across cancellation.
    ///
    /// When `first_byte_timeout` is `None` and `buf` is empty, waits indefinitely for the first
    /// byte so idle persistent connections remain open; once a line begins arriving, enforces a
    /// single overall deadline of `DEFAULT_RPC_IO_TIMEOUT` for completing the line.
    async fn read_bounded_line_into(
        reader: &mut BufReader<OwnedReadHalf>,
        buf: &mut Vec<u8>,
        kind: error::RpcLineKind,
        first_byte_timeout: Option<Duration>,
    ) -> Result<LineRead, error::ProxyError> {
        let max_wire = MAX_RPC_LINE_BYTES.saturating_add(MAX_RPC_LINE_TERMINATOR_BYTES);
        let mut deadline = if !buf.is_empty() {
            Some(Instant::now() + DEFAULT_RPC_IO_TIMEOUT)
        } else {
            first_byte_timeout.map(|dur| Instant::now() + dur)
        };

        loop {
            let remaining = max_wire.saturating_sub(buf.len());
            if remaining == 0 {
                buf.clear();
                return Ok(LineRead::TooLong);
            }

            let limit = u64::try_from(remaining).unwrap_or(u64::MAX);
            let read = match deadline {
                Some(dl) => timeout_at(dl, reader.take(limit).read_until(b'\n', buf))
                    .await
                    .map_err(|_| error::RpcError::Timeout {
                        op: kind.read_timeout_op(),
                    })??,
                None => reader.take(limit).read_until(b'\n', buf).await?,
            };

            if read == 0 {
                if buf.is_empty() {
                    return Ok(LineRead::Eof);
                }
                break;
            }

            if buf.ends_with(b"\n") {
                break;
            }

            if deadline.is_none() {
                deadline = Some(Instant::now() + DEFAULT_RPC_IO_TIMEOUT);
            }
        }

        let mut line_bytes = std::mem::take(buf);

        if line_bytes.last() == Some(&b'\n') {
            line_bytes.pop();
        }
        if line_bytes.last() == Some(&b'\r') {
            line_bytes.pop();
        }

        if line_bytes.len() > MAX_RPC_LINE_BYTES {
            return Ok(LineRead::TooLong);
        }

        match String::from_utf8(line_bytes) {
            Ok(line) => Ok(LineRead::Line(line)),
            Err(err) => Ok(LineRead::InvalidUtf8(err)),
        }
    }

    async fn handle_client(
        stream: TcpStream,
        broker: broker::BrokerHandle,
        mut shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
    ) -> Result<(), error::ProxyError> {
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut line_buf = Vec::new();

        loop {
            let next_line = tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
                        break;
                    }
                    continue;
                }
                next = Self::read_bounded_line_into(
                    &mut reader,
                    &mut line_buf,
                    error::RpcLineKind::Request,
                    None,
                ) => next?,
            };

            let (response, close_after) = match next_line {
                LineRead::Eof => break,
                LineRead::Line(line) if line.trim().is_empty() => continue,
                LineRead::Line(line) => match serde_json::from_str::<RpcRequest>(&line) {
                    Ok(request) => (Self::dispatch(request, &broker).await, false),
                    Err(err) => (
                        RpcResponse::Error {
                            message: format!("invalid JSON request: {err}"),
                        },
                        false,
                    ),
                },
                LineRead::TooLong => (
                    RpcResponse::Error {
                        message: error::RpcError::LineTooLong {
                            kind: error::RpcLineKind::Request,
                            limit: MAX_RPC_LINE_BYTES,
                        }
                        .to_string(),
                    },
                    true,
                ),
                LineRead::InvalidUtf8(source) => (
                    RpcResponse::Error {
                        message: error::RpcError::InvalidUtf8 {
                            kind: error::RpcLineKind::Request,
                            source,
                        }
                        .to_string(),
                    },
                    true,
                ),
            };

            let mut encoded = serde_json::to_string(&response).map_err(error::RpcError::Codec)?;
            encoded.push('\n');

            timeout(
                DEFAULT_RPC_IO_TIMEOUT,
                write_half.write_all(encoded.as_bytes()),
            )
            .await
            .map_err(|_| error::RpcError::Timeout {
                op: error::RpcTimeoutOp::Write,
            })??;
            timeout(DEFAULT_RPC_IO_TIMEOUT, write_half.flush())
                .await
                .map_err(|_| error::RpcError::Timeout {
                    op: error::RpcTimeoutOp::Flush,
                })??;

            if close_after || *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
                break;
            }
        }

        Ok(())
    }

    async fn dispatch(request: RpcRequest, broker: &broker::BrokerHandle) -> RpcResponse {
        let result: Result<RpcResponse, error::ProxyError> = match request {
            RpcRequest::Hello {
                protocol_version, ..
            } => {
                if protocol_version != PROTOCOL_VERSION {
                    Err(error::RpcError::UnsupportedVersion {
                        got: protocol_version,
                        expected: PROTOCOL_VERSION,
                    }
                    .into())
                } else {
                    Ok(RpcResponse::Hello {
                        protocol_version: PROTOCOL_VERSION,
                        pgsim_version: env!("CARGO_PKG_VERSION").to_owned(),
                        capabilities: RPC_CAPABILITIES
                            .iter()
                            .map(|cap| (*cap).to_owned())
                            .collect(),
                    })
                }
            }
            RpcRequest::Register { worker } => broker
                .register_worker(worker)
                .await
                .map(|()| RpcResponse::Ok),
            RpcRequest::Checkpoint { worker, label } => broker
                .checkpoint(worker, label)
                .await
                .map(|()| RpcResponse::Ok),
            RpcRequest::ExternalStep { worker, label } => broker
                .external_step(worker, label)
                .await
                .map(|outcome| RpcResponse::ExternalStep {
                    fault: outcome.fault(),
                }),
            RpcRequest::Parked { worker } => {
                broker.mark_parked(worker).await.map(|()| RpcResponse::Ok)
            }
            RpcRequest::Unparked { worker } => {
                broker.mark_unparked(worker).await.map(|()| RpcResponse::Ok)
            }
            RpcRequest::Done { worker } => broker.mark_done(worker).await.map(|()| RpcResponse::Ok),
            RpcRequest::Choose { worker, domain } => broker
                .choose(worker, domain)
                .await
                .map(|value| RpcResponse::Choice { value }),
            RpcRequest::Status => broker.status().await.map(|s| RpcResponse::Status {
                workers: s.workers,
                step: s.step,
            }),
            RpcRequest::ClockNow => broker
                .clock_now()
                .await
                .map(|now_us| RpcResponse::Clock { now_us }),
            RpcRequest::AdvanceClock { worker, delta_us } => broker
                .advance_clock(worker, delta_us)
                .await
                .map(|now_us| RpcResponse::Clock { now_us }),
            RpcRequest::Shutdown => {
                broker.signal_shutdown();
                Ok(RpcResponse::Ok)
            }
        };

        result.unwrap_or_else(|err| RpcResponse::Error {
            message: err.to_string(),
        })
    }
}

/// Async NDJSON client talking to a [`ControlRpcServer`].
pub struct ControlRpcClient {
    conn: Option<RpcClientConn>,
}

impl fmt::Debug for ControlRpcClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlRpcClient")
            .field(
                "peer_addr",
                &self.conn.as_ref().and_then(|c| c.writer.peer_addr().ok()),
            )
            .finish()
    }
}

impl ControlRpcClient {
    /// Connects to a running [`ControlRpcServer`] at `addr`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] if connecting fails.
    pub async fn connect(addr: SocketAddr) -> Result<Self, error::ProxyError> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        let (read_half, write_half) = stream.into_split();

        Ok(Self {
            conn: Some(RpcClientConn {
                reader: BufReader::new(read_half),
                writer: write_half,
            }),
        })
    }

    /// Sends a single [`RpcRequest`] line and awaits its [`RpcResponse`] line.
    ///
    /// Any transport, timeout, framing, or JSON decoding failure poisons and closes this client
    /// so subsequent calls cannot read stale bytes from a desynchronized socket.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on JSON codec errors, socket errors, timeouts, oversized
    /// response lines, unexpected EOF, or when the client has already been closed.
    pub async fn send(&mut self, request: &RpcRequest) -> Result<RpcResponse, error::ProxyError> {
        let conn = self.conn.as_mut().ok_or(error::RpcError::ClientClosed)?;
        let mut encoded = serde_json::to_string(request).map_err(error::RpcError::Codec)?;
        encoded.push('\n');

        let result = async {
            timeout(
                DEFAULT_RPC_IO_TIMEOUT,
                conn.writer.write_all(encoded.as_bytes()),
            )
            .await
            .map_err(|_| error::RpcError::Timeout {
                op: error::RpcTimeoutOp::Write,
            })??;
            timeout(DEFAULT_RPC_IO_TIMEOUT, conn.writer.flush())
                .await
                .map_err(|_| error::RpcError::Timeout {
                    op: error::RpcTimeoutOp::Flush,
                })??;

            let mut buf = Vec::new();
            let line = match ControlRpcServer::read_bounded_line_into(
                &mut conn.reader,
                &mut buf,
                error::RpcLineKind::Response,
                Some(DEFAULT_RPC_IO_TIMEOUT),
            )
            .await?
            {
                LineRead::Eof => {
                    return Err(error::ProxyError::UnexpectedEof("control RPC response"));
                }
                LineRead::Line(line) => line,
                LineRead::TooLong => {
                    return Err(error::RpcError::LineTooLong {
                        kind: error::RpcLineKind::Response,
                        limit: MAX_RPC_LINE_BYTES,
                    }
                    .into());
                }
                LineRead::InvalidUtf8(source) => {
                    return Err(error::RpcError::InvalidUtf8 {
                        kind: error::RpcLineKind::Response,
                        source,
                    }
                    .into());
                }
            };

            Ok(serde_json::from_str(&line).map_err(error::RpcError::Codec)?)
        }
        .await;

        if result.is_err() {
            self.conn = None;
        }

        result
    }

    /// Sends [`RpcRequest::Hello`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn hello(
        &mut self,
        sdk: Option<String>,
        sdk_version: Option<String>,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Hello {
            protocol_version: PROTOCOL_VERSION,
            sdk,
            sdk_version,
        })
        .await
    }

    /// Sends [`RpcRequest::Register`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn register(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Register { worker }).await
    }

    /// Sends [`RpcRequest::Checkpoint`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn checkpoint(
        &mut self,
        worker: ids::WorkerId,
        label: trace::CheckpointLabel,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Checkpoint { worker, label }).await
    }

    /// Sends [`RpcRequest::ExternalStep`] and returns the broker's typed outcome.
    ///
    /// # Errors
    ///
    /// Propagates transport, framing, server error responses, or unexpected response variants.
    pub async fn external_step(
        &mut self,
        worker: ids::WorkerId,
        label: trace::EffectLabel,
    ) -> Result<effect::ExternalStepOutcome, error::ProxyError> {
        match self
            .send(&RpcRequest::ExternalStep { worker, label })
            .await?
        {
            RpcResponse::ExternalStep { fault: None } => Ok(effect::ExternalStepOutcome::Proceed),
            RpcResponse::ExternalStep { fault: Some(fault) } => {
                Ok(effect::ExternalStepOutcome::InjectFault { fault })
            }
            RpcResponse::Error { message } => Err(error::RpcError::Server { message }.into()),
            other => Err(error::RpcError::UnexpectedResponse {
                expected: "external_step",
                got: format!("{other:?}"),
            }
            .into()),
        }
    }

    /// Sends [`RpcRequest::Parked`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn parked(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Parked { worker }).await
    }

    /// Sends [`RpcRequest::Unparked`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn unparked(
        &mut self,
        worker: ids::WorkerId,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Unparked { worker }).await
    }

    /// Sends [`RpcRequest::Done`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn done(&mut self, worker: ids::WorkerId) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Done { worker }).await
    }

    /// Sends [`RpcRequest::Choose`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Choose { worker, domain }).await
    }

    /// Sends [`RpcRequest::Status`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn status(&mut self) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Status).await
    }

    /// Sends [`RpcRequest::ClockNow`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn clock_now(&mut self) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::ClockNow).await
    }

    /// Sends [`RpcRequest::AdvanceClock`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn advance_clock(
        &mut self,
        worker: Option<ids::WorkerId>,
        delta: clock::ClockDelta,
    ) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::AdvanceClock {
            worker,
            delta_us: delta,
        })
        .await
    }

    /// Sends [`RpcRequest::Shutdown`].
    ///
    /// # Errors
    ///
    /// Propagates transport or server errors.
    pub async fn shutdown(&mut self) -> Result<RpcResponse, error::ProxyError> {
        self.send(&RpcRequest::Shutdown).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status_json(workers: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "status": "status",
            "workers": workers,
            "step": 0
        })
    }

    #[test]
    fn status_workers_accepts_canonical_keys_only() {
        let ok: RpcResponse = serde_json::from_value(status_json(serde_json::json!({
            "0": "runnable",
            "42": "done"
        })))
        .unwrap();

        match ok {
            RpcResponse::Status { workers, .. } => {
                assert_eq!(
                    workers.get(&ids::WorkerId(0)),
                    Some(&coordinator::WorkerState::Runnable)
                );
                assert_eq!(
                    workers.get(&ids::WorkerId(42)),
                    Some(&coordinator::WorkerState::Done)
                );
            }
            other => panic!("expected Status response, got {other:?}"),
        }

        for bad_key in ["00", "01", "+1", "-1", "4294967296", "w1", ""] {
            let mut map = serde_json::Map::new();
            map.insert(bad_key.to_owned(), serde_json::json!("runnable"));
            let res: Result<RpcResponse, _> =
                serde_json::from_value(status_json(serde_json::Value::Object(map)));
            assert!(res.is_err(), "expected key `{bad_key}` to be rejected");
        }
    }

    #[tokio::test]
    async fn read_bounded_line_accepts_exact_limit_crlf_and_preserves_partial_buf() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sent_prefix = std::sync::Arc::new(tokio::sync::Notify::new());
        let sent_prefix_client = std::sync::Arc::clone(&sent_prefix);
        let proceed = std::sync::Arc::new(tokio::sync::Notify::new());
        let proceed_client = std::sync::Arc::clone(&proceed);
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let mut payload = vec![b'a'; MAX_RPC_LINE_BYTES];
            payload.extend_from_slice(b"\r\n");
            stream.write_all(&payload[..100]).await.unwrap();
            stream.flush().await.unwrap();
            sent_prefix_client.notify_one();
            proceed_client.notified().await;
            stream.write_all(&payload[100..]).await.unwrap();
            stream.flush().await.unwrap();
        });

        let (server_stream, _) = listener.accept().await.unwrap();
        let (read_half, _write_half) = server_stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut buf = Vec::new();
        let cancelled = tokio::select! {
            _ = ControlRpcServer::read_bounded_line_into(
                &mut reader,
                &mut buf,
                error::RpcLineKind::Request,
                None,
            ) => false,
            () = async {
                sent_prefix.notified().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            } => true,
        };
        assert!(cancelled, "expected mid-line cancellation");
        assert!(!buf.is_empty(), "partial bytes must be preserved in buf");
        assert_eq!(buf.len(), 100);

        proceed.notify_one();
        let line = match ControlRpcServer::read_bounded_line_into(
            &mut reader,
            &mut buf,
            error::RpcLineKind::Request,
            None,
        )
        .await
        .unwrap()
        {
            LineRead::Line(line) => line,
            LineRead::Eof | LineRead::TooLong | LineRead::InvalidUtf8(_) => {
                panic!("expected valid line")
            }
        };
        client.await.unwrap();

        assert_eq!(line.len(), MAX_RPC_LINE_BYTES);
        assert!(line.bytes().all(|b| b == b'a'));
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn rpc_client_rejects_oversized_response_line() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read_half, mut write_half) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let mut req = String::new();
            let _ = reader.read_line(&mut req).await.unwrap();
            let mut resp = vec![b'x'; MAX_RPC_LINE_BYTES + 1];
            resp.push(b'\n');
            let _ = write_half.write_all(&resp).await;
        });

        let mut client = ControlRpcClient::connect(addr).await.unwrap();
        let err = client.send(&RpcRequest::Status).await.unwrap_err();
        server.await.unwrap();

        assert!(
            matches!(
                err,
                error::ProxyError::Rpc(error::RpcError::LineTooLong {
                    kind: error::RpcLineKind::Response,
                    limit: MAX_RPC_LINE_BYTES,
                })
            ),
            "unexpected error: {err:?}"
        );

        let closed_err = client.send(&RpcRequest::Status).await.unwrap_err();
        assert!(
            matches!(
                closed_err,
                error::ProxyError::Rpc(error::RpcError::ClientClosed)
            ),
            "expected poisoned/closed client error, got: {closed_err:?}"
        );
    }

    #[tokio::test]
    async fn rpc_external_step_round_trips_and_advertises_capability() {
        let w1 = ids::WorkerId(1);
        let label = trace::EffectLabel::new("charge_stripe").unwrap();
        let cfg = broker::BrokerConfig::new(
            crate::test_support::default_proxy_config(),
            ids::Seed(1),
            pgsim_core::policy::ExplorationMode::Pct,
        )
        .with_external_faults(effect::ExternalFaultPlan::new(vec![
            effect::ScheduledExternalFault {
                worker: w1,
                occurrence: ids::SiteIndex(0),
                label: Some(label.clone()),
                fault: effect::ExternalFault::Timeout,
            },
        ]));
        let coord = coordinator::Coordinator::with_observer(
            pgsim_core::policy::round_robin::RoundRobin::new(),
            pgsim_core::observer::Noop,
        );
        let (sim_broker, handle_with_faults) = broker::SimBroker::new(
            cfg,
            coord,
            pgsim_core::fault::NoFaults,
            std::sync::Arc::new(crate::test_support::StubControl::new()),
        );

        let broker_task = tokio::spawn(sim_broker.run());
        let server =
            ControlRpcServer::bind("127.0.0.1:0".parse().unwrap(), handle_with_faults.clone())
                .await
                .unwrap();
        let addr = server.local_addr();
        let server_task = tokio::spawn(server.serve());

        let mut client = ControlRpcClient::connect(addr).await.unwrap();
        let RpcResponse::Hello { capabilities, .. } = client.hello(None, None).await.unwrap()
        else {
            panic!("expected hello response");
        };
        assert!(capabilities.iter().any(|c| c == "external_effects"));

        let first = client.external_step(w1, label.clone()).await.unwrap();
        assert_eq!(
            first,
            effect::ExternalStepOutcome::InjectFault {
                fault: effect::ExternalFault::Timeout
            }
        );

        let second = client.external_step(w1, label).await.unwrap();
        assert_eq!(second, effect::ExternalStepOutcome::Proceed);

        let _ = client.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
        drop(client);
        handle_with_faults.shutdown().await.unwrap();
        let _ = broker_task.await.unwrap().outcome.unwrap();

        let proceed_json = serde_json::to_value(RpcResponse::ExternalStep { fault: None }).unwrap();
        assert_eq!(
            proceed_json,
            serde_json::json!({ "status": "external_step" })
        );
        let fault_json = serde_json::to_value(RpcResponse::ExternalStep {
            fault: Some(effect::ExternalFault::AmbiguousOutcome),
        })
        .unwrap();
        assert_eq!(
            fault_json,
            serde_json::json!({ "status": "external_step", "fault": "ambiguous_outcome" })
        );
    }
}
