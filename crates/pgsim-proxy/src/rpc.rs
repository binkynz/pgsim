//! Line-delimited JSON (NDJSON) Control RPC protocol, server, and client.

use std::{collections::BTreeMap, fmt, net::SocketAddr, time::Duration};

use pgsim_core::{choice, coordinator, ids, trace};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::watch,
    task::JoinSet,
    time::timeout,
};

use crate::{broker, error};

/// Grace period allowing connected RPC clients to flush in-flight responses on shutdown.
const RPC_SHUTDOWN_GRACE: Duration = Duration::from_millis(500);

/// Control RPC protocol version negotiated by [`RpcRequest::Hello`].
pub const PROTOCOL_VERSION: u32 = 1;

/// Capability flags advertised by [`RpcResponse::Hello`].
const RPC_CAPABILITIES: [&str; 3] = ["checkpoint", "reset_sql", "replay"];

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

    async fn read_bounded_line(
        reader: &mut BufReader<OwnedReadHalf>,
    ) -> Result<Option<Result<String, RpcResponse>>, error::ProxyError> {
        let mut buf = Vec::new();
        let limit = u64::try_from(MAX_RPC_LINE_BYTES.saturating_add(1)).unwrap_or(u64::MAX);
        let read = reader.take(limit).read_until(b'\n', &mut buf).await?;

        if read == 0 {
            return Ok(None);
        }

        if buf.len() > MAX_RPC_LINE_BYTES && !buf.ends_with(b"\n") {
            return Ok(Some(Err(RpcResponse::Error {
                message: format!("request line exceeds {MAX_RPC_LINE_BYTES} bytes"),
            })));
        }

        if buf.last() == Some(&b'\n') {
            buf.pop();
        }
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }

        if buf.len() > MAX_RPC_LINE_BYTES {
            return Ok(Some(Err(RpcResponse::Error {
                message: format!("request line exceeds {MAX_RPC_LINE_BYTES} bytes"),
            })));
        }

        match String::from_utf8(buf) {
            Ok(line) => Ok(Some(Ok(line))),
            Err(err) => Ok(Some(Err(RpcResponse::Error {
                message: format!("invalid UTF-8 request line: {err}"),
            }))),
        }
    }

    async fn handle_client(
        stream: TcpStream,
        broker: broker::BrokerHandle,
        mut shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
    ) -> Result<(), error::ProxyError> {
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        loop {
            let next_line = tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
                        break;
                    }
                    continue;
                }
                next = Self::read_bounded_line(&mut reader) => match next? {
                    Some(line) => line,
                    None => break,
                },
            };

            let (response, close_after) = match next_line {
                Ok(line) if line.trim().is_empty() => continue,
                Ok(line) => match serde_json::from_str::<RpcRequest>(&line) {
                    Ok(request) => (Self::dispatch(request, &broker).await, false),
                    Err(err) => (
                        RpcResponse::Error {
                            message: format!("invalid JSON request: {err}"),
                        },
                        false,
                    ),
                },
                Err(resp) => (resp, true),
            };

            let mut encoded = serde_json::to_string(&response)
                .map_err(|err| error::ProxyError::RpcProtocol(err.to_string()))?;
            encoded.push('\n');

            write_half.write_all(encoded.as_bytes()).await?;
            write_half.flush().await?;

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
                    Err(error::ProxyError::RpcProtocol(format!(
                        "unsupported control RPC protocol_version {protocol_version} (expected {PROTOCOL_VERSION})"
                    )))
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
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl fmt::Debug for ControlRpcClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlRpcClient")
            .field("peer_addr", &self.writer.peer_addr().ok())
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
            reader: BufReader::new(read_half),
            writer: write_half,
        })
    }

    /// Sends a single [`RpcRequest`] line and awaits its [`RpcResponse`] line.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on JSON codec errors, socket errors, or unexpected EOF.
    pub async fn send(&mut self, request: &RpcRequest) -> Result<RpcResponse, error::ProxyError> {
        let mut encoded = serde_json::to_string(request)
            .map_err(|err| error::ProxyError::RpcProtocol(err.to_string()))?;
        encoded.push('\n');

        self.writer.write_all(encoded.as_bytes()).await?;
        self.writer.flush().await?;

        let mut line = String::new();
        let read = self.reader.read_line(&mut line).await?;
        if read == 0 {
            return Err(error::ProxyError::UnexpectedEof("control RPC response"));
        }

        serde_json::from_str(&line).map_err(|err| error::ProxyError::RpcProtocol(err.to_string()))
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
}
