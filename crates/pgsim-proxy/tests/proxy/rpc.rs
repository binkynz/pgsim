//! NDJSON Control RPC roundtrip tests over TCP.

use std::net::SocketAddr;

use pgsim_core::{
    choice, coordinator, fault, ids, observer,
    policy::{self, round_robin},
    trace,
};
use pgsim_proxy::{broker, config, rpc, runtime};

async fn assert_hello_and_version_mismatch(client: &mut rpc::ControlRpcClient) {
    match client
        .hello(Some("rust-test".to_owned()), Some("0.1.0".to_owned()))
        .await
        .unwrap()
    {
        rpc::RpcResponse::Hello {
            protocol_version,
            pgsim_version,
            capabilities,
        } => {
            assert_eq!(protocol_version, rpc::PROTOCOL_VERSION);
            assert!(!pgsim_version.is_empty());
            assert!(capabilities.contains(&"checkpoint".to_owned()));
            assert!(capabilities.contains(&"reset_sql".to_owned()));
            assert!(capabilities.contains(&"replay".to_owned()));
        }
        other => panic!("unexpected hello response: {other:?}"),
    }

    match client
        .send(&rpc::RpcRequest::Hello {
            protocol_version: 999,
            sdk: None,
            sdk_version: None,
        })
        .await
        .unwrap()
    {
        rpc::RpcResponse::Error { message } => {
            assert!(message.contains("unsupported control RPC protocol_version"));
        }
        other => panic!("expected version mismatch error, got {other:?}"),
    }
}

#[tokio::test]
async fn control_rpc_register_status_park_done_shutdown() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let cfg = config::ProxyConfig::new(listen, upstream);
        let options = runtime::RuntimeOptions::new(ids::Seed(42), policy::ExplorationMode::Pct)
            .with_rpc_listen(listen);
        let coord =
            coordinator::Coordinator::with_observer(round_robin::RoundRobin::new(), observer::Noop);
        let proxy = pgsim_testdb::TestProxy::start(cfg, options, coord, fault::NoFaults)
            .await
            .unwrap();
        assert!(proxy.doctor().is_healthy());

        let rpc_addr = proxy.rpc_addr().expect("RPC listener must be bound");
        let mut client = rpc::ControlRpcClient::connect(rpc_addr).await.unwrap();
        let w1 = ids::WorkerId(1);

        assert_hello_and_version_mismatch(&mut client).await;

        assert!(matches!(
            client.register(w1).await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        let label = trace::CheckpointLabel::new("after_register").unwrap();
        assert!(matches!(
            client.checkpoint(w1, label.clone()).await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        match client
            .choose(w1, choice::ChoiceDomain::new(3).unwrap())
            .await
            .unwrap()
        {
            rpc::RpcResponse::Choice { value } => assert!(value.get() < 3),
            other => panic!("unexpected choice response: {other:?}"),
        }
        assert!(matches!(
            client.parked(w1).await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        assert!(matches!(
            client.unparked(w1).await.unwrap(),
            rpc::RpcResponse::Ok
        ));

        let status = client.status().await.unwrap();
        match status {
            rpc::RpcResponse::Status { workers, step } => {
                assert_eq!(workers.get(&w1), Some(&coordinator::WorkerState::Parked));
                assert_eq!(step, ids::StepIndex::ZERO);
            }
            other => panic!("unexpected status response: {other:?}"),
        }

        assert!(matches!(
            client.done(w1).await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        assert!(matches!(
            client.shutdown().await.unwrap(),
            rpc::RpcResponse::Ok
        ));
        assert_eq!(
            *proxy.handle().subscribe_shutdown().borrow(),
            broker::ShutdownSignal::Stopping
        );

        let outcome = proxy.shutdown().await.unwrap();
        assert_eq!(outcome.trace.workers(), &[w1]);
        assert!(outcome.trace.events().iter().any(|ev| matches!(
            ev,
            trace::TraceEvent::Checkpoint { worker, label: l, .. }
                if *worker == w1 && *l == label
        )));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn control_rpc_server_handles_malformed_and_oversized_ndjson_lines() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpStream,
    };

    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let upstream = config::UpstreamEndpoint::parse(db.database_url()).unwrap();
        let cfg = config::ProxyConfig::new(listen, upstream);
        let options = runtime::RuntimeOptions::new(ids::Seed(43), policy::ExplorationMode::Pct)
            .with_rpc_listen(listen);
        let coord =
            coordinator::Coordinator::with_observer(round_robin::RoundRobin::new(), observer::Noop);
        let proxy = pgsim_testdb::TestProxy::start(cfg, options, coord, fault::NoFaults)
            .await
            .unwrap();
        let rpc_addr = proxy.rpc_addr().expect("RPC listener must be bound");

        // Malformed JSON returns an error response and keeps the connection usable.
        let mut stream = TcpStream::connect(rpc_addr).await.unwrap();
        stream.write_all(b"not-json\n").await.unwrap();
        stream.flush().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply).await.unwrap();
        let parsed: rpc::RpcResponse = serde_json::from_str(&reply).unwrap();
        assert!(
            matches!(parsed, rpc::RpcResponse::Error { ref message } if message.contains("invalid JSON")),
            "unexpected malformed reply: {parsed:?}"
        );

        let mut ok_stream = reader.into_inner();
        ok_stream.write_all(b"{\"op\":\"status\"}\n").await.unwrap();
        ok_stream.flush().await.unwrap();
        let mut ok_reader = BufReader::new(ok_stream);
        let mut status_reply = String::new();
        ok_reader.read_line(&mut status_reply).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<rpc::RpcResponse>(&status_reply).unwrap(),
            rpc::RpcResponse::Status { .. }
        ));

        // Oversized line returns an error response and closes the stream.
        let mut big_stream = TcpStream::connect(rpc_addr).await.unwrap();
        let mut oversized = vec![b'x'; rpc::MAX_RPC_LINE_BYTES + 128];
        oversized.push(b'\n');
        big_stream.write_all(&oversized).await.unwrap();
        big_stream.flush().await.unwrap();
        let mut big_reader = BufReader::new(big_stream);
        let mut big_reply = String::new();
        big_reader.read_line(&mut big_reply).await.unwrap();
        let big_parsed: rpc::RpcResponse = serde_json::from_str(&big_reply).unwrap();
        assert!(
            matches!(big_parsed, rpc::RpcResponse::Error { ref message } if message.contains("exceeds")),
            "unexpected oversized reply: {big_parsed:?}"
        );
        big_reply.clear();
        assert_eq!(big_reader.read_line(&mut big_reply).await.unwrap(), 0);

        let _ = proxy.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn rpc_framing_vectors_round_trip() {
    let raw = include_str!("../../../../spec/vectors/rpc-framing.json");
    let doc: serde_json::Value = serde_json::from_str(raw).unwrap();

    assert_eq!(
        doc["protocol_version"].as_u64(),
        Some(u64::from(rpc::PROTOCOL_VERSION))
    );

    let requests = doc["requests"].as_array().unwrap();
    assert!(!requests.is_empty());
    for entry in requests {
        let name = entry["name"].as_str().unwrap();
        let payload = &entry["payload"];
        let decoded: rpc::RpcRequest = serde_json::from_value(payload.clone())
            .unwrap_or_else(|err| panic!("request vector `{name}` failed to deserialize: {err}"));
        let reencoded = serde_json::to_value(&decoded)
            .unwrap_or_else(|err| panic!("request vector `{name}` failed to serialize: {err}"));

        assert_eq!(
            &reencoded, payload,
            "request vector `{name}` round-trip mismatch"
        );
    }

    let responses = doc["responses"].as_array().unwrap();
    assert!(!responses.is_empty());
    for entry in responses {
        let name = entry["name"].as_str().unwrap();
        let payload = &entry["payload"];
        let decoded: rpc::RpcResponse = serde_json::from_value(payload.clone())
            .unwrap_or_else(|err| panic!("response vector `{name}` failed to deserialize: {err}"));
        let reencoded = serde_json::to_value(&decoded)
            .unwrap_or_else(|err| panic!("response vector `{name}` failed to serialize: {err}"));

        assert_eq!(
            &reencoded, payload,
            "response vector `{name}` round-trip mismatch"
        );
    }
}
