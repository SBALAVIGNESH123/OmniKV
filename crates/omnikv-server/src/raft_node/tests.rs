use super::*;
use axum::{Json, Router, routing::post};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{VoteRequest, VoteResponse};
use std::time::Duration;

#[tokio::test]
async fn snapshot_negotiation_is_per_transfer() {
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use omni_engine::raft_impl::TypeConfig;
    use omni_engine::raft_network::snapshot_wire;
    use openraft::raft::{InstallSnapshotRequest, InstallSnapshotResponse};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = BasicNode::new(listener.local_addr().unwrap());
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let plain = sent.clone();
    let router = Router::new()
        .route(
            "/raft/snapshot",
            post(
                move |headers: HeaderMap, Json(req): Json<InstallSnapshotRequest<TypeConfig>>| {
                    let tx = plain.clone();
                    async move {
                        assert!(
                            !headers
                                .contains_key(omni_engine::raft_network::SNAPSHOT_ATTEMPT_HEADER)
                        );
                        tx.send(false).unwrap();
                        let mut response =
                            Json(InstallSnapshotResponse { vote: req.vote }).into_response();
                        for _ in 0..req.data[0] {
                            response.headers_mut().append(
                                snapshot_wire::HEADER,
                                snapshot_wire::VERSION.parse().unwrap(),
                            );
                        }
                        response
                    }
                },
            ),
        )
        .route(
            snapshot_wire::PATH,
            post(move |headers: HeaderMap, body: axum::body::Bytes| {
                let tx = sent.clone();
                async move {
                    assert_eq!(headers["x-omnikv-raft-auth"], "test");
                    assert!(
                        !headers.contains_key(omni_engine::raft_network::SNAPSHOT_ATTEMPT_HEADER)
                    );
                    let req = snapshot_wire::decode(&body).unwrap();
                    tx.send(true).unwrap();
                    if req.data[0] == 3 {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    Json(InstallSnapshotResponse { vote: req.vote }).into_response()
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut peer = OmniNetwork::new("test").new_client(2, &target).await;
    // The first byte selects how many capability headers the JSON handler returns.
    for (offset, byte, raw) in [
        (0, 1, false),
        (1, 3, true),
        (1, 0, true),
        (0, 0, false),
        (1, 0, false),
        (0, 2, false),
        (1, 0, false),
    ] {
        let req = InstallSnapshotRequest {
            vote: openraft::Vote::new_committed(1, 1),
            meta: openraft::SnapshotMeta::default(),
            offset,
            data: vec![byte],
            done: false,
        };
        let result = peer
            .install_snapshot(req, RPCOption::new(Duration::from_secs(2)))
            .await;
        assert_eq!(result.is_err(), byte == 3);
        assert_eq!(received.try_recv().unwrap(), raw);
        assert!(received.try_recv().is_err());
    }
    for offset in [0, 1] {
        let req = InstallSnapshotRequest {
            vote: openraft::Vote::new_committed(1, 1),
            meta: openraft::SnapshotMeta {
                snapshot_id: "x".repeat(snapshot_wire::MAX_HEADER_BYTES),
                ..Default::default()
            },
            offset,
            data: vec![1],
            done: offset != 0,
        };
        peer.install_snapshot(req, RPCOption::new(Duration::from_secs(2)))
            .await
            .unwrap();
        assert!(
            !received.try_recv().unwrap(),
            "oversized metadata needs JSON"
        );
    }
    server.abort();
}

#[tokio::test]
async fn snapshot_falls_back_only_for_missing_raw_routes() {
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use omni_engine::raft_impl::TypeConfig;
    use omni_engine::raft_network::snapshot_wire;
    use openraft::raft::{InstallSnapshotRequest, InstallSnapshotResponse};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = BasicNode::new(listener.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let json_tx = tx.clone();
    let router = Router::new()
        .route(
            "/raft/snapshot",
            post(
                move |headers: HeaderMap, Json(req): Json<InstallSnapshotRequest<TypeConfig>>| {
                    let tx = json_tx.clone();
                    async move {
                        assert_eq!(headers["x-omnikv-raft-auth"], "peer");
                        let vote = req.vote;
                        tx.send((false, req)).unwrap();
                        (
                            [(snapshot_wire::HEADER, snapshot_wire::VERSION)],
                            Json(InstallSnapshotResponse { vote }),
                        )
                    }
                },
            ),
        )
        .route(
            snapshot_wire::PATH,
            post(move |headers: HeaderMap, body: axum::body::Bytes| {
                let tx = tx.clone();
                async move {
                    assert_eq!(headers["x-omnikv-raft-auth"], "peer");
                    let req = snapshot_wire::decode(&body).unwrap();
                    let code = u16::from_be_bytes(req.data[..2].try_into().unwrap());
                    let vote = req.vote;
                    tx.send((true, req)).unwrap();
                    if code == 200 {
                        Json(InstallSnapshotResponse { vote }).into_response()
                    } else {
                        StatusCode::from_u16(code).unwrap().into_response()
                    }
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut peer = OmniNetwork::new("peer").new_client(2, &target).await;
    for status in [404_u16, 405, 401, 403, 413, 500, 503] {
        let fallback = matches!(status, 404 | 405);
        for (offset, code) in [(0, 200), (2, status), (4, 200)] {
            let req = InstallSnapshotRequest {
                vote: openraft::Vote::new_committed(4, 1),
                meta: openraft::SnapshotMeta::default(),
                offset,
                data: code.to_be_bytes().to_vec(),
                done: offset == 4,
            };
            let result = peer
                .install_snapshot(req.clone(), RPCOption::new(Duration::from_secs(2)))
                .await;
            assert_eq!(result.is_ok(), code == 200 || fallback);
            let raw = offset == 2 || (offset == 4 && !fallback);
            assert_eq!(rx.try_recv().unwrap(), (raw, req.clone()));
            if fallback && offset == 2 {
                assert_eq!(rx.try_recv().unwrap(), (false, req));
            }
            assert!(rx.try_recv().is_err());
        }
    }
    server.abort();
}

#[tokio::test]
async fn snapshot_stops_a_split_chunk_on_a_higher_vote_from_a_json_peer() {
    use omni_engine::raft_impl::TypeConfig;
    use omni_engine::raft_network::snapshot_wire::CHUNK_BYTES;
    use openraft::raft::{InstallSnapshotRequest, InstallSnapshotResponse};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = BasicNode::new(listener.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let higher = openraft::Vote::new_committed(2, 2);
    let router = Router::new().route(
        "/raft/snapshot",
        post(move |Json(req): Json<InstallSnapshotRequest<TypeConfig>>| {
            let tx = tx.clone();
            async move {
                tx.send((req.offset, req.data.len(), req.done)).unwrap();
                let vote = if req.offset == 0 { req.vote } else { higher };
                Json(InstallSnapshotResponse { vote })
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut peer = OmniNetwork::new("peer").new_client(2, &target).await;
    let req = InstallSnapshotRequest {
        vote: openraft::Vote::new_committed(1, 1),
        meta: openraft::SnapshotMeta::default(),
        offset: 0,
        data: vec![1; 3 * CHUNK_BYTES],
        done: true,
    };
    let reply = peer
        .install_snapshot(req, RPCOption::new(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(reply.vote, higher);
    assert_eq!(rx.try_recv().unwrap(), (0, CHUNK_BYTES, false));
    assert_eq!(
        rx.try_recv().unwrap(),
        (CHUNK_BYTES as u64, CHUNK_BYTES, false)
    );
    assert!(rx.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn snapshot_http_timeout_reports_the_rpc_budget_and_peer() {
    use omni_engine::raft_impl::TypeConfig;
    use openraft::error::RPCError;
    use openraft::raft::InstallSnapshotRequest;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = BasicNode::new(listener.local_addr().unwrap());
    let router = Router::new().route("/raft/snapshot", post(std::future::pending::<()>));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut peer = OmniNetwork::default().new_client(9, &target).await;
    let option = RPCOption::new(Duration::from_secs(1));
    let soft = option.soft_ttl();
    let req = InstallSnapshotRequest::<TypeConfig> {
        vote: openraft::Vote::new_committed(1, 2),
        meta: openraft::SnapshotMeta::default(),
        offset: 0,
        data: vec![42],
        done: true,
    };
    let result = tokio::time::timeout(option.hard_ttl(), peer.install_snapshot(req, option))
        .await
        .expect("HTTP timed out after Raft cancellation");
    server.abort();
    let Err(RPCError::Timeout(err)) = result else {
        panic!("expected timeout, got {result:?}")
    };
    assert_eq!(err.action, openraft::RPCTypes::InstallSnapshot);
    assert_eq!((err.id, err.target, err.timeout), (2, 9, soft));
}

#[tokio::test]
async fn snapshot_chunk_fits_slow_legacy_peer_budget() {
    use omni_engine::raft_impl::TypeConfig;
    use openraft::raft::{InstallSnapshotRequest, InstallSnapshotResponse};

    let config = raft_config_from(&ServerConfig::default()).unwrap();
    assert_eq!(config.install_snapshot_timeout(), Duration::from_secs(5));
    let size = usize::try_from(config.snapshot_max_chunk_size).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = BasicNode::new(listener.local_addr().unwrap());
    let router = Router::new()
        .route(
            "/raft/snapshot",
            post(move |body: axum::body::Bytes| async move {
                // Charge the encoded body for 10 Mbit/s plus 100 ms round trip.
                let micros = u64::try_from(body.len()).unwrap() * 8 / 10;
                tokio::time::sleep(Duration::from_micros(micros + 100_000)).await;
                let chunk: InstallSnapshotRequest<TypeConfig> =
                    serde_json::from_slice(&body).unwrap();
                assert_eq!(chunk.data.len(), size);
                Json(InstallSnapshotResponse { vote: chunk.vote })
            }),
        )
        .layer(axum::extract::DefaultBodyLimit::max(
            crate::raft_routes::MAX_RAFT_RPC_BODY_BYTES,
        ));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut peer = OmniNetwork::default().new_client(2, &target).await;
    for offset in [0, config.snapshot_max_chunk_size] {
        let chunk = InstallSnapshotRequest {
            vote: openraft::Vote::new_committed(1, 1),
            meta: openraft::SnapshotMeta::default(),
            offset,
            data: vec![b'x'; size],
            done: offset != 0,
        };
        let option = RPCOption::new(config.install_snapshot_timeout());
        tokio::time::timeout(option.hard_ttl(), peer.install_snapshot(chunk, option))
            .await
            .expect("snapshot chunk exceeded the default RPC deadline")
            .unwrap();
    }
    server.abort();
}

struct TestCa {
    params: rcgen::CertificateParams,
    key: rcgen::KeyPair,
    pem: Vec<u8>,
}

impl TestCa {
    fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate().unwrap();
        let pem = params.self_signed(&key).unwrap().pem().into_bytes();
        Self { params, key, pem }
    }

    fn peer(&self, host: &str) -> (ServerTls, Vec<u8>) {
        let mut params = rcgen::CertificateParams::new(vec![host.to_string()]).unwrap();
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = rcgen::KeyPair::generate().unwrap();
        let issuer = rcgen::Issuer::from_params(&self.params, &self.key);
        let cert = params.signed_by(&key, &issuer).unwrap();
        let identity = format!("{}{}", cert.pem(), key.serialize_pem()).into_bytes();
        let tls = ServerTls {
            certs: vec![cert.der().clone()],
            key: rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            posture: crate::tls::TlsPosture::Operator {
                cert_path: "test certificate".into(),
                key_path: "test key".into(),
                n_certs: 1,
            },
        };
        (tls, identity)
    }
}

fn mock_peer(tls: ServerTls, ca: &[u8]) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let config = raft_server_tls_config(tls, Some(ca)).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route(
        "/raft/vote",
        post(|Json(request): Json<VoteRequest<u64>>| async move {
            Json(VoteResponse::new(request.vote, None, true))
        }),
    );
    let server = axum_server::from_tcp_rustls(listener, config).unwrap();
    let handle = tokio::spawn(async move {
        server.serve(app.into_make_service()).await.unwrap();
    });
    (addr, handle)
}

async fn vote_succeeds(mut network: OmniNetwork, addr: SocketAddr) -> bool {
    let mut client = network
        .new_client(
            2,
            &BasicNode {
                addr: addr.to_string(),
            },
        )
        .await;
    matches!(
        client
            .vote(
                VoteRequest::new(openraft::Vote::new(1, 1), None),
                RPCOption::new(Duration::from_secs(2)),
            )
            .await,
        Ok(response) if response.vote_granted
    )
}

#[tokio::test]
async fn raft_mutual_tls_accepts_trusted_peers_and_rejects_untrusted_peers() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let ca = TestCa::new();
    let (server_tls, client_identity) = ca.peer("127.0.0.1");
    let (addr, handle) = mock_peer(server_tls, &ca.pem);
    let trusted =
        OmniNetwork::new_tls("peer-secret", Some(&ca.pem), Some(&client_identity), false).unwrap();
    assert!(
        vote_succeeds(trusted, addr).await,
        "trusted peer RPC must complete"
    );

    let anonymous = OmniNetwork::new_tls("peer-secret", Some(&ca.pem), None, false).unwrap();
    assert!(
        !vote_succeeds(anonymous, addr).await,
        "client certificate is required"
    );
    let other_ca = TestCa::new();
    let (_, untrusted_identity) = other_ca.peer("127.0.0.1");
    let untrusted = OmniNetwork::new_tls(
        "peer-secret",
        Some(&ca.pem),
        Some(&untrusted_identity),
        false,
    )
    .unwrap();
    assert!(
        !vote_succeeds(untrusted, addr).await,
        "foreign client CA must be rejected"
    );
    let wrong_trust = OmniNetwork::new_tls(
        "peer-secret",
        Some(&other_ca.pem),
        Some(&client_identity),
        false,
    )
    .unwrap();
    assert!(
        !vote_succeeds(wrong_trust, addr).await,
        "foreign server CA must be rejected"
    );
    handle.abort();
}

#[tokio::test]
async fn raft_mutual_tls_verifies_the_advertised_peer_name() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let ca = TestCa::new();
    let (server_tls, client_identity) = ca.peer("wrong-peer.example");
    let (addr, handle) = mock_peer(server_tls, &ca.pem);
    let network =
        OmniNetwork::new_tls("peer-secret", Some(&ca.pem), Some(&client_identity), false).unwrap();
    assert!(
        !vote_succeeds(network, addr).await,
        "a valid CA cannot substitute the wrong host"
    );
    handle.abort();
}

#[test]
fn raft_network_from_rejects_non_header_safe_tokens_without_leaking_value() {
    for bad_token in [
        "secret-raft-token-0123456789abcdef\n",
        "secret-raft-token-0123456789abcdef\r\n",
        " secret-raft-token-0123456789abcdef",
        "secret-raft-token-0123456789abcdef ",
        "secret-raft-token-\x07-0123456789abcdef",
    ] {
        let mut cfg = ServerConfig::default();
        cfg.raft.auth_token = bad_token.to_string();
        let err = match raft_network_from(&cfg) {
            Ok(_) => panic!("expected invalid raft token to be rejected"),
            Err(err) => err.to_string(),
        };
        assert!(
            err.contains("raft.auth_token") || err.contains("OMNIKV_RAFT_AUTH_TOKEN"),
            "error must name the setting: {err}"
        );
        assert!(
            !err.contains("secret-raft-token"),
            "error must not print the token value: {err}"
        );
    }

    let mut valid_cfg = ServerConfig::default();
    valid_cfg.raft.auth_token = "header-safe-raft-token-0123456789abcdef".into();
    assert!(raft_network_from(&valid_cfg).is_ok());
}

#[tokio::test]
async fn raft_network_from_separates_cert_and_key_pem_blocks_without_trailing_newline() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new();

    let mut params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
    params.extended_key_usages = vec![
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let key = rcgen::KeyPair::generate().unwrap();
    let issuer = rcgen::Issuer::from_params(&ca.params, &ca.key);
    let cert = params.signed_by(&key, &issuer).unwrap();

    let ca_path = dir.path().join("ca.pem");
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&ca_path, &ca.pem).unwrap();
    std::fs::write(&cert_path, cert.pem().trim_end()).unwrap();
    std::fs::write(&key_path, key.serialize_pem().trim_end()).unwrap();

    let server_tls = ServerTls {
        certs: vec![cert.der().clone()],
        key: rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        posture: crate::tls::TlsPosture::Operator {
            cert_path: cert_path.to_string_lossy().into_owned(),
            key_path: key_path.to_string_lossy().into_owned(),
            n_certs: 1,
        },
    };
    let (addr, handle) = mock_peer(server_tls, &ca.pem);

    let mut cfg = ServerConfig::default();
    cfg.raft.tls = true;
    cfg.raft.auth_token = "peer-secret".into();
    cfg.raft.tls_ca_path = Some(ca_path.to_string_lossy().into_owned());
    cfg.tls_cert_path = Some(cert_path.to_string_lossy().into_owned());
    cfg.tls_key_path = Some(key_path.to_string_lossy().into_owned());

    let network = raft_network_from(&cfg).expect("PEM blocks without trailing newline must load");
    assert!(vote_succeeds(network, addr).await);
    handle.abort();
}
