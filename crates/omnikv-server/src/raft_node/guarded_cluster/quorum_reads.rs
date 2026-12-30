use super::*;
use crate::api::{AppState, build_router};
use axum::body::Body;
use axum::http::Request;
use omni_engine::raft_gateway::quorum_read::PATH;
use tower::ServiceExt;

fn reads(node: &Node) -> axum::Router {
    build_router(AppState {
        scans: crate::ScanBudget::new(1),
        db: node.db.clone(),
        jwt_secret: "a".repeat(40),
        bootstrap_admin_key: "b".repeat(40),
        manifest_path: String::new(),
        wal_path: String::new(),
        backup_dir: String::new(),
        rate_limiter: Arc::new(omni_engine::hardening::RateLimiter::new(1000.0, 100, 100)),
        cluster_gateway: Some(node.gateway.clone()),
        cluster_node_id: Some(node.id),
        cluster_address: Some(node.addr.to_string()),
        read_lag_entries: node.raft.config().max_payload_entries,
    })
}

fn request(path: &str) -> Request<Body> {
    let token = crate::auth::generate_token("reader", "read", &"a".repeat(40), 60).unwrap();
    Request::get(path)
        .header("Authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap()
}

fn read(node: &Node, path: &str, expected: StatusCode) -> serde_json::Value {
    node.gateway.consensus_handle.block_on(async {
        let reply = reads(node).oneshot(request(path)).await.unwrap();
        assert_eq!(reply.status(), expected, "{path} on {}", node.id);
        let headers = reply.headers();
        if path.starts_with("/quorum/") {
            assert_eq!(headers["cache-control"], "no-store");
            if expected == StatusCode::SERVICE_UNAVAILABLE {
                assert!(!headers.contains_key("x-omnikv-read-index"));
            } else {
                let index: u64 = headers["x-omnikv-read-index"]
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                assert!(index > 0 && index <= node.gateway.applied_index());
            }
        }
        let body = axum::body::to_bytes(reply.into_body(), 65536)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    })
}

fn tcp(node: &Node, cmd: &str, key: &str) -> axum::body::Bytes {
    let limits = crate::TcpLimits::new(
        Arc::new(omni_engine::hardening::RateLimiter::new(1000.0, 100, 100)),
        crate::ScanBudget::new(1),
    );
    node.gateway
        .consensus_handle
        .block_on(crate::run_authenticated_command(
            cmd,
            &mut key.splitn(2, char::is_whitespace),
            &node.db,
            "reader",
            "read",
            &limits,
        ))
}

#[test]
fn quorum_reads_on_voters_and_during_quorum_loss() {
    let [leader, a, b] = protocol_cluster();
    let initial = leader.raft.metrics().borrow().last_log_index;
    for node in [&leader, &a, &b] {
        let get = read(node, "/quorum/kv/seed", StatusCode::OK);
        assert_eq!(get["data"]["value"], "ready");
        let scan = read(node, "/quorum/scan?start=seed&end=seed", StatusCode::OK);
        assert_eq!(scan["data"][0]["value"], "ready");
        read(node, "/quorum/kv/absent", StatusCode::NOT_FOUND);
        assert_eq!(tcp(node, "QGET", "seed"), "OK: ready\n");
        assert_eq!(
            tcp(node, "QSCAN", "seed seed"),
            "1 results:\n  seed = ready\n"
        );
    }
    assert_eq!(leader.raft.metrics().borrow().last_log_index, initial);
    for node in [&a, &b] {
        node.raft.runtime_config().elect(false);
        node.faults.offline.store(true, Ordering::SeqCst);
    }
    for node in [&leader, &a] {
        read(node, "/kv/seed", StatusCode::OK);
        read(node, "/quorum/kv/seed", StatusCode::SERVICE_UNAVAILABLE);
        read(
            node,
            "/quorum/scan?start=seed",
            StatusCode::SERVICE_UNAVAILABLE,
        );
        assert_eq!(tcp(node, "QGET", "seed"), "ERROR: QUORUM_UNAVAILABLE\n");
        assert_eq!(tcp(node, "QSCAN", "seed"), "ERROR: QUORUM_UNAVAILABLE\n");
    }
    for node in [leader, a, b] {
        node.stop();
    }
}

#[test]
fn quorum_reads_wait_for_a_lagging_voter_or_fail_closed() {
    let [leader, a, b] = protocol_cluster();
    a.raft.runtime_config().elect(false);
    a.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("seed", "changed".into()).unwrap();
    let index = leader.db.commit_batch(&batch).unwrap();
    assert!(a.gateway.applied_index() < index);
    assert_eq!(
        read(&a, "/kv/seed", StatusCode::OK)["data"]["value"],
        "ready"
    );
    read(&a, "/quorum/kv/seed", StatusCode::SERVICE_UNAVAILABLE);
    a.faults.offline.store(false, Ordering::SeqCst);
    a.wait_applied(index);
    assert_eq!(
        read(&a, "/quorum/kv/seed", StatusCode::OK)["data"]["value"],
        "changed"
    );
    for node in [leader, a, b] {
        node.stop();
    }
}

#[test]
fn quorum_reads_refuse_incompatible_leaders() {
    let cfg = Node::config(2, "127.0.0.1:0".parse().unwrap());
    let leader = Node::boot_with_router(&cfg, tempfile::tempdir().unwrap(), |router| {
        router.layer(middleware::from_fn(
            |req: Request<Body>, next: Next| async move {
                if req.uri().path() == PATH {
                    return StatusCode::NOT_FOUND.into_response();
                }
                next.run(req).await
            },
        ))
    });
    let [leader, a, b] = protocol_cluster_with_leader(leader);
    read(&a, "/kv/seed", StatusCode::OK);
    read(&a, "/quorum/kv/seed", StatusCode::SERVICE_UNAVAILABLE);
    for node in [leader, a, b] {
        node.stop();
    }
}

#[test]
fn quorum_reads_refuse_learners_and_require_peer_auth() {
    let [leader, a, b] = protocol_cluster();
    leader.gateway.consensus_handle.block_on(async {
        let url = format!("http://{}{PATH}", leader.addr);
        let response = reqwest::Client::new()
            .post(url)
            .header("content-type", "application/json")
            .body("invalid")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    });
    let learner = attach_learner(&leader, 5);
    a.wait_applied(leader.gateway.applied_index());
    read(&a, "/quorum/kv/seed", StatusCode::OK);
    read(&learner, "/kv/seed", StatusCode::OK);
    read(&learner, "/quorum/kv/seed", StatusCode::SERVICE_UNAVAILABLE);
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn quorum_reads_recheck_membership_after_confirming_the_index() {
    let (sent, received) = mpsc::channel();
    let resume = Arc::new(tokio::sync::Notify::new());
    let gate = resume.clone();
    let cfg = Node::config(2, "127.0.0.1:0".parse().unwrap());
    let leader = Node::boot_with_router(&cfg, tempfile::tempdir().unwrap(), |router| {
        router.layer(middleware::from_fn(
            move |req: Request<Body>, next: Next| {
                let sent = sent.clone();
                let gate = gate.clone();
                async move {
                    let hold = req.uri().path() == PATH;
                    let reply = next.run(req).await;
                    if hold {
                        sent.send(reply.status()).unwrap();
                        gate.notified().await;
                    }
                    reply
                }
            },
        ))
    });
    let [leader, a, b] = protocol_cluster_with_leader(leader);
    let gateway = a.gateway.clone();
    let pending = a
        .gateway
        .consensus_handle
        .spawn(async move { gateway.quorum_read_index().await });
    assert_eq!(received.recv_timeout(WAIT).unwrap(), StatusCode::NO_CONTENT);
    let learner = attach_learner(&leader, 5);
    a.wait_applied(leader.gateway.applied_index());
    resume.notify_one();
    assert_eq!(a.gateway.consensus_handle.block_on(pending).unwrap(), None);
    for node in [learner, leader, a, b] {
        node.stop();
    }
}
