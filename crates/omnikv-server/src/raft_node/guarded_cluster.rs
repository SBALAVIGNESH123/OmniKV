use super::*;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
use omni_engine::WriteBatch;
use omni_engine::raft_command::RaftCommand;
use omni_engine::raft_gateway::GuardedWrite;
use omni_engine::raft_init::{add_learner, change_membership, remove_learner};
use omni_engine::raft_network::{
    GUARDED_APPEND, GUARDED_CAPABILITY, PROTOCOL_APPEND, PROTOCOL_HEADER, SNAPSHOT_ATTEMPT_HEADER,
    SnapshotOutcome, SnapshotSend, snapshot_wire,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

mod quorum_reads;
mod recovery;

const WAIT: Duration = Duration::from_secs(15);
type SnapshotStart = (u64, axum::http::HeaderValue);

#[derive(Default)]
struct Faults {
    legacy: AtomicBool,
    probe_response: std::sync::Mutex<Option<(StatusCode, &'static str)>>,
    writes_only: AtomicBool,
    unprotected_records: AtomicBool,
    block_protocol: AtomicBool,
    disconnect_after_probe: AtomicBool,
    offline: AtomicBool,
    hold_probe: AtomicBool,
    resume_probe: tokio::sync::Notify,
    snapshot_started: std::sync::Mutex<Option<mpsc::Sender<SnapshotStart>>>,
    snapshot_vote: std::sync::OnceLock<openraft::Vote<u64>>,
    resume_snapshot: tokio::sync::Notify,
    lose_raw_reply: AtomicBool,
    lose_final_reply: AtomicBool,
    raw_frames: std::sync::OnceLock<std::sync::Mutex<Vec<(u64, bool)>>>,
    replace_stream: std::sync::Mutex<Option<std::sync::Weak<OmniRaft>>>,
    snapshot_requests: AtomicUsize,
    recovery: std::sync::OnceLock<recovery::Trace>,
    json_chunks: AtomicUsize,
    hide_raw_route: AtomicBool,
    limit_raw_body: AtomicBool,
    raw_replies: AtomicUsize,
    block_append: AtomicBool,
    block_replication_and_vote: AtomicBool,
}

impl Faults {
    fn drop_final_ack(&self) {
        self.raw_frames.set(std::sync::Mutex::default()).unwrap();
        self.lose_final_reply.store(true, Ordering::SeqCst);
    }

    fn check_final_retry(&self, chunks: usize) {
        assert!(!self.lose_final_reply.load(Ordering::SeqCst));
        assert_eq!(self.json_chunks.load(Ordering::SeqCst), 1);
        let mut expected: Vec<_> = (1..chunks)
            .map(|n| ((n * snapshot_wire::CHUNK_BYTES) as u64, n == chunks - 1))
            .collect();
        expected.push(*expected.last().unwrap());
        let frames = self.raw_frames.get().unwrap().lock().unwrap();
        assert_eq!(*frames, expected, "only the final frame should repeat");
        assert_eq!(self.snapshot_requests.load(Ordering::SeqCst), chunks + 1);
        assert_eq!(self.raw_replies.load(Ordering::SeqCst), chunks);
    }

    fn trace_snapshots(&self) {
        let trace = recovery::Trace::new(std::time::Instant::now(), Duration::ZERO);
        assert!(self.recovery.set(trace).is_ok());
    }

    async fn snapshot_request(
        &self,
        req: axum::extract::Request,
        next: Next,
    ) -> axum::response::Response {
        self.snapshot_requests.fetch_add(1, Ordering::SeqCst);
        if req.uri().path() == snapshot_wire::PATH {
            return self.raw_request(req, next).await;
        }
        self.json_chunks.fetch_add(1, Ordering::SeqCst);
        if let Some(&vote) = self.snapshot_vote.get() {
            return axum::Json(openraft::raft::InstallSnapshotResponse { vote }).into_response();
        }
        next.run(req).await
    }

    async fn raw_request(
        &self,
        req: axum::extract::Request,
        next: Next,
    ) -> axum::response::Response {
        if self.hide_raw_route.load(Ordering::SeqCst) {
            return StatusCode::NOT_FOUND.into_response();
        }
        let limited = self.limit_raw_body.load(Ordering::SeqCst);
        let replace = self.replace_stream.lock().unwrap().take();
        let (req, done) = if replace.is_some()
            || limited
            || self.lose_raw_reply.load(Ordering::SeqCst)
            || self.raw_frames.get().is_some()
        {
            let (parts, body) = req.into_parts();
            let bytes = axum::body::to_bytes(body, crate::raft_routes::MAX_RAFT_RPC_BODY_BYTES)
                .await
                .unwrap();
            if limited && bytes.len() > snapshot_wire::MAX_FRAME_BYTES {
                return StatusCode::PAYLOAD_TOO_LARGE.into_response();
            }
            let mut frame =
                snapshot_wire::decode_with_limit(&bytes, snapshot_wire::MAX_CHUNK_BYTES).unwrap();
            let done = frame.done;
            if let Some(frames) = self.raw_frames.get() {
                frames.lock().unwrap().push((frame.offset, done));
            }
            if let Some(receiver) = replace {
                assert_eq!(frame.offset, snapshot_wire::CHUNK_BYTES as u64);
                // A new stream evicts the acknowledged prefix before this frame arrives.
                frame.meta.snapshot_id.push_str("-replacement");
                frame.offset = 0;
                frame.done = false;
                frame.data.truncate(1);
                receiver
                    .upgrade()
                    .unwrap()
                    .install_snapshot(frame)
                    .await
                    .unwrap();
            }
            (
                axum::extract::Request::from_parts(parts, bytes.into()),
                done,
            )
        } else {
            (req, false)
        };
        let response = next.run(req).await;
        if response.status().is_success() {
            self.raw_replies.fetch_add(1, Ordering::SeqCst);
            if done && self.lose_final_reply.swap(false, Ordering::SeqCst) {
                return std::future::pending().await;
            }
            if !done && self.lose_raw_reply.swap(false, Ordering::SeqCst) {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        response
    }

    async fn pause_request(
        &self,
        path: &str,
        headers: &axum::http::HeaderMap,
        id: u64,
        tx: &mpsc::SyncSender<()>,
    ) {
        if matches!(path, "/raft/snapshot" | snapshot_wire::PATH)
            && let Some(trace) = self.recovery.get()
        {
            trace.record_request(path, headers).await;
        }
        if path == "/raft/snapshot" {
            let started = self.snapshot_started.lock().unwrap().take();
            if let Some(started) = started {
                started
                    .send((id, headers[SNAPSHOT_ATTEMPT_HEADER].clone()))
                    .unwrap();
                self.resume_snapshot.notified().await;
            }
        }
        if path == GUARDED_CAPABILITY && self.hold_probe.load(Ordering::SeqCst) {
            let _ = tx.try_send(());
            self.resume_probe.notified().await;
        }
    }
}

struct Node {
    id: u64,
    addr: SocketAddr,
    db: Arc<OmniKV>,
    raft: Arc<OmniRaft>,
    gateway: Arc<ClusterGateway>,
    server: tokio::task::JoinHandle<()>,
    faults: Arc<Faults>,
    blocked: mpsc::Receiver<()>,
    dir: tempfile::TempDir,
}

fn open(dir: &tempfile::TempDir) -> Arc<OmniKV> {
    OmniKV::open(
        dir.path().join("manifest.json").to_str().unwrap(),
        dir.path().join("wal.bin").to_str().unwrap(),
    )
    .unwrap()
}

impl Node {
    fn start(id: u64) -> Self {
        Self::boot(
            id,
            "127.0.0.1:0".parse().unwrap(),
            tempfile::tempdir().unwrap(),
        )
    }

    fn config(id: u64, addr: SocketAddr) -> ServerConfig {
        let mut cfg = ServerConfig::default();
        cfg.raft.node_id = Some(id);
        cfg.raft.raft_addr = Some(addr.to_string());
        cfg.raft.join_as_learner = true;
        if addr.port() == 0 {
            cfg.raft.advertise_addr = Some(format!("node-{id}:9090"));
        }
        cfg.raft.heartbeat_interval_ms = Some(75);
        cfg.raft.election_timeout_min_ms = Some(450);
        cfg.raft.election_timeout_max_ms = Some(900);
        cfg
    }

    fn boot(id: u64, addr: SocketAddr, dir: tempfile::TempDir) -> Self {
        Self::boot_config(&Self::config(id, addr), dir)
    }

    fn boot_config(cfg: &ServerConfig, dir: tempfile::TempDir) -> Self {
        Self::boot_with_router(cfg, dir, std::convert::identity)
    }

    fn boot_with_router(
        cfg: &ServerConfig,
        dir: tempfile::TempDir,
        wrap: impl FnOnce(axum::Router) -> axum::Router,
    ) -> Self {
        let id = cfg.raft.node_id.unwrap();
        let db = open(&dir);
        let node = boot_cluster_node(cfg, &db).unwrap().unwrap();
        let addr = node.raft_listener.local_addr().unwrap();
        let (tx, blocked) = mpsc::sync_channel(1);
        let faults = Arc::new(Faults::default());
        let control = Arc::clone(&faults);
        let router = build_raft_router(RaftState {
            raft: Arc::clone(&node.raft),
            auth_token: node.auth_token,
        })
        .layer(middleware::from_fn(
            move |req: axum::extract::Request, next: Next| {
                let control = Arc::clone(&control);
                let tx = tx.clone();
                async move {
                    let path = req.uri().path();
                    if control.offline.load(Ordering::SeqCst) {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    if path == GUARDED_CAPABILITY
                        && control.disconnect_after_probe.swap(false, Ordering::SeqCst)
                    {
                        control.offline.store(true, Ordering::SeqCst);
                    }
                    control.pause_request(path, req.headers(), id, &tx).await;
                    if matches!(path, "/raft/snapshot" | snapshot_wire::PATH) {
                        return control.snapshot_request(req, next).await;
                    }
                    if path == GUARDED_CAPABILITY
                        && let Some((status, id)) = *control.probe_response.lock().unwrap()
                    {
                        return (status, [("x-omnikv-guarded-v1", id)]).into_response();
                    }
                    if control.block_replication_and_vote.load(Ordering::SeqCst)
                        && matches!(
                            path,
                            "/raft/append" | GUARDED_APPEND | PROTOCOL_APPEND | "/raft/vote"
                        )
                    {
                        if path == "/raft/vote" {
                            let _ = tx.try_send(());
                        }
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    if control.legacy.load(Ordering::SeqCst)
                        && matches!(path, GUARDED_CAPABILITY | GUARDED_APPEND | PROTOCOL_APPEND)
                    {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    if path == GUARDED_CAPABILITY
                        && control.unprotected_records.load(Ordering::SeqCst)
                    {
                        let mut response = next.run(req).await;
                        response
                            .headers_mut()
                            .insert(PROTOCOL_HEADER, "1".parse().unwrap());
                        return response;
                    }
                    if control.writes_only.load(Ordering::SeqCst) {
                        if path == GUARDED_CAPABILITY {
                            let mut response = next.run(req).await;
                            response.headers_mut().remove(PROTOCOL_HEADER);
                            return response;
                        }
                        if path == PROTOCOL_APPEND {
                            return StatusCode::NOT_FOUND.into_response();
                        }
                    }
                    if (path == GUARDED_APPEND && control.block_append.load(Ordering::SeqCst))
                        || (path == PROTOCOL_APPEND
                            && control.block_protocol.load(Ordering::SeqCst))
                    {
                        let _ = tx.try_send(());
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    next.run(req).await
                }
            },
        ));
        let router = wrap(router);
        let server = node.gateway.consensus_handle.spawn(async move {
            axum::serve(node.raft_listener, router).await.unwrap();
        });
        Self {
            id,
            addr,
            db,
            raft: node.raft,
            gateway: node.gateway,
            server,
            faults,
            blocked,
            dir,
        }
    }

    fn snapshot(&self) -> openraft::Snapshot<omni_engine::raft_impl::TypeConfig> {
        self.gateway
            .consensus_handle
            .block_on(self.raft.get_snapshot())
            .unwrap()
            .unwrap()
    }

    fn wait_applied(&self, index: u64) {
        self.gateway
            .consensus_handle
            .block_on(
                self.raft
                    .wait(Some(WAIT))
                    .applied_index_at_least(Some(index), "replicated"),
            )
            .unwrap();
    }

    fn wait_matched(&self, peer: u64, index: u64) {
        self.gateway
            .consensus_handle
            .block_on(self.raft.wait(Some(WAIT)).metrics(
                |m| {
                    let matched = m.replication.as_ref().and_then(|peers| peers.get(&peer));
                    matches!(matched, Some(Some(log)) if log.index >= index)
                },
                "leader observed peer replication",
            ))
            .unwrap();
    }

    fn stop(self) -> tempfile::TempDir {
        self.server.abort();
        self.gateway.consensus_handle.block_on(async {
            let _ = self.server.await;
            self.raft.shutdown().await.unwrap();
            tokio::time::timeout(WAIT, async {
                while Arc::strong_count(&self.db) > 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("Raft workers released storage");
        });
        self.dir
    }
}

fn cluster() -> [Node; 3] {
    cluster_with_leader(Node::start(2))
}

fn cluster_with_leader(leader: Node) -> [Node; 3] {
    // IDs start at two so the server leaves initialization to the test.
    let nodes = [leader, Node::start(3), Node::start(4)];
    let members: BTreeMap<_, _> = nodes
        .iter()
        .map(|n| (n.id, BasicNode::new(n.addr)))
        .collect();
    let first = &nodes[0];
    first.gateway.consensus_handle.block_on(async {
        first.raft.initialize(members).await.unwrap();
        first
            .raft
            .wait(Some(WAIT))
            .state(openraft::ServerState::Leader, "initial election")
            .await
            .unwrap();
    });
    nodes
}

fn values(db: &OmniKV) -> (Option<String>, Option<String>) {
    let seq = db.get_seq();
    (db.find("k", seq).unwrap(), db.find("other", seq).unwrap())
}

fn replacement<'a>(a: &'a Node, b: &'a Node, old_term: u64) -> &'a Node {
    let survivors = [a.id, b.id];
    let elected = a
        .gateway
        .consensus_handle
        .block_on(a.raft.wait(Some(WAIT)).metrics(
            |m| {
                m.current_term > old_term
                    && m.current_leader.is_some_and(|id| survivors.contains(&id))
            },
            "replacement leader",
        ))
        .unwrap();
    if elected.current_leader == Some(a.id) {
        a
    } else {
        b
    }
}

fn failover(committed: bool) {
    let [leader, a, b] = cluster();
    let mut seed = WriteBatch::new();
    seed.set("other", "original".into()).unwrap();
    let after = leader.db.commit_batch(&seed).unwrap();
    let mut batch = WriteBatch::new();
    batch.set("k", "first".into()).unwrap();
    batch.delete("other").unwrap();
    for node in [&a, &b] {
        node.wait_applied(after);
        node.faults.block_append.store(!committed, Ordering::SeqCst);
    }
    let old_term = leader.raft.metrics().borrow().current_term;
    let db = Arc::clone(&leader.db);
    let batch = Arc::new(batch);
    let request = Arc::clone(&batch);
    let (reply, client) = mpsc::channel();
    drop(client);
    let pending = std::thread::spawn(move || {
        let outcome = db.commit_batch_after_raft_index(&request, after);
        reply.send(outcome).unwrap_err().0
    });
    if committed {
        for node in [&a, &b] {
            node.wait_applied(after + 1);
            assert_eq!(values(&node.db), (Some("first".into()), None));
        }
    } else {
        for node in [&a, &b] {
            node.blocked.recv_timeout(WAIT).unwrap();
            assert_eq!(values(&node.db), (None, Some("original".into())));
        }
        assert!(
            OmniRaftStorage::new(Arc::clone(&leader.db))
                .read_log(after + 1)
                .unwrap()
                .contains("OMNI_AT_V1")
        );
        assert_eq!(leader.gateway.applied_index(), after);
    }
    let old_id = leader.id;
    let old_addr = leader.addr;
    let old_dir = if committed {
        assert_eq!(
            pending.join().unwrap().unwrap(),
            GuardedWrite::Applied(after + 1)
        );
        leader.stop()
    } else {
        let dir = leader.stop();
        assert!(pending.join().unwrap().is_err());
        dir
    };
    let new = replacement(&a, &b, old_term);
    for node in [&a, &b] {
        node.wait_applied(after + 1 + u64::from(committed));
        node.faults.block_append.store(false, Ordering::SeqCst);
        let expected = if committed {
            (Some("first".into()), None)
        } else {
            (None, Some("original".into()))
        };
        assert_eq!(values(&node.db), expected);
    }
    assert_eq!(
        new.db.commit_batch_after_raft_index(&batch, after).unwrap(),
        GuardedWrite::Conflict
    );
    let mut newer = WriteBatch::new();
    newer.set("k", "newer".into()).unwrap();
    newer.set("other", "restored".into()).unwrap();
    let latest = new.db.commit_batch(&newer).unwrap();
    assert_eq!(
        new.db.commit_batch_after_raft_index(&batch, after).unwrap(),
        GuardedWrite::Conflict
    );
    assert_eq!(new.gateway.applied_index(), latest);
    let old = Node::boot(old_id, old_addr, old_dir);
    for node in [&a, &b, &old] {
        node.wait_applied(latest);
        let saved = OmniRaftStorage::new(Arc::clone(&node.db))
            .read_log(after + 1)
            .unwrap();
        assert_eq!(saved.contains("OMNI_AT_V1"), committed);
        assert_eq!(
            values(&node.db),
            (Some("newer".into()), Some("restored".into()))
        );
    }
    for dir in [old.stop(), a.stop(), b.stop()] {
        let db = open(&dir);
        assert_eq!(
            OmniRaftStorage::new(Arc::clone(&db)).last_applied_index(),
            latest
        );
        assert_eq!(values(&db), (Some("newer".into()), Some("restored".into())));
    }
}

#[test]
fn retry_during_election_distinguishes_lag_from_a_consumed_position() {
    let [leader, candidate, lagging] = cluster();
    let mut seed = WriteBatch::new();
    seed.set("other", "original".into()).unwrap();
    let baseline = leader.db.commit_batch(&seed).unwrap();
    candidate.wait_applied(baseline);
    lagging.wait_applied(baseline);

    // Keep capability probes available while the third voter falls behind.
    lagging.raft.runtime_config().elect(false);
    let gate = &lagging.faults.block_replication_and_vote;
    gate.store(true, Ordering::SeqCst);
    let mut update = WriteBatch::new();
    update.set("other", "updated".into()).unwrap();
    let after = leader.db.commit_batch(&update).unwrap();
    let mut batch = WriteBatch::new();
    batch.set("k", "first".into()).unwrap();
    batch.delete("other").unwrap();
    let (reply, client) = mpsc::channel();
    drop(client);
    let lost = reply
        .send(leader.db.commit_batch_after_raft_index(&batch, after))
        .unwrap_err();
    assert_eq!(lost.0.unwrap(), GuardedWrite::Applied(after + 1));
    candidate.wait_applied(after + 1);
    let version = candidate.db.get_seq_for_key("k", u64::MAX);
    assert!(version > 0);
    let term = leader.raft.metrics().borrow().current_term;
    leader.stop();

    lagging.blocked.recv_timeout(WAIT).unwrap();
    candidate
        .gateway
        .consensus_handle
        .block_on(candidate.raft.wait(Some(WAIT)).metrics(
            |m| m.current_term > term && m.state == openraft::ServerState::Candidate,
            "election waiting for the last voter",
        ))
        .unwrap();
    assert_eq!(lagging.gateway.applied_index(), baseline);
    for _ in 0..3 {
        let error = lagging
            .db
            .commit_batch_after_raft_index(&batch, after)
            .unwrap_err();
        assert!(
            matches!(error, omni_engine::OmniError::IoError(ref msg) if msg == "Raft index not yet applied"),
            "{error}"
        );
        assert_eq!(
            candidate
                .db
                .commit_batch_after_raft_index(&batch, after)
                .unwrap(),
            GuardedWrite::Conflict
        );
    }
    assert_eq!(values(&lagging.db), (None, Some("original".into())));
    assert_eq!(candidate.gateway.applied_index(), after + 1);
    gate.store(false, Ordering::SeqCst);

    let elected = replacement(&candidate, &lagging, term);
    assert_eq!(elected.id, candidate.id);
    for node in [&candidate, &lagging] {
        node.wait_applied(after + 2);
        assert_eq!(
            node.db
                .commit_batch_after_raft_index(&batch, after)
                .unwrap(),
            GuardedWrite::Conflict
        );
        assert_eq!(values(&node.db), (Some("first".into()), None));
    }
    assert_eq!(candidate.db.get_seq_for_key("k", u64::MAX), version);
    candidate.stop();
    lagging.stop();
}

#[test]
fn committed_batch_cannot_replay_after_election() {
    failover(true);
}

#[test]
fn election_consumes_uncommitted_batch_position() {
    failover(false);
}

#[test]
fn membership_and_guarded_proposals_exclude_each_other() {
    check_membership_exclusion(false);
}

#[test]
fn gateways_for_the_same_raft_node_share_admission() {
    check_membership_exclusion(true);
}

fn check_membership_exclusion(second_gateway: bool) {
    let [leader, a, b] = cluster();
    let learner = Node::start(5);
    let addr = learner.addr.to_string();
    let second = second_gateway.then(|| {
        ClusterGateway::new((*leader.raft).clone()).with_peer_network(OmniNetwork::default())
    });
    let gateway = second.as_ref().unwrap_or(&leader.gateway);
    let mut batch = WriteBatch::new();
    batch.set("k", "initial".into()).unwrap();
    let after = leader.db.commit_batch(&batch).unwrap();
    for peer in [&a, &b] {
        peer.wait_applied(after);
        peer.faults.block_append.store(true, Ordering::SeqCst);
    }
    batch.clear();
    batch.set("k", "guarded".into()).unwrap();
    let db = Arc::clone(&leader.db);
    let write = std::thread::spawn(move || db.commit_batch_after_raft_index(&batch, after));
    for peer in [&a, &b] {
        peer.blocked.recv_timeout(WAIT).unwrap();
    }
    let busy = gateway.consensus_handle.block_on(async {
        let mut proposal = std::pin::pin!(gateway.propose(RaftCommand::default()));
        let pending = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(proposal.as_mut().poll(cx).is_pending())
        })
        .await;
        assert!(pending, "proposal bypassed the write-flight lock");
        tokio::time::timeout(WAIT, add_learner(gateway, learner.id, &addr)).await
    });
    for peer in [&a, &b] {
        peer.faults.block_append.store(false, Ordering::SeqCst);
    }
    let err = busy.expect("membership check stalled").unwrap_err();
    assert!(err.to_string().contains("in progress"), "{err}");
    assert_eq!(
        write.join().unwrap().unwrap(),
        GuardedWrite::Applied(after + 1)
    );

    learner.faults.hold_probe.store(true, Ordering::SeqCst);
    let join = std::thread::scope(|scope| {
        let id = learner.id;
        let pending = scope.spawn(move || {
            gateway
                .consensus_handle
                .block_on(add_learner(gateway, id, &addr))
                .map_err(|e| e.to_string())
        });
        learner.blocked.recv_timeout(WAIT).unwrap();
        let mut next = WriteBatch::new();
        next.delete("k").unwrap();
        let result = leader.db.commit_batch_after_raft_index(&next, after + 1);
        let protocol = leader.gateway.record_guarded_protocol();
        learner.faults.hold_probe.store(false, Ordering::SeqCst);
        learner.faults.resume_probe.notify_one();
        assert!(
            protocol
                .unwrap_err()
                .to_string()
                .contains("membership change in progress")
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("membership change in progress")
        );
        pending.join().unwrap()
    });
    join.unwrap();
    learner.wait_applied(after + 2);
    assert_eq!(values(&learner.db).0.as_deref(), Some("guarded"));
    drop(second);
    for node in [leader, a, b, learner] {
        node.stop();
    }
}

#[test]
fn dropping_an_admin_gateway_keeps_admission_until_membership_applies() {
    fn admission_busy(err: &omni_engine::OmniError) -> bool {
        matches!(err, omni_engine::OmniError::IoError(msg) if msg == "Raft membership change in progress")
    }

    let [leader, a, b] = cluster();
    let learner = Node::start(5);
    let mut batch = WriteBatch::new();
    batch.set("k", "original".into()).unwrap();
    let after = leader.db.commit_batch(&batch).unwrap();
    let raft = (*leader.raft).clone();
    let id = learner.id;
    let addr = learner.addr.to_string();
    learner.faults.hold_probe.store(true, Ordering::SeqCst);
    std::thread::scope(|scope| {
        let pending = scope.spawn(move || {
            let admin = ClusterGateway::new(raft.clone()).with_peer_network(OmniNetwork::default());
            admin.consensus_handle.block_on(async {
                let wait = raft.wait(Some(WAIT));
                tokio::select! {
                    result = add_learner(&admin, id, &addr) => panic!("unexpected completion: {result:?}"),
                    result = wait.metrics(|m| m.last_log_index == Some(after + 1), "registration proposed") => {
                        assert_eq!(result.unwrap().last_applied.unwrap().index, after);
                    }
                }
            });
        });
        learner.blocked.recv_timeout(WAIT).unwrap();
        for node in [&a, &b] {
            node.faults
                .block_replication_and_vote
                .store(true, Ordering::SeqCst);
        }
        learner.faults.hold_probe.store(false, Ordering::SeqCst);
        learner.faults.resume_probe.notify_one();
        pending.join().unwrap();
    });
    batch.clear();
    batch.delete("k").unwrap();
    let result = leader.db.commit_batch_after_raft_index(&batch, after);
    for node in [&a, &b] {
        node.faults
            .block_replication_and_vote
            .store(false, Ordering::SeqCst);
    }
    let err = result.unwrap_err();
    assert!(admission_busy(&err), "{err}");
    learner.wait_applied(after + 1);
    assert_eq!(values(&learner.db).0.as_deref(), Some("original"));
    let start = std::time::Instant::now();
    let outcome = loop {
        match leader.db.commit_batch_after_raft_index(&batch, after) {
            Err(err) if admission_busy(&err) => {
                assert!(start.elapsed() < WAIT, "leader never released admission");
                std::thread::sleep(Duration::from_millis(5));
            }
            result => break result.unwrap(),
        }
    };
    assert_eq!(outcome, GuardedWrite::Conflict);
    for node in [leader, a, b, learner] {
        node.stop();
    }
}

#[test]
fn offline_learner_removal_survives_election_and_rejoin() {
    let [leader, a, b] = cluster();
    let learner = Node::start(5);
    let addr = learner.addr.to_string();
    let gateway = &leader.gateway;
    let mut batch = WriteBatch::new();
    batch.set("k", "initial".into()).unwrap();
    leader.db.commit_batch(&batch).unwrap();
    gateway
        .consensus_handle
        .block_on(add_learner(gateway, learner.id, &addr))
        .unwrap();
    let before = gateway.applied_index();
    learner.wait_applied(before);
    let config = gateway.metrics().borrow().membership_config.clone();
    let version = config.log_id().unwrap();
    learner.faults.offline.store(true, Ordering::SeqCst);
    batch.clear();
    batch.delete("k").unwrap();
    let err = leader
        .db
        .commit_batch_after_raft_index(&batch, before)
        .unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");

    gateway.consensus_handle.block_on(async {
        tokio::time::timeout(WAIT, remove_learner(gateway, learner.id, version))
            .await
            .expect("removal waited on the offline learner")
            .unwrap();
    });
    let removed = gateway.applied_index();
    assert_eq!(removed, before + 1);
    for node in [&leader, &a, &b] {
        node.wait_applied(removed);
        let updated = node.gateway.metrics().borrow().membership_config.clone();
        assert!(updated.membership().get_node(&learner.id).is_none());
        assert!(updated.voter_ids().eq(config.voter_ids()));
    }
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, before)
            .unwrap(),
        GuardedWrite::Conflict
    );
    assert_eq!(values(&leader.db).0.as_deref(), Some("initial"));
    batch.clear();
    batch.set("k", "while offline".into()).unwrap();
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, removed)
            .unwrap(),
        GuardedWrite::Applied(removed + 1)
    );
    for node in [&a, &b] {
        node.wait_applied(removed + 1);
    }
    let term = leader.raft.metrics().borrow().current_term;
    let id = leader.id;
    let old_addr = leader.addr;
    let dir = leader.stop();
    let new = replacement(&a, &b, term);
    let old = Node::boot(id, old_addr, dir);
    old.wait_applied(removed + 2);
    for node in [new, &old] {
        let config = node.gateway.metrics().borrow().membership_config.clone();
        assert!(config.membership().get_node(&learner.id).is_none());
    }
    check_learner_rejoin(new, &learner, version);
    for node in [old, a, b, learner] {
        node.stop();
    }
}

fn check_learner_rejoin(leader: &Node, learner: &Node, version: openraft::LogId<u64>) {
    let gateway = &leader.gateway;
    let addr = learner.addr.to_string();
    learner.faults.legacy.store(true, Ordering::SeqCst);
    learner.faults.offline.store(false, Ordering::SeqCst);
    let err = gateway
        .consensus_handle
        .block_on(add_learner(gateway, learner.id, &addr))
        .unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");
    learner.faults.legacy.store(false, Ordering::SeqCst);
    gateway
        .consensus_handle
        .block_on(add_learner(gateway, learner.id, &addr))
        .unwrap();
    let rejoined = gateway.applied_index();
    learner.wait_applied(rejoined);
    assert_eq!(values(&learner.db).0.as_deref(), Some("while offline"));
    let err = gateway
        .consensus_handle
        .block_on(remove_learner(gateway, learner.id, version))
        .unwrap_err();
    assert!(err.to_string().contains("stale"), "{err}");
    assert_eq!(gateway.applied_index(), rejoined);
    assert!(
        gateway
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .learner_ids()
            .any(|id| id == learner.id)
    );
}

#[test]
fn learner_removal_rejects_joint_membership_without_appending() {
    let [leader, a, b] = cluster();
    let learner = Node::start(5);
    let gateway = &leader.gateway;
    gateway.consensus_handle.block_on(async {
        add_learner(gateway, learner.id, &learner.addr.to_string())
            .await
            .unwrap();
    });
    let registered = gateway.applied_index();
    learner.wait_applied(registered);
    let voters = vec![leader.id, a.id];

    // Both new voters are required. Interrupt the two-step change after the joint entry is proposed.
    let blocked = &a.faults.block_replication_and_vote;
    blocked.store(true, Ordering::SeqCst);
    gateway.consensus_handle.block_on(async {
        let wait = leader.raft.wait(Some(WAIT));
        tokio::select! {
            result = leader.raft.change_membership(voters.clone(), false) => {
                panic!("unexpected membership completion: {result:?}");
            }
            result = wait.metrics(|m| m.last_log_index == Some(registered + 1), "joint entry proposed") => {
                assert_eq!(result.unwrap().last_applied.unwrap().index, registered);
            }
        }
    });
    blocked.store(false, Ordering::SeqCst);
    leader.wait_applied(registered + 1);
    let before = gateway.metrics().borrow().clone();
    let config = &before.membership_config;
    assert_eq!(config.membership().get_joint_config().len(), 2);
    assert!(config.membership().learner_ids().any(|id| id == learner.id));
    let version = config.log_id().unwrap();
    let err = gateway
        .consensus_handle
        .block_on(remove_learner(gateway, learner.id, version))
        .unwrap_err();
    assert!(
        err.to_string().contains("joint Raft configuration"),
        "{err}"
    );
    let after = gateway.metrics().borrow().clone();
    assert_eq!(after.last_log_index, before.last_log_index);
    assert_eq!(after.last_applied, before.last_applied);
    assert_eq!(after.membership_config, before.membership_config);

    gateway.consensus_handle.block_on(async {
        change_membership(gateway, voters).await.unwrap();
        let uniform = gateway.metrics().borrow().membership_config.clone();
        assert_eq!(uniform.membership().get_joint_config().len(), 1);
        remove_learner(gateway, learner.id, uniform.log_id().unwrap())
            .await
            .unwrap();
    });
    let updated = gateway.metrics().borrow().membership_config.clone();
    assert!(updated.membership().get_node(&learner.id).is_none());
    for node in [leader, a, b, learner] {
        node.stop();
    }
}

#[test]
fn learner_removal_rejects_voters_and_unknown_ids() {
    let [leader, a, b] = cluster();
    let gateway = &leader.gateway;
    let mut batch = WriteBatch::new();
    batch.set("k", "v".into()).unwrap();
    let before = leader.db.commit_batch(&batch).unwrap();
    let version = gateway
        .metrics()
        .borrow()
        .membership_config
        .log_id()
        .unwrap();
    for id in [leader.id, a.id, b.id, 99] {
        let err = gateway
            .consensus_handle
            .block_on(remove_learner(gateway, id, version))
            .unwrap_err();
        assert!(err.to_string().contains("not a learner"), "{err}");
    }
    assert_eq!(gateway.applied_index(), before);
    for node in [leader, a, b] {
        node.stop();
    }
}

#[test]
fn learner_outage_after_probe_does_not_hold_admission() {
    let [leader, a, b] = cluster();
    let learner = Node::start(5);
    let gateway = &leader.gateway;
    let mut batch = WriteBatch::new();
    batch.set("k", "initial".into()).unwrap();
    let before = leader.db.commit_batch(&batch).unwrap();
    learner
        .faults
        .disconnect_after_probe
        .store(true, Ordering::SeqCst);
    let registration = gateway.consensus_handle.block_on(async {
        tokio::time::timeout(
            WAIT,
            add_learner(gateway, learner.id, &learner.addr.to_string()),
        )
        .await
    });
    registration
        .expect("learner catch-up blocked admission")
        .unwrap();
    let after = gateway.applied_index();
    assert_eq!(after, before + 1);
    assert!(
        leader
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .learner_ids()
            .any(|id| id == learner.id)
    );
    assert_eq!(learner.gateway.applied_index(), 0);

    batch.clear();
    batch.set("k", "recovered".into()).unwrap();
    let write = || leader.db.commit_batch_after_raft_index(&batch, after);
    let err = write().unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");
    let voters = vec![leader.id, a.id, b.id, learner.id];
    learner
        .faults
        .block_replication_and_vote
        .store(true, Ordering::SeqCst);
    learner.faults.offline.store(false, Ordering::SeqCst);
    let err = gateway
        .consensus_handle
        .block_on(change_membership(gateway, voters.clone()))
        .unwrap_err();
    assert!(err.to_string().contains("catch up"), "{err}");
    assert_eq!(gateway.applied_index(), after);

    learner
        .faults
        .block_replication_and_vote
        .store(false, Ordering::SeqCst);
    learner.wait_applied(after);
    assert_eq!(write().unwrap(), GuardedWrite::Applied(after + 1));
    learner.wait_applied(after + 1);
    assert_eq!(values(&learner.db).0.as_deref(), Some("recovered"));
    leader.wait_matched(learner.id, after + 1);
    gateway
        .consensus_handle
        .block_on(change_membership(gateway, voters))
        .unwrap();
    for node in [leader, a, b, learner] {
        node.stop();
    }
}

fn protocol_cluster() -> [Node; 3] {
    protocol_cluster_with_leader(Node::start(2))
}

fn protocol_cluster_with_leader(leader: Node) -> [Node; 3] {
    let nodes = cluster_with_leader(leader);
    let mut batch = WriteBatch::new();
    batch.set("seed", "ready".into()).unwrap();
    let index = nodes[0].db.commit_batch(&batch).unwrap();
    for voter in &nodes {
        voter.wait_applied(index);
    }
    nodes
}

#[test]
fn explicit_learner_waits_for_admission_and_replicates() {
    let [leader, a, b] = protocol_cluster();
    let mut cfg = Node::config(5, "127.0.0.1:0".parse().unwrap());
    cfg.raft.join_as_learner = true;
    cfg.raft.advertise_addr = Some("learner:9090".into());
    let learner = Node::boot_config(&cfg, tempfile::tempdir().unwrap());
    assert!(
        !learner
            .gateway
            .consensus_handle
            .block_on(learner.raft.is_initialized())
            .unwrap()
    );
    let learner = join_learner(&leader, learner);
    let mut batch = WriteBatch::new();
    batch.set("joined", "replicated".into()).unwrap();
    let index = leader.db.commit_batch(&batch).unwrap();
    learner.wait_applied(index);
    assert_eq!(
        learner
            .db
            .find_latest_internal("joined")
            .unwrap()
            .as_deref(),
        Some("replicated")
    );
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn readiness_tracks_learner_admission_and_quorum_loss() {
    use crate::api::readiness::check_replica;
    use openraft::{RaftStorage, Vote};

    let [leader, a, b] = protocol_cluster();
    let check = |node: &Node, write| {
        node.gateway.consensus_handle.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(1),
                check_replica(
                    &node.gateway,
                    node.id,
                    &node.addr.to_string(),
                    write,
                    node.raft.config().max_payload_entries,
                ),
            )
            .await
            .unwrap_or(Err("probe_timeout"))
        })
    };
    assert_eq!(check(&leader, true), Ok(()));
    assert_eq!(check(&a, false), Ok(()));
    assert_eq!(check(&a, true), Err("not_leader"));

    let waiting = Node::start(5);
    let addr = waiting.addr;
    let dir = waiting.stop();
    let vote = Vote::new(leader.raft.metrics().borrow().current_term, leader.id);
    let mut store = OmniRaftStorage::new(open(&dir));
    leader
        .gateway
        .consensus_handle
        .block_on(RaftStorage::save_vote(&mut store, &vote))
        .unwrap();
    drop(store);
    let learner = Node::boot(5, addr, dir);
    assert_eq!(check(&learner, false), Err("membership_pending"));
    let learner = join_learner(&leader, learner);
    let mut batch = WriteBatch::new();
    batch.set("after-admission", "present".into()).unwrap();
    let index = leader.db.commit_batch(&batch).unwrap();
    learner.wait_applied(index);
    assert_eq!(
        learner
            .db
            .find_latest_internal("after-admission")
            .unwrap()
            .as_deref(),
        Some("present")
    );
    assert_eq!(check(&learner, false), Err("learner"));
    assert_eq!(check(&leader, true), Ok(()));

    for peer in [&a, &b] {
        peer.raft.runtime_config().elect(false);
        peer.faults.offline.store(true, Ordering::SeqCst);
    }
    assert!(matches!(
        check(&leader, true),
        Err("quorum_unconfirmed" | "probe_timeout" | "no_leader")
    ));
    for peer in [&a, &b] {
        peer.faults.offline.store(false, Ordering::SeqCst);
        peer.raft.runtime_config().elect(true);
    }
    let deadline = std::time::Instant::now() + WAIT;
    while check(&leader, true).is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "leader did not recover"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[cfg(feature = "snapshot-install-tests")]
#[test]
fn follower_readiness_during_apply() {
    use crate::api::{AppState, build_router};
    use axum::{body::Body, http::Request};
    use omni_engine::failpoints::FailRegistry;
    use tower::ServiceExt;

    const POINT: &str = "raft::before_apply";
    struct Pause(FailRegistry);
    impl Drop for Pause {
        fn drop(&mut self) {
            self.0.clear_hook(POINT);
        }
    }

    let [leader, follower, other] = protocol_cluster();
    let id = follower.gateway.consensus_handle.id();
    let pause = Pause(FailRegistry::new());
    let (started, blocked) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = std::sync::Mutex::new(wait);
    pause.0.set_hook(POINT, move || {
        if tokio::runtime::Handle::current().id() == id {
            let _ = started.send(());
            let _ = wait.lock().unwrap().recv_timeout(WAIT);
        }
    });
    let mut batch = WriteBatch::new();
    batch.set("delayed", "visible".into()).unwrap();
    let index = leader.db.commit_batch(&batch).unwrap();
    blocked.recv_timeout(WAIT).expect("follower reached apply");
    let term = follower.raft.metrics().borrow().current_term;
    let secret = "a".repeat(40);
    let token = crate::auth::generate_token("ops", "cluster", &secret, 60).unwrap();
    let router = build_router(AppState {
        scans: crate::ScanBudget::new(1),
        db: follower.db.clone(),
        jwt_secret: secret,
        bootstrap_admin_key: "b".repeat(40),
        manifest_path: String::new(),
        wal_path: String::new(),
        backup_dir: String::new(),
        rate_limiter: Arc::new(omni_engine::hardening::RateLimiter::new(1000.0, 100, 100)),
        cluster_gateway: Some(follower.gateway.clone()),
        cluster_node_id: Some(follower.id),
        cluster_address: Some(follower.addr.to_string()),
        read_lag_entries: follower.raft.config().max_payload_entries,
    });
    let probe = |path: &str| {
        let request = Request::get(path)
            .header("Authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        follower
            .gateway
            .consensus_handle
            .block_on(router.clone().oneshot(request))
            .unwrap()
            .status()
    };
    let committed = follower
        .gateway
        .consensus_handle
        .block_on(follower.gateway.committed_state())
        .unwrap();
    assert_eq!(committed.log_id.unwrap().index, index);
    assert!(follower.gateway.applied_index() < index);
    assert_eq!(probe("/ready/read"), StatusCode::OK);
    assert_eq!(probe("/ready"), StatusCode::OK);
    assert_eq!(probe("/ready/write"), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        follower
            .db
            .find_latest_internal("delayed")
            .unwrap()
            .is_none()
    );
    drop(pause);
    release.send(()).unwrap();
    follower.wait_applied(index);
    assert_eq!(
        follower
            .db
            .find_latest_internal("delayed")
            .unwrap()
            .as_deref(),
        Some("visible")
    );
    assert_eq!(probe("/ready/read"), StatusCode::OK);
    assert_eq!(follower.raft.metrics().borrow().current_term, term);
    drop(router);
    for node in [follower, other, leader] {
        node.stop();
    }
}

#[test]
fn rejoining_a_voter_ignores_an_obsolete_bootstrap_roster() {
    let [leader, a, b] = protocol_cluster();
    let mut cfg = Node::config(b.id, b.addr);
    cfg.raft.join_as_learner = false;
    cfg.raft.bootstrap_voters = Some(vec!["old-node:9090".into()]);
    let restarted = Node::boot_config(&cfg, b.stop());
    let mut batch = WriteBatch::new();
    batch.set("after-restart", "replicated".into()).unwrap();
    let index = leader.db.commit_batch(&batch).unwrap();
    restarted.wait_applied(index);
    assert_eq!(
        restarted
            .db
            .find_latest_internal("after-restart")
            .unwrap()
            .as_deref(),
        Some("replicated")
    );
    for node in [restarted, a, leader] {
        node.stop();
    }
}

#[test]
fn protocol_record_retry_after_lost_reply_checks_peers_again() {
    let [leader, a, b] = protocol_cluster();
    let before = leader.gateway.applied_index();
    for peer in [&a, &b] {
        peer.faults.block_protocol.store(true, Ordering::SeqCst);
    }
    let (reply, client) = mpsc::channel();
    let gateway = Arc::clone(&leader.gateway);
    let pending = std::thread::spawn(move || {
        let result = gateway.record_guarded_protocol();
        assert!(reply.send(result).is_err());
    });
    for peer in [&a, &b] {
        peer.blocked.recv_timeout(WAIT).unwrap();
    }
    drop(client);
    for peer in [&a, &b] {
        peer.faults.block_protocol.store(false, Ordering::SeqCst);
    }
    pending.join().unwrap();
    let first = leader.db.guarded_protocol_record().unwrap().unwrap();
    assert_eq!(first.recorded_at.index, before + 1);
    b.wait_applied(before + 1);
    b.faults.writes_only.store(true, Ordering::SeqCst);
    let err = leader.gateway.record_guarded_protocol().unwrap_err();
    assert!(
        err.to_string().contains(&format!("Raft node {}", b.id)),
        "{err}"
    );
    assert_eq!(leader.gateway.applied_index(), before + 1);
    assert_eq!(leader.db.guarded_protocol_record().unwrap(), Some(first));
    b.faults.writes_only.store(false, Ordering::SeqCst);
    let next = leader.gateway.record_guarded_protocol().unwrap();
    assert_eq!(next, before + 2);
    for voter in [&leader, &a, &b] {
        voter.wait_applied(next);
        let record = voter.db.guarded_protocol_record().unwrap().unwrap();
        assert_eq!(record.recorded_at.index, next);
        assert_eq!(record.membership_log_id, first.membership_log_id);
    }
    for voter in [leader, a, b] {
        voter.stop();
    }
}

#[test]
fn protocol_record_during_write_probe_causes_index_conflict() {
    let [leader, a, b] = protocol_cluster();
    let before = leader.gateway.applied_index();
    let mut batch = WriteBatch::new();
    batch.set("k", "intended".into()).unwrap();
    a.faults.hold_probe.store(true, Ordering::SeqCst);
    let db = Arc::clone(&leader.db);
    let pending = std::thread::spawn(move || db.commit_batch_after_raft_index(&batch, before));
    a.blocked.recv_timeout(WAIT).unwrap();
    a.faults.hold_probe.store(false, Ordering::SeqCst);
    let recorded = leader.gateway.record_guarded_protocol();
    a.faults.resume_probe.notify_one();
    assert_eq!(recorded.unwrap(), before + 1);
    assert_eq!(pending.join().unwrap().unwrap(), GuardedWrite::Conflict);
    assert_eq!(leader.gateway.applied_index(), before + 1);
    for voter in [&leader, &a, &b] {
        voter.wait_applied(before + 1);
        assert_eq!(values(&voter.db).0, None);
    }
    for voter in [leader, a, b] {
        voter.stop();
    }
}

#[test]
fn protocol_record_requires_downgrade_protection_before_proposal() {
    let [leader, a, b] = protocol_cluster();
    let before = leader.gateway.applied_index();
    a.faults.unprotected_records.store(true, Ordering::SeqCst);
    let error = leader.gateway.record_guarded_protocol().unwrap_err();
    assert!(
        error.to_string().contains("downgrade protection"),
        "{error}"
    );
    assert_eq!(leader.gateway.applied_index(), before);
    assert_eq!(leader.db.load_roots().manifest.format_version, 1);
    a.faults.unprotected_records.store(false, Ordering::SeqCst);
    let index = leader.gateway.record_guarded_protocol().unwrap();
    assert_eq!(index, before + 1);
    for voter in [&leader, &a, &b] {
        voter.wait_applied(index);
        assert_eq!(voter.db.load_roots().manifest.format_version, 3);
    }
    for voter in [leader, a, b] {
        voter.stop();
    }
}

#[test]
fn protocol_record_requires_support_from_every_peer() {
    let [leader, a, b] = protocol_cluster();
    let learner = Node::start(5);
    let gateway = &leader.gateway;
    let addr = learner.addr.to_string();
    let add = || {
        gateway
            .consensus_handle
            .block_on(add_learner(gateway, learner.id, &addr))
    };
    learner.faults.writes_only.store(true, Ordering::SeqCst);
    assert!(add().unwrap_err().to_string().contains("Raft node 5"));
    learner.faults.writes_only.store(false, Ordering::SeqCst);
    add().unwrap();
    let after = gateway.applied_index();
    leader.wait_matched(learner.id, after);
    assert!(a.gateway.record_guarded_protocol().is_err());
    for peer in [&a, &learner] {
        peer.faults.writes_only.store(true, Ordering::SeqCst);
        let err = gateway.record_guarded_protocol().unwrap_err();
        assert!(
            err.to_string().contains(&format!("Raft node {}", peer.id)),
            "{err}"
        );
        assert_eq!(gateway.applied_index(), after);
        assert_eq!(leader.db.guarded_protocol_record().unwrap(), None);
        if peer.id == learner.id {
            let voters = vec![leader.id, a.id, b.id, learner.id];
            let err = gateway
                .consensus_handle
                .block_on(change_membership(gateway, voters))
                .unwrap_err();
            assert!(err.to_string().contains("Raft node 5"), "{err}");
        }
        peer.faults.writes_only.store(false, Ordering::SeqCst);
    }
    a.faults.writes_only.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "v".into()).unwrap();
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, after)
            .unwrap(),
        GuardedWrite::Applied(after + 1)
    );
    a.wait_applied(after + 1);
    assert_eq!(values(&a.db).0.as_deref(), Some("v"));
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn protocol_record_survives_election_and_refreshes_after_rejoin() {
    let [leader, a, b] = protocol_cluster();
    let index = leader.gateway.record_guarded_protocol().unwrap();
    let first = leader.db.guarded_protocol_record().unwrap().unwrap();
    for voter in [&a, &b] {
        voter.wait_applied(index);
    }
    let term = leader.raft.metrics().borrow().current_term;
    let (id, addr) = (leader.id, leader.addr);
    let dir = leader.stop();
    let new = replacement(&a, &b, term);
    for voter in [&a, &b] {
        voter.wait_applied(index + 1);
    }
    let err = new.gateway.record_guarded_protocol().unwrap_err();
    assert!(
        err.to_string().contains(&format!("Raft node {id}")),
        "{err}"
    );
    assert_eq!(new.db.guarded_protocol_record().unwrap(), Some(first));

    let old = Node::boot(id, addr, dir);
    old.wait_applied(index + 1);
    assert_eq!(old.db.guarded_protocol_record().unwrap(), Some(first));
    let refreshed = new.gateway.record_guarded_protocol().unwrap();
    let second = new.db.guarded_protocol_record().unwrap().unwrap();
    assert_eq!(second.membership_log_id, first.membership_log_id);
    assert_eq!(second.recorded_at.index, refreshed);
    assert_eq!(second.recorded_at.leader_id.node_id, new.id);
    for voter in [&old, &a, &b] {
        voter.wait_applied(refreshed);
        assert_eq!(voter.db.guarded_protocol_record().unwrap(), Some(second));
    }
    for voter in [old, a, b] {
        voter.stop();
    }
}

fn attach_learner(leader: &Node, id: u64) -> Node {
    join_learner(leader, Node::start(id))
}

fn join_learner(leader: &Node, learner: Node) -> Node {
    let gateway = &leader.gateway;
    gateway
        .consensus_handle
        .block_on(add_learner(gateway, learner.id, &learner.addr.to_string()))
        .unwrap();
    learner.wait_applied(gateway.applied_index());
    learner
}

#[test]
fn offline_learner_after_election_still_requires_live_voters() {
    let [leader, a, b] = protocol_cluster();
    let learner = attach_learner(&leader, 5);
    let index = leader.gateway.record_guarded_protocol().unwrap();
    for node in [&a, &b, &learner] {
        node.wait_applied(index);
    }
    let learner_addr = learner.addr;
    let learner_dir = learner.stop();
    let term = leader.raft.metrics().borrow().current_term;
    let (id, addr) = (leader.id, leader.addr);
    let dir = leader.stop();
    let new = replacement(&a, &b, term);
    for node in [&a, &b] {
        node.wait_applied(index + 1);
    }
    let after = new.gateway.applied_index();
    let mut batch = WriteBatch::new();
    batch.set("k", "new term".into()).unwrap();
    let err = new
        .db
        .commit_batch_after_raft_index(&batch, after)
        .unwrap_err();
    assert!(
        err.to_string().contains(&format!("Raft node {id}")),
        "{err}"
    );
    assert_eq!(new.gateway.applied_index(), after);

    let old = Node::boot(id, addr, dir);
    old.wait_applied(after);
    assert_eq!(
        new.db.commit_batch_after_raft_index(&batch, after).unwrap(),
        GuardedWrite::Applied(after + 1)
    );
    let learner = Node::boot(5, learner_addr, learner_dir);
    for node in [&learner, &old, &a, &b] {
        node.wait_applied(after + 1);
        assert_eq!(values(&node.db).0.as_deref(), Some("new term"));
    }
    for node in [learner, old, a, b] {
        node.stop();
    }
}

// Snapshot gauges are process-wide, so only one snapshot cluster can run at a time.
static SNAPSHOT_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[test]
fn offline_learner_recovers_guarded_writes_after_log_purge() {
    check_snapshot_catch_up(false);
}

#[test]
fn offline_learner_recovers_after_log_purge_and_leader_restart() {
    check_snapshot_catch_up(true);
}

fn restart_purged_leader(leader: Node, voters: [&Node; 2], applied: openraft::LogId<u64>) -> Node {
    // A different leader could serve the missing write from its log.
    for voter in voters {
        voter.raft.runtime_config().elect(false);
        voter
            .faults
            .block_replication_and_vote
            .store(true, Ordering::SeqCst);
    }
    let (id, addr) = (leader.id, leader.addr);
    let restarted = Node::boot(id, addr, leader.stop());
    restarted.gateway.consensus_handle.block_on(async {
        let snapshot = restarted
            .raft
            .get_snapshot()
            .await
            .unwrap()
            .expect("snapshot available after startup");
        assert_eq!(snapshot.meta.last_log_id, Some(applied));
        let image: serde_json::Value = serde_json::from_slice(snapshot.snapshot.get_ref()).unwrap();
        assert_eq!(image["version"], 6);
        let metrics = restarted
            .raft
            .wait(Some(WAIT))
            .metrics(
                |m| m.last_log_index == Some(applied.index + 1),
                "probe appended without quorum",
            )
            .await
            .unwrap();
        assert_eq!(metrics.state, openraft::ServerState::Leader);
        assert_eq!(metrics.last_applied, Some(applied));
    });
    for voter in voters {
        voter
            .faults
            .block_replication_and_vote
            .store(false, Ordering::SeqCst);
        voter.raft.runtime_config().elect(true);
    }
    restarted.wait_applied(applied.index + 1);
    restarted
}

fn snapshot_and_purge(leader: &Node) -> openraft::LogId<u64> {
    let raft = &leader.raft;
    let applied = raft.metrics().borrow().last_applied.unwrap();
    leader.gateway.consensus_handle.block_on(async {
        raft.trigger().snapshot().await.unwrap();
        raft.wait(Some(WAIT))
            .snapshot(applied, "snapshot includes guarded write")
            .await
            .unwrap();
        raft.trigger().purge_log(applied.index).await.unwrap();
        raft.wait(Some(WAIT))
            .purged(Some(applied), "write no longer in log")
            .await
            .unwrap();
    });
    applied
}

#[test]
fn raw_snapshot_route_checks_credentials_before_decoding() {
    let node = Node::start(5);
    node.gateway.consensus_handle.block_on(async {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{}{}", node.addr, snapshot_wire::PATH);
        for (token, status) in [
            (None, StatusCode::UNAUTHORIZED),
            (Some("wrong"), StatusCode::FORBIDDEN),
            (
                Some(omni_engine::config::DEV_RAFT_AUTH_TOKEN),
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let mut request = client.post(&url).body("invalid chunk");
            if let Some(token) = token {
                request = request.header("x-omnikv-raft-auth", token);
            }
            assert_eq!(request.send().await.unwrap().status(), status);
        }
        for (len, status) in [
            (snapshot_wire::MAX_FRAME_BYTES, StatusCode::BAD_REQUEST),
            (
                snapshot_wire::MAX_FRAME_BYTES + 1,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
        ] {
            let response = client
                .post(&url)
                .header(
                    "x-omnikv-raft-auth",
                    omni_engine::config::DEV_RAFT_AUTH_TOKEN,
                )
                .body(vec![0; len])
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), status);
        }
    });
    node.stop();
}

fn snapshot_node(id: u64, kib: Option<u32>, timeout_ms: Option<u32>) -> Node {
    let mut cfg = Node::config(id, "127.0.0.1:0".parse().unwrap());
    cfg.raft.snapshot_chunk_size_kib = kib;
    cfg.raft.install_snapshot_timeout_ms =
        timeout_ms.map(|ms| std::num::NonZeroU32::new(ms).unwrap());
    Node::boot_config(&cfg, tempfile::tempdir().unwrap())
}

#[test]
fn snapshot_chunk_size_respects_each_learners_limit() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster_with_leader(snapshot_node(2, Some(512), None));
    let small = attach_learner(&leader, 5);
    let large = join_learner(&leader, snapshot_node(6, Some(512), None));
    let proxied = join_learner(&leader, snapshot_node(7, Some(512), None));
    proxied.faults.limit_raw_body.store(true, Ordering::SeqCst);
    let index = leader.gateway.record_guarded_protocol().unwrap();
    for peer in [&small, &large, &proxied] {
        peer.wait_applied(index);
        peer.faults.offline.store(true, Ordering::SeqCst);
    }
    for n in 0..49 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("sized-{n}"), "x".repeat(32 * 1024))
            .unwrap();
        leader.db.commit_batch(&batch).unwrap();
    }
    let applied = snapshot_and_purge(&leader);
    let image = leader.snapshot();
    assert_eq!(image.snapshot.get_ref().len().div_ceil(512 * 1024), 4);
    for peer in [&small, &large, &proxied] {
        peer.faults.offline.store(false, Ordering::SeqCst);
    }
    for (peer, raw, rejected) in [(&small, 6, 0), (&large, 4, 0), (&proxied, 6, 1)] {
        peer.wait_applied(applied.index);
        leader.wait_matched(peer.id, applied.index);
        let installed = peer.snapshot();
        assert_eq!(installed.meta, image.meta);
        assert_eq!(installed.snapshot, image.snapshot);
        assert_eq!(peer.faults.json_chunks.load(Ordering::SeqCst), 1);
        assert_eq!(peer.faults.raw_replies.load(Ordering::SeqCst), raw);
        assert_eq!(
            peer.faults.snapshot_requests.load(Ordering::SeqCst),
            1 + raw + rejected
        );
    }
    for node in [small, large, proxied, leader, a, b] {
        node.stop();
    }
}

#[test]
fn snapshot_recovers_through_a_json_only_proxy() {
    check_snapshot_transfer_with_sizes(
        TransferFault::MissingRawRoute,
        5_000,
        Some(1024),
        Some(1024),
    );
}

#[test]
fn snapshot_retries_a_raw_chunk_after_the_learner_received_it() {
    check_snapshot_transfer(TransferFault::MiddleReply, 5_000);
}

#[test]
fn snapshot_restarts_a_split_chunk_after_the_learner_loses_its_stream() {
    check_snapshot_transfer_with_sizes(TransferFault::StreamLost, 5_000, Some(1024), None);
}

#[test]
fn snapshot_restarts_when_the_final_frame_has_no_stream_or_installed_tail() {
    check_snapshot_transfer_with_sizes(TransferFault::StreamLost, 5_000, Some(1024), Some(1024));
}

#[test]
fn snapshot_recovers_after_losing_the_final_acknowledgement() {
    check_snapshot_transfer(TransferFault::FinalReply, 5_000);
}

#[test]
fn snapshot_retries_only_the_unacknowledged_frame_of_a_split_chunk() {
    check_snapshot_transfer_with_sizes(TransferFault::FinalReply, 5_000, Some(1024), None);
}

#[test]
fn snapshot_recognizes_a_retried_tail_larger_than_the_default_limit() {
    check_snapshot_transfer_with_sizes(TransferFault::FinalReply, 5_000, Some(1024), Some(1024));
}

#[test]
fn snapshot_ack_requires_the_installed_tail_and_current_vote() {
    use openraft::raft::InstallSnapshotRequest;
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster();
    let learner = attach_learner(&leader, 5);
    learner.faults.offline.store(true, Ordering::SeqCst);
    for n in 0..9 {
        let mut chunk = WriteBatch::new();
        chunk
            .set(&format!("to-install-{n}"), "v".repeat(32 * 1024))
            .unwrap();
        leader.db.commit_batch(&chunk).unwrap();
    }
    let applied = snapshot_and_purge(&leader);
    learner.faults.offline.store(false, Ordering::SeqCst);
    learner.wait_applied(applied.index);
    leader.wait_matched(learner.id, applied.index);
    let (image, last) = learner.gateway.consensus_handle.block_on(async {
        let image = learner.raft.get_snapshot().await.unwrap().unwrap();
        let bytes = image.snapshot.get_ref();
        let offset = snapshot_wire::CHUNK_BYTES;
        assert!((offset + 1..=2 * offset).contains(&bytes.len()));
        let last = InstallSnapshotRequest::<omni_engine::raft_impl::TypeConfig> {
            vote: learner
                .raft
                .with_raft_state(|s| *s.vote_ref())
                .await
                .unwrap(),
            meta: image.meta.clone(),
            offset: offset as u64,
            data: bytes[offset..].to_vec(),
            done: true,
        };
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let send = |chunk| {
            client
                .post(format!("http://{}/raft/snapshot", learner.addr))
                .header(
                    "x-omnikv-raft-auth",
                    omni_engine::config::DEV_RAFT_AUTH_TOKEN,
                )
                .json(&chunk)
                .send()
        };
        let mut wrong = vec![last.clone(); 6];
        wrong[0].data[0] ^= 1;
        wrong[1].offset += 1;
        wrong[2].meta.snapshot_id.push('x');
        wrong[3].done = false;
        wrong[4].vote.leader_id.term += 1;
        wrong[5].meta.last_log_id = None;
        for chunk in wrong {
            assert!(!send(chunk).await.unwrap().status().is_success());
        }
        assert!(send(last.clone()).await.unwrap().status().is_success());
        (image, last)
    });

    // Replace the snapshot between reading its tail and checking the Raft state.
    learner.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("next", "snapshot".into()).unwrap();
    leader.db.commit_batch(&batch).unwrap();
    let newer = snapshot_and_purge(&leader);
    assert!(newer.index > applied.index);
    let replacement = leader.snapshot();
    learner.gateway.consensus_handle.block_on(async {
        learner
            .raft
            .install_full_snapshot(last.vote, replacement)
            .await
            .unwrap();
        let (vote, meta, committed) = learner
            .raft
            .with_raft_state(|s| (*s.vote_ref(), s.snapshot_meta.clone(), s.committed))
            .await
            .unwrap();
        assert_eq!(vote, last.vote);
        assert_eq!(meta.last_log_id, Some(newer));
        assert!(committed >= Some(applied));
        assert!(!crate::raft_routes::confirm_installed_tail(&learner.raft, &last, image).await);
    });
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[cfg(feature = "snapshot-install-tests")]
#[test]
fn snapshot_slow_install_can_exceed_the_http_client_default() {
    check_snapshot_transfer(TransferFault::SlowInstall(Duration::from_secs(11)), 20_000);
}

#[cfg(feature = "snapshot-install-tests")]
#[test]
fn snapshot_slow_install_recovers_after_timeout() {
    check_snapshot_transfer(TransferFault::SlowInstall(Duration::from_secs(2)), 1_000);
}

#[derive(Clone, Copy)]
enum TransferFault {
    MissingRawRoute,
    StreamLost,
    MiddleReply,
    FinalReply,
    #[cfg(feature = "snapshot-install-tests")]
    SlowInstall(Duration),
}

#[cfg(feature = "snapshot-install-tests")]
struct InstallDelay {
    registry: omni_engine::failpoints::FailRegistry,
    started: mpsc::Receiver<()>,
    replies_before_marker: mpsc::Receiver<usize>,
}

#[cfg(feature = "snapshot-install-tests")]
impl InstallDelay {
    const POINT: &str = "snapshot::write_install_complete";

    fn new(delay: Duration, faults: Arc<Faults>) -> Self {
        let registry = omni_engine::failpoints::FailRegistry::new();
        let (tx, started) = mpsc::channel();
        let (sample, replies_before_marker) = mpsc::channel();
        let first = AtomicBool::new(true);
        registry.set_hook(Self::POINT, move || {
            let _ = tx.send(());
            if first.swap(false, Ordering::SeqCst) {
                std::thread::sleep(delay);
                let _ = sample.send(faults.raw_replies.load(Ordering::SeqCst));
            }
        });
        Self {
            registry,
            started,
            replies_before_marker,
        }
    }

    fn write_during_install(&self, leader: &Node, learner: &Node, index: u64) -> u64 {
        self.started
            .recv_timeout(WAIT)
            .expect("installer reached completion marker");
        let mut batch = WriteBatch::new();
        batch.set("during", "install".into()).unwrap();
        let committed = leader.db.commit_batch(&batch).unwrap();
        assert_eq!(committed, index + 1);
        assert!(learner.gateway.applied_index() < index);
        committed
    }

    fn check_installation(&self, chunks: usize) {
        assert!(self.started.try_recv().is_err(), "duplicate install");
        // The first request is JSON and the last cannot succeed before the marker.
        assert_eq!(self.replies_before_marker.try_recv().unwrap(), chunks - 2);
    }
}

#[cfg(feature = "snapshot-install-tests")]
impl Drop for InstallDelay {
    fn drop(&mut self) {
        self.registry.clear_hook(Self::POINT);
    }
}

fn write_snapshot_rows(leader: &Node, value: &str) {
    for n in 0..17 {
        let mut batch = WriteBatch::new();
        batch.set(&format!("bulk-{n}"), value.to_owned()).unwrap();
        leader.db.commit_batch(&batch).unwrap();
    }
}

fn check_snapshot_transfer(fault: TransferFault, timeout_ms: u32) {
    check_snapshot_transfer_with_sizes(fault, timeout_ms, None, None);
}

fn expected_snapshot_frames(fault: TransferFault, receiver_kib: Option<u32>, size: usize) -> usize {
    assert!(size > 2 * snapshot_wire::CHUNK_BYTES);
    if receiver_kib.is_some()
        && matches!(fault, TransferFault::FinalReply | TransferFault::StreamLost)
    {
        assert!(size <= 1024 * 1024);
        2 // JSON prefix and a single large raw tail.
    } else {
        size.div_ceil(snapshot_wire::CHUNK_BYTES)
    }
}

fn check_snapshot_transfer_with_sizes(
    fault: TransferFault,
    timeout_ms: u32,
    sender_kib: Option<u32>,
    receiver_kib: Option<u32>,
) {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let leader = snapshot_node(2, sender_kib, Some(timeout_ms));
    let events = matches!(
        fault,
        TransferFault::FinalReply | TransferFault::MissingRawRoute
    )
    .then(|| leader.gateway.benchmark_snapshot_sends(2).unwrap());
    let [leader, a, b] = protocol_cluster_with_leader(leader);
    let learner = join_learner(&leader, snapshot_node(5, receiver_kib, None));
    let index = leader.gateway.record_guarded_protocol().unwrap();
    learner.wait_applied(index);
    learner.faults.offline.store(true, Ordering::SeqCst);
    let value = "x".repeat(32 * 1024);
    write_snapshot_rows(&leader, &value);
    let applied = snapshot_and_purge(&leader);
    let snapshot = leader.snapshot();
    let chunks = expected_snapshot_frames(fault, receiver_kib, snapshot.snapshot.get_ref().len());
    let faults = &learner.faults;
    if events.is_some() {
        faults.trace_snapshots();
    }
    #[cfg(feature = "snapshot-install-tests")]
    let mut delay = None;
    match fault {
        TransferFault::MissingRawRoute => faults.hide_raw_route.store(true, Ordering::SeqCst),
        TransferFault::StreamLost => {
            *faults.replace_stream.lock().unwrap() = Some(Arc::downgrade(&learner.raft));
        }
        TransferFault::MiddleReply => faults.lose_raw_reply.store(true, Ordering::SeqCst),
        TransferFault::FinalReply => faults.drop_final_ack(),
        #[cfg(feature = "snapshot-install-tests")]
        TransferFault::SlowInstall(duration) => {
            delay = Some(InstallDelay::new(duration, Arc::clone(faults)));
        }
    }
    faults.snapshot_requests.store(0, Ordering::SeqCst);
    faults.json_chunks.store(0, Ordering::SeqCst);
    learner.faults.offline.store(false, Ordering::SeqCst);
    #[cfg(feature = "snapshot-install-tests")]
    let latest = delay.as_ref().map_or(applied.index, |d| {
        d.write_during_install(&leader, &learner, applied.index)
    });
    #[cfg(not(feature = "snapshot-install-tests"))]
    let latest = applied.index;
    learner.wait_applied(latest);
    leader.wait_matched(learner.id, latest);
    assert_eq!(snapshot_sends(), (0, 0));
    assert_eq!(learner.raft.metrics().borrow().snapshot, Some(applied));
    let requests = faults.snapshot_requests.load(Ordering::SeqCst);
    match fault {
        TransferFault::MissingRawRoute => {
            assert_eq!(faults.json_chunks.load(Ordering::SeqCst), chunks);
            assert_eq!(requests, chunks + 1, "only one raw request should fail");
        }
        TransferFault::MiddleReply => {
            assert!(!faults.lose_raw_reply.load(Ordering::SeqCst));
            assert!(faults.raw_replies.load(Ordering::SeqCst) >= chunks);
        }
        TransferFault::StreamLost => {
            assert_eq!(faults.json_chunks.load(Ordering::SeqCst), 2);
            assert_eq!(
                requests,
                chunks + 2,
                "expected one prefix and one rejected continuation before restart"
            );
            assert_eq!(faults.raw_replies.load(Ordering::SeqCst), chunks - 1);
        }
        TransferFault::FinalReply => faults.check_final_retry(chunks),
        #[cfg(feature = "snapshot-install-tests")]
        TransferFault::SlowInstall(duration) => {
            delay.as_ref().unwrap().check_installation(chunks);
            if duration > Duration::from_millis(u64::from(timeout_ms)) {
                assert!(requests > chunks, "expected a retry after timeout");
            } else {
                assert_eq!(requests, chunks, "unexpected retry within the deadline");
            }
        }
    }
    let installed = learner.snapshot();
    assert_eq!(installed.meta, snapshot.meta);
    assert_eq!(installed.snapshot, snapshot.snapshot);
    let arrivals = faults.recovery.get().map(recovery::Trace::arrivals);
    check_learner_restart(&leader, learner, &value, applied.index, latest);
    for node in [leader, a, b] {
        node.stop();
    }
    if let Some(events) = events {
        let arrivals = arrivals.unwrap();
        assert_eq!(arrivals.len(), requests);
        check_retry_trace(&events, &arrivals);
    }
}

fn check_retry_trace(events: &mpsc::Receiver<SnapshotSend>, arrivals: &[recovery::Arrival]) {
    let completed = drain_snapshot_sends(events)
        .into_iter()
        .find(|send| send.attempt_id == arrivals[0].attempt_id)
        .expect("missing send for retried snapshot");
    check_completed_requests(&completed, arrivals);
}

fn check_completed_requests(completed: &SnapshotSend, arrivals: &[recovery::Arrival]) {
    assert_eq!(completed.outcome, SnapshotOutcome::Completed);
    assert_eq!(completed.peer, 5);
    let mut seen = std::collections::HashSet::new();
    for arrival in arrivals {
        assert_eq!(arrival.attempt_id, completed.attempt_id);
        assert!((1..=completed.requests_prepared).contains(&arrival.sequence));
        assert!(seen.insert(arrival.sequence), "duplicate snapshot request");
    }
    assert!(seen.contains(&completed.requests_prepared));
}

fn check_learner_restart(
    leader: &Node,
    learner: Node,
    value: &str,
    snapshot_index: u64,
    latest: u64,
) {
    let (id, addr) = (learner.id, learner.addr);
    let dir = learner.stop();
    let recovered = open(&dir);
    check_recovered_data(leader, &recovered, value, latest > snapshot_index);
    drop(recovered);
    let learner = Node::boot(id, addr, dir);
    learner.wait_applied(latest);
    let mut batch = WriteBatch::new();
    batch.set("k", "after recovery".into()).unwrap();
    let next = leader.db.commit_batch(&batch).unwrap();
    learner.wait_applied(next);
    leader.wait_matched(learner.id, next);
    assert_eq!(values(&learner.db).0.as_deref(), Some("after recovery"));
    learner.stop();
}

fn check_recovered_data(leader: &Node, recovered: &OmniKV, value: &str, concurrent_write: bool) {
    if concurrent_write {
        assert_eq!(
            recovered.find_latest_internal("during").unwrap().as_deref(),
            Some("install")
        );
    }
    for n in 0..17 {
        let key = format!("bulk-{n}");
        assert_eq!(
            recovered.find_latest_internal(&key).unwrap().as_deref(),
            Some(value)
        );
    }
    assert_eq!(
        recovered.guarded_protocol_record().unwrap(),
        leader.db.guarded_protocol_record().unwrap()
    );
}

fn snapshot_sends() -> (u64, u64) {
    let metrics = omni_engine::metrics_prometheus::render_metrics();
    let gauge = |name: &str| {
        metrics
            .lines()
            .filter_map(|line| line.split_once(' '))
            .find(|(metric, _)| *metric == name)
            .unwrap()
            .1
            .parse::<u64>()
            .unwrap()
    };
    assert!(gauge("omnikv_raft_snapshot_buffer_bytes") > 0);
    (
        gauge("omnikv_raft_snapshot_sends_active"),
        gauge("omnikv_raft_snapshot_sends_waiting"),
    )
}

fn drain_snapshot_sends(events: &mpsc::Receiver<SnapshotSend>) -> Vec<SnapshotSend> {
    let deadline = std::time::Instant::now() + WAIT;
    let mut completed = Vec::new();
    loop {
        match events.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now())) {
            Ok(event) => completed.push(event),
            Err(mpsc::RecvTimeoutError::Disconnected) => return completed,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!("snapshot trace still open after shutdown")
            }
        }
    }
}

#[test]
fn snapshot_trace_distinguishes_exhausted_retries_from_a_higher_vote() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster();
    let events = leader.gateway.benchmark_snapshot_sends(1).unwrap();
    let learner = attach_learner(&leader, 5);
    learner.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "v".into()).unwrap();
    leader.db.commit_batch(&batch).unwrap();
    let applied = snapshot_and_purge(&leader);

    let failed = events
        .recv_timeout(WAIT)
        .expect("offline learner exhausted retries");
    assert_eq!(failed.peer, learner.id);
    assert_eq!(failed.outcome, SnapshotOutcome::Failed);
    assert!(failed.requests_prepared > 1);

    let term = leader.raft.metrics().borrow().current_term;
    let vote = openraft::Vote::new_committed(term + 1, a.id);
    learner.faults.snapshot_vote.set(vote).unwrap();
    learner.faults.trace_snapshots();
    learner.faults.offline.store(false, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + WAIT;
    let stopped = loop {
        let event = events
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .expect("sender observed higher vote");
        assert_eq!(event.peer, learner.id);
        if event.outcome != SnapshotOutcome::Failed {
            break event;
        }
    };
    assert_eq!(stopped.outcome, SnapshotOutcome::HigherVote);
    assert_ne!(stopped.attempt_id, failed.attempt_id);
    let arrivals = learner.faults.recovery.get().unwrap().arrivals();
    let arrival = arrivals
        .iter()
        .find(|r| r.attempt_id == stopped.attempt_id)
        .expect("missing request for higher vote");
    assert_eq!(arrival.sequence, stopped.requests_prepared);
    assert!(learner.gateway.applied_index() < applied.index);
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn delayed_snapshot_request_reaches_learner_after_successful_retry() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster_with_leader(snapshot_node(2, None, Some(1_000)));
    let events = leader.gateway.benchmark_snapshot_sends(1).unwrap();
    let cfg = Node::config(5, "127.0.0.1:0".parse().unwrap());
    let (tx, rx) = mpsc::channel();
    let armed = Arc::new(AtomicBool::new(false));
    let delay = Arc::clone(&armed);
    let learner = Node::boot_with_router(&cfg, tempfile::tempdir().unwrap(), |router| {
        router.layer(middleware::from_fn(
            move |req: axum::extract::Request, next: Next| {
                let tx = tx.clone();
                let delay = Arc::clone(&delay);
                async move {
                    if req.uri().path() == "/raft/snapshot" && delay.swap(false, Ordering::SeqCst) {
                        // Keep the full request alive after the sender times out.
                        let (parts, body) = req.into_parts();
                        let bytes =
                            axum::body::to_bytes(body, crate::raft_routes::MAX_RAFT_RPC_BODY_BYTES)
                                .await
                                .unwrap();
                        tx.send((
                            next,
                            axum::extract::Request::from_parts(parts, bytes.into()),
                        ))
                        .unwrap();
                        return std::future::pending().await;
                    }
                    next.run(req).await
                }
            },
        ))
    });
    let learner = join_learner(&leader, learner);
    learner.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "v".into()).unwrap();
    leader.db.commit_batch(&batch).unwrap();
    learner.faults.trace_snapshots();
    armed.store(true, Ordering::SeqCst);
    let applied = snapshot_and_purge(&leader);
    learner.faults.offline.store(false, Ordering::SeqCst);
    let (next, req) = rx.recv_timeout(WAIT).unwrap();
    let completed = events.recv_timeout(WAIT).unwrap();
    learner.wait_applied(applied.index);
    let trace = learner.faults.recovery.get().unwrap();
    let before = trace.arrivals();
    check_completed_requests(&completed, &before);
    let response = learner
        .gateway
        .consensus_handle
        .block_on(async { tokio::time::timeout(WAIT, next.run(req)).await.unwrap() });
    assert!(response.status().is_success());
    let after = trace.arrivals();
    assert_eq!(after.len(), before.len() + 1);
    assert!(after.last().unwrap().sequence < completed.requests_prepared);
    check_completed_requests(&completed, &after);
    assert_eq!(
        learner.db.find_latest_internal("k").unwrap().as_deref(),
        Some("v")
    );
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn removing_a_learner_cancels_its_active_snapshot_send() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster();
    let events = leader.gateway.benchmark_snapshot_sends(2).unwrap();
    let learner = attach_learner(&leader, 5);
    let gateway = &leader.gateway;
    let version = gateway
        .metrics()
        .borrow()
        .membership_config
        .log_id()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    *learner.faults.snapshot_started.lock().unwrap() = Some(tx);
    learner.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "v".into()).unwrap();
    leader.db.commit_batch(&batch).unwrap();
    snapshot_and_purge(&leader);
    learner.faults.offline.store(false, Ordering::SeqCst);
    let (id, header) = rx.recv_timeout(WAIT).unwrap();
    assert_eq!(id, learner.id);
    assert_eq!(snapshot_sends(), (1, 0));
    let held = std::time::Instant::now();
    let until = std::time::Instant::now() + Duration::from_secs(3);
    gateway
        .consensus_handle
        .block_on(remove_learner(gateway, learner.id, version))
        .unwrap();
    loop {
        let sends = snapshot_sends();
        assert!(
            std::time::Instant::now() < until,
            "removed learner still holds a send slot"
        );
        if sends == (0, 0) {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let idle = std::time::Instant::now();
    // Deliver the captured header to the receiver trace after the sender released its slot.
    let trace = recovery::Trace::new(held, Duration::ZERO);
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(SNAPSHOT_ATTEMPT_HEADER, header);
    gateway
        .consensus_handle
        .block_on(trace.record_request("/raft/snapshot", &headers));
    let arrival = trace.arrivals().pop().unwrap();
    learner.faults.resume_snapshot.notify_one();
    for node in [learner, leader, a, b] {
        node.stop();
    }
    let event = drain_snapshot_sends(&events)
        .into_iter()
        .find(|event| event.finished >= held && event.finished <= idle)
        .expect("missing cancelled send");
    assert_eq!(event.peer, id);
    assert_eq!(event.outcome, SnapshotOutcome::Cancelled);
    assert_eq!(event.attempt_id, arrival.attempt_id);
    assert_eq!(event.requests_prepared, arrival.sequence);
    assert!(event.queued <= event.acquired && event.acquired <= held);
}

#[test]
fn queued_snapshot_sends_allow_guarded_writes_and_resume_after_replacement() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster();
    let events = leader.gateway.benchmark_snapshot_sends(2).unwrap();
    let learners = [5, 6, 7].map(|id| attach_learner(&leader, id));
    let index = leader.gateway.record_guarded_protocol().unwrap();
    let (tx, rx) = mpsc::channel();
    for learner in &learners {
        learner.wait_applied(index);
        *learner.faults.snapshot_started.lock().unwrap() = Some(tx.clone());
        learner.faults.offline.store(true, Ordering::SeqCst);
    }
    let write = |key: &str, after| {
        let mut batch = WriteBatch::new();
        batch.set(key, key.to_owned()).unwrap();
        assert_eq!(
            leader
                .db
                .commit_batch_after_raft_index(&batch, after)
                .unwrap(),
            GuardedWrite::Applied(after + 1)
        );
        for node in [&leader, &a, &b] {
            node.wait_applied(after + 1);
        }
    };
    write("k", index);
    let first = snapshot_and_purge(&leader);
    for learner in &learners {
        learner.faults.offline.store(false, Ordering::SeqCst);
    }
    let mut started = std::collections::BTreeSet::new();
    for _ in 0..2 {
        assert!(started.insert(rx.recv_timeout(WAIT).unwrap().0));
    }
    let until = std::time::Instant::now() + WAIT;
    while snapshot_sends() != (2, 1) {
        assert!(rx.try_recv().is_err(), "third transfer bypassed the queue");
        assert!(std::time::Instant::now() < until, "third send never queued");
        std::thread::sleep(Duration::from_millis(5));
    }
    write("other", first.index);
    leader.gateway.consensus_handle.block_on(async {
        let last = leader.raft.metrics().borrow().last_applied.unwrap();
        leader.raft.trigger().snapshot().await.unwrap();
        leader
            .raft
            .wait(Some(WAIT))
            .snapshot(last, "new snapshot")
            .await
            .unwrap();
    });
    assert_eq!(snapshot_sends(), (2, 1));
    assert!(rx.try_recv().is_err(), "third transfer bypassed the queue");
    let released = std::time::Instant::now();
    for learner in &learners {
        learner.faults.resume_snapshot.notify_one();
    }
    let (third, _) = rx.recv_timeout(WAIT).unwrap();
    assert!(started.insert(third));
    for learner in learners {
        learner.wait_applied(first.index + 1);
        assert_eq!(
            values(&learner.db),
            (Some("k".into()), Some("other".into()))
        );
        assert_eq!(learner.raft.metrics().borrow().snapshot, Some(first));
        learner.stop();
    }
    let deadline = std::time::Instant::now() + WAIT;
    while snapshot_sends() != (0, 0) {
        assert!(
            std::time::Instant::now() < deadline,
            "snapshot sends still busy"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let idle = std::time::Instant::now();
    for node in [leader, a, b] {
        node.stop();
    }
    let completed: Vec<_> = drain_snapshot_sends(&events)
        .into_iter()
        .filter(|s| s.finished >= released && s.finished <= idle)
        .collect();
    for peer in started {
        assert!(
            completed.iter().any(|s| s.peer == peer),
            "missing send for {peer}"
        );
    }
    let queued = completed
        .iter()
        .find(|s| s.peer == third && s.acquired >= released)
        .unwrap();
    assert!(queued.was_pending && queued.queued <= released);
    assert!(queued.acquired <= queued.finished);
}

fn check_snapshot_catch_up(restart_leader: bool) {
    use openraft::storage::RaftSnapshotBuilder;

    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let [leader, a, b] = protocol_cluster();
    let learner = attach_learner(&leader, 5);
    let index = leader.gateway.record_guarded_protocol().unwrap();
    let record = leader.db.guarded_protocol_record().unwrap().unwrap();
    learner.wait_applied(index);
    let addr = learner.addr;
    learner.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "in snapshot".into()).unwrap();
    let deadline = 4_102_444_800_u64;
    batch
        .set_with_expiry("lease", "held".into(), deadline)
        .unwrap();
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, index)
            .unwrap(),
        GuardedWrite::Applied(index + 1)
    );
    for node in [&leader, &a, &b] {
        node.wait_applied(index + 1);
    }
    assert_eq!(learner.gateway.applied_index(), index);
    let dir = learner.stop();
    let applied = snapshot_and_purge(&leader);
    let leader = if restart_leader {
        let restarted = restart_purged_leader(leader, [&a, &b], applied);
        assert_eq!(
            restarted
                .db
                .commit_batch_after_raft_index(&batch, applied.index)
                .unwrap(),
            GuardedWrite::Conflict
        );
        restarted
    } else {
        leader
    };
    assert_eq!(leader.db.guarded_protocol_record().unwrap(), Some(record));
    let after = leader.gateway.applied_index();
    let learner = Node::boot(5, addr, dir);
    learner.wait_applied(after);
    assert_eq!(leader.raft.metrics().borrow().running_state, Ok(()));
    assert_eq!(learner.raft.metrics().borrow().snapshot, Some(applied));
    assert_eq!(
        learner.raft.metrics().borrow().current_leader,
        Some(leader.id)
    );
    assert_eq!(values(&learner.db).0.as_deref(), Some("in snapshot"));
    let mut replica = OmniRaftStorage::new(Arc::clone(&learner.db));
    let rebuilt = learner
        .gateway
        .consensus_handle
        .block_on(replica.build_snapshot())
        .unwrap();
    let image: serde_json::Value = serde_json::from_slice(rebuilt.snapshot.get_ref()).unwrap();
    assert_eq!(image["version"], 6);
    let lease = image["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row[0] == "lease")
        .unwrap();
    assert_eq!(lease[2], deadline);
    drop(replica);
    assert_eq!(learner.db.guarded_protocol_record().unwrap(), Some(record));
    let mut next = WriteBatch::new();
    next.set("k", "after snapshot".into()).unwrap();
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&next, after)
            .unwrap(),
        GuardedWrite::Applied(after + 1)
    );
    learner.wait_applied(after + 1);
    assert_eq!(values(&learner.db).0.as_deref(), Some("after snapshot"));
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn offline_learner_requires_current_record_and_no_peer_rejections() {
    let [leader, a, b] = protocol_cluster();
    let first = attach_learner(&leader, 5);
    let second = attach_learner(&leader, 6);
    let gateway = &leader.gateway;
    let index = gateway.record_guarded_protocol().unwrap();
    let record = leader.db.guarded_protocol_record().unwrap().unwrap();
    first.faults.offline.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "two learners".into()).unwrap();
    let voters = vec![leader.id, a.id, b.id, first.id];
    let err = gateway
        .consensus_handle
        .block_on(change_membership(gateway, voters))
        .unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");
    for response in [
        (StatusCode::UNAUTHORIZED, "6"),
        (StatusCode::NOT_FOUND, "6"),
        (StatusCode::NO_CONTENT, "5"),
        (StatusCode::NO_CONTENT, "invalid"),
        (StatusCode::SERVICE_UNAVAILABLE, "5"),
    ] {
        *second.faults.probe_response.lock().unwrap() = Some(response);
        let err = leader
            .db
            .commit_batch_after_raft_index(&batch, index)
            .unwrap_err();
        assert!(err.to_string().contains("Raft node 6"), "{err}");
        assert_eq!(gateway.applied_index(), index);
    }
    *second.faults.probe_response.lock().unwrap() = None;
    second.faults.offline.store(true, Ordering::SeqCst);
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, index)
            .unwrap(),
        GuardedWrite::Applied(index + 1)
    );
    gateway
        .consensus_handle
        .block_on(remove_learner(gateway, second.id, record.membership_log_id))
        .unwrap();
    let after = gateway.applied_index();
    assert_eq!(leader.db.guarded_protocol_record().unwrap(), None);
    let err = leader
        .db
        .commit_batch_after_raft_index(&batch, after)
        .unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");
    assert_eq!(gateway.applied_index(), after);
    for node in [first, second, leader, a, b] {
        node.stop();
    }
}

#[test]
fn recorded_membership_allows_offline_learner_to_catch_up() {
    let [leader, a, b] = protocol_cluster();
    let learner = attach_learner(&leader, 5);
    let gateway = &leader.gateway;
    learner.faults.block_protocol.store(true, Ordering::SeqCst);
    let index = gateway.record_guarded_protocol().unwrap();
    learner.blocked.recv_timeout(WAIT).unwrap();
    assert_eq!(learner.db.guarded_protocol_record().unwrap(), None);
    let record = leader.db.guarded_protocol_record().unwrap().unwrap();
    assert_eq!(record.version, 1);
    assert_eq!(record.recorded_at.index, index);
    assert_eq!(
        Some(record.membership_log_id),
        *leader.raft.metrics().borrow().membership_config.log_id()
    );
    for peer in [&a, &b] {
        peer.wait_applied(index);
        assert_eq!(peer.db.guarded_protocol_record().unwrap(), Some(record));
    }
    learner.faults.hold_probe.store(true, Ordering::SeqCst);
    let mut batch = WriteBatch::new();
    batch.set("k", "while offline".into()).unwrap();
    batch.delete("seed").unwrap();
    assert!(gateway.record_guarded_protocol().is_err());
    assert_eq!(gateway.applied_index(), index);
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, index)
            .unwrap(),
        GuardedWrite::Applied(index + 1)
    );
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, index)
            .unwrap(),
        GuardedWrite::Conflict
    );
    for node in [&leader, &a, &b] {
        node.wait_applied(index + 1);
        assert_eq!(values(&node.db).0.as_deref(), Some("while offline"));
        assert!(node.db.find_latest_internal("seed").unwrap().is_none());
    }
    assert!(learner.gateway.applied_index() < index);
    assert_eq!(learner.db.guarded_protocol_record().unwrap(), None);
    assert_eq!(values(&learner.db).0, None);
    learner.faults.block_protocol.store(false, Ordering::SeqCst);
    learner.faults.hold_probe.store(false, Ordering::SeqCst);
    learner.faults.resume_probe.notify_waiters();
    learner.wait_applied(index + 1);
    assert_eq!(learner.db.guarded_protocol_record().unwrap(), Some(record));
    assert_eq!(values(&learner.db).0.as_deref(), Some("while offline"));
    assert!(learner.db.find_latest_internal("seed").unwrap().is_none());
    gateway
        .consensus_handle
        .block_on(remove_learner(
            gateway,
            learner.id,
            record.membership_log_id,
        ))
        .unwrap();
    for voter in [&leader, &a, &b] {
        voter.wait_applied(gateway.applied_index());
        assert_eq!(voter.db.guarded_protocol_record().unwrap(), None);
    }
    for node in [learner, leader, a, b] {
        node.stop();
    }
}

#[test]
fn guarded_writes_require_support_from_voters_and_learners() {
    let [leader, a, b] = cluster();
    let mut batch = WriteBatch::new();
    batch.set("k", "v".into()).unwrap();
    let learner = Node::start(5);
    let gateway = &leader.gateway;
    let addr = learner.addr.to_string();
    learner.faults.legacy.store(true, Ordering::SeqCst);
    let err = gateway
        .consensus_handle
        .block_on(add_learner(gateway, learner.id, &addr))
        .unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");
    assert!(
        leader
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .get_node(&learner.id)
            .is_none()
    );
    learner.faults.legacy.store(false, Ordering::SeqCst);
    gateway
        .consensus_handle
        .block_on(add_learner(gateway, learner.id, &addr))
        .unwrap();
    let voters = vec![leader.id, a.id, b.id, learner.id];
    learner.faults.legacy.store(true, Ordering::SeqCst);
    let err = gateway
        .consensus_handle
        .block_on(change_membership(gateway, voters.clone()))
        .unwrap_err();
    assert!(err.to_string().contains("Raft node 5"), "{err}");
    assert!(
        leader
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .learner_ids()
            .any(|id| id == learner.id)
    );
    learner.faults.legacy.store(false, Ordering::SeqCst);
    let mut seed = WriteBatch::new();
    seed.set("seed", "v".into()).unwrap();
    let after = leader.db.commit_batch(&seed).unwrap();
    for peer in [&b, &learner] {
        peer.faults.legacy.store(true, Ordering::SeqCst);
        let err = leader
            .db
            .commit_batch_after_raft_index(&batch, after)
            .unwrap_err();
        assert!(
            err.to_string().contains(&format!("Raft node {}", peer.id)),
            "{err}"
        );
        assert_eq!(leader.gateway.applied_index(), after);
        assert_eq!(values(&leader.db), (None, None));
        peer.faults.legacy.store(false, Ordering::SeqCst);
    }
    learner.wait_applied(after);
    learner.faults.block_append.store(true, Ordering::SeqCst);
    assert_eq!(
        leader
            .db
            .commit_batch_after_raft_index(&batch, after)
            .unwrap(),
        GuardedWrite::Applied(after + 1)
    );
    learner.blocked.recv_timeout(WAIT).unwrap();
    assert_eq!(learner.gateway.applied_index(), after);
    assert_eq!(values(&learner.db), (None, None));
    learner.faults.block_append.store(false, Ordering::SeqCst);
    for peer in [&a, &b, &learner] {
        peer.wait_applied(after + 1);
        assert_eq!(values(&peer.db).0.as_deref(), Some("v"));
    }
    leader.wait_matched(learner.id, after + 1);
    gateway
        .consensus_handle
        .block_on(change_membership(gateway, voters))
        .unwrap();
    assert!(
        leader
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .any(|id| id == learner.id)
    );
    for node in [leader, a, b, learner] {
        node.stop();
    }
}
