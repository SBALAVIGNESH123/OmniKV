use super::{
    Node, Ports, boot_with_routes, retry_until, stderr_excerpt, tcp_cmd, tcp_cmd_role, test_token,
};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::{Router, routing::post};
use omni_engine::raft_command::RaftCommand;
use omni_engine::raft_gateway::quorum_read;
use omni_engine::raft_impl::TypeConfig;
use omni_engine::raft_storage::OmniRaftStorage;
use omni_engine::{Manifest, OmniKV};
use openraft::raft::{AppendEntriesResponse, VoteRequest};
use openraft::{Entry, EntryPayload, RaftLogReader, Vote};
use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::sync::{RwLock, mpsc};
use tokio::task::JoinSet;
use tokio::time::timeout;

mod failover;
mod history;

const MINORITY: &str = "partition:minority";
const UNANSWERED: &str = "partition:unanswered";

#[derive(Default)]
enum Fault {
    #[default]
    Healthy,
    Isolate(u64),
    Paused,
    ObserveVotes(mpsc::UnboundedSender<VoteRequest<u64>>),
    HoldRead {
        reader: u64,
        confirmed: std::sync::mpsc::Sender<()>,
        release: tokio::sync::watch::Receiver<()>,
    },
    DelayWrite {
        leader: u64,
        key: &'static str,
        value: String,
        proposed: mpsc::Sender<u64>,
    },
    HoldAppendReplies {
        leader: u64,
        accepted: mpsc::Sender<(u64, Entry<TypeConfig>)>,
    },
}

#[derive(Default)]
struct Links {
    fault: RwLock<Fault>,
    blocked_proposal: AtomicBool,
    blocked_inbound: AtomicBool,
    blocked_index: AtomicU64,
}

#[must_use]
struct FaultScope<'a>(&'a Links);

impl Links {
    fn inject(&self, fault: Fault) -> FaultScope<'_> {
        *self.fault.blocking_write() = fault;
        FaultScope(self)
    }
}

impl Drop for FaultScope<'_> {
    fn drop(&mut self) {
        *self.0.fault.blocking_write() = Fault::Healthy;
    }
}

#[derive(Clone)]
struct Proxy {
    destination: u64,
    port: u16,
    links: Arc<Links>,
    client: reqwest::Client,
}

#[derive(serde::Deserialize)]
struct ReadIndex {
    reader: u64,
}

// Append, vote and snapshot RPCs identify the sender in the vote.
#[derive(serde::Deserialize)]
struct Rpc {
    vote: Vote<u64>,
    #[serde(default)]
    entries: Vec<Entry<TypeConfig>>,
}

impl Rpc {
    fn set_entry(&self, key: &str, value: &str) -> Option<&Entry<TypeConfig>> {
        self.entries.iter().find_map(|entry| {
            let EntryPayload::Normal(data) = &entry.payload else {
                return None;
            };
            RaftCommand::decode(data)?
                .sets
                .iter()
                .any(|op| op.key == key && op.value == value)
                .then_some(entry)
        })
    }
}

impl Fault {
    async fn before_append(&self, leader_id: u64, rpc: &Rpc) {
        if let Self::DelayWrite {
            leader,
            key,
            value,
            proposed,
        } = self
            && leader_id == *leader
            && let Some(entry) = rpc.set_entry(key, value)
        {
            // Hold all copies, including retries, until the second client sends its write.
            let _ = proposed.try_send(entry.log_id.index);
            proposed.closed().await;
        }
    }
}

async fn forward(
    State(proxy): State<Proxy>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, HeaderMap, Bytes), StatusCode> {
    let (source, rpc) = if uri.path() == quorum_read::PATH {
        let read: ReadIndex = serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
        (read.reader, None)
    } else {
        let rpc: Rpc = serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
        (rpc.vote.leader_id.node_id, Some(rpc))
    };
    // Hold the read guard through forwarding so a cut drains earlier RPCs.
    let fault = proxy.links.fault.read().await;
    if matches!(*fault, Fault::Paused) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    if let Fault::ObserveVotes(votes) = &*fault {
        if uri.path() == "/raft/vote" {
            let request = serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
            let _ = votes.send(request);
        }
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    if let Fault::Isolate(id) = *fault {
        if source == id {
            if let Some(rpc) = &rpc {
                if rpc.set_entry(MINORITY, "orphan").is_some() {
                    proxy.links.blocked_proposal.store(true, Ordering::Release);
                }
                if let Some(entry) = rpc.set_entry(UNANSWERED, "two") {
                    proxy
                        .links
                        .blocked_index
                        .store(entry.log_id.index, Ordering::Release);
                }
            }
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        if proxy.destination == id {
            proxy.links.blocked_inbound.store(true, Ordering::Release);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    if uri.path() == "/raft/append"
        && let Some(rpc) = &rpc
    {
        fault.before_append(source, rpc).await;
    }
    let auth = headers
        .get("x-omnikv-raft-auth")
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let response = proxy
        .client
        .post(format!("http://127.0.0.1:{}{}", proxy.port, uri.path()))
        .header("x-omnikv-raft-auth", auth)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let status = response.status();
    let mut reply_headers = HeaderMap::new();
    for value in response.headers().get_all(quorum_read::HEADER) {
        reply_headers.append(quorum_read::HEADER, value.clone());
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if let Fault::HoldRead {
        reader,
        confirmed,
        release,
    } = &*fault
        && source == *reader
        && uri.path() == quorum_read::PATH
        && status == StatusCode::NO_CONTENT
    {
        let mut release = release.clone();
        let _ = confirmed.send(());
        drop(fault);
        // The controller drops its sender on release or unwind.
        let _ = release.changed().await;
    } else if let Fault::HoldAppendReplies { leader, accepted } = &*fault
        && source == *leader
        && uri.path() == "/raft/append"
    {
        let accepted = accepted.clone();
        drop(fault);
        if status.is_success()
            && matches!(
                serde_json::from_slice::<AppendEntriesResponse<u64>>(&bytes),
                Ok(AppendEntriesResponse::Success)
            )
            && let Some(entry) = rpc.as_ref().and_then(|r| r.set_entry(UNANSWERED, "two"))
        {
            let _ = accepted.send((proxy.destination, entry.clone())).await;
        }
        // Withhold heartbeat and retry replies until the controller closes the channel.
        accepted.closed().await;
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok((status, reply_headers, bytes))
}

fn proxied(ports: &[Ports]) -> (Vec<u16>, (Runtime, Arc<Links>)) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("proxy runtime");
    let links = Arc::new(Links::default());
    let advertised = rt.block_on(async {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .expect("peer client");
        let mut advertised = Vec::new();
        for (index, node) in ports.iter().enumerate() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind proxy");
            advertised.push(listener.local_addr().expect("proxy address").port());
            let proxy = Proxy {
                destination: index as u64 + 1,
                port: node.4,
                links: Arc::clone(&links),
                client: client.clone(),
            };
            let router = Router::new()
                .route(quorum_read::PATH, post(forward))
                .route("/raft/:method", post(forward))
                .with_state(proxy);
            tokio::spawn(async move { axum::serve(listener, router).await.expect("serve proxy") });
        }
        advertised
    });
    (advertised, (rt, links))
}

fn write<'a>(nodes: &[&'a Node], key: &str, value: &str) -> &'a Node {
    write_with_index(nodes, key, value).0
}

fn write_with_index<'a>(nodes: &[&'a Node], key: &str, value: &str) -> (&'a Node, u64) {
    let command = format!("SET {key} {value}");
    retry_until(Instant::now() + Duration::from_secs(20), || {
        nodes.iter().copied().find_map(|node| {
            let reply = tcp_cmd(node.tcp_port(), &command).expect("write reply");
            if reply.starts_with("ERROR: NOT_LEADER") {
                return None;
            }
            Some((node, write_index(&reply)))
        })
    })
    .unwrap_or_else(|| panic!("no quorum acknowledged {command}"))
}

fn write_index(reply: &str) -> u64 {
    reply
        .strip_prefix("OK: seq=")
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|index| *index > 0)
        .unwrap_or_else(|| panic!("expected a committed write, got {reply:?}"))
}

fn assert_local(node: &Node, key: &str, expected: &str) {
    let reply = tcp_cmd(node.tcp_port(), &format!("GET {key}")).expect("local read");
    assert_eq!(reply, expected, "node {}: {key}", node.id);
}

fn wait_for_apply(nodes: &[&Node], key: &str, value: &str) {
    let expected = format!("OK: {value}");
    for node in nodes {
        let mut last = String::new();
        let seen = retry_until(Instant::now() + Duration::from_secs(10), || {
            last = tcp_cmd(node.tcp_port(), &format!("GET {key}")).expect("local read");
            assert!(
                last == "NOT_FOUND" || last == expected,
                "node {}: {key}: {last}",
                node.id
            );
            (last == expected).then_some(())
        });
        assert!(
            seen.is_some(),
            "node {}: {key}: expected {expected}, got {last}",
            node.id
        );
    }
}

async fn start_write(port: u16, command: &str) -> BufReader<TcpStream> {
    let mut socket = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect to leader");
    let request = format!("AUTH {}\n{command}\n", test_token());
    socket
        .write_all(request.as_bytes())
        .await
        .expect("send write");
    let mut reader = BufReader::new(socket);
    let mut auth = String::new();
    reader.read_line(&mut auth).await.expect("read auth");
    assert!(auth.starts_with("OK: authenticated"), "{auth}");
    reader
}

async fn pending_write(port: u16, command: String) -> String {
    start_write(port, &command)
        .await
        .lines()
        .next_line()
        .await
        .expect("read write result")
        .expect("write reply")
}

fn assert_same_entry(node: u64, expected: &Entry<TypeConfig>, actual: &Entry<TypeConfig>) {
    assert_eq!(actual.log_id, expected.log_id, "node {node}: log ID");
    let (EntryPayload::Normal(original), EntryPayload::Normal(command)) =
        (&expected.payload, &actual.payload)
    else {
        panic!("node {node}: expected a command at {}", expected.log_id);
    };
    assert_eq!(
        command, original,
        "node {node}: payload at {}",
        expected.log_id
    );
}

fn replicated_without_reply(
    leader: &Node,
    followers: &[&Node],
    rt: &Runtime,
    receipts: &mut mpsc::Receiver<(u64, Entry<TypeConfig>)>,
) -> (BufReader<TcpStream>, Entry<TypeConfig>) {
    rt.block_on(async {
        timeout(Duration::from_secs(10), async {
            let mut client = start_write(leader.tcp_port(), &format!("SET {UNANSWERED} two")).await;
            let mut expected = None;
            // Require a retry from the leader to distinguish a lost reply from one in flight.
            for _ in 0..2 {
                let mut pending: BTreeSet<_> = followers.iter().map(|n| n.id).collect();
                while !pending.is_empty() {
                    let (peer, entry) = tokio::select! {
                        reply = client.fill_buf() => panic!("premature client result: {reply:?}"),
                        receipt = receipts.recv() => receipt.expect("append receipt"),
                    };
                    if let Some(first) = &expected {
                        assert_same_entry(peer, first, &entry);
                    } else {
                        expected = Some(entry);
                    }
                    pending.remove(&peer);
                }
            }
            (client, expected.expect("replicated SET"))
        })
        .await
        .expect("both followers must accept the write and a retry")
    })
}

fn assert_pending(client: &BufReader<TcpStream>) {
    assert!(client.buffer().is_empty(), "buffered a premature reply");
    let mut byte = [0];
    match client.get_ref().try_read(&mut byte) {
        Err(err) if err.kind() == ErrorKind::WouldBlock => {}
        other => panic!("client should still be waiting, got {other:?}"),
    }
}

fn crash_leader_before_reply(
    nodes: &mut Vec<Node>,
    rt: &Runtime,
    links: &Links,
) -> Entry<TypeConfig> {
    let all: Vec<_> = nodes.iter().collect();
    let leader_id = write(&all, "partition:before", "one").id;
    wait_for_apply(&all, "partition:before", "one");
    let index = nodes
        .iter()
        .position(|node| node.id == leader_id)
        .expect("leader");
    let mut leader = nodes.swap_remove(index);
    let followers: Vec<_> = nodes.iter().collect();

    let (accepted, mut receipts) = mpsc::channel(16);
    *links.fault.blocking_write() = Fault::HoldAppendReplies {
        leader: leader_id,
        accepted,
    };
    let (mut client, entry) = replicated_without_reply(&leader, &followers, rt, &mut receipts);
    for node in &followers {
        assert_local(node, UNANSWERED, "NOT_FOUND");
    }
    assert_local(&leader, UNANSWERED, "NOT_FOUND");
    assert_pending(&client);
    // Keep the followers from electing a replacement until the test reconnects them.
    *links.fault.blocking_write() = Fault::Paused;
    leader.child.kill().expect("kill leader");
    leader.child.wait().expect("reap leader");
    drop(receipts);
    let mut byte = [0];
    let result = rt
        .block_on(async { timeout(Duration::from_secs(10), client.read(&mut byte)).await })
        .expect("client connection stayed open");
    match result {
        Ok(0) => {}
        Err(err) if err.kind() == ErrorKind::ConnectionReset => {}
        other => panic!("expected disconnect without a write reply, got {other:?}"),
    }

    entry
}

fn verify_survivors(nodes: &[Node]) {
    let followers: Vec<_> = nodes.iter().collect();
    wait_for_apply(&followers, UNANSWERED, "two");
    write(&followers, "partition:after", "three");
    wait_for_apply(&followers, "partition:after", "three");
    for node in followers {
        assert_local(node, "partition:before", "OK: one");
        assert_local(node, UNANSWERED, "OK: two");
    }
}

#[test]
fn replicated_write_survives_leader_death_without_a_client_reply() {
    let (mut nodes, (rt, links)) = boot_with_routes((100, 700, 1400), proxied);
    let restore = FaultScope(&links);
    crash_leader_before_reply(&mut nodes, &rt, &links);
    drop(restore);
    verify_survivors(&nodes);
}

fn check_recovered_entry(node: &Node, expected: &Entry<TypeConfig>, rt: &Runtime) {
    // Opening a database can heal the WAL. Only run recovery on private copies.
    let copy = tempfile::tempdir().expect("follower recovery directory");
    let mut manifest = Manifest::load(&node.dir.join("manifest.json").to_string_lossy())
        .expect("load follower manifest");
    let mut default_wal = node.dir.join("wal.bin").to_string_lossy().into_owned();
    let active_wal = manifest.wal_path.as_mut().unwrap_or(&mut default_wal);
    for (i, path) in [&mut manifest.base_path, &mut manifest.heap_path, active_wal]
        .into_iter()
        .chain(&mut manifest.sstables)
        .chain(&mut manifest.l1_sstables)
        .enumerate()
    {
        assert_eq!(
            std::path::Path::new(path).parent(),
            Some(node.dir.as_path()),
            "node {}: storage file outside its data directory: {path}",
            node.id
        );
        let destination = copy.path().join(format!("file-{i}"));
        std::fs::copy(&*path, &destination)
            .unwrap_or_else(|err| panic!("node {}: copy {path}: {err}", node.id));
        *path = destination.to_string_lossy().into_owned();
    }
    let path = copy.path().join("manifest.json");
    manifest
        .save(&path.to_string_lossy())
        .expect("save private manifest");
    let db = OmniKV::open(
        &path.to_string_lossy(),
        manifest.wal_path.as_deref().unwrap_or(&default_wal),
    )
    .unwrap_or_else(|err| panic!("node {}: reopen copy: {err}", node.id));
    let mut storage = OmniRaftStorage::new(db);
    let index = expected.log_id.index;
    let entries = rt
        .block_on(storage.try_get_log_entries(index..=index))
        .unwrap_or_else(|err| panic!("node {}: read entry {index}: {err}", node.id));
    let [stored] = entries.as_slice() else {
        panic!(
            "node {}: expected one entry at {index}, found {}",
            node.id,
            entries.len()
        );
    };
    assert_same_entry(node.id, expected, stored);
}

#[test]
fn unanswered_write_survives_restart_of_both_followers() {
    let (mut nodes, (rt, links)) = boot_with_routes((100, 700, 1400), proxied);
    let restore = FaultScope(&links);
    let entry = crash_leader_before_reply(&mut nodes, &rt, &links);
    for node in &mut nodes {
        node.child.kill().expect("kill follower");
        node.child.wait().expect("reap follower");
    }
    for node in &nodes {
        check_recovered_entry(node, &entry, &rt);
    }

    let (votes, mut requests) = mpsc::unbounded_channel();
    *links.fault.blocking_write() = Fault::ObserveVotes(votes);
    for node in &mut nodes {
        node.child = node.command.spawn().expect("restart follower");
    }
    for node in &mut nodes {
        node.wait_until_ready().expect("reopen follower storage");
    }
    // Each candidate must recover the entry before it can receive data from a peer.
    let mut pending: BTreeSet<_> = nodes.iter().map(|node| node.id).collect();
    let observed = rt.block_on(async {
        timeout(Duration::from_secs(15), async {
            while !pending.is_empty() {
                let request = requests.recv().await.expect("vote request");
                let id = request.vote.leader_id.node_id;
                assert_eq!(
                    request.last_log_id,
                    Some(entry.log_id),
                    "node {id} recovered log end"
                );
                pending.remove(&id);
            }
        })
        .await
    });
    if observed.is_err() {
        for node in &nodes {
            eprintln!("node {}: {}", node.id, stderr_excerpt(&node.dir));
        }
        panic!("no election request after restart from {pending:?}");
    }
    for node in &nodes {
        assert_local(node, "partition:before", "OK: one");
        assert_local(node, UNANSWERED, "NOT_FOUND");
    }
    drop(restore);
    verify_survivors(&nodes);
}

#[test]
fn isolated_leader_loses_its_uncommitted_write_and_catches_up() {
    let (nodes, (rt, links)) = boot_with_routes((100, 500, 1000), proxied);
    let all: Vec<_> = nodes.iter().collect();
    let leader = write(&all, "partition:before", "one");
    wait_for_apply(&all, "partition:before", "one");
    let majority: Vec<_> = all.iter().copied().filter(|n| n.id != leader.id).collect();

    let isolation = links.inject(Fault::Isolate(leader.id));
    let mut writes = JoinSet::new();
    let port = leader.tcp_port();
    writes.spawn_on(
        pending_write(port, format!("SET {MINORITY} orphan")),
        rt.handle(),
    );
    retry_until(Instant::now() + Duration::from_secs(5), || {
        links.blocked_proposal.load(Ordering::Acquire).then_some(())
    })
    .expect("the isolated leader never attempted to replicate the minority write");

    // One pending SET plus 16 DELETEs must exceed the shared write budget by one.
    rt.block_on(async {
        for _ in 0..16 {
            writes.spawn(pending_write(port, "DELETE partition:before".into()));
        }
        let first = timeout(Duration::from_secs(10), writes.join_next())
            .await
            .expect("excess write stalled")
            .expect("missing write")
            .expect("write task");
        assert_eq!(first, "ERROR: BUSY");
    });
    assert_eq!(
        tcp_cmd(port, "SET partition:before changed").expect("excess SET reply"),
        "ERROR: BUSY"
    );
    assert_eq!(
        tcp_cmd_role(port, "read", "DELETE partition:before").expect("read-only client"),
        "ERR FORBIDDEN insufficient role"
    );
    assert_local(leader, "partition:before", "OK: one");

    let new_leader = write(&majority, "partition:during", "two");
    assert_ne!(new_leader.id, leader.id);
    wait_for_apply(&majority, "partition:during", "two");
    retry_until(Instant::now() + Duration::from_secs(5), || {
        links.blocked_inbound.load(Ordering::Acquire).then_some(())
    })
    .expect("no RPC to isolated peer");
    for node in &all {
        assert_local(node, "partition:before", "OK: one");
        assert_local(node, MINORITY, "NOT_FOUND");
    }
    assert_local(leader, "partition:during", "NOT_FOUND");
    assert_eq!(
        tcp_cmd_role(port, "read", "QGET partition:during").unwrap(),
        "ERROR: QUORUM_UNAVAILABLE"
    );
    assert_eq!(
        tcp_cmd_role(new_leader.tcp_port(), "read", "QGET partition:during").unwrap(),
        "OK: two"
    );

    if let Some(early) = writes.try_join_next() {
        panic!("write finished before reconnection: {early:?}");
    }
    drop(isolation);
    rt.block_on(async {
        timeout(Duration::from_secs(10), async {
            while let Some(result) = writes.join_next().await {
                let reply = result.expect("minority client");
                assert!(
                    reply.starts_with("ERROR: NOT_LEADER"),
                    "isolated write: {reply}"
                );
            }
        })
        .await
        .expect("pending writes did not finish after reconnect");
    });

    write(&all, "partition:after", "three");
    wait_for_apply(&all, "partition:after", "three");
    for node in &all {
        assert_local(node, "partition:before", "OK: one");
        assert_local(node, "partition:during", "OK: two");
        assert_local(node, MINORITY, "NOT_FOUND");
    }
}
