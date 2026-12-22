use super::{Node, Ports, boot_with_routes, retry_until, tcp_cmd, tcp_cmd_role, test_token};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::{Router, routing::post};
use omni_engine::raft_command::RaftCommand;
use omni_engine::raft_impl::TypeConfig;
use openraft::{Entry, EntryPayload, Vote};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::RwLock;
use tokio::task::JoinSet;
use tokio::time::timeout;

const MINORITY: &str = "partition:minority";

#[derive(Default)]
struct Links {
    isolated: RwLock<Option<u64>>,
    blocked_proposal: AtomicBool,
    blocked_inbound: AtomicBool,
}

#[derive(Clone)]
struct Proxy {
    destination: u64,
    port: u16,
    links: Arc<Links>,
    client: reqwest::Client,
}

// Append, vote and snapshot RPCs identify the sender in the vote.
#[derive(serde::Deserialize)]
struct Rpc {
    vote: Vote<u64>,
    #[serde(default)]
    entries: Vec<Entry<TypeConfig>>,
}

async fn forward(
    State(proxy): State<Proxy>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Bytes), StatusCode> {
    let rpc: Rpc = serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let source = rpc.vote.leader_id.node_id;
    // Hold the read guard through forwarding so a cut drains earlier RPCs.
    let isolated = proxy.links.isolated.read().await;
    if let Some(id) = *isolated {
        if source == id {
            for entry in rpc.entries {
                if let EntryPayload::Normal(data) = entry.payload
                    && let Some(cmd) = RaftCommand::decode(&data)
                    && cmd
                        .sets
                        .iter()
                        .any(|op| op.key == MINORITY && op.value == "orphan")
                {
                    proxy.links.blocked_proposal.store(true, Ordering::Release);
                }
            }
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        if proxy.destination == id {
            proxy.links.blocked_inbound.store(true, Ordering::Release);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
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
    let bytes = response
        .bytes()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    drop(isolated);
    Ok((status, bytes))
}

fn proxied(ports: &[Ports]) -> (Vec<u16>, (tokio::runtime::Runtime, Arc<Links>)) {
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
                .route("/raft/:method", post(forward))
                .with_state(proxy);
            tokio::spawn(async move { axum::serve(listener, router).await.expect("serve proxy") });
        }
        advertised
    });
    (advertised, (rt, links))
}

fn write<'a>(nodes: &[&'a Node], key: &str, value: &str) -> &'a Node {
    let command = format!("SET {key} {value}");
    retry_until(Instant::now() + Duration::from_secs(20), || {
        nodes.iter().copied().find(|node| {
            let reply = tcp_cmd(node.tcp_port(), &command).expect("write reply");
            if reply.starts_with("ERROR: NOT_LEADER") {
                return false;
            }
            assert!(
                reply
                    .strip_prefix("OK: seq=")
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_some_and(|seq| seq > 0),
                "node {}: {command}: {reply}",
                node.id
            );
            true
        })
    })
    .unwrap_or_else(|| panic!("no quorum acknowledged {command}"))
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

async fn pending_write(port: u16, command: String) -> String {
    let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect to isolated leader");
    let request = format!("AUTH {}\n{command}\n", test_token());
    socket
        .write_all(request.as_bytes())
        .await
        .expect("send write");
    let mut lines = BufReader::new(socket).lines();
    let auth = lines
        .next_line()
        .await
        .expect("read auth")
        .expect("auth reply");
    assert!(auth.starts_with("OK: authenticated"), "{auth}");
    lines
        .next_line()
        .await
        .expect("read write result")
        .expect("write reply")
}

#[test]
fn isolated_leader_loses_its_uncommitted_write_and_catches_up() {
    let (nodes, (rt, links)) = boot_with_routes((100, 500, 1000), proxied);
    let all: Vec<_> = nodes.iter().collect();
    let leader = write(&all, "partition:before", "one");
    wait_for_apply(&all, "partition:before", "one");
    let majority: Vec<_> = all.iter().copied().filter(|n| n.id != leader.id).collect();

    *links.isolated.blocking_write() = Some(leader.id);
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

    if let Some(early) = writes.try_join_next() {
        panic!("write finished before reconnection: {early:?}");
    }
    *links.isolated.blocking_write() = None;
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
