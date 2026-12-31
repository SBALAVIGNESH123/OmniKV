//! Multi-process Raft failover, partition and TCP command tests.

mod partition;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TEST_JWT_SECRET: &str = "test-jwt-secret-0123456789abcdef";

type Ports = (u16, u16, u16, u16, u16);

struct Node {
    child: Child,
    command: Command,
    /// (tcp, http, quic, pgwire, raft)
    ports: Ports,
    id: u64,
    dir: std::path::PathBuf,
}

impl Node {
    const fn tcp_port(&self) -> u16 {
        self.ports.0
    }

    fn wait_until_ready(&mut self) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let failure = match self.child.try_wait() {
                Ok(Some(status)) => format!("exited during startup with {status}"),
                Err(err) => format!("try_wait failed: {err}"),
                Ok(None) if Instant::now() >= deadline => {
                    format!("timed out waiting for TCP port {}", self.tcp_port())
                }
                Ok(None) => {
                    if matches!(tcp_cmd_unauthenticated(self.tcp_port(), "GET failover:key"),
                        Ok(reply) if reply.contains("AUTH_REQUIRED"))
                    {
                        return Ok(());
                    }
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
            };
            let log = stderr_excerpt(&self.dir);
            return Err(format!("node {} {failure} (stderr: {log})", self.id));
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn test_token_role(role: &str) -> String {
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use serde::Serialize;

    #[derive(Serialize)]
    struct Claims {
        sub: String,
        role: String,
        exp: u64,
        iat: u64,
    }

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let claims = Claims {
        sub: "cluster-test".into(),
        role: role.into(),
        exp: now + 3600,
        iat: now,
    };
    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(TEST_JWT_SECRET.as_bytes()),
    )
    .expect("sign test token")
}

fn test_token() -> String {
    test_token_role("admin")
}

fn tcp_cmd(port: u16, cmd: &str) -> Result<String, String> {
    tcp_cmd_raw_lines(port, &format!("AUTH {}\n{cmd}\n", test_token()), 2)
}

fn tcp_cmd_role(port: u16, role: &str, cmd: &str) -> Result<String, String> {
    tcp_cmd_raw_lines(port, &format!("AUTH {}\n{cmd}\n", test_token_role(role)), 2)
}

fn tcp_cmd_unauthenticated(port: u16, cmd: &str) -> Result<String, String> {
    tcp_cmd_raw_lines(port, &format!("{cmd}\n"), 1)
}

fn tcp_cmd_raw_lines(port: u16, request: &str, expect_lines: usize) -> Result<String, String> {
    let mut stream =
        TcpStream::connect(("127.0.0.1", port)).map_err(|e| format!("connect: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| format!("timeout set: {e}"))?;
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("write: {e}"))?;

    let mut out = Vec::new();
    let mut lines = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    while lines.len() < expect_lines {
        let n = stream.read(&mut buf).map_err(|e| format!("read: {e}"))?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
        while let Some(nl) = out.iter().position(|&b| b == b'\n') {
            let line = String::from_utf8_lossy(&out[..nl]).trim().to_string();
            out.drain(..=nl);
            if !line.is_empty() {
                lines.push(line);
            }
        }
    }
    if lines.len() != expect_lines {
        return Err(format!(
            "peer closed after {}/{} replies (got: {lines:?})",
            lines.len(),
            expect_lines
        ));
    }
    Ok(lines.pop().expect("checked len above"))
}

fn with_reserved_ports<T>(count: usize, setup: impl FnOnce(&[Ports]) -> T) -> (Vec<Ports>, T) {
    const MAX_UDP_BIND_RETRIES: usize = 64;
    let mut tcp_guards = Vec::with_capacity(count * 5);
    let mut udp_guards = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let mut tuple = [0u16; 5];
        for (slot_idx, slot) in tuple.iter_mut().enumerate() {
            for attempt in 0..MAX_UDP_BIND_RETRIES {
                let tcp = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral tcp");
                let port = tcp.local_addr().expect("local addr").port();
                if slot_idx == 2 {
                    match std::net::UdpSocket::bind(("127.0.0.1", port)) {
                        Ok(udp) => {
                            udp_guards.push(udp);
                            tcp_guards.push(tcp);
                            *slot = port;
                            break;
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::AddrInUse => {
                            assert!(
                                attempt + 1 < MAX_UDP_BIND_RETRIES,
                                "exhausted UDP port allocation retries due to AddrInUse on port {port}: {err}"
                            );
                        }
                        Err(err) => {
                            panic!("bind ephemeral udp on 127.0.0.1:{port} failed: {err}");
                        }
                    }
                } else {
                    tcp_guards.push(tcp);
                    *slot = port;
                    break;
                }
            }
        }
        ports.push(tuple.into());
    }
    // Bind proxies while the node addresses are still reserved.
    let routes = setup(&ports);
    drop(udp_guards);
    drop(tcp_guards);
    (ports, routes)
}

fn fresh_node_dir(id: u64) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("omnikv-cluster-{id}-{}-{seq}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create node dir");
    dir
}

fn spawn_node(
    id: u64,
    ports: &[Ports],
    advertised: &[u16],
    tcp_tls: bool,
    timers: (u64, u64, u64),
) -> Node {
    let (heartbeat_ms, election_min_ms, election_max_ms) = timers;
    let idx = usize::try_from(id - 1).expect("node id fits usize");
    let (tcp, http, quic, pgwire, raft) = ports[idx];
    let dir = fresh_node_dir(id);
    let mut command = Command::new(env!("CARGO_BIN_EXE_omnikv-server"));
    command
        .env("OMNIKV_MODE", "development")
        .env("OMNIKV_TCP_ADDR", format!("127.0.0.1:{tcp}"))
        .env("OMNIKV_TCP_TLS", if tcp_tls { "true" } else { "false" })
        .env("OMNIKV_HTTP_ADDR", format!("127.0.0.1:{http}"))
        .env("OMNIKV_QUIC_ADDR", format!("127.0.0.1:{quic}"))
        .env("OMNIKV_PGWIRE_ADDR", format!("127.0.0.1:{pgwire}"))
        .env("OMNIKV_RAFT_ADDR", format!("127.0.0.1:{raft}"))
        .env(
            "OMNIKV_RAFT_ADVERTISE_ADDR",
            format!("127.0.0.1:{}", advertised[idx]),
        )
        .env("OMNIKV_NODE_ID", id.to_string())
        .env("OMNIKV_RAFT_PEERS", "")
        .env(
            "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
            advertised
                .iter()
                .map(|port| format!("127.0.0.1:{port}"))
                .collect::<Vec<_>>()
                .join(","),
        )
        .env(
            "OMNIKV_MANIFEST_PATH",
            dir.join("manifest.json").to_string_lossy().to_string(),
        )
        .env(
            "OMNIKV_WAL_PATH",
            dir.join("wal.bin").to_string_lossy().to_string(),
        )
        .env("OMNIKV_JWT_SECRET", TEST_JWT_SECRET)
        .env(
            "OMNIKV_BOOTSTRAP_ADMIN_KEY",
            "test-bootstrap-key-0123456789",
        )
        .env("OMNIKV_TLS_INSECURE_SKIP", "true")
        .env("OMNIKV_RAFT_HEARTBEAT_MS", heartbeat_ms.to_string())
        .env("OMNIKV_RAFT_ELECTION_MIN_MS", election_min_ms.to_string())
        .env("OMNIKV_RAFT_ELECTION_MAX_MS", election_max_ms.to_string())
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(std::process::Stdio::from(
            std::fs::File::create(dir.join("stderr.log")).expect("create stderr log"),
        ));
    Node {
        child: command.spawn().expect("spawn omnikv-server"),
        command,
        ports: (tcp, http, quic, pgwire, raft),
        id,
        dir,
    }
}

fn stderr_excerpt(dir: &std::path::Path) -> String {
    const MAX_CHARS: usize = 1024;
    let Ok(raw) = std::fs::read_to_string(dir.join("stderr.log")) else {
        return "<stderr.log unavailable>".into();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "<stderr empty>".into();
    }
    if trimmed.chars().count() <= MAX_CHARS {
        trimmed.to_string()
    } else {
        let tail: String = trimmed
            .chars()
            .rev()
            .take(MAX_CHARS)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        format!("...{tail}")
    }
}

fn boot_cluster() -> Vec<Node> {
    boot_cluster_with_timers((50, 150, 300))
}

fn boot_cluster_with_timers(timers: (u64, u64, u64)) -> Vec<Node> {
    boot_with_routes(timers, |ports| (ports.iter().map(|p| p.4).collect(), ())).0
}

fn boot_with_routes<T>(
    timers: (u64, u64, u64),
    routes: impl Fn(&[Ports]) -> (Vec<u16>, T),
) -> (Vec<Node>, T) {
    let mut attempt_failures = Vec::new();
    for attempt in 1..=3 {
        let (ports, (advertised, network)) = with_reserved_ports(3, &routes);
        let n2 = spawn_node(2, &ports, &advertised, false, timers);
        let n3 = spawn_node(3, &ports, &advertised, false, timers);
        let n1 = spawn_node(1, &ports, &advertised, false, timers);
        let mut nodes = vec![n1, n2, n3];

        match nodes.iter_mut().try_for_each(Node::wait_until_ready) {
            Ok(()) => return (nodes, network),
            Err(reason) => attempt_failures.push(format!("attempt {attempt}: {reason}")),
        }
        drop(nodes);
        assert!(
            attempt < 3,
            "cluster nodes failed to become ready after 3 attempts:\n{}",
            attempt_failures.join("\n")
        );
    }
    unreachable!()
}

fn find_leader(nodes: &[&Node]) -> Option<usize> {
    for (i, node) in nodes.iter().enumerate() {
        if let Ok(resp) = tcp_cmd(node.tcp_port(), "SET __probe__ x")
            && resp.starts_with("OK")
        {
            return Some(i);
        }
    }
    None
}

fn retry_until<T>(deadline: Instant, mut f: impl FnMut() -> Option<T>) -> Option<T> {
    while Instant::now() < deadline {
        if let Some(v) = f() {
            return Some(v);
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    None
}

fn concurrent_writers_do_not_deadlock(leader_tcp: u16, nodes: &[Node]) {
    let acknowledged = std::sync::atomic::AtomicUsize::new(0);
    let ack = &acknowledged;
    std::thread::scope(|scope| {
        for w in 0..16u32 {
            scope.spawn(move || {
                let resp = tcp_cmd(leader_tcp, &format!("SET conc:w{w} v{w}")).unwrap_or_default();
                if resp.starts_with("OK") {
                    ack.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    });
    let ok = acknowledged.into_inner();
    assert_eq!(ok, 16, "concurrent writes: {ok}/16 acknowledged");
    for node in nodes {
        let seen = retry_until(Instant::now() + Duration::from_secs(10), || {
            (0..16u32)
                .all(|w| {
                    matches!(tcp_cmd(node.tcp_port(), &format!("GET conc:w{w}")),
                             Ok(r) if r == format!("OK: v{w}"))
                })
                .then_some(())
        });
        assert!(seen.is_some(), "node {} missed a concurrent write", node.id);
    }
    println!("16 concurrent writers all acknowledged and replicated");
}

#[test]
fn tcp_pipelined_commands_all_get_replies() {
    let nodes = boot_cluster();
    let refs: Vec<&Node> = nodes.iter().collect();

    let deadline = Instant::now() + Duration::from_secs(30);
    let leader =
        retry_until(deadline, || find_leader(&refs)).expect("no leader elected within 30s");
    let port = refs[leader].tcp_port();

    let request = format!(
        "AUTH {}\nSET pipe:k one\nGET pipe:k\nDELETE pipe:k\n",
        test_token()
    );
    let got = tcp_cmd_raw_lines(port, &request, 4).expect("pipelined round trip");

    assert!(got.starts_with("DELETED"), "DELETE reply missing: {got}");

    assert_eq!(
        tcp_cmd(port, "GET pipe:k").unwrap_or_default(),
        "NOT_FOUND",
        "pipelined delete did not take effect"
    );
}

fn roles_are_enforced_on_the_command_interface(port: u16) {
    let read_get = tcp_cmd_role(port, "read", "GET failover:key");
    assert!(
        matches!(&read_get, Ok(r) if r.starts_with("OK:") || r == "NOT_FOUND"),
        "read token must be able to GET (got: {read_get:?})"
    );
    let denied = tcp_cmd_role(port, "read", "SET role-check nope").unwrap_or_default();
    assert!(
        denied.contains("FORBIDDEN"),
        "read token accepted a write: {denied}"
    );
    let denied_del = tcp_cmd_role(port, "read", "DELETE role-check").unwrap_or_default();
    assert!(
        denied_del.contains("FORBIDDEN"),
        "read token accepted a delete: {denied_del}"
    );
    assert!(
        tcp_cmd_role(port, "write", "SET role-check ok")
            .unwrap_or_default()
            .starts_with("OK"),
        "write token must be able to SET"
    );
    println!("roles enforced: read cannot write, write can");
}

#[test]
fn clustered_empty_batch_returns_zero_through_the_rust_client() {
    let nodes = boot_cluster();
    let refs: Vec<_> = nodes.iter().collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    let leader = retry_until(deadline, || find_leader(&refs)).expect("no leader");
    let base = format!("https://127.0.0.1:{}", nodes[leader].ports.1);
    let client = omni_client::OmniClient::new_insecure_for_local_dev(&base)
        .with_token(&test_token_role("write"));
    let follower = &nodes[(leader + 1) % nodes.len()];
    let reader = omni_client::OmniClient::new_insecure_for_local_dev(&format!(
        "https://127.0.0.1:{}",
        follower.ports.1
    ))
    .with_token(&test_token_role("read"));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        assert_eq!(client.batch(vec![]).await.unwrap(), 0);
        let op = omni_client::BatchOp {
            op: "set".into(),
            key: "batch:control".into(),
            value: Some("committed".into()),
        };
        assert!(client.batch(vec![op]).await.unwrap() > 0);
        assert_eq!(
            reader.quorum_get("batch:control").await.unwrap().as_deref(),
            Some("committed")
        );
        let rows = reader
            .quorum_scan("batch:control", "batch:control", Some(1))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, "committed");
        client.delete("batch:control").await.unwrap();
        assert_eq!(reader.quorum_get("batch:control").await.unwrap(), None);
    });
}

#[test]
fn cluster_failover_kill_leader_no_data_loss() {
    let nodes = boot_cluster();
    let refs: Vec<&Node> = nodes.iter().collect();

    for node in &refs {
        let refused = tcp_cmd_unauthenticated(node.tcp_port(), "GET failover:key");
        assert!(
            matches!(&refused, Ok(r) if r.contains("AUTH_REQUIRED")),
            "node {} accepted an unauthenticated command: {refused:?}",
            node.id
        );
    }
    println!("all nodes refuse unauthenticated commands");

    let deadline = Instant::now() + Duration::from_secs(30);
    let leader_idx =
        retry_until(deadline, || find_leader(&refs)).expect("no leader elected within 30s");
    let leader_id = refs[leader_idx].id;
    let leader_tcp = refs[leader_idx].tcp_port();
    println!("leader elected: node {leader_id}");

    roles_are_enforced_on_the_command_interface(leader_tcp);

    let write = tcp_cmd(leader_tcp, "SET failover:key hello-cluster");
    assert!(
        write.unwrap_or_default().starts_with("OK"),
        "leader write failed"
    );
    for node in &nodes {
        let seen = retry_until(Instant::now() + Duration::from_secs(10), || {
            matches!(tcp_cmd(node.tcp_port(), "GET failover:key"),
                     Ok(r) if r.starts_with("OK: hello-cluster"))
            .then_some(())
        });
        assert!(
            seen.is_some(),
            "node {} never saw the replicated write",
            node.id
        );
    }
    println!("write replicated to all 3 nodes");

    let follower = refs
        .iter()
        .enumerate()
        .find(|(i, _)| *i != leader_idx)
        .map(|(_, n)| *n)
        .expect("a follower exists in a 3-node cluster");
    let resp = tcp_cmd(follower.tcp_port(), "SET failover:other v").unwrap_or_default();
    assert!(
        resp.to_lowercase().contains("leader"),
        "follower accepted a write: {resp}"
    );
    println!("follower correctly rejected a write: {resp}");

    concurrent_writers_do_not_deadlock(leader_tcp, &nodes);

    let survivors: Vec<(u16, u64)> = nodes
        .iter()
        .filter(|n| n.id != leader_id)
        .map(|n| (n.tcp_port(), n.id))
        .collect();
    assert_eq!(survivors.len(), 2, "quorum must survive");
    drop(refs);

    let mut nodes = nodes;
    let leader_pos = nodes
        .iter()
        .position(|n| n.id == leader_id)
        .expect("leader in nodes");
    let mut killed = nodes.swap_remove(leader_pos);
    killed.child.kill().expect("kill leader");
    killed.child.wait().expect("reap leader");
    drop(killed);
    println!("leader node {leader_id} killed");

    let new_leader = retry_until(Instant::now() + Duration::from_secs(30), || {
        find_leader_among(&survivors)
    })
    .expect("no new leader elected within 30s after killing the leader");
    println!("new leader elected: node {}", new_leader.1);

    let read = tcp_cmd(new_leader.0, "GET failover:key").unwrap_or_default();
    assert!(
        read.starts_with("OK: hello-cluster"),
        "DATA LOSS: new leader lost failover:key (got: {read})"
    );
    let write = tcp_cmd(new_leader.0, "SET failover:post value-after-failover");
    assert!(
        write.unwrap_or_default().starts_with("OK"),
        "write on new leader failed"
    );
    let other = survivors
        .iter()
        .find(|(_, id)| *id != new_leader.1)
        .expect("other survivor");
    assert_eq!(
        tcp_cmd_role(other.0, "read", "QGET failover:post").unwrap(),
        "OK: value-after-failover"
    );
    let seen = retry_until(Instant::now() + Duration::from_secs(10), || {
        matches!(tcp_cmd(other.0, "GET failover:post"),
                 Ok(r) if r.starts_with("OK: value-after-failover"))
        .then_some(())
    });
    assert!(
        seen.is_some(),
        "post-failover write never reached the other survivor"
    );
    println!("post-failover write replicated — no data loss, cluster fully alive");
}

fn find_leader_among(nodes: &[(u16, u64)]) -> Option<(u16, u64)> {
    for (port, id) in nodes {
        if let Ok(resp) = tcp_cmd(*port, "SET __probe_after__ x")
            && resp.starts_with("OK")
        {
            return Some((*port, *id));
        }
    }
    None
}

fn boot_tls_node() -> Node {
    let (ports, ()) = with_reserved_ports(1, |_| ());
    let node = spawn_node(1, &ports, &[ports[0].4], true, (50, 150, 300));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            Instant::now() <= deadline,
            "TLS node listener never came up"
        );
        if TcpStream::connect(("127.0.0.1", node.tcp_port())).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    node
}

#[test]
fn tls_enabled_port_refuses_plaintext_commands() {
    let node = boot_tls_node();
    let mut stream =
        TcpStream::connect(("127.0.0.1", node.tcp_port())).expect("connect to TLS node");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    stream.write_all(b"PING\n").expect("send plaintext probe");

    let mut buf = [0u8; 128];
    match stream.read(&mut buf) {
        Ok(0) | Err(_) => {}
        Ok(n) => {
            let got = &buf[..n];
            assert!(
                !got.contains(&b'\n'),
                "TLS port answered a plaintext command: {:?}",
                String::from_utf8_lossy(got)
            );
        }
    }
}

#[test]
fn large_value_replicates_over_raft_peer_http_and_survives_leader_failover() {
    // Use production-default Raft timers (500/1500/3000 ms) so unoptimized debug
    // builds have headroom to serialize, transmit, and fsync a 3 MiB entry
    // without tripping an artificial 150 ms election timeout mid-RPC.
    let nodes = boot_cluster_with_timers((500, 1500, 3000));
    let refs: Vec<&Node> = nodes.iter().collect();

    let deadline = Instant::now() + Duration::from_secs(30);
    let leader_idx =
        retry_until(deadline, || find_leader(&refs)).expect("no leader elected within 30s");
    // 3 MiB exceeds Axum's 2 MiB DefaultBodyLimit and exercises the full
    // multi-process Raft peer HTTP replication path end-to-end.
    let payload_len = 3 * 1024 * 1024;
    let payload = "L".repeat(payload_len);
    let expected = format!("OK: {payload}");
    let write_cmd = format!("SET large:payload {payload}");
    let mut leader_id = refs[leader_idx].id;
    let mut last_resp = String::new();
    let write_ok = retry_until(Instant::now() + Duration::from_secs(30), || {
        let cur_idx = find_leader(&refs)?;
        leader_id = refs[cur_idx].id;
        match tcp_cmd(refs[cur_idx].tcp_port(), &write_cmd) {
            Ok(resp) if resp.starts_with("OK") => Some(()),
            Ok(resp) => {
                last_resp = resp;
                None
            }
            Err(err) => {
                last_resp = err;
                None
            }
        }
    });
    assert!(
        write_ok.is_some(),
        "3 MiB write failed across retries (last_resp={last_resp}, stderrs={:?})",
        nodes
            .iter()
            .map(|n| (n.id, stderr_excerpt(&n.dir)))
            .collect::<Vec<_>>()
    );

    for node in &nodes {
        let seen = retry_until(Instant::now() + Duration::from_secs(15), || {
            matches!(tcp_cmd(node.tcp_port(), "GET large:payload"), Ok(r) if r == expected)
                .then_some(())
        });
        assert!(
            seen.is_some(),
            "node {} failed to replicate 3 MiB payload over Raft HTTP peer RPC",
            node.id
        );
    }

    let survivors: Vec<(u16, u64)> = nodes
        .iter()
        .filter(|n| n.id != leader_id)
        .map(|n| (n.tcp_port(), n.id))
        .collect();
    drop(refs);

    let mut nodes = nodes;
    let leader_pos = nodes
        .iter()
        .position(|n| n.id == leader_id)
        .expect("leader in nodes");
    let mut killed = nodes.swap_remove(leader_pos);
    killed.child.kill().expect("kill leader");
    killed.child.wait().expect("reap leader");
    drop(killed);

    let new_leader = retry_until(Instant::now() + Duration::from_secs(30), || {
        find_leader_among(&survivors)
    })
    .expect("no new leader elected after killing leader");

    let got = tcp_cmd(new_leader.0, "GET large:payload").expect("GET on new leader");
    assert_eq!(
        got.len(),
        expected.len(),
        "3 MiB payload length mismatch after leader failover"
    );
    assert_eq!(
        got, expected,
        "3 MiB payload corrupted or lost after leader failover"
    );
}
