use std::net::{TcpListener, UdpSocket};
use std::process::Command;
use std::time::{Duration, Instant};

use omni_engine::raft_storage::OmniRaftStorage;
use openraft::{RaftLogReader, RaftStorage, Vote};

fn server(dir: &tempfile::TempDir) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_omnikv-server"));
    cmd.current_dir(dir.path())
        .env_clear()
        .env("OMNIKV_MODE", "development")
        .env("OMNIKV_MANIFEST_PATH", dir.path().join("manifest.json"))
        .env("OMNIKV_WAL_PATH", dir.path().join("wal.bin"))
        .env("OMNIKV_HTTP_ADDR", "127.0.0.1:0")
        .env("OMNIKV_QUIC_ADDR", "127.0.0.1:0")
        .env("OMNIKV_PGWIRE_ADDR", "127.0.0.1:0")
        .env("OMNIKV_TCP_ADDR", "127.0.0.1:0")
        .stdout(std::fs::File::create(dir.path().join("stdout")).unwrap())
        .stderr(std::fs::File::create(dir.path().join("stderr")).unwrap());
    cmd
}

fn expect_startup_failure(settings: &[(&str, &str)], expected: &str) {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = server(&dir);
    cmd.envs(settings.iter().copied());
    check_failure(&mut cmd, &dir, expected);
}

fn check_failure(cmd: &mut Command, dir: &tempfile::TempDir, expected: &str) {
    let mut child = cmd.spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("server kept running after {expected} failure");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = child.wait().unwrap();
    let stderr = std::fs::read_to_string(dir.path().join("stderr")).unwrap();
    let stdout = std::fs::read_to_string(dir.path().join("stdout")).unwrap();
    assert_eq!(status.code(), Some(1), "{stderr} {stdout}");
    assert!(stderr.contains(expected), "{stderr} {stdout}");
    assert!(
        !stdout.contains("OmniKV is ready") && !stdout.contains("All listeners bound"),
        "{stdout}"
    );
}

fn production_node(dir: &tempfile::TempDir, id: u64) -> Command {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    std::fs::write(&cert, identity.cert.pem()).unwrap();
    std::fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
    let mut cmd = server(dir);
    cmd.env("OMNIKV_MODE", "production")
        .env("OMNIKV_NODE_ID", id.to_string())
        .env("OMNIKV_RAFT_ADDR", "127.0.0.1:0")
        .env("OMNIKV_RAFT_ADVERTISE_ADDR", format!("node-{id}:9090"))
        .env("OMNIKV_RAFT_TLS", "true")
        .env("OMNIKV_TLS_CERT_PATH", &cert)
        .env("OMNIKV_TLS_KEY_PATH", &key)
        .env("OMNIKV_RAFT_TLS_CA_PATH", &cert)
        .env("OMNIKV_JWT_SECRET", "a".repeat(40))
        .env("OMNIKV_BOOTSTRAP_ADMIN_KEY", "b".repeat(40))
        .env("OMNIKV_RAFT_AUTH_TOKEN", "c".repeat(40));
    cmd
}

fn check_boot(cmd: &mut Command, dir: &tempfile::TempDir, message: &str) {
    let mut child = cmd.spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let log = dir.path().join("stdout");
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        if std::fs::read_to_string(&log)
            .unwrap()
            .contains("All listeners bound")
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let running = child.try_wait().unwrap().is_none();
    let _ = child.kill();
    child.wait().unwrap();
    let stdout = std::fs::read_to_string(log).unwrap();
    let stderr = std::fs::read_to_string(dir.path().join("stderr")).unwrap();
    assert!(
        running && stdout.contains(message) && stdout.contains("All listeners bound"),
        "{stderr} {stdout}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn pgwire_accept_failure_stops_the_server() {
    use rustix::process::{Pid, Resource, Rlimit, prlimit};
    let dir = tempfile::tempdir().unwrap();
    let mut child = server(&dir).spawn().unwrap();
    let log = dir.path().join("stdout");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut injected = false;
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        if std::fs::metadata(dir.path().join("stderr")).unwrap().len() > 64 * 1024 {
            break;
        }
        if !injected {
            let stdout = std::fs::read_to_string(&log).unwrap();
            if let Some(addr) = stdout.lines().find_map(|line| {
                let entry: serde_json::Value = serde_json::from_str(line).ok()?;
                entry["fields"]["pgwire_addr"]
                    .as_str()?
                    .parse::<std::net::SocketAddr>()
                    .ok()
            }) {
                let limit = Rlimit {
                    current: Some(0),
                    maximum: Some(0),
                };
                let result = prlimit(Some(Pid::from_child(&child)), Resource::Nofile, limit);
                if let Err(err) = result {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("could not limit server file descriptors: {err}");
                }
                // Wake an accept that reserved its descriptor before the limit changed.
                let _ = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(1));
                injected = true;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if child.try_wait().unwrap().is_none() {
        let _ = child.kill();
    }
    let status = child.wait().unwrap();
    let stderr = std::fs::read_to_string(dir.path().join("stderr")).unwrap();
    assert!(
        injected && status.code() == Some(1),
        "{status}: {stderr:.512}"
    );
    let emfile = format!("os error {}", rustix::io::Errno::MFILE.raw_os_error());
    assert!(
        stderr.contains("PgWire listener failed") && stderr.contains(&emfile),
        "{stderr}"
    );
}

fn raft_store(dir: &tempfile::TempDir) -> OmniRaftStorage {
    let db = omni_engine::OmniKV::open(
        dir.path().join("manifest.json").to_str().unwrap(),
        dir.path().join("wal.bin").to_str().unwrap(),
    )
    .unwrap();
    OmniRaftStorage::new(db)
}

#[tokio::test]
async fn node_one_cannot_bootstrap_over_a_saved_vote() {
    let dir = tempfile::tempdir().unwrap();
    let vote = Vote::new(2, 2);
    RaftStorage::save_vote(&mut raft_store(&dir), &vote)
        .await
        .unwrap();

    let mut node = production_node(&dir, 1);
    node.env("OMNIKV_RAFT_BOOTSTRAP_VOTERS", "node-1:9090,node-2:9090");
    let diagnostic = "Raft node 1 cannot bootstrap with a persisted vote or log but no membership";
    check_failure(&mut node, &dir, diagnostic);
    check_failure(&mut production_node(&dir, 1), &dir, diagnostic);

    let mut legacy = server(&dir);
    legacy
        .env("OMNIKV_NODE_ID", "1")
        .env("OMNIKV_RAFT_ADDR", "127.0.0.1:0")
        .env("OMNIKV_RAFT_PEERS", "node-2:9090");
    check_failure(&mut legacy, &dir, diagnostic);

    let mut store = raft_store(&dir);
    assert_eq!(
        RaftStorage::read_vote(&mut store).await.unwrap(),
        Some(vote)
    );
    assert!(store.get_log_state().await.unwrap().last_log_id.is_none());
    let (applied, membership) = store.last_applied_state().await.unwrap();
    assert!(applied.is_none() && membership.log_id().is_none());
}

#[tokio::test]
async fn node_one_preserves_a_log_without_membership() {
    let dir = tempfile::tempdir().unwrap();
    let entry = openraft::Entry {
        log_id: openraft::LogId::default(),
        payload: openraft::EntryPayload::Blank,
    };
    raft_store(&dir)
        .append_to_log([entry.clone()])
        .await
        .unwrap();

    let mut node = production_node(&dir, 1);
    node.env("OMNIKV_RAFT_BOOTSTRAP_VOTERS", "node-1:9090");
    check_failure(&mut node, &dir, "Raft node 1 cannot bootstrap");
    let mut store = raft_store(&dir);
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(entry.log_id)
    );
    assert_eq!(store.try_get_log_entries(0..1).await.unwrap(), [entry]);
    let (applied, membership) = store.last_applied_state().await.unwrap();
    assert!(applied.is_none() && membership.log_id().is_none());
}

#[tokio::test]
async fn a_saved_vote_is_not_a_bootstrap_roster() {
    let dir = tempfile::tempdir().unwrap();
    RaftStorage::save_vote(&mut raft_store(&dir), &Vote::new(2, 1))
        .await
        .unwrap();
    check_failure(
        &mut production_node(&dir, 2),
        &dir,
        "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
    );

    let mut voter = production_node(&dir, 2);
    voter.env("OMNIKV_RAFT_BOOTSTRAP_VOTERS", "node-1:9090,node-2:9090");
    check_boot(&mut voter, &dir, "Bootstrap voter awaiting replication");
    let mut learner = production_node(&dir, 2);
    learner.env("OMNIKV_RAFT_JOIN_AS_LEARNER", "true");
    check_boot(&mut learner, &dir, "Awaiting admission as a Raft learner");
}

#[test]
fn production_requires_a_roster_only_for_fresh_voters() {
    let dir = tempfile::tempdir().unwrap();
    check_failure(
        &mut production_node(&dir, 1),
        &dir,
        "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
    );
    let mut voter = production_node(&dir, 1);
    voter.env("OMNIKV_RAFT_BOOTSTRAP_VOTERS", "node-1:9090");
    check_boot(&mut voter, &dir, "Raft cluster initialized");
    check_boot(&mut production_node(&dir, 1), &dir, "Rejoining Raft");

    let dir = tempfile::tempdir().unwrap();
    let mut follower = production_node(&dir, 2);
    follower.env("OMNIKV_RAFT_PEERS", "node-1:9090,node-3:9090");
    check_failure(&mut follower, &dir, "OMNIKV_RAFT_BOOTSTRAP_VOTERS");
    let mut learner = production_node(&dir, 2);
    learner.env("OMNIKV_RAFT_JOIN_AS_LEARNER", "true");
    check_boot(&mut learner, &dir, "Awaiting admission as a Raft learner");
}

#[test]
fn development_requires_a_roster_or_explicit_learner() {
    for (id, peers) in [("5", ""), ("2", "node-1:9090"), ("1", "")] {
        expect_startup_failure(
            &[
                ("OMNIKV_NODE_ID", id),
                ("OMNIKV_RAFT_ADDR", "127.0.0.1:0"),
                ("OMNIKV_RAFT_ADVERTISE_ADDR", &format!("node-{id}:9090")),
                ("OMNIKV_RAFT_PEERS", peers),
            ],
            "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let mut learner = server(&dir);
    learner
        .env("OMNIKV_NODE_ID", "5")
        .env("OMNIKV_RAFT_ADDR", "127.0.0.1:0")
        .env("OMNIKV_RAFT_ADVERTISE_ADDR", "node-5:9090")
        .env("OMNIKV_RAFT_JOIN_AS_LEARNER", "true");
    check_boot(&mut learner, &dir, "Awaiting admission as a Raft learner");
}

#[test]
fn occupied_listeners_fail_the_process() {
    let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = tcp.local_addr().unwrap().to_string();
    for (key, name) in [
        ("OMNIKV_HTTP_ADDR", "HTTP"),
        ("OMNIKV_TCP_ADDR", "TCP"),
        ("OMNIKV_PGWIRE_ADDR", "PgWire"),
    ] {
        expect_startup_failure(&[(key, &addr)], name);
    }
    expect_startup_failure(
        &[("OMNIKV_RAFT_ADDR", &addr), ("OMNIKV_NODE_ID", "1")],
        "Raft",
    );
    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = udp.local_addr().unwrap().to_string();
    expect_startup_failure(&[("OMNIKV_QUIC_ADDR", &addr)], "QUIC");
}

#[test]
fn invalid_bootstrap_lists_cannot_shift_member_ids() {
    for (voters, peers, message) in [
        ("node-1:9090,,node-3:9090", "", "host:port"),
        ("node-1:9090,NODE-1:9090", "", "duplicate bootstrap voter"),
        ("node-1:9090,0.0.0.0:9090", "", "wildcard"),
        (
            "node-1:9090,node-2:9090",
            "node-3:9090",
            "OMNIKV_RAFT_PEERS",
        ),
    ] {
        expect_startup_failure(
            &[
                ("OMNIKV_RAFT_ADDR", "127.0.0.1:0"),
                ("OMNIKV_RAFT_ADVERTISE_ADDR", "node-1:9090"),
                ("OMNIKV_NODE_ID", "1"),
                ("OMNIKV_RAFT_BOOTSTRAP_VOTERS", voters),
                ("OMNIKV_RAFT_PEERS", peers),
            ],
            message,
        );
    }
    expect_startup_failure(
        &[
            ("OMNIKV_RAFT_ADDR", "127.0.0.1:0"),
            ("OMNIKV_RAFT_ADVERTISE_ADDR", "node-5:9090"),
            ("OMNIKV_NODE_ID", "5"),
            ("OMNIKV_RAFT_PEERS", "node-1:9090,node-2:9090"),
        ],
        "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
    );
}

#[test]
fn fresh_node_checks_its_bootstrap_identity() {
    let cases = [
        ("0", "node-1:9090", "1..=3"),
        ("5", "node-3:9090", "1..=3"),
        ("2", "node-3:9090", "node-2:9090"),
        ("1", "node-2:9090", "node-1:9090"),
    ];
    for (id, addr, expected) in cases {
        expect_startup_failure(
            &[
                ("OMNIKV_RAFT_ADDR", "127.0.0.1:0"),
                ("OMNIKV_RAFT_ADVERTISE_ADDR", addr),
                ("OMNIKV_NODE_ID", id),
                (
                    "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
                    "node-1:9090,node-2:9090,node-3:9090",
                ),
            ],
            expected,
        );
    }
}
