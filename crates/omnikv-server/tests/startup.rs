use std::net::{TcpListener, UdpSocket};
use std::process::Command;
use std::time::{Duration, Instant};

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

#[test]
fn a_saved_vote_is_not_a_bootstrap_roster() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = omni_engine::OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();
        let mut store = omni_engine::raft_storage::OmniRaftStorage::new(db);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(openraft::RaftStorage::save_vote(
            &mut store,
            &openraft::Vote::new(2, 1),
        ))
        .unwrap();
    }
    check_failure(
        &mut production_node(&dir, 2),
        &dir,
        "OMNIKV_RAFT_BOOTSTRAP_VOTERS",
    );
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
        "1..=3",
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
