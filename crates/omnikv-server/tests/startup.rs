use std::net::{TcpListener, UdpSocket};
use std::process::Command;
use std::time::{Duration, Instant};

fn expect_startup_failure(settings: &[(&str, &str)], expected: &str) {
    let dir = tempfile::tempdir().unwrap();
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
        .envs(settings.iter().copied())
        .stdout(std::fs::File::create(dir.path().join("stdout")).unwrap())
        .stderr(std::fs::File::create(dir.path().join("stderr")).unwrap());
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
