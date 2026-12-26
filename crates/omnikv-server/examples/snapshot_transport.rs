//! Loopback transport probe. Delays model a link, not disk installation.
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::Uri,
    response::IntoResponse,
    routing::post,
};
use omni_engine::{
    raft_impl::{OmniNode, TypeConfig},
    raft_network::{OmniNetwork, snapshot_wire},
};
use openraft::{
    network::{RPCOption, RaftNetwork, RaftNetworkFactory},
    raft::{InstallSnapshotRequest, InstallSnapshotResponse},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

struct Peer {
    size: usize,
    chunk: usize,
    rtt_ms: usize,
    mbps: usize,
    received: AtomicUsize,
    bodies: AtomicUsize,
    raw: AtomicUsize,
    json: AtomicUsize,
}

async fn receive(State(peer): State<Arc<Peer>>, uri: Uri, body: Bytes) -> impl IntoResponse {
    let req: InstallSnapshotRequest<TypeConfig> = if uri.path() == snapshot_wire::PATH {
        peer.raw.fetch_add(1, Ordering::Relaxed);
        snapshot_wire::decode_with_limit(&body, peer.chunk).unwrap()
    } else {
        peer.json.fetch_add(1, Ordering::Relaxed);
        serde_json::from_slice(&body).unwrap()
    };
    let at = peer.received.fetch_add(req.data.len(), Ordering::Relaxed);
    assert_eq!(req.offset, at as u64);
    assert_eq!(req.done, at + req.data.len() == peer.size);
    assert!(req.data.iter().all(|&b| b == b'x'));
    peer.bodies.fetch_add(body.len(), Ordering::Relaxed);
    let micros = peer.rtt_ms * 1000 + (body.len() * 8).div_ceil(peer.mbps);
    tokio::time::sleep(Duration::from_micros(micros as u64)).await;
    (
        [
            (snapshot_wire::HEADER, snapshot_wire::VERSION.to_string()),
            (snapshot_wire::LIMIT_HEADER, peer.chunk.to_string()),
        ],
        Json(InstallSnapshotResponse { vote: req.vote }),
    )
}

#[tokio::main]
async fn main() {
    let args: Vec<usize> = std::env::args()
        .skip(1)
        .map(|s| s.parse().unwrap())
        .collect();
    let &[mib, kib, rtt_ms, mbps] = args.as_slice() else {
        panic!("expected MiB KiB RTT_ms Mbit_per_s");
    };
    assert!((1..=1024).contains(&mib) && (64..=4096).contains(&kib));
    assert!(rtt_ms <= 1000 && mbps > 0);
    let size = mib * 1024 * 1024;
    let chunk = kib * 1024;
    let peer = Arc::new(Peer {
        size,
        chunk,
        rtt_ms,
        mbps,
        received: AtomicUsize::default(),
        bodies: AtomicUsize::default(),
        raw: AtomicUsize::default(),
        json: AtomicUsize::default(),
    });
    let app = Router::new()
        .route("/raft/snapshot", post(receive))
        .route(snapshot_wire::PATH, post(receive))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(Arc::clone(&peer));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = OmniNode::new(socket.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    let mut net = OmniNetwork::default().new_client(2, &target).await;
    let start = Instant::now();
    for offset in (0..size).step_by(chunk) {
        let len = (size - offset).min(chunk);
        let req = InstallSnapshotRequest {
            vote: openraft::Vote::new_committed(1, 1),
            meta: openraft::SnapshotMeta::default(),
            offset: offset as u64,
            done: offset + len == size,
            data: vec![b'x'; len],
        };
        let option = RPCOption::new(Duration::from_secs(5));
        tokio::time::timeout(option.hard_ttl(), net.install_snapshot(req, option))
            .await
            .unwrap()
            .unwrap();
    }
    let elapsed = start.elapsed().as_secs_f64();
    assert_eq!(peer.received.load(Ordering::Relaxed), size);
    let json = peer.json.load(Ordering::Relaxed);
    let raw = peer.raw.load(Ordering::Relaxed);
    assert_eq!(json, 1);
    assert_eq!(
        raw + json,
        size.div_ceil(chunk) + usize::from(chunk > snapshot_wire::CHUNK_BYTES)
    );
    println!(
        "{mib},{kib},{rtt_ms},{mbps},{json},{raw},{},{elapsed:.4}",
        peer.bodies.load(Ordering::Relaxed)
    );
    server.abort();
}
