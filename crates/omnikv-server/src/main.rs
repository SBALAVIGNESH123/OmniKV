//! OmniKV — Embeddable + Distributed KV Engine
//!
//! Production binary that starts:
//! 1. HTTP/1.1 + HTTP/2 REST API (Axum + axum-server with ALPN TLS)
//! 2. QUIC/HTTP3 binary protocol (Quinn)
//! 3. PostgreSQL wire protocol v3 (PgWire)
//! 4. Prometheus metrics on /metrics

#![expect(
    dead_code,
    unused_mut,
    reason = "The server crate keeps staged QUIC client helpers that are built in CI before every protocol surface is enabled by the binary."
)]
#![expect(
    clippy::doc_markdown,
    clippy::ignored_unit_patterns,
    clippy::manual_let_else,
    clippy::missing_const_for_fn,
    clippy::option_if_let_else,
    clippy::single_match_else,
    clippy::trait_duplication_in_bounds,
    clippy::uninlined_format_args,
    reason = "Strict clippy lint groups are enabled. These server style findings are documented legacy debt while protocol hardening work continues."
)]

mod api;
mod auth;
mod https;
mod point_read;
mod quic_server;
mod raft_node;
mod raft_routes;
mod scan_budget;
mod tls;

use axum::body::Bytes;
use scan_budget::ScanBudget;
use std::sync::Arc;

use omni_engine::{OmniKV, config::ServerConfig, hardening::RateLimiter};

fn print_banner(cfg: &ServerConfig, cluster_mode: Option<u64>) {
    let dist_line = match cluster_mode {
        Some(node_id) => format!("Raft cluster (node {node_id})"),
        None => "Single-node".to_string(),
    };
    let feature_line = format!("Embeddable · Transactional KV · {dist_line}");
    println!();
    println!("  ╔════════════════════════════════════════════════════╗");
    println!(
        "  ║        ⚡ OmniKV v{}                       ║",
        env!("CARGO_PKG_VERSION")
    );
    println!("  ║  {feature_line:<48}      ║");
    println!("  ╠════════════════════════════════════════════════════╣");
    println!(
        "  ║  HTTP/1.1 + HTTP/2 (TLS)  → {}           ║",
        cfg.http_addr
    );
    println!(
        "  ║  QUIC/HTTP3 (binary)      → {}           ║",
        cfg.quic_addr
    );
    println!(
        "  ║  PostgreSQL Wire Protocol → {}           ║",
        cfg.pgwire_addr
    );
    println!(
        "  ║  TCP Command ({}) → {}           ║",
        if cfg.tcp_tls {
            "TLS 1.3"
        } else {
            // Validation allows this only on loopback, for telnet
            // debugging; the banner names what that costs.
            "PLAINTEXT — token in cleartext"
        },
        cfg.tcp_addr
    );
    println!("  ╠════════════════════════════════════════════════════╣");
    println!("  ║  Storage · SQL · wire protocols built from scratch ║");
    println!("  ║  Consensus: openraft (Raft)                         ║");
    println!("  ╚════════════════════════════════════════════════════╝");
    println!();
}

fn start_storage_maintenance(
    db: &Arc<OmniKV>,
    cfg: &ServerConfig,
) -> Result<std::thread::JoinHandle<()>, omni_engine::OmniError> {
    db.set_compaction_policy(cfg.storage.compaction_policy())?;
    Ok(db.start_background_compaction(
        cfg.storage.compaction_check_interval_ms,
        cfg.storage.memtable_flush_threshold,
    ))
}

fn log_database_opened(db: &OmniKV, cfg: &ServerConfig) {
    tracing::info!(
        seq = db.get_seq(),
        sstables = db.sstable_count(),
        l0_compaction_trigger = cfg.storage.l0_compaction_trigger,
        l1_compaction_trigger = cfg.storage.l1_compaction_trigger,
        l0_write_stall_threshold = cfg.storage.l0_write_stall_threshold,
        "Database opened"
    );
}

fn install_rustls_crypto_provider() {
    match rustls::crypto::ring::default_provider().install_default() {
        Ok(()) => {}
        Err(_) => {
            tracing::debug!("rustls crypto provider was already installed");
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize structured logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,omni_engine=debug".parse().unwrap()),
        )
        .json()
        .init();

    install_rustls_crypto_provider();

    // Load the single authoritative server runtime config.
    //
    // Precedence is: defaults < config file < environment variables.
    // `--config <path>` selects the config file ahead of OMNIKV_CONFIG /
    // legacy OMNI_CONFIG. Production mode then fails closed on invalid or
    // unsafe settings.
    let cfg = ServerConfig::load_server_from_args(std::env::args().skip(1))?;
    tracing::info!(
        mode = ?cfg.mode,
        http_addr = %cfg.http_addr,
        manifest = %cfg.storage.manifest_path,
        "Configuration loaded"
    );

    // Clone paths before opening so they remain available for AppState.
    let manifest_path = cfg.storage.manifest_path.clone();
    let wal_path = cfg.storage.wal_path.clone();

    // TLS first: a bad certificate should fail before the database locks
    // its files.
    let server_tls = tls::resolve_server_tls(&cfg)?;
    tls::log_tls_posture(&server_tls.posture);

    // Open the database using configured paths.
    let db = OmniKV::open(&manifest_path, &wal_path)?;
    let _compaction_handle = start_storage_maintenance(&db, &cfg)?;
    log_database_opened(&db, &cfg);

    let rate_limiter = Arc::new(RateLimiter::new(
        cfg.rate_limit_per_sec,
        cfg.rate_limit_burst,
        cfg.rate_limit_max_users,
    ));
    tracing::info!(
        rate_limit_per_sec = cfg.rate_limit_per_sec,
        rate_limit_burst = cfg.rate_limit_burst,
        rate_limit_max_users = cfg.rate_limit_max_users,
        "Shared protocol rate limiter configured"
    );

    // Reserve every client socket before initializing a fresh cluster.
    let listeners =
        ClientListeners::bind(db.clone(), &cfg, rate_limiter.clone(), &server_tls).await?;
    let raft_tls = if cfg.raft.node_id.is_some() && cfg.raft.tls {
        let ca = cfg
            .raft
            .tls_ca_path
            .as_deref()
            .map(std::fs::read)
            .transpose()?;
        Some(raft_node::raft_server_tls_config(
            server_tls,
            ca.as_deref(),
        )?)
    } else {
        None
    };
    let cluster = raft_node::boot_cluster_node(&cfg, &db)?;
    print_banner(&cfg, cfg.raft.node_id);
    let scans = ScanBudget::with_memory(cfg.max_in_flight_scans, cfg.scan_memory_mib);
    let app_state = api::AppState {
        scans: scans.clone(),
        db: db.clone(),
        jwt_secret: cfg.jwt_secret.clone(),
        bootstrap_admin_key: cfg.bootstrap_admin_key.clone(),
        manifest_path,
        wal_path,
        backup_dir: cfg.storage.backup_dir.clone(),
        rate_limiter: rate_limiter.clone(),
        cluster_gateway: cluster.as_ref().map(|c| c.gateway.clone()),
        cluster_node_id: cfg.raft.node_id,
        cluster_address: cluster.as_ref().map(|node| node.advertise_addr.clone()),
        read_lag_entries: cluster.as_ref().map_or(0, |node| node.read_lag_entries),
    };

    let router = api::build_router(app_state);
    let http_addr = listeners.http.local_addr()?;
    let tcp_addr = listeners.tcp.local_addr()?;
    let http = axum_server::from_tcp_rustls(listeners.http, listeners.http_tls)
        .map_err(|err| format!("HTTP listener: {err}"))?
        .map(|tls| tls.acceptor(https::ScanAcceptor));
    let raft = cluster.map(|node| {
        let handle = node.gateway.consensus_handle.clone();
        handle.spawn(raft_node::serve_raft_rpc(node, raft_tls))
    });
    let pgwire_addr = listeners.pgwire_socket.local_addr()?;
    let pgwire = start_pgwire(listeners.pgwire, listeners.pgwire_socket)?;
    let http = tokio::spawn(async move {
        http.serve(router.into_make_service_with_connect_info::<std::net::SocketAddr>())
            .await
    });
    let tcp = tokio::spawn(run_tcp_server(
        db.clone(),
        listeners.tcp,
        cfg.jwt_secret.clone(),
        rate_limiter.clone(),
        listeners.tcp_tls,
        scans,
    ));
    let quic = tokio::spawn(async move {
        quic_server::run_quic_server(listeners.quic, db, cfg.jwt_secret, rate_limiter).await;
        Ok(())
    });
    tracing::info!(%http_addr, %tcp_addr, %pgwire_addr, "All listeners bound");
    let failure = supervise(http, tcp, quic, pgwire, raft).await;
    tracing::error!(%failure, "Listener stopped");
    Err(failure.into())
}

type ListenerTask = tokio::task::JoinHandle<std::io::Result<()>>;
type PgWireResult = tokio::sync::oneshot::Receiver<std::io::Result<()>>;

async fn supervise(
    http: ListenerTask,
    tcp: ListenerTask,
    quic: ListenerTask,
    pgwire: PgWireResult,
    raft: Option<ListenerTask>,
) -> std::io::Error {
    tokio::select! {
        err = listener_exit("HTTP", http) => err,
        err = listener_exit("TCP", tcp) => err,
        err = listener_exit("QUIC", quic) => err,
        err = listener_exit("PgWire", pgwire) => err,
        err = async {
            if let Some(task) = raft {
                listener_exit("Raft", task).await
            } else {
                std::future::pending().await
            }
        } => err,
    }
}

async fn listener_exit<E: std::fmt::Display>(
    name: &str,
    task: impl std::future::Future<Output = Result<std::io::Result<()>, E>>,
) -> std::io::Error {
    match task.await {
        Ok(Ok(())) => std::io::Error::other(format!("{name} listener returned unexpectedly")),
        Ok(Err(err)) => std::io::Error::new(err.kind(), format!("{name} listener failed: {err}")),
        Err(err) => std::io::Error::other(format!("{name} listener task failed: {err}")),
    }
}

fn start_pgwire(
    server: omni_engine::pgwire::PgWireServer,
    socket: std::net::TcpListener,
) -> std::io::Result<PgWireResult> {
    // Tokio waits for blocking tasks on shutdown. This accept loop needs its own thread.
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("pgwire".into())
        .spawn(move || {
            let _ = tx.send(server.serve(socket));
        })
        .map_err(|err| std::io::Error::new(err.kind(), format!("PgWire thread: {err}")))?;
    Ok(rx)
}

struct ClientListeners {
    http: std::net::TcpListener,
    http_tls: axum_server::tls_rustls::RustlsConfig,
    quic: quinn::Endpoint,
    pgwire: omni_engine::pgwire::PgWireServer,
    pgwire_socket: std::net::TcpListener,
    tcp: tokio::net::TcpListener,
    tcp_tls: Option<tokio_rustls::TlsAcceptor>,
}

impl ClientListeners {
    async fn bind(
        db: Arc<OmniKV>,
        cfg: &ServerConfig,
        rate_limiter: Arc<RateLimiter>,
        tls: &tls::ServerTls,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let http_tls = axum_server::tls_rustls::RustlsConfig::from_der(
            tls.certs.iter().map(|c| c.as_ref().to_vec()).collect(),
            tls.key.secret_der().to_vec(),
        )
        .await?;
        let pgwire_tls = if cfg.pgwire_tls {
            let material = tls.for_next_listener();
            Some(quic_server::pgwire_tls_config(
                material.certs,
                material.key,
            )?)
        } else {
            None
        };
        let pgwire = omni_engine::pgwire::PgWireServer::with_rate_limiter(
            db,
            &cfg.pgwire_addr,
            rate_limiter,
        )
        .with_tls_config(pgwire_tls);
        pgwire.validate_security_policy()?;
        let tcp_tls = if cfg.tcp_tls {
            let material = tls.for_next_listener();
            Some(quic_server::build_tcp_tls_acceptor(
                material.certs,
                material.key,
            )?)
        } else {
            None
        };
        let bind = |name: &str, addr: &str| {
            std::net::TcpListener::bind(addr).map_err(|err| format!("{name} bind {addr}: {err}"))
        };
        let http = bind("HTTP", &cfg.http_addr)?;
        http.set_nonblocking(true)?;
        let pgwire_socket = bind("PgWire", &cfg.pgwire_addr)?;
        let tcp = tokio::net::TcpListener::bind(&cfg.tcp_addr)
            .await
            .map_err(|err| format!("TCP bind {}: {err}", cfg.tcp_addr))?;
        let material = tls.for_next_listener();
        let quic =
            quic_server::create_server_endpoint(&cfg.quic_addr, material.certs, material.key)
                .map_err(|err| format!("QUIC listener {}: {err}", cfg.quic_addr))?;
        Ok(Self {
            http,
            http_tls,
            quic,
            pgwire,
            pgwire_socket,
            tcp,
            tcp_tls,
        })
    }
}

/// Upper bound on one buffered command line. Sits above `max_value_size`
/// (10 MiB) so a legitimate single-line SET still fits; beyond it the
/// connection is dropped rather than absorbing unbounded memory per peer.
const MAX_TCP_LINE: usize = 12 * 1024 * 1024;

const TCP_SCAN_LIMIT: usize = 50;
const MAX_SCAN_RESPONSE_BYTES: usize = omni_engine::config::SCAN_REPLY_MIB as usize * 1024 * 1024;

/// Failed AUTH attempts tolerated on one connection before it is dropped.
/// Slows token grinding on a publicly bound interface; a legitimate client
/// that authenticates never reaches it.
const MAX_TCP_AUTH_FAILURES: u32 = 5;

/// Failed AUTH attempts tolerated from one peer address within
/// [`TCP_AUTH_FAILURE_WINDOW`] before that address is refused outright.
/// The per-connection limit above is trivially reset by reconnecting, so
/// without a per-peer budget a grinding client gets five fresh guesses
/// per TCP handshake.
const MAX_TCP_PEER_AUTH_FAILURES: u32 = 25;

/// How long a peer's AUTH failures are counted before its budget resets.
const TCP_AUTH_FAILURE_WINDOW: std::time::Duration = std::time::Duration::from_secs(60);

/// Upper bound on simultaneous TCP sessions. Each one can buffer up to
/// [`MAX_TCP_LINE`] before it authenticates, so an unbounded accept loop
/// lets a farm of unauthenticated peers reserve a bounded-but-large
/// chunk of memory each. This caps the aggregate at a level that serves
/// every realistic debugging workload.
const MAX_TCP_SESSIONS: usize = 256;

const MAX_CLUSTERED_TCP_WRITES: usize = 16;

struct TcpLimits {
    rate: Arc<RateLimiter>,
    scans: ScanBudget,
    writes: tokio::sync::Semaphore,
}

impl TcpLimits {
    fn new(rate: Arc<RateLimiter>, scans: ScanBudget) -> Self {
        Self {
            rate,
            scans,
            writes: tokio::sync::Semaphore::new(MAX_CLUSTERED_TCP_WRITES),
        }
    }
}

/// How long a session may remain unauthenticated. Permits are bounded,
/// so a session holding one forever is a denial-of-service vector: 256
/// idle strangers would drain the pool and the accept loop would stop
/// serving real clients. AUTH is a single round trip for a legitimate
/// client, so this is generous for a machine and firm for a loiterer.
const TCP_AUTH_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// How long an authenticated session may idle between reads. Deliberately
/// generous — the interface is a debugging tool, and an operator's
/// telnet session should not be cut for thinking — but still finite, so
/// a forgotten terminal cannot squat on a permit indefinitely. It resets
/// on any received bytes, so a slow-but-working client is never cut.
const TCP_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

const TCP_REPLY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
const TCP_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a session may accumulate one incomplete command line, counting
/// from the first byte of that line. The idle timeout alone does not bound
/// this: a peer that dribbles one byte every few minutes is never idle by
/// that measure, yet never finishes a line, holding its permit for as long
/// as it keeps dribbling. This is the absolute backstop for that case —
/// generous enough for a large legitimate value over a slow link, firm
/// enough that a stalled permit comes back to the pool.
const TCP_LINE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(600);

/// Simple TCP command interface for telnet/debugging.
///
/// # Authentication
/// Every command other than `AUTH` and `QUIT` is rejected with
/// `ERR AUTH_REQUIRED` until the connection authenticates:
///
/// ```text
/// AUTH <jwt-token>
/// OK: authenticated as <subject>
/// GET some-key
/// OK: <value>
/// ```
///
/// The token is the same JWT the REST and QUIC paths accept (`sub` +
/// `role` + expiry, HS256-signed with the configured secret), verified
/// through [`crate::auth::verify_token`]. This closes the hole where the
/// interface granted unauthenticated full read/write to anyone who could
/// reach the port, bypassing the auth layer guarding every other protocol.
/// Like the QUIC listener, a connection to a node with no secret configured
/// cannot authenticate at all (`ERR AUTH_NOT_CONFIGURED`) — bind loopback
/// and configure a secret, or leave the interface off. Authenticated
/// commands share the QUIC path's per-identity rate limiter, and a session
/// that fails `AUTH` five times is dropped (`ERR TOO_MANY_FAILURES`) to slow
/// token grinding. Error replies are sanitized: engine internals never reach
/// the client (see [`tcp_err_response`]).
///
/// Commands are framed on newlines, so a client may pipeline several
/// commands per segment; lines above [`MAX_TCP_LINE`] are rejected and the
/// connection closed.
///
/// The handshake is bounded by [`TCP_AUTH_DEADLINE`]: a peer that opens a
/// connection and never sends a ClientHello holds a session permit for the
/// same reason an unauthenticated session does, and the permit pool is
/// what keeps the interface available to real clients.
async fn tcp_tls_handshake(
    acceptor: &tokio_rustls::TlsAcceptor,
    socket: tokio::net::TcpStream,
    peer: std::net::SocketAddr,
) -> Option<tokio_rustls::server::TlsStream<tokio::net::TcpStream>> {
    match tokio::time::timeout(TCP_AUTH_DEADLINE, acceptor.accept(socket)).await {
        Ok(Ok(tls)) => Some(tls),
        Ok(Err(e)) => {
            tracing::debug!(peer = %peer, "TCP TLS handshake failed: {e}");
            None
        }
        Err(_) => {
            tracing::warn!(
                peer = %peer,
                "dropping TCP session: TLS handshake exceeded the auth deadline"
            );
            None
        }
    }
}

async fn run_tcp_server(
    db: Arc<OmniKV>,
    listener: tokio::net::TcpListener,
    jwt_secret: String,
    rate_limiter: Arc<RateLimiter>,
    acceptor: Option<tokio_rustls::TlsAcceptor>,
    scans: ScanBudget,
) -> std::io::Result<()> {
    let addr = listener.local_addr()?;
    match &acceptor {
        Some(_) => tracing::info!("TCP command interface on {addr} (TLS 1.3)"),
        None => tracing::warn!(
            "TCP command interface on {addr} (PLAINTEXT — the JWT crosses the wire unencrypted; \
             loopback only"
        ),
    }

    // Bound concurrent sessions. Each one can buffer up to MAX_TCP_LINE
    // before authenticating, so without a ceiling the memory an
    // unauthenticated peer farm can reserve grows with the connection
    // count. Acquiring before spawn (rather than inside the task) makes a
    // saturated interface apply backpressure to the accept loop: a peer
    // that arrives when every permit is out waits, and is served when a
    // session ends, instead of adding to the pile.
    let session_limit = Arc::new(tokio::sync::Semaphore::new(MAX_TCP_SESSIONS));
    let limits = Arc::new(TcpLimits::new(rate_limiter, scans));
    let auth_failures = Arc::new(TcpAuthFailures::new());

    loop {
        let (socket, peer) = listener.accept().await?;
        let permit = match session_limit.clone().acquire_owned().await {
            Ok(permit) => permit,
            // Only reachable at shutdown, when the semaphore is closed.
            Err(_) => break,
        };
        // Clone before the move closure: `db.clone()` inside an
        // `async move` captures `db` itself, and the accept loop would
        // move it on the first iteration.
        let db = db.clone();
        let jwt_secret = jwt_secret.clone();
        let limits = limits.clone();
        let auth_tracker = auth_failures.clone();
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            // Held for the session: released on drop, when the task ends.
            let _permit = permit;
            if let Some(acceptor) = acceptor {
                // A peer that connects and never sends a ClientHello would
                // otherwise hold this permit until the idle timeout; 256 of
                // them exhaust every session slot while the accept loop
                // blocks real clients.
                if let Some(tls) = tcp_tls_handshake(&acceptor, socket, peer).await {
                    handle_tcp_connection(tls, peer, db, jwt_secret, limits, auth_tracker).await;
                }
            } else {
                handle_tcp_connection(socket, peer, db, jwt_secret, limits, auth_tracker).await;
            }
        });
    }
    Ok(())
}

/// Failed `AUTH` attempts by peer address, so a client cannot reset its
/// budget by reconnecting. Entries are counts over a rolling window (see
/// [`TCP_AUTH_FAILURE_WINDOW`]); an address that burns through
/// [`MAX_TCP_PEER_AUTH_FAILURES`] inside one is refused until the window
/// closes. Lock contention is negligible — the map is touched only on the
/// AUTH failure path, which the rate limiter already made the slow path.
struct TcpAuthFailures {
    by_peer:
        std::sync::Mutex<std::collections::HashMap<std::net::IpAddr, (u32, std::time::Instant)>>,
}

impl TcpAuthFailures {
    fn new() -> Self {
        Self {
            by_peer: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// Whether this address is currently over its AUTH budget. Failure to
    /// take the lock fails open rather than dropping a legitimate client
    /// because bookkeeping is wedged.
    fn is_banned(&self, peer: &std::net::IpAddr) -> bool {
        let Ok(by_peer) = self.by_peer.lock() else {
            return false;
        };
        match by_peer.get(peer) {
            Some((count, first_at)) => {
                *count >= MAX_TCP_PEER_AUTH_FAILURES && first_at.elapsed() < TCP_AUTH_FAILURE_WINDOW
            }
            None => false,
        }
    }

    /// Record one failure and return the address's count within the
    /// current window. The window starts at the first failure and does not
    /// slide per attempt, so a slow grind over minutes does not evade it.
    fn record(&self, peer: std::net::IpAddr) -> u32 {
        let Ok(mut by_peer) = self.by_peer.lock() else {
            return 0;
        };
        // Prune when the map grows, so a rotating farm of source
        // addresses cannot make bookkeeping unbounded.
        if by_peer.len() > 4096 {
            by_peer.retain(|_, (_, first_at)| first_at.elapsed() < TCP_AUTH_FAILURE_WINDOW);
        }
        let entry = by_peer
            .entry(peer)
            .or_insert_with(|| (0, std::time::Instant::now()));
        if entry.1.elapsed() >= TCP_AUTH_FAILURE_WINDOW {
            *entry = (1, std::time::Instant::now());
            1
        } else {
            entry.0 += 1;
            entry.0
        }
    }

    /// A successful AUTH clears the address's budget: the client proved
    /// who it is, and stale failures from before should not follow a
    /// legitimate session around.
    fn clear(&self, peer: &std::net::IpAddr) {
        if let Ok(mut by_peer) = self.by_peer.lock() {
            by_peer.remove(peer);
        }
    }

    /// Test-only: force every peer's window closed, so the reset branch
    /// can be exercised without waiting out a real minute.
    #[cfg(test)]
    fn expire_all(&self) {
        if let Ok(mut by_peer) = self.by_peer.lock() {
            // checked_sub: a monotonic-clock skew can make now < window,
            // and panicking test bookkeeping for it is not worth it.
            let expired = std::time::Instant::now()
                .checked_sub(TCP_AUTH_FAILURE_WINDOW + std::time::Duration::from_secs(1))
                .unwrap_or_else(std::time::Instant::now);
            for (_, first_at) in by_peer.values_mut() {
                *first_at = expired;
            }
        }
    }
}

/// One authenticated client session. See [`run_tcp_server`] for the
/// protocol's security model; this is the per-connection state machine.
async fn handle_tcp_connection<S>(
    socket: S,
    peer: std::net::SocketAddr,
    db: Arc<OmniKV>,
    jwt_secret: String,
    limits: Arc<TcpLimits>,
    auth_tracker: Arc<TcpAuthFailures>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    use tokio::io::AsyncWriteExt;

    let mut socket = socket;
    let (read_half, mut write_half) = tokio::io::split(&mut socket);
    let mut reader = tokio::io::BufReader::new(read_half);
    handle_tcp_session(
        &mut reader,
        &mut write_half,
        peer,
        db,
        jwt_secret,
        limits,
        auth_tracker,
    )
    .await;
    // The session ends on the server's terms, not the peer's: half-closing
    // the write side first lets a client that was mid-write land its
    // segment, instead of taking a reset off a socket closed with bytes
    // still unread.
    let _ = tokio::time::timeout(TCP_SHUTDOWN_TIMEOUT, write_half.shutdown()).await;
}

/// One authenticated client session. See [`run_tcp_server`] for the
/// protocol's security model; this is the per-connection state machine.
async fn handle_tcp_session<R, W>(
    reader: &mut tokio::io::BufReader<R>,
    write_half: &mut W,
    peer: std::net::SocketAddr,
    db: Arc<OmniKV>,
    jwt_secret: String,
    limits: Arc<TcpLimits>,
    auth_tracker: Arc<TcpAuthFailures>,
) where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;

    // An address that already burned its AUTH budget does not get another
    // session — checking at entry is what makes the per-peer budget mean
    // something, since the per-connection counter resets on reconnect.
    if auth_tracker.is_banned(&peer.ip()) {
        tracing::warn!(peer = %peer, "refusing TCP session: peer is over its AUTH failure budget");
        let _ = write_half.write_all(b"ERR TOO_MANY_FAILURES\n").await;
        return;
    }

    // A connection is unauthenticated until a valid AUTH lands.
    // Every data command before then is refused, so an open port
    // never doubles as an open database.
    let mut authenticated = false;
    let mut identity = String::new();
    let mut session_role = String::new();
    let mut auth_failures = 0u32;

    // The session gets a bounded window to authenticate (a permit is
    // held the whole time, and the pool is finite). Once authenticated,
    // the much longer idle timeout governs. Both keep a parked peer from
    // squatting on a permit that a real client is waiting for.
    let auth_deadline = tokio::time::Instant::now() + TCP_AUTH_DEADLINE;

    // Holds partial input between reads: a client may pipeline several
    // commands in one segment, and a single command may straddle a read
    // boundary. Both cases need the leftover preserved, not discarded.
    let mut buffer = Vec::with_capacity(512);
    let mut chunk = [0u8; 8192];
    // How many leading bytes are already known to be newline-free, so a
    // scan covers only what the last read appended — linear, not
    // quadratic, as a single line grows toward the cap.
    let mut scanned = 0usize;
    // Two clocks, because they protect against different things:
    // - `idle_deadline` resets whenever any bytes arrive, so a slow but
    //   working client is never cut.
    // - `line_deadline` is an absolute backstop on accumulating one
    //   incomplete line, so a peer dribbling a byte every few minutes —
    //   active by the idle measure, but never finishing a line — cannot
    //   hold its permit indefinitely.
    let mut idle_deadline = tokio::time::Instant::now() + TCP_IDLE_TIMEOUT;
    let mut line_deadline = tokio::time::Instant::now() + TCP_LINE_DEADLINE;

    loop {
        // Read until a complete line is buffered. Three bounds apply, and
        // each protects something different: the length cap stops a
        // newline-free peer growing the buffer toward OOM (CWE-400), the
        // auth deadline bounds a loitering stranger, and the idle/line
        // clocks stop a parked or dribbling peer holding a permit forever
        // — the pool is finite, and 256 such sessions would drain it.
        // Unauthenticated, the auth deadline governs and the idle clock
        // does not: no partial command is worth waiting past AUTH for.
        let absolute = if authenticated {
            line_deadline
        } else {
            auth_deadline
        };
        match read_bounded_line(
            &mut *reader,
            &mut buffer,
            &mut chunk,
            &mut scanned,
            &mut idle_deadline,
            absolute,
        )
        .await
        {
            LineRead::Ready => {}
            LineRead::Closed => return,
            LineRead::Timeout => {
                write_timeout_reply(&mut *write_half, authenticated, peer).await;
                return;
            }
            LineRead::TooLong => {
                let _ = write_half.write_all(b"ERROR: LINE_TOO_LONG\n").await;
                return;
            }
        }

        // Peel exactly one line; the rest stays buffered for next pass.
        let Some(request) = peel_line(&mut buffer, &mut scanned, &mut line_deadline) else {
            // A completed line resets the idle clock too: the client just
            // proved it is present, even if the line was empty.
            idle_deadline = tokio::time::Instant::now() + TCP_IDLE_TIMEOUT;
            continue;
        };
        idle_deadline = tokio::time::Instant::now() + TCP_IDLE_TIMEOUT;

        let mut parts = request.splitn(3, char::is_whitespace);
        let cmd = parts.next().unwrap_or("");
        // Normalize once: the gate and the dispatch both match on the
        // uppercase form, so a client's casing cannot route around the
        // role check into a command that the raw form happens not to
        // require a role for.
        let cmd = cmd.to_uppercase();

        let response: Bytes = match cmd.as_str() {
            "AUTH" => {
                match handle_tcp_auth_outcome(
                    &mut parts,
                    &jwt_secret,
                    peer,
                    &auth_tracker,
                    &mut auth_failures,
                    &mut *write_half,
                )
                .await
                {
                    // The peer went over budget: the session is already
                    // closed and the reply already sent.
                    AuthResolution::Dropped => return,
                    AuthResolution::Reply(reply) => reply.into(),
                    AuthResolution::Accepted {
                        subject,
                        role,
                        reply,
                    } => {
                        authenticated = true;
                        identity = format!("tcp:user:{subject}");
                        session_role = role;
                        reply.into()
                    }
                }
            }
            "QUIT" | "EXIT" => {
                let _ = write_reply(&mut *write_half, b"Goodbye.\n").await;
                return;
            }
            // Everything else requires an authenticated session.
            _ if !authenticated => Bytes::from_static(b"ERR AUTH_REQUIRED\n"),
            _ => {
                run_authenticated_command(&cmd, &mut parts, &db, &identity, &session_role, &limits)
                    .await
            }
        };

        if !write_reply(&mut *write_half, &response).await {
            return;
        }
    }
}

/// Write a reply and flush it. Without the flush, rustls keeps the record
/// buffered and a request/response client waits forever for its answer.
async fn write_reply<W>(write_half: &mut W, reply: &[u8]) -> bool
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    tokio::time::timeout(TCP_REPLY_TIMEOUT, async {
        write_half.write_all(reply).await?;
        write_half.flush().await
    })
    .await
    .is_ok_and(|result| result.is_ok())
}

/// What an AUTH attempt resolved to: the session was dropped over its
/// failure budget, a reply was owed (accepted or a routine rejection), or
/// the token verified and the session is now authenticated.
enum AuthResolution {
    /// Over the failure budget: the session is closed and the reply
    /// already written, so the caller stops rather than sends another.
    Dropped,
    /// A reply to send, with the session's auth state unchanged — a
    /// routine rejection or an unconfigured secret.
    Reply(String),
    /// The token verified; the caller records the identity and role.
    Accepted {
        subject: String,
        role: String,
        reply: String,
    },
}

/// Handle one AUTH attempt and its bookkeeping: the failure counters, the
/// per-peer budget, and the reply. Only a verified token authenticates —
/// a rejection replies but leaves the session unauthenticated, so a
/// failed AUTH never grants access by accident.
async fn handle_tcp_auth_outcome(
    parts: &mut std::str::SplitN<'_, impl Fn(char) -> bool>,
    jwt_secret: &str,
    peer: std::net::SocketAddr,
    auth_tracker: &Arc<TcpAuthFailures>,
    auth_failures: &mut u32,
    write_half: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> AuthResolution {
    use tokio::io::AsyncWriteExt;
    match handle_tcp_auth(parts, jwt_secret, peer) {
        AuthOutcome::Accepted { subject, role } => {
            // The client proved who it is; forget any failures it
            // accumulated getting here.
            auth_tracker.clear(&peer.ip());
            AuthResolution::Accepted {
                reply: format!("OK: authenticated as {subject}\n"),
                subject,
                role,
            }
        }
        AuthOutcome::Rejected { message } => {
            *auth_failures += 1;
            // The per-connection limit drops a grinding session fast; the
            // per-peer limit is what stops it from reconnecting for five
            // more guesses.
            let peer_count = auth_tracker.record(peer.ip());
            if *auth_failures >= MAX_TCP_AUTH_FAILURES || peer_count >= MAX_TCP_PEER_AUTH_FAILURES {
                tracing::warn!(
                    peer = %peer,
                    connection_failures = *auth_failures,
                    peer_failures = peer_count,
                    "dropping TCP session after failed AUTH"
                );
                let _ = write_half.write_all(b"ERR TOO_MANY_FAILURES\n").await;
                return AuthResolution::Dropped;
            }
            AuthResolution::Reply(message)
        }
        AuthOutcome::Unconfigured => AuthResolution::Reply("ERR AUTH_NOT_CONFIGURED\n".to_string()),
    }
}

/// Why [`read_bounded_line`] stopped: a line is ready, the peer went away,
/// a deadline elapsed, or the peer tried to buffer past the line cap. The
/// caller owns the reply for the last two — it knows whether the session
/// had authenticated yet, which changes what is worth saying.
enum LineRead {
    Ready,
    Closed,
    Timeout,
    TooLong,
}

/// Reply to a session whose deadline elapsed, then the caller drops it.
/// Whether the auth deadline or the idle/line clock fired is a detail the
/// reply does not leak — either way the session is being cut for stalling,
/// and the peer's remedy is the same.
async fn write_timeout_reply(
    write_half: &mut (impl tokio::io::AsyncWrite + Unpin),
    authenticated: bool,
    peer: std::net::SocketAddr,
) {
    use tokio::io::AsyncWriteExt;
    if authenticated {
        tracing::warn!(peer = %peer, "dropping TCP session: stalled past the idle or line deadline");
        let _ = write_half.write_all(b"ERR IDLE_TIMEOUT\n").await;
    } else {
        tracing::warn!(peer = %peer, "dropping TCP session: no AUTH within the deadline");
        let _ = write_half.write_all(b"ERR AUTH_TIMEOUT\n").await;
    }
}

/// Read into `buffer` until it holds a complete line, bounding memory and
/// time as it goes. `read_until` would buffer an entire newline-free line
/// before any check, letting an unauthenticated peer grow the buffer until
/// the process exhausted memory (CWE-400); a plain read loop, in turn,
/// would let a silent peer hold its permit forever. Both bounds are
/// enforced here, one read at a time.
///
/// Two clocks: `idle` resets whenever bytes arrive, so a slow but working
/// client is never cut; `line_deadline` is absolute, so a peer dribbling a
/// byte every few minutes without ever finishing a line cannot hold its
/// permit indefinitely. The effective wait each pass is the earlier one.
///
/// `scanned` is how many leading bytes of `buffer` are already known to be
/// newline-free, carried across calls: each byte is compared once instead of
/// re-scanning the whole buffer after every read, which keeps a maxed-out
/// 12 MiB line linear rather than quadratic in CPU.
async fn read_bounded_line(
    reader: &mut tokio::io::BufReader<impl tokio::io::AsyncRead + Unpin>,
    buffer: &mut Vec<u8>,
    chunk: &mut [u8],
    scanned: &mut usize,
    idle: &mut tokio::time::Instant,
    line_deadline: tokio::time::Instant,
) -> LineRead {
    use tokio::io::AsyncReadExt;

    loop {
        // Look only at what the last read appended.
        if buffer[*scanned..].contains(&b'\n') {
            return LineRead::Ready;
        }
        // Everything so far is now known to be newline-free. Only true
        // when no newline was found — a Ready return leaves the rest of
        // a pipelined batch unexamined for the next call.
        *scanned = buffer.len();
        let now = tokio::time::Instant::now();
        // Recomputed each pass, so the wait is bounded by whichever clock
        // fires first, no matter how many reads the line takes.
        let limit = std::cmp::min(*idle, line_deadline).saturating_duration_since(now);
        match tokio::time::timeout(limit, reader.read(chunk)).await {
            // EOF or a socket error: nothing more is coming.
            Ok(Ok(0) | Err(_)) => return LineRead::Closed,
            Ok(Ok(n)) => {
                buffer.extend_from_slice(&chunk[..n]);
                // Activity: this is a working client, however slow, and
                // the idle clock starts over. The absolute line deadline
                // does not, which is what makes the dribble case finite.
                *idle = tokio::time::Instant::now() + TCP_IDLE_TIMEOUT;
            }
            // The deadline elapsed. Which one is the caller's business.
            Err(_) => return LineRead::Timeout,
        }
        // The cap sits above max_value_size so a legitimate single-line
        // SET still fits; a peer past it is dropped, not humored.
        if buffer.len() > MAX_TCP_LINE {
            return LineRead::TooLong;
        }
    }
}

/// Peel exactly one complete line off `buffer`, trimmed. Returns `None`
/// for a blank line, which the caller skips: it is not a command, and it
/// gets no reply. Anything after the line's newline stays buffered for
/// the next pass, so pipelined commands are never lost.
///
/// The drain shifts every surviving byte to the front, so `scanned` (an
/// offset into `buffer`) restarts at zero; completing a line also restarts
/// the line deadline, so a client that keeps finishing commands gets a
/// fresh budget for each one. The caller restarts the idle clock.
fn peel_line(
    buffer: &mut Vec<u8>,
    scanned: &mut usize,
    line_deadline: &mut tokio::time::Instant,
) -> Option<String> {
    let newline = buffer.iter().position(|&b| b == b'\n')?;
    let line = buffer.drain(..=newline).collect::<Vec<u8>>();
    *scanned = 0;
    *line_deadline = tokio::time::Instant::now() + TCP_LINE_DEADLINE;
    let request = String::from_utf8_lossy(&line);
    let request = request.trim();
    if request.is_empty() {
        None
    } else {
        Some(request.to_string())
    }
}

async fn run_authenticated_command(
    cmd: &str,
    parts: &mut std::str::SplitN<'_, impl Fn(char) -> bool>,
    db: &Arc<OmniKV>,
    identity: &str,
    session_role: &str,
    limits: &TcpLimits,
) -> Bytes {
    if let Some(required) = required_role_for(cmd).filter(|role| !role.allows(session_role)) {
        tracing::warn!(
            role = session_role,
            required = required.as_str(),
            "TCP command refused: insufficient role"
        );
        return Bytes::from_static(b"ERR FORBIDDEN insufficient role\n");
    }
    if let Err(retry_after_ms) = limits.rate.try_acquire(identity) {
        omni_engine::metrics_prometheus::record_rate_limit_rejection("tcp");
        return format!("ERR RATE_LIMITED retry_after_ms={retry_after_ms}\n").into();
    }
    let cmd = match cmd {
        "QGET" | "QSCAN" => {
            let unavailable = Bytes::from_static(b"ERROR: QUORUM_UNAVAILABLE\n");
            let Some(gateway) = db.cluster_gateway() else {
                return unavailable;
            };
            if cmd == "QSCAN" && !limits.scans.preflight_tcp() {
                return Bytes::from_static(b"ERROR: BUSY\n");
            }
            if gateway.quorum_read_index().await.is_none() {
                return unavailable;
            }
            &cmd[1..]
        }
        _ => cmd,
    };
    if cmd == "GET" {
        return tcp_get(db, parts.next()).await;
    }
    if cmd == "SCAN" {
        let Some(mut permit) = limits.scans.try_tcp() else {
            return Bytes::from_static(b"ERROR: BUSY\n");
        };
        let db = db.clone();
        let start = parts.next().unwrap_or("").to_owned();
        let end = parts.next().map(str::to_owned);
        return tokio::task::spawn_blocking(move || {
            let reply = encode_tcp_scan(
                &db,
                &start,
                end.as_deref(),
                MAX_SCAN_RESPONSE_BYTES,
                &mut permit,
            );
            permit.attach(reply.into_bytes(), None)
        })
        .await
        .unwrap_or_else(|err| {
            tracing::error!(%err, "TCP scan worker failed");
            Bytes::from_static(b"ERROR: INTERNAL\n")
        });
    }
    if db.is_clustered() && matches!(cmd, "SET" | "DELETE") {
        let Ok(_permit) = limits.writes.try_acquire() else {
            return Bytes::from_static(b"ERROR: BUSY\n");
        };
        return tokio::task::block_in_place(|| dispatch_tcp_command(cmd, parts, db)).into();
    }
    dispatch_tcp_command(cmd, parts, db).into()
}

/// What `AUTH` decided about a session.
enum AuthOutcome {
    /// The token verified; `subject` is the principal to rate-limit under
    /// and `role` is what it is authorized to do.
    Accepted { subject: String, role: String },
    /// The token was missing or invalid; `message` is the reply to send.
    Rejected { message: String },
    /// No JWT secret is configured, so no token could ever verify.
    Unconfigured,
}

/// Verify one `AUTH <token>` line. The token carries no whitespace, so the
/// whole remainder of the line is it.
fn handle_tcp_auth(
    parts: &mut std::str::SplitN<'_, impl Fn(char) -> bool>,
    jwt_secret: &str,
    peer: std::net::SocketAddr,
) -> AuthOutcome {
    if jwt_secret.is_empty() {
        tracing::error!(
            peer = %peer,
            "TCP AUTH attempted but no JWT secret is configured"
        );
        return AuthOutcome::Unconfigured;
    }
    let token = parts.next().unwrap_or("").trim();
    if token.is_empty() {
        return AuthOutcome::Rejected {
            message: "ERR MISSING_AUTH_TOKEN\n".into(),
        };
    }
    match crate::auth::verify_token(token, jwt_secret) {
        Ok(claims) => {
            tracing::info!(
                peer = %peer,
                sub = %claims.sub,
                role = %claims.role,
                "TCP session authenticated"
            );
            AuthOutcome::Accepted {
                subject: claims.sub,
                role: claims.role,
            }
        }
        Err(_) => {
            tracing::warn!(peer = %peer, "TCP JWT verification failed");
            AuthOutcome::Rejected {
                message: "ERR INVALID_TOKEN\n".into(),
            }
        }
    }
}

/// Which role a data command requires, mirroring the REST route guards:
/// `GET`/`SCAN` need read, `SET`/`DELETE` need write. `None` for commands
/// with no data-plane effect.
fn required_role_for(cmd: &str) -> Option<crate::auth::RequiredRole> {
    match cmd {
        "GET" | "SCAN" | "QGET" | "QSCAN" => Some(crate::auth::RequiredRole::Read),
        "SET" | "DELETE" => Some(crate::auth::RequiredRole::Write),
        _ => None,
    }
}

async fn tcp_get(db: &Arc<OmniKV>, key: Option<&str>) -> Bytes {
    let Some(key) = key else {
        return Bytes::from_static(b"ERROR: Missing key\n");
    };
    match point_read::lookup(db, key).await {
        Ok(Some(val)) => format!("OK: {val}\n").into(),
        Ok(None) => Bytes::from_static(b"NOT_FOUND\n"),
        Err(point_read::Error::Busy) => Bytes::from_static(b"ERROR: BUSY\n"),
        Err(point_read::Error::Storage(e)) => tcp_err_response(&e).into(),
        Err(point_read::Error::Worker) => Bytes::from_static(b"ERROR: INTERNAL\n"),
    }
}

fn dispatch_tcp_command(
    cmd: &str,
    parts: &mut std::str::SplitN<'_, impl Fn(char) -> bool>,
    db: &Arc<OmniKV>,
) -> String {
    use omni_engine::WriteBatch;

    match cmd {
        "SET" => {
            if let (Some(key), Some(value)) = (parts.next(), parts.next()) {
                let mut batch = WriteBatch::new();
                match batch.set(key, value.to_string()) {
                    Ok(_) => match db.commit_batch(&batch) {
                        Ok(seq) => format!("OK: seq={seq}\n"),
                        Err(e) => tcp_err_response(&e),
                    },
                    Err(e) => tcp_err_response(&e),
                }
            } else {
                "ERROR: SET <key> <value>\n".to_string()
            }
        }
        "DELETE" => {
            if let Some(key) = parts.next() {
                let mut batch = WriteBatch::new();
                match batch.delete(key) {
                    Ok(_) => match db.commit_batch(&batch) {
                        Ok(seq) => format!("DELETED: seq={seq}\n"),
                        Err(e) => tcp_err_response(&e),
                    },
                    Err(e) => tcp_err_response(&e),
                }
            } else {
                "ERROR: Missing key\n".to_string()
            }
        }
        _ => {
            "ERROR: Unknown command (AUTH, GET, SET, DELETE, SCAN, QGET, QSCAN, QUIT)\n".to_string()
        }
    }
}

struct ScanBody {
    bytes: Vec<u8>,
    limit: usize,
}

impl ScanBody {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }
}

impl std::io::Write for ScanBody {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        let required = self.bytes.len() + bytes.len();
        if required > self.bytes.capacity() {
            let target = required
                .max(self.bytes.capacity().saturating_mul(2))
                .max(256)
                .min(self.limit);
            self.bytes.reserve_exact(target - self.bytes.len());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn encode_tcp_scan(
    db: &Arc<OmniKV>,
    start: &str,
    end: Option<&str>,
    max_bytes: usize,
    permit: &mut scan_budget::ScanPermit,
) -> String {
    use std::io::Write;

    let mut rows = ScanBody::new(max_bytes);
    let mut count = 0_usize;
    let mut oversized = false;
    let mut more = false;
    let result = db.try_visit_local_rows(
        start,
        end,
        TCP_SCAN_LIMIT,
        Some(&mut more),
        |bytes| permit.reserve_merge(bytes),
        |key, value| {
            count += 1;
            let header_len = count.ilog10() as usize + 1 + " results:\n".len();
            rows.limit = max_bytes.saturating_sub(header_len);
            oversized = writeln!(rows, "  {key} = {value}").is_err();
            !oversized
        },
    );
    let header = match result {
        Err(err) => return tcp_err_response(&err),
        Ok(false) => return "ERROR: BUSY\n".into(),
        Ok(true) if more => format!("{count} results (truncated):\n"),
        Ok(true) => format!("{count} results:\n"),
    };
    if oversized || header.len() > max_bytes - rows.bytes.len() {
        return "ERROR: SCAN_RESPONSE_TOO_LARGE\n".into();
    }
    let mut rows = String::from_utf8(rows.bytes).expect("formatted UTF-8 rows");
    rows.reserve_exact(header.len());
    rows.insert_str(0, &header);
    rows
}

/// Map a storage error to a safe client-facing TCP response line.
///
/// Client-caused errors get a specific, safe message; everything else is
/// logged server-side and reported as a generic `INTERNAL`. The previous
/// `{e:?}` formatting leaked engine internals (paths, lock names, batch
/// state) to anyone who could reach the port.
fn tcp_err_response(e: &omni_engine::OmniError) -> String {
    match e {
        omni_engine::OmniError::KeyNotFound => "ERROR: NOT_FOUND\n".into(),
        omni_engine::OmniError::BatchTooLarge(_) | omni_engine::OmniError::ValueTooLarge(_) => {
            "ERROR: REQUEST_TOO_LARGE\n".into()
        }
        omni_engine::OmniError::WriteStall => "ERROR: BUSY\n".into(),
        omni_engine::OmniError::StaleSnapshot { .. } => "ERROR: STALE_SNAPSHOT\n".into(),
        // Client-caused and safe to expose: in a cluster the caller hit a
        // follower, and it needs the leader's identity to retry there.
        // Answering INTERNAL for the most common clustered-write failure
        // would make the interface unusable for real clients.
        omni_engine::OmniError::NotLeader { leader_id } => match leader_id {
            Some(id) => format!("ERROR: NOT_LEADER the leader is node {id}\n"),
            None => "ERROR: NOT_LEADER no leader elected yet\n".into(),
        },
        _ => {
            tracing::error!(error = ?e, "TCP command internal error");
            "ERROR: INTERNAL\n".into()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn listener_failures_reach_the_supervisor() {
        let running = || tokio::spawn(std::future::pending());
        let (sender, pgwire) = tokio::sync::oneshot::channel();
        let raft = tokio::spawn(async { Err(std::io::Error::other("injected failure")) });
        let error = supervise(running(), running(), running(), pgwire, Some(raft)).await;
        assert!(
            error
                .to_string()
                .contains("Raft listener failed: injected failure")
        );
        drop(sender);

        let (sender, pgwire) = tokio::sync::oneshot::channel();
        drop(sender);
        let error = supervise(running(), running(), running(), pgwire, None).await;
        assert!(error.to_string().contains("PgWire listener task failed"));

        let stopped = tokio::spawn(async { Ok(()) });
        let error = listener_exit("QUIC", stopped).await;
        assert!(error.to_string().contains("returned unexpectedly"));
        let cancelled = running();
        cancelled.abort();
        let error = listener_exit("HTTP", cancelled).await;
        assert!(error.to_string().contains("HTTP listener task failed"));
    }

    /// A scratch database in a temp dir for one test.
    fn test_db() -> Arc<OmniKV> {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        OmniKV::open(&manifest.to_string_lossy(), &wal.to_string_lossy())
            .expect("open test database")
    }

    fn tcp_scan(db: &Arc<OmniKV>, start: &str, end: Option<&str>, max_bytes: usize) -> String {
        encode_tcp_scan(
            db,
            start,
            end,
            max_bytes,
            &mut ScanBudget::new(1).try_tcp().unwrap(),
        )
    }

    fn run(db: &Arc<OmniKV>, line: &str) -> String {
        let mut parts = line.splitn(3, char::is_whitespace);
        let cmd = parts.next().unwrap_or("");
        if cmd == "SCAN" {
            return tcp_scan(
                db,
                parts.next().unwrap_or(""),
                parts.next(),
                MAX_SCAN_RESPONSE_BYTES,
            );
        }
        dispatch_tcp_command(cmd, &mut parts, db)
    }

    #[tokio::test]
    async fn tcp_dispatch_set_get_delete_round_trip() {
        let secret = "unit-test-secret-0123456789abcdef";
        let mut client = session(test_db(), secret, Arc::new(TcpAuthFailures::new())).await;
        let token = token_for(secret, "admin");
        let replies = client
            .send(&format!(
                "AUTH {token}\nSET k1 hello\nGET k1\nGET missing\nDELETE k1\nGET k1\n"
            ))
            .await;
        assert_eq!(replies.len(), 6, "{replies:?}");
        assert!(replies[1].starts_with("OK: seq="), "{replies:?}");
        assert_eq!(replies[2], "OK: hello");
        assert_eq!(replies[3], "NOT_FOUND");
        assert!(replies[4].starts_with("DELETED: seq="), "{replies:?}");
        assert_eq!(replies[5], "NOT_FOUND");
    }

    #[tokio::test]
    async fn tcp_dispatch_standalone_qscan_reports_missing_raft_even_when_busy() {
        let db = test_db();
        let limits = TcpLimits::new(
            Arc::new(RateLimiter::new(100.0, 10, 100)),
            ScanBudget::new(1),
        );
        let held = limits.scans.try_rest().unwrap();
        for (cmd, expected) in [
            ("QSCAN", "ERROR: QUORUM_UNAVAILABLE\n"),
            ("SCAN", "ERROR: BUSY\n"),
        ] {
            let reply = run_authenticated_command(
                cmd,
                &mut "a".splitn(2, char::is_whitespace),
                &db,
                "reader",
                "read",
                &limits,
            )
            .await;
            assert_eq!(reply, expected);
        }
        drop(held);
    }

    #[tokio::test]
    async fn tcp_dispatch_rejects_missing_arguments() {
        let db = test_db();
        assert_eq!(tcp_get(&db, None).await, "ERROR: Missing key\n");
        assert_eq!(run(&db, "SET only-a-key"), "ERROR: SET <key> <value>\n");
        assert_eq!(run(&db, "DELETE"), "ERROR: Missing key\n");
    }

    #[test]
    fn tcp_dispatch_unknown_command_lists_the_surface() {
        let db = test_db();
        let resp = run(&db, "DROP TABLE users");
        assert!(resp.starts_with("ERROR: Unknown command"), "got: {resp}");
        // The listing is what a legitimate operator needs to discover
        // AUTH; it must not hint at anything beyond the public surface.
        for cmd in ["AUTH", "GET", "SET", "DELETE", "SCAN", "QUIT"] {
            assert!(
                resp.contains(cmd),
                "unknown-command help omits {cmd}: {resp}"
            );
        }
    }

    #[test]
    fn tcp_role_requirements_match_the_rest_guards() {
        // The token a client holds has to cover the command: a read token
        // must not mutate, and the mapping has to agree with the REST
        // route guards or the two protocols drift apart.
        use crate::auth::RequiredRole;

        assert_eq!(required_role_for("GET"), Some(RequiredRole::Read));
        assert_eq!(required_role_for("SCAN"), Some(RequiredRole::Read));
        assert_eq!(required_role_for("QGET"), Some(RequiredRole::Read));
        assert_eq!(required_role_for("QSCAN"), Some(RequiredRole::Read));
        assert_eq!(required_role_for("SET"), Some(RequiredRole::Write));
        assert_eq!(required_role_for("DELETE"), Some(RequiredRole::Write));

        // A read token reads, and may not write; admin covers everything.
        assert!(RequiredRole::Read.allows("read"));
        assert!(!RequiredRole::Write.allows("read"));
        assert!(RequiredRole::Write.allows("write"));
        assert!(RequiredRole::Write.allows("admin"));
        assert!(RequiredRole::Read.allows("admin"));
    }

    /// A session over a socket pair, for exercising the connection loop
    /// without spawning a listener: read replies as whole lines.
    struct Session {
        client: tokio::net::TcpStream,
        handle: tokio::task::JoinHandle<()>,
    }

    impl Session {
        /// Drive one connection: `lines` are written at once, as a client
        /// pipelining them in one segment would.
        async fn send(&mut self, lines: &str) -> Vec<String> {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            self.client.write_all(lines.as_bytes()).await.unwrap();
            let mut reader = tokio::io::BufReader::new(&mut self.client);
            let mut out = Vec::new();
            // One reply per non-empty request line sent.
            for _ in 0..lines.lines().filter(|l| !l.is_empty()).count() {
                let mut buf = String::new();
                if reader.read_line(&mut buf).await.unwrap() == 0 {
                    break;
                }
                let trimmed = buf.trim().to_string();
                if !trimmed.is_empty() {
                    out.push(trimmed);
                }
            }
            out
        }
    }

    /// The peer address a synthetic session reports. Real or not, it is
    /// only ever a logging key and the per-peer ban key, so a fixed one
    /// lets a test speak as the same client across "reconnections".
    const TEST_PEER: &str = "127.0.0.1:65530";

    fn test_limits() -> Arc<TcpLimits> {
        Arc::new(TcpLimits::new(
            Arc::new(RateLimiter::new(100.0, 10, 100)),
            ScanBudget::new(2),
        ))
    }

    /// A token signed with `secret`, carrying `role`.
    fn token_for(secret: &str, role: &str) -> String {
        crate::auth::generate_token("test", role, secret, 3600).expect("sign token")
    }

    /// One connection driven by the real handler, talking to a synthetic
    /// peer. The task ends when the client side drops.
    async fn session(db: Arc<OmniKV>, secret: &str, tracker: Arc<TcpAuthFailures>) -> Session {
        // A loopback socket pair. The peer the handler is told is
        // TEST_PEER regardless of the real ephemeral port: it is only a
        // logging and ban key, and a fixed one lets a test speak as the
        // same client across "reconnections".
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let secret = secret.to_string();
        let limits = test_limits();
        let handle = tokio::spawn(async move {
            handle_tcp_connection(
                server,
                TEST_PEER.parse().unwrap(),
                db,
                secret,
                limits,
                tracker,
            )
            .await;
        });
        Session { client, handle }
    }

    #[tokio::test]
    async fn tcp_command_casing_cannot_route_around_the_role_gate() {
        // The gate and dispatch both match the uppercase command, so a
        // client's casing cannot dodge the role check: a read-scoped
        // token must be refused a write, whatever case it sends it in.
        let secret = "unit-test-secret-0123456789abcdef";
        let db = test_db();
        let mut s = session(db, secret, Arc::new(TcpAuthFailures::new())).await;

        let token = token_for(secret, "read");
        let replies = s
            .send(&format!(
                "AUTH {token}\nset lowercase-key v\nSET upper-key v\n"
            ))
            .await;

        assert_eq!(replies.len(), 3, "every command gets a reply: {replies:?}");
        assert!(
            replies[1].contains("FORBIDDEN"),
            "lowercase SET slipped past the role gate: {replies:?}"
        );
        assert!(
            replies[2].contains("FORBIDDEN"),
            "uppercase SET was allowed for a read token: {replies:?}"
        );
    }

    #[tokio::test]
    async fn tcp_peer_failure_budget_survives_reconnects() {
        // The per-connection counter resets on reconnect; the per-peer
        // budget is what makes grinding expensive. A client that fails
        // AUTH over and over from one address must eventually be refused
        // at the door, before it can spend another connection's guesses.
        let secret = "unit-test-secret-0123456789abcdef";
        let db = test_db();
        let tracker = Arc::new(TcpAuthFailures::new());
        let peer: std::net::IpAddr = "127.0.0.1".parse().unwrap();

        // Burn the per-connection budget repeatedly: the handler drops a
        // session at MAX_TCP_AUTH_FAILURES, so each round is a reconnect.
        let rounds = (MAX_TCP_PEER_AUTH_FAILURES / MAX_TCP_AUTH_FAILURES) as usize + 1;
        for _ in 0..rounds {
            let mut s = session(test_db(), secret, tracker.clone()).await;
            let bad = "AUTH not-a-valid-token\n".repeat(MAX_TCP_AUTH_FAILURES as usize);
            let replies = s.send(&bad).await;
            // The session is dropped once the budget is spent; whatever
            // replies arrived are all rejections.
            for r in &replies {
                assert!(
                    r.contains("INVALID_TOKEN") || r.contains("TOO_MANY_FAILURES"),
                    "unexpected reply: {r}"
                );
            }
        }
        assert!(
            tracker.is_banned(&peer),
            "peer should be over its AUTH budget"
        );

        // A fresh connection from the same address is refused at entry,
        // without consuming another guess.
        let mut s = session(db, secret, tracker.clone()).await;
        let replies = s.send("GET anything\n").await;
        assert!(
            replies.iter().any(|r| r.contains("TOO_MANY_FAILURES")),
            "banned peer was served: {replies:?}"
        );
    }

    #[tokio::test]
    async fn tcp_successful_auth_clears_the_peer_budget() {
        // A client that failed a few times then presents a valid token is
        // who it claims: its failures should not follow it around.
        let secret = "unit-test-secret-0123456789abcdef";
        let tracker = Arc::new(TcpAuthFailures::new());
        let peer: std::net::IpAddr = "127.0.0.1".parse().unwrap();

        assert_eq!(tracker.record(peer), 1);
        assert_eq!(tracker.record(peer), 2);
        tracker.clear(&peer);
        assert!(!tracker.is_banned(&peer));

        // The same is true through the wire: a valid AUTH forgets the
        // bad attempts that preceded it on the connection.
        let mut s = session(test_db(), secret, tracker).await;
        let token = token_for(secret, "admin");
        let replies = s.send(&format!("AUTH bad-token\nAUTH {token}\n")).await;
        assert_eq!(replies.len(), 2);
        assert!(replies[0].contains("INVALID_TOKEN"));
        assert!(
            replies[1].starts_with("OK: authenticated"),
            "valid AUTH after a failure was rejected: {replies:?}"
        );
    }

    #[tokio::test]
    async fn tcp_failed_auth_does_not_open_the_gate() {
        // A rejected AUTH must reply with its error and leave the session
        // exactly as unauthenticated as before. The reply path and the
        // auth-state path are separate concerns, and wiring the former
        // without the latter would hand a rejected token the keys.
        let secret = "unit-test-secret-0123456789abcdef";
        let mut s = session(test_db(), secret, Arc::new(TcpAuthFailures::new())).await;

        let replies = s.send("AUTH not-a-token\nGET should-not-run\n").await;
        assert!(replies[0].contains("INVALID_TOKEN"), "{replies:?}");
        assert!(
            replies[1].contains("AUTH_REQUIRED"),
            "a rejected AUTH granted access: {replies:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tcp_reply_times_out_when_the_reader_stops() {
        let (mut writer, _reader) = tokio::io::duplex(8);
        let start = tokio::time::Instant::now();
        assert!(!write_reply(&mut writer, b"1 results:\n  a = 1\n").await);
        assert_eq!(start.elapsed(), TCP_REPLY_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn tcp_idle_unauthenticated_session_is_deadlined() {
        use tokio::io::AsyncReadExt;

        // A session that connects and says nothing still holds a permit,
        // and the pool is finite — without a deadline, 256 idle strangers
        // drain it and the accept loop stops serving anyone real. The
        // session has to be cut once its AUTH window elapses.
        // start_paused advances the mock clock while no task is runnable,
        // so the 10s deadline passes in milliseconds of wall clock.
        let secret = "unit-test-secret-0123456789abcdef";
        let mut s = session(test_db(), secret, Arc::new(TcpAuthFailures::new())).await;

        // Send nothing. Read until the handler gives up and closes.
        let mut buf = Vec::new();
        s.client.read_to_end(&mut buf).await.unwrap();
        let replied = String::from_utf8_lossy(&buf);
        assert!(
            replied.contains("AUTH_TIMEOUT"),
            "idle unauthenticated session was not deadlined: {replied:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tcp_authenticated_session_dribbling_a_line_is_deadlined() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // The idle clock resets on any received bytes, so a peer who sends
        // one byte every few minutes is never idle by that measure — yet
        // never finishes a line, holding its permit for as long as it
        // cares to keep dribbling. The absolute line deadline is what
        // bounds that case, and it does not reset on activity.
        //
        // The test has to keep the peer active: one partial write followed
        // by silence would let the idle clock fire instead, which the old
        // per-read timeout cuts just as well. Dribbling within each idle
        // window leaves only the line deadline to do the work.
        let secret = "unit-test-secret-0123456789abcdef";
        let db = test_db();
        let mut s = session(db, secret, Arc::new(TcpAuthFailures::new())).await;

        // Authenticate first, so the clock in play is the idle/line pair,
        // not the AUTH deadline.
        let token = token_for(secret, "write");
        s.send(&format!("AUTH {token}\n")).await;

        // Split the client so the dribbling writes and the reply collection
        // each have their own half.
        let (mut read, mut write) = s.client.into_split();

        // Park a reader on the socket *before* the deadline fires. On some
        // platforms an aborted connection discards whatever the server
        // queued before the close, so reading afterward can come back empty;
        // a task already waiting receives the reply the instant it lands.
        let reply = tokio::spawn(async move {
            let mut buf = Vec::new();
            // An abort surfaces as an error here rather than a clean EOF;
            // either way, whatever arrived first is in the buffer.
            let _ = read.read_to_end(&mut buf).await;
            String::from_utf8_lossy(&buf).into_owned()
        });

        // Each gap stays under the idle window, so every dribble resets the
        // idle clock and it cannot fire; the cumulative time crosses the
        // absolute line deadline. The byte deliberately never completes a
        // line, so the clock that must do the cutting is the one that does
        // not reset on activity. No reads inside the loop: an awaited read
        // parks this task, and the paused mock clock then auto-advances to
        // the *idle* deadline — which would fire first and hide which clock
        // actually did the work.
        let gap = TCP_IDLE_TIMEOUT / 2;
        // The round count is pinned, not derived from TCP_LINE_DEADLINE:
        // deriving it would scale the wait with any change to the constant,
        // so a regression that made the deadline arbitrarily long would
        // scale the test along with it and still pass.
        let rounds = 5usize;
        let mut cut = false;
        for _ in 0..rounds {
            // A failed write is the server closing on us.
            if write.write_all(b"x").await.is_err() {
                cut = true;
                break;
            }
            tokio::time::sleep(gap).await;
        }

        // Five rounds at half the idle window is 2.5x TCP_IDLE_TIMEOUT, so
        // only the line deadline can have cut this — the idle clock was
        // resetting on every dribble. If the line deadline is missing or
        // lengthened past this window, the loop completes uncut and fails
        // here.
        assert!(
            cut,
            "dribbling session was never cut: the line deadline is missing or too long"
        );

        // The reply is part of the contract, not decoration: a session cut
        // for stalling is told why. The parked reader makes this
        // deterministic across platforms.
        let replied = reply.await.unwrap();
        assert!(
            replied.contains("IDLE_TIMEOUT"),
            "dribbling session was cut without an IDLE_TIMEOUT reply: {replied:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tcp_authenticated_session_completing_lines_is_not_cut() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};
        use tokio::time::{Duration, Instant, sleep, timeout};

        async fn complete_line_after(
            client: &mut BufReader<DuplexStream>,
            command: &str,
            gap: Duration,
        ) -> String {
            timeout(gap + Duration::from_secs(1), async {
                client
                    .get_mut()
                    .write_all(command.as_bytes())
                    .await
                    .expect("write command body to the duplex session");
                if !gap.is_zero() {
                    // With in-memory I/O, the runnable handler consumes the
                    // body before the paused clock advances to this sleep.
                    sleep(gap).await;
                }
                client
                    .get_mut()
                    .write_all(b"\n")
                    .await
                    .expect("complete the duplex command line");
                let mut reply = String::new();
                let bytes = client
                    .read_line(&mut reply)
                    .await
                    .expect("read the completed command's reply");
                assert_ne!(
                    bytes, 0,
                    "session closed before replying to a completed line"
                );
                reply
            })
            .await
            .expect("a completed duplex line must receive its reply within the simulated gap")
        }

        // Real sockets can leave OS readiness pending while the paused
        // clock jumps to a session deadline. Duplex I/O wakes the handler
        // and client causally; each reply acknowledges a completed line
        // before the next simulated gap starts.
        let secret = "unit-test-secret-0123456789abcdef";
        let db = test_db();
        let (client, server) = tokio::io::duplex(4096);
        let mut client = BufReader::new(client);
        let handle = tokio::spawn(async move {
            handle_tcp_connection(
                server,
                TEST_PEER.parse().expect("parse the synthetic session peer"),
                db,
                secret.to_string(),
                test_limits(),
                Arc::new(TcpAuthFailures::new()),
            )
            .await;
        });

        let token = token_for(secret, "write");
        assert_eq!(
            complete_line_after(&mut client, &format!("AUTH {token}"), Duration::ZERO).await,
            "OK: authenticated as test\n",
            "authenticate before exercising the idle and line deadlines"
        );

        // Each incomplete line lasts less than the idle timeout, but all
        // eight together span more than the absolute line deadline. Only
        // completing lines, rather than receiving bytes, resets that clock.
        let gap = TCP_IDLE_TIMEOUT / 2;
        let started = Instant::now();
        for i in 0..8 {
            let reply = complete_line_after(&mut client, &format!("SET k{i} v{i}"), gap).await;
            assert!(
                reply.starts_with("OK: seq="),
                "completed SET k{i} was not acknowledged: {reply:?}"
            );
        }
        assert!(
            started.elapsed() > TCP_LINE_DEADLINE,
            "completed commands must keep the session alive beyond one line deadline"
        );

        assert_eq!(
            complete_line_after(&mut client, "GET k0", gap).await,
            "OK: v0\n",
            "a later GET must still be served after completing lines"
        );
        assert_eq!(
            started.elapsed(),
            gap * 9,
            "only the explicit inter-fragment gaps may advance the paused clock"
        );

        drop(client);
        timeout(Duration::from_secs(1), handle)
            .await
            .expect("the duplex session must exit promptly after client EOF")
            .expect("the duplex session task must not panic");
    }

    #[tokio::test]
    async fn tcp_authenticated_session_completing_lines_over_real_socket() {
        use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
        use tokio::time::{Duration, timeout};

        async fn request<R, W>(reader: &mut R, writer: &mut W, command: &str) -> String
        where
            R: AsyncBufRead + Unpin,
            W: AsyncWrite + Unpin,
        {
            writer
                .write_all(command.as_bytes())
                .await
                .expect("write command to the real TCP session");
            writer
                .write_all(b"\n")
                .await
                .expect("complete command on the real TCP session");
            writer
                .flush()
                .await
                .expect("flush command to the real TCP session");

            let mut reply = String::new();
            let bytes = timeout(Duration::from_secs(5), reader.read_line(&mut reply))
                .await
                .expect("real TCP session reply timed out")
                .expect("read reply from the real TCP session");
            assert_ne!(
                bytes, 0,
                "real TCP session closed before replying to {command:?}"
            );
            reply.trim().to_string()
        }

        // The paused-time duplex test above owns deterministic deadline
        // coverage. This companion deliberately uses the existing
        // loopback TcpStream fixture, so the same successful flow also
        // crosses OS readiness and socket buffering without mock-clock
        // scheduling being part of the assertion.
        let secret = "unit-test-secret-0123456789abcdef";
        let Session { client, handle } =
            session(test_db(), secret, Arc::new(TcpAuthFailures::new())).await;
        let (read_half, mut write_half) = client.into_split();
        let mut reader = BufReader::new(read_half);

        let token = token_for(secret, "write");
        assert_eq!(
            request(&mut reader, &mut write_half, &format!("AUTH {token}")).await,
            "OK: authenticated as test",
            "real TCP authentication must succeed before data commands"
        );

        for i in 0..8 {
            let reply = request(
                &mut reader,
                &mut write_half,
                &format!("SET real-socket-k{i} real-socket-v{i}"),
            )
            .await;
            assert!(
                reply.starts_with("OK: seq="),
                "real TCP SET real-socket-k{i} was not acknowledged: {reply:?}"
            );
        }

        assert_eq!(
            request(&mut reader, &mut write_half, "GET real-socket-k0").await,
            "OK: real-socket-v0",
            "real TCP session must serve a later GET after completed SET lines"
        );

        drop(reader);
        drop(write_half);
        timeout(Duration::from_secs(1), handle)
            .await
            .expect("the real TCP session must exit promptly after client EOF")
            .expect("the real TCP session task must not panic");
    }

    #[test]
    fn tcp_failure_window_resets_when_it_elapses() {
        // The budget is per window, not lifetime: a slow grind spread
        // across minutes does not accumulate toward a ban forever.
        let tracker = TcpAuthFailures::new();
        let peer: std::net::IpAddr = "127.0.0.1".parse().unwrap();

        for _ in 0..MAX_TCP_PEER_AUTH_FAILURES {
            tracker.record(peer);
        }
        assert!(
            tracker.is_banned(&peer),
            "peer should be banned within the window"
        );

        tracker.expire_all();
        assert!(!tracker.is_banned(&peer), "ban outlived the window");

        // The next failure starts a fresh window, not a continuation.
        assert_eq!(tracker.record(peer), 1);
    }

    #[test]
    fn tcp_scan_reports_the_count() {
        let db = test_db();
        run(&db, "SET scan:a 1");
        run(&db, "SET scan:b 2");
        let resp = run(&db, "SCAN scan:a scan:z");
        assert!(resp.starts_with("2 results:"), "got: {resp}");
        assert!(resp.contains("scan:a = 1") && resp.contains("scan:b = 2"));
    }

    #[test]
    fn tcp_scan_budget_counts_header_and_rows_but_excludes_lookahead() {
        let db = test_db();
        let mut batch = omni_engine::WriteBatch::new();
        for i in 0..50 {
            batch.set(&format!("k{i:02}"), "é".into()).unwrap();
        }
        batch.set("k50", "x".repeat(4096)).unwrap();
        db.commit_batch(&batch).unwrap();
        let error = "ERROR: SCAN_RESPONSE_TOO_LARGE\n";
        for end in ["k00", "k49", "k50"] {
            let expected = run(&db, &format!("SCAN k00 {end}"));
            assert!(expected.ends_with(" = é\n"));
            assert_eq!(tcp_scan(&db, "k00", Some(end), expected.len()), expected);
            assert_eq!(tcp_scan(&db, "k00", Some(end), expected.len() - 1), error);
        }
        assert_eq!(tcp_scan(&db, "k50", None, 1024), error);
    }

    #[test]
    fn tcp_scan_marks_only_truncated_visible_ranges() {
        use std::fmt::Write;

        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();
        let mut batch = omni_engine::WriteBatch::new();
        for i in 0..=50 {
            batch.set(&format!("k{i:02}"), i.to_string()).unwrap();
        }
        db.commit_batch(&batch).unwrap();
        db.flush_memtable_to_disk(0).unwrap();
        let mut changes = omni_engine::WriteBatch::new();
        changes.delete("k00").unwrap();
        changes.set("k01", "latest".into()).unwrap();
        changes.set("\u{10ffff}tail", "extra".into()).unwrap();
        db.commit_batch(&changes).unwrap();

        let mut rows = String::from("  k01 = latest\n");
        for i in 2..=50 {
            writeln!(rows, "  k{i:02} = {i}").unwrap();
        }
        assert_eq!(run(&db, "SCAN k00 k50"), format!("50 results:\n{rows}"));
        let truncated = format!("50 results (truncated):\n{rows}");
        assert_eq!(run(&db, "SCAN k00"), truncated);
        assert_eq!(run(&db, "SCAN k50 k00"), "0 results:\n");

        db.try_insert_replica_record(
            "\u{10ffff}unreadable".as_bytes().to_vec(),
            db.get_seq(),
            u64::MAX / 2,
            1,
            0,
            0,
        )
        .unwrap();
        assert_eq!(run(&db, "SCAN k00"), truncated);
        let page = rows.strip_prefix("  k01 = latest\n").unwrap();
        assert_eq!(
            run(&db, "SCAN k02"),
            format!("50 results (truncated):\n{page}  \u{10ffff}tail = extra\n")
        );
        assert_eq!(run(&db, "SCAN k03"), "ERROR: INTERNAL\n");
    }

    #[test]
    fn tcp_error_sanitization_hides_engine_internals() {
        // Client-caused errors get a specific, safe message.
        assert_eq!(
            tcp_err_response(&omni_engine::OmniError::KeyNotFound),
            "ERROR: NOT_FOUND\n"
        );
        assert_eq!(
            tcp_err_response(&omni_engine::OmniError::ValueTooLarge(999)),
            "ERROR: REQUEST_TOO_LARGE\n"
        );
        assert_eq!(
            tcp_err_response(&omni_engine::OmniError::WriteStall),
            "ERROR: BUSY\n"
        );

        // A clustered write to a follower: the client needs the leader's
        // identity to retry there, so it is exposed rather than collapsed
        // to INTERNAL.
        assert_eq!(
            tcp_err_response(&omni_engine::OmniError::NotLeader { leader_id: Some(2) }),
            "ERROR: NOT_LEADER the leader is node 2\n"
        );
        assert_eq!(
            tcp_err_response(&omni_engine::OmniError::NotLeader { leader_id: None }),
            "ERROR: NOT_LEADER no leader elected yet\n"
        );

        // Everything else collapses to a generic INTERNAL. The old
        // `{e:?}` formatting handed paths and lock names to any client
        // who could reach the port (issue #117).
        let sensitive = omni_engine::OmniError::DatabaseAlreadyOpen {
            lock_path: "/var/lib/omnikv/.lock".into(),
        };
        let resp = tcp_err_response(&sensitive);
        assert_eq!(resp, "ERROR: INTERNAL\n");
        assert!(!resp.contains("/var/lib"), "leaked a path: {resp}");
        assert!(!resp.contains("lock"), "leaked a lock name: {resp}");
    }

    /// Accepts exactly one certificate, by DER byte equality. The test
    /// generated that certificate itself, so this is a real check that the
    /// server presented it — not a blanket skip of verification.
    #[derive(Debug)]
    struct PinnedServerCert(rustls::pki_types::CertificateDer<'static>);

    impl rustls::client::danger::ServerCertVerifier for PinnedServerCert {
        fn verify_server_cert(
            &self,
            end_entity: &rustls::pki_types::CertificateDer<'_>,
            _intermediates: &[rustls::pki_types::CertificateDer<'_>],
            _server_name: &rustls::pki_types::ServerName<'_>,
            _ocsp_response: &[u8],
            _now: rustls::pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            if end_entity.as_ref() == self.0.as_ref() {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            } else {
                Err(rustls::Error::General(
                    "server presented an unexpected certificate".into(),
                ))
            }
        }

        // The acceptor offers TLS 1.3 only, so this is never called; a
        // TLS 1.2 signature reaching it would be a downgrade attempt.
        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &rustls::pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Err(rustls::Error::General("TLS 1.2 is not offered".into()))
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &rustls::pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            vec![
                rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                rustls::SignatureScheme::RSA_PSS_SHA256,
                rustls::SignatureScheme::ED25519,
            ]
        }
    }

    /// The acceptor built from the QUIC self-signed material must complete
    /// a TLS 1.3 handshake and negotiate the interface's ALPN tag — the
    /// handshake is the only thing standing between the JWT and the wire.
    #[tokio::test]
    async fn tcp_tls_acceptor_completes_a_tls13_handshake() {
        // The binary installs the provider in main(); these tests never
        // go through main, so the handshake would have nothing to sign with.
        super::install_rustls_crypto_provider();

        let (certs, key) = quic_server::generate_self_signed_cert().expect("generate cert");
        let acceptor = quic_server::build_tcp_tls_acceptor(certs.clone(), key).expect("acceptor");

        let (client_io, server_io) = tokio::io::duplex(8 * 1024);
        let server = tokio::spawn(async move { acceptor.accept(server_io).await });

        let mut client_config = rustls::client::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(std::sync::Arc::new(PinnedServerCert(
                certs[0].clone(),
            )))
            .with_no_client_auth();
        client_config.alpn_protocols = vec![b"omnikv/1".to_vec()];
        let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client_config));
        let domain =
            rustls::pki_types::ServerName::try_from("localhost").expect("server name from literal");

        let client_tls = connector
            .connect(domain, client_io)
            .await
            .expect("client handshake");
        let server_tls = server
            .await
            .expect("server task")
            .expect("server handshake");

        assert_eq!(
            client_tls.get_ref().1.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3),
            "handshake must negotiate TLS 1.3"
        );
        assert_eq!(
            client_tls.get_ref().1.alpn_protocol(),
            Some(&b"omnikv/1"[..]),
            "client negotiated the interface ALPN tag"
        );
        assert_eq!(
            server_tls.get_ref().1.alpn_protocol(),
            Some(&b"omnikv/1"[..]),
            "server negotiated the interface ALPN tag"
        );
    }

    /// A peer that connects and never sends a ClientHello must not hold its
    /// session permit — 256 such peers exhaust the pool and the interface
    /// stops serving anyone. The auth deadline bounds the handshake for the
    /// same reason it bounds an unauthenticated session.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_tls_handshake_releases_the_session() {
        super::install_rustls_crypto_provider();

        let (certs, key) = quic_server::generate_self_signed_cert().expect("generate cert");
        let acceptor = quic_server::build_tcp_tls_acceptor(certs, key).expect("acceptor");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        // Connected, and deliberately never speaking TLS.
        let _silent = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let (server, peer) = listener.accept().await.expect("accept");

        let started = tokio::time::Instant::now();
        let tls = tcp_tls_handshake(&acceptor, server, peer).await;
        assert!(
            tls.is_none(),
            "a stalled handshake must be dropped, not kept"
        );

        // The paused clock advances while nothing is runnable, so the
        // deadline elapsed without sleeping it out.
        assert!(
            started.elapsed() >= TCP_AUTH_DEADLINE,
            "the deadline that fired must be the auth deadline"
        );
    }
}
