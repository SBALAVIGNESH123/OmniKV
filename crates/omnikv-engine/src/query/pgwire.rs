//! PostgreSQL Wire Protocol (v3) Implementation
//!
//! Enables any PostgreSQL client (psql, pgAdmin, JDBC, Python psycopg2, etc.)
//! to connect to OmniKV and execute queries.
//!
//! ## Protocol Flow
//!
//! ```text
//! Client                          OmniKV
//!   |--- StartupMessage ----------->|
//!   |<-- AuthenticationOk ----------|
//!   |<-- ReadyForQuery -------------|
//!   |--- Query (SQL) -------------->|
//!   |<-- RowDescription ------------|
//!   |<-- DataRow (per row) -------->|
//!   |<-- CommandComplete -----------|
//!   |<-- ReadyForQuery -------------|
//!   |--- Terminate ---------------->|
//! ```

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use crate::hardening::RateLimiter;
use crate::metrics_prometheus;
use crate::query;
use crate::transaction::{Transaction, TransactionManager, TxnState};
use crate::{OmniKV, WriteBatch};

/// Maximum allowed PGWire packet body size (4 MiB) to prevent DoS.
const MAX_PGWIRE_PACKET_BYTES: usize = 4 * 1024 * 1024;

/// Maximum number of rows a PgWire SELECT may emit by default.
///
/// PostgreSQL clients can otherwise issue an unbounded SELECT over a large key
/// range and force the server to allocate or stream a huge response. Explicit
/// LIMIT clauses above this cap are rejected with a protocol error.
const MAX_PGWIRE_RESULT_ROWS: usize = 10_000;

const DEFAULT_PGWIRE_RATE_LIMIT_PER_SEC: f64 = 1000.0;
const DEFAULT_PGWIRE_RATE_LIMIT_BURST: u32 = 100;
const DEFAULT_PGWIRE_RATE_LIMIT_MAX_USERS: usize = 10_000;

/// Maximum number of named prepared statements a single connection may
/// retain. Distinct names accumulate until disconnect and each pins its
/// SQL text, so without a cap one authenticated client can grow session
/// memory without bound; exceeding the cap is a `54000` protocol error.
/// Replacing the unnamed statement slot (`""`) is free; redefining an
/// existing named statement without closing it first returns `42P05`.
const MAX_PGWIRE_PREPARED_STATEMENTS: usize = 1_000;

/// Maximum number of named portals a single connection may retain. A
/// suspended portal additionally retains its unstreamed rows, so this
/// works alongside `MAX_PGWIRE_CONNECTION_RETAINED_BYTES`; exceeding
/// either cap is a `54000` protocol error.
const MAX_PGWIRE_PORTALS: usize = 1_000;

/// Cumulative per-connection memory cap (64 MiB) across all prepared
/// statements, bound portals, and suspended portal result tails.
const MAX_PGWIRE_CONNECTION_RETAINED_BYTES: usize = 64 * 1024 * 1024;

/// Maximum materialized result-set payload size (32 MiB) per PgWire query
/// so a wide 10,000-row result cannot exhaust server memory.
const MAX_PGWIRE_RESULT_BYTES: usize = 32 * 1024 * 1024;

/// PostgreSQL wire protocol message types (server -> client)
const AUTH_OK: u8 = b'R';
const READY_FOR_QUERY: u8 = b'Z';
const ROW_DESCRIPTION: u8 = b'T';
const DATA_ROW: u8 = b'D';
const COMMAND_COMPLETE: u8 = b'C';
const ERROR_RESPONSE: u8 = b'E';
const PARAMETER_STATUS: u8 = b'S';
const NOTICE_RESPONSE: u8 = b'N';

/// PostgreSQL wire protocol message types (client -> server)
const QUERY_MSG: u8 = b'Q';
const TERMINATE_MSG: u8 = b'X';
const PARSE_MSG: u8 = b'P';
const BIND_MSG: u8 = b'B';
const DESCRIBE_MSG: u8 = b'D';
const EXECUTE_MSG: u8 = b'E';
const CLOSE_MSG: u8 = b'C';
const FLUSH_MSG: u8 = b'H';
const SYNC_MSG: u8 = b'S';

/// PostgreSQL wire protocol message types (server -> client, extended only)
const PARSE_COMPLETE: u8 = b'1';
const BIND_COMPLETE: u8 = b'2';
const CLOSE_COMPLETE: u8 = b'3';
const NO_DATA: u8 = b'n';
const PARAMETER_DESCRIPTION: u8 = b't';
const PORTAL_SUSPENDED: u8 = b's';

/// A Parse-created prepared statement: the query text plus the
/// parameter type OIDs the client declared, which Describe(statement)
/// echoes back in ParameterDescription (the true `$n` count is derived
/// from the statement text itself at Describe time).
#[derive(Debug, Clone, PartialEq, Eq)]
enum DescribedShape {
    NoData,
    Rows(Vec<(String, i32)>),
}

impl DescribedShape {
    fn from_columns(cols: Option<Vec<(String, i32)>>) -> Self {
        cols.map_or(Self::NoData, Self::Rows)
    }

    fn approx_bytes(&self) -> usize {
        match self {
            Self::NoData => 0,
            Self::Rows(cols) => cols.iter().map(|(name, _)| 24 + name.len()).sum(),
        }
    }
}

fn approx_row_bytes(row: &[Option<String>]) -> usize {
    24usize.saturating_add(
        row.iter()
            .map(|cell| 24usize.saturating_add(cell.as_ref().map_or(0, String::len)))
            .sum(),
    )
}

fn approx_result_rows_bytes(columns: &[(String, i32)], rows: &[Vec<Option<String>>]) -> usize {
    let col_bytes: usize = columns.iter().map(|(c, _)| 24 + c.len()).sum();
    let row_bytes: usize = rows.iter().map(|r| approx_row_bytes(r)).sum();
    col_bytes.saturating_add(row_bytes)
}

struct PreparedStatement {
    id: u64,
    sql: String,
    param_oids: Vec<u32>,
    /// Result shape advertised by the most recent `Describe('S')` on this
    /// prepared statement (`None` if not yet described).
    described_columns: Option<DescribedShape>,
}

impl PreparedStatement {
    fn approx_bytes(&self) -> usize {
        64usize
            .saturating_add(self.sql.len())
            .saturating_add(self.param_oids.len().saturating_mul(4))
            .saturating_add(
                self.described_columns
                    .as_ref()
                    .map_or(0, DescribedShape::approx_bytes),
            )
    }
}

/// Per-connection transaction state for PgWire sessions.
/// Tracks whether the client is in an explicit transaction block.
struct ConnectionState {
    /// Active transaction, if any (set by BEGIN, cleared by COMMIT/ROLLBACK).
    txn: Option<Transaction>,
    /// Set to true when an error occurs inside a transaction block.
    /// All subsequent commands (except ROLLBACK) return error until
    /// the client issues ROLLBACK.
    txn_failed: bool,
    /// Extended protocol writes commit together at Sync.
    implicit: bool,
    /// Named prepared statements from the extended protocol's Parse
    /// message. The unnamed statement is stored under the empty name and,
    /// per PostgreSQL semantics, is overwritten by every Parse with an
    /// empty name or removed by Simple Query.
    /// Each entry retains the parameter type OIDs the Parse carried, so
    /// Describe(statement) can echo them in ParameterDescription.
    named_statements: HashMap<String, PreparedStatement>,
    /// Bound portals awaiting Execute. The unnamed portal is stored under
    /// the empty name and replaced by another unnamed Bind.
    portals: HashMap<String, Portal>,
    /// After an extended-protocol error, the pipeline is aborted: every
    /// message except Sync (and Terminate) is skipped without execution
    /// until the next Sync, exactly like PostgreSQL's error rule.
    extended_error_pending: bool,
    /// Monotonic generation counter assigned to every Parse-created statement
    /// so portals track exact parent statement lineage across overwrites of
    /// `""` or replaced named statements.
    next_statement_id: u64,
}

/// A bound portal: a parsed statement with its Bind-parameter values,
/// ready to Execute. Values are already resolved to text (format code 0)
/// or rejected at Bind time.
struct Portal {
    sql: String,
    /// Name and monotonic generation ID of the prepared statement this portal
    /// was bound from, so subsequent statement descriptions match
    /// only portals belonging to that exact prepared-statement generation.
    source_statement: String,
    source_statement_id: u64,
    param_oids: Vec<u32>,
    params: Vec<Option<String>>,
    /// Result shape advertised to the client via `Describe('S')` (inherited at
    /// `Bind`) or `Describe('P')`. Checked on fresh `Execute` before streaming
    /// any `DataRow` so concurrent DDL drift or untyped text cells can never
    /// corrupt a client's typed column decoders.
    described_columns: Option<DescribedShape>,
    /// Rows retained from a suspended execution, awaiting further Execute
    /// rounds. PostgreSQL's portal holds the executor's output the same
    /// way: a suspended portal resumes by streaming retained rows, never
    /// by re-running the statement (which could re-apply DML or read a
    /// different snapshot).
    suspended_rows: Option<SuspendedRows>,
    /// None until completion. A completed SELECT may be fetched again.
    completed: Option<PortalCompletion>,
}

enum PortalCompletion {
    Select,
    Command,
}

/// The retained unstreamed tail of a partially-consumed portal.
struct SuspendedRows {
    columns: Vec<(String, i32)>,
    remaining_rows: Vec<Vec<Option<String>>>,
    tag: String,
    byte_size: usize,
}

impl Portal {
    fn approx_bytes(&self) -> usize {
        let params_bytes: usize = self
            .params
            .iter()
            .map(|p| 24usize.saturating_add(p.as_ref().map_or(0, String::len)))
            .sum();
        96usize
            .saturating_add(self.sql.len())
            .saturating_add(self.source_statement.len())
            .saturating_add(self.param_oids.len().saturating_mul(4))
            .saturating_add(params_bytes)
            .saturating_add(
                self.described_columns
                    .as_ref()
                    .map_or(0, DescribedShape::approx_bytes),
            )
            .saturating_add(self.suspended_rows.as_ref().map_or(0, |s| s.byte_size))
    }
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            txn: None,
            txn_failed: false,
            implicit: false,
            named_statements: HashMap::new(),
            portals: HashMap::new(),
            extended_error_pending: false,
            next_statement_id: 1,
        }
    }

    fn finish_implicit(
        &mut self,
        tm: &TransactionManager,
        stream: &mut PgStream,
    ) -> std::io::Result<()> {
        if !std::mem::take(&mut self.implicit) {
            return Ok(());
        }
        self.portals.clear();
        if let Some(mut txn) = self.txn.take() {
            if std::mem::take(&mut self.txn_failed) {
                tm.abort(&mut txn);
            } else if let Err(e) = tm.commit(&mut txn) {
                send_error(stream, "ERROR", "40001", &format!("COMMIT failed: {e}"))?;
            }
        }
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        let stmts: usize = self
            .named_statements
            .iter()
            .map(|(k, v)| k.len().saturating_add(v.approx_bytes()))
            .sum();
        let portals: usize = self
            .portals
            .iter()
            .map(|(k, v)| k.len().saturating_add(v.approx_bytes()))
            .sum();
        stmts.saturating_add(portals)
    }

    /// Returns the ReadyForQuery status byte:
    /// 'I' = idle (no transaction)
    /// 'T' = in a transaction block
    /// 'E' = in a failed transaction block
    fn ready_status(&self) -> u8 {
        if self.txn_failed {
            b'E'
        } else if self.txn.is_some() {
            b'T'
        } else {
            b'I'
        }
    }
}

/// The structured outcome of executing one statement, produced by the
/// protocol-neutral execution core and rendered differently by the simple
/// ('Q') and extended (Parse/Bind/Execute) protocol writers.
#[derive(Debug, Clone, PartialEq)]
enum StepOutcome {
    /// Statement executed; the tag is the CommandComplete tag (e.g.
    /// "BEGIN", "COMMIT", "SELECT 3", "INSERT 0 1").
    Complete(String),
    /// Statement produced a row set: `schema_columns` carries the catalog-level
    /// `Describe` signature prior to cell-level widening, `columns` carries the
    /// cell-validated wire description (used by Simple Query), and `rows`
    /// holds the formatted text cells.
    Rows {
        schema_columns: Vec<(String, i32)>,
        columns: Vec<(String, i32)>,
        rows: Vec<Vec<Option<String>>>,
        tag: String,
    },
    /// Benign warning (e.g. COMMIT with no open transaction) — the frame is
    /// WARNING-severity, followed by the completion tag, matching
    /// PostgreSQL's notice-then-complete sequence.
    Warning {
        code: String,
        message: String,
        tag: String,
    },
    /// Hard error (SQLSTATE + message). In the simple protocol the writer
    /// sends an ErrorResponse; in the extended protocol the pipeline is
    /// aborted and the connection skips messages until Sync.
    Error { code: String, message: String },
}

impl StepOutcome {
    fn complete(tag: impl Into<String>) -> Self {
        StepOutcome::Complete(tag.into())
    }

    fn error(code: &str, message: impl Into<String>) -> Self {
        StepOutcome::Error {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

/// Cleartext-auth exposure policy for the PgWire listener.
///
/// Until the PgWire listener gains TLS (tracked separately), authentication is
/// cleartext-password and must not be offered on externally reachable
/// addresses. Production defaults fail closed: cleartext auth is only served
/// on loopback or private (RFC 1918 / ULA) binds. Development mode allows any
/// bind for local experiments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgWireSecurityPolicy {
    /// Serve cleartext auth on any bind address (development default).
    AllowCleartextAnywhere,
    /// Serve cleartext auth only on loopback or private-network binds
    /// (production default). Other binds fail closed at startup.
    RequirePrivateBind,
}

/// Returns true when a bind address is safe for cleartext authentication:
/// loopback (any family) or a private/unique-local network address.
fn is_cleartext_safe_bind(bind_addr: &str) -> bool {
    let Ok(addr) = bind_addr.parse::<std::net::SocketAddr>() else {
        // Unparseable bind (e.g. a host name to be resolved later) cannot be
        // proven private; treat as unsafe.
        return false;
    };
    match addr.ip() {
        std::net::IpAddr::V4(ip) => {
            ip.is_loopback()
                || ip.is_private() // RFC 1918: 10/8, 172.16/12, 192.168/16
                || ip.is_link_local() // 169.254/16
        }
        std::net::IpAddr::V6(ip) => {
            ip.is_loopback() || (ip.segments()[0] & 0xfe00) == 0xfc00 // fc00::/7 ULA
        }
    }
}

/// Digested first so the configured length and any matched prefix stay
/// unreadable from the response timing.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    use sha2::{Digest, Sha256};
    use subtle::ConstantTimeEq;
    Sha256::digest(a).ct_eq(&Sha256::digest(b)).into()
}

/// Loopback only. A private network is shared, so with TLS configured
/// plaintext startup is refused there too.
fn is_loopback_bind(bind_addr: &str) -> bool {
    match bind_addr.parse::<std::net::SocketAddr>() {
        Ok(addr) => addr.ip().is_loopback(),
        // Unparseable bind (e.g. a host name to be resolved later) cannot be
        // proven loopback; treat as non-loopback so TLS is required.
        Err(_) => false,
    }
}

/// A PgWire connection: plaintext, or TLS over the same socket after the
/// SSLRequest negotiation. The swap happens inside [`handle_startup`], so
/// every handler after it speaks the same Read/Write contract regardless of
/// which transport the client negotiated.
enum PgStream {
    Plain(std::net::TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ServerConnection, std::net::TcpStream>>),
}

impl std::io::Read for PgStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            PgStream::Plain(s) => s.read(buf),
            PgStream::Tls(s) => s.read(buf),
        }
    }
}

impl std::io::Write for PgStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            PgStream::Plain(s) => s.write(buf),
            // rustls buffers a partial record; flush on every write so a
            // short reply reaches the client instead of stalling the session.
            PgStream::Tls(s) => {
                let n = s.write(buf)?;
                s.flush()?;
                Ok(n)
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            PgStream::Plain(s) => s.flush(),
            PgStream::Tls(s) => s.flush(),
        }
    }
}

impl PgStream {
    fn peer_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        match self {
            PgStream::Plain(s) => s.peer_addr(),
            PgStream::Tls(s) => s.get_ref().peer_addr(),
        }
    }

    fn is_tls(&self) -> bool {
        matches!(self, PgStream::Tls(_))
    }
}

/// Bound on the TLS handshake: a peer that opens a socket and sends nothing
/// must not hold a connection thread forever.
const PGWIRE_TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Replace a plaintext connection with a TLS session over the same socket.
///
/// The handshake is driven one record at a time under a single deadline, so a
/// peer that trickles a byte every few seconds cannot hold the connection
/// thread the way it could under a per-read timeout. `read_tls` consumes
/// exactly one record, so the client's StartupMessage still waiting in the
/// buffer is left for the first `read` after the handshake to return.
fn upgrade_to_tls(
    stream: PgStream,
    config: &Arc<rustls::ServerConfig>,
) -> std::io::Result<PgStream> {
    let mut sock = match stream {
        PgStream::Plain(sock) => sock,
        PgStream::Tls(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "connection already upgraded to TLS",
            ));
        }
    };

    let mut conn = rustls::ServerConnection::new(Arc::clone(config))
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("tls: {e}")))?;

    let prev_read = sock.read_timeout()?;
    let prev_write = sock.write_timeout()?;
    let deadline = std::time::Instant::now() + PGWIRE_TLS_HANDSHAKE_TIMEOUT;

    while conn.is_handshaking() {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "tls handshake exceeded the deadline",
            ));
        }
        sock.set_read_timeout(Some(remaining))?;
        sock.set_write_timeout(Some(remaining))?;

        let read = conn.read_tls(&mut sock)?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "peer closed the connection during the tls handshake",
            ));
        }
        conn.process_new_packets().map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, format!("tls: {e}"))
        })?;
        while conn.wants_write() {
            conn.write_tls(&mut sock)?;
        }
        sock.flush()?;
    }

    let _ = sock.set_read_timeout(prev_read);
    let _ = sock.set_write_timeout(prev_write);

    Ok(PgStream::Tls(Box::new(rustls::StreamOwned::new(
        conn, sock,
    ))))
}

/// Represents a PostgreSQL wire protocol server with connection pooling.
pub struct PgWireServer {
    db: Arc<OmniKV>,
    bind_addr: String,
    max_connections: usize,
    rate_limiter: Arc<RateLimiter>,
    /// The server-wide SSI transaction engine, shared by every
    /// connection. Committed-transaction history is how
    /// cross-connection conflicts are detected; a per-connection manager
    /// would make each connection's transactions invisible to every
    /// other connection's conflict checks.
    txn_manager: Arc<TransactionManager>,
    /// Cleartext password required from PgWire clients. Read from
    /// OMNI_PGWIRE_PASSWORD at construction time so tests can inject a
    /// deterministic value without mutating process-global environment.
    pgwire_password: String,
    /// Whether cleartext auth may be served on non-private binds.
    security_policy: PgWireSecurityPolicy,
    /// TLS configuration for the SSLRequest negotiation. `None` answers 'N'
    /// and keeps the connection plaintext.
    tls_config: Option<Arc<rustls::ServerConfig>>,
}

/// Reads the PgWire cleartext password from OMNI_PGWIRE_PASSWORD.
fn pgwire_password_from_env() -> String {
    std::env::var("OMNI_PGWIRE_PASSWORD").unwrap_or_default()
}

/// Production mode is env-driven because the engine crate does not own the
/// server configuration pipeline; the server binary constructs the policy.
fn default_security_policy() -> PgWireSecurityPolicy {
    match std::env::var("OMNIKV_MODE").as_deref() {
        Ok("production" | "prod") => PgWireSecurityPolicy::RequirePrivateBind,
        _ => PgWireSecurityPolicy::AllowCleartextAnywhere,
    }
}

impl PgWireServer {
    pub fn new(db: Arc<OmniKV>, bind_addr: &str) -> Self {
        let txn_manager = Arc::new(TransactionManager::new(db.clone()));
        Self {
            db,
            bind_addr: bind_addr.to_string(),
            max_connections: 32,
            rate_limiter: default_pgwire_rate_limiter(),
            pgwire_password: pgwire_password_from_env(),
            security_policy: default_security_policy(),
            txn_manager,
            tls_config: None,
        }
    }

    /// Creates a PgWireServer with an explicit cleartext password, for callers
    /// and tests that manage the credential outside the process environment.
    pub fn with_password(db: Arc<OmniKV>, bind_addr: &str, pgwire_password: &str) -> Self {
        let txn_manager = Arc::new(TransactionManager::new(db.clone()));
        Self {
            db,
            bind_addr: bind_addr.to_string(),
            max_connections: 32,
            rate_limiter: default_pgwire_rate_limiter(),
            pgwire_password: pgwire_password.to_string(),
            security_policy: default_security_policy(),
            txn_manager,
            tls_config: None,
        }
    }

    /// Creates a PgWireServer with an explicit cleartext-auth exposure policy,
    /// overriding the environment-derived default.
    pub fn with_security_policy(
        db: Arc<OmniKV>,
        bind_addr: &str,
        pgwire_password: &str,
        security_policy: PgWireSecurityPolicy,
    ) -> Self {
        let txn_manager = Arc::new(TransactionManager::new(db.clone()));
        Self {
            db,
            bind_addr: bind_addr.to_string(),
            max_connections: 32,
            rate_limiter: default_pgwire_rate_limiter(),
            pgwire_password: pgwire_password.to_string(),
            security_policy,
            txn_manager,
            tls_config: None,
        }
    }

    /// Creates a PgWireServer with a custom connection pool size.
    pub fn with_pool_size(db: Arc<OmniKV>, bind_addr: &str, max_connections: usize) -> Self {
        let txn_manager = Arc::new(TransactionManager::new(db.clone()));
        Self {
            db,
            bind_addr: bind_addr.to_string(),
            max_connections,
            rate_limiter: default_pgwire_rate_limiter(),
            pgwire_password: pgwire_password_from_env(),
            security_policy: default_security_policy(),
            txn_manager,
            tls_config: None,
        }
    }

    /// Creates a PgWireServer with caller-supplied rate limiter state.
    pub fn with_rate_limiter(
        db: Arc<OmniKV>,
        bind_addr: &str,
        rate_limiter: Arc<RateLimiter>,
    ) -> Self {
        let txn_manager = Arc::new(TransactionManager::new(db.clone()));
        Self {
            db,
            bind_addr: bind_addr.to_string(),
            max_connections: 32,
            rate_limiter,
            pgwire_password: pgwire_password_from_env(),
            security_policy: default_security_policy(),
            txn_manager,
            tls_config: None,
        }
    }

    /// Creates a PgWireServer with caller-supplied password and rate
    /// limiter state — for tests that need a deterministic limiter budget
    /// and production setups that provision their own limiter.
    pub fn with_password_and_rate_limiter(
        db: Arc<OmniKV>,
        bind_addr: &str,
        pgwire_password: &str,
        rate_limiter: Arc<RateLimiter>,
    ) -> Self {
        let txn_manager = Arc::new(TransactionManager::new(db.clone()));
        Self {
            db,
            bind_addr: bind_addr.to_string(),
            max_connections: 32,
            rate_limiter,
            pgwire_password: pgwire_password.to_string(),
            security_policy: default_security_policy(),
            txn_manager,
            tls_config: None,
        }
    }

    /// Attaches the TLS configuration used to answer an SSLRequest with 'S'.
    /// Without it the listener answers 'N' and the password crosses the wire
    /// in cleartext.
    #[must_use]
    pub fn with_tls_config(mut self, config: Option<Arc<rustls::ServerConfig>>) -> Self {
        self.tls_config = config;
        self
    }

    /// Returns the configured max connections.
    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    /// Returns the active cleartext-auth exposure policy.
    pub fn security_policy(&self) -> PgWireSecurityPolicy {
        self.security_policy
    }

    /// Starts the PostgreSQL wire protocol server with connection pooling.
    /// Uses a bounded thread pool to prevent resource exhaustion.
    pub fn start(&self) -> std::io::Result<()> {
        self.validate_security_policy()?;
        let listener = TcpListener::bind(&self.bind_addr)?;
        let transport = if self.tls_config.is_some() {
            "TLS"
        } else {
            "PLAINTEXT"
        };
        eprintln!(
            "[OmniKV] PostgreSQL wire protocol listening on {} (pool: {} max connections, {transport})",
            self.bind_addr, self.max_connections
        );
        self.serve(listener)
    }

    /// Checks the cleartext-auth exposure policy against the configured bind
    /// without binding or entering the accept loop, so callers can validate
    /// configuration before startup and tests can exercise the policy.
    pub fn validate_security_policy(&self) -> std::io::Result<()> {
        if self.security_policy == PgWireSecurityPolicy::RequirePrivateBind
            && self.tls_config.is_none()
            && !is_cleartext_safe_bind(&self.bind_addr)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "PgWire cleartext authentication refused on non-private bind {}; \
                     enable PgWire TLS or bind loopback/private",
                    self.bind_addr
                ),
            ));
        }
        Ok(())
    }

    /// Serve a bound, blocking listener until it fails.
    pub fn serve(&self, listener: TcpListener) -> std::io::Result<()> {
        // Bounded connection semaphore using a channel
        let (permit_tx, permit_rx) = std::sync::mpsc::sync_channel::<()>(self.max_connections);
        // Pre-fill permits
        for _ in 0..self.max_connections {
            let _ = permit_tx.send(());
        }

        // Anything but loopback gets no plaintext startup, private
        // networks included: a client that skips the SSLRequest would
        // send the password in the clear.
        let require_tls = self.tls_config.is_some() && !is_loopback_bind(&self.bind_addr);

        let mut retrying = false;
        loop {
            let stream = match listener.accept() {
                Ok((stream, _)) => stream,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) if pending_connection_error(&err) => {
                    if retrying {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    retrying = true;
                    continue;
                }
                Err(err) => return Err(err),
            };
            retrying = false;
            permit_rx.recv().map_err(std::io::Error::other)?;
            let db = self.db.clone();
            let rate_limiter = self.rate_limiter.clone();
            let pgwire_password = self.pgwire_password.clone();
            let txn_manager = self.txn_manager.clone();
            let tls_config = self.tls_config.clone();
            let release_tx = permit_tx.clone();
            std::thread::spawn(move || {
                if let Err(e) = handle_connection(
                    db,
                    stream,
                    rate_limiter,
                    &pgwire_password,
                    txn_manager,
                    tls_config,
                    require_tls,
                ) {
                    eprintln!("[OmniKV] Connection error: {}", e);
                }
                let _ = release_tx.send(());
            });
        }
    }
}

fn pending_connection_error(err: &std::io::Error) -> bool {
    use std::io::ErrorKind::{ConnectionAborted, ConnectionReset, TimedOut};
    if matches!(err.kind(), ConnectionAborted | ConnectionReset | TimedOut) {
        return true;
    }
    // Linux accept(2) also reports pending network errors from the new socket.
    #[cfg(target_os = "linux")]
    {
        use rustix::io::Errno;
        matches!(
            Errno::from_io_error(err),
            Some(
                Errno::NETDOWN
                    | Errno::PROTO
                    | Errno::NOPROTOOPT
                    | Errno::HOSTDOWN
                    | Errno::NONET
                    | Errno::HOSTUNREACH
                    | Errno::OPNOTSUPP
                    | Errno::NETUNREACH
            )
        )
    }
    #[cfg(not(target_os = "linux"))]
    false
}

fn default_pgwire_rate_limiter() -> Arc<RateLimiter> {
    Arc::new(RateLimiter::new(
        DEFAULT_PGWIRE_RATE_LIMIT_PER_SEC,
        DEFAULT_PGWIRE_RATE_LIMIT_BURST,
        DEFAULT_PGWIRE_RATE_LIMIT_MAX_USERS,
    ))
}

/// Handle a single PostgreSQL client connection.
fn handle_connection(
    db: Arc<OmniKV>,
    stream: std::net::TcpStream,
    rate_limiter: Arc<RateLimiter>,
    pgwire_password: &str,
    txn_manager: Arc<TransactionManager>,
    tls_config: Option<Arc<rustls::ServerConfig>>,
    require_tls: bool,
) -> std::io::Result<()> {
    // Phase 1: Startup handshake
    if pgwire_password.is_empty() {
        tracing::error!("PgWire password is empty — PGWire connections will be rejected");
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "OMNI_PGWIRE_PASSWORD not configured",
        ));
    }
    let mut stream = handle_startup(
        PgStream::Plain(stream),
        pgwire_password,
        tls_config.as_ref(),
        require_tls,
    )?;

    // Per-connection session state; the transaction manager is the
    // server-wide shared one (cross-connection SSI history).
    let tm = txn_manager;
    let mut conn = ConnectionState::new();
    let client_id = stream
        .peer_addr()
        .map(|addr| format!("pgwire:ip:{}", addr.ip()))
        .unwrap_or_else(|_| "pgwire:unknown".to_string());

    let result = (|| {
        loop {
            let mut msg_type = [0u8; 1];
            if stream.read_exact(&mut msg_type).is_err() {
                // Client disconnected — clean up any open transaction.
                // tm.abort unregisters the snapshot AND removes the txn
                // from the shared manager's active set — a bare unregister
                // would pin history pruning at this txn's read_seq forever.
                if let Some(mut txn) = conn.txn.take() {
                    tm.abort(&mut txn);
                }
                break;
            }

            if conn.extended_error_pending && !matches!(msg_type[0], SYNC_MSG | TERMINATE_MSG) {
                read_message_body(&mut stream)?;
                continue;
            }
            match msg_type[0] {
                QUERY_MSG => {
                    let body = read_message_body(&mut stream)?;
                    conn.finish_implicit(&tm, &mut stream)?;
                    conn.named_statements.remove("");
                    conn.portals.remove("");
                    if let Err(retry_after_ms) =
                        acquire_pgwire_query_permit(&rate_limiter, &client_id)
                    {
                        conn.txn_failed = conn.txn.is_some();
                        send_error(
                            &mut stream,
                            "ERROR",
                            "53300",
                            &format!("rate limit exceeded; retry after {retry_after_ms}ms"),
                        )?;
                        send_ready_for_query_status(&mut stream, conn.ready_status())?;
                        continue;
                    }
                    conn.extended_error_pending = false;
                    match decode_query_message_body(&body) {
                        Ok(sql) => handle_query(&db, &tm, &mut conn, &mut stream, sql)?,
                        Err((code, msg)) => {
                            if conn.txn.is_some() {
                                conn.txn_failed = true;
                            }
                            send_error(&mut stream, "ERROR", code, &msg)?;
                            send_ready_for_query_status(&mut stream, conn.ready_status())?;
                        }
                    }
                }
                PARSE_MSG => {
                    let body = read_message_body(&mut stream)?;
                    handle_parse(&mut conn, &mut stream, &body, &rate_limiter, &client_id)?;
                }
                BIND_MSG => {
                    let body = read_message_body(&mut stream)?;
                    handle_bind(&db, &mut conn, &mut stream, &body)?;
                }
                DESCRIBE_MSG => {
                    let body = read_message_body(&mut stream)?;
                    handle_describe(&db, &mut conn, &mut stream, &body)?;
                }
                EXECUTE_MSG => {
                    let body = read_message_body(&mut stream)?;
                    handle_execute(
                        &db,
                        &tm,
                        &mut conn,
                        &mut stream,
                        &body,
                        &rate_limiter,
                        &client_id,
                    )?;
                }
                CLOSE_MSG => {
                    let body = read_message_body(&mut stream)?;
                    handle_close(&mut conn, &mut stream, &body)?;
                }
                FLUSH_MSG => {
                    let body = read_message_body(&mut stream)?;
                    if !body.is_empty() {
                        if !conn.extended_error_pending {
                            extended_protocol_error(
                                &mut stream,
                                &mut conn,
                                "08P01",
                                "Flush message has unexpected trailing bytes",
                            )?;
                        }
                    } else {
                        // Flush has no body beyond the length; just drain the socket.
                        let _ = stream.flush();
                    }
                }
                SYNC_MSG => {
                    let body = read_message_body(&mut stream)?;
                    conn.extended_error_pending = false;
                    if conn.txn.is_none() {
                        conn.portals.clear();
                    }
                    if !body.is_empty() {
                        if conn.txn.is_some() {
                            conn.txn_failed = true;
                        }
                        send_error(
                            &mut stream,
                            "ERROR",
                            "08P01",
                            "Sync message has unexpected trailing bytes",
                        )?;
                    }
                    conn.finish_implicit(&tm, &mut stream)?;
                    send_ready_for_query_status(&mut stream, conn.ready_status())?;
                }
                TERMINATE_MSG => {
                    let _ = read_message_body(&mut stream)?;
                    // Clean up any open transaction through the shared
                    // manager so active-txn tracking and metrics stay true.
                    if let Some(mut txn) = conn.txn.take() {
                        tm.abort(&mut txn);
                    }
                    break;
                }
                _ => {
                    let _ = read_message_body(&mut stream)?;
                    send_error(&mut stream, "ERROR", "XX000", "Unsupported message type")?;
                    send_ready_for_query_status(&mut stream, conn.ready_status())?;
                }
            }
        }
        Ok(())
    })();
    if let Some(mut txn) = conn.txn.take() {
        tm.abort(&mut txn);
    }
    result
}

fn acquire_pgwire_query_permit(rate_limiter: &RateLimiter, client_id: &str) -> Result<(), u64> {
    rate_limiter
        .try_acquire(client_id)
        .map(|_| ())
        .inspect_err(|_| {
            metrics_prometheus::record_rate_limit_rejection("pgwire");
        })
}

/// PostgreSQL wire protocol negotiation codes sent as the first Int32 after
/// the 4-byte length prefix.
/// 196608 (0x00030000) is protocol version 3.0 (a StartupMessage).
/// 80877103 (0x04D2162F) is the SSLRequest negotiation packet.
/// 80877104 (0x04D21630) is the GSSENCRequest negotiation packet.
/// 80877102 (0x04D2162E) is the CancelRequest packet (16 bytes total).
const PROTOCOL_VERSION_3_0: u32 = 196_608;
const SSL_REQUEST_CODE: u32 = 80_877_103;
const GSS_ENC_REQUEST_CODE: u32 = 80_877_104;
const CANCEL_REQUEST_CODE: u32 = 80_877_102;

/// Maximum number of negotiation packets (SSLRequest / GSSENCRequest) accepted
/// before the StartupMessage. PostgreSQL treats repeated negotiation as a
/// protocol violation; bounding it here prevents a trivial pre-auth spin loop.
/// The bound applies only to negotiation packets — the StartupMessage itself
/// is always readable after any number of negotiations within the bound.
const MAX_STARTUP_NEGOTIATION_MESSAGES: usize = 8;

/// Handle the startup handshake with password authentication.
///
/// Reads the startup message, sends AuthenticationCleartextPassword,
/// reads the PasswordMessage, validates against OMNI_PGWIRE_PASSWORD,
/// and only sends AuthenticationOk on success.
///
/// Clients running libpq defaults (psql, JDBC, psycopg2, pg8000, node-postgres)
/// send an SSLRequest before the StartupMessage. Per the PostgreSQL protocol,
/// the reply is a single byte: 'S' to upgrade to TLS, 'N' to stay on the
/// current (plaintext) connection. An upgrade swaps the stream for a rustls
/// session over the same socket, and the negotiated stream is returned so the
/// query loop speaks the transport the client asked for.
fn handle_startup(
    mut stream: PgStream,
    expected_password: &str,
    tls_config: Option<&Arc<rustls::ServerConfig>>,
    require_tls: bool,
) -> std::io::Result<PgStream> {
    let mut negotiation_packets = 0usize;
    loop {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let len = u32::from_be_bytes(len_buf) as usize;
        let body_len = validate_pgwire_body_len(len, "startup message")?;
        if body_len < 4 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "startup message too short for a protocol version",
            ));
        }
        let mut code_buf = [0u8; 4];
        stream.read_exact(&mut code_buf)?;
        let protocol_code = u32::from_be_bytes(code_buf);

        match protocol_code {
            SSL_REQUEST_CODE | GSS_ENC_REQUEST_CODE => {
                negotiation_packets += 1;
                if negotiation_packets > MAX_STARTUP_NEGOTIATION_MESSAGES {
                    send_error_response(
                        &mut stream,
                        "08P01",
                        "too many negotiation requests before startup",
                    )?;
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "too many negotiation requests before startup",
                    ));
                }
                if protocol_code == SSL_REQUEST_CODE
                    && let Some(config) = tls_config
                {
                    stream.write_all(b"S")?;
                    stream = upgrade_to_tls(stream, config)?;
                } else {
                    // GSSAPI encryption is not supported, and a listener
                    // without certificate material has nothing to negotiate
                    // with. The client falls back to plaintext.
                    stream.write_all(b"N")?;
                }
            }
            CANCEL_REQUEST_CODE => {
                // A dedicated connection carrying a query-cancel request
                // (process ID + secret key follow the code). OmniKV does not
                // issue backend keys, so a cancel can never match; drain the
                // frame and close the connection, as PostgreSQL does for an
                // unknown backend key.
                let mut rest = vec![0u8; body_len - 4];
                stream.read_exact(&mut rest)?;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    "cancel request for unknown backend key",
                ));
            }
            PROTOCOL_VERSION_3_0 => {
                // Real StartupMessage: the protocol code is consumed, drain
                // the remaining key/value parameters to stay framing-aligned.
                let mut params = vec![0u8; body_len - 4];
                stream.read_exact(&mut params)?;
                if require_tls && !stream.is_tls() {
                    send_error_response(
                        &mut stream,
                        "28000",
                        "TLS is required on this listener; connect with sslmode=require",
                    )?;
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "plaintext startup on a bind that requires TLS",
                    ));
                }
                break;
            }
            _ => {
                send_error_response(
                    &mut stream,
                    "08P01",
                    &format!("unsupported protocol version {protocol_code}"),
                )?;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "unsupported startup protocol version",
                ));
            }
        }
    }

    // Request cleartext password
    // AuthenticationCleartextPassword: 'R' + int32(8) + int32(3)
    let mut auth_req = Vec::with_capacity(9);
    auth_req.push(b'R');
    auth_req.extend_from_slice(&8u32.to_be_bytes());
    auth_req.extend_from_slice(&3u32.to_be_bytes());
    stream.write_all(&auth_req)?;

    // Read PasswordMessage: 'p' + int32(len) + password + '\0'
    let mut msg_type = [0u8; 1];
    stream.read_exact(&mut msg_type)?;
    if msg_type[0] != b'p' {
        send_error_response(&mut stream, "28P01", "password message expected")?;
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "password message expected",
        ));
    }
    let mut plen_buf = [0u8; 4];
    stream.read_exact(&mut plen_buf)?;
    let plen = u32::from_be_bytes(plen_buf) as usize;
    let password_len = validate_pgwire_body_len(plen, "password message")?;
    let mut pw_buf = vec![0u8; password_len];
    stream.read_exact(&mut pw_buf)?;
    // Password is null-terminated
    let supplied = pw_buf.split(|&b| b == 0).next().unwrap_or(&[]);
    let supplied = match std::str::from_utf8(supplied) {
        Ok(s) => s,
        Err(_) => {
            send_error_response(&mut stream, "28P01", "password is not valid UTF-8")?;
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "password message is not valid UTF-8",
            ));
        }
    };

    if !constant_time_eq(supplied.as_bytes(), expected_password.as_bytes()) {
        tracing::warn!("PGWire authentication failed — bad password");
        send_error_response(&mut stream, "28P01", "password authentication failed")?;
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "password authentication failed",
        ));
    }

    // AuthenticationOk: 'R' + int32(8) + int32(0)
    let mut ok = Vec::with_capacity(9);
    ok.push(b'R');
    ok.extend_from_slice(&8u32.to_be_bytes());
    ok.extend_from_slice(&0u32.to_be_bytes());
    stream.write_all(&ok)?;

    send_parameter_status(&mut stream, "server_version", "15.0 (OmniKV)")?;
    send_parameter_status(&mut stream, "server_encoding", "UTF8")?;
    send_parameter_status(&mut stream, "client_encoding", "UTF8")?;
    send_parameter_status(&mut stream, "DateStyle", "ISO, MDY")?;
    send_parameter_status(&mut stream, "integer_datetimes", "on")?;
    send_ready_for_query_status(&mut stream, b'I')?;
    Ok(stream)
}

/// Send an ErrorResponse message to the client.
fn send_error_response(stream: &mut PgStream, code: &str, message: &str) -> std::io::Result<()> {
    // 'E' + int32(len) + 'S' + "ERROR\0" + 'C' + code + '\0' + 'M' + message + '\0' + '\0'
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"ERROR\0");
    payload.push(b'C');
    payload.extend_from_slice(code.as_bytes());
    payload.push(0);
    payload.push(b'M');
    payload.extend_from_slice(message.as_bytes());
    payload.push(0);
    payload.push(0); // terminator
    let total_len = (payload.len() + 4) as u32;
    let mut msg = Vec::with_capacity(1 + 4 + payload.len());
    msg.push(b'E');
    msg.extend_from_slice(&total_len.to_be_bytes());
    msg.extend_from_slice(&payload);
    stream.write_all(&msg)
}

/// Decode a Simple Query ('Q') message body: must be a single NUL-terminated
/// UTF-8 string with no trailing bytes, matching PostgreSQL's `pq_getmsgstring`
/// (`08P01`) and `pg_client_to_server` (`22021`) checks.
fn decode_query_message_body(body: &[u8]) -> Result<&str, (&'static str, String)> {
    let Some(end) = body.iter().position(|&b| b == 0) else {
        return Err((
            "08P01",
            "Query message is missing its null terminator".to_string(),
        ));
    };
    if end + 1 != body.len() {
        return Err((
            "08P01",
            "Query message has unexpected trailing bytes".to_string(),
        ));
    }
    std::str::from_utf8(&body[..end]).map_err(|e| {
        (
            "22021",
            format!("invalid byte sequence for encoding \"UTF8\": {e}"),
        )
    })
}

/// Read a message body (length-prefixed).
fn read_message_body(stream: &mut PgStream) -> std::io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let body_len = validate_pgwire_body_len(len, "message")?;
    let mut body = vec![0u8; body_len];
    stream.read_exact(&mut body)?;
    Ok(body)
}

fn validate_pgwire_body_len(len: usize, context: &str) -> std::io::Result<usize> {
    if len < 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{context} too short"),
        ));
    }

    let body_len = len - 4;
    if body_len > MAX_PGWIRE_PACKET_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{context} packet too large"),
        ));
    }

    Ok(body_len)
}

// =====================================================================
// Extended Query Protocol (Parse / Bind / Describe / Execute / Sync)
// =====================================================================

/// Reads a null-terminated UTF-8 string from the front of `buf`, returning the
/// string and the rest of the buffer. Missing NUL reports `08P01`; invalid UTF-8
/// reports `22021`, matching PostgreSQL.
fn take_cstr<'a>(buf: &'a [u8], what: &str) -> Result<(&'a str, &'a [u8]), (&'static str, String)> {
    let end = buf
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| ("08P01", format!("{what} is missing its null terminator")))?;
    let s = std::str::from_utf8(&buf[..end]).map_err(|e| {
        (
            "22021",
            format!("invalid byte sequence for encoding \"UTF8\" in {what}: {e}"),
        )
    })?;
    Ok((s, &buf[end + 1..]))
}

/// Whether the shared execution core accepts `sql_trimmed` — mirrors
/// its acceptance order exactly: empty statements, the whitespace-
/// normalized transaction keywords (with the `AND [NO] CHAIN` suffix
/// stripped only for the termination commands, as the core does), `SET`,
/// the `SELECT 1` / `SELECT VERSION` shortcuts, the SQL grammar, and
/// finally the legacy KV grammar. Parse rejects anything this returns
/// false for, at Parse time — the same text the core would reject with
/// `42601` at first Execute, which is how PostgreSQL reports it.
fn is_select_version_shortcut(normalized: &str) -> bool {
    matches!(
        normalized,
        "SELECT VERSION()" | "SELECT VERSION ()" | "SELECT VERSION( )" | "SELECT VERSION ( )"
    )
}

#[derive(Debug, PartialEq, Eq)]
enum DeallocateTarget {
    All,
    Named(String),
}

/// Parses PostgreSQL DEALLOCATE [ PREPARE ] { name | ALL }.
///
/// Unquoted identifiers fold ASCII letters to lowercase (matching PostgreSQL);
/// double-quoted identifiers preserve case and unescape "" to ".
/// Standard drivers such as psycopg v3 emit DEALLOCATE ALL on rollback and
/// DEALLOCATE "<name>" when evicting cached prepared statements.
fn parse_deallocate_command(sql_trimmed: &str) -> Option<DeallocateTarget> {
    let mut parts = sql_trimmed.splitn(2, char::is_whitespace);
    let head = parts.next()?;
    if !head.eq_ignore_ascii_case("DEALLOCATE") {
        return None;
    }
    let mut rest = parts.next()?.trim();
    if rest.is_empty() {
        return None;
    }
    if let Some((first, after)) = rest.split_once(char::is_whitespace)
        && first.eq_ignore_ascii_case("PREPARE")
    {
        rest = after.trim();
        if rest.is_empty() {
            return None;
        }
    }
    if rest.eq_ignore_ascii_case("ALL") {
        return Some(DeallocateTarget::All);
    }
    if let Some(quoted) = rest.strip_prefix('"') {
        let mut name = String::new();
        let mut chars = quoted.chars().peekable();
        let mut closed = false;
        while let Some(ch) = chars.next() {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                    name.push('"');
                } else {
                    closed = true;
                    break;
                }
            } else {
                name.push(ch);
            }
        }
        if !closed || chars.next().is_some() || name.is_empty() {
            return None;
        }
        return Some(DeallocateTarget::Named(name));
    }
    if rest.contains(char::is_whitespace) || rest.eq_ignore_ascii_case("PREPARE") {
        return None;
    }
    let mut chars = rest.chars();
    let first = chars.next()?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return None;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$') {
        return None;
    }
    Some(DeallocateTarget::Named(rest.to_ascii_lowercase()))
}

fn statement_is_accepted_by_core(sql_trimmed: &str) -> bool {
    let normalized = sql_trimmed
        .to_uppercase()
        .split_whitespace()
        .collect::<Vec<&str>>()
        .join(" ");
    if normalized.is_empty() {
        return true;
    }
    // Termination commands accept the chain suffix; nothing else does —
    // ordinary SQL may end in the word CHAIN as a column name.
    let mut stripped = normalized.as_str();
    if normalized
        .split(' ')
        .next()
        .is_some_and(|first| matches!(first, "COMMIT" | "END" | "ROLLBACK" | "ABORT"))
    {
        if let Some(rest) = normalized.strip_suffix(" AND NO CHAIN") {
            stripped = rest;
        } else if let Some(rest) = normalized.strip_suffix(" AND CHAIN") {
            stripped = rest;
        }
    }
    if matches!(
        stripped,
        "BEGIN"
            | "BEGIN WORK"
            | "BEGIN TRANSACTION"
            | "START TRANSACTION"
            | "COMMIT"
            | "COMMIT WORK"
            | "COMMIT TRANSACTION"
            | "END"
            | "END WORK"
            | "END TRANSACTION"
            | "ROLLBACK"
            | "ROLLBACK WORK"
            | "ROLLBACK TRANSACTION"
            | "ABORT"
            | "ABORT WORK"
            | "ABORT TRANSACTION"
    ) {
        return true;
    }
    if normalized == "SET" || normalized.starts_with("SET ") {
        return true;
    }
    if is_select_version_shortcut(&normalized) || parse_deallocate_command(sql_trimmed).is_some() {
        return true;
    }
    crate::sql::parse_sql(sql_trimmed).is_ok() || query::parse_query(sql_trimmed).is_ok()
}

fn check_failed_transaction(conn: &ConnectionState, sql: &str) -> bool {
    conn.txn_failed
        && !matches!(
            sql.trim_end_matches(';')
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .to_ascii_uppercase()
                .as_str(),
            "COMMIT" | "ROLLBACK" | "END" | "ABORT"
        )
}

fn named_count<T>(entries: &HashMap<String, T>) -> usize {
    entries.len() - usize::from(entries.contains_key(""))
}

/// Parse replaces only the unnamed statement. Bound portals keep their own SQL.
fn handle_parse(
    conn: &mut ConnectionState,
    stream: &mut PgStream,
    body: &[u8],
    rate_limiter: &RateLimiter,
    client_id: &str,
) -> std::io::Result<()> {
    if conn.extended_error_pending {
        return Ok(());
    }
    if let Err(retry_after_ms) = acquire_pgwire_query_permit(rate_limiter, client_id) {
        conn.extended_error_pending = true;
        conn.txn_failed = conn.txn.is_some();
        send_error(
            stream,
            "ERROR",
            "53300",
            &format!("rate limit exceeded; retry after {retry_after_ms}ms"),
        )?;
        return Ok(());
    }

    let (name, rest) = match take_cstr(body, "statement name") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };
    let (sql, rest) = match take_cstr(rest, "query text") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };
    // rest is: int16 parameter-type count, then that many int32 OIDs.
    if rest.len() < 2 {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Parse message is missing the parameter type count",
        );
    }
    let raw_param_count = i16::from_be_bytes([rest[0], rest[1]]);
    let Ok(param_count) = usize::try_from(raw_param_count) else {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Parse message has negative parameter type count",
        );
    };
    let expected_rest = 2 + param_count * 4;
    if rest.len() < expected_rest {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Parse message parameter type list is truncated",
        );
    }
    if rest.len() > expected_rest {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Parse message has unexpected trailing bytes",
        );
    }
    let mut param_oids = Vec::with_capacity(param_count);
    for i in 0..param_count {
        let at = 2 + i * 4;
        param_oids.push(u32::from_be_bytes([
            rest[at],
            rest[at + 1],
            rest[at + 2],
            rest[at + 3],
        ]));
    }

    if name.is_empty() {
        conn.named_statements.remove("");
    }
    if check_failed_transaction(conn, sql) {
        return extended_protocol_error(stream, conn, "25P02", "current transaction is aborted");
    }
    // Parse-check NOW: PostgreSQL reports statement syntax errors at
    // Parse time, not at first Execute. Acceptance mirrors the shared
    // execution core exactly (see statement_is_accepted_by_core), so
    // nothing Parse accepts here fails there, and anything rejected
    // here is the exact text the core would reject with 42601.
    let sql_trimmed = sql.trim().trim_end_matches(';');
    if !statement_is_accepted_by_core(sql_trimmed) {
        let near = sql_trimmed.split_whitespace().next().unwrap_or_default();
        let msg = format!("syntax error at or near \"{near}\"");
        return extended_protocol_error(stream, conn, "42601", &msg);
    }

    // The execution core parses again at Execute time, which keeps
    // transaction semantics identical between protocols. PostgreSQL rejects
    // redefining an existing named statement with 42P05 (clients must Close
    // or DEALLOCATE first), while replacing the unnamed slot `""` is allowed
    // and never destroys portals bound from prior unnamed statements.
    if !name.is_empty() && conn.named_statements.contains_key(name) {
        let msg = format!("prepared statement \"{name}\" already exists");
        return extended_protocol_error(stream, conn, "42P05", &msg);
    }
    if !name.is_empty() && named_count(&conn.named_statements) >= MAX_PGWIRE_PREPARED_STATEMENTS {
        let msg = format!(
            "too many prepared statements (max {MAX_PGWIRE_PREPARED_STATEMENTS}); close some first"
        );
        return extended_protocol_error(stream, conn, "54000", &msg);
    }
    let stmt_id = conn.next_statement_id;
    let new_stmt = PreparedStatement {
        id: stmt_id,
        sql: sql.to_string(),
        param_oids,
        described_columns: None,
    };
    let freed = conn
        .named_statements
        .get(name)
        .map_or(0, |old| name.len().saturating_add(old.approx_bytes()));
    let added = name.len().saturating_add(new_stmt.approx_bytes());
    let projected = conn
        .retained_bytes()
        .saturating_sub(freed)
        .saturating_add(added);
    if projected > MAX_PGWIRE_CONNECTION_RETAINED_BYTES {
        let msg = format!(
            "PgWire connection retained memory ({projected} bytes) exceeds maximum of {MAX_PGWIRE_CONNECTION_RETAINED_BYTES} bytes; close statements or portals first"
        );
        return extended_protocol_error(stream, conn, "54000", &msg);
    }
    conn.next_statement_id = conn.next_statement_id.wrapping_add(1);
    conn.named_statements.insert(name.to_string(), new_stmt);

    // Reply ParseComplete: '1' + int32(4).
    let msg = [PARSE_COMPLETE, 0, 0, 0, 4];
    stream.write_all(&msg)
}

/// Handles a Bind ('B') message: resolve the statement (by name or the
/// unnamed statement), bind the parameter values into a portal, and reply
/// BindComplete. A Bind of an unknown statement is a 26000 error that aborts
/// the pipeline until Sync.
fn handle_bind(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    stream: &mut PgStream,
    body: &[u8],
) -> std::io::Result<()> {
    if conn.extended_error_pending {
        return Ok(());
    }

    let (portal_name, rest) = match take_cstr(body, "portal name") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };
    let (stmt_name, rest) = match take_cstr(rest, "statement name") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };

    let (stmt_id, sql, stmt_param_oids, stmt_described_columns) =
        match conn.named_statements.get(stmt_name) {
            Some(stmt) => (
                stmt.id,
                stmt.sql.clone(),
                stmt.param_oids.clone(),
                stmt.described_columns.clone(),
            ),
            None => {
                let msg = format!("prepared statement \"{stmt_name}\" does not exist");
                return extended_protocol_error(stream, conn, "26000", &msg);
            }
        };

    if !portal_name.is_empty() && conn.portals.contains_key(portal_name) {
        return extended_protocol_error(stream, conn, "42P03", "portal already exists");
    }
    if check_failed_transaction(conn, &sql) {
        return extended_protocol_error(stream, conn, "25P02", "current transaction is aborted");
    }
    // The three Bind lists are each: int16 count, then entries. Format
    // codes are int16 each (0 = text, 1 = binary); values are int32 length
    // + bytes with -1 meaning NULL. A format-code count of 0 means "all
    // text", and a count of 1 means "applies to all parameters".
    let (format_codes, rest) = match read_bind_list(rest, "parameter format codes", true) {
        Ok(v) => v,
        Err(e) => return extended_protocol_error(stream, conn, "08P01", &e),
    };
    let (raw_values, rest) = match read_bind_list(rest, "parameter values", false) {
        Ok(v) => v,
        Err(e) => return extended_protocol_error(stream, conn, "08P01", &e),
    };
    let (result_formats, rest) = match read_bind_list(rest, "result format codes", true) {
        Ok(v) => v,
        Err(e) => return extended_protocol_error(stream, conn, "08P01", &e),
    };
    if !rest.is_empty() {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Bind message has unexpected trailing bytes",
        );
    }
    // PostgreSQL wire rule: result format code count must be 0 (all text),
    // 1 (applies to every result column), or equal to the result column count.
    if result_formats.len() > 1 {
        let expected_result_cols = match describe_sql_text_columns(db, conn, &sql, &stmt_param_oids)
        {
            Ok(Some(cols)) => cols.len(),
            Ok(None) => 0,
            Err((code, msg)) => return extended_protocol_error(stream, conn, code, &msg),
        };
        if result_formats.len() != expected_result_cols {
            let msg = format!(
                "bind message has {} result formats but query has {expected_result_cols} columns",
                result_formats.len()
            );
            return extended_protocol_error(stream, conn, "08P01", &msg);
        }
    }
    // Only text result format (0) is implemented. Accepting a binary
    // request and then emitting text frames would make clients decode
    // garbage; reject at Bind with a protocol error naming the gap,
    // which is exactly the failure PostgreSQL gives for an unsupported
    // format rather than a silent mismatch.
    if result_formats.iter().any(Option::is_some) {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "binary result format is not supported; request text format (0)",
        );
    }

    if format_codes.len() > 1 && format_codes.len() != raw_values.len() {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "parameter format code count does not match parameter count",
        );
    }
    let expected_params = crate::sql::count_statement_params(&sql).max(stmt_param_oids.len());
    if raw_values.len() != expected_params {
        let msg = format!(
            "bind message supplies {} parameters, but prepared statement \"{stmt_name}\" requires {expected_params}",
            raw_values.len()
        );
        return extended_protocol_error(stream, conn, "08P01", &msg);
    }
    let mut params: Vec<Option<String>> = Vec::with_capacity(raw_values.len());
    let mut decoded_bytes = 0usize;
    for (idx, raw) in raw_values.into_iter().enumerate() {
        let Some(bytes) = raw else {
            params.push(None);
            continue;
        };
        let is_binary = match format_codes.len() {
            0 => false,
            1 => format_codes[0].is_some(),
            _ => format_codes[idx].is_some(),
        };
        let oid = stmt_param_oids.get(idx).copied().unwrap_or(0);
        let decoded = if is_binary {
            decode_binary_pg_param(oid, &bytes)
        } else {
            decode_text_pg_param(oid, &bytes)
        };
        match decoded {
            Ok(value) => {
                decoded_bytes = decoded_bytes.saturating_add(value.len());
                if decoded_bytes > MAX_PGWIRE_CONNECTION_RETAINED_BYTES {
                    return extended_protocol_error(
                        stream,
                        conn,
                        "54000",
                        "decoded parameters exceed PgWire memory budget",
                    );
                }
                params.push(Some(value));
            }
            Err((code, msg)) => return extended_protocol_error(stream, conn, code, &msg),
        }
    }
    if !portal_name.is_empty() && named_count(&conn.portals) >= MAX_PGWIRE_PORTALS {
        let msg = format!("too many portals (max {MAX_PGWIRE_PORTALS}); close some first");
        return extended_protocol_error(stream, conn, "54000", &msg);
    }
    let new_portal = Portal {
        sql,
        source_statement: stmt_name.to_string(),
        source_statement_id: stmt_id,
        param_oids: stmt_param_oids,
        params,
        described_columns: stmt_described_columns,
        suspended_rows: None,
        completed: None,
    };
    let freed = conn.portals.get(portal_name).map_or(0, |old| {
        portal_name.len().saturating_add(old.approx_bytes())
    });
    let added = portal_name.len().saturating_add(new_portal.approx_bytes());
    let projected = conn
        .retained_bytes()
        .saturating_sub(freed)
        .saturating_add(added);
    if projected > MAX_PGWIRE_CONNECTION_RETAINED_BYTES {
        let msg = format!(
            "PgWire connection retained memory ({projected} bytes) exceeds maximum of {MAX_PGWIRE_CONNECTION_RETAINED_BYTES} bytes; close portals or prepared statements first"
        );
        return extended_protocol_error(stream, conn, "54000", &msg);
    }
    conn.portals.insert(portal_name.to_string(), new_portal);

    // Reply BindComplete: '2' + int32(4).
    let msg = [BIND_COMPLETE, 0, 0, 0, 4];
    stream.write_all(&msg)
}

/// One decoded Bind list entry: `None` is a NULL value (or the "all text"
/// format-code slot), `Some(bytes)` is a raw value (or a non-text format).
type BindList = Vec<Option<Vec<u8>>>;

/// Reads one of Bind's int16-count-prefixed lists. When `is_format` is set,
/// entries are int16 format codes (0 text, 1 binary) and are returned as
/// Some(code) / None for "all text"; value entries are int32 length + bytes
/// with -1 as NULL.
fn read_bind_list<'a>(
    buf: &'a [u8],
    what: &str,
    is_format: bool,
) -> Result<(BindList, &'a [u8]), String> {
    if buf.len() < 2 {
        return Err(format!("{what} is missing its count"));
    }
    let count = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let mut rest = &buf[2..];
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if is_format {
            if rest.len() < 2 {
                return Err(format!("{what} entry is truncated"));
            }
            let code = i16::from_be_bytes([rest[0], rest[1]]);
            rest = &rest[2..];
            match code {
                0 => out.push(None),
                1 => out.push(Some(vec![1])),
                other => return Err(format!("unsupported {what} code {other}")),
            }
        } else {
            if rest.len() < 4 {
                return Err(format!("{what} entry is truncated"));
            }
            let len = i32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            rest = &rest[4..];
            match len {
                -1 => out.push(None),
                n if n < 0 => {
                    return Err(format!("invalid negative {what} length {n}"));
                }
                n => {
                    let n = usize::try_from(n).map_err(|_| format!("{what} length is huge"))?;
                    if rest.len() < n {
                        return Err(format!("{what} entry is truncated"));
                    }
                    out.push(Some(rest[..n].to_vec()));
                    rest = &rest[n..];
                }
            }
        }
    }
    Ok((out, rest))
}

/// Validates and canonicalizes a text-format (format code 0) Bind parameter
/// against any parameter type OID explicitly declared in Parse. Unspecified
/// parameters (`oid == 0`) pass through verbatim after UTF-8 validation.
fn validate_pg_json_param(s: &str) -> Result<String, (&'static str, String)> {
    serde_json::from_str::<serde_json::Value>(s)
        .map_err(|e| ("22P02", format!("invalid input syntax for type json: {e}")))?;
    Ok(s.to_string())
}

fn decode_pg_utf8_no_nul(bytes: &[u8]) -> Result<&str, (&'static str, String)> {
    let s = std::str::from_utf8(bytes).map_err(|e| {
        (
            "22021",
            format!("invalid byte sequence for encoding \"UTF8\": {e}"),
        )
    })?;
    if s.contains('\0') {
        return Err((
            "22021",
            "invalid byte sequence for encoding \"UTF8\": 0x00".to_string(),
        ));
    }
    Ok(s)
}

fn decode_text_pg_param(oid: u32, bytes: &[u8]) -> Result<String, (&'static str, String)> {
    let s = decode_pg_utf8_no_nul(bytes)?;
    if oid == 0 {
        return Ok(s.to_string());
    }
    let trimmed = s.trim();
    match oid {
        16 => crate::sql::parse_pg_bool_literal(trimmed)
            .map(|b| b.to_string())
            .ok_or_else(|| {
                (
                    "22P02",
                    format!("invalid input syntax for type boolean: \"{s}\""),
                )
            }),
        21 => parse_pg_text_int::<i16>(s, "smallint"),
        23 => parse_pg_text_int::<i32>(s, "integer"),
        20 => parse_pg_text_int::<i64>(s, "bigint"),
        700 => trimmed
            .parse::<f32>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| if f == 0.0 { 0.0 } else { f }.to_string())
            .ok_or_else(|| {
                (
                    "22P02",
                    format!("invalid input syntax for type real: \"{s}\""),
                )
            }),
        701 => trimmed
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| if f == 0.0 { 0.0 } else { f }.to_string())
            .ok_or_else(|| {
                (
                    "22P02",
                    format!("invalid input syntax for type double precision: \"{s}\""),
                )
            }),
        1700 => crate::sql::normalize_exact_numeric_literal(trimmed).ok_or_else(|| {
            (
                "22P02",
                format!("invalid input syntax for type numeric: \"{s}\""),
            )
        }),
        114 | 3802 => validate_pg_json_param(s),
        2950 => crate::sql::parse_pg_uuid_literal(s).ok_or_else(|| {
            (
                "22P02",
                format!("invalid input syntax for type uuid: \"{s}\""),
            )
        }),
        _ => Ok(s.to_string()),
    }
}

fn parse_pg_text_int<T>(raw: &str, type_name: &str) -> Result<String, (&'static str, String)>
where
    T: std::str::FromStr + ToString,
{
    let trimmed = raw.trim();
    if let Ok(n) = trimmed.parse::<T>() {
        return Ok(n.to_string());
    }
    if crate::sql::is_unquoted_signed_digits(trimmed) {
        return Err((
            "22003",
            format!("value \"{raw}\" is out of range for type {type_name}"),
        ));
    }
    Err((
        "22P02",
        format!("invalid input syntax for type {type_name}: \"{raw}\""),
    ))
}

/// Decodes a PostgreSQL wire-protocol binary-encoded parameter (format code 1)
/// into its canonical SQL text representation based on the parameter type OID
/// declared in Parse.
fn decode_binary_pg_param(oid: u32, bytes: &[u8]) -> Result<String, (&'static str, String)> {
    match oid {
        // BOOL
        16 => match bytes {
            [0] => Ok("false".to_string()),
            [1] => Ok("true".to_string()),
            _ => Err((
                "22P03",
                "incorrect binary data format for bool parameter".to_string(),
            )),
        },
        // INT2
        21 => <[u8; 2]>::try_from(bytes)
            .map(|b| i16::from_be_bytes(b).to_string())
            .map_err(|_| {
                (
                    "22P03",
                    "incorrect binary data format for int2 parameter".to_string(),
                )
            }),
        // INT4
        23 => <[u8; 4]>::try_from(bytes)
            .map(|b| i32::from_be_bytes(b).to_string())
            .map_err(|_| {
                (
                    "22P03",
                    "incorrect binary data format for int4 parameter".to_string(),
                )
            }),
        // INT8
        20 => <[u8; 8]>::try_from(bytes)
            .map(|b| i64::from_be_bytes(b).to_string())
            .map_err(|_| {
                (
                    "22P03",
                    "incorrect binary data format for int8 parameter".to_string(),
                )
            }),
        // FLOAT4
        700 => {
            let arr = <[u8; 4]>::try_from(bytes).map_err(|_| {
                (
                    "22P03",
                    "incorrect binary data format for float4 parameter".to_string(),
                )
            })?;
            let val = f32::from_be_bytes(arr);
            if !val.is_finite() {
                return Err((
                    "22P03",
                    "non-finite float4 binary parameter is not supported".to_string(),
                ));
            }
            let normalized = if val == 0.0 { 0.0 } else { val };
            Ok(normalized.to_string())
        }
        // FLOAT8
        701 => {
            let arr = <[u8; 8]>::try_from(bytes).map_err(|_| {
                (
                    "22P03",
                    "incorrect binary data format for float8 parameter".to_string(),
                )
            })?;
            let val = f64::from_be_bytes(arr);
            if !val.is_finite() {
                return Err((
                    "22P03",
                    "non-finite float8 binary parameter is not supported".to_string(),
                ));
            }
            Ok(val.to_string())
        }
        // NUMERIC (base-10000 PostgreSQL wire encoding)
        1700 => decode_binary_pg_numeric(bytes),
        // TEXT, VARCHAR, BPCHAR, NAME
        25 | 1043 | 1042 | 19 => decode_pg_utf8_no_nul(bytes).map(str::to_string),
        // JSON
        114 => validate_pg_json_param(decode_pg_utf8_no_nul(bytes)?),
        // JSONB (leading version byte 1 + UTF-8 JSON)
        3802 => {
            if bytes.first() != Some(&1) {
                return Err(("22P03", "unsupported binary jsonb version".to_string()));
            }
            validate_pg_json_param(decode_pg_utf8_no_nul(&bytes[1..])?)
        }
        // UUID (16 raw bytes)
        2950 => {
            let b = <[u8; 16]>::try_from(bytes).map_err(|_| {
                (
                    "22P03",
                    "incorrect binary data format for uuid parameter".to_string(),
                )
            })?;
            Ok(format!(
                "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                b[0],
                b[1],
                b[2],
                b[3],
                b[4],
                b[5],
                b[6],
                b[7],
                b[8],
                b[9],
                b[10],
                b[11],
                b[12],
                b[13],
                b[14],
                b[15]
            ))
        }
        _ => Err((
            "08P01",
            format!("binary parameter format for OID {oid} is not supported; use text format (0)"),
        )),
    }
}

/// Decodes PostgreSQL's binary NUMERIC wire representation (base-10000 digits)
/// into a decimal string. Rejects NaN/Inf, malformed lengths, and oversized scales.
fn decode_binary_pg_numeric(bytes: &[u8]) -> Result<String, (&'static str, String)> {
    const MAX_NUMERIC_DIGITS: usize = 1024;
    const MAX_NUMERIC_SCALE: usize = 1000;
    if bytes.len() < 8 {
        return Err((
            "22P03",
            "truncated binary numeric parameter header".to_string(),
        ));
    }
    let ndigits = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
    let weight = i16::from_be_bytes([bytes[2], bytes[3]]) as i32;
    let sign = u16::from_be_bytes([bytes[4], bytes[5]]);
    let dscale = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;

    if ndigits > MAX_NUMERIC_DIGITS || dscale > MAX_NUMERIC_SCALE {
        return Err((
            "22P03",
            "binary numeric parameter exceeds supported precision".to_string(),
        ));
    }
    if bytes.len() != 8 + ndigits * 2 {
        return Err((
            "22P03",
            "incorrect binary data length for numeric parameter".to_string(),
        ));
    }
    let negative = match sign {
        0x0000 => false,
        0x4000 => true,
        _ => {
            return Err((
                "22P03",
                "special numeric values (NaN/Infinity) are not supported".to_string(),
            ));
        }
    };

    let mut digits = Vec::with_capacity(ndigits);
    for idx in 0..ndigits {
        let off = 8 + idx * 2;
        let d = u16::from_be_bytes([bytes[off], bytes[off + 1]]);
        if d >= 10_000 {
            return Err((
                "22P03",
                "out-of-range base-10000 digit in binary numeric parameter".to_string(),
            ));
        }
        digits.push(d);
    }

    let mut weight = weight;
    // Strip leading/trailing zero base-10000 digits (matching PostgreSQL strip_var)
    // so non-canonical inputs normalize cleanly and zero never carries a '-' sign.
    let mut start = 0usize;
    while start < digits.len() && digits[start] == 0 {
        start += 1;
        weight -= 1;
    }
    let mut end = digits.len();
    while end > start && digits[end - 1] == 0 {
        end -= 1;
    }
    let trimmed = &digits[start..end];

    if trimmed.is_empty() {
        return if dscale == 0 {
            Ok("0".to_string())
        } else {
            Ok(format!("0.{}", "0".repeat(dscale)))
        };
    }

    if weight > MAX_NUMERIC_DIGITS as i32 || weight < -(MAX_NUMERIC_DIGITS as i32) {
        return Err((
            "22P03",
            "binary numeric weight exceeds supported exponent range".to_string(),
        ));
    }

    // Retain all significant fractional digits even if dscale under-reports precision.
    let min_exp = weight - (trimmed.len() as i32 - 1);
    let actual_frac_digits = if min_exp < 0 {
        let last = trimmed[trimmed.len() - 1];
        let tail_sig = if last % 10 != 0 {
            4
        } else if last % 100 != 0 {
            3
        } else if last % 1000 != 0 {
            2
        } else {
            1
        };
        ((-min_exp - 1) as usize) * 4 + tail_sig
    } else {
        0
    };
    let effective_scale = dscale.max(actual_frac_digits);
    if effective_scale > MAX_NUMERIC_SCALE {
        return Err((
            "22P03",
            "binary numeric parameter exceeds supported precision".to_string(),
        ));
    }

    let mut out = String::new();
    if negative {
        out.push('-');
    }

    // Integer part: groups at exponent weight, weight - 1, ..., 0.
    if weight < 0 {
        out.push('0');
    } else {
        let int_groups = (weight as usize) + 1;
        for g in 0..int_groups {
            let d = trimmed.get(g).copied().unwrap_or(0);
            if g == 0 {
                out.push_str(&d.to_string());
            } else {
                out.push_str(&format!("{d:04}"));
            }
        }
    }

    // Fractional part: groups at exponent -1, -2, ..., padded to effective_scale.
    if effective_scale > 0 {
        out.push('.');
        let mut frac = String::new();
        let frac_groups = effective_scale.div_ceil(4);
        for fg in 0..frac_groups {
            let exp = -(fg as i32) - 1;
            let idx = weight - exp;
            let d = if idx >= 0 {
                trimmed.get(idx as usize).copied().unwrap_or(0)
            } else {
                0
            };
            frac.push_str(&format!("{d:04}"));
        }
        out.push_str(&frac[..effective_scale]);
    }
    Ok(out)
}

/// Derives a display label for a SELECT column for RowDescription, the
/// way PostgreSQL names result columns. `Star` and aggregates get their
/// canonical function labels; named columns keep their name.
fn select_column_label(col: &crate::sql::SelectColumn) -> String {
    use crate::sql::{AggFunc, SelectColumn, WindowFuncType};
    if let Some(alias) = col.alias() {
        return alias.to_string();
    }
    let func_name = |agg: &AggFunc| match agg {
        AggFunc::Count => "count",
        AggFunc::Sum => "sum",
        AggFunc::Avg => "avg",
        AggFunc::Min => "min",
        AggFunc::Max => "max",
    };
    let window_name = |w: &WindowFuncType| match w {
        WindowFuncType::RowNumber => "row_number",
        WindowFuncType::Rank => "rank",
        WindowFuncType::DenseRank => "dense_rank",
    };
    match col.unwrap_alias() {
        SelectColumn::Star => "?column?".to_string(),
        SelectColumn::Named(name) => name.clone(),
        SelectColumn::Qualified(_, column) => column.clone(),
        SelectColumn::Aggregate(func, arg) => format!("{}({arg})", func_name(func)),
        SelectColumn::WindowFunc { func, .. } => window_name(func).to_string(),
        SelectColumn::Aliased(..) => unreachable!("unwrap_alias removes alias layers"),
    }
}

fn sql_value_pg_oid(val: &crate::sql::SqlValue) -> i32 {
    match val {
        crate::sql::SqlValue::Integer(n) => {
            if i32::try_from(*n).is_ok() {
                23
            } else {
                20
            }
        }
        crate::sql::SqlValue::Float(_) => 701,
        crate::sql::SqlValue::Boolean(_) => 16,
        crate::sql::SqlValue::Text(_)
        | crate::sql::SqlValue::Null
        | crate::sql::SqlValue::Placeholder(_) => 25,
    }
}

fn catalog_for_connection(
    db: &Arc<OmniKV>,
    conn: &ConnectionState,
) -> std::sync::Arc<crate::catalog::Catalog> {
    if let Some(ref txn) = conn.txn {
        let catalog = crate::catalog::Catalog::at_snapshot(db.clone(), txn.read_seq);
        catalog.apply_txn_overlay(&txn.write_set);
        std::sync::Arc::new(catalog)
    } else {
        std::sync::Arc::new(crate::catalog::Catalog::new(db.clone()))
    }
}

fn table_column_pg_oid(
    row_format: crate::catalog::RowFormat,
    col_type: &crate::catalog::ColumnType,
) -> i32 {
    if row_format == crate::catalog::RowFormat::Legacy {
        return 25;
    }
    match col_type {
        // OmniKV INTEGER columns permit arbitrary-precision i128 values, so
        // advertise NUMERIC (1700) rather than INT8 (20) to prevent driver-side
        // i64 overflow while preserving numeric wire typing.
        crate::catalog::ColumnType::Integer => 1700,
        crate::catalog::ColumnType::Float => 701,
        crate::catalog::ColumnType::Boolean => 16,
        _ => 25,
    }
}

fn lookup_column_info_in_from(
    from: &crate::sql::FromClause,
    catalog: &crate::catalog::Catalog,
    target: &str,
) -> Option<(crate::catalog::RowFormat, crate::catalog::ColumnType)> {
    let tables: Vec<&str> = match from {
        crate::sql::FromClause::Table(t) => vec![t.as_str()],
        crate::sql::FromClause::Join { left, right, .. } => vec![left.as_str(), right.as_str()],
    };
    if let Some((qual, col_name)) = crate::sql::split_unquoted_dot(target) {
        let table = tables
            .into_iter()
            .find(|t| t.eq_ignore_ascii_case(qual))
            .and_then(|t| catalog.get_table(t))?;
        return table
            .columns
            .iter()
            .find(|c| c.name == col_name)
            .map(|c| (table.row_format, c.col_type.clone()));
    }
    for table_name in tables {
        if let Some(table) = catalog.get_table(table_name)
            && let Some(col) = table.columns.iter().find(|c| c.name == target)
        {
            return Some((table.row_format, col.col_type.clone()));
        }
    }
    None
}

fn select_column_pg_oid(
    col: &crate::sql::SelectColumn,
    from: &crate::sql::FromClause,
    catalog: &crate::catalog::Catalog,
) -> i32 {
    use crate::catalog::ColumnType;
    use crate::sql::{AggFunc, SelectColumn};
    match col.unwrap_alias() {
        SelectColumn::Aggregate(AggFunc::Count, _) | SelectColumn::WindowFunc { .. } => 20,
        SelectColumn::Aggregate(AggFunc::Avg | AggFunc::Sum, target) => {
            match lookup_column_info_in_from(from, catalog, target) {
                Some((fmt, ty @ (ColumnType::Integer | ColumnType::Float))) => {
                    table_column_pg_oid(fmt, &ty)
                }
                _ => 25,
            }
        }
        SelectColumn::Aggregate(AggFunc::Min | AggFunc::Max, target) => {
            match lookup_column_info_in_from(from, catalog, target) {
                Some((
                    fmt,
                    ty @ (ColumnType::Integer | ColumnType::Float | ColumnType::Boolean),
                )) => table_column_pg_oid(fmt, &ty),
                _ => 25,
            }
        }
        SelectColumn::Named(name) => lookup_column_info_in_from(from, catalog, name)
            .map_or(25, |(fmt, ty)| table_column_pg_oid(fmt, &ty)),
        SelectColumn::Qualified(table, name) => {
            lookup_column_info_in_from(from, catalog, &format!("{table}.{name}"))
                .map_or(25, |(fmt, ty)| table_column_pg_oid(fmt, &ty))
        }
        _ => 25,
    }
}

#[derive(Debug, Clone)]
struct DescribedCol {
    name: String,
    oid: i32,
    /// Present when this column originates from PostgreSQL `unknown` (`'...'`,
    /// `NULL`, or an untyped `$n` placeholder): holds any constant quoted
    /// literal strings so `Describe` can reject invalid coercions such as
    /// `SELECT 1 UNION SELECT 'abc'` with `22P02` while allowing `NULL`/`$n`.
    unknown_literals: Option<Vec<String>>,
}

fn validate_unknown_literals_for_oid(
    literals: &[String],
    target_oid: i32,
) -> Result<(), (&'static str, String)> {
    for lit in literals {
        let trimmed = lit.trim();
        match target_oid {
            21 => {
                parse_pg_text_int::<i16>(lit, "smallint")?;
            }
            23 => {
                parse_pg_text_int::<i32>(lit, "integer")?;
            }
            20 => {
                parse_pg_text_int::<i64>(lit, "bigint")?;
            }
            1700 => {
                if crate::sql::normalize_exact_numeric_literal(trimmed).is_none() {
                    return Err((
                        "22P02",
                        format!("invalid input syntax for type numeric: \"{lit}\""),
                    ));
                }
            }
            700 => {
                if !trimmed.parse::<f32>().is_ok_and(f32::is_finite) {
                    return Err((
                        "22P02",
                        format!("invalid input syntax for type real: \"{lit}\""),
                    ));
                }
            }
            701 => {
                if !trimmed.parse::<f64>().is_ok_and(f64::is_finite) {
                    return Err((
                        "22P02",
                        format!("invalid input syntax for type double precision: \"{lit}\""),
                    ));
                }
            }
            16 if crate::sql::parse_pg_bool_literal(trimmed).is_none() => {
                return Err((
                    "22P02",
                    format!("invalid input syntax for type boolean: \"{lit}\""),
                ));
            }
            114 | 3802 => {
                validate_pg_json_param(lit)?;
            }
            2950 if crate::sql::parse_pg_uuid_literal(lit).is_none() => {
                return Err((
                    "22P02",
                    format!("invalid input syntax for type uuid: \"{lit}\""),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn combine_described_setop_col(
    left: DescribedCol,
    right: DescribedCol,
    op_name: &str,
) -> Result<DescribedCol, (&'static str, String)> {
    let name = left.name;
    match (left.unknown_literals, right.unknown_literals) {
        // Two unknown inputs resolve to TEXT at this node, exactly like
        // PostgreSQL's per-node set-operation type resolution, so an outer
        // `... UNION SELECT 3` then fails with 42804 instead of re-coercing.
        (Some(_), Some(_)) => Ok(DescribedCol {
            name,
            oid: 25,
            unknown_literals: None,
        }),
        (Some(l_lits), None) => {
            validate_unknown_literals_for_oid(&l_lits, right.oid)?;
            Ok(DescribedCol {
                name,
                oid: right.oid,
                unknown_literals: None,
            })
        }
        (None, Some(r_lits)) => {
            validate_unknown_literals_for_oid(&r_lits, left.oid)?;
            Ok(DescribedCol {
                name,
                oid: left.oid,
                unknown_literals: None,
            })
        }
        (None, None) => {
            let oid = match (left.oid, right.oid) {
                (l, r) if l == r => l,
                (21, 23) | (23, 21) => 23,
                (21 | 23, 20) | (20, 21 | 23) => 20,
                (21 | 23 | 20, 1700) | (1700, 21 | 23 | 20) => 1700,
                (21 | 23 | 20 | 1700 | 700, 701)
                | (701, 21 | 23 | 20 | 1700 | 700)
                | (21 | 23 | 20 | 1700, 700)
                | (700, 21 | 23 | 20 | 1700) => 701,
                (25 | 1043 | 1042 | 19, 25 | 1043 | 1042 | 19) => 25,
                _ => {
                    return Err(("42804", format!("{op_name} types cannot be matched")));
                }
            };
            Ok(DescribedCol {
                name,
                oid,
                unknown_literals: None,
            })
        }
    }
}

fn sql_statement_needs_catalog_for_describe(stmt: &crate::sql::SqlStatement) -> bool {
    match stmt {
        crate::sql::SqlStatement::Select { .. } => true,
        crate::sql::SqlStatement::SetOp { left, right, .. } => {
            sql_statement_needs_catalog_for_describe(left)
                || sql_statement_needs_catalog_for_describe(right)
        }
        _ => false,
    }
}

fn describe_sql_statement_columns_inner(
    stmt: &crate::sql::SqlStatement,
    catalog: Option<&crate::catalog::Catalog>,
    param_oids: &[u32],
) -> Result<Option<Vec<DescribedCol>>, (&'static str, String)> {
    let max_wire_cols = i16::MAX as usize;
    match stmt {
        crate::sql::SqlStatement::Select { columns, from, .. } => {
            let Some(catalog) = catalog else {
                return Ok(None);
            };
            let mut described = Vec::new();
            let from_tables: Vec<&str> = match from {
                crate::sql::FromClause::Table(t) => vec![t.as_str()],
                crate::sql::FromClause::Join { left, right, .. } => {
                    vec![left.as_str(), right.as_str()]
                }
            };
            for col in columns {
                if matches!(col.unwrap_alias(), crate::sql::SelectColumn::Star) {
                    let defs: Option<Vec<_>> =
                        from_tables.iter().map(|t| catalog.get_table(t)).collect();
                    if let Some(defs) = defs {
                        for def in defs {
                            for c in &def.columns {
                                described.push(DescribedCol {
                                    name: c.name.clone(),
                                    oid: table_column_pg_oid(def.row_format, &c.col_type),
                                    unknown_literals: None,
                                });
                                if described.len() > max_wire_cols {
                                    return Ok(Some(described));
                                }
                            }
                        }
                    } else {
                        described.push(DescribedCol {
                            name: "?column?".to_string(),
                            oid: 25,
                            unknown_literals: None,
                        });
                    }
                } else {
                    if let crate::sql::SelectColumn::Aggregate(
                        func @ (crate::sql::AggFunc::Sum | crate::sql::AggFunc::Avg),
                        target,
                    ) = col.unwrap_alias()
                        && let Some((_, ty)) = lookup_column_info_in_from(from, catalog, target)
                        && !matches!(
                            ty,
                            crate::catalog::ColumnType::Integer | crate::catalog::ColumnType::Float
                        )
                    {
                        let fn_name = if matches!(func, crate::sql::AggFunc::Sum) {
                            "sum"
                        } else {
                            "avg"
                        };
                        let ty_name = match ty {
                            crate::catalog::ColumnType::Text => "text",
                            crate::catalog::ColumnType::Boolean => "boolean",
                            crate::catalog::ColumnType::Timestamp => "timestamp without time zone",
                            crate::catalog::ColumnType::Json => "json",
                            crate::catalog::ColumnType::Integer
                            | crate::catalog::ColumnType::Float => unreachable!(),
                        };
                        return Err((
                            "42883",
                            format!("function {fn_name}({ty_name}) does not exist"),
                        ));
                    }
                    described.push(DescribedCol {
                        name: select_column_label(col),
                        oid: select_column_pg_oid(col, from, catalog),
                        unknown_literals: None,
                    });
                }
                if described.len() > max_wire_cols {
                    return Ok(Some(described));
                }
            }
            Ok(Some(described))
        }
        crate::sql::SqlStatement::SelectValues {
            items,
            type_oids,
            tail,
        } => {
            let mut out = Vec::with_capacity(items.len());
            for (idx, (v, alias)) in items.iter().enumerate() {
                let name = alias.clone().unwrap_or_else(|| "?column?".to_string());
                let raw_oid = type_oids
                    .get(idx)
                    .copied()
                    .unwrap_or_else(|| sql_value_pg_oid(v));
                let resolved_oid = if let crate::sql::SqlValue::Placeholder(n) = v
                    && raw_oid == crate::sql::PG_UNSPECIFIED_OID
                {
                    param_oids
                        .get(n.saturating_sub(1))
                        .copied()
                        .and_then(|o| (o != 0).then(|| i32::try_from(o).ok()).flatten())
                        .unwrap_or(crate::sql::PG_UNSPECIFIED_OID)
                } else {
                    raw_oid
                };
                let unknown_literals = if matches!(
                    resolved_oid,
                    crate::sql::PG_UNSPECIFIED_OID | crate::sql::PG_UNKNOWN_OID
                ) {
                    match v {
                        crate::sql::SqlValue::Text(s) => Some(vec![s.clone()]),
                        _ => Some(Vec::new()),
                    }
                } else {
                    None
                };
                out.push(DescribedCol {
                    name,
                    oid: resolved_oid,
                    unknown_literals,
                });
            }
            tail.sort_keys(&out.iter().map(|c| c.name.clone()).collect::<Vec<_>>())
                .map_err(|e| (sqlstate_for_exec_error(&e), e))?;
            Ok(Some(out))
        }
        crate::sql::SqlStatement::SetOp {
            op,
            left,
            right,
            tail,
            ..
        } => {
            let op_name = match op {
                crate::sql::SetOpType::Union => "UNION",
                crate::sql::SetOpType::Intersect => "INTERSECT",
                crate::sql::SetOpType::Except => "EXCEPT",
            };
            let Some(left_cols) = describe_sql_statement_columns_inner(left, catalog, param_oids)?
            else {
                return Ok(None);
            };
            let Some(right_cols) =
                describe_sql_statement_columns_inner(right, catalog, param_oids)?
            else {
                return Ok(Some(left_cols));
            };
            if left_cols.len() != right_cols.len() {
                return Err((
                    "42601",
                    format!(
                        "each {op_name} query must have the same number of columns (left has {}, right has {})",
                        left_cols.len(),
                        right_cols.len()
                    ),
                ));
            }
            let mut combined = Vec::with_capacity(left_cols.len());
            for (l_col, r_col) in left_cols.into_iter().zip(right_cols) {
                combined.push(combine_described_setop_col(l_col, r_col, op_name)?);
            }
            tail.sort_keys(&combined.iter().map(|c| c.name.clone()).collect::<Vec<_>>())
                .map_err(|e| (sqlstate_for_exec_error(&e), e))?;
            Ok(Some(combined))
        }
        crate::sql::SqlStatement::ShowTables => Ok(Some(vec![DescribedCol {
            name: "table_name".to_string(),
            oid: 25,
            unknown_literals: None,
        }])),
        crate::sql::SqlStatement::Explain(_) => Ok(Some(vec![DescribedCol {
            name: "QUERY PLAN".to_string(),
            oid: 25,
            unknown_literals: None,
        }])),
        crate::sql::SqlStatement::ExplainAnalyze(_) => Ok(Some(vec![DescribedCol {
            name: "QUERY PLAN (ANALYZE)".to_string(),
            oid: 25,
            unknown_literals: None,
        }])),
        crate::sql::SqlStatement::CreateTable { .. }
        | crate::sql::SqlStatement::DropTable { .. }
        | crate::sql::SqlStatement::Insert { .. }
        | crate::sql::SqlStatement::Update { .. }
        | crate::sql::SqlStatement::Delete { .. } => Ok(None),
    }
}

fn describe_sql_statement_columns(
    stmt: &crate::sql::SqlStatement,
    catalog: Option<&crate::catalog::Catalog>,
    param_oids: &[u32],
) -> Result<Option<WireColumns>, (&'static str, String)> {
    let cols = describe_sql_statement_columns_inner(stmt, catalog, param_oids)?;
    Ok(cols.map(|list| {
        list.into_iter()
            .map(|c| {
                let final_oid = if matches!(
                    c.oid,
                    crate::sql::PG_UNSPECIFIED_OID | crate::sql::PG_UNKNOWN_OID
                ) {
                    25
                } else {
                    c.oid
                };
                (c.name, final_oid)
            })
            .collect()
    }))
}

fn describe_sql_text_columns(
    db: &Arc<OmniKV>,
    conn: &ConnectionState,
    sql: &str,
    param_oids: &[u32],
) -> Result<Option<WireColumns>, (&'static str, String)> {
    let sql_trimmed = sql.trim().trim_end_matches(';');
    let normalized = sql_trimmed
        .to_uppercase()
        .split_whitespace()
        .collect::<Vec<&str>>()
        .join(" ");
    if is_select_version_shortcut(&normalized) {
        return Ok(Some(vec![("version".to_string(), 25)]));
    }
    if let Ok(stmt) = crate::sql::parse_sql(sql_trimmed) {
        if sql_statement_needs_catalog_for_describe(&stmt) {
            let catalog = catalog_for_connection(db, conn);
            return describe_sql_statement_columns(&stmt, Some(&catalog), param_oids);
        }
        return describe_sql_statement_columns(&stmt, None, param_oids);
    }
    match query::parse_query(sql_trimmed) {
        Ok(parsed) => match parsed.action {
            query::Action::SelectAll => Ok(Some(vec![
                ("key".to_string(), 25),
                ("value".to_string(), 25),
            ])),
            query::Action::SelectCount => Ok(Some(vec![("count".to_string(), 20)])),
            _ => Ok(None),
        },
        Err(_) => Ok(None),
    }
}

type WireColumns = Vec<(String, i32)>;
type WireRows = Vec<Vec<Option<String>>>;

fn pgwire_row_columns_and_cells(
    stmt: &crate::sql::SqlStatement,
    catalog: &crate::catalog::Catalog,
    param_oids: &[u32],
    columns: Vec<String>,
    mut rows: WireRows,
) -> (WireColumns, WireColumns, WireRows) {
    let described = describe_sql_statement_columns(stmt, Some(catalog), param_oids)
        .ok()
        .flatten();
    let schema_cols: WireColumns = match &described {
        Some(desc) if desc.len() == columns.len() => desc.clone(),
        _ => columns.iter().map(|c| (c.clone(), 25)).collect(),
    };
    let typed_cols: WireColumns = match described {
        Some(desc) if desc.len() == columns.len() => columns
            .into_iter()
            .zip(desc)
            .map(|(name, (_, oid))| (name, oid))
            .collect(),
        _ => columns.into_iter().map(|c| (c, 25)).collect(),
    };

    let mut typed_cols = typed_cols;
    let is_valid_decimal = |val: &str| {
        let body = val.strip_prefix('-').unwrap_or(val);
        !body.is_empty()
            && body.split('.').count() <= 2
            && body
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
    };

    // Guard advertised OIDs against actual cell values (for example if a
    // table stored an untyped string in an INTEGER/FLOAT/BOOLEAN column) so
    // typed PostgreSQL drivers never receive unparseable wire payloads.
    for (col_idx, (_, oid)) in typed_cols.iter_mut().enumerate() {
        match *oid {
            21 => {
                let all_i16 = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(|v| v.parse::<i16>().is_ok())
                });
                if !all_i16 {
                    let all_i32 = rows.iter().all(|row| {
                        row.get(col_idx)
                            .and_then(|c| c.as_deref())
                            .is_none_or(|v| v.parse::<i32>().is_ok())
                    });
                    if all_i32 {
                        *oid = 23;
                    } else {
                        let all_i64 = rows.iter().all(|row| {
                            row.get(col_idx)
                                .and_then(|c| c.as_deref())
                                .is_none_or(|v| v.parse::<i64>().is_ok())
                        });
                        if all_i64 {
                            *oid = 20;
                        } else {
                            let all_dec = rows.iter().all(|row| {
                                row.get(col_idx)
                                    .and_then(|c| c.as_deref())
                                    .is_none_or(is_valid_decimal)
                            });
                            *oid = if all_dec { 1700 } else { 25 };
                        }
                    }
                }
            }
            23 => {
                let all_i32 = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(|v| v.parse::<i32>().is_ok())
                });
                if !all_i32 {
                    let all_i64 = rows.iter().all(|row| {
                        row.get(col_idx)
                            .and_then(|c| c.as_deref())
                            .is_none_or(|v| v.parse::<i64>().is_ok())
                    });
                    if all_i64 {
                        *oid = 20;
                    } else {
                        let all_dec = rows.iter().all(|row| {
                            row.get(col_idx)
                                .and_then(|c| c.as_deref())
                                .is_none_or(is_valid_decimal)
                        });
                        *oid = if all_dec { 1700 } else { 25 };
                    }
                }
            }
            20 => {
                let all_i64 = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(|v| v.parse::<i64>().is_ok())
                });
                if !all_i64 {
                    let all_dec = rows.iter().all(|row| {
                        row.get(col_idx)
                            .and_then(|c| c.as_deref())
                            .is_none_or(is_valid_decimal)
                    });
                    *oid = if all_dec { 1700 } else { 25 };
                }
            }
            1700 => {
                let all_dec = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(is_valid_decimal)
                });
                if !all_dec {
                    *oid = 25;
                }
            }
            700 => {
                let all_f32 = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(|v| v.parse::<f32>().is_ok_and(f32::is_finite))
                });
                if !all_f32 {
                    let all_f64 = rows.iter().all(|row| {
                        row.get(col_idx)
                            .and_then(|c| c.as_deref())
                            .is_none_or(|v| v.parse::<f64>().is_ok_and(f64::is_finite))
                    });
                    *oid = if all_f64 { 701 } else { 25 };
                }
            }
            701 => {
                let all_f64 = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(|v| v.parse::<f64>().is_ok_and(f64::is_finite))
                });
                if !all_f64 {
                    *oid = 25;
                }
            }
            16 => {
                let all_bool = rows.iter().all(|row| {
                    row.get(col_idx)
                        .and_then(|c| c.as_deref())
                        .is_none_or(|v| matches!(v, "true" | "false" | "t" | "f"))
                });
                if !all_bool {
                    *oid = 25;
                }
            }
            _ => {}
        }
    }

    // PostgreSQL wire text format for BOOL (OID 16) is "t"/"f", derived from
    // each row's own cell value (safe across UNION / multi-row results).
    for row in &mut rows {
        for (cell, (_, oid)) in row.iter_mut().zip(typed_cols.iter()) {
            if *oid == 16 {
                match cell.as_deref() {
                    Some("true") => *cell = Some("t".to_string()),
                    Some("false") => *cell = Some("f".to_string()),
                    _ => {}
                }
            }
        }
    }
    (schema_cols, typed_cols, rows)
}

/// Handles Describe ('D'): 'S' describes a statement (ParameterDescription,
/// then the row shape), 'P' a portal (row shape only). Both reply
/// RowDescription for row-returning statements, NoData otherwise.
/// Describe is side-effect-free, exactly
/// like PostgreSQL's plan-based Describe: pg8000's execute_unnamed sends
/// Parse/Describe/Sync before every unnamed statement, so executing the
/// statement here would double-run every query (committing at Describe
/// time and failing at Execute time). Instead the shape is derived from
/// the parsed statement alone.
fn handle_describe(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    stream: &mut PgStream,
    body: &[u8],
) -> std::io::Result<()> {
    if conn.extended_error_pending {
        return Ok(());
    }
    if body.len() < 2 {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Describe message is missing its kind byte",
        );
    }
    let kind = body[0];
    let (name, rest) = match take_cstr(&body[1..], "describe target name") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };
    if !rest.is_empty() {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Describe message has unexpected trailing bytes",
        );
    }

    let (sql, stmt_param_oids, suspended_columns): (String, Vec<u32>, Option<WireColumns>) =
        match kind {
            b'S' => match conn.named_statements.get(name) {
                Some(stmt) => (stmt.sql.clone(), stmt.param_oids.clone(), None),
                None => {
                    let msg = format!("prepared statement \"{name}\" does not exist");
                    return extended_protocol_error(stream, conn, "26000", &msg);
                }
            },
            b'P' => match conn.portals.get(name) {
                Some(portal) => (
                    portal.sql.clone(),
                    portal.param_oids.clone(),
                    portal.suspended_rows.as_ref().map(|s| s.columns.clone()),
                ),
                None => {
                    let msg = format!("portal \"{name}\" does not exist");
                    return extended_protocol_error(stream, conn, "34000", &msg);
                }
            },
            other => {
                let msg = format!("unknown Describe kind {other:#x}");
                return extended_protocol_error(stream, conn, "08P01", &msg);
            }
        };

    if check_failed_transaction(conn, &sql) {
        return extended_protocol_error(stream, conn, "25P02", "current transaction is aborted");
    }
    // Derive the row shape from the statement text without executing it, except
    // for an already-suspended portal whose materialized result set retains
    // the exact column metadata it will resume streaming.
    let row_columns: Option<Vec<(String, i32)>> = if let Some(retained) = suspended_columns {
        Some(retained)
    } else {
        match describe_sql_text_columns(db, conn, &sql, &stmt_param_oids) {
            Ok(cols) => cols,
            Err((code, msg)) => return extended_protocol_error(stream, conn, code, &msg),
        }
    };

    // Describe(statement) replies ParameterDescription first — even for
    // zero parameters — exactly like PostgreSQL: "The response is a
    // ParameterDescription message describing the parameters needed by
    // the statement, followed by a RowDescription ... (or NoData)".
    // The count is what the STATEMENT needs: the highest `$n` its text
    // references. Client-declared Parse OIDs are echoed where provided;
    // the rest stay 0 (unspecified — parameters bind as text).
    if let Some(ref cols) = row_columns
        && cols.len() > i16::MAX as usize
    {
        return extended_protocol_error(
            stream,
            conn,
            "54000",
            "statement returns too many columns for PostgreSQL wire protocol",
        );
    }

    let described_shape = DescribedShape::from_columns(row_columns.clone());
    let (old, copies) = if kind == b'S' {
        let stmt = &conn.named_statements[name];
        (
            stmt.described_columns.as_ref(),
            1 + conn
                .portals
                .values()
                .filter(|p| p.source_statement_id == stmt.id && p.described_columns.is_none())
                .count(),
        )
    } else {
        (conn.portals[name].described_columns.as_ref(), 1)
    };
    let projected = conn
        .retained_bytes()
        .saturating_sub(old.map_or(0, DescribedShape::approx_bytes))
        .saturating_add(copies.saturating_mul(described_shape.approx_bytes()));
    if projected > MAX_PGWIRE_CONNECTION_RETAINED_BYTES {
        return extended_protocol_error(
            stream,
            conn,
            "54000",
            "Describe exceeds PgWire connection memory budget",
        );
    }
    if kind == b'S' {
        let n_params = crate::sql::count_statement_params(&sql).max(stmt_param_oids.len());
        if n_params > i16::MAX as usize {
            return extended_protocol_error(
                stream,
                conn,
                "54000",
                "statement references too many parameters for PostgreSQL wire protocol",
            );
        }
        let oids: Vec<u32> = (1..=n_params)
            .map(|i| stmt_param_oids.get(i - 1).copied().unwrap_or(0))
            .collect();
        send_parameter_description(stream, &oids)?;
    }

    match kind {
        b'S' => {
            let target_id = conn.named_statements.get_mut(name).map(|stmt| {
                stmt.described_columns = Some(described_shape.clone());
                stmt.id
            });
            if let Some(stmt_id) = target_id {
                for portal in conn.portals.values_mut() {
                    if portal.source_statement_id == stmt_id && portal.described_columns.is_none() {
                        portal.described_columns = Some(described_shape.clone());
                    }
                }
            }
        }
        b'P' => {
            if let Some(portal) = conn.portals.get_mut(name) {
                portal.described_columns = Some(described_shape);
            }
        }
        _ => {}
    }

    match row_columns {
        Some(cols) => {
            let refs: Vec<(&str, i32)> = cols
                .iter()
                .map(|(name, oid)| (name.as_str(), *oid))
                .collect();
            send_row_description(stream, &refs)
        }
        None => {
            // Reply NoData: 'n' + int32(4).
            let msg = [NO_DATA, 0, 0, 0, 4];
            stream.write_all(&msg)
        }
    }
}

/// Handles Execute ('E'): run the portal's statement with its bound
/// parameters and stream DataRows + CommandComplete (or PortalSuspended) —
/// never RowDescription, which only Describe sends. A fresh execution
/// consumes a rate-limit permit like a simple-protocol Query; a resume
/// of retained rows does not. Unlike the simple protocol, Execute
/// errors abort the pipeline: the ErrorResponse is sent and the
/// connection skips every message until Sync (PostgreSQL's error rule).
fn handle_execute(
    db: &Arc<OmniKV>,
    tm: &Arc<TransactionManager>,
    conn: &mut ConnectionState,
    stream: &mut PgStream,
    body: &[u8],
    rate_limiter: &RateLimiter,
    client_id: &str,
) -> std::io::Result<()> {
    if conn.extended_error_pending {
        return Ok(());
    }
    let (portal_name, rest) = match take_cstr(body, "portal name") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };
    // int32 max rows: 0 = unlimited (all rows, then CommandComplete);
    // a nonzero bound streams at most that many rows, and if the portal
    // has more, the round ends with PortalSuspended instead of
    // CommandComplete — the client resumes with another Execute of the
    // same portal. This is the frame contract cursor/fetch-size clients
    // (JDBC fetch size, psycopg2 server-side cursors) rely on.
    if rest.len() < 4 {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Execute message is missing its row-count field",
        );
    }
    if rest.len() > 4 {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Execute message has unexpected trailing bytes",
        );
    }
    let max_rows = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;

    // A suspended portal resumes from its RETAINED rows — the statement
    // is never re-run (re-running DML would double-apply it, and a read
    // could see a snapshot that no longer exists).
    let suspended = {
        let portal = match conn.portals.get_mut(portal_name) {
            Some(p) => p,
            None => {
                let msg = format!("portal \"{portal_name}\" does not exist");
                return extended_protocol_error(stream, conn, "34000", &msg);
            }
        };
        if conn.txn_failed && (portal.completed.is_some() || portal.suspended_rows.is_some()) {
            return extended_protocol_error(
                stream,
                conn,
                "25P02",
                "current transaction is aborted",
            );
        }
        if portal.sql.trim().trim_end_matches(';').is_empty() {
            return stream.write_all(&[b'I', 0, 0, 0, 4]);
        }
        if let Some(completion) = &portal.completed {
            if matches!(completion, PortalCompletion::Select) {
                return send_command_complete(stream, "SELECT 0");
            }
            return extended_protocol_error(stream, conn, "55000", "portal cannot be run");
        }
        portal.suspended_rows.take()
    };

    // Either the retained unstreamed tail of a suspended portal, or a fresh run.
    let (columns, mut rows, tag) = match suspended {
        Some(SuspendedRows {
            columns,
            remaining_rows,
            tag,
            ..
        }) => (columns, remaining_rows, tag),
        None => {
            // A fresh execution consumes a rate-limit permit, exactly like
            // a simple-protocol Query — otherwise a client could re-Execute
            // a bound portal in a tight loop and bypass throttling. A
            // resume streams retained rows only and consumes nothing.
            if let Err(retry_after_ms) = acquire_pgwire_query_permit(rate_limiter, client_id) {
                return extended_protocol_error(
                    stream,
                    conn,
                    "53300",
                    &format!("rate limit exceeded; retry after {retry_after_ms}ms"),
                );
            }
            let (sql, param_oids, params, expected_desc) = conn
                .portals
                .get(portal_name)
                .map(|p| {
                    let desc = p.described_columns.clone().or_else(|| {
                        conn.named_statements
                            .get(&p.source_statement)
                            .filter(|s| s.id == p.source_statement_id)
                            .and_then(|s| s.described_columns.clone())
                    });
                    (p.sql.clone(), p.param_oids.clone(), p.params.clone(), desc)
                })
                .expect("portal exists (checked above)");
            if let Some(p) = conn.portals.get_mut(portal_name) {
                p.completed = Some(PortalCompletion::Command);
            }
            // A failed pipeline must discard even successful earlier writes.
            let first = sql
                .trim_end_matches(';')
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .to_ascii_uppercase();
            if conn.txn.is_none()
                && matches!(
                    first.as_str(),
                    "INSERT" | "UPDATE" | "DELETE" | "CREATE" | "DROP"
                )
            {
                conn.txn = Some(tm.begin());
                conn.implicit = true;
            }
            match execute_statement_with_params(db, tm, conn, &sql, &param_oids, &params) {
                StepOutcome::Rows {
                    schema_columns,
                    columns,
                    rows,
                    tag,
                } => {
                    if let Some(expected) = expected_desc {
                        let DescribedShape::Rows(expected_cols) = expected else {
                            return extended_protocol_error(
                                stream,
                                conn,
                                "0A000",
                                "cached plan must not change result type",
                            );
                        };
                        if schema_columns != expected_cols {
                            return extended_protocol_error(
                                stream,
                                conn,
                                "0A000",
                                "cached plan must not change result type",
                            );
                        }
                        for ((col_name, actual_oid), (_, expected_oid)) in
                            columns.iter().zip(expected_cols.iter())
                        {
                            if actual_oid != expected_oid {
                                return extended_protocol_error(
                                    stream,
                                    conn,
                                    "22P02",
                                    &format!(
                                        "column \"{col_name}\" contains value incompatible with advertised wire type OID {expected_oid}"
                                    ),
                                );
                            }
                        }
                    }
                    (columns, rows, tag)
                }
                StepOutcome::Complete(tag) => {
                    if matches!(expected_desc, Some(DescribedShape::Rows(_))) {
                        return extended_protocol_error(
                            stream,
                            conn,
                            "0A000",
                            "cached plan must not change result type",
                        );
                    }
                    return send_command_complete(stream, &tag);
                }
                StepOutcome::Warning { code, message, tag } => {
                    if matches!(expected_desc, Some(DescribedShape::Rows(_))) {
                        return extended_protocol_error(
                            stream,
                            conn,
                            "0A000",
                            "cached plan must not change result type",
                        );
                    }
                    send_notice(stream, &code, &message)?;
                    return send_command_complete(stream, &tag);
                }
                StepOutcome::Error { code, message } => {
                    return extended_protocol_error(stream, conn, &code, &message);
                }
            }
        }
    };

    // Apply the max-rows bound on top of the remaining rows.
    let emit_count = if max_rows == 0 {
        rows.len()
    } else {
        max_rows.min(rows.len())
    };
    let suspended_now = max_rows > 0 && emit_count == max_rows;
    let tail_bytes = if suspended_now {
        64usize
            .saturating_add(tag.len())
            .saturating_add(approx_result_rows_bytes(&columns, &rows[emit_count..]))
    } else {
        0
    };
    if suspended_now {
        let projected = conn.retained_bytes().saturating_add(tail_bytes);
        if projected > MAX_PGWIRE_CONNECTION_RETAINED_BYTES {
            let msg = format!(
                "PgWire connection retained memory ({projected} bytes) exceeds maximum of {MAX_PGWIRE_CONNECTION_RETAINED_BYTES} bytes; close portals or prepared statements first"
            );
            return extended_protocol_error(stream, conn, "54000", &msg);
        }
    }

    // Execute NEVER sends RowDescription — PostgreSQL: "Execute doesn't
    // cause ReadyForQuery or RowDescription to be issued". The row shape
    // came from Describe(portal) or Describe(statement)+Bind; Execute
    // streams DataRows only, on every round.
    for row in &rows[..emit_count] {
        send_data_row(stream, row)?;
    }
    if suspended_now {
        let remaining_rows = rows.split_off(emit_count);
        drop(rows);
        if let Some(p) = conn.portals.get_mut(portal_name) {
            p.completed = None;
            p.suspended_rows = Some(SuspendedRows {
                columns,
                remaining_rows,
                tag,
                byte_size: tail_bytes,
            });
        }
        // PortalSuspended: 's' + int32(4). No CommandComplete this round —
        // the client continues with another Execute of the same portal.
        let msg = [PORTAL_SUSPENDED, 0, 0, 0, 4];
        stream.write_all(&msg)
    } else {
        if let Some(portal) = conn.portals.get_mut(portal_name) {
            portal.completed = Some(PortalCompletion::Select);
        }
        send_command_complete(stream, &format!("SELECT {emit_count}"))
    }
}

/// Handles Close ('C'): destroy a named statement or portal and reply
/// CloseComplete. Bound portals own their statement snapshot.
fn handle_close(
    conn: &mut ConnectionState,
    stream: &mut PgStream,
    body: &[u8],
) -> std::io::Result<()> {
    if conn.extended_error_pending {
        return Ok(());
    }
    if body.len() < 2 {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Close message is missing its kind byte",
        );
    }
    let kind = body[0];
    let (name, rest) = match take_cstr(&body[1..], "close target name") {
        Ok(v) => v,
        Err((code, e)) => return extended_protocol_error(stream, conn, code, &e),
    };
    if !rest.is_empty() {
        return extended_protocol_error(
            stream,
            conn,
            "08P01",
            "Close message has unexpected trailing bytes",
        );
    }
    match kind {
        b'S' => {
            conn.named_statements.remove(name);
        }
        b'P' => {
            conn.portals.remove(name);
        }
        other => {
            let msg = format!("unknown Close kind {other:#x}");
            return extended_protocol_error(stream, conn, "08P01", &msg);
        }
    }
    // Reply CloseComplete: '3' + int32(4).
    let msg = [CLOSE_COMPLETE, 0, 0, 0, 4];
    stream.write_all(&msg)
}

/// Sends an ERROR-severity ErrorResponse and marks the extended-protocol
/// pipeline as aborted: subsequent Parse/Bind/Describe/Execute/Close are
/// skipped until the next Sync, which clears the flag and sends
/// ReadyForQuery. This is PostgreSQL's skip-until-Sync error rule. Errors
/// inside a transaction block also fail the transaction, matching the
/// simple-protocol behavior.
fn extended_protocol_error(
    stream: &mut PgStream,
    conn: &mut ConnectionState,
    code: &str,
    message: &str,
) -> std::io::Result<()> {
    conn.extended_error_pending = true;
    if conn.txn.is_some() {
        conn.txn_failed = true;
    }
    send_error(stream, "ERROR", code, message)
}

/// Handle a simple-protocol ('Q') Query: run the shared execution core and
/// render its outcome as simple-protocol frames.
fn handle_query(
    db: &Arc<OmniKV>,
    tm: &Arc<TransactionManager>,
    conn: &mut ConnectionState,
    stream: &mut PgStream,
    sql: &str,
) -> std::io::Result<()> {
    let outcome = execute_statement_core(db, tm, conn, sql);
    if conn.txn.is_none() {
        conn.portals.clear();
    }
    if matches!(outcome, StepOutcome::Error { .. }) && conn.txn.is_some() {
        conn.txn_failed = true;
    }
    write_step_outcome_simple(stream, outcome)?;
    send_ready_for_query_status(stream, conn.ready_status())
}

/// Render one core outcome as simple-protocol frames. A WARNING-severity
/// ErrorResponse is followed by the completion tag, matching PostgreSQL.
fn write_step_outcome_simple(stream: &mut PgStream, outcome: StepOutcome) -> std::io::Result<()> {
    match outcome {
        StepOutcome::Complete(tag) => send_command_complete(stream, &tag)?,
        StepOutcome::Rows {
            columns, rows, tag, ..
        } => {
            let col_defs: Vec<(&str, i32)> =
                columns.iter().map(|(c, oid)| (c.as_str(), *oid)).collect();
            send_row_description(stream, &col_defs)?;
            for row in &rows {
                send_data_row(stream, row)?;
            }
            send_command_complete(stream, &tag)?;
        }
        // NoticeResponse, never ErrorResponse — drivers raise on 'E' frames.
        StepOutcome::Warning { code, message, tag } => {
            send_notice(stream, &code, &message)?;
            send_command_complete(stream, &tag)?;
        }
        StepOutcome::Error { code, message } => {
            send_error(stream, "ERROR", &code, &message)?;
        }
    }
    Ok(())
}

/// Protocol-neutral statement execution: runs one SQL string against the
/// engine, mutating connection transaction state, and returns the
/// structured outcome for the protocol writer to render. Both the simple
/// ('Q') and extended (Parse/Bind/Execute) protocols run this core so
/// transaction semantics can never drift between them.
fn execute_statement_core(
    db: &Arc<OmniKV>,
    tm: &Arc<TransactionManager>,
    conn: &mut ConnectionState,
    sql: &str,
) -> StepOutcome {
    execute_statement_with_params(db, tm, conn, sql, &[], &[])
}

/// Params-aware execution core: the extended protocol's Execute path.
/// `$n` placeholders are parsed into the AST as marker nodes and the bound
/// values are substituted AS DATA after parsing - parameter bytes are never
/// re-parsed as SQL, so a bound value like `x OR 1=1` compares as a plain
/// text value and cannot alter the statement structure.
fn execute_statement_with_params(
    db: &Arc<OmniKV>,
    tm: &Arc<TransactionManager>,
    conn: &mut ConnectionState,
    sql: &str,
    param_oids: &[u32],
    params: &[Option<String>],
) -> StepOutcome {
    let sql_trimmed = sql.trim().trim_end_matches(';');

    if sql_trimmed.is_empty() {
        return StepOutcome::complete("EMPTY");
    }

    // Uppercased whitespace-normalized form for multi-word transaction
    // statements: DBAPI drivers (psycopg2, pg8000) send lowercase
    // `begin transaction`, `commit`, `rollback work`, etc.
    let normalized = sql_trimmed
        .to_uppercase()
        .split_whitespace()
        .collect::<Vec<&str>>()
        .join(" ");

    // PostgreSQL's transaction-control grammar allows an optional
    // `AND [NO] CHAIN` suffix on the termination commands only —
    // COMMIT/ROLLBACK and their END/ABORT aliases. BEGIN/START
    // TRANSACTION's synopsis has no chain suffix (`BEGIN AND CHAIN` is a
    // 42601 syntax error there), and ordinary SQL may legally end in the
    // word CHAIN as a column name (`WHERE admin AND chain`), so the
    // suffix is stripped only for statements led by a termination
    // keyword. `AND CHAIN` starts a new transaction with the same
    // characteristics immediately after COMMIT/ROLLBACK; `AND NO CHAIN`
    // (the default) does not.
    let mut chain = false;
    let normalized = if normalized
        .split(' ')
        .next()
        .is_some_and(|first| matches!(first, "COMMIT" | "END" | "ROLLBACK" | "ABORT"))
    {
        if let Some(rest) = normalized.strip_suffix(" AND NO CHAIN") {
            rest
        } else if let Some(rest) = normalized.strip_suffix(" AND CHAIN") {
            chain = true;
            rest
        } else {
            normalized.as_str()
        }
    } else {
        normalized.as_str()
    };

    if conn.txn_failed
        && !matches!(
            normalized.split_whitespace().next(),
            Some("COMMIT" | "ROLLBACK" | "END" | "ABORT")
        )
    {
        return StepOutcome::error("25P02", "current transaction is aborted");
    }

    // ── SET — always accept silently ──
    if normalized == "SET" || normalized.starts_with("SET ") {
        return StepOutcome::complete("SET");
    }

    // ── BEGIN — start an explicit transaction block ──
    // PostgreSQL accepts BEGIN [WORK|TRANSACTION] and START TRANSACTION;
    // a `AND CHAIN` suffix is a syntax error there (42601), which happens
    // naturally because the suffix is only ever stripped for the
    // termination commands: `BEGIN AND CHAIN` reaches the SQL parser
    // unstripped and is rejected.
    if matches!(
        normalized,
        "BEGIN" | "BEGIN WORK" | "BEGIN TRANSACTION" | "START TRANSACTION"
    ) {
        if conn.implicit {
            conn.implicit = false;
            return StepOutcome::complete("BEGIN");
        }
        if conn.txn.is_some() {
            // Already in a transaction — PostgreSQL sends a WARNING but doesn't fail
            return StepOutcome::Warning {
                code: "25001".into(),
                message: "there is already a transaction in progress".into(),
                tag: "BEGIN".into(),
            };
        }
        let txn = tm.begin();
        conn.txn = Some(txn);
        conn.txn_failed = false;
        return StepOutcome::complete("BEGIN");
    }

    // ── COMMIT — commit the current transaction ──
    // PostgreSQL accepts COMMIT [WORK|TRANSACTION] and END [WORK|TRANSACTION]
    // (COMMIT TRANSACTION / END TRANSACTION are PostgreSQL extensions).
    if matches!(
        normalized,
        "COMMIT" | "COMMIT WORK" | "COMMIT TRANSACTION" | "END" | "END WORK" | "END TRANSACTION"
    ) {
        conn.portals.clear();
        conn.implicit = false;
        if let Some(mut txn) = conn.txn.take() {
            if conn.txn_failed {
                // Failed transaction — COMMIT acts as ROLLBACK
                tm.abort(&mut txn);
                conn.txn_failed = false;
                if chain {
                    let txn = tm.begin();
                    conn.txn = Some(txn);
                    conn.txn_failed = false;
                }
                return StepOutcome::complete("ROLLBACK");
            }
            match tm.commit(&mut txn) {
                Ok(_) => {
                    // AND CHAIN: open a new transaction with the same
                    // characteristics, exactly like PostgreSQL. There
                    // is always a transaction to chain from here, so
                    // this cannot fail.
                    if chain {
                        let txn = tm.begin();
                        conn.txn = Some(txn);
                        conn.txn_failed = false;
                    }
                    StepOutcome::complete("COMMIT")
                }
                Err(e) => StepOutcome::error("40001", format!("COMMIT failed: {e}")),
            }
        } else if chain {
            // `COMMIT AND CHAIN` outside a transaction block is an error in
            // PostgreSQL, unlike plain COMMIT which only warns.
            StepOutcome::error("25P01", "there is no transaction in progress")
        } else {
            // No transaction — PostgreSQL sends a WARNING then completes.
            StepOutcome::Warning {
                code: "25P01".into(),
                message: "there is no transaction in progress".into(),
                tag: "COMMIT".into(),
            }
        }
    } else if matches!(
        normalized,
        "ROLLBACK"
            | "ROLLBACK WORK"
            | "ROLLBACK TRANSACTION"
            | "ABORT"
            | "ABORT WORK"
            | "ABORT TRANSACTION"
    ) {
        conn.portals.clear();
        conn.implicit = false;
        // ── ROLLBACK — abort the current transaction ──
        // PostgreSQL accepts ROLLBACK [WORK|TRANSACTION] and ABORT [WORK|
        // TRANSACTION] (the TRANSACTION spellings are PostgreSQL extensions).
        if let Some(mut txn) = conn.txn.take() {
            tm.abort(&mut txn);
            conn.txn_failed = false;
            if chain {
                let txn = tm.begin();
                conn.txn = Some(txn);
                conn.txn_failed = false;
            }
            StepOutcome::complete("ROLLBACK")
        } else if chain {
            // `ROLLBACK AND CHAIN` outside a transaction block is an error in
            // PostgreSQL, unlike plain ROLLBACK which only warns.
            StepOutcome::error("25P01", "there is no transaction in progress")
        } else {
            StepOutcome::Warning {
                code: "25P01".into(),
                message: "there is no transaction in progress".into(),
                tag: "ROLLBACK".into(),
            }
        }
    } else {
        execute_non_transactional_statement(db, conn, sql_trimmed, normalized, param_oids, params)
    }
}

/// Merges a transactional executor's staged writes into the open
/// transaction's write set, so `TransactionManager::commit` applies them
/// atomically after SSI validation and a ROLLBACK discards them
/// untouched. Later statements in the same transaction saw these rows
/// through the executor's read overlay (read-your-own-writes); COMMIT
/// makes that view real for everyone.
fn merge_staged_writes_into_txn(
    executor: &mut crate::sql_exec::SqlExecutor,
    conn: &mut ConnectionState,
) {
    // Read dependencies first: they describe what the statement's
    // scans saw and must land in the transaction even when the
    // statement staged no writes (a pure SELECT still builds SSI
    // anti-dependencies from its reads).
    if let (Some(txn), Some(reads)) = (conn.txn.as_mut(), executor.drain_reads()) {
        txn.read_set.extend(reads.keys);
        txn.read_ranges.extend(reads.ranges);
    }
    if let (Some(txn), Some(batch)) = (conn.txn.as_mut(), executor.flush_batch()) {
        for (key, value, ttl) in batch.buffered_writes {
            let key = String::from_utf8_lossy(&key).into_owned();
            txn.write_set.insert(key, (Some(value), ttl));
        }
        for key in batch.buffered_deletes {
            let key = String::from_utf8_lossy(&key).into_owned();
            txn.write_set.insert(key, (None, 0));
        }
    }
}

/// SQLSTATE for a statement-execution error, so clients can branch like they
/// do on a real PostgreSQL: 42703 undefined column, 42702 ambiguous column,
/// 42P01 undefined table, 42P07 duplicate table, and the catch-all
/// internal-error code.
fn sqlstate_for_exec_error(e: &str) -> &'static str {
    if e.starts_with("unsupported statement for EXPLAIN") {
        "0A000"
    } else if e.contains("PgWire result budget")
        || e.contains("PgWire working memory budget")
        || e.contains("query byte budget")
    {
        "54000"
    } else if e.contains("ORDER BY position") {
        "42P10"
    } else if e.contains("duplicate key value violates primary key") {
        "23505"
    } else if e.contains("column \"") && e.contains("does not exist") {
        "42703"
    } else if e.contains("is ambiguous") {
        "42702"
    } else if e.contains("must appear in the GROUP BY clause") {
        "42803"
    } else if e.contains("LIKE pattern must not end with escape character") {
        "22025"
    } else if e.contains("cannot be matched") {
        "42804"
    } else if e.contains("invalid input syntax for type") {
        "22P02"
    } else if e.contains("is out of range for type") || e.contains("value out of range") {
        "22003"
    } else if e.contains("canceling statement due to statement timeout")
        || e.contains("Query timeout")
    {
        "57014"
    } else if e.contains("function ") && e.contains(" does not exist") {
        "42883"
    } else if e.contains("must have the same number of columns")
        || e.contains("subquery must return only one column")
    {
        "42601"
    } else if e.contains("does not exist") || e.contains("is not in the FROM clause") {
        // A missing FROM-clause entry is an undefined table, not an internal
        // error: PostgreSQL reports it as 42P01 too.
        "42P01"
    } else if e.contains("already exists") {
        "42P07"
    } else {
        "XX000"
    }
}

/// Executes everything that is not a transaction-control statement: the
/// failed-transaction guard, health-check shortcuts, the SQL path, and the
/// legacy KV fallback. Shares the connection's transaction snapshot when a
/// BEGIN block is open.
fn execute_non_transactional_statement(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    sql_trimmed: &str,
    normalized: &str,
    param_oids: &[u32],
    params: &[Option<String>],
) -> StepOutcome {
    // ── If in a failed transaction, reject all commands until ROLLBACK ──
    if conn.txn_failed {
        return StepOutcome::error(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        );
    }

    // SELECT VERSION() compatibility shortcut.
    if is_select_version_shortcut(normalized) {
        let cols = vec![("version".into(), 25)];
        return StepOutcome::Rows {
            schema_columns: cols.clone(),
            columns: cols,
            rows: vec![vec![Some("OmniKV 0.1.0 — Distributed KV Engine".into())]],
            tag: "SELECT 1".into(),
        };
    }

    // DEALLOCATE [PREPARE] { name | ALL } - PostgreSQL prepared-statement lifecycle.
    if let Some(target) = parse_deallocate_command(sql_trimmed) {
        return match target {
            DeallocateTarget::All => {
                conn.named_statements.retain(|k, _| k.is_empty());
                StepOutcome::complete("DEALLOCATE ALL")
            }
            DeallocateTarget::Named(name) => {
                if conn.named_statements.remove(&name).is_some() {
                    StepOutcome::complete("DEALLOCATE")
                } else {
                    if conn.txn.is_some() {
                        conn.txn_failed = true;
                    }
                    StepOutcome::error(
                        "26000",
                        format!("prepared statement \"{name}\" does not exist"),
                    )
                }
            }
        };
    }
    // Binding ALWAYS runs: a statement carrying $n with an empty Bind
    // value list must fail with the missing-parameter error here, never
    // reach the executor with raw placeholder markers. Bind errors are
    // distinct from parse errors: a parse failure falls back to the
    // legacy KV grammar below, but a bind failure is a hard error about
    // the caller's parameters and must not be re-interpreted by another
    // parser.
    match crate::sql::parse_sql(sql_trimmed) {
        Ok(mut parsed) => {
            crate::sql::apply_declared_param_oids(&mut parsed, param_oids);
            let describe_stmt = parsed.clone();
            let stmt = match crate::sql::bind_statement_params_with_oids(parsed, params, param_oids)
            {
                Ok(bound) => bound,
                Err(msg) => {
                    if conn.txn.is_some() {
                        conn.txn_failed = true;
                    }
                    return StepOutcome::error(
                        if msg.contains("query byte budget") {
                            "54000"
                        } else {
                            "08P01"
                        },
                        msg,
                    );
                }
            };
            let stmt = match enforce_pgwire_statement_limits(stmt) {
                Ok(stmt) => stmt,
                Err(msg) => {
                    if conn.txn.is_some() {
                        conn.txn_failed = true;
                    }
                    return StepOutcome::error("54000", msg);
                }
            };
            // The catalog is read at the transaction's snapshot sequence:
            // a table migrated by another connection mid-transaction must
            // still decode the way this transaction's snapshot saw it.
            let catalog = if let Some(ref txn) = conn.txn {
                std::sync::Arc::new(crate::catalog::Catalog::at_snapshot(
                    db.clone(),
                    txn.read_seq,
                ))
            } else {
                std::sync::Arc::new(crate::catalog::Catalog::new(db.clone()))
            };

            // Inside an explicit transaction the executor stages DML into
            // its pending batch (visible to this transaction's later reads,
            // invisible to everyone else) — the SSI engine applies it
            // atomically at COMMIT. Outside one, autocommit as before.
            let mut executor = if let Some(ref txn) = conn.txn {
                crate::sql_exec::SqlExecutor::with_transaction(
                    db.clone(),
                    catalog,
                    txn.read_seq,
                    &txn.write_set,
                )
            } else {
                crate::sql_exec::SqlExecutor::new(db.clone(), catalog)
            };

            executor.set_result_budget(MAX_PGWIRE_RESULT_ROWS, MAX_PGWIRE_RESULT_BYTES);
            match executor.execute(&stmt) {
                Ok(crate::sql_exec::ExecResult::Rows { columns, rows }) => {
                    merge_staged_writes_into_txn(&mut executor, conn);
                    let tag = format!("SELECT {}", rows.len());
                    if columns.len() > i16::MAX as usize {
                        if conn.txn.is_some() {
                            conn.txn_failed = true;
                        }
                        return StepOutcome::error(
                            "54000",
                            "result contains too many columns for PostgreSQL wire protocol",
                        );
                    }
                    let (schema_columns, columns, rows) = pgwire_row_columns_and_cells(
                        &describe_stmt,
                        &executor.catalog,
                        param_oids,
                        columns,
                        rows,
                    );
                    let result_bytes = approx_result_rows_bytes(&columns, &rows);
                    if rows.len() > MAX_PGWIRE_RESULT_ROWS || result_bytes > MAX_PGWIRE_RESULT_BYTES
                    {
                        if conn.txn.is_some() {
                            conn.txn_failed = true;
                        }
                        return StepOutcome::error(
                            "54000",
                            format!(
                                "query result size ({result_bytes} bytes) exceeds PgWire maximum of {MAX_PGWIRE_RESULT_BYTES} bytes"
                            ),
                        );
                    }
                    StepOutcome::Rows {
                        schema_columns,
                        columns,
                        rows,
                        tag,
                    }
                }
                Ok(crate::sql_exec::ExecResult::Modified { count, command }) => {
                    let _ = count;
                    // DML staged by the transactional executor moves into
                    // the transaction's write set here; COMMIT applies it
                    // atomically, ROLLBACK discards it. Autocommit
                    // executors already committed inside execute().
                    merge_staged_writes_into_txn(&mut executor, conn);
                    StepOutcome::complete(command)
                }
                Ok(crate::sql_exec::ExecResult::Ok(msg)) => {
                    // Transactional DDL (CREATE/DROP TABLE) stages its
                    // catalog write exactly like DML stages rows; the
                    // merge moves it into the transaction's write set so
                    // COMMIT applies it and ROLLBACK discards it.
                    merge_staged_writes_into_txn(&mut executor, conn);
                    match stmt {
                        crate::sql::SqlStatement::CreateTable { .. } => {
                            StepOutcome::complete("CREATE TABLE")
                        }
                        crate::sql::SqlStatement::DropTable { .. } => {
                            StepOutcome::complete("DROP TABLE")
                        }
                        _ => StepOutcome::complete(msg),
                    }
                }
                Err(e) => {
                    if conn.txn.is_some() {
                        conn.txn_failed = true;
                    }
                    // The two catalog errors carry their PostgreSQL
                    // SQLSTATEs instead of the generic internal-error
                    // one: clients branch on these (42P01 undefined
                    // table, 42P07 duplicate table) the same way they
                    // branch on 23505 for duplicate keys.
                    let code = sqlstate_for_exec_error(&e);
                    StepOutcome::error(code, format!("Exec error: {e}"))
                }
            }
        }
        Err(e) if e.contains("query byte budget") || e.contains("is not in the FROM clause") => {
            StepOutcome::error(sqlstate_for_exec_error(&e), e)
        }
        Err(_) => {
            // Fall back to legacy KV query parser. Parameterized
            // statements never take this path: a bound value with
            // whitespace would split into multiple tokens here, so params
            // + legacy grammar is rejected as unsupported instead of
            // silently mis-parsed.
            if !params.is_empty() {
                return StepOutcome::error(
                    "0A000",
                    "parameterized statements require the SQL grammar; the legacy KV grammar does not support parameters",
                );
            }
            match query::parse_query(sql_trimmed) {
                Ok(parsed) => execute_parsed_kv_query(db, conn, &parsed),
                Err(e) => {
                    if conn.txn.is_some() {
                        conn.txn_failed = true;
                    }
                    StepOutcome::error("42601", format!("Parse error: {e}"))
                }
            }
        }
    }
}

/// Execute a parsed legacy-KV query and build its outcome. Used by both
/// wire protocols after the SQL parser declines a statement.
fn execute_parsed_kv_query(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    parsed: &query::Query,
) -> StepOutcome {
    // Reads use the transaction snapshot when a BEGIN block is open;
    // the write overlay below gives read-your-own-writes.
    let seq = conn
        .txn
        .as_ref()
        .map(|txn| txn.read_seq)
        .unwrap_or_else(|| db.get_seq());

    match &parsed.action {
        query::Action::SelectAll => {
            // Build scan range from conditions
            let (start_key, end_key) = build_scan_range(&parsed.conditions);

            let limit = match bounded_pgwire_query_limit(parsed.limit) {
                Ok(limit) => limit,
                Err(msg) => return StepOutcome::error("54000", msg),
            };
            let mut selected = std::collections::VecDeque::<(String, String)>::new();
            let mut bytes = 0usize;
            let scan = visit_kv_scan(db, conn, &start_key, &end_key, seq, |key, value| {
                if limit == 0 {
                    return Ok(false);
                }
                if selected.len() == limit
                    && let Some((k, v)) = selected.pop_front()
                {
                    bytes -= 72 + k.len() + v.len();
                }
                bytes = bytes.saturating_add(72 + key.len() + value.len());
                if bytes > MAX_PGWIRE_RESULT_BYTES {
                    return Err(crate::OmniError::BatchTooLarge(bytes));
                }
                selected.push_back((key, value));
                Ok(parsed.order_desc || selected.len() < limit)
            });
            if let Err(err) = scan {
                return kv_scan_error_outcome(conn, err);
            }
            if parsed.order_desc {
                selected.make_contiguous().reverse();
            }
            let rows: WireRows = selected
                .into_iter()
                .map(|(k, v)| vec![Some(k), Some(v)])
                .collect();
            let count = rows.len();
            let cols = vec![("key".into(), 25), ("value".into(), 25)];
            let result_bytes = approx_result_rows_bytes(&cols, &rows);
            if result_bytes > MAX_PGWIRE_RESULT_BYTES {
                if conn.txn.is_some() {
                    conn.txn_failed = true;
                }
                return StepOutcome::error(
                    "54000",
                    format!(
                        "query result size ({result_bytes} bytes) exceeds PgWire maximum of {MAX_PGWIRE_RESULT_BYTES} bytes"
                    ),
                );
            }
            StepOutcome::Rows {
                schema_columns: cols.clone(),
                columns: cols,
                rows,
                tag: format!("SELECT {count}"),
            }
        }

        query::Action::SelectCount => {
            let (start_key, end_key) = build_scan_range(&parsed.conditions);
            let mut count = 0usize;
            if let Err(err) = visit_kv_scan(db, conn, &start_key, &end_key, seq, |_, _| {
                count += 1;
                Ok(true)
            }) {
                return kv_scan_error_outcome(conn, err);
            }
            let cols = vec![("count".into(), 20)];
            StepOutcome::Rows {
                schema_columns: cols.clone(),
                columns: cols,
                rows: vec![vec![Some(count.to_string())]],
                tag: "SELECT 1".into(),
            }
        }

        query::Action::Insert(key, value) => {
            let mut batch = WriteBatch::new();
            match batch.set(key, value.clone()) {
                Ok(()) => match stage_kv_write(db, conn, batch) {
                    Ok(()) => StepOutcome::complete("INSERT 0 1"),
                    Err(e) => StepOutcome::error("XX000", format!("Insert failed: {e}")),
                },
                Err(e) => StepOutcome::error("XX000", format!("Batch error: {e}")),
            }
        }

        query::Action::Update(key, value) => {
            let mut batch = WriteBatch::new();
            match batch.set(key, value.clone()) {
                Ok(()) => match stage_kv_write(db, conn, batch) {
                    Ok(()) => StepOutcome::complete("UPDATE 1"),
                    Err(e) => StepOutcome::error("XX000", format!("Update failed: {e}")),
                },
                Err(e) => StepOutcome::error("XX000", format!("Batch error: {e}")),
            }
        }

        query::Action::Delete => {
            let (start_key, end_key) = build_scan_range(&parsed.conditions);
            let mut batch = WriteBatch::new();
            let mut deleted = 0;
            if let Err(err) = visit_kv_scan(db, conn, &start_key, &end_key, seq, |key, _| {
                batch.delete(&key)?;
                deleted += 1;
                Ok(true)
            }) {
                return kv_scan_error_outcome(conn, err);
            }

            if deleted > 0
                && let Err(e) = stage_kv_write(db, conn, batch)
            {
                return StepOutcome::error("XX000", format!("Delete failed: {e}"));
            }

            StepOutcome::complete(format!("DELETE {deleted}"))
        }
    }
}

/// Stages or commits a legacy-KV write batch: inside a transaction the
/// writes land in the transaction's write set — applied atomically by
/// the SSI engine at COMMIT, discarded untouched by ROLLBACK — and this
/// transaction's own later reads see them via the scan overlay. Outside
/// a transaction they commit immediately, exactly as before.
fn stage_kv_write(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    batch: WriteBatch,
) -> Result<(), String> {
    match conn.txn.as_mut() {
        Some(txn) => {
            for (key, value, ttl) in batch.buffered_writes {
                let key = String::from_utf8_lossy(&key).into_owned();
                txn.write_set.insert(key, (Some(value), ttl));
            }
            for key in batch.buffered_deletes {
                let key = String::from_utf8_lossy(&key).into_owned();
                txn.write_set.insert(key, (None, 0));
            }
            Ok(())
        }
        None => db
            .commit_batch(&batch)
            .map(|_| ())
            .map_err(|e| format!("{e:?}")),
    }
}

fn kv_scan_error_outcome(conn: &mut ConnectionState, err: crate::OmniError) -> StepOutcome {
    if conn.txn.is_some() {
        conn.txn_failed = true;
    }
    match err {
        crate::OmniError::StaleSnapshot { .. } => {
            StepOutcome::error("40001", format!("Scan failed: {err}"))
        }
        crate::OmniError::BatchTooLarge(_) => {
            StepOutcome::error("54000", "KV scan exceeds PgWire budget")
        }
        other => StepOutcome::error("XX000", format!("Scan failed: {other}")),
    }
}

/// A range scan with the transaction's staged writes overlaid — the
/// legacy-KV read-your-own-writes: keys this transaction wrote replace
/// stored copies, keys it deleted vanish, uncommitted writes are visible
/// only to this scan. Outside a transaction this is a plain scan.
fn visit_kv_scan(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    start_key: &str,
    end_key: &str,
    seq: u64,
    mut visit: impl FnMut(String, String) -> Result<bool, crate::OmniError>,
) -> Result<(), crate::OmniError> {
    if start_key > end_key {
        return Ok(());
    }
    // The range scan itself is an SSI read dependency — a committed
    // write inside [start, end] after this transaction's snapshot
    // aborts its COMMIT.
    if let Some(txn) = conn.txn.as_mut() {
        let mut end_exclusive = String::with_capacity(end_key.len() + 1);
        end_exclusive.push_str(end_key);
        end_exclusive.push('\0');
        txn.read_ranges.push((start_key.to_string(), end_exclusive));
    }
    let mut staged = conn
        .txn
        .iter()
        .flat_map(|txn| txn.write_set.iter())
        .filter(|(k, _)| !k.starts_with('\0') && k.as_str() >= start_key && k.as_str() <= end_key)
        .filter_map(|(k, (v, _))| v.as_ref().map(|v| (k, v)))
        .collect::<Vec<_>>();
    staged.sort_unstable_by_key(|(k, _)| *k);
    let mut staged = staged.into_iter().peekable();
    let mut scan = db.scan_iter_inner(start_key, end_key, seq)?;
    while let Some((key, value)) = scan.try_next()? {
        if key.starts_with('\0')
            || conn
                .txn
                .as_ref()
                .is_some_and(|txn| txn.write_set.contains_key(&key))
        {
            continue;
        }
        while let Some((k, v)) = staged.next_if(|(k, _)| *k < &key) {
            if !visit(k.clone(), v.clone())? {
                return Ok(());
            }
        }
        if !visit(key, value)? {
            return Ok(());
        }
    }
    for (k, v) in staged {
        if !visit(k.clone(), v.clone())? {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
fn overlay_kv_scan(
    db: &Arc<OmniKV>,
    conn: &mut ConnectionState,
    start: &str,
    end: &str,
    seq: u64,
) -> Result<Vec<(String, String)>, crate::OmniError> {
    let mut rows = Vec::new();
    visit_kv_scan(db, conn, start, end, seq, |k, v| {
        rows.push((k, v));
        Ok(true)
    })?;
    Ok(rows)
}

fn bounded_pgwire_query_limit(limit: Option<usize>) -> Result<usize, String> {
    match limit {
        Some(limit) if limit > MAX_PGWIRE_RESULT_ROWS => Err(format!(
            "SELECT LIMIT {limit} exceeds PgWire maximum of {MAX_PGWIRE_RESULT_ROWS} rows"
        )),
        Some(limit) => Ok(limit),
        None => Ok(MAX_PGWIRE_RESULT_ROWS),
    }
}

fn bounded_pgwire_sql_limit(limit: Option<usize>, offset: Option<usize>) -> Result<usize, String> {
    let offset = offset.unwrap_or(0);
    if offset > MAX_PGWIRE_RESULT_ROWS {
        return Err(format!(
            "SELECT OFFSET {offset} exceeds PgWire maximum query window of {MAX_PGWIRE_RESULT_ROWS} rows"
        ));
    }

    match limit {
        Some(limit) if limit > MAX_PGWIRE_RESULT_ROWS => Err(format!(
            "SELECT LIMIT {limit} exceeds PgWire maximum of {MAX_PGWIRE_RESULT_ROWS} rows"
        )),
        Some(limit) if limit.saturating_add(offset) > MAX_PGWIRE_RESULT_ROWS => Err(format!(
            "SELECT LIMIT/OFFSET window exceeds PgWire maximum of {MAX_PGWIRE_RESULT_ROWS} rows"
        )),
        Some(limit) => Ok(limit),
        None => Ok(MAX_PGWIRE_RESULT_ROWS - offset),
    }
}

fn enforce_pgwire_statement_limits(
    mut stmt: crate::sql::SqlStatement,
) -> Result<crate::sql::SqlStatement, String> {
    use crate::sql::{SqlStatement as S, WhereExpr as W};
    fn predicate(expr: &mut W) -> Result<(), String> {
        match expr {
            W::InSubquery(_, q) => visit(q, false)?,
            W::And(a, b) | W::Or(a, b) => {
                predicate(a)?;
                predicate(b)?;
            }
            W::Not(e) => predicate(e)?,
            _ => {}
        }
        Ok(())
    }
    fn visit(s: &mut S, root: bool) -> Result<(), String> {
        match s {
            S::Select {
                where_clause,
                having,
                limit,
                offset,
                ..
            } => {
                let bounded = bounded_pgwire_sql_limit(*limit, *offset)?;
                if root {
                    *limit = Some(bounded);
                }
                for expr in where_clause.iter_mut().chain(having) {
                    predicate(expr)?;
                }
            }
            S::SetOp {
                left, right, tail, ..
            } => {
                bounded_pgwire_sql_limit(tail.limit, tail.offset)?;
                visit(left, false)?;
                visit(right, false)?;
            }
            S::SelectValues { tail, .. } => {
                bounded_pgwire_sql_limit(tail.limit, tail.offset)?;
            }
            S::Update {
                where_clause: Some(expr),
                ..
            }
            | S::Delete {
                where_clause: Some(expr),
                ..
            } => predicate(expr)?,
            S::Explain(q) => visit(q, false)?,
            S::ExplainAnalyze(q) => visit(q, root)?,
            _ => {}
        }
        Ok(())
    }
    visit(&mut stmt, true)?;
    Ok(stmt)
}

/// Build scan range from WHERE conditions.
fn build_scan_range(conditions: &[query::Condition]) -> (String, String) {
    let mut start = String::new();
    let mut end = String::from("\u{10ffff}");

    // Both scan endpoints are inclusive. Intersect every condition.
    for query::Condition::Key(op, value) in conditions {
        if matches!(op, query::Operator::Eq | query::Operator::Gte) && value > &start {
            start.clone_from(value);
        }
        if matches!(op, query::Operator::Eq | query::Operator::Lte) && value < &end {
            end.clone_from(value);
        }
    }

    (start, end)
}

// ═══════════════════════════════════════════════════════════════════════
// Wire Protocol Message Builders
// ═══════════════════════════════════════════════════════════════════════

fn send_auth_ok(stream: &mut PgStream) -> std::io::Result<()> {
    let mut buf = Vec::new();
    buf.push(AUTH_OK);
    buf.extend_from_slice(&8i32.to_be_bytes());
    buf.extend_from_slice(&0i32.to_be_bytes());
    stream.write_all(&buf)
}

/// Send ReadyForQuery with the correct transaction status byte.
/// 'I' = idle (no transaction), 'T' = in transaction, 'E' = failed transaction
fn send_ready_for_query_status(stream: &mut PgStream, status: u8) -> std::io::Result<()> {
    stream.write_all(&ready_for_query_bytes(status))
}

fn ready_for_query_bytes(status: u8) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(READY_FOR_QUERY);
    buf.extend_from_slice(&5i32.to_be_bytes());
    buf.push(status);
    buf
}

fn send_parameter_status(stream: &mut PgStream, key: &str, value: &str) -> std::io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(key.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);

    let mut buf = Vec::new();
    buf.push(PARAMETER_STATUS);
    buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(&body);
    stream.write_all(&buf)
}

fn send_row_description(stream: &mut PgStream, columns: &[(&str, i32)]) -> std::io::Result<()> {
    let col_count = i16::try_from(columns.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "RowDescription column count exceeds i16::MAX",
        )
    })?;
    let mut body = Vec::new();
    body.extend_from_slice(&col_count.to_be_bytes());

    for (name, oid) in columns {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes()); // table OID
        body.extend_from_slice(&0i16.to_be_bytes()); // column #
        body.extend_from_slice(&oid.to_be_bytes()); // type OID
        let width: i16 = match oid {
            16 => 1,
            21 => 2,
            23 | 26 | 700 | 1082 => 4,
            20 | 701 | 1114 | 1184 => 8,
            2950 => 16,
            _ => -1,
        };
        body.extend_from_slice(&width.to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes()); // no type modifier
        body.extend_from_slice(&0i16.to_be_bytes()); // format (text)
    }

    let mut buf = Vec::new();
    buf.push(ROW_DESCRIPTION);
    buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(&body);
    stream.write_all(&buf)
}

/// Sends a ParameterDescription ('t') frame: int16 parameter count,
/// then one int32 type OID per parameter.
fn send_parameter_description(stream: &mut PgStream, oids: &[u32]) -> std::io::Result<()> {
    let count = i16::try_from(oids.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "ParameterDescription count exceeds i16::MAX",
        )
    })?;
    let mut body = Vec::with_capacity(2 + oids.len() * 4);
    body.extend_from_slice(&count.to_be_bytes());
    for oid in oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    let mut buf = Vec::with_capacity(1 + 4 + body.len());
    buf.push(PARAMETER_DESCRIPTION);
    buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(&body);
    stream.write_all(&buf)
}

fn send_data_row(stream: &mut PgStream, values: &[Option<String>]) -> std::io::Result<()> {
    if values.len() > i16::MAX as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "DataRow column count exceeds i16::MAX",
        ));
    }
    stream.write_all(&data_row_bytes(values))
}

fn data_row_bytes(values: &[Option<String>]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(values.len() as i16).to_be_bytes());

    for val in values {
        match val {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(val) => {
                let bytes = val.as_bytes();
                body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                body.extend_from_slice(bytes);
            }
        }
    }

    let mut buf = Vec::new();
    buf.push(DATA_ROW);
    buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(&body);
    buf
}

fn send_command_complete(stream: &mut PgStream, tag: &str) -> std::io::Result<()> {
    stream.write_all(&command_complete_bytes(tag))
}

fn command_complete_bytes(tag: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(tag.as_bytes());
    body.push(0);

    let mut buf = Vec::new();
    buf.push(COMMAND_COMPLETE);
    buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(&body);
    buf
}

fn send_error(
    stream: &mut PgStream,
    severity: &str,
    code: &str,
    message: &str,
) -> std::io::Result<()> {
    stream.write_all(&error_response_bytes(severity, code, message))
}

/// Sends a WARNING/NOTICE as a NoticeResponse ('N') frame, the frame real
/// drivers (psql prints it, pg8000 ignores it) expect for benign warnings.
/// ErrorResponse ('E') is reserved for errors: DBAPI drivers raise on any
/// ErrorResponse, so a benign COMMIT-outside-transaction warning must never
/// travel as 'E'.
fn send_notice(stream: &mut PgStream, code: &str, message: &str) -> std::io::Result<()> {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"WARNING\0");
    payload.push(b'C');
    payload.extend_from_slice(code.as_bytes());
    payload.push(0);
    payload.push(b'M');
    payload.extend_from_slice(message.as_bytes());
    payload.push(0);
    payload.push(0);
    let total_len = u32::try_from(payload.len() + 4).expect("notice length fits u32");
    let mut msg = Vec::with_capacity(1 + 4 + payload.len());
    msg.push(NOTICE_RESPONSE);
    msg.extend_from_slice(&total_len.to_be_bytes());
    msg.extend_from_slice(&payload);
    stream.write_all(&msg)
}

fn error_response_bytes(severity: &str, code: &str, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(severity.as_bytes());
    body.push(0);
    body.push(b'V');
    body.extend_from_slice(severity.as_bytes());
    body.push(0);
    body.push(b'C');
    body.extend_from_slice(code.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0); // Terminator

    let mut buf = Vec::new();
    buf.push(ERROR_RESPONSE);
    buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(&body);
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pgwire_contract_retries_only_pending_connection_errors() {
        use std::io::ErrorKind::*;
        for kind in [ConnectionAborted, ConnectionReset, TimedOut] {
            assert!(pending_connection_error(&kind.into()));
        }
        for kind in [InvalidInput, PermissionDenied, WouldBlock, OutOfMemory] {
            assert!(!pending_connection_error(&kind.into()));
        }
        #[cfg(target_os = "linux")]
        {
            use rustix::io::Errno;
            assert!(pending_connection_error(&Errno::PROTO.into()));
            assert!(!pending_connection_error(&Errno::MFILE.into()));
            assert!(!pending_connection_error(&Errno::NFILE.into()));
        }
    }

    #[test]
    fn sqlstate_undefined_column_is_42703() {
        assert_eq!(
            sqlstate_for_exec_error("column \"v\" does not exist"),
            "42703"
        );
    }

    #[test]
    fn sqlstate_undefined_table_is_42p01() {
        assert_eq!(sqlstate_for_exec_error("Table 't' does not exist"), "42P01");
    }
    #[test]
    fn sqlstate_missing_from_clause_entry_is_42p01() {
        assert_eq!(
            sqlstate_for_exec_error("table \"nope\" is not in the FROM clause of this statement"),
            "42P01"
        );
    }

    #[test]
    fn sqlstate_duplicate_table_is_42p07() {
        assert_eq!(sqlstate_for_exec_error("Table 't' already exists"), "42P07");
    }

    #[test]
    fn sqlstate_other_is_internal_error() {
        assert_eq!(sqlstate_for_exec_error("disk on fire"), "XX000");
    }

    #[test]
    fn sqlstate_ambiguous_column_is_42702() {
        assert_eq!(
            sqlstate_for_exec_error("column \"id\" is ambiguous — qualify it"),
            "42702"
        );
    }

    #[test]
    fn sqlstate_duplicate_primary_key_is_23505() {
        assert_eq!(
            sqlstate_for_exec_error("duplicate key value violates primary key of table 't'"),
            "23505"
        );
    }

    use crate::sql::{SqlStatement, parse_sql};

    fn pgwire_frame_length(frame: &[u8]) -> usize {
        let length_bytes: [u8; 4] = frame[1..5].try_into().expect("length bytes");
        let encoded = u32::from_be_bytes(length_bytes);
        usize::try_from(encoded).expect("frame length fits usize")
    }

    #[test]
    fn pgwire_contract_ready_for_query_frames_are_stable() {
        assert_eq!(ready_for_query_bytes(b'I'), vec![b'Z', 0, 0, 0, 5, b'I']);
        assert_eq!(ready_for_query_bytes(b'T'), vec![b'Z', 0, 0, 0, 5, b'T']);
        assert_eq!(ready_for_query_bytes(b'E'), vec![b'Z', 0, 0, 0, 5, b'E']);
    }

    #[test]
    fn pgwire_contract_command_complete_frame_is_stable() {
        let frame = command_complete_bytes("SELECT 1");

        assert_eq!(frame[0], b'C');
        assert_eq!(pgwire_frame_length(&frame), frame.len() - 1);
        assert_eq!(&frame[5..], b"SELECT 1\0");
    }

    #[test]
    fn pgwire_data_row_null_uses_negative_length_literal_null_is_text() {
        let frame = data_row_bytes(&[None, Some("NULL".into())]);

        assert_eq!(
            frame,
            vec![
                b'D', 0, 0, 0, 18, // frame type and length
                0, 2, // two fields
                0xff, 0xff, 0xff, 0xff, // SQL NULL
                0, 0, 0, 4, b'N', b'U', b'L', b'L', // literal text "NULL"
            ]
        );
    }

    #[test]
    fn pgwire_contract_error_response_fields_are_stable() {
        let frame = error_response_bytes("ERROR", "42601", "Parse error: invalid query");

        assert_eq!(frame[0], b'E');
        assert_eq!(pgwire_frame_length(&frame), frame.len() - 1);
        assert_eq!(
            &frame[5..],
            b"SERROR\0VERROR\0C42601\0MParse error: invalid query\0\0"
        );
    }

    #[test]
    fn cleartext_is_safe_on_loopback_and_private_binds() {
        assert!(is_cleartext_safe_bind("127.0.0.1:5432"));
        assert!(is_cleartext_safe_bind("[::1]:5432"));
        assert!(is_cleartext_safe_bind("10.0.0.5:5432"));
        assert!(is_cleartext_safe_bind("192.168.1.1:5432"));
        assert!(is_cleartext_safe_bind("172.16.0.1:5432"));
        assert!(is_cleartext_safe_bind("[fc00::1]:5432"));
        assert!(!is_cleartext_safe_bind("8.8.8.8:5432"));
        assert!(!is_cleartext_safe_bind("[2001:4860::1]:5432"));
        // A hostname to be resolved later cannot be classified, so it is
        // treated as unsafe rather than assumed private.
        assert!(!is_cleartext_safe_bind("db.internal:5432"));
    }

    #[test]
    fn only_loopback_is_exempt_from_required_tls() {
        assert!(is_loopback_bind("127.0.0.1:5432"));
        assert!(is_loopback_bind("[::1]:5432"));
        assert!(!is_loopback_bind("10.0.0.5:5432"));
        assert!(!is_loopback_bind("192.168.1.1:5432"));
        assert!(!is_loopback_bind("0.0.0.0:5432"));
        assert!(!is_loopback_bind("8.8.8.8:5432"));
        assert!(!is_loopback_bind("db.internal:5432"));
    }

    #[test]
    fn pgwire_frame_length_validation_rejects_invalid_lengths_before_allocation() {
        let short = validate_pgwire_body_len(3, "startup message").expect_err("short frame");
        assert_eq!(short.kind(), std::io::ErrorKind::InvalidData);
        assert!(short.to_string().contains("too short"));

        let huge = validate_pgwire_body_len(MAX_PGWIRE_PACKET_BYTES + 5, "message")
            .expect_err("huge frame");
        assert_eq!(huge.kind(), std::io::ErrorKind::InvalidData);
        assert!(huge.to_string().contains("too large"));

        assert_eq!(
            validate_pgwire_body_len(4 + MAX_PGWIRE_PACKET_BYTES, "message")
                .expect("maximum legal frame"),
            MAX_PGWIRE_PACKET_BYTES
        );
    }

    #[test]
    fn pgwire_legacy_query_limit_defaults_and_rejects_oversized_limits() {
        assert_eq!(
            bounded_pgwire_query_limit(None).expect("default"),
            MAX_PGWIRE_RESULT_ROWS
        );
        assert_eq!(bounded_pgwire_query_limit(Some(25)).expect("explicit"), 25);
        assert!(bounded_pgwire_query_limit(Some(MAX_PGWIRE_RESULT_ROWS + 1)).is_err());
    }

    #[test]
    fn pgwire_sql_limit_caps_unbounded_selects_before_execution() {
        let stmt = parse_sql("SELECT * FROM users").expect("parse");
        let limited = enforce_pgwire_statement_limits(stmt).expect("limited");

        match limited {
            SqlStatement::Select { limit, .. } => assert_eq!(limit, Some(MAX_PGWIRE_RESULT_ROWS)),
            other => panic!("expected select, got {other:?}"),
        }
    }

    #[test]
    fn pgwire_sql_limit_rejects_oversized_explicit_windows() {
        let too_large = parse_sql("SELECT * FROM users LIMIT 10001").expect("parse");
        assert!(enforce_pgwire_statement_limits(too_large).is_err());

        let too_wide = parse_sql("SELECT * FROM users LIMIT 10000 OFFSET 1").expect("parse");
        assert!(enforce_pgwire_statement_limits(too_wide).is_err());
    }

    #[test]
    fn pgwire_password_compare_reads_every_byte() {
        assert!(constant_time_eq(b"hunter2", b"hunter2"));
        assert!(!constant_time_eq(b"hunter2", b"hunter3"));
        assert!(!constant_time_eq(b"hunter2", b"hunter"));
        assert!(!constant_time_eq(b"hunter2", b"xunter2"));
        assert!(constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"", b"a"));
    }

    #[test]
    fn pgwire_rate_limiter_rejects_abusive_client_identity() {
        let rate_limiter = RateLimiter::new(0.01, 1, 10);
        assert!(acquire_pgwire_query_permit(&rate_limiter, "pgwire:ip:127.0.0.1").is_ok());
        assert!(acquire_pgwire_query_permit(&rate_limiter, "pgwire:ip:127.0.0.1").is_err());
        assert!(acquire_pgwire_query_permit(&rate_limiter, "pgwire:ip:127.0.0.2").is_ok());
    }

    #[test]
    fn pgwire_overlay_kv_scan_inclusive_end_key_ryow_and_single_predicate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = OmniKV::open(
            dir.path()
                .join("manifest.json")
                .to_str()
                .expect("manifest path"),
            dir.path().join("wal.bin").to_str().expect("wal path"),
        )
        .expect("open db");
        let mut seed = WriteBatch::new();
        seed.set("a", "sa".into()).expect("seed a");
        seed.set("m", "sm".into()).expect("seed m");
        db.commit_batch(&seed).expect("commit seed");

        let tm = TransactionManager::new(db.clone());
        let mut conn = ConnectionState::new();

        // 1. Staged insert at exact inclusive end_key "z" appears in scan and
        // records exactly one inclusive predicate ("a", "z\0").
        let mut t_insert = tm.begin();
        t_insert
            .write_set
            .insert("z".into(), (Some("new-z".into()), 0));
        let seq1 = t_insert.read_seq;
        conn.txn = Some(t_insert);
        assert_eq!(
            overlay_kv_scan(&db, &mut conn, "a", "z", seq1).expect("insert overlay scan"),
            vec![
                ("a".into(), "sa".into()),
                ("m".into(), "sm".into()),
                ("z".into(), "new-z".into()),
            ]
        );
        assert_eq!(
            conn.txn.as_ref().expect("active txn").read_ranges,
            vec![("a".to_string(), "z\0".to_string())]
        );
        tm.abort(conn.txn.as_mut().expect("insert txn"));

        // 2. Disjoint staged write ("w") + scan [a, z] must abort on SSI RANGE
        // conflict when a concurrent write lands on exact end_key "z".
        let mut t_pred = tm.begin();
        t_pred.write_set.insert("w".into(), (Some("vw".into()), 0));
        let seq2 = t_pred.read_seq;
        conn.txn = Some(t_pred);
        let _ = overlay_kv_scan(&db, &mut conn, "a", "z", seq2).expect("pred overlay scan");
        let mut concurrent = WriteBatch::new();
        concurrent.set("z", "stored-z".into()).expect("set z");
        db.commit_batch(&concurrent).expect("commit stored z");
        let err = tm
            .commit(conn.txn.as_mut().expect("pred txn"))
            .expect_err("concurrent write at exact end_key must abort via RANGE predicate");
        assert!(
            err.to_string().contains("SSI CONFLICT (RANGE)"),
            "expected SSI RANGE conflict at inclusive end_key, got: {err}"
        );

        // 3. Staged overwrite of existing stored key "z" at exact end_key.
        let mut t_update = tm.begin();
        t_update
            .write_set
            .insert("z".into(), (Some("updated-z".into()), 0));
        let seq3 = t_update.read_seq;
        conn.txn = Some(t_update);
        assert_eq!(
            overlay_kv_scan(&db, &mut conn, "a", "z", seq3).expect("update overlay scan"),
            vec![
                ("a".into(), "sa".into()),
                ("m".into(), "sm".into()),
                ("z".into(), "updated-z".into()),
            ]
        );
        tm.abort(conn.txn.as_mut().expect("update txn"));

        // 4. Staged delete of existing stored key "z" keeps "z" absent.
        let mut t_delete = tm.begin();
        t_delete.write_set.insert("z".into(), (None, 0));
        let seq4 = t_delete.read_seq;
        conn.txn = Some(t_delete);
        assert_eq!(
            overlay_kv_scan(&db, &mut conn, "a", "z", seq4).expect("delete overlay scan"),
            vec![("a".into(), "sa".into()), ("m".into(), "sm".into())]
        );
        tm.abort(conn.txn.as_mut().expect("delete txn"));
    }

    #[test]
    fn pgwire_overlay_kv_scan_propagates_stale_snapshot_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = OmniKV::open(
            dir.path()
                .join("manifest.json")
                .to_str()
                .expect("manifest path"),
            dir.path().join("wal.bin").to_str().expect("wal path"),
        )
        .expect("open db");
        let tm = TransactionManager::new(db.clone());
        let mut conn = ConnectionState::new();
        let t_stale = tm.begin();
        let stale_seq = t_stale.read_seq;
        conn.txn = Some(t_stale);
        let mut raised = (**db.load_roots()).clone();
        raised.read_seq_floor = stale_seq + 10;
        db.roots.store(Arc::new(raised));
        assert!(
            matches!(
                overlay_kv_scan(&db, &mut conn, "a", "z", stale_seq),
                Err(crate::OmniError::StaleSnapshot { .. })
            ),
            "overlay_kv_scan must propagate StaleSnapshot instead of returning empty"
        );
        let parsed = query::parse_query("SELECT * WHERE key >= a AND key <= z").expect("parse");
        let outcome = execute_parsed_kv_query(&db, &mut conn, &parsed);
        assert!(conn.txn_failed, "StaleSnapshot scan must mark txn_failed");
        match outcome {
            StepOutcome::Error { code, .. } => assert_eq!(code, "40001"),
            other => panic!("expected 40001 StaleSnapshot error, got {other:?}"),
        }
        tm.abort(conn.txn.as_mut().expect("stale txn"));
    }
}
