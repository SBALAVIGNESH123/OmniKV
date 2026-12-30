use std::{
    fmt,
    path::{Path, PathBuf},
    str::FromStr,
};

use serde::{Deserialize, Serialize};

pub const SCAN_REPLY_MIB: u16 = 16;
pub const SCAN_MERGE_MIB: u16 = 4;
// Encoded input, decoder output or cache copy, and up to three UTF-8 bytes per input byte.
pub const SCAN_DECODE_MIB: u16 = (omnikv_codec::MAX_ENCODED_VALUE_SIZE
    + 4 * omnikv_codec::MAX_VALUE_SIZE as u64)
    .div_ceil(1024 * 1024) as u16;
// A growing reply may briefly own both the old and new allocations.
pub const SCAN_RESERVATION_MIB: u16 = 2 * SCAN_REPLY_MIB + SCAN_DECODE_MIB + SCAN_MERGE_MIB;

pub const DEV_JWT_SECRET: &str = "dev-secret-do-not-use-in-production";
pub const DEV_BOOTSTRAP_ADMIN_KEY: &str = "dev-bootstrap-admin-key-do-not-use-in-production";
pub const DEV_RAFT_AUTH_TOKEN: &str = "dev-raft-peer-token-do-not-use-in-production";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ServerMode {
    #[default]
    Development,
    Production,
}

impl fmt::Display for ServerMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServerMode::Development => write!(f, "development"),
            ServerMode::Production => write!(f, "production"),
        }
    }
}

impl std::str::FromStr for ServerMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "production" | "prod" => Ok(ServerMode::Production),
            "development" | "dev" => Ok(ServerMode::Development),
            other => Err(format!("unknown mode: {other}")),
        }
    }
}

const DEFAULT_CONFIG_PATH: &str = "omnikv.toml";
const OMNIKV_CONFIG_ENV: &str = "OMNIKV_CONFIG";
const LEGACY_OMNI_CONFIG_ENV: &str = "OMNI_CONFIG";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    pub manifest_path: String,
    pub wal_path: String,
    pub backup_dir: String,
    pub max_open_files: u32,
    pub write_buffer_mb: u32,
    pub compaction_workers: u32,
    pub memtable_flush_threshold: usize,
    pub l0_compaction_trigger: usize,
    pub l1_compaction_trigger: usize,
    pub l0_write_stall_threshold: usize,
    pub write_stall_wait_attempts: u32,
    pub write_stall_wait_ms: u64,
    pub compaction_check_interval_ms: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            manifest_path: "manifest.json".into(),
            wal_path: "wal.bin".into(),
            backup_dir: "./data/backups".into(),
            max_open_files: 512,
            write_buffer_mb: 64,
            compaction_workers: 2,
            memtable_flush_threshold: 10_000,
            l0_compaction_trigger: 4,
            l1_compaction_trigger: 4,
            l0_write_stall_threshold: 12,
            write_stall_wait_attempts: 50,
            write_stall_wait_ms: 100,
            compaction_check_interval_ms: 500,
        }
    }
}

impl StorageConfig {
    pub fn compaction_policy(&self) -> crate::CompactionPolicy {
        crate::CompactionPolicy {
            l0_compaction_trigger: self.l0_compaction_trigger,
            l1_compaction_trigger: self.l1_compaction_trigger,
            l0_write_stall_threshold: self.l0_write_stall_threshold,
            write_stall_wait_attempts: self.write_stall_wait_attempts,
            write_stall_wait_ms: self.write_stall_wait_ms,
        }
    }
}

/// Leave `raft_addr` and `node_id` unset for a standalone server.
///
/// Fresh voters use the same ordered `bootstrap_voters` list in every mode.
/// The optional `peers` list omits this node.
/// New learners receive membership from the leader.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftConfig {
    /// This node's cluster ID (openraft NodeId). 1-based.
    pub node_id: Option<u64>,
    /// Bind address for consensus traffic (`0.0.0.0:port` is valid).
    pub raft_addr: Option<String>,
    /// Routable address peers use to reach this node. Defaults to raft_addr.
    #[serde(default)]
    pub advertise_addr: Option<String>,
    /// Other initial members in ID order, excluding this node.
    pub peers: Vec<String>,
    /// Shared bootstrap roster in ID order, including this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_voters: Option<Vec<String>>,
    /// Start a blank replica for admission through `add_learner`.
    #[serde(default)]
    pub join_as_learner: bool,
    /// Shared bearer token for peer RPC authentication.
    #[serde(default = "default_raft_auth_token")]
    pub auth_token: String,
    /// Enable TLS for peer RPCs.
    #[serde(default)]
    pub tls: bool,
    /// PEM CA bundle for peer certificate verification.
    #[serde(default)]
    pub tls_ca_path: Option<String>,
    /// Override election/heartbeat tuning (defaults suit tests and LANs).
    pub heartbeat_interval_ms: Option<u64>,
    pub election_timeout_min_ms: Option<u64>,
    pub election_timeout_max_ms: Option<u64>,
    /// Maximum local apply lag for follower reads. Defaults to one replication payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_lag_entries: Option<u64>,
    /// Per-chunk RPC budget, including storage installation on the final chunk.
    pub install_snapshot_timeout_ms: Option<std::num::NonZeroU32>,
    /// Size of each outbound OpenRaft snapshot chunk, in KiB.
    pub snapshot_chunk_size_kib: Option<u32>,
}

impl RaftConfig {
    /// Check local identity before the node has learned a membership.
    pub fn validate_bootstrap(&self, id: u64, advertised: &str) -> Result<(), ConfigError> {
        if self.join_as_learner {
            if id <= 1 || self.bootstrap_voters.is_some() || !self.peers.is_empty() {
                return Err(ConfigError(
                    "OMNIKV_RAFT_JOIN_AS_LEARNER requires a node ID above 1 and no bootstrap voters or peers".into(),
                ));
            }
            return bootstrap_endpoint(advertised).map(|_| ());
        }
        let voters = self.bootstrap_voters.as_ref().ok_or_else(|| {
            ConfigError(format!(
                "fresh Raft voter {id} requires OMNIKV_RAFT_BOOTSTRAP_VOTERS including this node. \
                 For a new learner use an ID above 1, set OMNIKV_RAFT_JOIN_AS_LEARNER=true and omit both lists"
            ))
        })?;
        if voters.is_empty() {
            return Err(ConfigError("raft.bootstrap_voters cannot be empty".into()));
        }
        let mut seen = std::collections::HashSet::new();
        for voter in voters {
            if !seen.insert(bootstrap_endpoint(voter)?) {
                return Err(ConfigError(format!("duplicate bootstrap voter: {voter}")));
            }
        }
        let expected = usize::try_from(id)
            .ok()
            .and_then(|n| n.checked_sub(1))
            .and_then(|index| voters.get(index))
            .ok_or_else(|| {
                ConfigError(format!(
                    "fresh Raft node ID {id} outside bootstrap range 1..={}",
                    voters.len()
                ))
            })?;
        if advertised != expected {
            return Err(ConfigError(format!(
                "Raft node {id} advertises {advertised}, expected {expected} in raft.bootstrap_voters"
            )));
        }
        if !self.peers.is_empty()
            && self
                .peers
                .iter()
                .ne(voters.iter().filter(|addr| *addr != expected))
        {
            return Err(ConfigError(
                "OMNIKV_RAFT_PEERS must match OMNIKV_RAFT_BOOTSTRAP_VOTERS with this node omitted"
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn snapshot_chunk_bytes(&self) -> Result<Option<u64>, ConfigError> {
        match self.snapshot_chunk_size_kib {
            Some(kib @ 64..=4096) => Ok(Some(u64::from(kib) * 1024)),
            Some(_) => Err(ConfigError(
                "raft.snapshot_chunk_size_kib must be between 64 and 4096".into(),
            )),
            None => Ok(None),
        }
    }
}

fn bootstrap_endpoint(addr: &str) -> Result<reqwest::Url, ConfigError> {
    validate_raft_endpoint(addr, "Raft bootstrap address")?;
    reqwest::Url::parse(&format!("http://{addr}"))
        .ok()
        .filter(|url| {
            !matches!(url.host_str(), None | Some("0.0.0.0" | "[::]"))
                && !addr.contains(['@', '/', '\\', '?', '#', '%'])
                && !addr.contains(char::is_whitespace)
                && !addr.contains(char::is_control)
        })
        .ok_or_else(|| ConfigError("invalid Raft bootstrap address".into()))
}

fn default_raft_auth_token() -> String {
    DEV_RAFT_AUTH_TOKEN.into()
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            node_id: None,
            raft_addr: None,
            advertise_addr: None,
            peers: Vec::new(),
            bootstrap_voters: None,
            join_as_learner: false,
            auth_token: default_raft_auth_token(),
            tls: false,
            tls_ca_path: None,
            heartbeat_interval_ms: None,
            election_timeout_min_ms: None,
            election_timeout_max_ms: None,
            read_lag_entries: None,
            install_snapshot_timeout_ms: None,
            snapshot_chunk_size_kib: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
pub struct ServerConfig {
    #[serde(default)]
    pub mode: ServerMode,
    #[serde(default = "default_http_addr")]
    pub http_addr: String,
    #[serde(default = "default_quic_addr")]
    pub quic_addr: String,
    #[serde(default = "default_pgwire_addr")]
    pub pgwire_addr: String,
    /// Whether the PgWire listener upgrades to TLS when a client sends an
    /// SSLRequest. On by default: the PgWire password is compared in
    /// cleartext, so without TLS it crosses the wire readable by anyone on
    /// the path. Plaintext startup is then allowed on loopback only.
    #[serde(default = "default_pgwire_tls")]
    pub pgwire_tls: bool,
    #[serde(default = "default_tcp_addr")]
    pub tcp_addr: String,
    /// Explicit opt-in for binding the TCP command interface on a
    /// non-loopback address. The interface is JWT-gated either way, but a
    /// public bind still exposes an unrestricted read/write path to every
    /// host that can reach the port, so it never happens by accident.
    #[serde(default)]
    pub tcp_bind_public: bool,
    /// Whether the TCP command interface requires TLS. On by default: the
    /// interface is JWT-gated, and without TLS the token crosses the wire in
    /// cleartext for anyone on the path to capture and replay. Loopback is
    /// the only place plaintext is tolerated, for local telnet debugging.
    #[serde(default = "default_tcp_tls")]
    pub tcp_tls: bool,
    #[serde(default = "default_jwt_secret")]
    pub jwt_secret: String,
    #[serde(default = "default_bootstrap_admin_key")]
    pub bootstrap_admin_key: String,
    #[serde(default = "default_rate_limit_per_sec")]
    pub rate_limit_per_sec: f64,
    #[serde(default = "default_rate_limit_burst")]
    pub rate_limit_burst: u32,
    #[serde(default = "default_rate_limit_max_users")]
    pub rate_limit_max_users: usize,
    /// Maximum concurrent REST and TCP scan responses, including slow readers.
    #[serde(default = "default_max_in_flight_scans")]
    pub max_in_flight_scans: u16,
    /// Shared reservation budget for scan encoding, heap decoding and pending replies.
    #[serde(default = "default_scan_memory_mib")]
    pub scan_memory_mib: u16,
    #[serde(default)]
    pub tls_cert_path: Option<String>,
    #[serde(default)]
    pub tls_key_path: Option<String>,
    #[serde(default)]
    pub tls_insecure_skip: bool,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub raft: RaftConfig,
}

fn default_http_addr() -> String {
    "127.0.0.1:7070".into()
}

fn default_quic_addr() -> String {
    "127.0.0.1:7071".into()
}

fn default_pgwire_addr() -> String {
    "127.0.0.1:5432".into()
}

fn default_tcp_addr() -> String {
    "127.0.0.1:7072".into()
}

fn default_tcp_tls() -> bool {
    true
}

fn default_max_in_flight_scans() -> u16 {
    8
}

fn default_scan_memory_mib() -> u16 {
    256
}

fn default_pgwire_tls() -> bool {
    true
}

fn default_jwt_secret() -> String {
    DEV_JWT_SECRET.into()
}

fn default_bootstrap_admin_key() -> String {
    DEV_BOOTSTRAP_ADMIN_KEY.into()
}

fn default_rate_limit_per_sec() -> f64 {
    1000.0
}

fn default_rate_limit_burst() -> u32 {
    100
}

fn default_rate_limit_max_users() -> usize {
    10_000
}

fn default_log_level() -> String {
    "info".into()
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            mode: ServerMode::default(),
            http_addr: default_http_addr(),
            quic_addr: default_quic_addr(),
            pgwire_addr: default_pgwire_addr(),
            pgwire_tls: default_pgwire_tls(),
            tcp_addr: default_tcp_addr(),
            tcp_bind_public: false,
            tcp_tls: default_tcp_tls(),
            jwt_secret: default_jwt_secret(),
            bootstrap_admin_key: default_bootstrap_admin_key(),
            rate_limit_per_sec: default_rate_limit_per_sec(),
            rate_limit_burst: default_rate_limit_burst(),
            rate_limit_max_users: default_rate_limit_max_users(),
            max_in_flight_scans: default_max_in_flight_scans(),
            scan_memory_mib: default_scan_memory_mib(),
            tls_cert_path: None,
            tls_key_path: None,
            tls_insecure_skip: false,
            log_level: default_log_level(),
            storage: StorageConfig::default(),
            raft: RaftConfig::default(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "config error: {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

impl ServerConfig {
    /// Load development configuration with the normal runtime precedence:
    ///
    /// defaults < config file < environment variables.
    pub fn load_dev() -> Result<Self, ConfigError> {
        let mut cfg = Self::load_from_runtime_sources(std::iter::empty::<String>())?;
        cfg.mode = ServerMode::Development;
        cfg.validate_common()?;
        Ok(cfg)
    }

    /// Load production configuration with the normal runtime precedence, then
    /// force production validation. This is retained for callers that require
    /// fail-closed production startup regardless of file/env mode.
    pub fn load_production() -> Result<Self, ConfigError> {
        let mut cfg = Self::load_from_runtime_sources(std::iter::empty::<String>())?;
        cfg.mode = ServerMode::Production;
        cfg.validate_production()?;
        Ok(cfg)
    }

    /// Load server configuration from CLI/config/env/defaults.
    ///
    /// Precedence is: defaults < config file < environment variables. CLI
    /// currently controls the config file path via `--config <path>` or
    /// `--config=<path>` and has higher precedence than `OMNIKV_CONFIG` /
    /// legacy `OMNI_CONFIG` for selecting that file.
    pub fn load_server_from_args<I, S>(args: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let cfg = Self::load_from_runtime_sources(args)?;
        cfg.validate_runtime()?;
        Ok(cfg)
    }

    pub fn apply_env(&mut self) -> Result<(), ConfigError> {
        if let Ok(v) = std::env::var("OMNIKV_MODE") {
            self.mode = parse_env_value("OMNIKV_MODE", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_HTTP_ADDR") {
            self.http_addr = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_QUIC_ADDR") {
            self.quic_addr = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_PGWIRE_ADDR") {
            self.pgwire_addr = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_TCP_ADDR") {
            self.tcp_addr = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_TCP_BIND_PUBLIC") {
            self.tcp_bind_public = parse_env_value("OMNIKV_TCP_BIND_PUBLIC", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_TCP_TLS") {
            self.tcp_tls = parse_env_value("OMNIKV_TCP_TLS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_PGWIRE_TLS") {
            self.pgwire_tls = parse_env_value("OMNIKV_PGWIRE_TLS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_JWT_SECRET") {
            self.jwt_secret = v;
        } else if let Ok(v) = std::env::var("OMNI_JWT_SECRET") {
            self.jwt_secret = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_BOOTSTRAP_ADMIN_KEY") {
            self.bootstrap_admin_key = v;
        } else if let Ok(v) = std::env::var("OMNI_BOOTSTRAP_ADMIN_KEY") {
            self.bootstrap_admin_key = v;
        }
        if let Ok(v) =
            std::env::var("OMNIKV_RATE_LIMIT_PER_SEC").or_else(|_| std::env::var("OMNI_RATE_LIMIT"))
        {
            self.rate_limit_per_sec = parse_env_value(
                if std::env::var("OMNIKV_RATE_LIMIT_PER_SEC").is_ok() {
                    "OMNIKV_RATE_LIMIT_PER_SEC"
                } else {
                    "OMNI_RATE_LIMIT"
                },
                &v,
            )?;
        }
        if let Ok(v) =
            std::env::var("OMNIKV_RATE_LIMIT_BURST").or_else(|_| std::env::var("OMNI_RATE_BURST"))
        {
            self.rate_limit_burst = parse_env_value(
                if std::env::var("OMNIKV_RATE_LIMIT_BURST").is_ok() {
                    "OMNIKV_RATE_LIMIT_BURST"
                } else {
                    "OMNI_RATE_BURST"
                },
                &v,
            )?;
        }
        if let Ok(v) = std::env::var("OMNIKV_RATE_LIMIT_MAX_USERS") {
            self.rate_limit_max_users = parse_env_value("OMNIKV_RATE_LIMIT_MAX_USERS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_MAX_IN_FLIGHT_SCANS") {
            self.max_in_flight_scans = parse_env_value("OMNIKV_MAX_IN_FLIGHT_SCANS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_SCAN_MEMORY_MIB") {
            self.scan_memory_mib = parse_env_value("OMNIKV_SCAN_MEMORY_MIB", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_TLS_CERT_PATH") {
            self.tls_cert_path = if v.is_empty() { None } else { Some(v) };
        }
        if let Ok(v) = std::env::var("OMNIKV_TLS_KEY_PATH") {
            self.tls_key_path = if v.is_empty() { None } else { Some(v) };
        }
        if let Ok(v) = std::env::var("OMNIKV_TLS_INSECURE_SKIP") {
            self.tls_insecure_skip = parse_env_value("OMNIKV_TLS_INSECURE_SKIP", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_LOG_LEVEL") {
            self.log_level = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_DATA_DIR") {
            let data_dir = PathBuf::from(v);
            self.storage.manifest_path = path_to_string(data_dir.join("manifest.json"))?;
            self.storage.wal_path = path_to_string(data_dir.join("wal.bin"))?;
            self.storage.backup_dir = path_to_string(data_dir.join("backups"))?;
        }
        if let Ok(v) = std::env::var("OMNIKV_MANIFEST_PATH") {
            self.storage.manifest_path = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_WAL_PATH") {
            self.storage.wal_path = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_BACKUP_DIR") {
            self.storage.backup_dir = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_MAX_OPEN_FILES") {
            self.storage.max_open_files = parse_env_value("OMNIKV_MAX_OPEN_FILES", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_WRITE_BUFFER_MB") {
            self.storage.write_buffer_mb = parse_env_value("OMNIKV_WRITE_BUFFER_MB", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_COMPACTION_WORKERS") {
            self.storage.compaction_workers = parse_env_value("OMNIKV_COMPACTION_WORKERS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_MEMTABLE_FLUSH_THRESHOLD") {
            self.storage.memtable_flush_threshold =
                parse_env_value("OMNIKV_MEMTABLE_FLUSH_THRESHOLD", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_L0_COMPACTION_TRIGGER") {
            self.storage.l0_compaction_trigger =
                parse_env_value("OMNIKV_L0_COMPACTION_TRIGGER", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_L1_COMPACTION_TRIGGER") {
            self.storage.l1_compaction_trigger =
                parse_env_value("OMNIKV_L1_COMPACTION_TRIGGER", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_L0_WRITE_STALL_THRESHOLD") {
            self.storage.l0_write_stall_threshold =
                parse_env_value("OMNIKV_L0_WRITE_STALL_THRESHOLD", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_WRITE_STALL_WAIT_ATTEMPTS") {
            self.storage.write_stall_wait_attempts =
                parse_env_value("OMNIKV_WRITE_STALL_WAIT_ATTEMPTS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_WRITE_STALL_WAIT_MS") {
            self.storage.write_stall_wait_ms = parse_env_value("OMNIKV_WRITE_STALL_WAIT_MS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_COMPACTION_CHECK_INTERVAL_MS") {
            self.storage.compaction_check_interval_ms =
                parse_env_value("OMNIKV_COMPACTION_CHECK_INTERVAL_MS", &v)?;
        }

        if let Ok(v) = std::env::var("OMNIKV_RAFT_ADDR") {
            self.raft.raft_addr = if v.is_empty() { None } else { Some(v) };
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_ADVERTISE_ADDR") {
            self.raft.advertise_addr = if v.is_empty() { None } else { Some(v) };
        }
        if let Ok(v) = std::env::var("OMNIKV_NODE_ID").or_else(|_| std::env::var("OMNI_NODE_ID")) {
            self.raft.node_id = Some(
                v.parse()
                    .map_err(|_| ConfigError("Invalid OMNIKV_NODE_ID".into()))?,
            );
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_PEERS").or_else(|_| std::env::var("OMNI_PEERS")) {
            self.raft.peers = if v.trim().is_empty() {
                Vec::new()
            } else {
                v.split(',').map(|s| s.trim().to_owned()).collect()
            };
        }
        if let Some(v) = std::env::var_os("OMNIKV_RAFT_BOOTSTRAP_VOTERS") {
            let voters = v.to_str().ok_or_else(|| {
                ConfigError("OMNIKV_RAFT_BOOTSTRAP_VOTERS must be valid UTF-8".into())
            })?;
            self.raft.bootstrap_voters =
                Some(voters.split(',').map(|s| s.trim().to_owned()).collect());
        }
        if let Some(v) = std::env::var_os("OMNIKV_RAFT_JOIN_AS_LEARNER") {
            self.raft.join_as_learner = parse_env_value(
                "OMNIKV_RAFT_JOIN_AS_LEARNER",
                v.to_str().ok_or_else(|| {
                    ConfigError("OMNIKV_RAFT_JOIN_AS_LEARNER must be valid UTF-8".into())
                })?,
            )?;
        }
        if let Some(v) = std::env::var_os("OMNIKV_RAFT_READ_LAG_ENTRIES") {
            self.raft.read_lag_entries = Some(parse_env_value(
                "OMNIKV_RAFT_READ_LAG_ENTRIES",
                v.to_str().ok_or_else(|| {
                    ConfigError("OMNIKV_RAFT_READ_LAG_ENTRIES must be valid UTF-8".into())
                })?,
            )?);
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_AUTH_TOKEN") {
            self.raft.auth_token = v;
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_TLS") {
            self.raft.tls = parse_env_value("OMNIKV_RAFT_TLS", &v)?;
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_TLS_CA_PATH") {
            self.raft.tls_ca_path = if v.is_empty() { None } else { Some(v) };
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_SNAPSHOT_CHUNK_SIZE_KIB") {
            self.raft.snapshot_chunk_size_kib =
                Some(parse_env_value("OMNIKV_RAFT_SNAPSHOT_CHUNK_SIZE_KIB", &v)?);
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS") {
            self.raft.install_snapshot_timeout_ms = Some(parse_env_value(
                "OMNIKV_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS",
                &v,
            )?);
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_HEARTBEAT_MS") {
            self.raft.heartbeat_interval_ms = Some(
                v.parse()
                    .map_err(|_| ConfigError("Invalid OMNIKV_RAFT_HEARTBEAT_MS".into()))?,
            );
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_ELECTION_MIN_MS") {
            self.raft.election_timeout_min_ms = Some(
                v.parse()
                    .map_err(|_| ConfigError("Invalid OMNIKV_RAFT_ELECTION_MIN_MS".into()))?,
            );
        }
        if let Ok(v) = std::env::var("OMNIKV_RAFT_ELECTION_MAX_MS") {
            self.raft.election_timeout_max_ms = Some(
                v.parse()
                    .map_err(|_| ConfigError("Invalid OMNIKV_RAFT_ELECTION_MAX_MS".into()))?,
            );
        }
        Ok(())
    }

    pub fn validate_runtime(&self) -> Result<(), ConfigError> {
        self.validate_cluster(self.mode == ServerMode::Production)?;
        self.validate_common()?;
        if self.mode == ServerMode::Production {
            self.validate_production()?;
        }
        if self.tls_insecure_skip {
            eprintln!(
                "WARNING: OMNIKV_TLS_INSECURE_SKIP is enabled — \
                 peer certificate verification is disabled. \
                 Do NOT use this in production."
            );
        }
        Ok(())
    }

    pub fn validate_production(&self) -> Result<(), ConfigError> {
        self.validate_cluster(true)?;
        self.validate_common()?;
        if self.jwt_secret == DEV_JWT_SECRET {
            return Err(ConfigError(
                "production mode requires a non-default JWT secret".into(),
            ));
        }
        if self.jwt_secret.len() < 32 {
            return Err(ConfigError(
                "JWT secret must be at least 32 characters in production".into(),
            ));
        }
        if self.bootstrap_admin_key == DEV_BOOTSTRAP_ADMIN_KEY {
            return Err(ConfigError(
                "production mode requires a non-default bootstrap admin key".into(),
            ));
        }
        if self.bootstrap_admin_key.len() < 32 {
            return Err(ConfigError(
                "bootstrap admin key must be at least 32 characters in production".into(),
            ));
        }
        if self.bootstrap_admin_key == self.jwt_secret {
            return Err(ConfigError(
                "bootstrap admin key must be different from the JWT secret".into(),
            ));
        }
        if !self.tls_insecure_skip {
            match (&self.tls_cert_path, &self.tls_key_path) {
                (Some(cert), Some(key)) => {
                    if !Path::new(cert).exists() {
                        return Err(ConfigError(format!("TLS cert not found: {cert}")));
                    }
                    if !Path::new(key).exists() {
                        return Err(ConfigError(format!("TLS key not found: {key}")));
                    }
                }
                _ => {
                    return Err(ConfigError(
                        "production mode requires TLS cert+key or OMNIKV_TLS_INSECURE_SKIP=true"
                            .into(),
                    ));
                }
            }
        } else {
            eprintln!("WARNING: TLS verification is disabled (OMNIKV_TLS_INSECURE_SKIP=true)");
        }
        Ok(())
    }

    fn validate_cluster(&self, production_mode: bool) -> Result<(), ConfigError> {
        self.raft.snapshot_chunk_bytes()?;
        if self.raft.join_as_learner && self.raft.node_id.is_none() {
            return Err(ConfigError(
                "raft.join_as_learner requires a Raft node ID and address".into(),
            ));
        }
        if self.raft.bootstrap_voters.is_some() && self.raft.node_id.is_none() {
            return Err(ConfigError(
                "raft.bootstrap_voters requires a Raft node ID and address".into(),
            ));
        }
        if self.raft.node_id.is_some() != self.raft.raft_addr.is_some() {
            return Err(ConfigError(
                "raft.node_id and raft.raft_addr must be set together (OMNIKV_NODE_ID / OMNIKV_RAFT_ADDR)".into(),
            ));
        }
        if self.raft.node_id.is_some() {
            if self.raft.auth_token.trim().is_empty() {
                return Err(ConfigError(
                    "cluster mode requires OMNIKV_RAFT_AUTH_TOKEN to authenticate peer RPCs".into(),
                ));
            }
            if self.raft.auth_token.trim_matches([' ', '\t', '\r', '\n']) != self.raft.auth_token
                || !self
                    .raft
                    .auth_token
                    .bytes()
                    .all(|b| matches!(b, b'\t' | b' '..=b'~'))
            {
                return Err(ConfigError(
                    "raft.auth_token (OMNIKV_RAFT_AUTH_TOKEN) must be a valid HTTP header value without leading/trailing whitespace or control characters"
                        .into(),
                ));
            }
            if production_mode {
                if self.tls_insecure_skip {
                    return Err(ConfigError(
                        "production cluster mode forbids OMNIKV_TLS_INSECURE_SKIP; Raft peer certificates must be verified".into(),
                    ));
                }
                if self.raft.auth_token == DEV_RAFT_AUTH_TOKEN {
                    return Err(ConfigError(
                        "production cluster mode requires a non-default Raft peer auth token"
                            .into(),
                    ));
                }
                if self.raft.auth_token.len() < 32 {
                    return Err(ConfigError(
                        "Raft peer auth token must be at least 32 characters in production".into(),
                    ));
                }
                if !self.raft.tls {
                    return Err(ConfigError(
                        "production cluster mode requires OMNIKV_RAFT_TLS=true for encrypted peer RPCs"
                            .into(),
                    ));
                }
                if self.raft.tls_ca_path.is_none() {
                    return Err(ConfigError(
                        "production cluster mode requires OMNIKV_RAFT_TLS_CA_PATH to verify peer certificates"
                            .into(),
                    ));
                }
                if self.tls_cert_path.is_none() || self.tls_key_path.is_none() {
                    return Err(ConfigError(
                        "production cluster mode requires operator TLS certificate and key paths for mutual Raft TLS"
                            .into(),
                    ));
                }
            } else if self.raft.tls && self.raft.tls_ca_path.is_none() && !self.tls_insecure_skip {
                return Err(ConfigError(
                    "Raft TLS requires OMNIKV_RAFT_TLS_CA_PATH, or the explicit development-only TLS_INSECURE_SKIP opt-in"
                        .into(),
                ));
            } else if self.raft.tls
                && self.raft.tls_ca_path.is_some()
                && (self.tls_cert_path.is_none() || self.tls_key_path.is_none())
            {
                return Err(ConfigError(
                    "Raft mTLS requires tls_cert_path and tls_key_path when a peer CA bundle is configured"
                        .into(),
                ));
            }
        }
        if self.raft.election_timeout_min_ms.unwrap_or(0)
            > self.raft.election_timeout_max_ms.unwrap_or(u64::MAX)
        {
            return Err(ConfigError(
                "raft.election_timeout_min_ms must be <= election_timeout_max_ms".into(),
            ));
        }
        let advertised = self
            .raft
            .advertise_addr
            .as_deref()
            .or(self.raft.raft_addr.as_deref());
        if let Some(addr) = advertised
            && is_wildcard_addr(addr)
        {
            return Err(ConfigError(
                "raft advertise address must be routable by peers (got a wildcard; set \
                 OMNIKV_RAFT_ADVERTISE_ADDR to this node's reachable host:port)"
                    .into(),
            ));
        }
        if let Some(advertise) = &self.raft.advertise_addr {
            validate_raft_endpoint(advertise, "raft.advertise_addr")?;
        }
        if let Some(me) = advertised {
            let mut seen = std::collections::HashSet::new();
            for peer in &self.raft.peers {
                if peer == me {
                    return Err(ConfigError(
                        "raft peers must not include this node's own advertised address".into(),
                    ));
                }
                validate_raft_endpoint(peer, "raft peer")?;
                if !seen.insert(peer) {
                    return Err(ConfigError(format!(
                        "raft peers must be unique (duplicate: {peer})"
                    )));
                }
            }
        }
        Ok(())
    }

    fn validate_common(&self) -> Result<(), ConfigError> {
        validate_addr("http_addr", &self.http_addr)?;
        validate_addr("quic_addr", &self.quic_addr)?;
        validate_addr("pgwire_addr", &self.pgwire_addr)?;
        validate_addr("tcp_addr", &self.tcp_addr)?;
        // The TCP command interface grants full read/write access once
        // authenticated. Loopback is the safe default; anything reachable
        // from other hosts has to be turned on deliberately.
        if !self.tcp_bind_public
            && let Ok(sock) = self.tcp_addr.parse::<std::net::SocketAddr>()
            && !sock.ip().is_loopback()
        {
            return Err(ConfigError(
                "tcp_addr is bound to a non-loopback address; set \
                 OMNIKV_TCP_BIND_PUBLIC=true to confirm you want the command \
                 interface reachable from other hosts"
                    .into(),
            ));
        }
        // If the HTTP or QUIC listener is reachable off-loopback, the built-in
        // dev secrets would let any network caller forge a JWT or mint an admin
        // token via `/auth/token`. Production mode already rejects them; this
        // closes the same exposure for a Development-mode node bound publicly.
        for (name, addr) in [
            ("http_addr", &self.http_addr),
            ("quic_addr", &self.quic_addr),
        ] {
            if let Ok(sock) = addr.parse::<std::net::SocketAddr>()
                && !sock.ip().is_loopback()
            {
                if self.jwt_secret == DEV_JWT_SECRET {
                    return Err(ConfigError(format!(
                        "{name} is bound to a non-loopback address but jwt_secret is the \
                         built-in dev value, which is public — anyone can forge a token. \
                         Set OMNIKV_JWT_SECRET to a strong 32+ character secret"
                    )));
                }
                if self.bootstrap_admin_key == DEV_BOOTSTRAP_ADMIN_KEY {
                    return Err(ConfigError(format!(
                        "{name} is bound to a non-loopback address but bootstrap_admin_key \
                         is the built-in dev value, which is public — anyone can mint an \
                         admin token. Set OMNIKV_BOOTSTRAP_ADMIN_KEY to a strong 32+ \
                         character key"
                    )));
                }
            }
        }
        // The opt-in says the operator accepts the exposure; the built-in
        // dev secret makes that exposure equivalent to no auth at all —
        // it is published in source, so anyone can mint a valid token.
        // Production mode already rejects the dev secret; this catches a
        // development-mode node that was deliberately bound publicly.
        if self.tcp_bind_public && self.jwt_secret == DEV_JWT_SECRET {
            return Err(ConfigError(
                "tcp_bind_public is set but jwt_secret is the built-in dev \
                 value, which is public — anyone can forge a token. Set \
                 OMNIKV_JWT_SECRET to a strong 32+ character secret"
                    .into(),
            ));
        }
        // A public bind with TLS off puts the JWT on the wire in cleartext.
        // Loopback is the only place that is safe to disable.
        if self.tcp_bind_public && !self.tcp_tls {
            return Err(ConfigError(
                "tcp_bind_public is set but tcp_tls is disabled — the JWT \
                 would cross the network in cleartext. Set OMNIKV_TCP_TLS=true \
                 or bind to a loopback address"
                    .into(),
            ));
        }
        // Same reasoning for PgWire: the password is compared in cleartext,
        // so off the loopback it must be inside TLS.
        if !self.pgwire_tls
            && let Ok(sock) = self.pgwire_addr.parse::<std::net::SocketAddr>()
            && !sock.ip().is_loopback()
        {
            return Err(ConfigError(
                "pgwire_addr is bound to a non-loopback address but pgwire_tls \
                 is disabled — the PgWire password would cross the network in \
                 cleartext. Set OMNIKV_PGWIRE_TLS=true or bind to a loopback \
                 address"
                    .into(),
            ));
        }

        if self.log_level.trim().is_empty() {
            return Err(ConfigError("log_level must not be empty".into()));
        }
        if self.storage.manifest_path.trim().is_empty() {
            return Err(ConfigError(
                "storage.manifest_path must not be empty".into(),
            ));
        }
        if self.storage.wal_path.trim().is_empty() {
            return Err(ConfigError("storage.wal_path must not be empty".into()));
        }
        if self.storage.backup_dir.trim().is_empty() {
            return Err(ConfigError("storage.backup_dir must not be empty".into()));
        }
        if self.storage.max_open_files == 0 {
            return Err(ConfigError(
                "storage.max_open_files must be greater than 0".into(),
            ));
        }
        if self.storage.write_buffer_mb == 0 {
            return Err(ConfigError(
                "storage.write_buffer_mb must be greater than 0".into(),
            ));
        }
        if self.storage.compaction_workers == 0 {
            return Err(ConfigError(
                "storage.compaction_workers must be greater than 0".into(),
            ));
        }
        if self.storage.memtable_flush_threshold == 0 {
            return Err(ConfigError(
                "storage.memtable_flush_threshold must be greater than 0".into(),
            ));
        }
        if self.storage.compaction_check_interval_ms == 0 {
            return Err(ConfigError(
                "storage.compaction_check_interval_ms must be greater than 0".into(),
            ));
        }
        self.storage
            .compaction_policy()
            .validate()
            .map_err(|err| ConfigError(err.to_string()))?;
        if self.max_in_flight_scans == 0 {
            return Err(ConfigError(
                "max_in_flight_scans must be greater than 0".into(),
            ));
        }
        if self.scan_memory_mib < SCAN_RESERVATION_MIB {
            return Err(ConfigError(format!(
                "scan_memory_mib must be at least {SCAN_RESERVATION_MIB}"
            )));
        }
        if self.rate_limit_per_sec <= 0.0 {
            return Err(ConfigError(
                "OMNIKV_RATE_LIMIT_PER_SEC must be greater than 0".into(),
            ));
        }
        if self.rate_limit_burst == 0 {
            return Err(ConfigError(
                "OMNIKV_RATE_LIMIT_BURST must be greater than 0".into(),
            ));
        }
        if self.rate_limit_max_users == 0 {
            return Err(ConfigError(
                "OMNIKV_RATE_LIMIT_MAX_USERS must be greater than 0".into(),
            ));
        }
        Ok(())
    }

    fn load_from_runtime_sources<I, S>(args: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let config_path = resolve_config_path(args)?;
        let mut cfg = Self::from_optional_config_file(config_path.as_deref())?;
        cfg.apply_env()?;
        Ok(cfg)
    }

    fn from_optional_config_file(path: Option<&Path>) -> Result<Self, ConfigError> {
        if let Some(path) = path {
            return Self::from_config_file(path);
        }
        let default_path = Path::new(DEFAULT_CONFIG_PATH);
        if default_path.exists() {
            Self::from_config_file(default_path)
        } else {
            Ok(Self::default())
        }
    }

    fn from_config_file(path: &Path) -> Result<Self, ConfigError> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            ConfigError(format!(
                "failed to read config file {}: {e}",
                path.display()
            ))
        })?;
        toml::from_str(&raw).map_err(|e| {
            ConfigError(format!(
                "failed to parse config file {}: {e}",
                path.display()
            ))
        })
    }
}

fn resolve_config_path<I, S>(args: I) -> Result<Option<PathBuf>, ConfigError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut args = args.into_iter().map(Into::into);
    let mut cli_path = None;

    while let Some(arg) = args.next() {
        if arg == "--config" {
            let path = args
                .next()
                .ok_or_else(|| ConfigError("--config requires a file path".into()))?;
            cli_path = Some(PathBuf::from(path));
        } else if let Some(path) = arg.strip_prefix("--config=") {
            if path.is_empty() {
                return Err(ConfigError("--config requires a file path".into()));
            }
            cli_path = Some(PathBuf::from(path));
        } else {
            return Err(ConfigError(format!("unknown server argument: {arg}")));
        }
    }

    if let Some(path) = cli_path {
        return Ok(Some(path));
    }
    if let Ok(path) = std::env::var(OMNIKV_CONFIG_ENV) {
        return Ok(Some(PathBuf::from(path)));
    }
    if let Ok(path) = std::env::var(LEGACY_OMNI_CONFIG_ENV) {
        return Ok(Some(PathBuf::from(path)));
    }
    Ok(None)
}

fn parse_env_value<T>(name: &str, value: &str) -> Result<T, ConfigError>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    value
        .parse()
        .map_err(|e| ConfigError(format!("invalid value for {name}={value:?}: {e}")))
}

fn validate_addr(name: &str, value: &str) -> Result<(), ConfigError> {
    value
        .parse::<std::net::SocketAddr>()
        .map(|_| ())
        .map_err(|e| ConfigError(format!("{name} must be a valid socket address: {e}")))
}

/// Whether an address string is a wildcard ANY-address ("0.0.0.0:port",
/// "[::]:port") — valid to BIND, never valid to ADVERTISE (peers dialing
/// it reach themselves). Unparseable strings (bare hostnames) are not
/// wildcards; the advertise-shape check handles those separately.
fn is_wildcard_addr(addr: &str) -> bool {
    addr.parse::<std::net::SocketAddr>()
        .is_ok_and(|sock| sock.ip().is_unspecified())
}

/// Validates a raft endpoint exactly as it will be dialed: a non-wildcard
/// `host:port` with a non-empty host and an explicit nonzero port. Hostnames
/// (the container pattern: `omni-node-1:9090`) are valid — peers resolve them
/// through the compose network. Applies to both this node's advertised address
/// and to every peer, since both are copied into cluster membership verbatim.
fn validate_raft_endpoint(addr: &str, field: &str) -> Result<(), ConfigError> {
    if is_wildcard_addr(addr) {
        return Err(ConfigError(format!(
            "{field} must be routable by peers (got a wildcard: {addr})"
        )));
    }
    match addr.rsplit_once(':') {
        Some((host, port)) => {
            // Port 0 means "ephemeral" to a BIND, but in an ADVERTISED or
            // PEER address it tells the dialer to hit a random port — never
            // reachable. Require an explicit port.
            if host.is_empty() || port.parse::<u16>().map_or(true, |p| p == 0) {
                return Err(ConfigError(format!(
                    "{field} must be a valid host:port with a nonzero port (got {addr})"
                )));
            }
        }
        None => {
            return Err(ConfigError(format!(
                "{field} must be a valid host:port (got {addr})"
            )));
        }
    }
    Ok(())
}

fn path_to_string(path: PathBuf) -> Result<String, ConfigError> {
    path.into_os_string().into_string().map_err(|path| {
        ConfigError(format!(
            "path is not valid UTF-8: {}",
            PathBuf::from(path).display()
        ))
    })
}

/// Query-engine configuration used by the SQL layer and integration tests.
/// For full server deployment configuration use [`ServerConfig`].
#[derive(Debug, Clone)]
pub struct OmniConfig {
    /// HTTP REST API port.
    pub port: u16,
    /// PostgreSQL wire-protocol port.
    pub pg_port: u16,
    /// Maximum seconds a query may run before being cancelled.
    pub query_timeout_secs: u64,
    /// Maximum number of concurrent client connections.
    pub max_connections: usize,
    /// Maximum bytes allowed in a single write batch.
    pub max_write_batch_bytes: usize,
}

impl Default for OmniConfig {
    fn default() -> Self {
        Self {
            port: 8080,
            pg_port: 5433,
            query_timeout_secs: 30,
            max_connections: 256,
            max_write_batch_bytes: 64 * 1024 * 1024, // 64 MiB
        }
    }
}
