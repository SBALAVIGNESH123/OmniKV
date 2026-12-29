//! Cluster boot: constructs the openraft node when raft config is present.
//!
//! RAFT_ADDR + NODE_ID → boots openraft, serves consensus RPCs, routes
//! writes through consensus. Absent → standalone single-node engine.
//!
//! Bind vs advertised address: `OMNIKV_RAFT_ADDR` is
//! what the listener BINDS to (0.0.0.0 is fine there);
//! `OMNIKV_RAFT_ADVERTISE_ADDR` is what peers DIAL to reach this node
//! (0.0.0.0 is not — it resolves to the dialer itself). The advertised
//! address is what goes into cluster membership; without it, a wildcard
//! bind address would poison every peer's routing table for this node.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use omni_engine::raft_gateway::ClusterGateway;
use omni_engine::raft_impl::OmniRaft;
use omni_engine::raft_network::OmniNetwork;
use omni_engine::raft_storage::OmniRaftStorage;
use omni_engine::{
    OmniKV,
    config::{ServerConfig, ServerMode},
};
use openraft::BasicNode;
use rustls::pki_types::pem::PemObject;

use crate::raft_routes::{RaftState, build_raft_router};
use crate::tls::ServerTls;

/// A booted cluster node: the openraft handle, the write gateway (whose
/// consensus runtime hosts every openraft task and the RPC listener
/// bound here), and the bound consensus listener.
pub struct ClusterNode {
    raft: Arc<OmniRaft>,
    pub gateway: Arc<ClusterGateway>,
    pub raft_listener: tokio::net::TcpListener,
    pub raft_addr: SocketAddr,
    pub auth_token: String,
}

/// Builds the openraft config with engine defaults and config/env overrides.
fn raft_config_from(
    cfg: &ServerConfig,
) -> Result<Arc<openraft::Config>, Box<dyn std::error::Error>> {
    let mut c = Arc::unwrap_or_clone(omni_engine::raft_init::build_raft_config());
    #[cfg(all(test, feature = "raft-guarded-writes"))]
    {
        // A disconnected learner must exceed the lag threshold even on a tiny test log.
        c.replication_lag_threshold = 1;
    }
    if let Some(h) = cfg.raft.heartbeat_interval_ms {
        c.heartbeat_interval = h;
    }
    if let Some(ms) = cfg.raft.install_snapshot_timeout_ms {
        c.install_snapshot_timeout = u64::from(ms.get());
    }
    if let Some(bytes) = cfg.raft.snapshot_chunk_bytes()? {
        c.snapshot_max_chunk_size = bytes;
    }
    if let Some(min) = cfg.raft.election_timeout_min_ms {
        c.election_timeout_min = min;
    }
    if let Some(max) = cfg.raft.election_timeout_max_ms {
        c.election_timeout_max = max;
    }
    if c.election_timeout_min > c.election_timeout_max {
        return Err(format!(
            "raft election timeout min ({}) > max ({})",
            c.election_timeout_min, c.election_timeout_max
        )
        .into());
    }
    Ok(Arc::new(
        c.validate().map_err(|e| format!("raft config: {e}"))?,
    ))
}

/// Boots the cluster node described by `cfg.raft`, or returns `None` in
/// single-node mode.
///
/// Only a pristine node 1 can initialize membership.
///
/// The node and listener are built ON the consensus runtime and the
/// runtime is then adopted by the gateway, so openraft's tasks can never
/// be starved by client load on the server runtime.
fn boot_rt(
    cfg: &ServerConfig,
    db: &Arc<OmniKV>,
    rt: tokio::runtime::Runtime,
) -> Result<Option<ClusterNode>, Box<dyn std::error::Error>> {
    let Some(node_id) = cfg.raft.node_id else {
        return Ok(None);
    };
    let Some(raft_addr_str) = cfg.raft.raft_addr.clone() else {
        return Ok(None);
    };
    let raft_addr: SocketAddr = raft_addr_str.parse()?;
    // What peers dial to reach this node. Falls back to the bind
    // address for the common single-host case (127.0.0.1:port); the
    // config validator already refuses a wildcard ADVERTISED address,
    // so this can never poison membership with 0.0.0.0.
    let advertise_addr = cfg
        .raft
        .advertise_addr
        .clone()
        .unwrap_or_else(|| raft_addr_str.clone());

    let config = raft_config_from(cfg)?;
    let raft_listener = rt
        .block_on(tokio::net::TcpListener::bind(raft_addr))
        .map_err(|err| format!("Raft bind {raft_addr}: {err}"))?;
    tracing::info!(%raft_addr, "Raft consensus listener bound");

    let storage = OmniRaftStorage::new(db.clone());
    let network = raft_network_from(cfg)?;
    #[cfg(feature = "raft-guarded-writes")]
    let peer_network = network.clone();

    let raft = rt.block_on(omni_engine::raft_init::start_node(
        node_id, config, network, storage,
    ))?;
    let raft = Arc::new(raft);

    let has_membership = rt.block_on(
        raft.with_raft_state(|state| state.membership_state.effective().log_id().is_some()),
    )?;
    if !has_membership {
        if node_id == 1 && rt.block_on(raft.is_initialized())? {
            return Err(
                "Raft node 1 cannot bootstrap with a persisted vote or log but no membership. \
                        Preserve the data directory and verify the original storage. \
                        See docs/cluster.md#node-1-without-membership"
                    .into(),
            );
        }
        cfg.raft.validate_bootstrap(node_id, &advertise_addr)?;
        if cfg.mode == ServerMode::Production
            && cfg.raft.bootstrap_voters.is_none()
            && !cfg.raft.join_as_learner
        {
            return Err("fresh production Raft voters require OMNIKV_RAFT_BOOTSTRAP_VOTERS including this node. For a new learner set OMNIKV_RAFT_JOIN_AS_LEARNER=true and omit both lists".into());
        }
    }
    if has_membership {
        tracing::info!(node_id, "Rejoining Raft using persisted state");
    } else if node_id == 1 {
        let peers = cfg
            .raft
            .bootstrap_voters
            .as_deref()
            .map_or(cfg.raft.peers.as_slice(), |voters| &voters[1..]);
        let members: BTreeMap<_, _> = std::iter::once(advertise_addr)
            .chain(peers.iter().cloned())
            .enumerate()
            .map(|(i, addr)| (i as u64 + 1, BasicNode { addr }))
            .collect();
        rt.block_on(raft.initialize(members))?;
        tracing::info!(members = peers.len() + 1, "Raft cluster initialized");
    } else if cfg.raft.join_as_learner {
        tracing::info!(node_id, %advertise_addr, "Awaiting admission as a Raft learner");
    } else if cfg.raft.bootstrap_voters.is_none() {
        tracing::warn!(node_id, %advertise_addr,
                "Blank Raft node awaiting replication. Set OMNIKV_RAFT_BOOTSTRAP_VOTERS on initial voters to verify their IDs and addresses");
    } else {
        tracing::info!(node_id, "Bootstrap voter awaiting replication");
    }

    // ── Write gateway + engine hooks ──
    let gateway = ClusterGateway::with_runtime(rt, (*raft).clone());
    #[cfg(feature = "raft-guarded-writes")]
    let gateway = gateway.with_peer_network(peer_network);
    let gateway = Arc::new(gateway);
    db.set_cluster_gateway(gateway.clone());

    Ok(Some(ClusterNode {
        raft,
        gateway,
        raft_listener,
        raft_addr,
        auth_token: cfg.raft.auth_token.clone(),
    }))
}

fn validate_raft_auth_token(token: &str) -> Result<(), Box<dyn std::error::Error>> {
    let trimmed = token.trim_matches([' ', '\t', '\r', '\n']);
    let valid_bytes = token.bytes().all(|b| matches!(b, b'\t' | b' '..=b'~'));
    let valid_header = axum::http::HeaderValue::from_str(token)
        .ok()
        .and_then(|v| v.to_str().ok().map(|s| s == token))
        .unwrap_or(false);
    if trimmed.is_empty() || trimmed != token || !valid_bytes || !valid_header {
        return Err(
            "invalid raft.auth_token (OMNIKV_RAFT_AUTH_TOKEN): must be a non-empty HTTP header value without leading/trailing whitespace or control characters"
                .into(),
        );
    }
    Ok(())
}

fn raft_network_from(cfg: &ServerConfig) -> Result<OmniNetwork, Box<dyn std::error::Error>> {
    validate_raft_auth_token(&cfg.raft.auth_token)?;
    if !cfg.raft.tls {
        return Ok(OmniNetwork::new(cfg.raft.auth_token.clone()));
    }

    let ca_pem = cfg
        .raft
        .tls_ca_path
        .as_deref()
        .map(std::fs::read)
        .transpose()?;
    let identity_pem = match (&cfg.tls_cert_path, &cfg.tls_key_path) {
        (Some(cert_path), Some(key_path)) => {
            let mut identity = std::fs::read(cert_path)?;
            if !identity.ends_with(b"\n") {
                identity.push(b'\n');
            }
            identity.extend_from_slice(&std::fs::read(key_path)?);
            Some(identity)
        }
        (None, None) => None,
        _ => return Err("TLS certificate and key must be configured together".into()),
    };
    Ok(OmniNetwork::new_tls(
        cfg.raft.auth_token.clone(),
        ca_pem.as_deref(),
        identity_pem.as_deref(),
        cfg.tls_insecure_skip,
    )?)
}

/// Builds the consensus runtime, then constructs the node ON it (see
/// `boot_rt`). Called from an async context, where a nested
/// `Runtime::block_on` would panic, so the boot hops through a plain OS
/// thread and the caller parks on a channel until it finishes.
pub fn boot_cluster_node(
    cfg: &ServerConfig,
    db: &Arc<OmniKV>,
) -> Result<Option<ClusterNode>, Box<dyn std::error::Error>> {
    let rt = ClusterGateway::consensus_runtime();
    if tokio::runtime::Handle::try_current().is_err() {
        // Plain thread (some tests): block_on is safe directly.
        return boot_rt(cfg, db, rt);
    }
    // Async context (main): hop off the runtime worker. The error
    // crosses the channel as a String — a boxed `dyn Error` is not
    // `Send`, and a boot failure is fatal anyway (only its message
    // matters).
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let _ = tx.send(boot_rt(cfg, db, rt).map_err(|e| e.to_string()));
        });
        rx.recv()
            .expect("cluster boot thread finished")
            .map_err(|msg: String| -> Box<dyn std::error::Error> { msg.into() })
    })
}

/// Serves consensus RPC routes on the dedicated listener. Does not return.
pub async fn serve_raft_rpc(
    node: ClusterNode,
    tls: Option<axum_server::tls_rustls::RustlsConfig>,
) -> std::io::Result<()> {
    let app = build_raft_router(RaftState {
        raft: node.raft.clone(),
        auth_token: node.auth_token.clone(),
    });
    if let Some(config) = tls {
        let listener = node.raft_listener.into_std()?;
        tracing::info!("Raft HTTPS consensus listener on {}", node.raft_addr);
        axum_server::from_tcp_rustls(listener, config)
            .map_err(|error| std::io::Error::other(format!("Raft TLS listener: {error}")))?
            .serve(app.into_make_service())
            .await
            .map_err(|error| std::io::Error::other(format!("Raft HTTPS server: {error}")))
    } else {
        tracing::warn!("Raft plaintext consensus listener on {}", node.raft_addr);
        axum::serve(node.raft_listener, app).await
    }
}

pub fn raft_server_tls_config(
    tls: ServerTls,
    ca_pem: Option<&[u8]>,
) -> std::io::Result<axum_server::tls_rustls::RustlsConfig> {
    let server_config = if let Some(ca_pem) = ca_pem {
        let mut roots = rustls::RootCertStore::empty();
        let mut found = false;
        for cert in rustls::pki_types::CertificateDer::pem_slice_iter(ca_pem) {
            let cert = cert.map_err(|error| {
                std::io::Error::other(format!("Raft client CA certificate: {error}"))
            })?;
            roots.add(cert).map_err(|error| {
                std::io::Error::other(format!("Raft client CA certificate: {error}"))
            })?;
            found = true;
        }
        if !found {
            return Err(std::io::Error::other(
                "Raft TLS CA bundle contains no certificates",
            ));
        }
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|error| std::io::Error::other(format!("Raft mTLS verifier: {error}")))?;
        rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
            .with_client_cert_verifier(verifier)
            .with_single_cert(tls.certs, tls.key)
            .map_err(|error| std::io::Error::other(format!("Raft TLS certificate: {error}")))?
    } else {
        rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
            .with_no_client_auth()
            .with_single_cert(tls.certs, tls.key)
            .map_err(|error| std::io::Error::other(format!("Raft TLS certificate: {error}")))?
    };
    Ok(axum_server::tls_rustls::RustlsConfig::from_config(
        Arc::new(server_config),
    ))
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "raft-guarded-writes"))]
mod guarded_cluster;
