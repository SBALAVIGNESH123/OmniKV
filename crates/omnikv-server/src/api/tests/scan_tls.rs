use super::test_router_with_db;
use crate::{auth, quic_server};
use omni_engine::{OmniKV, WriteBatch, hardening::RateLimiter};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

const LIMIT: usize = 16 * 1024 * 1024;
const LARGE: usize = LIMIT / 2 - 512;

fn seed(db: &OmniKV) {
    let mut batch = WriteBatch::new();
    batch.set("a", "ok".into()).unwrap();
    for key in ["b", "c"] {
        batch.set(key, "x".repeat(LARGE)).unwrap();
    }
    db.commit_batch(&batch).unwrap();
}

fn set_tail(db: &OmniKV, bytes: usize) {
    let mut batch = WriteBatch::new();
    batch.set("d", "y".repeat(bytes)).unwrap();
    db.commit_batch(&batch).unwrap();
}

#[tokio::test]
async fn tcp_scan_reuses_the_tls_session_after_an_oversized_reply() {
    crate::install_rustls_crypto_provider();
    let (_router, _dir, secret, db) = test_router_with_db();
    seed(&db);
    let framing = b"4 results:\n  a = ok\n  b = \n  c = \n  d = \n".len();
    let tail = LIMIT - 2 * LARGE - framing;
    set_tail(&db, tail);

    let (certs, key) = quic_server::generate_self_signed_cert().unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certs[0].clone()).unwrap();
    let acceptor = quic_server::build_tcp_tls_acceptor(certs, key).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = auth::generate_token("reader", "read", &secret, 120).unwrap();
    let server = tokio::spawn(crate::run_tcp_server(
        db.clone(),
        listener,
        secret,
        Arc::new(RateLimiter::new(1000.0, 100, 10_000)),
        Some(acceptor),
    ));

    tokio::time::timeout(Duration::from_secs(60), async {
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let socket = tokio::net::TcpStream::connect(addr).await.unwrap();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect("localhost".try_into().unwrap(), socket)
            .await
            .unwrap();
        let mut client = BufReader::new(tls);
        client
            .write_all(format!("AUTH {token}\nSCAN a d\n").as_bytes())
            .await
            .unwrap();
        client.flush().await.unwrap();
        let mut line = String::new();
        client.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("OK: authenticated"));
        let mut page = vec![0; LIMIT];
        client.read_exact(&mut page).await.unwrap();
        assert!(page.starts_with(b"4 results:\n  a = ok\n  b = "));
        assert!(page.ends_with(format!("  d = {}\n", "y".repeat(tail)).as_bytes()));

        set_tail(&db, tail + 1);
        client
            .write_all(b"SCAN a d\nSCAN a a\nGET a\nQUIT\n")
            .await
            .unwrap();
        client.flush().await.unwrap();
        let mut replies = String::new();
        client.read_to_string(&mut replies).await.unwrap();
        assert_eq!(
            replies,
            "ERROR: SCAN_RESPONSE_TOO_LARGE\n1 results:\n  a = ok\nOK: ok\nGoodbye.\n"
        );
    })
    .await
    .expect("TCP scan timed out");
    server.abort();
}

#[tokio::test]
async fn https_scan_rejects_one_byte_over_the_limit_and_accepts_a_smaller_retry() {
    crate::install_rustls_crypto_provider();
    let (router, _dir, secret, db) = test_router_with_db();
    seed(&db);
    let framing = serde_json::to_vec(&serde_json::json!({
        "success":true, "error":null,
        "data":[{"key":"a","value":"ok"},{"key":"b","value":""},{"key":"c","value":""},{"key":"d","value":""}]
    })).unwrap().len();
    let tail = LIMIT - 2 * LARGE - framing;
    set_tail(&db, tail);

    let (certs, key) = quic_server::generate_self_signed_cert().unwrap();
    let cert = reqwest::Certificate::from_der(certs[0].as_ref()).unwrap();
    let tls = axum_server::tls_rustls::RustlsConfig::from_der(
        vec![certs[0].to_vec()],
        key.secret_der().to_vec(),
    )
    .await
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        axum_server::from_tcp_rustls(listener, tls)
            .unwrap()
            .serve(router.into_make_service_with_connect_info::<SocketAddr>()),
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .resolve("localhost", addr)
        .tls_certs_only([cert])
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let token = auth::generate_token("reader", "read", &secret, 120).unwrap();
    let scan = |limit| {
        client
            .get(format!(
                "https://localhost:{}/scan?start=a&end=d&limit={limit}",
                addr.port()
            ))
            .bearer_auth(&token)
            .send()
    };

    let page = scan(4).await.unwrap();
    assert_eq!(page.status(), 200);
    assert_eq!(page.bytes().await.unwrap().len(), LIMIT);
    set_tail(&db, tail + 1);
    let rejected = scan(4).await.unwrap();
    assert_eq!(rejected.status(), 422);
    let error: serde_json::Value = rejected.json().await.unwrap();
    assert_eq!(error["success"], false);
    assert!(error["data"].is_null());
    let retry = scan(1).await.unwrap();
    assert_eq!(retry.status(), 200);
    let body: serde_json::Value = retry.json().await.unwrap();
    assert_eq!(body["data"], serde_json::json!([{"key":"a","value":"ok"}]));
    server.abort();
}
