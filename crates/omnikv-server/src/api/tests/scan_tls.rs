use super::test_router_with_budget;
use crate::{auth, quic_server};
use omni_engine::{OmniKV, WriteBatch, hardening::RateLimiter};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::time::{advance, pause, timeout};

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

fn tcp_tls() -> (tokio_rustls::TlsAcceptor, tokio_rustls::TlsConnector) {
    crate::install_rustls_crypto_provider();
    let (certs, key) = quic_server::generate_self_signed_cert().unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certs[0].clone()).unwrap();
    let acceptor = quic_server::build_tcp_tls_acceptor(certs, key).unwrap();
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (acceptor, tokio_rustls::TlsConnector::from(Arc::new(config)))
}

#[tokio::test]
async fn tcp_scan_reuses_the_tls_session_after_an_oversized_reply() {
    let (acceptor, connector) = tcp_tls();
    let scans = crate::ScanBudget::with_memory(2, omni_engine::config::SCAN_RESERVATION_MIB);
    let (router, _dir, secret, db) = test_router_with_budget(scans.clone());
    seed(&db);
    let framing = b"4 results:\n  a = ok\n  b = \n  c = \n  d = \n".len();
    let tail = LIMIT - 2 * LARGE - framing;
    set_tail(&db, tail);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = auth::generate_token("reader", "read", &secret, 120).unwrap();
    let server = tokio::spawn(crate::run_tcp_server(
        db.clone(),
        listener,
        secret,
        Arc::new(RateLimiter::new(1000.0, 100, 10_000)),
        Some(acceptor),
        scans,
    ));

    timeout(Duration::from_secs(60), async {
        let socket = TcpStream::connect(addr).await.unwrap();
        let tls = connector
            .connect("localhost".try_into().unwrap(), socket)
            .await
            .unwrap();
        let mut client = BufReader::new(tls);
        let held = super::budget_get(&router, &token, "/scan?limit=1").await;
        assert_eq!(held.status(), super::StatusCode::OK);
        assert_eq!(
            super::budget_get(&router, &token, "/scan?limit=10001")
                .await
                .status(),
            super::StatusCode::BAD_REQUEST
        );
        assert_eq!(
            super::budget_get(&router, &token, "/scan?limit=0")
                .await
                .status(),
            super::StatusCode::OK
        );
        client
            .write_all(format!("AUTH {token}\nSCAN a d\nGET a\n").as_bytes())
            .await
            .unwrap();
        client.flush().await.unwrap();
        let mut line = String::new();
        client.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("OK: authenticated"));
        for expected in ["ERROR: BUSY\n", "OK: ok\n"] {
            line.clear();
            client.read_line(&mut line).await.unwrap();
            assert_eq!(line, expected);
        }
        drop(held);
        client.write_all(b"SCAN a d\n").await.unwrap();
        client.flush().await.unwrap();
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
async fn stalled_tls_scan_releases_the_connection_after_the_reply_deadline() {
    let (acceptor, connector) = tcp_tls();
    let scans = crate::ScanBudget::new(1);
    let (router, _dir, secret, db) = test_router_with_budget(scans.clone());
    seed(&db);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = auth::generate_token("reader", "read", &secret, 120).unwrap();
    let server = tokio::spawn(async move {
        let (socket, peer) = listener.accept().await.unwrap();
        let tls = acceptor.accept(socket).await.unwrap();
        let limits = crate::TcpLimits::new(Arc::new(RateLimiter::new(1000.0, 100, 10_000)), scans);
        crate::handle_tcp_connection(
            tls,
            peer,
            db,
            secret,
            Arc::new(limits),
            Arc::new(crate::TcpAuthFailures::new()),
        )
        .await;
    });
    let client = timeout(Duration::from_secs(30), async {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(16 * 1024).unwrap();
        let socket = socket.connect(addr).await.unwrap();
        let tls = connector
            .connect("localhost".try_into().unwrap(), socket)
            .await
            .unwrap();
        let mut client = BufReader::new(tls);
        client
            .write_all(format!("AUTH {token}\nSCAN a c\nQUIT\n").as_bytes())
            .await
            .unwrap();
        client.flush().await.unwrap();
        let mut line = String::new();
        client.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("OK: authenticated"));
        line.clear();
        client.read_line(&mut line).await.unwrap();
        assert_eq!(line, "3 results:\n");
        client
    })
    .await
    .expect("TLS scan did not start");

    let busy = super::budget_get(&router, &token, "/scan?limit=1").await;
    assert_eq!(busy.status(), super::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(busy.headers()["retry-after"], "1");
    pause();
    advance(crate::TCP_REPLY_TIMEOUT / 2).await;
    assert!(!server.is_finished());
    advance(crate::TCP_REPLY_TIMEOUT / 2).await;
    timeout(crate::TCP_SHUTDOWN_TIMEOUT + Duration::from_secs(1), server)
        .await
        .expect("stalled session retained its socket")
        .unwrap();
    drop(client);
    assert_eq!(
        super::budget_get(&router, &token, "/scan?limit=1")
            .await
            .status(),
        super::StatusCode::OK
    );
}

#[tokio::test]
async fn https_scan_releases_capacity_on_disconnect_and_overflow() {
    crate::install_rustls_crypto_provider();
    let scans = crate::ScanBudget::new(1);
    let (router, _dir, secret, db) = test_router_with_budget(scans.clone());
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
    let router = router.layer(axum::middleware::from_fn(
        |axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
         req: axum::extract::Request,
         next: axum::middleware::Next| async move {
            let mut response = next.run(req).await;
            response
                .headers_mut()
                .insert("x-test-peer", peer.to_string().parse().unwrap());
            response
        },
    ));
    let server = tokio::spawn(
        axum_server::from_tcp_rustls(listener, tls)
            .unwrap()
            .map(|tls| tls.acceptor(crate::https::ScanAcceptor))
            .serve(router.into_make_service_with_connect_info::<SocketAddr>()),
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .resolve("localhost", addr)
        .tls_certs_only([cert.clone()])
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

    let stalled = scan(4).await.unwrap();
    assert_eq!(stalled.status(), 200);
    assert_eq!(stalled.content_length(), Some(LIMIT as u64));
    let busy = scan(1).await.unwrap();
    assert_eq!(busy.status(), 503);
    assert_eq!(busy.headers()["retry-after"], "1");
    drop(stalled);
    timeout(Duration::from_secs(10), async {
        while scans.in_flight() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("disconnected HTTPS scan retained its slot");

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
    check_https_deadline(addr, &cert, &token, &scans).await;
    assert_eq!(scan(1).await.unwrap().status(), 200);
    server.abort();
}

async fn check_https_deadline(
    addr: SocketAddr,
    cert: &reqwest::Certificate,
    token: &str,
    scans: &crate::ScanBudget,
) {
    for http2 in [false, true] {
        let client = reqwest::Client::builder()
            .no_proxy()
            .pool_idle_timeout(None)
            .resolve("localhost", addr)
            .tls_certs_only([cert.clone()]);
        let client = if http2 {
            client
                .http2_prior_knowledge()
                .http2_initial_stream_window_size(16_384)
        } else {
            client.http1_only()
        }
        .build()
        .unwrap();
        let held = timeout(
            Duration::from_secs(30),
            client
                .get(format!(
                    "https://localhost:{}/scan?start=a&end=c",
                    addr.port()
                ))
                .bearer_auth(token)
                .send(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(held.status(), 200);
        assert_eq!(held.version() == axum::http::Version::HTTP_2, http2);
        let peer = held.headers()["x-test-peer"].clone();
        if http2 {
            check_same_connection(&client, addr, token, &peer).await;
        }
        pause();
        advance(crate::TCP_REPLY_TIMEOUT / 2).await;
        assert_eq!(scans.in_flight(), 1);
        advance(crate::TCP_REPLY_TIMEOUT / 2 + Duration::from_secs(1)).await;
        tokio::time::resume();
        timeout(Duration::from_secs(5), async {
            while scans.in_flight() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("stalled HTTPS scan retained its slot");
        if http2 {
            check_same_connection(&client, addr, token, &peer).await;
        }
        assert!(
            timeout(Duration::from_secs(5), held.bytes())
                .await
                .unwrap()
                .is_err()
        );
        if http2 {
            check_same_connection(&client, addr, token, &peer).await;
            let retry = client
                .get(format!(
                    "https://localhost:{}/scan?start=b&end=b",
                    addr.port()
                ))
                .bearer_auth(token)
                .timeout(Duration::from_secs(45))
                .send()
                .await
                .unwrap();
            assert_eq!(&retry.headers()["x-test-peer"], &peer);
            let json: serde_json::Value = retry.json().await.unwrap();
            let value = json["data"][0]["value"].as_str().unwrap();
            assert_eq!(value.len(), LARGE);
            assert!(value.bytes().all(|b| b == b'x'));
        }
    }
}

async fn check_same_connection(
    client: &reqwest::Client,
    addr: SocketAddr,
    token: &str,
    peer: &axum::http::HeaderValue,
) {
    let healthy = client
        .get(format!("https://localhost:{}/kv/a", addr.port()))
        .bearer_auth(token)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .unwrap();
    assert_eq!(healthy.status(), 200);
    assert_eq!(&healthy.headers()["x-test-peer"], peer);
    let json: serde_json::Value = healthy.json().await.unwrap();
    assert_eq!(json["data"]["value"], "ok");
}
