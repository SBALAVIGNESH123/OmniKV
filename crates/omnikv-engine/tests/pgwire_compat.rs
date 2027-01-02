//! `PgWire` protocol-compatibility regression tests.
//!
//! These tests drive a real `PgWireServer` over real TCP sockets and speak
//! the actual libpq startup sequence — including the `SSLRequest` negotiation
//! packet that libpq-based clients (psql, JDBC, psycopg2, pg8000,
//! node-postgres) send by default before the `StartupMessage`.
//!
//! Regression context (issue #108): the server previously misparsed the
//! 8-byte `SSLRequest` as a `StartupMessage`, desynchronizing the protocol so
//! every default-configured client failed at connection time. Simulation
//! tests cannot catch framing bugs like this; only real sockets can.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use omni_engine::OmniKV;
use omni_engine::hardening::RateLimiter;
use omni_engine::pgwire::PgWireServer;
use tempfile::TempDir;

/// libpq protocol negotiation codes (first Int32 after the length prefix).
const PROTOCOL_VERSION_3_0: u32 = 196_608;
const SSL_REQUEST_CODE: u32 = 80_877_103;
const GSS_ENC_REQUEST_CODE: u32 = 80_877_104;

const TEST_PASSWORD: &str = "pgwire-compat-test-password";

/// Spawns a real `PgWireServer` on an OS-assigned loopback port and returns
/// the bound address. The engine directory is leaked for the process lifetime
/// (a few KB per test): the server thread is detached and may outlive the
/// test function, so dropping the `TempDir` while the engine's files are still
/// mmapped would fail on Windows and race on Unix.
fn spawn_pgwire_server() -> std::io::Result<String> {
    let dir = TempDir::new().expect("temp dir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open engine");

    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();

    let server = PgWireServer::with_password(db, &addr, TEST_PASSWORD);
    std::thread::spawn(move || {
        // Binding errors are impossible here (the listener is pre-bound), and
        // accept-loop errors are logged by serve() per connection.
        let _ = server.serve(listener);
    });
    Ok(addr)
}

/// Spawns a `PgWireServer` with a caller-supplied rate limiter, for
/// tests that need a deterministic throttle budget.
fn spawn_pgwire_server_with_limiter(rate_limiter: Arc<RateLimiter>) -> std::io::Result<String> {
    let dir = TempDir::new().expect("temp dir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open engine");
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();
    let server =
        PgWireServer::with_password_and_rate_limiter(db, &addr, TEST_PASSWORD, rate_limiter);
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    Ok(addr)
}

/// Decodes a `ParameterDescription` ('t') body: int16 count, then one
/// int32 OID per parameter.
fn decode_parameter_description(body: &[u8]) -> Vec<u32> {
    assert!(body.len() >= 2, "parameter description too short");
    let count = u16::from_be_bytes([body[0], body[1]]);
    let count = count as usize;
    assert_eq!(
        body.len(),
        2 + count * 4,
        "parameter description length mismatch"
    );
    (0..count)
        .map(|i| {
            let at = 2 + i * 4;
            u32::from_be_bytes([body[at], body[at + 1], body[at + 2], body[at + 3]])
        })
        .collect()
}

/// Builds an engine path inside the test's base directory using the
/// platform separator, so the same code works on Windows and Unix CI.
fn engine_path(base: &Path, file: &str) -> String {
    let path: PathBuf = base.join(file);
    path.to_str().expect("utf-8 temp path").to_string()
}

/// Reads one length-prefixed protocol message, returning (type, body).
/// The length field includes itself but not the type byte.
fn read_message<R: Read>(stream: &mut R) -> std::io::Result<(u8, Vec<u8>)> {
    let mut type_buf = [0u8; 1];
    stream.read_exact(&mut type_buf)?;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = usize::try_from(u32::from_be_bytes(len_buf)).expect("length fits usize");
    assert!(len >= 4, "protocol length must include itself");
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body)?;
    Ok((type_buf[0], body))
}

fn read_exact<R: Read>(stream: &mut R, n: usize) -> std::io::Result<Vec<u8>> {
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf)?;
    Ok(buf)
}

/// Sends an `SSLRequest` / `GSSENCRequest` negotiation packet (length 8, code).
fn send_negotiation_request(stream: &mut TcpStream, code: u32) -> std::io::Result<()> {
    stream.write_all(&8u32.to_be_bytes())?;
    stream.write_all(&code.to_be_bytes())?;
    stream.flush()
}

/// Sends a protocol 3.0 `StartupMessage` with the given parameters.
fn send_startup_message<W: Write>(stream: &mut W) -> std::io::Result<()> {
    let mut body: Vec<u8> = Vec::new();
    body.extend_from_slice(&PROTOCOL_VERSION_3_0.to_be_bytes());
    for (k, v) in [
        ("user", "omni"),
        ("database", "omnikv"),
        ("application_name", "compat-test"),
    ] {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let frame_len = u32::try_from(body.len() + 4).expect("frame length fits u32");
    stream.write_all(&frame_len.to_be_bytes())?;
    stream.write_all(&body)?;
    stream.flush()
}

/// Sends a `PasswordMessage` ('p') frame with the cleartext password.
fn send_password_message<W: Write>(stream: &mut W, password: &str) -> std::io::Result<()> {
    let mut body = password.as_bytes().to_vec();
    body.push(0);
    let frame_len = u32::try_from(body.len() + 4).expect("frame length fits u32");
    let mut frame = Vec::with_capacity(1 + 4 + body.len());
    frame.push(b'p');
    frame.extend_from_slice(&frame_len.to_be_bytes());
    frame.extend_from_slice(&body);
    stream.write_all(&frame)?;
    stream.flush()
}

/// Sends a simple `Query` ('Q') frame.
fn send_query<W: Write>(stream: &mut W, sql: &str) -> std::io::Result<()> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    let frame_len = u32::try_from(body.len() + 4).expect("frame length fits u32");
    let mut frame = Vec::with_capacity(1 + 4 + body.len());
    frame.push(b'Q');
    frame.extend_from_slice(&frame_len.to_be_bytes());
    frame.extend_from_slice(&body);
    stream.write_all(&frame)?;
    stream.flush()
}

/// Completes the full libpq handshake: `StartupMessage`, password, auth ok,
/// parameter statuses, `ReadyForQuery`('I'). Returns the stream ready for
/// queries.
fn complete_handshake<S: Read + Write>(stream: &mut S) -> std::io::Result<()> {
    send_startup_message(stream)?;

    // AuthenticationCleartextPassword request ('R', code 3).
    let (msg_type, body) = read_message(stream)?;
    assert_eq!(msg_type, b'R', "expected authentication request");
    assert_eq!(
        u32::from_be_bytes(body.as_slice().try_into().expect("4 bytes")),
        3,
        "expected AuthenticationCleartextPassword"
    );

    send_password_message(stream, TEST_PASSWORD)?;

    // AuthenticationOk ('R', code 0).
    let (msg_type, body) = read_message(stream)?;
    assert_eq!(msg_type, b'R');
    assert_eq!(
        u32::from_be_bytes(body.as_slice().try_into().expect("4 bytes")),
        0,
        "expected AuthenticationOk"
    );

    // ParameterStatus messages, then ReadyForQuery('I').
    let mut saw_ready = false;
    while !saw_ready {
        let (msg_type, body) = read_message(stream)?;
        match msg_type {
            b'S' => assert!(
                body.len() > 1 && body[body.len() - 1] == 0,
                "parameter status must be null-terminated"
            ),
            b'Z' => {
                assert_eq!(body, vec![b'I'], "expected idle ReadyForQuery");
                saw_ready = true;
            }
            other => panic!("unexpected frame {other:#x} during startup"),
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------
// Extended query protocol (issue #119): Parse / Bind / Describe / Execute /
// Close / Sync over raw sockets, exactly as DBAPI drivers drive them.
// ---------------------------------------------------------------------

/// Sends one extended-protocol frame: type byte + body (length is added).
fn send_extended<W: Write>(stream: &mut W, msg_type: u8, body: &[u8]) -> std::io::Result<()> {
    let frame_len = u32::try_from(body.len() + 4).expect("frame length fits u32");
    let mut frame = Vec::with_capacity(1 + 4 + body.len());
    frame.push(msg_type);
    frame.extend_from_slice(&frame_len.to_be_bytes());
    frame.extend_from_slice(body);
    stream.write_all(&frame)?;
    stream.flush()
}

/// Builds a Parse body: statement name, query, parameter type OIDs.
fn parse_body(name: &str, sql: &str, oids: &[u32]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    let oid_count = i16::try_from(oids.len()).expect("oid count fits i16");
    body.extend_from_slice(&oid_count.to_be_bytes());
    for oid in oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    body
}

/// Builds a Bind body: portal name, statement name, one text param.
fn bind_body_text_params(portal: &str, stmt: &str, params: &[&str]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(stmt.as_bytes());
    body.push(0);
    // Zero format codes: all parameters are text.
    body.extend_from_slice(&0i16.to_be_bytes());
    let param_count = i16::try_from(params.len()).expect("param count fits i16");
    body.extend_from_slice(&param_count.to_be_bytes());
    for p in params {
        let param_len = i32::try_from(p.len()).expect("param length fits i32");
        body.extend_from_slice(&param_len.to_be_bytes());
        body.extend_from_slice(p.as_bytes());
    }
    // Zero result format codes: all results are text.
    body.extend_from_slice(&0i16.to_be_bytes());
    body
}

/// Builds an Execute body: portal name + max rows (0 = unlimited).
fn execute_body(portal: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(&0i32.to_be_bytes());
    body
}

/// Builds a Describe/Close body: kind byte ('S' statement, 'P' portal).
fn kind_body(kind: u8, name: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(kind);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body
}

/// Reads frames, skipping benign `NoticeResponse` ('N') frames, until the
/// wanted type arrives. Returns its body.
fn read_until_type<R: Read>(stream: &mut R, wanted: u8) -> Vec<u8> {
    loop {
        let (msg_type, body) = read_message(stream).expect("read frame");
        match msg_type {
            t if t == wanted => return body,
            b'N' => { /* benign notice; skip */ }
            b'T' if wanted == b'D' => { /* row description precedes rows */ }
            other => panic!("expected frame {wanted:#x}, got {other:#x}"),
        }
    }
}

#[test]
fn pgwire_extended_protocol_prepare_bind_execute_sync_round_trip() {
    // The canonical extended-protocol sequence every DBAPI driver uses:
    // Parse(unnamed) -> Bind(unnamed portal) -> Execute -> Sync, expecting
    // ParseComplete, BindComplete, CommandComplete, ReadyForQuery.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_extended(&mut stream, b'P', &parse_body("", "SELECT 1", &[])).expect("send Parse");
    send_extended(&mut stream, b'S', &[]).expect("send Sync");

    // ParseComplete: '1' + int32(4) — empty body.
    let body = read_until_type(&mut stream, b'1');
    assert_eq!(body, Vec::<u8>::new());
    // ReadyForQuery after Sync.
    assert_eq!(read_ready_status(&mut stream), b'I');

    // pg8000's actual sequence for every unnamed statement:
    // Parse -> Describe(S, "") -> Sync, then Bind -> Execute -> Sync.
    send_extended(&mut stream, b'P', &parse_body("", "SELECT 1", &[])).expect("send Parse");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("send Describe stmt");
    send_extended(&mut stream, b'S', &[]).expect("send Sync");
    read_until_type(&mut stream, b'1'); // ParseComplete
    // PostgreSQL: statement describes reply ParameterDescription first —
    // "a ParameterDescription message describing the parameters needed by
    // the statement, followed by a RowDescription" — even when the
    // statement needs zero parameters.
    let pd_body = read_until_type(&mut stream, b't'); // ParameterDescription
    assert!(
        decode_parameter_description(&pd_body).is_empty(),
        "SELECT 1 declares no parameters"
    );
    let desc = read_until_type(&mut stream, b'T'); // RowDescription
    assert_eq!(
        decode_row_description(&desc),
        vec![("?column?".to_string(), 23)],
        "SELECT 1 describe must expose an int4 ?column? column"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("send Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("send Execute");
    send_extended(&mut stream, b'S', &[]).expect("send Sync");
    read_until_type(&mut stream, b'2'); // BindComplete
    // Execute NEVER sends RowDescription — PostgreSQL: "Execute doesn't
    // cause ReadyForQuery or RowDescription to be issued." The very next
    // frame must be the first (and here only) DataRow, whose body carries
    // the version banner.
    let (frame, rows) = read_message(&mut stream).expect("first execute frame");
    assert_eq!(
        frame, b'D',
        "Execute must stream DataRows, never RowDescription (got {frame:#x})"
    );
    assert_eq!(
        decode_data_row(&rows),
        vec![Some("1".to_string())],
        "SELECT 1 must return 1, not the version banner"
    );
    let tag = read_command_complete(&mut stream);
    assert_eq!(tag, "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_parse_reports_syntax_errors_at_parse_time() {
    // PostgreSQL reports statement syntax errors at Parse time, not at
    // first Execute: Parse of text no grammar accepts answers an
    // ErrorResponse 42601 and the pipeline skips until Sync.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "THIS IS NOT SQL !!!", &[]),
    )
    .expect("Parse garbage");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(msg_type, b'E', "syntax error must be an ErrorResponse");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("42601"),
        "parse-time syntax error must be 42601, got {text:?}"
    );
    // The pipeline was aborted: the next frame after the error is the
    // ReadyForQuery from the Sync.
    assert_eq!(read_ready_status(&mut stream), b'I');

    // A legal statement still parses afterwards.
    send_extended(&mut stream, b'P', &parse_body("", "SELECT 1", &[])).expect("Parse legal");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1'); // ParseComplete
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_statement_describe_reports_parameter_count() {
    // Describe(statement) must echo a ParameterDescription whose count is
    // what the STATEMENT needs — the highest `$n` its text references —
    // and whose OIDs are the ones the client declared at Parse.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT id FROM t WHERE id = $2 OR id = $1", &[23, 23]),
    )
    .expect("Parse with params");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe stmt");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1'); // ParseComplete
    let pd = read_until_type(&mut stream, b't'); // ParameterDescription
    assert_eq!(
        decode_parameter_description(&pd),
        vec![23, 23],
        "two declared int4 OIDs, echoed, count from the statement text"
    );
    // RowDescription follows the parameters, per the wire contract.
    read_until_type(&mut stream, b'T');
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_execute_is_rate_limited_and_resume_is_free() {
    // A fresh Execute must consume a rate-limit permit exactly like a
    // simple-protocol Query — re-Executing a portal in a tight loop
    // cannot bypass throttling. Resuming a SUSPENDED portal streams
    // retained rows only and consumes nothing. A throttled Execute
    // answers 53300 and skips until Sync.
    //
    // Budget: burst 6 permits, refill 0.01/s (nothing refills during the
    // test). The spend: CREATE (1) + three INSERTs (3) + Parse (1) + the
    // capped fresh Execute (1) = 6, leaving zero — so the resume round
    // can only pass if resumes are free, and the next fresh Execute can
    // only fail.
    let rate_limiter = Arc::new(RateLimiter::new(0.01, 6, 10));
    let addr = spawn_pgwire_server_with_limiter(rate_limiter).expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Seed three rows through the simple protocol (4 permits).
    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    for id in 1..=3 {
        send_query(&mut stream, &format!("INSERT INTO t VALUES ({id})")).expect("insert");
        read_command_complete(&mut stream);
        let _ = read_ready_status(&mut stream);
    }

    // Parse (1 permit) + Bind (free) + capped fresh Execute (1 permit):
    // two rows, then PortalSuspended. Budget is now exhausted.
    send_extended(&mut stream, b'P', &parse_body("", "SELECT id FROM t", &[])).expect("Parse");
    let mut exec = execute_body("");
    let n = exec.len();
    exec[n - 4..n].copy_from_slice(&2u32.to_be_bytes());
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind");
    send_extended(&mut stream, b'E', &exec).expect("Execute capped");
    send_extended(&mut stream, b'H', &[]).expect("Flush");
    read_until_type(&mut stream, b'1'); // ParseComplete
    read_until_type(&mut stream, b'2'); // BindComplete
    let _ = read_until_type(&mut stream, b'D'); // row 1
    let _ = read_until_type(&mut stream, b'D'); // row 2
    assert_eq!(
        read_message(&mut stream).expect("suspended frame").0,
        b's',
        "capped Execute must end with PortalSuspended"
    );

    // Resume with the budget at zero: still streams the retained row and
    // closes with CommandComplete — resumes consume no permit.
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute resume");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    let _ = read_until_type(&mut stream, b'D'); // row 3
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // A FRESH execution at zero budget is throttled: 53300, skip until
    // Sync. (Bind is free, so the BindComplete still arrives.)
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("re-Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute throttled");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'2'); // BindComplete
    let (msg_type, body) = read_message(&mut stream).expect("throttle frame");
    assert_eq!(msg_type, b'E', "throttle must be an ErrorResponse");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("53300"),
        "rate-limited fresh Execute must be 53300, got {text:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_close_statement_keeps_bound_portals_until_sync() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    // Two statements with identical SQL text.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("s1", "SELECT id FROM t", &[]),
    )
    .expect("Parse s1");
    send_extended(
        &mut stream,
        b'P',
        &parse_body("s2", "SELECT id FROM t", &[]),
    )
    .expect("Parse s2");
    // One portal from each statement.
    send_extended(&mut stream, b'B', &bind_body_text_params("p1", "s1", &[])).expect("Bind p1");
    send_extended(&mut stream, b'B', &bind_body_text_params("p2", "s2", &[])).expect("Bind p2");
    send_extended(&mut stream, b'C', &kind_body(b'S', "s1")).expect("Close");
    for name in ["p1", "p2"] {
        send_extended(&mut stream, b'E', &execute_body(name)).expect("execute");
    }
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    for expected in b"11223" {
        assert_eq!(read_message(&mut stream).expect("frame").0, *expected);
    }
    assert_eq!(read_command_complete(&mut stream), "SELECT 0");
    // Execute streams DataRows directly (zero rows here), then the tag.
    assert_eq!(read_command_complete(&mut stream), "SELECT 0");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_unnamed_slots_do_not_consume_named_capacity() {
    let limiter = Arc::new(RateLimiter::new(100_000.0, 100_000, 10));
    let addr = spawn_pgwire_server_with_limiter(limiter).expect("server");
    for kind in *b"PB" {
        for unnamed_first in [true, false] {
            let mut stream = TcpStream::connect(&addr).expect("connect");
            complete_handshake(&mut stream).expect("startup");
            let mut batch = Vec::new();
            if kind == b'B' {
                send_extended(&mut batch, b'P', &parse_body("s", "SELECT 1", &[])).expect("parse");
            }
            let mut add = |name: &str| {
                let body = if kind == b'P' {
                    parse_body(name, "SELECT 1", &[])
                } else {
                    bind_body_text_params(name, "s", &[])
                };
                send_extended(&mut batch, kind, &body).expect("frame");
            };
            if unnamed_first {
                add("");
            }
            for i in 0..1000 {
                add(&format!("n{i}"));
            }
            add("");
            add("");
            add("overflow");
            send_extended(&mut batch, b'S', &[]).expect("sync");
            stream.write_all(&batch).expect("pipeline");
            if kind == b'B' {
                assert_eq!(read_message(&mut stream).expect("parse").0, b'1');
            }
            let expected = if kind == b'P' { b'1' } else { b'2' };
            for i in 0..1002 + usize::from(unnamed_first) {
                assert_eq!(
                    read_message(&mut stream).expect("reply").0,
                    expected,
                    "slot {i}"
                );
            }
            let (tag, body) = read_message(&mut stream).expect("overflow");
            assert_eq!(tag, b'E');
            assert!(body.split(|b| *b == 0).any(|field| field == b"C54000"));
            assert_eq!(read_ready_status(&mut stream), b'I');
        }
    }
}

#[test]
fn pgwire_fetch_boundaries_match_postgres_16() {
    let addr = spawn_pgwire_server().expect("server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("startup");
    for sql in [
        "CREATE TABLE fetch_rows (id INT PRIMARY KEY)",
        "INSERT INTO fetch_rows VALUES (1),(2),(3),(4),(5)",
    ] {
        send_query(&mut stream, sql).expect("setup");
        read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    for (count, limit, frames, remaining) in [
        (0, 2u32, "", 0),
        (1, 2, "D", 1),
        (2, 2, "DDs", 0),
        (3, 2, "DDsD", 1),
        (4, 2, "DDsDDs", 0),
        (5, 2, "DDsDDsD", 1),
        (2, 0, "DD", 2),
    ] {
        let sql = format!("SELECT id FROM fetch_rows WHERE id <= {count} ORDER BY id");
        send_extended(&mut stream, b'P', &parse_body("", &sql, &[])).expect("parse");
        send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("bind");
        let mut exec = execute_body("");
        let at = exec.len() - 4;
        exec[at..].copy_from_slice(&limit.to_be_bytes());
        for _ in 0..=frames.matches('s').count() {
            send_extended(&mut stream, b'E', &exec).expect("execute");
        }
        send_extended(&mut stream, b'S', &[]).expect("sync");
        for tag in b"12".iter().copied().chain(frames.bytes()) {
            assert_eq!(
                read_message(&mut stream).expect("frame").0,
                tag,
                "{count}/{limit}"
            );
        }
        assert_eq!(
            read_command_complete(&mut stream),
            format!("SELECT {remaining}")
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
}

#[test]
fn pgwire_extended_protocol_execute_max_rows_suspends_and_resumes() {
    // A nonzero Execute max-rows bound must stream at most that many rows
    // and end the round with PortalSuspended ('s'), NOT CommandComplete.
    // The next Execute of the same portal resumes from the retained rows —
    // the statement is never re-run — and the final round closes with
    // CommandComplete. This is the frame contract JDBC fetch sizes and
    // psycopg2 server-side cursors depend on.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Seed three rows through the simple protocol.
    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    for id in 1..=3 {
        send_query(&mut stream, &format!("INSERT INTO t VALUES ({id})")).expect("insert");
        read_command_complete(&mut stream);
        let _ = read_ready_status(&mut stream);
    }

    // Bind a full-range SELECT into a portal.
    send_extended(&mut stream, b'P', &parse_body("", "SELECT id FROM t", &[])).expect("Parse");
    send_extended(&mut stream, b'B', &bind_body_text_params("p", "", &[])).expect("Bind");
    send_extended(&mut stream, b'H', &[]).expect("Flush");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');

    // Execute with max_rows = 2: exactly two DataRows, then PortalSuspended.
    let mut exec = execute_body("p");
    // Overwrite the trailing row-count field with 2.
    let n = exec.len();
    exec[n - 4..n].copy_from_slice(&2u32.to_be_bytes());
    send_extended(&mut stream, b'E', &exec).expect("Execute capped");
    send_extended(&mut stream, b'H', &[]).expect("Flush");
    // Execute never sends RowDescription: the capped round streams
    // DataRows directly, then PortalSuspended.
    let _ = read_until_type(&mut stream, b'D'); // row 1
    let _ = read_until_type(&mut stream, b'D'); // row 2
    let suspended = read_message(&mut stream).expect("suspended frame");
    assert_eq!(
        suspended.0, b's',
        "capped Execute must end with PortalSuspended, got {:#x}",
        suspended.0
    );

    // The completion count covers only the resumed fetch.
    send_extended(&mut stream, b'E', &execute_body("p")).expect("Execute resume");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    let (msg_type, _) = read_message(&mut stream).expect("first resume frame");
    assert_eq!(
        msg_type, b'D',
        "resumed Execute must start with a DataRow, not RowDescription"
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    let _ = read_ready_status(&mut stream);

    // The JDBC pattern: a new round re-Binds the statement (destroying the
    // unnamed portal's prior state; here the named portal is re-created by
    // Bind) and a full Execute streams every row with CommandComplete —
    // no PortalSuspended.
    send_extended(&mut stream, b'B', &bind_body_text_params("p", "", &[])).expect("re-Bind");
    send_extended(&mut stream, b'E', &execute_body("p")).expect("Execute full");
    send_extended(&mut stream, b'S', &[]).expect("send Sync");
    read_until_type(&mut stream, b'2'); // BindComplete
    // DataRows arrive with no preceding RowDescription on any round.
    let (first, _) = read_message(&mut stream).expect("first frame");
    assert_eq!(
        first, b'D',
        "Execute streams DataRows, never RowDescription (got {first:#x})"
    );
    for _ in 0..2 {
        let _ = read_until_type(&mut stream, b'D');
    }
    assert_eq!(read_command_complete(&mut stream), "SELECT 3");
    let _ = read_ready_status(&mut stream);
}

#[test]
fn explain_prepared_literals_have_a_text_plan_and_real_counts() {
    let addr = spawn_pgwire_server().expect("server");
    let mut stream = TcpStream::connect(addr).expect("connect");
    complete_handshake(&mut stream).expect("startup");
    for (prefix, column, analyze) in [
        ("EXPLAIN", "QUERY PLAN", false),
        ("EXPLAIN ANALYZE", "QUERY PLAN (ANALYZE)", true),
    ] {
        let (cols, rows, _) = query_rows(&mut stream, &format!("{prefix} SELECT 1"));
        assert_eq!(cols, vec![(column.to_owned(), 25)]);
        let plan = rows[0][0].as_deref().expect("plan");
        assert!(
            plan.contains("Result") && !plan.contains("SelectValues"),
            "{plan}"
        );
        assert_eq!(plan.contains("actual rows=1"), analyze);
        let sql = format!("{prefix} SELECT $1 AS n");
        send_extended(&mut stream, b'P', &parse_body("", &sql, &[23])).expect("parse");
        send_extended(
            &mut stream,
            b'B',
            &bind_body_text_params("", "", &["12345"]),
        )
        .expect("bind");
        send_extended(&mut stream, b'D', &kind_body(b'P', "")).expect("describe");
        send_extended(&mut stream, b'E', &execute_body("")).expect("execute");
        send_extended(&mut stream, b'S', &[]).expect("sync");
        assert_eq!(read_message(&mut stream).unwrap().0, b'1');
        assert_eq!(read_message(&mut stream).unwrap().0, b'2');
        let (tag, data) = read_message(&mut stream).unwrap();
        assert_eq!(tag, b'T');
        assert_eq!(decode_row_description(&data), cols);
        let (tag, data) = read_message(&mut stream).unwrap();
        assert_eq!(tag, b'D');
        let result = decode_data_row(&data);
        let plan = result[0].as_deref().unwrap();
        assert!(plan.contains("Result") && !plan.contains("12345"), "{plan}");
        assert_eq!(plan.contains("actual rows=1"), analyze);
        read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
}

#[test]
fn explain_analyze_tracks_transactional_inserts_updates_and_deletes() {
    let addr = spawn_pgwire_server().expect("server");
    let mut stream = TcpStream::connect(addr).expect("connect");
    complete_handshake(&mut stream).expect("startup");
    for (sql, expected) in [
        ("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)", None),
        ("BEGIN", None),
        ("INSERT INTO t VALUES (9001, 1)", Some(1)),
        ("UPDATE t SET v = 2 WHERE id = 9001", Some(0)),
        ("UPDATE t SET v = 1 WHERE id = 9001", Some(1)),
        ("DELETE FROM t WHERE id = 9001", Some(0)),
    ] {
        send_query(&mut stream, sql).expect("query");
        read_command_complete(&mut stream);
        let status = read_ready_status(&mut stream);
        let Some(expected) = expected else { continue };
        assert_eq!(status, b'T');
        send_query(&mut stream, "EXPLAIN ANALYZE SELECT id FROM t WHERE v = 1").unwrap();
        assert_eq!(read_message(&mut stream).unwrap().0, b'T');
        let mut summary = String::new();
        let mut scan = None;
        loop {
            let (tag, data) = read_message(&mut stream).unwrap();
            match tag {
                b'D' => {
                    summary = decode_data_row(&data)[0].clone().unwrap();
                    if summary.contains("Seq Scan on t ") {
                        scan = Some(summary.clone());
                    }
                }
                b'C' => break,
                _ => panic!("{sql} got {tag} {data:?}"),
            }
        }
        let examined = usize::from(!sql.starts_with("DELETE"));
        assert!(
            scan.as_ref()
                .is_some_and(|line| line.contains(&format!("rows examined={examined},"))),
            "{sql}: {scan:?}"
        );
        assert!(
            summary.contains(&format!("actual rows={expected},")),
            "{sql}: {summary}"
        );
        assert_eq!(read_ready_status(&mut stream), b'T');
    }
    send_query(&mut stream, "ROLLBACK").unwrap();
    read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');
    send_query(&mut stream, "EXPLAIN ANALYZE INSERT INTO t VALUES (9,9)").unwrap();
    let (tag, body) = read_message(&mut stream).unwrap();
    assert_eq!(tag, b'E');
    assert!(body.split(|b| *b == 0).any(|field| field == b"C0A000"));
    assert_eq!(read_ready_status(&mut stream), b'I');
    assert_eq!(query_rows(&mut stream, "SELECT id FROM t").1.len(), 0);
}

#[test]
fn pgwire_extended_protocol_explain_binds_inner_statement_parameters() {
    // EXPLAIN/EXPLAIN ANALYZE wrap an inner statement that carries value
    // positions; the binder must recurse into the wrapped AST. Proof at
    // the wire: EXPLAIN of a parameterized statement with an EMPTY Bind
    // must surface the missing-parameter error — if the walk skipped the
    // inner statement, the `$1` would execute as literal text instead.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "EXPLAIN SELECT id FROM t WHERE id = $1", &[]),
    )
    .expect("Parse EXPLAIN with inner $1");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[]))
        .expect("Bind with no values");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1'); // ParseComplete
    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(
        msg_type, b'E',
        "Bind with 0 values for EXPLAIN with inner $1 must fail at Bind without BindComplete"
    );
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("08P01") && text.contains("requires 1"),
        "Bind must reject missing inner EXPLAIN parameter with 08P01, got {text:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // And with a value supplied, the EXPLAIN round-trips: BindComplete,
    // rows/NoData, CommandComplete — the inner statement is fully bound.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "EXPLAIN SELECT id FROM t WHERE id = $1", &[]),
    )
    .expect("Parse EXPLAIN again");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &["1"]))
        .expect("Bind with a value");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    // EXPLAIN streams the plan as DataRows followed by CommandComplete —
    // Execute never sends RowDescription. The inner statement is fully
    // bound: no error, no missing-parameter complaint.
    let explain_tag: String;
    loop {
        let (msg_type, body) = read_message(&mut stream).expect("plan frames");
        match msg_type {
            // Plan DataRows and benign notices both just continue the
            // stream; the round ends with the completion tag.
            b'D' | b'N' => {}
            b'C' => {
                explain_tag =
                    String::from_utf8_lossy(&body[..body.len().saturating_sub(1)]).to_string();
                break;
            }
            other => panic!("unexpected frame {other:#x} in EXPLAIN result"),
        }
    }
    // The completion tag reflects the row stream the plan renderer
    // produced; the contract under test is that the round completes
    // cleanly with the inner statement fully bound — no error, no
    // missing-parameter complaint.
    assert!(
        !explain_tag.is_empty(),
        "bound EXPLAIN must complete with a CommandComplete tag, got {explain_tag:?}"
    );
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_extended_protocol_unbound_parameter_is_an_error_not_data() {
    // A statement carrying $n executed through a Bind with NO values must
    // fail with a missing-parameter error — never fall through and reach
    // the executor with a raw `$1` string as literal data. This was the
    // review regression: the empty-params shortcut skipped binding
    // entirely, so `WHERE id = $1` compared against the literal "$1".
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    // Parse a parameterized statement, Bind with ZERO values, Execute.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT id FROM t WHERE id = $1", &[23]),
    )
    .expect("Parse with $1");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[]))
        .expect("Bind with no values");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1'); // ParseComplete
    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(
        msg_type, b'E',
        "Bind with 0 values for $1 must fail at Bind without BindComplete"
    );
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("08P01") && text.contains("requires 1"),
        "expected 08P01 parameter-count mismatch at Bind, got {text:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_binary_result_format_is_rejected_at_bind() {
    // Bind requesting binary result format must be rejected with 08P01 at
    // Bind time — accepting it and emitting text frames would make
    // clients decode garbage.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_extended(&mut stream, b'P', &parse_body("", "SELECT 1", &[])).expect("Parse");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    let _ = read_ready_status(&mut stream);

    // Bind with result format code = 1 (binary) for the single column.
    let mut body = Vec::new();
    body.extend_from_slice(b"\0"); // portal: unnamed
    body.extend_from_slice(b"\0"); // statement: unnamed
    body.extend_from_slice(&0i16.to_be_bytes()); // param format codes: all text
    body.extend_from_slice(&0i16.to_be_bytes()); // zero param values
    body.extend_from_slice(&1i16.to_be_bytes()); // one result format code
    body.extend_from_slice(&1i16.to_be_bytes()); // ...and it is binary
    send_extended(&mut stream, b'B', &body).expect("Bind binary result");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    let (msg_type, resp) = read_message(&mut stream).expect("error frame");
    assert_eq!(msg_type, b'E', "binary result format must be rejected");
    let text = String::from_utf8_lossy(&resp);
    assert!(
        text.contains("08P01") && text.contains("binary result format"),
        "expected 08P01 naming the binary result format gap, got {text:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_warnings_travel_as_notice_response() {
    // The benign COMMIT-without-transaction warning over the extended
    // protocol must arrive as a NoticeResponse ('N') frame followed by
    // CommandComplete — never an ErrorResponse ('E'), because DBAPI
    // drivers raise on any 'E' and would break a benign autocommit-adjacent
    // commit. This was the review regression: both renderers called
    // send_error("WARNING", ...), which always emits 'E'.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_extended(&mut stream, b'P', &parse_body("", "commit", &[])).expect("Parse commit");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1'); // ParseComplete
    read_until_type(&mut stream, b'2'); // BindComplete
    // THE CONTRACT: the warning frame must be 'N', not 'E'.
    let (warn_type, warn_body) = read_message(&mut stream).expect("warning frame");
    assert_eq!(
        warn_type, b'N',
        "benign warning must be a NoticeResponse, got {warn_type:#x}"
    );
    let warn = String::from_utf8_lossy(&warn_body);
    assert!(
        warn.contains("25P01") && warn.contains("WARNING"),
        "expected WARNING 25P01 notice, got {warn:?}"
    );
    assert_eq!(read_command_complete(&mut stream), "COMMIT");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_transaction_commit_and_rollback() {
    // The exact #119 scenario: DBAPI commit()/rollback() drive COMMIT /
    // ROLLBACK through the extended protocol. Sync after the unnamed
    // statement must keep the session's transaction state coherent.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Open the transaction with simple 'Q' (pg8000 sends begin that way),
    // then commit via extended protocol — the #119 failure path.
    send_query(&mut stream, "begin transaction").expect("send begin");
    assert_eq!(read_command_complete(&mut stream), "BEGIN");
    assert_eq!(read_ready_status(&mut stream), b'T');

    // commit via Parse/Bind/Execute/Sync (pg8000 execute_unnamed).
    send_extended(&mut stream, b'P', &parse_body("", "commit", &[])).expect("Parse commit");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1'); // ParseComplete
    read_until_type(&mut stream, b'2'); // BindComplete
    assert_eq!(read_command_complete(&mut stream), "COMMIT");
    // ReadyForQuery after Sync must report idle: the extended-path commit
    // closed the same transaction the simple path opened.
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Now begin again and rollback through the extended protocol.
    send_extended(&mut stream, b'P', &parse_body("", "begin", &[])).expect("Parse begin");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "BEGIN");
    assert_eq!(read_ready_status(&mut stream), b'T');

    send_extended(&mut stream, b'P', &parse_body("", "rollback", &[])).expect("Parse rollback");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "ROLLBACK");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_transaction_dml_rollback_discards_writes() {
    // THE #121 ACCEPTANCE CRITERION: begin; INSERT; rollback; SELECT ->
    // row absent. The write must be staged in the transaction and only
    // applied by COMMIT — previously INSERT committed immediately and
    // the row survived the rollback as a phantom commit.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(
        &mut stream,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT)",
    )
    .expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "INSERT INTO t VALUES (9, 'rb')").expect("insert in txn");
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    let _ = read_ready_status(&mut stream);

    // Read-your-own-writes: the inserting transaction sees its staged row.
    send_query(&mut stream, "SELECT id FROM t WHERE id = 9").expect("select own write");
    let own = read_until_type(&mut stream, b'D'); // DataRow after RowDescription
    assert!(
        String::from_utf8_lossy(&own).contains('9'),
        "transaction must see its own staged write, got {own:?}"
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "ROLLBACK").expect("rollback");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "SELECT id FROM t WHERE id = 9").expect("select after rollback");
    assert_eq!(
        read_select_result(&mut stream),
        "SELECT 0",
        "staged write must be discarded by ROLLBACK (issue #121)"
    );
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_transaction_dml_commit_persists_writes() {
    // The other half of #121: begin; INSERT; commit; SELECT -> row
    // present. Staged writes apply atomically at COMMIT.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(
        &mut stream,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT)",
    )
    .expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "INSERT INTO t VALUES (10, 'kept')").expect("insert in txn");
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "COMMIT").expect("commit");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "SELECT id FROM t WHERE id = 10").expect("select after commit");
    assert_eq!(
        read_select_result(&mut stream),
        "SELECT 1",
        "committed write must be visible after COMMIT"
    );
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_transaction_staged_writes_invisible_to_other_connections() {
    // Isolation: a staged (uncommitted) write must be visible ONLY to the
    // transaction that staged it — a second connection sees nothing until
    // COMMIT, exactly like PostgreSQL's MVCC.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut a = TcpStream::connect(&addr).expect("connect A");
    complete_handshake(&mut a).expect("handshake A");
    let mut b = TcpStream::connect(&addr).expect("connect B");
    complete_handshake(&mut b).expect("handshake B");

    send_query(&mut a, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);

    send_query(&mut a, "BEGIN").expect("begin A");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);

    send_query(&mut a, "INSERT INTO t VALUES (42)").expect("stage insert");
    assert_eq!(read_command_complete(&mut a), "INSERT 0 1");
    let _ = read_ready_status(&mut a);

    // Connection A sees its own staged row.
    send_query(&mut a, "SELECT id FROM t WHERE id = 42").expect("own view");
    assert_eq!(read_select_result(&mut a), "SELECT 1");
    let _ = read_ready_status(&mut a);

    // Connection B must not — the write is not committed.
    send_query(&mut b, "SELECT id FROM t WHERE id = 42").expect("other view");
    assert_eq!(
        read_select_result(&mut b),
        "SELECT 0",
        "uncommitted write leaked across connections (issue #121 isolation)"
    );
    let _ = read_ready_status(&mut b);

    send_query(&mut a, "COMMIT").expect("commit A");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);

    // After COMMIT, connection B sees it.
    send_query(&mut b, "SELECT id FROM t WHERE id = 42").expect("post-commit view");
    assert_eq!(read_select_result(&mut b), "SELECT 1");
    let _ = read_ready_status(&mut b);
}

#[test]
fn pgwire_extended_protocol_transaction_dml_rolls_back() {
    // #121 through the EXTENDED protocol — the exact DBAPI flow:
    // pg8000 in non-autocommit mode stages INSERT via Parse/Bind/Execute
    // and the driver's conn.rollback() must discard it.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    // BEGIN via the extended protocol.
    send_extended(&mut stream, b'P', &parse_body("", "BEGIN", &[])).expect("Parse begin");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind begin");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute begin");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "BEGIN");
    let _ = read_ready_status(&mut stream);

    // Parameterized INSERT staged inside the transaction.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "INSERT INTO t VALUES ($1)", &[23]),
    )
    .expect("Parse insert");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &["99"])).expect("Bind insert");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute insert");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    let _ = read_ready_status(&mut stream);

    // Driver rollback: ROLLBACK via the extended protocol.
    send_extended(&mut stream, b'P', &parse_body("", "ROLLBACK", &[])).expect("Parse rollback");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &[])).expect("Bind rollback");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute rollback");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "ROLLBACK");
    let _ = read_ready_status(&mut stream);

    // The staged row must be gone.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT id FROM t WHERE id = $1", &[23]),
    )
    .expect("Parse select");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &["99"])).expect("Bind select");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute select");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(
        read_command_complete(&mut stream),
        "SELECT 0",
        "extended-protocol rollback must discard staged writes (issue #121)"
    );
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_transaction_ddl_rolls_back_with_transaction() {
    // DDL inside BEGIN/ROLLBACK is undone and DDL inside BEGIN/COMMIT
    // persists — CREATE/DROP TABLE stage in the same write set as row
    // DML instead of autocommitting past the transaction (the catalog
    // side of issue #121). A missing table after rollback reports
    // PostgreSQL's undefined_table (42P01), not an internal error.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Rolled-back CREATE leaves no table behind.
    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "CREATE TABLE rolled (id INT PRIMARY KEY)").expect("staged create");
    assert_eq!(read_command_complete(&mut stream), "CREATE TABLE");
    let _ = read_ready_status(&mut stream);
    // The creating transaction sees its own table.
    send_query(&mut stream, "SELECT id FROM rolled").expect("read own DDL");
    assert_eq!(read_select_result(&mut stream), "SELECT 0");
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "ROLLBACK").expect("rollback");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "SELECT id FROM rolled").expect("table must be gone");
    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(msg_type, b'E', "SELECT on rolled-back table must fail");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("42P01"),
        "missing table must report 42P01, got {text:?}"
    );
    let _ = read_ready_status(&mut stream);

    // DML reaches the same table through its own error path, which used to
    // phrase a missing table as "not found" and map to XX000.
    for q in ["UPDATE rolled SET id = 1", "DELETE FROM rolled"] {
        send_query(&mut stream, q).expect("dml on missing table");
        let (msg_type, body) = read_message(&mut stream).expect("error frame");
        assert_eq!(msg_type, b'E', "{q} must fail");
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains("42P01"),
            "{q} must report 42P01, got {text:?}"
        );
        let _ = read_ready_status(&mut stream);
    }

    // Committed CREATE persists.
    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "CREATE TABLE kept (id INT PRIMARY KEY)").expect("staged create");
    assert_eq!(read_command_complete(&mut stream), "CREATE TABLE");
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "COMMIT").expect("commit");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "SELECT id FROM kept").expect("table must exist");
    assert_eq!(read_select_result(&mut stream), "SELECT 0");
    let _ = read_ready_status(&mut stream);

    // Rolled-back DROP keeps the table (and its rows).
    send_query(&mut stream, "INSERT INTO kept VALUES (7)").expect("seed kept");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "DROP TABLE kept").expect("staged drop");
    assert_eq!(read_command_complete(&mut stream), "DROP TABLE");
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "ROLLBACK").expect("rollback");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "SELECT id FROM kept").expect("table must survive");
    assert_eq!(read_select_result(&mut stream), "SELECT 1");
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_transaction_update_delete_also_roll_back() {
    // #121 generalized: UPDATE and DELETE staged inside a transaction
    // roll back too — every DML verb, not just INSERT.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").expect("create");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "INSERT INTO t VALUES (1, 'one')").expect("seed");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "INSERT INTO t VALUES (2, 'two')").expect("seed");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "UPDATE t SET v = 'changed' WHERE id = 1").expect("update");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "DELETE FROM t WHERE id = 2").expect("delete");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "ROLLBACK").expect("rollback");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    // Both rows unchanged after rollback.
    send_query(&mut stream, "SELECT id, v FROM t").expect("select");
    let _ = read_until_type(&mut stream, b'T');
    let r1 = read_until_type(&mut stream, b'D');
    let r2 = read_until_type(&mut stream, b'D');
    assert_eq!(
        read_command_complete(&mut stream),
        "SELECT 2",
        "UPDATE and DELETE must roll back with INSERT (issue #121)"
    );
    let r1s = String::from_utf8_lossy(&r1);
    let r2s = String::from_utf8_lossy(&r2);
    assert!(
        r1s.contains("one") && r2s.contains("two"),
        "rows must be back to pre-transaction values, got {r1s:?} {r2s:?}"
    );
    let _ = read_ready_status(&mut stream);
}
#[test]
fn pgwire_transaction_kv_select_desc_with_staged_writes_stays_sorted() {
    // Regression (CodeRabbit, PR #123 round 2): a legacy-KV
    // SELECT * ORDER BY DESC inside a transaction must return rows in
    // key order even when the transaction staged writes — the overlay
    // merge used to append staged keys in HashMap order, so the
    // reversed/truncated view was shuffled.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Seed keys in ascending order outside the transaction.
    for k in ["alpha", "delta", "kilo"] {
        send_query(&mut stream, &format!("INSERT {k} v-{k}")).expect("seed");
        read_command_complete(&mut stream);
        let _ = read_ready_status(&mut stream);
    }

    // Stage a key that sorts between the stored ones.
    send_query(&mut stream, "BEGIN").expect("begin");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "INSERT bravo v-bravo").expect("staged write");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    // DESC over stored+staged: strictly descending keys.
    send_query(&mut stream, "SELECT * ORDER BY DESC LIMIT 2").expect("desc select");
    let _ = read_until_type(&mut stream, b'T');
    let mut keys = Vec::new();
    while let Ok((t, body)) = read_message(&mut stream) {
        if t == b'D' {
            // DataRow: int16 field count, then per field int32 length
            // + raw bytes. The first field is the key.
            let count = i16::from_be_bytes([body[0], body[1]]);
            assert_eq!(count, 2, "kv SELECT rows have two fields");
            let len = u32::from_be_bytes([body[2], body[3], body[4], body[5]]) as usize;
            keys.push(String::from_utf8_lossy(&body[6..6 + len]).into_owned());
        } else if t == b'C' {
            break;
        }
    }
    assert_eq!(
        keys,
        vec!["kilo".to_string(), "delta".to_string()],
        "DESC with staged writes must return strictly descending keys, got {keys:?}"
    );
    let _ = read_ready_status(&mut stream);

    send_query(&mut stream, "ROLLBACK").expect("rollback");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_transaction_read_write_conflict_aborts_committer() {
    // SSI on the SQL path (Greptile P1 #1 on PR #123): two transactions
    // read the same table; one then writes a row the other's reads
    // covered. The second COMMIT must abort with 40001 — before the
    // read-dependency recording, both committed and the first
    // transaction's later reads were silently stale (write skew).
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut a = TcpStream::connect(&addr).expect("connect A");
    complete_handshake(&mut a).expect("handshake A");
    let mut b = TcpStream::connect(&addr).expect("connect B");
    complete_handshake(&mut b).expect("handshake B");

    send_query(&mut a, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").expect("create");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);
    send_query(&mut a, "INSERT INTO t VALUES (1, 'one')").expect("seed");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);

    // Both open transactions and read the table (B commits first).
    send_query(&mut a, "BEGIN").expect("begin A");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);
    send_query(&mut b, "BEGIN").expect("begin B");
    read_command_complete(&mut b);
    let _ = read_ready_status(&mut b);

    send_query(&mut a, "SELECT id FROM t").expect("A reads");
    assert_eq!(read_select_result(&mut a), "SELECT 1");
    let _ = read_ready_status(&mut a);
    send_query(&mut b, "SELECT id FROM t").expect("B reads");
    assert_eq!(read_select_result(&mut b), "SELECT 1");
    let _ = read_ready_status(&mut b);

    // B writes the row A's scan covered, then commits — fine so far.
    send_query(&mut b, "UPDATE t SET v = 'by-b' WHERE id = 1").expect("B writes");
    read_command_complete(&mut b);
    let _ = read_ready_status(&mut b);
    send_query(&mut b, "COMMIT").expect("B commits");
    read_command_complete(&mut b);
    let _ = read_ready_status(&mut b);

    // A also writes the same row — its read (the scan that covered id 1)
    // was invalidated by B's committed write, so A's COMMIT must abort
    // with 40001, not silently overwrite.
    send_query(&mut a, "UPDATE t SET v = 'by-a' WHERE id = 1").expect("A writes");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);
    send_query(&mut a, "COMMIT").expect("A commits");
    let (msg_type, body) = read_message(&mut a).expect("error frame");
    assert_eq!(msg_type, b'E', "A's COMMIT must abort with 40001");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("40001"),
        "A's COMMIT must fail with serialization error 40001, got {text:?}"
    );
    let _ = read_ready_status(&mut a);

    // B's value survived.
    send_query(&mut b, "SELECT v FROM t WHERE id = 1").expect("check winner");
    assert_eq!(read_select_result(&mut b), "SELECT 1");
    let _ = read_ready_status(&mut b);
}

#[test]
fn pgwire_transaction_drop_table_beats_concurrent_insert() {
    // SSI range protection for DROP TABLE (Greptile P1 #2 on PR #123):
    // a transaction drops a table after scanning its rows; a concurrent
    // transaction inserts into the same table and commits. The DROP's
    // COMMIT must abort — before range/predicate locks, the catalog
    // delete committed while the concurrently inserted row survived,
    // and recreating the table resurrected the stale row.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut a = TcpStream::connect(&addr).expect("connect A");
    complete_handshake(&mut a).expect("handshake A");
    let mut b = TcpStream::connect(&addr).expect("connect B");
    complete_handshake(&mut b).expect("handshake B");

    send_query(&mut a, "CREATE TABLE t (id INT PRIMARY KEY)").expect("create");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);

    send_query(&mut a, "BEGIN").expect("begin A");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);
    send_query(&mut b, "BEGIN").expect("begin B");
    read_command_complete(&mut b);
    let _ = read_ready_status(&mut b);

    // A drops (its row scan records the table's prefix range).
    send_query(&mut a, "DROP TABLE t").expect("A drops");
    read_command_complete(&mut a);
    let _ = read_ready_status(&mut a);

    // B inserts into the same range and commits first — allowed.
    send_query(&mut b, "INSERT INTO t VALUES (99)").expect("B inserts");
    read_command_complete(&mut b);
    let _ = read_ready_status(&mut b);
    send_query(&mut b, "COMMIT").expect("B commits");
    read_command_complete(&mut b);
    let _ = read_ready_status(&mut b);

    // A's COMMIT must abort: B's insert landed inside A's scanned range.
    send_query(&mut a, "COMMIT").expect("A commits");
    let (msg_type, body) = read_message(&mut a).expect("error frame");
    assert_eq!(msg_type, b'E', "A's COMMIT must abort with 40001");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("40001"),
        "DROP-vs-INSERT must abort the DROP with 40001, got {text:?}"
    );
    let _ = read_ready_status(&mut a);

    // The table and B's row survived — no phantom catalog delete.
    send_query(&mut b, "SELECT id FROM t").expect("table survives");
    assert_eq!(read_select_result(&mut b), "SELECT 1");
    let _ = read_ready_status(&mut b);
}

#[test]
fn pgwire_extended_protocol_bind_error_aborts_pipeline_until_sync() {
    // PostgreSQL's error rule: after an extended-protocol error, the
    // connection skips every message until the next Sync, which answers
    // ReadyForQuery. A Bind against a nonexistent statement is 26000.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Bind of an unknown statement: error + skip-until-Sync.
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("", "no-such-stmt", &[]),
    )
    .expect("Bind unknown");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute (must be skipped)");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(msg_type, b'E');
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.starts_with("SERROR") && text.contains("26000"),
        "expected ERROR 26000 for unknown statement, got {text:?}"
    );
    // The Execute between the Bind error and Sync must be skipped: the
    // next frame is ReadyForQuery, not another error.
    assert_eq!(read_ready_status(&mut stream), b'I');

    // And the pipeline recovers: a fresh statement works afterwards.
    send_query(&mut stream, "SELECT 1").expect("post-error query");
    let (msg_type, _) = read_message(&mut stream).expect("reply");
    assert_eq!(msg_type, b'T', "pipeline must recover after Sync");
}

#[test]
fn pgwire_extended_protocol_named_statement_close_and_describe_portal() {
    // Named statements + portals: Parse(named), Bind, Describe(portal),
    // Execute (named portal), Close(statement), Sync — the JDBC-style
    // lifecycle.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_extended(&mut stream, b'P', &parse_body("health", "SELECT 1", &[])).expect("Parse named");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("p1", "health", &[]),
    )
    .expect("Bind to named portal");
    send_extended(&mut stream, b'D', &kind_body(b'P', "p1")).expect("Describe portal");
    send_extended(&mut stream, b'E', &execute_body("p1")).expect("Execute named portal");
    send_extended(&mut stream, b'C', &kind_body(b'S', "health")).expect("Close statement");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1'); // ParseComplete
    read_until_type(&mut stream, b'2'); // BindComplete
    let desc = read_until_type(&mut stream, b'T'); // portal Describe
    assert_eq!(
        decode_row_description(&desc),
        vec![("?column?".to_string(), 23)],
        "portal describe must expose the row shape"
    );
    read_until_type(&mut stream, b'D'); // DataRow
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    read_until_type(&mut stream, b'3'); // CloseComplete
    assert_eq!(read_ready_status(&mut stream), b'I');

    // After Close, the named statement is gone: a Bind to it is 26000.
    send_extended(&mut stream, b'B', &bind_body_text_params("", "health", &[]))
        .expect("Bind closed statement");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(msg_type, b'E');
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("26000"),
        "closed statement must be gone, got {text:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_protocol_parameter_binding_substitutes_values() {
    // Bound `$1` values must flow to the executor AS DATA, never as SQL
    // text: the statement is parsed with the placeholders intact and the
    // values are substituted into the parsed AST. The proof is the
    // injection attempt below — a value full of SQL operators binds as a
    // plain text value and finds nothing, instead of restructuring the
    // statement.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Set up a table with one row via the simple protocol.
    send_query(
        &mut stream,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)",
    )
    .expect("create table");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);
    send_query(&mut stream, "INSERT INTO users VALUES (1, 'bala')").expect("seed row");
    read_command_complete(&mut stream);
    let _ = read_ready_status(&mut stream);

    // Parameterized INSERT through Parse/Bind/Execute/Sync, with the RAW
    // value (no pre-quotes — quoting is the executor's business now).
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "INSERT INTO users VALUES ($1, $2)", &[23, 25]),
    )
    .expect("Parse with params");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("", "", &["2", "vignesh"]),
    )
    .expect("Bind raw values");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1'); // ParseComplete
    read_until_type(&mut stream, b'2'); // BindComplete
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Read the row back through a bound parameter: `WHERE id = $1` with
    // the value `2` must find exactly the row the parameter inserted.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT id, name FROM users WHERE id = $1", &[23]),
    )
    .expect("Parse select");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &["2"])).expect("Bind key");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    // DataRows arrive immediately after BindComplete — no RowDescription
    // frame ever leaves Execute.
    let row = read_until_type(&mut stream, b'D');
    let text = String::from_utf8_lossy(&row);
    assert!(
        text.contains("vignesh"),
        "bound parameter must reach the executor as data, got {text:?}"
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    let _ = read_ready_status(&mut stream);

    // THE INJECTION ATTEMPT (typed INT4 OID): declaring $1 as INT4 (23)
    // rejects non-integer SQL payload `1 OR id > 0` right at Bind with 22P02.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT id FROM users WHERE id = $1", &[23]),
    )
    .expect("Parse typed injection probe");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("", "", &["1 OR id > 0"]),
    )
    .expect("Bind typed injection payload");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    let (etype, ebody) = read_message(&mut stream).expect("read 22P02 bind error");
    assert_eq!(
        etype, b'E',
        "non-integer text bound to OID 23 must fail at Bind"
    );
    assert!(String::from_utf8_lossy(&ebody).contains("22P02"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    // THE INJECTION ATTEMPT (unspecified/text OID): a value containing SQL
    // operators must bind as a plain text value into the AST and match nothing.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT id FROM users WHERE id = $1", &[]),
    )
    .expect("Parse injection probe");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("", "", &["1 OR id > 0"]),
    )
    .expect("Bind injection payload");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    // No DataRows may arrive: the payload is one text value, not SQL.
    // (And no RowDescription either — Execute never sends one, even for
    // zero-row results.)
    assert_eq!(
        read_command_complete(&mut stream),
        "SELECT 0",
        "injection payload must bind as inert data and match nothing"
    );
    let _ = read_ready_status(&mut stream);
}

#[test]
fn pgwire_sql_null_is_a_negative_length_and_literal_null_is_text() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(
        &mut stream,
        "CREATE TABLE t (id INT PRIMARY KEY, null_value TEXT, text_value TEXT)",
    )
    .expect("create table");
    assert_eq!(read_command_complete(&mut stream), "CREATE TABLE");
    assert_eq!(read_ready_status(&mut stream), b'I');

    send_query(&mut stream, "INSERT INTO t VALUES (1, NULL, 'NULL')")
        .expect("insert null and literal text");
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    send_query(&mut stream, "SELECT null_value, text_value FROM t").expect("select values");
    let row = read_until_type(&mut stream, b'D');
    assert_eq!(
        i16::from_be_bytes([row[0], row[1]]),
        2,
        "the SELECT must return both fields"
    );
    assert_eq!(
        i32::from_be_bytes(row[2..6].try_into().expect("null field length")),
        -1,
        "SQL NULL must use PostgreSQL's -1 field length"
    );
    assert_eq!(
        i32::from_be_bytes(row[6..10].try_into().expect("text field length")),
        4,
        "literal text NULL must retain its four-byte payload"
    );
    assert_eq!(&row[10..14], b"NULL");
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_ssl_request_receives_single_byte_no_and_handshake_continues() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    // The libpq default sequence: SSLRequest first, then StartupMessage.
    send_negotiation_request(&mut stream, SSL_REQUEST_CODE).expect("send SSLRequest");

    // Reply must be exactly one byte: 'N' (no TLS upgrade), unframed.
    let reply = read_exact(&mut stream, 1).expect("read negotiation reply");
    assert_eq!(reply, vec![b'N'], "SSLRequest must be answered with 'N'");

    // The connection must stay framing-aligned: the real StartupMessage
    // handshake completes on the same socket.
    complete_handshake(&mut stream).expect("handshake after SSLRequest refusal");

    // And a query must still work end to end on this connection.
    send_query(&mut stream, "SHOW TABLES").expect("send query");
    let (msg_type, _) = read_message(&mut stream).expect("query response");
    assert!(
        matches!(msg_type, b'C' | b'T' | b'E'),
        "expected CommandComplete, RowDescription, or ErrorResponse, got {msg_type:#x}"
    );
}

#[test]
fn pgwire_gss_enc_request_receives_single_byte_no_and_handshake_continues() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    send_negotiation_request(&mut stream, GSS_ENC_REQUEST_CODE).expect("send GSSENCRequest");
    let reply = read_exact(&mut stream, 1).expect("read negotiation reply");
    assert_eq!(reply, vec![b'N'], "GSSENCRequest must be answered with 'N'");

    complete_handshake(&mut stream).expect("handshake after GSSENC refusal");
}

#[test]
fn pgwire_ssl_then_gss_negotiation_then_startup_is_accepted() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    // Some clients (notably psql with sslmode=prefer and GSS enabled) may
    // negotiate both before falling back to plaintext.
    send_negotiation_request(&mut stream, SSL_REQUEST_CODE).expect("send SSLRequest");
    assert_eq!(
        read_exact(&mut stream, 1).expect("ssl reply"),
        vec![b'N'],
        "SSLRequest must be answered with 'N'"
    );
    send_negotiation_request(&mut stream, GSS_ENC_REQUEST_CODE).expect("send GSSENCRequest");
    assert_eq!(
        read_exact(&mut stream, 1).expect("gss reply"),
        vec![b'N'],
        "GSSENCRequest must be answered with 'N'"
    );

    complete_handshake(&mut stream).expect("handshake after dual negotiation");
}

/// Reads frames until `CommandComplete` and returns the command tag.
///
/// Tolerates `NoticeResponse` ('N') frames, which the server emits before
/// `CommandComplete` for benign cases exactly like PostgreSQL (COMMIT
/// without a transaction, BEGIN inside a transaction). An `ErrorResponse`
/// ('E') here is a contract violation — DBAPI drivers raise on any 'E'
/// frame — so it fails the test rather than being tolerated.
fn read_command_complete<R: Read>(stream: &mut R) -> String {
    loop {
        let (msg_type, body) = read_message(stream).expect("read frame");
        match msg_type {
            b'C' => {
                let tag = &body[..body.len().saturating_sub(1)];
                return String::from_utf8_lossy(tag).to_string();
            }
            b'Z' => panic!("ReadyForQuery before CommandComplete"),
            b'N' => { /* benign notice; PostgreSQL sends these as 'N' */ }
            other => panic!("unexpected frame {other:#x} while waiting for CommandComplete"),
        }
    }
}

/// Drives one row-returning SELECT to completion over the simple
/// protocol: `RowDescription`, then `DataRow` frames, then the
/// `CommandComplete` tag. Returns the tag.
fn read_select_result(stream: &mut TcpStream) -> String {
    let _ = read_until_type(stream, b'T'); // RowDescription
    loop {
        let (msg_type, body) = read_message(stream).expect("read frame");
        match msg_type {
            // DataRows stream until the completion tag; benign notices
            // interleave on both protocols.
            b'D' | b'N' => {}
            b'C' => {
                let tag = &body[..body.len().saturating_sub(1)];
                return String::from_utf8_lossy(tag).to_string();
            }
            other => panic!("unexpected frame {other:#x} in SELECT result"),
        }
    }
}

/// Reads one `ReadyForQuery` frame and returns its transaction status byte.
fn read_ready_status<R: Read>(stream: &mut R) -> u8 {
    let (msg_type, body) = read_message(stream).expect("read ReadyForQuery");
    assert_eq!(msg_type, b'Z', "expected ReadyForQuery");
    assert_eq!(body.len(), 1);
    body[0]
}

#[test]
fn pgwire_transaction_statement_keywords_accept_any_case_and_variant() {
    // Issue #109: DBAPI drivers (psycopg2, pg8000 in non-autocommit mode)
    // implicitly send lowercase `begin transaction` at session start, and
    // clients use the full PostgreSQL variant set: BEGIN [WORK|TRANSACTION],
    // COMMIT [WORK], END [WORK], ROLLBACK [WORK], START TRANSACTION, ABORT.
    // All of them must behave identically in any case/spacing combination.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // The exact DBAPI sequence: lowercase begin transaction.
    send_query(&mut stream, "begin transaction").expect("send begin transaction");
    assert_eq!(
        read_command_complete(&mut stream).as_str(),
        "BEGIN",
        "lowercase begin transaction must start a transaction block"
    );
    assert_eq!(
        read_ready_status(&mut stream),
        b'T',
        "session must report in-transaction ('T') after begin"
    );

    // COMMIT TRANSACTION is a documented PostgreSQL extension and must work
    // like plain COMMIT.
    send_query(&mut stream, "commit transaction").expect("send commit transaction");
    assert_eq!(
        read_command_complete(&mut stream).as_str(),
        "COMMIT",
        "commit transaction must return CommandComplete COMMIT"
    );
    assert_eq!(
        read_ready_status(&mut stream),
        b'I',
        "transaction must be closed after commit transaction"
    );

    // Close with every remaining COMMIT/END variant. These run with no open
    // transaction and get a WARNING first, exactly like PostgreSQL — then
    // CommandComplete and idle status.
    for variant in [
        "commit",
        "Commit  Work",
        "end",
        "END WORK",
        "End Transaction",
    ] {
        send_query(&mut stream, variant).expect("send commit variant");
        assert_eq!(
            read_command_complete(&mut stream).as_str(),
            "COMMIT",
            "commit variant {variant:?} must return CommandComplete COMMIT"
        );
        assert_eq!(
            read_ready_status(&mut stream),
            b'I',
            "transaction must be closed after {variant:?}"
        );
    }
}

#[test]
fn pgwire_commit_and_rollback_and_chain_behaves_like_postgresql() {
    // `AND CHAIN` (a PostgreSQL/SQL-standard suffix on COMMIT and ROLLBACK)
    // must start a new transaction immediately, and `AND NO CHAIN` must not.
    // With no open transaction, CHAIN is a hard error 25P01 while the plain
    // forms only warn. BEGIN/START TRANSACTION take no chain suffix in
    // PostgreSQL's grammar, so a chained BEGIN must be a 42601 syntax error
    // that opens nothing.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // BEGIN AND CHAIN / BEGIN AND NO CHAIN / START TRANSACTION AND CHAIN:
    // syntax errors, and no transaction may be opened by a rejected statement.
    for malformed in [
        "begin and chain",
        "BEGIN AND NO CHAIN",
        "start transaction and chain",
    ] {
        send_query(&mut stream, malformed).expect("send malformed begin");
        let (msg_type, body) = read_message(&mut stream).expect("error frame");
        assert_eq!(msg_type, b'E', "{malformed:?} must be a syntax error");
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.starts_with("SERROR") && text.contains("42601"),
            "expected ERROR severity with 42601, got {text:?}"
        );
        assert_eq!(
            read_ready_status(&mut stream),
            b'I',
            "{malformed:?} must not open a transaction"
        );
    }

    // COMMIT AND CHAIN with no open transaction: ERROR 25P01, session stays idle.
    send_query(&mut stream, "commit and chain").expect("send commit and chain");
    let (msg_type, body) = read_message(&mut stream).expect("error frame");
    assert_eq!(msg_type, b'E', "COMMIT AND CHAIN outside a txn must error");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.starts_with("SERROR") && text.contains("25P01"),
        "expected ERROR severity with 25P01, got {text:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // COMMIT AND NO CHAIN outside a transaction is the plain form: WARNING,
    // then CommandComplete, still idle.
    send_query(&mut stream, "commit and no chain").expect("send commit and no chain");
    assert_eq!(
        read_command_complete(&mut stream).as_str(),
        "COMMIT",
        "COMMIT AND NO CHAIN must complete like plain COMMIT"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // begin → COMMIT AND CHAIN: commits, then a NEW transaction is open ('T').
    send_query(&mut stream, "begin").expect("send begin");
    assert_eq!(read_command_complete(&mut stream).as_str(), "BEGIN");
    assert_eq!(read_ready_status(&mut stream), b'T');
    send_query(&mut stream, "commit and chain").expect("send commit and chain");
    assert_eq!(
        read_command_complete(&mut stream).as_str(),
        "COMMIT",
        "COMMIT AND CHAIN must commit the open transaction"
    );
    assert_eq!(
        read_ready_status(&mut stream),
        b'T',
        "AND CHAIN must immediately open a new transaction"
    );

    // ROLLBACK TRANSACTION AND CHAIN rolls back and re-opens ('T' again).
    send_query(&mut stream, "rollback transaction and chain").expect("send rollback and chain");
    assert_eq!(
        read_command_complete(&mut stream).as_str(),
        "ROLLBACK",
        "ROLLBACK TRANSACTION AND CHAIN must roll back"
    );
    assert_eq!(
        read_ready_status(&mut stream),
        b'T',
        "rollback AND CHAIN must immediately open a new transaction"
    );

    // ROLLBACK WORK AND NO CHAIN closes the transaction and stays idle.
    send_query(&mut stream, "rollback work and no chain").expect("send rollback no chain");
    assert_eq!(
        read_command_complete(&mut stream).as_str(),
        "ROLLBACK",
        "ROLLBACK WORK AND NO CHAIN must roll back without chaining"
    );
    assert_eq!(
        read_ready_status(&mut stream),
        b'I',
        "AND NO CHAIN must leave the session idle"
    );
}

#[test]
fn pgwire_begin_work_and_rollback_work_variants_any_case() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    for begin_variant in ["begin work", "Begin  Transaction", "START transaction"] {
        send_query(&mut stream, begin_variant).expect("send begin variant");
        assert_eq!(
            read_command_complete(&mut stream).as_str(),
            "BEGIN",
            "begin variant {begin_variant:?} must return CommandComplete BEGIN"
        );
        assert_eq!(
            read_ready_status(&mut stream),
            b'T',
            "must be in a transaction after {begin_variant:?}"
        );

        for rollback_variant in [
            "rollback",
            "Rollback  Work",
            "abort",
            "Rollback Transaction",
        ] {
            send_query(&mut stream, rollback_variant).expect("send rollback variant");
            assert_eq!(
                read_command_complete(&mut stream).as_str(),
                "ROLLBACK",
                "rollback variant {rollback_variant:?} must return CommandComplete ROLLBACK"
            );
            assert_eq!(
                read_ready_status(&mut stream),
                b'I',
                "transaction must be closed after {rollback_variant:?}"
            );
            // Re-open a transaction for the next rollback variant; on the
            // second pass the previous re-open may still hold, which yields
            // a benign WARNING like PostgreSQL.
            send_query(&mut stream, begin_variant).expect("re-send begin variant");
            assert_eq!(
                read_command_complete(&mut stream).as_str(),
                "BEGIN",
                "re-open via {begin_variant:?} must return CommandComplete BEGIN"
            );
            let _ = read_ready_status(&mut stream);
        }
    }
}

#[test]
fn pgwire_set_statement_is_accepted_in_any_case_and_spacing() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Drivers issue SET statements at session start (e.g. psycopg2's
    // `SET datestyle`); they must never depend on keyword case.
    for variant in [
        "SET client_encoding = 'UTF8'",
        "set  datestyle = 'ISO'",
        "Set Timezone To 'UTC'",
    ] {
        send_query(&mut stream, variant).expect("send set variant");
        let (msg_type, body) = read_message(&mut stream).expect("set reply");
        assert_eq!(
            msg_type, b'C',
            "SET variant {variant:?} must return CommandComplete"
        );
        assert_eq!(body, b"SET\0".to_vec());
        let (msg_type, _) = read_message(&mut stream).expect("ready after set");
        assert_eq!(msg_type, b'Z');
    }
}

#[test]
fn pgwire_plain_startup_without_negotiation_still_works() {
    // Clients configured with sslmode=disable skip negotiation entirely; the
    // first message is the StartupMessage itself. This is the only path that
    // worked before the fix, and it must keep working after it.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    complete_handshake(&mut stream).expect("plain handshake");
}

#[test]
fn pgwire_eight_negotiation_packets_then_startup_completes() {
    // The negotiation bound limits negotiation packets, not total startup
    // messages: a client that sends the documented maximum of eight SSLRequest
    // packets must still be able to complete the handshake with the ninth
    // message, the StartupMessage.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    for _ in 0..8 {
        send_negotiation_request(&mut stream, SSL_REQUEST_CODE).expect("send SSLRequest");
        assert_eq!(
            read_exact(&mut stream, 1).expect("negotiation reply"),
            vec![b'N'],
            "each of the first eight negotiation packets must get 'N'"
        );
    }

    complete_handshake(&mut stream).expect("handshake after eight negotiations");
}

#[test]
fn pgwire_ninth_negotiation_packet_is_rejected_with_08p01() {
    // The ninth negotiation packet is a protocol violation: the server must
    // reject it with an ErrorResponse, not keep answering 'N' forever.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    for _ in 0..8 {
        send_negotiation_request(&mut stream, SSL_REQUEST_CODE).expect("send SSLRequest");
        let _ = read_exact(&mut stream, 1).expect("negotiation reply");
    }

    send_negotiation_request(&mut stream, SSL_REQUEST_CODE).expect("send ninth negotiation packet");
    let (msg_type, body) = read_message(&mut stream).expect("error response");
    assert_eq!(
        msg_type, b'E',
        "ninth negotiation packet must get ErrorResponse"
    );
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("08P01"),
        "expected SQLSTATE 08P01 in {text:?}"
    );
}

#[test]
fn pgwire_production_policy_refuses_cleartext_on_public_bind() {
    use omni_engine::pgwire::PgWireSecurityPolicy;

    let dir = TempDir::new().expect("temp dir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open engine");

    // A public bind under the production policy must fail closed at start(),
    // before the listener is created — start() returns the policy error
    // instead of entering the accept loop.
    let public = PgWireServer::with_security_policy(
        db.clone(),
        "0.0.0.0:5433",
        TEST_PASSWORD,
        PgWireSecurityPolicy::RequirePrivateBind,
    );
    let err = public
        .start()
        .expect_err("production policy must refuse public binds");
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(
        err.to_string().contains("non-private bind"),
        "error must name the policy violation: {err}"
    );

    // Loopback and RFC 1918 binds pass validation under the same policy.
    // (start() itself would block in the accept loop, so policy validation is
    // the non-blocking surface.)
    for bind in [
        "127.0.0.1:5433",
        "192.168.1.10:5433",
        "10.0.0.5:5433",
        "[::1]:5433",
    ] {
        let server = PgWireServer::with_security_policy(
            db.clone(),
            bind,
            TEST_PASSWORD,
            PgWireSecurityPolicy::RequirePrivateBind,
        );
        server
            .validate_security_policy()
            .unwrap_or_else(|e| panic!("private bind {bind} must be allowed: {e}"));
    }

    // Unparseable or public addresses fail validation under the production
    // policy, and any bind passes under the development policy.
    for bind in ["example.com:5433", "8.8.8.8:5433", "0.0.0.0:5433"] {
        let server = PgWireServer::with_security_policy(
            db.clone(),
            bind,
            TEST_PASSWORD,
            PgWireSecurityPolicy::RequirePrivateBind,
        );
        assert!(
            server.validate_security_policy().is_err(),
            "bind {bind} must fail the production policy"
        );
    }
    for bind in ["0.0.0.0:5433", "8.8.8.8:5433"] {
        let server = PgWireServer::with_security_policy(
            db.clone(),
            bind,
            TEST_PASSWORD,
            PgWireSecurityPolicy::AllowCleartextAnywhere,
        );
        server
            .validate_security_policy()
            .unwrap_or_else(|e| panic!("development policy must accept {bind}: {e}"));
    }
}

#[test]
fn pgwire_repeated_negotiation_packets_do_not_loop_forever() {
    // A hostile or buggy client may re-send SSLRequest many times. The first
    // MAX_STARTUP_NEGOTIATION_MESSAGES packets each get 'N'; the next one is
    // a protocol violation answered with ErrorResponse 08P01 and a close, so
    // the server never spins in pre-auth.
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .expect("set read timeout");

    for _ in 0..8 {
        send_negotiation_request(&mut stream, SSL_REQUEST_CODE).expect("send SSLRequest");
        assert_eq!(
            read_exact(&mut stream, 1).expect("negotiation reply"),
            vec![b'N'],
            "each of the first eight negotiation packets must get 'N'"
        );
    }

    // The ninth negotiation packet gets the violation ErrorResponse; the
    // connection may reset mid-write or mid-read, which is equally fine.
    if let Ok((msg_type, body)) = send_negotiation_request(&mut stream, SSL_REQUEST_CODE)
        .and_then(|()| read_message(&mut stream))
    {
        assert_eq!(
            msg_type, b'E',
            "expected ErrorResponse after the negotiation bound"
        );
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains("08P01"),
            "expected SQLSTATE 08P01 in {text:?}"
        );
    }

    // And the server must be gone from here on.
    let mut buf = [0u8; 1];
    match stream.read(&mut buf) {
        Ok(0) | Err(_) => { /* connection closed or reset: expected */ }
        Ok(_) => panic!("server must stop answering unbounded negotiation spam"),
    }
}

#[test]
fn pgwire_unsupported_protocol_version_is_rejected_with_08p01() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    // A startup message with an unknown protocol code (e.g. 2.0 or garbage).
    let code: u32 = 0x0002_0000;
    stream
        .write_all(&(8u32).to_be_bytes())
        .and_then(|()| stream.write_all(&code.to_be_bytes()))
        .expect("send bogus startup");

    // Server must answer with an ErrorResponse carrying SQLSTATE 08P01
    // (protocol violation), per PostgreSQL behavior.
    let (msg_type, body) = read_message(&mut stream).expect("read error response");
    assert_eq!(msg_type, b'E', "expected ErrorResponse");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("08P01"),
        "expected SQLSTATE 08P01 in {text:?}"
    );
}

#[test]
fn pgwire_wrong_password_is_rejected_over_real_socket() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    send_startup_message(&mut stream).expect("startup");

    let (msg_type, body) = read_message(&mut stream).expect("auth request");
    assert_eq!(msg_type, b'R');
    assert_eq!(
        u32::from_be_bytes(body.as_slice().try_into().expect("4 bytes")),
        3
    );

    send_password_message(&mut stream, "definitely-not-the-password").expect("send password");

    let (msg_type, body) = read_message(&mut stream).expect("error response");
    assert_eq!(msg_type, b'E', "expected ErrorResponse on bad password");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("28P01"),
        "expected SQLSTATE 28P01 (invalid_password) in {text:?}"
    );
}

// ---------------------------------------------------------------------
// TLS negotiation: an SSLRequest upgrades the connection, and the whole
// session (including the cleartext password) runs inside TLS.
// ---------------------------------------------------------------------

/// Accepts any server certificate. The tests generate their own self-signed
/// pair, so pinning it is the assertion itself.
#[derive(Debug)]
struct AcceptAnyServerCert;

impl rustls::client::danger::ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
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
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

/// Mints a self-signed pair and returns the server configuration alongside the
/// leaf DER the client should observe.
fn test_server_config() -> (Arc<rustls::ServerConfig>, Vec<u8>) {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let key_pair = rcgen::KeyPair::generate().expect("key");
    let params = rcgen::CertificateParams::new(vec!["localhost".into()]).expect("params");
    let cert = params.self_signed(&key_pair).expect("cert");
    let leaf = cert.der().to_vec();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(
        key_pair.serialized_der().to_vec(),
    ));
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![rustls::pki_types::CertificateDer::from(leaf.clone())],
            key,
        )
        .expect("server config");
    (Arc::new(config), leaf)
}

/// Spawns a `PgWireServer` that answers an `SSLRequest` with 'S'.
fn spawn_pgwire_tls_server(config: Arc<rustls::ServerConfig>) -> std::io::Result<String> {
    let dir = TempDir::new().expect("temp dir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open engine");
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();
    let server =
        PgWireServer::with_password(db, &addr, TEST_PASSWORD).with_tls_config(Some(config));
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    Ok(addr)
}

/// Wraps a connected socket in a TLS client session that trusts anything.
fn tls_client(stream: TcpStream) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
        .with_no_client_auth();
    let name =
        rustls::pki_types::ServerName::try_from("localhost".to_string()).expect("server name");
    let conn = rustls::ClientConnection::new(Arc::new(config), name).expect("client conn");
    rustls::StreamOwned::new(conn, stream)
}

/// Spawns a TLS-enabled `PgWireServer` on a bind any host can reach, where
/// plaintext startup must be refused.
fn spawn_pgwire_tls_server_public(config: Arc<rustls::ServerConfig>) -> std::io::Result<String> {
    let dir = TempDir::new().expect("temp dir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open engine");
    let listener = TcpListener::bind("0.0.0.0:0")?;
    let port = listener.local_addr()?.port();
    // The server must see the real non-loopback bind, or its cleartext
    // policy would treat the listener as private. Connect through loopback
    // because Windows refuses connect() to 0.0.0.0 even when listening there.
    let bind_addr = format!("0.0.0.0:{port}");
    let addr = format!("127.0.0.1:{port}");
    let server =
        PgWireServer::with_password(db, &bind_addr, TEST_PASSWORD).with_tls_config(Some(config));
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    Ok(addr)
}

#[test]
fn pgwire_sslrequest_upgrades_the_session_and_encrypts_the_password() {
    let (config, leaf) = test_server_config();
    let addr = spawn_pgwire_tls_server(config).expect("spawn server");
    let mut raw = TcpStream::connect(&addr).expect("connect");

    // The SSLRequest is the only plaintext message; the reply commits both
    // sides to TLS for everything that follows, including the password.
    send_negotiation_request(&mut raw, SSL_REQUEST_CODE).expect("send SSLRequest");
    assert_eq!(
        read_exact(&mut raw, 1).expect("read negotiation reply"),
        vec![b'S'],
        "a listener with certificate material must accept the upgrade"
    );

    let mut stream = tls_client(raw);
    complete_handshake(&mut stream).expect("complete the handshake over TLS");

    // The certificate the client sees is the one the listener was configured
    // with, so an operator-supplied pair is what gets pinned.
    let presented = stream
        .conn
        .peer_certificates()
        .expect("the server presented a certificate chain");
    assert_eq!(presented.len(), 1, "exactly the configured leaf");
    assert_eq!(
        presented[0].as_ref(),
        leaf.as_slice(),
        "the listener presents the configured certificate"
    );

    send_query(&mut stream, "SELECT 1").expect("send query");
    let row = read_until_type(&mut stream, b'D');
    assert_eq!(
        decode_data_row(&row),
        vec![Some("1".to_string())],
        "SELECT 1 must return 1 over TLS"
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn a_tls_enabled_listener_still_serves_a_client_that_skips_the_sslrequest() {
    let (config, _) = test_server_config();
    let addr = spawn_pgwire_tls_server(config).expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    // No SSLRequest: the client chose plaintext, and on a loopback bind the
    // listener honors it. The upgrade is offered per connection, never forced.
    complete_handshake(&mut stream).expect("plaintext handshake");
    send_query(&mut stream, "SELECT 1").expect("send query");
    let row = read_until_type(&mut stream, b'D');
    assert_eq!(
        decode_data_row(&row),
        vec![Some("1".to_string())],
        "the plaintext path must still serve queries"
    );
}

#[test]
fn a_tls_enabled_listener_refuses_gss_encryption() {
    let (config, _) = test_server_config();
    let addr = spawn_pgwire_tls_server(config).expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    send_negotiation_request(&mut stream, GSS_ENC_REQUEST_CODE).expect("send GSSENCRequest");
    assert_eq!(
        read_exact(&mut stream, 1).expect("read negotiation reply"),
        vec![b'N'],
        "GSSAPI encryption is not supported, even when TLS is configured"
    );

    // The connection stays plaintext and is still usable.
    complete_handshake(&mut stream).expect("plaintext handshake after the refusal");
}

#[test]
fn a_public_bind_refuses_a_plaintext_client_that_skips_the_sslrequest() {
    let (config, _) = test_server_config();
    let addr = spawn_pgwire_tls_server_public(config).expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");

    // No SSLRequest on a bind anyone can reach: the password would leave in
    // the clear, so the listener answers with an error and closes.
    send_startup_message(&mut stream).expect("send startup");
    let (msg_type, body) = read_message(&mut stream).expect("read reply");
    assert_eq!(
        msg_type, b'E',
        "plaintext startup must be refused, not served"
    );
    assert!(
        String::from_utf8_lossy(&body).contains("TLS is required"),
        "the refusal must say why: {}",
        String::from_utf8_lossy(&body)
    );
}

#[test]
fn a_public_bind_serves_a_client_that_upgrades_to_tls() {
    let (config, leaf) = test_server_config();
    let addr = spawn_pgwire_tls_server_public(config).expect("spawn server");
    let mut raw = TcpStream::connect(&addr).expect("connect");

    send_negotiation_request(&mut raw, SSL_REQUEST_CODE).expect("send SSLRequest");
    assert_eq!(
        read_exact(&mut raw, 1).expect("read negotiation reply"),
        vec![b'S'],
        "the upgrade is still offered on a public bind"
    );

    let mut stream = tls_client(raw);
    complete_handshake(&mut stream).expect("complete the handshake over TLS");

    let presented = stream
        .conn
        .peer_certificates()
        .expect("the server presented a certificate chain");
    assert_eq!(presented[0].as_ref(), leaf.as_slice());

    send_query(&mut stream, "SELECT 1").expect("send query");
    let row = read_until_type(&mut stream, b'D');
    assert_eq!(
        decode_data_row(&row),
        vec![Some("1".to_string())],
        "a client that upgrades still gets its rows"
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

/// Decodes a `RowDescription` ('T') body into `(column_name, type_oid)` pairs.
fn decode_row_description(body: &[u8]) -> Vec<(String, i32)> {
    let count =
        usize::try_from(i16::from_be_bytes([body[0], body[1]])).expect("non-negative count");
    let mut cols = Vec::with_capacity(count);
    let mut pos = 2;
    for _ in 0..count {
        let nul = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .expect("column name NUL terminator");
        let name = String::from_utf8(body[pos..pos + nul].to_vec()).expect("utf8 col name");
        pos += nul + 1;
        // table_oid (4) + col_num (2) + type_oid (4) + type_size (2) + type_mod (4) + fmt (2)
        let type_oid = i32::from_be_bytes(body[pos + 6..pos + 10].try_into().expect("oid bytes"));
        pos += 18;
        cols.push((name, type_oid));
    }
    cols
}

/// Decodes a `DataRow` ('D') body into nullable text cells (`-1` => `None`).
fn decode_data_row(body: &[u8]) -> Vec<Option<String>> {
    let count =
        usize::try_from(i16::from_be_bytes([body[0], body[1]])).expect("non-negative count");
    let mut vals = Vec::with_capacity(count);
    let mut pos = 2;
    for _ in 0..count {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().expect("len bytes"));
        pos += 4;
        if len == -1 {
            vals.push(None);
        } else {
            assert!(
                len >= 0,
                "invalid negative DataRow cell length {len} (only -1 is SQL NULL)"
            );
            let len = usize::try_from(len).expect("non-negative cell length");
            let text = String::from_utf8(body[pos..pos + len].to_vec()).expect("utf8 cell");
            pos += len;
            vals.push(Some(text));
        }
    }
    vals
}

/// Runs a simple query expecting `RowDescription`, zero or more `DataRow`s,
/// `CommandComplete`, and `ReadyForQuery('I')`.
type WireQueryResult = (Vec<(String, i32)>, Vec<Vec<Option<String>>>, String);

fn query_rows<S: Read + Write>(stream: &mut S, sql: &str) -> WireQueryResult {
    send_query(stream, sql).expect("send simple query");
    let desc = read_until_type(stream, b'T');
    let cols = decode_row_description(&desc);
    let mut rows = Vec::new();
    let tag = loop {
        let (msg_type, body) = read_message(stream).expect("read frame");
        match msg_type {
            b'D' => rows.push(decode_data_row(&body)),
            b'N' => {}
            b'C' => {
                let raw = &body[..body.len().saturating_sub(1)];
                break String::from_utf8_lossy(raw).to_string();
            }
            other => panic!("unexpected frame {other:#x} for query {sql:?}"),
        }
    };
    assert_eq!(read_ready_status(stream), b'I');
    assert_wire_types_valid(&cols, &rows, sql);
    (cols, rows, tag)
}

/// Enforces real PostgreSQL client driver invariants on every returned wire result:
/// row width matches `RowDescription`, INT8 (20) parses as i64, FLOAT8 (701) parses as
/// finite f64, BOOL (16) is strictly "t" or "f", and NUMERIC (1700) is a valid decimal.
fn assert_wire_types_valid(cols: &[(String, i32)], rows: &[Vec<Option<String>>], sql: &str) {
    for row in rows {
        assert_eq!(
            row.len(),
            cols.len(),
            "DataRow width must match RowDescription for {sql:?}"
        );
        for (cell, (col_name, oid)) in row.iter().zip(cols.iter()) {
            let Some(val) = cell else { continue };
            match *oid {
                21 => {
                    assert!(
                        val.parse::<i16>().is_ok(),
                        "OID 21 (INT2) column {col_name:?} in {sql:?} emitted non-i16 {val:?}"
                    );
                }
                23 => {
                    assert!(
                        val.parse::<i32>().is_ok(),
                        "OID 23 (INT4) column {col_name:?} in {sql:?} emitted non-i32 {val:?}"
                    );
                }
                20 => {
                    assert!(
                        val.parse::<i64>().is_ok(),
                        "OID 20 (INT8) column {col_name:?} in {sql:?} emitted non-i64 {val:?}"
                    );
                }
                700 => {
                    assert!(
                        val.parse::<f32>().is_ok_and(f32::is_finite),
                        "OID 700 (FLOAT4) column {col_name:?} in {sql:?} emitted non-finite float {val:?}"
                    );
                }
                701 => {
                    assert!(
                        val.parse::<f64>().is_ok_and(f64::is_finite),
                        "OID 701 (FLOAT8) column {col_name:?} in {sql:?} emitted non-finite float {val:?}"
                    );
                }
                16 => {
                    assert!(
                        matches!(val.as_str(), "t" | "f"),
                        "OID 16 (BOOL) column {col_name:?} in {sql:?} must be t/f, got {val:?}"
                    );
                }
                1700 => {
                    let body = val.strip_prefix('-').unwrap_or(val);
                    let valid_decimal = !body.is_empty()
                        && body.split('.').count() <= 2
                        && body.split('.').all(|part| {
                            !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())
                        });
                    assert!(
                        valid_decimal,
                        "OID 1700 (NUMERIC) column {col_name:?} in {sql:?} emitted invalid decimal {val:?}"
                    );
                }
                _ => {}
            }
        }
    }
}

#[test]
fn pgwire_select_without_from_returns_literals_null_aliases_and_keeps_version() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    let (cols, rows, tag) = query_rows(&mut stream, "SELECT 1");
    assert_eq!(cols, vec![("?column?".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    assert_eq!(tag, "SELECT 1");

    let (cols, rows, _) = query_rows(&mut stream, "SELECT 'hello'");
    assert_eq!(cols, vec![("?column?".into(), 25)]);
    assert_eq!(rows, vec![vec![Some("hello".into())]]);

    let (cols, rows, _) = query_rows(&mut stream, "SELECT NULL");
    assert_eq!(cols, vec![("?column?".into(), 25)]);
    assert_eq!(rows, vec![vec![None]]);

    let (cols, rows, _) = query_rows(
        &mut stream,
        "SELECT 1 AS health, 'ok' AS status, NULL AS empty, TRUE AS ok, 3.5 AS ratio",
    );
    assert_eq!(
        cols,
        vec![
            ("health".into(), 23),
            ("status".into(), 25),
            ("empty".into(), 25),
            ("ok".into(), 16),
            ("ratio".into(), 1700),
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            Some("1".into()),
            Some("ok".into()),
            None,
            Some("t".into()),
            Some("3.5".into()),
        ]]
    );

    // SELECT VERSION() keeps returning the server version banner.
    let (cols, rows, _) = query_rows(&mut stream, "SELECT VERSION()");
    assert_eq!(cols, vec![("version".into(), 25)]);
    assert!(
        rows[0][0].as_deref().unwrap_or("").contains("OmniKV"),
        "SELECT VERSION() must return version banner, got {rows:?}"
    );

    // Extended protocol: parameterized SELECT $1 AS echoed.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT $1 AS echoed", &[]),
    )
    .expect("send Parse");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("send Describe");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &["pong"])).expect("send Bind");
    send_extended(&mut stream, b'E', &execute_body("")).expect("send Execute");
    send_extended(&mut stream, b'S', &[]).expect("send Sync");
    read_until_type(&mut stream, b'1');
    let pd = read_until_type(&mut stream, b't');
    assert_eq!(decode_parameter_description(&pd).len(), 1);
    let desc = read_until_type(&mut stream, b'T');
    assert_eq!(decode_row_description(&desc), vec![("echoed".into(), 25)]);
    read_until_type(&mut stream, b'2');
    let data = read_until_type(&mut stream, b'D');
    assert_eq!(decode_data_row(&data), vec![Some("pong".into())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_aggregates_and_group_by_return_accurate_values_over_live_tcp() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    for ddl_or_dml in [
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score INTEGER)",
        "INSERT INTO users (id, name, score) VALUES (1, 'Alice', 80)",
        "INSERT INTO users (id, name, score) VALUES (2, 'Bob', 90)",
        "INSERT INTO users (id, name, score) VALUES (3, 'Alice', 100)",
        "INSERT INTO users (id, name, score) VALUES (4, 'Bob', NULL)",
        "INSERT INTO users (id, name, score) VALUES (5, 'Temp', 10)",
        "DELETE FROM users WHERE id = 5",
    ] {
        send_query(&mut stream, ddl_or_dml).expect("send setup");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Simple query: COUNT(*), COUNT(col), AVG, SUM, MIN, MAX with NULLs present.
    let (cols, rows, tag) = query_rows(
        &mut stream,
        "SELECT COUNT(*), COUNT(score), AVG(score), SUM(score), MIN(score), MAX(score) FROM users",
    );
    assert_eq!(
        cols,
        vec![
            ("count(*)".into(), 20),
            ("count(score)".into(), 20),
            ("avg(score)".into(), 1700),
            ("sum(score)".into(), 1700),
            ("min(score)".into(), 1700),
            ("max(score)".into(), 1700),
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            Some("4".into()),
            Some("3".into()),
            Some("90.0000000000000000".into()),
            Some("270".into()),
            Some("80".into()),
            Some("100".into()),
        ]]
    );
    assert_eq!(tag, "SELECT 1");

    // GROUP BY over live PgWire.
    let (cols, rows, tag) = query_rows(
        &mut stream,
        "SELECT name, COUNT(*), SUM(score) FROM users GROUP BY name ORDER BY name",
    );
    assert_eq!(
        cols,
        vec![
            ("name".into(), 25),
            ("count(*)".into(), 20),
            ("sum(score)".into(), 1700),
        ]
    );
    assert_eq!(
        rows,
        vec![
            vec![Some("Alice".into()), Some("2".into()), Some("180".into())],
            vec![Some("Bob".into()), Some("2".into()), Some("90".into())],
        ]
    );
    assert_eq!(tag, "SELECT 2");

    // Extended protocol parameterized aggregate query.
    send_extended(
        &mut stream,
        b'P',
        &parse_body(
            "",
            "SELECT COUNT(*), AVG(score) FROM users WHERE score >= $1",
            &[],
        ),
    )
    .expect("Parse agg");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe agg");
    send_extended(&mut stream, b'B', &bind_body_text_params("", "", &["90"])).expect("Bind agg");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute agg");
    send_extended(&mut stream, b'S', &[]).expect("Sync agg");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let desc = read_until_type(&mut stream, b'T');
    assert_eq!(
        decode_row_description(&desc),
        vec![("count(*)".into(), 20), ("avg(score)".into(), 1700)]
    );
    read_until_type(&mut stream, b'2');
    let data = read_until_type(&mut stream, b'D');
    assert_eq!(
        decode_data_row(&data),
        vec![Some("2".into()), Some("95.0000000000000000".into())]
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Empty table: COUNT(*) = 0, AVG/SUM/MIN/MAX = SQL NULL (-1 on the wire).
    send_query(&mut stream, "DELETE FROM users").expect("clear users");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');
    let (_cols, rows, _) = query_rows(
        &mut stream,
        "SELECT COUNT(*), AVG(score), SUM(score), MIN(score), MAX(score) FROM users",
    );
    assert_eq!(rows, vec![vec![Some("0".into()), None, None, None, None]]);
}

#[test]
fn pgwire_malformed_sql_returns_error_and_recovers_on_same_connection() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Simple protocol: malformed SQL must return SQLSTATE 42601 + ReadyForQuery('I')
    // without panicking or dropping the connection.
    for bad_sql in [
        "SELECT FROM WHERE",
        "SELECT * FROM WHERE",
        "SELECT id, FROM users",
        "SELECT 'unterminated",
        "SELECT * FROM users GARBAGE",
    ] {
        send_query(&mut stream, bad_sql).expect("send bad sql");
        let (msg_type, body) = read_message(&mut stream).expect("read error");
        assert_eq!(msg_type, b'E', "expected ErrorResponse for {bad_sql:?}");
        let err_text = String::from_utf8_lossy(&body);
        assert!(
            err_text.contains("42601"),
            "expected SQLSTATE 42601 for {bad_sql:?}, got {err_text:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Missing table must return 42P01 without panicking.
    send_query(&mut stream, "SELECT * FROM no_such_table").expect("send missing table");
    let (msg_type, body) = read_message(&mut stream).expect("read missing table error");
    assert_eq!(msg_type, b'E');
    assert!(
        String::from_utf8_lossy(&body).contains("42P01"),
        "expected SQLSTATE 42P01, got {:?}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Extended protocol: malformed SQL reports 42601 at Parse and recovers after Sync.
    send_extended(&mut stream, b'P', &parse_body("", "SELECT FROM WHERE", &[]))
        .expect("send bad Parse");
    send_extended(&mut stream, b'S', &[]).expect("send Sync");
    let (msg_type, body) = read_message(&mut stream).expect("read parse error");
    assert_eq!(msg_type, b'E');
    assert!(
        String::from_utf8_lossy(&body).contains("42601"),
        "expected Parse 42601, got {:?}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Same connection immediately executes valid queries after all errors.
    let (cols, rows, tag) = query_rows(&mut stream, "SELECT 1 AS recovered");
    assert_eq!(cols, vec![("recovered".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    assert_eq!(tag, "SELECT 1");
}

#[test]
fn pgwire_union_booleans_mixed_types_and_select_aliases_preserve_real_semantics() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // SELECT TRUE UNION SELECT FALSE must format each row from its own value,
    // never overwriting row 2 with row 1's literal.
    let (cols, rows, _) = query_rows(&mut stream, "SELECT TRUE UNION SELECT FALSE");
    assert_eq!(cols, vec![("?column?".into(), 16)]);
    assert_eq!(rows, vec![vec![Some("t".into())], vec![Some("f".into())]]);

    // Unknown literal '01' coerces to INT4 (23) across UNION and deduplicates with 1;
    // uncoercible 'abc' must fail with PostgreSQL SQLSTATE 22P02 and recover cleanly.
    let (cols, rows, _) = query_rows(&mut stream, "SELECT 1 UNION SELECT '01'");
    assert_eq!(cols, vec![("?column?".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);

    send_query(&mut stream, "SELECT 1 UNION SELECT 'abc'").expect("send bad union");
    let (etype, ebody) = read_message(&mut stream).expect("read union 22P02 error");
    assert_eq!(etype, b'E');
    assert!(
        String::from_utf8_lossy(&ebody).contains("22P02"),
        "expected 22P02 for SELECT 1 UNION SELECT 'abc', got {:?}",
        String::from_utf8_lossy(&ebody)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Table & aggregate AS aliases + ORDER BY alias over live TCP PgWire.
    for stmt in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp TEXT, price INTEGER)",
        "INSERT INTO items (id, grp, price) VALUES (1, 'a', 10), (2, 'b', 30), (3, 'b', 20)",
    ] {
        send_query(&mut stream, stmt).expect("setup");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let (cols, rows, _) = query_rows(
        &mut stream,
        "SELECT grp AS bucket, COUNT(*) AS cnt, SUM(price) AS total, AVG(price) AS mean          FROM items GROUP BY grp ORDER BY cnt DESC",
    );
    assert_eq!(
        cols,
        vec![
            ("bucket".into(), 25),
            ("cnt".into(), 20),
            ("total".into(), 1700),
            ("mean".into(), 1700),
        ]
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Some("b".into()),
                Some("2".into()),
                Some("50".into()),
                Some("25.0000000000000000".into()),
            ],
            vec![
                Some("a".into()),
                Some("1".into()),
                Some("10".into()),
                Some("10.0000000000000000".into()),
            ],
        ]
    );

    // Ungrouped column alongside aggregate must fail with PostgreSQL SQLSTATE 42803.
    for bad_group in [
        "SELECT grp, COUNT(*) FROM items",
        "SELECT grp, price, COUNT(*) FROM items GROUP BY grp",
        "SELECT *, COUNT(*) FROM items",
    ] {
        send_query(&mut stream, bad_group).expect("send invalid grouping");
        let (msg_type, body) = read_message(&mut stream).expect("read grouping error");
        assert_eq!(msg_type, b'E', "expected grouping error for {bad_group}");
        let err_text = String::from_utf8_lossy(&body);
        assert!(
            err_text.contains("42803"),
            "expected SQLSTATE 42803 for {bad_group}, got {err_text:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
}

#[test]
fn pgwire_extended_describe_expands_star_and_malformed_insert_into_never_corrupts_kv() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    send_query(
        &mut stream,
        "CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)",
    )
    .expect("create widgets");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Extended protocol Describe of SELECT * must expose all 3 table columns
    // so real PostgreSQL drivers see matching RowDescription and DataRow arity.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT * FROM widgets", &[]),
    )
    .expect("Parse star");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe star");
    send_extended(&mut stream, b'S', &[]).expect("Sync star");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let desc = read_until_type(&mut stream, b'T');
    assert_eq!(
        decode_row_description(&desc),
        vec![
            ("id".into(), 1700),
            ("name".into(), 25),
            ("qty".into(), 1700),
        ]
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Extended protocol Describe of legacy KV SELECT * WHERE key >= a exposes (key, value).
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT * WHERE key >= a", &[]),
    )
    .expect("Parse kv");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe kv");
    send_extended(&mut stream, b'S', &[]).expect("Sync kv");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let desc = read_until_type(&mut stream, b'T');
    assert_eq!(
        decode_row_description(&desc),
        vec![("key".into(), 25), ("value".into(), 25)]
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Malformed SQL `INSERT INTO widgets` must return 42601 — never fall back to
    // legacy KV INSERT writing key "INTO" = "widgets"!
    for bad_dml in [
        "INSERT INTO widgets",
        "INSERT INTO widgets (id) VALUES",
        "INSERT INTO widgets VALUES (1, 'x'",
        "CREATE TABLE broken ()",
        "DROP TABLE widgets GARBAGE",
    ] {
        send_query(&mut stream, bad_dml).expect("send bad dml");
        let (msg_type, body) = read_message(&mut stream).expect("read error");
        assert_eq!(msg_type, b'E', "expected error for {bad_dml:?}");
        assert!(
            String::from_utf8_lossy(&body).contains("42601"),
            "expected 42601 for {bad_dml:?}, got {:?}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Verify no spurious KV key "INTO" was written by the failed INSERT INTO statements.
    let (_cols, rows, _) = query_rows(&mut stream, "SELECT * WHERE key = INTO");
    assert!(
        rows.is_empty(),
        "malformed INSERT INTO must not write key INTO to storage: {rows:?}"
    );
}

#[test]
fn pgwire_describe_matches_execute_and_select_version_column_is_not_hijacked() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    for stmt in [
        "CREATE TABLE releases (id INTEGER PRIMARY KEY, version TEXT, count_big INTEGER)",
        "INSERT INTO releases (id, version, count_big) VALUES (1, '2.0.0', 9223372036854775808)",
        "INSERT INTO releases (id, version, count_big) VALUES (2, '2.1.0', 10)",
    ] {
        send_query(&mut stream, stmt).expect("setup releases");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // `SELECT version FROM releases` must query the table, NOT return the OmniKV version banner!
    let (cols, rows, _) = query_rows(&mut stream, "SELECT version FROM releases ORDER BY id");
    assert_eq!(cols, vec![("version".into(), 25)]);
    assert_eq!(
        rows,
        vec![vec![Some("2.0.0".into())], vec![Some("2.1.0".into())]]
    );

    // MIN/MAX/SUM over INTEGER values exceeding i64::MAX must still decode cleanly (OID 1700).
    let (cols, rows, _) = query_rows(
        &mut stream,
        "SELECT MAX(count_big) AS mx, SUM(count_big) AS sm FROM releases",
    );
    assert_eq!(cols, vec![("mx".into(), 1700), ("sm".into(), 1700)]);
    assert_eq!(
        rows,
        vec![vec![
            Some("9223372036854775808".into()),
            Some("9223372036854775818".into()),
        ]]
    );

    // Extended Describe(S) must match Simple Execute RowDescription 100% (names + OIDs).
    for sql in [
        "SELECT 1",
        "SELECT 1 AS health, NULL AS empty, TRUE AS flag",
        "SELECT TRUE UNION SELECT FALSE",
        "SELECT 1 UNION SELECT '01'",
        "SELECT * FROM releases",
        "SELECT releases.id, releases.version AS ver FROM releases",
        "SELECT COUNT(*) AS cnt, MAX(count_big) AS mx FROM releases",
        "EXPLAIN SELECT id FROM releases",
    ] {
        let (simple_cols, _, _) = query_rows(&mut stream, sql);
        send_extended(&mut stream, b'P', &parse_body("", sql, &[])).expect("Parse");
        send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe");
        send_extended(&mut stream, b'S', &[]).expect("Sync");
        read_until_type(&mut stream, b'1');
        read_until_type(&mut stream, b't');
        let desc = read_until_type(&mut stream, b'T');
        assert_eq!(
            decode_row_description(&desc),
            simple_cols,
            "Describe(S) must match Execute RowDescription for {sql:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // UNION column count mismatch, ambiguous ORDER BY alias, and subtle malformed SQL
    // must all return clean SQLSTATE errors and keep the connection healthy.
    for (bad_sql, expected_state) in [
        ("SELECT 1 UNION SELECT 1, 2", "42601"),
        ("SELECT 1 UNION SELECT 'abc'", "22P02"),
        ("SELECT version FROM releases UNION SELECT 1", "42804"),
        ("SELECT '1' UNION SELECT '2' UNION SELECT 3", "42804"),
        ("SELECT NULL UNION SELECT NULL UNION SELECT 3", "42804"),
        (
            "SELECT id AS x, version AS x FROM releases ORDER BY x",
            "42702",
        ),
        ("INSERT INTO releases () VALUES (3)", "42601"),
        ("SELECT * FROM releases WHERE id = WHERE", "42601"),
        ("SELECT * FROM releases WHERE id IN ()", "42601"),
        ("SELECT 1 UNION DELETE FROM releases", "42601"),
        ("SHOW GARBAGE", "42601"),
    ] {
        send_query(&mut stream, bad_sql).expect("send bad sql");
        let (msg_type, body) = read_message(&mut stream).expect("read error");
        assert_eq!(msg_type, b'E', "expected ErrorResponse for {bad_sql:?}");
        let err = String::from_utf8_lossy(&body);
        assert!(
            err.contains(expected_state),
            "expected SQLSTATE {expected_state} for {bad_sql:?}, got {err:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let (_cols, rows, _) = query_rows(&mut stream, "SELECT 1 AS still_alive");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
}

#[test]
fn pgwire_deallocate_all_and_named_statements_match_postgresql() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = TcpStream::connect(&addr).expect("connect");
    complete_handshake(&mut stream).expect("handshake");

    // Prepare two named statements and bind portals to each.
    for (stmt, portal, sql) in [
        ("_pg3_0", "p0", "SELECT 1"),
        ("MyStmt", "p1", "SELECT 2"),
        ("my_lower", "p2", "SELECT 3"),
    ] {
        send_extended(&mut stream, b'P', &parse_body(stmt, sql, &[])).expect("Parse");
        send_extended(&mut stream, b'B', &bind_body_text_params(portal, stmt, &[])).expect("Bind");
    }
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    for _ in 0..3 {
        read_until_type(&mut stream, b'1');
        read_until_type(&mut stream, b'2');
    }
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Quoted DEALLOCATE preserves case ("MyStmt") and idle Sync closed the earlier portal.
    send_query(&mut stream, "DEALLOCATE PREPARE \"MyStmt\"").expect("deallocate quoted");
    assert_eq!(read_command_complete(&mut stream), "DEALLOCATE");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Cascaded portal "p1" must no longer exist (SQLSTATE 34000).
    send_extended(&mut stream, b'D', &kind_body(b'P', "p1")).expect("Describe p1");
    send_extended(&mut stream, b'S', &[]).expect("Sync p1");
    let err = read_until_type(&mut stream, b'E');
    assert!(
        String::from_utf8_lossy(&err).contains("34000"),
        "expected 34000 for expired portal p1, got {:?}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Escaped quotes inside double-quoted identifier (`DEALLOCATE "a""b"`).
    send_extended(&mut stream, b'P', &parse_body("a\"b", "SELECT 4", &[])).expect("Parse a\"b");
    send_extended(&mut stream, b'S', &[]).expect("Sync a\"b");
    read_until_type(&mut stream, b'1');
    assert_eq!(read_ready_status(&mut stream), b'I');
    send_query(&mut stream, "DEALLOCATE \"a\"\"b\"").expect("deallocate escaped quote");
    assert_eq!(read_command_complete(&mut stream), "DEALLOCATE");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Unquoted DEALLOCATE folds ASCII case (MY_LOWER -> my_lower).
    send_query(&mut stream, "DEALLOCATE MY_LOWER").expect("deallocate unquoted");
    assert_eq!(read_command_complete(&mut stream), "DEALLOCATE");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Deallocating an already-removed statement must return SQLSTATE 26000.
    send_query(&mut stream, "DEALLOCATE my_lower").expect("deallocate missing");
    let (msg_type, body) = read_message(&mut stream).expect("read error");
    assert_eq!(msg_type, b'E');
    assert!(
        String::from_utf8_lossy(&body).contains("26000"),
        "expected 26000, got {:?}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Malformed DEALLOCATE syntax must return 42601.
    for bad in [
        "DEALLOCATE",
        "DEALLOCATE PREPARE",
        "DEALLOCATE ALL EXTRA",
        "DEALLOCATE \"\"",
        "DEALLOCATE \"unterminated",
    ] {
        send_query(&mut stream, bad).expect("send bad deallocate");
        let (msg_type, body) = read_message(&mut stream).expect("read syntax error");
        assert_eq!(msg_type, b'E', "expected error for {bad:?}");
        assert!(
            String::from_utf8_lossy(&body).contains("42601"),
            "expected 42601 for {bad:?}, got {:?}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // DEALLOCATE ALL clears remaining named statements (_pg3_0) and returns DEALLOCATE ALL.
    send_query(&mut stream, "DEALLOCATE ALL").expect("deallocate all");
    assert_eq!(read_command_complete(&mut stream), "DEALLOCATE ALL");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Binding _pg3_0 after DEALLOCATE ALL must now fail with 26000.
    send_extended(&mut stream, b'B', &bind_body_text_params("", "_pg3_0", &[])).expect("Bind");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    let err = read_until_type(&mut stream, b'E');
    assert!(
        String::from_utf8_lossy(&err).contains("26000"),
        "expected 26000 after DEALLOCATE ALL, got {:?}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Inside an aborted transaction, DEALLOCATE ALL returns 25P02; after ROLLBACK it succeeds.
    send_query(&mut stream, "BEGIN").expect("begin");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'T');
    send_query(&mut stream, "SELECT FROM WHERE").expect("fail txn");
    let _ = read_until_type(&mut stream, b'E');
    assert_eq!(read_ready_status(&mut stream), b'E');
    send_query(&mut stream, "DEALLOCATE ALL").expect("deallocate in aborted txn");
    let err = read_until_type(&mut stream, b'E');
    assert!(
        String::from_utf8_lossy(&err).contains("25P02"),
        "expected 25P02 inside aborted txn, got {:?}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(read_ready_status(&mut stream), b'E');
    send_query(&mut stream, "ROLLBACK").expect("rollback");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');
    send_query(&mut stream, "DEALLOCATE ALL").expect("deallocate after rollback");
    assert_eq!(read_command_complete(&mut stream), "DEALLOCATE ALL");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

fn connect_pgwire_with_timeout(addr: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect pgwire");
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(std::time::Duration::from_secs(10)))
        .expect("set write timeout");
    complete_handshake(&mut stream).expect("handshake");
    stream
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end binary parameter decoding and typed OID matrix shares one PgWire server and table fixture"
)]
fn pgwire_binary_parameters_and_typed_column_oids() {
    fn build_bind_with_formats(
        portal: &str,
        stmt: &str,
        fmt_codes: &[i16],
        values: &[Option<&[u8]>],
    ) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(
            &i16::try_from(fmt_codes.len())
                .expect("fmt count fits i16")
                .to_be_bytes(),
        );
        for &code in fmt_codes {
            body.extend_from_slice(&code.to_be_bytes());
        }
        body.extend_from_slice(
            &i16::try_from(values.len())
                .expect("value count fits i16")
                .to_be_bytes(),
        );
        for val in values {
            match val {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    body.extend_from_slice(
                        &i32::try_from(bytes.len())
                            .expect("value len fits i32")
                            .to_be_bytes(),
                    );
                    body.extend_from_slice(bytes);
                }
            }
        }
        body.extend_from_slice(&0i16.to_be_bytes()); // text result format
        body
    }

    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    send_query(
        &mut stream,
        "CREATE TABLE typed_bin (id INTEGER PRIMARY KEY, bi INTEGER, fl FLOAT, bl BOOLEAN, tx TEXT)",
    )
    .expect("create typed_bin");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Bind binary INT2, INT8, FLOAT8, BOOL, and TEXT parameters (exactly like psycopg v3).
    let insert_sql = "INSERT INTO typed_bin (id, bi, fl, bl, tx) VALUES ($1, $2, $3, $4, $5)";
    send_extended(
        &mut stream,
        b'P',
        &parse_body("ins_bin", insert_sql, &[21, 20, 701, 16, 25]),
    )
    .expect("Parse ins_bin");
    let p_id = 1i16.to_be_bytes();
    let p_bi = 9_007_199_254_740_993i64.to_be_bytes();
    let p_fl = (-2.5f64).to_be_bytes();
    let p_bool = [1u8];
    let p_tx = b"hello_bin";
    send_extended(
        &mut stream,
        b'B',
        &build_bind_with_formats(
            "",
            "ins_bin",
            &[1, 1, 1, 1, 1],
            &[
                Some(&p_id),
                Some(&p_bi),
                Some(&p_fl),
                Some(&p_bool),
                Some(p_tx),
            ],
        ),
    )
    .expect("Bind ins_bin");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute ins_bin");
    send_extended(&mut stream, b'S', &[]).expect("Sync ins_bin");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Bind binary NUMERIC (-123.45: ndigits=2, weight=0, sign=0x4000, dscale=2, digits=[123, 4500]) + NULL.
    let mut num_bytes = Vec::new();
    num_bytes.extend_from_slice(&2u16.to_be_bytes());
    num_bytes.extend_from_slice(&0i16.to_be_bytes());
    num_bytes.extend_from_slice(&0x4000u16.to_be_bytes());
    num_bytes.extend_from_slice(&2u16.to_be_bytes());
    num_bytes.extend_from_slice(&123u16.to_be_bytes());
    num_bytes.extend_from_slice(&4500u16.to_be_bytes());
    let p_id2 = 2i32.to_be_bytes();
    let p_uuid: [u8; 16] = [
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
        0x00,
    ];
    send_extended(
        &mut stream,
        b'P',
        &parse_body("ins_num", insert_sql, &[23, 20, 1700, 16, 2950]),
    )
    .expect("Parse ins_num");
    send_extended(
        &mut stream,
        b'B',
        &build_bind_with_formats(
            "",
            "ins_num",
            &[1],
            &[
                Some(&p_id2),
                None,
                Some(&num_bytes),
                Some(&[0u8]),
                Some(&p_uuid),
            ],
        ),
    )
    .expect("Bind ins_num");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute ins_num");
    send_extended(&mut stream, b'S', &[]).expect("Sync ins_num");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_command_complete(&mut stream), "INSERT 0 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Verify typed column OIDs (1700, 1700, 701, 16, 25), BOOL t/f wire formatting, and WindowFunc OID 20.
    let (cols, rows, _) = query_rows(
        &mut stream,
        "SELECT id, bi, fl, bl, tx, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM typed_bin ORDER BY id ASC",
    );
    assert_eq!(
        cols,
        vec![
            ("id".into(), 1700),
            ("bi".into(), 1700),
            ("fl".into(), 701),
            ("bl".into(), 16),
            ("tx".into(), 25),
            ("rn".into(), 20),
        ]
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Some("1".into()),
                Some("9007199254740993".into()),
                Some("-2.5".into()),
                Some("t".into()),
                Some("hello_bin".into()),
                Some("1".into()),
            ],
            vec![
                Some("2".into()),
                None,
                Some("-123.45".into()),
                Some("f".into()),
                Some("550e8400-e29b-41d4-a716-446655440000".into()),
                Some("2".into()),
            ],
        ]
    );

    // Invalid binary parameter length (INT4 with 2 bytes) must return 22P03, not panic.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("bad_bin", "SELECT $1", &[23]),
    )
    .expect("Parse bad_bin");
    send_extended(
        &mut stream,
        b'B',
        &build_bind_with_formats("", "bad_bin", &[1], &[Some(&[0u8, 1u8])]),
    )
    .expect("Bind bad_bin");
    send_extended(&mut stream, b'S', &[]).expect("Sync bad_bin");
    read_until_type(&mut stream, b'1');
    let err = read_until_type(&mut stream, b'E');
    assert!(
        String::from_utf8_lossy(&err).contains("22P03"),
        "expected 22P03 for truncated INT4 binary param, got {:?}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Invalid format code (2) must return 08P01.
    send_extended(
        &mut stream,
        b'B',
        &build_bind_with_formats("", "bad_bin", &[2], &[Some(b"1234")]),
    )
    .expect("Bind bad fmt");
    send_extended(&mut stream, b'S', &[]).expect("Sync bad fmt");
    let err = read_until_type(&mut stream, b'E');
    assert!(
        String::from_utf8_lossy(&err).contains("08P01"),
        "expected 08P01 for invalid format code 2, got {:?}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Untyped string stored in an INTEGER column must safely widen to TEXT (25) rather than
    // sending unparseable payloads under NUMERIC (1700).
    send_query(
        &mut stream,
        "INSERT INTO typed_bin (id, bi, fl, bl, tx) VALUES (3, 'not_a_number', 'bad_float', 'maybe', 'ok')",
    )
    .expect("insert untyped");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');
    let (cols, rows, _) = query_rows(
        &mut stream,
        "SELECT id, bi, fl, bl FROM typed_bin WHERE id = 3",
    );
    assert_eq!(
        cols,
        vec![
            ("id".into(), 1700),
            ("bi".into(), 25),
            ("fl".into(), 25),
            ("bl".into(), 25),
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            Some("3".into()),
            Some("not_a_number".into()),
            Some("bad_float".into()),
            Some("maybe".into()),
        ]]
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "extended-protocol DoS, NUMERIC edge cases, Describe pinning, and statement lineage share one PgWire session fixture"
)]
fn pgwire_red_team_dos_numeric_setop_and_alias_regressions() {
    fn build_bind(
        portal: &str,
        stmt: &str,
        fmt_codes: &[i16],
        values: &[Option<&[u8]>],
    ) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(
            &i16::try_from(fmt_codes.len())
                .expect("fmt count fits i16")
                .to_be_bytes(),
        );
        for &code in fmt_codes {
            body.extend_from_slice(&code.to_be_bytes());
        }
        body.extend_from_slice(
            &i16::try_from(values.len())
                .expect("val count fits i16")
                .to_be_bytes(),
        );
        for val in values {
            match val {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    body.extend_from_slice(
                        &i32::try_from(bytes.len())
                            .expect("val len fits i32")
                            .to_be_bytes(),
                    );
                    body.extend_from_slice(bytes);
                }
            }
        }
        body.extend_from_slice(&0i16.to_be_bytes());
        body
    }

    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    // 1. P0-1 & P1-1: Unbounded $n placeholders & deep nesting must return 42601, never panic/OOM/stack-overflow.
    let deep_explain = format!("{}SELECT 1", "EXPLAIN ".repeat(100));
    let deep_union = format!("{}SELECT 1", "SELECT 1 UNION ".repeat(100));
    let deep_parens = format!(
        "SELECT 1 FROM t WHERE {}a = 1{}",
        "(".repeat(100),
        ")".repeat(100)
    );
    let deep_not = format!("SELECT 1 FROM t WHERE {}a = 1", "NOT ".repeat(100));
    for bad in [
        "SELECT $32768",
        "SELECT $10000000000",
        "SELECT 1 AS 123",
        "SELECT 1 AS NULL",
        deep_explain.as_str(),
        deep_union.as_str(),
        deep_parens.as_str(),
        deep_not.as_str(),
    ] {
        send_extended(&mut stream, b'P', &parse_body("", bad, &[])).expect("Parse dos");
        send_extended(&mut stream, b'S', &[]).expect("Sync dos");
        let err = read_until_type(&mut stream, b'E');
        assert!(
            String::from_utf8_lossy(&err).contains("42601"),
            "expected 42601 for malformed/DoS SQL, got {:?}",
            String::from_utf8_lossy(&err)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // 2. Extended Describe(S) vs Execute on `SELECT TRUE UNION SELECT $1` with $1 = NULL
    //    resolves unspecified $1 to BOOL (OID 16) matching PostgreSQL and formats TRUE as "t".
    send_extended(
        &mut stream,
        b'P',
        &parse_body("u_bool_param", "SELECT TRUE UNION SELECT $1", &[]),
    )
    .expect("Parse u_bool_param");
    send_extended(&mut stream, b'D', &kind_body(b'S', "u_bool_param"))
        .expect("Describe u_bool_param");
    send_extended(
        &mut stream,
        b'B',
        &build_bind("", "u_bool_param", &[], &[None]),
    )
    .expect("Bind u_bool_param");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute u_bool_param");
    send_extended(&mut stream, b'S', &[]).expect("Sync u_bool_param");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let desc = read_until_type(&mut stream, b'T');
    assert_eq!(decode_row_description(&desc), vec![("?column?".into(), 16)]);
    read_until_type(&mut stream, b'2');
    let r1 = decode_data_row(&read_until_type(&mut stream, b'D'));
    let r2 = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(read_command_complete(&mut stream), "SELECT 2");
    assert_eq!(read_ready_status(&mut stream), b'I');
    assert!(
        (r1 == vec![Some("t".into())] && r2 == vec![None])
            || (r1 == vec![None] && r2 == vec![Some("t".into())]),
        "expected unordered {{Some(\"t\"), None}} under OID 16, got {r1:?}, {r2:?}"
    );

    // 3. P1-4: Binary NUMERIC edge cases (leading zero [0,5]->"5", neg zero [0]->"0",
    //    under-reported dscale=0 [1,5000]->"1.5", invalid NaN/digit->22P03, unknown OID->08P01).
    let make_num = |weight: i16, sign: u16, dscale: u16, digits: &[u16]| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(
            &u16::try_from(digits.len())
                .expect("digits len")
                .to_be_bytes(),
        );
        b.extend_from_slice(&weight.to_be_bytes());
        b.extend_from_slice(&sign.to_be_bytes());
        b.extend_from_slice(&dscale.to_be_bytes());
        for &d in digits {
            b.extend_from_slice(&d.to_be_bytes());
        }
        b
    };
    send_extended(
        &mut stream,
        b'P',
        &parse_body("echo_num", "SELECT $1", &[1700]),
    )
    .expect("Parse echo_num");
    send_extended(&mut stream, b'S', &[]).expect("Sync echo_num");
    read_until_type(&mut stream, b'1');
    assert_eq!(read_ready_status(&mut stream), b'I');

    for (raw, expected) in [
        (make_num(1, 0x0000, 0, &[0, 5]), "5"),
        (make_num(0, 0x4000, 0, &[0]), "0"),
        (make_num(0, 0x0000, 0, &[1, 5000]), "1.5"),
        (make_num(-2, 0x4000, 2, &[5000]), "-0.00005"),
    ] {
        send_extended(
            &mut stream,
            b'B',
            &build_bind("", "echo_num", &[1], &[Some(&raw)]),
        )
        .expect("Bind echo_num");
        send_extended(&mut stream, b'E', &execute_body("")).expect("Exec echo_num");
        send_extended(&mut stream, b'S', &[]).expect("Sync echo_num");
        read_until_type(&mut stream, b'2');
        let row = decode_data_row(&read_until_type(&mut stream, b'D'));
        assert_eq!(row, vec![Some(expected.to_string())]);
        assert_eq!(read_command_complete(&mut stream), "SELECT 1");
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Bad NUMERIC (NaN sign 0xC000 and out-of-range digit 10000) -> 22P03.
    for bad_num in [
        make_num(0, 0xC000, 0, &[]),
        make_num(0, 0x0000, 0, &[10_000]),
    ] {
        send_extended(
            &mut stream,
            b'B',
            &build_bind("", "echo_num", &[1], &[Some(&bad_num)]),
        )
        .expect("Bind bad_num");
        send_extended(&mut stream, b'S', &[]).expect("Sync bad_num");
        let err = read_until_type(&mut stream, b'E');
        assert!(
            String::from_utf8_lossy(&err).contains("22P03"),
            "expected 22P03 for invalid binary NUMERIC, got {:?}",
            String::from_utf8_lossy(&err)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Unsupported binary OID (99999) -> 08P01.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("bad_oid", "SELECT $1", &[99_999]),
    )
    .expect("Parse bad_oid");
    send_extended(
        &mut stream,
        b'B',
        &build_bind("", "bad_oid", &[1], &[Some(&[1u8, 2u8])]),
    )
    .expect("Bind bad_oid");
    send_extended(&mut stream, b'S', &[]).expect("Sync bad_oid");
    read_until_type(&mut stream, b'1');
    let err = read_until_type(&mut stream, b'E');
    assert!(
        String::from_utf8_lossy(&err).contains("08P01"),
        "expected 08P01 for unsupported binary OID, got {:?}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 4. P1-5, P2-3, P2-4: Exact +i128 literal, left-associative EXCEPT/UNION, mixed INT+NUMERIC OID 1700.
    let (_cols, rows, _) = query_rows(&mut stream, "SELECT +9223372036854775809");
    assert_eq!(rows, vec![vec![Some("9223372036854775809".into())]]);

    let (_cols, rows, _) = query_rows(&mut stream, "SELECT 1 EXCEPT SELECT 1 EXCEPT SELECT 1");
    assert!(rows.is_empty(), "left-associative EXCEPT must yield 0 rows");

    let (_cols, rows, _) = query_rows(&mut stream, "SELECT 1 EXCEPT SELECT 2 UNION SELECT 2");
    assert_eq!(rows.len(), 2);

    let (cols, rows, _) = query_rows(&mut stream, "SELECT 1 UNION SELECT 1.5");
    assert_eq!(cols, vec![("?column?".into(), 1700)]);
    assert_eq!(rows.len(), 2);

    // 5. P2-1, P2-2, P2-5: GROUP BY window check (42803), unaliased+aliased ORDER BY ambiguity (42702),
    //    case-insensitive ORDER BY alias, and trailing backslash LIKE error (22025).
    for stmt in [
        "CREATE TABLE rt_tbl (id INTEGER PRIMARY KEY, grp TEXT, score INTEGER)",
        "INSERT INTO rt_tbl (id, grp, score) VALUES (1, 'a', 10), (2, 'b', 20), (3, 'b', 30)",
    ] {
        send_query(&mut stream, stmt).expect("setup rt_tbl");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let (_cols, rows, _) = query_rows(
        &mut stream,
        "SELECT grp, COUNT(*) AS cnt FROM rt_tbl GROUP BY grp ORDER BY CNT DESC, grp ASC",
    );
    assert_eq!(
        rows,
        vec![
            vec![Some("b".into()), Some("2".into())],
            vec![Some("a".into()), Some("1".into())],
        ]
    );

    for ver_sql in ["SELECT VERSION ()", "SELECT VERSION( )"] {
        let (vcols, vrows, _) = query_rows(&mut stream, ver_sql);
        assert_eq!(vcols, vec![("version".into(), 25)]);
        assert_eq!(vrows.len(), 1);
    }

    for (bad_sql, expected_state) in [
        ("SELECT id, score AS id FROM rt_tbl ORDER BY id", "42702"),
        (
            "SELECT grp, COUNT(*), RANK() OVER (ORDER BY score) FROM rt_tbl GROUP BY grp",
            "42803",
        ),
        ("SELECT id FROM rt_tbl WHERE grp LIKE 'abc\\'", "22025"),
        (
            "SELECT id FROM rt_tbl WHERE id IN (SELECT id, score FROM rt_tbl)",
            "42601",
        ),
    ] {
        send_query(&mut stream, bad_sql).expect("send red-team bad sql");
        let (msg_type, body) = read_message(&mut stream).expect("read error");
        assert_eq!(msg_type, b'E', "expected ErrorResponse for {bad_sql:?}");
        let err = String::from_utf8_lossy(&body);
        assert!(
            err.contains(expected_state),
            "expected SQLSTATE {expected_state} for {bad_sql:?}, got {err:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // 6. Extended Describe vs Execute storage-type guarantee (22P02) and
    //    concurrent DDL schema-drift rejection (0A000) before any DataRow.
    for stmt in [
        "CREATE TABLE untyped_int_t (id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO untyped_int_t (id, v) VALUES (1, 'abc')",
    ] {
        send_query(&mut stream, stmt).expect("setup untyped_int_t");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    // Simple Query safely widens RowDescription to TEXT (25) prior to streaming.
    let (simple_cols, simple_rows, _) = query_rows(&mut stream, "SELECT v FROM untyped_int_t");
    assert_eq!(simple_cols, vec![("v".into(), 25)]);
    assert_eq!(simple_rows, vec![vec![Some("abc".into())]]);

    // Extended Describe('S') advertises NUMERIC (1700); Execute must fail with
    // 22P02 before emitting any DataRow rather than sending 'abc' to a NUMERIC decoder.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("s_untyped", "SELECT v FROM untyped_int_t", &[]),
    )
    .expect("Parse s_untyped");
    send_extended(&mut stream, b'D', &kind_body(b'S', "s_untyped")).expect("Describe s_untyped");
    send_extended(&mut stream, b'B', &build_bind("", "s_untyped", &[], &[]))
        .expect("Bind s_untyped");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute s_untyped");
    send_extended(&mut stream, b'S', &[]).expect("Sync s_untyped");
    read_until_type(&mut stream, b'1'); // ParseComplete
    read_until_type(&mut stream, b't'); // ParameterDescription
    let desc_untyped = read_until_type(&mut stream, b'T');
    assert_eq!(
        decode_row_description(&desc_untyped),
        vec![("v".into(), 1700)]
    );
    read_until_type(&mut stream, b'2'); // BindComplete
    let (etype, ebody) = read_message(&mut stream).expect("read Execute error");
    assert_eq!(
        etype, b'E',
        "Extended Execute must emit ErrorResponse (never DataRow) for untyped cell"
    );
    let estr = String::from_utf8_lossy(&ebody);
    assert!(
        estr.contains("22P02"),
        "expected SQLSTATE 22P02, got {estr:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Concurrent DDL drift between Describe('P') and Execute must return 0A000
    // before emitting any DataRow.
    for stmt in [
        "CREATE TABLE drift_t (id INTEGER PRIMARY KEY, flag BOOLEAN)",
        "INSERT INTO drift_t (id, flag) VALUES (1, true)",
    ] {
        send_query(&mut stream, stmt).expect("setup drift_t");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    send_extended(
        &mut stream,
        b'P',
        &parse_body("s_drift", "SELECT flag FROM drift_t", &[]),
    )
    .expect("Parse s_drift");
    send_extended(
        &mut stream,
        b'B',
        &build_bind("p_drift", "s_drift", &[], &[]),
    )
    .expect("Bind p_drift");
    send_extended(&mut stream, b'D', &kind_body(b'P', "p_drift")).expect("Describe p_drift");
    send_extended(&mut stream, b'H', &[]).expect("Flush");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    let desc_drift = read_until_type(&mut stream, b'T');
    assert_eq!(
        decode_row_description(&desc_drift),
        vec![("flag".into(), 16)]
    );

    let mut stream2 = connect_pgwire_with_timeout(&addr);
    for stmt in [
        "DROP TABLE drift_t",
        "CREATE TABLE drift_t (id INTEGER PRIMARY KEY, flag TEXT)",
        "INSERT INTO drift_t (id, flag) VALUES (1, 'hello_text')",
    ] {
        send_query(&mut stream2, stmt).expect("concurrent DDL on stream2");
        let _ = read_command_complete(&mut stream2);
        assert_eq!(read_ready_status(&mut stream2), b'I');
    }

    send_extended(&mut stream, b'E', &execute_body("p_drift")).expect("Execute p_drift");
    send_extended(&mut stream, b'S', &[]).expect("Sync after Execute p_drift");
    let (dtype, dbody) = read_message(&mut stream).expect("read drift Execute error");
    assert_eq!(
        dtype, b'E',
        "Extended Execute must emit ErrorResponse (never DataRow) after DDL schema drift"
    );
    let dstr = String::from_utf8_lossy(&dbody);
    assert!(
        dstr.contains("0A000"),
        "expected SQLSTATE 0A000 for result-type drift, got {dstr:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 7. Red-Team P1-1: Monotonic statement_id generation lineage across "" overwrites.
    //    Subcase A: Describe('S', "") after Bind propagates to p_gen_err and survives "" overwrite.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "SELECT v FROM untyped_int_t", &[]),
    )
    .expect("Parse unnamed untyped_int_t");
    send_extended(&mut stream, b'B', &build_bind("p_gen_err", "", &[], &[]))
        .expect("Bind p_gen_err");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe unnamed after Bind");
    send_extended(&mut stream, b'P', &parse_body("", "SELECT 1", &[]))
        .expect("Overwrite unnamed with SELECT 1");
    send_extended(&mut stream, b'E', &execute_body("p_gen_err")).expect("Execute p_gen_err");
    send_extended(&mut stream, b'S', &[]).expect("Sync p_gen_err");
    read_until_type(&mut stream, b'1'); // ParseComplete 1
    read_until_type(&mut stream, b'2'); // BindComplete p_gen_err
    read_until_type(&mut stream, b't'); // ParameterDescription
    let desc_gen = read_until_type(&mut stream, b'T');
    assert_eq!(decode_row_description(&desc_gen), vec![("v".into(), 1700)]);
    read_until_type(&mut stream, b'1'); // ParseComplete 2 (overwrite "")
    let (gtype, gbody) = read_message(&mut stream).expect("read p_gen_err error");
    assert_eq!(
        gtype, b'E',
        "p_gen_err must still enforce 22P02 after unnamed statement overwrite"
    );
    let gstr = String::from_utf8_lossy(&gbody);
    assert!(
        gstr.contains("22P02"),
        "expected SQLSTATE 22P02 for p_gen_err, got {gstr:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    //    Subcase B: Overwriting "" + Describe('S', "") NoData + Close('S', "")
    //    must neither fail nor destroy an older named portal bound from the prior "".
    send_extended(&mut stream, b'P', &parse_body("", "SELECT 1", &[]))
        .expect("Parse unnamed SELECT 1");
    send_extended(&mut stream, b'B', &build_bind("p_gen_ok", "", &[], &[])).expect("Bind p_gen_ok");
    send_extended(
        &mut stream,
        b'P',
        &parse_body("", "INSERT INTO untyped_int_t (id, v) VALUES (2, 42)", &[]),
    )
    .expect("Overwrite unnamed with INSERT");
    send_extended(&mut stream, b'D', &kind_body(b'S', "")).expect("Describe new unnamed NoData");
    send_extended(&mut stream, b'C', &kind_body(b'S', "")).expect("Close new unnamed");
    send_extended(&mut stream, b'E', &execute_body("p_gen_ok")).expect("Execute p_gen_ok");
    send_extended(&mut stream, b'S', &[]).expect("Sync p_gen_ok");
    read_until_type(&mut stream, b'1'); // ParseComplete SELECT 1
    read_until_type(&mut stream, b'2'); // BindComplete p_gen_ok
    read_until_type(&mut stream, b'1'); // ParseComplete INSERT
    read_until_type(&mut stream, b't'); // ParameterDescription
    read_until_type(&mut stream, b'n'); // NoData
    read_until_type(&mut stream, b'3'); // CloseComplete
    let ok_row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(ok_row, vec![Some("1".into())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_literal_select_i128_advertises_numeric_oid_and_text_stays_text() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    // Simple Query: unquoted >i64::MAX literals advertise NUMERIC (1700);
    // quoted digit string remains TEXT (25).
    let sql = "SELECT 9223372036854775809 AS big_pos, -9223372036854775809 AS big_neg, '9223372036854775809' AS big_txt";
    send_query(&mut stream, sql).expect("send simple i128 literal query");
    let simple_desc = decode_row_description(&read_until_type(&mut stream, b'T'));
    assert_eq!(
        simple_desc,
        vec![
            ("big_pos".into(), 1700),
            ("big_neg".into(), 1700),
            ("big_txt".into(), 25),
        ]
    );
    let simple_row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(
        simple_row,
        vec![
            Some("9223372036854775809".into()),
            Some("-9223372036854775809".into()),
            Some("9223372036854775809".into()),
        ]
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Extended Query: Describe + Bind + Execute pins exact [1700, 1700, 25] without 0A000/22P02.
    send_extended(&mut stream, b'P', &parse_body("s_i128", sql, &[])).expect("Parse s_i128");
    send_extended(&mut stream, b'D', &kind_body(b'S', "s_i128")).expect("Describe s_i128");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("p_i128", "s_i128", &[]),
    )
    .expect("Bind p_i128");
    send_extended(&mut stream, b'E', &execute_body("p_i128")).expect("Execute p_i128");
    send_extended(&mut stream, b'S', &[]).expect("Sync s_i128");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let ext_desc = decode_row_description(&read_until_type(&mut stream, b'T'));
    assert_eq!(ext_desc, simple_desc);
    read_until_type(&mut stream, b'2');
    let ext_row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(ext_row, simple_row);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // SetOp promotion: INT8 (20) UNION ALL NUMERIC (1700) advertises NUMERIC (1700).
    let union_sql = "SELECT 1 AS n UNION ALL SELECT 9223372036854775809 AS n";
    send_extended(
        &mut stream,
        b'P',
        &parse_body("s_union_i128", union_sql, &[]),
    )
    .expect("Parse s_union_i128");
    send_extended(&mut stream, b'D', &kind_body(b'S', "s_union_i128"))
        .expect("Describe s_union_i128");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("p_union_i128", "s_union_i128", &[]),
    )
    .expect("Bind p_union_i128");
    send_extended(&mut stream, b'E', &execute_body("p_union_i128")).expect("Execute p_union_i128");
    send_extended(&mut stream, b'S', &[]).expect("Sync s_union_i128");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let union_desc = decode_row_description(&read_until_type(&mut stream, b'T'));
    assert_eq!(union_desc, vec![("n".into(), 1700)]);
    read_until_type(&mut stream, b'2');
    let r1 = decode_data_row(&read_until_type(&mut stream, b'D'));
    let r2 = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(r1, vec![Some("1".into())]);
    assert_eq!(r2, vec![Some("9223372036854775809".into())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 2");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_duplicate_named_parse_42p05_and_suspended_portal_describe_retains_metadata() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    // 1. Duplicate named Parse must fail with 42P05 without replacing the
    //    existing prepared statement or destroying its bound portal.
    send_extended(&mut stream, b'P', &parse_body("dup_s", "SELECT 1", &[])).expect("Parse dup_s 1");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("dup_p", "dup_s", &[]),
    )
    .expect("Bind dup_p");
    send_extended(&mut stream, b'S', &[]).expect("Sync after Bind dup_p");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_ready_status(&mut stream), b'I');

    send_extended(&mut stream, b'P', &parse_body("dup_s", "SELECT 2", &[]))
        .expect("Duplicate Parse dup_s");
    send_extended(&mut stream, b'S', &[]).expect("Sync after duplicate Parse");
    let (etype, ebody) = read_message(&mut stream).expect("read 42P05 error");
    assert_eq!(
        etype, b'E',
        "duplicate named Parse must return ErrorResponse"
    );
    let estr = String::from_utf8_lossy(&ebody);
    assert!(
        estr.contains("42P05"),
        "expected SQLSTATE 42P05 for duplicate named Parse, got {estr:?}"
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Idle Sync closed the original portal. Rebind the original statement.
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("dup_p", "dup_s", &[]),
    )
    .expect("rebind");
    send_extended(&mut stream, b'E', &execute_body("dup_p")).expect("Execute dup_p");
    send_extended(&mut stream, b'S', &[]).expect("Sync Execute dup_p");
    read_until_type(&mut stream, b'2');
    let dup_row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(dup_row, vec![Some("1".into())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 2. Suspended portal Describe('P') must report retained BOOLEAN (16)
    //    metadata even after intra-transaction DDL recreates the table with
    //    an INTEGER column.
    for setup in [
        "CREATE TABLE susp_t (id INTEGER PRIMARY KEY, flag BOOLEAN)",
        "INSERT INTO susp_t (id, flag) VALUES (1, true), (2, false)",
        "BEGIN",
    ] {
        send_query(&mut stream, setup).expect("setup susp_t");
        let _ = read_command_complete(&mut stream);
        let _ = read_ready_status(&mut stream);
    }

    send_extended(
        &mut stream,
        b'P',
        &parse_body("susp_s", "SELECT flag FROM susp_t ORDER BY id ASC", &[]),
    )
    .expect("Parse susp_s");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("susp_p", "susp_s", &[]),
    )
    .expect("Bind susp_p");
    let mut exec_one = execute_body("susp_p");
    let n = exec_one.len();
    exec_one[n - 4..n].copy_from_slice(&1u32.to_be_bytes());
    send_extended(&mut stream, b'E', &exec_one).expect("Execute susp_p max_rows=1");
    send_extended(&mut stream, b'S', &[]).expect("Sync suspend susp_p");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    let first_row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(first_row, vec![Some("t".into())]);
    read_until_type(&mut stream, b's'); // PortalSuspended
    assert_eq!(read_ready_status(&mut stream), b'T');

    // Intra-transaction DDL replaces `flag BOOLEAN` with `flag INTEGER`.
    for ddl in [
        "DROP TABLE susp_t",
        "CREATE TABLE susp_t (id INTEGER PRIMARY KEY, flag INTEGER)",
    ] {
        send_query(&mut stream, ddl).expect("intra-txn DDL");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'T');
    }

    // Describe('P', "susp_p") must advertise retained BOOLEAN (16), NOT NUMERIC (1700),
    // and resuming Execute must stream the retained second row ("f").
    send_extended(&mut stream, b'D', &kind_body(b'P', "susp_p")).expect("Describe suspended");
    send_extended(&mut stream, b'E', &execute_body("susp_p")).expect("Resume susp_p");
    send_extended(&mut stream, b'S', &[]).expect("Sync resume susp_p");
    let susp_desc = decode_row_description(&read_until_type(&mut stream, b'T'));
    assert_eq!(
        susp_desc,
        vec![("flag".into(), 16)],
        "Describe('P') on suspended portal must return retained BOOLEAN OID 16"
    );
    let second_row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(second_row, vec![Some("f".into())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'T');

    send_query(&mut stream, "ROLLBACK").expect("rollback");
    let _ = read_command_complete(&mut stream);
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_numeric_literal_oids_and_exact_precision_parity() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    let lit_sql = concat!(
        "SELECT 1 AS i32_pos, -42 AS i32_neg, 2147483647 AS i32_max, -2147483648 AS i32_min, ",
        "2147483648 AS i64_hi, -2147483649 AS i64_lo, ",
        "9223372036854775809 AS num_i128, ",
        "12345678901234567890123456789012345678901234567890 AS num_50d, ",
        "3.5 AS dec_basic, +3.50 AS dec_scale, .5 AS dec_lead, 5. AS dec_trail, ",
        "1e-5 AS sci_small, 1.2345678901234567890123456789 AS dec_29d"
    );
    let expected_lit_cols = vec![
        ("i32_pos".into(), 23),
        ("i32_neg".into(), 23),
        ("i32_max".into(), 23),
        ("i32_min".into(), 23),
        ("i64_hi".into(), 20),
        ("i64_lo".into(), 20),
        ("num_i128".into(), 1700),
        ("num_50d".into(), 1700),
        ("dec_basic".into(), 1700),
        ("dec_scale".into(), 1700),
        ("dec_lead".into(), 1700),
        ("dec_trail".into(), 1700),
        ("sci_small".into(), 1700),
        ("dec_29d".into(), 1700),
    ];
    let expected_lit_row = vec![
        Some("1".into()),
        Some("-42".into()),
        Some("2147483647".into()),
        Some("-2147483648".into()),
        Some("2147483648".into()),
        Some("-2147483649".into()),
        Some("9223372036854775809".into()),
        Some("12345678901234567890123456789012345678901234567890".into()),
        Some("3.5".into()),
        Some("3.50".into()),
        Some("0.5".into()),
        Some("5".into()),
        Some("0.00001".into()),
        Some("1.2345678901234567890123456789".into()),
    ];
    let (simple_cols, simple_rows, _) = query_rows(&mut stream, lit_sql);
    assert_eq!(simple_cols, expected_lit_cols);
    assert_eq!(simple_rows, vec![expected_lit_row.clone()]);

    send_extended(&mut stream, b'P', &parse_body("s_lits", lit_sql, &[])).expect("Parse s_lits");
    send_extended(&mut stream, b'D', &kind_body(b'S', "s_lits")).expect("Describe s_lits");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("p_lits", "s_lits", &[]),
    )
    .expect("Bind p_lits");
    send_extended(&mut stream, b'E', &execute_body("p_lits")).expect("Execute p_lits");
    send_extended(&mut stream, b'S', &[]).expect("Sync s_lits");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    assert_eq!(
        decode_row_description(&read_until_type(&mut stream, b'T')),
        expected_lit_cols
    );
    read_until_type(&mut stream, b'2');
    assert_eq!(
        decode_data_row(&read_until_type(&mut stream, b'D')),
        expected_lit_row
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    let (u_i64_cols, _, _) = query_rows(&mut stream, "SELECT 1 AS n UNION SELECT 2147483648 AS n");
    assert_eq!(u_i64_cols, vec![("n".into(), 20)]);
    let (u_num_cols, _, _) = query_rows(&mut stream, "SELECT 1 AS n UNION SELECT 3.5 AS n");
    assert_eq!(u_num_cols, vec![("n".into(), 1700)]);
}

#[test]
fn pgwire_avg_integer_numeric_vs_float_wire_oids() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    for stmt in [
        "CREATE TABLE avg_parity (id INTEGER PRIMARY KEY, bi BIGINT, fl DOUBLE PRECISION)",
        "INSERT INTO avg_parity (id, bi, fl) VALUES (1, 9007199254740993, 1.5), (2, 9007199254740994, 2.5)",
    ] {
        send_query(&mut stream, stmt).expect("setup avg_parity");
        let _ = read_command_complete(&mut stream);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let avg_sql = "SELECT AVG(bi) AS avg_int, AVG(fl) AS avg_flt FROM avg_parity";
    let (avg_cols, avg_rows, _) = query_rows(&mut stream, avg_sql);
    assert_eq!(
        avg_cols,
        vec![("avg_int".into(), 1700), ("avg_flt".into(), 701)]
    );
    assert_eq!(
        avg_rows,
        vec![vec![Some("9007199254740993.5000".into()), Some("2".into())]]
    );

    send_extended(&mut stream, b'P', &parse_body("s_avg", avg_sql, &[])).expect("Parse s_avg");
    send_extended(&mut stream, b'D', &kind_body(b'S', "s_avg")).expect("Describe s_avg");
    send_extended(&mut stream, b'S', &[]).expect("Sync s_avg");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    assert_eq!(
        decode_row_description(&read_until_type(&mut stream, b'T')),
        vec![("avg_int".into(), 1700), ("avg_flt".into(), 701)]
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    let (empty_cols, empty_rows, _) = query_rows(
        &mut stream,
        "SELECT AVG(bi) AS avg_int, AVG(fl) AS avg_flt FROM avg_parity WHERE id < 0",
    );
    assert_eq!(
        empty_cols,
        vec![("avg_int".into(), 1700), ("avg_flt".into(), 701)]
    );
    assert_eq!(empty_rows, vec![vec![None, None]]);
}

#[test]
fn pgwire_bind_validates_parameter_count_before_creating_portal() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    send_extended(&mut stream, b'P', &parse_body("s0", "SELECT 1", &[])).expect("Parse s0");
    send_extended(&mut stream, b'P', &parse_body("s2", "SELECT $1, $2", &[])).expect("Parse s2");
    send_extended(&mut stream, b'S', &[]).expect("Sync parses");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'1');
    assert_eq!(read_ready_status(&mut stream), b'I');

    for (stmt_name, supplied, expected) in [
        ("s0", vec!["extra"], 0usize),
        ("s2", vec![], 2usize),
        ("s2", vec!["only_one"], 2usize),
        ("s2", vec!["a", "b", "c"], 2usize),
    ] {
        send_extended(
            &mut stream,
            b'B',
            &bind_body_text_params("bad_p", stmt_name, &supplied),
        )
        .expect("Bind bad count");
        send_extended(&mut stream, b'S', &[]).expect("Sync bad count");
        let (msg_type, body) = read_message(&mut stream).expect("read count mismatch error");
        assert_eq!(
            msg_type,
            b'E',
            "Bind supplying {} params for {stmt_name} (requires {expected}) must fail",
            supplied.len()
        );
        let err = String::from_utf8_lossy(&body);
        assert!(
            err.contains("08P01") && err.contains(&format!("requires {expected}")),
            "expected 08P01 param count error, got {err:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');

        send_extended(&mut stream, b'E', &execute_body("bad_p")).expect("Execute bad_p");
        send_extended(&mut stream, b'S', &[]).expect("Sync execute bad_p");
        let (etype, ebody) = read_message(&mut stream).expect("read 34000");
        assert_eq!(etype, b'E');
        assert!(
            String::from_utf8_lossy(&ebody).contains("34000"),
            "rejected Bind must not leave portal behind"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("ok_p", "s2", &["left", "right"]),
    )
    .expect("Bind ok_p");
    send_extended(&mut stream, b'E', &execute_body("ok_p")).expect("Execute ok_p");
    send_extended(&mut stream, b'S', &[]).expect("Sync ok_p");
    read_until_type(&mut stream, b'2');
    assert_eq!(
        decode_data_row(&read_until_type(&mut stream, b'D')),
        vec![Some("left".into()), Some("right".into())]
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_bind_rejects_negative_parameter_lengths_below_minus_one() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    let build_raw_single_len_bind = |portal: &str, stmt: &str, raw_len: i32| -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&1i16.to_be_bytes());
        body.extend_from_slice(&raw_len.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body
    };

    send_extended(&mut stream, b'P', &parse_body("s1", "SELECT $1", &[])).expect("Parse s1");
    send_extended(&mut stream, b'B', &build_raw_single_len_bind("", "s1", -1))
        .expect("Bind len -1");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute len -1");
    send_extended(&mut stream, b'S', &[]).expect("Sync len -1");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(
        decode_data_row(&read_until_type(&mut stream, b'D')),
        vec![None]
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    for bad_len in [-2i32, -10i32] {
        send_extended(
            &mut stream,
            b'B',
            &build_raw_single_len_bind("", "s1", bad_len),
        )
        .expect("Bind bad negative length");
        send_extended(&mut stream, b'S', &[]).expect("Sync bad negative length");
        let (etype, ebody) = read_message(&mut stream).expect("read negative length error");
        assert_eq!(etype, b'E', "length {bad_len} must fail at Bind");
        let err = String::from_utf8_lossy(&ebody);
        assert!(
            err.contains("08P01") && err.contains("invalid negative"),
            "expected 08P01 invalid negative length for {bad_len}, got {err:?}"
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let (cols, rows, _) = query_rows(&mut stream, "SELECT 1");
    assert_eq!(cols, vec![("?column?".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);
}

#[test]
fn pgwire_declared_parse_param_oids_propagate_to_select_describe_and_execute() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    // 1. Parse declares [INT4, BOOL, NUMERIC] -> Describe(S), Describe(P), and Execute
    //    must advertise [23, 16, 1700] and format text-bound values accordingly.
    send_extended(
        &mut stream,
        b'P',
        &parse_body(
            "p_typed",
            "SELECT $1 AS a, $2 AS b, $3 AS c",
            &[23, 16, 1700],
        ),
    )
    .expect("Parse p_typed");
    send_extended(&mut stream, b'D', &kind_body(b'S', "p_typed")).expect("Describe(S)");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("port_t", "p_typed", &["42", "true", "123.450"]),
    )
    .expect("Bind port_t");
    send_extended(&mut stream, b'D', &kind_body(b'P', "port_t")).expect("Describe(P)");
    send_extended(&mut stream, b'E', &execute_body("port_t")).expect("Execute port_t");
    send_extended(&mut stream, b'S', &[]).expect("Sync");

    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b't');
    let expected_cols = vec![("a".into(), 23), ("b".into(), 16), ("c".into(), 1700)];
    assert_eq!(
        decode_row_description(&read_until_type(&mut stream, b'T')),
        expected_cols
    );
    read_until_type(&mut stream, b'2');
    assert_eq!(
        decode_row_description(&read_until_type(&mut stream, b'T')),
        expected_cols
    );
    let row = decode_data_row(&read_until_type(&mut stream, b'D'));
    assert_eq!(
        row,
        vec![Some("42".into()), Some("t".into()), Some("123.450".into())]
    );
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 2. Text Bind value incompatible with Parse-declared OID 23 fails at Bind with 22P02.
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("port_bad", "p_typed", &["abc", "true", "1.0"]),
    )
    .expect("Bind invalid int text");
    send_extended(&mut stream, b'S', &[]).expect("Sync bad bind");
    let (etype, ebody) = read_message(&mut stream).expect("read bad bind err");
    assert_eq!(etype, b'E');
    assert!(
        String::from_utf8_lossy(&ebody).contains("22P02"),
        "expected 22P02 for invalid text INT4 param, got {:?}",
        String::from_utf8_lossy(&ebody)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 3. Parse-declared TEXT ($1 = OID 25) in `SELECT $1 UNION SELECT 1` fails Describe with 42804.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("p_bad_u", "SELECT $1 UNION SELECT 1", &[25]),
    )
    .expect("Parse p_bad_u");
    send_extended(&mut stream, b'D', &kind_body(b'S', "p_bad_u")).expect("Describe p_bad_u");
    send_extended(&mut stream, b'S', &[]).expect("Sync p_bad_u");
    read_until_type(&mut stream, b'1');
    let (etype, ebody) = read_message(&mut stream).expect("read 42804 err");
    assert_eq!(etype, b'E');
    assert!(
        String::from_utf8_lossy(&ebody).contains("42804"),
        "expected 42804 for TEXT vs INT4 UNION Describe, got {:?}",
        String::from_utf8_lossy(&ebody)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_extended_frames_reject_trailing_bytes_and_bad_result_format_counts() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    // Prepare a valid statement + portal to exercise every Extended Protocol frame.
    send_extended(&mut stream, b'P', &parse_body("s_ok", "SELECT 1", &[])).expect("Parse s_ok");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("p_ok", "s_ok", &[]),
    )
    .expect("Bind p_ok");
    send_extended(&mut stream, b'S', &[]).expect("Sync setup");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_ready_status(&mut stream), b'I');

    let mut parse_extra = parse_body("s_extra", "SELECT 1", &[]);
    parse_extra.push(0xFF);
    let mut bind_extra = bind_body_text_params("p_extra", "s_ok", &[]);
    bind_extra.push(0xFF);
    let mut desc_extra = kind_body(b'S', "s_ok");
    desc_extra.push(0xFF);
    let mut exec_extra = execute_body("p_ok");
    exec_extra.push(0xFF);
    let mut close_extra = kind_body(b'P', "p_ok");
    close_extra.push(0xFF);

    for (msg_type, body, label) in [
        (b'P', parse_extra, "Parse"),
        (b'B', bind_extra, "Bind"),
        (b'D', desc_extra, "Describe"),
        (b'E', exec_extra, "Execute"),
        (b'C', close_extra, "Close"),
        (b'H', vec![0xFF], "Flush"),
    ] {
        send_extended(&mut stream, msg_type, &body).expect("send trailing-byte frame");
        send_extended(&mut stream, b'S', &[]).expect("Sync after trailing bytes");
        let (etype, ebody) = read_message(&mut stream).expect("read trailing-byte error");
        assert_eq!(
            etype, b'E',
            "{label} trailing bytes must return ErrorResponse"
        );
        assert!(
            String::from_utf8_lossy(&ebody).contains("08P01"),
            "expected 08P01 for {label} trailing bytes, got {:?}",
            String::from_utf8_lossy(&ebody)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Sync with trailing bytes emits 08P01 ErrorResponse + ReadyForQuery directly.
    send_extended(&mut stream, b'S', &[0xFF]).expect("Sync with trailing byte");
    let (etype, ebody) = read_message(&mut stream).expect("read Sync trailing error");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("08P01"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Bind requesting 2 result format codes for a 1-column statement fails with 08P01.
    let mut bad_rf = Vec::new();
    bad_rf.extend_from_slice(b"p_rf\0s_ok\0");
    bad_rf.extend_from_slice(&0i16.to_be_bytes());
    bad_rf.extend_from_slice(&0i16.to_be_bytes());
    bad_rf.extend_from_slice(&2i16.to_be_bytes());
    bad_rf.extend_from_slice(&0i16.to_be_bytes());
    bad_rf.extend_from_slice(&0i16.to_be_bytes());
    send_extended(&mut stream, b'B', &bad_rf).expect("Bind bad result_formats count");
    send_extended(&mut stream, b'S', &[]).expect("Sync bad result_formats");
    let (etype, ebody) = read_message(&mut stream).expect("read bad result_formats err");
    assert_eq!(etype, b'E');
    assert!(
        String::from_utf8_lossy(&ebody).contains("08P01"),
        "expected 08P01 for bad result_formats count, got {:?}",
        String::from_utf8_lossy(&ebody)
    );
    assert_eq!(read_ready_status(&mut stream), b'I');

    let (cols, rows, _) = query_rows(&mut stream, "SELECT 1");
    assert_eq!(cols, vec![("?column?".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);
}

#[test]
fn pgwire_rejects_invalid_utf8_across_unspecified_bind_parse_and_simple_query() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    let make_single_bind = |portal: &str, stmt: &str, fmt: i16, val: &[u8]| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(portal.as_bytes());
        b.push(0);
        b.extend_from_slice(stmt.as_bytes());
        b.push(0);
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&fmt.to_be_bytes());
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&i32::try_from(val.len()).expect("len").to_be_bytes());
        b.extend_from_slice(val);
        b.extend_from_slice(&0i16.to_be_bytes());
        b
    };

    // 1. Unspecified (OID 0) text Bind parameter with invalid UTF-8 must return 22021
    //    and must not create a portal.
    send_extended(&mut stream, b'P', &parse_body("s_u0", "SELECT $1", &[])).expect("Parse s_u0");
    send_extended(
        &mut stream,
        b'B',
        &make_single_bind("p_u0", "s_u0", 0, &[0xff, 0xfe]),
    )
    .expect("Bind invalid utf8 oid 0");
    send_extended(&mut stream, b'S', &[]).expect("Sync oid 0");
    read_until_type(&mut stream, b'1');
    let (etype, ebody) = read_message(&mut stream).expect("read oid 0 utf8 error");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("22021"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    send_extended(&mut stream, b'E', &execute_body("p_u0")).expect("Execute missing p_u0");
    send_extended(&mut stream, b'S', &[]).expect("Sync missing p_u0");
    let (etype, ebody) = read_message(&mut stream).expect("read missing portal err");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("34000"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 2. Binary TEXT (OID 25) Bind with invalid UTF-8 must also return 22021.
    send_extended(&mut stream, b'P', &parse_body("s_b25", "SELECT $1", &[25])).expect("Parse b25");
    send_extended(
        &mut stream,
        b'B',
        &make_single_bind("p_b25", "s_b25", 1, &[0xff, 0xfe]),
    )
    .expect("Bind binary text invalid utf8");
    send_extended(&mut stream, b'S', &[]).expect("Sync b25");
    read_until_type(&mut stream, b'1');
    let (etype, ebody) = read_message(&mut stream).expect("read binary utf8 err");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("22021"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 3. Extended Parse with invalid UTF-8 SQL returns 22021.
    send_extended(&mut stream, b'P', b"s_bad\0SELECT '\xff'\0\0\0").expect("Parse bad utf8");
    send_extended(&mut stream, b'S', &[]).expect("Sync parse bad utf8");
    let (etype, ebody) = read_message(&mut stream).expect("read parse utf8 err");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("22021"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 4. Simple Query ('Q') rejects invalid UTF-8 (22021), missing NUL (08P01),
    //    and trailing bytes after NUL (08P01), then recovers cleanly.
    for (raw_q, expected_code) in [
        (b"SELECT '\xff'\0".as_slice(), "22021"),
        (b"SELECT 1".as_slice(), "08P01"),
        (b"SELECT 1\0\xff".as_slice(), "08P01"),
    ] {
        send_extended(&mut stream, b'Q', raw_q).expect("send raw Q");
        let (etype, ebody) = read_message(&mut stream).expect("read raw Q error");
        assert_eq!(etype, b'E');
        assert!(
            String::from_utf8_lossy(&ebody).contains(expected_code),
            "expected {expected_code}, got {:?}",
            String::from_utf8_lossy(&ebody)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let (cols, rows, _) = query_rows(&mut stream, "SELECT 1");
    assert_eq!(cols, vec![("?column?".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);
}

#[test]
fn pgwire_rejects_special_non_finite_float_and_numeric_values_deterministically() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    let make_single_bind = |stmt: &str, fmt: i16, val: &[u8]| -> Vec<u8> {
        let mut b = Vec::new();
        b.push(0);
        b.extend_from_slice(stmt.as_bytes());
        b.push(0);
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&fmt.to_be_bytes());
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&i32::try_from(val.len()).expect("len").to_be_bytes());
        b.extend_from_slice(val);
        b.extend_from_slice(&0i16.to_be_bytes());
        b
    };

    // 1. Text Bind of NaN / Infinity / -Infinity on FLOAT4, FLOAT8, NUMERIC -> 22P02.
    for (stmt_name, oid) in [("nf_f4", 700u32), ("nf_f8", 701u32), ("nf_num", 1700u32)] {
        send_extended(
            &mut stream,
            b'P',
            &parse_body(stmt_name, "SELECT $1", &[oid]),
        )
        .expect("Parse non-finite stmt");
        send_extended(&mut stream, b'S', &[]).expect("Sync parse");
        read_until_type(&mut stream, b'1');
        assert_eq!(read_ready_status(&mut stream), b'I');
        for lit in ["NaN", "Infinity", "-Infinity"] {
            send_extended(
                &mut stream,
                b'B',
                &make_single_bind(stmt_name, 0, lit.as_bytes()),
            )
            .expect("Bind text non-finite");
            send_extended(&mut stream, b'S', &[]).expect("Sync text non-finite");
            let (etype, ebody) = read_message(&mut stream).expect("read 22P02 err");
            assert_eq!(etype, b'E');
            assert!(
                String::from_utf8_lossy(&ebody).contains("22P02"),
                "expected 22P02 for oid {oid} text {lit:?}, got {:?}",
                String::from_utf8_lossy(&ebody)
            );
            assert_eq!(read_ready_status(&mut stream), b'I');
        }
    }

    // 2. Binary Bind of non-finite IEEE-754 FLOAT4 / FLOAT8 -> 22P03.
    for (stmt_name, raw_bytes) in [
        ("nf_f4", f32::NAN.to_be_bytes().as_slice()),
        ("nf_f8", f64::INFINITY.to_be_bytes().as_slice()),
        ("nf_f8", f64::NEG_INFINITY.to_be_bytes().as_slice()),
    ] {
        send_extended(
            &mut stream,
            b'B',
            &make_single_bind(stmt_name, 1, raw_bytes),
        )
        .expect("Bind binary non-finite");
        send_extended(&mut stream, b'S', &[]).expect("Sync binary non-finite");
        let (etype, ebody) = read_message(&mut stream).expect("read 22P03 err");
        assert_eq!(etype, b'E');
        assert!(String::from_utf8_lossy(&ebody).contains("22P03"));
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // 3. SetOp numeric/float coercion of 'NaN' / 'Infinity' -> 22P02 + clean recovery.
    for bad_sql in [
        "SELECT 1.5 UNION SELECT 'NaN'",
        "SELECT 1.5e0 UNION SELECT 'Infinity'",
    ] {
        send_query(&mut stream, bad_sql).expect("send non-finite union");
        let (etype, ebody) = read_message(&mut stream).expect("read union 22P02");
        assert_eq!(etype, b'E');
        assert!(String::from_utf8_lossy(&ebody).contains("22P02"));
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let (cols, rows, _) = query_rows(&mut stream, "SELECT 1");
    assert_eq!(cols, vec![("?column?".into(), 23)]);
    assert_eq!(rows, vec![vec![Some("1".into())]]);
}

#[test]
fn pgwire_sum_and_avg_reject_invalid_values_with_22p02_on_simple_and_extended() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    for setup in [
        "CREATE TABLE agg_bad (id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO agg_bad (id, v) VALUES (1, 10), (2, 'abc')",
    ] {
        send_query(&mut stream, setup).expect("send setup");
        read_until_type(&mut stream, b'C');
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Simple Query: SUM/AVG fail closed with 22P02 and zero DataRows.
    for sql in [
        "SELECT SUM(v) FROM agg_bad",
        "SELECT AVG(v) FROM agg_bad",
        "SELECT SUM(v), AVG(v), COUNT(v) FROM agg_bad",
    ] {
        send_query(&mut stream, sql).expect("send simple invalid agg");
        let (msg_type, body) = read_message(&mut stream).expect("read 22P02");
        assert_eq!(msg_type, b'E', "expected ErrorResponse for `{sql}`");
        assert!(
            String::from_utf8_lossy(&body).contains("22P02"),
            "expected SQLSTATE 22P02 for `{sql}`, got {:?}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Extended Query: Parse + Describe advertises OID 1700, Execute fails with 22P02 before DataRow.
    for (name, sql) in [
        ("bad_sum", "SELECT SUM(v) FROM agg_bad"),
        ("bad_avg", "SELECT AVG(v) FROM agg_bad"),
    ] {
        send_extended(&mut stream, b'P', &parse_body(name, sql, &[])).expect("Parse");
        send_extended(&mut stream, b'B', &bind_body_text_params("", name, &[])).expect("Bind");
        send_extended(&mut stream, b'D', &kind_body(b'P', "")).expect("Describe");
        send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
        send_extended(&mut stream, b'S', &[]).expect("Sync");
        read_until_type(&mut stream, b'1');
        read_until_type(&mut stream, b'2');
        let row_desc = read_until_type(&mut stream, b'T');
        let decoded = decode_row_description(&row_desc);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].1, 1700);
        let (msg_type, body) = read_message(&mut stream).expect("read exec 22P02");
        assert_eq!(msg_type, b'E', "expected Execute ErrorResponse for `{sql}`");
        assert!(String::from_utf8_lossy(&body).contains("22P02"));
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Connection recovers cleanly and valid COUNT / filtered SUM succeed.
    let (cols, rows, _) = query_rows(&mut stream, "SELECT COUNT(v) FROM agg_bad");
    assert_eq!(cols[0].1, 20);
    assert_eq!(rows, vec![vec![Some("2".into())]]);
    let (cols, rows, _) = query_rows(&mut stream, "SELECT SUM(v) FROM agg_bad WHERE id = 1");
    assert_eq!(cols[0].1, 1700);
    assert_eq!(rows, vec![vec![Some("10".into())]]);
}

#[test]
fn pgwire_float4_promotes_exact_f64_in_predicates_while_echoing_float4out() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    for setup in [
        "CREATE TABLE f4_cmp (id INTEGER PRIMARY KEY, f8 DOUBLE PRECISION)",
        "INSERT INTO f4_cmp (id, f8) VALUES (1, 0.1), (2, 0.10000000149011612)",
    ] {
        send_query(&mut stream, setup).expect("setup f4_cmp");
        read_until_type(&mut stream, b'C');
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    let make_f4_bind = |stmt: &str, fmt: i16, raw: &[u8]| -> Vec<u8> {
        let mut b = Vec::new();
        b.push(0);
        b.extend_from_slice(stmt.as_bytes());
        b.push(0);
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&fmt.to_be_bytes());
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&i32::try_from(raw.len()).expect("len").to_be_bytes());
        b.extend_from_slice(raw);
        b.extend_from_slice(&0i16.to_be_bytes());
        b
    };

    // Predicates comparing FLOAT8 column against FLOAT4 0.1 must match only row 2 (exact widened f32->f64).
    send_extended(
        &mut stream,
        b'P',
        &parse_body("f4_pred", "SELECT id FROM f4_cmp WHERE f8 = $1", &[700]),
    )
    .expect("Parse f4_pred");
    send_extended(&mut stream, b'S', &[]).expect("Sync");
    read_until_type(&mut stream, b'1');
    assert_eq!(read_ready_status(&mut stream), b'I');

    let bin_f32 = 0.1f32.to_be_bytes();
    for (fmt, payload) in [(0i16, b"0.1".as_slice()), (1i16, bin_f32.as_slice())] {
        send_extended(&mut stream, b'B', &make_f4_bind("f4_pred", fmt, payload)).expect("Bind");
        send_extended(&mut stream, b'E', &execute_body("")).expect("Execute");
        send_extended(&mut stream, b'S', &[]).expect("Sync");
        read_until_type(&mut stream, b'2');
        let data = read_until_type(&mut stream, b'D');
        assert_eq!(decode_data_row(&data), vec![Some("2".to_string())]);
        assert_eq!(read_command_complete(&mut stream), "SELECT 1");
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Standalone SELECT $1 with OID 700 keeps float4out text ("0.1") and OID 700.
    send_extended(
        &mut stream,
        b'P',
        &parse_body("f4_echo", "SELECT $1", &[700]),
    )
    .expect("Parse echo");
    send_extended(&mut stream, b'B', &make_f4_bind("f4_echo", 1, &bin_f32)).expect("Bind echo");
    send_extended(&mut stream, b'D', &kind_body(b'P', "")).expect("Describe echo");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Execute echo");
    send_extended(&mut stream, b'S', &[]).expect("Sync echo");
    read_until_type(&mut stream, b'1');
    read_until_type(&mut stream, b'2');
    let desc = decode_row_description(&read_until_type(&mut stream, b'T'));
    assert_eq!(desc[0].1, 700);
    let data = read_until_type(&mut stream, b'D');
    assert_eq!(decode_data_row(&data), vec![Some("0.1".to_string())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_bind_rejects_embedded_nul_and_invalid_json_jsonb_and_42883_aggregates() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    let make_bind = |stmt: &str, fmt: i16, raw: &[u8]| -> Vec<u8> {
        let mut b = Vec::new();
        b.push(0);
        b.extend_from_slice(stmt.as_bytes());
        b.push(0);
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&fmt.to_be_bytes());
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&i32::try_from(raw.len()).expect("len").to_be_bytes());
        b.extend_from_slice(raw);
        b.extend_from_slice(&0i16.to_be_bytes());
        b
    };

    for (name, oid, fmt, payload, want_code) in [
        ("nul_u", 0u32, 0i16, b"a\0b".as_slice(), "22021"),
        ("nul_t", 25u32, 0i16, b"a\0b".as_slice(), "22021"),
        ("nul_bt", 25u32, 1i16, b"a\0b".as_slice(), "22021"),
        (
            "nul_jb",
            3802u32,
            1i16,
            b"\x01{\"a\":\"\0\"}".as_slice(),
            "22021",
        ),
        ("bad_jt", 114u32, 0i16, b"{bad".as_slice(), "22P02"),
        ("bad_jbt", 3802u32, 0i16, b"[1,".as_slice(), "22P02"),
        ("bad_jb", 114u32, 1i16, b"{bad".as_slice(), "22P02"),
        ("bad_jbb", 3802u32, 1i16, b"\x01{bad".as_slice(), "22P02"),
        ("bad_uuid", 2950u32, 0i16, b"not-a-uuid".as_slice(), "22P02"),
    ] {
        send_extended(&mut stream, b'P', &parse_body(name, "SELECT $1", &[oid])).expect("Parse");
        send_extended(&mut stream, b'B', &make_bind(name, fmt, payload)).expect("Bind");
        send_extended(&mut stream, b'S', &[]).expect("Sync");
        read_until_type(&mut stream, b'1');
        let (etype, ebody) = read_message(&mut stream).expect("read bind err");
        assert_eq!(etype, b'E', "expected error for {name}");
        assert!(
            String::from_utf8_lossy(&ebody).contains(want_code),
            "expected {want_code} for {name}, got {:?}",
            String::from_utf8_lossy(&ebody)
        );
        assert_eq!(read_ready_status(&mut stream), b'I');
    }

    // Valid binary JSONB succeeds.
    send_extended(
        &mut stream,
        b'B',
        &make_bind("bad_jbb", 1, b"\x01{\"k\":1}"),
    )
    .expect("Bind valid jsonb");
    send_extended(&mut stream, b'E', &execute_body("")).expect("Exec valid jsonb");
    send_extended(&mut stream, b'S', &[]).expect("Sync valid jsonb");
    read_until_type(&mut stream, b'2');
    let data = read_until_type(&mut stream, b'D');
    assert_eq!(decode_data_row(&data), vec![Some("{\"k\":1}".to_string())]);
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Non-numeric SUM/AVG on TEXT rejects with 42883 in both Simple Query and Extended Describe.
    for setup in [
        "CREATE TABLE txt_agg (id INTEGER PRIMARY KEY, tx TEXT)",
        "INSERT INTO txt_agg (id, tx) VALUES (1, '1'), (2, '2')",
    ] {
        send_query(&mut stream, setup).expect("setup txt_agg");
        read_until_type(&mut stream, b'C');
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    for sql in ["SELECT SUM(tx) FROM txt_agg", "SELECT AVG(tx) FROM txt_agg"] {
        send_query(&mut stream, sql).expect("send 42883 simple");
        let (etype, ebody) = read_message(&mut stream).expect("read 42883");
        assert_eq!(etype, b'E');
        assert!(String::from_utf8_lossy(&ebody).contains("42883"));
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    send_extended(
        &mut stream,
        b'P',
        &parse_body("txt_sum", "SELECT SUM(tx) FROM txt_agg", &[]),
    )
    .expect("Parse txt_sum");
    send_extended(&mut stream, b'D', &kind_body(b'S', "txt_sum")).expect("Describe txt_sum");
    send_extended(&mut stream, b'S', &[]).expect("Sync txt_sum");
    read_until_type(&mut stream, b'1');
    let (etype, ebody) = read_message(&mut stream).expect("read Describe 42883");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("42883"));
    assert_eq!(read_ready_status(&mut stream), b'I');
}

#[test]
fn pgwire_enforces_connection_retained_byte_budget_and_result_byte_cap() {
    let addr = spawn_pgwire_server().expect("spawn server");
    let mut stream = connect_pgwire_with_timeout(&addr);

    // 1. Per-connection retained byte cap (64 MiB): 3 MiB parameter x 25 named portals exceeds cap with 54000.
    send_extended(&mut stream, b'P', &parse_body("big_p", "SELECT $1", &[25]))
        .expect("Parse big_p");
    send_extended(&mut stream, b'S', &[]).expect("Sync big_p");
    read_until_type(&mut stream, b'1');
    assert_eq!(read_ready_status(&mut stream), b'I');

    let big_param = "x".repeat(3 * 1024 * 1024);
    let mut rejected_at = None;
    for idx in 0..25 {
        let pname = format!("p_{idx}");
        send_extended(
            &mut stream,
            b'B',
            &bind_body_text_params(&pname, "big_p", &[big_param.as_str()]),
        )
        .expect("Bind big portal");
        send_extended(&mut stream, b'H', &[]).expect("Flush");
        let (mtype, body) = read_message(&mut stream).expect("read bind resp");

        if mtype == b'E' {
            assert!(String::from_utf8_lossy(&body).contains("54000"));
            rejected_at = Some(idx);
            break;
        }
        assert_eq!(mtype, b'2');
    }
    assert!(
        rejected_at.is_some(),
        "expected 64 MiB retained byte budget to reject excess portals with 54000"
    );

    send_extended(&mut stream, b'S', &[]).expect("Sync");
    assert_eq!(read_ready_status(&mut stream), b'I');
    // Idle Sync releases the portals. Close is idempotent and a new Bind fits.
    send_extended(&mut stream, b'C', &kind_body(b'P', "p_0")).expect("Close p_0");
    send_extended(
        &mut stream,
        b'B',
        &bind_body_text_params("p_reclaimed", "big_p", &[big_param.as_str()]),
    )
    .expect("Bind after close");
    send_extended(&mut stream, b'S', &[]).expect("Sync after close");
    read_until_type(&mut stream, b'3');
    read_until_type(&mut stream, b'2');
    assert_eq!(read_ready_status(&mut stream), b'I');

    // Close big_p to release retained bytes before testing per-result byte cap (32 MiB).
    send_extended(&mut stream, b'C', &kind_body(b'S', "big_p")).expect("Close big_p");
    send_extended(&mut stream, b'S', &[]).expect("Sync close");
    read_until_type(&mut stream, b'3');
    assert_eq!(read_ready_status(&mut stream), b'I');

    // 2. Per-result byte cap (32 MiB): 12 rows x 3 MiB = 36 MiB rejected with 54000 before DataRow.
    send_query(
        &mut stream,
        "CREATE TABLE big_res (id INTEGER PRIMARY KEY, v TEXT)",
    )
    .expect("create big_res");
    read_until_type(&mut stream, b'C');
    assert_eq!(read_ready_status(&mut stream), b'I');
    send_extended(
        &mut stream,
        b'P',
        &parse_body(
            "ins_big",
            "INSERT INTO big_res (id, v) VALUES ($1, $2)",
            &[23, 25],
        ),
    )
    .expect("Parse ins_big");
    send_extended(&mut stream, b'S', &[]).expect("Sync ins_big");
    read_until_type(&mut stream, b'1');
    assert_eq!(read_ready_status(&mut stream), b'I');
    for id in 1..=12 {
        let id_s = id.to_string();
        send_extended(
            &mut stream,
            b'B',
            &bind_body_text_params("", "ins_big", &[id_s.as_str(), big_param.as_str()]),
        )
        .expect("Bind ins_big");
        send_extended(&mut stream, b'E', &execute_body("")).expect("Exec ins_big");
        send_extended(&mut stream, b'S', &[]).expect("Sync ins_big");
        read_until_type(&mut stream, b'2');
        read_until_type(&mut stream, b'C');
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    send_query(&mut stream, "SELECT v FROM big_res").expect("send oversized select");
    let (etype, ebody) = read_message(&mut stream).expect("read 54000 result cap");
    assert_eq!(etype, b'E');
    assert!(String::from_utf8_lossy(&ebody).contains("54000"));
    assert_eq!(read_ready_status(&mut stream), b'I');

    let (_cols, limited_rows, _) = query_rows(&mut stream, "SELECT id FROM big_res LIMIT 5");
    assert_eq!(limited_rows.len(), 5);
}

#[test]
fn pgwire_portal_completion_names_and_sync() {
    let addr = spawn_pgwire_server().expect("server");
    let mut stream = connect_pgwire_with_timeout(&addr);
    send_extended(&mut stream, b'P', &parse_body("s", "SELECT 1", &[])).expect("parse");
    for name in ["", "p"] {
        send_extended(&mut stream, b'B', &bind_body_text_params(name, "s", &[])).expect("bind");
    }
    for name in ["", "", "p"] {
        send_extended(&mut stream, b'E', &execute_body(name)).expect("execute");
    }
    send_extended(&mut stream, b'B', &bind_body_text_params("p", "s", &[])).expect("duplicate");
    send_extended(&mut stream, b'S', &[]).expect("sync");
    for expected in b"122D" {
        assert_eq!(read_message(&mut stream).expect("frame").0, *expected);
    }
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    assert_eq!(read_command_complete(&mut stream), "SELECT 0");
    assert_eq!(read_message(&mut stream).expect("row").0, b'D');
    assert_eq!(read_command_complete(&mut stream), "SELECT 1");
    for code in ["42P03", "34000", "55000"] {
        if code == "34000" {
            send_extended(&mut stream, b'E', &execute_body("p")).expect("expired");
            send_extended(&mut stream, b'S', &[]).expect("sync");
        } else if code == "55000" {
            send_query(&mut stream, "CREATE TABLE once_t (id INTEGER PRIMARY KEY)")
                .expect("create");
            read_command_complete(&mut stream);
            assert_eq!(read_ready_status(&mut stream), b'I');
            send_extended(
                &mut stream,
                b'P',
                &parse_body("ins", "INSERT INTO once_t VALUES (1)", &[]),
            )
            .expect("parse");
            send_extended(&mut stream, b'B', &bind_body_text_params("i", "ins", &[]))
                .expect("bind");
            for _ in 0..2 {
                send_extended(&mut stream, b'E', &execute_body("i")).expect("execute");
            }
            send_extended(&mut stream, b'S', &[]).expect("sync");
            for expected in b"12C" {
                assert_eq!(read_message(&mut stream).expect("frame").0, *expected);
            }
        }
        let (kind, body) = read_message(&mut stream).expect("error");
        assert_eq!(kind, b'E');
        assert!(String::from_utf8_lossy(&body).contains(code));
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    assert!(
        query_rows(&mut stream, "SELECT id FROM once_t")
            .1
            .is_empty(),
        "failed implicit transaction retained an INSERT"
    );
}

#[test]
fn pgwire_compound_order_and_exact_kv_delete() {
    let addr = spawn_pgwire_server().expect("server");
    let mut stream = connect_pgwire_with_timeout(&addr);
    for (sql, expected) in [
        ("SELECT 10 AS x UNION ALL SELECT 2 ORDER BY x LIMIT 1", "2"),
        ("(SELECT 2 LIMIT 0) UNION ALL SELECT 3 ORDER BY 1", "3"),
        ("SELECT 10 UNION ALL SELECT 2 ORDER BY 1 DESC OFFSET 1", "2"),
    ] {
        assert_eq!(
            query_rows(&mut stream, sql).1,
            vec![vec![Some(expected.to_owned())]]
        );
    }
    for (sql, code) in [
        ("SELECT 1 AS x UNION SELECT 2 AS y ORDER BY y", "42703"),
        ("SELECT 1 UNION SELECT 2 ORDER BY t.id", "42P01"),
        ("DELETE WHERE key = a AND", "42601"),
    ] {
        send_query(&mut stream, sql).expect("query");
        let (kind, body) = read_message(&mut stream).expect("error");
        assert_eq!(kind, b'E');
        assert!(String::from_utf8_lossy(&body).contains(code));
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
    for (sql, tag) in [
        ("INSERT a 1", "INSERT 0 1"),
        ("INSERT ab 2", "INSERT 0 1"),
        ("DELETE WHERE key = a", "DELETE 1"),
        ("DELETE WHERE key >= b AND key >= a", "DELETE 0"),
    ] {
        send_query(&mut stream, sql).expect("query");
        assert_eq!(read_command_complete(&mut stream), tag);
        assert_eq!(read_ready_status(&mut stream), b'I');
    }
}
