"""Exercise the Linux server with 50 HTTPS and 50 TCP clients over loopback TLS."""

import concurrent.futures
import http.client
import json
import os
import pathlib
import secrets
import socket
import ssl
import subprocess
import tempfile
import threading
import time


def bound_ports(process, path):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"Server exited with {process.returncode} during startup"
            )
        for line in path.read_bytes().splitlines():
            try:
                fields = json.loads(line).get("fields", {})
            except (ValueError, AttributeError):
                continue
            if fields.get("message") == "All listeners bound":
                return tuple(
                    int(fields[key].rsplit(":", 1)[1])
                    for key in ("http_addr", "tcp_addr")
                )
        time.sleep(0.1)
    raise TimeoutError("Server did not report bound HTTPS and TCP addresses")


def exercise(root, slots, budget):
    print(f"Testing {slots} slots, {budget} MiB")
    cert = root / "cert.pem"
    key = root / "key.pem"
    openssl = (
        "openssl req -x509 -newkey rsa:2048 -nodes -keyout key.pem -out cert.pem "
        "-days 1 -subj /CN=localhost -addext subjectAltName=IP:127.0.0.1,DNS:localhost "
        "-addext basicConstraints=critical,CA:FALSE"
    )
    subprocess.run(openssl.split(), cwd=root, check=True, stderr=subprocess.PIPE)
    ctx = ssl.create_default_context(cafile=str(cert))
    target = pathlib.Path(os.getenv("CARGO_TARGET_DIR", "target")).resolve()
    binary = target / "debug" / "omnikv-server"

    admin = secrets.token_hex(32)
    config = dict(
        MAX_IN_FLIGHT_SCANS=str(slots),
        TLS_CERT_PATH=str(cert),
        TLS_KEY_PATH=str(key),
        SCAN_MEMORY_MIB=str(budget),
        RATE_LIMIT_PER_SEC="5000",
        RATE_LIMIT_BURST="5000",
        MODE="development",
        BOOTSTRAP_ADMIN_KEY=admin,
        JWT_SECRET=secrets.token_hex(32),
        HTTP_ADDR="127.0.0.1:0",
        TCP_ADDR="127.0.0.1:0",
        QUIC_ADDR="127.0.0.1:0",
        PGWIRE_ADDR="127.0.0.1:0",
        MANIFEST_PATH=str(root / "manifest.json"),
        WAL_PATH=str(root / "wal.bin"),
    )

    def request(route, data=None, token=None, raw=False):
        c = http.client.HTTPSConnection("127.0.0.1", http_port, context=ctx, timeout=12)
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        else:
            headers["x-omni-admin-key"] = admin
        try:
            payload = json.dumps(data) if data is not None else None
            c.request("POST" if payload else "GET", route, payload, headers)
            r = c.getresponse()
            if raw:
                return r.status, r.read()
            body = json.loads(r.read())
            if r.status not in (200, 201) or not body["success"]:
                raise AssertionError((route, r.status, body.get("error")))
            return body["data"]
        finally:
            c.close()

    with (root / "log").open("w") as log:
        p = subprocess.Popen(
            [binary],
            cwd=root,
            env={"OMNIKV_" + k: v for k, v in config.items()},
            stdout=log,
            stderr=log,
        )
        try:
            http_port, tcp_port = bound_ports(p, root / "log")
            for _ in range(100):
                if p.poll() is not None:
                    raise RuntimeError(f"Server exited with {p.returncode}")
                try:
                    user = dict(username="scan", role="admin", ttl_seconds=300)
                    token = request("/auth/token", user)
                    break
                except OSError:
                    time.sleep(0.1)
            else:
                raise TimeoutError()
            request("/kv", dict(key="z", value="end"), token)
            cap = 16 * 1024 * 1024
            rows = [dict(key=f"r{i:02}", value="x" * 1000000) for i in range(16)]
            rows.append(dict(key="r16", value=""))

            def encoded():
                return json.dumps(
                    dict(success=True, data=rows, error=None), separators=(",", ":")
                ).encode()

            rows[-1]["value"] = "x" * (cap - len(encoded()))
            for row in rows:
                request("/kv", row, token)
            tcp_rows = rows + [dict(key="r17", value="")]

            def wire():
                return b"18 results:\n" + b"".join(
                    ("  " + r["key"] + " = " + r["value"] + "\n").encode() for r in tcp_rows
                )

            tcp_rows[-1]["value"] = "x" * (cap - len(wire()))
            assert len(wire()) == len(encoded()) == cap
            request("/kv", tcp_rows[-1], token)

            def counts():
                status, body = request("/metrics", token=token, raw=True)
                assert status == 200, status
                return {
                    line.split()[0]: int(line.split()[1])
                    for line in body.decode().splitlines()
                    if line.startswith("omnikv_scan_")
                }

            def rss():
                proc = pathlib.Path(f"/proc/{p.pid}/status")
                return {
                    line.split(":")[0]: int(line.split()[1])
                    for line in proc.read_text().splitlines()
                    if line.startswith(("VmRSS:", "VmHWM:"))
                }

            def point():
                t = time.perf_counter()
                assert request("/kv/z", token=token)["value"] == "end"
                return (time.perf_counter() - t) * 1000

            def p99():
                return round(sorted(point() for _ in range(100))[98], 3)

            print("idle GET p99 ms", p99(), "memory KiB", rss(), flush=True)

            def connect(port):
                s = socket.socket()
                s.settimeout(15)
                s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
                s.connect(("127.0.0.1", port))
                return ctx.wrap_socket(s, server_hostname="localhost")

            def tcp():
                s = connect(tcp_port)
                f = s.makefile("rb")
                s.sendall(("AUTH " + token + "\n").encode())
                assert f.readline().startswith(b"OK: authenticated")
                return s, f

            route = "/scan?start=r00&end=r16"
            headers = {"Authorization": "Bearer " + token}
            s, f = tcp()
            s.sendall(b"SCAN r00 r17\n")
            assert f.readline() == b"18 results:\n"
            h = http.client.HTTPSConnection("127.0.0.1", http_port, context=ctx, timeout=15)
            h.sock = connect(http_port)
            h.request("GET", route, headers=headers)
            held = h.getresponse()
            assert held.status == 200 and held.length == cap, (held.status, held.length)
            assert counts()["omnikv_scan_slots"] == slots
            assert counts()["omnikv_scan_in_flight"] == 2, counts()
            assert counts()["omnikv_scan_reserved_bytes"] == 2 * cap
            assert counts()["omnikv_scan_memory_limit_bytes"] == budget * 1024**2
            print("held two TLS responses", counts(), rss(), flush=True)
            barrier = threading.Barrier(98, timeout=20)

            def probe(i):
                if i % 2:
                    conn = http.client.HTTPSConnection(
                        "127.0.0.1", http_port, context=ctx, timeout=15
                    )
                    conn.connect()
                    try:
                        barrier.wait()
                        conn.request("GET", route, headers=headers)
                        r = conn.getresponse()
                        assert r.status == 503 and r.getheader("retry-after") == "1", r.status
                        msg = json.loads(r.read())
                        assert not msg["success"] and msg["data"] is None
                    finally:
                        conn.close()
                else:
                    c, reader = tcp()
                    with c, reader:
                        barrier.wait()
                        c.sendall(b"SCAN r00 r17\nGET z\n")
                        assert reader.readline() == b"ERROR: BUSY\n"
                        assert reader.readline() == b"OK: end\n"

            with concurrent.futures.ThreadPoolExecutor(max_workers=98) as pool:
                list(pool.map(probe, range(98)))
            request("/kv", dict(key="point", value="written"), token)
            assert request("/kv/point", token=token)["value"] == "written"
            print("saturated GET p99 ms", p99(), "memory KiB", rss(), counts(), flush=True)
            for proto in ["rest", "tcp"]:
                assert counts()['omnikv_scan_rejections_total{protocol="' + proto + '"}'] == 49

            def wait(n):
                for _ in range(200):
                    current = counts()
                    if (
                        current["omnikv_scan_in_flight"] == n
                        and current["omnikv_scan_reserved_bytes"] == n * cap
                    ):
                        return
                    time.sleep(0.02)
                raise AssertionError(counts())

            held.close()
            h.close()
            wait(1)
            assert request(route + "&limit=1", token=token) == rows[:1]
            f.close()
            s.close()
            wait(0)
            status, data = request(route, token=token, raw=True)
            assert status == 200 and data == encoded()
            wait(0)
            s, f = tcp()
            with s, f:
                s.sendall(b"SCAN r00 r17\n")
                assert f.read(cap) == wire()
            wait(0)
            print(
                "disconnected each slow client, retried small and 16 MiB scans",
                counts(),
                rss(),
            )
        finally:
            p.terminate()
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O so the checks are enabled")
    for slots, budget in [(8, 112), (2, 256)]:
        with tempfile.TemporaryDirectory() as d:
            exercise(pathlib.Path(d), slots, budget)
