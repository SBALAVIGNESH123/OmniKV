# Protocol and result-size limits

OmniKV rejects oversized protocol frames and caps public result surfaces to keep
one client from forcing unbounded memory allocation or response amplification.

## REST API

| Surface | Limit |
| --- | --- |
| JSON request bodies | 1 MiB |
| `/scan` default rows | 1,000 |
| `/scan` maximum rows | 10,000 |

`GET /scan?start=a&end=z&limit=10` returns up to ten visible rows in key
order, including both endpoints. Omit `end` to scan through the last key.
A zero limit returns an empty list. Requests above the maximum return
`400 Bad Request` before the storage scan runs.

## Concurrent point reads

REST, TCP and QUIC share 32 slots per server process for queued and running
key lookups. Cancelling a request leaves its slot occupied until the blocking
job exits. Quorum checks and scans have separate limits. The lookup slot is
released before sending the reply, so it does not bound response memory.

At capacity, REST returns HTTP 503 with `Retry-After: 1`, TCP returns
`ERROR: BUSY` and QUIC returns `ERR BUSY`. Retry with the same read mode
to preserve the requested consistency.

## TCP scans

`SCAN [start [end]]` uses the same inclusive bounds. It returns up to 50
rows and checks for another visible key without reading its value. Exactly
50 matches produce `50 results:`. More matches produce `50 results (truncated):`
without counting the rest of the range.

## Scan response size

REST and TCP scans allow up to 16 MiB (16,777,216 bytes) per successful
reply. REST counts the JSON body including escaping and the response
envelope. TCP counts the header, separators and newlines. The extra
row used to detect TCP truncation contributes no bytes to the reply.

If the page would exceed the cap, the server discards it. REST returns
HTTP 422 with `success: false` and `data: null`. Lower the REST `limit`
or narrow the key range. TCP returns `ERROR: SCAN_RESPONSE_TOO_LARGE`.
Its 50-row limit is fixed, so retry with a narrower key range.
If escaping makes a single JSON row too large, fetch the key
with a point read. Upgrade older Rust clients before deploying this
change. Older versions can interpret a failed scan as an empty page.

Both protocols read a local snapshot. [Quorum scans](cluster.md#quorum-reads)
wait for the confirmed Raft index before taking that snapshot and use
the same scan limits.
The byte cap applies to one encoded response. Decoding a value and
serving concurrent requests use additional memory. Finding visible
rows may require skipping deleted or expired keys. A damaged SSTable
record can still fail a scan if the engine needs it to determine which
version of the final key is visible.

TCP gives a reply five minutes to write and flush. A timeout closes
the session. Discard incomplete replies. For a write with a missing
reply, follow the [write recovery guidance](cluster.md#tcp-write-outcomes).

## Concurrent scans

Each server shares one pool across REST `GET /scan`, `GET /quorum/scan`,
TCP `SCAN` and `QSCAN`.
Set `max_in_flight_scans` at the top level of `omnikv.toml` or override it
with `OMNIKV_MAX_IN_FLIGHT_SCANS` (1 through 65,535, default 8).
Set `scan_memory_mib` or `OMNIKV_SCAN_MEMORY_MIB` to control the shared
reservation budget (96 through 65,535 MiB, default 256). A REST request
with `limit=0` bypasses both limits.

REST validates the query and row limit before asking for quorum. A standalone
server reports quorum unavailable before checking scan capacity. A valid
zero-row quorum scan still requires confirmation. For other quorum scans
on a cluster member, REST and TCP check for a free slot and enough memory for the initial
reservation before contacting peers. The check reserves nothing. A local
scan can take the last slot while the quorum check runs, so the server
must still acquire capacity after confirmation.

Before reading rows, a scan reserves one slot and at least 96 MiB.
The defaults allow up to two scans to build replies at once and up
to eight outstanding scans in total.

| Allocation | Included | How the estimate is calculated |
| --- | ---: | --- |
| Row decoding | 60 MiB | Up to 20 MiB of encoded input, 10 MiB of decoder output and 30 MiB for UTF-8 replacement. The decoder output drops before the cache copy, which is limited to 10 MiB. |
| Reply growth | 32 MiB | The old and new buffers can overlap when growing a 16 MiB reply. |
| Merge workspace | 4 MiB | Source iterators, heap entries, saved keys, range bounds and temporary key copies. |

The server counts active and frozen memtable shards, L0 and L1 tables
and the base table on the same snapshot it scans. It reserves any extra
merge workspace in whole MiB before creating iterators. Each source
allows two maximum-size keys plus a copy of the lower bound per memtable
shard. Sparse index validation streams entries. A read buffer over 64 KiB
does not return to the pool.

When either reservation fails, the server rejects the scan immediately. REST
returns HTTP 503 with `Retry-After: 1`, `success: false` and `data: null`.
TCP returns `ERROR: BUSY` and keeps the session open. Retry with backoff
and jitter. Point reads and writes use their usual limits.

The default slot count allows up to 128 MiB of encoded replies per server.
The reservation budget estimates scan working memory. Leave extra room
for caches, indexes, allocation overhead, transport buffers and other
requests. SQL and embedded scans are outside this pool. A cancelled
request retains its reservations while its blocking worker finishes.

TCP and HTTPS scans have an absolute five-minute delivery deadline.
It starts after encoding. Reading rows and building the reply have no
five-minute time limit. Progress does not reset the timer, so even a
client that keeps reading slowly can receive an incomplete reply.

The encoded buffer stays charged at its capacity rounded up to whole MiB.
HTTP/1.1 closes the connection on expiry. Allow one extra socket handle
per HTTPS connection.
HTTP/2 releases the page on expiry and returns a stream error when flow
control allows the next body poll. Other streams can continue. At most
one copied 16 KiB frame per scan can remain in transport, charged one
additional MiB until released. Copying the final frame frees the page
and slot. The transport can hold that frame past the deadline without
keeping the page alive. Discard incomplete replies.

On `/metrics`, compare `omnikv_scan_in_flight` with `omnikv_scan_slots`
and `omnikv_scan_reserved_bytes` with `omnikv_scan_memory_limit_bytes`.
Even with free slots, a scan needs at least 96 MiB of available budget.
`omnikv_scan_rejections_total` counts capacity rejections by protocol
(`rest` or `tcp`). Check for slow clients and memory pressure before
raising the limit.

### Reproduce scan overload

On Linux with Python 3.10+ and OpenSSL, run from the repository root

```sh
cargo build --locked -p omnikv-server --bin omnikv-server
python3 scripts/scan_load.py
```

The harness uses temporary databases and certificates. Each run starts
50 HTTPS and 50 TCP clients. Two slow readers hold 16 MiB each. The
other 98 scans hit the memory limit (8 slots, 112 MiB) or the slot
limit (2 slots, 256 MiB). It checks retries, point operations and full
reservation release. RSS and point-read latency are observations.
Allocators can keep freed pages resident.

## PostgreSQL wire protocol

| Surface | Limit |
| --- | --- |
| Message body | 4 MiB |
| Default `SELECT` rows without explicit `LIMIT` | 10,000 |
| Maximum explicit `SELECT LIMIT` | 10,000 |
| Maximum `LIMIT + OFFSET` query window | 10,000 |

PGWire frame lengths below the protocol minimum or above the maximum are
rejected before allocation. Oversized `SELECT` windows return a protocol error
instead of streaming an unbounded result.

### Connection negotiation

Before the StartupMessage, libpq-based clients (psql, JDBC, psycopg2, pg8000,
node-postgres) send an SSLRequest, and optionally a GSSENCRequest, negotiation
packet. OmniKV answers each with a single byte `'N'` (no TLS/GSS upgrade on this
listener) and then continues reading the StartupMessage on the same connection,
matching PostgreSQL's plaintext fallback. Startup messages carrying any other
protocol code are rejected with SQLSTATE `08P01` (protocol violation), and
cancel-request connections for unknown backend keys are drained and closed. At
most 8 negotiation packets are accepted before the StartupMessage; further
negotiation attempts close the connection to prevent a pre-authentication spin
loop.

Negotiation depends on TLS configuration. GSSENCRequest is always answered
`'N'`. SSLRequest is answered `'S'` and the session upgrades to TLS when a
TLS identity is configured (`OMNIKV_PGWIRE_TLS=true`, the default), accepting
TLS 1.2 and 1.3 so older libpq builds connect; `sslmode=require` and
`sslmode=prefer` then get an encrypted session and the password never crosses
the wire in the clear. With TLS off, SSLRequest is answered `'N'`.

A client that skips the SSLRequest stays plaintext, which is allowed on
loopback only. On any other bind with TLS configured, the plaintext
StartupMessage is rejected with SQLSTATE `28000` ("TLS is required on this
listener; connect with sslmode=require") — private networks included, since
they are shared segments. A non-loopback bind with TLS off is refused at
startup, and `PgWireServer::validate_security_policy` fails closed the same
way. Callers can check that policy without binding.

### Extended query protocol

OmniKV implements the extended query protocol alongside the simple one, so
DBAPI drivers (psycopg2, pg8000, JDBC, Npgsql) — whose `commit()`/`rollback()`
and parameterized statements drive Parse/Bind/Execute frames — work without
configuration:

| Message | Reply | Behavior |
| --- | --- | --- |
| `Parse` ('P') | `ParseComplete` ('1') | Checks syntax and stores the statement. An unnamed Parse replaces the unnamed statement. Duplicate named statements fail with `42P05`. |
| `Bind` ('B') | `BindComplete` ('2') | Accepts text parameters and binary parameters for supported types. Results must use text format. An unnamed Bind replaces the unnamed portal. Duplicate named portals fail with `42P03`. |
| `Describe` ('D') | `ParameterDescription` ('t') for statements, then `RowDescription` ('T') or `NoData` ('n') | Reports metadata without executing the statement. |
| `Execute` ('E') | `DataRow` ('D') followed by `CommandComplete` ('C') or `PortalSuspended` ('s') | A zero fetch size requests all remaining rows. Reaching a positive fetch size suspends the portal even on an exact match. The next Execute resumes without rerunning the statement. Its completion count covers that fetch alone. |
| `Close` ('C') | `CloseComplete` ('3') | Removes a statement or portal. Bound portals survive closing the source statement. |
| `Sync` ('S') | `ReadyForQuery` | Ends the pipeline and clears the pending error state. |
| `Flush` ('H') | — | Drains the socket. |

Each connection permits 1,000 named statements and 1,000 named portals
plus one unnamed slot of each kind. All slots count toward the 64 MiB
retained data budget. Exceeding either limit returns `54000`.
The result budget is 10,000 rows and 32 MiB.

PgWire SQL statements also share a 64 MiB working budget across nested
plans. It counts estimated bytes for buffered rows, keys and samples.
Charges accumulate until the statement finishes. A small result can
still return `54000` if it requires a large sort, aggregate or join.
This estimate excludes some temporary allocations and storage caches.
It does not bound the server process's total memory.

Sequential scans read values on demand. Planning samples at most 128
rows per referenced table, with a smaller sample for small limits.
The planner uses its default row estimate when it stops sampling early.

OmniKV accepts only finite `float4` and `float8` parameters (OIDs 700 and 701).
Binding `NaN`, `Infinity` or `-Infinity` fails with `22P02` in text format
or `22P03` in binary format. PostgreSQL 16 accepts these values.

Errors inside an extended-protocol pipeline follow PostgreSQL's
skip-until-Sync rule: the ErrorResponse is sent, the transaction (if any) is
marked failed, and every subsequent Parse/Bind/Describe/Execute/Close is
skipped without execution until the next `Sync`, which answers
`ReadyForQuery` and restores normal processing. Benign warnings (COMMIT with
no open transaction, BEGIN inside one) travel as `NoticeResponse` ('N')
frames — never `ErrorResponse` — because DBAPI drivers raise on any
ErrorResponse.

Parameters bind as text **as AST data, not SQL text**: `$n` placeholders are
parsed into marker nodes and the bound bytes are substituted into the parsed
statement after parsing — a value like `x OR 1=1` compares as one plain text
value and cannot alter the statement structure. An explicitly NULL Bind
value (length -1) binds as `NULL`; a placeholder with no corresponding Bind
value is a `08P01` "no value specified for parameter $n" error — missing is
not NULL (full NULL literal support in comparisons is not implemented yet).
Parameterized statements require the SQL grammar; the legacy KV grammar
rejects them with `0A000`.

### Transactional DML inside BEGIN blocks

DML (`INSERT`/`UPDATE`/`DELETE`, and the legacy KV `SET`/`UPDATE key`/`DELETE`)
executed inside an explicit `BEGIN` block is **staged, not committed**: the
writes land in the open transaction's write set, are invisible to every
other connection until `COMMIT` applies them atomically (after SSI
conflict validation), and are discarded untouched by `ROLLBACK`.
Read-your-own-writes holds for the whole block — later statements see
earlier statements' uncommitted writes, including through the optimizer
plan path (the plan's scans read at the transaction's snapshot with its
staged writes overlaid).

DDL is transactional the same way: `CREATE TABLE` / `DROP TABLE` inside a
`BEGIN` block stage their catalog entry (and the dropped table's row
deletes) in the same write set, so `COMMIT` applies them atomically and
`ROLLBACK` undoes them — matching PostgreSQL's transactional DDL. The
creating transaction sees its own tables immediately; other connections
see them only after `COMMIT`. A table that was rolled back (dropped and
not re-created) fails later statements with `42P01`
(`undefined_table`), and a duplicate `CREATE TABLE` fails with `42P07`,
both the same states PostgreSQL reports.

Conflict detection is serializable (SSI) across connections: every
statement's reads — point lookups, table scans, the catalog lookups
behind table resolution, and the legacy KV range selects — become read
dependencies of the open transaction, and range reads act as predicate
locks. A `COMMIT` whose reads were invalidated by a concurrently
committed write aborts with `40001` (`serialization_failure`), which is
also what stops a phantom insert from surviving a concurrent
`DROP TABLE`. One transaction manager is shared by all connections, so
conflicts are detected between connections, not just within one.

## QUIC binary protocol

The QUIC server currently reads at most one 64 KiB request frame per bidirectional
stream. Larger request-body and response-budget configuration should be handled
under the runtime configuration hardening track.
