# API and client compatibility

This page defines the public contracts OmniKV intends to keep stable while the
project is in beta. The goal is practical compatibility: application code should
not break silently when REST responses, PgWire behavior, or the Rust client are
changed.

OmniKV is still beta software. Breaking changes can happen, but they must be
intentional, documented, and covered by migration notes.

## Compatibility matrix

| Surface | Status | Compatibility contract | CI coverage |
| --- | --- | --- | --- |
| Embedded Rust API (`omni_engine`) | Beta | Public exported types and core storage operations should change only with release notes. | Workspace build, clippy, storage, durability, SQL, transaction, and ops tests. |
| REST API | Beta | JSON envelopes use `success`, `data`, and `error`. Stable error strings are used for auth, scan limits, and sanitized storage failures. | `cargo test -p omnikv-server rest_contract -- --test-threads=1` |
| PgWire protocol | Beta subset | Startup, query result frames, command-complete tags, ReadyForQuery state bytes, SQLSTATE error fields, and result-size limits are tested. | `cargo test -p omnikv-engine pgwire_contract --lib -- --test-threads=1` |
| Rust REST client (`omni-client`) | Beta | The client must continue to deserialize stable REST envelopes, map missing keys to `Ok(None)`, and preserve API error codes. | `cargo test -p omni-client client_contract -- --test-threads=1` |
| Python embedded bridge (`omnikv`) | Beta | The PyO3 bridge must keep the SketchLog-compatible `open_embedded`, `EmbeddedOmniKv.open/open_dir`, `put`, `get`, `delete`, `scan_prefix`, `sync`, `close`, and `stats` contract. | `python -m pytest bindings/python/tests` after installing `./bindings/python`. |
| Go client | Not official yet | No compatibility promise until a package is added to this repository and CI. | Not applicable. |

## REST response envelope

REST JSON responses use the same top-level shape for success and error cases:

```json
{
  "success": true,
  "data": {},
  "error": null
}
```

Error responses keep `success: false`, `data: null`, and a client-readable
`error` string:

```json
{
  "success": false,
  "data": null,
  "error": "missing bearer token"
}
```

Internal storage and I/O details must not be exposed directly through the REST
API. Storage failures are mapped to stable client-facing codes such as
`NOT_FOUND`, `BATCH_TOO_LARGE`, `VALUE_TOO_LARGE`, `UNSUPPORTED_VERSION`, or
`STORAGE_ERROR`.

## REST writes

`POST /batch` validates the entire batch before submitting a write. A missing
or null `set` value returns HTTP 400 with `MISSING_VALUE`. An empty string is
valid. A key longer than 65,535 bytes returns `KEY_TOO_LARGE`. Exceeding the
engine's limit of 10,000 staged operations returns `BATCH_TOO_LARGE`. A
validation failure leaves every key unchanged.

The Rust client requires `201 Created` for `POST /kv` and `200 OK` for
`POST /batch` and `DELETE /kv/:key`. Each reply must indicate success, include
`data.seq` and contain no error. Mutations require a positive sequence number.
Only an empty batch can return zero, since Raft skips the log entry when
there are no operations. The client preserves server errors such as `NOT_LEADER`.

Configure the server's base URL at its final destination, for example
`https://db.example.com`. The client appends the operation path, such as
`/kv` or `/batch`, and disables redirects and automatic retries for writes.
If a reply is lost or malformed, the write may still have committed.
Reconcile the outcome before resubmitting the write. A blind retry could
overwrite a later update.

Pass raw keys to Rust `get` and `delete`. The client encodes each key as one
URL path segment. It rejects empty keys, `.`, `..` and keys containing a tab,
carriage return or newline on these routes. Use a batch for deletes that
cannot be addressed by path.

## PgWire compatibility

OmniKV implements a focused PostgreSQL wire-protocol subset. The current
compatibility contract covers:

- cleartext password authentication controlled by `OMNI_PGWIRE_PASSWORD`;
- `ReadyForQuery` status bytes `I`, `T`, and `E`;
- SQLSTATE-bearing error frames;
- command-complete tags such as `SELECT n`, `INSERT 0 1`, `UPDATE n`, and
  `DELETE n`;
- bounded result windows for both legacy query parsing and SQL v3 parsing.

Full PostgreSQL dialect compatibility is not a current goal. See
[SQL support matrix](sql-support.md) for the supported SQL subset.

## Breaking-change policy

Any change that alters one of these public contracts must include:

1. a versioned migration note in the pull request or release notes;
2. updated documentation on this page or the linked protocol page;
3. updated contract tests or explicitly removed contract tests with rationale;
4. a clear client impact statement.

Examples of breaking changes include renaming REST response fields, changing
stable error codes/messages, changing PgWire SQLSTATEs for common errors,
removing a Rust client method, or changing the behavior of missing-key reads.

## Adding a new official client

A new official client is not considered supported until it has:

- source code in this repository;
- a documented compatibility status in the matrix above;
- smoke tests in CI;
- examples covering auth, get, set, scan, and error handling.
