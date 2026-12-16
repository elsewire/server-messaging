# Elsewire Messaging

**Awakening 0.1.0** · Early release for a single Elsewire instance.

Messaging stores direct cloud text and per-account event streams in PostgreSQL. Messaging trusts participant IDs from Core over mutual TLS at `POST /v1`. Issue client certificates only to Core. This service holds plaintext message content and username snapshots. It receives no session tokens.

## Delivery contract

A send contains an instance-qualified recipient, 1–4,096 UTF-8 bytes of nonblank text without NUL characters and a 16-byte request ID. Self-sends and remote recipients are rejected. The sender and request ID uniquely identify a send. Identical retries return its original message ID. Reusing the key with a different recipient or body fails.

A single SQL statement writes a new message and both inbox events. Acceptance follows commit. Writers lock the affected inboxes in numeric order before assigning cursors. This prevents a catch-up page from skipping a concurrent commit. Catch-up returns up to 100 events, default 50. Apply events by message ID and advance the cursor in the same client transaction.

Only the recipient can confirm delivery. Its first confirmation adds a delivery event to the sender's stream. Retries have no further effect. A replay may already reflect delivery. A delivery confirmation does not indicate that the message was read.

## Build and test

Check out [server-core](https://github.com/elsewire/server-core) and [protocol](https://github.com/elsewire/protocol) alongside this repository at the same version. Use Rust 1.100.1 with Clippy, a C compiler and `protoc` 3.21.12.

```sh
cargo build --locked
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The database test covers concurrent retries, conflicts, reconnects, cursor ordering and third-party denial. Use a fresh disposable PostgreSQL database on a local socket. The example assumes the current PostgreSQL role and the default socket directory.

```sh
(
  set -e
  unset DATABASE_URL_FILE
  db="messaging_test_$$"
  createdb "$db"
  trap 'dropdb "$db"' EXIT
  EW_TEST_DATABASE=disposable DATABASE_URL="postgres:///$db" cargo test --locked -- --ignored
)
```

## Configure Messaging

Use [Standalone](https://github.com/elsewire/standalone) for the local demo. To run separately, set these variables and run `cargo run --locked`.

| Variable | Purpose |
| --- | --- |
| `EW_INSTANCE` | Stable instance name shared with Identity |
| `DATABASE_URL_FILE` | File containing a dedicated PostgreSQL database URL. Falls back to `DATABASE_URL` when unset |
| `EW_CA_FILE` | PEM CA dedicated to Core client certificates |
| `EW_CERT_FILE`, `EW_KEY_FILE` | Server certificate chain and private key in PEM format |
| `EW_BIND`, `EW_ADMIN_BIND` | Private mTLS and HTTP admin listeners, default `127.0.0.1:8080` and `127.0.0.1:9090` |

The first start applies the schema under a database lock. Use an isolated local database connection or verified TLS. Keep the instance name and database stable when moving this service. Update Core's `EW_MESSAGING_URL` to match the server certificate. No client configuration changes are required.

The private admin listener exposes `GET /healthz` for database connectivity. `GET /metrics` counts accepted sends, retries and first delivery confirmations. Divide the increase in acceptance microseconds by newly accepted sends for mean write latency. Divide the increase in delivery milliseconds by new confirmations for mean delivery delay. Offline time is included. If confirmations stall, check recipient catch-up and database connectivity before resending.

## Contributing

Open a focused pull request with the checks you ran. Run the database test for changes to delivery, concurrency or persistence.

For vulnerabilities, use **Security → Report a vulnerability** on GitHub if available. Otherwise, request a private contact from the maintainers without disclosing details publicly.

## License

Code uses [AGPL-3.0-only](LICENSE). Documentation uses [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Elsewire branding is reserved.
