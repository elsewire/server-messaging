# Elsewire Messaging

Messaging stores direct messages and per-account event streams in PostgreSQL for a single Elsewire 0.3.0 instance. File contents live in a private S3-compatible bucket. The operator can read messages, usernames and attachments.

Messaging trusts participant IDs from [Core](https://github.com/elsewire/server-core) over mutual TLS at `POST /v1`. Issue client certificates only to Core. Messaging receives no session tokens.

## Delivery contract

A text send contains an instance-qualified recipient, 1–4,096 UTF-8 bytes of nonblank text without NUL characters and a 16-byte request ID. An attachment can have an empty caption. Self-sends and remote recipients are rejected. Text and file sends share the same request IDs per sender. Identical retries return the original message ID. Reusing the key with a different recipient or body fails.

A single SQL statement writes a new message and both inbox events. Acceptance follows commit. Writers lock the affected inboxes in numeric order before assigning cursors. This prevents a catch-up page from skipping a concurrent commit. Catch-up returns up to 100 events, default 50. Apply events by message ID and advance the cursor in the same client transaction.

Only the recipient can confirm delivery. Its first confirmation adds a delivery event to the sender's stream. Retries have no further effect. A replay may already reflect delivery. A delivery confirmation does not indicate that the message was read.

## File transfers

[Upload and download](https://github.com/elsewire/protocol#attachments) use 256 KiB chunks. The first upload chunk reserves the declared size against the sender's quota under the same lock as ordinary sends. Each chunk's digest is committed before the object write so timed-out writes are safe to retry. Network I/O holds no database locks. Only the final chunk can publish the message, after verification of the full SHA-256 digest.

New sessions receive attachment metadata through catch-up. A delivery confirmation does not imply a download. Only the sender and recipient can request the file through the API. Messaging checks access against the accepted message before fetching each object and verifies the chunk digest on read. Other accounts receive `not_found`.

Incomplete transfers expire after 24 hours of inactivity. Messaging checks for them every minute. It removes up to 1,000 objects per S3 batch, falls back to individual deletes and queues failed attempts behind other expired transfers. The sender's reserved byte count decreases only after all objects are removed. Completed uploads remain charged to the sender. A storage outage returns `unavailable`. Retry with the same bytes and request ID.

## Build and test

Check out [server-core](https://github.com/elsewire/server-core) and [protocol](https://github.com/elsewire/protocol) alongside this repository at the same version. Use Rust 1.100.1 with Clippy, a C compiler and `protoc` 3.21.12.

```sh
cargo build --locked
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The database test covers the 0.1.0 upgrade, concurrent retries, conflicts, reconnects, cursor ordering, quota, expiration and third-party denial. It uses an in-memory object store. Exercise a real S3 backend with Standalone. Use a fresh disposable PostgreSQL database on a local socket. The example assumes the current PostgreSQL role and the default socket directory.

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
| `EW_S3_ENDPOINT` | Path-style S3 origin. Use HTTPS outside isolated development networks |
| `EW_S3_REGION` | Signing region, default `us-east-1` |
| `EW_S3_BUCKET` | Existing private bucket dedicated to this Messaging database |
| `EW_S3_ACCESS_KEY_FILE`, `EW_S3_SECRET_KEY_FILE` | Files containing service credentials for reading, writing and deleting objects under `media/v1/` |
| `EW_MEDIA_FILE_BYTES` | Maximum file size, default 2,000,000,000 bytes. Can be lowered |
| `EW_MEDIA_QUOTA_BYTES` | Per-sender storage limit, default 50,000,000,000 bytes. Can be lowered |
| `EW_CA_FILE` | PEM CA dedicated to Core client certificates |
| `EW_CERT_FILE`, `EW_KEY_FILE` | Server certificate chain and private key in PEM format |
| `EW_BIND`, `EW_ADMIN_BIND` | Private mTLS and HTTP admin listeners, default `127.0.0.1:8080` and `127.0.0.1:9090` |

Use an isolated local database connection or verified TLS. When moving the service, keep the same instance name, database and bucket. Update Core's `EW_MESSAGING_URL` to match the server certificate.

### Upgrade from 0.2.0

Keep the existing bucket and database. Follow the [Standalone upgrade guide](https://github.com/elsewire/standalone/tree/v0.3.0#upgrade-from-020) to migrate Identity before resuming clients.

### Upgrade from 0.1.0

Stop older Messaging processes and back up the database and instance state before upgrading. Configure the private bucket before starting 0.2.0. Startup applies the [media migration](migrations/0002_media.sql) under a database lock and preserves text messages and cursors. Older binaries refuse the upgraded schema. Restore a consistent backup to roll back. From 0.2.0 onward, back up PostgreSQL and the bucket together. See the [Standalone upgrade guide](https://github.com/elsewire/standalone/tree/v0.2.0#upgrade-from-010) for the full sequence and client requirements.

### Health and metrics

The private admin listener exposes `GET /healthz` for database connectivity. Verify object storage separately with an authenticated upload and download. `GET /metrics` counts accepted sends, retries and first delivery confirmations. Divide the increase in acceptance microseconds by newly accepted sends for mean write latency. Divide the increase in delivery milliseconds by new confirmations for mean delivery delay. Offline time is included. If confirmations stall, check recipient catch-up and database connectivity before resending.

## Contributing

Open a focused pull request with the checks you ran. Run the database test for changes to delivery, concurrency or persistence.

For vulnerabilities, use **Security → Report a vulnerability** on GitHub if available. Otherwise, request a private contact from the maintainers without disclosing details publicly.

## License

Code uses [AGPL-3.0-only](LICENSE). Documentation uses [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Elsewire branding is reserved.
