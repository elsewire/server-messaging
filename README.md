# Elsewire Messaging

Messaging stores direct messages, inbox events, private groups, channels and Secret Chat envelopes in PostgreSQL for a single Elsewire 1.0.0 instance. File contents live in a private S3-compatible bucket. The operator can read cloud messages, usernames and attachments.

Messaging trusts participant IDs from [Core](https://github.com/elsewire/server-core/tree/v1.0.0) over mutual TLS at `POST /v1`. Issue client certificates only to Core. Messaging receives no session tokens.

[Voice calls](https://github.com/elsewire/server-core/tree/v1.0.0#voice-relay) stay outside Messaging. Core holds signaling and relayed audio packets in memory. Calls create no envelope rows, inbox events, delivery receipts or objects in the bucket.

## Delivery contract

A cloud text send contains an instance-qualified recipient, 1–4,096 UTF-8 bytes of nonblank text without NUL characters and a 16-byte request ID. An attachment can have an empty caption. Self-sends and remote recipients are rejected. Text and file sends share the same request IDs per sender. Identical retries return the original message ID. Reusing the key with a different recipient or body fails.

A single SQL statement writes a new message and both inbox events. Acceptance follows commit. Writers lock the affected inboxes in numeric order before assigning cursors. This prevents a catch-up page from skipping a concurrent commit. Catch-up returns up to 100 events, default 50. Apply events by message ID and advance the cursor in the same client transaction.

PostgreSQL limits each service statement to four seconds, including reads such as catch-up. Direct inbox writes, upload reservations, delivery receipts and bot confirmations lower that limit to two seconds after transaction setup. Shorter operator limits still apply. Connection acquisition has a separate four-second deadline. Migrations use the operator's original statement timeout.

If a database timeout returns `unavailable`, retry a send with the original request ID and content. For a failed catch-up, retry from the last saved cursor.

Only the recipient can confirm delivery. Its first confirmation adds a delivery event to the sender's stream. Retries have no further effect. A replay may already reflect delivery. A delivery confirmation does not indicate that the message was read.

## Bot delivery

Core calls `POST /internal/bot` over mutual TLS with verified local profiles. Each incoming direct cloud text to a bot creates the message, both inbox events and one update in the same transaction. The first message permits replies to that sender from that bot. Files, outgoing replies and receipts never enter the feed. Acknowledging an update keeps both the contact permission and history.

[Poll and retry rules](https://github.com/elsewire/standalone/blob/v1.0.0/BOTS.md#receive-and-reply) apply across all consumers of a bot. Update IDs are increasing message IDs with possible gaps. A positive offset confirms existing updates below it under the inbox lock. Polls skip that lock and write nothing if the confirmed cursor already covers every ID below the offset. Confirmation commits before fetching the next page, even if the read later fails. A zero offset reads up to 100 unconfirmed updates without writing. Polls generate no delivery receipts. Core handles waits between reads.

## Secret Chats

[Secret Chat envelopes](https://github.com/elsewire/protocol/tree/v0.7.0#secret-chats) use a separate table and cursor. Core supplies the authenticated account and a mailbox specific to the login. Polls match both fields and return at most 50 envelopes, oldest first. Pages can be shorter to stay within 512 KiB. Follow `more` until it is false.

Sending locks the recipient inbox until commit so concurrent sends cannot leave gaps behind a committed cursor. An identical retry from the same account and mailbox succeeds without adding a row. Changing the recipient, mailbox or ciphertext while reusing that request ID returns `conflict`.

Secret Chat sends cap each database statement after transaction start at two seconds and preserve shorter operator timeouts. If a lock wait times out, the service returns `unavailable`. Retry from the same login with the original request ID and ciphertext. Keep database parameter values out of logs, including on errors.

Envelope IDs come from an instance-wide sequence. Already visible retries skip allocation. Concurrent conflicts and rollbacks can still leave gaps. Treat IDs as cursors only. Differences between IDs can reveal activity elsewhere on the instance.

Clients encrypt and authenticate the contents. The service sees participant IDs, mailbox addresses, request IDs, envelope sizes and traffic timing. It accepts opaque data for any correctly sized mailbox on a valid peer account, including an expired address. Acceptance confirms storage only. Server-side revocation or expiry blocks new authorizations for that login. Envelopes remain in PostgreSQL and backups. This preview has no automatic expiry or envelope storage quota.

## Groups and channels

Each room has one permanent owner. The creator becomes the owner. An account can belong to 64 rooms, including those it owns. A room holds up to 64 accounts. Only local accounts can join.

| Role | Post in a group | Post in a channel | Delete posts | Manage members |
| --- | --- | --- | --- | --- |
| Owner | Yes | Yes | Any | Add members, promote, demote and remove |
| Admin | Yes | Yes | Own posts and posts by accounts currently ranked Member | Remove accounts ranked Member |
| Member | Yes | No | Own posts | None |

Owners add accounts as members before promoting them. Membership takes effect without an invitation prompt. Owners can add former members again. Members and admins can leave by targeting their own account with `SetMember` and role `REMOVED`. Owners cannot leave. All other changes to one's own role are invalid.

List and leave return active rooms by descending room ID. Open and other successful changes return the active roster and the latest 64 visible posts in ascending ID order. Usernames are snapshots taken when membership is set or a post is accepted. Use account IDs for moderation. Refresh the room to see changes. Room actions produce no direct inbox events or receipts.

New members can read recent history. Removal blocks future access from every session of the removed account. Previous posts remain visible unless deleted. Removal and deletion cannot retract copies already received. The operator can read room data.

Titles allow 1–128 UTF-8 bytes after trimming. Posts allow 1–4,096 UTF-8 bytes. Both reject blank values and NUL characters. Create and post each use a separate 16-byte request ID per actor. Retry a lost reply with the same ID and payload to receive a fresh snapshot, subject to current permissions. Changed requests return `conflict`. Deletion clears the post body and keeps its ID, author, timestamp, request ID and SHA-256 digest so retries cannot recreate it.

## File transfers

[Upload and download](https://github.com/elsewire/protocol/tree/v0.7.0#attachments) use 256 KiB chunks. The first upload chunk reserves the declared size against the sender's quota under the same lock as ordinary sends. Each chunk's digest is committed before the object write so timed-out writes are safe to retry. Network I/O holds no database locks. Only the final chunk can publish the message, after verification of the full SHA-256 digest.

New sessions receive attachment metadata through catch-up. A delivery confirmation does not imply a download. Only the sender and recipient can request the file through the API. Messaging checks access against the accepted message before fetching each object and verifies the chunk digest on read. Other accounts receive `not_found`.

Incomplete transfers expire after 24 hours of inactivity. Messaging checks for them every minute. It removes up to 1,000 objects per S3 batch, falls back to individual deletes and queues failed attempts behind other expired transfers. The sender's reserved byte count decreases only after all objects are removed. Completed uploads remain charged to the sender. A storage outage returns `unavailable`. Retry with the same bytes and request ID.

## Build and test

Check out [server-core v1.0.0](https://github.com/elsewire/server-core/tree/v1.0.0) and [protocol v0.7.0](https://github.com/elsewire/protocol/tree/v0.7.0) alongside this repository. Use Rust 1.100.1 with Clippy, a C compiler and `protoc` 3.21.12.

```sh
cargo build --locked
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The database test covers upgrades through schema 5, bot contact checks, update confirmations, mailbox isolation, retry conflicts, reconnects, cursor ordering, quota, expiration, room permissions and concurrent membership changes. It uses an in-memory object store. Set `EW_BOT_LOAD=1` for 8,192 messages spread across 32 bots and another 8,192 for one bot. Add `--nocapture` after `--ignored` to print timing samples. Exercise a real S3 backend with Standalone. Use a fresh disposable PostgreSQL database on a local socket. The example assumes the current PostgreSQL role and the default socket directory.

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

The PostgreSQL 18.7 suite passed with `READ COMMITTED`, `REPEATABLE READ` and `SERIALIZABLE` database defaults. [Delivery regressions](src/tests.rs) check that a text send blocked behind an upload with the same key returns a conflict and a timed-out catch-up can replay the same page. [Bot regressions](src/tests/bots.rs) cover blocked and repeated confirmations, a page read failing after confirmation and retries at the last usable update ID.

## Configure Messaging

Use [Standalone](https://github.com/elsewire/standalone/tree/v1.0.0) for the local demo. To run separately, set these variables and run `cargo run --locked`.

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

Messaging sets `READ COMMITTED` on each service connection before migration. Inbox transactions also request it explicitly so a writer can see reservations committed while it waited for a lock. Host, database and role defaults remain unchanged.

### Upgrade to 1.0.0

From 0.9.0, [upgrade all three services together](https://github.com/elsewire/standalone/tree/v1.0.0#upgrade-to-100). Keep Messaging schema 5 and Identity schema 3.

### Upgrade to 0.9.0

From 0.8.0, keep Messaging schema 5 and Identity schema 3. Back up the stack and [switch the three servers and recreate the gateway](https://github.com/elsewire/standalone/tree/v0.9.0#upgrade-to-090).

### Upgrade to 0.8.0

From 0.7.0, verify a consistent backup and [migrate the full stack](https://github.com/elsewire/standalone/tree/v0.8.0#upgrade-to-080) during downtime. The [schema 5 migration](migrations/0005_bots.sql) adds an empty feed, contact index and confirmation table. No history is imported. Identity moves to schema 3. Mixed service versions can miss bot updates. Restoring an older release requires restoring the matching data.

### Upgrade to 0.7.0

From 0.6.0, keep Messaging schema 4 and Identity schema 2. Back up the stack and follow the [Standalone binary switch](https://github.com/elsewire/standalone/tree/v0.7.0#upgrade-to-070). For older deployments, complete the applicable migrations below first.

### Upgrade to 0.6.0

The 0.4.0 and 0.5.0 stacks both use Messaging schema 3. Follow the [Standalone migration steps](https://github.com/elsewire/standalone/tree/v0.6.0#upgrade-to-060). Do not use `upgrade.py` for this change.

Stop writers and back up both databases, the bucket and instance state together. Install the matching 0.6.0 services. On startup Messaging applies the [envelope migration](migrations/0004_secret.sql) under the schema lock. Schema 4 adds a table and indexes while preserving room data, cloud history, cursors and uploads. Identity remains at schema 2. Earlier Messaging binaries refuse schema 4. Rolling back requires a consistent backup and loses writes made since that backup.

### Upgrade from 0.3.0

Follow the [Standalone upgrade guide](https://github.com/elsewire/standalone/tree/v0.4.0#upgrade-from-030). Stop all writers and back up PostgreSQL and the entire instance state, including the bucket and Identity key, together. Startup applies the [room migration](migrations/0003_rooms.sql) under the schema lock. Schema 3 adds room tables and indexes without changing direct messages, inbox events or uploads. Earlier binaries refuse schema 3. Restore a consistent backup to roll back.

### Upgrade from 0.2.0

Keep the existing bucket and database. Follow the [Standalone upgrade guide](https://github.com/elsewire/standalone/tree/v0.3.0#upgrade-from-020) to migrate Identity before resuming clients.

### Upgrade from 0.1.0

Stop older Messaging processes and back up the database and instance state before upgrading. Configure the private bucket before starting 0.2.0. Startup applies the [media migration](migrations/0002_media.sql) under a database lock and preserves text messages and cursors. Older binaries refuse the upgraded schema. Restore a consistent backup to roll back. From 0.2.0 onward, back up PostgreSQL and the bucket together. See the [Standalone upgrade guide](https://github.com/elsewire/standalone/tree/v0.2.0#upgrade-from-010) for the full sequence and client requirements.

### Health and metrics

The private admin listener exposes `GET /healthz` for database connectivity. Verify object storage separately with an authenticated upload and download. `GET /metrics` counts accepted cloud direct sends, retries and first delivery confirmations. Divide the increase in acceptance microseconds by newly accepted sends for mean write latency. Divide the increase in delivery milliseconds by new confirmations for mean delivery delay. Offline time is included. If confirmations stall, check recipient catch-up and database connectivity before resending.

## Contributing

Open a focused pull request with the checks you ran. Run the database test for changes to delivery, concurrency or persistence.

[Report vulnerabilities privately](https://github.com/elsewire/.github/security/advisories/new). Keep sensitive details out of public issues.

## License

Elsewire is a project by **Zero HQ**. Code uses [AGPL-3.0-only](LICENSE). Documentation uses [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Elsewire branding is reserved.
