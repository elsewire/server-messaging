//! Durable direct messages, inbox streams and private rooms.
use axum::{Router, body::Bytes, extract::State, response::Response, routing::post};
use elsewire_protocol::{
    self as api, AccountId, Batch, Empty, Event, request::Op, response::Result as Outcome,
};
use prost::Message as _;
use server_runtime::{
    Fault, Forward, Parties, Reply, database_with_migrations, reply, serve_private, setting,
};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::{
    io,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

mod bot;
mod media;
mod rooms;
mod secret;

static ACCEPTED: AtomicU64 = AtomicU64::new(0);
static RETRIES: AtomicU64 = AtomicU64::new(0);
static DELIVERED: AtomicU64 = AtomicU64::new(0);
static LATENCY: AtomicU64 = AtomicU64::new(0);
static ACCEPT_LATENCY: AtomicU64 = AtomicU64::new(0);

fn metrics() -> String {
    format!(
        "elsewire_messages_accepted_total {}\nelsewire_messages_retried_total {}\nelsewire_messages_delivered_total {}\nelsewire_delivery_milliseconds_total {}\nelsewire_acceptance_microseconds_total {}\n",
        ACCEPTED.load(Relaxed),
        RETRIES.load(Relaxed),
        DELIVERED.load(Relaxed),
        LATENCY.load(Relaxed),
        ACCEPT_LATENCY.load(Relaxed)
    )
}

#[derive(Clone)]
struct Store {
    pool: PgPool,
    instance: String,
    media: media::Media,
}

fn positive(id: u64) -> Result<i64, Fault> {
    i64::try_from(id)
        .ok()
        .filter(|x| *x > 0)
        .ok_or(Fault::Invalid)
}

// Each query after an inbox or room lock must see the preceding writer's
// commit. A repeatable snapshot can miss a reservation or a member removal.
const BEGIN_READ_COMMITTED: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

// Dropping the request future cannot interrupt a backend waiting for a lock.
// Keep tighter operator limits and reset the local setting at transaction end.
async fn bound_statements(tx: &mut Transaction<'_, Postgres>) -> Result<(), Fault> {
    sqlx::query(
        "SELECT set_config('statement_timeout', '2s', true)
         WHERE current_setting('statement_timeout')::interval
               NOT BETWEEN interval '1 ms' AND interval '2 s'",
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

// A sequence alone can expose a later commit before an earlier cursor.
// Lock every affected inbox in numeric order before allocating any cursor.
async fn lock_inbox(tx: &mut Transaction<'_, Postgres>, id: i64) -> Result<(), Fault> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BotRole {
    Neither,
    Sender,
    Recipient,
}

struct Direct {
    sender: i64,
    target: i64,
    bot: BotRole,
    from: String,
    to: String,
    send: api::Send,
}

async fn lock_pair(
    tx: &mut Transaction<'_, Postgres>,
    sender: i64,
    target: i64,
) -> Result<(), Fault> {
    bound_statements(tx).await?;
    // The second lock consumes the first lock's row, forcing a consistent
    // acquisition order even when two peers send in opposite directions.
    sqlx::query(
        "WITH lower_inbox AS MATERIALIZED (SELECT pg_advisory_xact_lock($1))
         SELECT pg_advisory_xact_lock($2) FROM lower_inbox",
    )
    .bind(sender.min(target))
    .bind(sender.max(target))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl Store {
    fn local_id(&self, account: Option<&AccountId>) -> Result<i64, Fault> {
        positive(
            account
                .filter(|a| a.instance == self.instance)
                .ok_or(Fault::Invalid)?
                .id,
        )
    }

    fn message(&self, row: &PgRow) -> Result<api::Message, Fault> {
        let address = |id: i64| {
            Some(AccountId {
                instance: self.instance.clone(),
                id: id as u64,
            })
        };
        Ok(api::Message {
            message_id: row.try_get::<i64, _>("id")? as u64,
            sender: address(row.try_get("sender")?),
            recipient: address(row.try_get("recipient")?),
            sender_username: row.try_get("sender_username")?,
            recipient_username: row.try_get("recipient_username")?,
            request_id: row.try_get("request_id")?,
            text: row.try_get("body")?,
            accepted_at_ms: row.try_get("accepted_ms")?,
            delivered: row.try_get("delivered")?,
            attachment: row
                .try_get::<Option<&[u8]>, _>("attachment")?
                .map(api::Attachment::decode)
                .transpose()
                .map_err(|_| Fault::Unavailable)?,
        })
    }

    async fn dispatch(&self, envelope: Forward) -> Reply {
        let request = envelope.request.ok_or(Fault::Invalid)?;
        if request.version != 1 || !request.token.is_empty() {
            return Err(Fault::Invalid);
        }
        let Parties {
            actor,
            recipient,
            recipient_is_bot,
            error,
        } = envelope.parties.ok_or(Fault::Unauthenticated)?;
        if error.is_some() {
            return Err(Fault::Unauthenticated);
        }
        let actor = actor.ok_or(Fault::Unauthenticated)?;
        let sender = self.local_id(actor.account.as_ref())?;
        if recipient_is_bot && !matches!(request.op, Some(Op::Send(_))) {
            return Err(Fault::Forbidden);
        }
        match request.op {
            Some(Op::Secret(input)) => self.secret(sender, recipient, input).await,
            Some(Op::Community(input)) => {
                self.community(sender, actor.username, recipient, input)
                    .await
            }
            Some(Op::Send(send)) => {
                let peer = recipient.ok_or(Fault::NotFound)?;
                let bot = if recipient_is_bot {
                    BotRole::Recipient
                } else {
                    BotRole::Neither
                };
                self.send_text(sender, actor.username, peer, send, bot)
                    .await
                    .map(Outcome::Accepted)
            }
            Some(Op::Upload(upload)) => {
                let peer = recipient.ok_or(Fault::NotFound)?;
                let target = self.local_id(peer.account.as_ref())?;
                if upload.recipient != peer.account || sender == target {
                    return Err(Fault::Invalid);
                }
                self.upload(sender, target, actor.username, peer.username, upload)
                    .await
            }
            Some(Op::Download(query)) => self.download(sender, query).await,
            Some(Op::CatchUp(query)) => self.catch_up(sender, query).await,
            Some(Op::Delivered(report)) => self.deliver(sender, positive(report.message_id)?).await,
            _ => Err(Fault::Invalid),
        }
    }

    async fn send_text(
        &self,
        sender: i64,
        from: String,
        peer: api::Profile,
        send: api::Send,
        bot: BotRole,
    ) -> Result<api::Message, Fault> {
        let invalid_peer = if bot == BotRole::Sender {
            Fault::Forbidden
        } else {
            Fault::Invalid
        };
        let target = self
            .local_id(peer.account.as_ref())
            .map_err(|_| invalid_peer)?;
        if send.recipient != peer.account
            || sender == target
            || (bot != BotRole::Neither && sender.max(target) as u64 > server_runtime::bot::MAX_ID)
        {
            return Err(invalid_peer);
        }
        if send.request_id.len() != 16
            || send.text.trim().is_empty()
            || send.text.len() > 4096
            || send.text.contains('\0')
        {
            return Err(Fault::Invalid);
        }
        let mut tx = self.pool.begin_with(BEGIN_READ_COMMITTED).await?;
        lock_pair(&mut tx, sender, target).await?;
        if bot == BotRole::Sender {
            bot::require_contact(&mut tx, sender, target).await?;
        }
        self.accept(
            tx,
            Direct {
                sender,
                target,
                bot,
                from,
                to: peer.username,
                send,
            },
            None,
        )
        .await
    }

    async fn accept(
        &self,
        mut tx: Transaction<'_, Postgres>,
        direct: Direct,
        upload: Option<(i64, api::Attachment)>,
    ) -> Result<api::Message, Fault> {
        let started = Instant::now();
        let Direct {
            sender,
            target,
            bot,
            from,
            to,
            send,
        } = direct;
        let attachment = upload.as_ref().map(|(_, file)| file.encode_to_vec());
        // The sender lock serializes new upload reservations with plain sends.
        // Check the shared namespace in the insert and skip visible retries
        // before consuming a message ID. Only a new message emits events.
        let inserted = sqlx::query(
            "WITH accepted AS (
                INSERT INTO messages (sender,recipient,sender_username,recipient_username,request_id,body,attachment)
                SELECT $1,$2,$3,$4,$5,$6,$7
                WHERE ($7::bytea IS NOT NULL OR NOT EXISTS (
                    SELECT FROM uploads WHERE sender=$1 AND request_id=$5))
                  AND NOT EXISTS (SELECT FROM messages WHERE sender=$1 AND request_id=$5)
                ON CONFLICT (sender,request_id) DO NOTHING RETURNING *
             ), posted AS (
                INSERT INTO inbox_events (account,message_id,delivery)
                SELECT sender,id,false FROM accepted
                UNION ALL SELECT recipient,id,false FROM accepted
             )
             SELECT *, floor(extract(epoch FROM accepted_at)*1000)::bigint AS accepted_ms,
                    delivered_at IS NOT NULL AS delivered FROM accepted",
        )
        .bind(sender)
        .bind(target)
        .bind(from)
        .bind(to)
        .bind(&send.request_id)
        .bind(&send.text)
        .bind(&attachment)
        .fetch_optional(&mut *tx)
        .await?;
        let message = if let Some(row) = &inserted {
            self.message(row)?
        } else {
            let row = sqlx::query(
                "SELECT *, floor(extract(epoch FROM accepted_at)*1000)::bigint AS accepted_ms,
                        delivered_at IS NOT NULL AS delivered
                 FROM messages WHERE sender=$1 AND request_id=$2",
            )
            .bind(sender)
            .bind(&send.request_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Fault::Conflict)?;
            let previous = self.message(&row)?;
            if previous.text != send.text
                || previous.recipient != send.recipient
                || previous.attachment.as_ref() != upload.as_ref().map(|(_, file)| file)
            {
                return Err(Fault::Conflict);
            }
            previous
        };
        // The last representable integer is reserved for offset = update_id + 1.
        if bot != BotRole::Neither && message.message_id >= server_runtime::bot::MAX_ID {
            return Err(Fault::Unavailable);
        }
        if bot == BotRole::Recipient && inserted.is_some() {
            sqlx::query("INSERT INTO bot_updates (bot,sender,message_id) VALUES ($1,$2,$3)")
                .bind(target)
                .bind(sender)
                .bind(positive(message.message_id)?)
                .execute(&mut *tx)
                .await?;
        }
        if let (Some((id, _)), Some(_)) = (upload, &inserted) {
            // Publish the verified final chunk and both inbox events together.
            let linked = sqlx::query(
                "UPDATE uploads SET received=size, hash_state=NULL, message_id=$1
                 WHERE id=$2 AND message_id IS NULL AND NOT expiring",
            )
            .bind(positive(message.message_id)?)
            .bind(id)
            .execute(&mut *tx)
            .await?;
            if linked.rows_affected() == 0 {
                return Err(Fault::Conflict);
            }
        }
        // Persist both the message and replay events before returning acceptance.
        tx.commit().await?;
        if inserted.is_some() {
            ACCEPTED.fetch_add(1, Relaxed);
            ACCEPT_LATENCY.fetch_add(started.elapsed().as_micros() as u64, Relaxed);
        } else {
            RETRIES.fetch_add(1, Relaxed);
        }
        Ok(message)
    }

    async fn catch_up(&self, actor: i64, query: api::CatchUp) -> Reply {
        let after = i64::try_from(query.after).map_err(|_| Fault::Invalid)?;
        let limit = match query.limit {
            0 => 50,
            1..=100 => query.limit,
            _ => return Err(Fault::Invalid),
        };
        let rows = sqlx::query(
            "SELECT e.cursor,m.*, floor(extract(epoch FROM m.accepted_at)*1000)::bigint AS accepted_ms,
                    m.delivered_at IS NOT NULL AS delivered
             FROM inbox_events e JOIN messages m ON m.id=e.message_id
             WHERE e.account=$1 AND e.cursor>$2 ORDER BY e.cursor LIMIT $3")
            .bind(actor).bind(after).bind(i64::from(limit)+1).fetch_all(&self.pool).await?;
        let mut batch = Batch {
            more: rows.len() > limit as usize,
            events: Vec::with_capacity(rows.len().min(limit as usize)),
        };
        for row in rows.iter().take(limit as usize) {
            batch.events.push(Event {
                cursor: row.try_get::<i64, _>("cursor")? as u64,
                message: Some(self.message(row)?),
            });
        }
        Ok(Outcome::Batch(batch))
    }

    async fn deliver(&self, actor: i64, id: i64) -> Reply {
        let mut tx = self.pool.begin_with(BEGIN_READ_COMMITTED).await?;
        bound_statements(&mut tx).await?;
        // Confirmations append only to the sender's inbox. Acquire its lock in
        // the ownership check, before the next statement allocates a cursor.
        sqlx::query(
            "SELECT pg_advisory_xact_lock(sender) FROM messages WHERE recipient=$1 AND id=$2",
        )
        .bind(actor)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Fault::NotFound)?;
        let latency: Option<i64> = sqlx::query_scalar(
            "WITH confirmed AS (
                UPDATE messages SET delivered_at=clock_timestamp()
                WHERE id=$1 AND recipient=$2 AND delivered_at IS NULL
                RETURNING sender,id,(extract(epoch FROM delivered_at-accepted_at)*1000)::bigint AS ms
             ), posted AS (
                INSERT INTO inbox_events (account,message_id,delivery)
                SELECT sender,id,true FROM confirmed
             )
             SELECT ms FROM confirmed",
        )
        .bind(id)
        .bind(actor)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        if let Some(ms) = latency {
            DELIVERED.fetch_add(1, Relaxed);
            LATENCY.fetch_add(ms.max(0) as u64, Relaxed);
        }
        Ok(Outcome::Ok(Empty {}))
    }
}

async fn endpoint(State(store): State<Store>, body: Bytes) -> Response {
    reply(match Forward::decode(body) {
        Ok(request) => store.dispatch(request).await,
        Err(_) => Err(Fault::Invalid),
    })
}

const SCHEMAS: &[&str] = &[
    include_str!("../migrations/0001_cloud.sql"),
    include_str!("../migrations/0002_media.sql"),
    include_str!("../migrations/0003_rooms.sql"),
    include_str!("../migrations/0004_secret.sql"),
    include_str!("../migrations/0005_bots.sql"),
];

#[tokio::main]
async fn main() -> io::Result<()> {
    let store = Store {
        instance: setting("EW_INSTANCE")?,
        media: media::Media::configured()?,
        pool: database_with_migrations("messaging", SCHEMAS).await?,
    };
    tokio::spawn(store.clone().expire_uploads());
    let app = Router::new()
        .route("/v1", post(endpoint))
        .route(server_runtime::bot::PATH, post(bot::endpoint))
        .with_state(store.clone());
    serve_private(app, store.pool, metrics).await
}

#[cfg(test)]
mod tests;
