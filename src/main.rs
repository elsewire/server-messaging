//! Durable one-to-one cloud text and per-account catch-up streams.
use axum::{Router, body::Bytes, extract::State, response::Response, routing::post};
use elsewire_protocol::{
    self as api, AccountId, Batch, Empty, Event, request::Op, response::Result as Outcome,
};
use prost::Message as _;
use server_runtime::{Fault, Forward, Parties, Reply, database, reply, serve_private, setting};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::{
    io,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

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
}

fn positive(id: u64) -> Result<i64, Fault> {
    i64::try_from(id)
        .ok()
        .filter(|x| *x > 0)
        .ok_or(Fault::Invalid)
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
            error,
        } = envelope.parties.ok_or(Fault::Unauthenticated)?;
        if error.is_some() {
            return Err(Fault::Unauthenticated);
        }
        let actor = actor.ok_or(Fault::Unauthenticated)?;
        let sender = self.local_id(actor.account.as_ref())?;
        match request.op {
            Some(Op::Send(send)) => {
                let peer = recipient.ok_or(Fault::NotFound)?;
                let target = self.local_id(peer.account.as_ref())?;
                if send.recipient != peer.account
                    || sender == target
                    || send.request_id.len() != 16
                    || send.text.trim().is_empty()
                    || send.text.len() > 4096
                    || send.text.contains('\0')
                {
                    return Err(Fault::Invalid);
                }
                self.send(sender, target, actor.username, peer.username, send)
                    .await
            }
            Some(Op::CatchUp(query)) => self.catch_up(sender, query).await,
            Some(Op::Delivered(report)) => self.deliver(sender, positive(report.message_id)?).await,
            _ => Err(Fault::Invalid),
        }
    }

    async fn send(
        &self,
        sender: i64,
        target: i64,
        from: String,
        to: String,
        send: api::Send,
    ) -> Reply {
        let started = Instant::now();
        let mut tx = self.pool.begin().await?;
        lock_inbox(&mut tx, sender.min(target)).await?;
        lock_inbox(&mut tx, sender.max(target)).await?;
        // Only a new message emits events. Return the inserted row directly so a
        // normal send needs no follow-up read while both inbox locks are held.
        let inserted = sqlx::query(
            "WITH accepted AS (
                INSERT INTO messages (sender,recipient,sender_username,recipient_username,request_id,body)
                VALUES ($1,$2,$3,$4,$5,$6)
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
            .fetch_one(&mut *tx)
            .await?;
            let previous = self.message(&row)?;
            if previous.text != send.text || previous.recipient != send.recipient {
                return Err(Fault::Conflict);
            }
            previous
        };
        // Persist both the message and replay events before returning acceptance.
        tx.commit().await?;
        if inserted.is_some() {
            ACCEPTED.fetch_add(1, Relaxed);
            ACCEPT_LATENCY.fetch_add(started.elapsed().as_micros() as u64, Relaxed);
        } else {
            RETRIES.fetch_add(1, Relaxed);
        }
        Ok(Outcome::Accepted(message))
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
        let mut tx = self.pool.begin().await?;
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

const SCHEMA: &str = include_str!("../migrations/0001_cloud.sql");

#[tokio::main]
async fn main() -> io::Result<()> {
    let store = Store {
        instance: setting("EW_INSTANCE")?,
        pool: database("messaging", SCHEMA).await?,
    };
    let app = Router::new()
        .route("/v1", post(endpoint))
        .with_state(store.clone());
    serve_private(app, store.pool, metrics).await
}

#[cfg(test)]
mod tests;
