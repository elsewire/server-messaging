//! Core authenticates the bot and resolves an ordinary peer through Identity.
//! This private endpoint never accepts a session token or an arbitrary client op.
use super::*;
use server_runtime::{
    bot::{MAX_ID, MessagingReply, MessagingRequest, Poll, messaging_request::Action},
    protobuf,
};
use sqlx::Connection;

pub(super) async fn endpoint(State(store): State<Store>, body: Bytes) -> Response {
    let result = match MessagingRequest::decode(body) {
        Ok(request) => store.bot(request).await,
        Err(_) => Err(Fault::Invalid),
    };
    protobuf(result.unwrap_or_else(|fault| MessagingReply {
        error: Some(fault.into()),
        ..Default::default()
    }))
}

// Called under both inbox locks. Only an incoming plain text grants contact,
// and the grant is scoped to the exact pair, even after the update is confirmed.
pub(super) async fn require_contact(
    tx: &mut Transaction<'_, Postgres>,
    bot: i64,
    peer: i64,
) -> Result<(), Fault> {
    sqlx::query("SELECT 1 FROM bot_updates WHERE bot=$1 AND sender=$2 LIMIT 1")
        .bind(bot)
        .bind(peer)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Fault::Forbidden)?;
    Ok(())
}

// The inbox lock is held before assigning messages.id, so commit order is
// monotone within each bot. Page the feed first, then fetch at most 100 bodies
// by primary key, independent of gaps from unrelated messages and receipts.
const PAGE: &str = "
    SELECT m.*, floor(extract(epoch FROM m.accepted_at)*1000)::bigint AS accepted_ms,
           m.delivered_at IS NOT NULL AS delivered
    FROM (
        SELECT message_id FROM bot_updates
        WHERE bot=$1 AND message_id > COALESCE(
            (SELECT confirmed FROM bot_offsets WHERE bot=$1), 0)
        ORDER BY message_id LIMIT $2
    ) u
    CROSS JOIN LATERAL (
        SELECT * FROM messages WHERE id=u.message_id LIMIT 1
    ) m
    ORDER BY u.message_id";

impl Store {
    pub(super) async fn bot(&self, request: MessagingRequest) -> Result<MessagingReply, Fault> {
        let actor = request.bot.ok_or(Fault::Unauthenticated)?;
        let bot = self.local_id(actor.account.as_ref())?;
        if bot as u64 > MAX_ID {
            return Err(Fault::Invalid);
        }
        let mut reply = MessagingReply::default();
        match (request.action, request.peer) {
            (Some(Action::Poll(poll)), None) => reply.updates = self.poll_bot(bot, poll).await?,
            (Some(Action::Send(send)), peer) => {
                let mut sent = self
                    .send_text(
                        bot,
                        actor.username,
                        peer.ok_or(Fault::Forbidden)?,
                        send,
                        BotRole::Sender,
                    )
                    .await?;
                // Retry returns the acceptance snapshot, even after delivery.
                sent.delivered = false;
                reply.sent = Some(sent);
            }
            _ => return Err(Fault::Invalid),
        }
        Ok(reply)
    }

    async fn poll_bot(&self, bot: i64, poll: Poll) -> Result<Vec<Event>, Fault> {
        if poll.offset > MAX_ID || !(1..=100).contains(&poll.limit) {
            return Err(Fault::Invalid);
        }
        let mut connection = self.pool.acquire().await?;
        // Confirmations only advance. A committed cursor covering offset - 1
        // proves this poll cannot acknowledge anything, even with a concurrent
        // sender. An empty feed alone would not prove it for a future offset.
        let advance = poll.offset > 1
            && !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM bot_offsets WHERE bot=$1 AND confirmed >= $2)",
            )
            .bind(bot)
            .bind(poll.offset as i64 - 1)
            .fetch_one(&mut *connection)
            .await?;
        if advance {
            // Confirm existing updates strictly below offset, including on an
            // empty page. Never let a large offset suppress future arrivals.
            let mut tx = connection.begin_with(BEGIN_READ_COMMITTED).await?;
            bound_statements(&mut tx).await?;
            lock_inbox(&mut tx, bot).await?;
            sqlx::query(
                "INSERT INTO bot_offsets (bot, confirmed)
                 SELECT bot, message_id FROM bot_updates
                 WHERE bot=$1 AND message_id<$2 ORDER BY message_id DESC LIMIT 1
                 ON CONFLICT (bot) DO UPDATE SET confirmed=excluded.confirmed
                 WHERE bot_offsets.confirmed<excluded.confirmed",
            )
            .bind(bot)
            .bind(poll.offset as i64)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
        }
        // Release the inbox lock before transferring up to 100 message bodies.
        // Another worker may advance the shared cursor before this read.
        let rows = sqlx::query(PAGE)
            .bind(bot)
            .bind(i64::from(poll.limit))
            .fetch_all(&mut *connection)
            .await?;
        drop(connection);
        rows.iter()
            .map(|row| {
                let message = self.message(row)?;
                Ok(Event {
                    cursor: message.message_id,
                    message: Some(message),
                })
            })
            .collect()
    }
}
