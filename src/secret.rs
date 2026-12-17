use super::*;
use api::{SecretEnvelope, SecretRequest, SecretResult, SecretSend, secret_request::Action};
use futures_util::TryStreamExt;

pub(super) fn page_size(instance: &str) -> usize {
    // The client accepts 512 KiB. Reserve 128 bytes per row for two IDs,
    // mailbox, UUID, protobuf framing and the enclosing response.
    let row_bound = server_runtime::SECRET_CIPHERTEXT_LIMIT + instance.len() + 128;
    (512 * 1024 / row_bound).min(50)
}

impl Store {
    pub(super) async fn secret(
        &self,
        actor: i64,
        recipient: Option<api::Profile>,
        input: SecretRequest,
    ) -> Reply {
        let mailbox = input.actor_mailbox;
        if mailbox.len() != 32 {
            return Err(Fault::Invalid);
        }
        match input.action.ok_or(Fault::Invalid)? {
            Action::Send(send) => {
                let peer = recipient.ok_or(Fault::NotFound)?;
                let target = self.local_id(peer.account.as_ref())?;
                server_runtime::validate_secret_send(&send)?;
                if peer.account != send.recipient || actor == target {
                    return Err(Fault::Invalid);
                }
                self.send_secret(actor, &mailbox, target, send).await
            }
            Action::Poll(poll) if recipient.is_none() => {
                let after = i64::try_from(poll.after).map_err(|_| Fault::Invalid)?;
                self.poll_secret(actor, &mailbox, after).await
            }
            Action::Poll(_) => Err(Fault::Invalid),
        }
    }

    async fn send_secret(
        &self,
        actor: i64,
        mailbox: &[u8],
        target: i64,
        send: SecretSend,
    ) -> Reply {
        let mut tx = self.pool.begin().await?;
        // A dropped HTTP future alone cannot release a backend waiting for a
        // lock. Bound each statement in PostgreSQL and keep tighter site limits.
        sqlx::query(
            "SELECT set_config('statement_timeout', '2s', true)
             WHERE current_setting('statement_timeout')::interval
                   NOT BETWEEN interval '1 ms' AND interval '2 s'",
        )
        .execute(&mut *tx)
        .await?;
        // Only the recipient polls these IDs. Serialize allocation with commit
        // for its inbox so a page can never skip a slower, lower ID.
        lock_inbox(&mut tx, target).await?;
        // Skip visible retries before allocating a global sequence number.
        // Different target locks can still race, so keep the unique constraint
        // and compare against the winner in a fresh statement snapshot below.
        let result = sqlx::query(
            "INSERT INTO secret_envelopes (sender, sender_mailbox, request_id, recipient, recipient_mailbox, ciphertext)
             SELECT $1,$2,$3,$4,$5,$6
             WHERE NOT EXISTS (
                 SELECT FROM secret_envelopes WHERE sender=$1 AND sender_mailbox=$2 AND request_id=$3
             )
             ON CONFLICT (sender,sender_mailbox,request_id) DO NOTHING",
        )
        .bind(actor)
        .bind(mailbox)
        .bind(&send.request_id)
        .bind(target)
        .bind(&send.recipient_mailbox)
        .bind(&send.ciphertext)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 0 {
            let identical: bool = sqlx::query_scalar(
                "SELECT recipient=$4 AND recipient_mailbox=$5 AND ciphertext=$6
                 FROM secret_envelopes WHERE sender=$1 AND sender_mailbox=$2 AND request_id=$3",
            )
            .bind(actor)
            .bind(mailbox)
            .bind(&send.request_id)
            .bind(target)
            .bind(&send.recipient_mailbox)
            .bind(&send.ciphertext)
            .fetch_one(&mut *tx)
            .await?;
            if !identical {
                return Err(Fault::Conflict);
            }
        }
        tx.commit().await?;
        Ok(Outcome::Secret(SecretResult::default()))
    }

    async fn poll_secret(&self, actor: i64, mailbox: &[u8], after: i64) -> Reply {
        let limit = page_size(&self.instance);
        if limit == 0 {
            return Err(Fault::Unavailable);
        }
        let mut rows = sqlx::query(
            "SELECT id, sender, sender_mailbox, request_id, ciphertext FROM secret_envelopes
             WHERE recipient=$1 AND recipient_mailbox=$2 AND id>$3 ORDER BY id LIMIT $4",
        )
        .bind(actor)
        .bind(mailbox)
        .bind(after)
        .bind(limit as i64 + 1)
        .fetch(&self.pool);
        let mut result = SecretResult::default();
        while let Some(row) = rows.try_next().await? {
            if result.envelopes.len() == limit {
                result.more = true;
                continue;
            }
            result.envelopes.push(SecretEnvelope {
                id: row.try_get::<i64, _>("id")? as u64,
                sender: Some(AccountId {
                    instance: self.instance.clone(),
                    id: row.try_get::<i64, _>("sender")? as u64,
                }),
                sender_mailbox: row.try_get("sender_mailbox")?,
                request_id: row.try_get("request_id")?,
                ciphertext: row.try_get("ciphertext")?,
            });
        }
        Ok(Outcome::Secret(result))
    }
}
