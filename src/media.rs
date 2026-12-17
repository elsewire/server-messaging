//! An upload reserves sender quota before any external write. A pending
//! chunk's immutable digest also makes concurrent or timed-out PUTs safe.
use super::*;
use futures_util::{StreamExt, stream};
use object_store::{ClientOptions, ObjectStore, RetryConfig, aws::AmazonS3Builder, path::Path};
use sha2::{Digest, Sha256, digest::common::hazmat::SerializableState};
use std::{env, fs, sync::Arc, time::Duration};
use url::Url;

const CHUNK: u64 = 256 * 1024;
const MAX_FILE: u64 = 2_000_000_000;
const QUOTA: u64 = 50_000_000_000;

#[derive(Clone)]
pub(super) struct Media {
    pub(super) objects: Arc<dyn ObjectStore>,
    pub(super) quota: u64,
    pub(super) file_limit: u64,
}

fn limit(key: &'static str, max: u64) -> io::Result<u64> {
    match env::var(key) {
        Err(env::VarError::NotPresent) => Ok(max),
        value => value
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n| (1..=max).contains(n))
            .ok_or_else(|| io::Error::other(format!("Invalid {key}"))),
    }
}

fn credential(key: &'static str) -> io::Result<String> {
    let value = fs::read_to_string(setting(key)?)?;
    let value = value.trim();
    if value.is_empty() {
        return Err(io::Error::other(format!("Empty {key}")));
    }
    Ok(value.into())
}

impl Media {
    pub(super) fn configured() -> io::Result<Self> {
        let invalid = || io::Error::other("Invalid object store configuration");
        let endpoint = Url::parse(&setting("EW_S3_ENDPOINT")?).map_err(|_| invalid())?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || endpoint.path() != "/"
        {
            return Err(invalid());
        }
        let client = ClientOptions::new()
            .with_allow_http(endpoint.scheme() == "http")
            .with_timeout(Duration::from_secs(5));
        let s3 = AmazonS3Builder::new()
            .with_endpoint(endpoint.origin().ascii_serialization())
            .with_bucket_name(setting("EW_S3_BUCKET")?)
            .with_access_key_id(credential("EW_S3_ACCESS_KEY_FILE")?)
            .with_secret_access_key(credential("EW_S3_SECRET_KEY_FILE")?)
            .with_region(env::var("EW_S3_REGION").unwrap_or_else(|_| "us-east-1".into()))
            .with_client_options(client)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .map_err(|_| invalid())?;
        Ok(Self {
            objects: Arc::new(s3),
            quota: limit("EW_MEDIA_QUOTA_BYTES", QUOTA)?,
            file_limit: limit("EW_MEDIA_FILE_BYTES", MAX_FILE)?,
        })
    }
}

fn mime_token(s: &str) -> bool {
    s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$&^_.+-".contains(&b))
}

fn chunk_size(total: u64, offset: u64) -> Result<usize, Fault> {
    if offset >= total || !offset.is_multiple_of(CHUNK) {
        return Err(Fault::Invalid);
    }
    Ok((total - offset).min(CHUNK) as usize)
}

fn validate(upload: &api::Upload, max: u64) -> Result<&api::Attachment, Fault> {
    let file = upload.attachment.as_ref().ok_or(Fault::Invalid)?;
    if file.size > max {
        return Err(Fault::FileTooLarge);
    }
    if matches!(file.filename.trim(), "" | "." | "..")
        || file.filename.len() > 255
        || file.filename.contains(['/', '\\'])
        || file.filename.chars().any(char::is_control)
        || file.mime.len() > 127
        || !file
            .mime
            .split_once('/')
            .is_some_and(|(a, b)| mime_token(a) && mime_token(b))
        || file.sha256.len() != 32
        || upload.request_id.len() != 16
        || upload.text.contains('\0')
        || upload.text.len() > 4096
        || upload.data.len() != chunk_size(file.size, upload.offset)?
    {
        return Err(Fault::Invalid);
    }
    Ok(file)
}

fn key(id: i64, offset: i64) -> Path {
    Path::from(format!("media/v1/{id}/{offset}"))
}

fn ok() -> Reply {
    Ok(Outcome::Ok(Empty {}))
}

impl Store {
    async fn reserve(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        sender: i64,
        target: i64,
        part: &api::Upload,
        file: &api::Attachment,
    ) -> Result<PgRow, Fault> {
        // Only a new request ID competes with text sends. Subsequent
        // chunks serialize on their upload row, leaving the inbox free.
        if part.offset == 0 {
            bound_statements(tx).await?;
            lock_inbox(tx, sender).await?;
        }
        let attachment = file.encode_to_vec();
        let row = sqlx::query("SELECT * FROM uploads WHERE sender=$1 AND request_id=$2 FOR UPDATE")
            .bind(sender)
            .bind(&part.request_id)
            .fetch_optional(&mut **tx)
            .await?;
        if let Some(row) = row {
            if row.try_get::<i64, _>("recipient")? != target
                || row.try_get::<&[u8], _>("attachment")? != attachment
                || row.try_get::<&str, _>("caption")? != part.text
                || row.try_get::<bool, _>("expiring")?
            {
                return Err(Fault::Conflict);
            }
            return Ok(row);
        }
        if part.offset != 0
            || sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE sender=$1 AND request_id=$2)",
            )
            .bind(sender)
            .bind(&part.request_id)
            .fetch_one(&mut **tx)
            .await?
        {
            return Err(Fault::Conflict);
        }
        let reserved = sqlx::query(
            "INSERT INTO media_usage (sender,reserved)
             SELECT $1::bigint,$2::bigint WHERE $2 <= $3
             ON CONFLICT (sender) DO UPDATE
             SET reserved=media_usage.reserved+excluded.reserved
             WHERE media_usage.reserved+excluded.reserved <= $3",
        )
        .bind(sender)
        .bind(file.size as i64)
        .bind(self.media.quota as i64)
        .execute(&mut **tx)
        .await?;
        if reserved.rows_affected() == 0 {
            return Err(Fault::QuotaExceeded);
        }
        Ok(sqlx::query(
            "INSERT INTO uploads (sender,recipient,request_id,attachment,caption,size)
                        VALUES ($1,$2,$3,$4,$5,$6) RETURNING *",
        )
        .bind(sender)
        .bind(target)
        .bind(&part.request_id)
        .bind(attachment)
        .bind(&part.text)
        .bind(file.size as i64)
        .fetch_one(&mut **tx)
        .await?)
    }

    pub(super) async fn upload(
        &self,
        sender: i64,
        target: i64,
        from: String,
        to: String,
        mut part: api::Upload,
    ) -> Reply {
        let file = validate(&part, self.media.file_limit)?;
        let offset = part.offset as i64;
        let end = part.offset + part.data.len() as u64;
        let last = end == file.size;
        let mut hash = Sha256::new();
        hash.update(&part.data);
        let digest = hash.clone().finalize();
        let mut tx = self.pool.begin_with(BEGIN_READ_COMMITTED).await?;
        let row = self.reserve(&mut tx, sender, target, &part, file).await?;
        let id: i64 = row.try_get("id")?;
        let received: i64 = row.try_get("received")?;
        if offset > received {
            return Err(Fault::Conflict);
        }
        let prior: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT sha256 FROM media_chunks WHERE upload_id=$1 AND start_byte=$2",
        )
        .bind(id)
        .bind(offset)
        .fetch_optional(&mut *tx)
        .await?;
        if prior
            .as_ref()
            .is_some_and(|bytes| bytes != digest.as_slice())
        {
            return Err(Fault::Conflict);
        }
        if offset < received {
            if prior.is_none() {
                return Err(Fault::Unavailable);
            }
            if !last {
                return ok();
            }
            let message = sqlx::query(
                "SELECT *, floor(extract(epoch FROM accepted_at)*1000)::bigint AS accepted_ms,
                        delivered_at IS NOT NULL AS delivered
                 FROM messages WHERE id=$1",
            )
            .bind(row.try_get::<i64, _>("message_id")?)
            .fetch_one(&mut *tx)
            .await?;
            RETRIES.fetch_add(1, Relaxed);
            return Ok(Outcome::Accepted(self.message(&message)?));
        }
        // The first chunk already has the rolling SHA-256 state. Later chunks
        // need both an independent digest and the cumulative hash.
        if offset > 0 {
            let state: &[u8] = row.try_get("hash_state")?;
            hash = Sha256::deserialize(state.try_into().map_err(|_| Fault::Unavailable)?)
                .map_err(|_| Fault::Unavailable)?;
            hash.update(&part.data);
        }
        if last && hash.clone().finalize().as_slice() != file.sha256 {
            return Err(Fault::Invalid);
        }
        if prior.is_none() {
            sqlx::query("INSERT INTO media_chunks (upload_id,start_byte,sha256) VALUES ($1,$2,$3)")
                .bind(id)
                .bind(offset)
                .bind(digest.as_slice())
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(
            "UPDATE uploads SET expires_at=clock_timestamp()+interval '24 hours' WHERE id=$1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        // Release every database lock before contacting storage. Identical
        // retries may PUT the same bytes, but only one advances the offset.
        tx.commit().await?;
        self.media
            .objects
            .put(&key(id, offset), std::mem::take(&mut part.data).into())
            .await
            .map_err(|_| Fault::Unavailable)?;
        if !last {
            let advanced = sqlx::query(
                "UPDATE uploads SET received=$1,hash_state=$2
                 WHERE id=$3 AND received=$4 AND NOT expiring",
            )
            .bind(end as i64)
            .bind(hash.serialize().to_vec())
            .bind(id)
            .bind(offset)
            .execute(&self.pool)
            .await?;
            if advanced.rows_affected() == 0 {
                // A concurrent retry may have committed the same chunk.
                let saved: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM uploads
                     WHERE id=$1 AND received >= $2 AND NOT expiring)",
                )
                .bind(id)
                .bind(end as i64)
                .fetch_one(&self.pool)
                .await?;
                if !saved {
                    return Err(Fault::Conflict);
                }
            }
            return ok();
        }
        let mut tx = self.pool.begin_with(BEGIN_READ_COMMITTED).await?;
        lock_pair(&mut tx, sender, target).await?;
        let file = part.attachment.take().ok_or(Fault::Invalid)?;
        let send = api::Send {
            recipient: part.recipient,
            request_id: part.request_id,
            text: part.text,
        };
        self.accept(
            tx,
            Direct {
                sender,
                target,
                bot: BotRole::Neither,
                from,
                to,
                send,
            },
            Some((id, file)),
        )
        .await
        .map(Outcome::Accepted)
    }

    pub(super) async fn download(&self, actor: i64, query: api::Download) -> Reply {
        let id = positive(query.message_id)?;
        let offset = i64::try_from(query.offset).map_err(|_| Fault::Invalid)?;
        let row = sqlx::query(
            "SELECT u.id,u.size,c.sha256 FROM uploads u LEFT JOIN media_chunks c
            ON c.upload_id=u.id AND c.start_byte=$3
            WHERE u.message_id=$1 AND (u.sender=$2 OR u.recipient=$2)",
        )
        .bind(id)
        .bind(actor)
        .bind(offset)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Fault::NotFound)?;
        let size = chunk_size(row.try_get::<i64, _>("size")? as u64, query.offset)?;
        let digest: &[u8] = row.try_get("sha256")?;
        let object = self
            .media
            .objects
            .get(&key(row.try_get("id")?, offset))
            .await
            .map_err(|_| Fault::Unavailable)?;
        if object.meta.size != size as u64 {
            return Err(Fault::Unavailable);
        }
        let data = object.bytes().await.map_err(|_| Fault::Unavailable)?;
        if data.len() != size || Sha256::digest(&data).as_slice() != digest {
            return Err(Fault::Unavailable);
        }
        Ok(Outcome::Chunk(api::Chunk {
            data: data.to_vec(),
        }))
    }

    async fn delete_batch(&self, id: i64, offsets: &[i64]) -> Result<(), Fault> {
        if offsets.len() > 1 {
            let paths = stream::iter(offsets.iter().map(move |&offset| Ok(key(id, offset))));
            let mut results = self.media.objects.delete_stream(paths.boxed());
            let mut deleted = 0;
            while let Some(result) = results.next().await {
                match result {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => deleted += 1,
                    Err(_) => break,
                }
            }
            if deleted == offsets.len() {
                return Ok(());
            }
        }
        // Some S3-compatible stores only support single deletes. Repeating
        // a partially successful batch is safe because keys are never reused.
        for &offset in offsets {
            match self.media.objects.delete(&key(id, offset)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => (),
                Err(_) => return Err(Fault::Unavailable),
            }
        }
        Ok(())
    }

    // Mark before deleting so a restarted service resumes abandoned cleanup.
    pub(super) async fn expire_one(&self) -> Result<bool, Fault> {
        // Queue a failed or interrupted attempt behind other overdue files.
        let row: Option<i64> = sqlx::query_scalar(
            "UPDATE uploads SET expiring=true, expires_at=clock_timestamp()+interval '1 minute'
             WHERE id=(
                SELECT id FROM uploads WHERE message_id IS NULL AND expires_at <= now()
                ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED)
             RETURNING id",
        )
        .fetch_optional(&self.pool)
        .await?;
        let Some(id) = row else { return Ok(false) };
        let offsets: Vec<i64> =
            sqlx::query_scalar("SELECT start_byte FROM media_chunks WHERE upload_id=$1")
                .bind(id)
                .fetch_all(&self.pool)
                .await?;
        for batch in offsets.chunks(1000) {
            self.delete_batch(id, batch).await?;
        }
        // The deleting transaction alone can refund this reservation, even
        // if another worker resumed the same cleanup after the retry delay.
        sqlx::query(
            "WITH removed AS (
                DELETE FROM uploads WHERE id=$1 AND expiring RETURNING sender,size
             )
             UPDATE media_usage SET reserved=reserved-removed.size
             FROM removed WHERE media_usage.sender=removed.sender",
        )
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(true)
    }

    pub(super) async fn expire_uploads(self) {
        loop {
            while let Ok(true) = self.expire_one().await {}
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn repeated_cleanup_removes_only_the_expired_upload() {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let store = Store {
            instance: "test.invalid".into(),
            media: Media {
                objects: objects.clone(),
                quota: QUOTA,
                file_limit: MAX_FILE,
            },
            pool: PgPool::connect_lazy("postgres://localhost").unwrap(),
        };
        let offsets = [0, CHUNK as i64];
        for id in [1, 2] {
            for offset in offsets {
                objects.put(&key(id, offset), vec![7].into()).await.unwrap();
            }
        }
        store.delete_batch(1, &offsets).await.unwrap();
        store.delete_batch(1, &offsets).await.unwrap();
        for offset in offsets {
            assert!(matches!(
                objects.head(&key(1, offset)).await,
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(objects.head(&key(2, offset)).await.is_ok());
        }
    }

    #[test]
    fn bounded_chunks_and_safe_metadata() {
        let mut part = api::Upload {
            recipient: None,
            request_id: vec![1; 16],
            text: String::new(),
            offset: 0,
            data: vec![0; CHUNK as usize],
            attachment: Some(api::Attachment {
                filename: "🐾.txt".into(),
                mime: "application/octet-stream".into(),
                size: MAX_FILE,
                sha256: vec![0; 32],
            }),
        };
        assert!(validate(&part, MAX_FILE).is_ok());
        assert_eq!(validate(&part, MAX_FILE - 1), Err(Fault::FileTooLarge));
        assert_eq!(chunk_size(0, 0), Err(Fault::Invalid));
        assert_eq!(chunk_size(MAX_FILE, MAX_FILE), Err(Fault::Invalid));
        assert_eq!(chunk_size(MAX_FILE, 1), Err(Fault::Invalid));
        assert_eq!(chunk_size(CHUNK + 1, CHUNK), Ok(1));
        for name in ["..", " ", "dir/sub", "dir\\sub", "name\n", &"é".repeat(128)] {
            part.attachment.as_mut().unwrap().filename = name.into();
            assert_eq!(validate(&part, MAX_FILE), Err(Fault::Invalid));
        }
        part.attachment.as_mut().unwrap().filename = "item".into();
        for mime in [
            "text",
            "text/",
            "/plain",
            "foo/bar/baz",
            "text/plain;charset=utf-8",
        ] {
            part.attachment.as_mut().unwrap().mime = mime.into();
            assert_eq!(validate(&part, MAX_FILE), Err(Fault::Invalid));
        }
    }
}
