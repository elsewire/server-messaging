use super::*;
mod bots;
mod rooms;
mod secret;
use sha2::{Digest, Sha256};

fn media_store() -> media::Media {
    media::Media {
        objects: std::sync::Arc::new(object_store::memory::InMemory::new()),
        quota: 262145,
        file_limit: 300000,
    }
}

fn user(id: u64) -> api::Profile {
    api::Profile {
        account: Some(AccountId {
            id,
            instance: "test.invalid".into(),
        }),
        username: format!("test_{id}"),
        ..Default::default()
    }
}

fn send(from: u64, to: u64, text: &str, key: u8) -> Forward {
    Forward {
        parties: Some(Parties {
            recipient_is_bot: false,
            actor: Some(user(from)),
            recipient: Some(user(to)),
            error: None,
        }),
        request: Some(api::Request {
            version: 1,
            token: vec![],
            op: Some(Op::Send(api::Send {
                recipient: user(to).account,
                text: text.into(),
                request_id: vec![key; 16],
            })),
        }),
    }
}

async fn read(store: &Store, actor: i64, after: u64) -> Batch {
    let Outcome::Batch(batch) = store
        .catch_up(actor, api::CatchUp { after, limit: 1 })
        .await
        .unwrap()
    else {
        panic!("expected batch");
    };
    batch
}

async fn blocked_catch_up(store: &Store, actor: i64, expected: Batch) {
    let mut tx = store.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE inbox_events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await
        .unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(6),
        store.catch_up(actor, api::CatchUp { after: 0, limit: 1 }),
    )
    .await
    .expect("catch-up still waiting for the inbox table");
    assert_eq!(result, Err(Fault::Unavailable));
    tx.rollback().await.unwrap();
    assert_eq!(read(store, actor, 0).await, expected);
}

#[test]
fn positive_database_ids_only() {
    assert_eq!(positive(0), Err(Fault::Invalid));
    assert_eq!(positive(1), Ok(1));
    assert_eq!(positive(u64::MAX), Err(Fault::Invalid));
}

#[tokio::test]
async fn reject_forged_or_unbounded_requests_before_storage() {
    let store = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: PgPool::connect_lazy("postgres://localhost").unwrap(),
    };
    let mut forged = send(1, 2, "hello", 1);
    forged.parties.as_mut().unwrap().recipient = Some(user(3));
    let mut bearer = send(1, 2, "hello", 1);
    bearer.request.as_mut().unwrap().token = vec![42; 32];
    for invalid in [
        forged,
        bearer,
        send(1, 1, "hello", 1),
        send(1, 2, "   ", 1),
        send(1, 2, &"é".repeat(2049), 1),
    ] {
        assert_eq!(store.dispatch(invalid).await, Err(Fault::Invalid));
    }
    for query in [
        api::CatchUp {
            after: 0,
            limit: 101,
        },
        api::CatchUp {
            after: u64::MAX,
            limit: 1,
        },
    ] {
        assert_eq!(store.catch_up(1, query).await, Err(Fault::Invalid));
    }
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn durable_retry_delivery_and_isolation() {
    assert_eq!(
        std::env::var("EW_TEST_DATABASE").as_deref(),
        Ok("disposable")
    );
    let initial = server_runtime::database("messaging", SCHEMAS[0])
        .await
        .unwrap();
    sqlx::query("WITH old AS (INSERT INTO messages(sender,recipient,sender_username,recipient_username,request_id,body) VALUES(100,101,'old','user',$1,'legacy') RETURNING id)
        INSERT INTO inbox_events(account,message_id,delivery) SELECT 100,id,false FROM old")
        .bind(vec![1u8;16]).execute(&initial).await.unwrap();
    initial.close().await;
    let store = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: database_with_migrations("messaging", &SCHEMAS[..2])
            .await
            .unwrap(),
    };
    assert!(
        server_runtime::database("messaging", SCHEMAS[0])
            .await
            .is_err()
    );
    let legacy = read(&store, 100, 0).await;
    assert_eq!(legacy.events[0].message.as_ref().unwrap().text, "legacy");
    assert!(
        legacy.events[0]
            .message
            .as_ref()
            .unwrap()
            .attachment
            .is_none()
    );
    blocked_catch_up(&store, 100, legacy).await;
    media_flow(&store).await;
    pending_reservation(&store).await;
    let (a, b) = tokio::join!(
        store.dispatch(send(1, 2, "hello", 1)),
        store.dispatch(send(1, 2, "hello", 1))
    );
    assert_eq!(a, b);
    let Outcome::Accepted(msg) = a.unwrap() else {
        panic!()
    };
    assert!(!msg.delivered);
    assert_eq!(
        store.dispatch(send(1, 2, "changed", 1)).await,
        Err(Fault::Conflict)
    );
    assert_eq!(
        store.dispatch(send(1, 3, "hello", 1)).await,
        Err(Fault::Conflict)
    );
    store.pool.close().await;
    let previous = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: database_with_migrations("messaging", &SCHEMAS[..3])
            .await
            .unwrap(),
    };
    rooms::exercise(&previous).await;
    let owned_rooms = rooms::list(&previous, 1).await;
    assert!(!owned_rooms.is_empty());
    previous.pool.close().await;
    let store = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: database_with_migrations("messaging", &SCHEMAS[..4])
            .await
            .unwrap(),
    };
    assert!(
        database_with_migrations("messaging", &SCHEMAS[..3])
            .await
            .is_err()
    );
    let files = read(&store, 21, 0).await;
    assert_eq!(
        files.events[0].message.as_ref().unwrap().attachment,
        upload(1, 0).attachment
    );
    assert_eq!(rooms::list(&store, 1).await, owned_rooms);
    secret::exercise(&store).await;
    let batch = read(&store, 2, 0).await;
    assert!(!batch.more);
    assert_eq!(batch.events[0].message.as_ref(), Some(&msg));
    assert!(read(&store, 3, 0).await.events.is_empty());
    let id = msg.message_id as i64;
    assert_eq!(store.deliver(3, id).await, Err(Fault::NotFound));
    assert_eq!(store.deliver(1, id).await, Err(Fault::NotFound));
    let (a, b) = tokio::join!(store.deliver(2, id), store.deliver(2, id));
    a.unwrap();
    b.unwrap();
    let first = read(&store, 1, 0).await;
    assert!(first.more);
    let second = read(&store, 1, first.events[0].cursor).await;
    assert!(!second.more);
    assert!(second.events[0].message.as_ref().unwrap().delivered);
    assert_eq!(
        second.events[0].message.as_ref().unwrap().message_id,
        msg.message_id
    );
    // A lost response can be retried after delivery and a profile rename.
    let mut retry = send(1, 2, "hello", 1);
    retry
        .parties
        .as_mut()
        .unwrap()
        .actor
        .as_mut()
        .unwrap()
        .username = "renamed".into();
    assert_eq!(
        store.dispatch(retry).await,
        Ok(Outcome::Accepted(api::Message {
            delivered: true,
            ..msg
        }))
    );
    store.deliver(2, id).await.unwrap();
    assert!(
        read(&store, 1, second.events[0].cursor)
            .await
            .events
            .is_empty()
    );
    assert!(
        read(&store, 2, batch.events[0].cursor)
            .await
            .events
            .is_empty()
    );

    // Hold the lower cursor open. Another writer must not make a higher cursor
    // visible to this inbox while the first transaction is outstanding.
    let mut first = store.pool.begin().await.unwrap();
    lock_inbox(&mut first, 1).await.unwrap();
    let concurrent = store.dispatch(send(2, 1, "reply", 2));
    tokio::pin!(concurrent);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut concurrent)
            .await
            .is_err()
    );
    first.rollback().await.unwrap();
    concurrent.await.unwrap();
    assert_eq!(
        read(&store, 1, second.events[0].cursor).await.events.len(),
        1
    );
    store.pool.close().await;
    bots::exercise().await;
}

fn upload(id: u8, offset: u64) -> api::Upload {
    let mut data = vec![7; 262144];
    data.push(9);
    api::Upload {
        recipient: user(21).account,
        request_id: vec![id; 16],
        attachment: Some(api::Attachment {
            filename: "two chunks.txt".into(),
            mime: "text/plain".into(),
            size: data.len() as u64,
            sha256: Sha256::digest(&data).to_vec(),
        }),
        data: if offset == 0 {
            data[..262144].to_vec()
        } else {
            vec![9]
        },
        offset,
        text: String::new(),
    }
}

fn forward(part: api::Upload) -> Forward {
    let mut f = send(20, 21, "", 1);
    f.request.as_mut().unwrap().op = Some(Op::Upload(part));
    f
}

async fn pending_reservation(store: &Store) {
    // A repeatable snapshot taken before acquiring the sender lock would
    // allow the text and the pending upload to claim the same request ID.
    let text = Store {
        pool: sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*store.pool.connect_options()).clone())
            .await
            .unwrap(),
        ..store.clone()
    };
    sqlx::query("SET default_transaction_isolation='repeatable read'")
        .execute(&text.pool)
        .await
        .unwrap();
    let mut tx = store.pool.begin().await.unwrap();
    lock_inbox(&mut tx, 30).await.unwrap();
    let part = upload(1, 0);
    sqlx::query(
        "WITH quota AS (INSERT INTO media_usage VALUES (30,262145) RETURNING sender)
         INSERT INTO uploads(sender,recipient,request_id,attachment,caption,size)
         SELECT sender,21,$1,$2,'',262145 FROM quota",
    )
    .bind(part.request_id)
    .bind(part.attachment.unwrap().encode_to_vec())
    .execute(&mut *tx)
    .await
    .unwrap();
    let commit = async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
             AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap()
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tx.commit().await.unwrap();
    };
    let race = async { tokio::join!(text.dispatch(send(30, 21, "conflict", 1)), commit) };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), race)
        .await
        .unwrap();
    assert_eq!(result, Err(Fault::Conflict));
    assert!(read(store, 30, 0).await.events.is_empty());
    text.pool.close().await;
}

async fn reserved(store: &Store) -> i64 {
    sqlx::query_scalar("SELECT COALESCE((SELECT reserved FROM media_usage WHERE sender=20),0)")
        .fetch_one(&store.pool)
        .await
        .unwrap()
}

async fn media_flow(store: &Store) {
    let mut tiny = store.clone();
    tiny.media.quota -= 1;
    assert_eq!(
        tiny.dispatch(forward(upload(1, 0))).await,
        Err(Fault::QuotaExceeded)
    );
    let mut wrong_file = upload(1, 262144);
    wrong_file.offset = 0;
    wrong_file.attachment.as_mut().unwrap().size = 1;
    assert_eq!(
        store.dispatch(forward(wrong_file)).await,
        Err(Fault::Invalid)
    );
    assert_eq!(reserved(store).await, 0);

    let part = upload(1, 0);
    let last = upload(1, 262144);
    assert_eq!(
        store.dispatch(forward(last.clone())).await,
        Err(Fault::Conflict)
    );
    let ok = Ok(Outcome::Ok(Empty {}));
    let (a, b) = tokio::join!(
        store.dispatch(forward(part.clone())),
        store.dispatch(forward(part.clone()))
    );
    assert_eq!(a, ok);
    assert_eq!(b, ok);
    assert_eq!(reserved(store).await, 262145);
    assert!(read(store, 21, 0).await.events.is_empty());
    assert!(read(store, 20, 0).await.events.is_empty());
    assert_eq!(
        store.dispatch(send(20, 21, "conflict", 1)).await,
        Err(Fault::Conflict)
    );
    assert_eq!(
        store.dispatch(forward(upload(2, 0))).await,
        Err(Fault::QuotaExceeded)
    );
    let mut wrong = part.clone();
    wrong.data[0] = 1;
    assert_eq!(store.dispatch(forward(wrong)).await, Err(Fault::Conflict));
    let mut wrong = last.clone();
    wrong.data[0] = 1;
    assert_eq!(store.dispatch(forward(wrong)).await, Err(Fault::Invalid));
    let (a, b) = tokio::join!(
        store.dispatch(forward(last.clone())),
        store.dispatch(forward(last.clone()))
    );
    assert_eq!(a, b);
    let Outcome::Accepted(msg) = a.unwrap() else {
        panic!()
    };
    assert_eq!(msg.attachment, part.attachment);
    assert_eq!(store.dispatch(forward(part.clone())).await, ok);
    assert_eq!(
        store.dispatch(forward(last.clone())).await,
        Ok(Outcome::Accepted(msg.clone()))
    );
    let file = |offset| api::Download {
        message_id: msg.message_id,
        offset,
    };
    assert_eq!(store.download(22, file(0)).await, Err(Fault::NotFound));
    assert_eq!(store.download(21, file(1)).await, Err(Fault::Invalid));
    for actor in [20, 21] {
        let batch = read(store, actor, 0).await;
        assert!(!batch.more);
        assert_eq!(batch.events[0].message.as_ref(), Some(&msg));
        assert_eq!(
            store.download(actor, file(262144)).await,
            Ok(Outcome::Chunk(api::Chunk { data: vec![9] }))
        );
    }
    assert_eq!(
        store.dispatch(forward(upload(2, 0))).await,
        Err(Fault::QuotaExceeded)
    );
    let mut more = store.clone();
    more.media.quota *= 2;
    let (a, b) = tokio::join!(
        more.dispatch(forward(upload(2, 0))),
        more.dispatch(forward(upload(3, 0)))
    );
    let full = Err(Fault::QuotaExceeded);
    assert!((a == ok && b == full) || (a == full && b == ok));
    assert_eq!(reserved(store).await, 2 * 262145);
    sqlx::query("UPDATE uploads SET expires_at=now()-interval '1 hour'")
        .execute(&store.pool)
        .await
        .unwrap();
    let (a, b) = tokio::join!(store.expire_one(), store.expire_one());
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(!store.expire_one().await.unwrap());
    assert_eq!(reserved(store).await, 262145);
    assert_eq!(more.dispatch(forward(upload(4, 0))).await, ok);
    assert_eq!(
        store.download(21, file(0)).await,
        Ok(Outcome::Chunk(api::Chunk { data: part.data }))
    );
    let upload_id: i64 = sqlx::query_scalar("SELECT id FROM uploads WHERE message_id=$1")
        .bind(msg.message_id as i64)
        .fetch_one(&store.pool)
        .await
        .unwrap();
    let key = object_store::path::Path::from(format!("media/v1/{upload_id}/262144"));
    for bytes in [vec![8], vec![9, 0]] {
        store.media.objects.put(&key, bytes.into()).await.unwrap();
        assert_eq!(
            store.download(21, file(262144)).await,
            Err(Fault::Unavailable)
        );
    }
    store.media.objects.delete(&key).await.unwrap();
    assert_eq!(
        store.download(21, file(262144)).await,
        Err(Fault::Unavailable)
    );
}
