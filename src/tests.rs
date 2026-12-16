use super::*;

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
    let store = Store {
        instance: "test.invalid".into(),
        pool: database("messaging", SCHEMA).await.unwrap(),
    };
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
    let store = Store {
        instance: "test.invalid".into(),
        pool: database("messaging", SCHEMA).await.unwrap(),
    };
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
}
