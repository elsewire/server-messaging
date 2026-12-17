mod contention;
use super::*;
use server_runtime::bot::{MAX_ID, MessagingRequest, Poll, messaging_request::Action};

fn incoming(sender: u64, bot: u64, text: &str, key: u8) -> Forward {
    let mut request = send(sender, bot, text, key);
    request.parties.as_mut().unwrap().recipient_is_bot = true;
    request
}

fn reply(bot: u64, peer: u64, text: &str, key: u8) -> MessagingRequest {
    MessagingRequest {
        bot: Some(user(bot)),
        peer: Some(user(peer)),
        action: Some(Action::Send(api::Send {
            recipient: user(peer).account,
            text: text.into(),
            request_id: vec![key; 16],
        })),
    }
}

fn poll(bot: u64, offset: u64, limit: u32) -> MessagingRequest {
    MessagingRequest {
        bot: Some(user(bot)),
        peer: None,
        action: Some(Action::Poll(Poll { offset, limit })),
    }
}

#[tokio::test]
async fn reject_invalid_bot_requests_before_storage() {
    let store = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: PgPool::connect_lazy("postgres://localhost").unwrap(),
    };
    let mut upload = incoming(1, 2, "caption", 1);
    upload.request.as_mut().unwrap().op = Some(Op::Upload(super::upload(1, 0)));
    assert_eq!(store.dispatch(upload).await, Err(Fault::Forbidden));

    let mut forged = reply(2, 1, "reply", 1);
    forged.peer = Some(user(3));
    let mut remote = user(1);
    remote.account.as_mut().unwrap().instance = "remote.invalid".into();
    for invalid in [
        forged,
        reply(2, 2, "self", 1),
        reply(2, MAX_ID + 1, "oversized", 1),
        MessagingRequest {
            peer: None,
            ..reply(2, 1, "missing", 1)
        },
        MessagingRequest {
            peer: Some(remote),
            ..reply(2, 1, "remote", 1)
        },
    ] {
        assert_eq!(store.bot(invalid).await, Err(Fault::Forbidden));
    }

    let mut bad_key = reply(2, 1, "bad key", 1);
    if let Some(Action::Send(send)) = &mut bad_key.action {
        send.request_id.pop();
    }
    for invalid in [
        bad_key,
        reply(2, 1, " \n ", 1),
        reply(2, 1, "a\0b", 1),
        reply(2, 1, &"é".repeat(2049), 1),
        poll(0, 0, 1),
        poll(MAX_ID + 1, 0, 1),
        poll(2, MAX_ID + 1, 1),
        poll(2, 0, 0),
        poll(2, 0, 101),
        MessagingRequest {
            peer: Some(user(1)),
            ..poll(2, 0, 1)
        },
    ] {
        assert_eq!(store.bot(invalid).await, Err(Fault::Invalid));
    }
    assert_eq!(
        store.bot(MessagingRequest::default()).await,
        Err(Fault::Unauthenticated)
    );
}

async fn connect() -> Store {
    Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: database_with_migrations("messaging", SCHEMAS)
            .await
            .unwrap(),
    }
}

async fn updates(store: &Store, bot: u64, offset: u64, limit: u32) -> Vec<Event> {
    let page = store.bot(poll(bot, offset, limit)).await.unwrap();
    assert!(page.error.is_none() && page.sent.is_none());
    page.updates
}

pub(super) async fn exercise() {
    // Migrate a populated pre-bot database. Even a trusted poll cannot
    // accidentally expose a legacy inbox or turn it into a contact grant.
    let store = connect().await;
    assert!(
        database_with_migrations("messaging", &SCHEMAS[..4])
            .await
            .is_err()
    );
    assert!(!read(&store, 2, 0).await.events.is_empty());
    assert!(updates(&store, 2, 0, 100).await.is_empty());
    assert_eq!(
        store.bot(reply(2, 1, "unsolicited", 1)).await,
        Err(Fault::Forbidden)
    );

    let request = incoming(501, 600, "first", 1);
    let (a, b) = tokio::join!(store.dispatch(request.clone()), store.dispatch(request));
    assert_eq!(a, b);
    let Outcome::Accepted(first) = a.unwrap() else {
        panic!("expected direct acceptance");
    };
    store
        .dispatch(incoming(502, 601, "private", 1))
        .await
        .unwrap();
    store
        .dispatch(incoming(502, 600, "second", 2))
        .await
        .unwrap();

    let page = updates(&store, 600, 0, 100).await;
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].cursor, first.message_id);
    assert_eq!(page[0].message.as_ref(), Some(&first));
    assert!(page[1].cursor > page[0].cursor);
    assert_eq!(page[1].message.as_ref().unwrap().text, "second");
    assert_eq!(updates(&store, 600, 0, 1).await, page[..1]);
    assert_eq!(updates(&store, 600, page[1].cursor, 100).await, page[1..]);
    assert_eq!(updates(&store, 600, page[0].cursor, 100).await, page[1..]);
    assert!(updates(&store, 600, MAX_ID, 100).await.is_empty());
    store.pool.close().await;

    let store = connect().await;
    assert!(updates(&store, 600, 0, 100).await.is_empty());
    let other = updates(&store, 601, 0, 100).await;
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].message.as_ref().unwrap().text, "private");
    for (bot, peer) in [(601, 501), (600, 503), (600, 601)] {
        assert_eq!(
            store.bot(reply(bot, peer, "unsolicited", 1)).await,
            Err(Fault::Forbidden)
        );
    }

    let text = "é".repeat(2048);
    let request = reply(600, 501, &text, 1);
    let (a, b) = tokio::join!(store.bot(request.clone()), store.bot(request.clone()));
    assert_eq!(a, b);
    let accepted = a.unwrap().sent.unwrap();
    assert_eq!(accepted.sender, user(600).account);
    assert_eq!(accepted.recipient, user(501).account);
    assert_eq!(accepted.text, text);
    for changed in [reply(600, 501, "changed", 1), reply(600, 502, &text, 1)] {
        assert_eq!(store.bot(changed).await, Err(Fault::Conflict));
    }
    let sender = read(&store, 501, 0).await;
    let sent = read(&store, 501, sender.events[0].cursor).await;
    assert_eq!(sent.events[0].message.as_ref(), Some(&accepted));
    assert!(!sent.more);
    store
        .deliver(501, accepted.message_id as i64)
        .await
        .unwrap();
    let renamed = MessagingRequest {
        bot: Some(api::Profile {
            username: "renamed".into(),
            ..user(600)
        }),
        ..request
    };
    assert_eq!(store.bot(renamed).await.unwrap().sent, Some(accepted));
    assert!(updates(&store, 600, 0, 100).await.is_empty());

    // An offset beyond the current end cannot hide a later committed message.
    store
        .dispatch(incoming(501, 600, "after", 2))
        .await
        .unwrap();
    let after = updates(&store, 600, 0, 100).await;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].message.as_ref().unwrap().text, "after");
    assert!(
        updates(&store, 600, after[0].cursor + 1, 1)
            .await
            .is_empty()
    );
    contention::exercise(&store).await;
    page_boundaries(&store).await;
    store.pool.close().await;
}

async fn page_boundaries(store: &Store) {
    let text = "é".repeat(2048);
    for key in 1..=101 {
        store
            .dispatch(incoming(503, 600, &text, key))
            .await
            .unwrap();
    }
    let page = updates(store, 600, 0, 100).await;
    assert_eq!(page.len(), 100);
    assert!(page.windows(2).all(|pair| pair[0].cursor < pair[1].cursor));
    assert!(
        page.iter()
            .all(|e| e.message.as_ref().unwrap().text == text)
    );
    let next = updates(store, 600, page[99].cursor + 1, 100).await;
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].message.as_ref().unwrap().request_id, vec![101; 16]);

    // Reserve room for the last legal ACK. A message outside JSON precision
    // must roll back both inbox events and never grant contact.
    sqlx::query("SELECT setval(pg_get_serial_sequence('messages','id'), $1, false)")
        .bind((MAX_ID - 1) as i64)
        .execute(&store.pool)
        .await
        .unwrap();
    store.dispatch(incoming(501, 602, "last", 3)).await.unwrap();
    assert_eq!(updates(store, 602, 0, 1).await[0].cursor, MAX_ID - 1);
    assert!(updates(store, 602, MAX_ID, 1).await.is_empty());
    assert_eq!(
        store.dispatch(incoming(504, 602, "overflow", 1)).await,
        Err(Fault::Unavailable)
    );
    assert!(read(store, 504, 0).await.events.is_empty());
    assert!(updates(store, 602, 0, 1).await.is_empty());
    assert_eq!(
        store.bot(reply(602, 504, "unsolicited", 1)).await,
        Err(Fault::Forbidden)
    );
}
