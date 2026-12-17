use super::*;
use api::{SecretPoll, SecretRequest, SecretResult, SecretSend, secret_request::Action};

fn envelope(key: u8) -> SecretSend {
    SecretSend {
        recipient: user(42).account,
        recipient_mailbox: vec![2; 32],
        request_id: vec![key; 16],
        ciphertext: vec![99; 8192],
    }
}

#[test]
fn full_secret_page_fits_client_transport() {
    for len in [253, 2165, 4096, 131_072] {
        let instance = "x".repeat(len);
        let count = crate::secret::page_size(&instance);
        assert!((1..=50).contains(&count));
        if len == 253 {
            assert_eq!(count, 50);
        }
        let item = api::SecretEnvelope {
            id: i64::MAX as u64,
            sender: Some(AccountId {
                instance,
                id: i64::MAX as u64,
            }),
            sender_mailbox: vec![1; 32],
            request_id: vec![2; 16],
            ciphertext: vec![3; 8192],
        };
        let response = api::Response {
            result: Some(Outcome::Secret(SecretResult {
                envelopes: vec![item; count],
                more: true,
            })),
        };
        assert!(response.encoded_len() <= 512 * 1024);
    }
}

fn request(actor: u64, mailbox: u8, action: Action) -> Forward {
    let recipient = match &action {
        Action::Send(send) => send.recipient.as_ref().map(|account| user(account.id)),
        Action::Poll(_) => None,
    };
    Forward {
        parties: Some(Parties {
            recipient_is_bot: false,
            actor: Some(user(actor)),
            recipient,
            error: None,
        }),
        request: Some(api::Request {
            version: 1,
            token: vec![],
            op: Some(Op::Secret(SecretRequest {
                actor_mailbox: vec![mailbox; 32],
                action: Some(action),
            })),
        }),
    }
}

#[tokio::test]
async fn reject_invalid_secret_input_before_storage() {
    let store = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: PgPool::connect_lazy("postgres://localhost").unwrap(),
    };
    for invalid in [
        SecretSend {
            recipient: user(41).account,
            ..envelope(1)
        },
        SecretSend {
            recipient_mailbox: vec![1; 31],
            ..envelope(1)
        },
        SecretSend {
            request_id: vec![1; 17],
            ..envelope(1)
        },
        SecretSend {
            ciphertext: vec![],
            ..envelope(1)
        },
        SecretSend {
            ciphertext: vec![0; 8193],
            ..envelope(1)
        },
    ] {
        assert_eq!(
            store.dispatch(request(41, 1, Action::Send(invalid))).await,
            Err(Fault::Invalid)
        );
    }

    let mut forged = request(41, 1, Action::Send(envelope(1)));
    forged.parties.as_mut().unwrap().recipient = Some(user(43));
    let mut missing = request(41, 1, Action::Poll(SecretPoll::default()));
    let Some(Op::Secret(input)) = missing.request.as_mut().unwrap().op.as_mut() else {
        unreachable!()
    };
    input.actor_mailbox.clear();
    let mut denied = request(41, 1, Action::Poll(SecretPoll::default()));
    denied.parties.as_mut().unwrap().error = Some(Fault::Unauthenticated.into());
    assert_eq!(store.dispatch(denied).await, Err(Fault::Unauthenticated));
    for invalid in [
        forged,
        missing,
        request(41, 1, Action::Poll(SecretPoll { after: u64::MAX })),
    ] {
        assert_eq!(store.dispatch(invalid).await, Err(Fault::Invalid));
    }
}

async fn poll(store: &Store, actor: u64, mailbox: u8, after: u64) -> SecretResult {
    let Outcome::Secret(page) = store
        .dispatch(request(actor, mailbox, Action::Poll(SecretPoll { after })))
        .await
        .unwrap()
    else {
        panic!("expected secret result")
    };
    page
}

pub(super) async fn exercise(store: &Store) {
    let send = |mailbox, input| store.dispatch(request(41, mailbox, Action::Send(input)));
    let ack = Ok(Outcome::Secret(SecretResult::default()));
    let mut lock = store.pool.begin().await.unwrap();
    lock_inbox(&mut lock, 42).await.unwrap();
    let pending = send(1, envelope(1));
    tokio::pin!(pending);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );
    lock.rollback().await.unwrap();
    let (a, b) = tokio::join!(pending, send(1, envelope(1)));
    assert_eq!(a, ack);
    assert_eq!(b, ack);
    for changed in [
        SecretSend {
            recipient: user(43).account,
            ..envelope(1)
        },
        SecretSend {
            recipient_mailbox: vec![3; 32],
            ..envelope(1)
        },
        SecretSend {
            ciphertext: vec![0],
            ..envelope(1)
        },
    ] {
        assert_eq!(send(1, changed).await, Err(Fault::Conflict));
    }
    let page = poll(store, 42, 2, 0).await;
    assert_eq!(page.envelopes.len(), 1);
    let first = &page.envelopes[0];
    assert_eq!(first.sender, user(41).account);
    assert_eq!(first.sender_mailbox, vec![1; 32]);
    assert_eq!(first.ciphertext, envelope(1).ciphertext);
    assert_eq!(first.request_id, envelope(1).request_id);
    assert!(!page.more);
    for (actor, mailbox) in [(42, 3), (43, 2), (41, 1)] {
        assert_eq!(
            poll(store, actor, mailbox, 0).await,
            SecretResult::default()
        );
    }
    for actor in [41, 42] {
        assert!(read(store, actor, 0).await.events.is_empty());
    }
    // A second login has an independent request namespace and a distinct sender.
    assert_eq!(send(3, envelope(1)).await, ack);
    let next = poll(store, 42, 2, first.id).await;
    assert_eq!(next.envelopes.len(), 1);
    // In this isolated database, neither committed retries nor rejected
    // changes to the first envelope should have consumed visible IDs.
    assert_eq!(next.envelopes[0].id, first.id + 1);
    assert_eq!(next.envelopes[0].sender_mailbox, vec![3; 32]);

    for key in 2..=50 {
        assert_eq!(send(1, envelope(key)).await, ack);
    }
    let page = poll(store, 42, 2, 0).await;
    assert_eq!(page.envelopes.len(), 50);
    assert!(page.more);
    assert!(
        page.envelopes
            .windows(2)
            .all(|pair| pair[0].id < pair[1].id)
    );
    let last = poll(store, 42, 2, page.envelopes[49].id).await;
    assert_eq!(last.envelopes.len(), 1);
    assert_eq!(last.envelopes[0].request_id, vec![50; 16]);
    assert!(!last.more);

    // Different target locks must still reserve a request ID only once.
    let other = SecretSend {
        recipient: user(43).account,
        ..envelope(51)
    };
    let (a, b) = tokio::join!(send(1, envelope(51)), send(1, other));
    let conflict = Err(Fault::Conflict);
    assert!((a == ack && b == conflict) || (a == conflict && b == ack));
    assert_eq!(
        poll(store, 42, 2, last.envelopes[0].id)
            .await
            .envelopes
            .len()
            + poll(store, 43, 2, 0).await.envelopes.len(),
        1
    );

    // Keep the lock held past the database deadline. Once it is released,
    // the timed-out request must not appear ahead of the explicit retry.
    let mut lock = store.pool.begin().await.unwrap();
    lock_inbox(&mut lock, 42).await.unwrap();
    let retry = SecretSend {
        recipient_mailbox: vec![4; 32],
        ..envelope(52)
    };
    let blocked = tokio::time::timeout(std::time::Duration::from_secs(5), send(1, retry.clone()))
        .await
        .expect("blocked send must release its database connection");
    assert_eq!(blocked, Err(Fault::Unavailable));
    lock.rollback().await.unwrap();
    assert!(poll(store, 42, 4, 0).await.envelopes.is_empty());
    assert_eq!(send(1, retry).await, ack);
    let recovered = poll(store, 42, 4, 0).await;
    assert_eq!(recovered.envelopes.len(), 1);
    assert_eq!(recovered.envelopes[0].request_id, vec![52; 16]);
}
