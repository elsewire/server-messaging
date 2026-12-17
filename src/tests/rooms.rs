use super::*;
use api::{RoomDetail, RoomKind, RoomRole as Role, community_request::Action};

fn request(actor: u64, action: Action) -> Forward {
    let recipient = match &action {
        Action::SetMember(member) => member.target.as_ref().map(|account| user(account.id)),
        _ => None,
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
            op: Some(Op::Community(api::CommunityRequest {
                action: Some(action),
            })),
        }),
    }
}

fn create(kind: RoomKind, title: &str, key: u8) -> Action {
    Action::Create(api::CreateRoom {
        kind: kind as i32,
        title: title.into(),
        request_id: vec![key; 16],
    })
}

fn open(room_id: u64) -> Action {
    Action::Open(api::RoomRef { room_id })
}

fn set(room_id: u64, target: u64, role: Role) -> Action {
    Action::SetMember(api::SetMember {
        room_id,
        target: user(target).account,
        role: role as i32,
    })
}

fn publish(room_id: u64, text: &str, key: u8) -> Action {
    Action::Post(api::RoomPost {
        room_id,
        text: text.into(),
        request_id: vec![key; 16],
    })
}

fn delete(room_id: u64, post_id: u64) -> Action {
    Action::DeletePost(api::DeletePost { room_id, post_id })
}

async fn run(store: &Store, actor: u64, action: Action) -> Result<RoomDetail, Fault> {
    let Outcome::Community(result) = store.dispatch(request(actor, action)).await? else {
        panic!("expected community response");
    };
    assert!(result.rooms.is_empty());
    let detail = result.detail.unwrap();
    let role = detail
        .members
        .iter()
        .find(|member| {
            member
                .profile
                .as_ref()
                .unwrap()
                .account
                .as_ref()
                .unwrap()
                .id
                == actor
        })
        .unwrap()
        .role;
    assert_eq!(detail.room.as_ref().unwrap().role, role);
    assert_eq!(
        detail
            .members
            .iter()
            .filter(|member| member.role() == Role::Owner)
            .count(),
        1
    );
    Ok(detail)
}

fn room_list(reply: Reply) -> Vec<api::Room> {
    let Ok(Outcome::Community(result)) = reply else {
        panic!("expected list");
    };
    assert!(result.detail.is_none());
    assert!(result.rooms.windows(2).all(|pair| pair[0].id > pair[1].id));
    result.rooms
}

pub(super) async fn list(store: &Store, actor: u64) -> Vec<api::Room> {
    room_list(store.dispatch(request(actor, Action::List(Empty {}))).await)
}

async fn leave(store: &Store, actor: u64, room: u64) -> Vec<api::Room> {
    let action = set(room, actor, Role::Removed);
    let rooms = room_list(store.dispatch(request(actor, action)).await);
    assert!(rooms.iter().all(|other| other.id != room));
    assert_eq!(rooms, list(store, actor).await);
    assert_eq!(run(store, actor, open(room)).await, Err(Fault::NotFound));
    assert_eq!(
        run(store, actor, set(room, actor, Role::Removed)).await,
        Err(Fault::NotFound)
    );
    rooms
}

#[tokio::test]
async fn reject_invalid_room_input_before_storage() {
    let store = Store {
        instance: "test.invalid".into(),
        media: media_store(),
        pool: PgPool::connect_lazy("postgres://localhost").unwrap(),
    };
    let mut forged = request(1, set(1, 2, Role::Member));
    forged.parties.as_mut().unwrap().recipient = Some(user(3));
    assert_eq!(store.dispatch(forged).await, Err(Fault::Invalid));
    for action in [
        create(RoomKind::Group, "   ", 1),
        create(RoomKind::Group, "a\0", 1),
        create(RoomKind::Group, &"é".repeat(65), 1),
        Action::Create(api::CreateRoom {
            kind: 99,
            title: "test".into(),
            request_id: vec![1; 16],
        }),
        Action::Create(api::CreateRoom {
            kind: 1,
            title: "test".into(),
            request_id: vec![1; 15],
        }),
        open(0),
        open(u64::MAX),
        set(1, 1, Role::Member),
        set(1, 1, Role::Admin),
        set(1, 1, Role::Owner),
        set(1, 0, Role::Member),
        Action::SetMember(api::SetMember {
            room_id: 1,
            target: user(2).account,
            role: 99,
        }),
        publish(1, " ", 1),
        publish(1, "a\0", 1),
        publish(1, &"é".repeat(2049), 1),
        Action::Post(api::RoomPost {
            room_id: 1,
            text: "test".into(),
            request_id: vec![0; 17],
        }),
        delete(1, u64::MAX),
    ] {
        assert_eq!(run(&store, 1, action).await, Err(Fault::Invalid));
    }
}

pub(super) async fn exercise(store: &Store) {
    use Fault::{Conflict, Forbidden, NotFound};
    let owner = |action| run(store, 1, action);
    let admin = |action| run(store, 2, action);
    let member = |action| run(store, 3, action);
    let create_group = create(RoomKind::Group, " Books ", 1);
    let (a, b) = tokio::join!(owner(create_group.clone()), owner(create_group.clone()));
    assert_eq!(a, b);
    let group = a.unwrap().room.unwrap();
    assert_eq!(group.title, "Books");
    assert_eq!(group.role(), Role::Owner);
    assert_eq!(
        owner(create(RoomKind::Group, "Changed", 1)).await,
        Err(Conflict)
    );
    assert_eq!(
        owner(create(RoomKind::Channel, "Books", 1)).await,
        Err(Conflict)
    );
    let g = group.id;
    let c = owner(create(RoomKind::Channel, "Updates", 2))
        .await
        .unwrap()
        .room
        .unwrap()
        .id;
    assert_eq!(list(store, 1).await[1], group);

    for id in [g, c] {
        assert_eq!(owner(set(id, 1, Role::Removed)).await, Err(Forbidden));
        assert_eq!(admin(open(id)).await, Err(NotFound));
        assert_eq!(admin(publish(id, "hi", 1)).await, Err(NotFound));
        assert_eq!(admin(set(id, 3, Role::Member)).await, Err(NotFound));
        assert_eq!(owner(set(id, 2, Role::Admin)).await, Err(NotFound));
        owner(set(id, 2, Role::Member)).await.unwrap();
        owner(set(id, 2, Role::Admin)).await.unwrap();
        owner(set(id, 3, Role::Member)).await.unwrap();
        assert_eq!(owner(set(id, 2, Role::Owner)).await, Err(Forbidden));
        assert_eq!(admin(set(id, 1, Role::Removed)).await, Err(Forbidden));
        assert_eq!(admin(set(id, 4, Role::Member)).await, Err(Forbidden));
        assert_eq!(admin(set(id, 3, Role::Admin)).await, Err(Forbidden));
        assert_eq!(member(set(id, 2, Role::Removed)).await, Err(Forbidden));
        assert_eq!(member(set(id, 4, Role::Member)).await, Err(Forbidden));
    }

    assert_eq!(owner(create_group).await.unwrap().members.len(), 3);
    let retry = publish(g, "reading", 1);
    let (a, b) = tokio::join!(member(retry.clone()), member(retry.clone()));
    assert_eq!(a, b);
    let posts = a.unwrap().posts;
    assert_eq!(posts.len(), 1);
    let first = &posts[0];
    assert_eq!(first.author, Some(user(3)));
    assert!(first.accepted_at_ms > 0);
    assert_eq!(member(publish(g, "changed", 1)).await, Err(Conflict));
    assert_eq!(owner(delete(c, first.id)).await, Err(NotFound));
    member(delete(g, first.id)).await.unwrap();
    assert!(member(retry.clone()).await.unwrap().posts.is_empty());
    assert_eq!(member(publish(g, "changed", 1)).await, Err(Conflict));
    assert_eq!(member(publish(c, "comment", 2)).await, Err(Forbidden));

    for (id, key) in [(g, 1), (c, 2)] {
        let own = owner(publish(id, "notice", key))
            .await
            .unwrap()
            .posts
            .last()
            .unwrap()
            .id;
        assert_eq!(admin(delete(id, own)).await, Err(Forbidden));
        assert_eq!(member(delete(id, own)).await, Err(Forbidden));
        let own_admin = admin(publish(id, "admin", key))
            .await
            .unwrap()
            .posts
            .last()
            .unwrap()
            .id;
        admin(delete(id, own_admin)).await.unwrap();
        owner(set(id, 3, Role::Admin)).await.unwrap();
        let other = member(publish(id, "promoted", key + 2))
            .await
            .unwrap()
            .posts
            .last()
            .unwrap()
            .id;
        assert_eq!(admin(delete(id, other)).await, Err(Forbidden));
        assert_eq!(admin(set(id, 3, Role::Removed)).await, Err(Forbidden));
        owner(set(id, 3, Role::Member)).await.unwrap();
        if id == c {
            assert_eq!(
                member(publish(c, "promoted", key + 2)).await,
                Err(Forbidden)
            );
        }
        admin(delete(id, other)).await.unwrap();
        owner(delete(id, own)).await.unwrap();
    }
    assert_eq!(owner(publish(c, "notice", 1)).await, Err(Conflict));
    let post = member(publish(g, "keep", 5)).await.unwrap().posts[0].id;
    let (removal, racing) = tokio::join!(
        admin(set(g, 3, Role::Removed)),
        member(publish(g, "race", 6))
    );
    let after = removal.unwrap();
    match racing {
        Ok(_) => assert_eq!(after.posts.len(), 2),
        Err(NotFound) => assert_eq!(after.posts.len(), 1),
        other => panic!("unexpected race result {other:?}"),
    }
    assert_eq!(after.posts[0].author, Some(user(3)));
    assert_eq!(admin(delete(g, post)).await, Err(Forbidden));
    assert_eq!(member(delete(g, post)).await, Err(NotFound));
    assert_eq!(member(retry).await, Err(NotFound));
    assert_eq!(member(publish(g, "keep", 5)).await, Err(NotFound));
    assert_eq!(member(open(g)).await, Err(NotFound));
    assert_eq!(member(set(g, 2, Role::Removed)).await, Err(NotFound));
    owner(set(g, 4, Role::Member)).await.unwrap();
    assert_eq!(run(store, 4, open(g)).await.unwrap().posts, after.posts);
    owner(delete(g, post)).await.unwrap();
    owner(set(c, 3, Role::Removed)).await.unwrap();
    assert!(list(store, 3).await.is_empty());
    owner(set(c, 2, Role::Removed)).await.unwrap();
    assert_eq!(admin(open(c)).await, Err(NotFound));
    // Queue a post behind an uncommitted removal. A membership check in
    // the same statement as FOR UPDATE could continue with a stale role.
    let mut tx = store.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM rooms WHERE id=$1 FOR UPDATE")
        .bind(g as i64)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM room_members WHERE room=$1 AND account=4")
        .bind(g as i64)
        .execute(&mut *tx)
        .await
        .unwrap();
    let waiting = run(store, 4, publish(g, "late", 1));
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut waiting)
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    assert_eq!(waiting.await, Err(NotFound));
    let notice = publish(g, "Before leaving", 7);
    admin(notice.clone()).await.unwrap();
    assert!(leave(store, 2, g).await.is_empty());
    assert_eq!(admin(notice).await, Err(NotFound));
    let remaining = owner(open(g)).await.unwrap();
    assert_eq!(remaining.members.len(), 1);
    assert_eq!(remaining.posts.last().unwrap().author, Some(user(2)));
    limits(store, g, c).await;
}

async fn limits(store: &Store, g: u64, c: u64) {
    use Fault::QuotaExceeded;
    let owner = |action| run(store, 1, action);
    let account = |action| run(store, 10, action);
    let title = "é".repeat(64);
    for key in 1..=63 {
        account(create(RoomKind::Group, &title, key)).await.unwrap();
    }
    let (a, b) = tokio::join!(
        owner(set(g, 10, Role::Member)),
        owner(set(c, 10, Role::Member))
    );
    let admitted = match (a, b) {
        (Ok(_), Err(QuotaExceeded)) => g,
        (Err(QuotaExceeded), Ok(_)) => c,
        _ => panic!("expected exactly one remaining membership"),
    };
    assert_eq!(list(store, 10).await.len(), 64);
    assert_eq!(
        account(create(RoomKind::Group, &title, 64)).await,
        Err(QuotaExceeded)
    );
    account(create(RoomKind::Group, &title, 1)).await.unwrap();
    assert_eq!(leave(store, 10, admitted).await.len(), 63);
    account(create(RoomKind::Group, &title, 64)).await.unwrap();

    for id in 100..162 {
        owner(set(c, id, Role::Member)).await.unwrap();
    }
    let (a, b) = tokio::join!(
        owner(set(c, 162, Role::Member)),
        owner(set(c, 163, Role::Member))
    );
    assert!(matches!(
        (a, b),
        (Ok(_), Err(QuotaExceeded)) | (Err(QuotaExceeded), Ok(_))
    ));
    owner(set(c, 100, Role::Admin)).await.unwrap();

    let body = "é".repeat(2048);
    for key in 3..=67 {
        owner(publish(c, &body, key)).await.unwrap();
    }
    let snapshot = run(store, 101, open(c)).await.unwrap();
    assert_eq!(snapshot.members.len(), 64);
    assert_eq!(snapshot.posts.len(), 64);
    assert!(snapshot.encoded_len() < 512 * 1024);
    assert!(
        snapshot
            .posts
            .windows(2)
            .all(|pair| pair[0].id < pair[1].id)
    );
    let last = snapshot.posts.last().unwrap().id;
    let after = owner(delete(c, last)).await.unwrap();
    assert_eq!(after.posts.len(), 64);
    assert!(after.posts[0].id < snapshot.posts[0].id);
}
