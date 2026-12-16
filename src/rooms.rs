use super::{Fault, Outcome, PgRow, Postgres, Reply, Row, Store, Transaction, api, positive};
use api::{CommunityResult, Room, RoomKind, RoomRole as Role, community_request::Action};
use prost::Message as _;
use sha2::{Digest, Sha256};

type Tx<'a> = Transaction<'a, Postgres>;

enum Change {
    Open,
    Leave,
    Member {
        target: i64,
        username: String,
        role: Role,
    },
    Post(api::RoomPost),
    Delete(i64),
}

fn valid_text(value: &str, limit: usize) -> bool {
    !value.trim().is_empty() && value.len() <= limit && !value.contains('\0')
}

impl Store {
    pub(super) async fn community(
        &self,
        actor: i64,
        username: String,
        recipient: Option<api::Profile>,
        input: api::CommunityRequest,
    ) -> Reply {
        let (id, change) = match input.action.ok_or(Fault::Invalid)? {
            Action::List(_) => {
                let mut connection = self.pool.acquire().await?;
                return list_rooms(&mut connection, actor).await;
            }
            Action::Create(create) => {
                if !matches!(create.kind(), RoomKind::Group | RoomKind::Channel)
                    || !valid_text(create.title.trim(), 128)
                    || create.request_id.len() != 16
                {
                    return Err(Fault::Invalid);
                }
                let mut tx = self
                    .pool
                    .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                    .await?;
                let id = create_room(&mut tx, actor, &username, &create).await?;
                let room = lock_room(&mut tx, id, actor, false).await?;
                return self.detail(tx, room).await;
            }
            Action::Open(open) => (positive(open.room_id)?, Change::Open),
            Action::SetMember(member) => {
                let target = self.local_id(member.target.as_ref())?;
                let peer = recipient.ok_or(Fault::NotFound)?;
                let role = member.role();
                if member.target != peer.account || role == Role::Unspecified {
                    return Err(Fault::Invalid);
                }
                let change = if target == actor {
                    if role != Role::Removed {
                        return Err(Fault::Invalid);
                    }
                    Change::Leave
                } else {
                    Change::Member {
                        target,
                        username: peer.username,
                        role,
                    }
                };
                (positive(member.room_id)?, change)
            }
            Action::Post(post) => {
                if !valid_text(&post.text, 4096) || post.request_id.len() != 16 {
                    return Err(Fault::Invalid);
                }
                (positive(post.room_id)?, Change::Post(post))
            }
            Action::DeletePost(delete) => (
                positive(delete.room_id)?,
                Change::Delete(positive(delete.post_id)?),
            ),
        };

        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?;
        let room = lock_room(&mut tx, id, actor, !matches!(change, Change::Open)).await?;
        match change {
            Change::Open => {}
            Change::Leave => {
                if !matches!(room.role(), Role::Member | Role::Admin) {
                    return Err(Fault::Forbidden);
                }
                remove_member(&mut tx, id, actor).await?;
                // Access ends with removal. Return only the remaining rooms.
                let result = list_rooms(&mut tx, actor).await?;
                tx.commit().await?;
                return Ok(result);
            }
            Change::Member {
                target,
                username,
                role,
            } => {
                set_member(&mut tx, id, room.role(), target, &username, role).await?;
            }
            Change::Post(post) => {
                if room.kind() == RoomKind::Channel && room.role() == Role::Member {
                    return Err(Fault::Forbidden);
                }
                add_post(&mut tx, id, actor, &username, post).await?;
            }
            Change::Delete(post) => delete_post(&mut tx, id, actor, room.role(), post).await?,
        }
        self.detail(tx, room).await
    }

    fn profile(&self, row: &PgRow) -> Result<api::Profile, Fault> {
        Ok(api::Profile {
            account: Some(api::AccountId {
                instance: self.instance.clone(),
                id: row.try_get::<i64, _>("account")? as u64,
            }),
            username: row.try_get("username")?,
            ..Default::default()
        })
    }

    async fn detail(&self, mut tx: Tx<'_>, room: Room) -> Reply {
        let roster = sqlx::query(
            "SELECT account, username, role FROM room_members WHERE room=$1 ORDER BY role, account",
        )
        .bind(room.id as i64)
        .fetch_all(&mut *tx)
        .await?;
        let mut members = Vec::with_capacity(roster.len());
        for row in &roster {
            members.push(api::RoomMember {
                profile: Some(self.profile(row)?),
                role: row.try_get("role")?,
            });
        }
        let recent = sqlx::query(
            "SELECT id, author AS account, username, body,
                    floor(extract(epoch FROM accepted_at)*1000)::bigint AS accepted_ms
             FROM room_posts WHERE room=$1 AND body IS NOT NULL ORDER BY id DESC LIMIT 64",
        )
        .bind(room.id as i64)
        .fetch_all(&mut *tx)
        .await?;
        let mut posts = Vec::with_capacity(recent.len());
        for row in recent.iter().rev() {
            posts.push(api::Post {
                id: row.try_get::<i64, _>("id")? as u64,
                author: Some(self.profile(row)?),
                text: row.try_get("body")?,
                accepted_at_ms: row.try_get("accepted_ms")?,
            });
        }
        let result = CommunityResult {
            rooms: Vec::new(),
            detail: Some(api::RoomDetail {
                room: Some(room),
                members,
                posts,
            }),
        };
        // Leave headroom for the response envelope even with a misconfigured instance name.
        if result.encoded_len() > 500 * 1024 {
            return Err(Fault::Unavailable);
        }
        tx.commit().await?;
        Ok(Outcome::Community(result))
    }
}

async fn list_rooms(connection: &mut sqlx::PgConnection, actor: i64) -> Reply {
    let rows = sqlx::query(
        "SELECT r.id, r.kind, r.title, m.role FROM rooms r
         JOIN room_members m ON m.room=r.id WHERE m.account=$1 ORDER BY r.id DESC",
    )
    .bind(actor)
    .fetch_all(connection)
    .await?;
    Ok(Outcome::Community(CommunityResult {
        rooms: rows.iter().map(summary).collect::<Result<_, _>>()?,
        detail: None,
    }))
}

fn summary(row: &PgRow) -> Result<Room, Fault> {
    Ok(Room {
        id: row.try_get::<i64, _>("id")? as u64,
        kind: row.try_get("kind")?,
        title: row.try_get("title")?,
        role: row.try_get("role")?,
    })
}

async fn lock_room(tx: &mut Tx<'_>, id: i64, actor: i64, write: bool) -> Result<Room, Fault> {
    // All mutations lock the room first. Read membership in a *new* statement
    // after any wait so READ COMMITTED observes a concurrent removal.
    sqlx::query(if write {
        "SELECT id FROM rooms WHERE id=$1 FOR UPDATE"
    } else {
        "SELECT id FROM rooms WHERE id=$1 FOR SHARE"
    })
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Fault::NotFound)?;
    let row = sqlx::query(
        "SELECT r.id, r.kind, r.title, m.role FROM rooms r
         JOIN room_members m ON m.room=r.id WHERE r.id=$1 AND m.account=$2",
    )
    .bind(id)
    .bind(actor)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Fault::NotFound)?;
    summary(&row)
}

async fn add_member(
    tx: &mut Tx<'_>,
    id: i64,
    account: i64,
    name: &str,
    role: Role,
) -> Result<(), Fault> {
    // Two rooms can admit the same account concurrently. Negative account IDs
    // keep the quota lock separate from the positive direct inbox locks.
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(-account)
        .execute(&mut **tx)
        .await?;
    let (rooms, members): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM room_members WHERE account=$1),
                (SELECT count(*) FROM room_members WHERE room=$2)",
    )
    .bind(account)
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    if rooms >= 64 || members >= 64 {
        return Err(Fault::QuotaExceeded);
    }
    sqlx::query("INSERT INTO room_members (room,account,username,role) VALUES ($1,$2,$3,$4)")
        .bind(id)
        .bind(account)
        .bind(name)
        .bind(role as i32)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn create_room(
    tx: &mut Tx<'_>,
    actor: i64,
    name: &str,
    create: &api::CreateRoom,
) -> Result<i64, Fault> {
    let title = create.title.trim();
    let inserted = sqlx::query_scalar(
        "INSERT INTO rooms (kind,title,owner,request_id) VALUES ($1,$2,$3,$4)
         ON CONFLICT (owner,request_id) DO NOTHING RETURNING id",
    )
    .bind(create.kind)
    .bind(title)
    .bind(actor)
    .bind(&create.request_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(id) = inserted {
        add_member(tx, id, actor, name, Role::Owner).await?;
        return Ok(id);
    }
    sqlx::query_scalar(
        "SELECT id FROM rooms WHERE owner=$1 AND request_id=$2 AND kind=$3 AND title=$4",
    )
    .bind(actor)
    .bind(&create.request_id)
    .bind(create.kind)
    .bind(title)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Fault::Conflict)
}

async fn set_member(
    tx: &mut Tx<'_>,
    id: i64,
    actor: Role,
    target: i64,
    name: &str,
    role: Role,
) -> Result<(), Fault> {
    let current: Option<i32> =
        sqlx::query_scalar("SELECT role FROM room_members WHERE room=$1 AND account=$2")
            .bind(id)
            .bind(target)
            .fetch_optional(&mut **tx)
            .await?;
    if current == Some(Role::Owner as i32)
        || role == Role::Owner
        || !(actor == Role::Owner
            || (actor == Role::Admin
                && current == Some(Role::Member as i32)
                && role == Role::Removed))
    {
        return Err(Fault::Forbidden);
    }
    if current.is_none() {
        if role != Role::Member {
            return Err(Fault::NotFound);
        }
        return add_member(tx, id, target, name, role).await;
    }
    if role == Role::Removed {
        return remove_member(tx, id, target).await;
    }
    sqlx::query("UPDATE room_members SET role=$3,username=$4 WHERE room=$1 AND account=$2")
        .bind(id)
        .bind(target)
        .bind(role as i32)
        .bind(name)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn remove_member(tx: &mut Tx<'_>, id: i64, target: i64) -> Result<(), Fault> {
    sqlx::query("DELETE FROM room_members WHERE room=$1 AND account=$2")
        .bind(id)
        .bind(target)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn add_post(
    tx: &mut Tx<'_>,
    id: i64,
    actor: i64,
    name: &str,
    post: api::RoomPost,
) -> Result<(), Fault> {
    let hash = Sha256::digest(post.text.as_bytes());
    let inserted = sqlx::query(
        "INSERT INTO room_posts (room,author,username,request_id,body,body_hash)
         VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (author,request_id) DO NOTHING",
    )
    .bind(id)
    .bind(actor)
    .bind(name)
    .bind(&post.request_id)
    .bind(post.text)
    .bind(hash.as_slice())
    .execute(&mut **tx)
    .await?;
    if inserted.rows_affected() == 0 {
        sqlx::query(
            "SELECT id FROM room_posts WHERE author=$1 AND request_id=$2 AND room=$3 AND body_hash=$4",
        )
        .bind(actor)
        .bind(&post.request_id)
        .bind(id)
        .bind(hash.as_slice())
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Fault::Conflict)?;
    }
    Ok(())
}

async fn delete_post(
    tx: &mut Tx<'_>,
    id: i64,
    actor: i64,
    role: Role,
    post: i64,
) -> Result<(), Fault> {
    let (author, current): (i64, Option<i32>) = sqlx::query_as(
        "SELECT p.author, m.role FROM room_posts p
         LEFT JOIN room_members m ON m.room=p.room AND m.account=p.author
         WHERE p.room=$1 AND p.id=$2",
    )
    .bind(id)
    .bind(post)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Fault::NotFound)?;
    if !(role == Role::Owner
        || actor == author
        || (role == Role::Admin && current == Some(Role::Member as i32)))
    {
        return Err(Fault::Forbidden);
    }
    sqlx::query("UPDATE room_posts SET body=NULL WHERE room=$1 AND id=$2 AND body IS NOT NULL")
        .bind(id)
        .bind(post)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
