CREATE TABLE rooms (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind integer NOT NULL CHECK (kind IN (1, 2)),
    title text NOT NULL CHECK (octet_length(title) BETWEEN 1 AND 128),
    owner bigint NOT NULL CHECK (owner > 0),
    request_id bytea NOT NULL CHECK (octet_length(request_id) = 16),
    UNIQUE (owner, request_id)
);

-- Store only active members. Historical posts carry their own author snapshot.
CREATE TABLE room_members (
    room bigint NOT NULL REFERENCES rooms,
    account bigint NOT NULL CHECK (account > 0),
    username text NOT NULL CHECK (octet_length(username) BETWEEN 1 AND 32),
    role integer NOT NULL CHECK (role IN (1, 2, 3)),
    PRIMARY KEY (room, account)
);
CREATE UNIQUE INDEX room_owner ON room_members (room) WHERE role = 1;
CREATE INDEX account_rooms ON room_members (account, room);

CREATE TABLE room_posts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    room bigint NOT NULL REFERENCES rooms,
    author bigint NOT NULL CHECK (author > 0),
    username text NOT NULL CHECK (octet_length(username) BETWEEN 1 AND 32),
    request_id bytea NOT NULL CHECK (octet_length(request_id) = 16),
    body text CHECK (octet_length(body) BETWEEN 1 AND 4096),
    body_hash bytea NOT NULL CHECK (octet_length(body_hash) = 32),
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (author, request_id)
);
-- A NULL body marks a deletion. Its retry key and digest remain reserved.
CREATE INDEX recent_posts ON room_posts (room, id) WHERE body IS NOT NULL;
