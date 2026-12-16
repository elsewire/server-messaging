-- Keep legacy messages and their cursors. The Attachment protobuf is a
-- snapshot so catch-up never requires an object store lookup.
ALTER TABLE messages ADD COLUMN attachment bytea;
ALTER TABLE messages DROP CONSTRAINT messages_body_check;
ALTER TABLE messages ADD CONSTRAINT messages_body_check CHECK (
    octet_length(body) <= 4096 AND (attachment IS NOT NULL OR octet_length(body) > 0)
);

-- Keep reservation cost independent of the sender's accepted file history.
CREATE TABLE media_usage (
    sender bigint PRIMARY KEY CHECK (sender > 0),
    reserved bigint NOT NULL CHECK (reserved >= 0)
);

CREATE TABLE uploads (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sender bigint NOT NULL REFERENCES media_usage,
    recipient bigint NOT NULL CHECK (recipient > 0 AND recipient <> sender),
    request_id bytea NOT NULL CHECK (octet_length(request_id) = 16),
    attachment bytea NOT NULL,
    caption text NOT NULL,
    size bigint NOT NULL CHECK (size > 0),
    received bigint NOT NULL DEFAULT 0 CHECK (received BETWEEN 0 AND size),
    hash_state bytea,
    expires_at timestamptz NOT NULL DEFAULT clock_timestamp() + interval '24 hours',
    message_id bigint UNIQUE REFERENCES messages,
    expiring boolean NOT NULL DEFAULT false,
    CHECK (message_id IS NULL OR (received = size AND NOT expiring)),
    UNIQUE (sender, request_id)
);

CREATE INDEX uploads_cleanup ON uploads (expires_at) WHERE message_id IS NULL;
CREATE TABLE media_chunks (
    upload_id bigint NOT NULL REFERENCES uploads ON DELETE CASCADE,
    start_byte bigint NOT NULL CHECK (start_byte >= 0),
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    PRIMARY KEY (upload_id, start_byte)
);
