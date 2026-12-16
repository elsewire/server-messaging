CREATE TABLE messages (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sender bigint NOT NULL CHECK (sender > 0),
    recipient bigint NOT NULL CHECK (recipient > 0 AND recipient <> sender),
    sender_username text NOT NULL,
    recipient_username text NOT NULL,
    request_id bytea NOT NULL CHECK (octet_length(request_id) = 16),
    body text NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 4096),
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    delivered_at timestamptz,
    UNIQUE (sender, request_id)
);

CREATE TABLE inbox_events (
    cursor bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account bigint NOT NULL,
    message_id bigint NOT NULL REFERENCES messages,
    delivery boolean NOT NULL,
    UNIQUE (account, message_id, delivery)
);
CREATE INDEX inbox_events_page ON inbox_events (account, cursor);
