CREATE TABLE secret_envelopes (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sender bigint NOT NULL CHECK (sender > 0),
    sender_mailbox bytea NOT NULL CHECK (octet_length(sender_mailbox) = 32),
    recipient bigint NOT NULL CHECK (recipient > 0 AND recipient <> sender),
    recipient_mailbox bytea NOT NULL CHECK (octet_length(recipient_mailbox) = 32),
    request_id bytea NOT NULL CHECK (octet_length(request_id) = 16),
    ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) BETWEEN 1 AND 8192),
    UNIQUE (sender, sender_mailbox, request_id)
);

CREATE INDEX secret_inbox ON secret_envelopes (recipient, recipient_mailbox, id);
