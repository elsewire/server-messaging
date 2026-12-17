-- Only new, ordinary-to-bot direct text enters this index. The existing
-- messages table remains the sole copy of the message and its attribution.
CREATE TABLE bot_updates (
    bot bigint NOT NULL CHECK (bot > 0),
    sender bigint NOT NULL CHECK (sender > 0 AND sender <> bot),
    message_id bigint NOT NULL REFERENCES messages,
    PRIMARY KEY (bot, message_id)
);
CREATE INDEX bot_contacts ON bot_updates (bot, sender);

-- Keep a single high water mark per bot. Acknowledging a message never
-- revokes contact or requires rewriting the acknowledged part of the feed.
CREATE TABLE bot_offsets (
    bot bigint PRIMARY KEY,
    confirmed bigint NOT NULL,
    FOREIGN KEY (bot, confirmed) REFERENCES bot_updates (bot, message_id)
);
