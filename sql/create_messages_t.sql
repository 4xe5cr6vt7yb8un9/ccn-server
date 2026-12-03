CREATE TABLE IF NOT EXISTS
messages_t (
    message_id TEXT PRIMARY KEY,
    sender_id TEXT NOT NULL,
    recipient_id TEXT NOT NULL,
    content TEXT,
    timestamp TEXT NOT NULL
    )
