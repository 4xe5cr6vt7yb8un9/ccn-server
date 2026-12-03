CREATE TABLE IF NOT EXISTS
messages_t (
    message_id TEXT PRIMARY KEY,
    sender_id INTEGER NOT NULL,
    recipient_id INTEGER NOT NULL,
    content TEXT,
    timestamp TEXT NOT NULL
    )
