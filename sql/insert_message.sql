INSERT INTO
messages_t (
    message_id TEXT,
    sender_id INTEGER NOT NULL,
    receipient_id INTEGER NOT NULL,
    content TEXT,
    timestamp TEXT NOT NULL
    )
VALUES (?, ?, ?, ?, ?)