CREATE TABLE IF NOT EXISTS
users_t (
    user_id TEXT PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    display_name TEXT NOT NULL,
    is_online INTEGER DEFAULT 0,
    timestamp TEXT
    )
