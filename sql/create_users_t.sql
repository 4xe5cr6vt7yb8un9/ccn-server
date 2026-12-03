CREATE TABLE IF NOT EXISTS
users_t (
    user_id TEXT PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    display_name TEXT NOT NULL,
    is_online INTEGER DEFAULT 0,
    time_updated TEXT,
    time_created TEXT
    )
