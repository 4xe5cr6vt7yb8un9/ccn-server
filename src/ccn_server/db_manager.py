"""Thread-safe SQLite database manager for ccn-server."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
from typing import Any


class databaseManager:
    """Thread-safe SQLite repository managing users and chat messages."""

    def __init__(self, path: Path | str) -> None:
        self.db_path = Path(path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()

        # SQL files - table schema, queries, inserts, etc.
        self.sql_dir = Path(__file__).resolve().parent.parent.parent / "sql"
        self.create_users_t = self._load_sql("create_users_t.sql")
        self.create_messages_t = self._load_sql("create_messages_t.sql")
        self.insert_user_sql = self._load_sql("insert_user.sql")
        self.query_user_sql = self._load_sql("query_user.sql")
        self.insert_message_sql = self._load_sql("insert_message.sql")
        self.get_all_messages_sql = self._load_sql("get_all_messages.sql")
        self.get_latest_message_sql = self._load_sql("get_latest_message.sql")

        self._configure_database()

    def _load_sql(self, filename: str) -> str:
        """Load a SQL template file and normalize newlines to spaces."""
        return (self.sql_dir / filename).read_text(encoding="utf-8").replace("\n", " ").strip()

    def _configure_database(self) -> None:
        """Enable WAL mode for safe concurrent multi-thread access."""
        with self._lock, self._get_connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")

    @contextmanager
    def _get_connection(self) -> Generator[sqlite3.Connection, None, None]:
        """Yield a per-operation SQLite connection and ensure deterministic closure."""
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def close(self) -> None:
        """Close hook retained for lifecycle compatibility (connections close per call)."""

    def create_tables(self) -> None:
        """Initialize users_t and messages_t tables if they do not exist."""
        with self._lock, self._get_connection() as conn:
            conn.execute(self.create_users_t)
            conn.execute(self.create_messages_t)

    def insert_user(
        self,
        user_id: str,
        username: str,
        display_name: str,
        timestamp: str,
    ) -> None:
        """Register or update user profile without failing on username collisions."""
        with self._lock, self._get_connection() as conn:
            try:
                conn.execute(
                    self.insert_user_sql,
                    (user_id, username, display_name, timestamp),
                )
            except sqlite3.IntegrityError:
                # Ignore username collision owned by a different user_id
                pass

    def _set_presence(self, user_id: str, is_online: bool) -> None:
        """Update user's online status flag."""
        with self._lock, self._get_connection() as conn:
            conn.execute(
                "UPDATE users_t SET is_online = ? WHERE user_id = ?",
                (1 if is_online else 0, user_id),
            )

    def set_online(self, user_id: str) -> None:
        """Mark user as online in users_t."""
        self._set_presence(user_id, True)

    def set_offline(self, user_id: str) -> None:
        """Mark user as offline in users_t."""
        self._set_presence(user_id, False)

    def query_user(self, username: str) -> dict[str, Any] | None:
        """Look up a user by exact username and return a dict or None."""
        with self._lock, self._get_connection() as conn:
            row = conn.execute(self.query_user_sql, (username,)).fetchone()
            return dict(row) if row is not None else None

    def query_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        """Look up a user by exact user_id and return a dict or None."""
        with self._lock, self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM users_t WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def insert_message(
        self,
        message_id: str,
        sender_id: str,
        recipient_id: str,
        content: str,
        timestamp: str,
    ) -> None:
        """Persist a chat message idempotently."""
        with self._lock, self._get_connection() as conn:
            conn.execute(
                self.insert_message_sql,
                (message_id, sender_id, recipient_id, content, timestamp),
            )

    def get_all_messages(self, user_id: str) -> list[dict[str, Any]]:
        """Retrieve all messages sent or received by user_id."""
        with self._lock, self._get_connection() as conn:
            rows = conn.execute(self.get_all_messages_sql, (user_id, user_id)).fetchall()
            return [dict(row) for row in rows]

    def get_latest_message(self, user_id: str) -> dict[str, Any] | None:
        """Retrieve the most recent message sent or received by user_id."""
        with self._lock, self._get_connection() as conn:
            row = conn.execute(self.get_latest_message_sql, (user_id, user_id)).fetchone()
            return dict(row) if row is not None else None
