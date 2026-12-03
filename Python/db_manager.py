import sqlite3
from pathlib import Path


class databaseManager:
    def __init__(self, path):
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row

        # SQL files - table schema, queries, inserts, etc.
        self.sql_dir = Path(__file__).parent.parent / "sql"
        self.create_users_t = (self.sql_dir / "create_users_t.sql").read_text().replace("\n", " ")
        self.create_messages_t = (
            (self.sql_dir / "create_messages_t.sql").read_text().replace("\n", " ")
        )

        self.insert_user_sql = (self.sql_dir / "insert_user.sql").read_text().replace("\n", " ")
        self.insert_message_sql = (
            (self.sql_dir / "insert_message.sql").read_text().replace("\n", " ")
        )
        self.get_all_messages_sql = (
            (self.sql_dir / "get_all_messages.sql").read_text().replace("\n", " ")
        )
        self.get_latest_message_sql = (
            (self.sql_dir / "get_latest_message.sql").read_text().replace("\n", " ")
        )

    def create_tables(self):
        cursor = self.conn.cursor()
        cursor.execute(self.create_users_t)
        cursor.execute(self.create_messages_t)
        cursor.close()

    def insert_user(self, user_id, username, display_name, timestamp):
        with self.conn:
            self.conn.execute(self.insert_user_sql, (user_id, username, display_name, timestamp))

    def insert_message(self, message_id, sender_id, recipient_id, content, timestamp):
        with self.conn:
            self.conn.execute(
            self.insert_message_sql,
            (message_id, sender_id, recipient_id, content, timestamp),
        )
        
    def get_all_messages(self, user_id):
        cursor = self.conn.cursor()
        cursor.execute(self.get_all_messages_sql, (user_id,))
        all_messages = cursor.fetchall()
        return all_messages

    def get_latest_message(self, user_id):
        cursor = self.conn.cursor()
        cursor.execute(self.get_latest_message_sql, (user_id,))
        latest_message = cursor.fetchall()
        return latest_message

    def set_online(self, user_id):
        cursor = self.conn.cursor()
        cursor.execute("UPDATE users_t SET is_online = 1 WHERE user_id = ?", (user_id,))
        # cursor.commit()
        cursor.close()

    def set_offline(self, user_id):
        cursor = self.conn.cursor()
        cursor.execute("UPDATE users_t SET is_online = 0 WHERE user_id = ?", (user_id,))
        # cursor.commit() 
        cursor.close()
