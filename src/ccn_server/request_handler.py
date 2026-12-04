"""NDJSON TCP request handler for connected messaging clients."""

from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import socketserver
import sqlite3
import threading
from typing import Any
import uuid

from .db_manager import databaseManager

clients: dict[str, "requestHandler"] = {}
clients_lock: threading.Lock = threading.Lock()


def logg(message: str) -> None:
    """Print formatted server log output."""
    print(f"==>\t{message}")


class requestHandler(socketserver.StreamRequestHandler):
    """Handles a single persistent client TCP connection using NDJSON framing."""

    def setup(self) -> None:
        super().setup()
        self.user_id: str | None = None
        self.username: str | None = None
        self.display_name: str | None = None
        self.socket_lock = threading.Lock()

        shared_db = getattr(self.server, "db_manager", None)
        if shared_db is not None:
            self.db_man: databaseManager = shared_db
            self._owns_db = False
        else:
            db_path = getattr(
                self.server,
                "db_path",
                Path(__file__).resolve().parent.parent.parent / "data" / "app.db",
            )
            self.db_man = databaseManager(db_path)
            self._owns_db = True

    def handle(self) -> None:
        """Read newline-delimited JSON frames and dispatch supported actions."""
        try:
            for raw_line in self.rfile:
                stripped = raw_line.strip()
                if not stripped:
                    continue

                try:
                    data = json.loads(stripped.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    logg(f"Invalid JSON frame from {self.client_address}: {exc}")
                    self._send_error("Invalid JSON frame.")
                    continue

                if not isinstance(data, dict):
                    self._send_error("Packet payload must be a JSON object.")
                    continue

                try:
                    self.route_data(data)
                except (KeyError, ValueError, TypeError, sqlite3.Error) as exc:
                    logg(f"Error handling packet from {self.client_address}: {exc}")
                    self._send_error(str(exc))
        except (ConnectionResetError, BrokenPipeError, OSError):
            logg(f"Client {self.client_address} disconnected abruptly.")

    def finish(self) -> None:
        """Mark disconnected client offline only if this handler still owns the session."""
        if self.user_id is not None:
            should_mark_offline = False
            with clients_lock:
                if clients.get(self.user_id) is self:
                    clients.pop(self.user_id, None)
                    should_mark_offline = True

            if should_mark_offline:
                self.offline()

        if getattr(self, "_owns_db", False):
            self.db_man.close()
        super().finish()

    def _write_json(self, target: "requestHandler", payload: dict[str, Any]) -> bool:
        """Thread-safely serialize and flush a JSON line to a client socket."""
        encoded = (json.dumps(payload, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        with target.socket_lock:
            try:
                target.wfile.write(encoded)
                target.wfile.flush()
                return True
            except (OSError, BrokenPipeError, ValueError):
                return False

    def _send_error(self, message: str) -> None:
        """Send a structured error notification back to the current client."""
        self._write_json(self, {"action": "error", "message": message})

    def route_data(self, data: dict[str, Any]) -> None:
        """Route incoming JSON packet based on its action field."""
        action = data.get("action")
        if action == "identify":
            self.identify_user(data)
            self.online()
            logg(f"Identity received for: {self.username}, ID {self.user_id}.")
            self.history_sync()
        elif action == "message":
            self.send_message(data)
        elif action == "query_user":
            self.query_user(data)
        else:
            logg(f"Action not recognized: {action!r}")
            raise ValueError(f"Unknown action: '{action}'.")

    def identify_user(self, data: dict[str, Any]) -> None:
        """Authenticate/register client session and store profile in SQLite."""
        user_id = str(data.get("user_id") or "").strip()
        username = str(data.get("username") or "").strip()
        if not user_id or not username:
            raise ValueError("identify requires non-empty 'user_id' and 'username'.")

        display_name = str(data.get("display_name") or "").strip() or username

        self.user_id = user_id
        self.username = username
        self.display_name = display_name

        with clients_lock:
            clients[self.user_id] = self

        self.db_man.insert_user(
            self.user_id,
            self.username,
            self.display_name,
            datetime.now().isoformat(),
        )

    def _broadcast_presence(self, is_online: bool) -> None:
        """Persist presence flag and broadcast user_status to all other connected clients."""
        if self.user_id is None:
            return

        if is_online:
            self.db_man.set_online(self.user_id)
        else:
            self.db_man.set_offline(self.user_id)

        with clients_lock:
            peers = [
                handler for uid, handler in clients.items()
                if uid != self.user_id
            ]

        status_packet = {
            "action": "user_status",
            "user_id": self.user_id,
            "is_online": 1 if is_online else 0,
        }
        for peer in peers:
            self._write_json(peer, status_packet)

    def online(self) -> None:
        """Set current user online and broadcast to connected peers."""
        self._broadcast_presence(True)

    def offline(self) -> None:
        """Set current user offline and broadcast to connected peers."""
        self._broadcast_presence(False)

    def query_user(self, data: dict[str, Any]) -> None:
        """Look up user existence/details by username or user_id and respond."""
        query_id = data.get("query_id")
        username = str(data.get("username") or "").strip().lstrip("@")
        target_user_id = str(data.get("user_id") or "").strip()

        if username:
            queried_user = self.db_man.query_user(username)
        elif target_user_id:
            queried_user = self.db_man.query_user_by_id(target_user_id)
        else:
            queried_user = None

        if queried_user is None:
            response: dict[str, Any] = {
                "action": "query_user_response",
                "query_id": query_id,
                "exists": 0,
                "user_id": target_user_id,
                "username": username,
                "display_name": "",
                "is_online": 0,
            }
        else:
            user_data = dict(queried_user)
            user_data.pop("timestamp", None)
            response = {
                **user_data,
                "action": "query_user_response",
                "query_id": query_id,
                "exists": 1,
            }

        self._write_json(self, response)

    def send_message(self, data: dict[str, Any]) -> None:
        """Persist outgoing message and relay to online recipient if connected."""
        if self.user_id is None:
            raise ValueError("Client must send 'identify' before sending messages.")

        receiver_id = str(
            data.get("receiver_id") or data.get("recipient_id") or ""
        ).strip()
        if not receiver_id:
            raise ValueError("message requires non-empty 'receiver_id'.")

        if "content" not in data or data["content"] is None:
            raise ValueError("message requires 'content'.")

        content = str(data["content"])
        message_id = str(data.get("message_id") or uuid.uuid4().hex[:12])
        timestamp = datetime.now().isoformat()

        self.db_man.insert_message(
            message_id,
            self.user_id,
            receiver_id,
            content,
            timestamp,
        )

        with clients_lock:
            recipient = clients.get(receiver_id)

        if recipient is None:
            return

        outbound_packet = {
            "action": "message",
            "message_id": message_id,
            "sender_id": self.user_id,
            "sender_username": self.username or "",
            "sender_display_name": self.display_name or "",
            "receiver_id": receiver_id,
            "content": content,
            "timestamp": timestamp,
        }
        if not self._write_json(recipient, outbound_packet):
            logg(f"OS Error when sending message to {receiver_id}.")

    def history_sync(self) -> None:
        """Send stored conversation history enriched with participant display names."""
        if self.user_id is None:
            return

        all_messages = self.db_man.get_all_messages(self.user_id)
        if not all_messages:
            return

        profile_cache: dict[str, dict[str, Any] | None] = {}

        def _get_profile(uid: str) -> dict[str, Any] | None:
            if uid not in profile_cache:
                profile_cache[uid] = self.db_man.query_user_by_id(uid) if uid else None
            return profile_cache[uid]

        normalized_messages = []
        for row in all_messages:
            msg = dict(row)
            msg.setdefault("receiver_id", msg.get("recipient_id", ""))
            sender = _get_profile(str(msg.get("sender_id") or ""))
            if sender:
                msg.setdefault("sender_username", sender.get("username", ""))
                msg.setdefault("sender_display_name", sender.get("display_name", ""))
                msg.setdefault("sender_is_online", sender.get("is_online", 0))
            receiver = _get_profile(str(msg.get("receiver_id") or ""))
            if receiver:
                msg.setdefault("receiver_username", receiver.get("username", ""))
                msg.setdefault("receiver_display_name", receiver.get("display_name", ""))
                msg.setdefault("receiver_is_online", receiver.get("is_online", 0))
            normalized_messages.append(msg)

        response = {
            "action": "history_sync",
            "messages": normalized_messages,
        }
        self._write_json(self, response)
