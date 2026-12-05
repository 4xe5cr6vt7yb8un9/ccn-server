"""TCP server lifecycle manager for ccn-server."""

from __future__ import annotations

from pathlib import Path
import socketserver

from .db_manager import databaseManager
from .request_handler import logg, requestHandler


class _ReusableThreadingTCPServer(socketserver.ThreadingTCPServer):
    """ThreadingTCPServer with SO_REUSEADDR and daemon worker threads configured pre-bind."""

    allow_reuse_address = True
    daemon_threads = True


class serverManager:
    """Initializes SQLite storage and manages the threaded TCP server lifecycle."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 9000,
        db_path: Path | str | None = None,
    ) -> None:
        self.host = host
        self.port = port

        default_db = Path(__file__).resolve().parent.parent.parent / "data" / "app.db"
        self.db_path = Path(db_path) if db_path is not None else default_db
        self.db_manager = databaseManager(self.db_path)
        self.db_manager.create_tables()
        self.server: _ReusableThreadingTCPServer | None = None
        logg("Finished server initializations. Ready for start-up.")

    def create_server(self) -> _ReusableThreadingTCPServer:
        """Bind and configure the TCP server instance without entering serve_forever."""
        srv = _ReusableThreadingTCPServer((self.host, self.port), requestHandler)
        srv.db_manager = self.db_manager  # type: ignore[attr-defined]
        srv.db_path = self.db_path  # type: ignore[attr-defined]
        self.server = srv
        return srv

    def start_server(self) -> None:
        """Bind server socket and serve incoming client connections until stopped."""
        with self.create_server() as srv:
            bound_host, bound_port = srv.server_address[:2]
            logg(f"Server started. Listening on {bound_host}:{bound_port}")
            srv.serve_forever()
