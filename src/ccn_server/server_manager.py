import socketserver
from pathlib import Path

from ccn_server.db_manager import databaseManager
from ccn_server.request_handler import logg, requestHandler


class serverManager:
    def __init__(self, host, port):
        # network stuff
        self.host = host
        self.port = port

        # database stuff
        self.db_path = Path(__file__).parent.parent / "data" / "app.db"
        self.db_manager = databaseManager(self.db_path)
        self.db_manager.create_tables()
        logg("Finished server initializations. Ready for start-up.")

    def start_server(self):
        # init server socket to receive messages
        with socketserver.ThreadingTCPServer((self.host, self.port), requestHandler) as self.server:
            self.server.allow_reuse_address = True  # shortens "port in use" delay/error

            logg(f"Server started. Listening on {self.host}:{self.port}")
            self.server.serve_forever()
