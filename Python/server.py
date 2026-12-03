import json
import socketserver
import threading
from datetime import datetime
from pathlib import Path

from db_manager import databaseManager

clients: dict = {}
clients_lock: threading.Lock = threading.Lock()


def log(message):
    print(f"==>\t{message}")


class requestHandler(socketserver.StreamRequestHandler):
    def setup(self):
        super().setup()
        self.user_id = None
        self.db_man = databaseManager(Path(__file__).parent.parent / "data" / "app.db")
        self.socket_lock = threading.Lock()

    def handle(self):
        try:
            for line in self.rfile:
                data = json.loads(line)
                print(f"Received: {data}")
                self.route_data(data)
        except ConnectionResetError:
            log(f"Client {self.client_address} disconnected abruptly.")

    def finish(self):
        self.db_man.set_offline(self.user_id)
        with clients_lock:
            if self in clients:
                clients.pop(self.user_id)
        super().finish()

    def route_data(self, data):
        action = data["action"]
        if action == "identify":
            self.identify_user(data)
            log(f"Identity received for: {data['username']}, ID {data['user_id']}.")
            self.history_sync()
        elif action == "message":
            self.send_message(data)
        elif action == "query_user":
            # WIP
            log("querying user")
        else:
            log("action not recognized!")
            raise ValueError(f"Unknown action: '{action}'.")

    def identify_user(self, data):
        # save who this is
        self.user_id = data["user_id"]
        self.username = data["username"]
        self.display_name = data["display_name"]
        with clients_lock:
            clients[self.user_id] = self
        self.db_man.insert_user(
            self.user_id,
            self.username,
            self.display_name,
            datetime.now().isoformat(),
        )
        
        # set self online and broadcast to all clients
        self.db_man.set_online(self.user_id)
        with clients_lock:
            clients_copy = clients
        clients_copy.pop(self.user_id)
        status_packet = {"user_id":self.user_id, "is_online":1}

        for client in clients_copy:
            with client.socket_lock:
                client.wfile.write((json.dumps(status_packet) + "\n").encode())

    def history_sync(self):
        all_messages = self.db_man.get_all_messages(self.user_id)
        if not all_messages:
            return
        for message in all_messages:  # reply to user's socket with each message individually
            # append each message into larger dict
            # format dict with json dumps
            # send one package with all messages
            
            with self.socket_lock:
                self.wfile.write((json.dumps(message) + "\n").encode())
    
    def query_user(self, data):
        query_id = data.get("query_id")
        username = data.get("username")
        queried_user = self.db_man.query_user(username)

        queried_user_response = {}
        queried_user_response["query_id"] = query_id
        queried_user_response["exists"] = 1
        queried_user_response["user_id"] = queried_user["user_id"]



    def send_message(self, data):
        message_id = data["message_id"]
        content = data["content"]
        recipient_id = data["recipient_id"]
        timestamp = datetime.now().isoformat()
        self.db_man.insert_message(message_id, self.user_id, recipient_id, content, timestamp)

        with clients_lock:
            recipient = clients[recipient_id]
            if recipient is None:
                return  # if not online, then exit. message was already stored

        # build & send message to recipient
        with recipient.socket_lock:
            try:
                package: dict = data
                package["action"] = "message"
                package["timestamp"] = timestamp
                package["sender_id"] = self.user_id
                recipient.wfile.write((json.dumps(package) + "\n").encode())

            except OSError:
                log("OS Error when sending messages.")


class serverManager:
    def __init__(self, host, port):
        # network stuff
        self.host = host
        self.port = port

        # database stuff
        self.db_path = Path(__file__).parent.parent / "data" / "app.db"
        self.db_manager = databaseManager(self.db_path)
        self.db_manager.create_tables()
        log("Finished server initializations. Ready for start-up.")

    def start_server(self):
        # init server socket to receive messages
        with socketserver.ThreadingTCPServer((self.host, self.port), requestHandler) as self.server:
            self.server.allow_reuse_address = True  # shortens "port in use" delay/error
            
            log(f"Server started. Listening on {self.host}:{self.port}")
            self.server.serve_forever()
