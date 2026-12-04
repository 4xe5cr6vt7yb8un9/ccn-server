import json
import socketserver
import threading
from datetime import datetime
from pathlib import Path

from db_manager import databaseManager

clients: dict = {}
clients_lock: threading.Lock = threading.Lock()


def logg(message):
    print(f"==>\t{message}")


class requestHandler(socketserver.StreamRequestHandler):
    ## PARENT CLASS FUNCTIONS
    def setup(self):
        super().setup()
        self.user_id = None
        self.db_man = databaseManager(Path(__file__).parent.parent.parent / "data" / "app.db")
        self.socket_lock = threading.Lock()

    def handle(self):
        try:
            for line in self.rfile:
                data = json.loads(line)
                print(f"Received: {data}")
                self.route_data(data)
        except ConnectionResetError:
            logg(f"Client {self.client_address} disconnected abruptly.")

    def finish(self):
        self.offline()
        with clients_lock:
            clients.pop(self.user_id)
        super().finish()

    ## CUSTOM FUNCTIONS
    def route_data(self, data):
        action = data["action"]
        if action == "identify":
            self.identify_user(data)
            self.online()
            logg(f"Identity received for: {data['username']}, ID {data['user_id']}.")
            self.history_sync()
        elif action == "message":
            self.send_message(data)
        elif action == "query_user":
            self.query_user(data)
        else:
            logg("action not recognized!")
            raise ValueError(f"Unknown action: '{action}'.")

    def identify_user(self, data):
        # save who this is
        self.user_id = data["user_id"]
        self.username = data["username"]
        self.display_name = data["display_name"]
        with clients_lock:
            clients[self.user_id] = self

        self.db_man.insert_user(  # reinsert user with INSERT OR IGNORE
            self.user_id,
            self.username,
            self.display_name,
            datetime.now().isoformat(),
        )

    def online(self):  # set self online and broadcast to all clients
        self.db_man.set_online(self.user_id)
        with clients_lock:
            clients_copy = clients.copy()
        clients_copy.pop(self.user_id)
        status_packet = {"action": "user_status", "user_id": self.user_id, "is_online": 1}

        for client in clients_copy:
            with clients_copy[client].socket_lock:
                clients_copy[client].wfile.write((json.dumps(status_packet) + "\n").encode())

    def offline(self):  # set self online and broadcast to all clients
        self.db_man.set_offline(self.user_id)
        with clients_lock:
            clients_copy = clients.copy()
        clients_copy.pop(self.user_id)

        status_packet = {"action": "user_status", "user_id": self.user_id, "is_online": 0}
        for client in clients_copy:
            with clients_copy[client].socket_lock:
                clients_copy[client].wfile.write((json.dumps(status_packet) + "\n").encode())

    def query_user(self, data):
        query_id = data.get("query_id")
        username = data.get("username")
        queried_user = self.db_man.query_user(username)

        queried_user_response = dict(queried_user)
        queried_user_response.pop("timestamp")
        queried_user_response["action"] = "query_user_response"
        queried_user_response["query_id"] = query_id
        if queried_user:
            queried_user_response["exists"] = 1
        else:
            queried_user_response["exists"] = 0
        with self.socket_lock:
            self.wfile.write((json.dumps(queried_user_response) + "\n").encode())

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
                logg("OS Error when sending messages.")

    def history_sync(self): # put all messages in a packet and send it
        all_messages = self.db_man.get_all_messages(self.user_id)
        if not all_messages:
            return
        
        response = {}
        response["action"] = "history_sync"
        response["messages"] = []
        for row in all_messages:  
            response["messages"].append(dict(row))

        with self.socket_lock:
            self.wfile.write((json.dumps(response) + "\n").encode())
