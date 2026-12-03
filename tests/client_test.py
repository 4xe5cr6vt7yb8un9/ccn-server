import json
import socket
from pathlib import Path

HOST, PORT = "localhost", 9000
# data = "hello foo!"
data_path = Path(__file__).parent / "test_identity.json"
with open(data_path, "r") as file:
    data = json.load(file)
    data = json.dumps(data)

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
    sock.connect((HOST, PORT))
    sock.sendall((data + "\n").encode())
    response = sock.recv(1024).decode()
    print(f"Received: {response}")
