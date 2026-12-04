from .server_manager import serverManager


def main():
    HOST, PORT = "localhost", 9000

    server = serverManager(HOST, PORT)
    server.start_server()


if __name__ == "__main__":
    main()
