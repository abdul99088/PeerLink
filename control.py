
import socket
import threading


def start_control_server(port, command_queue):
    control_port = port + 20000

    def server():
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", control_port))
        sock.listen(10)

        print(f"[CONTROL] Listening on 127.0.0.1:{control_port}", flush=True)

        while True:
            try:
                connection, address = sock.accept()

                with connection:
                    data = b""

                    while b"\n" not in data and len(data) < 8192:
                        part = connection.recv(1024)
                        if not part:
                            break
                        data += part

                    command = data.split(b"\n", 1)[0].decode("utf-8").strip()

                    if command:
                        command_queue.put(command)
                        connection.sendall(b"Command delivered to peer.\n")

            except OSError as error:
                print(f"[CONTROL ERROR] {error}", flush=True)
                break

    thread = threading.Thread(target=server, daemon=True)
    thread.start()

    return control_port
