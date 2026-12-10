import socket
import sys

if len(sys.argv) < 3:
    print('Usage: python control_client.py PEER_PORT "COMMAND"')
    raise SystemExit(1)

peer_port = int(sys.argv[1])
command = " ".join(sys.argv[2:])

control_port = peer_port + 20000

with socket.create_connection(
    ("127.0.0.1", control_port),
    timeout=5
) as sock:

    sock.sendall(command.encode("utf-8") + b"\n")

    response = sock.recv(1024).decode("utf-8")
    print(response.strip())