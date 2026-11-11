
import sys

from config import (
    LOCALHOST,
    DISCOVERY_PORT_OFFSET,
)

from protocol.messages import MessageType
from networking.transport import UDPTransport
from networking.membership import MembershipManager

import uuid


def parse_bootstrap(value):

    try:

        host, port = value.rsplit(":", 1)

        return (
            host,
            int(port)
        )

    except ValueError:

        raise ValueError(
            "Bootstrap format must be IP:PORT"
        )


def main():

    if len(sys.argv) not in (3, 4):

        print("Usage:")
        print("  python main.py A 5001")
        print(
            "  python main.py B 5002 "
            "127.0.0.1:15001"
        )

        return

    peer_name = sys.argv[1].upper()

    try:

        local_port = int(sys.argv[2])

        if not 1024 <= local_port <= 55535:
            raise ValueError

        bootstrap = (
            parse_bootstrap(sys.argv[3])
            if len(sys.argv) == 4
            else None
        )

    except ValueError as error:

        print(f"[CONFIG ERROR] {error}")
        return

    peer_id = uuid.uuid4().bytes

    discovery_port = (
        local_port + DISCOVERY_PORT_OFFSET
    )

    # Start UDP chat transport.
    transport = UDPTransport(
        peer_id=peer_id,
        port=local_port
    )

    # Start membership manager.
    membership = MembershipManager(
        peer_id=peer_id,
        peer_name=peer_name,
        peer_port=local_port
    )

    print(f"\nPeer {peer_name} is running.")
    print(f"Peer ID: {peer_id.hex()}")
    print(f"Chat port: {local_port}")
    print(f"Discovery port: {discovery_port}")

    if bootstrap:

        membership.join_network(
            bootstrap
        )

    else:

        print(
            "\n[BOOTSTRAP] This peer is ready "
            "to accept joining peers."
        )

    print("\nCommands:")
    print("  /peers  - Show connected peers")
    print("  /quit   - Exit PeerLink")
    print("\nAny other text is sent to all known peers.")

    try:

        while True:

            message = input("\nYou: ")

            if message.strip().lower() == "/quit":
                break

            if message.strip().lower() == "/peers":

                membership.print_peers()
                continue

            if not message.strip():
                continue

            peers = membership.get_peers()

            if not peers:

                print(
                    "[INFO] No other peers discovered yet."
                )
                continue

            print(
                f"[GROUP SEND] Sending to "
                f"{len(peers)} peers."
            )

            for peer in peers:

                success = transport.send_reliable(
                    message_type=MessageType.CHAT,
                    payload=message.encode("utf-8"),
                    destination=(
                        peer.host,
                        peer.port
                    )
                )

                if success:

                    print(
                        f"[DELIVERED] Message acknowledged "
                        f"by {peer.name}."
                    )

                else:

                    print(
                        f"[FAILED] Could not deliver "
                        f"message to {peer.name}."
                    )

    except KeyboardInterrupt:

        print("\nPeer interrupted by user.")

    finally:

        membership.close()
        transport.close()


if __name__ == "__main__":
    main()
