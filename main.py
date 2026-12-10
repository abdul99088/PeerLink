
import sys
import uuid
import shlex
import queue
import threading
from pathlib import Path

from config import DISCOVERY_PORT_OFFSET
from protocol.messages import MessageType
from protocol.manifest_transfer import (
    ManifestReceiver,
    split_manifest,
)
from protocol.chunk_receiver import ChunkReceiver
from protocol.chunk_request_service import ChunkRequestService
from protocol.distribution_service import DistributionService
from protocol.chunk_location_service import ChunkLocationService
from protocol.multi_source_downloader import MultiSourceDownloader

from networking.transport import UDPTransport
from networking.membership import MembershipManager

from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry

from control import start_control_server


def parse_bootstrap(value):
    try:
        host, port = value.rsplit(":", 1)
        return host, int(port)
    except ValueError:
        raise ValueError("Address format must be IP:PORT")


def send_manifest(transport, file_manager, file_id, address):
    """Send a file manifest to a downloader."""

    manifest = file_manager.get_manifest(file_id)
    fragments = split_manifest(manifest)

    print(f"\n[MANIFEST SENDING] {manifest['filename']}")
    print(f"[DESTINATION] {address}")

    for index, payload in enumerate(fragments, start=1):
        success = transport.send_reliable(
            MessageType.FILE_ADVERTISE,
            payload,
            address,
            timeout=1.0,
            max_retries=5
        )

        if not success:
            raise RuntimeError(
                f"Manifest fragment {index} failed."
            )

    print("[MANIFEST SENT] Downloader can now access file metadata.")


def main():

    if len(sys.argv) not in (3, 4):
        print("Usage:")
        print("  python main.py A 5001")
        print("  python main.py B 5002 127.0.0.1:15001")
        return

    peer_name = sys.argv[1].upper()

    try:
        local_port = int(sys.argv[2])

        if not 1024 <= local_port <= 55535:
            raise ValueError("Port must be between 1024 and 55535.")

        bootstrap = (
            parse_bootstrap(sys.argv[3])
            if len(sys.argv) == 4
            else None
        )

    except ValueError as error:
        print(f"[CONFIG ERROR] {error}")
        return

    if not peer_name or len(peer_name.encode("utf-8")) > 16:
        print("[CONFIG ERROR] Peer name must be 1-16 UTF-8 bytes.")
        return

    peer_id = uuid.uuid4().bytes

    discovery_port = local_port + DISCOVERY_PORT_OFFSET

    # Each peer has its own persistent storage directory.
    file_manager = FileManager(
        root_directory=Path("peer_data") / peer_name
    )

    registry = ChunkLocationRegistry()

    transport = UDPTransport(
        peer_id=peer_id,
        port=local_port
    )

    membership = MembershipManager(
        peer_id=peer_id,
        peer_name=peer_name,
        peer_port=local_port
    )

    # Register incoming manifest and chunk handlers.
    manifest_receiver = ManifestReceiver(file_manager)
    chunk_receiver = ChunkReceiver(file_manager)

    transport.register_handler(
        MessageType.FILE_ADVERTISE,
        manifest_receiver.handle_packet
    )

    transport.register_handler(
        MessageType.CHUNK_DATA,
        chunk_receiver.handle_packet
    )

    # Allow peers to serve requested chunks.
    chunk_request_service = ChunkRequestService(
        transport,
        file_manager
    )
    chunk_request_service.register()

    # Chunk-location discovery.
    location_service = ChunkLocationService(
        transport,
        registry
    )

    distributor = DistributionService(
        transport,
        file_manager,
        registry
    )

    downloader = MultiSourceDownloader(
        transport,
        file_manager,
        location_service
    )

    registered_files = set()

    # --------------------------------------------------
    # EXTERNAL COMMAND CONTROL
    # --------------------------------------------------

    command_queue = queue.Queue()

    def console_reader():
        """Read commands from the peer's own terminal."""
        while True:
            try:
                command = input("\nYou: ")
                command_queue.put(command)
            except EOFError:
                break

    threading.Thread(
        target=console_reader,
        daemon=True
    ).start()

    control_port = start_control_server(
        local_port,
        command_queue
    )

    # --------------------------------------------------
    # STARTUP INFORMATION
    # --------------------------------------------------

    print(f"\n{'=' * 48}")
    print(f"PeerLink: {peer_name}")
    print(f"Peer ID: {peer_id.hex()}")
    print(f"Chat port: {local_port}")
    print(f"Discovery port: {discovery_port}")
    print(f"Control port: {control_port}")
    print(f"Storage: {Path('peer_data') / peer_name}")
    print(f"{'=' * 48}")

    if bootstrap:
        membership.join_network(bootstrap)
    else:
        print("\n[BOOTSTRAP] Ready to accept joining peers.")

    print("\nCommands:")
    print("  /peers")
    print("  /files")
    print('  /share "FILE_PATH"')
    print("  /manifest FILE_ID IP:PORT")
    print('  /download FILE_ID OWNER_IP:PORT "OUTPUT_PATH"')
    print("  /quit")
    print("\nExternal commands are also supported.")
    print("Any other text is sent as a group chat message.")

    # --------------------------------------------------
    # COMMAND PROCESSING
    # --------------------------------------------------

    try:
        while True:

            line = command_queue.get().strip()

            if not line:
                continue

            try:
                args = shlex.split(line, posix=False)

                args = [
                    arg.strip('"').strip("'")
                    for arg in args
                ]

            except ValueError as error:
                print(f"[COMMAND ERROR] {error}")
                continue

            command = args[0].lower()

            # ------------------------------------------
            # QUIT
            # ------------------------------------------

            if command == "/quit":
                print("[SHUTDOWN] Closing peer.")
                break

            # ------------------------------------------
            # SHOW PEERS
            # ------------------------------------------

            elif command == "/peers":
                membership.print_peers()

            # ------------------------------------------
            # SHOW LOCAL FILES
            # ------------------------------------------

            elif command == "/files":

                files = file_manager.list_files()

                print("\n[LOCAL FILES]")

                if not files:
                    print("No files available.")
                else:
                    for item in files:
                        print(item)

            # ------------------------------------------
            # SHARE A FILE
            # ------------------------------------------

            elif command == "/share":

                if len(args) != 2:
                    print('Usage: /share "FILE_PATH"')
                    continue

                source_path = Path(args[1])

                if not source_path.is_file():
                    print(f"[ERROR] File not found: {source_path}")
                    continue

                peers = membership.get_peers()

                if len(peers) < 3:
                    print(
                        "[ERROR] Need at least three connected "
                        "storage peers for replication factor 2."
                    )
                    continue

                try:
                    manifest = file_manager.add_file(source_path)
                    file_id = manifest["file_id"]

                    peer_addresses = {}

                    for peer in peers:

                        if peer.name in peer_addresses:
                            raise RuntimeError(
                                f"Duplicate peer name: {peer.name}"
                            )

                        peer_addresses[peer.name] = (
                            peer.host,
                            peer.port
                        )

                    print("\n[FILE IMPORTED]")
                    print(f"Filename: {manifest['filename']}")
                    print(f"File ID: {file_id}")
                    print(f"Size: {manifest['file_size']} bytes")
                    print(f"Chunks: {manifest['chunk_count']}")

                    plan = distributor.distribute(
                        file_id=file_id,
                        peer_addresses=peer_addresses,
                        owner_peer_id=peer_name,
                        replication_factor=2
                    )

                    if file_id not in registered_files:

                        distributor.register_membership_handler(
                            membership,
                            file_id,
                            replication_factor=2
                        )

                        registered_files.add(file_id)

                    print("\n[SHARE SUCCESSFUL]")
                    print(f"File ID: {file_id}")
                    print(f"Storage peers: {len(peer_addresses)}")
                    print(f"Chunks assigned: {len(plan)}")

                    print(
                        "\nUse /manifest on this owner peer "
                        "to send metadata to a downloader."
                    )

                except Exception as error:
                    print(f"\n[SHARE FAILED] {error}")

            # ------------------------------------------
            # SEND MANIFEST
            # ------------------------------------------

            elif command == "/manifest":

                if len(args) != 3:
                    print("Usage: /manifest FILE_ID IP:PORT")
                    continue

                try:
                    address = parse_bootstrap(args[2])

                    send_manifest(
                        transport,
                        file_manager,
                        args[1],
                        address
                    )

                except Exception as error:
                    print(f"[MANIFEST FAILED] {error}")

            # ------------------------------------------
            # DOWNLOAD
            # ------------------------------------------

            elif command == "/download":

                if len(args) != 4:
                    print(
                        'Usage: /download FILE_ID OWNER_IP:PORT '
                        '"OUTPUT_PATH"'
                    )
                    continue

                file_id = args[1]

                try:
                    owner_address = parse_bootstrap(args[2])
                    output_path = Path(args[3])

                    manifest = file_manager.get_manifest(file_id)

                    print(
                        f"\n[DOWNLOADING] {manifest['filename']}"
                    )

                    result = downloader.download_from_peer(
                        file_id=file_id,
                        metadata_address=owner_address,
                        output_path=output_path,
                        timeout=20.0,
                        location_timeout=8.0
                    )

                    print(f"\n[SUCCESS] File saved to: {result}")

                except Exception as error:
                    print(f"\n[DOWNLOAD FAILED] {error}")

                    print(
                        "Check that the manifest was received, "
                        "the owner is online, and replicas are available."
                    )

            # ------------------------------------------
            # GROUP CHAT
            # ------------------------------------------

            elif command.startswith("/"):

                print("[UNKNOWN COMMAND]")

            else:

                peers = membership.get_peers()

                if not peers:
                    print("[INFO] No other peers discovered yet.")
                    continue

                print(
                    f"[GROUP SEND] Sending to {len(peers)} peers."
                )

                for peer in peers:

                    success = transport.send_reliable(
                        message_type=MessageType.CHAT,
                        payload=line.encode("utf-8"),
                        destination=(peer.host, peer.port)
                    )

                    if success:
                        print(
                            f"[DELIVERED] Acknowledged by {peer.name}"
                        )
                    else:
                        print(
                            f"[FAILED] Could not reach {peer.name}"
                        )

    except KeyboardInterrupt:
        print("\nPeer interrupted by user.")

    finally:
        membership.close()
        transport.close()


if __name__ == "__main__":
    main()
