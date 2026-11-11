
import socket
import struct
import threading
import time

from dataclasses import dataclass

from config import (
    LOCALHOST,
    DISCOVERY_PORT_OFFSET,
    HEARTBEAT_INTERVAL,
    PEER_TIMEOUT,
    MAX_PAYLOAD_SIZE,
)

from protocol.codec import encode_packet, decode_packet, ProtocolError
from protocol.messages import MessageType, Packet


# JOIN payload:
# IP address = 4 bytes
# Peer port = 2 bytes
# Name length = 1 byte
JOIN_HEADER = struct.Struct("!4sHB")

# PEER_LIST:
# Peer count = 2 bytes
PEER_COUNT = struct.Struct("!H")

# Each peer entry:
# Peer ID = 16 bytes
# IPv4 address = 4 bytes
# Port = 2 bytes
# Name length = 1 byte
PEER_ENTRY = struct.Struct("!16s4sHB")


@dataclass
class PeerInfo:

    peer_id: bytes
    host: str
    port: int
    name: str
    last_seen: float

    @property
    def discovery_address(self):

        return (
            self.host,
            self.port + DISCOVERY_PORT_OFFSET
        )


class MembershipManager:

    def __init__(self, peer_id, peer_name, peer_port):

        self.peer_id = peer_id
        self.peer_name = peer_name
        self.peer_port = peer_port

        self.discovery_port = (
            peer_port + DISCOVERY_PORT_OFFSET
        )

        self.sock = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM
        )

        self.sock.bind(
            (LOCALHOST, self.discovery_port)
        )

        self.sock.settimeout(0.5)

        self.peers = {}

        self.peer_lock = threading.Lock()
        self.sequence_lock = threading.Lock()

        self.next_sequence = 1

        self.running = True
        self.stop_event = threading.Event()

        # Receiver thread
        self.receiver_thread = threading.Thread(
            target=self._receive_loop,
            daemon=True
        )

        # Heartbeat and failure detection thread
        self.heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            daemon=True
        )

        self.receiver_thread.start()
        self.heartbeat_thread.start()

        print(
            f"[DISCOVERY] Listening on "
            f"{LOCALHOST}:{self.discovery_port}"
        )

    def _next_seq(self):

        with self.sequence_lock:

            sequence = self.next_sequence

            self.next_sequence = (
                self.next_sequence + 1
            ) & 0xFFFFFFFF

            return sequence

    def _send_packet(
        self,
        message_type,
        payload,
        destination,
        flags=0,
        sender_id=None
    ):

        if not self.running:
            return

        packet = Packet(
            message_type=message_type,
            sender_id=(
                sender_id
                if sender_id is not None
                else self.peer_id
            ),
            sequence_number=self._next_seq(),
            payload=payload,
            flags=flags
        )

        try:

            encoded = encode_packet(packet)

            self.sock.sendto(
                encoded,
                destination
            )

        except (OSError, ProtocolError) as error:

            if self.running:
                print(
                    f"[DISCOVERY SEND ERROR] {error}"
                )

    def _make_join_payload(self):

        name_bytes = self.peer_name.encode("utf-8")

        if len(name_bytes) > 255:
            raise ValueError("Peer name is too long.")

        return (
            JOIN_HEADER.pack(
                socket.inet_aton(LOCALHOST),
                self.peer_port,
                len(name_bytes)
            )
            + name_bytes
        )

    def join_network(self, bootstrap_address):

        payload = self._make_join_payload()

        # JOIN flag 1 means:
        # This peer requests membership information.

        self._send_packet(
            MessageType.JOIN,
            payload,
            bootstrap_address,
            flags=1
        )

        print(
            f"[JOIN REQUEST] Contacting bootstrap peer "
            f"{bootstrap_address}"
        )

    def _upsert_peer(
        self,
        peer_id,
        host,
        port,
        name
    ):

        if peer_id == self.peer_id:
            return

        now = time.monotonic()

        with self.peer_lock:

            existing = self.peers.get(peer_id)

            if existing:

                existing.host = host
                existing.port = port
                existing.name = name
                existing.last_seen = now

            else:

                self.peers[peer_id] = PeerInfo(
                    peer_id=peer_id,
                    host=host,
                    port=port,
                    name=name,
                    last_seen=now
                )

                print(
                    f"[PEER JOINED] {name} "
                    f"at {host}:{port}"
                )

    def _remove_peer(self, peer_id):

        with self.peer_lock:

            peer = self.peers.pop(
                peer_id,
                None
            )

        if peer:

            print(
                f"[PEER LEFT] {peer.name} "
                f"at {peer.host}:{peer.port}"
            )

    def get_peers(self):

        with self.peer_lock:

            return [
                PeerInfo(
                    peer_id=peer.peer_id,
                    host=peer.host,
                    port=peer.port,
                    name=peer.name,
                    last_seen=peer.last_seen
                )
                for peer in self.peers.values()
            ]

    def print_peers(self):

        peers = self.get_peers()

        print("\n========== PEER LIST ==========")

        print(
            f"Local peer: {self.peer_name} "
            f"({LOCALHOST}:{self.peer_port})"
        )

        if not peers:

            print("No other peers connected.")

        else:

            for index, peer in enumerate(peers, 1):

                print(
                    f"{index}. {peer.name} | "
                    f"{peer.host}:{peer.port} | "
                    f"ID: {peer.peer_id.hex()[:12]}"
                )

        print("===============================\n")

    def _send_peer_list(self, destination):

        now = time.monotonic()

        # Include ourselves in the list.
        entries = [
            PeerInfo(
                peer_id=self.peer_id,
                host=LOCALHOST,
                port=self.peer_port,
                name=self.peer_name,
                last_seen=now
            )
        ]

        entries.extend(self.get_peers())

        payload = bytearray()

        payload.extend(
            PEER_COUNT.pack(len(entries))
        )

        for peer in entries:

            name_bytes = peer.name.encode("utf-8")

            entry = PEER_ENTRY.pack(
                peer.peer_id,
                socket.inet_aton(peer.host),
                peer.port,
                len(name_bytes)
            )

            payload.extend(entry)
            payload.extend(name_bytes)

        if len(payload) > MAX_PAYLOAD_SIZE:

            print(
                "[ERROR] Peer list exceeds packet size."
            )
            return

        self._send_packet(
            MessageType.PEER_LIST,
            bytes(payload),
            destination
        )

        print(
            f"[PEER LIST SENT] "
            f"{len(entries)} entries to {destination}"
        )

    def _forward_join(self, joining_peer, destination):

        payload = (
            JOIN_HEADER.pack(
                socket.inet_aton(joining_peer.host),
                joining_peer.port,
                len(joining_peer.name.encode("utf-8"))
            )
            + joining_peer.name.encode("utf-8")
        )

        # Forward the joining peer's identity,
        # rather than our own identity.

        self._send_packet(
            MessageType.JOIN,
            payload,
            destination,
            flags=0,
            sender_id=joining_peer.peer_id
        )

    def _handle_join(self, packet):

        if len(packet.payload) < JOIN_HEADER.size:
            return

        try:

            ip_bytes, port, name_length = (
                JOIN_HEADER.unpack(
                    packet.payload[:JOIN_HEADER.size]
                )
            )

            name_bytes = packet.payload[
                JOIN_HEADER.size:
            ]

            if len(name_bytes) != name_length:
                return

            host = socket.inet_ntoa(ip_bytes)
            name = name_bytes.decode("utf-8")

            if not 1 <= port <= 65535:
                return

        except (ValueError, UnicodeDecodeError, struct.error):
            return

        self._upsert_peer(
            packet.sender_id,
            host,
            port,
            name
        )

        # A JOIN with flag 1 is an initial join request.
        if packet.flags & 1:

            # Give the joining peer our current membership list.
            self._send_peer_list(
                (host, port + DISCOVERY_PORT_OFFSET)
            )

            # Inform existing peers about the new member.
            existing_peers = self.get_peers()

            joining_peer = PeerInfo(
                peer_id=packet.sender_id,
                host=host,
                port=port,
                name=name,
                last_seen=time.monotonic()
            )

            for peer in existing_peers:

                if peer.peer_id == packet.sender_id:
                    continue

                self._forward_join(
                    joining_peer,
                    peer.discovery_address
                )

    def _handle_peer_list(self, payload):

        if len(payload) < PEER_COUNT.size:
            return

        try:

            count = PEER_COUNT.unpack(
                payload[:PEER_COUNT.size]
            )[0]

            offset = PEER_COUNT.size

            for _ in range(count):

                if (
                    len(payload) - offset
                    < PEER_ENTRY.size
                ):
                    raise ValueError("Incomplete peer entry.")

                (
                    peer_id,
                    ip_bytes,
                    port,
                    name_length
                ) = PEER_ENTRY.unpack(
                    payload[offset:offset + PEER_ENTRY.size]
                )

                offset += PEER_ENTRY.size

                if len(payload) - offset < name_length:
                    raise ValueError("Incomplete peer name.")

                name_bytes = payload[
                    offset:offset + name_length
                ]

                offset += name_length

                host = socket.inet_ntoa(ip_bytes)
                name = name_bytes.decode("utf-8")

                if not 1 <= port <= 65535:
                    raise ValueError("Invalid peer port.")

                self._upsert_peer(
                    peer_id,
                    host,
                    port,
                    name
                )

            if offset != len(payload):
                raise ValueError("Unexpected trailing data.")

            print(
                f"[PEER LIST RECEIVED] "
                f"{count} entries processed."
            )

            self.print_peers()

        except (
            ValueError,
            UnicodeDecodeError,
            struct.error
        ) as error:

            print(
                f"[INVALID PEER LIST] {error}"
            )

    def _handle_heartbeat(self, packet):

        with self.peer_lock:

            peer = self.peers.get(packet.sender_id)

            if peer:

                peer.last_seen = time.monotonic()

    def _receive_loop(self):

        print("[DISCOVERY] Receiver thread started.")

        while self.running:

            try:

                data, address = self.sock.recvfrom(1200)

            except socket.timeout:
                continue

            except OSError:

                if self.running:
                    print("[DISCOVERY] Socket error.")

                break

            try:

                packet = decode_packet(data)

            except ProtocolError as error:

                print(
                    f"[INVALID DISCOVERY PACKET] {error}"
                )
                continue

            if packet.sender_id == self.peer_id:
                continue

            if packet.message_type == MessageType.JOIN:

                self._handle_join(packet)

            elif packet.message_type == MessageType.PEER_LIST:

                self._handle_peer_list(packet.payload)

            elif packet.message_type == MessageType.HEARTBEAT:

                self._handle_heartbeat(packet)

            elif packet.message_type == MessageType.LEAVE:

                self._remove_peer(packet.sender_id)

        print("[DISCOVERY] Receiver thread stopped.")

    def _heartbeat_loop(self):

        while self.running:

            if self.stop_event.wait(
                HEARTBEAT_INTERVAL
            ):
                break

            now = time.monotonic()

            peers = self.get_peers()

            for peer in peers:

                # Remove peers that have stopped responding.
                if now - peer.last_seen > PEER_TIMEOUT:

                    self._remove_peer(
                        peer.peer_id
                    )
                    continue

                # Send heartbeat to active peers.
                self._send_packet(
                    MessageType.HEARTBEAT,
                    b"",
                    peer.discovery_address
                )

        print("[HEARTBEAT] Thread stopped.")

    def close(self):

        if not self.running:
            return

        # Notify other peers before shutting down.
        for peer in self.get_peers():

            self._send_packet(
                MessageType.LEAVE,
                b"",
                peer.discovery_address
            )

        self.running = False
        self.stop_event.set()

        self.sock.close()

        self.receiver_thread.join(timeout=2)
        self.heartbeat_thread.join(timeout=2)

        print("[DISCOVERY] Membership manager stopped.")
