
import socket
import struct
import threading
import time
from dataclasses import dataclass

from config import (
    LOCALHOST,
    BIND_HOST,
    DISCOVERY_PORT_OFFSET,
    HEARTBEAT_INTERVAL,
    PEER_TIMEOUT,
    MAX_PAYLOAD_SIZE,
)

try:
    from config import SHOW_HEARTBEATS
except ImportError:
    SHOW_HEARTBEATS = False

from protocol.codec import encode_packet, decode_packet, ProtocolError
from protocol.messages import MessageType, Packet


# JOIN payload:
# IPv4 address (4 bytes), peer port (2 bytes), name length (1 byte)
JOIN_HEADER = struct.Struct("!4sHB")

# PEER_LIST payload
PEER_COUNT = struct.Struct("!H")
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

    def _get_peer_name(self):
        """Safely get the local peer name, including in partial test objects."""
        return getattr(self, "peer_name", "Unknown")

    def __init__(self, peer_id, peer_name, peer_port):

        if not isinstance(peer_id, bytes) or len(peer_id) != 16:
            raise ValueError("peer_id must be exactly 16 bytes.")

        if not isinstance(peer_name, str) or not peer_name:
            raise ValueError("peer_name must be a non-empty string.")

        if not isinstance(peer_port, int) or not 1 <= peer_port <= 65535:
            raise ValueError("Invalid peer port.")

        self.peer_id = peer_id
        self.peer_name = peer_name
        self.peer_port = peer_port
        self.discovery_port = peer_port + DISCOVERY_PORT_OFFSET

        if self.discovery_port > 65535:
            raise ValueError("Discovery port exceeds UDP port range.")

        self.sock = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM
        )

        self.sock.bind((BIND_HOST, self.discovery_port))
        self.sock.settimeout(0.5)

        self.peers = {}
        self.peer_lock = threading.RLock()

        self.sequence_lock = threading.Lock()
        self.next_sequence = 1

        self.running = True
        self.stop_event = threading.Event()

        self.join_handlers = []
        self.leave_handlers = []

        self.join_handler_lock = threading.Lock()
        self.leave_handler_lock = threading.Lock()

        self.receiver_thread = threading.Thread(
            target=self._receive_loop,
            name=f"{peer_name}-membership-receiver",
            daemon=True
        )

        self.heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"{peer_name}-heartbeat",
            daemon=True
        )

        self.receiver_thread.start()
        self.heartbeat_thread.start()

        print(
            f"[DISCOVERY] {self.peer_name} listening on "
            f"{LOCALHOST}:{self.discovery_port}"
        )

    # --------------------------------------------------
    # SEQUENCE NUMBERS
    # --------------------------------------------------

    def _next_seq(self):

        with self.sequence_lock:

            sequence = self.next_sequence

            self.next_sequence = (
                self.next_sequence + 1
            ) & 0xFFFFFFFF

            return sequence

    # --------------------------------------------------
    # SEND PACKET
    # --------------------------------------------------

    def _send_packet(
        self,
        message_type,
        payload,
        destination,
        flags=0,
        sender_id=None
    ):

        if not self.running:
            return False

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

            return True

        except (OSError, ProtocolError) as error:

            if self.running:
                print(
                    f"[DISCOVERY SEND ERROR] "
                    f"{self._get_peer_name()}: {error}"
                )

            return False

    # --------------------------------------------------
    # JOIN PAYLOAD
    # --------------------------------------------------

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

    # --------------------------------------------------
    # JOIN NETWORK
    # --------------------------------------------------

    def join_network(self, bootstrap_address):

        if not self.running:
            raise RuntimeError("Membership manager is stopped.")

        payload = self._make_join_payload()

        success = self._send_packet(
            MessageType.JOIN,
            payload,
            bootstrap_address,
            flags=1
        )

        if success:
            print(
                f"[JOIN REQUEST] {self.peer_name} contacting "
                f"bootstrap peer {bootstrap_address}"
            )

        return success

    # --------------------------------------------------
    # ADD OR UPDATE PEER
    # --------------------------------------------------

    def _upsert_peer(self, peer_id, host, port, name):

        if peer_id == self.peer_id:
            return False

        if not isinstance(peer_id, bytes) or len(peer_id) != 16:
            return False

        if not isinstance(port, int) or not 1 <= port <= 65535:
            return False

        now = time.monotonic()

        with self.peer_lock:

            existing = self.peers.get(peer_id)

            if existing:

                existing.host = host
                existing.port = port
                existing.name = name
                existing.last_seen = now

                return False

            self.peers[peer_id] = PeerInfo(
                peer_id=peer_id,
                host=host,
                port=port,
                name=name,
                last_seen=now
            )

        print(
            f"[PEER JOINED] {self._get_peer_name()} discovered "
            f"{name} at {host}:{port}"
        )

        return True

    # --------------------------------------------------
    # REMOVE PEER
    # --------------------------------------------------

    def _remove_peer(self, peer_id):

        with self.peer_lock:
            peer = self.peers.pop(peer_id, None)

        if peer is None:
            return False

        print(
            f"[PEER LEFT] {self._get_peer_name()} removed "
            f"{peer.name} at {peer.host}:{peer.port}"
        )

        with self.leave_handler_lock:
            handlers = list(self.leave_handlers)

        for handler in handlers:

            threading.Thread(
                target=self._run_leave_handler,
                args=(handler, peer),
                daemon=True
            ).start()

        return True

    # --------------------------------------------------
    # GET PEERS
    # --------------------------------------------------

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

    # --------------------------------------------------
    # JOIN CALLBACKS
    # --------------------------------------------------

    def register_join_handler(self, callback):

        if not callable(callback):
            raise TypeError("Join handler must be callable.")

        with self.join_handler_lock:
            self.join_handlers.append(callback)

    @staticmethod
    def _run_join_handler(callback, peer):

        try:
            callback(peer)

        except Exception as error:
            print(f"[JOIN CALLBACK ERROR] {error}")

    # --------------------------------------------------
    # LEAVE CALLBACKS
    # --------------------------------------------------

    def register_leave_handler(self, callback):

        if not callable(callback):
            raise TypeError("Leave handler must be callable.")

        with self.leave_handler_lock:
            self.leave_handlers.append(callback)

    @staticmethod
    def _run_leave_handler(callback, peer):

        try:
            callback(peer)

        except Exception as error:
            print(f"[LEAVE CALLBACK ERROR] {error}")

    # --------------------------------------------------
    # DISPLAY PEERS
    # --------------------------------------------------

    def print_peers(self):

        peers = self.get_peers()

        print("\n========== PEER LIST ==========")
        print(
            f"Local peer: {self._get_peer_name()} "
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

    # --------------------------------------------------
    # SEND PEER LIST
    # --------------------------------------------------

    def _send_peer_list(self, destination):

        peers = self.get_peers()

        entries = [
            PeerInfo(
                peer_id=self.peer_id,
                host=LOCALHOST,
                port=self.peer_port,
                name=self.peer_name,
                last_seen=time.monotonic()
            )
        ]

        entries.extend(peers)

        if len(entries) > 65535:
            print("[ERROR] Too many peers for peer list.")
            return

        payload = bytearray(PEER_COUNT.pack(len(entries)))

        for peer in entries:

            name_bytes = peer.name.encode("utf-8")

            if len(name_bytes) > 255:
                continue

            payload.extend(
                PEER_ENTRY.pack(
                    peer.peer_id,
                    socket.inet_aton(peer.host),
                    peer.port,
                    len(name_bytes)
                )
            )

            payload.extend(name_bytes)

        if len(payload) > MAX_PAYLOAD_SIZE:
            print("[ERROR] Peer list exceeds packet size.")
            return

        self._send_packet(
            MessageType.PEER_LIST,
            bytes(payload),
            destination
        )

        print(
            f"[PEER LIST SENT] {self._get_peer_name()} sent "
            f"{len(entries)} entries to {destination}"
        )

    # --------------------------------------------------
    # FORWARD JOIN
    # --------------------------------------------------

    def _forward_join(self, joining_peer, destination):

        name_bytes = joining_peer.name.encode("utf-8")

        payload = (
            JOIN_HEADER.pack(
                socket.inet_aton(joining_peer.host),
                joining_peer.port,
                len(name_bytes)
            )
            + name_bytes
        )

        self._send_packet(
            MessageType.JOIN,
            payload,
            destination,
            flags=0,
            sender_id=joining_peer.peer_id
        )

    # --------------------------------------------------
    # HANDLE JOIN
    # --------------------------------------------------

    def _handle_join(self, packet, address=None):

        if len(packet.payload) < JOIN_HEADER.size:
            return

        try:

            ip_bytes, port, name_length = JOIN_HEADER.unpack(
                packet.payload[:JOIN_HEADER.size]
            )

            name_bytes = packet.payload[JOIN_HEADER.size:]

            if len(name_bytes) != name_length:
                return

            host = socket.inet_ntoa(ip_bytes)
            name = name_bytes.decode("utf-8")

            if not 1 <= port <= 65535:
                return

            # A direct join comes straight from the joining laptop, so the
            # source IP of the packet is the address that actually works
            # (the advertised IP can be wrong on multi-adapter laptops).
            if packet.flags & 1 and address is not None:
                host = address[0]

        except (
            ValueError,
            UnicodeDecodeError,
            struct.error
        ):
            return

        is_new_peer = self._upsert_peer(
            packet.sender_id,
            host,
            port,
            name
        )

        if packet.flags & 1:

            self._send_peer_list(
                (host, port + DISCOVERY_PORT_OFFSET)
            )

            for peer in self.get_peers():

                if peer.peer_id == packet.sender_id:
                    continue

                self._forward_join(
                    PeerInfo(
                        peer_id=packet.sender_id,
                        host=host,
                        port=port,
                        name=name,
                        last_seen=time.monotonic()
                    ),
                    peer.discovery_address
                )

        if is_new_peer:

            joining_peer = PeerInfo(
                peer_id=packet.sender_id,
                host=host,
                port=port,
                name=name,
                last_seen=time.monotonic()
            )

            with self.join_handler_lock:
                handlers = list(self.join_handlers)

            for handler in handlers:

                threading.Thread(
                    target=self._run_join_handler,
                    args=(handler, joining_peer),
                    daemon=True
                ).start()

    # --------------------------------------------------
    # HANDLE PEER LIST
    # --------------------------------------------------

    def _handle_peer_list(self, payload, sender_id=None, address=None):

        if len(payload) < PEER_COUNT.size:
            return

        try:

            count = PEER_COUNT.unpack(
                payload[:PEER_COUNT.size]
            )[0]

            offset = PEER_COUNT.size

            for _ in range(count):

                if len(payload) - offset < PEER_ENTRY.size:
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

                if not 1 <= port <= 65535:
                    raise ValueError("Invalid peer port.")

                host = socket.inet_ntoa(ip_bytes)
                name = name_bytes.decode("utf-8")

                # The bootstrap peer's own entry: trust the IP it
                # actually replied from.
                if (
                    address is not None
                    and sender_id is not None
                    and peer_id == sender_id
                ):
                    host = address[0]

                self._upsert_peer(
                    peer_id,
                    host,
                    port,
                    name
                )

            if offset != len(payload):
                raise ValueError("Unexpected trailing data.")

            print(
                f"[PEER LIST RECEIVED] {self._get_peer_name()}: "
                f"{count} entries processed."
            )

            self.print_peers()

        except (
            ValueError,
            UnicodeDecodeError,
            struct.error
        ) as error:

            print(f"[INVALID PEER LIST] {error}")

    # --------------------------------------------------
    # HANDLE HEARTBEAT
    # --------------------------------------------------

    def _handle_heartbeat(self, packet, address=None):

        now = time.monotonic()

        with self.peer_lock:

            peer = self.peers.get(packet.sender_id)

            if peer is None:

                print(
                    f"[HEARTBEAT IGNORED] {self._get_peer_name()}: "
                    f"unknown peer ID {packet.sender_id.hex()}"
                )
                return

            peer.last_seen = now
            peer_name = peer.name

            # Keep the peer's address in sync with where it really is.
            if address is not None and peer.host != address[0]:
                print(
                    f"[ADDRESS UPDATE] {peer_name}: "
                    f"{peer.host} -> {address[0]}"
                )
                peer.host = address[0]

        #print(
         #   f"[HEARTBEAT RECEIVED] {self._get_peer_name()} <- "
          #  f"{peer_name}"
           # + (f" from {address}" if address else "")
        #)

    # --------------------------------------------------
    # RECEIVE LOOP
    # --------------------------------------------------

    def _receive_loop(self):

        print(
            f"[DISCOVERY] {self._get_peer_name()} receiver thread started."
        )

        while self.running:

            try:

                data, address = self.sock.recvfrom(1200)

            except socket.timeout:
                continue

            except OSError as error:

                if not self.running:
                    break

                error_code = (
                    getattr(error, "winerror", None)
                    or getattr(error, "errno", None)
                )

                # Windows WSAECONNRESET (10054) can occur
                # after sending UDP data to a crashed peer.
                # It does not mean this socket has stopped working.
                if error_code == 10054:

                    print(
                        f"[DISCOVERY] Ignoring UDP "
                        f"port-unreachable response on "
                        f"{self._get_peer_name()}; receiver remains active."
                    )

                    continue

                print(
                    f"[DISCOVERY SOCKET ERROR] "
                    f"{self._get_peer_name()}: {error}"
                )

                continue

            try:

                packet = decode_packet(data)

            except ProtocolError as error:

                print(
                    f"[INVALID DISCOVERY PACKET] "
                    f"{self._get_peer_name()}: {error}"
                )
                continue

            if packet.sender_id == self.peer_id:
                continue

            if (
                SHOW_HEARTBEATS
                or packet.message_type != MessageType.HEARTBEAT
            ):
                print(
                    f"[DISCOVERY PACKET] {self._get_peer_name()} received "
                    f"{packet.message_type.name} from "
                    f"{packet.sender_id.hex()[:12]} at {address}"
                )

            if packet.message_type == MessageType.JOIN:

                self._handle_join(packet, address)

            elif packet.message_type == MessageType.PEER_LIST:

                self._handle_peer_list(
                    packet.payload,
                    packet.sender_id,
                    address
                )

            elif packet.message_type == MessageType.HEARTBEAT:

                self._handle_heartbeat(packet, address)

            elif packet.message_type == MessageType.LEAVE:

                self._remove_peer(packet.sender_id)

        print(
            f"[DISCOVERY] {self._get_peer_name()} receiver thread stopped."
        )

    # --------------------------------------------------
    # HEARTBEAT AND FAILURE DETECTION
    # --------------------------------------------------

    def _heartbeat_loop(self):

        while self.running:

            if self.stop_event.wait(HEARTBEAT_INTERVAL):
                break

            now = time.monotonic()
            peers = self.get_peers()

            for peer in peers:

                if not self.running:
                    break

                elapsed = now - peer.last_seen

                if elapsed > PEER_TIMEOUT:

                    print(
                        f"[HEARTBEAT TIMEOUT] {self._get_peer_name()} "
                        f"considers {peer.name} disconnected "
                        f"({elapsed:.1f}s without heartbeat)."
                    )

                    self._remove_peer(peer.peer_id)
                    continue

                sent = self._send_packet(
                    MessageType.HEARTBEAT,
                    b"",
                    peer.discovery_address
                )

                if sent and SHOW_HEARTBEATS:

                    print(
                        f"[HEARTBEAT SENT] {self._get_peer_name()} -> "
                        f"{peer.name} at {peer.discovery_address}"
                    )

        print(f"[HEARTBEAT] {self._get_peer_name()} thread stopped.")

    # --------------------------------------------------
    # SHUTDOWN
    # --------------------------------------------------

    def close(self):

        if not self.running:
            return

        # Send graceful LEAVE notifications before shutting down.
        for peer in self.get_peers():

            self._send_packet(
                MessageType.LEAVE,
                b"",
                peer.discovery_address
            )

        self.running = False
        self.stop_event.set()

        try:
            self.sock.close()
        except OSError:
            pass

        self.receiver_thread.join(timeout=1.0)
        self.heartbeat_thread.join(timeout=1.0)

        print(
            f"[DISCOVERY] {self._get_peer_name()} membership manager stopped."
        )
