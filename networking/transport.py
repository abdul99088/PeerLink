
import socket
import struct
import threading

from config import LOCALHOST, BIND_HOST, MAX_DATAGRAM_SIZE
from protocol.codec import (
    encode_packet,
    decode_packet,
    ProtocolError,
)
from protocol.messages import MessageType, Packet


# ACK payload:
# Original sender ID: 16 bytes
# Acknowledged sequence: 4 bytes
# Acknowledged message type: 1 byte

ACK_STRUCT = struct.Struct("!16sIB")


class UDPTransport:

    def __init__(self, peer_id, port):

        self.peer_id = peer_id
        self.port = port

        self.sock = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM
        )

        self.sock.bind((BIND_HOST, port))
        self.sock.settimeout(0.5)

        self.next_sequence = 1

        # Synchronization.
        self.sequence_lock = threading.Lock()
        self.pending_lock = threading.Lock()
        self.received_lock = threading.Lock()
        self.handler_lock = threading.Lock()

        # Pending ACKs:
        # (sequence, message_type) -> (event, destination)
        self.pending_acks = {}

        # Previously accepted messages.
        self.received_messages = set()

        # Application message handlers.
        # MessageType -> callback(packet, address)
        self.message_handlers = {}

        self.running = True

        self.receiver_thread = threading.Thread(
            target=self._receive_loop,
            daemon=True
        )

        self.receiver_thread.start()

        print(
            f"[STARTED] Peer listening on "
            f"{LOCALHOST}:{port}"
        )

        print("[RECEIVER] Background receiver started.")

    # --------------------------------------------------
    # MESSAGE HANDLER REGISTRATION
    # --------------------------------------------------

    def register_handler(self, message_type, callback):

        if not callable(callback):
            raise TypeError("Handler must be callable")

        with self.handler_lock:

            self.message_handlers[message_type] = callback

        print(
            f"[HANDLER REGISTERED] "
            f"{message_type.name}"
        )

    def unregister_handler(self, message_type):

        with self.handler_lock:

            self.message_handlers.pop(
                message_type,
                None
            )

    # --------------------------------------------------
    # SEQUENCE NUMBERS
    # --------------------------------------------------

    def _get_next_sequence(self):

        with self.sequence_lock:

            sequence = self.next_sequence

            self.next_sequence = (
                self.next_sequence + 1
            ) & 0xFFFFFFFF

            return sequence

    # --------------------------------------------------
    # RELIABLE SENDING
    # --------------------------------------------------

    def send_reliable(
        self,
        message_type,
        payload,
        destination,
        timeout=1.0,
        max_retries=5
    ):

        sequence = self._get_next_sequence()

        packet = Packet(
            message_type=message_type,
            sender_id=self.peer_id,
            sequence_number=sequence,
            payload=payload
        )

        encoded = encode_packet(packet)

        ack_event = threading.Event()

        pending_key = (
            sequence,
            int(message_type)
        )

        with self.pending_lock:

            self.pending_acks[pending_key] = (
                ack_event,
                destination
            )

        try:

            for attempt in range(1, max_retries + 1):

                if not self.running:
                    return False

                try:

                    self.sock.sendto(
                        encoded,
                        destination
                    )

                    print(
                        f"[SEND] {message_type.name} "
                        f"sequence={sequence}, "
                        f"attempt={attempt}"
                    )

                except OSError as error:

                    print(f"[SEND ERROR] {error}")
                    continue

                if ack_event.wait(timeout):

                    print(
                        f"[ACK RECEIVED] Sequence "
                        f"{sequence} acknowledged by "
                        f"{destination}"
                    )

                    return True

                print(
                    f"[TIMEOUT] No ACK for sequence "
                    f"{sequence}"
                )

            print(
                f"[FAILED] Message {sequence} was not "
                f"acknowledged after {max_retries} attempts."
            )

            return False

        finally:

            with self.pending_lock:

                self.pending_acks.pop(
                    pending_key,
                    None
                )

    # --------------------------------------------------
    # ACK HANDLING
    # --------------------------------------------------

    def _send_ack(self, packet, destination):

        ack_payload = ACK_STRUCT.pack(
            packet.sender_id,
            packet.sequence_number,
            int(packet.message_type)
        )

        ack_packet = Packet(
            message_type=MessageType.ACK,
            sender_id=self.peer_id,
            sequence_number=0,
            payload=ack_payload
        )

        encoded_ack = encode_packet(ack_packet)

        self.sock.sendto(
            encoded_ack,
            destination
        )

        print(
            f"[ACK SENT] Sequence "
            f"{packet.sequence_number} "
            f"to {destination}"
        )

    def _handle_ack(self, packet, address):

        if len(packet.payload) != ACK_STRUCT.size:

            print("[INVALID ACK] Incorrect payload size.")
            return

        (
            original_sender,
            ack_sequence,
            ack_type
        ) = ACK_STRUCT.unpack(packet.payload)

        if original_sender != self.peer_id:
            return

        pending_key = (
            ack_sequence,
            ack_type
        )

        with self.pending_lock:

            pending = self.pending_acks.get(
                pending_key
            )

        if pending is None:
            return

        ack_event, expected_destination = pending

        if address != expected_destination:

            print(
                f"[IGNORED ACK] Unexpected source: {address}"
            )

            return

        ack_event.set()

    # --------------------------------------------------
    # APPLICATION MESSAGE DISPATCH
    # --------------------------------------------------

    def _handle_data_packet(self, packet, address):

        message_key = (
            packet.sender_id,
            packet.sequence_number,
            int(packet.message_type)
        )

        # Check for previously accepted messages.
        with self.received_lock:

            is_duplicate = (
                message_key in self.received_messages
            )

        if is_duplicate:

            print(
                f"[DUPLICATE] Sequence "
                f"{packet.sequence_number}"
            )

            # Re-ACK duplicates without processing again.
            self._send_ack(packet, address)
            return

        # Find a registered application handler.
        with self.handler_lock:

            handler = self.message_handlers.get(
                packet.message_type
            )

        accepted = True

        if handler is not None:

            try:

                result = handler(packet, address)

                # A handler can explicitly reject a packet
                # by returning False.
                if result is False:
                    accepted = False

            except Exception as error:

                print(
                    f"[HANDLER ERROR] "
                    f"{packet.message_type.name}: {error}"
                )

                accepted = False

        elif packet.message_type == MessageType.CHAT:

            try:

                message = packet.payload.decode("utf-8")

            except UnicodeDecodeError:

                print(
                    "[INVALID CHAT] Payload is not UTF-8."
                )

                accepted = False

            else:

                print(
                    f"\n[MESSAGE RECEIVED] "
                    f"From {address}: {message}"
                )

        else:

            print(
                f"[RECEIVED] "
                f"{packet.message_type.name} "
                f"from {address}"
            )

        if not accepted:

            print(
                f"[REJECTED] {packet.message_type.name} "
                f"sequence={packet.sequence_number}"
            )

            # Do not ACK rejected packets.
            # Sender can retry.
            return

        # Record only successfully accepted packets.
        with self.received_lock:

            self.received_messages.add(message_key)

        # ACK after successful acceptance.
        self._send_ack(packet, address)

    # --------------------------------------------------
    # RECEIVE LOOP
    # --------------------------------------------------

    def _receive_loop(self):

        while self.running:

            try:

                data, address = self.sock.recvfrom(
                    MAX_DATAGRAM_SIZE
                )

            except socket.timeout:
                continue

            except ConnectionResetError:

                print(
                    "[NETWORK] Remote UDP endpoint unreachable."
                )

                continue

            except OSError as error:

                if self.running:
                    print(f"[RECEIVE ERROR] {error}")

                break

            try:

                packet = decode_packet(data)

            except ProtocolError as error:

                print(f"[INVALID PACKET] {error}")
                continue

            if packet.message_type == MessageType.ACK:

                self._handle_ack(packet, address)

            else:

                try:

                    self._handle_data_packet(
                        packet,
                        address
                    )

                except OSError as error:

                    print(
                        f"[NETWORK ERROR] {error}"
                    )

        print("[RECEIVER] Background receiver stopped.")

    # --------------------------------------------------
    # SHUTDOWN
    # --------------------------------------------------

    def close(self):

        if not self.running:
            return

        self.running = False

        self.sock.close()

        self.receiver_thread.join(timeout=2.0)

        print("[STOPPED] UDP socket closed.")
