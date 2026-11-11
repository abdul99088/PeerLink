import struct

from config import (
    MAGIC_NUMBER,
    PROTOCOL_VERSION,
    HEADER_SIZE,
    MAX_DATAGRAM_SIZE,
    MAX_PAYLOAD_SIZE,
)

from protocol.messages import MessageType, Packet


# ! means network byte order (big-endian).
#
# 2s = Magic Number:       2 bytes
# B  = Protocol Version:  1 byte
# B  = Message Type:      1 byte
# H  = Flags:             2 bytes
# 16s = Sender ID:        16 bytes
# I  = Sequence Number:  4 bytes
# H  = Payload Length:    2 bytes

HEADER_FORMAT = "!2sBBH16sIH"

HEADER_STRUCT = struct.Struct(HEADER_FORMAT)


class ProtocolError(Exception):
    """Raised when a PeerLink packet is invalid."""
    pass


def encode_packet(packet: Packet) -> bytes:

    # Validate sender ID
    if not isinstance(packet.sender_id, bytes):
        raise ProtocolError("Sender ID must be bytes")

    if len(packet.sender_id) != 16:
        raise ProtocolError("Sender ID must be exactly 16 bytes")

    # Validate payload
    if not isinstance(packet.payload, bytes):
        raise ProtocolError("Payload must be bytes")

    if len(packet.payload) > MAX_PAYLOAD_SIZE:
        raise ProtocolError("Payload exceeds maximum allowed size")

    # Validate sequence number
    if not 0 <= packet.sequence_number <= 0xFFFFFFFF:
        raise ProtocolError("Invalid sequence number")

    # Validate flags
    if not 0 <= packet.flags <= 0xFFFF:
        raise ProtocolError("Invalid flags")

    try:
        message_type = MessageType(packet.message_type)
    except (ValueError, TypeError):
        raise ProtocolError("Unknown message type")

    # Build the fixed-size header
    header = HEADER_STRUCT.pack(
        MAGIC_NUMBER,
        PROTOCOL_VERSION,
        int(message_type),
        packet.flags,
        packet.sender_id,
        packet.sequence_number,
        len(packet.payload),
    )

    # Combine header and payload
    encoded_packet = header + packet.payload

    if len(encoded_packet) > MAX_DATAGRAM_SIZE:
        raise ProtocolError("Packet exceeds maximum datagram size")

    return encoded_packet


def decode_packet(data: bytes) -> Packet:

    if not isinstance(data, bytes):
        raise ProtocolError("Received data must be bytes")

    if len(data) < HEADER_SIZE:
        raise ProtocolError("Packet is smaller than the header")

    if len(data) > MAX_DATAGRAM_SIZE:
        raise ProtocolError("Packet exceeds maximum datagram size")

    # Extract header fields
    (
        magic,
        version,
        message_type,
        flags,
        sender_id,
        sequence_number,
        payload_length,
    ) = HEADER_STRUCT.unpack(data[:HEADER_SIZE])

    # Validate magic number
    if magic != MAGIC_NUMBER:
        raise ProtocolError("Invalid PeerLink magic number")

    # Validate protocol version
    if version != PROTOCOL_VERSION:
        raise ProtocolError("Unsupported protocol version")

    # Validate payload length
    actual_payload_length = len(data) - HEADER_SIZE

    if payload_length != actual_payload_length:
        raise ProtocolError("Payload length does not match packet size")

    # Validate message type
    try:
        message_type = MessageType(message_type)
    except ValueError:
        raise ProtocolError("Unknown message type")

    # Extract payload
    payload = data[HEADER_SIZE:]

    return Packet(
        message_type=message_type,
        sender_id=sender_id,
        sequence_number=sequence_number,
        payload=payload,
        flags=flags,
    )