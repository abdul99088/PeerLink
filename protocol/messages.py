
from dataclasses import dataclass
from enum import IntEnum


class MessageType(IntEnum):
    DISCOVER = 0x01
    DISCOVER_REPLY = 0x02
    JOIN = 0x03
    PEER_LIST = 0x04
    LEAVE = 0x05
    HEARTBEAT = 0x06
    CHAT = 0x07
    ACK = 0x08
    FILE_ADVERTISE = 0x09
    FILE_LIST_REQUEST = 0x0A
    FILE_LIST = 0x0B
    CHUNK_REQUEST = 0x0C
    CHUNK_DATA = 0x0D
    CHUNK_ACK = 0x0E
    ERROR = 0x0F
    REPLICA_ASSIGN = 0x10
    REPLICA_STORED = 0x11

    # Automatic chunk-location discovery
    CHUNK_LOCATION_REQUEST = 0x12
    CHUNK_LOCATION_RESPONSE = 0x13


@dataclass
class Packet:
    message_type: MessageType
    sender_id: bytes
    sequence_number: int
    payload: bytes = b""
    flags: int = 0
