import struct


# file_id: 32 bytes (SHA-256)
# chunk_index: 4 bytes (unsigned integer)
CHUNK_REQUEST_STRUCT = struct.Struct("!32sI")


def encode_chunk_request(file_id, chunk_index):
    """Encode a request for one file chunk."""

    if not isinstance(file_id, str) or len(file_id) != 64:
        raise ValueError("file_id must be a 64-character SHA-256 hex string")

    try:
        file_id_bytes = bytes.fromhex(file_id)
    except ValueError as error:
        raise ValueError("file_id must contain valid hexadecimal characters") from error

    if len(file_id_bytes) != 32:
        raise ValueError("file_id must represent exactly 32 bytes")

    if not isinstance(chunk_index, int) or isinstance(chunk_index, bool):
        raise ValueError("chunk_index must be an integer")

    if not 0 <= chunk_index <= 0xFFFFFFFF:
        raise ValueError("chunk_index is out of range")

    return CHUNK_REQUEST_STRUCT.pack(file_id_bytes, chunk_index)


def decode_chunk_request(payload):
    """Decode a request for one file chunk."""

    if not isinstance(payload, bytes):
        raise ValueError("Payload must be bytes")

    if len(payload) != CHUNK_REQUEST_STRUCT.size:
        raise ValueError("Invalid chunk request payload size")

    file_id_bytes, chunk_index = CHUNK_REQUEST_STRUCT.unpack(payload)

    return file_id_bytes.hex(), chunk_index
