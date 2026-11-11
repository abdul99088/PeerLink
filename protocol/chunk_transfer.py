
import hashlib
import math
import struct
import uuid

from dataclasses import dataclass

from config import MAX_PAYLOAD_SIZE


# transfer_id:    16 bytes
# file_id:        32 bytes
# chunk_index:     4 bytes
# chunk_hash:     32 bytes
# segment_index:   2 bytes
# segment_count:   2 bytes
# total_size:      4 bytes
#
# Total segment header = 92 bytes.

SEGMENT_HEADER = struct.Struct("!16s32sI32sHHI")

SEGMENT_HEADER_SIZE = SEGMENT_HEADER.size
MAX_SEGMENT_DATA = MAX_PAYLOAD_SIZE - SEGMENT_HEADER_SIZE
MAX_CHUNK_SIZE = 64 * 1024


@dataclass
class ChunkSegment:
    transfer_id: bytes
    file_id: bytes
    chunk_index: int
    chunk_hash: bytes
    segment_index: int
    segment_count: int
    total_size: int
    data: bytes


def split_chunk(
    file_id_hex,
    chunk_index,
    chunk_data,
    transfer_id=None
):
    try:
        file_id = bytes.fromhex(file_id_hex)
    except (ValueError, TypeError):
        raise ValueError("Invalid file SHA-256 ID")

    if len(file_id) != 32:
        raise ValueError("File ID must contain 32 bytes")

    if not isinstance(chunk_index, int) or not 0 <= chunk_index <= 0xFFFFFFFF:
        raise ValueError("Invalid chunk index")

    if not isinstance(chunk_data, bytes):
        raise ValueError("Chunk data must be bytes")

    if not 1 <= len(chunk_data) <= MAX_CHUNK_SIZE:
        raise ValueError("Invalid chunk size")

    if transfer_id is None:
        transfer_id = uuid.uuid4().bytes

    if not isinstance(transfer_id, bytes) or len(transfer_id) != 16:
        raise ValueError("Transfer ID must contain 16 bytes")

    chunk_hash = hashlib.sha256(chunk_data).digest()

    segment_count = math.ceil(
        len(chunk_data) / MAX_SEGMENT_DATA
    )

    segments = []

    for segment_index in range(segment_count):

        start = segment_index * MAX_SEGMENT_DATA
        end = start + MAX_SEGMENT_DATA

        segment_data = chunk_data[start:end]

        header = SEGMENT_HEADER.pack(
            transfer_id,
            file_id,
            chunk_index,
            chunk_hash,
            segment_index,
            segment_count,
            len(chunk_data)
        )

        segments.append(header + segment_data)

    return segments


def decode_segment(payload):

    if not isinstance(payload, bytes):
        raise ValueError("Payload must be bytes")

    if not SEGMENT_HEADER_SIZE <= len(payload) <= MAX_PAYLOAD_SIZE:
        raise ValueError("Invalid segment payload size")

    (
        transfer_id,
        file_id,
        chunk_index,
        chunk_hash,
        segment_index,
        segment_count,
        total_size
    ) = SEGMENT_HEADER.unpack(
        payload[:SEGMENT_HEADER_SIZE]
    )

    data = payload[SEGMENT_HEADER_SIZE:]

    if not 1 <= total_size <= MAX_CHUNK_SIZE:
        raise ValueError("Invalid chunk size")

    expected_count = math.ceil(
        total_size / MAX_SEGMENT_DATA
    )

    if segment_count != expected_count:
        raise ValueError("Invalid segment count")

    if not 0 <= segment_index < segment_count:
        raise ValueError("Invalid segment index")

    expected_length = min(
        MAX_SEGMENT_DATA,
        total_size - segment_index * MAX_SEGMENT_DATA
    )

    if len(data) != expected_length:
        raise ValueError("Invalid segment data length")

    return ChunkSegment(
        transfer_id=transfer_id,
        file_id=file_id,
        chunk_index=chunk_index,
        chunk_hash=chunk_hash,
        segment_index=segment_index,
        segment_count=segment_count,
        total_size=total_size,
        data=data
    )


def reassemble_segments(payloads):

    if not payloads:
        raise ValueError("No segments supplied")

    decoded = [
        decode_segment(payload)
        for payload in payloads
    ]

    first = decoded[0]

    for segment in decoded:

        if (
            segment.transfer_id != first.transfer_id
            or segment.file_id != first.file_id
            or segment.chunk_index != first.chunk_index
            or segment.chunk_hash != first.chunk_hash
            or segment.segment_count != first.segment_count
            or segment.total_size != first.total_size
        ):
            raise ValueError("Segments belong to different chunks")

    segment_map = {}

    for segment in decoded:

        if segment.segment_index in segment_map:
            raise ValueError("Duplicate segment supplied")

        segment_map[segment.segment_index] = segment.data

    if len(segment_map) != first.segment_count:
        raise ValueError("One or more segments are missing")

    reconstructed = b"".join(
        segment_map[index]
        for index in range(first.segment_count)
    )

    if len(reconstructed) != first.total_size:
        raise ValueError("Reconstructed chunk size mismatch")

    actual_hash = hashlib.sha256(reconstructed).digest()

    if actual_hash != first.chunk_hash:
        raise ValueError("Chunk SHA-256 verification failed")

    return reconstructed
