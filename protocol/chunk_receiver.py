
import threading

from protocol.messages import MessageType
from protocol.chunk_transfer import (
    decode_segment,
    reassemble_segments,
)


class ChunkReceiver:

    def __init__(self, file_manager):

        self.file_manager = file_manager

        # Protect transfer state against concurrent access.
        self.lock = threading.Lock()

        # Active transfers:
        # transfer_key -> {
        #     "metadata": (...),
        #     "segments": {segment_index: original_payload}
        # }
        self.transfers = {}

        # Successfully completed transfers.
        self.completed_transfers = set()

        self.received_count = 0

    def handle_packet(self, packet, address):

        if packet.message_type != MessageType.CHUNK_DATA:
            return False

        try:
            segment = decode_segment(packet.payload)

        except ValueError as error:

            print(f"[INVALID SEGMENT] {error}")
            return False

        transfer_key = (
            packet.sender_id,
            segment.transfer_id,
            segment.file_id,
            segment.chunk_index,
        )

        metadata = (
            segment.chunk_hash,
            segment.segment_count,
            segment.total_size,
        )

        with self.lock:

            # Already completed? Accept duplicate delivery.
            if transfer_key in self.completed_transfers:
                return True

            # Create transfer state if this is the first segment.
            if transfer_key not in self.transfers:

                self.transfers[transfer_key] = {
                    "metadata": metadata,
                    "segments": {},
                }

                print(
                    f"[TRANSFER STARTED] "
                    f"Chunk {segment.chunk_index} "
                    f"from {address}"
                )

            transfer = self.transfers[transfer_key]

            # Every segment in a transfer must have
            # exactly the same chunk metadata.
            if transfer["metadata"] != metadata:

                print("[TRANSFER ERROR] Inconsistent metadata")
                return False

            segments = transfer["segments"]

            existing = segments.get(segment.segment_index)

            if existing is not None:

                if existing != packet.payload:
                    print(
                        "[TRANSFER ERROR] Conflicting duplicate segment"
                    )
                    return False

                # Identical duplicate: safe to ACK.
                return True

            # Save original encoded segment payload.
            segments[segment.segment_index] = packet.payload

            self.received_count += 1

            print(
                f"[SEGMENT RECEIVED] "
                f"{segment.segment_index + 1}/"
                f"{segment.segment_count} "
                f"for chunk {segment.chunk_index}"
            )

            # Wait until every segment has arrived.
            if len(segments) != segment.segment_count:
                return True

            try:

                ordered_payloads = [
                    segments[index]
                    for index in range(segment.segment_count)
                ]

                chunk_data = reassemble_segments(
                    ordered_payloads
                )

                # Verify that reconstructed data matches
                # the hash advertised in the segment headers.
                # reassemble_segments already performs this check.

                stored_hash = (
                    self.file_manager.chunk_store.store_chunk(
                        chunk_data
                    )
                )

                if stored_hash != segment.chunk_hash.hex():

                    print(
                        "[STORAGE ERROR] Stored chunk hash mismatch"
                    )

                    del self.transfers[transfer_key]
                    return False

            except Exception as error:

                print(
                    f"[REASSEMBLY ERROR] {error}"
                )

                del self.transfers[transfer_key]
                return False

            # Mark transfer as complete.
            self.completed_transfers.add(transfer_key)

            del self.transfers[transfer_key]

            print(
                f"[CHUNK STORED] "
                f"Chunk {segment.chunk_index} "
                f"SHA-256={stored_hash}"
            )

            print(
                f"[TRANSFER COMPLETE] "
                f"Chunk {segment.chunk_index} "
                f"successfully reconstructed and stored."
            )

            return True
