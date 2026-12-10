import threading

from protocol.messages import MessageType
from protocol.chunk_request import decode_chunk_request
from protocol.chunk_transfer import split_chunk


class ChunkRequestService:

    def __init__(self, transport, file_manager):

        self.transport = transport
        self.file_manager = file_manager

    def register(self):

        self.transport.register_handler(
            MessageType.CHUNK_REQUEST,
            self.handle_request
        )

    def handle_request(self, packet, address):
        """Accept a request and process it outside the receiver thread."""

        try:
            file_id, chunk_index = decode_chunk_request(
                packet.payload
            )

        except ValueError as error:

            print(f"[INVALID CHUNK REQUEST] {error}")
            return False

        print(
            f"[CHUNK REQUEST] "
            f"Peer {address} requested chunk {chunk_index}"
        )

        worker = threading.Thread(
            target=self._send_requested_chunk,
            args=(file_id, chunk_index, address),
            daemon=True
        )

        worker.start()

        # ACK the request after successfully starting the worker.
        return True

    def _send_requested_chunk(
        self,
        file_id,
        chunk_index,
        address
    ):

        try:

            # Retrieve the requested chunk from local storage.
            chunk_data = self.file_manager.get_chunk(
                file_id,
                chunk_index
            )

            # Divide the chunk into UDP-sized segments.
            segments = split_chunk(
                file_id_hex=file_id,
                chunk_index=chunk_index,
                chunk_data=chunk_data
            )

            print(
                f"[CHUNK SENDING] "
                f"Chunk {chunk_index}: "
                f"{len(chunk_data)} bytes, "
                f"{len(segments)} segments"
            )

            # Reliably transmit every segment.
            for index, payload in enumerate(segments):

                success = self.transport.send_reliable(
                    MessageType.CHUNK_DATA,
                    payload,
                    address,
                    timeout=1.0,
                    max_retries=5
                )

                if not success:

                    print(
                        f"[CHUNK SEND FAILED] "
                        f"Segment {index + 1}/{len(segments)}"
                    )

                    return

            print(
                f"[CHUNK SENT] "
                f"Chunk {chunk_index} sent successfully to {address}"
            )

        except Exception as error:

            print(
                f"[CHUNK REQUEST ERROR] "
                f"Chunk {chunk_index}: {error}"
            )
