
import json
import math
import struct
import threading
import uuid

from config import MAX_PAYLOAD_SIZE
from protocol.messages import MessageType


# Fragment header:
# Transfer ID: 16 bytes
# Fragment index: 2 bytes
# Fragment count: 2 bytes
# Total message size: 4 bytes

FRAGMENT_HEADER = struct.Struct("!16sHHI")
FRAGMENT_HEADER_SIZE = FRAGMENT_HEADER.size

MAX_FRAGMENT_DATA = MAX_PAYLOAD_SIZE - FRAGMENT_HEADER_SIZE
MAX_LOCATION_RESPONSE_SIZE = 1024 * 1024


class ChunkLocationError(Exception):
    pass


class ChunkLocationService:

    def __init__(self, transport, registry):
        self.transport = transport
        self.registry = registry

        self._lock = threading.Lock()
        self._pending = {}
        self._transfers = {}

        self.transport.register_handler(
            MessageType.CHUNK_LOCATION_REQUEST,
            self._handle_request
        )

        self.transport.register_handler(
            MessageType.CHUNK_LOCATION_RESPONSE,
            self._handle_response
        )

    # --------------------------------------------------
    # REQUEST HANDLING
    # --------------------------------------------------

    def _handle_request(self, packet, address):

        try:
            request = json.loads(
                packet.payload.decode("utf-8")
            )

            request_id = request["request_id"]
            file_id = request["file_id"]
            chunk_count = request["chunk_count"]

            if (
                not isinstance(request_id, str)
                or len(request_id) != 32
                or not isinstance(file_id, str)
                or len(file_id) != 64
                or not isinstance(chunk_count, int)
                or isinstance(chunk_count, bool)
                or not 1 <= chunk_count <= 100000
            ):
                return False

            bytes.fromhex(request_id)

        except (ValueError, KeyError, TypeError):
            return False

        worker = threading.Thread(
            target=self._send_location_response,
            args=(request_id, file_id, chunk_count, address),
            daemon=True
        )

        worker.start()
        return True

    # --------------------------------------------------
    # RESPONSE FRAGMENTATION
    # --------------------------------------------------

    def _send_location_response(
        self, request_id, file_id, chunk_count, address
    ):

        chunk_sources = {}

        for chunk_index in range(chunk_count):

            locations = self.registry.get_locations(
                file_id, chunk_index
            )

            chunk_sources[str(chunk_index)] = [
                {
                    "peer_id": item["peer_id"].hex(),
                    "address": list(item["address"])
                }
                for item in locations
            ]

        response = {
            "request_id": request_id,
            "file_id": file_id,
            "chunk_sources": chunk_sources
        }

        try:
            response_bytes = json.dumps(
                response,
                separators=(",", ":")
            ).encode("utf-8")

        except (TypeError, ValueError) as error:
            print(f"[LOCATION ERROR] {error}")
            return

        total_size = len(response_bytes)

        if (
            total_size == 0
            or total_size > MAX_LOCATION_RESPONSE_SIZE
        ):
            print("[LOCATION ERROR] Response too large.")
            return

        fragment_count = math.ceil(
            total_size / MAX_FRAGMENT_DATA
        )

        if fragment_count > 65535:
            print("[LOCATION ERROR] Too many fragments.")
            return

        transfer_id = bytes.fromhex(request_id)

        print(
            f"[LOCATION RESPONSE] Sending "
            f"{fragment_count} fragment(s) to {address}"
        )

        for index in range(fragment_count):

            start = index * MAX_FRAGMENT_DATA
            end = start + MAX_FRAGMENT_DATA

            fragment_data = response_bytes[start:end]

            header = FRAGMENT_HEADER.pack(
                transfer_id,
                index,
                fragment_count,
                total_size
            )

            payload = header + fragment_data

            acknowledged = self.transport.send_reliable(
                MessageType.CHUNK_LOCATION_RESPONSE,
                payload,
                address,
                timeout=1.0,
                max_retries=5
            )

            if not acknowledged:
                print(
                    f"[LOCATION ERROR] Fragment "
                    f"{index + 1}/{fragment_count} failed."
                )
                return

        print("[LOCATION RESPONSE] All fragments sent.")

    # --------------------------------------------------
    # RESPONSE REASSEMBLY
    # --------------------------------------------------

    def _handle_response(self, packet, address):

        payload = packet.payload

        if len(payload) <= FRAGMENT_HEADER_SIZE:
            return False

        try:
            (
                transfer_id,
                fragment_index,
                fragment_count,
                total_size
            ) = FRAGMENT_HEADER.unpack(
                payload[:FRAGMENT_HEADER_SIZE]
            )

            fragment_data = payload[FRAGMENT_HEADER_SIZE:]

            if (
                fragment_count == 0
                or fragment_index >= fragment_count
                or total_size == 0
                or total_size > MAX_LOCATION_RESPONSE_SIZE
            ):
                return False

            expected_count = math.ceil(
                total_size / MAX_FRAGMENT_DATA
            )

            if fragment_count != expected_count:
                return False

            expected_length = (
                MAX_FRAGMENT_DATA
                if fragment_index < fragment_count - 1
                else total_size - (
                    MAX_FRAGMENT_DATA * (fragment_count - 1)
                )
            )

            if len(fragment_data) != expected_length:
                return False

        except (ValueError, struct.error):
            return False

        request_id = transfer_id.hex()

        with self._lock:

            pending = self._pending.get(request_id)

            if pending is None:
                return False

            transfer_key = (
                packet.sender_id,
                transfer_id
            )

            metadata = (
                fragment_count,
                total_size
            )

            if transfer_key not in self._transfers:
                self._transfers[transfer_key] = {
                    "metadata": metadata,
                    "fragments": {}
                }

            transfer = self._transfers[transfer_key]

            if transfer["metadata"] != metadata:
                del self._transfers[transfer_key]
                return False

            fragments = transfer["fragments"]

            existing = fragments.get(fragment_index)

            if existing is not None:
                return existing == fragment_data

            fragments[fragment_index] = fragment_data

            if len(fragments) != fragment_count:
                return True

            try:
                response_bytes = b"".join(
                    fragments[index]
                    for index in range(fragment_count)
                )

                if len(response_bytes) != total_size:
                    raise ChunkLocationError(
                        "Reassembled response size mismatch"
                    )

                response = json.loads(
                    response_bytes.decode("utf-8")
                )

                if (
                    response["request_id"] != request_id
                    or response["file_id"] != pending["file_id"]
                    or not isinstance(
                        response["chunk_sources"], dict
                    )
                ):
                    raise ChunkLocationError(
                        "Response metadata mismatch"
                    )

                chunk_sources = {}

                for index, locations in response[
                    "chunk_sources"
                ].items():

                    chunk_index = int(index)

                    if (
                        chunk_index < 0
                        or not isinstance(locations, list)
                    ):
                        raise ChunkLocationError(
                            "Invalid chunk location entry"
                        )

                    chunk_sources[chunk_index] = []

                    for item in locations:

                        peer_id = bytes.fromhex(
                            item["peer_id"]
                        )

                        peer_address = item["address"]

                        if (
                            len(peer_id) != 16
                            or not isinstance(peer_address, list)
                            or len(peer_address) != 2
                            or not isinstance(peer_address[0], str)
                            or not isinstance(peer_address[1], int)
                            or not 1 <= peer_address[1] <= 65535
                        ):
                            raise ChunkLocationError(
                                "Invalid peer address"
                            )

                        chunk_sources[chunk_index].append(
                            tuple(peer_address)
                        )

                pending["result"] = chunk_sources
                pending["event"].set()

                del self._transfers[transfer_key]

                print(
                    f"[LOCATION RECEIVED] "
                    f"{len(chunk_sources)} chunk entries "
                    f"from {address}"
                )

                return True

            except (
                ValueError,
                KeyError,
                TypeError,
                ChunkLocationError
            ) as error:

                print(f"[LOCATION ERROR] {error}")

                del self._transfers[transfer_key]
                return False

    # --------------------------------------------------
    # PUBLIC LOCATION REQUEST
    # --------------------------------------------------

    def request_locations(
        self, file_id, chunk_count, address, timeout=5.0
    ):

        if not isinstance(file_id, str) or len(file_id) != 64:
            raise ChunkLocationError("Invalid file ID")

        if (
            not isinstance(chunk_count, int)
            or isinstance(chunk_count, bool)
            or not 1 <= chunk_count <= 100000
        ):
            raise ChunkLocationError("Invalid chunk count")

        request_id = uuid.uuid4().hex
        event = threading.Event()

        with self._lock:
            self._pending[request_id] = {
                "file_id": file_id,
                "event": event,
                "result": None
            }

        request = {
            "request_id": request_id,
            "file_id": file_id,
            "chunk_count": chunk_count
        }

        payload = json.dumps(
            request,
            separators=(",", ":")
        ).encode("utf-8")

        try:

            acknowledged = self.transport.send_reliable(
                MessageType.CHUNK_LOCATION_REQUEST,
                payload,
                tuple(address),
                timeout=1.0,
                max_retries=3
            )

            if not acknowledged:
                raise ChunkLocationError(
                    "Location request was not acknowledged"
                )

            if not event.wait(timeout):
                raise ChunkLocationError(
                    "Timed out waiting for chunk locations"
                )

            with self._lock:
                return self._pending[request_id]["result"]

        finally:

            with self._lock:
                self._pending.pop(request_id, None)

                for key in list(self._transfers):
                    if key[1].hex() == request_id:
                        self._transfers.pop(key, None)
