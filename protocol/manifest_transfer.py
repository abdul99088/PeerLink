
import json
import math
import secrets
import struct
import threading

from config import MAX_PAYLOAD_SIZE
from protocol.messages import MessageType


# Manifest fragment header:
# Transfer ID: 16 bytes
# Fragment index: 2 bytes
# Fragment count: 2 bytes
# Total manifest size: 4 bytes

MANIFEST_HEADER = struct.Struct("!16sHHI")
MANIFEST_HEADER_SIZE = MANIFEST_HEADER.size

MAX_MANIFEST_DATA = MAX_PAYLOAD_SIZE - MANIFEST_HEADER_SIZE
MAX_MANIFEST_SIZE = 1024 * 1024


class ManifestTransferError(Exception):
    """Raised when manifest transfer data is invalid."""


def split_manifest(manifest, transfer_id=None):
    """
    Convert a manifest dictionary into UDP-sized FILE_ADVERTISE payloads.
    """

    if not isinstance(manifest, dict):
        raise ManifestTransferError("Manifest must be a dictionary")

    try:
        manifest_bytes = json.dumps(
            manifest,
            separators=(",", ":"),
            sort_keys=True
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise ManifestTransferError("Manifest cannot be serialized") from error

    total_size = len(manifest_bytes)

    if total_size == 0 or total_size > MAX_MANIFEST_SIZE:
        raise ManifestTransferError("Invalid manifest size")

    if transfer_id is None:
        transfer_id = secrets.token_bytes(16)

    if not isinstance(transfer_id, bytes) or len(transfer_id) != 16:
        raise ManifestTransferError("Transfer ID must be 16 bytes")

    fragment_count = math.ceil(total_size / MAX_MANIFEST_DATA)

    if fragment_count > 65535:
        raise ManifestTransferError("Too many manifest fragments")

    payloads = []

    for index in range(fragment_count):
        start = index * MAX_MANIFEST_DATA
        end = start + MAX_MANIFEST_DATA
        fragment_data = manifest_bytes[start:end]

        header = MANIFEST_HEADER.pack(
            transfer_id,
            index,
            fragment_count,
            total_size
        )

        payloads.append(header + fragment_data)

    return payloads


class ManifestReceiver:
    """
    Receives manifest fragments and imports completed manifests
    into a FileManager.
    """

    def __init__(self, file_manager):
        self.file_manager = file_manager
        self.lock = threading.Lock()

        self.transfers = {}
        self.completed_transfers = set()

    def handle_packet(self, packet, address):
        """Handle an incoming FILE_ADVERTISE packet."""

        if packet.message_type != MessageType.FILE_ADVERTISE:
            return False

        payload = packet.payload

        if len(payload) <= MANIFEST_HEADER_SIZE:
            return False

        try:
            (
                transfer_id,
                fragment_index,
                fragment_count,
                total_size
            ) = MANIFEST_HEADER.unpack(
                payload[:MANIFEST_HEADER_SIZE]
            )

            fragment_data = payload[MANIFEST_HEADER_SIZE:]

            if fragment_count == 0:
                return False

            if fragment_index >= fragment_count:
                return False

            if total_size == 0 or total_size > MAX_MANIFEST_SIZE:
                return False

            expected_count = math.ceil(
                total_size / MAX_MANIFEST_DATA
            )

            if fragment_count != expected_count:
                return False

            expected_length = (
                MAX_MANIFEST_DATA
                if fragment_index < fragment_count - 1
                else total_size - (
                    MAX_MANIFEST_DATA * (fragment_count - 1)
                )
            )

            if len(fragment_data) != expected_length:
                return False

        except (ValueError, struct.error):
            return False

        transfer_key = (packet.sender_id, transfer_id)

        metadata = (fragment_count, total_size)

        with self.lock:

            if transfer_key in self.completed_transfers:
                return True

            if transfer_key not in self.transfers:
                self.transfers[transfer_key] = {
                    "metadata": metadata,
                    "fragments": {}
                }

            transfer = self.transfers[transfer_key]

            if transfer["metadata"] != metadata:
                del self.transfers[transfer_key]
                return False

            fragments = transfer["fragments"]

            existing = fragments.get(fragment_index)

            if existing is not None:
                return existing == fragment_data

            fragments[fragment_index] = fragment_data

            if len(fragments) != fragment_count:
                return True

            try:
                manifest_bytes = b"".join(
                    fragments[index]
                    for index in range(fragment_count)
                )

                if len(manifest_bytes) != total_size:
                    raise ManifestTransferError(
                        "Reassembled manifest size mismatch"
                    )

                manifest = json.loads(
                    manifest_bytes.decode("utf-8")
                )

                self.file_manager.import_manifest(manifest)

            except Exception as error:
                print(f"[MANIFEST ERROR] {error}")
                del self.transfers[transfer_key]
                return False

            self.completed_transfers.add(transfer_key)
            del self.transfers[transfer_key]

            print(
                f"[MANIFEST RECEIVED] "
                f"{manifest['filename']} "
                f"({fragment_count} fragments)"
            )

            return True
