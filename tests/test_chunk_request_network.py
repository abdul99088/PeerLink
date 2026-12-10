import hashlib
import tempfile
import time
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from protocol.messages import MessageType
from protocol.chunk_receiver import ChunkReceiver
from protocol.chunk_request import encode_chunk_request
from protocol.chunk_request_service import ChunkRequestService
from storage.file_manager import FileManager


class TestChunkRequestNetwork(unittest.TestCase):

    def test_peer_requests_chunk_from_another_peer(self):

        peer_a = None
        peer_b = None

        with tempfile.TemporaryDirectory() as temp_dir:

            try:
                # Create independent storage for both peers.
                sender_manager = FileManager(
                    root_directory=Path(temp_dir) / "peer_a_data"
                )

                receiver_manager = FileManager(
                    root_directory=Path(temp_dir) / "peer_b_data"
                )

                # Create a sample file containing 56,320 bytes.
                source_file = Path(temp_dir) / "request_test.bin"
                original_data = bytes(range(256)) * 220
                source_file.write_bytes(original_data)

                # Peer A adds the file to its storage.
                manifest = sender_manager.add_file(source_file)

                file_id = manifest["file_id"]
                expected_chunk_hash = manifest["chunk_hashes"][0]

                print("\n--- FILE CREATED AT PEER A ---")
                print(f"File: {manifest['filename']}")
                print(f"File ID: {file_id}")
                print(f"Chunks: {manifest['chunk_count']}")

                # Peer B receives the file metadata.
                receiver_manager.import_manifest(manifest)

                # Prepare Peer B's chunk receiver.
                chunk_receiver = ChunkReceiver(receiver_manager)

                # Start both UDP peers.
                peer_a = UDPTransport(
                    peer_id=b"A" * 16,
                    port=5301
                )

                peer_b = UDPTransport(
                    peer_id=b"B" * 16,
                    port=5302
                )

                # Peer B accepts incoming chunk segments.
                peer_b.register_handler(
                    MessageType.CHUNK_DATA,
                    chunk_receiver.handle_packet
                )

                # Peer A handles requests for its stored chunks.
                chunk_service = ChunkRequestService(
                    peer_a,
                    sender_manager
                )
                chunk_service.register()

                # Peer B requests chunk zero from Peer A.
                request_payload = encode_chunk_request(
                    file_id,
                    0
                )

                print("\n--- PEER B REQUESTS CHUNK 0 ---")

                acknowledged = peer_b.send_reliable(
                    message_type=MessageType.CHUNK_REQUEST,
                    payload=request_payload,
                    destination=("127.0.0.1", 5301),
                    timeout=1.0,
                    max_retries=5
                )

                self.assertTrue(
                    acknowledged,
                    "Peer A did not acknowledge the chunk request"
                )

                print("\n--- WAITING FOR CHUNK TRANSFER ---")

                # The request handler sends data in a worker thread.
                # Wait for Peer B to finish receiving and storing it.
                deadline = time.monotonic() + 15

                while time.monotonic() < deadline:

                    with chunk_receiver.lock:
                        completed = bool(
                            chunk_receiver.completed_transfers
                        )

                    if completed:
                        break

                    time.sleep(0.1)

                self.assertTrue(
                    completed,
                    "Peer B did not complete the requested chunk transfer"
                )

                # Read the chunk from Peer B's actual storage.
                stored_data = receiver_manager.chunk_store.read_chunk(
                    expected_chunk_hash
                )

                # Verify exact byte-for-byte equality.
                self.assertEqual(stored_data, original_data)

                # Verify the SHA-256 hash.
                stored_hash = hashlib.sha256(
                    stored_data
                ).hexdigest()

                self.assertEqual(
                    stored_hash,
                    expected_chunk_hash
                )

                print("\n[SUCCESS] End-to-end chunk request completed!")
                print(f"Original size: {len(original_data)} bytes")
                print(f"Received size: {len(stored_data)} bytes")
                print(f"SHA-256: {stored_hash}")

            finally:

                if peer_a is not None:
                    peer_a.close()

                if peer_b is not None:
                    peer_b.close()


if __name__ == "__main__":
    unittest.main()
