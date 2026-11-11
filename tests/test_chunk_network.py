
import hashlib
import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from protocol.messages import MessageType
from protocol.chunk_transfer import split_chunk
from protocol.chunk_receiver import ChunkReceiver
from storage.file_manager import FileManager


class TestChunkNetworkTransfer(unittest.TestCase):

    def test_chunk_transfers_between_two_udp_peers(self):
        peer_a = None
        peer_b = None

        with tempfile.TemporaryDirectory() as temp_dir:
            try:
                # Prepare separate identities for the two peers.
                peer_a_id = b"A" * 16
                peer_b_id = b"B" * 16

                # Peer B gets its own storage directory.
                receiver_file_manager = FileManager(
                    root_directory=Path(temp_dir) / "peer_b_data"
                )

                # Create Peer B's chunk receiver.
                chunk_receiver = ChunkReceiver(receiver_file_manager)

                # Start two actual UDP transports.
                peer_a = UDPTransport(
                    peer_id=peer_a_id,
                    port=5101
                )

                peer_b = UDPTransport(
                    peer_id=peer_b_id,
                    port=5102
                )

                # Tell Peer B how to handle incoming CHUNK_DATA packets.
                peer_b.register_handler(
                    MessageType.CHUNK_DATA,
                    chunk_receiver.handle_packet
                )

                # Generate test data: 56,320 bytes.
                original_data = bytes(range(256)) * 220

                file_id = hashlib.sha256(
                    b"PeerLink network integration test"
                ).hexdigest()

                expected_chunk_hash = hashlib.sha256(
                    original_data
                ).hexdigest()

                # Split the chunk into UDP-sized segments.
                segments = split_chunk(
                    file_id_hex=file_id,
                    chunk_index=0,
                    chunk_data=original_data
                )

                print(f"\nOriginal chunk size: {len(original_data)} bytes")
                print(f"Segments to send: {len(segments)}")

                # Send every segment reliably from A to B.
                for index, segment_payload in enumerate(
                    segments,
                    start=1
                ):
                    acknowledged = peer_a.send_reliable(
                        message_type=MessageType.CHUNK_DATA,
                        payload=segment_payload,
                        destination=("127.0.0.1", 5102),
                        timeout=1.0,
                        max_retries=5
                    )

                    self.assertTrue(
                        acknowledged,
                        f"Segment {index} was not acknowledged"
                    )

                    print(
                        f"[SENT] Segment {index}/{len(segments)} acknowledged"
                    )

                # Read the completed chunk from Peer B's storage.
                stored_data = receiver_file_manager.chunk_store.read_chunk(
                    expected_chunk_hash
                )

                # Verify exact data and hash equality.
                self.assertEqual(stored_data, original_data)

                stored_hash = hashlib.sha256(stored_data).hexdigest()
                self.assertEqual(stored_hash, expected_chunk_hash)

                print(
                    "\n[SUCCESS] Peer B received and stored the complete chunk."
                )
                print(f"SHA-256: {stored_hash}")

            finally:
                # Always close both UDP sockets.
                if peer_a is not None:
                    peer_a.close()

                if peer_b is not None:
                    peer_b.close()


if __name__ == "__main__":
    unittest.main()
