
import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from protocol.messages import MessageType
from protocol.manifest_transfer import split_manifest, ManifestReceiver
from storage.file_manager import FileManager


class TestManifestNetworkTransfer(unittest.TestCase):

    def test_manifest_transfers_between_two_udp_peers(self):
        peer_a = None
        peer_b = None

        with tempfile.TemporaryDirectory() as temp_dir:
            try:
                peer_a_id = b"A" * 16
                peer_b_id = b"B" * 16

                # Each peer has independent storage.
                sender_manager = FileManager(
                    root_directory=Path(temp_dir) / "peer_a_data"
                )

                receiver_manager = FileManager(
                    root_directory=Path(temp_dir) / "peer_b_data"
                )

                # Create a 2 MiB file at Peer A.
                source_file = Path(temp_dir) / "sample_2mb.bin"
                original_data = bytes(range(256)) * 8192
                source_file.write_bytes(original_data)

                # Generate the manifest at Peer A.
                manifest = sender_manager.add_file(source_file)

                print(f"\nOriginal file: {manifest['filename']}")
                print(f"File size: {manifest['file_size']} bytes")
                print(f"Chunks: {manifest['chunk_count']}")

                # Create Peer B's manifest receiver.
                manifest_receiver = ManifestReceiver(receiver_manager)

                # Start two actual UDP transports.
                peer_a = UDPTransport(
                    peer_id=peer_a_id,
                    port=5201
                )

                peer_b = UDPTransport(
                    peer_id=peer_b_id,
                    port=5202
                )

                # Register manifest reception at Peer B.
                peer_b.register_handler(
                    MessageType.FILE_ADVERTISE,
                    manifest_receiver.handle_packet
                )

                # Fragment the manifest into UDP-sized payloads.
                payloads = split_manifest(manifest)

                print(f"Manifest fragments: {len(payloads)}")

                self.assertGreater(
                    len(payloads),
                    1,
                    "Test manifest should require multiple fragments"
                )

                # Send fragments in reverse order to test reassembly.
                for index, payload in enumerate(
                    reversed(payloads),
                    start=1
                ):
                    acknowledged = peer_a.send_reliable(
                        message_type=MessageType.FILE_ADVERTISE,
                        payload=payload,
                        destination=("127.0.0.1", 5202),
                        timeout=1.0,
                        max_retries=5
                    )

                    self.assertTrue(
                        acknowledged,
                        f"Manifest fragment {index} was not acknowledged"
                    )

                    print(
                        f"[SENT] Fragment {index}/{len(payloads)} acknowledged"
                    )

                # Retrieve the imported manifest from Peer B.
                received_manifest = receiver_manager.get_manifest(
                    manifest["file_id"]
                )

                # Verify the received manifest.
                self.assertEqual(
                    received_manifest["file_id"],
                    manifest["file_id"]
                )

                self.assertEqual(
                    received_manifest["filename"],
                    manifest["filename"]
                )

                self.assertEqual(
                    received_manifest["file_size"],
                    manifest["file_size"]
                )

                self.assertEqual(
                    received_manifest["chunk_hashes"],
                    manifest["chunk_hashes"]
                )

                self.assertEqual(
                    received_manifest["file_hash"],
                    manifest["file_hash"]
                )

                print(
                    "\n[SUCCESS] Peer B received and imported "
                    "the complete manifest."
                )

            finally:
                if peer_a is not None:
                    peer_a.close()

                if peer_b is not None:
                    peer_b.close()


if __name__ == "__main__":
    unittest.main()
