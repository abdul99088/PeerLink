
import hashlib
import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from protocol.chunk_request_service import ChunkRequestService
from protocol.multi_source_downloader import MultiSourceDownloader
from protocol.messages import MessageType


class TestMidTransferFailover(unittest.TestCase):

    def test_download_recovers_when_primary_crashes_mid_transfer(self):

        with tempfile.TemporaryDirectory() as temp:

            root = Path(temp)

            # Exactly one 64 KB chunk.
            original_data = bytes(range(256)) * 256

            source_file = root / "original.bin"
            source_file.write_bytes(original_data)

            # Owner creates the file manifest.
            owner = FileManager(root / "owner")
            manifest = owner.add_file(source_file)
            file_id = manifest["file_id"]

            expected_chunk_hash = manifest["chunk_hashes"][0]

            # Three peer storage managers.
            manager_a = FileManager(root / "peer_a")
            manager_c = FileManager(root / "peer_c")
            receiver_manager = FileManager(root / "receiver")

            for manager in (manager_a, manager_c, receiver_manager):
                manager.import_manifest(manifest)

            # Both A and C hold a complete replica.
            chunk_data = owner.get_chunk(file_id, 0)

            manager_a.chunk_store.store_chunk(chunk_data)
            manager_c.chunk_store.store_chunk(chunk_data)

            # Start three UDP peers.
            transport_a = UDPTransport(
                peer_id=b"A" * 16,
                port=5611
            )

            transport_c = UDPTransport(
                peer_id=b"C" * 16,
                port=5612
            )

            transport_b = UDPTransport(
                peer_id=b"B" * 16,
                port=5613
            )

            primary_segments = []
            backup_segments = []

            primary_crashed = False

            try:

                # A and C can serve chunk requests.
                ChunkRequestService(
                    transport_a,
                    manager_a
                ).register()

                ChunkRequestService(
                    transport_c,
                    manager_c
                ).register()

                # B downloads the file.
                downloader = MultiSourceDownloader(
                    transport_b,
                    receiver_manager
                )

                # Preserve the original chunk receiver.
                original_handler = (
                    downloader.chunk_receiver.handle_packet
                )

                # Intercept incoming segments to simulate a crash.
                def crash_primary_during_transfer(packet, address):

                    nonlocal primary_crashed

                    result = original_handler(packet, address)

                    if packet.sender_id == b"A" * 16:

                        primary_segments.append(packet)

                        # Crash A after only five segments.
                        if (
                            len(primary_segments) == 5
                            and not primary_crashed
                        ):

                            primary_crashed = True

                            print(
                                "\n[TEST] Primary Peer A is crashing "
                                "after 5 segments!"
                            )

                            transport_a.close()

                    elif packet.sender_id == b"C" * 16:

                        backup_segments.append(packet)

                    return result

                transport_b.register_handler(
                    MessageType.CHUNK_DATA,
                    crash_primary_during_transfer
                )

                # Primary A is tried first.
                # Backup C is tried if A fails.
                chunk_sources = {
                    0: [
                        ("127.0.0.1", 5611),
                        ("127.0.0.1", 5612)
                    ]
                }

                output_file = root / "downloaded.bin"

                print("\n[TEST] Starting download...")
                print("[TEST] Primary: Peer A")
                print("[TEST] Backup: Peer C")

                result = downloader.download(
                    file_id=file_id,
                    chunk_sources=chunk_sources,
                    output_path=output_file,
                    timeout=3.0
                )

                downloaded_data = result.read_bytes()

                expected_hash = hashlib.sha256(
                    original_data
                ).hexdigest()

                actual_hash = hashlib.sha256(
                    downloaded_data
                ).hexdigest()

                # Verify the primary really crashed mid-transfer.
                self.assertTrue(primary_crashed)

                self.assertEqual(
                    len(primary_segments),
                    5
                )

                # The backup must send the entire chunk.
                self.assertEqual(
                    len(backup_segments),
                    61
                )

                # Verify the reconstructed file.
                self.assertEqual(
                    downloaded_data,
                    original_data
                )

                self.assertEqual(
                    actual_hash,
                    expected_hash
                )

                self.assertEqual(
                    actual_hash,
                    manifest["file_hash"]
                )

                print("\n[SUCCESS] MID-TRANSFER FAILOVER VERIFIED!")
                print("Primary Peer A: crashed after 5 segments")
                print("Backup Peer C: completed all 61 segments")
                print(f"Downloaded size: {len(downloaded_data)} bytes")
                print(f"SHA-256: {actual_hash}")

            finally:

                # close() is safe to call more than once.
                transport_a.close()
                transport_c.close()
                transport_b.close()


if __name__ == "__main__":
    unittest.main()
