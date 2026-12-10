import hashlib
import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from protocol.chunk_request_service import ChunkRequestService
from protocol.multi_source_downloader import MultiSourceDownloader


class TestReplicaFailover(unittest.TestCase):

    def test_download_falls_back_to_second_replica(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)

            # Create a file containing two 64 KB chunks.
            original_data = bytes(range(256)) * 512
            source_file = root / "original.bin"
            source_file.write_bytes(original_data)

            owner = FileManager(root / "owner")
            manifest = owner.add_file(source_file)
            file_id = manifest["file_id"]

            manager_a = FileManager(root / "peer_a")
            manager_c = FileManager(root / "peer_c")
            receiver_manager = FileManager(root / "receiver")

            for manager in (manager_a, manager_c, receiver_manager):
                manager.import_manifest(manifest)

            # Peer A stores chunk 0; Peer C stores chunk 1.
            manager_a.chunk_store.store_chunk(
                owner.get_chunk(file_id, 0)
            )
            manager_c.chunk_store.store_chunk(
                owner.get_chunk(file_id, 1)
            )

            transport_a = UDPTransport(
                peer_id=b"A" * 16, port=5501
            )
            transport_c = UDPTransport(
                peer_id=b"C" * 16, port=5502
            )
            transport_b = UDPTransport(
                peer_id=b"B" * 16, port=5503
            )

            try:
                ChunkRequestService(
                    transport_a, manager_a
                ).register()

                ChunkRequestService(
                    transport_c, manager_c
                ).register()

                downloader = MultiSourceDownloader(
                    transport_b, receiver_manager
                )

                # Port 5599 is deliberately unavailable.
                # Peer A is the backup source for chunk 0.
                chunk_sources = {
                    0: [
                        ("127.0.0.1", 5599),
                        ("127.0.0.1", 5501),
                    ],
                    1: [
                        ("127.0.0.1", 5502),
                    ],
                }

                output_file = root / "downloaded.bin"

                result = downloader.download(
                    file_id,
                    chunk_sources,
                    output_file,
                    timeout=15.0
                )

                downloaded_data = result.read_bytes()

                expected_hash = hashlib.sha256(
                    original_data
                ).hexdigest()

                actual_hash = hashlib.sha256(
                    downloaded_data
                ).hexdigest()

                self.assertEqual(downloaded_data, original_data)
                self.assertEqual(actual_hash, expected_hash)
                self.assertEqual(actual_hash, manifest["file_hash"])

                print("\n[SUCCESS] Replica failover verified!")
                print("First source: unavailable (port 5599)")
                print("Backup source: Peer A (port 5501)")
                print("Chunk 1 source: Peer C (port 5502)")
                print(f"Downloaded size: {len(downloaded_data)} bytes")
                print(f"SHA-256: {actual_hash}")

            finally:
                transport_a.close()
                transport_c.close()
                transport_b.close()


if __name__ == "__main__":
    unittest.main()
