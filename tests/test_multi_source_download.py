import hashlib
import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from protocol.chunk_request_service import ChunkRequestService
from protocol.multi_source_downloader import MultiSourceDownloader


class TestMultiSourceDownload(unittest.TestCase):

    def test_downloads_different_chunks_from_two_peers(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)

            # Create an original file containing exactly two 64 KB chunks.
            original_data = bytes(range(256)) * 512
            source_file = root / "original.bin"
            source_file.write_bytes(original_data)

            owner = FileManager(root / "owner")
            manifest = owner.add_file(source_file)
            file_id = manifest["file_id"]

            self.assertEqual(manifest["chunk_count"], 2)

            # Create separate storage for two source peers and the receiver.
            manager_a = FileManager(root / "peer_a")
            manager_c = FileManager(root / "peer_c")
            receiver_manager = FileManager(root / "receiver")

            for manager in (manager_a, manager_c, receiver_manager):
                manager.import_manifest(manifest)

            # Peer A stores only chunk 0.
            manager_a.chunk_store.store_chunk(
                owner.get_chunk(file_id, 0)
            )

            # Peer C stores only chunk 1.
            manager_c.chunk_store.store_chunk(
                owner.get_chunk(file_id, 1)
            )

            transport_a = UDPTransport(
                peer_id=b"A" * 16, port=5401
            )
            transport_c = UDPTransport(
                peer_id=b"C" * 16, port=5402
            )
            transport_b = UDPTransport(
                peer_id=b"B" * 16, port=5403
            )

            try:
                # Register chunk-serving services on both source peers.
                service_a = ChunkRequestService(transport_a, manager_a)
                service_c = ChunkRequestService(transport_c, manager_c)

                service_a.register()
                service_c.register()

                # Peer B receives chunks and manages the download.
                downloader = MultiSourceDownloader(
                    transport_b, receiver_manager
                )

                # Each chunk comes from a different peer.
                chunk_sources = {
                    0: [("127.0.0.1", 5401)],
                    1: [("127.0.0.1", 5402)],
                }

                output_file = root / "downloaded.bin"

                result = downloader.download(
                    file_id,
                    chunk_sources,
                    output_file,
                    timeout=15.0
                )

                # Verify reconstructed file.
                self.assertTrue(result.exists())
                self.assertEqual(result.read_bytes(), original_data)

                expected_hash = hashlib.sha256(original_data).hexdigest()
                actual_hash = hashlib.sha256(result.read_bytes()).hexdigest()

                self.assertEqual(actual_hash, expected_hash)
                self.assertEqual(actual_hash, manifest["file_hash"])

                print("\n[SUCCESS] Multi-source download verified!")
                print("Chunk 0 source: Peer A (port 5401)")
                print("Chunk 1 source: Peer C (port 5402)")
                print(f"Original size: {len(original_data)} bytes")
                print(f"Downloaded size: {result.stat().st_size} bytes")
                print(f"SHA-256: {actual_hash}")

            finally:
                transport_a.close()
                transport_c.close()
                transport_b.close()


if __name__ == "__main__":
    unittest.main()
