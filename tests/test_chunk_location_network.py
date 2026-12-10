
import unittest

from networking.transport import UDPTransport
from storage.chunk_registry import ChunkLocationRegistry
from protocol.chunk_location_service import ChunkLocationService


class TestChunkLocationNetwork(unittest.TestCase):

    def test_two_peers_exchange_chunk_locations(self):
        peer_a_id = b"A" * 16
        peer_b_id = b"B" * 16
        storage_peer_id = b"C" * 16

        peer_a = UDPTransport(peer_id=peer_a_id, port=5801)
        peer_b = UDPTransport(peer_id=peer_b_id, port=5802)

        try:
            registry_a = ChunkLocationRegistry()
            registry_b = ChunkLocationRegistry()

            file_id = "a" * 64

            # Peer A knows which peers store the file chunks.
            registry_a.register_chunk(
                file_id,
                0,
                storage_peer_id,
                ("127.0.0.1", 5803)
            )

            registry_a.register_chunk(
                file_id,
                1,
                peer_b_id,
                ("127.0.0.1", 5802)
            )

            # Start location services on both peers.
            service_a = ChunkLocationService(
                peer_a, registry_a
            )

            service_b = ChunkLocationService(
                peer_b, registry_b
            )

            # Peer B asks Peer A for the locations.
            locations = service_b.request_locations(
                file_id=file_id,
                chunk_count=2,
                address=("127.0.0.1", 5801),
                timeout=5.0
            )

            print("\nReceived chunk locations:")
            for index, sources in locations.items():
                print(f"Chunk {index}: {sources}")

            # Verify both chunks have the correct locations.
            self.assertEqual(
                locations[0],
                [("127.0.0.1", 5803)]
            )

            self.assertEqual(
                locations[1],
                [("127.0.0.1", 5802)]
            )

            print("\nSUCCESS: UDP location exchange completed!")

        finally:
            peer_a.close()
            peer_b.close()


if __name__ == "__main__":
    unittest.main()
