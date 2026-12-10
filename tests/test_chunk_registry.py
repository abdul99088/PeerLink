
import unittest

from storage.chunk_registry import (
    ChunkLocationRegistry,
    ChunkRegistryError,
)


class TestChunkLocationRegistry(unittest.TestCase):

    def setUp(self):
        self.registry = ChunkLocationRegistry()
        self.file_id = "a" * 64

        self.peer_a = b"A" * 16
        self.peer_b = b"B" * 16
        self.peer_c = b"C" * 16

    def test_register_and_retrieve_replicas(self):
        self.registry.register_chunk(
            self.file_id, 0, self.peer_a, ("127.0.0.1", 5001)
        )
        self.registry.register_chunk(
            self.file_id, 0, self.peer_b, ("127.0.0.1", 5002)
        )

        locations = self.registry.get_locations(self.file_id, 0)

        self.assertEqual(len(locations), 2)

        addresses = {item["address"] for item in locations}

        self.assertEqual(
            addresses,
            {("127.0.0.1", 5001), ("127.0.0.1", 5002)}
        )

    def test_registering_same_peer_updates_address(self):
        self.registry.register_chunk(
            self.file_id, 0, self.peer_a, ("127.0.0.1", 5001)
        )
        self.registry.register_chunk(
            self.file_id, 0, self.peer_a, ("127.0.0.1", 6001)
        )

        locations = self.registry.get_locations(self.file_id, 0)

        self.assertEqual(len(locations), 1)
        self.assertEqual(locations[0]["address"], ("127.0.0.1", 6001))

    def test_remove_crashed_peer(self):
        self.registry.register_chunk(
            self.file_id, 0, self.peer_a, ("127.0.0.1", 5001)
        )
        self.registry.register_chunk(
            self.file_id, 0, self.peer_b, ("127.0.0.1", 5002)
        )
        self.registry.register_chunk(
            self.file_id, 1, self.peer_a, ("127.0.0.1", 5001)
        )

        self.registry.remove_peer(self.peer_a)

        self.assertEqual(len(self.registry.get_locations(self.file_id, 0)), 1)
        self.assertEqual(len(self.registry.get_locations(self.file_id, 1)), 0)

    def test_remove_file(self):
        self.registry.register_chunk(
            self.file_id, 0, self.peer_a, ("127.0.0.1", 5001)
        )

        self.registry.remove_file(self.file_id)

        self.assertEqual(self.registry.get_locations(self.file_id, 0), [])

    def test_invalid_peer_id_rejected(self):
        with self.assertRaises(ChunkRegistryError):
            self.registry.register_chunk(
                self.file_id, 0, b"short", ("127.0.0.1", 5001)
            )


if __name__ == "__main__":
    unittest.main()
