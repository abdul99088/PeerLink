
import unittest
from types import SimpleNamespace

from protocol.distribution_service import DistributionService
from storage.chunk_registry import ChunkLocationRegistry


class FakeFileManager:

    def get_manifest(self, file_id):
        return {
            "filename": "recovery_test.bin",
            "chunk_count": 1
        }


class FakeMembership:

    def __init__(self, peers):
        self.peers = peers
        self.join_handler = None
        self.leave_handler = None

    def register_join_handler(self, callback):
        self.join_handler = callback

    def register_leave_handler(self, callback):
        self.leave_handler = callback

    def get_peers(self):
        return self.peers


class TestAutomaticReplicaRecovery(unittest.TestCase):

    def setUp(self):

        self.file_id = "a" * 64

        self.registry = ChunkLocationRegistry()

        self.peer_a_id = b"A" * 16
        self.peer_b_id = b"B" * 16
        self.peer_c_id = b"C" * 16

        self.address_a = ("127.0.0.1", 5001)
        self.address_b = ("127.0.0.1", 5002)
        self.address_c = ("127.0.0.1", 5003)

        # Initial replicas: A and B.
        # These IDs represent the original short placement IDs.
        self.registry.register_chunk(
            self.file_id,
            0,
            b"A".ljust(16, b"\0"),
            self.address_a
        )

        self.registry.register_chunk(
            self.file_id,
            0,
            b"B".ljust(16, b"\0"),
            self.address_b
        )

        self.active_peers = [
            SimpleNamespace(
                peer_id=self.peer_b_id,
                name="B",
                host=self.address_b[0],
                port=self.address_b[1]
            ),
            SimpleNamespace(
                peer_id=self.peer_c_id,
                name="C",
                host=self.address_c[0],
                port=self.address_c[1]
            )
        ]

        self.membership = FakeMembership(
            self.active_peers
        )

        self.service = DistributionService(
            transport=None,
            file_manager=FakeFileManager(),
            registry=self.registry
        )

        # Simulate a successful chunk transfer.
        self.sent_chunks = []

        self.service._send_chunk = (
            lambda file_id, chunk_index, address:
            self.sent_chunks.append(
                (chunk_index, address)
            )
        )

    def test_departure_automatically_restores_replica(self):

        self.service.register_membership_handler(
            self.membership,
            self.file_id
        )

        # Simulate peer A leaving.
        departed_peer = SimpleNamespace(
            peer_id=self.peer_a_id,
            name="A",
            host=self.address_a[0],
            port=self.address_a[1]
        )

        self.membership.leave_handler(
            departed_peer
        )

        locations = self.registry.get_locations(
            self.file_id,
            0
        )

        addresses = {
            tuple(item["address"])
            for item in locations
        }

        # A must be removed.
        self.assertNotIn(
            self.address_a,
            addresses
        )

        # B must remain.
        self.assertIn(
            self.address_b,
            addresses
        )

        # C must receive the replacement.
        self.assertIn(
            self.address_c,
            addresses
        )

        # Exactly two replicas must now exist.
        self.assertEqual(
            len(addresses),
            2
        )

        # Verify that a replacement transfer was attempted.
        self.assertIn(
            (0, self.address_c),
            self.sent_chunks
        )

        print("\n[SUCCESS] AUTOMATIC REPLICA RECOVERY VERIFIED!")
        print("Departed peer: A")
        print("Surviving replica: B")
        print("Replacement replica: C")
        print("Final replica count: 2")


if __name__ == "__main__":
    unittest.main(verbosity=2)
