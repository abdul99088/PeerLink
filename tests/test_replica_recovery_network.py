
import hashlib
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry

from protocol.messages import MessageType
from protocol.chunk_receiver import ChunkReceiver
from protocol.distribution_service import DistributionService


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


class TestRealUDPReplicaRecovery(unittest.TestCase):

    def test_departed_peer_replica_is_restored_over_udp(self):

        with tempfile.TemporaryDirectory() as temp:

            root = Path(temp)

            # --------------------------------------------------
            # 1. CREATE ORIGINAL FILE AND OWNER STORAGE
            # --------------------------------------------------

            original_data = b"R" * 65536

            source_file = root / "recovery_test.bin"
            source_file.write_bytes(original_data)

            owner_manager = FileManager(root / "owner")
            manifest = owner_manager.add_file(source_file)

            file_id = manifest["file_id"]
            expected_hash = hashlib.sha256(
                original_data
            ).hexdigest()

            self.assertEqual(manifest["chunk_count"], 1)

            # --------------------------------------------------
            # 2. CREATE STORAGE PEERS B AND C
            # --------------------------------------------------

            manager_b = FileManager(root / "peer_b")
            manager_c = FileManager(root / "peer_c")

            # Both peers know the file metadata.
            manager_b.import_manifest(manifest)
            manager_c.import_manifest(manifest)

            # B physically stores the original replica.
            manager_b.chunk_store.store_chunk(original_data)

            self.assertEqual(
                hashlib.sha256(
                    manager_b.get_chunk(file_id, 0)
                ).hexdigest(),
                expected_hash
            )

            # C initially does not have the chunk.
            with self.assertRaises(Exception):
                manager_c.get_chunk(file_id, 0)

            # --------------------------------------------------
            # 3. START THREE REAL UDP TRANSPORTS
            # --------------------------------------------------

            peer_ids = {
                "O": b"O" * 16,
                "B": b"B" * 16,
                "C": b"C" * 16,
            }

            ports = {
                "O": 5910,
                "B": 5911,
                "C": 5912,
            }

            addresses = {
                name: ("127.0.0.1", port)
                for name, port in ports.items()
            }

            transports = {}

            try:

                for name in ["O", "B", "C"]:
                    transports[name] = UDPTransport(
                        peer_id=peer_ids[name],
                        port=ports[name]
                    )

                # C must receive and store replacement chunks.
                receiver_c = ChunkReceiver(manager_c)

                transports["C"].register_handler(
                    MessageType.CHUNK_DATA,
                    receiver_c.handle_packet
                )

                # --------------------------------------------------
                # 4. REGISTER THE ORIGINAL REPLICA LOCATIONS
                # --------------------------------------------------

                registry = ChunkLocationRegistry()

                # A has left, but its old location is still recorded.
                registry.register_chunk(
                    file_id,
                    0,
                    b"A" * 16,
                    ("127.0.0.1", 5913)
                )

                # B is the surviving replica.
                registry.register_chunk(
                    file_id,
                    0,
                    peer_ids["B"],
                    addresses["B"]
                )

                # --------------------------------------------------
                # 5. CREATE ACTIVE MEMBERSHIP: B AND C
                # --------------------------------------------------

                active_peers = [
                    SimpleNamespace(
                        peer_id=peer_ids["B"],
                        name="B",
                        host=addresses["B"][0],
                        port=addresses["B"][1]
                    ),
                    SimpleNamespace(
                        peer_id=peer_ids["C"],
                        name="C",
                        host=addresses["C"][0],
                        port=addresses["C"][1]
                    ),
                ]

                membership = FakeMembership(active_peers)

                # --------------------------------------------------
                # 6. ENABLE AUTOMATIC RECOVERY
                # --------------------------------------------------

                distributor = DistributionService(
                    transports["O"],
                    owner_manager,
                    registry=registry
                )

                distributor.register_membership_handler(
                    membership,
                    file_id,
                    replication_factor=2
                )

                # --------------------------------------------------
                # 7. SIMULATE PEER A LEAVING
                # --------------------------------------------------

                departed_peer = SimpleNamespace(
                    peer_id=b"A" * 16,
                    name="A",
                    host="127.0.0.1",
                    port=5913
                )

                print("\n========== PEER A LEAVES ==========")

                membership.leave_handler(departed_peer)

                # --------------------------------------------------
                # 8. VERIFY C PHYSICALLY RECEIVED THE CHUNK
                # --------------------------------------------------

                recovered_chunk = manager_c.get_chunk(
                    file_id,
                    0
                )

                recovered_hash = hashlib.sha256(
                    recovered_chunk
                ).hexdigest()

                self.assertEqual(
                    recovered_hash,
                    expected_hash
                )

                self.assertEqual(
                    recovered_chunk,
                    original_data
                )

                # --------------------------------------------------
                # 9. VERIFY FINAL REPLICA LOCATIONS
                # --------------------------------------------------

                locations = registry.get_locations(
                    file_id,
                    0
                )

                final_addresses = {
                    tuple(item["address"])
                    for item in locations
                }

                self.assertNotIn(
                    ("127.0.0.1", 5913),
                    final_addresses
                )

                self.assertIn(
                    addresses["B"],
                    final_addresses
                )

                self.assertIn(
                    addresses["C"],
                    final_addresses
                )

                self.assertEqual(len(final_addresses), 2)

                # --------------------------------------------------
                # 10. FINAL RESULTS
                # --------------------------------------------------

                print("\n========================================")
                print("[SUCCESS] REAL UDP REPLICA RECOVERY VERIFIED!")
                print("========================================")
                print("Departed peer: A")
                print("Surviving replica: B")
                print("Replacement peer: C")
                print("Actual UDP transfer: VERIFIED")
                print("Replacement chunk stored: VERIFIED")
                print("SHA-256 integrity: VERIFIED")
                print("Final replica count: 2")
                print(f"Chunk SHA-256: {recovered_hash}")

            finally:

                for transport in transports.values():
                    transport.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
