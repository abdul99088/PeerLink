
import hashlib
import tempfile
import time
import unittest
from pathlib import Path

from networking.membership import MembershipManager
from networking.transport import UDPTransport
from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry
from protocol.messages import MessageType
from protocol.chunk_receiver import ChunkReceiver
from protocol.distribution_service import DistributionService


class TestCrashReplicaRecovery(unittest.TestCase):

    def test_crashed_peer_is_detected_and_replica_restored(self):

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)

            original_data = b"CRASH-RECOVERY-" * 4096
            source_file = root / "crash_test.bin"
            source_file.write_bytes(original_data)

            owner_manager = FileManager(root / "owner")
            manager_b = FileManager(root / "peer_b")
            manager_c = FileManager(root / "peer_c")

            manifest = owner_manager.add_file(source_file)
            file_id = manifest["file_id"]
            chunk_count = manifest["chunk_count"]

            manager_b.import_manifest(manifest)
            manager_c.import_manifest(manifest)

            peer_ids = {
                "O": b"O" * 16,
                "A": b"A" * 16,
                "B": b"B" * 16,
                "C": b"C" * 16,
            }

            ports = {
                "O": 5940,
                "A": 5941,
                "C": 5942,
                "B": 5943,
            }

            addresses = {
                name: ("127.0.0.1", port)
                for name, port in ports.items()
            }

            transports = {}

            owner_membership = None
            peer_a_membership = None
            peer_b_membership = None
            peer_c_membership = None

            try:
                # Start owner and C data transports.
                transports["O"] = UDPTransport(
                    peer_id=peer_ids["O"],
                    port=ports["O"]
                )

                transports["C"] = UDPTransport(
                    peer_id=peer_ids["C"],
                    port=ports["C"]
                )

                # C receives replacement chunks.
                receiver_c = ChunkReceiver(manager_c)

                transports["C"].register_handler(
                    MessageType.CHUNK_DATA,
                    receiver_c.handle_packet
                )

                # Start REAL membership managers for all peers.
                owner_membership = MembershipManager(
                    peer_id=peer_ids["O"],
                    peer_name="Owner",
                    peer_port=ports["O"]
                )

                peer_a_membership = MembershipManager(
                    peer_id=peer_ids["A"],
                    peer_name="Peer-A",
                    peer_port=ports["A"]
                )

                peer_b_membership = MembershipManager(
                    peer_id=peer_ids["B"],
                    peer_name="Peer-B",
                    peer_port=ports["B"]
                )

                peer_c_membership = MembershipManager(
                    peer_id=peer_ids["C"],
                    peer_name="Peer-C",
                    peer_port=ports["C"]
                )

                # Owner knows all three peers.
                owner_membership._upsert_peer(
                    peer_ids["A"],
                    "127.0.0.1",
                    ports["A"],
                    "Peer-A"
                )

                owner_membership._upsert_peer(
                    peer_ids["B"],
                    "127.0.0.1",
                    ports["B"],
                    "Peer-B"
                )

                owner_membership._upsert_peer(
                    peer_ids["C"],
                    "127.0.0.1",
                    ports["C"],
                    "Peer-C"
                )

                # All three peers know the owner.
                # This allows their heartbeat threads to keep
                # the owner's membership records alive.
                for membership in (
                    peer_a_membership,
                    peer_b_membership,
                    peer_c_membership
                ):
                    membership._upsert_peer(
                        peer_ids["O"],
                        "127.0.0.1",
                        ports["O"],
                        "Owner"
                    )

                # Register A and B as the initial replicas.
                registry = ChunkLocationRegistry()

                for index in range(chunk_count):
                    registry.register_chunk(
                        file_id,
                        index,
                        peer_ids["A"],
                        addresses["A"]
                    )

                    registry.register_chunk(
                        file_id,
                        index,
                        peer_ids["B"],
                        addresses["B"]
                    )

                # Enable automatic recovery.
                distributor = DistributionService(
                    transports["O"],
                    owner_manager,
                    registry=registry
                )

                distributor.register_membership_handler(
                    owner_membership,
                    file_id,
                    replication_factor=2
                )

                print("\n====================================")
                print("INITIAL MEMBERSHIP")
                print("====================================")

                for peer in owner_membership.get_peers():
                    print(f"{peer.name}: {peer.host}:{peer.port}")

                print("\n====================================")
                print("SIMULATING UNEXPECTED PEER CRASH")
                print("====================================")

                # Stop A without sending LEAVE.
                peer_a_membership.running = False
                peer_a_membership.stop_event.set()
                peer_a_membership.sock.close()

                peer_a_membership.receiver_thread.join(timeout=2)
                peer_a_membership.heartbeat_thread.join(timeout=2)

                peer_a_membership = None

                print("[SIMULATED CRASH] Peer A stopped without LEAVE.")

                # Wait for the owner's heartbeat timeout detection.
                deadline = time.monotonic() + 18

                while time.monotonic() < deadline:

                    active_ids = {
                        peer.peer_id
                        for peer in owner_membership.get_peers()
                    }

                    if peer_ids["A"] not in active_ids:
                        break

                    time.sleep(0.2)

                active_ids = {
                    peer.peer_id
                    for peer in owner_membership.get_peers()
                }

                self.assertNotIn(
                    peer_ids["A"],
                    active_ids,
                    "Heartbeat failure detection did not remove A."
                )

                self.assertIn(
                    peer_ids["B"],
                    active_ids,
                    "Peer B should remain active."
                )

                self.assertIn(
                    peer_ids["C"],
                    active_ids,
                    "Peer C should remain active."
                )

                print("[SUCCESS] A crashed and was detected.")
                print("[SUCCESS] B and C remain active.")

                # Wait for automatic replacement transfer.
                deadline = time.monotonic() + 20
                all_recovered = False

                while time.monotonic() < deadline:

                    all_recovered = True

                    for index in range(chunk_count):

                        try:
                            chunk = manager_c.get_chunk(
                                file_id,
                                index
                            )
                        except Exception:
                            all_recovered = False
                            break

                        expected_hash = manifest["chunk_hashes"][index]

                        if hashlib.sha256(chunk).hexdigest() != expected_hash:
                            all_recovered = False
                            break

                        locations = registry.get_locations(
                            file_id,
                            index
                        )

                        location_addresses = {
                            tuple(item["address"])
                            for item in locations
                        }

                        if addresses["C"] not in location_addresses:
                            all_recovered = False
                            break

                    if all_recovered:
                        break

                    time.sleep(0.2)

                self.assertTrue(
                    all_recovered,
                    "Automatic replica recovery did not finish."
                )

                # Verify final replica locations and data integrity.
                for index in range(chunk_count):

                    chunk = manager_c.get_chunk(file_id, index)

                    self.assertEqual(
                        hashlib.sha256(chunk).hexdigest(),
                        manifest["chunk_hashes"][index]
                    )

                    locations = registry.get_locations(
                        file_id,
                        index
                    )

                    final_addresses = {
                        tuple(item["address"])
                        for item in locations
                    }

                    self.assertNotIn(
                        addresses["A"],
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

                print("\n========================================")
                print("[SUCCESS] CRASH RECOVERY VERIFIED!")
                print("========================================")
                print("Peer A crashed without LEAVE: VERIFIED")
                print("Heartbeat timeout detection: VERIFIED")
                print("Peer B remained active: VERIFIED")
                print("Peer C remained active: VERIFIED")
                print("Automatic replica recovery: VERIFIED")
                print("Replacement chunks stored on C: VERIFIED")
                print("SHA-256 integrity: VERIFIED")
                print("Replica count restored to 2")

            finally:
                # Stop owner first so closing B/C cannot trigger
                # additional recovery callbacks on a live owner.
                if owner_membership is not None:
                    owner_membership.close()

                if peer_a_membership is not None:
                    peer_a_membership.close()

                if peer_b_membership is not None:
                    peer_b_membership.close()

                if peer_c_membership is not None:
                    peer_c_membership.close()

                for transport in transports.values():
                    transport.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
