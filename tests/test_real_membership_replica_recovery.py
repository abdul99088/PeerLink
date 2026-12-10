
import hashlib
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from networking.membership import MembershipManager
from networking.transport import UDPTransport
from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry
from protocol.messages import MessageType
from protocol.chunk_receiver import ChunkReceiver
from protocol.distribution_service import DistributionService


class TestRealMembershipReplicaRecovery(unittest.TestCase):

    def test_real_leave_message_triggers_replica_recovery(self):

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)

            original_data = b"M" * 65536
            source_file = root / "membership_recovery.bin"
            source_file.write_bytes(original_data)

            owner_manager = FileManager(root / "owner")
            manager_b = FileManager(root / "peer_b")
            manager_c = FileManager(root / "peer_c")

            manifest = owner_manager.add_file(source_file)
            file_id = manifest["file_id"]
            expected_hash = hashlib.sha256(original_data).hexdigest()

            manager_b.import_manifest(manifest)
            manager_c.import_manifest(manifest)

            # Peer B already holds the original chunk.
            manager_b.chunk_store.store_chunk(original_data)

            peer_ids = {
                "O": b"O" * 16,
                "A": b"A" * 16,
                "B": b"B" * 16,
                "C": b"C" * 16,
            }

            ports = {
                "O": 5930,
                "A": 5931,
                "C": 5932,
                "B": 5933,
            }

            addresses = {
                name: ("127.0.0.1", port)
                for name, port in ports.items()
            }

            transports = {}
            owner_membership = None
            peer_a_membership = None

            try:
                # Start actual UDP data transports.
                transports["O"] = UDPTransport(
                    peer_id=peer_ids["O"],
                    port=ports["O"]
                )

                transports["C"] = UDPTransport(
                    peer_id=peer_ids["C"],
                    port=ports["C"]
                )

                # Peer C receives and stores replacement chunks.
                receiver_c = ChunkReceiver(manager_c)

                transports["C"].register_handler(
                    MessageType.CHUNK_DATA,
                    receiver_c.handle_packet
                )

                # Start the owner's real membership manager.
                owner_membership = MembershipManager(
                    peer_id=peer_ids["O"],
                    peer_name="Owner",
                    peer_port=ports["O"]
                )

                # Populate the owner's active membership.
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

                # Create the real membership manager for departing A.
                peer_a_membership = MembershipManager(
                    peer_id=peer_ids["A"],
                    peer_name="Peer-A",
                    peer_port=ports["A"]
                )

                # A knows the owner's discovery address.
                peer_a_membership._upsert_peer(
                    peer_ids["O"],
                    "127.0.0.1",
                    ports["O"],
                    "Owner"
                )

                # Initial locations: A and B.
                registry = ChunkLocationRegistry()

                registry.register_chunk(
                    file_id,
                    0,
                    peer_ids["A"],
                    addresses["A"]
                )

                registry.register_chunk(
                    file_id,
                    0,
                    peer_ids["B"],
                    addresses["B"]
                )

                # Enable automatic join/leave recovery.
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

                print("\n========================================")
                print("SIMULATING REAL PEER A DEPARTURE")
                print("========================================")

                # This sends an actual UDP LEAVE packet.
                peer_a_membership.close()
                peer_a_membership = None

                # Wait for the real membership callback,
                # UDP chunk transfer and registry update.
                deadline = time.monotonic() + 12

                recovered_chunk = None

                while time.monotonic() < deadline:

                    try:
                        recovered_chunk = manager_c.get_chunk(
                            file_id,
                            0
                        )
                    except Exception:
                        time.sleep(0.1)
                        continue

                    locations = registry.get_locations(
                        file_id,
                        0
                    )

                    location_addresses = {
                        tuple(item["address"])
                        for item in locations
                    }

                    if addresses["C"] in location_addresses:
                        break

                    time.sleep(0.1)

                self.assertIsNotNone(
                    recovered_chunk,
                    "Peer C never received the replacement chunk."
                )

                self.assertEqual(
                    recovered_chunk,
                    original_data
                )

                self.assertEqual(
                    hashlib.sha256(recovered_chunk).hexdigest(),
                    expected_hash
                )

                # Confirm A was removed and B/C remain.
                final_locations = registry.get_locations(
                    file_id,
                    0
                )

                final_addresses = {
                    tuple(item["address"])
                    for item in final_locations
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

                self.assertEqual(
                    len(final_addresses),
                    2
                )

                print("\n========================================")
                print("[SUCCESS] REAL MEMBERSHIP RECOVERY VERIFIED!")
                print("========================================")
                print("Actual UDP LEAVE message: VERIFIED")
                print("Membership peer removal: VERIFIED")
                print("Automatic leave callback: VERIFIED")
                print("Automatic replica recovery: VERIFIED")
                print("Actual UDP chunk transfer: VERIFIED")
                print("Replacement chunk stored on C: VERIFIED")
                print("SHA-256 integrity: VERIFIED")
                print("Final replica count: 2")

            finally:
                if peer_a_membership is not None:
                    peer_a_membership.close()

                if owner_membership is not None:
                    owner_membership.close()

                for transport in transports.values():
                    transport.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
