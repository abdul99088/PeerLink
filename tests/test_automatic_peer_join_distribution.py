
import hashlib
import tempfile
import time
import unittest
from pathlib import Path

from config import LOCALHOST, DISCOVERY_PORT_OFFSET
from networking.transport import UDPTransport
from networking.membership import MembershipManager
from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry

from protocol.messages import MessageType
from protocol.manifest_transfer import ManifestReceiver
from protocol.chunk_receiver import ChunkReceiver
from protocol.chunk_request import encode_chunk_request
from protocol.chunk_request_service import ChunkRequestService
from protocol.distribution_service import DistributionService


class TestAutomaticPeerJoinDistribution(unittest.TestCase):

    def test_joining_peer_receives_chunks_automatically(self):

        with tempfile.TemporaryDirectory() as temp:

            root = Path(temp)

            # 1. Create a three-chunk file.
            original_data = b"".join(
                bytes((j + i) % 256 for j in range(65536))
                for i in range(3)
            )

            source_file = root / "original.bin"
            source_file.write_bytes(original_data)

            owner_manager = FileManager(root / "owner")
            manifest = owner_manager.add_file(source_file)

            file_id = manifest["file_id"]
            chunk_count = manifest["chunk_count"]

            self.assertEqual(chunk_count, 3)

            # 2. Create storage managers.
            managers = {
                name: FileManager(root / f"peer_{name.lower()}")
                for name in ["A", "B", "C", "D", "E"]
            }

            peer_ids = {
                name: name.encode("ascii") * 16
                for name in ["O", "A", "B", "C", "D", "E"]
            }

            names = ["O", "A", "B", "C", "D", "E"]
            base_port = 6200

            addresses = {
                name: (LOCALHOST, base_port + index)
                for index, name in enumerate(names)
            }

            transports = {}
            owner_membership = None
            joining_membership = None

            try:

                # 3. Start six UDP transports.
                for name in names:
                    transports[name] = UDPTransport(
                        peer_id=peer_ids[name],
                        port=addresses[name][1]
                    )

                # 4. Register file handlers on A, B and C.
                for name in ["A", "B", "C"]:

                    manager = managers[name]
                    transport = transports[name]

                    transport.register_handler(
                        MessageType.FILE_ADVERTISE,
                        ManifestReceiver(manager).handle_packet
                    )

                    transport.register_handler(
                        MessageType.CHUNK_DATA,
                        ChunkReceiver(manager).handle_packet
                    )

                    ChunkRequestService(
                        transport,
                        manager
                    ).register()

                # 5. Prepare D to receive and serve chunks.
                manager_d = managers["D"]
                transport_d = transports["D"]

                transport_d.register_handler(
                    MessageType.FILE_ADVERTISE,
                    ManifestReceiver(manager_d).handle_packet
                )

                transport_d.register_handler(
                    MessageType.CHUNK_DATA,
                    ChunkReceiver(manager_d).handle_packet
                )

                ChunkRequestService(
                    transport_d,
                    manager_d
                ).register()

                # 6. Perform initial distribution across A, B and C.
                registry = ChunkLocationRegistry()

                distributor = DistributionService(
                    transports["O"],
                    owner_manager,
                    registry=registry
                )

                print("\n========== INITIAL DISTRIBUTION ==========")

                distributor.distribute(
                    file_id=file_id,
                    peer_addresses={
                        "A": addresses["A"],
                        "B": addresses["B"],
                        "C": addresses["C"],
                        "O": addresses["O"],
                    },
                    owner_peer_id="O",
                    replication_factor=2
                )

                original_locations = {}

                for index in range(chunk_count):

                    locations = registry.get_locations(
                        file_id,
                        index
                    )

                    self.assertEqual(len(locations), 2)

                    original_locations[index] = {
                        item["address"]
                        for item in locations
                    }

                print("[SUCCESS] Initial replicas verified.")

                # 7. Start the owner's membership manager.
                owner_membership = MembershipManager(
                    peer_id=peer_ids["O"],
                    peer_name="Owner",
                    peer_port=addresses["O"][1]
                )

                # Connect automatic distribution to membership.
                distributor.register_membership_handler(
                    owner_membership,
                    file_id
                )

                # 8. Start D's membership manager.
                joining_membership = MembershipManager(
                    peer_id=peer_ids["D"],
                    peer_name="Peer-D",
                    peer_port=addresses["D"][1]
                )

                # 9. D joins through the real membership system.
                print("\n========== D JOINS AUTOMATICALLY ==========")

                joining_membership.join_network(
                    (
                        LOCALHOST,
                        addresses["O"][1] + DISCOVERY_PORT_OFFSET
                    )
                )

                # 10. Wait for automatic distribution to finish.
                deadline = time.monotonic() + 30.0
                added_chunks = []

                while time.monotonic() < deadline:

                    added_chunks = [
                        index
                        for index in range(chunk_count)
                        if any(
                            item["peer_id"] == peer_ids["D"]
                            for item in registry.get_locations(
                                file_id,
                                index
                            )
                        )
                    ]

                    if added_chunks:
                        try:
                            manager_d.get_manifest(file_id)

                            # Ensure all assigned chunks are available.
                            all_present = all(
                                hashlib.sha256(
                                    manager_d.get_chunk(file_id, index)
                                ).hexdigest()
                                == manifest["chunk_hashes"][index]
                                for index in added_chunks
                            )

                            if all_present:
                                break

                        except Exception:
                            pass

                    time.sleep(0.1)

                self.assertGreater(
                    len(added_chunks),
                    0,
                    "Automatic distribution did not assign any chunks to D."
                )

                self.assertLess(
                    len(added_chunks),
                    chunk_count,
                    "D received the entire file instead of a portion."
                )

                print(f"[SUCCESS] D automatically received chunks: {added_chunks}")

                # 11. Verify D received the correct manifest.
                received_manifest = manager_d.get_manifest(file_id)

                self.assertEqual(
                    received_manifest["file_hash"],
                    manifest["file_hash"]
                )

                # 12. Verify D stores only its assigned chunks.
                for index in range(chunk_count):

                    if index in added_chunks:

                        received = manager_d.get_chunk(
                            file_id,
                            index
                        )

                        self.assertEqual(
                            hashlib.sha256(received).hexdigest(),
                            manifest["chunk_hashes"][index]
                        )

                    else:

                        with self.assertRaises(Exception):
                            manager_d.get_chunk(file_id, index)

                print("[SUCCESS] D stores only its assigned chunks.")

                # 13. Verify original replicas were preserved.
                for index in range(chunk_count):

                    locations = registry.get_locations(
                        file_id,
                        index
                    )

                    current_addresses = {
                        item["address"]
                        for item in locations
                    }

                    self.assertTrue(
                        original_locations[index].issubset(
                            current_addresses
                        )
                    )

                    if index in added_chunks:
                        self.assertIn(
                            addresses["D"],
                            current_addresses
                        )

                print("[SUCCESS] Original replicas were preserved.")

                # 14. Verify E can request a chunk from D.
                print("\n========== PEER E REQUESTS FROM D ==========")

                manager_e = managers["E"]
                manager_e.import_manifest(manifest)

                receiver_e = ChunkReceiver(manager_e)

                transports["E"].register_handler(
                    MessageType.CHUNK_DATA,
                    receiver_e.handle_packet
                )

                requested_index = added_chunks[0]

                acknowledged = transports["E"].send_reliable(
                    MessageType.CHUNK_REQUEST,
                    encode_chunk_request(file_id, requested_index),
                    addresses["D"],
                    timeout=1.0,
                    max_retries=3
                )

                self.assertTrue(
                    acknowledged,
                    "D did not acknowledge E's chunk request."
                )

                deadline = time.monotonic() + 15.0
                received_chunk = None

                while time.monotonic() < deadline:

                    try:
                        received_chunk = manager_e.get_chunk(
                            file_id,
                            requested_index
                        )
                        break

                    except Exception:
                        time.sleep(0.05)

                self.assertIsNotNone(
                    received_chunk,
                    "E did not receive the chunk from D."
                )

                self.assertEqual(
                    hashlib.sha256(received_chunk).hexdigest(),
                    manifest["chunk_hashes"][requested_index]
                )

                print("[SUCCESS] D served a chunk to E.")

                print("\n============================================")
                print("[SUCCESS] AUTOMATIC PEER JOIN VERIFIED!")
                print("============================================")
                print(f"File chunks: {chunk_count}")
                print(f"Chunks assigned to D: {added_chunks}")
                print("Automatic membership callback: WORKING")
                print("Automatic manifest transfer: WORKING")
                print("Automatic chunk distribution: WORKING")
                print("Existing replicas: PRESERVED")
                print("Peer D serving chunks: VERIFIED")

            finally:

                if joining_membership is not None:
                    joining_membership.close()

                if owner_membership is not None:
                    owner_membership.close()

                for transport in transports.values():
                    transport.close()


if __name__ == "__main__":
    unittest.main()
