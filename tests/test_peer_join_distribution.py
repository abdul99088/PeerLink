
import hashlib
import tempfile
import time
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry

from protocol.messages import MessageType
from protocol.manifest_transfer import ManifestReceiver
from protocol.chunk_receiver import ChunkReceiver
from protocol.chunk_request import encode_chunk_request
from protocol.chunk_request_service import ChunkRequestService
from protocol.distribution_service import DistributionService


class TestPeerJoinDistribution(unittest.TestCase):

    def test_new_peer_joins_and_receives_chunk_replicas(self):

        with tempfile.TemporaryDirectory() as temp:

            root = Path(temp)

            # --------------------------------------------------
            # 1. CREATE A THREE-CHUNK FILE
            # --------------------------------------------------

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

            # --------------------------------------------------
            # 2. CREATE PEER STORAGE
            # --------------------------------------------------

            managers = {
                "A": FileManager(root / "peer_a"),
                "B": FileManager(root / "peer_b"),
                "C": FileManager(root / "peer_c"),
                "D": FileManager(root / "peer_d"),
                "E": FileManager(root / "peer_e"),
            }

            # Actual 16-byte network peer IDs.
            peer_ids = {
                name: name.encode("ascii") * 16
                for name in ["O", "A", "B", "C", "D", "E"]
            }

            # --------------------------------------------------
            # 3. START SIX UDP PEERS
            # --------------------------------------------------

            names = ["O", "A", "B", "C", "D", "E"]

            transports = {
                name: UDPTransport(
                    peer_id=peer_ids[name],
                    port=5900 + index
                )
                for index, name in enumerate(names)
            }

            try:

                addresses = {
                    name: ("127.0.0.1", 5900 + index)
                    for index, name in enumerate(names)
                }

                # --------------------------------------------------
                # 4. REGISTER INITIAL STORAGE PEERS
                # --------------------------------------------------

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

                # --------------------------------------------------
                # 5. REGISTER THE JOINING PEER D
                # --------------------------------------------------

                transport_d = transports["D"]
                manager_d = managers["D"]

                transport_d.register_handler(
                    MessageType.FILE_ADVERTISE,
                    ManifestReceiver(manager_d).handle_packet
                )

                transport_d.register_handler(
                    MessageType.CHUNK_DATA,
                    ChunkReceiver(manager_d).handle_packet
                )

                # D must be able to serve chunks after receiving them.
                ChunkRequestService(
                    transport_d,
                    manager_d
                ).register()

                # --------------------------------------------------
                # 6. INITIAL DISTRIBUTION ACROSS A, B, C
                # --------------------------------------------------

                registry = ChunkLocationRegistry()

                distributor = DistributionService(
                    transports["O"],
                    owner_manager,
                    registry=registry
                )

                print("\n========== INITIAL DISTRIBUTION ==========")

                initial_plan = distributor.distribute(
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

                # Save original locations before D joins.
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

                # --------------------------------------------------
                # 7. PEER D JOINS AFTER INITIAL DISTRIBUTION
                # --------------------------------------------------

                print("\n========== PEER D JOINS ==========")

                added_chunks = distributor.add_peer(
                    file_id=file_id,
                    joining_peer_id=peer_ids["D"],
                    joining_peer_address=addresses["D"]
                )

                print(f"Chunks assigned to D: {added_chunks}")

                # D must have received its manifest.
                received_manifest = manager_d.get_manifest(file_id)

                self.assertEqual(
                    received_manifest["file_hash"],
                    manifest["file_hash"]
                )

                # D should receive only a portion of the file.
                self.assertGreater(len(added_chunks), 0)
                self.assertLess(len(added_chunks), chunk_count)

                # --------------------------------------------------
                # 8. VERIFY D STORES ONLY ASSIGNED CHUNKS
                # --------------------------------------------------

                for index in range(chunk_count):

                    chunk_hash = manifest["chunk_hashes"][index]

                    if index in added_chunks:

                        received_chunk = manager_d.get_chunk(
                            file_id,
                            index
                        )

                        self.assertEqual(
                            hashlib.sha256(received_chunk).hexdigest(),
                            chunk_hash
                        )

                    else:

                        with self.assertRaises(Exception):
                            manager_d.get_chunk(file_id, index)

                print("[SUCCESS] D stores only its assigned chunks.")

                # --------------------------------------------------
                # 9. VERIFY OLD REPLICAS WERE NOT REMOVED
                # --------------------------------------------------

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

                    else:

                        self.assertNotIn(
                            addresses["D"],
                            current_addresses
                        )

                print("[SUCCESS] Existing replicas preserved.")

                # --------------------------------------------------
                # 10. PEER E REQUESTS A CHUNK FROM D
                # --------------------------------------------------

                print("\n========== TESTING D AS A CHUNK SOURCE ==========")

                manager_e = managers["E"]

                # E already knows the file metadata.
                manager_e.import_manifest(manifest)

                # E receives chunk data from D.
                chunk_receiver_e = ChunkReceiver(manager_e)

                transports["E"].register_handler(
                    MessageType.CHUNK_DATA,
                    chunk_receiver_e.handle_packet
                )

                # Ask D for one chunk that D received.
                requested_index = added_chunks[0]

                request_payload = encode_chunk_request(
                    file_id,
                    requested_index
                )

                acknowledged = transports["E"].send_reliable(
                    MessageType.CHUNK_REQUEST,
                    request_payload,
                    addresses["D"],
                    timeout=1.0,
                    max_retries=3
                )

                self.assertTrue(
                    acknowledged,
                    "Peer D did not acknowledge E's chunk request"
                )

                expected_hash = manifest["chunk_hashes"][requested_index]

                # Wait for D to send and E to reconstruct the chunk.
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
                    "Peer E did not receive the requested chunk"
                )

                self.assertEqual(
                    hashlib.sha256(received_chunk).hexdigest(),
                    expected_hash
                )

                print("[SUCCESS] Peer D served a chunk to Peer E.")

                # --------------------------------------------------
                # 11. FINAL RESULTS
                # --------------------------------------------------

                print("\n========================================")
                print("[SUCCESS] DYNAMIC PEER JOIN VERIFIED!")
                print("========================================")

                print("Original storage peers: A, B, C")
                print("Joining storage peer: D")
                print("Chunk requester: E")
                print(f"Total file chunks: {chunk_count}")
                print(f"Chunks assigned to D: {added_chunks}")
                print("Existing replicas: Preserved")
                print("New chunk serving: Verified")
                print(f"File SHA-256: {manifest['file_hash']}")

            finally:

                for transport in transports.values():
                    transport.close()


if __name__ == "__main__":
    unittest.main()
