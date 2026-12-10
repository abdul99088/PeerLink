import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from protocol.messages import MessageType
from protocol.manifest_transfer import ManifestReceiver
from protocol.chunk_receiver import ChunkReceiver
from protocol.distribution_service import DistributionService


class TestActualChunkDistribution(unittest.TestCase):

    def test_three_chunks_are_replicated_across_three_peers(self):

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)

            # Create a file containing exactly three 64 KB chunks.
            original_data = b"".join(bytes((j + i) % 256 for j in range(65536)) for i in range(3))
            source_file = root / "distribution_test.bin"
            source_file.write_bytes(original_data)

            owner_manager = FileManager(root / "owner")
            manifest = owner_manager.add_file(source_file)
            file_id = manifest["file_id"]

            self.assertEqual(manifest["chunk_count"], 3)

            # Create independent storage managers.
            manager_a = FileManager(root / "peer_a")
            manager_b = FileManager(root / "peer_b")
            manager_c = FileManager(root / "peer_c")

            # Start four UDP peers.
            owner_transport = UDPTransport(
                peer_id=b"O" * 16, port=5600
            )
            transport_a = UDPTransport(
                peer_id=b"A" * 16, port=5601
            )
            transport_b = UDPTransport(
                peer_id=b"B" * 16, port=5602
            )
            transport_c = UDPTransport(
                peer_id=b"C" * 16, port=5603
            )

            try:
                # Register manifest and chunk receivers.
                receivers = [
                    (transport_a, manager_a),
                    (transport_b, manager_b),
                    (transport_c, manager_c),
                ]

                for transport, manager in receivers:
                    transport.register_handler(
                        MessageType.FILE_ADVERTISE,
                        ManifestReceiver(manager).handle_packet
                    )

                    transport.register_handler(
                        MessageType.CHUNK_DATA,
                        ChunkReceiver(manager).handle_packet
                    )

                # Map peer IDs to their UDP addresses.
                peer_addresses = {
                    "A": ("127.0.0.1", 5601),
                    "B": ("127.0.0.1", 5602),
                    "C": ("127.0.0.1", 5603),
                }

                distributor = DistributionService(
                    owner_transport,
                    owner_manager
                )

                # Distribute every chunk with two replicas.
                plan = distributor.distribute(
                    file_id=file_id,
                    peer_addresses=peer_addresses,
                    owner_peer_id="O",
                    replication_factor=2
                )

                managers = {
                    "A": manager_a,
                    "B": manager_b,
                    "C": manager_c,
                }

                # Verify actual storage, not just the placement plan.
                for chunk_index, assigned_peers in plan.items():

                    expected_hash = manifest["chunk_hashes"][
                        chunk_index
                    ]

                    for peer_id, manager in managers.items():

                        if peer_id in assigned_peers:
                            stored_data = (
                                manager.chunk_store.read_chunk(
                                    expected_hash
                                )
                            )

                            expected_data = owner_manager.get_chunk(
                                file_id,
                                chunk_index
                            )

                            self.assertEqual(
                                stored_data,
                                expected_data
                            )

                        else:
                            with self.assertRaises(Exception):
                                manager.chunk_store.read_chunk(
                                    expected_hash
                                )

                    self.assertEqual(len(assigned_peers), 2)
                    self.assertEqual(
                        len(set(assigned_peers)), 2
                    )

                # Verify that no storage peer holds all chunks.
                for peer_id, manager in managers.items():

                    stored_count = 0

                    for chunk_hash in manifest["chunk_hashes"]:
                        try:
                            manager.chunk_store.read_chunk(chunk_hash)
                            stored_count += 1
                        except Exception:
                            pass

                    self.assertLess(stored_count, 3)
                    self.assertEqual(stored_count, 2)

                    print(
                        f"[VERIFIED] Peer {peer_id}: "
                        f"{stored_count}/3 chunks stored"
                    )

                print("\n[SUCCESS] Actual replication verified!")
                print(f"File size: {len(original_data)} bytes")
                print(f"Total chunks: {manifest['chunk_count']}")
                print("Replicas per chunk: 2")
                print("Storage peers: 3")
                print("No peer stores the complete file.")

            finally:
                owner_transport.close()
                transport_a.close()
                transport_b.close()
                transport_c.close()


if __name__ == "__main__":
    unittest.main()
