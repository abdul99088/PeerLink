
import hashlib
import tempfile
import unittest
from pathlib import Path

from networking.transport import UDPTransport
from storage.file_manager import FileManager
from storage.chunk_registry import ChunkLocationRegistry

from protocol.messages import MessageType
from protocol.manifest_transfer import ManifestReceiver
from protocol.chunk_receiver import ChunkReceiver
from protocol.chunk_request_service import ChunkRequestService
from protocol.distribution_service import DistributionService
from protocol.chunk_location_service import ChunkLocationService
from protocol.multi_source_downloader import MultiSourceDownloader


class TestDistributedFileWorkflow(unittest.TestCase):

    def test_distribute_discover_and_download_complete_file(self):

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)

            # Create three different 64 KB chunks.
            original_data = b"".join(
                bytes((j + i) % 256 for j in range(65536))
                for i in range(3)
            )

            source_file = root / "original.bin"
            source_file.write_bytes(original_data)

            # Create file managers.
            owner_manager = FileManager(root / "owner")

            manifest = owner_manager.add_file(source_file)
            file_id = manifest["file_id"]

            manager_a = FileManager(root / "peer_a")
            manager_b = FileManager(root / "peer_b")
            manager_c = FileManager(root / "peer_c")
            manager_d = FileManager(root / "peer_d")

            # Peer D receives the file manifest.
            manager_d.import_manifest(manifest)

            # String IDs for placement.
            peer_ids = {
                name: name
                for name in ["O", "A", "B", "C", "D"]
            }

            # Fixed 16-byte IDs for UDP transports.
            network_peer_ids = {
                name: name.encode("ascii") * 16
                for name in ["O", "A", "B", "C", "D"]
            }

            # Start five UDP peers.
            transports = {
                name: UDPTransport(
                    peer_id=network_peer_ids[name],
                    port=5700 + index
                )
                for index, name in enumerate(
                    ["O", "A", "B", "C", "D"]
                )
            }

            try:
                # Storage peer file managers.
                managers = {
                    "A": manager_a,
                    "B": manager_b,
                    "C": manager_c
                }

                # Storage peer addresses.
                addresses = {
                    name: (
                        "127.0.0.1",
                        5700 + index
                    )
                    for index, name in enumerate(
                        ["O", "A", "B", "C", "D"]
                    )
                    if name in ["A", "B", "C"]
                }

                # Register manifest and chunk receivers.
                for name, manager in managers.items():

                    transport = transports[name]

                    manifest_receiver = ManifestReceiver(manager)
                    chunk_receiver = ChunkReceiver(manager)

                    transport.register_handler(
                        MessageType.FILE_ADVERTISE,
                        manifest_receiver.handle_packet
                    )

                    transport.register_handler(
                        MessageType.CHUNK_DATA,
                        chunk_receiver.handle_packet
                    )

                # Register chunk-serving services.
                for name, manager in managers.items():

                    ChunkRequestService(
                        transports[name],
                        manager
                    ).register()

                # Step 1: Create owner's location registry.
                owner_registry = ChunkLocationRegistry()

                # Step 2: Start location services.
                owner_location_service = ChunkLocationService(
                    transports["O"],
                    owner_registry
                )

                downloader_location_service = ChunkLocationService(
                    transports["D"],
                    ChunkLocationRegistry()
                )

                # Step 3: Distribute the file.
                distributor = DistributionService(
                    transports["O"],
                    owner_manager,
                    registry=owner_registry
                )

                print("\n========== FILE DISTRIBUTION ==========")

                plan = distributor.distribute(
                    file_id=file_id,
                    peer_addresses=addresses | {
                        "O": ("127.0.0.1", 5700)
                    },
                    owner_peer_id=peer_ids["O"],
                    replication_factor=2
                )

                # Step 4: Verify automatic location registration.
                print("\n========== LOCATION REGISTRY ==========")

                for chunk_index in range(manifest["chunk_count"]):

                    locations = owner_registry.get_locations(
                        file_id,
                        chunk_index
                    )

                    self.assertEqual(len(locations), 2)

                    print(
                        f"Chunk {chunk_index}: "
                        f"{[item['address'] for item in locations]}"
                    )

                # Step 5: Peer D discovers locations over UDP.
                downloader = MultiSourceDownloader(
                    transports["D"],
                    manager_d,
                    location_service=downloader_location_service
                )

                output_file = root / "peer_d_downloaded.bin"

                print(
                    "\n========== AUTOMATIC LOCATION DISCOVERY =========="
                )

                result = downloader.download_from_peer(
                    file_id=file_id,
                    metadata_address=("127.0.0.1", 5700),
                    output_path=output_file,
                    timeout=20.0,
                    location_timeout=5.0
                )

                # Step 6: Verify the reconstructed file.
                downloaded_data = result.read_bytes()

                original_hash = hashlib.sha256(
                    original_data
                ).hexdigest()

                downloaded_hash = hashlib.sha256(
                    downloaded_data
                ).hexdigest()

                self.assertEqual(downloaded_data, original_data)
                self.assertEqual(downloaded_hash, original_hash)
                self.assertEqual(
                    downloaded_hash,
                    manifest["file_hash"]
                )

                # Verify registry and placement plan agree.
                for chunk_index, assigned_peers in plan.items():

                    locations = owner_registry.get_locations(
                        file_id,
                        chunk_index
                    )

                    registered_addresses = {
                        item["address"]
                        for item in locations
                    }

                    expected_addresses = {
                        addresses[peer_id]
                        for peer_id in assigned_peers
                    }

                    self.assertEqual(
                        registered_addresses,
                        expected_addresses
                    )

                print(
                    "\n[SUCCESS] AUTOMATIC DISTRIBUTED "
                    "WORKFLOW VERIFIED!"
                )

                print("Owner: Peer O")
                print("Storage peers: A, B, C")
                print("Downloader: Peer D")
                print("Location discovery: Network-based")
                print(f"File size: {len(downloaded_data)} bytes")
                print(f"Chunks: {manifest['chunk_count']}")
                print("Replicas per chunk: 2")
                print(f"SHA-256: {downloaded_hash}")

            finally:
                for transport in transports.values():
                    transport.close()


if __name__ == "__main__":
    unittest.main()
