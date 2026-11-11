
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol.messages import MessageType
from protocol.manifest_transfer import (
    split_manifest,
    ManifestReceiver
)
from storage.file_manager import FileManager


class TestManifestTransfer(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

        self.sender_manager = FileManager(
            root_directory=Path(self.temp_dir.name) / "sender"
        )

        self.receiver_manager = FileManager(
            root_directory=Path(self.temp_dir.name) / "receiver"
        )

        self.receiver = ManifestReceiver(self.receiver_manager)

        # Create a file with multiple chunks.
        self.source_file = Path(self.temp_dir.name) / "sample.bin"
        self.source_file.write_bytes(
            b"PeerLink test data " * 10000
        )

        # Generate the manifest.
        self.manifest = self.sender_manager.add_file(
            self.source_file
        )

        self.sender_id = b"A" * 16
        self.address = ("127.0.0.1", 5101)

    def tearDown(self):
        self.temp_dir.cleanup()

    def make_packet(self, payload):
        return SimpleNamespace(
            message_type=MessageType.FILE_ADVERTISE,
            sender_id=self.sender_id,
            payload=payload
        )

    def test_manifest_is_split_into_valid_udp_payloads(self):
        payloads = split_manifest(self.manifest)

        self.assertGreater(len(payloads), 0)

        for payload in payloads:
            self.assertLessEqual(len(payload), 1172)

    def test_receiver_reassembles_and_imports_manifest(self):
        payloads = split_manifest(self.manifest)

        # Deliver fragments in reverse order.
        for payload in reversed(payloads):
            packet = self.make_packet(payload)

            accepted = self.receiver.handle_packet(
                packet,
                self.address
            )

            self.assertTrue(accepted)

        # Retrieve the imported manifest.
        received_manifest = self.receiver_manager.get_manifest(
            self.manifest["file_id"]
        )

        # Verify the important metadata.
        self.assertEqual(
            received_manifest["filename"],
            self.manifest["filename"]
        )

        self.assertEqual(
            received_manifest["chunk_hashes"],
            self.manifest["chunk_hashes"]
        )

        self.assertEqual(
            received_manifest["file_hash"],
            self.manifest["file_hash"]
        )

        self.assertEqual(
            received_manifest["file_size"],
            self.manifest["file_size"]
        )

    def test_receiver_rejects_wrong_message_type(self):
        payloads = split_manifest(self.manifest)

        packet = self.make_packet(payloads[0])

        # Change the message type to an invalid type.
        packet.message_type = MessageType.CHUNK_DATA

        accepted = self.receiver.handle_packet(
            packet,
            self.address
        )

        self.assertFalse(accepted)


if __name__ == "__main__":
    unittest.main()
