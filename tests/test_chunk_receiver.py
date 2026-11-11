
import hashlib
import tempfile
import unittest

from pathlib import Path

from protocol.chunk_receiver import ChunkReceiver
from protocol.chunk_transfer import split_chunk
from protocol.messages import MessageType, Packet
from storage.file_manager import FileManager


class TestChunkReceiver(unittest.TestCase):

    def setUp(self):

        self.temp_dir = tempfile.TemporaryDirectory()

        self.root = Path(self.temp_dir.name)

        self.file_manager = FileManager(
            root_directory=self.root / "peer_data"
        )

        self.receiver = ChunkReceiver(
            self.file_manager
        )

        self.sender_id = b"A" * 16

        self.file_id = hashlib.sha256(
            b"test file"
        ).hexdigest()

        self.chunk_data = b"PeerLink test data " * 3000

        self.segments = split_chunk(
            self.file_id,
            0,
            self.chunk_data
        )

        self.address = ("127.0.0.1", 5001)

    def tearDown(self):

        self.temp_dir.cleanup()

    def make_packet(self, payload, sequence):

        return Packet(
            message_type=MessageType.CHUNK_DATA,
            sender_id=self.sender_id,
            sequence_number=sequence,
            payload=payload
        )

    def test_receiver_stores_complete_chunk(self):

        for index, payload in enumerate(self.segments):

            packet = self.make_packet(
                payload,
                index + 1
            )

            result = self.receiver.handle_packet(
                packet,
                self.address
            )

            self.assertTrue(result)

        stored_hash = hashlib.sha256(
            self.chunk_data
        ).hexdigest()

        stored_data = (
            self.file_manager.chunk_store.read_chunk(
                stored_hash
            )
        )

        self.assertEqual(
            stored_data,
            self.chunk_data
        )

    def test_receiver_handles_out_of_order_segments(self):

        for index, payload in enumerate(reversed(self.segments)):

            packet = self.make_packet(
                payload,
                index + 1
            )

            self.assertTrue(
                self.receiver.handle_packet(
                    packet,
                    self.address
                )
            )

        stored_hash = hashlib.sha256(
            self.chunk_data
        ).hexdigest()

        self.assertEqual(
            self.file_manager.chunk_store.read_chunk(
                stored_hash
            ),
            self.chunk_data
        )

    def test_receiver_rejects_invalid_segment(self):

        packet = self.make_packet(
            b"invalid segment",
            1
        )

        self.assertFalse(
            self.receiver.handle_packet(
                packet,
                self.address
            )
        )


if __name__ == "__main__":
    unittest.main()
