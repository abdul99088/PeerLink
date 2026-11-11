
import hashlib
import unittest

from protocol.chunk_transfer import (
    split_chunk,
    decode_segment,
    reassemble_segments,
    MAX_SEGMENT_DATA
)


class TestChunkTransfer(unittest.TestCase):

    def setUp(self):
        self.chunk_data = bytes(
            i % 256 for i in range(64 * 1024)
        )

        self.file_id = hashlib.sha256(
            b"test-file"
        ).hexdigest()

    def test_chunk_is_split_into_segments(self):
        segments = split_chunk(
            self.file_id, 0, self.chunk_data
        )

        self.assertEqual(len(segments), 61)

    def test_payload_never_exceeds_udp_limit(self):
        segments = split_chunk(
            self.file_id, 0, self.chunk_data
        )

        for segment in segments:
            self.assertLessEqual(len(segment), 1172)

    def test_segment_metadata_is_correct(self):
        segments = split_chunk(
            self.file_id, 5, self.chunk_data
        )

        decoded = decode_segment(segments[0])

        self.assertEqual(decoded.file_id.hex(), self.file_id)
        self.assertEqual(decoded.chunk_index, 5)
        self.assertEqual(decoded.segment_index, 0)
        self.assertEqual(decoded.segment_count, 61)
        self.assertEqual(decoded.total_size, 65536)

        self.assertEqual(
            decoded.chunk_hash,
            hashlib.sha256(self.chunk_data).digest()
        )

    def test_reassembly_matches_original_chunk(self):
        segments = split_chunk(
            self.file_id, 0, self.chunk_data
        )

        # Simulate out-of-order network delivery.
        segments.reverse()

        reconstructed = reassemble_segments(segments)

        self.assertEqual(reconstructed, self.chunk_data)

    def test_invalid_payload_is_rejected(self):
        with self.assertRaises(ValueError):
            decode_segment(b"invalid")

    def test_invalid_chunk_index_is_rejected(self):
        with self.assertRaises(ValueError):
            split_chunk(
                self.file_id, -1, self.chunk_data
            )

    def test_invalid_file_id_is_rejected(self):
        with self.assertRaises(ValueError):
            split_chunk(
                "invalid", 0, self.chunk_data
            )

    def test_missing_segment_is_rejected(self):
        segments = split_chunk(
            self.file_id, 0, self.chunk_data
        )

        segments.pop()

        with self.assertRaises(ValueError):
            reassemble_segments(segments)

    def test_duplicate_segment_is_rejected(self):
        segments = split_chunk(
            self.file_id, 0, self.chunk_data
        )

        segments.append(segments[0])

        with self.assertRaises(ValueError):
            reassemble_segments(segments)


if __name__ == "__main__":
    unittest.main()
