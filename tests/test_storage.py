
import hashlib
import tempfile
import unittest

from pathlib import Path

from storage.file_manager import FileManager, StorageError


class TestFileStorage(unittest.TestCase):

    def setUp(self):
        self.temp_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_directory.name)

        self.manager = FileManager(
            root_directory=self.root / "peer_data",
            chunk_size=64 * 1024
        )

        self.source = self.root / "original.bin"

        # 150 KB: this should produce three chunks.
        self.original_data = bytes(
            (index % 256 for index in range(150 * 1024))
        )

        self.source.write_bytes(self.original_data)

    def tearDown(self):
        self.temp_directory.cleanup()

    def test_file_is_split_into_correct_number_of_chunks(self):
        manifest = self.manager.add_file(self.source)

        self.assertEqual(manifest["chunk_count"], 3)
        self.assertEqual(manifest["file_size"], 150 * 1024)

    def test_file_hash_is_correct(self):
        manifest = self.manager.add_file(self.source)

        expected_hash = hashlib.sha256(
            self.original_data
        ).hexdigest()

        self.assertEqual(manifest["file_hash"], expected_hash)
        self.assertEqual(manifest["file_id"], expected_hash)

    def test_file_reconstruction_matches_original(self):
        manifest = self.manager.add_file(self.source)

        reconstructed = self.root / "reconstructed.bin"

        self.manager.reconstruct_file(
            manifest["file_id"],
            reconstructed
        )

        self.assertTrue(reconstructed.is_file())
        self.assertEqual(
            reconstructed.read_bytes(),
            self.original_data
        )

    def test_invalid_chunk_index_is_rejected(self):
        manifest = self.manager.add_file(self.source)

        with self.assertRaises(StorageError):
            self.manager.get_chunk(manifest["file_id"], 100)

    def test_corrupted_chunk_is_detected(self):
        manifest = self.manager.add_file(self.source)

        chunk_hash = manifest["chunk_hashes"][0]
        chunk_path = self.manager.chunk_store.path_for_hash(chunk_hash)

        chunk_path.write_bytes(b"corrupted data")

        with self.assertRaises(StorageError):
            self.manager.get_chunk(manifest["file_id"], 0)

    def test_empty_file_is_supported(self):
        empty_file = self.root / "empty.txt"
        empty_file.write_bytes(b"")

        manifest = self.manager.add_file(empty_file)

        self.assertEqual(manifest["file_size"], 0)
        self.assertEqual(manifest["chunk_count"], 0)

        reconstructed = self.root / "empty_reconstructed.txt"

        self.manager.reconstruct_file(
            manifest["file_id"],
            reconstructed
        )

        self.assertEqual(reconstructed.read_bytes(), b"")


if __name__ == "__main__":
    unittest.main()
