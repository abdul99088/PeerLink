
import hashlib
import json
import uuid

from pathlib import Path


DEFAULT_CHUNK_SIZE = 64 * 1024


class StorageError(Exception):
    """Raised when a file or chunk cannot be stored or verified."""
    pass


class ChunkStore:
    """
    Stores individual chunks using their SHA-256 hashes.

    A chunk's hash is also its storage identity. This means identical
    chunks can share the same stored copy.
    """

    def __init__(self, root_directory):
        self.root_directory = Path(root_directory)
        self.root_directory.mkdir(parents=True, exist_ok=True)

    def path_for_hash(self, chunk_hash):
        if len(chunk_hash) != 64:
            raise StorageError("Invalid SHA-256 chunk hash")

        return self.root_directory / chunk_hash[:2] / chunk_hash

    def store_chunk(self, data):
        if not isinstance(data, bytes):
            raise StorageError("Chunk data must be bytes")

        chunk_hash = hashlib.sha256(data).hexdigest()
        chunk_path = self.path_for_hash(chunk_hash)

        chunk_path.parent.mkdir(parents=True, exist_ok=True)

        # Reuse an existing valid chunk.
        if chunk_path.exists():
            existing_data = chunk_path.read_bytes()

            if hashlib.sha256(existing_data).hexdigest() == chunk_hash:
                return chunk_hash

        # Write to a temporary file before replacing the destination.
        temporary_path = chunk_path.with_name(
            chunk_path.name + "." + uuid.uuid4().hex + ".tmp"
        )

        try:
            temporary_path.write_bytes(data)
            temporary_path.replace(chunk_path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

        return chunk_hash

    def read_chunk(self, chunk_hash):
        chunk_path = self.path_for_hash(chunk_hash)

        if not chunk_path.is_file():
            raise StorageError(f"Chunk not found: {chunk_hash}")

        data = chunk_path.read_bytes()
        actual_hash = hashlib.sha256(data).hexdigest()

        if actual_hash != chunk_hash:
            raise StorageError(
                f"Chunk integrity check failed: {chunk_hash}"
            )

        return data


class FileManager:
    """
    Splits files into chunks, stores them, maintains JSON manifests,
    and reconstructs the original files.
    """

    def __init__(self, root_directory="peer_data",
                 chunk_size=DEFAULT_CHUNK_SIZE):

        if not isinstance(chunk_size, int) or chunk_size <= 0:
            raise ValueError("Chunk size must be a positive integer")

        self.root_directory = Path(root_directory)
        self.chunk_size = chunk_size

        self.chunks_directory = self.root_directory / "chunks"
        self.manifests_directory = self.root_directory / "manifests"

        self.chunks_directory.mkdir(parents=True, exist_ok=True)
        self.manifests_directory.mkdir(parents=True, exist_ok=True)

        self.chunk_store = ChunkStore(self.chunks_directory)

    def _manifest_path(self, file_id):
        if len(file_id) != 64:
            raise StorageError("Invalid file ID")

        return self.manifests_directory / f"{file_id}.json"

    def _save_manifest(self, manifest):
        destination = self._manifest_path(manifest["file_id"])

        temporary_path = destination.with_name(
            destination.name + "." + uuid.uuid4().hex + ".tmp"
        )

        try:
            temporary_path.write_text(
                json.dumps(manifest, indent=4),
                encoding="utf-8"
            )
            temporary_path.replace(destination)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def _load_manifest(self, file_id):
        path = self._manifest_path(file_id)

        if not path.is_file():
            raise StorageError(f"Manifest not found: {file_id}")

        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise StorageError("Could not read file manifest") from error

        required_fields = {
            "version",
            "file_id",
            "filename",
            "file_size",
            "chunk_size",
            "chunk_count",
            "file_hash",
            "chunk_hashes",
        }

        if not isinstance(manifest, dict):
            raise StorageError("Invalid manifest format")

        if not required_fields.issubset(manifest):
            raise StorageError("Manifest is missing required fields")

        if manifest["file_id"] != file_id:
            raise StorageError("Manifest file ID mismatch")

        if manifest["file_hash"] != file_id:
            raise StorageError("Manifest file hash mismatch")

        if not isinstance(manifest["chunk_hashes"], list):
            raise StorageError("Invalid chunk hash list")

        if manifest["chunk_count"] != len(manifest["chunk_hashes"]):
            raise StorageError("Manifest chunk count mismatch")

        if manifest["chunk_size"] <= 0 or manifest["file_size"] < 0:
            raise StorageError("Invalid file or chunk size")

        expected_count = (
            (manifest["file_size"] + manifest["chunk_size"] - 1)
            // manifest["chunk_size"]
        )

        if expected_count != manifest["chunk_count"]:
            raise StorageError("Manifest contains an incorrect chunk count")

        for chunk_hash in manifest["chunk_hashes"]:
            if (
                not isinstance(chunk_hash, str)
                or len(chunk_hash) != 64
            ):
                raise StorageError("Invalid chunk hash in manifest")

        return manifest

    def add_file(self, source_path):
        source_path = Path(source_path)

        if not source_path.is_file():
            raise StorageError(f"Source file not found: {source_path}")

        file_hasher = hashlib.sha256()
        chunk_hashes = []
        file_size = 0

        with source_path.open("rb") as source:
            while True:
                chunk = source.read(self.chunk_size)

                if not chunk:
                    break

                file_hasher.update(chunk)
                file_size += len(chunk)

                chunk_hash = self.chunk_store.store_chunk(chunk)
                chunk_hashes.append(chunk_hash)

        file_hash = file_hasher.hexdigest()

        manifest = {
            "version": 1,
            "file_id": file_hash,
            "filename": source_path.name,
            "file_size": file_size,
            "chunk_size": self.chunk_size,
            "chunk_count": len(chunk_hashes),
            "file_hash": file_hash,
            "chunk_hashes": chunk_hashes,
        }

        self._save_manifest(manifest)

        return manifest

    

    def import_manifest(self, manifest):
        """Validate and save a manifest received from another peer."""

        if not isinstance(manifest, dict):
            raise StorageError("Manifest must be a dictionary")

        required_fields = {
            "version",
            "file_id",
            "filename",
            "file_size",
            "chunk_size",
            "chunk_count",
            "file_hash",
            "chunk_hashes",
        }

        if not required_fields.issubset(manifest):
            raise StorageError("Manifest is missing required fields")

        file_id = manifest["file_id"]

        if not isinstance(file_id, str) or len(file_id) != 64:
            raise StorageError("Invalid file ID")

        try:
            bytes.fromhex(file_id)
        except ValueError as error:
            raise StorageError("Invalid file ID") from error

        if manifest["file_hash"] != file_id:
            raise StorageError("File hash does not match file ID")

        if manifest["version"] != 1:
            raise StorageError("Unsupported manifest version")

        filename = manifest["filename"]

        if (
            not isinstance(filename, str)
            or not filename
            or Path(filename).name != filename
            or filename in {".", ".."}
        ):
            raise StorageError("Invalid filename")

        file_size = manifest["file_size"]
        chunk_size = manifest["chunk_size"]
        chunk_count = manifest["chunk_count"]
        chunk_hashes = manifest["chunk_hashes"]

        if (
            type(file_size) is not int
            or file_size < 0
            or type(chunk_size) is not int
            or chunk_size <= 0
            or type(chunk_count) is not int
            or chunk_count < 0
        ):
            raise StorageError("Invalid file or chunk metadata")

        if not isinstance(chunk_hashes, list):
            raise StorageError("Invalid chunk hash list")

        if chunk_count != len(chunk_hashes):
            raise StorageError("Chunk count mismatch")

        expected_count = (
            (file_size + chunk_size - 1) // chunk_size
        )

        if expected_count != chunk_count:
            raise StorageError("Incorrect chunk count")

        for chunk_hash in chunk_hashes:
            if not isinstance(chunk_hash, str) or len(chunk_hash) != 64:
                raise StorageError("Invalid chunk hash")

            try:
                bytes.fromhex(chunk_hash)
            except ValueError as error:
                raise StorageError("Invalid chunk hash") from error

        # Save only after validation.
        self._save_manifest(manifest)

        return self._load_manifest(file_id)


    def get_manifest(self, file_id):
        return self._load_manifest(file_id)

    def list_files(self):
        manifests = []

        for path in sorted(self.manifests_directory.glob("*.json")):
            file_id = path.stem

            try:
                manifests.append(self._load_manifest(file_id))
            except StorageError:
                # Ignore invalid manifests rather than returning bad metadata.
                continue

        return manifests

    def get_chunk(self, file_id, chunk_index):
        manifest = self._load_manifest(file_id)

        if not isinstance(chunk_index, int):
            raise StorageError("Chunk index must be an integer")

        if not 0 <= chunk_index < manifest["chunk_count"]:
            raise StorageError("Chunk index is out of range")

        chunk_hash = manifest["chunk_hashes"][chunk_index]
        return self.chunk_store.read_chunk(chunk_hash)

    def reconstruct_file(self, file_id, output_path):
        manifest = self._load_manifest(file_id)

        output_path = Path(output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)

        temporary_path = output_path.with_name(
            output_path.name + "." + uuid.uuid4().hex + ".tmp"
        )

        file_hasher = hashlib.sha256()
        bytes_written = 0

        try:
            with temporary_path.open("wb") as output:
                for index in range(manifest["chunk_count"]):
                    chunk = self.get_chunk(file_id, index)

                    expected_length = min(
                        manifest["chunk_size"],
                        manifest["file_size"] - bytes_written
                    )

                    if len(chunk) != expected_length:
                        raise StorageError(
                            f"Incorrect size for chunk {index}"
                        )

                    output.write(chunk)
                    file_hasher.update(chunk)
                    bytes_written += len(chunk)

            if bytes_written != manifest["file_size"]:
                raise StorageError("Reconstructed file size mismatch")

            if file_hasher.hexdigest() != manifest["file_hash"]:
                raise StorageError("Final file SHA-256 verification failed")

            temporary_path.replace(output_path)

            return output_path

        finally:
            if temporary_path.exists():
                temporary_path.unlink()
