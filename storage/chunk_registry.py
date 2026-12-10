
import threading


class ChunkRegistryError(Exception):
    pass


class ChunkLocationRegistry:
    """
    Tracks which peers store each chunk of a shared file.
    """

    def __init__(self):
        self._locations = {}
        self._lock = threading.RLock()

    def register_chunk(self, file_id, chunk_index, peer_id, address):
        if not isinstance(file_id, str) or len(file_id) != 64:
            raise ChunkRegistryError("Invalid file ID")

        if not isinstance(chunk_index, int) or isinstance(chunk_index, bool) or chunk_index < 0:
            raise ChunkRegistryError("Invalid chunk index")

        if not isinstance(peer_id, bytes) or len(peer_id) != 16:
            raise ChunkRegistryError("Peer ID must be 16 bytes")

        if not isinstance(address, (tuple, list)) or len(address) != 2:
            raise ChunkRegistryError("Invalid peer address")

        normalized_address = (str(address[0]), int(address[1]))

        with self._lock:
            key = (file_id, chunk_index)

            if key not in self._locations:
                self._locations[key] = {}

            self._locations[key][peer_id] = normalized_address

    def get_locations(self, file_id, chunk_index):
        with self._lock:
            key = (file_id, chunk_index)

            locations = self._locations.get(key, {})

            return [
                {
                    "peer_id": peer_id,
                    "address": address
                }
                for peer_id, address in locations.items()
            ]

    def remove_peer(self, peer_id):
        with self._lock:
            for locations in self._locations.values():
                locations.pop(peer_id, None)

    def remove_file(self, file_id):
        with self._lock:
            keys = [
                key for key in self._locations
                if key[0] == file_id
            ]

            for key in keys:
                del self._locations[key]

    def get_chunk_count(self):
        with self._lock:
            return len(self._locations)
