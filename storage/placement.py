
class PlacementError(Exception):
    """Raised when a valid chunk placement cannot be created."""
    pass


class ChunkPlacementPlanner:
    """
    Assigns chunk replicas to different peers using deterministic
    round-robin placement.

    The original file owner is excluded from distributed chunk storage.
    """

    @staticmethod
    def create_plan(
        peer_ids,
        chunk_count,
        replication_factor=2,
        owner_peer_id=None
    ):
        if not isinstance(chunk_count, int) or chunk_count < 0:
            raise PlacementError("Chunk count must be a non-negative integer")

        if not isinstance(replication_factor, int) or replication_factor < 1:
            raise PlacementError("Replication factor must be positive")

        if len(peer_ids) != len(set(peer_ids)):
            raise PlacementError("Peer IDs must be unique")

        storage_peers = [
            peer_id for peer_id in peer_ids
            if peer_id != owner_peer_id
        ]

        if len(storage_peers) < replication_factor:
            raise PlacementError(
                f"At least {replication_factor} storage peers are required"
            )

        if any(not isinstance(peer_id, str) or not peer_id
               for peer_id in peer_ids):
            raise PlacementError("Peer IDs must be non-empty strings")

        plan = {}

        peer_count = len(storage_peers)

        for chunk_index in range(chunk_count):
            primary_index = chunk_index % peer_count

            assigned_peers = []

            for offset in range(replication_factor):
                peer_index = (primary_index + offset) % peer_count
                assigned_peers.append(storage_peers[peer_index])

            plan[chunk_index] = assigned_peers

        return plan
