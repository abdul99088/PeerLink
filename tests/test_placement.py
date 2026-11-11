
import unittest

from storage.placement import (
    ChunkPlacementPlanner,
    PlacementError
)


class TestChunkPlacement(unittest.TestCase):

    def setUp(self):
        self.peers = ["A", "B", "C", "D"]

    def test_owner_is_excluded(self):
        plan = ChunkPlacementPlanner.create_plan(
            self.peers,
            chunk_count=32,
            replication_factor=2,
            owner_peer_id="A"
        )

        for assigned_peers in plan.values():
            self.assertNotIn("A", assigned_peers)

    def test_every_chunk_has_two_replicas(self):
        plan = ChunkPlacementPlanner.create_plan(
            self.peers,
            chunk_count=32,
            owner_peer_id="A"
        )

        self.assertEqual(len(plan), 32)

        for assigned_peers in plan.values():
            self.assertEqual(len(assigned_peers), 2)

    def test_replicas_are_on_distinct_peers(self):
        plan = ChunkPlacementPlanner.create_plan(
            self.peers,
            chunk_count=32,
            owner_peer_id="A"
        )

        for assigned_peers in plan.values():
            self.assertEqual(len(set(assigned_peers)), 2)

    def test_distribution_is_balanced(self):
        plan = ChunkPlacementPlanner.create_plan(
            self.peers,
            chunk_count=32,
            owner_peer_id="A"
        )

        counts = {peer: 0 for peer in self.peers}

        for assigned_peers in plan.values():
            for peer in assigned_peers:
                counts[peer] += 1

        counts.pop("A")

        self.assertEqual(sum(counts.values()), 64)
        self.assertLessEqual(
            max(counts.values()) - min(counts.values()),
            1
        )

    def test_plan_is_deterministic(self):
        first = ChunkPlacementPlanner.create_plan(
            self.peers, 32, 2, "A"
        )

        second = ChunkPlacementPlanner.create_plan(
            self.peers, 32, 2, "A"
        )

        self.assertEqual(first, second)

    def test_insufficient_storage_peers_are_rejected(self):
        with self.assertRaises(PlacementError):
            ChunkPlacementPlanner.create_plan(
                ["A", "B"],
                chunk_count=32,
                replication_factor=2,
                owner_peer_id="A"
            )

    def test_duplicate_peer_ids_are_rejected(self):
        with self.assertRaises(PlacementError):
            ChunkPlacementPlanner.create_plan(
                ["A", "B", "B"],
                chunk_count=32
            )


if __name__ == "__main__":
    unittest.main()
