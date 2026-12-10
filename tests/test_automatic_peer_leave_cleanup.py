import time
import threading
import unittest

from networking.membership import MembershipManager, PeerInfo
from protocol.distribution_service import DistributionService
from storage.chunk_registry import ChunkLocationRegistry


class TestAutomaticPeerLeaveCleanup(unittest.TestCase):

    def test_departed_peer_locations_are_removed_and_replicas_preserved(self):

        file_id = "a" * 64

        departed_id = b"B" * 16
        surviving_id = b"C" * 16

        # Initial distribution may use a padded peer-name ID.
        departed_name_id = b"Peer-B".ljust(16, b"\0")

        registry = ChunkLocationRegistry()

        # Register the departing peer and a surviving replica
        # for two different chunks.
        registry.register_chunk(
            file_id, 0, departed_id, ("127.0.0.1", 5002)
        )
        registry.register_chunk(
            file_id, 0, surviving_id, ("127.0.0.1", 5003)
        )

        registry.register_chunk(
            file_id, 1, departed_name_id, ("127.0.0.1", 5002)
        )
        registry.register_chunk(
            file_id, 1, surviving_id, ("127.0.0.1", 5003)
        )

        # Create a lightweight MembershipManager without sockets.
        membership = object.__new__(MembershipManager)

        membership.peer_id = b"A" * 16
        membership.peers = {}
        membership.peer_lock = threading.Lock()

        membership.join_handlers = []
        membership.join_handler_lock = threading.Lock()

        membership.leave_handlers = []
        membership.leave_handler_lock = threading.Lock()

        # Create the distribution service.
        distributor = DistributionService(
            transport=None,
            file_manager=None,
            registry=registry
        )

        distributor.register_membership_handler(
            membership,
            file_id
        )

        # Add the departing peer to membership.
        departing_peer = PeerInfo(
            peer_id=departed_id,
            host="127.0.0.1",
            port=5002,
            name="Peer-B",
            last_seen=time.monotonic()
        )

        membership.peers[departed_id] = departing_peer

        # Simulate peer departure.
        # This is the same removal method used for graceful
        # LEAVE messages and heartbeat timeout detection.
        membership._remove_peer(departed_id)

        # Leave callbacks run asynchronously.
        deadline = time.monotonic() + 3

        while time.monotonic() < deadline:

            chunk_0 = registry.get_locations(file_id, 0)
            chunk_1 = registry.get_locations(file_id, 1)

            departed_still_registered = any(
                item["peer_id"] in (departed_id, departed_name_id)
                for item in chunk_0 + chunk_1
            )

            if not departed_still_registered:
                break

            time.sleep(0.02)

        # Verify departing peer was removed from every chunk.
        for chunk_index in (0, 1):

            locations = registry.get_locations(
                file_id,
                chunk_index
            )

            remaining_ids = {
                item["peer_id"] for item in locations
            }

            self.assertNotIn(departed_id, remaining_ids)
            self.assertNotIn(departed_name_id, remaining_ids)

            # The surviving replica must remain available.
            self.assertIn(surviving_id, remaining_ids)

        self.assertNotIn(departed_id, membership.peers)

        print("\n[SUCCESS] Departed peer removed from membership.")
        print("[SUCCESS] Actual peer ID removed from registry.")
        print("[SUCCESS] Name-based placement ID removed.")
        print("[SUCCESS] Surviving replicas preserved.")
        print("[SUCCESS] Automatic peer departure cleanup verified.")


if __name__ == "__main__":
    unittest.main()
