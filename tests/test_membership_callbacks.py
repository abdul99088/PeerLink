import threading
import time
import unittest

from networking.membership import (
    MembershipManager,
    JOIN_HEADER,
)
from protocol.messages import MessageType, Packet


class TestMembershipJoinCallbacks(unittest.TestCase):

    def setUp(self):
        # Create a lightweight manager without opening UDP sockets.
        self.manager = object.__new__(MembershipManager)

        self.manager.peer_id = b"A" * 16
        self.manager.peers = {}
        self.manager.peer_lock = threading.Lock()

        self.manager.join_handlers = []
        self.manager.join_handler_lock = threading.Lock()

    def test_new_peer_triggers_callback_only_once(self):

        received_peers = []
        callback_event = threading.Event()

        def on_peer_join(peer):
            received_peers.append(peer)
            callback_event.set()

        self.manager.register_join_handler(on_peer_join)

        name = "Peer-B"
        name_bytes = name.encode("utf-8")

        payload = (
            JOIN_HEADER.pack(
                b"\x7f\x00\x00\x01",
                5002,
                len(name_bytes)
            )
            + name_bytes
        )

        packet = Packet(
            message_type=MessageType.JOIN,
            sender_id=b"B" * 16,
            sequence_number=1,
            payload=payload,
            flags=0
        )

        # First JOIN should trigger the callback.
        self.manager._handle_join(packet)

        self.assertTrue(
            callback_event.wait(timeout=2),
            "Callback was not triggered."
        )

        self.assertEqual(len(received_peers), 1)

        peer = received_peers[0]

        self.assertEqual(peer.peer_id, b"B" * 16)
        self.assertEqual(peer.host, "127.0.0.1")
        self.assertEqual(peer.port, 5002)
        self.assertEqual(peer.name, "Peer-B")

        # Repeated JOIN must not trigger another callback.
        self.manager._handle_join(packet)

        time.sleep(0.2)

        self.assertEqual(
            len(received_peers),
            1,
            "Duplicate JOIN triggered the callback again."
        )

        print("[SUCCESS] New peer callback works.")
        print("[SUCCESS] Peer information is correct.")
        print("[SUCCESS] Duplicate JOIN was ignored.")

if __name__ == "__main__":
    unittest.main()
