import unittest

from protocol.messages import MessageType, Packet
from protocol.codec import (
    encode_packet,
    decode_packet,
    ProtocolError,
)


class TestProtocol(unittest.TestCase):

    def setUp(self):
        self.packet = Packet(
            message_type=MessageType.CHAT,
            sender_id=b"1234567890abcdef",
            sequence_number=1,
            payload=b"Hello everyone!",
        )

    def test_encode_and_decode(self):

        encoded = encode_packet(self.packet)
        decoded = decode_packet(encoded)

        self.assertEqual(decoded.message_type, MessageType.CHAT)
        self.assertEqual(decoded.sender_id, self.packet.sender_id)
        self.assertEqual(decoded.sequence_number, 1)
        self.assertEqual(decoded.payload, b"Hello everyone!")

    def test_header_size(self):

        encoded = encode_packet(self.packet)

        self.assertEqual(len(encoded[:28]), 28)

    def test_invalid_magic_number(self):

        encoded = bytearray(encode_packet(self.packet))

        encoded[0] = 0xFF

        with self.assertRaises(ProtocolError):
            decode_packet(bytes(encoded))

    def test_invalid_payload_length(self):

        encoded = bytearray(encode_packet(self.packet))

        # Payload length occupies bytes 26 and 27.
        encoded[27] = encoded[27] + 1

        with self.assertRaises(ProtocolError):
            decode_packet(bytes(encoded))

    def test_invalid_sender_id(self):

        packet = Packet(
            message_type=MessageType.CHAT,
            sender_id=b"short",
            sequence_number=1,
            payload=b"Hello",
        )

        with self.assertRaises(ProtocolError):
            encode_packet(packet)


if __name__ == "__main__":
    unittest.main()