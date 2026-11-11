
# PeerLink Configuration

# Protocol identification
MAGIC_NUMBER = b"PL"
PROTOCOL_VERSION = 1

# UDP configuration
LOCALHOST = "127.0.0.1"
MAX_DATAGRAM_SIZE = 1200

# Packet header size
HEADER_SIZE = 28
MAX_PAYLOAD_SIZE = MAX_DATAGRAM_SIZE - HEADER_SIZE

# Discovery configuration
DISCOVERY_PORT_OFFSET = 10000

# Membership configuration
HEARTBEAT_INTERVAL = 3.0
PEER_TIMEOUT = 10.0

# Original testing ports
PEER_A_PORT = 5001
PEER_B_PORT = 5002
