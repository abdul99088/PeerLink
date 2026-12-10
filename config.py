# PeerLink Configuration

import os
import sys
import socket as _socket

# Protocol identification
MAGIC_NUMBER = b"PL"
PROTOCOL_VERSION = 1

# --------------------------------------------------
# UDP configuration
# --------------------------------------------------

# Sockets listen on every network interface (Wi-Fi, hotspot, Ethernet,
# loopback), so the same code runs unchanged on every laptop.
BIND_HOST = "0.0.0.0"


def _ip_from_command_line():
    """Read '--ip X.X.X.X' from the command line and remove it,
    so main.py still sees its normal arguments."""
    if "--ip" in sys.argv:
        i = sys.argv.index("--ip")
        if i + 1 >= len(sys.argv):
            print("[CONFIG ERROR] --ip needs an address, e.g. --ip 172.20.10.2")
            raise SystemExit(1)
        ip = sys.argv[i + 1]
        del sys.argv[i:i + 2]
        try:
            _socket.inet_aton(ip)
        except OSError:
            print(f"[CONFIG ERROR] Invalid IP address: {ip}")
            raise SystemExit(1)
        return ip
    return None


def _detect_lan_ip():
    """Best guess of this laptop's LAN IPv4 address (no packets are sent)."""
    probe = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
    try:
        probe.connect(("8.8.8.8", 80))
        return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        probe.close()


# Address this peer advertises to other peers. Priority:
#   1. --ip on the command line   python main.py A 5001 --ip 172.20.10.2
#   2. PEERLINK_IP variable       set PEERLINK_IP=172.20.10.2      (cmd)
#                                 $env:PEERLINK_IP="172.20.10.2"   (PowerShell)
#   3. auto-detected LAN IP
LOCALHOST = (
    _ip_from_command_line()
    or os.environ.get("PEERLINK_IP")
    or _detect_lan_ip()
)

MAX_DATAGRAM_SIZE = 1200

# Packet header size
HEADER_SIZE = 28
MAX_PAYLOAD_SIZE = MAX_DATAGRAM_SIZE - HEADER_SIZE

# Discovery configuration
DISCOVERY_PORT_OFFSET = 10000

# Membership configuration
HEARTBEAT_INTERVAL = 3.0
PEER_TIMEOUT = 10.0

# Set True to print every heartbeat (very noisy, sent every 3 s).
SHOW_HEARTBEATS = False

# Original testing ports
PEER_A_PORT = 5001
PEER_B_PORT = 5002