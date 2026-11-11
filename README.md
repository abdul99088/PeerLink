
# PeerLink
### UDP-Based Peer-to-Peer Group Chat and Distributed File Sharing System

PeerLink is a Computer Networks course project that aims to implement a decentralized peer-to-peer (P2P) application using Python and UDP sockets.

The system allows multiple peers to discover one another, exchange group chat messages, and share files through distributed chunk storage. It also implements reliability mechanisms on top of UDP to support reliable communication and file transfers.

**Project Status:** In Development  
**Current Test Status:** 35 Tests Passing  
**Repository:** https://github.com/abdul99088/PeerLink

---

## Project Objectives

The main objectives of PeerLink are:

- Implement peer discovery and membership management.
- Enable group communication between connected peers.
- Implement reliable message delivery over UDP.
- Detect graceful peer departures and unexpected peer failures.
- Split files into fixed-size chunks.
- Distribute chunks across multiple peers.
- Replicate chunks to improve availability.
- Support multi-source file downloads.
- Recover downloads when a peer becomes unavailable.

---

## Implemented Features

### 1. Peer Discovery and Membership
- Peers can join an existing network through a bootstrap peer.
- Maintain information about active peers.
- Exchange peer lists.
- Use periodic heartbeat messages to monitor peer availability.
- Detect graceful departures and unexpected peer failures.

### 2. Group Chat
- Send messages to connected peers.
- Use UDP for communication.
- Implement acknowledgements and retransmission.
- Suppress duplicate messages.

### 3. Reliable UDP Communication
UDP does not guarantee delivery, ordering, or duplicate protection.

PeerLink implements additional mechanisms, including:
- Sequence numbers.
- Acknowledgements (ACKs).
- Timeout-based retransmission.
- Duplicate detection.

### 4. Distributed File Storage
- Split files into fixed-size chunks (64 KB).
- Calculate SHA-256 hashes for file and chunk integrity.
- Store chunks using their content hashes.
- Generate and exchange file manifests.
- Reconstruct files and verify their integrity.

### 5. Chunk Transfer
- Divide chunks into smaller UDP-compatible segments.
- Reassemble segments at the receiving peer.
- Handle out-of-order segment arrival.
- Verify completed chunks using SHA-256.
- Store successfully received chunks.

### 6. Manifest Transfer
- Serialize file metadata into JSON.
- Fragment large manifests into UDP-compatible payloads.
- Reassemble manifests at the receiving peer.
- Validate and import received metadata.

### 7. Chunk Placement
- Plan distribution of chunks across different peers.
- Support configurable replication factors.
- Avoid placing replicas of the same chunk on the same peer.
- Distribute storage responsibilities in a balanced manner.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Core implementation |
| UDP Sockets | Peer-to-peer communication |
| Threading | Background network receivers |
| Struct | Binary protocol encoding |
| JSON | File manifest serialization |
| SHA-256 | File and chunk integrity |
| Unittest | Automated testing |

No external Python packages are currently required.

---

## Project Architecture

```text
PeerLink/
│
├── main.py
├── config.py
│
├── networking/
│   ├── __init__.py
│   ├── transport.py
│   └── membership.py
│
├── protocol/
│   ├── __init__.py
│   ├── messages.py
│   ├── codec.py
│   ├── chunk_transfer.py
│   ├── chunk_receiver.py
│   └── manifest_transfer.py
│
├── storage/
│   ├── file_manager.py
│   └── placement.py
│
├── tests/
│   ├── test_protocol.py
│   ├── test_storage.py
│   ├── test_placement.py
│   ├── test_chunk_transfer.py
│   ├── test_chunk_receiver.py
│   ├── test_chunk_network.py
│   ├── test_manifest_transfer.py
│   └── test_manifest_network.py
│
├── docs/
│   └── protocol_spec.md
│
├── requirements.txt
└── README.md
```

---

## Getting Started

### Prerequisites

- Python 3.10 or newer.
- Windows, Linux, or macOS.
- Git.

### 1. Clone the Repository

```bash
git clone https://github.com/abdul99088/PeerLink.git
cd PeerLink
```

### 2. Run Peer A (Bootstrap Peer)

```bash
python main.py A 5001
```

### 3. Join Additional Peers

Open separate terminals and execute:

```bash
python main.py B 5002 127.0.0.1:15001
```

```bash
python main.py C 5003 127.0.0.1:15001
```

```bash
python main.py D 5004 127.0.0.1:15001
```

The above commands demonstrate four peers running on the same computer using localhost.

### 4. Available Commands

```text
/peers    Display connected peers
/quit     Gracefully leave the network
```

---

## Testing

PeerLink uses Python's built-in `unittest` framework.

Run the complete test suite:

```bash
python -m unittest discover -s tests -v
```

### Current Test Coverage

| Component | Coverage |
|---|---|
| Protocol encoding and decoding | Tested |
| File storage and reconstruction | Tested |
| Chunk placement | Tested |
| Chunk segmentation and reassembly | Tested |
| Chunk receiver | Tested |
| Actual UDP chunk transfer | Tested |
| Manifest fragmentation and reassembly | Tested |
| Actual UDP manifest transfer | Tested |

**Latest recorded test result:**

```text
Ran 35 tests

OK
```

The integration tests include actual UDP communication between two locally running peers.

---

## Development Roadmap

The following features are planned or under development:

- [x] Peer discovery and membership management
- [x] Group chat communication
- [x] Basic reliable UDP transport
- [x] Graceful peer departure
- [x] Heartbeat-based crash detection
- [x] File storage and reconstruction
- [x] Chunk placement planning
- [x] Chunk segmentation and reassembly
- [x] UDP chunk transfer
- [x] Manifest fragmentation and reassembly
- [x] UDP manifest transfer
- [ ] CHUNK_REQUEST implementation
- [ ] Complete end-to-end file downloads
- [ ] Parallel multi-source downloads
- [ ] Full replica management and redistribution
- [ ] Download recovery after source failure
- [ ] Four-peer integrated file-sharing demonstration
- [ ] Final protocol documentation and performance evaluation

---

## Academic Context

This project is being developed as a Computer Networks course project.

It explores practical networking concepts, including:

- Connectionless communication using UDP.
- Application-level reliability mechanisms.
- Peer discovery and distributed membership.
- Sequence numbers and acknowledgements.
- Timeout and retransmission mechanisms.
- Distributed storage and replication.
- Data integrity and fault tolerance.

---

## Contributors

Developed as a group Computer Networks project.

**Repository Maintainer:** Abdul Vassay Khaliq

---

## License

This project is developed for academic and educational purposes.
