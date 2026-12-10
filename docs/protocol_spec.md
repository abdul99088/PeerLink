
# PeerLink Protocol Specification

**Project:** PeerLink - UDP-Based Peer-to-Peer File Sharing and Group Communication
**Protocol Version:** 1
**Transport:** UDP
**Implementation Language:** Python

---

## 1. Introduction

PeerLink is a peer-to-peer communication and file-sharing system.
It uses UDP sockets for communication between peers.

The protocol supports:
- Peer discovery and membership management.
- Peer joining and graceful departure.
- Heartbeat-based failure detection.
- Group messaging.
- File advertisement and metadata exchange.
- File chunk requests and transfers.
- Chunk replication and recovery.
- Multi-source file downloading.

There is no central file-storage server. Peers communicate directly and participate in file storage and distribution.

## 2. Network Configuration

| Parameter | Value |
|---|---|
| Transport protocol | UDP |
| Address family | IPv4 |
| Configured bind address | 127.0.0.1 |
| Maximum datagram size | 1200 bytes |
| Discovery port offset | 10000 |
| Heartbeat interval | 3 seconds |
| Peer timeout | 10 seconds |
| Protocol version | 1 |

Each peer uses a communication port and a separate discovery port.

Discovery port calculation:

    Discovery Port = Peer Port + 10000

Example:

| Peer | Communication Port | Discovery Port |
|---|---:|---:|
| A | 5001 | 15001 |
| B | 5002 | 15002 |
| C | 5003 | 15003 |
| D | 5004 | 15004 |

The current configuration binds sockets to 127.0.0.1, allowing multiple local peer processes to communicate on the same machine.

## 3. Packet Format

Every PeerLink packet consists of:

    +-----------------------------+
    |       Fixed Header          |
    |          28 bytes           |
    +-----------------------------+
    |       Variable Payload      |
    +-----------------------------+

The header format is:

    !2sBBH16sIH

The exclamation mark indicates network byte order (big-endian).

### 3.1 Header Fields

| Field | Data Type | Size | Description |
|---|---|---:|---|
| Magic Number | 2s | 2 bytes | Identifies PeerLink packets |
| Protocol Version | B | 1 byte | Identifies protocol version |
| Message Type | B | 1 byte | Identifies the packet operation |
| Flags | H | 2 bytes | Contains control flags |
| Sender ID | 16s | 16 bytes | Unique peer identifier |
| Sequence Number | I | 4 bytes | Packet sequence number |
| Payload Length | H | 2 bytes | Payload size in bytes |

Total header size: 28 bytes.

### 3.2 Packet Identification

Magic Number:

    b"PL"

Protocol Version:

    1

Packets with an invalid magic number or unsupported protocol version are rejected.

### 3.3 Packet Size Limits

Maximum UDP datagram:

    1200 bytes

Fixed header:

    28 bytes

Maximum payload:

    1200 - 28 = 1172 bytes

The encoder and decoder validate packet sizes and payload lengths.

## 4. Message Types

PeerLink defines the following message types.

| Value | Message Type | Purpose |
|---|---|---|
| 0x01 | DISCOVER | Peer discovery |
| 0x02 | DISCOVER_REPLY | Discovery response |
| 0x03 | JOIN | Peer joining or forwarded membership information |
| 0x04 | PEER_LIST | Exchange peer membership information |
| 0x05 | LEAVE | Graceful peer departure |
| 0x06 | HEARTBEAT | Peer liveness monitoring |
| 0x07 | CHAT | Group communication |
| 0x08 | ACK | Acknowledgement |
| 0x09 | FILE_ADVERTISE | File manifest advertisement |
| 0x0A | FILE_LIST_REQUEST | Request available file information |
| 0x0B | FILE_LIST | File listing response |
| 0x0C | CHUNK_REQUEST | Request a particular file chunk |
| 0x0D | CHUNK_DATA | Transfer chunk data |
| 0x0E | CHUNK_ACK | Chunk transfer acknowledgement |
| 0x0F | ERROR | Error notification |
| 0x10 | REPLICA_ASSIGN | Assign chunk replication |
| 0x11 | REPLICA_STORED | Confirm replica storage |
| 0x12 | CHUNK_LOCATION_REQUEST | Request chunk location information |
| 0x13 | CHUNK_LOCATION_RESPONSE | Return chunk location information |

Message type values are defined in `protocol/messages.py`.

## 5. Sequence Numbers

Each packet contains a 32-bit unsigned sequence number.

Sequence numbers begin at 1 and increment for subsequent packets.

The implementation wraps the counter using:

    (sequence + 1) & 0xFFFFFFFF

The UDP transport uses sequence numbers to associate acknowledgements with pending messages.

The membership manager also maintains its own sequence counter.

## 6. Peer Discovery and Membership

Peer discovery and membership management are implemented in:

    networking/membership.py

Each peer maintains information about known peers, including:

- Peer ID.
- IPv4 address.
- Communication port.
- Peer name.
- Last heartbeat time.

### 6.1 JOIN Message

The JOIN payload uses:

    !4sHB

| Field | Size | Description |
|---|---:|---|
| IPv4 Address | 4 bytes | Joining peer's IP address |
| Peer Port | 2 bytes | Joining peer's communication port |
| Name Length | 1 byte | UTF-8 peer-name length |
| Peer Name | Variable | UTF-8 encoded peer name |

The first JOIN request uses flag bit 0 to indicate a bootstrap join request.

A forwarded JOIN uses flag bit 0 cleared.

### 6.2 Joining Procedure

1. A new peer selects a bootstrap peer.
2. It sends a JOIN message to the bootstrap peer's discovery address.
3. The bootstrap peer registers the new peer.
4. The bootstrap peer sends the current PEER_LIST to the joining peer.
5. The bootstrap peer forwards the new peer's information to existing peers.
6. Join handlers are triggered for newly discovered peers.

### 6.3 PEER_LIST Message

The peer-list payload begins with a 2-byte peer count.

Format:

    !H

Each peer entry uses:

    !16s4sHB

| Field | Size | Description |
|---|---:|---|
| Peer ID | 16 bytes | Unique peer identifier |
| IPv4 Address | 4 bytes | Peer IP address |
| Peer Port | 2 bytes | Communication port |
| Name Length | 1 byte | Peer-name length |
| Peer Name | Variable | UTF-8 encoded peer name |

### 6.4 Heartbeat Mechanism

Peers periodically exchange HEARTBEAT messages.

Configured interval:

    3 seconds

Peer timeout:

    10 seconds

When a peer exceeds the configured timeout, it is removed from the membership table.

Leave handlers are triggered so that other system components can respond to peer departure.

### 6.5 Graceful Departure

When a peer shuts down normally, it sends a LEAVE message to its known peers before closing its membership socket.

Unexpected departures are detected through heartbeat timeouts.

## 7. Reliable UDP Communication

Reliable message transmission is implemented in:

    networking/transport.py

UDP does not inherently guarantee delivery. PeerLink implements acknowledgement and retransmission at the application layer.

### 7.1 Reliable Sending

The default sending parameters are:

| Parameter | Value |
|---|---:|
| ACK timeout | 1 second |
| Maximum attempts | 5 |
| Initial sequence number | 1 |

The sending procedure is:

1. Generate a sequence number.
2. Encode the packet.
3. Register a pending acknowledgement.
4. Send the UDP datagram.
5. Wait for an ACK.
6. Retransmit if the acknowledgement times out.
7. Return success when the expected ACK arrives.
8. Return failure after all attempts are exhausted.

### 7.2 ACK Payload Format

The acknowledgement payload uses:

    !16sIB

| Field | Size | Description |
|---|---:|---|
| Original Sender ID | 16 bytes | Peer whose message is acknowledged |
| Acknowledged Sequence | 4 bytes | Original message sequence |
| Acknowledged Type | 1 byte | Original message type |

Total ACK payload size: 21 bytes.

ACK packets use sequence number zero in the current transport implementation.

### 7.3 ACK Validation

The receiver of an ACK verifies:

- The original sender ID matches the local peer.
- The sequence number matches a pending message.
- The acknowledged message type matches.
- The ACK comes from the expected destination address.

Unexpected acknowledgements are ignored.

### 7.4 Duplicate Detection

The receiver identifies previously accepted messages using:

    (Sender ID, Sequence Number, Message Type)

If a duplicate arrives:

- The application message is not processed again.
- The receiver sends another ACK.
- This allows the original sender to complete its retry procedure.

### 7.5 Message Acceptance

Application handlers process received messages.

If a handler returns False or raises an exception, the packet is rejected and no ACK is sent.

Successfully accepted messages are recorded and acknowledged.

## 8. Manifest Transfer Protocol

Manifest fragmentation is implemented in:

    protocol/manifest_transfer.py

Manifests are dictionaries serialized as compact JSON using UTF-8 encoding.

### 8.1 Manifest Fragment Header

Format:

    !16sHHI

| Field | Size | Description |
|---|---:|---|
| Transfer ID | 16 bytes | Identifies the manifest transfer |
| Fragment Index | 2 bytes | Current fragment number |
| Fragment Count | 2 bytes | Total number of fragments |
| Total Size | 4 bytes | Complete serialized manifest size |
| Fragment Data | Variable | Part of the JSON manifest |

Header size: 24 bytes.

Maximum fragment data:

    1172 - 24 = 1148 bytes

Maximum manifest size:

    1 MB

### 8.2 Manifest Sending

1. Serialize the manifest into compact JSON.
2. Generate a unique 16-byte transfer ID.
3. Calculate the required fragment count.
4. Divide the serialized data into fragments.
5. Attach the fragment header to each fragment.
6. Send each fragment using FILE_ADVERTISE.

### 8.3 Manifest Receiving

The receiver:

1. Validates the fragment header.
2. Checks the fragment index and count.
3. Validates the expected fragment size.
4. Stores fragments using sender ID and transfer ID.
5. Detects duplicate fragments.
6. Reassembles fragments in their correct order.
7. Decodes the complete JSON manifest.
8. Imports the manifest into FileManager.

## 9. Chunk Request Protocol

Implemented in:

    protocol/chunk_request.py

The chunk-request payload format is:

    !32sI

| Field | Size | Description |
|---|---:|---|
| File ID | 32 bytes | SHA-256 file identifier |
| Chunk Index | 4 bytes | Requested chunk number |

Total payload size: 36 bytes.

The file ID is represented internally as a 32-byte binary SHA-256 value and converted to hexadecimal when necessary.

## 10. Chunk Transfer Protocol

Chunk segmentation is implemented in:

    protocol/chunk_transfer.py

Maximum chunk size:

    64 KiB

### 10.1 Segment Header

Format:

    !16s32sI32sHHI

| Field | Size | Description |
|---|---:|---|
| Transfer ID | 16 bytes | Identifies the chunk transfer |
| File ID | 32 bytes | SHA-256 file identifier |
| Chunk Index | 4 bytes | Chunk number |
| Chunk Hash | 32 bytes | SHA-256 hash of complete chunk |
| Segment Index | 2 bytes | Current segment number |
| Segment Count | 2 bytes | Total segments |
| Total Size | 4 bytes | Original chunk size |
| Segment Data | Variable | Actual chunk data |

Segment header size:

    92 bytes

Maximum segment data:

    1172 - 92 = 1080 bytes

### 10.2 Chunk Segmentation

1. Receive the original chunk.
2. Calculate its SHA-256 hash.
3. Generate a transfer ID.
4. Calculate the required segment count.
5. Divide the chunk into segments.
6. Attach the segment header to each segment.

### 10.3 Chunk Reassembly

The receiver:

1. Decodes each segment.
2. Checks that all segments belong to the same transfer.
3. Checks the file ID, chunk index, hash and total size.
4. Rejects duplicate segment indexes.
5. Checks that all expected segments are present.
6. Reassembles data in segment-index order.
7. Verifies the reconstructed chunk size.
8. Calculates SHA-256 and compares it with the supplied chunk hash.

A chunk is rejected if its integrity check fails.

## 11. File Distribution and Replication

PeerLink uses file manifests and chunk placement to distribute file data across participating peers.

The implementation includes:

- File splitting and manifest generation.
- Chunk placement.
- Chunk registry.
- Replica assignment.
- Replica storage confirmation.
- Chunk location discovery.
- Re-replication following peer departure.

Relevant implementation modules include:

    storage/file_manager.py
    storage/placement.py
    storage/chunk_registry.py
    protocol/distribution_service.py
    protocol/chunk_location_service.py

The actual replication workflow is handled by the distribution service and associated message handlers.

## 12. Multi-Source Download

PeerLink supports downloading file chunks from multiple peers.

The downloader uses chunk-location information to identify available sources.

Its responsibilities include:

- Finding available chunk sources.
- Requesting chunks from peers.
- Managing parallel transfers.
- Retrying failed transfers using alternative sources.
- Reconstructing the original file.
- Verifying file integrity.

Relevant implementation:

    protocol/multi_source_downloader.py

## 13. Error Handling and Validation

The protocol implementation performs validation at multiple levels.

Packet validation includes:

- Minimum header size.
- Maximum datagram size.
- Magic number.
- Protocol version.
- Message type.
- Payload length.
- Sender ID length.
- Sequence number range.
- Flags range.

Transfer validation includes:

- Valid transfer IDs.
- Valid chunk and segment indexes.
- Valid fragment counts.
- Expected payload lengths.
- SHA-256 integrity checks.
- Reassembled file and chunk sizes.

Malformed packets and invalid transfer data are rejected.

## 14. Implementation Modules

| Module | Responsibility |
|---|---|
| config.py | Protocol and network configuration |
| protocol/messages.py | Message types and packet structure |
| protocol/codec.py | Packet encoding and decoding |
| networking/transport.py | UDP transport and reliable messaging |
| networking/membership.py | Discovery and membership |
| protocol/manifest_transfer.py | Manifest fragmentation and reassembly |
| protocol/chunk_request.py | Chunk request encoding and decoding |
| protocol/chunk_transfer.py | Chunk segmentation and reassembly |
| protocol/multi_source_downloader.py | Multi-source downloading |
| protocol/distribution_service.py | File distribution and replication |
| protocol/chunk_location_service.py | Chunk location discovery |
| storage/file_manager.py | File splitting and reconstruction |
| storage/placement.py | Replica placement |
| storage/chunk_registry.py | Chunk location registry |

## 15. Protocol Limitations and Scope

The current configuration uses the loopback address 127.0.0.1. The tested deployment therefore supports communication between peer processes on the same machine.

The inspected protocol implementation uses UDP and application-level acknowledgements. UDP delivery is not guaranteed if all retransmission attempts fail.

The protocol specification documents the implemented packet formats and mechanisms. Some message types have names and identifiers defined in the implementation, but their individual payload structures are not fully specified in this document.

Encryption and authentication are not established by the inspected protocol implementation and should not be assumed to be provided.

---

**End of PeerLink Protocol Specification**
