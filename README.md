# PeerLink

**Decentralized UDP Group Communication and Fault-Tolerant Distributed File Sharing**

PeerLink is a Python-based peer-to-peer (P2P) application that combines group messaging with distributed file storage. Peers discover one another, exchange messages directly over UDP, and cooperate to store, replicate, locate, and download file chunks.

The design avoids a central file-storage server: participating peers contribute storage and serve chunks to other peers. A bootstrap peer is used to introduce a joining peer to the network; it is not a central file repository.

## Project Team

| # | Name | CMS ID |
|---|---|---:|
| 1 | Abdul Vassay | 502270 |
| 2 | Ibrahim Umar | 432295 |
| 3 | Atif Qayyum | 482865 |
| 4 | Syed Muhammad Abdullah Shah | 501104 |

**Instructor:** Dr Umer Farooq
**Department:** Computer & Software Engineering, CEME, NUST

## Main Features

### Peer discovery and membership
- A peer can start a network or join through a known bootstrap peer.
- Membership information is exchanged using `JOIN` and `PEER_LIST` messages.
- Heartbeats are sent periodically; peers that exceed the configured timeout are removed.
- Graceful departure is announced with a `LEAVE` message.
- Membership callbacks allow file distribution and replica-recovery logic to react to peer joins and departures.

### Group communication
- Text entered in a peer's console is sent to the known peers as a `CHAT` message.
- The UDP transport uses acknowledgements, retransmission, and duplicate detection for supported reliable messages.

### Distributed file sharing
- Files are imported into a manifest and divided into fixed-size chunks (64 KiB by default).
- Chunks are placed on storage peers using a deterministic round-robin placement plan.
- The configured replication factor is **2**; replicas for a chunk are assigned to distinct peers.
- Peers exchange file manifests and request chunks from peers that advertise their locations.
- A downloader can obtain different chunks from different peers and reconstruct the original file.
- Chunk and reconstructed-file integrity are checked using SHA-256 hashes.

### Fault tolerance
- Heartbeat timeouts and graceful leave notifications update membership.
- The distribution and registry services remove departed peers from chunk-location information and can restore lost replicas when a surviving copy is available.
- The downloader can fall back to another replica if a chunk source becomes unavailable.

## Technology

- **Language:** Python 3
- **Networking:** IPv4 UDP sockets
- **Reliability:** Application-level ACKs, retransmission, and duplicate suppression
- **Serialization:** Binary packet headers and compact JSON manifests
- **Integrity:** SHA-256
- **Testing:** Python `unittest`

The project uses Python's standard library; `requirements.txt` is currently empty.

## Repository Structure

```text
PeerLink/
├── config.py
├── main.py
├── control.py
├── control_client.py
├── networking/
│   ├── membership.py
│   └── transport.py
├── protocol/
│   ├── codec.py
│   ├── messages.py
│   ├── manifest_transfer.py
│   ├── chunk_request.py
│   ├── chunk_request_service.py
│   ├── chunk_transfer.py
│   ├── chunk_receiver.py
│   ├── chunk_location_service.py
│   ├── distribution_service.py
│   └── multi_source_downloader.py
├── storage/
│   ├── file_manager.py
│   ├── placement.py
│   └── chunk_registry.py
├── tests/
└── docs/
    └── protocol_spec.md
```

## Requirements

- Windows, Linux, or macOS
- Python 3.10+ (the project was developed and tested with Python 3.14)
- A terminal
- For multi-machine use: peers must be able to reach one another over the LAN, and the relevant UDP ports must be allowed by the host firewall.

No third-party Python package is listed in `requirements.txt`.

## Setup

Clone the repository:

```bash
git clone https://github.com/abdul99088/PeerLink.git
cd PeerLink
```

Create and activate a virtual environment (optional):

**Windows CMD**
```cmd
python -m venv .venv
.venv\Scripts\activate
```

**PowerShell**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

There are no third-party requirements to install at present.

## Run PeerLink

Each peer needs a unique name and communication port. The discovery port is calculated automatically:

```text
Discovery port = Communication port + 10000
```

For example, a peer using communication port `5001` listens for membership traffic on discovery port `15001`.

### Start the bootstrap peer

In the first terminal:

```bash
python main.py A 5001
```

This peer starts a new network and waits for other peers to join.

### Start additional peers

In separate terminals on the **same computer**, for example:

```bash
python main.py B 5002 127.0.0.1:15001
python main.py C 5003 127.0.0.1:15001
python main.py D 5004 127.0.0.1:15001
```

The bootstrap argument is the bootstrap peer's **discovery address**, not its communication port.

### Run on different computers (LAN)

The current configuration binds the UDP sockets to `0.0.0.0` and advertises a selected LAN IPv4 address. Each machine must use its own reachable LAN address.

On each computer, find its IPv4 address (Windows):

```cmd
ipconfig
```

Start the first peer, specifying its LAN address:

```cmd
python main.py A 5001 --ip 192.168.1.10
```

On another computer, join using the first computer's IP and discovery port:

```cmd
python main.py B 5001 192.168.1.10:15001 --ip 192.168.1.11
```

Replace the example addresses with the actual addresses on your network. Use unique communication ports where peers share the same host. Allow the peer communication UDP port and its discovery UDP port (`port + 10000`) through the firewall. Repeat with each peer's own address and a reachable bootstrap discovery address.

> **Testing note:** The automated suite exercises multiple local UDP peers and transfer/recovery scenarios. It does not, by itself, establish that a particular university or home LAN permits peer-to-peer traffic. Verify firewall rules and connectivity on the target network before a live multi-computer demonstration.

## Console Commands

Once a peer is running, use these commands in its terminal:

| Command | Purpose |
|---|---|
| `/peers` | Display known peers |
| `/files` | List manifests stored locally |
| `/share "FILE_PATH"` | Import and distribute a file |
| `/manifest FILE_ID IP:PORT` | Send a file manifest to a downloader |
| `/download FILE_ID OWNER_IP:PORT "OUTPUT_PATH"` | Download and reconstruct a file |
| `/quit` | Gracefully close the peer |

Any input that is not a slash command is treated as a group chat message.

### Example file-sharing workflow

1. Start the peers and wait until the required storage peers appear in `/peers`.
2. On the file owner, share a file:

   ```text
   /share "test_files/sample_2mb.bin"
   ```

3. Copy the `File ID` printed by the owner.
4. On the downloader peer, send the owner the manifest. The destination is the downloader's **communication IP and port**:

   ```text
   /manifest FILE_ID DOWNLOADER_IP:DOWNLOADER_PORT
   ```

5. On the downloader, request the file from the owner. The owner address is its **communication IP and port**:

   ```text
   /download FILE_ID OWNER_IP:OWNER_PORT "received_file.bin"
   ```

The manifest must be received before the downloader can start the file download. The owner and the peers holding replicas must remain reachable while the operation is in progress.

## Protocol Summary

PeerLink packets use a fixed 28-byte header with network byte order (big-endian):

```text
!2sBBH16sIH
```

| Header field | Size |
|---|---:|
| Magic number (`PL`) | 2 bytes |
| Protocol version | 1 byte |
| Message type | 1 byte |
| Flags | 2 bytes |
| Sender ID | 16 bytes |
| Sequence number | 4 bytes |
| Payload length | 2 bytes |

Key implementation parameters:

| Parameter | Value |
|---|---:|
| Transport | UDP over IPv4 |
| Maximum datagram | 1,200 bytes |
| Maximum packet payload | 1,172 bytes |
| Chunk size | 65,536 bytes (64 KiB) |
| Default replication factor | 2 |
| Discovery port offset | 10,000 |
| Heartbeat interval | 3 seconds |
| Peer timeout | 10 seconds |
| Reliable-send ACK timeout | 1 second |
| Reliable-send maximum attempts | 5 |

The protocol defines messages for discovery, membership, chat, acknowledgements, file advertisement, file listing, chunk requests and data, replica assignment/storage, chunk-location lookup, and errors.

For packet layouts, payload structures, and message-flow details, see [`docs/protocol_spec.md`](docs/protocol_spec.md).

## Tests

Run the complete test suite from the repository root:

```bash
python -m unittest discover -s tests -v
```

The supplied source archive was tested with this command: **55 tests passed**. The tests cover packet encoding/decoding, membership callbacks, file splitting and reconstruction, manifest transfer, chunk segmentation, distribution, chunk-location lookup, multi-source downloading, failover, and replica recovery.

The tests use local processes/sockets and simulated peer failures where appropriate. Results from automated localhost tests should not be represented as a completed physical multi-laptop LAN test.

## Design Scope and Limitations

- PeerLink has no central file-storage server; a bootstrap peer provides initial membership introduction.
- The current command-line interface is terminal-based; a graphical interface is not included.
- The current protocol implementation does not provide encryption or peer authentication. Do not use it to exchange sensitive files over untrusted networks.
- UDP is best-effort. The application adds ACK/retry behavior for supported reliable messages, but this is not a complete replacement for all TCP features.
- The protocol document lists all message identifiers, but some individual payload definitions and message sequences may require further specification for independent third-party interoperability.
- Multi-machine operation depends on correct LAN addressing, firewall rules, and network isolation policies.

## Documentation

- [Protocol Specification](docs/protocol_spec.md)

## License

No license file is currently included. Unless a license is added, the repository should be treated as having no explicit open-source reuse license.
