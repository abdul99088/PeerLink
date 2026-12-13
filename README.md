# PeerLink

PeerLink is a peer-to-peer group chat and file-sharing system that runs over UDP. It has no central server and no central storage. Every peer runs the same program and works as both client and server.

- **Membership:** a new peer joins through any running peer (the bootstrap). Peers then send each other heartbeats every 3 s. A peer that is silent for more than 10 s is removed. `/quit` sends a LEAVE message.
- **Group chat:** each message is sent to every peer with a reliable stop-and-wait protocol (ACK, 1 s timeout, up to 5 attempts). Duplicates are dropped, and each sender's messages arrive in order.
- **Reliable transfer over UDP:** sequence numbers, ACKs, retransmission and a duplicate filter, all in `networking/transport.py`. There is no congestion control, as the brief allows.
- **Distributed storage:** files are split into 64 KiB chunks named by their SHA-256 hash. Each chunk is stored on 2 storage peers. No storage peer holds the whole file.
- **Joining peers:** the file owner sends a new peer the manifest and its share of the chunks.
- **Multi-source download:** chunks are downloaded in parallel (one thread per chunk) from different replicas. Each chunk and the final file are checked with SHA-256.
- **Fault tolerance:** if a source stops answering, the downloader moves to the next replica. When a peer leaves or crashes, the owner copies its chunks to other peers (re-replication).

The protocol is specified in [docs/protocol_spec.md](docs/protocol_spec.md) and in the project report ([report/PeerLink_Report.docx](report/PeerLink_Report.docx) / [.pdf](report/PeerLink_Report.pdf)).

---

## Requirements

- **Python 3.10 or newer** (tested with 3.12). On Windows, use Windows Python in PowerShell or cmd, not WSL. Check with `python --version`.
- **Standard library only.** No `pip install` is needed (`requirements.txt` is empty). `pytest` is optional and only used to run the tests.
- Every peer needs its own UDP port. It also opens three ports of its own:

| Port | Protocol | Used for |
|---|---|---|
| `PORT` (e.g. 5001) | UDP | chat, file transfer, ACKs |
| `PORT + 10000` (e.g. 15001) | UDP | discovery: JOIN, PEER_LIST, HEARTBEAT, LEAVE |
| `PORT + 20000` (e.g. 25001) | TCP, 127.0.0.1 only | local control channel (`control_client.py`) |

---

## 1. One-time setup (on every laptop)

**Same code everywhere.** Copy the latest `PeerLink` folder to every laptop. It must include the updated `config.py` and the `networking\` files.

**Python.** Use Windows Python 3 in PowerShell or cmd, not WSL. Check it with:

```
python --version
```

**Firewall.** Run these once in an **admin** PowerShell:

```
netsh advfirewall firewall add rule name="PeerLink" dir=in action=allow protocol=UDP localport=5001-5010,15001-15010
netsh advfirewall firewall add rule name="Allow Ping" dir=in action=allow protocol=icmpv4:8,any
```

## 2. Connect to the same network

1. Connect all laptops to the **same phone hotspot**. Campus Wi-Fi blocks laptop-to-laptop traffic.
2. On each laptop, run `ipconfig` and note the Wi-Fi IPv4 address, e.g. `172.20.10.3`.
3. From each laptop, ping another one, e.g. `ping 172.20.10.3`. You must get real `Reply from …` lines.

## 3. Start the peers

Open a terminal in the PeerLink folder (for example `cd D:\PeerLink`).

**First laptop: the bootstrap peer (A)**

```
python main.py A 5001 --ip <A's IP>
```

**Every other peer joins A**

```
python main.py B 5002 <A's IP>:15001 --ip <this laptop's IP>
python main.py C 5003 <A's IP>:15001 --ip <this laptop's IP>
python main.py D 5004 <A's IP>:15001 --ip <this laptop's IP>
```

Rules:

- The join address is **A's IP : 15001**, which is the discovery port (A's port + 10000).
- Every peer needs a **different name**: A, B, C, D. A name can be up to 16 bytes.
- Peers on the **same laptop** need **different ports**: 5001, 5002, 5003…
- `--ip` is optional. If you leave it out, the IP is auto-detected. You can also set the `PEERLINK_IP` environment variable instead.
- The bootstrap peer is only needed to join. Once a peer has joined, it talks to every other peer directly. Any running peer can act as the bootstrap for a later peer.

**Example (hotspot):**

| Laptop | Command |
|---|---|
| 172.20.10.3 | `python main.py A 5001 --ip 172.20.10.3` |
| 172.20.10.2 | `python main.py B 5002 172.20.10.3:15001 --ip 172.20.10.2` |
| 172.20.10.5 | `python main.py C 5003 172.20.10.3:15001 --ip 172.20.10.5` |
| 172.20.10.4 | `python main.py D 5004 172.20.10.3:15001 --ip 172.20.10.4` |

**Same laptop (loopback test).** All four peers can also run on one machine in four terminals:

```
python main.py A 5001 --ip 127.0.0.1
python main.py B 5002 127.0.0.1:15001 --ip 127.0.0.1
python main.py C 5003 127.0.0.1:15001 --ip 127.0.0.1
python main.py D 5004 127.0.0.1:15001 --ip 127.0.0.1
```

## 4. Commands (type them inside a peer terminal)

| Command | What it does |
|---|---|
| `/peers` | Lists connected peers. Run this first to check everyone joined. |
| `hello` (any text) | Group chat. You should see `[DELIVERED] Acknowledged by …`. |
| `/files` | Lists the file manifests this peer knows about. |
| `/share "path\to\file"` | Splits the file into chunks and stores 2 copies of each across peers. Needs at least 3 other peers. |
| `/manifest FILE_ID IP:PORT` | Run on the owner. Sends the file info to a downloader. |
| `/download FILE_ID OWNER_IP:PORT "output.pdf"` | Run on the downloader. Fetches all the chunks and rebuilds the file. |
| `/quit` | Leaves the network cleanly (sends LEAVE to every peer). |

Commands can also be sent from another terminal on the same laptop through the control channel:

```
python control_client.py 5002 /peers
python control_client.py 5002 /download FILE_ID 172.20.10.3:5001 out.pdf
```

## 5. Full demo flow

1. Start A, B, C, D, then run `/peers` on A. It should list 3 peers.
2. **Chat:** type `hello` on A. Each other peer should acknowledge it.
3. **Share:** on A, run

   ```
   /share "C:\path\to\file.pdf"
   ```

   Copy the File ID printed after `[SHARE SUCCESSFUL]`.
4. **Send file info to B:** on A, run

   ```
   /manifest <FILE_ID> <B's IP>:5002
   ```
5. **Download:** on B, run

   ```
   /download <FILE_ID> <A's IP>:5001 "downloaded.pdf"
   ```

   Then open the file to check it.
6. **Fault-tolerance demo:** `/quit` peer C. A shows `[PEER LEFT]`, then `[RE-REPLICATION COMPLETE]`. Download again on B with a new filename, and it still works.
7. **Rejoin demo:** start C again. A shows `[AUTOMATIC DISTRIBUTION TRIGGERED]` and sends chunks to C.

### Notes for the live demo (killing a peer during a download)

- Use a file of **at least 2 MB** (e.g. `demo_2mb.bin`, 32 chunks), so the download lasts long enough to kill a source.
- Download on a peer that has **not** downloaded this file before. A finished download leaves every chunk in that peer's `peer_data\<NAME>\chunks`, so a second download is served from local storage. A storage peer also skips the chunks it already holds.
- To simulate a **crash**, close the source peer's terminal window, or run `taskkill /F /PID <pid>`. `/quit` is a **graceful** leave.
- When a source dies mid-chunk, the downloader waits until that chunk's deadline (20 s in `main.py`). It prints `[CHUNK TIMEOUT]` and then requests the chunk from the next replica. If the source is already dead when the request is sent, the switch happens after 3 unacknowledged attempts (about 3 s) with `[SOURCE UNAVAILABLE]`.
- A crash is detected by the other peers after 10 to 13 s without heartbeats (`[HEARTBEAT TIMEOUT]`). A graceful `/quit` is detected immediately.
- Keep the **owner (A) running**. A holds the chunk-location registry for the files it shared, and it is the source for re-replication.

## 6. Troubleshooting

| Problem | Fix |
|---|---|
| Ping says *Destination host unreachable* | The network blocks laptop-to-laptop traffic. Use a hotspot. |
| Ping says *Request timed out* | Firewall. Add the rules from step 1. |
| `/peers` shows nobody | Check you joined with `:15001` and A's current IP. |
| A peer shows the wrong IP | Restart it with `--ip <correct IP>`. |
| *Need at least three connected storage peers* | Start one more peer. |
| `$env:` error in cmd | In cmd, use `set PEERLINK_IP=…`, or just use `--ip`. |
| Want to see heartbeats | Set `SHOW_HEARTBEATS = True` in `config.py`. |
| *Manifest not found* on `/download` | Run `/manifest FILE_ID <downloader IP>:<downloader port>` on the owner first. |
| *Address already in use* | Another peer on this laptop uses that port. Pick another port. |

---

## Project structure

```
PeerLink/
├── main.py                      # entry point, CLI, wiring of all services
├── config.py                    # protocol constants, ports, timers, --ip handling
├── control.py                   # local TCP control channel (PORT + 20000)
├── control_client.py            # sends one command to a running peer
├── networking/
│   ├── transport.py             # UDP socket, reliable send (ACK/retransmit), duplicate filter
│   └── membership.py            # JOIN, PEER_LIST, HEARTBEAT, LEAVE, failure detection
├── protocol/
│   ├── messages.py              # message type numbers, Packet
│   ├── codec.py                 # 28-byte header encode/decode and validation
│   ├── manifest_transfer.py     # manifest fragmentation (FILE_ADVERTISE)
│   ├── chunk_transfer.py        # chunk -> 61 segments with a 92-byte header
│   ├── chunk_receiver.py        # reassembly + SHA-256 check
│   ├── chunk_request.py         # CHUNK_REQUEST payload
│   ├── chunk_request_service.py # serves chunk requests
│   ├── chunk_location_service.py# CHUNK_LOCATION_REQUEST / RESPONSE
│   ├── distribution_service.py  # placement, hand-over to new peers, re-replication
│   └── multi_source_downloader.py # parallel download with replica failover
├── storage/
│   ├── file_manager.py          # chunking, SHA-256 chunk store, manifests, rebuild
│   ├── placement.py             # round-robin replica placement (R = 2)
│   └── chunk_registry.py        # (file, chunk) -> holders
├── tests/                       # 55 unit and real-UDP integration tests
├── benchmarks/run_benchmarks.py # measurements used in the report
├── docs/protocol_spec.md        # protocol specification
└── report/                      # report (.docx/.pdf), figures and scripts
```

Each peer stores its data in `peer_data/<NAME>/chunks` (chunk files named by SHA-256) and `peer_data/<NAME>/manifests` (one JSON manifest per file).

## Configuration (`config.py`)

| Setting | Value | Meaning |
|---|---|---|
| `PROTOCOL_VERSION` | 1 | version byte in every header |
| `MAX_DATAGRAM_SIZE` | 1200 | largest UDP datagram (28-byte header + 1,172 bytes of payload) |
| `DISCOVERY_PORT_OFFSET` | 10000 | discovery port = PORT + 10000 |
| `HEARTBEAT_INTERVAL` | 3.0 s | heartbeat period |
| `PEER_TIMEOUT` | 10.0 s | silence before a peer is removed |
| `SHOW_HEARTBEATS` | False | print every heartbeat |

The chunk size is 64 KiB (`storage/file_manager.py`). The replication factor is 2 (`main.py`).

## Running the tests

From the project folder:

```
python -m pytest tests -q
```

The result is `55 passed` (about 25 s). The tests use real UDP sockets on ports 5600 to 5800.

## Reproducing the measurements

```
python benchmarks/run_benchmarks.py      # writes benchmarks/results.json (takes a few minutes)
python report/make_charts.py             # draws the result graphs into report/figures
```

The benchmark uses the real PeerLink classes over loopback UDP. Packet loss is injected only inside the benchmark script, by wrapping each socket's `sendto`.
