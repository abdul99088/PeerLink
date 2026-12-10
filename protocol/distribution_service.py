
import math
import threading

from protocol.messages import MessageType
from protocol.manifest_transfer import split_manifest
from protocol.chunk_transfer import split_chunk
from storage.placement import ChunkPlacementPlanner


class DistributionError(Exception):
    """Raised when file distribution or replication fails."""


class DistributionService:

    def __init__(self, transport, file_manager, registry=None):
        self.transport = transport
        self.file_manager = file_manager
        self.registry = registry

        # Prevent simultaneous recovery operations from competing.
        self._recovery_lock = threading.Lock()

    @staticmethod
    def _registry_peer_id(peer_id):
        """Convert a short placement ID into a 16-byte registry ID."""

        if not isinstance(peer_id, str) or not peer_id:
            raise DistributionError("Invalid placement peer ID")

        encoded = peer_id.encode("utf-8")

        if len(encoded) > 16:
            raise DistributionError(
                "Peer ID cannot exceed 16 UTF-8 bytes"
            )

        return encoded.ljust(16, b"\0")

    def _send_manifest(self, manifest, address):

        fragments = split_manifest(manifest)

        print(
            f"[MANIFEST SENDING] "
            f"{manifest['filename']} to {address}"
        )

        for index, payload in enumerate(fragments):

            success = self.transport.send_reliable(
                MessageType.FILE_ADVERTISE,
                payload,
                address,
                timeout=1.0,
                max_retries=5
            )

            if not success:
                raise DistributionError(
                    f"Manifest fragment {index} failed for {address}"
                )

        print(f"[MANIFEST SENT] {address}")

    def _send_chunk(self, file_id, chunk_index, address):

        chunk_data = self.file_manager.get_chunk(
            file_id,
            chunk_index
        )

        segments = split_chunk(
            file_id_hex=file_id,
            chunk_index=chunk_index,
            chunk_data=chunk_data
        )

        print(
            f"[REPLICA SENDING] "
            f"Chunk {chunk_index} to {address}"
        )

        for index, payload in enumerate(segments):

            success = self.transport.send_reliable(
                MessageType.CHUNK_DATA,
                payload,
                address,
                timeout=1.0,
                max_retries=5
            )

            if not success:
                raise DistributionError(
                    f"Chunk {chunk_index}, segment {index} "
                    f"failed for {address}"
                )

        print(
            f"[REPLICA STORED] "
            f"Chunk {chunk_index} acknowledged by {address}"
        )

    # --------------------------------------------------
    # INITIAL FILE DISTRIBUTION
    # --------------------------------------------------

    def distribute(
        self,
        file_id,
        peer_addresses,
        owner_peer_id,
        replication_factor=2
    ):
        """Perform the initial distribution of a file."""

        manifest = self.file_manager.get_manifest(file_id)

        if not isinstance(peer_addresses, dict):
            raise DistributionError(
                "peer_addresses must be a dictionary"
            )

        peer_ids = list(peer_addresses.keys())

        if owner_peer_id not in peer_ids:
            peer_ids.append(owner_peer_id)

        if len(set(peer_ids)) != len(peer_ids):
            raise DistributionError("Duplicate peer IDs")

        if self.registry is not None:
            for peer_id in peer_ids:
                self._registry_peer_id(peer_id)

        plan = ChunkPlacementPlanner.create_plan(
            peer_ids=peer_ids,
            chunk_count=manifest["chunk_count"],
            replication_factor=replication_factor,
            owner_peer_id=owner_peer_id
        )

        print("\n[DISTRIBUTION STARTED]")
        print(f"File: {manifest['filename']}")
        print(f"Chunks: {manifest['chunk_count']}")
        print(f"Replication factor: {replication_factor}")

        storage_peers = [
            peer_id for peer_id in peer_ids
            if peer_id != owner_peer_id
        ]

        # Send manifest to storage peers.
        for peer_id in storage_peers:

            if peer_id not in peer_addresses:
                raise DistributionError(
                    f"Missing address for storage peer {peer_id}"
                )

            self._send_manifest(
                manifest,
                peer_addresses[peer_id]
            )

        # Send assigned chunks.
        for chunk_index, assigned_peers in plan.items():

            for peer_id in assigned_peers:

                address = peer_addresses[peer_id]

                self._send_chunk(
                    file_id,
                    chunk_index,
                    address
                )

                # Register only after successful transfer.
                if self.registry is not None:

                    self.registry.register_chunk(
                        file_id=file_id,
                        chunk_index=chunk_index,
                        peer_id=self._registry_peer_id(peer_id),
                        address=address
                    )

                    print(
                        f"[LOCATION REGISTERED] "
                        f"Chunk {chunk_index} -> {address}"
                    )

        print("\n[DISTRIBUTION COMPLETE]")
        print("[SUCCESS] All assigned chunk replicas acknowledged.")

        if self.registry is not None:
            print(
                "[SUCCESS] Replica locations registered automatically."
            )

        return plan

    # --------------------------------------------------
    # AUTOMATIC MEMBERSHIP HANDLING
    # --------------------------------------------------

    def register_membership_handler(
        self,
        membership,
        file_id,
        replication_factor=2
    ):
        """
        Register automatic storage distribution and cleanup.

        A new peer receives a manifest and selected chunks.
        A departing peer has its chunk locations removed.
        Missing replicas are automatically restored.
        """

        if self.registry is None:
            raise DistributionError(
                "A chunk location registry is required"
            )

        if not callable(
            getattr(membership, "register_join_handler", None)
        ):
            raise DistributionError(
                "Membership manager does not support join handlers"
            )

        if not callable(
            getattr(membership, "register_leave_handler", None)
        ):
            raise DistributionError(
                "Membership manager does not support leave handlers"
            )

        def handle_new_peer(peer):

            print(
                f"\n[AUTOMATIC DISTRIBUTION TRIGGERED] "
                f"{peer.name} at {peer.host}:{peer.port}"
            )

            try:
                assigned_chunks = self.add_peer(
                    file_id=file_id,
                    joining_peer_id=peer.peer_id,
                    joining_peer_address=(peer.host, peer.port)
                )

                print(
                    f"[AUTOMATIC DISTRIBUTION COMPLETE] "
                    f"{peer.name}: chunks {assigned_chunks}"
                )

            except Exception as error:
                print(
                    f"[AUTOMATIC DISTRIBUTION FAILED] "
                    f"{peer.name}: {error}"
                )

        def handle_peer_leave(peer):

            print(
                f"\n[PEER STORAGE CLEANUP] "
                f"{peer.name} at {peer.host}:{peer.port}"
            )

            try:
                # Remove the actual 16-byte membership ID.
                self.registry.remove_peer(peer.peer_id)

                # Initial distribution may have registered short
                # placement IDs such as "A" or "B", padded to 16 bytes.
                # Also remove the corresponding name-based ID.
                if isinstance(peer.name, str) and peer.name:

                    try:
                        name_peer_id = self._registry_peer_id(
                            peer.name
                        )

                        if name_peer_id != peer.peer_id:
                            self.registry.remove_peer(name_peer_id)

                    except DistributionError:
                        pass

                print(
                    f"[PEER STORAGE CLEANUP COMPLETE] "
                    f"{peer.name}"
                )

            except Exception as error:
                print(
                    f"[PEER STORAGE CLEANUP FAILED] "
                    f"{peer.name}: {error}"
                )
                return

            # Recover missing replicas after removing the departed peer.
            try:
                print(
                    f"\n[AUTOMATIC RECOVERY TRIGGERED] "
                    f"Restoring replicas after {peer.name} left."
                )

                self.restore_replication(
                    file_id=file_id,
                    membership=membership,
                    replication_factor=replication_factor
                )

            except Exception as error:
                print(
                    f"[AUTOMATIC RECOVERY FAILED] {error}"
                )

        membership.register_join_handler(handle_new_peer)
        membership.register_leave_handler(handle_peer_leave)

        print(
            f"[AUTO-DISTRIBUTION ENABLED] "
            f"File ID: {file_id}"
        )

        print("[AUTO-LEAVE-CLEANUP ENABLED]")
        print("[AUTO-REPLICATION-RECOVERY ENABLED]")

        return handle_new_peer

    # --------------------------------------------------
    # AUTOMATIC REPLICA RECOVERY
    # --------------------------------------------------

    def restore_replication(
        self,
        file_id,
        membership,
        replication_factor=2
    ):
        """
        Restore missing chunk replicas after a peer leaves.

        The owner's FileManager supplies the original chunks.
        Replacement peers are selected from currently active peers.

        A replica is registered only after its complete transfer
        has been acknowledged.
        """

        if self.registry is None:
            raise DistributionError(
                "A chunk location registry is required"
            )

        if (
            not isinstance(replication_factor, int)
            or isinstance(replication_factor, bool)
            or replication_factor < 1
        ):
            raise DistributionError(
                "Replication factor must be a positive integer"
            )

        if not callable(getattr(membership, "get_peers", None)):
            raise DistributionError(
                "Membership manager does not support get_peers()"
            )

        # Only one recovery operation should modify placement at a time.
        with self._recovery_lock:

            manifest = self.file_manager.get_manifest(file_id)
            chunk_count = manifest["chunk_count"]

            active_peers = membership.get_peers()

            print("\n[RE-REPLICATION STARTED]")
            print(f"[FILE] {manifest['filename']}")
            print(f"[ACTIVE PEERS] {len(active_peers)}")
            print(
                f"[TARGET REPLICATION] {replication_factor}"
            )

            restored = []
            unrecoverable = []

            for chunk_index in range(chunk_count):

                locations = self.registry.get_locations(
                    file_id,
                    chunk_index
                )

                # Compare actual storage addresses. This also avoids
                # counting the same peer twice if it has different
                # registry IDs from initial and dynamic distribution.
                existing_addresses = {
                    tuple(item["address"])
                    for item in locations
                }

                existing_ids = {
                    item["peer_id"]
                    for item in locations
                }

                missing = (
                    replication_factor - len(existing_addresses)
                )

                if missing <= 0:
                    continue

                print(
                    f"\n[UNDER-REPLICATED] Chunk {chunk_index}: "
                    f"{len(existing_addresses)}/{replication_factor}"
                )

                replacements = 0

                for peer in active_peers:

                    if replacements >= missing:
                        break

                    address = (peer.host, peer.port)

                    # Never assign the same chunk twice to one address.
                    if address in existing_addresses:
                        continue

                    if peer.peer_id in existing_ids:
                        continue

                    try:
                        print(
                            f"[REPLICA RECOVERY] Sending chunk "
                            f"{chunk_index} to {peer.name} "
                            f"at {address}"
                        )

                        # The owner supplies the original chunk.
                        self._send_chunk(
                            file_id,
                            chunk_index,
                            address
                        )

                        # Update registry only after successful transfer.
                        self.registry.register_chunk(
                            file_id=file_id,
                            chunk_index=chunk_index,
                            peer_id=peer.peer_id,
                            address=address
                        )

                        existing_addresses.add(address)
                        existing_ids.add(peer.peer_id)

                        replacements += 1
                        restored.append(chunk_index)

                        print(
                            f"[REPLICA RESTORED] "
                            f"Chunk {chunk_index} -> {peer.name}"
                        )

                    except Exception as error:
                        print(
                            f"[REPLICA RECOVERY FAILED] "
                            f"Chunk {chunk_index}, "
                            f"peer {peer.name}: {error}"
                        )

                final_locations = self.registry.get_locations(
                    file_id,
                    chunk_index
                )

                final_addresses = {
                    tuple(item["address"])
                    for item in final_locations
                }

                if len(final_addresses) < replication_factor:
                    unrecoverable.append(chunk_index)

                    print(
                        f"[WARNING] Chunk {chunk_index} still has "
                        f"only {len(final_addresses)} replica(s)."
                    )

            print("\n[RE-REPLICATION COMPLETE]")
            print(f"[RESTORED CHUNKS] {restored}")
            print(f"[UNRECOVERABLE CHUNKS] {unrecoverable}")

            return {
                "restored": restored,
                "unrecoverable": unrecoverable
            }

    # --------------------------------------------------
    # NEW PEER DISTRIBUTION
    # --------------------------------------------------

    def add_peer(
        self,
        file_id,
        joining_peer_id,
        joining_peer_address
    ):
        """
        Add a newly joined peer as an additional chunk replica.

        The joining peer receives:
            1. The file manifest.
            2. A balanced selection of existing chunks.

        Existing replicas are never deleted.

        joining_peer_id must be the actual 16-byte UDP peer ID.
        """

        if self.registry is None:
            raise DistributionError(
                "A chunk location registry is required"
            )

        if (
            not isinstance(joining_peer_id, bytes)
            or len(joining_peer_id) != 16
        ):
            raise DistributionError(
                "Joining peer ID must contain exactly 16 bytes"
            )

        if (
            not isinstance(joining_peer_address, (tuple, list))
            or len(joining_peer_address) != 2
        ):
            raise DistributionError(
                "Invalid joining peer address"
            )

        address = (
            str(joining_peer_address[0]),
            int(joining_peer_address[1])
        )

        manifest = self.file_manager.get_manifest(file_id)
        chunk_count = manifest["chunk_count"]

        if chunk_count == 0:
            raise DistributionError(
                "Cannot distribute an empty file"
            )

        print("\n[NEW PEER JOINING STORAGE]")
        print(f"Peer ID: {joining_peer_id.hex()}")
        print(f"Address: {address}")

        # Collect existing storage peers.
        existing_peer_ids = set()
        chunk_locations = {}

        for chunk_index in range(chunk_count):

            locations = self.registry.get_locations(
                file_id,
                chunk_index
            )

            chunk_locations[chunk_index] = locations

            for item in locations:
                existing_peer_ids.add(item["peer_id"])

        # A joining peer should not be registered already.
        if joining_peer_id in existing_peer_ids:
            raise DistributionError(
                "Joining peer already stores chunks for this file"
            )

        if not existing_peer_ids:
            raise DistributionError(
                "No existing chunk replicas were found"
            )

        # Assign approximately an equal share of the file's chunks
        # to the new peer, based on the existing peer count.
        target_count = max(
            1,
            math.ceil(
                chunk_count / (len(existing_peer_ids) + 1)
            )
        )

        # Prefer chunks with the fewest existing replicas.
        candidates = sorted(
            range(chunk_count),
            key=lambda index: (
                len(chunk_locations[index]),
                index
            )
        )

        selected_chunks = candidates[:target_count]

        print(f"[EXISTING STORAGE PEERS] {len(existing_peer_ids)}")
        print(f"[NEW PEER CHUNK TARGET] {target_count}")
        print(f"[ASSIGNED CHUNKS] {selected_chunks}")

        # Step 1: Send manifest.
        self._send_manifest(
            manifest,
            address
        )

        # Step 2: Send selected chunks and register each
        # only after its complete transfer is acknowledged.
        successfully_added = []

        for chunk_index in selected_chunks:

            self._send_chunk(
                file_id,
                chunk_index,
                address
            )

            self.registry.register_chunk(
                file_id=file_id,
                chunk_index=chunk_index,
                peer_id=joining_peer_id,
                address=address
            )

            successfully_added.append(chunk_index)

            print(
                f"[NEW REPLICA REGISTERED] "
                f"Chunk {chunk_index} -> {address}"
            )

        print("\n[NEW PEER STORAGE COMPLETE]")
        print(
            f"[SUCCESS] Peer received "
            f"{len(successfully_added)} chunks."
        )

        return successfully_added
