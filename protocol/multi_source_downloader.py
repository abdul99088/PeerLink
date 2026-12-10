
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from protocol.messages import MessageType
from protocol.chunk_request import encode_chunk_request
from protocol.chunk_receiver import ChunkReceiver


class MultiSourceDownloader:

    def __init__(
        self,
        transport,
        file_manager,
        location_service=None
    ):
        self.transport = transport
        self.file_manager = file_manager
        self.location_service = location_service

        self.chunk_receiver = ChunkReceiver(file_manager)

        self.transport.register_handler(
            MessageType.CHUNK_DATA,
            self.chunk_receiver.handle_packet
        )

    def _chunk_is_stored(self, chunk_hash):
        try:
            self.file_manager.chunk_store.read_chunk(chunk_hash)
            return True
        except Exception:
            return False

    def _download_one_chunk(
        self,
        file_id,
        chunk_index,
        expected_hash,
        sources,
        timeout
    ):
        """Try each replica until this chunk is successfully stored."""

        for source in sources:

            address = tuple(source)

            print(
                f"[DOWNLOAD REQUEST] Chunk {chunk_index} "
                f"from {address}"
            )

            if self._chunk_is_stored(expected_hash):
                return True

            payload = encode_chunk_request(
                file_id,
                chunk_index
            )

            acknowledged = self.transport.send_reliable(
                MessageType.CHUNK_REQUEST,
                payload,
                address,
                timeout=1.0,
                max_retries=3
            )

            if not acknowledged:
                print(f"[SOURCE UNAVAILABLE] {address}")
                continue

            deadline = time.monotonic() + timeout

            while time.monotonic() < deadline:

                if self._chunk_is_stored(expected_hash):
                    print(
                        f"[DOWNLOAD COMPLETE] "
                        f"Chunk {chunk_index} from {address}"
                    )
                    return True

                time.sleep(0.1)

            print(
                f"[CHUNK TIMEOUT] Chunk {chunk_index} "
                f"from {address}"
            )

        raise RuntimeError(
            f"Could not download chunk {chunk_index} "
            f"from any available replica"
        )

    def download(
        self,
        file_id,
        chunk_sources,
        output_path,
        timeout=15.0
    ):
        """Download chunks concurrently from their assigned peers."""

        manifest = self.file_manager.get_manifest(file_id)
        chunk_count = manifest["chunk_count"]

        if set(chunk_sources) != set(range(chunk_count)):
            raise ValueError(
                "Every chunk must have at least one source"
            )

        for index, sources in chunk_sources.items():
            if not sources:
                raise ValueError(
                    f"Chunk {index} has no available sources"
                )

        print(f"\n[DOWNLOAD STARTED] {manifest['filename']}")
        print(
            f"[MULTI-SOURCE] "
            f"Downloading {chunk_count} chunks concurrently"
        )

        futures = []

        with ThreadPoolExecutor(
            max_workers=chunk_count
        ) as executor:

            for chunk_index in range(chunk_count):

                expected_hash = manifest["chunk_hashes"][chunk_index]

                future = executor.submit(
                    self._download_one_chunk,
                    file_id,
                    chunk_index,
                    expected_hash,
                    chunk_sources[chunk_index],
                    timeout
                )

                futures.append(future)

            for future in as_completed(futures):
                future.result()

        result = self.file_manager.reconstruct_file(
            file_id,
            Path(output_path)
        )

        print(f"\n[FILE DOWNLOAD COMPLETE] {result}")

        return result

    def download_from_peer(
        self,
        file_id,
        metadata_address,
        output_path,
        timeout=15.0,
        location_timeout=5.0
    ):
        """
        Automatically discover chunk locations from a metadata peer,
        then download using the existing multi-source downloader.
        """

        if self.location_service is None:
            raise RuntimeError(
                "ChunkLocationService has not been configured"
            )

        manifest = self.file_manager.get_manifest(file_id)
        chunk_count = manifest["chunk_count"]

        print("\n[LOCATION DISCOVERY] Requesting chunk locations...")

        chunk_sources = self.location_service.request_locations(
            file_id=file_id,
            chunk_count=chunk_count,
            address=metadata_address,
            timeout=location_timeout
        )

        print("[LOCATION DISCOVERY COMPLETE]")

        for chunk_index in range(chunk_count):
            sources = chunk_sources.get(chunk_index, [])

            if not sources:
                raise RuntimeError(
                    f"No storage peers found for chunk {chunk_index}"
                )

        return self.download(
            file_id=file_id,
            chunk_sources=chunk_sources,
            output_path=output_path,
            timeout=timeout
        )
