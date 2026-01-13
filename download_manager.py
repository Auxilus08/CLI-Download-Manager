import argparse
import concurrent.futures
import http.client
import json
import logging
import os
import queue
import socket
import sys
import threading
import time
import urllib.parse
from dataclasses import dataclass
from typing import List, Optional, Tuple

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

@dataclass
class Chunk:
    id: int
    start: int
    end: int

class RetryHandler:
    """
    Handles exponential backoff retries.
    SOLID: Single Responsibility - only retry logic.
    """
    def __init__(self, max_attempts: int = 5, initial_delay: float = 1.0):
        self.max_attempts = max_attempts
        self.initial_delay = initial_delay

    def execute(self, operation):
        delay = self.initial_delay
        for attempt in range(1, self.max_attempts + 1):
            try:
                return operation()
            except (socket.timeout, http.client.HTTPException, ConnectionResetError, OSError) as e:
                logging.warning(f"Attempt {attempt}/{self.max_attempts} failed: {e}. Retrying in {delay}s...")
                if attempt == self.max_attempts:
                    raise
                time.sleep(delay)
                delay *= 2

class ProgressTracker:
    """
    Tracks bytes downloaded and computes speed/ETA.
    SOLID: Single Responsibility - progress tracking only.
    """
    def __init__(self, total_size: int):
        self.total_size = total_size
        self.downloaded = 0
        self.lock = threading.Lock()
        self.start_time = time.time()
        self.last_time = self.start_time
        self.last_downloaded = 0

    def update(self, byte_count: int):
        with self.lock:
            self.downloaded += byte_count

    def get_status(self) -> Tuple[int, float, float, float]:
        with self.lock:
            current = self.downloaded
            now = time.time()
            total_elapsed = now - self.start_time
            avg_speed = current / total_elapsed if total_elapsed > 0 else 0.0
            interval = now - self.last_time if now > self.last_time else 1.0
            interval_bytes = current - self.last_downloaded
            curr_speed = interval_bytes / interval
            eta = (self.total_size - current) / curr_speed if curr_speed > 0 else float('inf')
            self.last_time = now
            self.last_downloaded = current
            return current, avg_speed, curr_speed, eta

def print_progress(tracker: ProgressTracker, total_size: int, shutdown_event: threading.Event):
    """Real-time ANSI progress display (single line)."""
    while not shutdown_event.is_set():
        current, _, speed, eta = tracker.get_status()
        percent = (current / total_size * 100) if total_size > 0 else 0
        bar_width = 40
        filled = int(bar_width * percent / 100)
        bar = "#" * filled + "-" * (bar_width - filled)
        mb_current = current / (1024 ** 2)
        mb_total = total_size / (1024 ** 2)
        speed_mb = speed / (1024 ** 2)
        eta_str = time.strftime("%H:%M:%S", time.gmtime(eta)) if eta < float('inf') else "???"
        status = (f"[{bar}] {percent:6.2f}% | {mb_current:8.2f}/{mb_total:.2f} MB | "
                  f"{speed_mb:6.2f} MB/s | ETA {eta_str}")
        print("\r" + status, end="", flush=True)
        time.sleep(0.5)
    print("\r" + " " * 100 + "\r", end="", flush=True)

class DownloadManager:
    """
    Main orchestrator.
    SOLID adherence noted in docstrings/comments.
    - Single Responsibility: coordinates entire download
    - Open/Closed: easy to extend (e.g., new protocols)
    - Dependency Inversion: uses RetryHandler abstraction
    """
    def __init__(self, url: str, output_path: str, max_threads: int = 8, file_hash: Optional[str] = None):
        self.url = url
        self.output_path = output_path
        self.max_threads = max_threads
        self.file_hash = file_hash
        self.retry_handler = RetryHandler()

    def _get_server_info(self) -> dict:
        parsed = urllib.parse.urlparse(self.url)
        if parsed.scheme not in ("http", "https"):
            raise ValueError("Only http/https supported")
        host = parsed.netloc
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        is_https = parsed.scheme == "https"
        headers = {"User-Agent": "DownloadManager/1.0", "Accept-Encoding": "identity"}

        redirects = 0
        while redirects < 5:
            conn_class = http.client.HTTPSConnection if is_https else http.client.HTTPConnection
            conn = conn_class(host, timeout=30)
            try:
                conn.request("HEAD", path, headers=headers)
                resp = conn.getresponse()
                if resp.status in (301, 302, 303, 307, 308):
                    location = resp.getheader("Location")
                    new_url = urllib.parse.urljoin(self.url, location)
                    parsed = urllib.parse.urlparse(new_url)
                    host = parsed.netloc
                    path = parsed.path or "/"
                    if parsed.query:
                        path += "?" + parsed.query
                    is_https = parsed.scheme == "https"
                    redirects += 1
                    continue
                if resp.status != 200:
                    raise ValueError(f"HTTP {resp.status}")
                cl = resp.getheader("Content-Length")
                if not cl:
                    raise ValueError("Missing Content-Length")
                total_size = int(cl)
                accept_ranges = resp.getheader("Accept-Ranges") == "bytes"
                return {
                    "total_size": total_size,
                    "accept_ranges": accept_ranges,
                    "host": host,
                    "path": path,
                    "is_https": is_https,
                }
            finally:
                conn.close()

    def verify_hash(self):
        """Phase 3 requirement: whole-file hash verification."""
        if not self.file_hash:
            return
        hash_type, expected = self.file_hash.split(":", 1)
        hasher = hashlib.new(hash_type)
        with open(self.output_path, "rb") as f:
            for block in iter(lambda: f.read(65536), b""):
                hasher.update(block)
        computed = hasher.hexdigest().lower()
        if computed != expected.lower():
            raise ValueError(f"Hash mismatch! Expected {expected}, got {computed}")
        logging.info("File integrity verified.")

    def download(self):
        info = self._get_server_info()
        total_size = info["total_size"]
        accept_ranges = info["accept_ranges"]
        host = info["host"]
        path = info["path"]
        is_https = info["is_https"]

        part_path = self.output_path + ".part"
        meta_path = part_path + ".meta"

        completed_chunks: set[int] = set()
        if os.path.exists(meta_path):
            try:
                with open(meta_path, "r") as f:
                    meta = json.load(f)
                    if meta.get("total_size") == total_size:
                        completed_chunks = set(meta["completed_chunks"])
            except Exception:
                logging.warning("Corrupted meta file - starting fresh")

        # Dynamic chunk calculation
        if total_size < 10 * 1024 * 1024:
            num_chunks = 1
        else:
            ideal = total_size // (10 * 1024 * 1024)
            num_chunks = min(self.max_threads, max(1, ideal))
        if not accept_ranges:
            num_chunks = 1

        # Build chunks
        chunks: List[Chunk] = []
        base_size = total_size // num_chunks
        for i in range(num_chunks):
            start = i * base_size
            end = total_size - 1 if i == num_chunks - 1 else (i + 1) * base_size - 1
            chunks.append(Chunk(i, start, end))

        missing = [c for c in chunks if c.id not in completed_chunks]
        if not missing:
            os.rename(part_path, self.output_path)
            if os.path.exists(meta_path):
                os.remove(meta_path)
            self.verify_hash()
            logging.info("Already complete")
            return

        # Open and preallocate
        flags = os.O_RDWR | os.O_CREAT
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd = os.open(part_path, flags)
        os.ftruncate(fd, total_size)

        def save_meta():
            meta = {"total_size": total_size, "completed_chunks": sorted(list(completed_chunks))}
            tmp = meta_path + ".tmp"
            with open(tmp, "w") as f:
                json.dump(meta, f)
            os.replace(tmp, meta_path)

        task_queue: queue.Queue[Chunk] = queue.Queue()
        for c in missing:
            task_queue.put(c)

        shutdown_event = threading.Event()
        progress = ProgressTracker(total_size)
        ui_thread = threading.Thread(target=print_progress, args=(progress, total_size, shutdown_event), daemon=True)
        ui_thread.start()

        completed_lock = threading.Lock()

        def worker():
            while not shutdown_event.is_set():
                try:
                    chunk = task_queue.get(timeout=1)
                except queue.Empty:
                    break

                def do_download():
                    conn_class = http.client.HTTPSConnection if is_https else http.client.HTTPConnection
                    conn = conn_class(host, timeout=30)
                    try:
                        headers = {"User-Agent": "DownloadManager/1.0", "Accept-Encoding": "identity"}
                        if accept_ranges or num_chunks > 1:  # always range when possible
                            headers["Range"] = f"bytes={chunk.start}-{chunk.end}"
                        conn.request("GET", path, headers=headers)
                        resp = conn.getresponse()
                        if resp.status not in (200, 206):
                            raise ValueError(f"Bad status {resp.status}")

                        expected = chunk.end - chunk.start + 1
                        downloaded = 0
                        buf_size = 65536
                        while downloaded < expected:
                            data = resp.read(buf_size)
                            if not data:
                                raise IOError("Premature EOF")
                            dlen = len(data)
                            os.pwrite(fd, data, chunk.start + downloaded)
                            downloaded += dlen
                            progress.update(dlen)
                        if downloaded != expected:
                            raise IOError("Incomplete chunk")
                    finally:
                        conn.close()

                try:
                    self.retry_handler.execute(do_download)
                    with completed_lock:
                        completed_chunks.add(chunk.id)
                        save_meta()
                except Exception as e:
                    logging.error(f"Chunk {chunk.id} failed permanently: {e}")
                    shutdown_event.set()
                    raise
                finally:
                    task_queue.task_done()

        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_threads) as exec:
                futures = [exec.submit(worker) for _ in range(self.max_threads)]
                concurrent.futures.wait(futures)
        except KeyboardInterrupt:
            shutdown_event.set()
            logging.info("Interrupted - saving progress for resume")
        finally:
            os.close(fd)
            ui_thread.join()

        if len(completed_chunks) == num_chunks:
            os.rename(part_path, self.output_path)
            if os.path.exists(meta_path):
                os.remove(meta_path)
            self.verify_hash()
            logging.info("Download completed")
        else:
            logging.info("Partial download saved - resume with same command")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="High-performance multi-threaded download manager")
    parser.add_argument("url", help="URL to download")
    parser.add_argument("output", nargs="?", help="Output filename (optional)")
    parser.add_argument("--threads", type=int, default=8, help="Max threads (default 8)")
    parser.add_argument("--hash", help="Verify with 'type:hash' e.g. sha256:abc123...")
    args = parser.parse_args()

    output = args.output or os.path.basename(urllib.parse.urlparse(args.url).path.lstrip("/")) or "download.file"

    dm = DownloadManager(args.url, output, args.threads, args.hash)
    try:
        dm.download()
    except Exception as exc:
        print(f"\nError: {exc}")
        sys.exit(1)

# Unit test stubs
import unittest

class TestDownloadManager(unittest.TestCase):
    def test_retry_handler(self):
        pass  # Implement mocks to test backoff

    def test_chunk_calc(self):
        pass  # Test dynamic chunk logic

    # Add more as needed