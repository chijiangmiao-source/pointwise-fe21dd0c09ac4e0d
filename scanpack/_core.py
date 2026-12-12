"""scanpack: durable, content-addressed scan-batch archive.

The public entry points are :func:`open_writer` and :func:`open_reader`.

Storage layout (all paths are inside the archive directory)::

    .scanpack.lock              Advisory lock serializing metadata changes
    state.json                  Atomic current-run map and global version counter
    objects/<ab>/<sha256>.page  Immutable, content-addressed 4096-byte pages
    versions/v<version>.json    Immutable snapshot manifest for one publish
    readers/<reader-id>.json    Persistent pin for one open reader snapshot
    tmp/                        Reserved for future/auxiliary temporary files

A reader lease is both a GC root and an ``flock`` holder.  The lease file is
removed by :meth:`Reader.close`; a reader process killed without closing also
releases the OS lock, allowing compact to reap its stale lease.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import stat
import tempfile
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

PAGE_SIZE = 4096
MAX_PAGES = 64

LOCK_FILENAME = ".scanpack.lock"
STATE_FILENAME = "state.json"
OBJECTS_DIRNAME = "objects"
VERSIONS_DIRNAME = "versions"
READERS_DIRNAME = "readers"
TMP_DIRNAME = "tmp"

_FORMAT = 1


class ScanpackError(RuntimeError):
    """Base class for internal scanpack archive errors."""


def _validate_run_id(run_id: Any) -> str:
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("run_id must be a non-empty string")
    try:
        run_id.encode("utf-8")
    except UnicodeEncodeError as exc:  # pragma: no cover - defensive
        raise ValueError("run_id must be a valid Unicode string") from exc
    return run_id


def _validate_pages(pages: Any) -> list[bytes]:
    """Validate and materialize pages before any archive mutation."""
    # A single bytes object is a page, not an iterable of pages.  Reject it
    # explicitly so iterating its integers cannot produce a confusing error.
    if isinstance(pages, (str, bytes, bytearray, memoryview)):
        raise ValueError(
            "pages must be a sequence containing 1 to 64 4096-byte pages"
        )

    try:
        iterator = iter(pages)
    except TypeError as exc:
        raise ValueError("pages must be an iterable of 1 to 64 pages") from exc

    materialized: list[bytes] = []
    for index, page in enumerate(iterator):
        if index >= MAX_PAGES:
            raise ValueError(f"a batch may contain at most {MAX_PAGES} pages")

        if isinstance(page, bytes):
            page_bytes = page
        elif isinstance(page, (bytearray, memoryview)):
            page_bytes = bytes(page)
        else:
            # Accept other contiguous buffer providers such as array('B')
            # or mmap, but reject integers/strings and unrelated objects.
            try:
                page_bytes = memoryview(page).tobytes()
            except TypeError as exc:
                raise ValueError(f"page {index} must be a 4096-byte buffer") from exc

        if len(page_bytes) != PAGE_SIZE:
            raise ValueError(
                f"page {index} has length {len(page_bytes)}; "
                f"expected exactly {PAGE_SIZE}"
            )
        materialized.append(page_bytes)

    if not materialized:
        raise ValueError("a batch must contain at least one page")
    return materialized


def _fsync_directory(path: Path | str) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_json(path: Path, value: Any) -> None:
    """Write JSON via a durable temp file and atomic rename."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            payload = json.dumps(
                value, ensure_ascii=False, separators=(",", ":"), sort_keys=True
            ).encode("utf-8")
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()
        raise


def _read_json(path: Path) -> Any:
    with path.open("rb") as handle:
        return json.load(handle)


class _Paths:
    __slots__ = (
        "root",
        "lock",
        "state",
        "objects",
        "versions",
        "readers",
        "tmp",
    )

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        self.root = Path(os.fspath(directory))
        self.lock = self.root / LOCK_FILENAME
        self.state = self.root / STATE_FILENAME
        self.objects = self.root / OBJECTS_DIRNAME
        self.versions = self.root / VERSIONS_DIRNAME
        self.readers = self.root / READERS_DIRNAME
        self.tmp = self.root / TMP_DIRNAME

    def object_path(self, digest: str) -> Path:
        return self.objects / digest[:2] / f"{digest}.page"

    def version_path(self, version_id: int) -> Path:
        return self.versions / f"v{int(version_id)}.json"


def _ensure_layout(paths: _Paths) -> None:
    paths.root.mkdir(parents=True, exist_ok=True)
    for directory in (paths.objects, paths.versions, paths.readers, paths.tmp):
        directory.mkdir(parents=True, exist_ok=True)


@contextmanager
def _archive_lock(lock_path: Path, *, shared: bool = False) -> Iterator[None]:
    """Cross-process advisory lock for metadata/GC critical sections."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        yield
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _load_state(paths: _Paths) -> dict[str, Any]:
    state = _read_json(paths.state)
    if (
        not isinstance(state, dict)
        or not isinstance(state.get("current"), dict)
        or type(state.get("next_version")) is not int
        or state["next_version"] <= 0
    ):
        raise ScanpackError(f"invalid scanpack state in {paths.state}")
    return state


def _initialize_state(paths: _Paths) -> dict[str, Any]:
    try:
        return _load_state(paths)
    except FileNotFoundError:
        state: dict[str, Any] = {
            "format": _FORMAT,
            "next_version": 1,
            "current": {},
        }
        _atomic_json(paths.state, state)
        return state


def _store_page_object(paths: _Paths, digest: str, page: bytes) -> None:
    """Store one immutable content-addressed page, durably and deduplicated."""
    final_path = paths.object_path(digest)
    if final_path.exists():
        # The archive lock serializes all writers in this library.  A same
        # digest means identical content by construction.
        return

    shard = final_path.parent
    shard.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=".obj-", suffix=".tmp", dir=shard
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(page)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, final_path)
        _fsync_directory(shard)
        # The shard directory itself may have just been created.
        if shard != paths.objects:
            _fsync_directory(paths.objects)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()
        raise


def _pread_exact(fd: int, size: int = PAGE_SIZE) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    offset = 0
    while remaining > 0:
        chunk = os.pread(fd, remaining, offset)
        if not chunk:
            break
        chunks.append(chunk)
        offset += len(chunk)
        remaining -= len(chunk)
    result = b"".join(chunks)
    if len(result) != size:
        raise ScanpackError(f"short read: expected {size} bytes, got {len(result)}")
    return result


class Reader:
    """A read-only handle pinned to one immutable published batch version."""

    def __init__(
        self,
        *,
        paths: _Paths,
        run_id: str,
        version_id: int,
        page_hashes: list[str],
        page_fds: list[int],
        lease_path: Path,
        lease_fd: int,
    ) -> None:
        self._paths = paths
        self._run_id = run_id
        self._version_id = version_id
        self._page_hashes = page_hashes
        self._page_fds = page_fds
        self._lease_path = lease_path
        self._lease_fd = lease_fd
        self._read_lock = threading.RLock()
        self._close_lock = threading.Lock()
        self._closed = False

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def version(self) -> int:
        return self._version_id

    @property
    def page_count(self) -> int:
        return len(self._page_hashes)

    def read(self, index: int) -> bytes:
        """Return page ``index`` (zero-based) from the opened snapshot."""
        with self._read_lock:
            if self._closed:
                raise KeyError(index)
            if isinstance(index, bool) or not isinstance(index, int):
                raise TypeError("page index must be an integer")
            if index < 0 or index >= len(self._page_fds):
                raise IndexError(index)
            return _pread_exact(self._page_fds[index])

    def close(self) -> None:
        """Release the snapshot pin and all page descriptors."""
        with self._close_lock:
            if self._closed:
                return

            with self._read_lock:
                self._closed = True
                page_fds = self._page_fds
                lease_path = self._lease_path
                lease_fd = self._lease_fd
                self._page_fds = []
                self._lease_fd = None

            for fd in page_fds:
                with contextlib.suppress(OSError):
                    os.close(fd)

            try:
                with _archive_lock(self._paths.lock):
                    with contextlib.suppress(FileNotFoundError):
                        os.unlink(lease_path)
                    _fsync_directory(self._paths.readers)
            finally:
                if lease_fd is not None:
                    with contextlib.suppress(OSError):
                        fcntl.flock(lease_fd, fcntl.LOCK_UN)
                    with contextlib.suppress(OSError):
                        os.close(lease_fd)

    def __enter__(self) -> "Reader":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


class Writer:
    """Open or resume a scanpack archive directory."""

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        self._paths = _Paths(directory)
        _ensure_layout(self._paths)
        with _archive_lock(self._paths.lock):
            _initialize_state(self._paths)

    @property
    def directory(self) -> str:
        return str(self._paths.root)

    def publish(self, run_id: str, pages: Any) -> int:
        """Atomically publish or replace ``run_id`` and return its version."""
        run_id = _validate_run_id(run_id)
        materialized_pages = _validate_pages(pages)

        with _archive_lock(self._paths.lock):
            state = _initialize_state(self._paths)
            version_id = int(state["next_version"])
            hashes = [
                hashlib.sha256(page).hexdigest() for page in materialized_pages
            ]

            # Durably create every shared content page before committing the
            # version manifest.  Existing identical objects are deduplicated.
            for digest, page in zip(hashes, materialized_pages):
                _store_page_object(self._paths, digest, page)

            version_document = {
                "format": _FORMAT,
                "version": version_id,
                "run_id": run_id,
                "page_size": PAGE_SIZE,
                "pages": hashes,
            }
            _atomic_json(
                self._paths.version_path(version_id), version_document
            )

            # The state replacement is the single commit point.
            state["current"][run_id] = version_id
            state["next_version"] = version_id + 1
            _atomic_json(self._paths.state, state)

        return version_id

    def drop(self, run_id: str) -> None:
        """Remove the current batch pointer.  Old pinned versions remain."""
        run_id = _validate_run_id(run_id)

        with _archive_lock(self._paths.lock):
            state = _initialize_state(self._paths)
            if run_id not in state["current"]:
                return
            del state["current"][run_id]
            _atomic_json(self._paths.state, state)

    def usage(self) -> int:
        """Return bytes currently occupied by final content-page objects."""
        total = 0
        with _archive_lock(self._paths.lock, shared=True):
            for object_path in self._paths.objects.rglob("*.page"):
                try:
                    total += object_path.stat().st_size
                except FileNotFoundError:
                    # A concurrent crash/cleanup cannot happen under the lock,
                    # but tolerate a path disappearing during traversal.
                    pass
        return total

    def compact(self) -> int:
        """Garbage-collect unreachable pages and metadata.

        Returns the number of original-page bytes removed in this call.
        Current batches and leases from still-open readers are GC roots.
        """
        paths = self._paths
        reclaimed_bytes = 0

        with _archive_lock(paths.lock):
            state = _initialize_state(paths)
            current = state["current"]

            live_hashes: set[str] = set()
            live_version_ids: set[int] = set()

            # Roots: every version currently selected by state.json.
            for run_id, version_value in current.items():
                version_id = int(version_value)
                live_version_ids.add(version_id)
                version_doc = _read_json(paths.version_path(version_id))
                if not isinstance(version_doc, dict):
                    raise ScanpackError(
                        f"invalid version document for {run_id} at v{version_id}"
                    )
                page_hashes = version_doc.get("pages")
                if not isinstance(page_hashes, list):
                    raise ScanpackError(f"version v{version_id} has no page list")
                live_hashes.update(str(digest) for digest in page_hashes)

            # Roots: persistent leases of readers which have not closed.
            for lease_path in sorted(paths.readers.glob("*.json")):
                lease_fd: int | None = None
                stale_lock_held_by_anyone = False
                try:
                    lease_fd = os.open(lease_path, os.O_RDONLY)
                    try:
                        fcntl.flock(
                            lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB
                        )
                    except BlockingIOError:
                        stale_lock_held_by_anyone = True
                    else:
                        # We acquired the lease lock: no live Reader owns it.
                        with contextlib.suppress(FileNotFoundError):
                            lease_path.unlink()
                        continue

                    lease = _read_json(lease_path)
                    if not isinstance(lease, dict):
                        raise ScanpackError(f"invalid reader lease {lease_path}")
                    version_id = int(lease["version_id"])
                    live_version_ids.add(version_id)
                    page_hashes = lease.get("pages")
                    if not isinstance(page_hashes, list):
                        raise ScanpackError(f"lease {lease_path} has no page list")
                    live_hashes.update(str(digest) for digest in page_hashes)
                except FileNotFoundError:
                    continue
                finally:
                    if lease_fd is not None:
                        with contextlib.suppress(OSError):
                            fcntl.flock(lease_fd, fcntl.LOCK_UN)
                        with contextlib.suppress(OSError):
                            os.close(lease_fd)

            # Reclaim content-addressed page objects no root references.
            affected_shards: set[Path] = set()
            for object_path in sorted(paths.objects.rglob("*.page")):
                digest = object_path.stem
                if digest in live_hashes:
                    continue
                try:
                    page_size = object_path.stat().st_size
                except FileNotFoundError:
                    continue
                try:
                    object_path.unlink()
                except FileNotFoundError:
                    continue
                reclaimed_bytes += page_size
                affected_shards.add(object_path.parent)

            # Persist unlinks in each shard directory before removing empties.
            for shard in sorted(affected_shards):
                with contextlib.suppress(OSError):
                    _fsync_directory(shard)

            # Remove now-empty shard directories.
            if paths.objects.exists():
                for shard in sorted(
                    (path for path in paths.objects.iterdir() if path.is_dir()),
                    key=lambda path: len(path.parts),
                    reverse=True,
                ):
                    with contextlib.suppress(OSError):
                        shard.rmdir()
                _fsync_directory(paths.objects)

            # Remove immutable manifests no current batch or reader needs.
            for version_path in paths.versions.glob("v*.json"):
                try:
                    version_id = int(version_path.stem[1:])
                except ValueError:
                    continue
                if version_id not in live_version_ids:
                    with contextlib.suppress(FileNotFoundError):
                        version_path.unlink()

            # Remove temp files left by killed processes.  These are not counted
            # as committed original-page bytes because no final object exists.
            for temporary_path in paths.root.rglob("*.tmp"):
                if temporary_path.is_file():
                    with contextlib.suppress(FileNotFoundError):
                        temporary_path.unlink()

            _fsync_directory(paths.objects)
            _fsync_directory(paths.versions)
            _fsync_directory(paths.readers)
            _fsync_directory(paths.root)

        return reclaimed_bytes

    def close(self) -> None:
        """No persistent writer lock is held between operations."""

    def __enter__(self) -> "Writer":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


def open_writer(directory: str | os.PathLike[str]) -> Writer:
    """Open an existing scanpack archive or create a new one."""
    return Writer(directory)


def open_reader(directory: str | os.PathLike[str], run_id: str) -> Reader:
    """Open a read-only handle to the current version of ``run_id``."""
    run_id = _validate_run_id(run_id)
    paths = _Paths(directory)

    # Do not create an archive merely because a reader asked for a missing run.
    if not paths.root.is_dir() or not paths.state.is_file():
        raise KeyError(run_id)

    with _archive_lock(paths.lock):
        try:
            state = _load_state(paths)
        except FileNotFoundError:
            raise KeyError(run_id) from None

        current = state.get("current")
        if not isinstance(current, dict) or run_id not in current:
            raise KeyError(run_id)

        version_id = int(current[run_id])
        try:
            version_doc = _read_json(paths.version_path(version_id))
        except (FileNotFoundError, json.JSONDecodeError) as exc:
            raise KeyError(run_id) from exc

        if not isinstance(version_doc, dict):
            raise KeyError(run_id)
        page_hashes = version_doc.get("pages")
        if (
            not isinstance(page_hashes, list)
            or not 1 <= len(page_hashes) <= MAX_PAGES
            or not all(isinstance(digest, str) for digest in page_hashes)
        ):
            raise ScanpackError(f"version v{version_id} is not a valid batch")

        # Open all snapshot pages before publishing the lease.  Keeping the
        # descriptors means reads remain possible even at the OS-object level.
        page_fds: list[int] = []
        try:
            for digest in page_hashes:
                object_path = paths.object_path(digest)
                fd = os.open(object_path, os.O_RDONLY)
                try:
                    info = os.fstat(fd)
                    if not stat.S_ISREG(info.st_mode) or info.st_size != PAGE_SIZE:
                        raise ScanpackError(
                            f"page object {object_path} is not a 4096-byte page"
                        )
                except BaseException:
                    os.close(fd)
                    raise
                page_fds.append(fd)
        except BaseException:
            for fd in page_fds:
                with contextlib.suppress(OSError):
                    os.close(fd)
            raise

        reader_id = uuid.uuid4().hex
        lease = {
            "format": _FORMAT,
            "reader_id": reader_id,
            "run_id": run_id,
            "version_id": version_id,
            "page_size": PAGE_SIZE,
            "pages": list(page_hashes),
        }
        lease_path = paths.readers / f"{reader_id}.json"
        try:
            _atomic_json(lease_path, lease)
            lease_fd = os.open(lease_path, os.O_RDWR)
            try:
                fcntl.flock(lease_fd, fcntl.LOCK_EX)
            except BaseException:
                os.close(lease_fd)
                raise
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                lease_path.unlink()
            for fd in page_fds:
                with contextlib.suppress(OSError):
                    os.close(fd)
            raise

        return Reader(
            paths=paths,
            run_id=run_id,
            version_id=version_id,
            page_hashes=list(page_hashes),
            page_fds=page_fds,
            lease_path=lease_path,
            lease_fd=lease_fd,
        )
