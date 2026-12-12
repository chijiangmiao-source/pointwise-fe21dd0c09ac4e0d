#!/usr/bin/env python3
"""End-to-end scanpack demonstration.

The script deliberately exercises the hard requirements:

1. 64 current batches, each with 64 pages drawn from only 64 fixed pages.
2. Replacement/drop/compaction while a cross-process reader is open.
3. SIGKILL of the control process after a publish result was returned, then
   reopening the same directory from fresh processes.
4. A threaded publish/read/compact workload.

It exits non-zero if any invariant fails.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import scanpack  # noqa: E402

WORKER = ROOT / "tests" / "scanpack_worker.py"
PAGE = scanpack.PAGE_SIZE


def fixed_page(seed: int) -> bytes:
    return bytes([seed & 0xFF]) * PAGE


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def worker_json(*args: object, timeout: float = 60.0) -> dict[str, Any]:
    result = subprocess.run(
        [sys.executable, "-B", str(WORKER), *[str(arg) for arg in args]],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"worker {args!r} failed ({result.returncode}):\n"
            f"stdout={result.stdout}\nstderr={result.stderr}"
        )
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"worker {args!r} returned no JSON: {result.stderr}")
    response = json.loads(lines[-1])
    if not response.get("ok"):
        raise RuntimeError(f"worker {args!r} error: {response}")
    return response


def start_reader(archive: Path, run_id: str, ready_path: Path) -> subprocess.Popen:
    ready_path.unlink(missing_ok=True)
    process = subprocess.Popen(
        [
            sys.executable,
            "-B",
            str(WORKER),
            "reader_hold",
            str(archive),
            run_id,
            str(ready_path),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not ready_path.exists():
        if process.poll() is not None:
            stderr = process.stderr.read() if process.stderr else ""
            raise RuntimeError(f"reader worker exited early: {stderr}")
        time.sleep(0.01)
    if not ready_path.exists():
        process.kill()
        raise RuntimeError("reader worker did not become ready")
    return process


def reader_read(process: subprocess.Popen, index: int) -> dict[str, Any]:
    assert process.stdin is not None and process.stdout is not None
    process.stdin.write(json.dumps({"op": "read", "index": index}) + "\n")
    process.stdin.flush()
    line = process.stdout.readline()
    if not line:
        stderr = process.stderr.read() if process.stderr else ""
        raise RuntimeError(f"reader worker lost stdout: {stderr}")
    response = json.loads(line)
    if not response.get("ok"):
        raise RuntimeError(f"reader read failed: {response}")
    return response


def reader_close(process: subprocess.Popen) -> None:
    assert process.stdin is not None and process.stdout is not None
    process.stdin.write(json.dumps({"op": "close"}) + "\n")
    process.stdin.flush()
    line = process.stdout.readline()
    response = json.loads(line) if line else {"ok": False}
    process.wait(timeout=10)
    if not response.get("closed"):
        raise RuntimeError(f"reader close failed: {response}")


def start_hold(*args: object) -> tuple[subprocess.Popen, dict[str, Any]]:
    process = subprocess.Popen(
        [sys.executable, "-B", str(WORKER), *[str(arg) for arg in args]],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert process.stdout is not None
    line = process.stdout.readline()
    if not line:
        stderr = process.stderr.read() if process.stderr else ""
        raise RuntimeError(f"hold worker did not start: {stderr}")
    response = json.loads(line)
    if not response.get("ok"):
        raise RuntimeError(f"hold worker failed: {response}")
    return process, response


def demonstrate_dedup_bound(root: Path) -> None:
    archive = root / "dedup"
    writer = scanpack.open_writer(archive)
    fixed = [fixed_page(seed) for seed in range(64)]

    print("[1] 64 batches x 64 pages, only 64 fixed page contents")
    for run_index in range(64):
        batch = [fixed[(run_index + i) % 64] for i in range(64)]
        version = writer.publish(f"run-{run_index:02d}", batch)
        assert version == run_index + 1

    reclaimed = writer.compact()
    usage = writer.usage()
    limit = 64 * PAGE + 131072
    print(f"    compact_reclaimed={reclaimed} bytes")
    print(f"    usage={usage} bytes; limit={limit} bytes")
    assert reclaimed == 0
    assert usage == 64 * PAGE
    assert usage <= limit

    reader = scanpack.open_reader(archive, "run-00")
    assert reader.read(0) == fixed[0]
    assert reader.read(63) == fixed[63]
    reader.close()

    for run_index in range(64):
        writer.drop(f"run-{run_index:02d}")
    reclaimed = writer.compact()
    usage = writer.usage()
    print(f"    after drop all: compact_reclaimed={reclaimed}, usage={usage}")
    assert reclaimed == 64 * PAGE
    assert usage == 0


def demonstrate_crash_and_reader_handoff(root: Path) -> None:
    archive = root / "crash-handoff"
    writer = scanpack.open_writer(archive)
    old_batch = [fixed_page(100 + i) for i in range(3)]
    old_version = writer.publish("core", old_batch)
    print("[2] Cross-process reader pinned across replace, SIGKILL, reopen, drop")

    ready = root / "reader-ready.json"
    reader = start_reader(archive, "core", ready)
    try:
        for index, expected in enumerate(old_batch):
            response = reader_read(reader, index)
            assert response["sha256"] == sha256(expected)

        control, published = start_hold(
            "publish_hold", archive, "core", 200, 2
        )
        new_version = int(published["version"])
        assert new_version > old_version
        print(f"    control returned publish version {new_version}; sending SIGKILL")
        control.kill()
        control.wait(timeout=10)
        assert control.returncode != 0

        reopened = worker_json("reopen_compact", archive)
        print(
            f"    fresh process compact: reclaimed={reopened['reclaimed']}, "
            f"usage={reopened['usage']}"
        )
        assert reopened["usage"] == 5 * PAGE
        assert reopened["reclaimed"] == 0

        for index, expected in enumerate(old_batch):
            response = reader_read(reader, index)
            assert response["sha256"] == sha256(expected)
        print("    reader still reads all 3 old pages after restart+compact")

        worker_json("drop_once", archive, "core")
        compacted = worker_json("reopen_compact", archive)
        print(
            f"    after drop replacement: reclaimed={compacted['reclaimed']}, "
            f"usage={compacted['usage']}"
        )
        assert compacted["reclaimed"] == 2 * PAGE
        assert compacted["usage"] == 3 * PAGE

        for index, expected in enumerate(old_batch):
            response = reader_read(reader, index)
            assert response["sha256"] == sha256(expected)
    finally:
        reader_close(reader)

    final = worker_json("reopen_compact", archive)
    print(f"    after reader close: reclaimed={final['reclaimed']}, usage={final['usage']}")
    assert final["reclaimed"] == 3 * PAGE
    assert final["usage"] == 0


def demonstrate_concurrency(root: Path) -> None:
    archive = root / "concurrent"
    writer = scanpack.open_writer(archive)
    for run_index in range(4):
        writer.publish(f"r{run_index}", [fixed_page(run_index)])

    errors: list[BaseException] = []

    def publisher(worker_id: int) -> None:
        try:
            for iteration in range(20):
                batch = [
                    fixed_page((worker_id * 10 + iteration + i) & 0xFF)
                    for i in range(2)
                ]
                writer.publish(f"r{worker_id % 4}", batch)
        except BaseException as exc:  # noqa: BLE001 - reported by demo
            errors.append(exc)

    def reader(worker_id: int) -> None:
        try:
            for _ in range(20):
                handle = scanpack.open_reader(archive, f"r{worker_id % 4}")
                try:
                    for index in range(handle.page_count):
                        assert len(handle.read(index)) == PAGE
                finally:
                    handle.close()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def compactor() -> None:
        try:
            for _ in range(30):
                writer.compact()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    print("[3] Threaded load: 4 publishers + 8 readers + 1 compactor")
    threads = [threading.Thread(target=publisher, args=(i,)) for i in range(4)]
    threads += [threading.Thread(target=reader, args=(i,)) for i in range(8)]
    threads.append(threading.Thread(target=compactor))
    start = time.monotonic()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
        assert not thread.is_alive(), "concurrent workload timed out"
    elapsed = time.monotonic() - start
    assert not errors, errors
    print(f"    workload completed in {elapsed:.2f}s with no errors")

    for run_index in range(4):
        writer.drop(f"r{run_index}")
    reclaimed = writer.compact()
    usage = writer.usage()
    print(f"    final cleanup: reclaimed={reclaimed}, usage={usage}")
    assert usage == 0


def main() -> int:
    demo_root = Path(tempfile.mkdtemp(prefix="scanpack-demo-"))
    print(f"scanpack demo archive root: {demo_root}")
    try:
        demonstrate_dedup_bound(demo_root)
        demonstrate_crash_and_reader_handoff(demo_root)
        demonstrate_concurrency(demo_root)
    except Exception as exc:
        print(f"DEMO FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print("DEMO OK: dedup, snapshot pinning, crash handoff, and concurrency verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
