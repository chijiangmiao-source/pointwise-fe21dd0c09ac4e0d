#!/usr/bin/env python3
"""Small subprocess helper used by scanpack's crash/concurrency tests.

Modes:
  publish_hold DIR RUN_ID SEED PAGE_COUNT
      Publish deterministic pages, print {"version": N}, then stay alive so
      a test can SIGKILL the control process after the result was returned.
  publish_once DIR RUN_ID SEED PAGE_COUNT
      Publish and exit.
  drop_once DIR RUN_ID
      Drop a run and exit.
  reopen_compact DIR
      Reopen an archive in a fresh process, compact, print usage/reclaimed.
  reopen_reader DIR RUN_ID
      Open the current run, read page zero, print its SHA-256 and version.
  reader_hold DIR RUN_ID READY_FILE
      Open a pinned reader.  Speak JSON-lines requests on stdin:
          {"op": "read", "index": 0}
          {"op": "close"}
      Responses are JSON-lines on stdout.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import scanpack  # noqa: E402


def deterministic_pages(seed: int, count: int) -> list[bytes]:
    return [bytes([(seed + page_index) & 0xFF]) * scanpack.PAGE_SIZE
            for page_index in range(count)]


def emit(payload: dict) -> None:
    sys.stdout.write(json.dumps(payload, sort_keys=True) + "\n")
    sys.stdout.flush()


def mode_publish_hold(args: list[str]) -> int:
    directory, run_id, seed_text, count_text = args[0:4]
    pages = deterministic_pages(int(seed_text), int(count_text))
    writer = scanpack.open_writer(directory)
    version = writer.publish(run_id, pages)
    emit({"ok": True, "version": version, "pid": os.getpid()})
    while True:
        time.sleep(0.1)


def mode_publish_once(args: list[str]) -> int:
    directory, run_id, seed_text, count_text = args[0:4]
    pages = deterministic_pages(int(seed_text), int(count_text))
    writer = scanpack.open_writer(directory)
    version = writer.publish(run_id, pages)
    emit({"ok": True, "version": version})
    return 0


def mode_drop_once(args: list[str]) -> int:
    directory, run_id = args[0:2]
    writer = scanpack.open_writer(directory)
    writer.drop(run_id)
    emit({"ok": True})
    return 0


def mode_reopen_compact(args: list[str]) -> int:
    directory = args[0]
    writer = scanpack.open_writer(directory)
    reclaimed = writer.compact()
    emit({"ok": True, "reclaimed": reclaimed, "usage": writer.usage()})
    return 0


def mode_reopen_reader(args: list[str]) -> int:
    directory, run_id = args[0:2]
    reader = scanpack.open_reader(directory, run_id)
    try:
        page = reader.read(0)
        emit({
            "ok": True,
            "version": reader.version,
            "page_count": reader.page_count,
            "sha256": hashlib.sha256(page).hexdigest(),
            "length": len(page),
        })
    finally:
        reader.close()
    return 0


def mode_reader_hold(args: list[str]) -> int:
    directory, run_id, ready_path = args[0:3]
    reader = scanpack.open_reader(directory, run_id)
    ready = Path(ready_path)
    ready.write_text(json.dumps({
        "ok": True,
        "pid": os.getpid(),
        "version": reader.version,
        "page_count": reader.page_count,
    }), encoding="utf-8")

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        request = json.loads(line)
        operation = request.get("op")
        if operation == "read":
            index = int(request["index"])
            page = reader.read(index)
            emit({
                "ok": True,
                "index": index,
                "length": len(page),
                "sha256": hashlib.sha256(page).hexdigest(),
            })
        elif operation == "close":
            reader.close()
            emit({"ok": True, "closed": True})
            return 0
        else:
            emit({"ok": False, "error": f"unknown op {operation!r}"})
    return 0


def main() -> int:
    if len(sys.argv) < 2:
        print("missing mode", file=sys.stderr)
        return 2
    mode = sys.argv[1]
    args = sys.argv[2:]
    try:
        if mode == "publish_hold":
            return mode_publish_hold(args)
        if mode == "publish_once":
            return mode_publish_once(args)
        if mode == "drop_once":
            return mode_drop_once(args)
        if mode == "reopen_compact":
            return mode_reopen_compact(args)
        if mode == "reopen_reader":
            return mode_reopen_reader(args)
        if mode == "reader_hold":
            return mode_reader_hold(args)
        print(f"unknown mode {mode!r}", file=sys.stderr)
        return 2
    except Exception as exc:  # Report worker failures to the test harness.
        emit({"ok": False, "error": f"{type(exc).__name__}: {exc}"})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
