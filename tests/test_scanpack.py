"""Regression and adversarial-concurrency tests for scanpack."""

from __future__ import annotations

import contextlib
import hashlib
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

import scanpack


WORKER = Path(__file__).with_name("scanpack_worker.py")


def page(seed: int) -> bytes:
    return bytes([seed & 0xFF]) * scanpack.PAGE_SIZE


def pages(seed: int, count: int) -> list[bytes]:
    return [page(seed + index) for index in range(count)]


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class ScanpackTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="scanpack-test-")
        self.addCleanup(self._temp.cleanup)
        self.root = Path(self._temp.name)
        self.archive = self.root / "archive"

    # ------------------------------------------------------------------ helpers

    def _run_worker(self, *args: object, timeout: float = 30.0) -> dict:
        result = subprocess.run(
            [sys.executable, "-B", str(WORKER), *[str(arg) for arg in args]],
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if result.returncode != 0:
            self.fail(
                f"worker {args!r} exited {result.returncode}\n"
                f"stdout={result.stdout!r}\nstderr={result.stderr!r}"
            )
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        if not lines:
            self.fail(f"worker {args!r} produced no JSON: {result.stderr!r}")
        response = json.loads(lines[-1])
        if not response.get("ok", False):
            self.fail(f"worker {args!r} failed: {response!r} stderr={result.stderr!r}")
        return response

    def _spawn_reader(self, run_id: str, ready_name: str) -> subprocess.Popen:
        ready_path = self.root / ready_name
        with contextlib.suppress(FileNotFoundError):
            ready_path.unlink()
        process = subprocess.Popen(
            [
                sys.executable,
                "-B",
                str(WORKER),
                "reader_hold",
                str(self.archive),
                run_id,
                str(ready_path),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self.addCleanup(self._kill_process, process)

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not ready_path.exists():
            if process.poll() is not None:
                stderr = process.stderr.read() if process.stderr else ""
                self.fail(f"reader worker exited early: {stderr}")
            time.sleep(0.01)
        self.assertTrue(ready_path.exists(), "reader worker did not become ready")
        return process

    @staticmethod
    def _close_process_pipes(process: subprocess.Popen) -> None:
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                with contextlib.suppress(OSError):
                    stream.close()

    @classmethod
    def _kill_process(cls, process: subprocess.Popen) -> None:
        if process.poll() is None:
            with contextlib.suppress(OSError):
                process.kill()
            with contextlib.suppress(OSError):
                process.wait(timeout=10)
        cls._close_process_pipes(process)

    def _reader_request(self, process: subprocess.Popen, request: dict) -> dict:
        assert process.stdin is not None and process.stdout is not None
        process.stdin.write(json.dumps(request, sort_keys=True) + "\n")
        process.stdin.flush()
        line = process.stdout.readline()
        if not line:
            stderr = process.stderr.read() if process.stderr else ""
            self.fail(f"reader worker closed stdout; stderr={stderr!r}")
        response = json.loads(line)
        if not response.get("ok", False):
            self.fail(f"reader request {request!r} failed: {response!r}")
        return response

    def _reader_read(self, process: subprocess.Popen, index: int) -> dict:
        return self._reader_request(process, {"op": "read", "index": index})

    def _reader_close(self, process: subprocess.Popen) -> dict:
        response = self._reader_request(process, {"op": "close"})
        if process.stdin is not None:
            with contextlib.suppress(OSError):
                process.stdin.close()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self._kill_process(process)
            raise
        if process.stderr is not None:
            stderr = process.stderr.read()
            if stderr.strip():
                self.fail(f"reader worker stderr: {stderr}")
        if process.stdout is not None:
            with contextlib.suppress(OSError):
                process.stdout.close()
        if process.stderr is not None:
            with contextlib.suppress(OSError):
                process.stderr.close()
        return response

    def _spawn_hold_worker(self, *args: object) -> tuple[subprocess.Popen, dict]:
        process = subprocess.Popen(
            [sys.executable, "-B", str(WORKER), *[str(arg) for arg in args]],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(self._kill_process, process)
        assert process.stdout is not None
        line = process.stdout.readline()
        if not line:
            stderr = process.stderr.read() if process.stderr else ""
            self.fail(f"hold worker produced no startup response: {stderr!r}")
        response = json.loads(line)
        if not response.get("ok", False):
            self.fail(f"hold worker failed: {response!r}")
        return process, response

    # ------------------------------------------------------------------ tests

    def test_basic_publish_read_version_and_reopen(self) -> None:
        writer = scanpack.open_writer(self.archive)
        batch = pages(1, 3)
        first_version = writer.publish("core/run-1", batch)
        self.assertEqual(first_version, 1)

        reader = scanpack.open_reader(self.archive, "core/run-1")
        try:
            self.assertEqual(reader.version, 1)
            self.assertEqual(reader.page_count, 3)
            for index, expected in enumerate(batch):
                self.assertEqual(reader.read(index), expected)
        finally:
            reader.close()

        second_version = writer.publish("other-run", [page(9)])
        self.assertGreater(second_version, first_version)
        writer.close()

        reopened = scanpack.open_writer(self.archive)
        self.assertEqual(reopened.usage(), (3 + 1) * scanpack.PAGE_SIZE)
        reader = scanpack.open_reader(self.archive, "core/run-1")
        try:
            self.assertEqual(reader.read(2), batch[2])
        finally:
            reader.close()

    def test_invalid_arguments_are_value_errors_and_do_not_mutate(self) -> None:
        writer = scanpack.open_writer(self.archive)
        good = [page(1)]
        self.assertEqual(writer.publish("good", good), 1)
        usage_before = writer.usage()

        invalid_calls = [
            ("", good),
            (None, good),
            ("bad", []),
            ("bad", [page(1)] * 65),
            ("bad", [b"too-short"]),
            ("bad", [page(1), b"x" * (scanpack.PAGE_SIZE - 1)]),
            ("bad", [b"x" * (scanpack.PAGE_SIZE + 1)]),
            ("bad", page(1)),  # A single page bytes is not a page sequence.
        ]
        for run_id, batch in invalid_calls:
            with self.subTest(run_id=run_id, batch_type=type(batch).__name__):
                with self.assertRaises(ValueError):
                    writer.publish(run_id, batch)  # type: ignore[arg-type]
                self.assertEqual(writer.usage(), usage_before)

        reader = scanpack.open_reader(self.archive, "good")
        try:
            self.assertEqual(reader.read(0), good[0])
        finally:
            reader.close()

        with self.assertRaises(KeyError):
            scanpack.open_reader(self.archive, "missing")
        with self.assertRaises(ValueError):
            scanpack.open_reader(self.archive, "")

        missing_directory = self.root / "never-created"
        with self.assertRaises(KeyError):
            scanpack.open_reader(missing_directory, "missing")
        self.assertFalse(missing_directory.exists())

    def test_closed_reader_read_raises_key_error_and_close_is_idempotent(self) -> None:
        writer = scanpack.open_writer(self.archive)
        writer.publish("run", [page(1)])
        reader = scanpack.open_reader(self.archive, "run")
        reader.close()
        reader.close()
        with self.assertRaises(KeyError):
            reader.read(0)

    def test_reader_snapshot_pinned_through_replace_drop_and_compact(self) -> None:
        writer = scanpack.open_writer(self.archive)
        old_batch = pages(10, 3)
        old_version = writer.publish("batch", old_batch)

        old_reader = scanpack.open_reader(self.archive, "batch")

        new_batch = pages(20, 2)
        new_version = writer.publish("batch", new_batch)
        self.assertGreater(new_version, old_version)

        new_reader = scanpack.open_reader(self.archive, "batch")
        try:
            self.assertEqual(new_reader.read(0), new_batch[0])
            self.assertEqual(new_reader.read(1), new_batch[1])
        finally:
            new_reader.close()

        # Old reader's lease keeps all three old pages; current keeps two new.
        self.assertEqual(writer.compact(), 0)
        self.assertEqual(writer.usage(), 5 * scanpack.PAGE_SIZE)

        writer.drop("batch")
        writer.drop("batch")  # Idempotent.
        with self.assertRaises(KeyError):
            scanpack.open_reader(self.archive, "batch")

        # New snapshot reader is closed, so only its two pages are reclaimed.
        self.assertEqual(writer.compact(), 2 * scanpack.PAGE_SIZE)
        self.assertEqual(writer.usage(), 3 * scanpack.PAGE_SIZE)

        for index, expected in enumerate(old_batch):
            self.assertEqual(old_reader.read(index), expected)

        old_reader.close()
        self.assertEqual(writer.compact(), 3 * scanpack.PAGE_SIZE)
        self.assertEqual(writer.usage(), 0)
        self.assertEqual(writer.compact(), 0)

    def test_usage_includes_garbage_until_compact(self) -> None:
        writer = scanpack.open_writer(self.archive)
        writer.publish("run", pages(1, 2))
        writer.publish("run", [page(9)])
        self.assertEqual(writer.usage(), 3 * scanpack.PAGE_SIZE)
        self.assertEqual(writer.compact(), 2 * scanpack.PAGE_SIZE)
        self.assertEqual(writer.usage(), scanpack.PAGE_SIZE)

    def test_sixty_four_unique_pages_bound_and_final_zero(self) -> None:
        writer = scanpack.open_writer(self.archive)
        fixed = [page(seed) for seed in range(64)]

        for run_index in range(64):
            batch = [fixed[(run_index + page_index) % 64] for page_index in range(64)]
            writer.publish(f"run-{run_index}", batch)

        reclaimed = writer.compact()
        self.assertEqual(reclaimed, 0)
        usage = writer.usage()
        self.assertLessEqual(usage, 64 * scanpack.PAGE_SIZE + 131072)
        self.assertEqual(usage, 64 * scanpack.PAGE_SIZE)

        # Every current batch reads its ordered cyclic selection.
        for run_index in range(64):
            reader = scanpack.open_reader(self.archive, f"run-{run_index}")
            try:
                for page_index in range(64):
                    expected = fixed[(run_index + page_index) % 64]
                    self.assertEqual(reader.read(page_index), expected)
            finally:
                reader.close()

        for run_index in range(64):
            writer.drop(f"run-{run_index}")

        self.assertEqual(writer.compact(), 64 * scanpack.PAGE_SIZE)
        self.assertEqual(writer.usage(), 0)

    def test_crash_after_returned_publish_is_durable(self) -> None:
        control, response = self._spawn_hold_worker(
            "publish_hold", self.archive, "crash-run", 7, 2
        )
        version = int(response["version"])
        self.assertEqual(version, 1)

        control.kill()
        control.wait(timeout=10)
        self.assertNotEqual(control.returncode, 0)

        expected = pages(7, 2)
        writer = scanpack.open_writer(self.archive)
        reader = scanpack.open_reader(self.archive, "crash-run")
        try:
            self.assertEqual(reader.version, version)
            self.assertEqual(reader.read(0), expected[0])
            self.assertEqual(reader.read(1), expected[1])
        finally:
            reader.close()

        reopened = self._run_worker("reopen_reader", self.archive, "crash-run")
        self.assertEqual(reopened["version"], version)
        self.assertEqual(reopened["sha256"], sha256(expected[0]))

        next_version = writer.publish("after-restart", [page(1)])
        self.assertGreater(next_version, version)

    def test_reader_process_survives_control_kill_restart_drop_and_compact(self) -> None:
        writer = scanpack.open_writer(self.archive)
        old_batch = pages(100, 3)
        old_version = writer.publish("batch", old_batch)

        reader_process = self._spawn_reader("batch", "reader-ready.json")
        try:
            first = self._reader_read(reader_process, 0)
            self.assertEqual(first["sha256"], sha256(old_batch[0]))
            third = self._reader_read(reader_process, 2)
            self.assertEqual(third["sha256"], sha256(old_batch[2]))

            # A control process replaces the batch, returns the new version,
            # and is then force-killed.
            control, published = self._spawn_hold_worker(
                "publish_hold", self.archive, "batch", 200, 2
            )
            new_version = int(published["version"])
            self.assertGreater(new_version, old_version)
            control.kill()
            control.wait(timeout=10)

            # Another control process reopens and compacts with the reader alive.
            reopened = self._run_worker("reopen_compact", self.archive)
            self.assertTrue(reopened["ok"])
            self.assertEqual(reopened["usage"], 5 * scanpack.PAGE_SIZE)
            self.assertEqual(reopened["reclaimed"], 0)

            for index, expected in enumerate(old_batch):
                response = self._reader_read(reader_process, index)
                self.assertEqual(response["sha256"], sha256(expected))

            # A fresh process drops the replacement; compaction must still pin
            # the old snapshot through the cross-process reader lease.
            self.assertTrue(self._run_worker("drop_once", self.archive, "batch")["ok"])
            compacted = self._run_worker("reopen_compact", self.archive)
            self.assertEqual(compacted["reclaimed"], 2 * scanpack.PAGE_SIZE)
            self.assertEqual(compacted["usage"], 3 * scanpack.PAGE_SIZE)

            for index, expected in enumerate(old_batch):
                response = self._reader_read(reader_process, index)
                self.assertEqual(response["sha256"], sha256(expected))

            closed = self._reader_close(reader_process)
            self.assertTrue(closed["closed"])
        finally:
            self._kill_process(reader_process)

        final_compact = self._run_worker("reopen_compact", self.archive)
        self.assertEqual(final_compact["reclaimed"], 3 * scanpack.PAGE_SIZE)
        self.assertEqual(final_compact["usage"], 0)

    def test_multiple_reader_processes_and_repeated_compaction(self) -> None:
        writer = scanpack.open_writer(self.archive)
        initial = pages(5, 8)
        writer.publish("shared", initial)

        readers = [
            self._spawn_reader("shared", f"ready-{index}.json")
            for index in range(3)
        ]
        try:
            for process in readers:
                for index, expected in enumerate(initial):
                    response = self._reader_read(process, index)
                    self.assertEqual(response["sha256"], sha256(expected))

            fixed = [page(seed) for seed in range(64)]
            for round_index in range(4):
                replacement = [
                    fixed[(round_index + page_index) % 64]
                    for page_index in range(64)
                ]
                writer.publish("shared", replacement)
                writer.compact()

            for process in readers:
                for index, expected in enumerate(initial):
                    response = self._reader_read(process, index)
                    self.assertEqual(response["sha256"], sha256(expected))
        finally:
            for process in readers:
                with contextlib.suppress(Exception):
                    self._reader_close(process)

        writer.drop("shared")
        self.assertEqual(writer.compact(), 64 * scanpack.PAGE_SIZE)
        self.assertEqual(writer.usage(), 0)

    def test_threaded_publish_read_and_compact(self) -> None:
        writer = scanpack.open_writer(self.archive)
        for run_index in range(4):
            writer.publish(f"r{run_index}", [page(run_index)])

        errors: list[BaseException] = []
        stop = threading.Event()

        def publisher(worker_id: int) -> None:
            try:
                for iteration in range(15):
                    run_id = f"r{worker_id % 4}"
                    batch = [
                        page((worker_id * 10 + iteration + index) & 0xFF)
                        for index in range(2)
                    ]
                    writer.publish(run_id, batch)
            except BaseException as exc:  # captured and asserted by main thread
                errors.append(exc)

        def reader(worker_id: int) -> None:
            try:
                for _ in range(15):
                    run_id = f"r{worker_id % 4}"
                    try:
                        handle = scanpack.open_reader(self.archive, run_id)
                    except KeyError:
                        continue
                    try:
                        for index in range(handle.page_count):
                            data = handle.read(index)
                            if len(data) != scanpack.PAGE_SIZE:
                                raise AssertionError("bad page length")
                    finally:
                        handle.close()
            except BaseException as exc:
                errors.append(exc)

        def compactor() -> None:
            try:
                for _ in range(40):
                    writer.compact()
                    if stop.is_set():
                        break
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=publisher, args=(i,)) for i in range(4)]
        threads += [threading.Thread(target=reader, args=(i,)) for i in range(8)]
        compactor_thread = threading.Thread(target=compactor)
        threads.append(compactor_thread)

        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
            self.assertFalse(thread.is_alive(), "threaded workload timed out")
        stop.set()

        self.assertEqual(errors, [])

        for run_index in range(4):
            writer.drop(f"r{run_index}")
        writer.compact()
        self.assertEqual(writer.usage(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
