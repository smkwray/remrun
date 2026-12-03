from __future__ import annotations

import base64
import binascii
import codecs
import hashlib
import json
import math
import os
import posixpath
import shlex
import shutil
import stat
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid
import zlib
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, BinaryIO, Callable, Iterable, Iterator

from ._durable_runner import MAX_TOKEN_CHARS
from .frame import decode_file_frame, encode_file_frame
from .job_observation import JobObservation, RegistryRetirement, observation_warning
from .manifest import (
    FileEntry, Manifest, ManifestError, build_manifest, sha256_file, stat_identity,
)
from .memory_guard import (
    RESERVATION_TTL_SECONDS,
    MemoryAdmissionResult,
    MemoryGuard,
    MemoryReservation,
    parse_memory_guard,
)
from .models import Device, ProjectContext
from .runenv import local_command_env
from .state import ManifestFormatError, manifest_from_json
from .transfer_plan import entries_same

# Suppress the console window that ssh/local subprocesses would otherwise flash on Windows when
# remrun is launched from a GUI trigger. 0 (no-op) everywhere else.
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)
_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)

_RUNNER_SOURCE: str | None = None


def _best_probe_detail(details: Iterable[str]) -> str:
    """Return the most informative failure across SSH address attempts.

    Mesh owns the cell-state taxonomy. Import it only when a probe actually
    needs failure selection so the transport module remains importable while
    mesh imports the transport factory.
    """
    from .fleet.mesh import _prefer_failure

    best = None
    for detail in details:
        best = _prefer_failure(best, detail)
    return best[1] if best is not None else "no address candidates configured"

# Tiny helper-integrity probe. Unlike ``hash_file()``, this does not upload the
# full general-purpose remote runner on every observed launch/query. The remote
# Python reads the already-staged helper and returns one 64-byte digest.
_REMOTE_HELPER_SHA256_SOURCE = (
    "import hashlib,sys\n"
    "h=hashlib.sha256()\n"
    "with open(sys.argv[1],'rb') as f:\n"
    " while True:\n"
    "  b=f.read(1048576)\n"
    "  if not b: break\n"
    "  h.update(b)\n"
    "print(h.hexdigest())\n"
)


def _runner_source() -> bytes:
    global _RUNNER_SOURCE
    if _RUNNER_SOURCE is None:
        path = Path(__file__).resolve().parent / "remote" / "runner.py"
        _RUNNER_SOURCE = path.read_text(encoding="utf-8")
    return _RUNNER_SOURCE.encode("utf-8")


_RUNNER_REQUEST_SLOT = b"\n_LEGACY_REQUEST = None\n"


def _runner_program(request: dict[str, Any]) -> bytes:
    """The runner source carrying one legacy request, for ``python -`` on stdin.

    The request rides in the piped program, so the target's command line stays a
    constant ``python -`` however many patterns it holds; Windows OpenSSH may run
    that line through cmd.exe, which caps it at 8,191 characters.
    """
    source = _runner_source()
    if source.count(_RUNNER_REQUEST_SLOT) != 1:
        raise TransportError("the runner source has no single legacy request slot")
    encoded = base64.b64encode(json.dumps(request).encode("utf-8"))
    return source.replace(
        _RUNNER_REQUEST_SLOT, b"\n_LEGACY_REQUEST = '" + encoded + b"'\n"
    )


def _work_probe_result(proc: subprocess.CompletedProcess) -> dict[str, Any]:
    """Parse the runner's ``work_probe`` answer; anything incomplete raises."""
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip() or f"exit {proc.returncode}"
        raise TransportError(f"target work probe failed: {detail}")
    try:
        data = json.loads(proc.stdout.decode("utf-8", "replace"))
    except json.JSONDecodeError as exc:
        raise TransportError(f"target work probe returned invalid JSON: {exc}") from exc
    if not isinstance(data, dict) or not all(
        isinstance(data.get(key), int) and not isinstance(data.get(key), bool)
        and data[key] >= 0
        for key in ("free_bytes", "total_bytes")
    ) or data["total_bytes"] == 0 or not isinstance(data.get("exists"), bool) or not (
        data.get("git") is None or isinstance(data["git"], str)
    ):
        raise TransportError("target work probe returned no usable disk measurement")
    return data


def _work_tree_request(
    action: str, state_root: str, work_id: str, owner: str | None, unmarked: bool
) -> dict[str, Any]:
    return {
        "op": "work_tree", "action": action, "state_root": state_root,
        "work_id": work_id, "owner": owner, "unmarked": unmarked,
    }


def _work_tree_result(proc: subprocess.CompletedProcess) -> dict[str, Any]:
    """Parse the runner's ``work_tree`` answer; a failure or anything incomplete raises."""
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip() or f"exit {proc.returncode}"
        raise TransportError(f"target work tree operation failed: {detail}")
    try:
        data = json.loads(proc.stdout.decode("utf-8", "replace"))
    except json.JSONDecodeError as exc:
        raise TransportError(f"target work tree operation returned invalid JSON: {exc}") from exc
    status = data.get("status") if isinstance(data, dict) else None
    size = data.get("bytes") if isinstance(data, dict) else None
    if not (
        status in {"marked", "absent", "removed"}
        or status == "refused" and isinstance(data.get("reason"), str)
        or status in {"measured", "unmarked"} and isinstance(size, int)
        and not isinstance(size, bool) and size >= 0
    ):
        raise TransportError("target work tree operation returned no usable answer")
    return data


def _input_cache_result(proc: subprocess.CompletedProcess) -> dict[str, Any]:
    """Parse the runner's ``input_cache`` answer; a failure or anything incomplete raises."""
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip() or f"exit {proc.returncode}"
        raise TransportError(f"target input cache operation failed: {detail}")
    try:
        data = json.loads(proc.stdout.decode("utf-8", "replace"))
    except json.JSONDecodeError as exc:
        raise TransportError(f"target input cache operation returned invalid JSON: {exc}") \
            from exc
    status = data.get("status") if isinstance(data, dict) else None

    def entries(key: str) -> bool:
        items = data.get(key)
        return isinstance(items, list) and all(
            isinstance(item, dict) and isinstance(item.get("sha256"), str)
            and isinstance(item.get("bytes"), int) and not isinstance(item["bytes"], bool)
            and item["bytes"] >= 0
            and (key == "removed" or isinstance(item.get("reason"), str))
            for item in items
        )

    if not (
        status in {"missing", "corrupt"}
        or status in {"refused", "busy"} and isinstance(data.get("reason"), str)
        or status == "materialized" and isinstance(data.get("sha256"), str)
        and isinstance(data.get("bytes"), int)
        or status in {"pruned", "measured"} and all(map(entries, ("removed", "kept", "failed")))
    ):
        raise TransportError("target input cache operation returned no usable answer")
    return data


def _hash_entry_result(remote_path: str, proc: subprocess.CompletedProcess) -> FileEntry:
    """Parse the runner's ``hash_file`` answer; a failure or anything incomplete raises."""
    if proc.returncode != 0:
        raise TransportError(f"hash {remote_path} failed: {proc.stderr.decode('utf-8', 'replace')}")
    try:
        data = json.loads(proc.stdout.decode("utf-8"))
        entry = manifest_from_json({"version": 1, "files": {remote_path: {
            "kind": "file", **{key: data.get(key) for key in (
                "size", "mtime_ns", "sha256", "dev", "ino", "ctime_ns")},
        }}})[remote_path]
    except (UnicodeDecodeError, ValueError, TypeError, KeyError, AttributeError) as exc:
        raise TransportError(f"hash {remote_path} returned a malformed answer") from exc
    if not all(isinstance(value, int) and not isinstance(value, bool)
               for value in (entry.size, entry.mtime_ns)) or not isinstance(entry.sha256, str):
        raise TransportError(f"hash {remote_path} returned a malformed answer")
    return entry


def _manifest_result(proc: subprocess.CompletedProcess) -> Manifest:
    """Parse the runner's ``manifest`` answer; a failure or a malformed manifest raises."""
    if proc.returncode != 0:
        raise TransportError(f"remote manifest failed: {proc.stderr.decode('utf-8', 'replace')}")
    try:
        return manifest_from_json(json.loads(proc.stdout.decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError, ManifestFormatError) as exc:
        raise TransportError(f"remote manifest is malformed: {exc}") from exc


def _nonregular_result(proc: subprocess.CompletedProcess) -> list[str]:
    """Parse the runner's ``nonregular`` answer; anything else raises."""
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip() or f"exit {proc.returncode}"
        raise TransportError(f"target output scan failed: {detail}")
    try:
        data = json.loads(proc.stdout.decode("utf-8", "replace"))
    except json.JSONDecodeError as exc:
        raise TransportError(f"target output scan returned invalid JSON: {exc}") from exc
    paths = data.get("paths") if isinstance(data, dict) else None
    if not isinstance(paths, list) or not all(isinstance(path, str) and path for path in paths):
        raise TransportError("target output scan returned no usable answer")
    return paths


_PATH_EXISTS = "__REMRUN_EXISTS__"
_PATH_ABSENT = "__REMRUN_ABSENT__"
# Absent only when the OS says so (ENOENT, ENOTDIR); a path it cannot inspect, such as
# one under a directory this user may not search, fails the probe instead.
# With a second argument ``dir``, only a directory counts as present.
_PATH_NOT_DIRECTORY = "__REMRUN_NOT_DIRECTORY__"
_PATH_EXISTS_PROG = (
    "import errno,os,stat,sys\n"
    "try:\n"
    " info=os.stat(sys.argv[1])\n"
    "except OSError as e:\n"
    " if e.errno not in (errno.ENOENT,errno.ENOTDIR):raise\n"
    f" print({_PATH_ABSENT!r})\n"
    "else:\n"
    f" print({_PATH_NOT_DIRECTORY!r} if sys.argv[2:]==['dir'] and not stat.S_ISDIR(info.st_mode)"
    f" else {_PATH_EXISTS!r})\n"
)


def _path_exists_result(remote_path: str, proc: subprocess.CompletedProcess) -> bool:
    """Parse an existence probe. Only one clear answer from the target counts: a
    connection or inspection failure, or contradictory answers, raise, so a target that
    cannot answer never reads as a missing path."""
    answer = proc.stdout.decode("utf-8", "replace").split() if proc.returncode == 0 else []
    markers = [token for token in answer
               if token in (_PATH_EXISTS, _PATH_ABSENT, _PATH_NOT_DIRECTORY)]
    if len(markers) == 1:
        return markers[0] == _PATH_EXISTS
    detail = proc.stderr.decode("utf-8", "replace").strip() or (
        "contradictory answers" if markers else "no answer"
    )
    what = "ssh connection failed" if proc.returncode == 255 else "existence check failed"
    raise TransportError(f"{what} (exit {proc.returncode}) checking {remote_path}: {detail}")


@dataclass(frozen=True)
class ExecResult:
    exit_code: int
    stdout: str
    stderr: str
    telemetry: dict | None = None
    memory_guard: dict | None = None
    memory_reservation: MemoryReservation | None = None


@dataclass(frozen=True)
class TelemetryRequest:
    """Opt-in normalized telemetry request for a workload-aware run.

    The existing ``telemetry: bool`` parameter remains the legacy profile
    sampler.  This orthogonal marker selects version-1 detailed telemetry
    without making the fixed 200 ms sampling interval a public tuning knob.
    """

    schema: int = 1

    def __post_init__(self) -> None:
        if isinstance(self.schema, bool) or self.schema != 1:
            raise ValueError("telemetry request schema must be 1")


def finalize_durable_result(
    payload: dict[str, object], execution: dict[str, object]
) -> ExecResult:
    """Validate and decode one complete target-side durable result."""
    if not isinstance(payload, dict) or not isinstance(payload.get("status"), dict):
        raise TransportError("durable result payload is malformed")
    status = payload["status"]
    if status.get("state") != "complete":
        raise TransportError("durable result is not complete")
    code = status.get("wrapper_exit_code")
    if isinstance(code, bool) or not isinstance(code, int):
        raise TransportError("durable result omitted the wrapper exit code")
    try:
        stdout = base64.b64decode(str(payload["stdout_b64"]), validate=True).decode(
            "utf-8", "replace"
        )
        stderr = base64.b64decode(str(payload["stderr_b64"]), validate=True).decode(
            "utf-8", "replace"
        )
    except (KeyError, ValueError, binascii.Error) as exc:
        raise TransportError("durable result logs are malformed") from exc

    telemetry_kind = execution.get("telemetry")
    telemetry = None
    if telemetry_kind in {"legacy", "detailed"}:
        stderr, telemetry = _extract_telemetry(stderr)
        if telemetry_kind == "detailed" and telemetry is None:
            telemetry = _unavailable_detailed_telemetry(
                str(execution.get("platform") or "unknown"),
                "durable telemetry helper emitted no result",
            )

    marker = execution.get("batch_marker")
    if isinstance(marker, str) and marker and marker in stderr:
        raise CommandNotStartedError(_WINDOWS_BATCH_UNSUPPORTED)
    marker = execution.get("powershell_language_marker")
    if isinstance(marker, str) and marker and marker in stderr:
        raise CommandNotStartedError(_WINDOWS_POWERSHELL_COMMAND_UNSUPPORTED)
    marker = execution.get("command_not_found_marker")
    if isinstance(marker, str) and marker and marker in stderr:
        raise CommandNotStartedError(_WINDOWS_COMMAND_NOT_FOUND)

    guard_token = execution.get("guard_token")
    if isinstance(guard_token, str) and guard_token:
        raw = execution.get("memory_reservation")
        if not isinstance(raw, dict):
            raise TransportError("durable guard metadata is missing")
        try:
            reservation = MemoryReservation.from_payload({"lease": raw})
        except (TypeError, ValueError) as exc:
            raise TransportError("durable guard metadata is malformed") from exc
        return _finalize_guarded_result(
            helper_exit_code=code,
            stdout=stdout,
            stderr=stderr,
            token=guard_token,
            reservation=reservation,
            telemetry=telemetry,
            platform_name=str(execution.get("platform") or "target"),
        )
    return ExecResult(code, stdout, stderr, telemetry)


# Sink for live remote output. `exec(on_stdout=...)` calls it with each decoded chunk
# as it arrives so the caller can tee to a log; the full text is still returned in
# ExecResult, so nothing downstream has to change.
StreamSink = Callable[[str], None]

_SMALL_FILE_MISSING = "__REMRUN_SMALL_FILE_MISSING__"
_SMALL_FILE_OVERSIZE = "__REMRUN_SMALL_FILE_OVERSIZE__"


def _validate_small_file_limit(max_bytes: int) -> int:
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0:
        raise ValueError("max_bytes must be a non-negative integer")
    return max_bytes


def _small_file_remote_error(
    remote_path: str,
    max_bytes: int,
    returncode: int,
    stderr: bytes,
) -> TransportError:
    detail = stderr.decode("utf-8", "replace").strip()
    if returncode == 44 or _SMALL_FILE_MISSING in detail:
        return TransportError(f"small file missing: {remote_path}")
    if returncode == 45 or _SMALL_FILE_OVERSIZE in detail:
        return TransportError(
            f"small file exceeds {max_bytes} byte limit: {remote_path}"
        )
    return TransportError(
        f"read small file {remote_path} failed: {detail or f'exit {returncode}'}"
    )


def _verified_input_receipt(
    proc: subprocess.CompletedProcess, copied: int, local_sha256: str,
    remote_path: str,
) -> dict[str, Any]:
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip()
        if proc.returncode == 47 or _INPUT_IDENTITY_MISMATCH in detail:
            raise MaterializationIdentityError(
                f"materialized input disagrees with its frozen identity: {remote_path}"
            )
        raise TransportError(
            f"materialize {remote_path} failed (exit {proc.returncode}): {detail}"
        )
    try:
        receipt = json.loads(proc.stdout.decode("utf-8", "strict"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TransportError(f"materialize {remote_path} returned invalid receipt") from exc
    expected = {
        "schema": "verified-input-v1", "route": "stream", "bytes": copied,
        "sha256": "sha256:" + local_sha256,
    }
    if receipt != expected:
        raise TransportError(f"materialize {remote_path} receipt disagrees with streamed bytes")
    return receipt


def _shared_input_receipt(
    proc: subprocess.CompletedProcess, remote_path: str, expected_bytes: int,
    expected_sha256: str,
) -> dict[str, Any]:
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip()
        raise TransportError(
            f"shared-view materialize {remote_path} failed: "
            f"{detail or f'exit {proc.returncode}'}"
        )
    try:
        receipt = json.loads(proc.stdout.decode("utf-8", "strict"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TransportError(f"shared-view materialize {remote_path} returned invalid receipt") \
            from exc
    expected = {
        "schema": "verified-input-v1", "route": "shared-view",
        "bytes": expected_bytes, "sha256": "sha256:" + expected_sha256,
    }
    if receipt != expected:
        raise TransportError(
            f"shared-view materialize {remote_path} receipt disagrees with frozen identity"
        )
    return receipt


def _stream_spawn_kwargs() -> dict[str, object]:
    """Spawn streamed commands in a group remrun can terminate as one unit."""
    if os.name == "posix":
        return {"creationflags": _NO_WINDOW, "start_new_session": True}
    return {"creationflags": _NO_WINDOW | _NEW_PROCESS_GROUP}


def _kill_stream_process(proc: subprocess.Popen, *, process_group: bool) -> None:
    """Best-effort bounded termination, including inherited-pipe descendants.

    Known and accepted limit: a descendant that puts ITSELF in a new session/process
    group (``setsid``, ``start_new_session=True``) leaves this group and survives. That
    is not fixable here — and for the SSH backends the real work runs on another machine
    anyway, where no local signal reaches it. What IS guaranteed is that such an escapee
    cannot hold the call open: the post-kill drain is bounded, so ``_stream_process``
    still returns/raises near its deadline even while an escaped process holds a pipe
    (verified: an escaped, SIGTERM-ignoring grandchild still returned in 0.40s against a
    0.3s deadline). Bounded return is the property callers depend on; universal descendant
    reaping is not claimed.

    On Windows, ``taskkill /T`` can only discover the process tree while the root
    PID still exists. If that leader has already exited, descendants may survive;
    the bounded post-kill drain still preserves the timeout contract.
    """
    if process_group and os.name == "posix":
        try:
            os.killpg(proc.pid, signal.SIGKILL)
            return
        except OSError:
            pass
    if proc.poll() is not None:
        return
    if process_group and os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=0.2,
                creationflags=_NO_WINDOW,
            )
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
            pass
    if proc.poll() is None:
        try:
            proc.kill()
        except OSError:
            pass


def _stream_process(
    proc: subprocess.Popen,
    on_stdout: StreamSink | None,
    timeout: float | None,
    *,
    process_group: bool = False,
) -> tuple[int, str, str]:
    """Drain a running process's stdout/stderr concurrently, returning both in full.

    ``subprocess.run(capture_output=True)`` blocks until exit, so nothing could be
    written to the run log until the command finished — a multi-hour run looked
    byte-for-byte identical to a hang, and agents either waited on nothing or killed
    healthy runs. Reading both pipes here lets stdout reach the log as it is produced.

    The streams stay SEPARATE (no ``stderr=STDOUT`` merge): the telemetry samplers
    round-trip a ``__REMRUN_TELEMETRY__`` sentinel through stderr, and merging would
    interleave it into stdout and corrupt both the parse and the command's real output.
    Dedicated readers keep both pipes draining while the caller independently enforces
    one deadline measured from entry. Incremental decoders preserve UTF-8 characters
    split across arbitrary pipe reads.
    """
    started = time.monotonic()
    deadline = started + timeout if timeout is not None else None
    chunks: list[str] = []
    err_chunks: list[str] = []
    reader_errors: list[BaseException] = []
    error_lock = threading.Lock()

    def record_reader_error(exc: BaseException) -> None:
        with error_lock:
            reader_errors.append(exc)

    def drain(pipe, target: list[str], sink: StreamSink | None = None) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        live_sink = sink
        read = getattr(pipe, "read1", pipe.read)
        try:
            while True:
                block = read(65536)
                if not block:
                    break
                text = decoder.decode(block)
                if text:
                    target.append(text)
                    if live_sink is not None:
                        try:
                            live_sink(text)
                        except BaseException as exc:  # preserve failure, keep draining
                            record_reader_error(exc)
                            live_sink = None
            tail = decoder.decode(b"", final=True)
            if tail:
                target.append(tail)
                if live_sink is not None:
                    try:
                        live_sink(tail)
                    except BaseException as exc:
                        record_reader_error(exc)
        except BaseException as exc:
            record_reader_error(exc)
            _kill_stream_process(proc, process_group=process_group)

    out_thread = threading.Thread(
        target=drain,
        args=(proc.stdout, chunks, on_stdout),
        name="remrun-stdout-reader",
        daemon=True,
    )
    err_thread = threading.Thread(
        target=drain,
        args=(proc.stderr, err_chunks),
        name="remrun-stderr-reader",
        daemon=True,
    )
    readers = ((out_thread, proc.stdout), (err_thread, proc.stderr))
    out_thread.start()
    err_thread.start()

    timed_out = False
    try:
        if deadline is None:
            proc.wait()
        else:
            proc.wait(timeout=max(0.0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        timed_out = True

    # A direct child can exit while a descendant keeps an inherited pipe open. Pipe
    # draining therefore shares the command deadline instead of starting an unbounded
    # second wait after proc.wait() succeeds.
    if not timed_out:
        for thread, _pipe in readers:
            if deadline is None:
                thread.join()
            else:
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
        timed_out = deadline is not None and any(thread.is_alive() for thread, _ in readers)

    if timed_out:
        _kill_stream_process(proc, process_group=process_group)
        # Give killed processes a small, shared budget to flush already-buffered bytes.
        # Never wait indefinitely: a descendant outside the group may still own a pipe.
        drain_budget = min(0.2, max(0.05, float(timeout or 0.2) * 0.25))
        drain_deadline = time.monotonic() + drain_budget
        try:
            proc.wait(timeout=max(0.0, drain_deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            pass
        for thread, _pipe in readers:
            thread.join(timeout=max(0.0, drain_deadline - time.monotonic()))

    # Closing a buffered pipe while another thread is blocked in read() can itself block
    # on the stream lock. Close only readers known to have reached EOF; daemon readers are
    # allowed to finish later on degraded platforms rather than postponing the timeout.
    for thread, pipe in readers:
        if thread.is_alive():
            continue
        try:
            pipe.close()
        except OSError:
            pass

    stdout = "".join(chunks)
    stderr = "".join(err_chunks)
    if timed_out:
        timeout_error = subprocess.TimeoutExpired(
            proc.args, timeout, output=stdout, stderr=stderr
        )
        if reader_errors:
            raise timeout_error from reader_errors[0]
        raise timeout_error
    if reader_errors:
        raise reader_errors[0]
    return proc.returncode, stdout, stderr


def _stream_file_process(
    proc: subprocess.Popen,
    source: BinaryIO,
    timeout: float | None = None,
    prefix: bytes = b"",
) -> tuple[subprocess.CompletedProcess, int, str]:
    """Pump ``prefix``, then one already-open file, to a process without buffering the
    file in memory. The count and digest cover the file alone."""
    writer_errors: list[BaseException] = []
    pipe_errors: list[OSError] = []
    digest = hashlib.sha256()
    copied = 0

    def write_source() -> None:
        nonlocal copied
        try:
            try:
                proc.stdin.write(prefix)
            except OSError as exc:
                pipe_errors.append(exc)
                return
            while True:
                block = source.read(1024 * 1024)
                if not block:
                    break
                try:
                    proc.stdin.write(block)
                except OSError as exc:
                    # Windows and POSIX can report different errors for a closed pipe.
                    pipe_errors.append(exc)
                    break
                copied += len(block)
                digest.update(block)
        except BaseException as exc:
            writer_errors.append(exc)
            _kill_stream_process(proc, process_group=True)
        finally:
            try:
                proc.stdin.close()
            except OSError as exc:
                pipe_errors.append(exc)

    writer = threading.Thread(
        target=write_source, name="remrun-file-writer", daemon=True,
    )
    writer.start()
    try:
        code, stdout, stderr = _stream_process(proc, None, timeout, process_group=True)
    except KeyboardInterrupt:
        _kill_stream_process(proc, process_group=True)
        proc.wait()
        writer.join(timeout=0.2)
        raise
    writer.join(timeout=0.2)
    if writer.is_alive():
        _kill_stream_process(proc, process_group=True)
        raise TransportError("file stream writer did not stop after transport exit")
    errors = writer_errors or (pipe_errors if code == 0 else [])
    if errors:
        raise TransportError(f"file stream failed: {errors[0]}") from errors[0]
    completed = subprocess.CompletedProcess(
        proc.args, code, stdout.encode("utf-8"), stderr.encode("utf-8"),
    )
    return completed, copied, digest.hexdigest()


# Stdlib-only POSIX sampler: runs the wrapped command, then reads
# getrusage(RUSAGE_CHILDREN) for peak RSS and CPU seconds (no polling, no
# psutil) and emits a telemetry sentinel on stderr. Exits with the child code.
_POSIX_TELEMETRY_SAMPLER = (
    "import os,sys,time,json,resource,platform,subprocess\n"
    # Lead a private process group, as _posix_telemetry does, unless a controlling
    # terminal is attached (then terminal job control stays unchanged).
    "try:\n"
    " os.close(os.open('/dev/tty',os.O_RDONLY|os.O_NOCTTY))\n"
    "except OSError:\n"
    " try:\n"
    "  os.getpgrp()==os.getpid() or os.setpgid(0,0)\n"
    " except OSError:\n"
    "  pass\n"
    "i=sys.argv.index('--');cmd=sys.argv[i+1:]\n"
    "t0=time.time();rc=subprocess.call(cmd);wall=time.time()-t0\n"
    "try:\n"
    " ru=resource.getrusage(resource.RUSAGE_CHILDREN)\n"
    " mss=ru.ru_maxrss\n"
    " rss_mb=mss/1048576.0 if platform.system()=='Darwin' else mss/1024.0\n"
    " cpu=ru.ru_utime+ru.ru_stime\n"
    " avg=round(cpu/wall*100,1) if wall>0 else 0.0\n"
    " sys.stderr.write('\\n__REMRUN_TELEMETRY__ '+json.dumps("
    "{'peak_rss_mb':round(rss_mb,1),'avg_cpu_pct':avg,'cpu_sec':round(cpu,3),"
    "'wall_sec':round(wall,3)})+'\\n')\n"
    "except Exception:\n pass\n"
    "sys.exit(rc)\n"
)

# One typed utilization sample for ordinary ``--auto``. Load average is
# intentionally absent: scheduler demand is not current CPU busy percentage.
_POSIX_CPU_BUSY_PROBE = r"""
import platform
import subprocess
import time

def darwin():
    result = subprocess.run(
        ["iostat", "-c", "2", "-w", "1"],
        text=True,
        capture_output=True,
        timeout=3,
        check=False,
    )
    lines = result.stdout.splitlines()
    for index, line in enumerate(lines):
        header = line.lower().split()
        if not {"us", "sy", "id"}.issubset(header):
            continue
        idle_index = header.index("id")
        for data in reversed(lines[index + 1:]):
            values = data.split()
            if len(values) <= idle_index:
                continue
            try:
                return 100.0 - float(values[idle_index])
            except ValueError:
                continue
    return None

def linux():
    def read():
        fields = open("/proc/stat", encoding="ascii").readline().split()[1:]
        values = [int(value) for value in fields]
        idle = values[3] + (values[4] if len(values) > 4 else 0)
        return sum(values), idle
    first_total, first_idle = read()
    time.sleep(0.5)
    second_total, second_idle = read()
    delta = second_total - first_total
    return None if delta <= 0 else 100.0 * (
        1.0 - (second_idle - first_idle) / delta
    )

try:
    system = platform.system().lower()
    busy = darwin() if system == "darwin" else linux() if system == "linux" else None
except Exception:
    busy = None
if busy is not None and 0.0 <= busy <= 100.0:
    print(round(busy, 1))
""".strip()

# Resolve one managed entrypoint on the target before dispatch.  This is kept
# stdlib-only because SSH targets may not have Remrun installed.  The returned
# entry path is absolute; callers therefore cannot fall back to a different
# executable through PATH if the managed entrypoint disappears.  A normal POSIX
# venv may link that entry to an OS-installed interpreter, so only the entry's
# managed directory and its canonical ancestors are confined.
_RESOLVE_MANAGED_EXECUTABLE_PROG = r"""
import os
import sys

def fail(detail):
    print(detail, file=sys.stderr)
    raise SystemExit(44)

bindir_arg, requested, root_arg, configured_arg = sys.argv[1:5]
if not requested or requested != os.path.basename(requested) or "\x00" in requested:
    fail("managed command must be a single executable name")
if os.name == "nt":
    suffix = os.path.splitext(requested)[1].lower()
    if suffix not in ("", ".exe"):
        fail("managed Windows commands must resolve to an .exe entry")
    names = [requested if suffix == ".exe" else requested + ".exe"]
else:
    names = [requested]
if not os.path.isabs(bindir_arg):
    fail("managed executable directory must be absolute")
if root_arg and not os.path.isabs(root_arg):
    fail("managed environment root must be absolute")
if configured_arg and not os.path.isabs(configured_arg):
    fail("configured environment root must be absolute")
bindir_entry = os.path.abspath(bindir_arg)
bindir = os.path.realpath(bindir_entry)
root = os.path.realpath(os.path.abspath(root_arg)) if root_arg else None
configured = os.path.realpath(os.path.abspath(configured_arg)) if configured_arg else None
if (root is None) != (configured is None):
    fail("managed environment and configured roots must be supplied together")
try:
    environment_under_root = (
        root is not None and configured is not None
        and root != configured
        and os.path.commonpath((root, configured)) == configured
    )
except ValueError:
    environment_under_root = False
if root is not None and not environment_under_root:
    fail("managed environment escapes its configured root")
try:
    bindir_inside_root = root is None or os.path.commonpath((bindir, root)) == root
except ValueError:
    bindir_inside_root = False
if not bindir_inside_root:
    fail("managed executable directory escapes its managed environment")
for name in names:
    entry = os.path.abspath(os.path.join(bindir_entry, name))
    candidate = os.path.realpath(entry)
    try:
        # The selected entry itself must remain below the managed directory;
        # its regular-file symlink target may be an OS-installed interpreter,
        # as with a standard Python venv.
        inside_bindir = os.path.commonpath((entry, bindir_entry)) == bindir_entry
        inside_root = root is None or os.path.commonpath((bindir, root)) == root
    except ValueError:
        inside_bindir = inside_root = False
    if not inside_bindir or not inside_root or not os.path.isfile(candidate):
        continue
    if os.name == "nt" and not entry.lower().endswith(".exe"):
        continue
    if os.name != "nt" and not os.access(candidate, os.X_OK):
        continue
    print(entry)
    raise SystemExit(0)
fail("managed environment executable is missing or not executable")
""".strip()

_TELEMETRY_MARKER = "\n__REMRUN_TELEMETRY__ "
_MEMORY_ADMISSION_MARKER = "__REMRUN_MEMORY_ADMISSION__ "
_GUARD_HELPER_EXIT = 125
_GUARD_STATUSES = frozenset({"ok", "refused", "terminated", "failed_safe"})


def _reject_nonstandard_json_constant(value: str) -> None:
    raise ValueError(f"non-standard JSON constant: {value}")


def _extract_telemetry(stderr: str) -> tuple[str, dict | None]:
    """Split a telemetry sentinel off the tail of captured stderr."""
    idx = stderr.rfind(_TELEMETRY_MARKER)
    if idx == -1:
        return stderr, None
    start = idx + len(_TELEMETRY_MARKER)
    end = stderr.find("\n", start)
    if end == -1:
        end = len(stderr)
    payload = stderr[start:end].strip()
    try:
        data = json.loads(payload, parse_constant=_reject_nonstandard_json_constant)
    except (json.JSONDecodeError, ValueError):
        return stderr, None
    if not isinstance(data, dict):
        return stderr, None
    suffix = stderr[end + 1:] if end < len(stderr) else ""
    return stderr[:idx] + suffix, data


def _guard_markers(token: str) -> tuple[str, str]:
    return (
        f"\n__REMRUN_GUARD_READY_{token}__\n",
        f"\n__REMRUN_GUARD_RESULT_{token}__ ",
    )


def _extract_memory_guard(
    stderr: str, token: str
) -> tuple[str, dict | None, bool]:
    """Remove one private ready/result record and validate its minimum schema."""
    ready_marker, result_marker = _guard_markers(token)
    ready = ready_marker in stderr
    cleaned = stderr.replace(ready_marker, "")
    idx = cleaned.rfind(result_marker)
    if idx == -1:
        return cleaned, None, ready
    payload = cleaned[idx + len(result_marker):].split("\n", 1)[0].strip()
    try:
        data = json.loads(payload, parse_constant=_reject_nonstandard_json_constant)
    except (json.JSONDecodeError, ValueError):
        return cleaned, None, ready
    if (
        not isinstance(data, dict)
        or data.get("schema") != 1
        or data.get("status") not in _GUARD_STATUSES
        or not isinstance(data.get("command_started"), bool)
    ):
        return cleaned, None, ready
    return cleaned[:idx] + cleaned[idx + len(result_marker) + len(payload):], data, ready


def _encode_memory_admission_request(payload: dict[str, object]) -> str:
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _extract_memory_admission(stdout: str) -> dict[str, object] | None:
    idx = stdout.rfind(_MEMORY_ADMISSION_MARKER)
    if idx == -1:
        return None
    payload = stdout[idx + len(_MEMORY_ADMISSION_MARKER):].split("\n", 1)[0].strip()
    try:
        data = json.loads(payload, parse_constant=_reject_nonstandard_json_constant)
    except (json.JSONDecodeError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _lease_request(guard: MemoryGuard, reservation: MemoryReservation) -> dict[str, object]:
    request: dict[str, object] = {
        "schema": 2,
        "state_root": reservation.state_root,
        "lease_id": reservation.lease_id,
        "lease_token": reservation.lease_token,
        "allowance_bytes": reservation.allowance_bytes,
        "control_overhead_bytes": reservation.control_overhead_bytes,
        "capacity_bytes": reservation.capacity_bytes,
        "max_jobs": guard.max_jobs,
        "reservation_ttl_seconds": RESERVATION_TTL_SECONDS,
    }
    if guard.command_limit_fraction is not None:
        request["command_limit_fraction"] = guard.command_limit_fraction
    if guard.host_reserve_fraction is not None:
        request["host_reserve_fraction"] = guard.host_reserve_fraction
    command_limit = reservation.effective_command_limit_bytes
    if command_limit is not None:
        request["command_limit_bytes"] = command_limit
    for name in (
        "allowance_basis",
        "allocation_rule",
        "remaining_backed_capacity_bytes",
        "strict_margin_bytes",
        "learned_allowance_bytes",
        "live_backed_allowance_bytes",
        "learned_allowance_live_backed",
        "predicted_rss_bytes",
    ):
        value = getattr(reservation, name)
        if value is not None:
            request[name] = value
    return request


def _renewed_reservation_matches(
    original: MemoryReservation, renewed: MemoryReservation
) -> bool:
    """Accept only an authenticated downward resize of an inferred lease."""
    basis_compatible = (
        renewed.allowance_basis == original.allowance_basis
        or (
            original.allowance_basis == "learned_profile_plus_25_percent"
            and renewed.allowance_basis == "learned_profile_live_headroom"
        )
    )
    basis_changed = renewed.allowance_basis != original.allowance_basis
    if (
        renewed.lease_id != original.lease_id
        or renewed.lease_token != original.lease_token
        or renewed.state_root != original.state_root
        or renewed.control_overhead_bytes != original.control_overhead_bytes
        or renewed.max_command_bytes != original.max_command_bytes
        or renewed.min_available_bytes != original.min_available_bytes
        or renewed.host_total_bytes != original.host_total_bytes
        or renewed.safe_concurrency != original.safe_concurrency
        or not basis_compatible
        or renewed.allocation_rule != original.allocation_rule
        or renewed.command_limit_bytes != original.command_limit_bytes
        or renewed.strict_margin_bytes != original.strict_margin_bytes
        or renewed.learned_allowance_bytes != original.learned_allowance_bytes
        or renewed.predicted_rss_bytes != original.predicted_rss_bytes
        or renewed.capacity_bytes
        != renewed.allowance_bytes + renewed.control_overhead_bytes
    ):
        return False
    if basis_changed and not (
        original.allowance_basis == "learned_profile_plus_25_percent"
        and renewed.allowance_basis == "learned_profile_live_headroom"
        and renewed.allowance_bytes < original.allowance_bytes
        and renewed.capacity_bytes < original.capacity_bytes
    ):
        return False
    if (
        renewed.allowance_bytes == original.allowance_bytes
        and renewed.capacity_bytes == original.capacity_bytes
    ):
        return True
    return (
        original.allowance_basis
        in {
            "unprofiled_available_backed",
            "learned_profile_plus_25_percent",
            "learned_profile_live_headroom",
        }
        and renewed.allowance_bytes < original.allowance_bytes
        and renewed.capacity_bytes < original.capacity_bytes
    )


def _claim_projection_metadata_is_nonincreasing(
    original: MemoryReservation, effective: MemoryReservation
) -> bool:
    """Accept claim metadata only when it is equal or more conservative."""

    def optional_int(before: int | None, after: int | None) -> bool:
        if before is None:
            return after is None
        return after is not None and after <= before

    before_flag = original.learned_allowance_live_backed
    after_flag = effective.learned_allowance_live_backed
    flag_nonincreasing = (
        after_flag is None
        if before_flag is None
        else isinstance(after_flag, bool) and not (before_flag is False and after_flag)
    )
    return (
        optional_int(
            original.remaining_backed_capacity_bytes,
            effective.remaining_backed_capacity_bytes,
        )
        and optional_int(
            original.live_backed_allowance_bytes,
            effective.live_backed_allowance_bytes,
        )
        and flag_nonincreasing
    )


def _effective_guard_reservation(
    guard_result: dict[str, Any], original: MemoryReservation
) -> MemoryReservation:
    """Validate the helper's claim-time effective allowance as a downward resize."""
    required = {
        "allowance_bytes",
        "control_overhead_bytes",
        "capacity_bytes",
        "allowance_basis",
        "allocation_rule",
        "command_limit_bytes",
        "remaining_backed_capacity_bytes",
        "strict_margin_bytes",
        "learned_allowance_bytes",
        "live_backed_allowance_bytes",
        "learned_allowance_live_backed",
        "predicted_rss_bytes",
    }
    missing = sorted(required.difference(guard_result))
    if missing:
        raise GuardFinalizationError(
            "target memory guard omitted claim-effective reservation fields: "
            + ", ".join(missing),
            command_started=_guard_command_start_evidence(guard_result),
            memory_guard=guard_result,
        )
    raw = original.as_dict(include_token=True)
    for name in (
        "allowance_bytes",
        "control_overhead_bytes",
        "capacity_bytes",
        "allowance_basis",
        "allocation_rule",
        "remaining_backed_capacity_bytes",
        "strict_margin_bytes",
        "learned_allowance_bytes",
        "live_backed_allowance_bytes",
        "learned_allowance_live_backed",
        "predicted_rss_bytes",
    ):
        if name in guard_result:
            value = guard_result.get(name)
            if value is None:
                raw.pop(name, None)
            else:
                raw[name] = value
    value = guard_result.get("command_limit_bytes")
    if value is None:
        raw.pop("command_limit_bytes", None)
    else:
        raw["command_limit_bytes"] = value
    try:
        effective = MemoryReservation.from_payload({"lease": raw})
    except (TypeError, ValueError) as exc:
        raise GuardFinalizationError(
            "target memory guard returned a malformed effective reservation",
            command_started=_guard_command_start_evidence(guard_result),
            memory_guard=guard_result,
        ) from exc
    if (
        not _renewed_reservation_matches(original, effective)
        or not _claim_projection_metadata_is_nonincreasing(original, effective)
    ):
        raise GuardFinalizationError(
            "target memory guard effective reservation is not an authenticated downward resize",
            command_started=_guard_command_start_evidence(guard_result),
            memory_guard=guard_result,
        )
    learned_fields = (
        effective.learned_allowance_bytes,
        effective.live_backed_allowance_bytes,
        effective.learned_allowance_live_backed,
    )
    if isinstance(effective.allowance_basis, str) and effective.allowance_basis.startswith(
        "learned_profile"
    ):
        learned, live_backed, live_backed_flag = learned_fields
        if (
            learned is None
            or live_backed is None
            or not isinstance(live_backed_flag, bool)
            or learned < effective.allowance_bytes
            or live_backed < effective.allowance_bytes
            or live_backed_flag
            != (min(learned, effective.max_command_bytes) <= live_backed)
        ):
            raise GuardFinalizationError(
                "target memory guard returned inconsistent learned allowance metadata",
                command_started=_guard_command_start_evidence(guard_result),
                memory_guard=guard_result,
            )
    elif any(value is not None for value in learned_fields):
        raise GuardFinalizationError(
            "target memory guard returned learned metadata for a non-learned allowance",
            command_started=_guard_command_start_evidence(guard_result),
            memory_guard=guard_result,
        )
    return effective


def _controller_guard_refusal(
    guard: MemoryGuard,
    reason: str,
    detail: str,
    reservation: MemoryReservation | None = None,
) -> dict:
    payload = {
        "schema": 1,
        "status": "refused",
        "reason": reason,
        "detail": detail,
        "command_started": False,
        "command_exit_code": None,
        "helper_exit_code": _GUARD_HELPER_EXIT,
        "max_command_bytes": (
            reservation.effective_command_limit_bytes if reservation else None
        ),
        "min_available_bytes": reservation.min_available_bytes if reservation else None,
        "host_reserve_fraction": guard.host_reserve_fraction,
        "peak_command_bytes": None,
        "min_host_available_bytes": None,
        "sample_count": 0,
        "platform": "controller",
    }
    if guard.command_limit_fraction is not None:
        payload["command_limit_fraction"] = guard.command_limit_fraction
    if reservation is not None:
        payload.update(
            command_limit_enforced=reservation.effective_command_limit_bytes is not None,
            command_limit_bytes=reservation.effective_command_limit_bytes,
            enforced_command_limit_bytes=reservation.effective_command_limit_bytes,
            allowance_basis=reservation.allowance_basis,
            allocation_rule=reservation.allocation_rule,
        )
    return payload


def _admission_exec_refusal(
    guard: MemoryGuard,
    result: MemoryAdmissionResult,
    reservation: MemoryReservation | None = None,
) -> ExecResult:
    payload = _controller_guard_refusal(
        guard, result.reason, result.detail, reservation
    )
    payload["memory_admission"] = result.payload
    return ExecResult(
        _GUARD_HELPER_EXIT,
        "",
        f"memory admission refused: {result.reason}: {result.detail}\n",
        None,
        payload,
    )


def _guarded_helper_args(
    helper: str,
    guard: MemoryGuard,
    reservation: MemoryReservation,
    token: str,
    *,
    detailed: bool,
    telemetry: bool,
) -> list[str]:
    args = [helper]
    command_limit = reservation.effective_command_limit_bytes
    if command_limit is not None:
        args.extend(["--guard-max-bytes", str(command_limit)])
    args.extend([
        "--guard-min-available-bytes",
        str(reservation.min_available_bytes),
        "--guard-token",
        token,
        "--guard-lease-b64",
        _encode_memory_admission_request(_lease_request(guard, reservation)),
    ])
    if detailed:
        args.append("--detailed")
    elif telemetry:
        args.append("--telemetry")
    args.append("--")
    return args


def _guard_command_start_evidence(guard_result: dict[str, Any]) -> bool | None:
    """Return only retry-relevant start evidence from a classified guard result."""
    command_started = guard_result.get("command_started")
    if command_started is True:
        return True
    if guard_result.get("status") == "refused" and command_started is False:
        return False
    # A non-refusal claiming it never started is internally inconsistent. Treat
    # that as unknown rather than using malformed evidence to authorize a retry.
    return None


def _finalize_guarded_result(
    *,
    helper_exit_code: int,
    stdout: str,
    stderr: str,
    token: str,
    reservation: MemoryReservation,
    telemetry: dict | None,
    platform_name: str,
) -> ExecResult:
    stderr, guard_result, ready = _extract_memory_guard(stderr, token)
    if guard_result is None:
        if ready:
            detail = (
                f"{platform_name} memory guard result missing after guard initialization; "
                "command completion is unknown"
            )
        else:
            # READY is emitted before the launch gate is released, but an SSH/stream
            # failure can lose both private markers after argv has begun. Absence is
            # therefore not affirmative pre-start evidence and must not authorize retry.
            detail = (
                f"{platform_name} memory guard emitted no final result and readiness "
                "could not be established; command completion is unknown"
            )
        raise GuardFinalizationError(detail, command_started=None)
    effective_reservation = _effective_guard_reservation(guard_result, reservation)
    if (
        guard_result.get("max_command_bytes")
        != effective_reservation.effective_command_limit_bytes
        or guard_result.get("min_available_bytes")
        != effective_reservation.min_available_bytes
    ):
        raise GuardFinalizationError(
            f"{platform_name} memory guard result thresholds do not match the reservation",
            command_started=_guard_command_start_evidence(guard_result),
            memory_guard=guard_result,
        )
    guard_result = {
        **guard_result,
        "command_limit_enforced": (
            effective_reservation.effective_command_limit_bytes is not None
        ),
        "command_limit_bytes": effective_reservation.effective_command_limit_bytes,
        "enforced_command_limit_bytes": (
            effective_reservation.effective_command_limit_bytes
        ),
        "allowance_bytes": effective_reservation.allowance_bytes,
        "control_overhead_bytes": effective_reservation.control_overhead_bytes,
        "capacity_bytes": effective_reservation.capacity_bytes,
        "allowance_basis": effective_reservation.allowance_basis,
        "allocation_rule": effective_reservation.allocation_rule,
    }
    status = guard_result["status"]
    if status == "ok":
        command_code = guard_result.get("command_exit_code")
        if isinstance(command_code, bool) or not isinstance(command_code, int):
            raise GuardFinalizationError(
                f"{platform_name} memory guard omitted command exit code",
                command_started=_guard_command_start_evidence(guard_result),
                memory_guard=guard_result,
            )
        if helper_exit_code != command_code:
            raise GuardFinalizationError(
                f"{platform_name} memory guard helper exit disagrees with command exit",
                command_started=_guard_command_start_evidence(guard_result),
                memory_guard=guard_result,
            )
        return ExecResult(
            command_code,
            stdout,
            stderr,
            telemetry,
            guard_result,
            effective_reservation,
        )
    if helper_exit_code != _GUARD_HELPER_EXIT:
        raise GuardFinalizationError(
            f"{platform_name} memory guard classified a safety stop but helper exited "
            f"{helper_exit_code}",
            command_started=_guard_command_start_evidence(guard_result),
            memory_guard=guard_result,
        )
    # Refusal/termination/fail-safe are deliberate, classified outcomes. The
    # CLI maps them to its distinct guard exit instead of exposing helper 125 as
    # the user's command code.
    return ExecResult(
        _GUARD_HELPER_EXIT,
        stdout,
        stderr,
        telemetry,
        guard_result,
        effective_reservation,
    )


def _extract_windows_exit_marker(
    stderr: str,
    marker: str,
) -> tuple[str, int | None]:
    """Remove one private, terminated exit record without changing user stderr."""
    idx = stderr.rfind(marker)
    if idx == -1:
        return stderr, None
    start = idx + len(marker)
    end = start
    if end < len(stderr) and stderr[end] == "-":
        end += 1
    digit_start = end
    while end < len(stderr) and stderr[end].isdigit():
        end += 1
    # The terminator prevents later user stderr beginning with digits from being
    # consumed as part of the private exit status.
    if end == digit_start or end >= len(stderr) or stderr[end] != ";":
        return stderr, None
    try:
        exit_code = int(stderr[start:end])
    except ValueError:
        return stderr, None
    return stderr[:idx] + stderr[end + 1 :], exit_code


def _unavailable_detailed_telemetry(platform_name: str, detail: str) -> dict:
    """Explicit unknown result when optional detailed sampling could not run."""
    memory_metric = "job_memory_peak" if platform_name == "windows" else "rss_sum_sampled"
    shared_pages = "not_applicable" if platform_name == "windows" else "may_double_count"
    return {
        "schema": 1,
        "status": "unavailable",
        "cpu": {
            "cpu_sec": None,
            "avg_cpu_pct": None,
            "coverage": "sampler_failed",
            "whole_device": {
                "scope": "whole_device",
                "avg_busy_pct": None,
                "max_busy_pct": None,
                "status": "unavailable",
            },
        },
        "memory": {
            "peak_bytes": None,
            "metric": memory_metric,
            "sample_interval_ms": 200,
            "sample_count": 0,
            "coverage": "sampler_failed",
            "shared_page_semantics": shared_pages,
            "whole_device": {
                "scope": "whole_device",
                "total_bytes": None,
                "min_available_bytes": None,
                "max_used_pct": None,
                "status": "unavailable",
            },
        },
        "gpu": {
            "scope": "whole_device",
            "kind": "unknown",
            "max_util_pct": None,
            "min_vram_free_bytes": None,
            "status": "unavailable",
            "devices": [],
        },
        "peak_rss_mb": None,
        "avg_cpu_pct": None,
        "cpu_sec": None,
        "wall_sec": None,
        "process_tree_drained": None,
        "detail": detail,
    }


def _parse_job_query_payload(stdout: bytes, stderr: bytes = b"") -> dict[str, object]:
    """Parse the observer's single bounded JSON document strictly."""
    text = stdout.decode("utf-8", "replace").strip()
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        detail = stderr.decode("utf-8", "replace").strip()
        raise TransportError(
            "active-job observer returned invalid JSON"
            + (f": {detail}" if detail else "")
        ) from exc
    if (
        not isinstance(payload, dict)
        or payload.get("schema") != 1
        or payload.get("status") not in {"ok", "partial", "unknown", "unsupported"}
        or not isinstance(payload.get("jobs"), list)
        or not isinstance(payload.get("errors", []), list)
    ):
        raise TransportError("active-job observer returned an invalid schema")
    return payload


def _observer_cancel_outcome(
    result: ExecResult, observation: JobObservation
) -> tuple[bool, bool | None, str]:
    """``(confirmed, signals_sent, refusal detail)`` from the observer's cancel receipt.

    Confirmed only for the exact confirmed receipt; a refusal, a malformed receipt, or
    a receipt for another identity is never treated as a stop. ``signals_sent`` is
    read only from an exact refusal receipt: False there proves the observer signalled
    nothing. It is None when the receipt is unreadable or names another job, and True
    for a confirmed stop.
    """
    identity = {
        "schema": 1, "job_id": observation.job_id,
        "command_sha256": observation.command_sha256,
    }
    try:
        receipt = json.loads(result.stdout)
    except json.JSONDecodeError:
        receipt = None
    exact = isinstance(receipt, dict) and all(
        type(receipt.get(key)) is type(value) and receipt.get(key) == value
        for key, value in identity.items()
    )
    if (
        exact and result.exit_code == 0 and set(receipt) == {*identity, "owned_job_cancelled"}
        and receipt["owned_job_cancelled"] is True
    ):
        return True, True, ""
    signals_sent = None
    if (
        exact and result.exit_code == 2
        and set(receipt) == {*identity, "owned_job_cancelled", "signals_sent"}
        and receipt["owned_job_cancelled"] is False
        and isinstance(receipt["signals_sent"], bool)
    ):
        signals_sent = receipt["signals_sent"]
    detail = result.stderr.strip()[-500:]
    return False, signals_sent, detail or f"observer cancel exited {result.exit_code}"


@dataclass(frozen=True)
class ProbeResult:
    reachable: bool
    address: str | None
    detail: str = ""
    remote_os: str | None = None


class TransportError(RuntimeError):
    pass


class PullConflict(TransportError):
    """The destination changed while the remote bytes were in flight."""


class TransferIncomplete(TransportError):
    """A batch transfer stopped part-way. ``outcomes`` maps each path that settled to
    ``pulled``/``pushed``, ``skipped`` or ``conflict``, and the one it stopped on to
    ``failed``; a requested path absent from it was not reached."""

    def __init__(self, message: str, outcomes: dict[str, str]) -> None:
        super().__init__(message)
        self.outcomes = dict(outcomes)


class _LocalDir:
    """The existing directory holding ``rel`` under ``root``, reached without following
    a link or junction below ``root``. A pull creates no directory: its caller makes
    the ones it may (``make_local_parents``).

    POSIX holds it open by descriptor and works relative to it, so a parent swapped for
    a link mid-transfer cannot redirect a write. Windows has no directory descriptors:
    it checks every component by name, and checks again right before each change; a
    junction swapped in between such a check and the change can still redirect it.
    """

    def __init__(self, root: Path, rel: str) -> None:
        self.root = Path(root)
        self.parts = _safe_rel(rel).split("/")[:-1]
        self.path = self.root.joinpath(*self.parts)
        self.fd: int | None = None

    def missing(self) -> TransportError:
        return TransportError(f"local directory {self.path} is missing; nothing was written")

    def __enter__(self) -> _LocalDir:
        if os.name == "nt":
            self.check()
            return self
        try:
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        except FileNotFoundError:
            raise self.missing() from None
        try:
            for part in self.parts:
                try:
                    step = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                except FileNotFoundError:
                    raise self.missing() from None
                except OSError:
                    if stat.S_ISLNK(os.stat(part, dir_fd=fd, follow_symlinks=False).st_mode):
                        raise TransportError(
                            f"pull destination crosses a link: {self.path}"
                        ) from None
                    raise
                os.close(fd)
                fd = step
        except BaseException:
            os.close(fd)
            raise
        self.fd = fd
        return self

    def __exit__(self, *exc: object) -> None:
        if self.fd is not None:
            os.close(self.fd)

    def check(self) -> None:
        if not self.root.is_dir():
            raise self.missing()
        current = self.root
        for part in self.parts:
            current = current / part
            try:
                info = current.lstat()
            except FileNotFoundError:
                raise self.missing() from None
            if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                raise TransportError(f"pull destination crosses a link or junction: {current}")

    def at(self, name: str) -> tuple[str, int | None]:
        return (name, self.fd) if self.fd is not None else (str(self.path / name), None)

    def stage(self, leaf: str) -> tuple[str, int]:
        name = f".remrun-tmp-{leaf[:64]}-{uuid.uuid4().hex}.tmp"
        path, dir_fd = self.at(name)
        if self.fd is None:
            self.check()
        flags = os.O_CREAT | os.O_EXCL | os.O_RDWR | getattr(os, "O_BINARY", 0)
        return name, os.open(path, flags | getattr(os, "O_NOFOLLOW", 0), 0o600, dir_fd=dir_fd)

    def lstat(self, name: str) -> os.stat_result:
        path, dir_fd = self.at(name)
        return os.stat(path, dir_fd=dir_fd, follow_symlinks=False)

    def digest(self, name: str) -> str:
        path, dir_fd = self.at(name)
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        with os.fdopen(os.open(path, flags, dir_fd=dir_fd), "rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    def copy_out(self, name: str, target: BinaryIO) -> None:
        path, dir_fd = self.at(name)
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        with os.fdopen(os.open(path, flags, dir_fd=dir_fd), "rb") as stream:
            shutil.copyfileobj(stream, target, 1024 * 1024)

    def replace(self, name: str, leaf: str) -> None:
        if self.fd is None:
            self.check()
        (src, src_fd), (dst, dst_fd) = self.at(name), self.at(leaf)
        _retry_windows_file_lock(lambda: os.replace(src, dst, src_dir_fd=src_fd, dst_dir_fd=dst_fd))

    def add(self, name: str, leaf: str) -> None:
        """Publish ``name`` as ``leaf`` only while ``leaf`` is absent (FileExistsError)."""
        if self.fd is None:
            self.check()
            src, dst = self.at(name)[0], self.at(leaf)[0]
            # Windows rename is atomic and refuses an existing destination.
            _retry_windows_file_lock(lambda: os.rename(src, dst))
            return
        # A same-directory hard link provides create-if-absent semantics on POSIX.
        os.link(name, leaf, src_dir_fd=self.fd, dst_dir_fd=self.fd)
        self.unlink(name)

    def unlink(self, name: str) -> None:
        path, dir_fd = self.at(name)
        try:
            _retry_windows_file_lock(lambda: os.unlink(path, dir_fd=dir_fd))
        except FileNotFoundError:
            pass

    def sync(self) -> None:
        if self.fd is not None:
            try:
                os.fsync(self.fd)
            except OSError:
                pass


@dataclass(frozen=True)
class PullDestination:
    """Local state authorized by the plan, and where to save a conflicting download.

    An ``expected`` entry without a hash cannot prove content, so replacing it also
    requires ``identity``: the file's identity as the plan observed it (see
    ``manifest.stat_identity``), which an edit that restores size and mtime still changes.
    """

    expected: FileEntry | None
    conflict_copy: Path | None = None
    identity: tuple[int, ...] | None = None
    # The target's listing of the download. Bytes or metadata that disagree with it are
    # refused before anything is installed, and its mtime and mode are applied exactly.
    incoming: FileEntry | None = None
    # Runs once the bytes are local, immediately before each rename that would install
    # them; raising refuses the install and discards the download. A pullback checks
    # here that its tree is still the checkout the run launched from.
    before_install: Callable[[], None] | None = None

    @classmethod
    def snapshot(cls, path: Path) -> PullDestination:
        try:
            info = path.lstat()
        except FileNotFoundError:
            return cls(None)
        if not stat.S_ISREG(info.st_mode):
            raise PullConflict(f"pull destination is not a regular file: {path}")
        entry = FileEntry(path.name, "file", info.st_size, info.st_mtime_ns, sha256_file(path))
        return cls(entry, identity=stat_identity(info))

    def _ready(self) -> None:
        if self.before_install is not None:
            self.before_install()

    def install(self, d: _LocalDir, name: str, leaf: str, incoming: str) -> str:
        """Publish the verified stage ``name`` as ``leaf`` in ``d``, the single install
        point for every pull: ``pulled``, ``skipped`` when ``leaf`` already holds the
        bytes, or ``conflict`` when it changed from the plan (the stage is then saved
        as ``conflict_copy``)."""
        size = d.lstat(name).st_size
        if self.expected is None:
            try:
                self._ready()
                d.add(name, leaf)
                return "pulled"
            except FileExistsError:
                pass
        try:
            info = d.lstat(leaf)
            if stat.S_ISREG(info.st_mode):
                compare_expected_hash = (
                    self.expected is not None and self.expected.sha256 is not None
                    and self.expected.size == info.st_size
                )
                digest = d.digest(leaf) if info.st_size == size or compare_expected_hash else None
                now = FileEntry(leaf, "file", info.st_size, info.st_mtime_ns, digest)
                # Hashing an open file does not prove its name still points at that version.
                after = d.lstat(leaf)
                if (os.path.samestat(info, after) and info.st_size == after.st_size
                        and info.st_mtime_ns == after.st_mtime_ns and info.st_ctime_ns == after.st_ctime_ns):
                    if digest == incoming:
                        return "skipped"
                    if entries_same(self.expected, now) and (
                        self.expected.sha256 is not None or stat_identity(info) == self.identity
                    ):
                        self._ready()
                        d.replace(name, leaf)
                        return "pulled"
        except FileNotFoundError:
            pass  # The planned file disappeared before or during inspection.
        if self.conflict_copy is None:
            raise PullConflict(f"pull destination changed: {d.path / leaf}")
        staged = d.lstat(name)

        def save(saved: Path) -> None:
            with saved.open("wb") as target:
                d.copy_out(name, target)
            os.utime(saved, ns=(staged.st_atime_ns, staged.st_mtime_ns))

        _atomic_write_local(self.conflict_copy, save, mode=stat.S_IMODE(staged.st_mode))
        return "conflict"


def _reparse_or_file(path: Path) -> bool:
    info = path.lstat()
    return not stat.S_ISDIR(info.st_mode) or bool(getattr(info, "st_file_attributes", 0) & 0x400)


def make_local_parents(
    root: Path, rel: str, verify: Callable[[], None] | None = None,
) -> None:
    """Create ``rel``'s missing parent directories one level at a time under ``root``,
    never through a link.

    ``verify`` runs before each one. Never ``mkdir -p``: a ``root`` that vanished is not
    recreated, since the walk then fails instead. On POSIX each level is held open by
    descriptor (``O_NOFOLLOW``) and the next one made relative to it, so a component
    swapped for a symlink is refused, never followed out of the tree. Windows has no
    directory descriptors: each component is checked for a junction or other reparse
    point right before each directory is made, and one swapped in between that check
    and the mkdir can still redirect it.
    """
    root, parts = Path(root), PurePosixPath(rel).parts[:-1]

    def refused(where: Path, exc: BaseException | None = None) -> TransportError:
        if verify is not None:
            verify()
        detail = f"{where} crosses a link" if exc is None else f"cannot create {where}: {exc}"
        return TransportError(f"local directory {detail}; nothing was written")

    if os.name == "nt":
        current = root
        for part in parts:
            current = current / part
            if not current.exists():
                if verify is not None:
                    verify()
                checked = root
                for name in current.relative_to(root).parts[:-1]:
                    checked = checked / name
                    if _reparse_or_file(checked):
                        raise refused(checked)
                try:
                    current.mkdir()
                except FileExistsError:
                    pass
                except OSError as exc:
                    raise refused(current, exc) from exc
            if _reparse_or_file(current):
                raise refused(current)
        return
    try:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    except OSError as exc:
        raise refused(root, exc) from exc
    current = root

    def enter(part: str) -> int:
        try:
            return os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
        except FileNotFoundError:
            raise
        except OSError as exc:
            if stat.S_ISLNK(os.stat(part, dir_fd=fd, follow_symlinks=False).st_mode):
                raise refused(current / part) from None
            raise refused(current / part, exc) from exc

    try:
        for part in parts:
            try:
                step = enter(part)
            except FileNotFoundError:
                if verify is not None:
                    verify()
                try:
                    os.mkdir(part, 0o777, dir_fd=fd)
                except FileExistsError:
                    pass
                except OSError as exc:
                    raise refused(current / part, exc) from exc
                try:
                    step = enter(part)
                except FileNotFoundError as exc:
                    raise refused(current / part, exc) from exc
            os.close(fd)
            fd, current = step, current / part
    finally:
        os.close(fd)


def _install_pulled(
    root: Path, rel: str, write: Callable[[BinaryIO], None], destination: PullDestination, *,
    size: int | None, sha256: str | None, mtime_ns: int, mode: int | None,
) -> str:
    """Stage ``write``'s bytes beside ``rel`` under ``root`` (see ``_LocalDir``), verify
    them against ``size`` and ``sha256``, apply ``mtime_ns`` and the POSIX ``mode``, and
    install them through ``destination``."""
    leaf = _safe_rel(rel).rsplit("/", 1)[-1]
    with _LocalDir(root, rel) as d:
        name, fd = d.stage(leaf)
        outcome = "failed"
        try:
            with os.fdopen(fd, "w+b") as out:
                write(out)
                out.flush()
                out.seek(0)
                digest = hashlib.file_digest(out, "sha256").hexdigest()
                if (size is not None and os.fstat(out.fileno()).st_size != size
                        or sha256 is not None and digest != sha256):
                    raise TransportError(
                        f"pull verification failed for {rel}: the bytes disagree with the "
                        "target's listing"
                    )
                if os.name == "posix":
                    if mode is not None:
                        os.fchmod(out.fileno(), mode & 0o777)
                    os.utime(out.fileno(), ns=(mtime_ns, mtime_ns))
                os.fsync(out.fileno())
            if os.name == "nt":
                os.utime(d.at(name)[0], ns=(mtime_ns, mtime_ns))
            outcome = _retry_windows_file_lock(lambda: destination.install(d, name, leaf, digest))
            d.sync()
            return outcome
        finally:
            if outcome != "pulled":
                try:
                    d.unlink(name)
                except OSError:
                    pass  # Best effort: never mask the transfer's own error.


class MaterializationIdentityError(TransportError):
    """The target refused streamed bytes that did not match the frozen identity."""


class GuardFinalizationError(TransportError):
    """A guard initialized, but the controller cannot safely finalize its attempt.

    ``command_started`` is deliberately tri-state. ``False`` is conclusive
    pre-start evidence; ``True`` means the workload was attempted; ``None`` means
    the ready marker proved guard initialization but the result needed to decide
    whether user code ran is missing. Fleet retry policy must treat both ``True``
    and ``None`` as unsafe to retry automatically.
    """

    def __init__(
        self,
        detail: str,
        *,
        command_started: bool | None,
        memory_guard: dict | None = None,
    ) -> None:
        super().__init__(detail)
        self.command_started = command_started
        self.memory_guard = dict(memory_guard) if memory_guard is not None else None


class CommandNotStartedError(TransportError):
    """A conclusive ordinary-run refusal before the user's command starts."""


class CommandCancelledError(TransportError):
    def __init__(self, detail: str, *, owned_job_cancelled: bool) -> None:
        super().__init__(detail)
        self.owned_job_cancelled = owned_job_cancelled


class ControlSourceError(TransportError):
    """Controller-owned PowerShell source delivery or invocation failed.

    ``phase`` is ``delivery`` before the target starts the payload, ``execution``
    after the started marker, or ``protocol`` when markers/exit disagree.
    ``started`` is tri-state: ``False`` before the payload began, ``True`` after
    the started marker, ``None`` when that fact cannot be established.
    """

    def __init__(
        self,
        detail: str,
        *,
        phase: str,
        started: bool | None,
        exit_code: int | None = None,
    ) -> None:
        super().__init__(detail)
        if phase not in {"delivery", "execution", "protocol"}:
            raise ValueError(f"unsupported control-source phase: {phase!r}")
        self.phase = phase
        self.started = started
        self.exit_code = exit_code


class DurablePrestartError(TransportError):
    """A conclusive target-side refusal before the durable supervisor starts."""

    def __init__(self, detail: str, *, exit_code: int = 5) -> None:
        super().__init__(detail)
        self.exit_code = exit_code


class DurableStateError(TransportError):
    """Authenticated target durable state is missing, corrupt, or ambiguous."""


def _durable_resume_token_arg(
    operation: str, resume_token: object,
) -> str | None:
    """Return one argparse-safe token item, rejecting malformed credentials locally."""
    if operation == "launch" and resume_token is None:
        return None
    if (
        not isinstance(resume_token, str)
        or not resume_token
        or len(resume_token) > MAX_TOKEN_CHARS
    ):
        raise TransportError("resume token is invalid")
    return f"--resume-token={resume_token}"


class BaseTransport:
    """Abstract backend contract.

    Remote paths are opaque strings in the backend's native form. The
    reconciliation engine works in project-relative POSIX paths and asks the
    transport to join them onto a remote root via ``remote_join``.
    """

    def __init__(self, device: Device) -> None:
        self.device = device
        self.memory_guard = parse_memory_guard(
            device.memory_guard,
            ram_gb=device.ram_gb,
            device_name=device.name,
            max_jobs=device.max_jobs,
            device_kind=device.kind,
            device_os=device.os,
        )

    def validate_command(self, command: list[str]) -> None:
        """Reject an unsupported argv without target-side command discovery.

        Backends that support every non-empty argv keep the no-op default. A backend
        with a narrower public command boundary must raise ``CommandNotStartedError``.
        """
        del command

    def validate_command_context(
        self,
        command: list[str],
        *,
        env: dict[str, str] | None = None,
        path_prepend: list[str] | None = None,
    ) -> None:
        """Reject an unsupported argv in its target environment before reconcile.

        The default preserves third-party transports' existing ``validate_command``
        implementations. Backends whose command type depends on target-side resolution
        may override this method; successful validation is still rechecked at dispatch.
        """
        del env, path_prepend
        self.validate_command(command)

    def resolve_managed_executable(
        self,
        bindir: str,
        requested: str,
        *,
        managed_root: str | None = None,
        configured_root: str | None = None,
    ) -> str:
        """Resolve a managed bare command to a target-local absolute path.

        Managed environments need stronger semantics than PATH precedence.  A
        backend must prove that the selected file is usable and remains inside
        the configured environment before returning it for dispatch.
        """
        del bindir, requested, managed_root, configured_root
        raise TransportError(
            f"managed executable resolution is unsupported by {type(self).__name__}"
        )

    def command_start_requires_confirmation(self) -> bool:
        """Whether dispatch alone cannot prove that the user command started."""
        return False

    def _invoke_memory_admission(
        self, request: dict[str, object]
    ) -> dict[str, object]:
        raise NotImplementedError

    def reserve_memory_guard(
        self,
        *,
        predicted_rss_mb: object = None,
        explicit_limit_mib: object = None,
    ) -> MemoryAdmissionResult:
        if self.memory_guard is None:
            return MemoryAdmissionResult.refused(
                "guard_not_configured", "device has no memory guard"
            )
        predicted_bytes: int | None = None
        if isinstance(predicted_rss_mb, (int, float)) and not isinstance(
            predicted_rss_mb, bool
        ):
            value = float(predicted_rss_mb)
            if value > 0:
                predicted_bytes = int(math.ceil(value * 1024 * 1024))
        explicit_limit_bytes: int | None = None
        if explicit_limit_mib is not None:
            if (
                isinstance(explicit_limit_mib, bool)
                or not isinstance(explicit_limit_mib, int)
                or explicit_limit_mib <= 0
            ):
                return MemoryAdmissionResult.refused(
                    "invalid_explicit_limit",
                    "explicit memory limit must be a positive integer MiB value",
                )
            explicit_limit_bytes = explicit_limit_mib * 1024 * 1024
        if predicted_bytes is not None and explicit_limit_bytes is not None:
            return MemoryAdmissionResult.refused(
                "ambiguous_allowance",
                "learned RSS prediction and explicit memory limit are mutually exclusive",
            )
        try:
            request: dict[str, object] = {
                "schema": 2,
                "op": "reserve",
                "state_root": self._memory_guard_state_root(),
                "lease_id": uuid.uuid4().hex,
                "lease_token": uuid.uuid4().hex,
                "predicted_rss_bytes": predicted_bytes,
                "explicit_limit_bytes": explicit_limit_bytes,
                "max_jobs": self.memory_guard.max_jobs,
                "reservation_ttl_seconds": RESERVATION_TTL_SECONDS,
            }
            if self.memory_guard.command_limit_fraction is not None:
                request["command_limit_fraction"] = (
                    self.memory_guard.command_limit_fraction
                )
            if self.memory_guard.host_reserve_fraction is not None:
                request["host_reserve_fraction"] = (
                    self.memory_guard.host_reserve_fraction
                )
            result = MemoryAdmissionResult.from_payload(
                self._invoke_memory_admission(request)
            )
        except Exception as exc:
            return MemoryAdmissionResult.refused(
                "admission_unavailable", f"{type(exc).__name__}: {exc}"
            )
        if result.admitted:
            reservation = result.reservation
            assert reservation is not None
            if (
                reservation.lease_id != request["lease_id"]
                or reservation.lease_token != request["lease_token"]
                or reservation.state_root != request["state_root"]
            ):
                return MemoryAdmissionResult.refused(
                    "admission_mismatch", "target returned a different reservation"
                )
        return result

    def renew_memory_guard(
        self, reservation: MemoryReservation
    ) -> MemoryAdmissionResult:
        if self.memory_guard is None:
            return MemoryAdmissionResult.refused(
                "guard_not_configured", "device has no memory guard"
            )
        request = {
            **_lease_request(self.memory_guard, reservation),
            "op": "renew",
        }
        try:
            result = MemoryAdmissionResult.from_payload(
                self._invoke_memory_admission(request)
            )
        except Exception as exc:
            return MemoryAdmissionResult.refused(
                "admission_unavailable", f"{type(exc).__name__}: {exc}"
            )
        if result.admitted:
            renewed = result.reservation
            assert renewed is not None
            if (
                not _renewed_reservation_matches(reservation, renewed)
                or not _claim_projection_metadata_is_nonincreasing(
                    reservation, renewed
                )
            ):
                return MemoryAdmissionResult.refused(
                    "admission_mismatch", "target renewed a different reservation"
                )
        return result

    def release_memory_guard(
        self, reservation: MemoryReservation, *, reserved_only: bool = True
    ) -> MemoryAdmissionResult:
        if self.memory_guard is None:
            return MemoryAdmissionResult.refused(
                "guard_not_configured", "device has no memory guard"
            )
        request = {
            **_lease_request(self.memory_guard, reservation),
            "op": "release",
            "reserved_only": reserved_only,
        }
        try:
            return MemoryAdmissionResult.from_payload(
                self._invoke_memory_admission(request)
            )
        except Exception as exc:
            return MemoryAdmissionResult.refused(
                "release_deferred", f"{type(exc).__name__}: {exc}"
            )

    def _memory_guard_state_root(self) -> str:
        raise NotImplementedError

    def kill_workers(self) -> bool:
        """Stop configured in-flight workers for `fleet cancel`.

        No-op by default (for example, local simulation has no remote workers);
        SSH backends use the device's `[devices.<name>.cancel]` config.
        """
        return True

    def workers_running(self) -> bool:
        """Whether configured worker process patterns still match after a batch.

        Used by fleet's Invariant-0 health audit. Empty/missing process-pattern config is a
        harmless "no owned worker known" result.
        """
        return False

    # --- path mapping -----------------------------------------------------
    def remote_project_path(self, project: ProjectContext) -> str:
        raise NotImplementedError

    def remote_join(self, remote_root: str, rel_posix: str) -> str:
        raise NotImplementedError

    # --- execution --------------------------------------------------------
    def exec(
        self,
        command: list[str],
        cwd: str,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        on_stdout: StreamSink | None = None,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
    ) -> ExecResult:
        """Run ``command`` remotely and return its full output.

        ``on_stdout`` (optional) receives stdout chunks as they arrive, so a caller can
        tee a live log. Backends that cannot stream may ignore it; the returned
        ExecResult is authoritative either way.
        """
        raise NotImplementedError

    def exec_control(
        self,
        command: list[str],
        cwd: str,
        *,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
    ) -> ExecResult:
        """Run a controller-owned, non-workload helper without a memory lease.

        Control probes such as bootstrap readiness must not compete with or
        consume the workload admission lease.  Backends retain their normal
        shell/path construction, but deliberately bypass memory guarding.
        """
        return self.exec(
            command,
            cwd,
            env=env,
            timeout=timeout,
            path_prepend=path_prepend,
        )

    def exec_control_source(
        self,
        source: str,
        cwd: str,
        *,
        timeout: float | None = None,
        max_source_bytes: int = 262_144,
    ) -> ExecResult:
        """Execute bounded controller-owned PowerShell source (transport-specific).

        The base contract fails closed. Only backends that implement a fixed-size
        launcher plus validated stdin source delivery may override this.
        """
        del source, cwd, timeout, max_source_bytes
        raise ControlSourceError(
            "control-source delivery is unsupported on this transport",
            phase="delivery",
            started=False,
        )

    def exec_with_memory_limit(
        self,
        command: list[str],
        cwd: str,
        *,
        memory_limit_mib: int,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        on_stdout: StreamSink | None = None,
        telemetry_request: TelemetryRequest | None = None,
    ) -> ExecResult:
        """Run once under an explicit hard process-tree memory limit.

        This is distinct from ``predicted_rss_mb``: ``memory_limit_mib`` is an
        operator or product boundary, not a learned measurement. The target still
        atomically reserves the allowance plus control overhead while preserving
        the configured host reserve. ``exec`` owns normal lease finalization; this
        wrapper also performs an idempotent reserved-only release after return so a
        backend pre-dispatch refusal cannot strand the lease. Claimed/running leases
        remain owned by the target helper and are not released by this fallback.
        """
        if self.memory_guard is None:
            raise TransportError(
                "explicit memory limit requires a configured target memory guard"
            )
        admission = self.reserve_memory_guard(explicit_limit_mib=memory_limit_mib)
        if not admission.admitted:
            return _admission_exec_refusal(self.memory_guard, admission)
        reservation = admission.reservation
        assert reservation is not None
        try:
            return self.exec(
                command,
                cwd=cwd,
                env=env,
                timeout=timeout,
                path_prepend=path_prepend,
                telemetry=telemetry,
                on_stdout=on_stdout,
                telemetry_request=telemetry_request,
                memory_reservation=reservation,
            )
        finally:
            self.release_memory_guard(reservation, reserved_only=True)

    def exec_observed(
        self,
        command: list[str],
        cwd: str,
        *,
        observation: JobObservation,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        on_stdout: StreamSink | None = None,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
    ) -> ExecResult:
        """Run with target-local observation when a backend supports it.

        The default preserves third-party transport compatibility by delegating
        exactly once to the established ``exec`` contract. Such jobs are outside
        ``fleet jobs`` coverage and the query reports that mixed-version limit.
        """
        del observation
        kwargs: dict[str, object] = {
            "env": env,
            "path_prepend": path_prepend,
            "telemetry": telemetry,
            "on_stdout": on_stdout,
        }
        if timeout is not None:
            kwargs["timeout"] = timeout
        if telemetry_request is not None:
            kwargs["telemetry_request"] = telemetry_request
        if memory_reservation is not None:
            kwargs["memory_reservation"] = memory_reservation
        return self.exec(command, cwd=cwd, **kwargs)

    def launch_durable(
        self,
        command: list[str],
        cwd: str,
        *,
        run_id: str,
        resume_token: str,
        observation: JobObservation,
        controller: str,
        project_id: str,
        max_log_bytes: int,
        created_at: str,
        env: dict[str, str] | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
        target_acceptance: dict[str, object] | None = None,
    ) -> tuple[dict[str, object], dict[str, object]]:
        del (
            command, cwd, run_id, resume_token, observation, controller, project_id,
            max_log_bytes, created_at, env, path_prepend, telemetry,
            telemetry_request, memory_reservation,
            target_acceptance,
        )
        raise TransportError(
            f"durable ordinary runs are unsupported by transport {type(self).__name__}"
        )

    def durable_status(
        self, run_id: str, resume_token: str, *, include_logs: bool = False
    ) -> dict[str, object]:
        del run_id, resume_token, include_logs
        raise TransportError(
            f"durable ordinary runs are unsupported by transport {type(self).__name__}"
        )

    def durable_cleanup(self, run_id: str, resume_token: str) -> dict[str, object]:
        del run_id, resume_token
        raise TransportError(
            f"durable ordinary runs are unsupported by transport {type(self).__name__}"
        )

    def query_observed_jobs(
        self, *, sample_interval: float = 0.2, timeout: float = 45.0,
        retirement: RegistryRetirement | None = None,
    ) -> dict[str, object]:
        """Return a target-local active-job document, or explicit unsupported."""
        del sample_interval, timeout, retirement
        return {
            "schema": 1,
            "status": "unsupported",
            "jobs": [],
            "errors": [{
                "kind": "unsupported_transport",
                "detail": f"{type(self).__name__} has no target-local observer",
            }],
            "coverage": {
                "scope": "none",
                "mixed_version": True,
                "detail": "this transport cannot query target-local active jobs",
            },
        }

    def cancel_observed(
        self, observation: JobObservation, *, cwd: str, timeout: float = 30.0
    ) -> tuple[bool, bool | None, str]:
        """Stop exactly one registered observer job.

        Returns ``(confirmed, signals_sent, refusal detail)``; see
        ``_observer_cancel_outcome``.
        """
        del observation, cwd, timeout
        raise TransportError(
            f"observed-job cancellation is unsupported by transport {type(self).__name__}"
        )

    # --- filesystem -------------------------------------------------------
    def ensure_remote_dir(self, remote_path: str) -> None:
        raise NotImplementedError

    def push_file(self, local_path: Path, remote_path: str) -> None:
        raise NotImplementedError

    def materialize_input(
        self,
        source: BinaryIO,
        remote_path: str,
        *,
        expected_bytes: int,
        expected_sha256: str | None,
    ) -> dict[str, Any]:
        """Stream one frozen input into a target-private file and return VerifiedInputV1."""
        raise NotImplementedError

    def materialize_shared_input(
        self, storage_root: str, source_path: str, remote_path: str, *,
        storage_id: str, expected_bytes: int, expected_sha256: str,
    ) -> dict[str, Any]:
        """Copy a verified target-visible candidate into the same private input boundary."""
        raise NotImplementedError

    def pull_file(
        self, remote_path: str, local_path: Path, *, destination: PullDestination | None = None,
    ) -> str:
        """Pull one remote file into ``local_path``, whose directory must already exist.

        A pull never creates local directories, and neither does ``pull_files``: the
        caller decides which may be made (``make_local_parents``).
        """
        raise NotImplementedError

    def fetch_output(self, remote_path: str, local_path: Path) -> dict[str, Any]:
        """Stream one remote output into an atomic local destination with digest proof."""
        raise NotImplementedError

    def read_small_file(self, remote_path: str, max_bytes: int) -> bytes:
        """Read one bounded remote file without transferring an oversized payload.

        Backends check the remote size before emitting bytes and also cap the read
        itself so a file that grows after the metadata check cannot bypass the limit.
        Missing and oversized files raise ``TransportError``.
        """
        raise NotImplementedError

    def _program_process(self) -> tuple[list[str], dict[str, str] | None]:
        """The argv and environment that run a target program fed on stdin
        (``_STDIN_PROGRAM``)."""
        raise NotImplementedError

    def push_files(
        self, local_root: Path, remote_root: str, rel_paths: list[str], *, expected: Manifest,
    ) -> dict[str, str]:
        """Push project files under one root as one streamed archive; returns each path's
        outcome: ``pushed``, ``skipped`` (the target already held the bytes) or
        ``conflict``.

        A target file is replaced only while it still matches its ``expected`` entry
        (absent: no file there), whatever its size. A failure part-way raises
        ``TransferIncomplete`` with the outcomes that settled.
        """
        items: dict[str, dict[str, Any]] = {}
        for rel in map(_safe_rel, rel_paths):
            with (local_root / _rel_to_path(rel)).open("rb") as source:
                info = os.fstat(source.fileno())
                entry = self._provable_plan(remote_root, rel, expected.get(rel))
                items[rel] = {
                    "size": info.st_size, "mtime_ns": info.st_mtime_ns,
                    # Windows does not carry POSIX execute semantics; send a fixed mode.
                    "mode": info.st_mode & 0o777 if os.name == "posix" else 0o644,
                    "sha256": hashlib.file_digest(source, "sha256").hexdigest(),
                    "plan": None if entry is None else [
                        entry.size, entry.mtime_ns, entry.sha256,
                        None if entry.identity is None else list(entry.identity),
                    ],
                }
        argv, env = self._program_process()
        prefix = _program_bytes(_TAR_EXTRACT_PROG) + _stdin_header(
            {"root": remote_root, "items": items},
        )
        with _tar_source(local_root, items) as archive:
            try:
                proc = subprocess.Popen(
                    argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    env=env, **_stream_spawn_kwargs(),
                )
            except FileNotFoundError as exc:
                raise TransportError(f"transport executable not found: {exc}") from exc
            try:
                completed, _sent, _digest = _stream_file_process(proc, archive, None, prefix)
            except TransportError as exc:
                completed = exc
        outcomes: dict[str, str] = {}
        output = "" if isinstance(completed, TransportError) else completed.stdout.decode(
            "utf-8", "replace")
        for line in output.splitlines():
            try:
                rel, outcome = json.loads(line)
            except (ValueError, TypeError):
                raise TransferIncomplete(
                    f"push archive to {remote_root} returned malformed outcomes", outcomes,
                ) from None
            if rel not in items or rel in outcomes or outcome not in {
                "pushed", "skipped", "conflict", "failed",
            }:
                raise TransferIncomplete(
                    f"push archive to {remote_root} returned malformed outcomes", outcomes,
                )
            outcomes[rel] = outcome
        if isinstance(completed, TransportError):
            raise TransferIncomplete(f"push archive to {remote_root} failed: {completed}", outcomes)
        if completed.returncode != 0 or outcomes.keys() != items.keys() or "failed" in outcomes.values():
            detail = _program_failure(completed.returncode, completed.stderr.decode("utf-8", "replace"))
            raise TransferIncomplete(f"push archive to {remote_root} failed: {detail}", outcomes)
        return outcomes

    def _provable_plan(self, remote_root: str, rel: str, entry: FileEntry | None) -> FileEntry | None:
        """``entry`` with what lets the receiver prove the target still holds it: its
        hash or listed identity. A listing recorded before identities existed is proved
        by hashing the target file now, provided it still has the listed size and mtime;
        otherwise the plan names a version that no longer exists and the push will
        conflict."""
        if entry is None or entry.sha256 is not None or entry.identity is not None:
            return entry
        try:
            observed = self.hash_entry(self.remote_join(remote_root, rel))
        except (TransportError, NotImplementedError, OSError):
            return entry
        if (observed.size, observed.mtime_ns) != (entry.size, entry.mtime_ns):
            return entry
        return replace(entry, sha256=observed.sha256)

    def pull_files(
        self, remote_root: str, local_root: Path, rel_paths: list[str], *,
        destinations: dict[str, PullDestination],
    ) -> dict[str, str]:
        """Pull project files under one root as one streamed archive into ``local_root``,
        which must exist; returns each path's outcome (``pulled``, ``skipped`` or
        ``conflict``, see ``PullDestination.install``).

        Each member must match its destination's ``incoming`` listing (size, exact
        mtime, mode, and its hash when the listing has one) before it is written. A
        failure part-way raises ``TransferIncomplete`` with the outcomes that settled.
        """
        requested = [_safe_rel(rel) for rel in rel_paths]
        listed = {rel: destinations[rel].incoming if rel in destinations else None
                  for rel in requested}
        for rel, entry in listed.items():
            # Every member must be bound to the listed version by its hash or identity.
            if entry is not None and entry.sha256 is None and entry.identity is None:
                raise TransportError(
                    f"pull refused: {rel} has neither a listed hash nor a listed identity"
                )
        argv, env = self._program_process()
        prefix = _program_bytes(_TAR_CREATE_PROG) + _stdin_header({"root": remote_root, "paths": [
            [rel, None if entry is None or entry.identity is None else list(entry.identity)]
            for rel, entry in listed.items()
        ]})
        posix_modes = not self.device.is_windows and os.name == "posix"
        outcomes: dict[str, str] = {}

        def consume(stream: BinaryIO) -> None:
            with tarfile.open(fileobj=stream, mode="r|") as tf:
                for member in tf:
                    rel = _safe_rel(member.name)
                    if rel not in destinations or rel in outcomes or not member.isfile():
                        raise TransportError(f"unexpected pull archive member: {rel}")
                    outcomes[rel] = "failed"
                    planned = destinations[rel].incoming
                    if planned is None:
                        raise TransportError(f"no target listing to check {rel} against")
                    mtime = member.pax_headers.get("REMRUN.mtime_ns", "")
                    # An mtime before 1970 is negative, and valid.
                    if (member.size != planned.size or not mtime.lstrip("-").isdigit()
                            or int(mtime) != planned.mtime_ns
                            or planned.mode is not None
                            and member.mode & 0o777 != planned.mode & 0o777):
                        raise TransportError(
                            f"pull verification failed for {rel}: the target's file changed "
                            "after it was listed"
                        )
                    source = tf.extractfile(member)
                    outcomes[rel] = _install_pulled(
                        local_root, rel, lambda out: shutil.copyfileobj(source, out, 1024 * 1024),
                        destinations[rel], size=planned.size, sha256=planned.sha256,
                        mtime_ns=planned.mtime_ns,
                        mode=member.mode if posix_modes else None,
                    )

        code, stderr, error = _read_process(argv, env, prefix, consume)
        if error is None and code == 0 and outcomes.keys() == set(requested):
            return outcomes
        if error is not None and not isinstance(error, (TransportError, OSError, tarfile.TarError)):
            raise error
        # Extraction and filesystem errors take the same path: what settled is kept, and
        # the sender works in request order, so the first unsettled path is the one the
        # batch stopped on.
        pending = [rel for rel in requested if rel not in outcomes]
        if pending and "failed" not in outcomes.values():
            outcomes[pending[0]] = "failed"
        reasons = [str(error)] if error is not None else []
        if code != 0 and (stderr.strip() or code == _PROGRAM_REFUSED):
            reasons.append(_program_failure(code, stderr))
        raise TransferIncomplete(
            f"pull archive from {remote_root} failed: "
            + ("; ".join(reasons) or "the archive is missing requested files"),
            outcomes,
        ) from error

    def delete_remote(self, remote_path: str) -> None:
        raise NotImplementedError

    def remote_path_exists(self, remote_path: str) -> bool:
        """Whether ``remote_path`` exists on the remote. True only when existence is
        confirmed and False only when the target confirms the path is absent; a
        target that cannot answer raises ``TransportError``."""
        raise NotImplementedError

    def remote_dir_exists(self, remote_path: str) -> bool:
        """Whether ``remote_path`` is a directory on the remote, as
        ``remote_path_exists`` answers for any path: a file there is False. The probe
        that guards a listing, since a root that is not a directory lists as empty."""
        raise NotImplementedError

    def manifest(
        self,
        remote_root: str,
        exclude_patterns: Iterable[str],
        hash_below_bytes: int = 0,
        *,
        include_paths: Iterable[str] = (),
        unhashed: Iterable[str] = (),
    ) -> Manifest:
        """``unhashed``: scratch patterns, listed without a hash (see ``build_manifest``)."""
        raise NotImplementedError

    def hash_file(self, remote_path: str) -> str:
        """SHA-256 (hex) of a single remote file, regardless of size. Lets `run`'s pullback
        strongly compare an output candidate even when it's above the manifest hash cap (so the
        idempotent skip-if-identical works for >64 MB outputs too)."""
        return self.hash_entry(remote_path).sha256 or ""

    def hash_entry(self, remote_path: str) -> FileEntry:
        """A remote file's SHA-256 with the size and mtime of the version the target
        hashed, so the hash can be bound to a listing of that file."""
        raise NotImplementedError

    def work_probe(self, remote_path: str) -> dict[str, Any]:
        """Whether ``remote_path`` exists, free/total bytes of the filesystem that holds
        or would hold it, and the git executable the target resolves (``None`` when
        absent). Read-only."""
        raise NotImplementedError

    def nonregular_paths(self, remote_root: str, paths: Iterable[str]) -> list[str]:
        """Project paths at, above or under ``paths`` in ``remote_root`` that are not
        regular files or plain directories (symlinks, junctions, special files).
        Read-only; a scan that cannot finish raises."""
        raise NotImplementedError

    def work_tree(
        self, action: str, state_root: str, work_id: str, owner: str | None,
        unmarked: bool = False,
    ) -> dict[str, Any]:
        """Mark (``mark``), measure (``size``) or remove (``remove``) the commit work tree
        ``<state_root>/work/<work_id>`` on the target, checked there: the runner's
        ``work_tree`` answers ``marked``, ``measured`` (with ``bytes``), ``removed``,
        ``absent``, ``unmarked`` (with ``bytes``: a tree without an owner marker, left
        unless ``unmarked`` allows it) or ``refused`` (with ``reason``). A failure raises
        ``TransportError``."""
        raise NotImplementedError

    def input_cache(self, request: dict[str, Any]) -> dict[str, Any]:
        """Use or prune the target's ``--input`` cache through the runner's ``input_cache``
        op (see ``remote/runner.py``), checked there as ``work_tree`` is. A failure
        raises ``TransportError``."""
        raise NotImplementedError

    # --- diagnostics ------------------------------------------------------
    def probe(self) -> ProbeResult:
        raise NotImplementedError

    def sample_load(self) -> float | None:
        """Best-effort current CPU congestion as a 0-100 percentage.

        Returns None when the backend can't measure it. Used only by --auto load
        balancing; must never raise (a failure yields None = "unknown").
        """
        return None

    # --- versioned runner groundwork (coordination design Step 3) --------
    def install_versioned_runner(
        self, source: bytes, remote_path: str, expected_sha256: str
    ) -> None:
        """Install a content-addressed self-contained runner from an RRFRAME2 payload."""
        raise NotImplementedError

    def runner_rpc(self, runner_path: str, state_root: str, request_frame: bytes) -> bytes:
        """Invoke one short-lived versioned-runner RPC and return its framed response."""
        raise NotImplementedError

    def runner_stream_argv(
        self, runner_path: str, state_root: str, operation: str,
        arguments: list[str] | None = None,
    ) -> list[str]:
        """Build a no-shell argv for directly piping one runner process to another."""
        raise NotImplementedError

    def runner_stream_env(self) -> dict[str, str] | None:
        """Environment for a process started from ``runner_stream_argv`` (None inherits)."""
        return None

    # --- project-less helpers (fleet mode) --------------------------------
    @property
    def target_is_windows(self) -> bool:
        """Whether paths on this transport's target use Windows syntax."""
        return self.device.is_windows

    def native_join(self, *parts: str) -> str:
        """Join path parts in the remote's native form (default POSIX).

        Preserves a leading separator on the FIRST part so an absolute root (e.g. a
        ``/tmp/...`` temp dir from ``remote_temp_dir``) stays absolute; only the
        separators *between* parts are collapsed. (The old ``strip('/')`` on every
        part silently turned ``/tmp/x`` + ``in`` into the relative ``tmp/x/in``,
        which broke fleet staging — inputs landed under $HOME, not the temp dir.)"""
        items = [str(p) for p in parts if p]
        if not items:
            return ""
        head = items[0].rstrip("/")
        tail = [p.strip("/") for p in items[1:]]
        return "/".join([head, *(t for t in tail if t)])

    def expand_remote(self, path: str) -> str:
        """Expand a leading ``~`` in an arbitrary (project-less) remote path to the
        remote home. Default: opaque pass-through. The SSH backends override this to
        use the home captured during ``probe()`` — so ``probe()`` must run first."""
        return path

    def remote_temp_dir(self, prefix: str = "remrun-fleet") -> str:
        """Create and return a fresh remote temp dir for staging a fleet job.
        Project-less: not under any project tree."""
        raise NotImplementedError

    def remove_remote_tree(self, remote_path: str) -> None:
        """Recursively remove a project-less remote directory (the counterpart to
        ``remote_temp_dir`` — ``delete_remote`` is file-only). Best-effort."""
        raise NotImplementedError


class LocalSimTransport(BaseTransport):
    """Local filesystem simulation transport.

    It maps the target project root to a local directory and runs commands
    locally. This is for tests and development; it exercises the full
    reconciliation engine without SSH.
    """

    def _memory_guard_state_root(self) -> str:
        raw = str(self.device.state_root)
        if not raw.strip():
            raise TransportError("target state root is empty")
        root = Path(raw).expanduser()
        if not root.is_absolute():
            raise TransportError("target state root must be an absolute path")
        return str(root)

    def _invoke_memory_admission(
        self, request: dict[str, object]
    ) -> dict[str, object]:
        helper = Path(__file__).resolve().parent / "_posix_telemetry.py"
        if os.name != "posix" or not helper.is_file():
            raise TransportError("POSIX memory-admission helper is unavailable")
        proc = subprocess.run(
            [
                sys.executable,
                str(helper),
                "--memory-admission",
                _encode_memory_admission_request(request),
            ],
            text=True,
            capture_output=True,
            check=False,
            creationflags=_NO_WINDOW,
        )
        if proc.returncode != 0:
            raise TransportError(
                "local memory admission helper failed: "
                + (proc.stderr.strip() or f"exit {proc.returncode}")
            )
        payload = _extract_memory_admission(proc.stdout)
        if payload is None:
            raise TransportError("local memory admission helper emitted no result")
        return payload

    def remote_project_path(self, project: ProjectContext) -> str:
        root = Path(self.device.project_root).expanduser()
        return str(root / Path(project.project_id))

    def remote_join(self, remote_root: str, rel_posix: str) -> str:
        if rel_posix in ("", "."):
            return str(Path(remote_root))
        return str(Path(remote_root) / Path(rel_posix))

    def exec(
        self,
        command: list[str],
        cwd: str,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        on_stdout: StreamSink | None = None,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
    ) -> ExecResult:
        reservation = memory_reservation
        if self.memory_guard is not None and reservation is None:
            admission = self.reserve_memory_guard()
            if not admission.admitted:
                return _admission_exec_refusal(self.memory_guard, admission)
            reservation = admission.reservation
        elif self.memory_guard is None and reservation is not None:
            raise TransportError("memory reservation supplied for an unguarded target")
        # A real target never sees this controller's launcher PYTHONPATH; nor does the sim.
        try:
            merged_env = {**local_command_env(), **(env or {})}
        except ValueError as exc:
            if reservation is not None:
                self.release_memory_guard(reservation, reserved_only=True)
            raise CommandNotStartedError(str(exc)) from exc
        if path_prepend:
            expanded = [str(Path(p).expanduser()) for p in path_prepend]
            existing = merged_env.get("PATH", "")
            merged_env["PATH"] = os.pathsep.join([*expanded, existing]) if existing \
                else os.pathsep.join(expanded)
        Path(cwd).mkdir(parents=True, exist_ok=True)
        detailed = telemetry_request is not None
        detailed_error = ""
        run_command = command
        guard_token: str | None = None
        if self.memory_guard is not None:
            helper = Path(__file__).resolve().parent / "_posix_telemetry.py"
            if not helper.is_file():
                detail = f"required memory guard helper missing: {helper}"
                guard = _controller_guard_refusal(
                    self.memory_guard, "helper_unavailable", detail, reservation
                )
                if reservation is not None:
                    self.release_memory_guard(reservation, reserved_only=True)
                return ExecResult(_GUARD_HELPER_EXIT, "", detail + "\n", None, guard)
            assert reservation is not None
            renewal = self.renew_memory_guard(reservation)
            if not renewal.admitted:
                self.release_memory_guard(reservation, reserved_only=True)
                return _admission_exec_refusal(self.memory_guard, renewal, reservation)
            reservation = renewal.reservation
            assert reservation is not None
            guard_token = uuid.uuid4().hex
            run_command = [
                sys.executable,
                *_guarded_helper_args(
                    str(helper),
                    self.memory_guard,
                    reservation,
                    guard_token,
                    detailed=detailed,
                    telemetry=telemetry,
                ),
                *command,
            ]
        elif detailed:
            helper_name = "_win_telemetry.py" if os.name == "nt" else "_posix_telemetry.py"
            helper = Path(__file__).resolve().parent / helper_name
            if helper.is_file():
                run_command = [sys.executable, str(helper), "--detailed", "--", *command]
            else:
                detailed_error = f"detailed telemetry helper missing: {helper}"
        try:
            if on_stdout is None:
                proc = subprocess.run(
                    run_command,
                    cwd=cwd,
                    text=True,
                    capture_output=True,
                    check=False,
                    env=merged_env,
                    timeout=timeout,
                    creationflags=_NO_WINDOW,
                )
                code, stdout, stderr = proc.returncode, proc.stdout, proc.stderr
            else:
                # Binary pipes + the shared streamer, so the sim exercises the same
                # incremental-output path the SSH backends take.
                proc = subprocess.Popen(
                    run_command,
                    cwd=cwd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=merged_env,
                    **_stream_spawn_kwargs(),
                )
                code, stdout, stderr = _stream_process(
                    proc, on_stdout, timeout, process_group=True
                )

            telem = None
            if detailed:
                if detailed_error:
                    telem = _unavailable_detailed_telemetry(
                        "windows" if os.name == "nt" else "posix", detailed_error
                    )
                else:
                    stderr, telem = _extract_telemetry(stderr)
                    if telem is None:
                        telem = _unavailable_detailed_telemetry(
                            "windows" if os.name == "nt" else "posix",
                            "detailed telemetry helper emitted no result",
                        )
            elif telemetry and self.memory_guard is not None:
                stderr, telem = _extract_telemetry(stderr)

            if guard_token is not None:
                return _finalize_guarded_result(
                    helper_exit_code=code,
                    stdout=stdout,
                    stderr=stderr,
                    token=guard_token,
                    reservation=reservation,
                    telemetry=telem,
                    platform_name="local",
                )
            return ExecResult(code, stdout, stderr, telem)
        except OSError as exc:
            # subprocess could not create a child, so this is a conclusive
            # pre-start refusal rather than an unknown remote outcome.  This
            # matters for an absolute managed entrypoint removed after
            # resolution: never turn that race into a completion hazard.
            raise CommandNotStartedError(
                f"command not found: {command[0]}: {exc}"
            ) from exc
        finally:
            if self.memory_guard is not None and reservation is not None:
                self.release_memory_guard(reservation, reserved_only=True)

    def exec_control(
        self,
        command: list[str],
        cwd: str,
        *,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
    ) -> ExecResult:
        """Run a local target-control helper without reserving workload memory."""
        merged_env = None
        if env or path_prepend:
            merged_env = {**os.environ, **(env or {})}
            if path_prepend:
                expanded = [str(Path(p).expanduser()) for p in path_prepend]
                existing = merged_env.get("PATH", "")
                merged_env["PATH"] = os.pathsep.join([*expanded, existing]) if existing else os.pathsep.join(expanded)
        try:
            proc = subprocess.run(
                command,
                cwd=cwd,
                text=True,
                capture_output=True,
                check=False,
                env=merged_env,
                timeout=timeout,
                creationflags=_NO_WINDOW,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise TransportError(f"control helper failed: {exc}") from exc
        return ExecResult(proc.returncode, proc.stdout, proc.stderr)

    def ensure_remote_dir(self, remote_path: str) -> None:
        Path(remote_path).mkdir(parents=True, exist_ok=True)

    def push_file(self, local_path: Path, remote_path: str) -> None:
        def fill(tmp: Path) -> None:
            shutil.copyfile(local_path, tmp)
            shutil.copystat(local_path, tmp)   # preserve mtime/mode (like copy2)
        _atomic_write_local(Path(remote_path), fill)

    def materialize_input(
        self, source: BinaryIO, remote_path: str, *, expected_bytes: int,
        expected_sha256: str | None,
    ) -> dict[str, Any]:
        digest = hashlib.sha256()
        copied = 0

        def fill(tmp: Path) -> None:
            nonlocal copied
            with tmp.open("wb") as target:
                while True:
                    block = source.read(1024 * 1024)
                    if not block:
                        break
                    target.write(block)
                    digest.update(block)
                    copied += len(block)
            actual = digest.hexdigest()
            if copied != expected_bytes or (expected_sha256 and actual != expected_sha256):
                raise MaterializationIdentityError(
                    "materialized input disagrees with its frozen identity"
                )

        _atomic_write_local(Path(remote_path), fill)
        actual = digest.hexdigest()
        return {
            "schema": "verified-input-v1", "route": "stream", "bytes": copied,
            "sha256": "sha256:" + actual,
        }

    def materialize_shared_input(
        self, storage_root: str, source_path: str, remote_path: str, *,
        storage_id: str, expected_bytes: int, expected_sha256: str,
    ) -> dict[str, Any]:
        root = Path(storage_root).resolve(strict=True)
        source = Path(source_path).resolve(strict=True)
        try:
            source.relative_to(root)
        except ValueError as exc:
            raise TransportError("shared candidate escapes its storage root") from exc
        marker = json.loads((root / ".remrun-storage-root-v1.json").read_text(encoding="utf-8"))
        if marker != {"schema": 1, "storage_id": storage_id}:
            raise TransportError("shared storage marker identity mismatch")
        if not source.is_file() or source.is_symlink():
            raise TransportError("shared candidate disagrees with frozen input identity")
        # Qualify and copy through one stable open handle. The streamed receipt is
        # checked against the prepared identity before the private input is installed.
        with source.open("rb") as incoming:
            receipt = self.materialize_input(
                incoming, remote_path, expected_bytes=expected_bytes,
                expected_sha256=expected_sha256,
            )
        return {**receipt, "schema": "verified-input-v1", "route": "shared-view"}

    def _program_process(self) -> tuple[list[str], dict[str, str] | None]:
        # The simulated target runs the very programs an SSH target runs.
        return [sys.executable, "-S", "-c", _STDIN_PROGRAM], None

    def pull_file(
        self, remote_path: str, local_path: Path, *, destination: PullDestination | None = None,
    ) -> str:
        local_path = Path(local_path)
        destination = destination or PullDestination.snapshot(local_path)
        with open(remote_path, "rb") as source:
            info = os.fstat(source.fileno())
            return _install_pulled(
                local_path.parent, local_path.name,
                lambda out: shutil.copyfileobj(source, out, 1024 * 1024), destination,
                size=info.st_size, sha256=None, mtime_ns=info.st_mtime_ns,
                mode=stat.S_IMODE(info.st_mode),
            )

    def fetch_output(self, remote_path: str, local_path: Path) -> dict[str, Any]:
        source = Path(remote_path)
        remote_digest = sha256_file(source)

        def fill(tmp: Path) -> None:
            with source.open("rb") as incoming, tmp.open("wb") as target:
                shutil.copyfileobj(incoming, target, length=1024 * 1024)
        return _fetch_output_local(local_path, remote_digest, fill)

    def read_small_file(self, remote_path: str, max_bytes: int) -> bytes:
        limit = _validate_small_file_limit(max_bytes)
        path = Path(remote_path)
        try:
            size = path.stat().st_size
        except FileNotFoundError as exc:
            raise TransportError(f"small file missing: {remote_path}") from exc
        except OSError as exc:
            raise TransportError(f"cannot stat small file {remote_path}: {exc}") from exc
        if not path.is_file():
            raise TransportError(f"small file is not a regular file: {remote_path}")
        if size > limit:
            raise TransportError(
                f"small file exceeds {limit} byte limit: {remote_path}"
            )
        try:
            with path.open("rb") as handle:
                data = handle.read(limit + 1)
        except FileNotFoundError as exc:
            raise TransportError(f"small file missing: {remote_path}") from exc
        except OSError as exc:
            raise TransportError(f"cannot read small file {remote_path}: {exc}") from exc
        if len(data) > limit:
            raise TransportError(
                f"small file exceeds {limit} byte limit: {remote_path}"
            )
        return data

    def delete_remote(self, remote_path: str) -> None:
        Path(remote_path).unlink(missing_ok=True)

    def remote_path_exists(self, remote_path: str) -> bool:
        return Path(remote_path).exists()

    def remote_dir_exists(self, remote_path: str) -> bool:
        return Path(remote_path).is_dir()

    def resolve_managed_executable(
        self,
        bindir: str,
        requested: str,
        *,
        managed_root: str | None = None,
        configured_root: str | None = None,
    ) -> str:
        """Resolve a managed entrypoint with the local target's path rules."""
        if not requested or requested != Path(requested).name or "\x00" in requested:
            raise TransportError("managed command must be a single executable name")
        if self.device.is_windows:
            suffix = PureWindowsPath(requested).suffix.lower()
            if suffix not in {"", ".exe"}:
                raise TransportError(
                    "managed Windows commands must resolve to an .exe entry"
                )
            names = [requested if suffix == ".exe" else requested + ".exe"]
        else:
            names = [requested]
        bindir_path = Path(bindir).expanduser()
        bindir_entry = Path(os.path.abspath(os.fspath(bindir_path)))
        bindir_c = bindir_path.resolve(strict=False)
        root_c = Path(managed_root).expanduser().resolve(strict=False) if managed_root else None
        configured_c = (
            Path(configured_root).expanduser().resolve(strict=False)
            if configured_root else None
        )
        if (root_c is None) != (configured_c is None):
            raise TransportError("managed environment and configured roots are required")
        if root_c is not None and configured_c is not None:
            try:
                if root_c == configured_c or not root_c.is_relative_to(configured_c):
                    raise TransportError(
                        "managed environment escapes its configured root"
                    )
                if not bindir_c.is_relative_to(root_c):
                    raise TransportError(
                        "managed executable directory escapes its managed environment"
                    )
            except ValueError as exc:
                raise TransportError(
                    "managed executable directory escapes its managed environment"
                ) from exc
        for name in names:
            entry = bindir_entry / name
            candidate = entry.resolve(strict=False)
            try:
                # Keep the selected entry path local to the managed directory;
                # its file symlink may point to an OS-installed interpreter,
                # as with a standard Python venv.
                inside_bindir = entry.is_relative_to(bindir_entry)
                inside_root = root_c is None or bindir_c.is_relative_to(root_c)
            except ValueError:
                inside_bindir = inside_root = False
            if not inside_bindir or not inside_root or not candidate.is_file():
                continue
            if not self.device.is_windows and not os.access(candidate, os.X_OK):
                continue
            return str(entry)
        raise TransportError(
            f"managed environment executable is missing or not executable: {requested!r}"
        )

    def manifest(
        self,
        remote_root: str,
        exclude_patterns: Iterable[str],
        hash_below_bytes: int = 0,
        *,
        include_paths: Iterable[str] = (),
        unhashed: Iterable[str] = (),
    ) -> Manifest:
        try:
            return build_manifest(
                Path(remote_root),
                exclude_patterns,
                hash_below_bytes=hash_below_bytes or None,
                include_paths=include_paths,
                unhashed=unhashed,
            )
        except ManifestError as exc:
            raise TransportError(f"remote manifest failed: {exc}") from exc

    def hash_entry(self, remote_path: str) -> FileEntry:
        proc = subprocess.run(
            [sys.executable, "-"], input=_runner_program({"op": "hash_file", "path": remote_path}),
            capture_output=True, check=False, creationflags=_NO_WINDOW,
        )
        return _hash_entry_result(remote_path, proc)

    def work_probe(self, remote_path: str) -> dict[str, Any]:
        # The same runner op the SSH backends pipe to the target's python.
        proc = subprocess.run(
            [sys.executable, "-"],
            input=_runner_program({"op": "work_probe", "path": remote_path}),
            capture_output=True, check=False,
            creationflags=_NO_WINDOW,
        )
        return _work_probe_result(proc)

    def nonregular_paths(self, remote_root: str, paths: Iterable[str]) -> list[str]:
        request = {"op": "nonregular", "root": remote_root, "paths": list(paths)}
        proc = subprocess.run(
            [sys.executable, "-"], input=_runner_program(request),
            capture_output=True, check=False,
            creationflags=_NO_WINDOW,
        )
        return _nonregular_result(proc)

    def work_tree(
        self, action: str, state_root: str, work_id: str, owner: str | None,
        unmarked: bool = False,
    ) -> dict[str, Any]:
        proc = subprocess.run(
            [sys.executable, "-"],
            input=_runner_program(_work_tree_request(action, state_root, work_id, owner, unmarked)),
            capture_output=True, check=False, creationflags=_NO_WINDOW,
        )
        return _work_tree_result(proc)

    def input_cache(self, request: dict[str, Any]) -> dict[str, Any]:
        proc = subprocess.run(
            [sys.executable, "-"], input=_runner_program({"op": "input_cache", **request}),
            capture_output=True, check=False, creationflags=_NO_WINDOW,
        )
        return _input_cache_result(proc)

    def probe(self) -> ProbeResult:
        return ProbeResult(reachable=True, address="localhost", detail="local-sim", remote_os="posix")

    def install_versioned_runner(
        self, source: bytes, remote_path: str, expected_sha256: str
    ) -> None:
        header, payload = decode_file_frame(encode_file_frame(
            source, transfer_id=f"runner-{expected_sha256}", mode=0o700))
        if header["sha256"] != expected_sha256:
            raise TransportError("versioned runner source digest mismatch")
        dest = Path(remote_path)
        if dest.is_symlink():
            raise TransportError(f"refusing symlinked runner destination: {dest}")
        if dest.exists() and sha256_file(dest) == expected_sha256:
            return

        def fill(tmp: Path) -> None:
            tmp.write_bytes(payload)
            try:
                tmp.chmod(0o700)
            except OSError:
                pass

        _atomic_write_local(dest, fill)

    def runner_rpc(self, runner_path: str, state_root: str, request_frame: bytes) -> bytes:
        proc = subprocess.run(
            [sys.executable, runner_path, "rpc", state_root],
            input=request_frame,
            capture_output=True,
            check=False,
            creationflags=_NO_WINDOW,
        )
        if proc.returncode != 0:
            raise TransportError(
                f"versioned runner RPC failed: {proc.stderr.decode('utf-8', 'replace').strip()}"
            )
        return proc.stdout

    def runner_stream_argv(
        self, runner_path: str, state_root: str, operation: str,
        arguments: list[str] | None = None,
    ) -> list[str]:
        return [sys.executable, runner_path, operation, state_root, *(arguments or [])]

    @property
    def target_is_windows(self) -> bool:
        # The simulated target is this host's own filesystem, whatever the device
        # entry declares.
        return os.name == "nt"

    def native_join(self, *parts: str) -> str:
        cleaned = [str(p) for p in parts if p]
        return str(Path(*cleaned)) if cleaned else ""

    def expand_remote(self, path: str) -> str:
        return str(Path(path).expanduser())

    def remote_temp_dir(self, prefix: str = "remrun-fleet") -> str:
        base = Path(self.device.cache_root or tempfile.gettempdir())
        d = base / "fleet" / f"{prefix}-{uuid.uuid4().hex[:8]}"
        d.mkdir(parents=True, exist_ok=True)
        return str(d)

    def remove_remote_tree(self, remote_path: str) -> None:
        def writable_then_retry(func, path, _exc):  # noqa: ANN001
            # Git marks its object files read-only; on Windows that blocks deletion
            # until the read-only attribute is cleared (Remove-Item -Force does this
            # on PowerShell targets).
            os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
            func(path)

        try:
            if sys.version_info >= (3, 12):
                shutil.rmtree(remote_path, onexc=writable_then_retry)
            else:
                shutil.rmtree(remote_path, onerror=writable_then_retry)
        except FileNotFoundError:
            return
        if Path(remote_path).exists():
            raise TransportError(f"remote tree deletion did not remove {remote_path}")


def _cancel_list(cancel: dict, key: str) -> list[str]:
    """Config value as a list of non-empty strings."""
    raw = cancel.get(key, []) if isinstance(cancel, dict) else []
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, Iterable):
        return []
    return [str(item) for item in raw if str(item)]


def _regex_or(patterns: list[str]) -> str:
    return "|".join(f"(?:{p})" for p in patterns)


def _posix_cancel_script(cancel: dict) -> str:
    parts: list[str] = []
    for pattern in _cancel_list(cancel, "process_patterns"):
        parts.append(f"pkill -f {shlex.quote(pattern)} 2>/dev/null || true")
    for lock_path in _cancel_list(cancel, "lock_paths"):
        parts.append(f"rm -rf -- {shlex.quote(lock_path)} 2>/dev/null || true")
    if not parts:
        parts.append(":")
    parts.append("echo cancelled")
    return "; ".join(parts)


def _powershell_cancel_script(cancel: dict) -> str:
    parts: list[str] = []
    native_patterns = _cancel_list(cancel, "process_patterns")
    if native_patterns:
        parts.extend([
            "$remrunCancelPattern = " + _ps_squote(_regex_or(native_patterns)),
            "Get-CimInstance Win32_Process | "
            "Where-Object { $_.CommandLine -and ($_.CommandLine -match $remrunCancelPattern) } "
            "| ForEach-Object { Stop-Process -Id $_.ProcessId -Force "
            "-ErrorAction SilentlyContinue }",
        ])
    for lock_path in _cancel_list(cancel, "lock_paths"):
        parts.append(
            "Remove-Item -LiteralPath " + _ps_squote(lock_path)
            + " -Recurse -Force -ErrorAction SilentlyContinue"
        )
    wsl_commands: list[str] = []
    for pattern in _cancel_list(cancel, "wsl_process_patterns"):
        wsl_commands.append(f"pkill -f {shlex.quote(pattern)} 2>/dev/null || true")
    for lock_path in _cancel_list(cancel, "wsl_lock_paths"):
        wsl_commands.append(f"rm -rf -- {shlex.quote(lock_path)} 2>/dev/null || true")
    for command in wsl_commands:
        parts.append("try { wsl.exe -- bash -lc " + _ps_squote(command) + " } catch {}")
    if not parts:
        parts.append("$null = $true")
    parts.append("Write-Output cancelled")
    return "; ".join(parts)


def _posix_workers_running_script(cancel: dict) -> str:
    parts = ["found=0"]
    for pattern in _cancel_list(cancel, "process_patterns"):
        parts.append(
            "ps ax -o pid= -o command= | "
            f"grep -E -- {shlex.quote(pattern)} | grep -v grep | "
            "grep -v __REMRUN_WORKERS__ | grep -q . && found=1 || true"
        )
    parts.append('echo "__REMRUN_WORKERS__$found"')
    return "; ".join(parts)


def _powershell_workers_running_script(cancel: dict) -> str:
    parts = ["$found = $false"]
    native_patterns = _cancel_list(cancel, "process_patterns")
    if native_patterns:
        parts.extend([
            "$remrunWorkerPattern = " + _ps_squote(_regex_or(native_patterns)),
            "try { if (Get-CimInstance Win32_Process | "
            "Where-Object { $_.CommandLine -and ($_.CommandLine -match $remrunWorkerPattern) } "
            "| Select-Object -First 1) { $found = $true } } catch {}",
        ])
    for pattern in _cancel_list(cancel, "wsl_process_patterns"):
        command = (
            "ps ax -o pid= -o command= | "
            f"grep -E -- {shlex.quote(pattern)} | grep -v grep | "
            "grep -v __REMRUN_WORKERS__ | grep -q ."
        )
        parts.append(
            "try { wsl.exe -- bash -lc " + _ps_squote(command)
            + "; if ($LASTEXITCODE -eq 0) { $found = $true } } catch {}"
        )
    parts.append("Write-Output ('__REMRUN_WORKERS__' + $(if ($found) { '1' } else { '0' }))")
    return "; ".join(parts)


def _ssh_base_argv(
    device: Device,
    address: str,
    connect_timeout: int | None = None,
    *,
    expand_user_paths: bool = True,
) -> list[str]:
    """Build the one SSH argv used by remrun and nested mesh probes.

    The nested form leaves portable ``~`` paths for the hop's shell to expand;
    the normal controller-side form expands them before ``subprocess`` bypasses
    the shell. Both forms retain the exact configured alias, user, and options.
    """
    opts = [
        "-o", "BatchMode=yes",
        "-o", "StrictHostKeyChecking=accept-new",
    ]
    if connect_timeout:
        opts += ["-o", f"ConnectTimeout={connect_timeout}"]
    if expand_user_paths:
        opts += [str(Path(opt).expanduser()) if opt.startswith(("~/", "~\\")) else opt
                 for opt in device.ssh_opts]
    else:
        opts += list(device.ssh_opts)
    target = f"{device.user}@{address}" if device.user else address
    return ["ssh", *opts, target]


_OPENSSH_FD_STATE_ENV = "c28fc6f98a2c44abbbd89d6a3037d0d9_POSIX_FD_STATE"


def ssh_child_env() -> dict[str, str] | None:
    """Drop inherited OpenSSH fd bookkeeping from Windows child environments.

    Windows OpenSSH can leave this private state in the controller environment.
    A later ssh process may decode it as if its parent had handed off live file
    descriptors, then hang while starting. Give only ssh children a copy without
    that exact key; never mutate the environment of the remrun process itself.
    Every local ``ssh`` launch uses this, including direct probes outside a transport.
    """
    if sys.platform != "win32":
        return None
    env = os.environ.copy()
    unwanted = _OPENSSH_FD_STATE_ENV.casefold()
    for key in tuple(env):
        if key.casefold() == unwanted:
            del env[key]
    return env


class _SSHCommon(BaseTransport):
    """Shared OpenSSH plumbing for the ssh-posix and ssh-powershell backends."""

    def runner_stream_env(self) -> dict[str, str] | None:
        return ssh_child_env()

    def __init__(self, device: Device) -> None:
        super().__init__(device)
        self._address: str | None = None
        self._remote_home: str | None = None
        self._durable_runner_cache: tuple[str, str] | None = None
        self._interrupted_stream: subprocess.Popen | None = None

    def expand_remote(self, path: str) -> str:
        # Both ssh backends define _expand_remote (POSIX vs backslash ~ handling).
        return self._expand_remote(path)

    def _job_helper_sha256(self, remote_path: str) -> str:
        """Return a verified remote helper digest using a bounded native probe."""
        raise NotImplementedError

    def _ensure_remote_helper_exact(self, source: Path, remote_path: str) -> None:
        """Verify a content-addressed helper byte-for-byte before use.

        ``push_file`` already commits atomically on both SSH backends. A missing,
        truncated, or corrupt helper therefore takes the same pre-start repair
        path; a failed post-write hash is a setup failure and user code has not
        started. The warm path sends only a tiny inline digest probe rather than
        re-uploading the general-purpose remote runner.
        """
        expected = sha256_file(source)
        try:
            actual = self._job_helper_sha256(remote_path)
        except Exception:
            actual = ""
        if actual == expected:
            return
        try:
            self.push_file(source, remote_path)
        except TransportError:
            # Concurrent runs install the same content-addressed helper at once, and
            # Windows refuses to rename onto a file another installer just created.
            # The bytes are fixed by the name, so a destination that now hashes as
            # expected is the helper; anything else is still a setup failure.
            try:
                actual = self._job_helper_sha256(remote_path)
            except Exception:
                actual = ""
            if actual != expected:
                raise
            return
        try:
            actual = self._job_helper_sha256(remote_path)
        except Exception as exc:
            raise TransportError(
                f"helper verification failed after atomic replacement: {remote_path}: "
                f"{type(exc).__name__}: {exc}"
            ) from exc
        if actual != expected:
            raise TransportError(
                f"helper verification failed after atomic replacement: {remote_path}"
            )

    def _ssh_base(self, address: str, connect_timeout: int | None = None) -> list[str]:
        return _ssh_base_argv(self.device, address, connect_timeout=connect_timeout)

    def _run(
        self,
        argv: list[str],
        input_bytes: bytes | None = None,
        timeout: float | None = None,
        on_stdout: StreamSink | None = None,
    ) -> subprocess.CompletedProcess:
        """Run an ssh subprocess in binary mode. Mockable in tests.

        With ``on_stdout`` the process is streamed (see ``_stream_process``) instead of
        buffered to exit; the return shape is identical either way, so every caller and
        existing test mock is unaffected. Transfer calls keep the buffered path — they
        pass tar payloads through this same seam and have no use for partial output.
        """
        try:
            if on_stdout is None:
                return subprocess.run(
                    argv,
                    input=input_bytes,
                    capture_output=True,
                    timeout=timeout,
                    check=False,
                    creationflags=_NO_WINDOW,
                    env=ssh_child_env(),
                )
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.PIPE if input_bytes is not None else None,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=ssh_child_env(),
                **_stream_spawn_kwargs(),
            )
            if input_bytes is not None:
                proc.stdin.write(input_bytes)
                proc.stdin.close()
            code, out, err = _stream_process(
                proc, on_stdout, timeout, process_group=True
            )
            return subprocess.CompletedProcess(argv, code, out.encode("utf-8", "replace"),
                                               err.encode("utf-8", "replace"))
        except FileNotFoundError as exc:
            raise TransportError(f"ssh executable not found: {exc}") from exc
        except KeyboardInterrupt:
            # The observed Windows caller cancels target ownership before
            # disposing of the local SSH process and its reader threads.
            self._interrupted_stream = locals().get("proc")
            raise
        except subprocess.TimeoutExpired as exc:
            # A blackholed / very slow candidate must not abort --auto failover:
            # surface the timeout as a typed transport error so probe() and
            # sample_load() can treat this candidate as unreachable/unknown and
            # move on to the next one instead of letting the run crash.
            raise TransportError(f"ssh timed out after {exc.timeout}s") from exc

    def _address_or_resolve(self) -> str:
        if self._address is None:
            probe = self.probe()
            if not probe.reachable or not probe.address:
                raise TransportError(f"{self.device.name} unreachable: {probe.detail}")
        return self._address  # type: ignore[return-value]

    def _remote(self, address: str, script: str, input_bytes: bytes | None = None,
                timeout: float | None = None,
                on_stdout: StreamSink | None = None) -> subprocess.CompletedProcess:
        return self._run([*self._ssh_base(address), script], input_bytes, timeout,
                         on_stdout=on_stdout)

    def _python_command(self, *args: str) -> str:
        """The target command that runs a program sent ahead of its stdin data."""
        raise NotImplementedError

    def _program_process(self) -> tuple[list[str], dict[str, str] | None]:
        return [*self._ssh_base(self._address_or_resolve()), self._python_command()], ssh_child_env()

    def _run_program(self, program: str, *args: str, data: bytes = b"") -> subprocess.CompletedProcess:
        return self._remote(self._address_or_resolve(), self._python_command(*args),
                            input_bytes=_program_bytes(program) + data)

    def _upload_file(
        self, source: BinaryIO, remote_path: str, size: int, expected: str,
        *metadata: str,
    ) -> dict[str, Any]:
        command = self._python_command(remote_path, str(size), expected, *metadata)
        proc, copied, digest = self._remote_file(
            self._address_or_resolve(), command, source,
            prefix=_program_bytes(_MATERIALIZE_INPUT_PROG),
        )
        return _verified_input_receipt(proc, copied, digest, remote_path)

    def materialize_input(
        self, source: BinaryIO, remote_path: str, *, expected_bytes: int,
        expected_sha256: str | None,
    ) -> dict[str, Any]:
        return self._upload_file(source, remote_path, expected_bytes, expected_sha256 or "")

    def push_file(self, local_path: Path, remote_path: str) -> None:
        with local_path.open("rb") as source:
            info = os.fstat(source.fileno())
            # The receiver needs the expected digest before it can commit the temp.
            expected = hashlib.file_digest(source, "sha256").hexdigest()
            source.seek(0)
            mode = info.st_mode & 0o777 if os.name == "posix" else 0o644
            self._upload_file(
                source, remote_path, info.st_size, expected, str(info.st_mtime_ns), str(mode),
            )

    def _download_command(self, remote_path: str) -> str:
        raise NotImplementedError

    def _download_to(self, remote_path: str, target: BinaryIO) -> None:
        proc = self._remote_to_local_file(
            self._address_or_resolve(), self._download_command(remote_path), target,
        )
        if proc.returncode != 0:
            detail = proc.stderr.decode("utf-8", "replace").strip()
            raise TransportError(f"fetch {remote_path} failed: {detail or f'exit {proc.returncode}'}")

    def pull_file(
        self, remote_path: str, local_path: Path, *, destination: PullDestination | None = None,
    ) -> str:
        destination = destination or PullDestination.snapshot(Path(local_path))
        meta = self._run_program(_GET_FILE_METADATA_PROG, remote_path)
        if meta.returncode != 0:
            detail = meta.stderr.decode("utf-8", "replace").strip()
            raise TransportError(f"pull {remote_path} failed: {detail or f'exit {meta.returncode}'}")
        try:
            ns_text, mode_text, digest = meta.stdout.decode("ascii").split()
            ns, mode = int(ns_text), int(mode_text)
            if mode < -1 or mode > 0o777 or len(digest) != 64 or len(bytes.fromhex(digest)) != 32:
                raise ValueError("invalid mode or SHA-256")
        except ValueError as exc:
            raise TransportError(f"pull {remote_path} returned invalid file metadata") from exc

        local_path = Path(local_path)
        return _install_pulled(
            local_path.parent, local_path.name, lambda out: self._download_to(remote_path, out),
            destination, size=None,
            sha256=digest, mtime_ns=ns, mode=None if mode == -1 else mode,
        )

    def fetch_output(self, remote_path: str, local_path: Path) -> dict[str, Any]:
        return _fetch_output_local(
            local_path, self.hash_file(remote_path), lambda tmp: self._download_file(remote_path, tmp),
        )

    def _download_file(self, remote_path: str, tmp: Path) -> None:
        with tmp.open("wb") as target:
            self._download_to(remote_path, target)

    def _remote_file(
        self, address: str, script: str, source: BinaryIO,
        timeout: float | None = None, *, prefix: bytes,
    ) -> tuple[subprocess.CompletedProcess, int, str]:
        argv = [*self._ssh_base(address), script]
        try:
            proc = subprocess.Popen(
                argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                env=ssh_child_env(),
                **_stream_spawn_kwargs(),
            )
            return _stream_file_process(proc, source, timeout, prefix)
        except FileNotFoundError as exc:
            raise TransportError(f"ssh executable not found: {exc}") from exc

    def _remote_to_local_file(
        self, address: str, script: str, target: BinaryIO,
    ) -> subprocess.CompletedProcess:
        """Run ``script`` with its stdout written straight into the open ``target``."""
        argv = [*self._ssh_base(address), script]
        try:
            return subprocess.run(
                argv, stdin=subprocess.DEVNULL, stdout=target, stderr=subprocess.PIPE,
                check=False, creationflags=_NO_WINDOW, env=ssh_child_env(),
            )
        except FileNotFoundError as exc:
            raise TransportError(f"ssh executable not found: {exc}") from exc

    def kill_workers(self) -> bool:
        """Best-effort: run this device's configured cancel actions.

        The core has no built-in worker names, model names, or lock paths. Users
        may configure native process regexes, WSL process regexes, and lock paths
        under `[devices.<name>.cancel]`. Missing/empty config is a harmless no-op.
        Returns True iff the remote command ran cleanly enough for best-effort
        cancellation (False on transport errors).
        """
        cancel = self.device.cancel or {}
        try:
            if self.device.kind == "ssh-powershell":
                script = _powershell_cancel_script(cancel)
                # -EncodedCommand sidesteps quoting (raw _remote mangles braces/pipes).
                runner = self._ps_remote
            else:
                script = _posix_cancel_script(cancel)
                runner = self._remote
            proc = runner(self._address_or_resolve(), script, timeout=20)
            # Best-effort; key success on the sentinel the script prints when it runs to completion.
            return b"cancelled" in (proc.stdout or b"") or proc.returncode == 0
        except (TransportError, OSError, subprocess.SubprocessError):
            return False

    def workers_running(self) -> bool:
        """Best-effort health probe using this device's configured worker patterns."""
        cancel = self.device.cancel or {}
        if not _cancel_list(cancel, "process_patterns") \
                and not _cancel_list(cancel, "wsl_process_patterns"):
            return False
        try:
            if self.device.kind == "ssh-powershell":
                script = _powershell_workers_running_script(cancel)
                runner = self._ps_remote
            else:
                script = _posix_workers_running_script(cancel)
                runner = self._remote
            proc = runner(self._address_or_resolve(), script, timeout=20)
            out = (proc.stdout or b"").decode("utf-8", "replace")
            return "__REMRUN_WORKERS__1" in out
        except (TransportError, OSError, subprocess.SubprocessError):
            return False


_SET_MTIME_PROG = "import os,sys;t=float(sys.argv[2]);os.utime(sys.argv[1],(t,t))"
_GET_FILE_METADATA_PROG = (
    "import hashlib,os,sys\n"
    "h=hashlib.sha256()\n"
    "with open(sys.argv[1],'rb') as f:\n"
    " s=os.fstat(f.fileno())\n"
    " for block in iter(lambda:f.read(1048576),b''):h.update(block)\n"
    "print(s.st_mtime_ns,s.st_mode & 0o777 if os.name=='posix' else -1,h.hexdigest())\n"
)
_READ_SMALL_FILE_PROG = (
    "import os,stat,sys\n"
    "path,limit=sys.argv[1],int(sys.argv[2])\n"
    "try:\n"
    " info=os.stat(path)\n"
    "except FileNotFoundError:\n"
    f" sys.stderr.write('{_SMALL_FILE_MISSING}\\n');raise SystemExit(44)\n"
    "if not stat.S_ISREG(info.st_mode):\n"
    " sys.stderr.write('not a regular file\\n');raise SystemExit(46)\n"
    "if info.st_size>limit:\n"
    f" sys.stderr.write('{_SMALL_FILE_OVERSIZE}\\n');raise SystemExit(45)\n"
    "try:\n"
    " with open(path,'rb') as handle:data=handle.read(limit+1)\n"
    "except FileNotFoundError:\n"
    f" sys.stderr.write('{_SMALL_FILE_MISSING}\\n');raise SystemExit(44)\n"
    "if len(data)>limit:\n"
    f" sys.stderr.write('{_SMALL_FILE_OVERSIZE}\\n');raise SystemExit(45)\n"
    "sys.stdout.buffer.write(data)\n"
)

# Target-side helpers shared by the receive and archive programs. A directory is a
# descriptor on POSIX and a path on Windows, which has no ``dir_fd``.
_TRANSFER_LIB = r"""
import hashlib, json, os, re, socket, stat, struct, sys, tarfile, time, uuid
NT = os.name == 'nt'
BINARY = getattr(os, 'O_BINARY', 0)
NOFOLLOW = getattr(os, 'O_NOFOLLOW', 0)
def frame(cap):
    # Exactly eight digits, a newline, then that many bytes; anything else fails.
    head = sys.stdin.buffer.read(9)
    if len(head) != 9 or not head[:8].isdigit() or head[8:] != b'\n' or int(head[:8]) > cap:
        raise ValueError('malformed transfer frame')
    size, data = int(head[:8]), b''
    while len(data) < size:
        block = sys.stdin.buffer.read(min(1048576, size - len(data)))
        if not block:
            raise ValueError('truncated transfer frame')
        data += block
    return data
def header():
    return json.loads(frame(1048576).decode('utf-8'))
def safe(name):
    name = str(name).replace('\\', '/')
    parts = name.split('/')
    if name.startswith('/') or any(p in ('', '.', '..') or ':' in p for p in parts):
        raise ValueError('unsafe archive path: ' + name)
    return name
def at(d, name):
    return (os.path.join(d, name), None) if NT else (name, d)
def linked(rel):
    return ValueError('archive path crosses a link or junction: ' + rel)
def parent(root, rel, create):
    # Each component is opened without following a link, so none can redirect the walk.
    parts = rel.split('/')[:-1]
    if NT:
        d = root
        for part in parts:
            d = os.path.join(d, part)
            if create:
                try:
                    os.mkdir(d)
                except FileExistsError:
                    pass
            info = os.lstat(d)
            if not stat.S_ISDIR(info.st_mode) or info.st_file_attributes & 0x400:
                raise linked(rel)
        return d
    d = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts:
            if create:
                try:
                    os.mkdir(part, 0o777, dir_fd=d)
                except FileExistsError:
                    pass
            try:
                step = os.open(part, os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW, dir_fd=d)
            except OSError:
                if stat.S_ISLNK(os.stat(part, dir_fd=d, follow_symlinks=False).st_mode):
                    raise linked(rel) from None
                raise
            os.close(d)
            d = step
    except BaseException:
        os.close(d)
        raise
    return d
def close(d):
    if not NT:
        os.close(d)
def ident(info):
    # The listing's identity of a version: device, inode (the file index on Windows),
    # size, mtime and, on POSIX only, ctime; Windows has no unforgeable change stamp.
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns] + (
        [] if NT else [info.st_ctime_ns])
def digest(f):
    h = hashlib.sha256()
    for block in iter(lambda: f.read(1048576), b''):
        h.update(block)
    return h.hexdigest()

# A stage is owned by host, boot, pid and process start time, all in its name. It is
# reclaimed only when that owner is provably gone: same machine and a later boot, or
# no such pid, or the pid now names a process that started at another time. A stage
# from another or an unidentified machine is never reclaimed here.
def _read(path, size=64):
    try:
        with open(path, 'rb') as f:
            return f.read(size).strip()
    except OSError:
        return b''
def _machine():
    value = _read('/etc/machine-id') or _read('/var/lib/dbus/machine-id')
    try:
        import ctypes
        if not value and sys.platform == 'darwin':
            raw = ctypes.create_string_buffer(16)
            if ctypes.CDLL(None).gethostuuid(raw, (ctypes.c_long * 2)()) == 0:
                value = raw.raw
        if not value and NT:
            import winreg
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r'SOFTWARE\Microsoft\Cryptography',
                                0, winreg.KEY_READ | 0x100) as key:
                value = str(winreg.QueryValueEx(key, 'MachineGuid')[0]).encode()
    except Exception:
        pass
    return value
def _token(value):
    return hashlib.sha256(value).hexdigest()[:16] if value else '0'
def started(pid):
    # Linux counts ticks since boot (paired with the boot id); macOS and Windows
    # report wall-clock creation, which already differs across boots.
    try:
        if sys.platform.startswith('linux'):
            return int(_read('/proc/%d/stat' % pid, 4096).rsplit(b')', 1)[1].split()[19])
        import ctypes
        if sys.platform == 'darwin':
            info = ctypes.create_string_buffer(136)  # struct proc_bsdinfo
            if ctypes.CDLL('/usr/lib/libproc.dylib').proc_pidinfo(pid, 3, ctypes.c_uint64(0), info, 136) != 136:
                return None
            sec, usec = struct.unpack_from('=QQ', info.raw, 120)
            return sec * 1000000 + usec
        if NT:
            kernel = ctypes.windll.kernel32
            kernel.OpenProcess.restype = ctypes.c_void_p
            handle = kernel.OpenProcess(0x1000, False, pid)
            if not handle:
                return None
            try:
                times = [ctypes.c_uint64() for _ in range(4)]
                ok = kernel.GetProcessTimes(ctypes.c_void_p(handle), *map(ctypes.byref, times))
                return times[0].value if ok else None
            finally:
                kernel.CloseHandle(ctypes.c_void_p(handle))
    except Exception:
        return None
    return None
def alive(pid):
    if NT:
        import ctypes
        kernel = ctypes.windll.kernel32
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_ulong]
        handle = kernel.OpenProcess(0x100000, False, pid)  # SYNCHRONIZE
        if not handle:
            return False if kernel.GetLastError() == 87 else None  # 87: no such pid
        try:
            return kernel.WaitForSingleObject(handle, 0) != 0  # 0: terminated
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True
def replace_file(d, name, leaf):
    # On Windows ReplaceFileW keeps the replaced file's ACLs. Its error 1177 leaves the
    # original at the backup name, which a scanner can briefly lock: restore it.
    src, src_dir = at(d, name)
    dst, dst_dir = at(d, leaf)
    if not NT or not os.path.isfile(dst):
        os.replace(src, dst, src_dir_fd=src_dir, dst_dir_fd=dst_dir)
        return
    import ctypes
    kernel = ctypes.windll.kernel32
    backup = src + '.bak'
    if kernel.ReplaceFileW(dst, src, backup, 0, None, None):
        try:
            os.unlink(backup)
        except OSError:
            pass
        return
    error = ctypes.WinError()
    if os.path.exists(backup) and not os.path.lexists(dst):
        for delay in (0, .05, .1, .2, .4, .8, 1.6):
            time.sleep(delay)
            if kernel.MoveFileExW(backup, dst, 0):
                raise OSError(f'{error}; replacement failed; the original was restored')
        raise OSError(f'{error}; rollback failed: {ctypes.WinError()}; '
                      f'the original remains at {backup}')
    kept = f'; a copy remains at {backup}' if os.path.lexists(backup) else ''
    raise OSError(f'{error}; replacement failed; the destination is unchanged{kept}')
HOST = _token(_machine())
BOOT = _token(_read('/proc/sys/kernel/random/boot_id'))
OWNER = '%s-%s-%d-%d' % (HOST, BOOT, os.getpid(), started(os.getpid()) or 0)
STAGE = re.compile(r'\.remrun-stage-([0-9a-f]{16}|0)-([0-9a-f]{16}|0)-([1-9][0-9]{0,9})-([0-9]{1,20})-[0-9a-f]{32}\.tmp')
def booted():
    # This machine's boot on the wall clock, or None when unproven.
    try:
        if sys.platform.startswith('linux'):
            return time.time() - float(_read('/proc/uptime').split()[0])
        import ctypes
        if sys.platform == 'darwin':
            value, size = (ctypes.c_int64 * 2)(), ctypes.c_size_t(16)
            if ctypes.CDLL(None).sysctlbyname(b'kern.boottime', value, ctypes.byref(size), None,
                                              ctypes.c_size_t(0)) == 0:
                return float(value[0])
        if NT:
            kernel = ctypes.windll.kernel32
            kernel.GetTickCount64.restype = ctypes.c_uint64
            return time.time() - kernel.GetTickCount64() / 1000.0
    except Exception:
        pass
    return None
# Stages of earlier receivers. An earlier receiver sets its stage's mtime to the
# payload's before renaming it, so its age is measured from the later of mtime and
# ctime (creation on Windows), which only a write or metadata change moves. One that
# names this host and a pid is never reclaimed while that pid is alive; it is once the
# pid is provably gone. Otherwise only one last touched before this machine's boot has
# no live writer here. A directory that several machines share can still hold one
# another machine writes; that writer would have been idle since before this boot and
# for a day. Without either proof the stage stays.
LEGACY = re.compile(r'\.remrun-(?:input-([0-9a-f]{16})-([1-9][0-9]{0,9})-[0-9a-f]{32}'
                    r'|input-[a-z0-9_]{8}|tar-[a-z0-9_]{8}|tar-[0-9a-f]{32})\.tmp')
def abandoned(name, touched=None):
    legacy = LEGACY.fullmatch(name)
    if legacy:
        if legacy[1] == hashlib.sha256(socket.gethostname().encode()).hexdigest()[:16] and \
                int(legacy[2]) <= 0x7fffffff:
            state = alive(int(legacy[2]))
            if state is not None:
                return not state
        boot = booted()
        return boot is not None and touched is not None and touched < boot - 60
    match = STAGE.fullmatch(name)
    if not match:
        return False
    host, boot, pid, start = match[1], match[2], int(match[3]), int(match[4])
    if host == '0' or host != HOST or pid > 0x7fffffff:
        return False
    if boot != '0' and BOOT != '0' and boot != BOOT:
        return True
    state = alive(pid)
    if state is not True:
        return state is False
    now = started(pid)
    return start != 0 and now is not None and now != start
SCANNED = set()
def stage(d):
    # Reclaim each directory's abandoned stages once per process, then stage in it.
    key = os.path.normcase(os.path.abspath(d)) if NT else os.fstat(d)[1:3]
    if key not in SCANNED:
        SCANNED.add(key)
        cutoff = time.time() - 86400
        with os.scandir(d) as entries:
            for entry in entries:
                try:
                    info = entry.stat(follow_symlinks=False)
                    touched = info.st_mtime
                    if LEGACY.fullmatch(entry.name):
                        touched = max(touched, info.st_ctime)
                    if (stat.S_ISREG(info.st_mode) and touched < cutoff
                            and abandoned(entry.name, touched)):
                        path, path_dir = at(d, entry.name)
                        os.unlink(path, dir_fd=path_dir)
                except FileNotFoundError:
                    pass
    name = '.remrun-stage-%s-%s.tmp' % (OWNER, uuid.uuid4().hex)
    path, path_dir = at(d, name)
    return name, os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | BINARY | NOFOLLOW, 0o600,
                         dir_fd=path_dir)
"""

# Target-side half of VerifiedInputV1. Raw stdin is copied in fixed chunks into a
# target-private temp file, hashed while written, fsynced, then atomically committed.
_INPUT_IDENTITY_MISMATCH = "__REMRUN_INPUT_IDENTITY_MISMATCH__"
_MATERIALIZE_INPUT_PROG = _TRANSFER_LIB + (
    "dest,size,expected=sys.argv[1],int(sys.argv[2]),sys.argv[3]\n"
    "metadata=sys.argv[4:]\n"
    "parent=os.path.dirname(dest) or '.';os.makedirs(parent,exist_ok=True)\n"
    "d=parent if NT else os.open(parent,os.O_RDONLY|os.O_DIRECTORY)\n"
    "try:name,fd=stage(d)\n"
    "except BaseException:close(d);raise\n"
    "tmp=os.path.join(parent,name)\n"
    "h=hashlib.sha256();count=0\n"
    "try:\n"
    " with os.fdopen(fd,'wb') as out:\n"
    "  while True:\n"
    "   block=sys.stdin.buffer.read(1048576)\n"
    "   if not block:break\n"
    "   out.write(block);h.update(block);count+=len(block)\n"
    "  out.flush()\n"
    "  if metadata and os.name=='posix':os.fchmod(out.fileno(),int(metadata[1]))\n"
    "  os.fsync(out.fileno())\n"
    " digest=h.hexdigest()\n"
    " if count!=size or (expected and digest!=expected):\n"
    f"  sys.stderr.write('{_INPUT_IDENTITY_MISMATCH}\\n');raise SystemExit(47)\n"
    " if metadata:\n"
    "  ns=int(metadata[0]);os.utime(tmp,ns=(ns,ns))\n"
    " try:\n"
    "  if metadata:replace_file(d,name,os.path.basename(dest))\n"
    "  else:os.replace(tmp,dest)\n"
    " finally:close(d)\n"
    " try:\n"
    "  d=os.open(parent,os.O_RDONLY)\n"
    "  try:os.fsync(d)\n"
    "  finally:os.close(d)\n"
    " except OSError:pass\n"
    " print(json.dumps({'schema':'verified-input-v1','route':'stream','bytes':count,'sha256':'sha256:'+digest},sort_keys=True))\n"
    "except BaseException:\n"
    " try:os.unlink(tmp)\n"
    " except OSError:pass\n"
    " raise\n"
)

_MATERIALIZE_SHARED_INPUT_PROG = (
    "import hashlib,json,os,stat,sys,tempfile\n"
    "root,source,dest,storage_id,size,expected=sys.argv[1:];size=int(size)\n"
    "marker_name='.remrun-storage-root-v1.json'\n"
    "root=os.path.abspath(root);source=os.path.abspath(source)\n"
    "real_root=os.path.realpath(root);real_source=os.path.realpath(source)\n"
    "if os.path.commonpath([real_root,real_source])!=real_root:raise ValueError('candidate escapes storage root')\n"
    "relative=os.path.relpath(source,root)\n"
    "if relative=='..' or relative.startswith('..'+os.sep):raise ValueError('candidate escapes storage root')\n"
    "cursor=root\n"
    "for component in relative.split(os.sep):\n"
    " cursor=os.path.join(cursor,component)\n"
    " junction=getattr(os.path,'isjunction',lambda p:False)(cursor)\n"
    " if os.path.islink(cursor) or junction or (cursor!=source and os.path.ismount(cursor)):\n"
    "  raise ValueError('shared candidate crosses a link or mount boundary')\n"
    "with open(os.path.join(root,marker_name),'rb') as marker_file:\n"
    " marker_bytes=marker_file.read(4097)\n"
    "if len(marker_bytes)>4096:raise ValueError('storage marker is oversized')\n"
    "marker=json.loads(marker_bytes.decode('utf-8'))\n"
    "if marker!={'schema':1,'storage_id':storage_id}:raise ValueError('storage marker identity mismatch')\n"
    "info=os.stat(source,follow_symlinks=False)\n"
    "if not stat.S_ISREG(info.st_mode):raise ValueError('shared candidate is not a regular file')\n"
    "parent=os.path.dirname(dest) or '.';os.makedirs(parent,exist_ok=True)\n"
    "fd,tmp=tempfile.mkstemp(prefix='.remrun-input-',suffix='.tmp',dir=parent)\n"
    "h=hashlib.sha256();count=0\n"
    "try:\n"
    " with open(source,'rb') as incoming,os.fdopen(fd,'wb') as out:\n"
    "  while True:\n"
    "   block=incoming.read(1048576)\n"
    "   if not block:break\n"
    "   out.write(block);h.update(block);count+=len(block)\n"
    "  out.flush();os.fsync(out.fileno())\n"
    " digest=h.hexdigest()\n"
    " if count!=size or digest!=expected:raise ValueError('shared candidate identity mismatch')\n"
    " os.replace(tmp,dest)\n"
    " print(json.dumps({'schema':'verified-input-v1','route':'shared-view','bytes':count,'sha256':'sha256:'+digest},sort_keys=True))\n"
    "except BaseException:\n"
    " try:os.unlink(tmp)\n"
    " except OSError:pass\n"
    " raise\n"
)


_LOCAL_REPLACE_RETRY_DELAYS = (0.05, 0.1, 0.2, 0.4, 0.8)


def _is_retryable_windows_replace_error(exc: OSError) -> bool:
    """Return whether Windows reported a transient sharing/access lock."""
    if os.name != "nt":
        return False
    return isinstance(exc, PermissionError) or getattr(exc, "winerror", None) in {
        5,   # ERROR_ACCESS_DENIED (AV/indexer can transiently hold the temp)
        32,  # ERROR_SHARING_VIOLATION
        33,  # ERROR_LOCK_VIOLATION
    }


def _retry_windows_file_lock(operation):
    for delay in (*_LOCAL_REPLACE_RETRY_DELAYS, None):
        try:
            return operation()
        except OSError as exc:
            if delay is None or not _is_retryable_windows_replace_error(exc):
                raise
            time.sleep(delay)


def _replace_local_with_retry(src: Path, dest: Path) -> None:
    _retry_windows_file_lock(lambda: os.replace(src, dest))


def _fsync_dir(directory: Path) -> None:
    """Best-effort fsync of a directory so a rename is durable. No-op where unsupported
    (e.g. Windows cannot fsync a directory handle this way)."""
    try:
        fd = os.open(str(directory), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except (OSError, ValueError, AttributeError):
        pass


def _atomic_write_local(dest: Path, fill, *, mode: int | None = None) -> None:
    """Durably + atomically write a LOCAL file. ``fill(tmp_path)`` fully populates a temp
    file beside ``dest`` (and sets its mtime); we then fsync it and ``os.replace`` it onto
    ``dest`` (atomic on the same filesystem). An interrupted/failed write thus never leaves
    a partial or truncated ``dest`` — the prior contents survive.

    A requested POSIX mode is applied through the already-open temp descriptor immediately
    before fsync. This preserves read-only/executable modes without making the temp
    unopenable during finalization. Pulls do not come through here: they install
    through ``PullDestination.install`` and never create directories.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.parent / f".remrun-tmp-{dest.name}-{uuid.uuid4().hex}.tmp"
    try:
        fill(tmp)
        # Windows scanners can transiently lock a just-closed executable before either
        # this durability reopen or the replace. Retry both bounded finalization steps.
        def fsync_tmp() -> None:
            # fsync via a writable handle (Windows os.fsync needs write access, unlike POSIX).
            with tmp.open("r+b") as f:
                f.flush()
                if mode is not None and os.name == "posix":
                    os.fchmod(f.fileno(), mode & 0o777)
                os.fsync(f.fileno())

        _retry_windows_file_lock(fsync_tmp)
        _replace_local_with_retry(tmp, dest)
        _fsync_dir(dest.parent)
    except BaseException:
        # Cleanup is best effort. A Windows scanner can hold the very temp that made
        # replace fail; do not mask the original transfer error with cleanup's lock.
        try:
            _retry_windows_file_lock(lambda: tmp.unlink(missing_ok=True))
        except OSError:
            pass
        raise


def _install_output_no_replace(tmp: Path, dest: Path) -> str | None:
    """Atomically publish ``tmp`` only when ``dest`` is still absent.

    Publication stands once the rename or link succeeds; a scratch name that cannot be
    removed afterwards is returned as a warning instead of failing the publication.
    """
    if os.name == "nt":
        # Windows rename is atomic and refuses an existing destination.
        _retry_windows_file_lock(lambda: os.rename(tmp, dest))
        return None
    # A same-directory hard link provides create-if-absent semantics on POSIX.
    os.link(tmp, dest)
    try:
        tmp.unlink()
    except OSError as exc:
        return f"could not remove scratch copy {tmp.name}: {exc}"
    return None


def _fetch_output_local(
    dest: Path, remote_digest: str, fill: Callable[[Path], None],
) -> dict[str, Any]:
    """Fetch to an adjacent temp, verify it, then install without replacement."""
    dest = Path(dest)
    if dest.exists() or dest.is_symlink():
        if dest.is_file() and not dest.is_symlink() and sha256_file(dest) == remote_digest:
            return {
                "schema": "verified-output-v1", "route": "reused",
                "bytes": dest.stat().st_size, "sha256": "sha256:" + remote_digest,
            }
        raise TransportError("output return destination already exists with different bytes")
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.parent / f".remrun-fetch-{dest.name}-{uuid.uuid4().hex}.tmp"
    try:
        fill(tmp)
        if sha256_file(tmp) != remote_digest:
            raise TransportError("fetched output digest disagrees with target")
        with tmp.open("r+b") as stream:
            stream.flush()
            os.fsync(stream.fileno())
        try:
            _install_output_no_replace(tmp, dest)
        except FileExistsError:
            if (dest.is_file() and not dest.is_symlink()
                    and sha256_file(dest) == remote_digest):
                return {
                    "schema": "verified-output-v1", "route": "reused",
                    "bytes": dest.stat().st_size, "sha256": "sha256:" + remote_digest,
                }
            raise TransportError(
                "output return destination appeared with different bytes"
            ) from None
        _fsync_dir(dest.parent)
        return {
            "schema": "verified-output-v1", "route": "stream",
            "bytes": dest.stat().st_size, "sha256": "sha256:" + remote_digest,
        }
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _ps_squote(value: str) -> str:
    """Quote a string as a PowerShell single-quoted literal."""
    return "'" + value.translate({ord(c): c * 2 for c in "'‘’‚‛"}) + "'"


def _ps_encode(script: str) -> str:
    """Encode a PowerShell script for `-EncodedCommand` (base64 UTF-16LE)."""
    return base64.b64encode(script.encode("utf-16-le")).decode("ascii")


_WINDOWS_REMOTE_COMMAND_LINE_LIMIT = 8_191
_WINDOWS_BATCH_EXTENSIONS = frozenset({".bat", ".cmd"})
_WINDOWS_BATCH_UNSUPPORTED = (
    "unsupported ssh-powershell command: top-level .cmd/.bat files are "
    "unsupported because the current PowerShell-to-cmd.exe seam does not "
    "preserve remrun's exact argv contract; use a native "
    "executable or .ps1 wrapper"
)
_WINDOWS_POWERSHELL_COMMAND_UNSUPPORTED = (
    "unsupported ssh-powershell command: direct PowerShell cmdlets, functions, "
    "filters, configurations, and aliases cannot preserve named-parameter binding "
    "through remrun's exact list-of-strings command API; use a .ps1 wrapper that "
    "accepts positional data, or invoke pwsh -NoProfile -Command with intentional "
    "PowerShell source"
)
_WINDOWS_COMMAND_NOT_FOUND = (
    "ssh-powershell command was not found at the dispatch boundary; no user "
    "command was started"
)
_WINDOWS_POWERSHELL_UNSUPPORTED = (
    "unsupported ssh-powershell configuration: shell='powershell' uses the "
    "Windows PowerShell 5.1 invocation seam, which cannot preserve arbitrary "
    "native and batch argv; configure shell='pwsh' or disable this device"
)


def _windows_command_extension(command_name: str) -> str:
    """Return the case-folded suffix using Windows path rules."""
    return PureWindowsPath(command_name).suffix.lower()


def _reject_explicit_windows_batch(command: list[str]) -> None:
    """Reject an explicit batch target before address resolution or staging."""
    if command and _windows_command_extension(command[0]) in _WINDOWS_BATCH_EXTENSIONS:
        raise CommandNotStartedError(_WINDOWS_BATCH_UNSUPPORTED)


def _ps_boundary_markers(nonce: str) -> tuple[str, str, str, str]:
    base = f"__REMRUN_COMMAND_BOUNDARY_{nonce}__"
    return base, base + "B;", base + "P;", base + "N;"


def _ps_command_boundary_guard(
    command_name: str, *, marker: str, reject_missing: bool
) -> list[str]:
    """Classify the top-level command before PowerShell invokes user code.

    ``Application`` is the exact native-argv surface proved on PowerShell 7.3+.
    ``ExternalScript`` is accepted only for ``.ps1`` and receives positional data.
    Discovery disables module autoload in a child scope so validation cannot run a
    module initializer. The compact marker protocol keeps long supported argv below
    Windows OpenSSH's fixed command-line boundary.
    """
    command = _ps_squote(command_name)
    missing = (
        "[Console]::Error.Write($rm+'N;');exit 127"
        if reject_missing
        else "$null=$null"
    )
    return [
        f"$rm={_ps_squote(marker)}",
        (
            "$ri=&{$PSModuleAutoLoadingPreference='None';"
            "$ExecutionContext.InvokeCommand.GetCommand("
            f"{command},[System.Management.Automation.CommandTypes]::All)}}"
        ),
        f"if($null -eq $ri){{{missing}}}else{{",
        (
            "if($ri.CommandType -eq 'Alias'){"
            "[Console]::Error.Write($rm+'P;');exit 126}"
        ),
        (
            "if($ri.Path -match '\\.(cmd|bat)$'){"
            "[Console]::Error.Write($rm+'B;');exit 126}"
        ),
        (
            "if($ri.CommandType -ne 'Application' -and "
            "($ri.CommandType -ne 'ExternalScript' -or $ri.Path -notmatch '\\.ps1$')){"
            "[Console]::Error.Write($rm+'P;');exit 126}"
        ),
        "}",
        "Remove-Variable ri,rm -ErrorAction SilentlyContinue",
    ]


def _ps_remote_command(shell: str, script: str) -> str:
    return f"{shell} -NoProfile -NonInteractive -EncodedCommand {_ps_encode(script)}"


def _ps_remote_command_fits(shell: str, script: str) -> bool:
    # Windows OpenSSH can execute the remote string through cmd.exe, whose
    # documented command-line limit is lower than CreateProcessW's limit.
    return len(_ps_remote_command(shell, script)) <= _WINDOWS_REMOTE_COMMAND_LINE_LIMIT


_PS_CONTROL_SOURCE_MAX_BYTES = 262_144
_PS_CONTROL_SOURCE_B64_MAX = 349_528  # base64 for 262144 bytes
_PS_CONTROL_SOURCE_LAUNCHER_LIMIT = 2_048
_PS_CONTROL_SOURCE_MARKER_PREFIX = "__REMRUN_PS_SOURCE_V1_"
# Fixed-width 128-bit nonce placeholder; substituted per invocation.
_PS_CONTROL_SOURCE_BOOTSTRAP_TEMPLATE = (
    "$ErrorActionPreference='Stop';"
    "$n='__NONCE__';$p=\"__REMRUN_PS_SOURCE_V1_$n`__\";"
    "function W($c){[Console]::Error.Write($p+$c+';')};"
    "function F($c,$x){W $c;exit $x};"
    "try{$h=[Console]::In.ReadLine();if(!$h){F E 125};"
    "$a=$h -split ' ',2;"
    "if($a.Count -ne 2 -or $a[0] -cne 'RRPS1' -or $a[1].Length -ne 64){F E 125};"
    "$b=([Console]::In.ReadToEnd()).Trim();"
    f"if($b.Length -gt {_PS_CONTROL_SOURCE_B64_MAX}){{F E 125}};"
    "try{$r=[Convert]::FromBase64String($b)}catch{F E 125};"
    "$s=[BitConverter]::ToString([Security.Cryptography.SHA256]::HashData($r))"
    " -replace '-','';"
    "if($s -cne $a[1]){F E 125};"
    "try{$sb=[scriptblock]::Create([Text.Encoding]::UTF8.GetString($r))}"
    "catch{F E 125};"
    "W S;try{& $sb;W D;exit 0}catch{W P;exit 126}}catch{F E 125}"
)


def _ps_control_source_bootstrap(nonce: str) -> str:
    if len(nonce) != 32 or any(c not in "0123456789abcdef" for c in nonce):
        raise ValueError("control-source nonce must be 32 lowercase hex characters")
    return _PS_CONTROL_SOURCE_BOOTSTRAP_TEMPLATE.replace("__NONCE__", nonce)


def _ps_control_source_remote_command(shell: str, nonce: str) -> str:
    return _ps_remote_command(shell, _ps_control_source_bootstrap(nonce))


def _ps_control_source_frame(source: str, *, max_source_bytes: int = _PS_CONTROL_SOURCE_MAX_BYTES) -> bytes:
    """Build the RRPS1 stdin frame for controller-owned UTF-8 PowerShell source."""
    if not isinstance(source, str):
        raise ControlSourceError(
            "control-source payload must be text",
            phase="delivery",
            started=False,
        )
    raw = source.encode("utf-8")
    if len(raw) > max_source_bytes:
        raise ControlSourceError(
            f"control-source payload exceeds {max_source_bytes} bytes",
            phase="delivery",
            started=False,
        )
    digest = hashlib.sha256(raw).hexdigest().upper()
    body = base64.b64encode(raw)
    if len(body) > _PS_CONTROL_SOURCE_B64_MAX:
        raise ControlSourceError(
            "control-source base64 body exceeds protocol cap",
            phase="delivery",
            started=False,
        )
    return f"RRPS1 {digest}\n".encode("ascii") + body


def _ps_control_source_markers(nonce: str) -> dict[str, str]:
    base = f"{_PS_CONTROL_SOURCE_MARKER_PREFIX}{nonce}__"
    return {
        "error": base + "E;",
        "started": base + "S;",
        "done": base + "D;",
        "raised": base + "P;",
    }


def _classify_ps_control_source(
    *,
    exit_code: int,
    stderr: str,
    nonce: str,
) -> None:
    """Raise ControlSourceError when markers/exit prove delivery or execution failure."""
    markers = _ps_control_source_markers(nonce)
    has_e = markers["error"] in stderr
    has_s = markers["started"] in stderr
    has_d = markers["done"] in stderr
    has_p = markers["raised"] in stderr
    low = stderr.casefold()
    if not has_s and (
        "command line is too long" in low
        or "the command line is too long" in low
    ):
        raise ControlSourceError(
            "remote command exceeded the host command-line boundary",
            phase="delivery",
            started=False,
            exit_code=exit_code,
        )
    if has_e and not has_s:
        raise ControlSourceError(
            "control-source frame rejected before payload start",
            phase="delivery",
            started=False,
            exit_code=exit_code if exit_code is not None else 125,
        )
    if has_s and (has_p or exit_code == 126 or (not has_d and exit_code != 0)):
        raise ControlSourceError(
            "control-source payload raised or ended without completion marker",
            phase="execution",
            started=True,
            exit_code=exit_code,
        )
    if has_s and has_d and exit_code == 0:
        return
    if has_s and has_d and exit_code != 0:
        raise ControlSourceError(
            f"control-source completed markers but remote exit was {exit_code}",
            phase="protocol",
            started=True,
            exit_code=exit_code,
        )
    if not has_s:
        raise ControlSourceError(
            "control-source started marker missing",
            phase="delivery",
            started=False,
            exit_code=exit_code,
        )
    raise ControlSourceError(
        "control-source marker protocol mismatch",
        phase="protocol",
        started=True if has_s else None,
        exit_code=exit_code,
    )


_PS_CONTROL_SOURCE_LAUNCHER_LEN = len(
    _ps_control_source_remote_command("pwsh", "0" * 32)
)
if _PS_CONTROL_SOURCE_LAUNCHER_LEN > _PS_CONTROL_SOURCE_LAUNCHER_LIMIT:
    raise RuntimeError(
        "ssh-powershell control-source launcher exceeds "
        f"{_PS_CONTROL_SOURCE_LAUNCHER_LIMIT} characters "
        f"(measured {_PS_CONTROL_SOURCE_LAUNCHER_LEN})"
    )


def _ps_command_argv(
    shell: str,
    command: list[str],
    *,
    inherited_path_var: str | None = None,
    boundary_marker: str | None = None,
) -> list[str]:
    """Run one supported command through the transport's PowerShell ``&`` seam.

    The Windows Job Object helper can launch only native application images. A
    nested encoded PowerShell process keeps the exact native/positional token list
    intact while the command-type guard rejects unsupported language and batch
    entry points before user code.
    """
    if not command:
        raise ValueError("PowerShell command must not be empty")
    invocation = "& " + " ".join(_ps_squote(token) for token in command)
    lines = [
        "$ErrorActionPreference = 'Stop'",
        "$PSNativeCommandUseErrorActionPreference = $false",
    ]
    if inherited_path_var is not None:
        if not inherited_path_var.isidentifier():
            raise ValueError("inherited PATH variable must be an identifier")
        lines.extend(
            [
                f"$env:PATH = $env:{inherited_path_var}",
                f"$env:{inherited_path_var} = $null",
            ]
        )
    if boundary_marker is not None:
        lines.extend(
            _ps_command_boundary_guard(
                command[0], marker=boundary_marker, reject_missing=True
            )
        )
    lines.extend(
        [
            invocation,
            "$remrunCommandSucceeded = $?",
            "$remrunCommandExitCode = $LASTEXITCODE",
            "if ($null -ne $remrunCommandExitCode) { exit $remrunCommandExitCode }",
            "if ($remrunCommandSucceeded) { exit 0 }",
            "exit 1",
        ]
    )
    script = "\n".join(lines)
    return [
        shell,
        "-NoProfile",
        "-NonInteractive",
        "-EncodedCommand",
        _ps_encode(script),
    ]


def _safe_rel(rel: str) -> str:
    """A POSIX relative path safe for archive member names and root joins."""
    parts = str(rel).replace("\\", "/").split("/")
    if not parts or str(rel).startswith(("/", "\\")):
        raise TransportError(f"unsafe transfer path: {rel!r}")
    if any(p in ("", ".", "..") or ":" in p for p in parts):
        raise TransportError(f"unsafe transfer path: {rel!r}")
    return "/".join(parts)


def _rel_to_path(rel: str) -> Path:
    return Path(*_safe_rel(rel).split("/"))


# Every stdin frame: exactly eight decimal digits, a newline, then that many bytes.
_FRAME_CAP = 1024 * 1024
# A decompressed target program may not exceed this.
_PROGRAM_CAP = 4 * 1024 * 1024


def _frame(data: bytes) -> bytes:
    if len(data) > _FRAME_CAP:
        raise TransportError(f"a {len(data)}-byte transfer frame exceeds {_FRAME_CAP} bytes")
    return b"%08d\n" % len(data) + data


def _stdin_header(payload: dict) -> bytes:
    """A JSON request read from the start of a target program's stdin."""
    return _frame(json.dumps(payload, sort_keys=True).encode("utf-8"))


# Target programs travel compressed at the head of stdin, ahead of their data, so a
# command stays short and fixed whatever the program or the number of paths (Windows
# OpenSSH may run it through cmd.exe and its 8191-character limit). The loader takes
# exactly one frame, bounds the program it inflates, and exits 97 on anything else.
_STDIN_PROGRAM = (
    "import sys,zlib;b=sys.stdin.buffer;h=b.read(9);"
    "n=int(h[:8]) if len(h)==9 and h[:8].isdigit() and h[8]==10 else sys.exit(97);"
    f"n<={_FRAME_CAP} or sys.exit(97);d=b.read(n);len(d)==n or sys.exit(97);"
    f"z=zlib.decompressobj();p=z.decompress(d,{_PROGRAM_CAP});"
    "z.eof and not z.unconsumed_tail and not z.unused_data or sys.exit(97);exec(p)"
)
_PROGRAM_REFUSED = 97


def _program_bytes(program: str) -> bytes:
    source = program.encode("utf-8")
    if len(source) > _PROGRAM_CAP:
        raise TransportError("target program exceeds its size cap")
    return _frame(zlib.compress(source, 9))


def _program_failure(code: int, stderr: str) -> str:
    """Why a target program failed: its error's last line (a traceback's message)."""
    lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    if code == _PROGRAM_REFUSED and not lines:
        return "the target refused the program frame"
    return lines[-1] if lines else f"exit {code}"


# Cap archive payload memory and members; larger files use the single-file streaming
# protocol.
MAX_BATCH_BYTES = 16 * 1024 * 1024
MAX_BATCH_FILES = 64


def transfer_batches(paths: Iterable[str], manifest: Manifest):
    """Group ``paths`` in order into archive batches by their ``manifest`` sizes; a file
    above the byte cap travels alone."""
    batch: list[str] = []
    total = 0
    for rel in paths:
        size = manifest[rel].size
        # Bound headers and argument lists even for empty files.
        if batch and (total + size > MAX_BATCH_BYTES or len(batch) == MAX_BATCH_FILES):
            yield batch
            batch, total = [], 0
        if size > MAX_BATCH_BYTES:
            yield [rel]
        else:
            batch.append(rel)
            total += size
    if batch:
        yield batch


@contextmanager
def _tar_source(local_root: Path, items: dict[str, dict[str, Any]]) -> Iterator[BinaryIO]:
    """A readable tar stream of ``items``, produced as it is read, so pushing a batch
    never holds more than a pipe's worth of it in memory. Yields the stream; raises
    afterwards if the archive could not be produced."""
    read_fd, write_fd = os.pipe()
    errors: list[BaseException] = []

    def produce() -> None:
        try:
            with open(write_fd, "wb", buffering=1024 * 1024) as sink, \
                    tarfile.open(fileobj=sink, mode="w|") as tf:
                for rel, item in items.items():
                    with (local_root / _rel_to_path(rel)).open("rb") as source:
                        if os.fstat(source.fileno()).st_size != item["size"]:
                            raise TransportError(f"{rel} changed while it was being pushed")
                        info = tarfile.TarInfo(rel)
                        info.size, info.mode = item["size"], item["mode"]
                        info.mtime = item["mtime_ns"] // 1_000_000_000
                        tf.addfile(info, source)
        except BaseException as exc:  # reported to the caller below
            errors.append(exc)

    producer = threading.Thread(target=produce, name="remrun-archive-writer", daemon=True)
    producer.start()
    with open(read_fd, "rb") as reader:
        yield reader
    # Closing the reader stops a producer the receiver no longer reads from.
    producer.join(timeout=30)
    failure = next((exc for exc in errors if not isinstance(exc, BrokenPipeError)), None)
    if failure is not None:
        raise TransportError(f"push archive could not be produced: {failure}") from failure


def _read_process(
    argv: list[str], env: dict[str, str] | None, prefix: bytes,
    consume: Callable[[BinaryIO], None],
) -> tuple[int, str, Exception | None]:
    """Run ``argv`` with ``prefix`` on its stdin while ``consume`` reads its stdout as
    a stream. Returns the exit code, the tail of stderr and ``consume``'s error, if any
    (the process is then killed)."""
    try:
        proc = subprocess.Popen(
            argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=env, **_stream_spawn_kwargs(),
        )
    except FileNotFoundError as exc:
        raise TransportError(f"transport executable not found: {exc}") from exc
    stderr: list[bytes] = []

    def feed() -> None:
        try:
            proc.stdin.write(prefix)
        except OSError:
            pass  # The program's own failure says why.
        finally:
            try:
                proc.stdin.close()
            except OSError:
                pass

    def drain() -> None:
        for block in iter(lambda: proc.stderr.read(65536), b""):
            stderr.append(block)
            del stderr[:-4]  # keep a bounded tail

    threads = [threading.Thread(target=feed, daemon=True), threading.Thread(target=drain, daemon=True)]
    for thread in threads:
        thread.start()
    error: Exception | None = None
    try:
        try:
            consume(proc.stdout)
            while proc.stdout.read(65536):
                pass
        except Exception as exc:
            error = exc
            _kill_stream_process(proc, process_group=True)
        code = proc.wait()
    except BaseException:
        _kill_stream_process(proc, process_group=True)
        proc.wait()
        raise
    finally:
        for thread in threads:
            thread.join(timeout=5)
        proc.stdout.close()
        proc.stderr.close()
    return code, b"".join(stderr).decode("utf-8", "replace"), error


# Push receiver. The header names each member with its size, exact mtime, mode and
# SHA-256, and its planned target state ([size, mtime_ns, sha256, identity] or null for
# absent).
# A member is installed only while its destination still matches that plan. Each
# outcome (pushed, skipped, conflict, failed) is printed as a JSON line once settled.
_TAR_EXTRACT_PROG = _TRANSFER_LIB + r"""
def settle(d, name, leaf, plan, incoming, size, recheck):
    src, src_dir = at(d, name)
    dst, dst_dir = at(d, leaf)
    if plan is None:
        try:
            recheck()
            if NT:
                os.rename(src, dst)
            else:
                os.link(name, leaf, src_dir_fd=d, dst_dir_fd=d)
                os.unlink(name, dir_fd=d)
            return 'pushed'
        except FileExistsError:
            pass
    try:
        info = os.stat(dst, dir_fd=dst_dir, follow_symlinks=False)
    except FileNotFoundError:
        return 'conflict'
    if not stat.S_ISREG(info.st_mode):
        return 'conflict'
    have = None
    if info.st_size == size or (plan and plan[2] and plan[0] == info.st_size):
        with os.fdopen(os.open(dst, os.O_RDONLY | BINARY | NOFOLLOW, dir_fd=dst_dir), 'rb') as f:
            have = digest(f)
    after = os.stat(dst, dir_fd=dst_dir, follow_symlinks=False)
    key = lambda s: (s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
    if key(info) != key(after):
        return 'conflict'
    if have == incoming:
        return 'skipped'
    # A planned version with no hash is proved by its listed identity, which a same-size
    # replacement that keeps the mtime still changes; a plan with neither is refused.
    if plan and plan[0] == info.st_size and (
        have == plan[2] if plan[2] else plan[3] is not None and ident(info) == plan[3]
    ):
        recheck()
        replace_file(d, name, leaf)
        return 'pushed'
    return 'conflict'
def report(rel, outcome):
    sys.stdout.write(json.dumps([rel, outcome]) + '\n')
    sys.stdout.flush()
req = header()
root, items = req['root'], req['items']
os.makedirs(root, exist_ok=True)
done = set()
with tarfile.open(fileobj=sys.stdin.buffer, mode='r|') as tf:
    for member in tf:
        rel = safe(member.name)
        item = items.get(rel)
        if item is None or not member.isfile() or rel in done or member.size != item['size']:
            raise ValueError('unrequested archive member: ' + rel)
        done.add(rel)
        d = parent(root, rel, True)
        outcome = 'failed'
        try:
            # Windows has no directory descriptors: check the parents again by name
            # right before each write. A junction swapped in between the check and the
            # write can still redirect it there.
            recheck = (lambda: parent(root, rel, False)) if NT else (lambda: None)
            recheck()
            name, fd = stage(d)
            path, path_dir = at(d, name)
            try:
                h = hashlib.sha256()
                with os.fdopen(fd, 'wb') as out:
                    src = tf.extractfile(member)
                    for block in iter(lambda: src.read(1048576), b''):
                        out.write(block)
                        h.update(block)
                    out.flush()
                    if not NT:
                        os.fchmod(out.fileno(), item['mode'])
                    os.fsync(out.fileno())
                if h.hexdigest() != item['sha256']:
                    raise ValueError('pushed bytes disagree with their digest: ' + rel)
                os.utime(path, ns=(item['mtime_ns'], item['mtime_ns']), dir_fd=path_dir)
                outcome = settle(d, name, rel.rsplit('/', 1)[-1], item['plan'], h.hexdigest(),
                                 member.size, recheck)
            finally:
                if outcome != 'pushed':
                    try:
                        os.unlink(path, dir_fd=path_dir)
                    except FileNotFoundError:
                        pass
        finally:
            close(d)
            report(rel, outcome)
if done != set(items):
    raise ValueError('push archive is missing requested files')
"""


# Pull sender: archives exactly the requested regular files, refusing links, with each
# file's exact mtime and full mode for the controller to check against its listing. A
# file the request lists with an identity streams only while it still has it.
_TAR_CREATE_PROG = _TRANSFER_LIB + r"""
req = header()
with tarfile.open(fileobj=sys.stdout.buffer, mode='w|', format=tarfile.PAX_FORMAT) as tf:
    for name, listed in req['paths']:
        rel = safe(name)
        d = parent(req['root'], rel, False)
        try:
            path, path_dir = at(d, rel.rsplit('/', 1)[-1])
            if NT:
                parent(req['root'], rel, False)  # by name again, right before the open
                if os.lstat(path).st_file_attributes & 0x400:
                    raise linked(rel)
            source = os.open(path, os.O_RDONLY | BINARY | NOFOLLOW, dir_fd=path_dir)
        finally:
            close(d)
        with os.fdopen(source, 'rb') as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode):
                raise ValueError('not a regular file: ' + rel)
            if listed is not None and ident(st) != listed:
                raise ValueError('pull refused: ' + rel + ' changed after it was listed')
            info = tarfile.TarInfo(rel)
            info.size = st.st_size
            info.mode = stat.S_IMODE(st.st_mode)
            info.mtime = st.st_mtime_ns // 1000000000
            info.pax_headers = {'REMRUN.mtime_ns': str(st.st_mtime_ns)}
            tf.addfile(info, f)
"""


# Bootstrap only: verify a complete RRFRAME2 file payload before atomically installing the
# content-addressed remote helper. Kept self-contained because no remrun package exists remotely.
_INSTALL_RUNNER_PROG = r"""
import base64,binascii,hashlib,json,os,sys,tempfile
dest,expected=sys.argv[1],sys.argv[2]
data=sys.stdin.buffer.read()
nl=data.find(b"\n")
if nl<0: raise ValueError("no frame header line")
parts=data[:nl].split(b" ")
if len(parts)!=3 or parts[0]!=b"RRFRAME2": raise ValueError("bad frame header")
hlen,blen=int(parts[1]),int(parts[2])
rest=data[nl+1:]
if hlen<0 or blen<0 or hlen>1048576 or len(rest)!=hlen+blen:
    raise ValueError("frame size mismatch")
header=json.loads(rest[:hlen].decode("utf-8"))
body=base64.b64decode(rest[hlen:],validate=True)
digest=hashlib.sha256(body).hexdigest()
if header.get("kind")!="file" or header.get("v")!=2:
    raise ValueError("not a v2 file frame")
if len(body)!=header.get("decoded_length") or digest!=header.get("sha256"):
    raise ValueError("payload integrity mismatch")
if digest!=expected: raise ValueError("source digest mismatch")
parent=os.path.dirname(dest) or "."
os.makedirs(parent,exist_ok=True)
if os.path.islink(dest): raise ValueError("runner destination is a symlink")
reused=False
if os.path.isfile(dest):
    h=hashlib.sha256()
    with open(dest,"rb") as f:
        for chunk in iter(lambda:f.read(1048576),b""): h.update(chunk)
    reused=h.hexdigest()==expected
if not reused:
    fd,tmp=tempfile.mkstemp(prefix=".remrun-runner-",suffix=".tmp",dir=parent)
    try:
        with os.fdopen(fd,"wb") as f:
            f.write(body);f.flush();os.fsync(f.fileno())
        try: os.chmod(tmp,0o700)
        except OSError: pass
        os.replace(tmp,dest)
        try:
            d=os.open(parent,os.O_RDONLY)
            try: os.fsync(d)
            finally: os.close(d)
        except OSError: pass
    except BaseException:
        try: os.unlink(tmp)
        except OSError: pass
        raise
sys.stdout.write(json.dumps({"path":dest,"sha256":digest,"reused":reused}))
"""


class SSHPosixTransport(_SSHCommon):
    """POSIX backend over OpenSSH.

    Transfers stream file bytes through ``ssh`` (no rsync/scp dependency, so it
    works from a Windows controller too) and preserve mtimes so unchanged files
    classify as "same". The remote manifest is produced by piping the
    self-contained ``remote/runner.py`` into the remote ``python3``.
    """

    # --- path mapping -----------------------------------------------------
    def _expand_remote(self, path: str) -> str:
        """Expand a leading ``~`` using the remote $HOME captured during probe.

        Remote paths are shlex-quoted before use, which would otherwise prevent
        the remote shell from expanding ``~`` itself.
        """
        if self._remote_home and (path == "~" or path.startswith("~/")):
            return self._remote_home.rstrip("/") + path[1:]
        return path

    def _memory_guard_state_root(self) -> str:
        root = self._expand_remote(self.device.state_root).rstrip("/")
        if not root:
            raise TransportError("target state root is empty")
        if root == "~" or root.startswith("~/"):
            raise TransportError("remote home unknown")
        return root

    def _memory_guard_helper_path(self) -> str:
        return posixpath.join(
            self._memory_guard_state_root(),
            "helpers",
            "remrun_posix_memory_guard_v3.py",
        )

    def _ensure_memory_guard_helper(self) -> str:
        helper = self._memory_guard_helper_path()
        self.push_file(Path(__file__).parent / "_posix_telemetry.py", helper)
        return helper

    def _job_state_root(self) -> str:
        root = self._expand_remote(self.device.state_root).rstrip("/")
        if not root:
            raise TransportError("target state root is empty")
        if root == "~" or root.startswith("~/"):
            raise TransportError("remote home unknown")
        return root

    def _job_helper_sha256(self, remote_path: str) -> str:
        address = self._address_or_resolve()
        script = shlex.join(
            [
                self.device.remote_python or "python3",
                "-S",
                "-c",
                _REMOTE_HELPER_SHA256_SOURCE,
                remote_path,
            ]
        )
        proc = self._remote(address, script)
        if proc.returncode != 0:
            raise TransportError(
                f"hash helper {remote_path} failed: "
                f"{proc.stderr.decode('utf-8', 'replace').strip() or f'exit {proc.returncode}'}"
            )
        digest = proc.stdout.decode("ascii", "strict").strip().lower()
        if len(digest) != 64:
            raise TransportError(f"hash helper {remote_path} returned an invalid digest")
        try:
            int(digest, 16)
        except ValueError as exc:
            raise TransportError(
                f"hash helper {remote_path} returned an invalid digest"
            ) from exc
        return digest

    def _ensure_job_observer(self) -> tuple[str, str]:
        root = self._job_state_root()
        source = Path(__file__).parent / "_job_observer.py"
        digest = sha256_file(source)[:16]
        helper = posixpath.join(
            root, "helpers", f"remrun_job_observer_v1_{digest}.py"
        )
        # The name is content-addressed for bounded warm-path reuse, but existence
        # alone is not proof: verify the full helper bytes before launch/query.
        self._ensure_remote_helper_exact(source, helper)
        return root, helper

    def exec_observed(
        self,
        command: list[str],
        cwd: str,
        *,
        observation: JobObservation,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        on_stdout: StreamSink | None = None,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
    ) -> ExecResult:
        # Setup failure is known to precede user code, so fallback is safe and
        # executes the original command exactly once. A wrapper/run failure is
        # never retried because completion could already be partial or unknown.
        try:
            state_root, helper = self._ensure_job_observer()
            metadata = observation.encoded()
        except Exception as exc:
            result = self.exec(
                command,
                cwd,
                env=env,
                timeout=timeout,
                path_prepend=path_prepend,
                telemetry=telemetry,
                on_stdout=on_stdout,
                telemetry_request=telemetry_request,
                memory_reservation=memory_reservation,
            )
            return observation_warning(result, f"{type(exc).__name__}: {exc}")

        # Insert the observer immediately outside the established shell argv.
        # _exec_posix still owns env/PATH/cwd, the one login/profile boundary,
        # telemetry, timeout, exact exit, and schema-2 memory-guard handling.
        return self._exec_posix(
            command,
            cwd,
            env=env,
            timeout=timeout,
            path_prepend=path_prepend,
            telemetry=telemetry,
            on_stdout=on_stdout,
            telemetry_request=telemetry_request,
            memory_reservation=memory_reservation,
            observation_wrapper=(state_root, helper, metadata),
        )

    def query_observed_jobs(
        self, *, sample_interval: float = 0.2, timeout: float = 45.0,
        retirement: RegistryRetirement | None = None,
    ) -> dict[str, object]:
        address = self._address_or_resolve()
        state_root, helper = self._ensure_job_observer()
        script = shlex.join(
            [
                self.device.remote_python or "python3",
                "-S",
                helper,
                "query",
                "--state-root",
                state_root,
                "--sample-interval",
                str(float(sample_interval)),
                *(retirement.arguments() if retirement else ()),
            ]
        )
        # Deliberately bypass exec(): an observation query must not reserve,
        # renew, claim, or release the schema-2 memory-guard ledger.
        proc = self._remote(address, script, timeout=timeout)
        if proc.returncode == 255:
            raise TransportError(
                "ssh connection failed while querying active jobs: "
                + proc.stderr.decode("utf-8", "replace").strip()
            )
        return _parse_job_query_payload(proc.stdout, proc.stderr)

    def cancel_observed(
        self, observation: JobObservation, *, cwd: str, timeout: float = 30.0
    ) -> tuple[bool, bool | None, str]:
        state_root, helper = self._ensure_job_observer()
        result = self.exec_control(
            [self.device.remote_python or "python3", "-S", helper, "cancel",
             "--state-root", state_root, "--metadata-b64", observation.encoded()],
            cwd=cwd, timeout=timeout,
        )
        return _observer_cancel_outcome(result, observation)

    def _invoke_memory_admission(
        self, request: dict[str, object]
    ) -> dict[str, object]:
        address = self._address_or_resolve()
        helper = self._ensure_memory_guard_helper()
        script = shlex.join(
            [
                self.device.remote_python or "python3",
                helper,
                "--memory-admission",
                _encode_memory_admission_request(request),
            ]
        )
        proc = self._remote(address, script, timeout=60)
        if proc.returncode != 0:
            raise TransportError(
                "POSIX memory admission helper failed: "
                + (proc.stderr.decode("utf-8", "replace").strip()
                   or f"exit {proc.returncode}")
            )
        payload = _extract_memory_admission(proc.stdout.decode("utf-8", "replace"))
        if payload is None:
            raise TransportError("POSIX memory admission helper emitted no result")
        return payload

    def remote_project_path(self, project: ProjectContext) -> str:
        root = self._expand_remote(self.device.project_root).rstrip("/")
        return f"{root}/{project.project_id}"

    def remote_join(self, remote_root: str, rel_posix: str) -> str:
        if rel_posix in ("", "."):
            return remote_root.rstrip("/")
        return f"{remote_root.rstrip('/')}/{rel_posix.strip('/')}"

    # --- diagnostics ------------------------------------------------------
    def probe(self) -> ProbeResult:
        failure_details = []
        for address in self.device.all_addresses():
            try:
                proc = self._run(
                    [*self._ssh_base(address, connect_timeout=8),
                     'echo remrun-ok && uname -s && printf %s "$HOME"'],
                    timeout=20,
                )
            except TransportError as exc:
                failure_details.append(str(exc))
                continue
            if proc.returncode == 0 and b"remrun-ok" in proc.stdout:
                lines = proc.stdout.decode("utf-8", "replace").splitlines()
                remote_os = lines[1].strip().lower() if len(lines) > 1 else None
                self._remote_home = lines[2].strip() if len(lines) > 2 else None
                self._address = address
                return ProbeResult(reachable=True, address=address,
                                   detail="ssh ok", remote_os=remote_os)
            failure_details.append(
                (proc.stderr or proc.stdout).decode("utf-8", "replace").strip()
                or f"exit {proc.returncode}"
            )
        return ProbeResult(
            reachable=False, address=None, detail=_best_probe_detail(failure_details)
        )

    def sample_load(self) -> float | None:
        """Current interval CPU utilization %, or unknown.

        Never substitute load-average/core: that is scheduler demand, not a
        utilization percentage suitable for ``--auto`` ranking.
        """
        try:
            address = self._address_or_resolve()
        except TransportError:
            return None
        py = self.device.remote_python or "python3"
        try:
            proc = self._run(
                [
                    *self._ssh_base(address, connect_timeout=8),
                    f"{shlex.quote(py)} -c {shlex.quote(_POSIX_CPU_BUSY_PROBE)}",
                ],
                timeout=8,
            )
        except TransportError:
            return None
        if proc.returncode != 0:
            return None
        try:
            value = float(proc.stdout.decode("utf-8", "replace").strip())
        except (ValueError, IndexError):
            return None
        return value if 0.0 <= value <= 100.0 else None

    def install_versioned_runner(
        self, source: bytes, remote_path: str, expected_sha256: str
    ) -> None:
        address = self._address_or_resolve()
        frame = encode_file_frame(
            source, transfer_id=f"runner-{expected_sha256}", mode=0o700)
        script = (
            f"{shlex.quote(self.device.remote_python)} -c "
            f"{shlex.quote(_INSTALL_RUNNER_PROG)} {shlex.quote(remote_path)} "
            f"{shlex.quote(expected_sha256)}"
        )
        proc = self._remote(address, script, input_bytes=frame, timeout=60)
        if proc.returncode != 0:
            raise TransportError(
                "versioned runner install failed: "
                + proc.stderr.decode("utf-8", "replace").strip()
            )

    def _ensure_durable_runner(self) -> tuple[str, str]:
        if self._durable_runner_cache is not None:
            return self._durable_runner_cache
        root = self._job_state_root()
        source = Path(__file__).parent / "_durable_runner.py"
        helper = posixpath.join(root, "helpers", "remrun_durable_runner_v1.py")
        self._ensure_remote_helper_exact(source, helper)
        self._durable_runner_cache = (root, helper)
        return self._durable_runner_cache

    def _durable_control(
        self, operation: str, *, run_id: str | None = None,
        resume_token: str | None = None, include_logs: bool = False,
        input_bytes: bytes | None = None, timeout: float = 60.0,
    ) -> dict[str, object]:
        resume_token_arg = _durable_resume_token_arg(operation, resume_token)
        address = self._address_or_resolve()
        root, helper = self._ensure_durable_runner()
        argv = [
            self.device.remote_python or "python3", "-S", helper, operation,
            "--state-root", root,
        ]
        if run_id is not None:
            # Bound like the token: argv construction must not depend on a value
            # generated elsewhere never starting with '-'.
            argv.append(f"--run-id={run_id}")
        if resume_token_arg is not None:
            argv.append(resume_token_arg)
        if include_logs:
            argv.append("--include-logs")
        proc = self._remote(address, shlex.join(argv), input_bytes=input_bytes, timeout=timeout)
        if proc.returncode != 0:
            detail = proc.stderr.decode("utf-8", "replace").strip()
            if proc.returncode == 255:
                raise TransportError(
                    f"ssh connection failed during durable {operation}: {detail}"
                )
            error = f"durable {operation} failed: {detail or f'exit {proc.returncode}'}"
            if operation == "status":
                raise DurableStateError(error)
            raise TransportError(error)
        try:
            payload = json.loads(proc.stdout.decode("utf-8", "strict"))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise TransportError(f"durable {operation} returned malformed JSON") from exc
        if not isinstance(payload, dict):
            raise TransportError(f"durable {operation} returned a non-object")
        return payload

    def launch_durable(
        self, command: list[str], cwd: str, *, run_id: str, resume_token: str,
        observation: JobObservation, controller: str, project_id: str,
        max_log_bytes: int, created_at: str,
        env: dict[str, str] | None = None, path_prepend: list[str] | None = None,
        telemetry: bool = False, telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
        target_acceptance: dict[str, object] | None = None,
    ) -> tuple[dict[str, object], dict[str, object]]:
        try:
            root, observer = self._ensure_job_observer()
            durable_root, _durable = self._ensure_durable_runner()
        except DurablePrestartError:
            raise
        except TransportError as exc:
            # Only helper files have been written; nothing was launched, so the
            # command has conclusively not started and the run needs no fence.
            raise DurablePrestartError(
                f"durable helper setup failed before launch: {exc}", exit_code=4
            ) from exc
        if durable_root != root:
            raise TransportError("durable and observer state roots disagree")
        ready_path = posixpath.join(root, "durable-runs", run_id, "observer-ready.json")
        start_gate_path = posixpath.join(root, "durable-runs", run_id, "start-gate.json")
        started_path = posixpath.join(root, "durable-runs", run_id, "started.json")

        parts: list[str] = []
        for key, value in (env or {}).items():
            parts.append(f"export {key}={shlex.quote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ":".join(shlex.quote(self._expand_remote(p)) for p in path_prepend)
            parts.append(f'export PATH={joined}:"$PATH"')
        parts.append(f"cd {shlex.quote(cwd)} && {shlex.join(command)}")
        inner = "; ".join(parts)
        shell_flag = "-lc" if self.device.login_shell else "-c"
        user_argv = [self.device.shell, shell_flag, inner]
        observed_argv = [
            self.device.remote_python or "python3", "-S", observer, "run",
            "--state-root", root, "--metadata-b64", observation.encoded(),
            "--ready-file", ready_path, "--", *user_argv,
        ]
        if target_acceptance is not None:
            observed_argv[8:8] = [
                "--start-gate-file", start_gate_path,
                "--started-file", started_path,
            ]
        final_argv = observed_argv
        execution: dict[str, object] = {"platform": "POSIX", "telemetry": "none"}

        reservation = memory_reservation
        if self.memory_guard is not None:
            if reservation is None:
                raise TransportError("durable guarded launch requires a reserved memory lease")
            helper = self._ensure_memory_guard_helper()
            renewal = self.renew_memory_guard(reservation)
            if not renewal.admitted:
                detail = str(
                    renewal.payload.get("detail")
                    or renewal.reason
                    or "memory guard renewal refused"
                )
                raise DurablePrestartError(detail)
            reservation = renewal.reservation
            assert reservation is not None
            guard_token = uuid.uuid4().hex
            final_argv = [
                self.device.remote_python or "python3",
                *_guarded_helper_args(
                    helper, self.memory_guard, reservation, guard_token,
                    detailed=telemetry_request is not None, telemetry=telemetry,
                ),
                *observed_argv,
            ]
            execution.update(
                guard_token=guard_token,
                memory_reservation=reservation.as_dict(include_token=True),
                telemetry=(
                    "detailed"
                    if telemetry_request is not None
                    else "legacy" if telemetry else "none"
                ),
            )
        elif telemetry_request is not None:
            helper = posixpath.join(root, "helpers", "remrun_posix_telemetry_v1.py")
            self.push_file(Path(__file__).parent / "_posix_telemetry.py", helper)
            final_argv = [
                self.device.remote_python or "python3", helper, "--detailed", "--",
                *observed_argv,
            ]
            execution["telemetry"] = "detailed"
        elif telemetry:
            final_argv = [
                self.device.remote_python or "python3", "-c",
                _POSIX_TELEMETRY_SAMPLER, "--", *observed_argv,
            ]
            execution["telemetry"] = "legacy"

        spec = {
            "schema": 1, "run_id": run_id, "resume_token": resume_token,
            "controller": controller, "project_id": project_id,
            "target": self.device.name, "command_sha256": observation.command_sha256,
            "argv": final_argv, "ready_path": ready_path,
            "max_log_bytes": max_log_bytes,
            "created_at": created_at,
        }
        if target_acceptance is not None:
            spec["acceptance"] = {
                **target_acceptance,
                "schema": 1,
                "start_gate_path": start_gate_path,
                "started_path": started_path,
            }
        raw = json.dumps(spec, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        try:
            status = self._durable_control("launch", input_bytes=raw, timeout=45.0)
        except TransportError as launch_exc:
            try:
                status = self.durable_status(run_id, resume_token)
            except TransportError as status_exc:
                raise TransportError(
                    f"durable launch failed: {launch_exc}; "
                    f"status reconciliation failed: {status_exc}"
                ) from launch_exc
            if not status.get("acknowledged"):
                raise TransportError("durable launch connection was lost before acknowledgement")
            status = dict(status)
            status["detached_after_ack"] = True
        return status, execution

    def durable_status(
        self, run_id: str, resume_token: str, *, include_logs: bool = False
    ) -> dict[str, object]:
        return self._durable_control(
            "status", run_id=run_id, resume_token=resume_token,
            include_logs=include_logs, timeout=60.0,
        )

    def durable_cleanup(self, run_id: str, resume_token: str) -> dict[str, object]:
        return self._durable_control(
            "cleanup", run_id=run_id, resume_token=resume_token, timeout=60.0
        )

    def runner_rpc(self, runner_path: str, state_root: str, request_frame: bytes) -> bytes:
        address = self._address_or_resolve()
        script = (
            f"{shlex.quote(self.device.remote_python)} {shlex.quote(runner_path)} "
            f"rpc {shlex.quote(state_root)}"
        )
        proc = self._remote(address, script, input_bytes=request_frame, timeout=60)
        if proc.returncode != 0:
            raise TransportError(
                "versioned runner RPC failed: "
                + proc.stderr.decode("utf-8", "replace").strip()
            )
        return proc.stdout

    def runner_stream_argv(
        self, runner_path: str, state_root: str, operation: str,
        arguments: list[str] | None = None,
    ) -> list[str]:
        address = self._address_or_resolve()
        values = [runner_path, operation, state_root, *(arguments or [])]
        script = " ".join([
            shlex.quote(self.device.remote_python),
            *(shlex.quote(value) for value in values),
        ])
        return [*self._ssh_base(address), script]

    # --- execution --------------------------------------------------------
    def exec(self, command, cwd, env=None, timeout=None, path_prepend=None,  # noqa: ANN001
             telemetry=False, on_stdout=None,
             telemetry_request: TelemetryRequest | None = None,
             memory_reservation: MemoryReservation | None = None) -> ExecResult:
        return self._exec_posix(
            command, cwd, env=env, timeout=timeout, path_prepend=path_prepend,
            telemetry=telemetry, on_stdout=on_stdout,
            telemetry_request=telemetry_request, memory_reservation=memory_reservation,
        )

    def exec_control(
        self,
        command: list[str],
        cwd: str,
        *,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
    ) -> ExecResult:
        """Run a target-control helper without touching the memory ledger."""
        address = self._address_or_resolve()
        parts: list[str] = []
        for key, value in (env or {}).items():
            parts.append(f"export {key}={shlex.quote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ":".join(shlex.quote(self._expand_remote(p)) for p in path_prepend)
            parts.append(f'export PATH={joined}:"$PATH"')
        parts.append(f"cd {shlex.quote(self._expand_remote(cwd))} && {shlex.join(command)}")
        shell_flag = "-lc" if self.device.login_shell else "-c"
        proc = self._remote(
            address,
            f"{self.device.shell} {shell_flag} {shlex.quote('; '.join(parts))}",
            timeout=timeout,
        )
        stdout = proc.stdout.decode("utf-8", "replace")
        stderr = proc.stderr.decode("utf-8", "replace")
        if proc.returncode == 255:
            raise TransportError(f"ssh connection failed (exit 255): {stderr.strip()}")
        return ExecResult(proc.returncode, stdout, stderr)

    def _exec_posix(
        self, command, cwd, env=None, timeout=None, path_prepend=None,  # noqa: ANN001
        telemetry=False, on_stdout=None,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
        observation_wrapper: tuple[str, str, str] | None = None,
    ) -> ExecResult:
        try:
            address = self._address_or_resolve()
        except TransportError as exc:
            if self.memory_guard is None:
                raise
            guard = _controller_guard_refusal(
                self.memory_guard, "transport_unavailable", str(exc), memory_reservation
            )
            return ExecResult(_GUARD_HELPER_EXIT, "", str(exc) + "\n", None, guard)

        reservation = memory_reservation
        if self.memory_guard is not None and reservation is None:
            admission = self.reserve_memory_guard()
            if not admission.admitted:
                return _admission_exec_refusal(self.memory_guard, admission)
            reservation = admission.reservation
        elif self.memory_guard is None and reservation is not None:
            raise TransportError("memory reservation supplied for an unguarded target")

        parts: list[str] = []
        for key, value in (env or {}).items():
            parts.append(f"export {key}={shlex.quote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ":".join(shlex.quote(self._expand_remote(p)) for p in path_prepend)
            parts.append(f'export PATH={joined}:"$PATH"')
        parts.append(f"cd {shlex.quote(cwd)} && {shlex.join(command)}")
        inner = "; ".join(parts)

        # A login shell makes the remote PATH match the user's normal environment
        # (e.g. Homebrew's Rscript), which a bare non-interactive ssh shell omits.
        shell_flag = "-lc" if self.device.login_shell else "-c"
        run_argv = [self.device.shell, shell_flag, inner]
        if observation_wrapper is not None:
            state_root, helper, metadata = observation_wrapper
            run_argv = [
                self.device.remote_python or "python3",
                "-S",
                helper,
                "run",
                "--state-root",
                state_root,
                "--metadata-b64",
                metadata,
                "--",
                *run_argv,
            ]
        detailed = telemetry_request is not None
        detailed_error = ""
        guard_token: str | None = None

        if self.memory_guard is not None:
            guard_token = uuid.uuid4().hex
            try:
                wrapper_remote = self._ensure_memory_guard_helper()
                assert reservation is not None
                renewal = self.renew_memory_guard(reservation)
                if not renewal.admitted:
                    self.release_memory_guard(reservation, reserved_only=True)
                    return _admission_exec_refusal(
                        self.memory_guard, renewal, reservation
                    )
                reservation = renewal.reservation
                assert reservation is not None
                helper_args = _guarded_helper_args(
                    wrapper_remote,
                    self.memory_guard,
                    reservation,
                    guard_token,
                    detailed=detailed,
                    telemetry=telemetry,
                )
                script = shlex.join(
                    [
                        self.device.remote_python or "python3",
                        *helper_args,
                        *run_argv,
                    ]
                )
            except Exception as exc:
                if reservation is not None:
                    self.release_memory_guard(reservation, reserved_only=True)
                detail = f"required memory guard staging failed: {type(exc).__name__}: {exc}"
                guard = _controller_guard_refusal(
                    self.memory_guard, "helper_unavailable", detail, reservation
                )
                return ExecResult(
                    _GUARD_HELPER_EXIT, "", detail + "\n", None, guard
                )
        elif detailed:
            try:
                state_root = self._expand_remote(self.device.state_root).rstrip("/")
                if not state_root:
                    raise TransportError("target state root is empty")
                if state_root == "~" or state_root.startswith("~/"):
                    raise TransportError("remote home unknown")
                wrapper_remote = posixpath.join(
                    state_root,
                    "helpers",
                    "remrun_posix_telemetry_v1.py",
                )
                self.push_file(Path(__file__).parent / "_posix_telemetry.py", wrapper_remote)
                script = shlex.join(
                    [
                        self.device.remote_python or "python3",
                        wrapper_remote,
                        "--detailed",
                        "--",
                        *run_argv,
                    ]
                )
            except Exception as exc:
                detailed_error = f"detailed telemetry staging failed: {type(exc).__name__}: {exc}"
                if observation_wrapper is not None:
                    script = shlex.join(run_argv)
                elif self.device.login_shell:
                    script = f"{self.device.shell} -lc {shlex.quote(inner)}"
                else:
                    script = inner
        elif telemetry:
            # Wrap the (unchanged) shell invocation in the stdlib rusage sampler.
            measured = shlex.join(run_argv)
            script = (
                f"{shlex.quote(self.device.remote_python)} -c "
                f"{shlex.quote(_POSIX_TELEMETRY_SAMPLER)} -- {measured}"
            )
        elif observation_wrapper is not None:
            script = shlex.join(run_argv)
        elif self.device.login_shell:
            script = f"{self.device.shell} -lc {shlex.quote(inner)}"
        else:
            script = inner

        try:
            proc = self._remote(address, script, timeout=timeout, on_stdout=on_stdout)
        finally:
            if self.memory_guard is not None and reservation is not None:
                self.release_memory_guard(reservation, reserved_only=True)
        stderr = proc.stderr.decode("utf-8", "replace")
        stdout = proc.stdout.decode("utf-8", "replace")
        telem = None
        if detailed:
            if detailed_error:
                telem = _unavailable_detailed_telemetry("posix", detailed_error)
            else:
                stderr, telem = _extract_telemetry(stderr)
                if telem is None:
                    telem = _unavailable_detailed_telemetry(
                        "posix", "detailed telemetry helper emitted no result"
                    )
        elif telemetry:
            stderr, telem = _extract_telemetry(stderr)

        if guard_token is not None:
            # A valid private guard result distinguishes a real command exit 255
            # from OpenSSH's connection-failure status.
            return _finalize_guarded_result(
                helper_exit_code=proc.returncode,
                stdout=stdout,
                stderr=stderr,
                token=guard_token,
                reservation=reservation,
                telemetry=telem,
                platform_name="POSIX",
            )
        if proc.returncode == 255:
            raise TransportError(
                f"ssh connection failed (exit 255): {stderr.strip()}"
            )
        return ExecResult(proc.returncode, stdout, stderr, telem)

    # --- filesystem -------------------------------------------------------
    def ensure_remote_dir(self, remote_path: str) -> None:
        address = self._address_or_resolve()
        proc = self._remote(address, f"mkdir -p {shlex.quote(remote_path)}")
        if proc.returncode != 0:
            raise TransportError(f"mkdir -p failed: {proc.stderr.decode('utf-8', 'replace')}")

    def _python_command(self, *args: str) -> str:
        return shlex.join([self.device.remote_python or "python3", "-S", "-c", _STDIN_PROGRAM, *args])

    def materialize_shared_input(
        self, storage_root: str, source_path: str, remote_path: str, *,
        storage_id: str, expected_bytes: int, expected_sha256: str,
    ) -> dict[str, Any]:
        address = self._address_or_resolve()
        script = shlex.join([
            self.device.remote_python or "python3", "-S", "-c",
            _MATERIALIZE_SHARED_INPUT_PROG, storage_root, source_path, remote_path,
            storage_id, str(expected_bytes), expected_sha256,
        ])
        proc = self._remote(address, script)
        return _shared_input_receipt(proc, remote_path, expected_bytes, expected_sha256)

    def _download_command(self, remote_path: str) -> str:
        return f"cat {shlex.quote(remote_path)}"

    def read_small_file(self, remote_path: str, max_bytes: int) -> bytes:
        limit = _validate_small_file_limit(max_bytes)
        address = self._address_or_resolve()
        script = (
            f"{shlex.quote(self.device.remote_python)} -c "
            f"{shlex.quote(_READ_SMALL_FILE_PROG)} "
            f"{shlex.quote(remote_path)} {limit}"
        )
        proc = self._remote(address, script)
        if proc.returncode != 0:
            raise _small_file_remote_error(
                remote_path, limit, proc.returncode, proc.stderr
            )
        data = proc.stdout
        if len(data) > limit:
            raise TransportError(
                f"small file exceeds {limit} byte limit: {remote_path}"
            )
        return data

    def delete_remote(self, remote_path: str) -> None:
        address = self._address_or_resolve()
        path = self._expand_remote(remote_path)
        proc = self._remote(address, f"rm -f {shlex.quote(path)}")
        if proc.returncode != 0:
            raise TransportError(
                f"delete {remote_path} failed: {proc.stderr.decode('utf-8', 'replace')}"
            )

    def remote_path_exists(self, remote_path: str) -> bool:
        return self._probe_path(remote_path, directory=False)

    def remote_dir_exists(self, remote_path: str) -> bool:
        return self._probe_path(remote_path, directory=True)

    def _probe_path(self, remote_path: str, *, directory: bool) -> bool:
        address = self._address_or_resolve()
        p = self._expand_remote(remote_path)
        proc = self._remote(address, shlex.join([
            self.device.remote_python, "-S", "-c", _PATH_EXISTS_PROG, p, *(["dir"] if directory else []),
        ]))
        return _path_exists_result(remote_path, proc)

    def resolve_managed_executable(
        self,
        bindir: str,
        requested: str,
        *,
        managed_root: str | None = None,
        configured_root: str | None = None,
    ) -> str:
        address = self._address_or_resolve()
        argv = [
            self.device.remote_python or "python3",
            "-S",
            "-c",
            _RESOLVE_MANAGED_EXECUTABLE_PROG,
            self._expand_remote(bindir),
            requested,
            self._expand_remote(managed_root) if managed_root else "",
            self._expand_remote(configured_root) if configured_root else "",
        ]
        proc = self._remote(address, shlex.join(argv), timeout=30.0)
        if proc.returncode != 0:
            detail = proc.stderr.decode("utf-8", "replace").strip()
            raise TransportError(
                detail or f"managed environment executable is missing or not executable: {requested!r}"
            )
        resolved = proc.stdout.decode("utf-8", "replace").strip()
        if not resolved or "\n" in resolved or not posixpath.isabs(resolved):
            raise TransportError("target returned an invalid managed executable path")
        return resolved

    def remote_temp_dir(self, prefix: str = "remrun-fleet") -> str:
        address = self._address_or_resolve()
        path = f"/tmp/{prefix}-{uuid.uuid4().hex[:8]}"
        proc = self._remote(address, f"mkdir -p {shlex.quote(path)}")
        if proc.returncode != 0:
            raise TransportError(f"remote_temp_dir failed: {proc.stderr.decode('utf-8', 'replace')}")
        return path

    def remove_remote_tree(self, remote_path: str) -> None:
        address = self._address_or_resolve()
        path = self._expand_remote(remote_path)
        quoted = shlex.quote(path)
        proc = self._remote(address, f"rm -rf {quoted} && test ! -e {quoted}")
        if proc.returncode != 0:
            raise TransportError(
                f"remote tree deletion failed: {proc.stderr.decode('utf-8', 'replace')}"
            )

    def _runner(self, request: dict[str, Any]) -> subprocess.CompletedProcess:
        """Run one legacy runner request on the target."""
        # The runner source and the request reach the remote python on stdin.
        address = self._address_or_resolve()
        script = f"{shlex.quote(self.device.remote_python)} -"
        return self._remote(address, script, input_bytes=_runner_program(request))

    def manifest(
        self, remote_root, exclude_patterns, hash_below_bytes=0, *, include_paths=(),
        unhashed=(),
    ) -> Manifest:  # noqa: ANN001
        proc = self._runner({
            "op": "manifest",
            "root": remote_root,
            "exclude": list(exclude_patterns),
            "hash_below_bytes": int(hash_below_bytes),
            "include_paths": list(include_paths),
            "unhashed": list(unhashed),
        })
        return _manifest_result(proc)

    def hash_entry(self, remote_path: str) -> FileEntry:
        return _hash_entry_result(remote_path, self._runner({"op": "hash_file", "path": remote_path}))

    def work_probe(self, remote_path: str) -> dict[str, Any]:
        return _work_probe_result(self._runner({"op": "work_probe", "path": remote_path}))

    def nonregular_paths(self, remote_root: str, paths: Iterable[str]) -> list[str]:
        return _nonregular_result(self._runner(
            {"op": "nonregular", "root": remote_root, "paths": list(paths)}
        ))

    def work_tree(
        self, action: str, state_root: str, work_id: str, owner: str | None,
        unmarked: bool = False,
    ) -> dict[str, Any]:
        return _work_tree_result(
            self._runner(_work_tree_request(action, state_root, work_id, owner, unmarked))
        )

    def input_cache(self, request: dict[str, Any]) -> dict[str, Any]:
        return _input_cache_result(self._runner({"op": "input_cache", **request}))


class SSHPowerShellTransport(_SSHCommon):
    """Windows backend over OpenSSH + PowerShell.

    Commands and filesystem ops are sent as PowerShell scripts via
    ``-EncodedCommand`` (base64 UTF-16LE), which protects the remote launcher
    boundary regardless of the configured OpenSSH default shell. The exact public
    command surface is native applications and positional-data ``.ps1`` entry
    points. PowerShell-language commands and top-level ``.cmd``/``.bat`` commands
    are rejected before user code because their parameter/argv semantics cannot be
    represented exactly. Single-file transfers stream raw bytes over SSH stdin or stdout.

    The PowerShell transport keeps quoting and telemetry handling generic;
    deployment validation belongs in the user's own fleet notes/config.
    """

    # --- path mapping -----------------------------------------------------
    def _ps_exe(self) -> str:
        shell = self.device.shell
        return shell if shell in ("pwsh", "powershell") else "powershell"

    def _expand_remote(self, path: str) -> str:
        if self._remote_home and path[:1] == "~" and (len(path) == 1 or path[1] in "/\\"):
            return self._remote_home.rstrip("\\/") + path[1:].replace("/", "\\")
        return path

    def _job_state_root(self) -> str:
        root = self._expand_remote(self.device.state_root).rstrip("\\/")
        if not root:
            raise TransportError("target state root is empty")
        if root == "~" or root.startswith(("~/", "~\\")):
            raise TransportError("remote home unknown")
        return root

    def _job_helper_sha256(self, remote_path: str) -> str:
        address = self._address_or_resolve()
        py = _ps_squote(self.device.remote_python or "python")
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"& {py} '-S' '-c' {_ps_squote(_REMOTE_HELPER_SHA256_SOURCE)} "
            f"{_ps_squote(remote_path)}\n"
            "exit $LASTEXITCODE"
        )
        proc = self._ps_remote(address, script)
        if proc.returncode != 0:
            raise TransportError(
                f"hash helper {remote_path} failed: "
                f"{proc.stderr.decode('utf-8', 'replace').strip() or f'exit {proc.returncode}'}"
            )
        digest = proc.stdout.decode("ascii", "strict").strip().lower()
        if len(digest) != 64:
            raise TransportError(f"hash helper {remote_path} returned an invalid digest")
        try:
            int(digest, 16)
        except ValueError as exc:
            raise TransportError(
                f"hash helper {remote_path} returned an invalid digest"
            ) from exc
        return digest

    def _ensure_job_observer(self) -> tuple[str, str]:
        root = self._job_state_root()
        source = Path(__file__).parent / "_job_observer.py"
        digest = sha256_file(source)[:16]
        helper = self.native_join(
            root, "helpers", f"remrun_job_observer_v1_{digest}.py"
        )
        self._ensure_remote_helper_exact(source, helper)
        return root, helper

    def exec_observed(
        self,
        command: list[str],
        cwd: str,
        *,
        observation: JobObservation,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
        telemetry: bool = False,
        on_stdout: StreamSink | None = None,
        telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
    ) -> ExecResult:
        self.validate_command(command)
        boundary_marker, batch_marker, language_marker, not_found_marker = (
            _ps_boundary_markers(uuid.uuid4().hex)
        )
        try:
            state_root, helper = self._ensure_job_observer()
            metadata = observation.encoded()
            child = _ps_command_argv(
                self._ps_exe(), command, boundary_marker=boundary_marker
            )
        except Exception as exc:
            result = self.exec(
                command,
                cwd,
                env=env,
                timeout=timeout,
                path_prepend=path_prepend,
                telemetry=telemetry,
                on_stdout=on_stdout,
                telemetry_request=telemetry_request,
                memory_reservation=memory_reservation,
            )
            return observation_warning(result, f"{type(exc).__name__}: {exc}")

        exit_token = uuid.uuid4().hex
        wrapped = [
            self.device.remote_python or "python",
            "-S",
            helper,
            "run",
            "--state-root",
            state_root,
            "--metadata-b64",
            metadata,
            "--exit-token",
            exit_token,
            "--",
            *child,
        ]
        try:
            result = self.exec(
                wrapped,
                cwd,
                env=env,
                timeout=timeout,
                path_prepend=path_prepend,
                telemetry=telemetry,
                on_stdout=on_stdout,
                telemetry_request=telemetry_request,
                memory_reservation=memory_reservation,
                _allow_observed_breakaway=True,
            )
        except KeyboardInterrupt as interrupted:
            cancelled = False
            detail = "Windows owned-job cancellation is unconfirmed"
            try:
                cancelled, _signals_sent, refusal = self.cancel_observed(
                    observation, cwd=cwd, timeout=15.0
                )
                if cancelled:
                    detail = "Windows owned job cancelled; escaped work remains unproved"
                elif refusal:
                    detail += f": {refusal}"
            except Exception as exc:
                detail += f": {type(exc).__name__}: {exc}"
            raise CommandCancelledError(detail, owned_job_cancelled=cancelled) from interrupted
        finally:
            proc = self._interrupted_stream
            self._interrupted_stream = None
            if proc is not None:
                _kill_stream_process(proc, process_group=True)
                try:
                    proc.wait(timeout=0.2)
                except subprocess.TimeoutExpired:
                    pass
        if batch_marker in result.stderr:
            raise CommandNotStartedError(_WINDOWS_BATCH_UNSUPPORTED)
        if language_marker in result.stderr:
            raise CommandNotStartedError(_WINDOWS_POWERSHELL_COMMAND_UNSUPPORTED)
        if not_found_marker in result.stderr:
            raise CommandNotStartedError(_WINDOWS_COMMAND_NOT_FOUND)
        marker = f"__REMRUN_OBSERVED_EXIT_{exit_token}__"
        stderr, code = _extract_windows_exit_marker(result.stderr, marker)
        if code is None:
            raise TransportError("Windows observer omitted command completion; completion is unknown")
        return replace(result, stderr=stderr, exit_code=code)

    def query_observed_jobs(
        self, *, sample_interval: float = 0.2, timeout: float = 45.0,
        retirement: RegistryRetirement | None = None,
    ) -> dict[str, object]:
        if self._ps_exe().lower() == "powershell":
            raise TransportError(_WINDOWS_POWERSHELL_UNSUPPORTED)
        address = self._address_or_resolve()
        state_root, helper = self._ensure_job_observer()
        extra = "".join(" " + _ps_squote(arg) for arg in retirement.arguments()) if retirement else ""
        py = _ps_squote(self.device.remote_python or "python")
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"& {py} '-S' {_ps_squote(helper)} 'query' '--state-root' "
            f"{_ps_squote(state_root)} '--sample-interval' "
            f"{_ps_squote(str(float(sample_interval)))}{extra}\n"
            "exit $LASTEXITCODE"
        )
        # Raw control path: do not touch the memory-guard ledger or register the query.
        proc = self._ps_remote(address, script, timeout=timeout)
        if proc.returncode == 255:
            raise TransportError(
                "ssh connection failed while querying active jobs: "
                + proc.stderr.decode("utf-8", "replace").strip()
            )
        return _parse_job_query_payload(proc.stdout, proc.stderr)

    def cancel_observed(
        self, observation: JobObservation, *, cwd: str, timeout: float = 30.0
    ) -> tuple[bool, bool | None, str]:
        state_root, helper = self._ensure_job_observer()
        result = self.exec_control(
            [self.device.remote_python or "python", "-S", helper, "cancel",
             "--state-root", state_root, "--metadata-b64", observation.encoded()],
            cwd=cwd, timeout=timeout,
        )
        return _observer_cancel_outcome(result, observation)

    def remote_project_path(self, project: ProjectContext) -> str:
        root = self._expand_remote(self.device.project_root).rstrip("\\/")
        return root + "\\" + project.project_id.replace("/", "\\")

    def remote_join(self, remote_root: str, rel_posix: str) -> str:
        if rel_posix in ("", "."):
            return remote_root.rstrip("\\/")
        return remote_root.rstrip("\\/") + "\\" + rel_posix.strip("/").replace("/", "\\")

    def validate_command(self, command: list[str]) -> None:
        if self._ps_exe().lower() == "powershell":
            raise CommandNotStartedError(_WINDOWS_POWERSHELL_UNSUPPORTED)
        _reject_explicit_windows_batch(command)

    def validate_command_context(
        self,
        command: list[str],
        *,
        env: dict[str, str] | None = None,
        path_prepend: list[str] | None = None,
    ) -> None:
        """Resolve a bare Windows command before reconciliation mutates either tree.

        Missing commands are deferred because reconciliation may install an explicit
        project executable or script. The same guard runs again in the dispatching
        process and then treats a still-missing command as conclusively not started.
        """
        self.validate_command(command)
        if not command:
            raise CommandNotStartedError("ssh-powershell command must not be empty")
        address = self._address_or_resolve()
        boundary_marker, batch_marker, language_marker, _not_found_marker = (
            _ps_boundary_markers(uuid.uuid4().hex)
        )
        lines = ["$ErrorActionPreference = 'Stop'"]
        for key, value in (env or {}).items():
            lines.append(f"$env:{key} = {_ps_squote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ";".join(self._expand_remote(path) for path in path_prepend) + ";"
            lines.append(f"$env:PATH = {_ps_squote(joined)} + $env:PATH")
        lines.extend(
            _ps_command_boundary_guard(
                command[0], marker=boundary_marker, reject_missing=False
            )
        )
        lines.append("exit 0")
        proc = self._ps_remote(address, "\n".join(lines), timeout=30.0)
        stderr = proc.stderr.decode("utf-8", "replace")
        if batch_marker in stderr:
            raise CommandNotStartedError(_WINDOWS_BATCH_UNSUPPORTED)
        if language_marker in stderr:
            raise CommandNotStartedError(_WINDOWS_POWERSHELL_COMMAND_UNSUPPORTED)
        if proc.returncode == 255:
            raise TransportError(
                "ssh connection failed during PowerShell command validation: "
                + stderr.strip()
            )
        if proc.returncode != 0:
            raise TransportError(
                "PowerShell command validation failed: "
                + (stderr.strip() or f"exit {proc.returncode}")
            )

    def command_start_requires_confirmation(self) -> bool:
        # A bare token is resolved inside the target PowerShell process. Until the
        # command-type guard returns, dispatch does not prove user code started.
        return True

    def _ps_remote(self, address: str, script: str, input_bytes: bytes | None = None,
                   timeout: float | None = None,
                   on_stdout: StreamSink | None = None) -> subprocess.CompletedProcess:
        cmd = _ps_remote_command(self._ps_exe(), script)
        return self._remote(address, cmd, input_bytes=input_bytes, timeout=timeout,
                            on_stdout=on_stdout)

    # --- diagnostics ------------------------------------------------------
    def probe(self) -> ProbeResult:
        if self._ps_exe().lower() == "powershell":
            return ProbeResult(
                reachable=False,
                address=None,
                detail=_WINDOWS_POWERSHELL_UNSUPPORTED,
                remote_os="windows",
            )
        script = (
            "Write-Output 'remrun-ok'; "
            "Write-Output ([System.Environment]::OSVersion.Platform.ToString()); "
            "Write-Output $env:USERPROFILE; "
            "Write-Output $PSVersionTable.PSVersion.ToString()"
        )
        encoded = _ps_remote_command(self._ps_exe(), script)
        failure_details = []
        for address in self.device.all_addresses():
            try:
                proc = self._run([*self._ssh_base(address, connect_timeout=8), encoded], timeout=30)
            except TransportError as exc:
                failure_details.append(str(exc))
                continue
            if proc.returncode == 0 and b"remrun-ok" in proc.stdout:
                lines = [ln.strip() for ln in proc.stdout.decode("utf-8", "replace").splitlines()
                         if ln.strip()]
                version_text = lines[3] if len(lines) > 3 else ""
                try:
                    version = tuple(int(part) for part in version_text.split(".")[:2])
                except ValueError:
                    version = ()
                if len(version) < 2 or version < (7, 3):
                    failure_details.append(
                        "unsupported pwsh version "
                        f"{version_text or 'unknown'}; remrun requires pwsh 7.3+ "
                        "for exact native argv passing"
                    )
                    continue
                self._remote_home = lines[2] if len(lines) > 2 else None
                self._address = address
                return ProbeResult(reachable=True, address=address, detail="ssh ok",
                                   remote_os="windows")
            failure_details.append(
                (proc.stderr or proc.stdout).decode("utf-8", "replace").strip()
                or f"exit {proc.returncode}"
            )
        return ProbeResult(
            reachable=False, address=None, detail=_best_probe_detail(failure_details)
        )

    def sample_load(self) -> float | None:
        """Current CPU utilization % via a 1-second performance-counter sample
        (falls back to the coarser Win32_Processor LoadPercentage snapshot)."""
        try:
            address = self._address_or_resolve()
        except TransportError:
            return None
        script = (
            "try { $v = (Get-Counter '\\Processor(_Total)\\% Processor Time' "
            "-SampleInterval 1 -MaxSamples 2 -ErrorAction Stop).CounterSamples[-1].CookedValue } "
            "catch { $v = (Get-CimInstance Win32_Processor | "
            "Measure-Object -Property LoadPercentage -Average).Average }; "
            "Write-Output ([math]::Round([double]$v,1))"
        )
        try:
            proc = self._ps_remote(address, script, timeout=20)
        except TransportError:
            return None
        if proc.returncode != 0:
            return None
        try:
            return float(proc.stdout.decode("utf-8", "replace").strip().split()[-1])
        except (ValueError, IndexError):
            return None

    def install_versioned_runner(
        self, source: bytes, remote_path: str, expected_sha256: str
    ) -> None:
        address = self._address_or_resolve()
        frame = encode_file_frame(
            source, transfer_id=f"runner-{expected_sha256}", mode=0o700)
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"& {_ps_squote(self.device.remote_python)} '-c' "
            f"{_ps_squote(_INSTALL_RUNNER_PROG)} {_ps_squote(remote_path)} "
            f"{_ps_squote(expected_sha256)}\n"
            "exit $LASTEXITCODE"
        )
        proc = self._ps_remote(address, script, input_bytes=frame, timeout=60)
        if proc.returncode != 0:
            raise TransportError(
                "versioned runner install failed: "
                + proc.stderr.decode("utf-8", "replace").strip()
            )

    def _ensure_durable_runner(self) -> tuple[str, str]:
        if self._durable_runner_cache is not None:
            return self._durable_runner_cache
        root = self._job_state_root()
        source = Path(__file__).parent / "_durable_runner.py"
        helper = self.native_join(root, "helpers", "remrun_durable_runner_v1.py")
        self._ensure_remote_helper_exact(source, helper)
        self._durable_runner_cache = (root, helper)
        return self._durable_runner_cache

    def _durable_control(
        self, operation: str, *, run_id: str | None = None,
        resume_token: str | None = None, include_logs: bool = False,
        input_bytes: bytes | None = None, timeout: float = 60.0,
    ) -> dict[str, object]:
        resume_token_arg = _durable_resume_token_arg(operation, resume_token)
        address = self._address_or_resolve()
        root, helper = self._ensure_durable_runner()
        argv = [
            self.device.remote_python or "python", "-S", helper, operation,
            "--state-root", root,
        ]
        if run_id is not None:
            # Bound like the token: argv construction must not depend on a value
            # generated elsewhere never starting with '-'.
            argv.append(f"--run-id={run_id}")
        if resume_token_arg is not None:
            argv.append(resume_token_arg)
        if include_logs:
            argv.append("--include-logs")
        tokens = " ".join(_ps_squote(token) for token in argv)
        proc = self._ps_remote(
            address,
            f"& {tokens}; exit $LASTEXITCODE",
            input_bytes=input_bytes,
            timeout=timeout,
        )
        if proc.returncode != 0:
            detail = proc.stderr.decode("utf-8", "replace").strip()
            if proc.returncode == 255:
                raise TransportError(
                    f"ssh connection failed during durable {operation}: {detail}"
                )
            error = f"durable {operation} failed: {detail or f'exit {proc.returncode}'}"
            if operation == "status":
                raise DurableStateError(error)
            raise TransportError(error)
        try:
            payload = json.loads(proc.stdout.decode("utf-8", "strict"))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise TransportError(f"durable {operation} returned malformed JSON") from exc
        if not isinstance(payload, dict):
            raise TransportError(f"durable {operation} returned a non-object")
        return payload

    def launch_durable(
        self, command: list[str], cwd: str, *, run_id: str, resume_token: str,
        observation: JobObservation, controller: str, project_id: str,
        max_log_bytes: int, created_at: str,
        env: dict[str, str] | None = None, path_prepend: list[str] | None = None,
        telemetry: bool = False, telemetry_request: TelemetryRequest | None = None,
        memory_reservation: MemoryReservation | None = None,
        target_acceptance: dict[str, object] | None = None,
    ) -> tuple[dict[str, object], dict[str, object]]:
        if self.memory_guard is not None or memory_reservation is not None:
            raise TransportError("schema-3 memory guard is unsupported on ssh-powershell")
        self.validate_command_context(
            command, env=env, path_prepend=path_prepend
        )
        try:
            root, observer = self._ensure_job_observer()
            durable_root, _durable = self._ensure_durable_runner()
        except DurablePrestartError:
            raise
        except TransportError as exc:
            # Only helper files have been written; nothing was launched, so the
            # command has conclusively not started and the run needs no fence.
            raise DurablePrestartError(
                f"durable helper setup failed before launch: {exc}", exit_code=4
            ) from exc
        if durable_root != root:
            raise TransportError("durable and observer state roots disagree")
        ready_path = self.native_join(root, "durable-runs", run_id, "observer-ready.json")
        start_gate_path = self.native_join(root, "durable-runs", run_id, "start-gate.json")
        started_path = self.native_join(root, "durable-runs", run_id, "started.json")
        boundary_marker, batch_marker, language_marker, not_found_marker = (
            _ps_boundary_markers(uuid.uuid4().hex)
        )
        lines = [
            "$ErrorActionPreference = 'Stop'",
            "$PSNativeCommandUseErrorActionPreference = $false",
        ]
        for key, value in (env or {}).items():
            lines.append(f"$env:{key} = {_ps_squote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ";".join(self._expand_remote(p) for p in path_prepend) + ";"
            lines.append(f"$env:PATH = {_ps_squote(joined)} + $env:PATH")
        lines.append(f"Set-Location -LiteralPath {_ps_squote(self._expand_remote(cwd))}")
        lines.extend(
            _ps_command_boundary_guard(
                command[0], marker=boundary_marker, reject_missing=True
            )
        )
        lines.append("& " + " ".join(_ps_squote(token) for token in command))
        lines.extend([
            "$remrunCommandSucceeded = $?",
            "$remrunCommandExitCode = $LASTEXITCODE",
            "if ($null -ne $remrunCommandExitCode) { exit $remrunCommandExitCode }",
            "if ($remrunCommandSucceeded) { exit 0 }",
            "exit 1",
        ])
        user_argv = [
            self._ps_exe(), "-NoProfile", "-NonInteractive", "-EncodedCommand",
            _ps_encode("\n".join(lines)),
        ]
        observed_argv = [
            self.device.remote_python or "python", "-S", observer, "run",
            "--state-root", root, "--metadata-b64", observation.encoded(),
            "--ready-file", ready_path, "--", *user_argv,
        ]
        if target_acceptance is not None:
            observed_argv[8:8] = [
                "--start-gate-file", start_gate_path,
                "--started-file", started_path,
            ]
        final_argv = observed_argv
        telemetry_kind = "none"
        if telemetry_request is not None or telemetry:
            telemetry_helper = self.native_join(
                root, "helpers", "remrun_win_telemetry_v1.py"
            )
            self._ensure_remote_helper_exact(
                Path(__file__).parent / "_win_telemetry.py", telemetry_helper
            )
            option = "--detailed" if telemetry_request is not None else "--telemetry"
            final_argv = [
                self.device.remote_python or "python", telemetry_helper, option,
                "--allow-observed-breakaway", "--", *observed_argv,
            ]
            telemetry_kind = "detailed" if telemetry_request is not None else "legacy"
        execution: dict[str, object] = {
            "platform": "Windows",
            "telemetry": telemetry_kind,
            "batch_marker": batch_marker,
            "powershell_language_marker": language_marker,
            "command_not_found_marker": not_found_marker,
        }
        spec = {
            "schema": 1, "run_id": run_id, "resume_token": resume_token,
            "controller": controller, "project_id": project_id,
            "target": self.device.name, "command_sha256": observation.command_sha256,
            "argv": final_argv, "ready_path": ready_path,
            "max_log_bytes": max_log_bytes,
            "created_at": created_at,
        }
        if target_acceptance is not None:
            spec["acceptance"] = {
                **target_acceptance,
                "schema": 1,
                "start_gate_path": start_gate_path,
                "started_path": started_path,
            }
        raw = json.dumps(spec, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        try:
            status = self._durable_control("launch", input_bytes=raw, timeout=45.0)
        except TransportError as launch_exc:
            try:
                status = self.durable_status(run_id, resume_token)
            except TransportError as status_exc:
                raise TransportError(
                    f"durable launch failed: {launch_exc}; "
                    f"status reconciliation failed: {status_exc}"
                ) from launch_exc
            if not status.get("acknowledged"):
                raise TransportError("durable launch connection was lost before acknowledgement")
            status = dict(status)
            status["detached_after_ack"] = True
        return status, execution

    def durable_status(
        self, run_id: str, resume_token: str, *, include_logs: bool = False
    ) -> dict[str, object]:
        return self._durable_control(
            "status", run_id=run_id, resume_token=resume_token,
            include_logs=include_logs, timeout=60.0,
        )

    def durable_cleanup(self, run_id: str, resume_token: str) -> dict[str, object]:
        return self._durable_control(
            "cleanup", run_id=run_id, resume_token=resume_token, timeout=60.0
        )

    def runner_rpc(self, runner_path: str, state_root: str, request_frame: bytes) -> bytes:
        address = self._address_or_resolve()
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"& {_ps_squote(self.device.remote_python)} {_ps_squote(runner_path)} "
            f"'rpc' {_ps_squote(state_root)}\n"
            "exit $LASTEXITCODE"
        )
        proc = self._ps_remote(address, script, input_bytes=request_frame, timeout=60)
        if proc.returncode != 0:
            raise TransportError(
                "versioned runner RPC failed: "
                + proc.stderr.decode("utf-8", "replace").strip()
            )
        return proc.stdout

    def runner_stream_argv(
        self, runner_path: str, state_root: str, operation: str,
        arguments: list[str] | None = None,
    ) -> list[str]:
        address = self._address_or_resolve()
        values = [runner_path, operation, state_root, *(arguments or [])]
        command = " ".join(
            [_ps_squote(self.device.remote_python),
             *(_ps_squote(value) for value in values)]
        )
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"& {command}\n"
            "exit $LASTEXITCODE"
        )
        remote = _ps_remote_command(self._ps_exe(), script)
        return [*self._ssh_base(address), remote]

    # --- execution --------------------------------------------------------
    def exec_control(
        self,
        command: list[str],
        cwd: str,
        *,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        path_prepend: list[str] | None = None,
    ) -> ExecResult:
        """Run a target-control helper without touching the memory ledger."""
        address = self._address_or_resolve()
        lines = [
            "$ErrorActionPreference = 'Stop'",
            "$PSNativeCommandUseErrorActionPreference = $false",
        ]
        for key, value in (env or {}).items():
            lines.append(f"$env:{key} = {_ps_squote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ";".join(self._expand_remote(p) for p in path_prepend) + ";"
            lines.append(f"$env:PATH = {_ps_squote(joined)} + $env:PATH")
        lines.append(f"Set-Location -LiteralPath {_ps_squote(self._expand_remote(cwd))}")
        lines.append("& " + " ".join(_ps_squote(token) for token in command))
        marker = f"__REMRUN_CONTROL_EXIT_{uuid.uuid4().hex}__"
        lines.append(f"[Console]::Error.Write({_ps_squote(marker)} + [string]$LASTEXITCODE + ';')")
        if not _ps_remote_command_fits(self._ps_exe(), "\n".join(lines)):
            # Reuse validated stdin source delivery for large helper arguments.
            # Let its frame finish normally; the private marker preserves the
            # native helper's exit independently of the source launcher's exit.
            result = self.exec_control_source("\n".join(lines), cwd, timeout=timeout)
            stderr, code = _extract_windows_exit_marker(result.stderr, marker)
            if code is None:
                raise TransportError("framed control helper omitted its native exit status")
            return ExecResult(code, result.stdout, stderr)
        proc = self._ps_remote(address, "\n".join(lines), timeout=timeout)
        stdout = proc.stdout.decode("utf-8", "replace")
        stderr = proc.stderr.decode("utf-8", "replace")
        if proc.returncode == 255:
            raise TransportError(f"ssh connection failed (exit 255): {stderr.strip()}")
        stderr, code = _extract_windows_exit_marker(stderr, marker)
        if code is None:
            raise TransportError("control helper omitted its native exit status")
        return ExecResult(code, stdout, stderr)

    def exec_control_source(
        self,
        source: str,
        cwd: str,
        *,
        timeout: float | None = None,
        max_source_bytes: int = _PS_CONTROL_SOURCE_MAX_BYTES,
    ) -> ExecResult:
        """Deliver bounded controller-owned PowerShell source over a fixed launcher.

        The SSH remote command is a constant-size ``pwsh -EncodedCommand`` bootstrap.
        The payload travels on stdin as an RRPS1 SHA-256 frame and is executed only
        after the complete frame validates. Public ``exec()`` is unchanged.
        """
        if self._ps_exe().lower() == "powershell":
            raise ControlSourceError(
                _WINDOWS_POWERSHELL_UNSUPPORTED,
                phase="delivery",
                started=False,
            )
        address = self._address_or_resolve()
        remote_cwd = self._expand_remote(cwd)
        wrapped = (
            f"Set-Location -LiteralPath {_ps_squote(remote_cwd)}\n{source}"
        )
        frame = _ps_control_source_frame(
            wrapped, max_source_bytes=max_source_bytes
        )
        nonce = uuid.uuid4().hex
        remote = _ps_control_source_remote_command(self._ps_exe(), nonce)
        if len(remote) > _PS_CONTROL_SOURCE_LAUNCHER_LIMIT:
            raise ControlSourceError(
                "control-source launcher exceeds the fixed command-size ceiling",
                phase="delivery",
                started=False,
            )
        # Launcher is built only from shell + nonce; payload identity stays on stdin.
        try:
            proc = self._remote(
                address, remote, input_bytes=frame, timeout=timeout
            )
        except TransportError:
            raise
        stdout = proc.stdout.decode("utf-8", "replace")
        stderr = proc.stderr.decode("utf-8", "replace")
        if proc.returncode == 255:
            raise TransportError(f"ssh connection failed (exit 255): {stderr.strip()}")
        _classify_ps_control_source(
            exit_code=proc.returncode, stderr=stderr, nonce=nonce
        )
        return ExecResult(proc.returncode, stdout, stderr)

    def exec(self, command, cwd, env=None, timeout=None, path_prepend=None,  # noqa: ANN001
             telemetry=False, on_stdout=None,
             telemetry_request: TelemetryRequest | None = None,
             memory_reservation: MemoryReservation | None = None,
             _allow_observed_breakaway: bool = False) -> ExecResult:
        if self.memory_guard is not None or memory_reservation is not None:
            raise TransportError("memory guard schema 3 is not proved on Windows")
        self.validate_command(command)
        try:
            address = self._address_or_resolve()
        except TransportError as exc:
            if self.memory_guard is None:
                raise
            guard = _controller_guard_refusal(
                self.memory_guard, "transport_unavailable", str(exc)
            )
            return ExecResult(_GUARD_HELPER_EXIT, "", str(exc) + "\n", None, guard)

        lines = [
            "$ErrorActionPreference = 'Stop'",
            # Preserve native command exit codes (PS 7.4 would otherwise throw).
            "$PSNativeCommandUseErrorActionPreference = $false",
        ]
        for key, value in (env or {}).items():
            lines.append(f"$env:{key} = {_ps_squote(self._expand_remote(str(value)))}")
        if path_prepend:
            joined = ";".join(self._expand_remote(p) for p in path_prepend) + ";"
            lines.append(f"$env:PATH = {_ps_squote(joined)} + $env:PATH")
        lines.append(f"Set-Location -LiteralPath {_ps_squote(self._expand_remote(cwd))}")
        private_nonce = uuid.uuid4().hex
        boundary_marker, batch_marker, language_marker, not_found_marker = (
            _ps_boundary_markers(private_nonce)
        )
        lines.extend(
            _ps_command_boundary_guard(
                command[0], marker=boundary_marker, reject_missing=True
            )
        )
        cmd_tokens = " ".join(_ps_squote(c) for c in command)
        exit_marker = f"__REMRUN_EXIT_{private_nonce}__"
        exit_lines = [
            "$remrunCommandSucceeded = $?",
            "$remrunCommandExitCode = $LASTEXITCODE",
            "if ($null -eq $remrunCommandExitCode) {",
            (
                "  if ($remrunCommandSucceeded) { $remrunCommandExitCode = 0 } "
                "else { $remrunCommandExitCode = 1 }"
            ),
            "}",
            (
                f"[Console]::Error.Write({_ps_squote(exit_marker)} + "
                "[string]$remrunCommandExitCode + ';')"
            ),
            "exit $remrunCommandExitCode",
        ]
        detailed = telemetry_request is not None
        detailed_error = ""
        telemetry_requested = detailed or telemetry
        telemetry_argv_remote: str | None = None

        if telemetry_requested:
            inherited_path_var: str | None = None
            if _allow_observed_breakaway:
                # exec_observed() already built a native Python observer argv whose
                # child is the established encoded PowerShell command. Launch that
                # helper directly inside the telemetry Job: a second encoded shell
                # adds no semantics, can exceed the Windows command-line bound, and
                # would put another workload parent between telemetry and observation.
                job_command = command
            else:
                inherited_path_var = (
                    f"__REMRUN_INHERITED_PATH_{uuid.uuid4().hex}"
                )
                job_command = _ps_command_argv(
                    self._ps_exe(), command, inherited_path_var=inherited_path_var
                )
            job_tokens = " ".join(_ps_squote(token) for token in job_command)
            try:
                home = (self._remote_home or "").rstrip("\\/")
                if not home:
                    raise TransportError("remote home unknown")
                wrapper_remote = home + "\\AppData\\Local\\Temp\\remrun_win_telemetry.py"
                py = _ps_squote(self.device.remote_python or "python")
                telemetry_lines = [*lines]
                if inherited_path_var is not None:
                    telemetry_lines.append(
                        f"$env:{inherited_path_var} = $env:PATH"
                    )
                wrapper_args = [wrapper_remote]
                if detailed:
                    wrapper_args.append("--detailed")
                if _allow_observed_breakaway:
                    wrapper_args.append("--allow-observed-breakaway")
                    telemetry_argv_remote = (
                        home
                        + "\\AppData\\Local\\Temp\\"
                        + f"remrun_win_telemetry_argv_{private_nonce}.json"
                    )
                    with tempfile.TemporaryDirectory(
                        prefix="remrun-observed-argv-"
                    ) as temp_dir:
                        local_argv = Path(temp_dir) / "argv.json"
                        local_argv.write_text(
                            json.dumps(job_command, ensure_ascii=False),
                            encoding="utf-8",
                        )
                        self.push_file(local_argv, telemetry_argv_remote)
                    wrapper_args.extend(
                        ["--argv-json-file", telemetry_argv_remote]
                    )
                    job_tokens = ""
                wrapper_tokens = " ".join(_ps_squote(token) for token in wrapper_args)
                telemetry_lines.append(
                    f"& {py} {wrapper_tokens} '--'"
                    + (f" {job_tokens}" if job_tokens else "")
                )
                telemetry_lines.extend(exit_lines)
                if not _ps_remote_command_fits(self._ps_exe(), "\n".join(telemetry_lines)):
                    raise TransportError(
                        "nested telemetry/guard command exceeds the Windows "
                        "remote-shell command-line limit"
                    )
                self.push_file(Path(__file__).parent / "_win_telemetry.py", wrapper_remote)
                lines = telemetry_lines
            except Exception as exc:
                if telemetry_argv_remote is not None:
                    try:
                        self.delete_remote(telemetry_argv_remote)
                    except Exception:
                        pass
                    telemetry_argv_remote = None
                if detailed:
                    detailed_error = (
                        f"detailed telemetry unavailable: {type(exc).__name__}: {exc}"
                    )
                else:
                    telemetry = False
                lines.append("& " + cmd_tokens)
                lines.extend(exit_lines)
        else:
            lines.append("& " + cmd_tokens)
            lines.extend(exit_lines)

        try:
            proc = self._ps_remote(
                address, "\n".join(lines), timeout=timeout, on_stdout=on_stdout
            )
        finally:
            if telemetry_argv_remote is not None:
                try:
                    self.delete_remote(telemetry_argv_remote)
                except Exception:
                    pass
        stdout = proc.stdout.decode("utf-8", "replace")
        stderr = proc.stderr.decode("utf-8", "replace")
        if batch_marker in stderr:
            raise CommandNotStartedError(_WINDOWS_BATCH_UNSUPPORTED)
        if language_marker in stderr:
            raise CommandNotStartedError(_WINDOWS_POWERSHELL_COMMAND_UNSUPPORTED)
        if not_found_marker in stderr:
            raise CommandNotStartedError(_WINDOWS_COMMAND_NOT_FOUND)
        stderr, exact_exit_code = _extract_windows_exit_marker(stderr, exit_marker)
        helper_exit_code = proc.returncode if exact_exit_code is None else exact_exit_code

        telem = None
        if detailed:
            if detailed_error:
                telem = _unavailable_detailed_telemetry("windows", detailed_error)
            else:
                stderr, telem = _extract_telemetry(stderr)
                if telem is None:
                    telem = _unavailable_detailed_telemetry(
                        "windows", "detailed telemetry helper emitted no result"
                    )
        elif telemetry:
            stderr, telem = _extract_telemetry(stderr)

        if proc.returncode == 255 and exact_exit_code != 255:
            raise TransportError(
                f"ssh connection failed (exit 255): {stderr.strip()}"
            )
        return ExecResult(helper_exit_code, stdout, stderr, telem)

    # --- filesystem -------------------------------------------------------
    def ensure_remote_dir(self, remote_path: str) -> None:
        address = self._address_or_resolve()
        script = (
            "$ErrorActionPreference='Stop'; "
            f"New-Item -ItemType Directory -Force -Path {_ps_squote(remote_path)} | Out-Null"
        )
        proc = self._ps_remote(address, script)
        if proc.returncode != 0:
            raise TransportError(f"mkdir failed: {proc.stderr.decode('utf-8', 'replace')}")

    def _python_command(self, *args: str) -> str:
        argv = [self.device.remote_python or "python", "-S", "-c", _STDIN_PROGRAM, *args]
        script = "& " + " ".join(_ps_squote(token) for token in argv) + "; exit $LASTEXITCODE"
        return _ps_remote_command(self._ps_exe(), script)

    def materialize_shared_input(
        self, storage_root: str, source_path: str, remote_path: str, *,
        storage_id: str, expected_bytes: int, expected_sha256: str,
    ) -> dict[str, Any]:
        address = self._address_or_resolve()
        argv = [
            self.device.remote_python or "python", "-S", "-c",
            _MATERIALIZE_SHARED_INPUT_PROG, storage_root, source_path, remote_path,
            storage_id, str(expected_bytes), expected_sha256,
        ]
        script = "& " + " ".join(_ps_squote(token) for token in argv) + "; exit $LASTEXITCODE"
        proc = self._ps_remote(address, script)
        return _shared_input_receipt(proc, remote_path, expected_bytes, expected_sha256)

    def _download_command(self, remote_path: str) -> str:
        # Write raw bytes to the handle, bypassing PowerShell's text output pipeline.
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"$src = [IO.File]::OpenRead({_ps_squote(remote_path)})\n"
            "try { $src.CopyTo([Console]::OpenStandardOutput(), 1048576) } "
            "finally { $src.Dispose() }"
        )
        return _ps_remote_command(self._ps_exe(), script)

    def read_small_file(self, remote_path: str, max_bytes: int) -> bytes:
        limit = _validate_small_file_limit(max_bytes)
        address = self._address_or_resolve()
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"$p = {_ps_squote(remote_path)}\n"
            f"$limit = [int64]{limit}\n"
            "if (-not [IO.File]::Exists($p)) { "
            f"[Console]::Error.WriteLine('{_SMALL_FILE_MISSING}'); exit 44 }}\n"
            "$info = [IO.FileInfo]::new($p)\n"
            "if ($info.Length -gt $limit) { "
            f"[Console]::Error.WriteLine('{_SMALL_FILE_OVERSIZE}'); exit 45 }}\n"
            "$stream = [IO.File]::Open($p,[IO.FileMode]::Open,[IO.FileAccess]::Read,"
            "[IO.FileShare]::ReadWrite)\n"
            "$memory = [IO.MemoryStream]::new()\n"
            "$buffer = [byte[]]::new(65536)\n"
            "try {\n"
            "  while (($read = $stream.Read($buffer,0,$buffer.Length)) -gt 0) {\n"
            "    if (($memory.Length + $read) -gt $limit) { "
            f"[Console]::Error.WriteLine('{_SMALL_FILE_OVERSIZE}'); exit 45 }}\n"
            "    $memory.Write($buffer,0,$read)\n"
            "  }\n"
            "  $bytes = $memory.ToArray()\n"
            "} finally { $stream.Dispose(); $memory.Dispose() }\n"
            "[Console]::Out.Write([Convert]::ToBase64String($bytes))\n"
        )
        proc = self._ps_remote(address, script)
        if proc.returncode != 0:
            raise _small_file_remote_error(
                remote_path, limit, proc.returncode, proc.stderr
            )
        try:
            encoded = proc.stdout.decode("ascii", "strict").strip()
            data = base64.b64decode(encoded, validate=True)
        except (UnicodeDecodeError, ValueError, binascii.Error) as exc:
            raise TransportError(
                f"read small file {remote_path} returned invalid base64"
            ) from exc
        if len(data) > limit:
            raise TransportError(
                f"small file exceeds {limit} byte limit: {remote_path}"
            )
        return data

    def delete_remote(self, remote_path: str) -> None:
        address = self._address_or_resolve()
        # Fail LOUD: the old form used -ErrorAction SilentlyContinue and only treated an
        # ssh-255 as failure, so a locked / ACL-denied remote file was reported deleted
        # while it still existed (and the run continued against a stale file). Make the
        # delete terminating and VERIFY the path is gone before reporting success.
        script = (
            "$ErrorActionPreference='Stop'\n"
            f"$p = {_ps_squote(remote_path)}\n"
            "if (Test-Path -LiteralPath $p) { Remove-Item -LiteralPath $p -Force }\n"
            "if (Test-Path -LiteralPath $p) { throw ('still present after delete: ' + $p) }\n"
        )
        proc = self._ps_remote(address, script)
        if proc.returncode != 0:
            detail = proc.stderr.decode("utf-8", "replace").strip() or f"exit {proc.returncode}"
            raise TransportError(f"delete {remote_path} failed: {detail}")

    def remote_path_exists(self, remote_path: str) -> bool:
        return self._probe_path(remote_path, directory=False)

    def remote_dir_exists(self, remote_path: str) -> bool:
        return self._probe_path(remote_path, directory=True)

    def _probe_path(self, remote_path: str, *, directory: bool) -> bool:
        address = self._address_or_resolve()
        p = self._expand_remote(remote_path)
        present = (
            f"if ($item.PSIsContainer) {{ Write-Output '{_PATH_EXISTS}' }} "
            f"else {{ Write-Output '{_PATH_NOT_DIRECTORY}' }}"
            if directory else f"Write-Output '{_PATH_EXISTS}'"
        )
        # Test-Path answers False for a path it may not inspect; only the provider's
        # not-found error means absent, and any other error fails the probe.
        script = (
            f"try {{ $item = Get-Item -LiteralPath {_ps_squote(p)} -Force -ErrorAction Stop; "
            f"{present} }}\n"
            "catch [System.Management.Automation.ItemNotFoundException] "
            f"{{ Write-Output '{_PATH_ABSENT}' }}\n"
            "catch { [Console]::Error.WriteLine($_.Exception.Message); exit 1 }"
        )
        proc = self._ps_remote(address, script)
        return _path_exists_result(remote_path, proc)

    def resolve_managed_executable(
        self,
        bindir: str,
        requested: str,
        *,
        managed_root: str | None = None,
        configured_root: str | None = None,
    ) -> str:
        address = self._address_or_resolve()
        argv = [
            self.device.remote_python or "python",
            "-S",
            "-c",
            _RESOLVE_MANAGED_EXECUTABLE_PROG,
            self._expand_remote(bindir),
            requested,
            self._expand_remote(managed_root) if managed_root else "",
            self._expand_remote(configured_root) if configured_root else "",
        ]
        command = "& " + " ".join(_ps_squote(token) for token in argv)
        proc = self._ps_remote(
            address,
            "$ErrorActionPreference='Stop'\n" + command + "\nexit $LASTEXITCODE",
            timeout=30.0,
        )
        if proc.returncode != 0:
            detail = proc.stderr.decode("utf-8", "replace").strip()
            raise TransportError(
                detail or f"managed environment executable is missing or not executable: {requested!r}"
            )
        resolved = proc.stdout.decode("utf-8", "replace").strip()
        if not resolved or "\n" in resolved or not PureWindowsPath(resolved).is_absolute():
            raise TransportError("target returned an invalid managed executable path")
        return resolved

    def native_join(self, *parts: str) -> str:
        # Preserve the first part (a drive/UNC root) intact; collapse only the
        # separators between parts. (See the base native_join note.)
        items = [str(p) for p in parts if p]
        if not items:
            return ""
        head = items[0].rstrip("\\/")
        tail = [p.strip("\\/") for p in items[1:]]
        return "\\".join([head, *(t for t in tail if t)])

    def remote_temp_dir(self, prefix: str = "remrun-fleet") -> str:
        self._address_or_resolve()       # resolves the address and remote $HOME
        home = (self._remote_home or "").rstrip("\\/")
        base = self.native_join(home, "AppData", "Local", "Temp") if home else "C:\\Windows\\Temp"
        path = base + "\\" + f"{prefix}-{uuid.uuid4().hex[:8]}"
        self.ensure_remote_dir(path)
        return path

    def remove_remote_tree(self, remote_path: str) -> None:
        address = self._address_or_resolve()
        p = self._expand_remote(remote_path)
        quoted = _ps_squote(p)
        proc = self._ps_remote(
            address,
            f"Remove-Item -LiteralPath {quoted} -Recurse -Force -ErrorAction SilentlyContinue; "
            f"if (Test-Path -LiteralPath {quoted}) {{ exit 3 }}",
        )
        if proc.returncode != 0:
            raise TransportError(
                f"remote tree deletion failed: {proc.stderr.decode('utf-8', 'replace')}"
            )

    def _runner(self, request: dict[str, Any]) -> subprocess.CompletedProcess:
        """Run one legacy runner request on the target."""
        # The runner source and the request reach the remote python on stdin;
        # the bare `python -` survives whether the default shell is pwsh or cmd.
        address = self._address_or_resolve()
        script = f"{self.device.remote_python} -"
        return self._remote(address, script, input_bytes=_runner_program(request))

    def manifest(
        self, remote_root, exclude_patterns, hash_below_bytes=0, *, include_paths=(),
        unhashed=(),
    ) -> Manifest:  # noqa: ANN001
        proc = self._runner({
            "op": "manifest",
            "root": remote_root,
            "exclude": list(exclude_patterns),
            "hash_below_bytes": int(hash_below_bytes),
            "include_paths": list(include_paths),
            "unhashed": list(unhashed),
        })
        return _manifest_result(proc)

    def hash_entry(self, remote_path: str) -> FileEntry:
        return _hash_entry_result(remote_path, self._runner({"op": "hash_file", "path": remote_path}))

    def work_probe(self, remote_path: str) -> dict[str, Any]:
        return _work_probe_result(self._runner({"op": "work_probe", "path": remote_path}))

    def nonregular_paths(self, remote_root: str, paths: Iterable[str]) -> list[str]:
        return _nonregular_result(self._runner(
            {"op": "nonregular", "root": remote_root, "paths": list(paths)}
        ))

    def work_tree(
        self, action: str, state_root: str, work_id: str, owner: str | None,
        unmarked: bool = False,
    ) -> dict[str, Any]:
        # The same runner op as on POSIX targets: a failure to inspect or delete is
        # reported, never read as the tree being gone.
        return _work_tree_result(
            self._runner(_work_tree_request(action, state_root, work_id, owner, unmarked))
        )

    def input_cache(self, request: dict[str, Any]) -> dict[str, Any]:
        return _input_cache_result(self._runner({"op": "input_cache", **request}))


def make_transport(device: Device) -> BaseTransport:
    if device.kind == "local-sim":
        return LocalSimTransport(device)
    if device.kind == "ssh-posix":
        return SSHPosixTransport(device)
    if device.kind == "ssh-powershell":
        return SSHPowerShellTransport(device)
    raise TransportError(f"Unsupported device kind: {device.kind}")
