from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import stat
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

from ._durable_runner import pid_liveness
from .manifest import FileEntry, Manifest, path_identity


def started(pid: int) -> int | None:
    from .transport import _checkout_helper

    return _checkout_helper("_stage_owner").started(pid)


def default_state_root() -> Path:
    override = os.environ.get("REMRUN_STATE_ROOT")
    if override:
        return Path(override).expanduser()
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(base) / "remrun"
    return Path.home() / ".local" / "state" / "remrun"


def new_run_id(target: str, project_id: str) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    safe_project = _safe_component(project_id)
    # Short random suffix so rapid successive runs in the same second stay unique. A run
    # id names the run's folder in the journal, so it is one portable path component
    # (``portable_component``) whatever the target and project are called.
    return (f"{ts}-{_NOT_PORTABLE.sub('-', target)}-{_NOT_PORTABLE.sub('-', safe_project)}"
            f"-{secrets.token_hex(3)}")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_plus_seconds(now_iso: str, seconds: int) -> str:
    """``now_iso`` (utc_now_iso form) + ``seconds``, in the same form — so the two are
    lexicographically comparable as SQLite TEXT (used for lease deadlines)."""
    try:
        dt = datetime.strptime(now_iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        dt = datetime.now(timezone.utc)
    return (dt + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _safe_component(value: str) -> str:
    return value.replace("/", "-").replace("\\", "-")


# Characters no path component may hold on some platform remrun runs on, and the names
# Windows reserves for devices.
_NOT_PORTABLE = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WINDOWS_DEVICES = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
     *(f"LPT{i}" for i in range(1, 10))}
)


def local_component(name: object, *, windows: bool | None = None) -> bool:
    """Whether ``name`` is one safe path component on this controller, so that a run id
    an older remrun made is still read and recovered: no separator, not ``.`` or ``..``,
    no NUL, and on Windows nothing a path there would take for a drive, a stream or a
    device (``portable_component``). Every new run id also meets that stricter rule."""
    if os.name == "nt" if windows is None else windows:
        return portable_component(name)
    return (isinstance(name, str) and bool(name) and name not in {".", ".."}
            and "/" not in name and "\0" not in name)


def portable_component(name: object) -> bool:
    """Whether ``name`` is one path component on every platform remrun runs on: no
    separator, drive colon, NUL or other character Windows refuses, not ``.`` or ``..``,
    no trailing dot or space, and not a Windows device name such as ``CON`` or ``nul.x``.
    A run id names the run's folder in the journal, so it must be one."""
    return (
        isinstance(name, str) and bool(name) and name not in {".", ".."}
        and not _NOT_PORTABLE.search(name) and name[-1] not in ". "
        and name.split(".", 1)[0].rstrip(" ").upper() not in _WINDOWS_DEVICES
    )


def parse_run_timestamp(run_id: str) -> datetime | None:
    """Parse the leading ``YYYYMMDDTHHMMSSZ`` stamp from a run id."""
    try:
        return datetime.strptime(run_id[:16], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def cap_text(text: str, max_bytes: int) -> str:
    """Cap a log to ``max_bytes`` by keeping the head and tail with a marker."""
    if max_bytes <= 0:
        return text
    data = text.encode("utf-8", "replace")
    if len(data) <= max_bytes:
        return text

    marker = b""
    head_bytes = tail_bytes = 0
    for _ in range(4):
        available = max(0, max_bytes - len(marker))
        head_bytes = available // 2
        tail_bytes = available - head_bytes
        omitted = max(0, len(data) - head_bytes - tail_bytes)
        updated = f"\n...[remrun truncated {omitted} bytes of log output]...\n".encode()
        if updated == marker:
            break
        marker = updated
    if len(marker) > max_bytes:
        marker = b"...[remrun truncated]..."[:max_bytes]
        head_bytes = tail_bytes = 0
    else:
        available = max_bytes - len(marker)
        head_bytes = available // 2
        tail_bytes = available - head_bytes

    # Ignore an incomplete UTF-8 code point at either cut rather than writing malformed
    # log bytes; this can only make the result smaller than the configured hard cap.
    head = data[:head_bytes].decode("utf-8", "ignore")
    tail = data[-tail_bytes:].decode("utf-8", "ignore") if tail_bytes else ""
    return head + marker.decode("ascii") + tail


def write_json(path: Path, payload: dict[str, Any], *, durable: bool = False) -> None:
    write_text_atomic(path, json.dumps(payload, indent=2, sort_keys=True), durable=durable)


def write_text_atomic(path: Path, text: str, *, durable: bool = False) -> None:
    """Replace ``path`` with ``text`` through a sibling temp file.

    ``durable`` also fsyncs the file and, on POSIX, its directory before returning, for
    a journal that must survive a crash before something else is deleted. Any failure
    (a full disk included) raises and leaves the previous contents in place.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    try:
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(text)
            if durable:
                handle.flush()
                os.fsync(handle.fileno())
        tmp.replace(path)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    if durable and os.name != "nt":
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


def read_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


# --- run + conflict directories ----------------------------------------------

def run_dir(run_id: str, state_root: Path | None = None) -> Path:
    return (state_root or default_state_root()) / "runs" / run_id


def conflict_dir(run_id: str, state_root: Path | None = None) -> Path:
    return (state_root or default_state_root()) / "conflicts" / run_id


# --- manifest (de)serialization ----------------------------------------------

def manifest_to_json(manifest: Manifest) -> dict[str, Any]:
    return {
        "version": 2,
        "files": [
            {
                "path": path,
                "kind": entry.kind,
                "size": entry.size,
                "mtime_ns": entry.mtime_ns,
                "sha256": entry.sha256,
                "mode": entry.mode,
                **_identity_fields(entry.identity),
            }
            for path, entry in sorted(manifest.items())
        ],
    }


def _identity_fields(identity: tuple[int, ...] | None) -> dict[str, int | None]:
    if identity is None:
        return {}
    return {"dev": identity[0], "ino": identity[1],
            "ctime_ns": identity[4] if len(identity) > 4 else None}


class ManifestFormatError(ValueError):
    """A manifest record that is not a complete, typed manifest."""


def _whole(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def manifest_from_json(data: object) -> Manifest:
    """Parse a manifest record, as stored or as a target reports it.

    Anything short of a known version, a ``files`` map and fully typed entries raises
    ``ManifestFormatError``: an empty or partial manifest would read as files deleted.
    """
    if not isinstance(data, dict) or not _whole(data.get("version")):
        raise ManifestFormatError("missing manifest version")
    version, files = data["version"], data.get("files")
    if version == 1 and isinstance(files, dict):
        entries = files.items()
    elif version == 2 and isinstance(files, list):
        # Earlier readers assume files is a map and cannot mistake these records
        # for legacy entries, even when this manifest is empty.
        if not all(isinstance(raw, dict) for raw in files):
            raise ManifestFormatError("manifest contains a non-record entry")
        entries = ((raw.get("path"), raw) for raw in files)
    else:
        raise ManifestFormatError("unsupported manifest version or files format")
    out: Manifest = {}
    for path, raw in entries:
        if not isinstance(raw, dict):
            raise ManifestFormatError(f"manifest entry {path!r} is not a record")
        size, mtime_ns, digest, mode = (
            raw.get("size"), raw.get("mtime_ns"), raw.get("sha256"), raw.get("mode"),
        )
        # Identity is optional, so manifests recorded before it still load.
        dev, ino, ctime_ns = raw.get("dev"), raw.get("ino"), raw.get("ctime_ns")
        if not (
            isinstance(path, str) and path and path not in out and raw.get("kind") == "file"
            and _whole(size) and size >= 0 and _whole(mtime_ns)
            and (digest is None or isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest))
            and (mode is None or _whole(mode) and 0 <= mode <= 0o7777)
            and (dev is None) == (ino is None)
            and (dev is None or _whole(dev) and dev >= 0 and _whole(ino) and ino >= 0)
            and (ctime_ns is None or _whole(ctime_ns) and dev is not None)
        ):
            raise ManifestFormatError(f"manifest entry {path!r} is malformed")
        identity = None if not ino else (
            dev, ino, size, mtime_ns, *(() if ctime_ns is None else (ctime_ns,))
        )
        out[path] = FileEntry(path, "file", size, mtime_ns, digest, mode, identity,
                              legacy_metadata=version == 1 and dev is None and digest is None)
    return out


def write_manifest(path: Path, manifest: Manifest) -> None:
    write_json(path, manifest_to_json(manifest))


def _read_record(path: Path) -> object:
    """A stored JSON record that exists; unreadable or invalid JSON is malformed."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestFormatError(f"{path} is not valid JSON: {exc}") from exc


def read_manifest(path: Path) -> Manifest:
    """A stored manifest; a missing file is an empty one. Anything else, JSON ``null``
    included, must be a complete manifest or ``ManifestFormatError`` is raised."""
    if not path.exists():
        return {}
    return manifest_from_json(_read_record(path))


# --- baselines (previous manifests, per target+project) ----------------------

def baseline_dir(target: str, project_id: str, state_root: Path | None = None) -> Path:
    root = state_root or default_state_root()
    return root / "manifests" / _safe_component(target) / _safe_component(project_id)


def read_baseline(
    target: str, project_id: str, state_root: Path | None = None
) -> tuple[Manifest | None, Manifest | None]:
    """Return (prev_local, prev_remote) baseline manifests, or (None, None) when no
    prior run has been recorded for this target+project. The pair is stored in ONE
    file (``baseline.json``) so the two sides can never be a mismatched generation; a
    legacy split ``local.json``/``remote.json`` is no longer read (treated as absent →
    re-learned, which is safe since baselines are regenerable)."""
    d = baseline_dir(target, project_id, state_root)
    if not (d / "baseline.json").exists():
        return None, None
    data = _read_record(d / "baseline.json")
    if (not isinstance(data, dict) or not _whole(data.get("version"))
            or data["version"] not in (1, 2)
            or any(not isinstance(data.get(side), dict) or data[side].get("version") != data["version"]
                   for side in ("local", "remote"))):
        raise ManifestFormatError(f"baseline {d / 'baseline.json'} has invalid manifest versions")
    return manifest_from_json(data.get("local")), manifest_from_json(data.get("remote"))


def write_baseline(
    target: str,
    project_id: str,
    local_manifest: Manifest,
    remote_manifest: Manifest,
    state_root: Path | None = None,
) -> None:
    """Write the (local, remote) baseline as ONE atomically-replaced file so a crash or
    a concurrent writer can never leave a new local manifest beside a stale remote one
    (which the 'neither changed since baseline' branch would then wrongly bless)."""
    d = baseline_dir(target, project_id, state_root)
    write_json(d / "baseline.json", {
        "version": 2,
        "local": manifest_to_json(local_manifest),
        "remote": manifest_to_json(remote_manifest),
    })


# --- persistent project execution hazards ------------------------------------

class UnknownCompletionHazardError(RuntimeError):
    """A project hazard exists but cannot be safely interpreted or changed."""


def unknown_completion_hazard_path(
    project_id: str,
    state_root: Path | None = None,
    *,
    run_id: str | None = None,
) -> Path:
    """Return the controller-local path for a project's unknown-completion record.

    With ``run_id``, the path of that one run's own record. Untransferred runs fence
    per run, so several can be in flight for one project; only the project-wide
    record (no ``run_id``) blocks admission.
    """
    root = state_root or default_state_root()
    project_hash = hashlib.sha256(project_id.encode("utf-8")).hexdigest()
    project_dir = root / "hazards" / "project" / project_hash
    if run_id is None:
        return project_dir / "unknown.json"
    return project_dir / "runs" / f"{_safe_component(run_id)}.json"


def _validate_unknown_completion_hazard(
    data: object,
    *,
    project_id: str,
    path: Path,
    per_run: bool,
    run_id: str | None = None,
) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: expected a JSON object"
        )
    if data.get("version") != 1 or isinstance(data.get("version"), bool):
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: version must be 1"
        )
    required_strings = ("project_id", "target", "run_id", "created_at")
    for field_name in required_strings:
        value = data.get(field_name)
        if not isinstance(value, str) or not value:
            raise UnknownCompletionHazardError(
                f"unknown-completion hazard is malformed at {path}: "
                f"{field_name} must be a non-empty string"
            )
    run_id_text = data["run_id"]
    if not local_component(run_id_text):
        # A run id names the run's folder in the journal; anything else could send
        # settling's reads and writes outside it. An older remrun made such ids from a
        # target name holding a separator, and nested that run's journal under it,
        # where neither pruning nor the release retries would find it: settling one
        # could not be sound, so the guidance names the one file to remove instead.
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: run_id {run_id_text!r} "
            "is not a single path component (an older remrun made such ids from a "
            "target name holding a separator), so remrun can neither settle nor resolve "
            f"it. Once that command has ended, delete {path} to lift the fence"
        )
    if data["project_id"] != project_id:
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard project mismatch at {path}: "
            f"expected {project_id!r}, found {data['project_id']!r}"
        )
    if data.get("completion_state") != "unknown":
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: "
            "completion_state must be 'unknown'"
        )
    if run_id is not None and data["run_id"] != run_id:
        raise UnknownCompletionHazardError(
            f"per-run completion fence at {path} names run {data['run_id']!r}, not {run_id!r}"
        )
    if "controller" in data and (
        not isinstance(data["controller"], str) or not data["controller"]
    ):
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: "
            "controller must be a non-empty string"
        )
    if "outputs" in data and not per_run:
        # Only a commit run's own fence leases outputs; one on the project-wide fence
        # would make settling take the wrong run's lock.
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: "
            "a project-wide fence cannot lease outputs"
        )
    outputs = data.get("outputs", [])
    if not isinstance(outputs, list) or not all(
        isinstance(item, str) and item for item in outputs
    ):
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: "
            "outputs must be a list of paths"
        )
    return data


def read_unknown_completion_hazard(
    project_id: str,
    state_root: Path | None = None,
    *,
    run_id: str | None = None,
) -> dict[str, Any] | None:
    """Read and validate a project's persistent unknown-completion hazard.

    With ``run_id``, read that run's per-run fence instead of the project-wide one.
    Absence returns ``None``. Any present but unreadable, malformed, or mismatched
    record raises instead of being treated as safe; its bytes are left untouched.
    """
    path = unknown_completion_hazard_path(project_id, state_root, run_id=run_id)
    try:
        # Only a fence that provably is not there is absent: a folder that cannot be
        # read hides nothing.
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is unreadable at {path}: {type(exc).__name__}"
        ) from exc
    return _validate_unknown_completion_hazard(
        data, project_id=project_id, path=path, per_run=run_id is not None, run_id=run_id
    )


def write_unknown_completion_hazard(
    project_id: str,
    target: str,
    run_id: str,
    state_root: Path | None = None,
    *,
    created_at: str | None = None,
    per_run: bool = False,
    outputs: list[str] | tuple[str, ...] | None = None,
    controller: str | None = None,
) -> dict[str, Any]:
    """Atomically record unknown command completion for a project.

    Repeating the same project/target/run write is idempotent. A different existing
    hazard, or malformed existing bytes, fails closed and is never overwritten.
    ``per_run`` writes the run's own fence, which does not block other runs.
    ``outputs`` (per-run only) makes the fence a commit run's lease on those paths.
    ``controller`` is the label the run's job registers under in its target's job
    registry, kept so that a later rename cannot hide the job.
    """
    for field_name, value in (
        ("project_id", project_id),
        ("target", target),
        ("run_id", run_id),
    ):
        if not isinstance(value, str) or not value:
            raise ValueError(f"{field_name} must be a non-empty string")
    if controller is not None and (not isinstance(controller, str) or not controller):
        raise ValueError("controller must be a non-empty string")
    if created_at is not None and (not isinstance(created_at, str) or not created_at):
        raise ValueError("created_at must be a non-empty string")

    if outputs is not None and not per_run:
        raise ValueError("only a per-run fence can lease outputs")
    fence_run = run_id if per_run else None
    with _fence_guard(project_id, state_root):
        current = read_unknown_completion_hazard(project_id, state_root, run_id=fence_run)
        if current is not None:
            if current["run_id"] == run_id and current["target"] == target:
                return current
            path = unknown_completion_hazard_path(project_id, state_root, run_id=fence_run)
            raise UnknownCompletionHazardError(
                f"project {project_id!r} already has an unknown-completion hazard "
                f"for run {current['run_id']!r} at {path}"
            )
        record: dict[str, Any] = {
            "version": 1,
            "project_id": project_id,
            "target": target,
            "run_id": run_id,
            "created_at": created_at or utc_now_iso(),
            "completion_state": "unknown",
        }
        if outputs is not None:
            record["outputs"] = list(outputs)
        if controller is not None:
            record["controller"] = controller
        write_json(
            unknown_completion_hazard_path(project_id, state_root, run_id=fence_run), record
        )
        return record


def clear_unknown_completion_hazard(
    project_id: str,
    run_id: str,
    state_root: Path | None = None,
    *,
    per_run: bool = False,
    expected: dict[str, Any] | None = None,
) -> bool:
    """Clear a hazard only when its validated record names ``run_id``.

    ``per_run`` clears that run's own fence. With ``expected``, only that exact record
    is cleared. The record is read again and removed under the project's lock-table
    guard, which every fence write also holds, so a fence published meanwhile under the
    same name is never removed. Returns ``False`` for an absent record or a mismatch.
    Malformed records raise and remain byte-for-byte intact.
    """
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("run_id must be a non-empty string")
    fence_run = run_id if per_run else None
    with _fence_guard(project_id, state_root):
        current = read_unknown_completion_hazard(project_id, state_root, run_id=fence_run)
        if current is None or current["run_id"] != run_id or (
            expected is not None and current != expected
        ):
            return False
        unknown_completion_hazard_path(project_id, state_root, run_id=fence_run).unlink()
        return True


def _fence_guard(project_id: str, state_root: Path | None):  # noqa: ANN202
    """The guard of the project's lock table, which every fence write and clear holds."""
    return ProjectLock(project_id, "", state_root).guarded()


def per_run_completion_fences(
    project_id: str, state_root: Path | None = None
) -> list[dict[str, Any]]:
    """Every per-run completion fence of a project, validated; bad bytes, or a folder
    that cannot be listed, raise."""
    project_dir = unknown_completion_hazard_path(project_id, state_root).parent / "runs"
    fences: list[dict[str, Any]] = []
    for path in _listed(project_dir, ".json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise UnknownCompletionHazardError(
                f"unknown-completion hazard is unreadable at {path}: {type(exc).__name__}"
            ) from exc
        record = _validate_unknown_completion_hazard(
            data, project_id=project_id, path=path, per_run=True)
        if not _same_file(path, unknown_completion_hazard_path(
            project_id, state_root, run_id=record["run_id"]
        )):
            raise UnknownCompletionHazardError(
                f"per-run completion fence at {path} names run {record['run_id']!r}, which "
                "is stored under another name"
            )
        fences.append(record)
    return fences


def unknown_completion_fences(
    state_root: Path | None = None,
    *,
    errors: list[UnknownCompletionHazardError] | None = None,
) -> list[tuple[dict[str, Any], bool]]:
    """Every fence on this controller, validated, with whether it is per-run.

    Each project's folder is listed explicitly. A folder that cannot be listed, bad
    bytes, or a record stored under another project's or run's name raise. Given
    ``errors``, each such failure, and a fence whose ``created_at`` does not parse (its
    age, and so its expiry, is unknown), is collected there instead, and that project's
    fences are all left out: the project stays fenced (its own reads still fail closed)
    while the other projects' fences are returned.
    """
    state_root = state_root or default_state_root()
    fences: list[tuple[dict[str, Any], bool]] = []
    for folder in _listed(state_root / "hazards" / "project"):
        try:
            try:
                if not stat.S_ISDIR(folder.stat().st_mode):
                    continue  # not a project's folder (a file a desktop left, say)
            except OSError as exc:
                raise UnknownCompletionHazardError(
                    f"unknown-completion fences at {folder} cannot be read: "
                    f"{type(exc).__name__}"
                ) from exc
            names = {_fs_name(name): name for name in _listed_names(folder)}
            project_fence, runs = names.get(_fs_name("unknown.json")), names.get(_fs_name("runs"))
            found = [(_listed_fence(folder / project_fence, False, state_root), False)] \
                if project_fence is not None else []
            if runs is not None:
                found += [(_listed_fence(path, True, state_root), True)
                          for path in _listed(folder / runs, ".json")]
            if errors is not None:
                for record, _per_run in found:
                    try:
                        datetime.strptime(record["created_at"], "%Y-%m-%dT%H:%M:%SZ")
                    except ValueError as exc:
                        raise UnknownCompletionHazardError(
                            f"unknown-completion hazard for run {record['run_id']} in {folder} "
                            f"has a created_at {record['created_at']!r} that does not parse, "
                            "so it never expires"
                        ) from exc
        except UnknownCompletionHazardError as exc:
            if errors is None:
                raise
            errors.append(exc)
            continue
        fences += found
    return fences


def _listed_names(folder: Path) -> list[str]:
    """The names in ``folder``, sorted; none when it does not exist. A folder that
    exists but cannot be listed raises, rather than hiding what it holds."""
    try:
        return sorted(os.listdir(folder))
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise UnknownCompletionHazardError(
            f"unknown-completion fences at {folder} cannot be listed: {type(exc).__name__}"
        ) from exc


def _listed(folder: Path, suffix: str = "") -> list[Path]:
    return [folder / name for name in _listed_names(folder)
            if _fs_name(name).endswith(_fs_name(suffix))]


def _same_file(listed: Path, canonical: Path) -> bool:
    """Whether a fence found by listing is the very file a direct read of its run looks
    up. A name that only folds to the canonical one (``_fs_name``) may still be another
    file, on a volume that tells case apart where the platform's usual one does not.
    Exact strings are compared first: Windows path equality already ignores case."""
    if str(listed) == str(canonical):
        return True
    try:
        return os.path.samefile(listed, canonical)
    except OSError:
        return False


def _fs_name(name: str) -> str:
    """``name`` as this platform's native filesystem compares names: case-folded where
    it ignores case (``config.case_insensitive``), so a listing finds every fence a
    direct read would, ``x.JSON`` for ``x.json`` included."""
    from .config import case_insensitive, current_os_key

    return path_identity(name) if case_insensitive(current_os_key()) else name


def _listed_fence(path: Path, per_run: bool, state_root: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is unreadable at {path}: {type(exc).__name__}"
        ) from exc
    if not isinstance(data, dict) or not isinstance(data.get("project_id"), str):
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is malformed at {path}: missing project_id"
        )
    record = _validate_unknown_completion_hazard(
        data, project_id=data["project_id"], path=path, per_run=per_run
    )
    expected = unknown_completion_hazard_path(
        record["project_id"], state_root, run_id=record["run_id"] if per_run else None
    )
    if not _same_file(path, expected):
        raise UnknownCompletionHazardError(
            f"unknown-completion hazard is stored under the wrong project or run at {path}"
        )
    return record


def fence_age(record: dict[str, Any], now: datetime) -> timedelta | None:
    """How long ago a fence was written; ``None`` when its ``created_at`` does not parse."""
    try:
        created = datetime.strptime(record["created_at"], "%Y-%m-%dT%H:%M:%SZ")
    except (KeyError, TypeError, ValueError):
        return None
    return now - created.replace(tzinfo=timezone.utc)


# --- project lock (one in-place writer per project per target) ---------------

class LockError(RuntimeError):
    """A project lock is held. ``waitable`` is true only when every holder is a
    running process and any recorded unknown-completion hazard belongs to one of them."""

    def __init__(self, message: str, *, waitable: bool = False) -> None:
        super().__init__(message)
        self.waitable = waitable


def lock_folder(key: str, state_root: Path | None = None) -> Path:
    """The folder that holds every lock taken under ``key`` (see ``ProjectLock``)."""
    digest = hashlib.sha256(key.encode()).hexdigest()[:16]
    return (state_root or default_state_root()) / "locks" / "project" / digest


def run_lock_key(project_id: str, kind: str, run_id: str) -> str:
    """The key of a lock taken for one run alone: ``kind`` is the run's transfer mode,
    ``none`` or ``commit``, for whoever drives the run, or ``cancel`` for its cancel."""
    if kind == "cancel":
        return f"{project_id} cancel {run_id}"
    return f"{project_id} {'untransferred' if kind == 'none' else kind} run {run_id}"


# A run's own lock folder, once empty and left alone this long, is removed by pruning,
# and so is a lock directory left half staged or half retired by a process that died.
RUN_LOCK_IDLE_SECONDS = 3600

# Name parts of a lock directory being published or retired; no lock name contains them.
LOCK_STAGING, LOCK_TRASH = ".staging-", ".trash-"

# Lock-table guards this process holds, by guard path and thread: a holder may take its
# own guard again (a fence write inside a lock acquisition, say) without deadlocking.
_HELD_GUARDS: set[tuple[str, int]] = set()


class ProjectLock:
    """Filesystem lock keyed by project and optional write scope.

    Uses an atomic directory create. The lock lives in remrun state, never in the
    project tree. An unscoped run takes the whole-project lock and conflicts with
    every scoped run. Scoped runs also serialize with each other: scopes narrow
    post-run pullback validation, but baseline attribution is still project-wide.

    A conflicting lock whose recorded pid has provably exited on this host is
    reclaimed, unless the project has an unknown-completion hazard: that fence, not
    the lock, guards a remote command that may still be running. ``abandon_expired``,
    given the hazard, abandons it when it has been unresolved too long and returns
    whether it did; it runs under the lock table's guard, so it must not wait on the
    network. A lock taken to settle exactly the hazard ``settling`` may reclaim dead
    holders despite it: settling that hazard is the point.
    """

    def __init__(self, project_id: str, target: str, state_root: Path | None = None,
                 scope: str | None = None, *, run_id: str | None = None,
                 adopt_dead_run: bool = False,
                 report: Callable[..., None] | None = None,
                 abandon_expired: Callable[[dict[str, Any]], object] | None = None,
                 settling: dict[str, Any] | None = None,
                 purpose: str | None = None) -> None:
        root = state_root or default_state_root()
        self.state_root = root
        self.root = lock_folder(project_id, root)
        scope_name = scope or "project"
        scope_key = hashlib.sha256(scope_name.encode()).hexdigest()[:16]
        self.path = (
            self.root / "whole.lock" if scope is None
            else self.root / "scopes" / f"{scope_key}.lock"
        )
        self.guard = self.root / ".guard"
        self.project_id = project_id
        self.target = target
        self.scope = scope
        self.run_id = run_id
        self.adopt_dead_run = adopt_dead_run
        self.report = report
        self.abandon_expired = abandon_expired
        self.settling = settling
        self.purpose = purpose

    @contextmanager
    def _staged_guard_record(self) -> Iterator[Path]:
        token = secrets.token_hex(16)
        staged = self.root / f".guard-{token}.tmp"
        pid = os.getpid()
        record = json.dumps({"pid": pid, "start": started(pid), "token": token,
                             "acquired_at": utc_now_iso()})
        try:
            for attempt in range(5):
                # Pruning removes an idle run's empty lock folder; one that goes between
                # making it and this first write inside it is made again.
                self.root.mkdir(parents=True, exist_ok=True)
                try:
                    staged.write_text(record, encoding="utf-8")
                    break
                except FileNotFoundError:
                    if attempt == 4:
                        raise
            yield staged
        finally:
            staged.unlink(missing_ok=True)

    def _acquire_guard(self) -> None:
        """Take the lock table's guard, a file that names its holder from the moment
        it exists, so a guard left by a holder that died is reclaimed like a lock."""
        from .transport import _install_output_no_replace

        deadline = time.time() + 5.0
        with self._staged_guard_record() as staged:
            while True:
                try:
                    _install_output_no_replace(staged, self.guard)
                    return
                except FileExistsError:
                    pass
                if self._reclaim_dead_guard():
                    continue
                if time.time() >= deadline:
                    why = self.holder_liveness(self._guard_info())[1]
                    raise LockError(
                        f"project {self.project_id} lock table is busy at {self.guard} ({why})"
                    )
                time.sleep(0.05)

    def _guard_info(self) -> dict[str, object]:
        if self.guard.is_dir():
            return {"metadata_state": "missing"}  # an older remrun's guard names no holder
        return self._read_info(self.guard)

    def _guard_holder_gone(self, info: dict[str, object]) -> bool:
        return self.holder_liveness(info)[0] is False

    def _reclaim_dead_guard(self) -> bool:
        """Remove one dead guard or reclaim marker. Retry admission after either.

        The marker is itself an atomically published holder record. A contender that
        finds an abandoned marker claims its token before removing it, just as for
        the guard. Rechecking the exact claimed record protects a live successor.
        """
        from .transport import _install_output_no_replace, _retry_windows_file_lock

        path = self.guard
        info = self._guard_info()
        seen: set[str] = set()
        while True:
            token = info.get("token")
            if (not isinstance(token, str) or not re.fullmatch(r"[0-9a-f]{32}", token)
                    or token in seen or not self._guard_holder_gone(info)):
                return False
            seen.add(token)
            marker = self.root / f".guard-reclaim-{token}"
            try:
                with self._staged_guard_record() as staged:
                    _install_output_no_replace(staged, marker)
            except FileExistsError:
                path = marker
                info = self._read_info(marker)
                continue
            try:
                if self._read_info(path) != info:
                    return False
                path.unlink()
            except OSError:
                return False  # e.g. a Windows contender has it open; try again
            finally:
                _retry_windows_file_lock(marker.unlink)
            if path == self.guard and self.report is not None:
                self.report("stale_lock_reclaimed", path=str(path), pid=info.get("pid"),
                            acquired_at=info.get("acquired_at"))
            return True

    def _release_guard(self) -> None:
        from .transport import _retry_windows_file_lock

        try:
            # A Windows contender reading the holder record briefly blocks its removal.
            _retry_windows_file_lock(self.guard.unlink)
        except OSError:
            pass

    @contextmanager
    def guarded(self, *, reentrant: bool = True) -> Iterator[None]:
        """Hold the lock table's guard: no lock of this project is taken meanwhile.
        A thread that already holds it holds it on, unless not ``reentrant``: taking a
        lock always takes the guard afresh."""
        key = (str(self.guard), threading.get_ident())
        if reentrant and key in _HELD_GUARDS:
            yield
            return
        self._acquire_guard()
        _HELD_GUARDS.add(key)
        try:
            yield
        finally:
            _HELD_GUARDS.discard(key)
            self._release_guard()

    def _lock_info(self, path: Path) -> dict[str, object]:
        return self._read_info(path / "info.json")

    @staticmethod
    def _read_info(info_path: Path) -> dict[str, object]:
        if not info_path.exists():
            return {"metadata_state": "missing"}
        try:
            info = read_json(info_path)
        except (OSError, UnicodeError, json.JSONDecodeError, TypeError) as exc:
            return {
                "metadata_state": "invalid",
                "metadata_error": type(exc).__name__,
            }
        if info is None:
            return {"metadata_state": "missing"}
        if not isinstance(info, dict):
            return {"metadata_state": "invalid", "metadata_error": "not an object"}
        return info

    def _describe_holder(self, path: Path) -> str:
        info = self._lock_info(path)
        metadata_state = info.get("metadata_state")
        if metadata_state == "missing":
            return "metadata=missing"
        if metadata_state == "invalid":
            return f"metadata=invalid error={info.get('metadata_error')}"
        scope = info.get("scope") or "project"
        return (
            f"scope={scope} target={info.get('target')} "
            f"pid={info.get('pid')} since {info.get('acquired_at')}"
        )

    def _conflicting_scope_locks(self) -> list[Path]:
        scopes_dir = self.root / "scopes"
        if not scopes_dir.exists():
            return []
        return sorted(p for p in scopes_dir.glob("*.lock") if p.is_dir())

    @staticmethod
    def holder_liveness(info: dict[str, object]) -> tuple[bool | None, str]:
        """(running?, why) for a lock or guard record; ``None`` when death cannot be
        proven. A running pid whose start time differs from the recorded one belongs to
        another process now, so the holder has exited."""
        if info.get("metadata_state") == "missing":
            return None, "lock metadata is missing"
        if info.get("metadata_state") == "invalid":
            return None, f"lock metadata is unreadable ({info.get('metadata_error')})"
        pid = info.get("pid")
        if isinstance(pid, bool) or not isinstance(pid, int):
            return None, "lock metadata has no integer pid"
        alive = pid_liveness(pid)
        if alive is None:
            return None, f"cannot prove holder pid {pid} has exited"
        start = info.get("start")
        if alive and type(start) is int and start > 0:
            current = started(pid)
            if current is not None and current != start:
                return False, f"holder pid {pid} has exited; another process now has it"
        return alive, f"holder pid {pid} is {'running' if alive else 'not running'}"

    def possibly_held(self) -> bool:
        """Whether any of this table's locks has a holder not provably gone."""
        whole = self.root / "whole.lock"
        paths = ([whole] if whole.exists() else []) + self._conflicting_scope_locks()
        return any(self.holder_liveness(self._lock_info(p))[0] is not False for p in paths)

    def live_holder_purposes(self, run_id: str) -> set[str | None]:
        """The ``purpose`` each live holder of this table's locks recorded for ``run_id``;
        None for a holder that recorded none."""
        whole = self.root / "whole.lock"
        paths = ([whole] if whole.is_dir() else []) + self._conflicting_scope_locks()
        purposes: set[str | None] = set()
        for path in paths:
            info = self._lock_info(path)
            if info.get("run_id") == run_id and self.holder_liveness(info)[0] is True:
                purpose = info.get("purpose")
                purposes.add(purpose if isinstance(purpose, str) else None)
        return purposes

    def live_holder_run_ids(self) -> set[str]:
        """Run ids recorded by this project's locks whose holder pid is running."""
        whole = self.root / "whole.lock"
        paths = ([whole] if whole.is_dir() else []) + self._conflicting_scope_locks()
        run_ids: set[str] = set()
        for path in paths:
            info = self._lock_info(path)
            if isinstance(info.get("run_id"), str) and self.holder_liveness(info)[0] is True:
                run_ids.add(str(info["run_id"]))
        return run_ids

    def busy_on_target(self) -> list[str]:
        """This project's locks whose holder may still be working on ``self.target``.

        Call inside ``guarded()``. A holder counts unless its pid has provably exited
        or its readable metadata names another target; unreadable metadata, which
        cannot say where its holder works, counts (fail closed).
        """
        whole = self.root / "whole.lock"
        paths = ([whole] if whole.exists() else []) + self._conflicting_scope_locks()
        busy: list[str] = []
        for path in paths:
            info = self._lock_info(path)
            alive, why = self.holder_liveness(info)
            target = info.get("target")
            if alive is False or (isinstance(target, str) and target != self.target):
                continue
            busy.append(f"{self._describe_holder(path)}; {why}")
        return busy

    @staticmethod
    def _remove_lock_dir(path: Path) -> bool:
        """Retire a lock in one step: rename it to a unique ``.trash-`` name beside it,
        then remove that. A process killed in between leaves only trash, which pruning
        sweeps (``_stale_lock_leftovers``), never a lock without its owner record."""
        trash = path.with_name(f"{path.name}{LOCK_TRASH}{secrets.token_hex(8)}")
        try:
            os.rename(path, trash)
        except OSError:
            return False
        shutil.rmtree(trash, ignore_errors=True)
        return True

    def _adopt_exact_dead_run(self, conflicts: list[Path]) -> bool:
        """Remove only this run's exact stale lock while holding the table guard."""
        if not self.adopt_dead_run or not self.run_id or conflicts != [self.path]:
            return False
        info = self._lock_info(self.path)
        if (
            info.get("run_id") != self.run_id
            or info.get("project_id") != self.project_id
            or info.get("target") != self.target
            or info.get("scope") != (self.scope or "project")
            or self.holder_liveness(info)[0] is not False
        ):
            return False
        return self._remove_lock_dir(self.path)

    def _reclaim_or_refuse(self, conflicts: list[Path]) -> None:
        """Reclaim provably dead holders; raise ``LockError`` for any that remain."""
        try:
            hazard = read_unknown_completion_hazard(self.project_id, self.state_root)
            if hazard is not None and self.abandon_expired is not None and (
                self.abandon_expired(hazard)
            ):
                hazard = read_unknown_completion_hazard(self.project_id, self.state_root)
            if hazard is not None and hazard == self.settling:
                hazard = None  # this acquisition owns the run in order to settle it
            hazard_note = None if hazard is None else (
                f"unknown-completion hazard for run {hazard['run_id']} is recorded; "
                "prove that command ended, then `remrun resolve-unknown "
                f"{hazard['run_id']} --confirmed-ended`, or leave it: remrun abandons it "
                "by itself once `[logging] abandon_unresolved_after_days` have passed "
                "(two to four times that for a durable run), unless its job is seen running"
            )
        except UnknownCompletionHazardError as exc:
            hazard, hazard_note = {"run_id": None}, str(exc)
        blocking: list[tuple[Path, bool | None, str]] = []
        live_run_ids: set[str] = set()
        for path in conflicts:
            info = self._lock_info(path)
            alive, why = self.holder_liveness(info)
            if alive is False and hazard_note is None and self._remove_lock_dir(path):
                if self.report is not None:
                    self.report(
                        "stale_lock_reclaimed", path=str(path),
                        run_id=info.get("run_id"), pid=info.get("pid"),
                        target=info.get("target"), scope=info.get("scope"),
                        acquired_at=info.get("acquired_at"),
                    )
                continue
            if alive is False:
                why = f"{why}, but {hazard_note}" if hazard_note else f"{why}; removal failed"
            elif alive and isinstance(info.get("run_id"), str):
                live_run_ids.add(info["run_id"])
            blocking.append((path, alive, why))
        if not blocking:
            return
        path, _alive, why = blocking[0]
        raise LockError(
            f"project {self.project_id} already locked at {path} "
            f"({self._describe_holder(path)}); not reclaimed: {why}",
            waitable=(
                all(alive is True for _p, alive, _w in blocking)
                and (hazard is None or hazard["run_id"] in live_run_ids)
            ),
        )

    def _acquire_once(self) -> None:
        with self.guarded(reentrant=False):
            whole = self.root / "whole.lock"
            conflicts = ([whole] if whole.exists() else []) + self._conflicting_scope_locks()
            if conflicts and not self._adopt_exact_dead_run(conflicts):
                self._reclaim_or_refuse(conflicts)

            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                raise LockError(
                    f"project {self.project_id} already locked at {self.path} "
                    f"({self._describe_holder(self.path)})"
                )
            # A lock directory without its owner record can never be proved stale, so it
            # would block every later run. The lock is staged with its record under a
            # name nothing reads as a lock, then published by one rename under the guard:
            # a process killed at any point leaves either nothing or a whole lock.
            staging = self.path.with_name(
                f"{self.path.name}{LOCK_STAGING}{secrets.token_hex(8)}")
            try:
                staging.mkdir()
                write_json(
                    staging / "info.json",
                    {"project_id": self.project_id, "target": self.target,
                     "scope": self.scope or "project",
                     "run_id": self.run_id, "purpose": self.purpose,
                     "pid": os.getpid(), "start": started(os.getpid()),
                     "acquired_at": utc_now_iso()},
                )
                os.rename(staging, self.path)
            except BaseException:
                # Until the rename nothing names the staged directory as a lock, so it
                # and everything in it are this process's own.
                shutil.rmtree(staging, ignore_errors=True)
                raise

    def acquire(self, wait_seconds: float = 0.0) -> "ProjectLock":
        """Take the lock, polling up to ``wait_seconds`` while a running holder has it."""
        deadline = time.monotonic() + max(0.0, wait_seconds)
        delay = 0.5
        waited = False
        while True:
            try:
                self._acquire_once()
                return self
            except LockError as exc:
                remaining = deadline - time.monotonic()
                if not exc.waitable:
                    raise
                if remaining <= 0:
                    if waited:
                        raise LockError(
                            f"{exc}; gave up after waiting {wait_seconds:g}s"
                        ) from exc
                    raise
                if not waited:
                    waited = True
                    if self.report is not None:
                        self.report("lock_wait", seconds=wait_seconds, message=str(exc))
                time.sleep(min(delay, remaining))
                delay = min(delay * 2, 5.0)

    def release(self) -> None:
        self._remove_lock_dir(self.path)

    def __enter__(self) -> "ProjectLock":
        return self.acquire()

    def __exit__(self, *exc: object) -> None:
        self.release()


def local_write_lock(
    local_root: Path, state_root: Path | None = None, *,
    report: Callable[..., None] | None = None,
) -> ProjectLock:
    """The lock that serializes remrun's own writes into one local project tree.

    Ordinary runs hold the project lock and commit runs do not, yet both write files
    into the same local tree. Each phase that checks a local project file and then
    writes or deletes it holds this lock, so whichever phase goes second sees the
    first one's write as a local change. It is keyed by the resolved local root, the
    tree it guards, and has its own lock table and guard. The key is the directory's
    filesystem identity (device and inode), so every spelling of one directory (``proj``
    and ``PROJ`` on a case-insensitive filesystem, a symlinked path) shares one lock.

    Acquisition order: a run's project lock (or its per-run lock) first, then this one.
    Its holder takes no other lock, so the two never wait on each other.
    """
    key = directory_identity(local_root)
    return ProjectLock(f"{key} local writes", "local", state_root, report=report)


# Marks a directory identity that cannot tell directories apart (inode number 0).
NO_FILE_IDENTITY = "without file identity"


def directory_identity(path: Path) -> str:
    """A directory's filesystem identity: its device and inode.

    Every spelling of one directory (``proj`` and ``PROJ`` on a case-insensitive
    filesystem, a symlinked path) has one identity, and a directory later created at
    the same path has another. Raises ``OSError`` when the path is missing or is not
    a directory.
    """
    info = Path(path).resolve().stat()
    if not stat.S_ISDIR(info.st_mode):
        raise NotADirectoryError(f"{path} is not a directory")
    if info.st_ino:
        return f"dev {info.st_dev} ino {info.st_ino}"
    # The filesystem reports no file identity, so its directories cannot be told
    # apart: they all share one identity. Conservative for the write lock (unrelated
    # projects there serialize their writes); output delivery refuses it.
    return f"dev {info.st_dev} {NO_FILE_IDENTITY}"


# --- retention ---------------------------------------------------------------

@dataclass(frozen=True)
class RetentionPolicy:
    """How long run state is kept (see config/defaults.toml [logging]). Lean by design —
    remrun state is regenerable and safe to delete. Ordering invariant:
    full_log_days <= failed_log_days <= summary_days (the run dir can't be deleted before
    its own heavy artifacts)."""
    full_log_days: int = 3        # heavy artifacts (logs + manifests) for ok runs
    failed_log_days: int = 7      # heavy artifacts for failed/aborted runs (debug headroom)
    summary_days: int = 7         # the lightweight summary.json (run dir) lifetime
    max_log_bytes: int = 100 * 1024 * 1024
    # Conflict/backup area (rollback snapshots — full file copies, so the main growth
    # risk). Short-lived recovery aids, capped three ways:
    backup_below_bytes: int = 50 * 1024 * 1024   # don't snapshot files larger than this (0=unlimited)
    backup_days: int = 3                           # delete conflict/backup dirs older than this
    max_backup_bytes: int = 1024 * 1024 * 1024     # hard size budget for conflicts/ (0=unlimited)
    abandon_unresolved_days: int = 7   # abandon a run whose completion stayed unknown this long
    git_cache_idle_days: int = 1       # a target's copy of a project's history nothing used


@dataclass
class PruneReport:
    runs_deleted: int = 0
    runs_trimmed: int = 0
    bytes_freed: int = 0
    details: list[str] = field(default_factory=list)


_HEAVY_NAMES = {"stdout.log", "stderr.log"}


def _is_heavy(name: str) -> bool:
    return name in _HEAVY_NAMES or name.endswith("manifest.json")


def _dir_size(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def abandonment(summary: object) -> dict[str, Any] | None:
    """The record of remrun abandoning the run whose summary this is, or ``None``.

    Its ``pending`` lists what abandoning still owes: ``release_grant``, or nothing. Its
    ``end`` is ``controller gone`` (a run that is not durable, whose controller is
    provably gone), ``assumed after 2x`` (a durable run unresolved for twice the
    abandonment age), or ``confirmed`` once an operator confirmed it.
    """
    if not isinstance(summary, dict) or summary.get("completion_state") != "abandoned":
        return None
    resolution = summary.get("unknown_resolution")
    if not isinstance(resolution, dict) or resolution.get("action") != "abandoned":
        return None
    return resolution


def abandonment_owes(resolution: dict[str, Any]) -> list[str] | None:
    """What an abandonment record still owes, its ``pending``; None when that is not an
    explicit list of names (missing and null included), so nothing may act on the
    record or remove it."""
    pending = resolution.get("pending")
    if not isinstance(pending, list) or not all(isinstance(item, str) for item in pending):
        return None
    return list(pending)


def abandoned_at(summary: object) -> datetime | None:
    """When remrun abandoned the run whose summary this is; ``None`` if it did not."""
    resolution = abandonment(summary)
    if resolution is None:
        return None
    try:
        when = datetime.strptime(resolution["resolved_at"], "%Y-%m-%dT%H:%M:%SZ")
    except (KeyError, TypeError, ValueError):
        return None
    return when.replace(tzinfo=timezone.utc)


def _stale_lock_leftovers(root: Path, now: datetime) -> list[Path]:
    """Lock directories a process was staging or retiring when it died, untouched for
    ``RUN_LOCK_IDLE_SECONDS``.

    A publisher holds its table's guard until its staged lock is renamed into place, so
    nothing in a table whose guard has a holder not provably gone is touched; nor is a
    leftover whose recorded owner (pid and start time) is not provably gone, however
    long it has paused.
    """
    leftovers: list[Path] = []
    tables = root / "locks" / "project"
    for table in sorted(tables.iterdir()) if tables.is_dir() else ():
        guard = table / ".guard"
        if guard.exists() or guard.is_symlink():
            record = ({"metadata_state": "missing"} if guard.is_dir()
                      else ProjectLock._read_info(guard))
            if ProjectLock.holder_liveness(record)[0] is not False:
                continue
        for folder in (table, table / "scopes"):
            for marker in (LOCK_STAGING, LOCK_TRASH):
                for path in sorted(folder.glob(f"*.lock{marker}*")):
                    owner = path / "info.json"
                    try:
                        if now.timestamp() - path.stat().st_mtime < RUN_LOCK_IDLE_SECONDS or (
                            owner.exists() and ProjectLock.holder_liveness(
                                ProjectLock._read_info(owner))[0] is not False
                        ):
                            continue
                    except OSError:
                        continue
                    leftovers.append(path)
    return leftovers


def _idle_run_lock_folders(
    run_id: str, summary: object, root: Path, now: datetime, *, any_age: bool = False
) -> list[Path]:
    """The run's own lock folders (``run_lock_key``) that are empty and have been left
    alone for ``RUN_LOCK_IDLE_SECONDS``, or, with ``any_age`` (its journal entry is going,
    after which they could no longer be found), at all. A project's own lock folder is
    never one."""
    if not isinstance(summary, dict):
        return []
    project_id = summary.get("project_id")
    plan = summary.get("plan")
    project = plan.get("project") if isinstance(plan, dict) else None
    if not isinstance(project_id, str) and isinstance(project, dict):
        project_id = project.get("project_id")
    if not isinstance(project_id, str) or not project_id:
        return []
    idle: list[Path] = []
    for kind in ("none", "commit", "cancel"):
        folder = lock_folder(run_lock_key(project_id, kind, run_id), root)
        try:
            if any(folder.iterdir()) or (
                not any_age
                and now.timestamp() - folder.stat().st_mtime < RUN_LOCK_IDLE_SECONDS
            ):
                continue
        except OSError:
            continue
        idle.append(folder)
    return idle


def run_is_failed(summary: dict[str, Any] | None) -> bool:
    if not summary:
        return False
    if summary.get("error"):
        return True
    ec = summary.get("exit_code")
    return ec is not None and ec != 0


def prune_state(
    policy: RetentionPolicy,
    *,
    now: datetime | None = None,
    state_root: Path | None = None,
    dry_run: bool = False,
    older_than_days: int | None = None,
    keep: int | None = None,
    exempt_run_id: str | None = None,
    exempt_run_ids: Iterable[str] = (),
) -> PruneReport:
    """Prune the run journal under the state root.

    Each run's own lock folders go once empty and idle (``_idle_run_lock_folders``), and
    so do lock directories a dead process left half staged or retired
    (``_stale_lock_leftovers``).

    Modes (first that applies wins per run):
    - ``keep=N``: protect the newest N runs, delete the rest entirely.
    - ``older_than_days=D``: delete whole run dirs older than D days.
    - otherwise the tiered ``policy``: after the heavy-retention window strip
      logs+manifests but keep summary.json; after ``summary_days`` delete the dir.
    """
    now = now or datetime.now(timezone.utc)
    root = state_root or default_state_root()
    report = PruneReport()
    exemptions = set(exempt_run_ids)
    if exempt_run_id:
        exemptions.add(exempt_run_id)
    # Active unknown-completion hazards pin their original summary so explicit
    # resolution can record the operator action. A malformed hazard aborts pruning
    # rather than deleting evidence needed to repair it.
    exemptions.update(record["run_id"] for record, _ in unknown_completion_fences(root))
    for leftover in _stale_lock_leftovers(root, now):
        if not dry_run:
            shutil.rmtree(leftover, ignore_errors=True)
        report.details.append(f"remove {leftover.relative_to(root).as_posix()} (stale lock)")
    runs_root = root / "runs"

    run_dirs = sorted([d for d in runs_root.iterdir() if d.is_dir()],
                      key=lambda d: d.name, reverse=True) if runs_root.exists() else []
    protected = {d.name for d in run_dirs[:keep]} if keep is not None else set()

    for d in run_dirs:
        if d.name in exemptions:
            continue
        ts = parse_run_timestamp(d.name)
        age_days = (now - ts).days if ts else None
        summary = read_json(d / "summary.json")
        resolution = abandonment(summary)
        owes = None if resolution is None else abandonment_owes(resolution)
        if resolution is not None and (owes is None or owes):
            # What abandoning still owes is retried from this record, and a malformed
            # one (reported by the sweeps) is kept for repair.
            continue
        failed = run_is_failed(summary)

        delete_whole = False
        trim_heavy = False
        if keep is not None:
            delete_whole = d.name not in protected
        elif older_than_days is not None:
            delete_whole = age_days is not None and age_days > older_than_days
        else:
            # An abandoned run is aged from its abandonment, so that `resume` and
            # `resolve-unknown` can still say what became of it.
            since = abandoned_at(summary)
            if since is not None:
                age_days = (now - since).days
            heavy_days = policy.failed_log_days if failed else policy.full_log_days
            if age_days is not None and age_days > policy.summary_days:
                delete_whole = True
            elif age_days is not None and age_days > heavy_days:
                trim_heavy = True

        for folder in _idle_run_lock_folders(d.name, summary, root, now, any_age=delete_whole):
            if not dry_run:
                try:
                    folder.rmdir()  # refused, harmlessly, if a lock was taken there meanwhile
                except OSError:
                    continue
            report.details.append(f"remove {folder.relative_to(root).as_posix()} (idle run lock)")

        if delete_whole:
            report.bytes_freed += _dir_size(d)
            report.runs_deleted += 1
            report.details.append(f"delete runs/{d.name}")
            if not dry_run:
                shutil.rmtree(d, ignore_errors=True)
        elif trim_heavy:
            freed = 0
            for f in d.iterdir():
                if f.is_file() and _is_heavy(f.name):
                    freed += f.stat().st_size
                    if not dry_run:
                        f.unlink(missing_ok=True)
            if freed:
                report.bytes_freed += freed
                report.runs_trimmed += 1
                report.details.append(f"trim runs/{d.name}")

    # Conflict/backup area (rollback snapshots — full file copies). Bounded two ways:
    # (1) age: short-lived recovery aids, deleted after backup_days (NOT summary_days);
    # (2) size: a hard byte budget — if the area still exceeds max_backup_bytes after the
    #     age pass, delete oldest dirs until under it. This guarantees the rollback net
    #     can't make the state grow without bound (e.g. backing up large media).
    conflicts_root = root / "conflicts"
    if conflicts_root.exists() and keep is None:
        cutoff = older_than_days if older_than_days is not None else policy.backup_days
        pruned: set[Path] = set()  # track so the budget pass doesn't double-count (dry-run)
        for d in sorted(conflicts_root.iterdir()):
            if not d.is_dir():
                continue
            if d.name in exemptions:
                continue  # never prune the in-flight run's own recovery copy before it's reported
            ts = parse_run_timestamp(d.name)
            age_days = (now - ts).days if ts else None
            if age_days is not None and age_days > cutoff:
                report.bytes_freed += _dir_size(d)
                report.runs_deleted += 1
                report.details.append(f"delete conflicts/{d.name}")
                pruned.add(d)
                if not dry_run:
                    shutil.rmtree(d, ignore_errors=True)

        budget = policy.max_backup_bytes
        if budget and older_than_days is None:
            remaining = [d for d in sorted(conflicts_root.iterdir())
                         if d.is_dir() and d not in pruned and d.name not in exemptions]
            sizes = {d: _dir_size(d) for d in remaining}
            total = sum(sizes.values())
            # Delete oldest-first (run-id names sort chronologically) until under budget.
            for d in remaining:
                if total <= budget:
                    break
                total -= sizes[d]
                report.bytes_freed += sizes[d]
                report.runs_deleted += 1
                report.details.append(f"delete conflicts/{d.name} (over backup budget)")
                if not dry_run:
                    shutil.rmtree(d, ignore_errors=True)

    return report
