"""``--transfer commit``: run a clean HEAD in a run-private tree on the target.

The source comes from git, never from the target's synced checkout. A remrun-owned
bare cache under the target's state root receives a bundle (incremental when the cache
already holds an ancestor), and each run clones it into ``<state_root>/work/<id>/tree``.
Each ``--input`` is copied into the tree from a content-addressed cache beside it,
``<state_root>/work/inputs/<sha256>``, and sent only when the cache lacks it. Only the
declared ``--output`` paths return, through the ordinary pullback; the tree is removed
after a clean, verified pullback and retained otherwise.
"""
from __future__ import annotations

import hashlib
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Callable, Iterator

from .config import RemrunConfig, work_min_free_fraction
from .gitsync import (
    GitSyncError,
    _bounded_metadata_transport,
    _remote_git,
    _remote_git_ok,
    _remote_memory_limit_mib,
    _repository_scaled_transport,
)
from .manifest import (
    ManifestError,
    build_manifest,
    nonregular_paths,
    path_identity,
    path_within,
    sha256_file,
    should_exclude,
)
from .models import Device, RunPlan
from .planner import paths_overlap
from .reconcile import PullbackResult, postrun_pullback
from .remote.runner import INPUT_STAGED
from .state import (
    ManifestFormatError,
    ProjectLock,
    RetentionPolicy,
    UnknownCompletionHazardError,
    _safe_component,
    conflict_dir,
    default_state_root,
    per_run_completion_fences,
    read_json,
    read_manifest,
    read_unknown_completion_hazard,
    run_dir,
    started,
    utc_now_iso,
    write_json,
    write_manifest,
)
from .transport import BaseTransport, TransportError, make_transport

# Commit-cache refs, one per seeded run; the newest few stay as incremental bases.
_CACHE_REFS = "refs/remrun/runs/"
_CACHE_REFS_KEPT = 16
# A launch removes at most this many idle git caches, so that none is held up for long by
# what earlier ones left; `clean --work`, and a launch short of disk, remove them all.
_CACHES_PER_LAUNCH = 4
# Lists in summaries and events stay bounded; the count is always exact.
_LISTED_PATHS = 200
# The work ids work_paths allocates; nothing else is ever removed as a work tree.
_WORK_ID = re.compile(r"[0-9a-f]{10}")


class CommitSourceError(ValueError):
    """The controller's checkout cannot be a commit run's source."""

    def __init__(self, message: str, paths: list[str] | None = None) -> None:
        super().__init__(message)
        self.paths = paths or []


class CandidateRefusal(Exception):
    """This target cannot host the run; nothing was written to it."""

    def __init__(self, state: str, reason: str) -> None:
        super().__init__(reason)
        self.state = state
        self.reason = reason


@dataclass(frozen=True)
class CommitSource:
    commit: str
    tree_bytes: int
    inputs: tuple[dict[str, Any], ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {"commit": self.commit, "inputs": [dict(item) for item in self.inputs]}


@dataclass
class CommitWork:
    """Where one commit run lives on its target, in the target's native path form."""

    work_id: str
    path: str
    tree: str
    cache: str
    root: str
    # Written into the tree's directory when it is made, and kept with every record of
    # it: a removal checks it on the target, so a tree another run made at the same
    # path is never taken for this one.
    owner: str
    # Set once the target has been written for this run, and once its command may have
    # started; a seeded, never-dispatched tree is removed by the caller.
    seeded: bool = False
    dispatched: bool = False
    extra: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"id": self.work_id, "path": self.path, "tree": self.tree, "owner": self.owner}


# --- controller side: the source ------------------------------------------------

def _git(root: Path, *args: str) -> bytes:
    proc = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(root), *args],
        capture_output=True, check=False,
    )
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip() or f"exit {proc.returncode}"
        raise CommitSourceError(f"git {' '.join(args)} failed in {root}: {detail}")
    return proc.stdout


def _nul_fields(data: bytes) -> list[str]:
    return [os.fsdecode(item) for item in data.split(b"\0") if item]


def _status_paths(raw: bytes) -> list[str]:
    """Paths named by ``git status --porcelain=v1 -z`` (both sides of a rename)."""
    paths: list[str] = []
    fields = raw.split(b"\0")
    index = 0
    while index < len(fields):
        entry = fields[index]
        index += 1
        if len(entry) < 4:
            continue
        paths.append(os.fsdecode(entry[3:]))
        if entry[:1] in {b"R", b"C"} or entry[1:2] in {b"R", b"C"}:
            if index < len(fields) and fields[index]:
                paths.append(os.fsdecode(fields[index]))
            index += 1
    return paths


def commit_source(plan: RunPlan) -> CommitSource:
    """Prove the local checkout is a clean HEAD, apart from declared outputs and inputs.

    The project root must be its repository's top level, so project paths and
    repository paths agree. Tracked changes outside ``--output``/``--input`` refuse
    the run: a commit run is the commit, plus exactly the files it names.
    """
    root = plan.project.local_project_root
    top = os.fsdecode(_git(root, "rev-parse", "--show-toplevel").strip())
    if Path(top).resolve() != root.resolve():
        raise CommitSourceError(
            f"--transfer commit needs the project root {root} to be its git repository's "
            f"top level (git reports {top})"
        )
    commit = _git(root, "rev-parse", "--verify", "--quiet", "HEAD^{commit}").decode().strip()
    if len(commit) not in {40, 64}:
        raise CommitSourceError("--transfer commit needs a commit at HEAD")
    # As written: a slash-less output covers a tracked folder's files only for the
    # pullback, never to admit edits that the command did not start from.
    declared = (*plan.outputs, *plan.inputs)
    dirty = sorted({
        path for path in _status_paths(
            _git(root, "status", "--porcelain=v1", "-z", "--untracked-files=no")
        ) if not path_within(path, declared)
    })
    if dirty:
        raise CommitSourceError(
            f"{len(dirty)} tracked file(s) differ from HEAD outside --output/--input; "
            "commit them, or name them with --input",
            dirty,
        )
    tree_bytes = 0
    links: list[str] = []
    tracked: list[str] = []
    for line in _nul_fields(_git(root, "ls-tree", "-r", "-l", "-z", "--full-tree", commit)):
        meta, _tab, path = line.partition("\t")
        tracked.append(path)
        parts = meta.split()
        if len(parts) == 4 and parts[1] == "commit":
            raise CommitSourceError(
                f"--transfer commit does not check out submodules ({path} is one)"
            )
        if parts[:1] == ["120000"]:
            links.append(path)
        if len(parts) == 4 and parts[3].isdigit():
            tree_bytes += int(parts[3])
    # remrun returns only regular files. A symlink or special file at, above or under an
    # output would be skipped by the manifests (or, locally, written through), so one
    # already in HEAD or in the working tree refuses the run before any target.
    for rel in plan.outputs:
        link = _head_link(rel, links)
        if link is not None:
            raise CommitSourceError(
                f"--output {rel}: HEAD has a symlink at {link}; remrun returns only "
                "regular files"
            )
    _refuse_respelled_outputs(plan.outputs, [*tracked, *plan.inputs])
    try:
        odd = nonregular_paths(root, plan.covered_outputs)
    except ManifestError as exc:
        raise CommitSourceError(f"--output: {exc}") from exc
    if odd:
        raise CommitSourceError(
            f"--output: {odd[0]} is a symlink or special file in this project; remrun "
            "returns only regular files"
        )
    inputs = []
    for rel in plan.inputs:
        # The overlay is written into the checked-out commit, where a symlink of HEAD's
        # at or above it would carry the write out of the private tree; locally, one
        # would read bytes from outside the project. Both are refused.
        link = _head_link(rel, links)
        if link is not None:
            raise CommitSourceError(
                f"--input {rel}: HEAD has a symlink at {link}, so the overlay could be "
                "written outside the run's private tree"
            )
        local = root.joinpath(*rel.split("/"))
        try:
            odd = nonregular_paths(root, [rel])
        except ManifestError as exc:
            raise CommitSourceError(f"--input {rel}: {exc}") from exc
        if odd or not local.is_file() or not local.resolve().is_relative_to(root.resolve()):
            raise CommitSourceError(
                f"--input {rel}: no such regular file in this project"
                + (f" ({odd[0]} is a symlink or special file)" if odd else "")
            )
        inputs.append({"path": rel, "bytes": local.stat().st_size, "sha256": sha256_file(local)})
    return CommitSource(commit=commit, tree_bytes=tree_bytes, inputs=tuple(inputs))


def _refuse_respelled_outputs(outputs: tuple[str, ...], present: list[str]) -> None:
    """Refuse an output that spells a path of the private tree another way.

    The tree is HEAD plus the ``--input`` files. On a target that ignores case or
    Unicode form, `--output Results/` is HEAD's `results/`: the command writes under
    HEAD's spelling, while the pullback returns paths as declared.
    """
    spellings: dict[str, set[str]] = {}
    for rel in outputs:
        for prefix in _prefixes(rel.rstrip("/")):
            spellings.setdefault(path_identity(prefix), set()).add(prefix)
    for path in present:
        for prefix in _prefixes(path):
            names = spellings.get(path_identity(prefix))
            if names is None:
                break  # outputs' prefixes are prefix-closed: nothing deeper can match
            names.add(prefix)
    for rel in outputs:
        for prefix in _prefixes(rel.rstrip("/")):
            other = sorted(spellings[path_identity(prefix)] - {prefix})
            if other:
                raise CommitSourceError(
                    f"--output {rel}: {prefix} is spelled {other[0]} in the commit, an "
                    "--input or another --output; a target that ignores case or Unicode "
                    "form takes them for one path, so spell them alike"
                )


def _prefixes(rel: str) -> list[str]:
    parts = rel.split("/")
    return ["/".join(parts[:depth]) for depth in range(1, len(parts) + 1)]


def _head_link(rel: str, links: list[str]) -> str | None:
    """A symlink of HEAD at, above or under project path ``rel`` (by ``path_identity``,
    since the target's filesystem may ignore case)."""
    return next((link for link in links if paths_overlap(link + "/", rel)), None)


# --- target layout ---------------------------------------------------------------

def _target_path(device_windows: bool, raw: str) -> PurePosixPath | PureWindowsPath:
    return PureWindowsPath(raw) if device_windows else PurePosixPath(raw)


def _inside(child: str, parent: str, *, windows: bool) -> bool:
    a, b = _target_path(windows, child), _target_path(windows, parent)
    fold = (lambda parts: [p.lower() for p in parts]) if windows else list
    return fold(a.parts[: len(b.parts)]) == fold(b.parts)


def _state_root(transport: BaseTransport) -> str:
    """The target's state root as an absolute native path; ``ValueError`` otherwise.

    A ``~`` root needs the target's home, which a transport learns by probing; one that
    has not probed yet (resume, cleanup) probes once, read-only.
    """
    device = transport.device
    state_root = transport.expand_remote(device.state_root)
    if state_root.startswith("~"):
        transport.probe()
        state_root = transport.expand_remote(device.state_root)
    if not state_root or state_root.startswith("~") or not _target_path(
        transport.target_is_windows, state_root
    ).is_absolute():
        raise ValueError(f"{device.name}: state_root did not resolve to an absolute path")
    return state_root


def work_paths(transport: BaseTransport, plan: RunPlan) -> CommitWork:
    """Allocate this attempt's private tree under the target's state root.

    The short id keeps Windows paths short. A state root inside the target's project
    root would put remrun's work tree in the synced tree, so it is refused.
    """
    windows = transport.target_is_windows
    state_root = _state_root(transport)
    project_root = transport.expand_remote(plan.target.project_root)
    if project_root and _inside(state_root, project_root, windows=windows):
        raise ValueError(
            f"{plan.target.name}: --transfer commit keeps its work outside project trees, "
            f"but state_root {state_root} is inside project_root {project_root}"
        )
    root = transport.native_join(state_root, "work")
    work_id = secrets.token_hex(5)
    path = transport.native_join(root, work_id)
    project_hash = hashlib.sha256(plan.project.project_id.encode("utf-8")).hexdigest()[:16]
    return CommitWork(
        work_id=work_id, path=path, tree=transport.native_join(path, "tree"),
        cache=transport.native_join(root, "git", f"{project_hash}.git"), root=root,
        owner=secrets.token_hex(8),
    )


# --- controller-local registry of this controller's work trees -------------------

_REGISTRY = "commit-work"


def _registry_dir(target: str, state_root: Path | None = None) -> Path:
    return (state_root or default_state_root()) / _REGISTRY / _safe_component(target)


def _registry_path(target: str, work_id: str) -> Path:
    return _registry_dir(target) / f"{work_id}.json"


# Beside a target's records: this controller has used that target's input cache, so
# `clean --work` prunes the cache even once no tree record is left.
_INPUT_CACHE_MARK = "input-cache"


def _input_cache_mark(target: str) -> Path:
    return _registry_dir(target) / _INPUT_CACHE_MARK


def record_work(
    plan: RunPlan, run_id: str, work: CommitWork, state: str, reason: str | None = None
) -> None:
    write_json(_registry_path(plan.target.name, work.work_id), {
        "version": 1, "work_id": work.work_id, "run_id": run_id,
        "project_id": plan.project.project_id, "target": plan.target.name,
        "path": work.path, "owner": work.owner,
        "created_at": work.extra.get("created_at") or utc_now_iso(),
        "updated_at": utc_now_iso(), "state": state, "reason": reason,
        # The controller seeding the tree: until its fence is published at dispatch,
        # this process being alive is what keeps the tree from being pruned. Its start
        # time tells it from a later process that was given the same pid.
        "pid": os.getpid(), "start": started(os.getpid()),
    })


def _work_dir(
    transport: BaseTransport, work_id: object, path: object, report: Callable[..., None],
    *, tree: object = None,
) -> str | None:
    """``path`` when it is exactly ``<state_root>/work/<work_id>`` (with its ``tree``)
    for an id remrun allocates; otherwise ``None``, reported as ``work_remove_refused``.

    The path comes from a record or summary, and a wrong one would be deleted
    recursively. This is the controller's check of the names; the target checks the
    directory itself (``BaseTransport.work_tree``). ``ValueError`` when the state root
    cannot be resolved right now.
    """
    if not isinstance(work_id, str) or not _WORK_ID.fullmatch(work_id):
        report("work_remove_refused", work_id=work_id, path=path,
               reason="not a work id remrun allocates")
        return None
    expected = transport.native_join(_state_root(transport), "work", work_id)
    if path != expected or tree not in {None, transport.native_join(expected, "tree")}:
        report("work_remove_refused", work_id=work_id, path=path, tree=tree,
               reason=f"not this target's work directory {expected} and its tree")
        return None
    return expected


def _on_target(
    transport: BaseTransport, action: str, work_id: object, path: object, owner: object,
    report: Callable[..., None], *, tree: object = None, unmarked: bool = False,
) -> dict[str, Any] | None:
    """Measure or remove one tree after both the controller's and the target's checks;
    ``None`` (reported as ``work_remove_refused``) when either refuses. A tree without an
    owner marker answers ``unmarked`` unless ``unmarked`` allows it (see
    ``BaseTransport.work_tree``)."""
    if _work_dir(transport, work_id, path, report, tree=tree) is None:
        return None
    answer = transport.work_tree(
        action, _state_root(transport), str(work_id), owner if isinstance(owner, str) else None,
        unmarked,
    )
    if answer["status"] == "refused":
        report("work_remove_refused", work_id=work_id, path=path, reason=answer["reason"])
        return None
    return answer


def remove_work(
    transport: BaseTransport, target: str, work_id: object, path: object,
    report: Callable[..., None], *, tree: object = None, owner: object = None,
    unmarked: bool = False,
) -> str:
    """Remove one work tree and its registry record: ``removed``, ``remove_failed``,
    ``remove_refused`` or ``unmarked``.

    Only a tree both ``_work_dir`` and the target confirm, whose owner marker is
    ``owner``, is ever removed. Any other is refused and reported, and its record is left
    untouched, so ``prune_work_trees`` reaches it again on later commit launches on this
    target and refuses it again. A tree without a marker (seeded before markers, or by an
    older controller) is left and reported as ``legacy-unmarked`` with its size, unless
    ``unmarked`` allows it for a record that expects no marker. A summary's
    ``remove_refused`` is final: ``resume`` does not retry it. A failed removal, or a
    state root that cannot be resolved right now, keeps the record (state
    ``remove_failed``) so the next commit launch on this target, or ``resume``, retries
    it. A record that cannot be deleted after its tree is gone is reported, and
    ``remove_failed`` is returned.
    """
    try:
        answer = _on_target(
            transport, "remove", work_id, path, owner, report, tree=tree, unmarked=unmarked,
        )
        if answer is None:
            return "remove_refused"
        if answer["status"] == "unmarked":
            report("work_kept", reason="legacy-unmarked", work_id=work_id, path=path,
                   bytes=answer["bytes"])
            return "unmarked"
    except (ValueError, TransportError, NotImplementedError, OSError) as exc:
        record_path = _registry_path(target, str(work_id))
        record = read_json(record_path) or {"version": 1, "work_id": work_id, "path": path}
        record.update(state="remove_failed", reason=f"removal failed: {exc}",
                      updated_at=utc_now_iso())
        write_json(record_path, record)
        return "remove_failed"
    record_path = _registry_path(target, str(work_id))
    try:
        record_path.unlink(missing_ok=True)
    except OSError as exc:
        report("work_record_unremovable", work_id=work_id, path=str(record_path),
               detail=f"the tree is gone but its record stays: {exc}")
        return "remove_failed"
    return "removed"


def _verdict(
    path: Path, target: str, cutoff: datetime
) -> tuple[dict[str, Any] | None, str | None]:
    """One registry record and why its tree stays (``None``: it may be removed now).

    ``(None, None)`` for a record that does not parse. A record names its target, and
    only that target's transport may act on it (``other-target`` otherwise): two device
    names can share one registry folder. A failed removal may be retried at once; a
    retained tree, or one orphaned by a crash before its run finished, only after
    ``[logging] failed_log_retention_days`` (``retention`` until then). An ``active``
    tree whose controller may still be seeding it stays (``seeding``), and so does one
    whose run holds its completion fence, and with it any output lease (``fenced``). The
    fence is read after the controller is proven gone, since a controller publishes its
    fence before it exits. A fence that does not parse raises.
    """
    record = read_json(path)
    if not isinstance(record, dict) or not all(
        isinstance(record.get(key), str) and record[key]
        for key in ("path", "project_id", "run_id")
    ) or record.get("work_id") != path.stem:
        return None, None
    if record.get("target") != target:
        return record, "other-target"
    # A tree is recorded `active` before seeding but fenced only at dispatch, so in
    # between only its controller protects it: while that pid runs, or cannot be
    # proven gone, the tree may be mid-seed. Taking the fence before seeding instead
    # would hold the output lease through every pre-dispatch refusal, and a crash
    # there would leave it for a manual resolve-unknown; a dead pid needs no cleanup.
    if record.get("state") == "active" and ProjectLock.holder_liveness(record)[0] is not False:
        return record, "seeding"
    # Any project's run on this target may own the record; its fence is checked.
    if read_unknown_completion_hazard(record["project_id"], run_id=record["run_id"]):
        return record, "fenced"
    if record.get("state") != "remove_failed":
        # A kept tree ages from when its run ended, not from when a long run began.
        since = record.get("updated_at" if record.get("state") == "retained" else "created_at")
        try:
            since = datetime.strptime(
                str(since), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        except ValueError:
            return None, None
        if since > cutoff:
            return record, "retention"
    return record, None


def _cutoff(policy: RetentionPolicy, now: datetime | None = None) -> datetime:
    return (now or datetime.now(timezone.utc)) - timedelta(days=policy.failed_log_days)


def _work_records(
    target: str, policy: RetentionPolicy, *, now: datetime | None = None,
) -> Iterator[tuple[Path, dict[str, Any] | None, str | None]]:
    """``(registry path, record, reason)`` for each of this controller's records in
    ``target``'s registry folder, judged by ``_verdict`` as it is reached."""
    directory = _registry_dir(target)
    if not directory.is_dir():
        return
    cutoff = _cutoff(policy, now)
    for path in sorted(directory.glob("*.json")):
        yield (path, *_verdict(path, target, cutoff))


def prune_work_trees(
    transport: BaseTransport,
    plan: RunPlan,
    policy: RetentionPolicy,
    report: Callable[..., None],
    *,
    now: datetime | None = None,
) -> None:
    """Remove this controller's leftover trees on ``plan.target`` that ``_verdict``
    clears, each just after its verdict. A record whose removal ``remove_work`` refuses
    is kept, so every later launch reports it again."""
    for path, record, keep in _work_records(plan.target.name, policy, now=now):
        if record is None:
            report("work_record_unreadable", path=str(path))
        elif keep is None:
            outcome = remove_work(
                transport, plan.target.name, record["work_id"], record["path"], report,
                owner=record.get("owner"),
            )
            if outcome != "unmarked":
                report("work_pruned", work_id=record["work_id"], run_id=record["run_id"],
                       path=record["path"], previous_state=record.get("state"),
                       outcome=outcome)


def prune_input_cache(
    transport: BaseTransport,
    target: str,
    policy: RetentionPolicy,
    report: Callable[..., None],
    *,
    keep: list[str] | tuple[str, ...] = (),
    dry_run: bool = False,
    removing: list[str] | tuple[str, ...] = (),
    kept_events: bool = False,
) -> dict[str, Any]:
    """Remove (or, in a dry run, list) the target's cached inputs that no tree under its
    ``work`` names (a live or kept run's), that ``keep`` does not list, and that no run
    has used for ``[logging] failed_log_retention_days``. A dry run leaves out the names
    of the trees in ``removing``, which a real sweep removes first. Each is reported
    with its bytes as ``input_pruned`` (``input_prunable``), and ``input_prune_failed``
    when it could not be removed; ``kept_events`` also reports each kept one as
    ``input_kept`` with its reason. Once the cache is empty, this controller's mark of
    it goes. Returns the target's answer; a refusal raises ``TransportError``.
    """
    answer = transport.input_cache({
        "action": "size" if dry_run else "prune", "state_root": _state_root(transport),
        "max_age_seconds": policy.failed_log_days * 86400, "keep": list(keep),
        "removing": list(removing),
    })
    if answer["status"] == "refused":
        raise TransportError(f"the target's input cache: {answer['reason']}")
    for item in answer["removed"]:
        report("input_prunable" if dry_run else "input_pruned", **item)
    for item in answer["failed"]:
        report("input_prune_failed", **item)
    for item in answer["kept"] if kept_events else ():
        report("input_kept", **item)
    if not dry_run and not answer["kept"] and not answer["failed"]:
        _input_cache_mark(target).unlink(missing_ok=True)
    return answer


def _probe_work(
    transport: BaseTransport, path: str, policy: RetentionPolicy, report: Callable[..., None],
    *, keep: str | None = None, limit: int | None = None, dry_run: bool = False,
) -> dict[str, Any]:
    """``transport.work_probe(path)`` after the target removed (or, in a dry run, listed)
    the git caches no run has used for ``[logging] git_cache_idle_days``. ``keep`` names
    the cache about to be used. A cache that cannot be removed is reported and never
    fails the caller."""
    probe = transport.work_probe(path, {
        "state_root": _state_root(transport), "keep": keep, "limit": limit,
        "max_idle_seconds": policy.git_cache_idle_days * 86400, "dry_run": dry_run,
    })
    answer = probe.get("caches") or {}
    if answer.get("removed"):
        sizes = [item["bytes"] for item in answer["removed"] if "bytes" in item]
        report("git_caches_prunable" if dry_run else "git_caches_pruned",
               count=len(answer["removed"]), kept=answer["kept"],
               **({"bytes": sum(sizes)} if dry_run else {}))
    if answer.get("failed") or answer.get("status") == "refused":
        report("git_caches_failed", detail=answer.get("reason") or "; ".join(
            f"{item['cache']}: {item['reason']}" for item in answer["failed"][:3]))
    return probe


def _reach(device: Device) -> tuple[BaseTransport | None, str | None]:
    """A transport to ``device`` with its state root resolved, or why there is none."""
    try:
        transport = make_transport(device)
        probe = transport.probe()
        if not probe.reachable:
            return None, probe.detail or "unreachable"
        _state_root(transport)
    except (ValueError, TransportError, NotImplementedError, OSError) as exc:
        return None, str(exc)
    return transport, None


def _work_fields(record: dict[str, Any]) -> dict[str, Any]:
    return {key: record.get(key) for key in ("work_id", "run_id", "project_id", "path", "state")}


def _registry_folders() -> dict[Path, list[str]]:
    """Each registry folder this controller keeps, with the ids of its records."""
    root = default_state_root() / _REGISTRY
    return {
        folder: sorted(path.stem for path in folder.glob("*.json"))
        for folder in sorted(root.iterdir()) if folder.is_dir()
    } if root.is_dir() else {}


def _keeps_records_in(device: str, folder: Path) -> bool:
    """Whether ``device``'s records live in ``folder``, by filesystem identity: on a
    case-insensitive volume ``winbox`` and ``WinBox`` share one folder."""
    own = _registry_dir(device)
    try:
        return own.exists() and os.path.samefile(own, folder)
    except OSError:
        return False


def clean_work_trees(
    devices: dict[str, Device],
    policy: RetentionPolicy,
    report: Callable[..., None],
    *,
    target: str | None = None,
    dry_run: bool = False,
    include_unmarked: bool = False,
) -> bool:
    """``remrun clean --work``: prune this controller's trees on every target it keeps
    records for, or only ``target``, by ``_verdict``, and then the input cache of each
    such target whose cache it has used (``prune_input_cache``).

    Every kept tree is reported with its reason, and each due tree is judged again just
    before it is measured or removed. A tree without an owner marker is kept and
    reported as ``legacy-unmarked`` with its size unless ``include_unmarked``. A dry run
    removes nothing and measures, on the target, the bytes each due tree's removal would
    free. A target that cannot be reached, whose folder no configured device or more
    than one claims, whose records or fences do not parse, or whose measurement fails is
    reported, and the others still go on. Returns ``False`` when any target failed or any
    due tree was not (or, in a dry run, could not be) removed.
    """
    if target is not None and target not in devices:
        raise ValueError(f"unknown device {target!r}")
    folders = _registry_folders()
    if target is not None:
        folders = {
            folder: ids for folder, ids in folders.items() if _keeps_records_in(target, folder)
        }
    cutoff = _cutoff(policy)
    kept = done = failed = measured = inputs = input_bytes = 0
    failed_targets: list[str] = []
    for folder, ids in folders.items():
        cached = (folder / _INPUT_CACHE_MARK).exists()
        tell = partial(report, target=folder.name)
        owners = sorted(name for name in devices if _keeps_records_in(name, folder))
        if not ids and not cached and len(owners) != 1:
            continue  # nothing recorded there, and no device to ask about its git caches
        if len(owners) != 1:
            tell("work_target_failed", work_ids=ids, detail=(
                f"devices {', '.join(owners)} share this controller's record folder"
                if owners else
                "not a configured device; `--forget-target` drops its records here"
            ))
            failed_targets.append(folder.name)
            continue
        name = owners[0]
        try:
            records = [(path, *_verdict(path, name, cutoff))
                       for path in sorted(folder.glob("*.json"))]
        except (UnknownCompletionHazardError, ValueError, OSError) as exc:
            tell("work_target_failed", work_ids=ids, detail=f"cannot read its records: {exc}")
            failed_targets.append(folder.name)
            continue
        due: list[Path] = []
        for path, record, keep in records:
            if record is None:
                tell("work_record_unreadable", path=str(path))
                failed += 1
            elif keep is not None:
                tell("work_kept", reason=keep, **_work_fields(record))
                kept += 1
            else:
                due.append(path)
        removing: list[str] = []  # in a dry run, the trees it lists as prunable
        transport, detail = _reach(devices[name])
        if transport is None:
            tell("work_target_failed", detail=detail, work_ids=[path.stem for path in due])
            failed_targets.append(folder.name)
            continue
        for index, path in enumerate(due):
            try:
                if not path.exists():
                    continue  # removed meanwhile by a commit launch on this target
                record, keep = _verdict(path, name, cutoff)
                if record is None:
                    tell("work_record_unreadable", path=str(path))
                    failed += 1
                    continue
                fields = _work_fields(record)
                if keep is not None:
                    tell("work_kept", reason=keep, **fields)
                    kept += 1
                    continue
                if dry_run:
                    answer = _on_target(transport, "size", record["work_id"], record["path"],
                                        record.get("owner"), tell, unmarked=include_unmarked)
                    if answer is None:
                        failed += 1
                    elif answer["status"] == "unmarked":
                        tell("work_kept", reason="legacy-unmarked", bytes=answer["bytes"],
                             **fields)
                        kept += 1
                    else:
                        size = answer.get("bytes", 0)  # an absent tree frees nothing
                        tell("work_prunable", bytes=size, **fields)
                        measured += size
                        done += 1
                        removing.append(record["work_id"])
                    continue
                outcome = remove_work(transport, name, record["work_id"], record["path"], tell,
                                      owner=record.get("owner"), unmarked=include_unmarked)
                if outcome == "unmarked":  # reported by remove_work
                    kept += 1
                    continue
                if outcome == "removed":
                    done += 1
                else:
                    failed += 1
                current = read_json(path) if outcome == "remove_failed" and path.exists() else None
                if current and current.get("state") == "remove_failed":
                    fields["reason"] = current.get("reason")
                tell("work_pruned", outcome=outcome, **fields)
            except TransportError as exc:  # the target went away mid-sweep
                tell("work_target_failed", detail=str(exc),
                     work_ids=[item.stem for item in due[index:]])
                failed_targets.append(folder.name)
                break
            except (UnknownCompletionHazardError, ValueError, OSError) as exc:
                tell("work_failed", work_id=path.stem, detail=str(exc))
                failed += 1
        else:
            try:
                _probe_work(transport, transport.native_join(_state_root(transport), "work"),
                            policy, tell, dry_run=dry_run)
            except (ValueError, TransportError, OSError) as exc:
                tell("git_caches_failed", detail=str(exc))
                failed_targets.append(folder.name)
                continue
            if not cached:
                continue
            try:
                answer = prune_input_cache(transport, name, policy, tell, dry_run=dry_run,
                                           removing=removing, kept_events=True)
            except (ValueError, TransportError, OSError) as exc:
                tell("input_cache_failed", detail=str(exc))
                failed_targets.append(folder.name)
                continue
            inputs += len(answer["removed"])
            input_bytes += sum(item["bytes"] for item in answer["removed"])
            failed += len(answer["failed"])
    report("clean_work", dry_run=dry_run, targets=len(folders), kept=kept, failed=failed,
           failed_targets=failed_targets, input_bytes=input_bytes,
           **({"prunable": done, "bytes": measured, "inputs_prunable": inputs} if dry_run
              else {"removed": done, "inputs_removed": inputs}))
    return not failed and not failed_targets


def forget_work_target(
    devices: dict[str, Device], name: str, report: Callable[..., None], *,
    dry_run: bool = False,
) -> None:
    """Drop this controller's records of a retired target, here only.

    Nothing on any target is touched, so its trees, if any, stay there. Refused for a
    configured device. When a configured device's records may share the folder (the same
    folder on disk, or a name that differs only in case), only records that name
    ``name`` go; otherwise the whole folder does.
    """
    if name in devices:
        raise ValueError(
            f"--forget-target {name!r} is a configured device; it applies only to a target "
            "that is no longer configured"
        )
    folder = _registry_dir(name)
    if not folder.is_dir():
        raise ValueError(f"--forget-target {name!r}: this controller keeps no records for it")
    sharing = sorted(
        device for device in devices
        if _safe_component(device).casefold() == folder.name.casefold()
        or _keeps_records_in(device, folder)
    )
    paths = sorted(folder.glob("*.json"))
    if sharing:
        paths = [path for path in paths if _names_target(path, name)]
    report("work_target_forgotten", target=name, dry_run=dry_run,
           work_ids=[path.stem for path in paths], shared_with=sharing,
           note="only this controller's records; any trees stay on that machine")
    if dry_run:
        return
    if not sharing:
        shutil.rmtree(folder)
        return
    for path in paths:
        path.unlink()
    try:
        folder.rmdir()  # only if nothing else is left in it
    except OSError:
        pass


def _names_target(path: Path, name: str) -> bool:
    try:
        record = read_json(path)
    except (OSError, ValueError):
        return False
    return isinstance(record, dict) and record.get("target") == name


# --- output leases --------------------------------------------------------------

def lease_conflicts(
    project_id: str,
    outputs: tuple[str, ...],
    abandon_expired: Callable[[dict[str, Any]], object] | None = None,
) -> list[dict[str, str]]:
    """Other commit runs of the project whose leased outputs overlap ours.

    A holder that may still be running is waited for. One that has ended but kept its
    lease, because its outputs were not all delivered, does not release it until it is
    abandoned, so the refusal says how to release it sooner. ``abandon_expired``,
    given an overlapping fence, abandons it when it has been unresolved too long and
    returns whether it did; an abandoned fence no longer conflicts.
    """
    conflicts: list[dict[str, str]] = []
    for fence in per_run_completion_fences(project_id):
        overlaps = [
            (mine, theirs) for mine in outputs
            if (theirs := next(
                (other for other in fence.get("outputs", []) if paths_overlap(mine, other)),
                None,
            )) is not None
        ]
        if not overlaps or (abandon_expired is not None and abandon_expired(fence)):
            continue
        holder = f"commit run {fence['run_id']} on {fence['target']}"
        release = _ended_lease_guidance(fence["run_id"])
        for mine, theirs in overlaps:
            conflicts.append({
                "path": mine,
                "state": "output-leased",
                "reason": (
                    f"{holder} holds --output {theirs}; wait for it or choose other outputs"
                    if release is None else
                    f"{holder} has ended but keeps its lease on --output {theirs}: {release}"
                ),
            })
    return conflicts


def _ended_lease_guidance(run_id: str) -> str | None:
    """How to release an ended commit run's kept lease; None when it may still run.

    Only the run's own summary proves it has ended: ``complete`` or
    ``finalization_failed`` is written once its pullback has stopped writing files. No
    summary, an unreadable one, another run's, or a run still delivering outputs (whose
    conflict copies may already exist) is waited for.
    """
    try:
        summary = read_json(run_dir(run_id) / "summary.json")
    except (OSError, ValueError):
        return None
    if not (
        isinstance(summary, dict)
        and summary.get("run_id") == run_id
        and summary.get("terminal") is True
        and summary.get("completion_state") in {"complete", "finalization_failed"}
    ):
        return None
    guidance = summary.get("guidance")
    if isinstance(guidance, str) and guidance:
        return guidance
    if summary.get("durable") is True and summary["completion_state"] != "complete":
        return f"run `remrun resume {run_id}` from this project to retry its pullback"
    return (
        f"copy the outputs you need from its retained private tree, then run "
        f"`remrun resolve-unknown {run_id} --confirmed-ended` to release the lease"
    )


# --- seeding ----------------------------------------------------------------------

def _local_bundle(root: Path, commit: str, bases: list[str], dest: Path) -> tuple[bool, int]:
    """Bundle HEAD minus everything the cache holds.

    Returns (whether a bundle was written, how many cache commits it builds on); no
    bundle means the cache already holds the commit.
    """
    known: list[str] = []
    if bases:
        proc = subprocess.run(
            ["git", "-C", str(root), "cat-file", "--batch-check"],
            input=("\n".join(bases) + "\n").encode(), capture_output=True, check=False,
        )
        known = [
            line.split()[0] for line in proc.stdout.decode().splitlines()
            if len(line.split()) == 3 and line.split()[1] == "commit"
        ] if proc.returncode == 0 else []
    proc = subprocess.run(
        ["git", "-C", str(root), "bundle", "create", str(dest), "HEAD",
         *(f"^{sha}" for sha in known)],
        capture_output=True, check=False,
    )
    if proc.returncode != 0:
        if b"empty bundle" in proc.stderr:
            return False, len(known)
        raise CommitSourceError(
            "git bundle create failed: " + proc.stderr.decode("utf-8", "replace").strip()
        )
    heads = _git(root, "bundle", "list-heads", str(dest)).decode().split()
    if heads[:1] != [commit]:
        raise CommitSourceError("HEAD moved while this run was starting; run it again")
    return True, len(known)


def seed_commit_tree(
    *,
    transport: BaseTransport,
    plan: RunPlan,
    config: RemrunConfig,
    policy: RetentionPolicy,
    run_id: str,
    rdir: Path,
    work: CommitWork,
    source: CommitSource,
    remote_cwd: str,
    report: Callable[..., None],
) -> None:
    """Build the run's private tree; raise ``CandidateRefusal`` before any target write.

    Order: prune old trees and cached inputs, measure the disk, size the bundle, refuse
    below the floor; only then write: cache, bundle fetch, clone, checkout, ``--input``
    overlay (from the target's input cache), and the launch manifests the pullback
    compares against. An input counted as cached that is gone by the time it is placed
    (another controller pruned it) is sent only after the disk is measured again; below
    the floor that raises ``CandidateRefusal`` too, and the caller removes the tree.
    """
    prune_work_trees(transport, plan, policy, report)
    cached: dict[str, int] = {}
    wanted = {item["sha256"]: int(item["bytes"]) for item in source.inputs}
    if wanted or _input_cache_mark(plan.target.name).exists():
        try:
            answer = prune_input_cache(transport, plan.target.name, policy, report,
                                       keep=sorted(wanted))
        except (ValueError, TransportError, NotImplementedError, OSError) as exc:
            report("input_cache_failed", detail=str(exc))
        else:
            cached = {item["sha256"]: item["bytes"] for item in answer["kept"]}
    try:
        limit = _remote_memory_limit_mib(config, plan.project_config, None)
        git = _repository_scaled_transport(transport, limit, operation="commit seeding")
        meta = _bounded_metadata_transport(transport, limit)
    except GitSyncError as exc:
        raise CandidateRefusal("git-memory-limit-missing", str(exc)) from exc
    keep = re.split(r"[\\/]", work.cache)[-1]
    try:
        probe = _probe_work(transport, work.cache, policy, report, keep=keep,
                            limit=_CACHES_PER_LAUNCH)
    except (TransportError, NotImplementedError, OSError) as exc:
        raise CandidateRefusal(
            "disk-unmeasured", f"cannot measure free space under {work.root}: {exc}"
        ) from exc
    if not probe.get("git"):
        raise CandidateRefusal(
            "git-unavailable", f"git is not on {plan.target.name}'s PATH; "
            "--transfer commit seeds its tree with git"
        )
    bases: list[str] = []
    # A cache another run is creating right now exists but is no repository yet; it is
    # then set up below like a missing one.
    listed = _remote_git(meta, work.cache, [
        "for-each-ref", "--sort=-committerdate", "--format=%(objectname) %(refname)",
        _CACHE_REFS,
    ]) if probe["exists"] else None
    if listed is not None and listed.exit_code == 0:  # its refs are the incremental bases
        refs = [line.split() for line in listed.stdout.split("\n") if len(line.split()) == 2]
        bases = list(dict.fromkeys(sha for sha, _ref in refs))
        work.extra["stale_refs"] = [ref for _sha, ref in refs[_CACHE_REFS_KEPT:]]
    local_root = plan.project.local_project_root
    with tempfile.TemporaryDirectory(prefix="remrun-commit-") as scratch:
        bundle = Path(scratch) / "seed.bundle"
        has_bundle, prerequisites = _local_bundle(local_root, source.commit, bases, bundle)
        bundle_bytes = bundle.stat().st_size if has_bundle else 0
        # An input the target's cache lacks is stored twice: cached, and the run's copy.
        input_bytes = sum(int(item["bytes"]) for item in source.inputs) + sum(
            size for digest, size in wanted.items() if cached.get(digest) != size
        )
        needed = source.tree_bytes + input_bytes + bundle_bytes
        floor = work_min_free_fraction(config)
        free, total = int(probe["free_bytes"]), int(probe["total_bytes"])
        report("work_disk", free_bytes=free, total_bytes=total, needed_bytes=needed,
               min_free_fraction=floor, bundle="incremental" if prerequisites and has_bundle
               else "full" if has_bundle else "cached")
        if free - needed < floor * total:
            # Make room out of what earlier runs left before turning this one away.
            free, total = _make_room(transport, plan, policy, work, keep, wanted, report)
            report("work_disk", free_bytes=free, total_bytes=total, needed_bytes=needed,
                   min_free_fraction=floor, phase="after-cleanup")
        if free - needed < floor * total:
            raise CandidateRefusal(
                "disk-floor",
                f"{plan.target.name} would keep {max(free - needed, 0)} of {total} bytes free "
                f"after this run's {needed} bytes, below [transfer] "
                f"work_min_free_fraction = {floor}",
            )
        work.extra["created_at"] = utc_now_iso()
        record_work(plan, run_id, work, "active")
        marked = transport.work_tree("mark", _state_root(transport), work.work_id, work.owner)
        if marked["status"] != "marked":
            # Nothing of this run's was made (an existing directory is never adopted),
            # so neither this record nor the caller's cleanup may claim that path.
            _registry_path(plan.target.name, work.work_id).unlink(missing_ok=True)
            why = marked.get("reason", marked["status"])
            raise TransportError(f"cannot create the run's tree {work.path}: {why}")
        work.seeded = True
        if listed is None or listed.exit_code != 0:
            _init_cache(git, work)
        if has_bundle:
            remote_bundle = transport.native_join(work.path, "seed.bundle")
            transport.push_file(bundle, remote_bundle)
            _remote_git_ok(git, work.cache, [
                "-c", "gc.auto=0", "fetch", "-q", remote_bundle,
                f"+HEAD:{_CACHE_REFS}{work.work_id}",
            ])
            transport.delete_remote(remote_bundle)
    for ref in work.extra.get("stale_refs", []):
        _remote_git_ok(meta, work.cache, ["update-ref", "-d", ref])
    # A local clone hardlinks the cache's objects, so no alternates outlive the cache.
    _remote_git_ok(git, work.path, [
        "clone", "--no-checkout", "-q", "--config", "core.longpaths=true",
        "--config", "core.autocrlf=false", work.cache, work.tree,
    ])
    _remote_git_ok(git, work.tree, [
        "-c", "core.longpaths=true", "checkout", "-q", "--detach", source.commit,
    ])
    if source.inputs:
        _input_cache_mark(plan.target.name).touch()
    # What each input was budgeted at the floor: its copy, and the cached copy when the
    # target had none.
    costs = [int(item["bytes"]) * (1 if cached.get(item["sha256"]) == int(item["bytes"])
                                   else 2) for item in source.inputs]
    for index, item in enumerate(source.inputs):
        size = int(item["bytes"])
        _place_input(transport, work, local_root, item, report, None if costs[index] > size
                     else partial(_floor_again, transport, plan, config, work,
                                  2 * size + sum(costs[index + 1:]), report))
    transport.ensure_remote_dir(remote_cwd)
    # Scratch (the project's transfer excludes) is never hashed, here or after the run,
    # and a directory they cover entirely is not walked: only a path outside them
    # needs content identity to be judged unexpected.
    outputs = plan.covered_outputs
    write_manifest(rdir / "pre_remote_manifest.json", transport.manifest(
        work.tree, plan.tree_excludes, plan.hash_below_bytes, include_paths=outputs,
        unhashed=plan.excludes,
    ))
    # Outputs as they stand locally at launch: a later local edit becomes a conflict.
    write_manifest(rdir / "pre_local_manifest.json", build_manifest(
        local_root, plan.tree_excludes, hash_below_bytes=plan.hash_below_bytes or None,
        include_paths=outputs, within=outputs,
    ))


def _make_room(
    transport: BaseTransport, plan: RunPlan, policy: RetentionPolicy, work: CommitWork,
    keep: str, wanted: dict[str, int], report: Callable[..., None],
) -> tuple[int, int]:
    """On a target short of disk, keep what finished runs left for one day only: their
    trees and cached inputs, and every idle git cache. Trees whose run may still be going,
    or still holds its lease, stay as always. Returns the free and total bytes then."""
    short = replace(policy, failed_log_days=min(policy.failed_log_days, 1))
    prune_work_trees(transport, plan, short, report)
    try:
        if wanted or _input_cache_mark(plan.target.name).exists():
            prune_input_cache(transport, plan.target.name, short, report, keep=sorted(wanted))
        probe = _probe_work(transport, work.cache, short, report, keep=keep)
    except (ValueError, TransportError, NotImplementedError, OSError) as exc:
        raise CandidateRefusal(
            "disk-unmeasured", f"cannot measure free space under {work.root}: {exc}"
        ) from exc
    return int(probe["free_bytes"]), int(probe["total_bytes"])


def _init_cache(git: BaseTransport, work: CommitWork) -> None:
    """Create the target's git cache for this project, or finish creating it.

    Runs launched together for a project new to a target all create it at once, and git
    fails whichever loses a race for one of its files. Running it again over a repository
    is harmless, so the losers do that once the winner is through.
    """
    for pause in (0.5, 1.0, 2.0, 4.0):
        if _remote_git(git, work.path, ["init", "--bare", "-q", work.cache]).exit_code == 0:
            return
        time.sleep(pause)
    _remote_git_ok(git, work.path, ["init", "--bare", "-q", work.cache])


def _floor_again(
    transport: BaseTransport, plan: RunPlan, config: RemrunConfig, work: CommitWork,
    needed: int, report: Callable[..., None],
) -> None:
    """Refuse the candidate unless its disk still keeps ``[transfer]
    work_min_free_fraction`` free after ``needed`` more bytes."""
    try:
        probe = transport.work_probe(work.cache)
    except (TransportError, NotImplementedError, OSError) as exc:
        raise CandidateRefusal(
            "disk-unmeasured", f"cannot measure free space under {work.root}: {exc}"
        ) from exc
    floor = work_min_free_fraction(config)
    free, total = int(probe["free_bytes"]), int(probe["total_bytes"])
    report("work_disk", free_bytes=free, total_bytes=total, needed_bytes=needed,
           min_free_fraction=floor, phase="input")
    if free - needed < floor * total:
        raise CandidateRefusal(
            "disk-floor",
            f"{plan.target.name} would keep {max(free - needed, 0)} of {total} bytes free "
            f"after sending an input its cache no longer holds ({needed} bytes still to "
            f"write), below [transfer] work_min_free_fraction = {floor}",
        )


def _place_input(
    transport: BaseTransport, work: CommitWork, local_root: Path, item: dict[str, Any],
    report: Callable[..., None], before_send: Callable[[], None] | None,
) -> None:
    """Copy one ``--input`` into the run's tree from the target's input cache, which
    checks the bytes as it copies them. Only when the cache lacks them, or held a
    corrupt copy (then removed), are they sent, into the run's directory first and from
    there into the cache; ``before_send`` runs first. A bad cached copy the target could
    not replace is reported (``input_cache_stuck``); the run then uses its upload. When
    another process holds the cached copy's lock too long, the run leaves the cache
    alone and places its own copy (``input_cache_bypassed``): never waiting forever,
    never failing because the cache is busy."""
    request = {
        "action": "use", "state_root": _state_root(transport), "work_id": work.work_id,
        "owner": work.owner, "sha256": item["sha256"], "bytes": int(item["bytes"]),
        "path": item["path"],
    }

    def noted(answer: dict[str, Any]) -> dict[str, Any]:
        if answer.get("stuck"):
            report("input_cache_stuck", path=item["path"], sha256=item["sha256"],
                   reason=answer["stuck"])
        if answer.get("bypassed") or answer["status"] == "busy":
            report("input_cache_bypassed", path=item["path"], sha256=item["sha256"],
                   reason=answer.get("bypassed") or answer["reason"])
        return answer

    def send(remote_path: str) -> None:
        local = local_root.joinpath(*item["path"].split("/"))
        with local.open("rb") as handle:
            receipt = transport.materialize_input(
                handle, remote_path,
                expected_bytes=int(item["bytes"]), expected_sha256=item["sha256"],
            )
        if receipt.get("sha256") != "sha256:" + item["sha256"]:
            raise TransportError(f"--input {item['path']} arrived with a different SHA-256")

    answer = noted(transport.input_cache(request))
    if answer["status"] == "busy":  # within the budget: the run's copy, once
        send(transport.remote_join(work.tree, item["path"]))
        return
    if answer["status"] in {"missing", "corrupt"}:
        report("input_cache_miss", path=item["path"], bytes=item["bytes"],
               reason=answer["status"])
        if before_send is not None:
            before_send()
        send(transport.native_join(work.path, INPUT_STAGED))
        answer = noted(transport.input_cache({**request, "staged": True}))
    elif answer["status"] == "materialized":
        report("input_cache_hit", path=item["path"], bytes=item["bytes"])
    if (answer["status"], answer.get("sha256"), answer.get("bytes")) != (
        "materialized", "sha256:" + item["sha256"], int(item["bytes"])
    ):
        raise TransportError(
            f"--input {item['path']} was not placed from the target's input cache: "
            + answer.get("reason", answer["status"])
        )


# --- finalization -----------------------------------------------------------------

@dataclass
class CommitFinal:
    post: PullbackResult
    scratch: list[str]
    unexpected: list[str]
    work: dict[str, Any]
    # Symlinks or special files at or under an output, on either side: held, not pulled.
    unsupported: list[str] = field(default_factory=list)

    @property
    def unresolved(self) -> bool:
        """Something the pullback could not return; the run exits 2."""
        return bool(self.unexpected or self.unsupported)

    @property
    def undelivered(self) -> list[str]:
        """Output paths not cleanly delivered into the project; they keep the lease.

        Unsupported entries, plus every pullback conflict: a case-fold collision
        (``out/A.txt`` beside ``out/a.txt`` on a case-insensitive controller) saves
        neither copy, so only the retained tree still holds them.
        """
        return sorted({*self.unsupported, *self.post.conflicts})


def finalize_commit_outputs(
    *,
    transport: BaseTransport,
    plan: RunPlan,
    checkout: str | None,
    run_id: str,
    rdir: Path,
    work: dict[str, Any],
    policy: RetentionPolicy,
    command_clean: bool,
    command_note: str,
    report: Callable[..., None],
) -> CommitFinal:
    """Pull back the declared outputs and judge every other write.

    A write outside the outputs that the project's transfer excludes cover is scratch,
    discarded, and counted unless it is under a directory they cover entirely, which
    the manifests never enter; any other is unexpected: reported, never pulled, and it
    keeps the tree. A symlink or special file at or under an output, in the tree or
    locally, is unsupported: manifests cannot see it, so its path is held (neither
    pulled nor mirrored as a deletion) and it keeps the tree. Only a clean command, a
    conflict-free verified pullback and neither kind of write leave the work
    ``pending_removal`` (see ``remove_commit_work``); otherwise it is ``retained`` with
    the reason. ``TransportError`` from the pullback propagates with the tree retained.
    Outputs return only into the checkout whose directory identity is ``checkout``.
    """
    pre_paths = (rdir / "pre_remote_manifest.json", rdir / "pre_local_manifest.json")
    outputs = plan.covered_outputs
    if not all(path.is_file() for path in pre_paths):
        raise TransportError(
            "the commit run's launch manifests are missing; its outputs cannot be attributed"
        )
    try:
        # A vanished tree would read as every file deleted; never attribute that.
        if not transport.remote_dir_exists(work["tree"]):
            raise TransportError(f"the run's private tree {work['tree']} is gone")
        try:
            local_odd = nonregular_paths(plan.project.local_project_root, outputs)
        except ManifestError as exc:
            raise TransportError(str(exc)) from exc
        unsupported = sorted({
            *transport.nonregular_paths(work["tree"], outputs), *local_odd,
        })
        post = postrun_pullback(
            transport=transport,
            local_root=plan.project.local_project_root,
            checkout=checkout,
            remote_root=work["tree"],
            excludes=plan.tree_excludes,
            hash_below_bytes=plan.hash_below_bytes,
            pre_remote_manifest=read_manifest(pre_paths[0]),
            pre_local_manifest=read_manifest(pre_paths[1]),
            backup_root=conflict_dir(run_id) / "backup",
            conflict_remote_root=conflict_dir(run_id) / "remote",
            backup_below_bytes=policy.backup_below_bytes,
            # Everything under a declared output returns, global excludes included
            # (`results/x.tmp` under `--output results/`): the caller named the whole
            # directory, and the tree holding anything left out is deleted after a
            # clean run. remrun writes nothing of its own under the outputs in the
            # private tree, so no scratch name needs keeping out there.
            include_paths=outputs,
            within=outputs,
            held=unsupported,
            unhashed=plan.excludes,
            report=report,
            launch_equal_deletes=True,
            implicit_folders=(
                [] if plan.output_scope is None
                else [f"{out}/" for out in plan.outputs if not out.endswith("/")]
            ),
        )
    except ManifestFormatError as exc:
        # A malformed launch record cannot attribute outputs: nothing is delivered.
        retain_commit_work(plan, run_id, work, f"pullback failed: {exc}", report)
        raise TransportError(f"a stored launch manifest is malformed: {exc}") from exc
    except TransportError as exc:
        retain_commit_work(plan, run_id, work, f"pullback failed: {exc}", report)
        raise
    write_manifest(rdir / "post_remote_manifest.json", post.post_remote_manifest)
    # An output in another spelling only (`Results/x` from a command given --output
    # results/ on a target that ignores case) is never scratch: it is reported, and
    # the retained tree keeps it.
    scratch = [
        path for path in post.outside if should_exclude(path, plan.excludes)
        and not path_within(path, outputs, fold=True)
    ]
    unexpected = [path for path in post.outside if path not in set(scratch)]
    report("work_pulled", pulled=len(post.pulled), skipped_identical=len(post.skipped_identical),
           deleted_local=len(post.deleted_local), conflicts=len(post.conflicts))
    if scratch:
        report("scratch_writes", count=len(scratch), note="excluded paths; discarded")
    if unexpected:
        report("unexpected_writes", count=len(unexpected), paths=unexpected[:_LISTED_PATHS],
               note="written outside --output; left in the retained private tree")
    if unsupported:
        report("unsupported_outputs", count=len(unsupported),
               paths=unsupported[:_LISTED_PATHS],
               note="symlink or special file at or under --output, in the private tree or "
                    "locally: not returned, its local counterpart left as it is; the "
                    "private tree is retained")
    reasons = [command_note] if not command_clean else []
    if post.conflicts:
        reasons.append(f"{len(post.conflicts)} output conflict(s)")
    if unexpected:
        reasons.append(f"{len(unexpected)} unexpected write(s)")
    if unsupported:
        reasons.append(f"{len(unsupported)} unsupported output(s) (symlink or special file)")
    reason = "; ".join(reasons) or None
    state = (
        retain_commit_work(plan, run_id, work, reason, report) if reason else "pending_removal"
    )
    return CommitFinal(post=post, scratch=scratch, unexpected=unexpected, work={
        **work, "state": state, "reason": reason,
        "scratch_writes": len(scratch), "unexpected_writes": len(unexpected),
        "unexpected_paths": unexpected[:_LISTED_PATHS],
        "unsupported_paths": unsupported[:_LISTED_PATHS],
    }, unsupported=unsupported)


def remove_commit_work(
    transport: BaseTransport, target: str, work: dict[str, Any],
    report: Callable[..., None],
) -> dict[str, Any]:
    """Remove a finalized clean tree (or retry a failed removal); else change nothing."""
    if work.get("state") not in {"pending_removal", "remove_failed"}:
        return work
    state = remove_work(
        transport, target, work.get("id"), work.get("path"), report, tree=work.get("tree"),
        owner=work.get("owner"),
    )
    if state == "remove_failed":
        report("work_remove_failed", path=work["path"],
               note="retried by `remrun resume` and the next commit run on this target")
    elif state == "removed":
        report("work_removed", path=work["path"])
    return {**work, "state": state}


def retain_commit_work(
    plan: RunPlan, run_id: str, work: dict[str, str], reason: str,
    report: Callable[..., None],
) -> str:
    registry = {"work_id": work["id"], "path": work["path"]}
    record_path = _registry_path(plan.target.name, registry["work_id"])
    record = read_json(record_path) or {"version": 1, **registry, "run_id": run_id,
                                        "created_at": utc_now_iso()}
    record.update(state="retained", reason=reason, updated_at=utc_now_iso())
    write_json(record_path, record)
    report("work_retained", path=registry["path"], reason=reason)
    return "retained"


def discard_unstarted_work(
    transport: BaseTransport, plan: RunPlan, work: CommitWork, report: Callable[..., None],
) -> str:
    """Remove a tree whose command never started (a pre-dispatch refusal or failure)."""
    outcome = remove_work(
        transport, plan.target.name, work.work_id, work.path, report, tree=work.tree,
        owner=work.owner,
    )
    if outcome != "remove_refused":
        report("work_removed" if outcome == "removed" else "work_remove_failed",
               path=work.path, note="the command never started")
    return outcome

