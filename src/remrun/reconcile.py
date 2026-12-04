from __future__ import annotations

import os
import shutil
import stat
from collections import Counter
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Callable, Iterator

from .config import case_insensitive, casefold_collisions, current_os_key, device_os_key
from .manifest import (
    FileEntry, Manifest, ManifestError, build_manifest, path_identity, path_within, sha256_file,
    should_exclude, stat_identity,
)
from .transfer_plan import (
    ABORT_CONFLICT,
    DELETE_LOCAL,
    DELETE_REMOTE,
    NONE,
    PULL,
    PUSH,
    ClassifiedPath,
    _changed_since,
    _entries_content_same,
    compare_manifests,
    diff_remote_changes,
    entries_same,
)
from .state import NO_FILE_IDENTITY, LockError, directory_identity, local_write_lock
from .transport import (
    BaseTransport, PullDestination, TransferIncomplete, TransportError, _checkout_helper,
    make_local_parents, transfer_batches,
)

# How long a phase waits while another live remrun process writes into the same local
# tree (see ``state.local_write_lock``). A holder whose process has exited is reclaimed
# at once; a wait that runs out fails the phase as a transfer error, before it writes.
LOCAL_WRITE_WAIT_SECONDS = 1800.0

# Positively enumerated candidate-local preflight failures. Any new/unknown state is
# non-retryable by default so a global controller-side problem cannot silently fail over.
_CANDIDATE_LOCAL_CONFLICT_STATES = frozenset({
    "both-present-differ",
    "both-present-unverified",
    "both-changed",
    "unknown-deletion",
    "casefold-collision",
    # This candidate's baseline would destroy a path disputed elsewhere. The refusal is
    # candidate-local: a later candidate may preserve/push the local bytes safely.
    "fallback-local-mutation",
    # A missing remote root is broken state on this candidate only; another candidate may
    # have a healthy checkout. The symmetric local-vanished state is intentionally absent.
    "remote-vanished",
    # Bootstrap inputs are controller-authoritative. A target-side divergence is
    # candidate-local and can safely fall through to another device because the
    # refusal happens before either tree is mutated.
    "bootstrap-input-diverged",
})


@dataclass(frozen=True)
class PushSize:
    """Size of a preflight push plan, measured against the push guard."""

    files: int
    bytes: int
    max_files: int | None
    max_bytes: int | None
    # Top directories (first one or two path components; "." = project root files),
    # each as (directory, count) / (directory, bytes), largest first.
    top_by_files: list[tuple[str, int]]
    top_by_bytes: list[tuple[str, int]]

    @property
    def refused(self) -> bool:
        return ((self.max_files is not None and self.files > self.max_files)
                or (self.max_bytes is not None and self.bytes > self.max_bytes))

    def as_dict(self) -> dict:
        return {
            "files": self.files,
            "bytes": self.bytes,
            "max_files": self.max_files,
            "max_bytes": self.max_bytes,
            "refused": self.refused,
            "top_by_files": [{"dir": d, "files": n} for d, n in self.top_by_files],
            "top_by_bytes": [{"dir": d, "bytes": n} for d, n in self.top_by_bytes],
        }

    def message(self) -> str:
        def mb(n: int) -> str:
            return f"{n / (1024 * 1024):.1f} MB"

        limits = ", ".join(
            part for part in (
                f"{self.max_files} files" if self.max_files is not None else "",
                mb(self.max_bytes) if self.max_bytes is not None else "",
            ) if part
        )
        by_files = ", ".join(f"{d} ({n})" for d, n in self.top_by_files)
        by_bytes = ", ".join(f"{d} ({mb(n)})" for d, n in self.top_by_bytes)
        return (
            f"refusing to push {self.files} files / {mb(self.bytes)} (push guard: {limits}). "
            f"Largest directories by files: {by_files}. By size: {by_bytes}. "
            "If these are not inputs the command needs, add them to [transfer] exclude in "
            "the project's do/remrun/remrun.toml (e.g. \"scratch/**\"); for a legitimate "
            "first sync rerun with --allow-large-push, or raise [transfer] max_push_files / "
            "max_push_mb there. Nothing was transferred."
        )


def _push_dir(rel: str) -> str:
    parts = rel.split("/")[:-1]
    return "/".join(parts[:2]) or "."


def measure_push(
    paths: list[str],
    local_manifest: Manifest,
    *,
    max_files: int | None,
    max_bytes: int | None,
    top: int = 10,
) -> PushSize:
    """Measure a planned push (paths taken from ``local_manifest``) against the guard."""
    counts: Counter[str] = Counter()
    sizes: Counter[str] = Counter()
    for rel in paths:
        entry = local_manifest.get(rel)
        key = _push_dir(rel)
        counts[key] += 1
        sizes[key] += entry.size if entry is not None and entry.kind == "file" else 0
    return PushSize(
        files=len(paths),
        bytes=sum(sizes.values()),
        max_files=max_files,
        max_bytes=max_bytes,
        top_by_files=counts.most_common(top),
        top_by_bytes=[item for item in sizes.most_common(top) if item[1]],
    )


@dataclass
class ReconcileResult:
    pulled: list[str] = field(default_factory=list)
    pushed: list[str] = field(default_factory=list)
    deleted_local: list[str] = field(default_factory=list)
    deleted_remote: list[str] = field(default_factory=list)
    conflicts: list[ClassifiedPath] = field(default_factory=list)
    # Planned transfers dropped at apply time because the two sides had already converged
    # (an external writer delivered the same bytes between manifesting and applying).
    # Reported so a skipped transfer stays visible instead of looking like it was never
    # planned.
    skipped_identical: list[str] = field(default_factory=list)
    # Paths initially disputed because content identity was absent, then proved
    # byte-identical by hashing. Not conflicts — recorded so the run can show it
    # examined them.
    converged_conflicts: list[str] = field(default_factory=list)
    # Set when the push plan exceeded the push guard; nothing was mutated.
    push_refused: PushSize | None = None
    # Converged manifests after reconcile == pre-run baselines.
    local_manifest: Manifest = field(default_factory=dict)
    remote_manifest: Manifest = field(default_factory=dict)

    @property
    def has_conflicts(self) -> bool:
        return bool(self.conflicts)

    @property
    def conflicts_are_candidate_local(self) -> bool:
        """Whether every conflict is safe to abandon and retry on another candidate."""
        return bool(self.conflicts) and all(
            conflict.state in _CANDIDATE_LOCAL_CONFLICT_STATES
            for conflict in self.conflicts
        )


@dataclass(frozen=True)
class NextBaseline:
    """The only baseline pair the CLI may persist after a completed pullback.

    Each path either retains its pre-run generation or advances after positive
    command-attributed reconciliation. Keeping the pair typed prevents callers
    from reconstructing baseline meaning from unrelated full-tree snapshots.
    """

    local_manifest: Manifest
    remote_manifest: Manifest


@dataclass
class PullbackResult:
    pulled: list[str] = field(default_factory=list)
    deleted_local: list[str] = field(default_factory=list)
    conflicts: list[str] = field(default_factory=list)
    skipped_identical: list[str] = field(default_factory=list)   # local already == remote (Syncthing delivered)
    post_remote_manifest: Manifest = field(default_factory=dict)
    local_manifest_after: Manifest = field(default_factory=dict)
    # None means at least one command-attributed path was not positively
    # reconciled, so the prior baseline must remain untouched.
    next_baseline: NextBaseline | None = None
    # With ``within``: command-changed or deleted paths outside it. They are neither
    # pulled nor conflicts; they stay on the remote side for the caller to judge.
    outside: list[str] = field(default_factory=list)
    # Set only on a ``PullbackIncomplete``: the paths whose transfer or verification
    # failed. One that landed before failing verification is also in ``pulled``.
    failed: list[str] = field(default_factory=list)


class PullbackIncomplete(TransportError):
    """A pullback that stopped part-way. ``partial`` lists exactly what it settled
    before stopping (pulled, skipped, conflicts, deletions) and the path it failed on."""

    def __init__(self, message: str, partial: PullbackResult) -> None:
        super().__init__(message)
        self.partial = partial


def _regular_file_at(root: Path, rel: str) -> bool:
    """Whether a regular file is at ``rel`` under ``root``, reached without following a
    link or junction at any component."""
    paths = _checkout_helper("remote.transfer_paths")
    try:
        d = paths.parent(str(root), paths.safe(rel), False)
    except (OSError, ValueError):
        return False
    try:
        leaf, leaf_dir = paths.at(d, rel.rsplit("/", 1)[-1])
        info = os.stat(leaf, dir_fd=leaf_dir, follow_symlinks=False)
        return stat.S_ISREG(info.st_mode)
    except (OSError, ValueError):
        return False
    finally:
        paths.close(d)


def _fresh_local_entry(path: Path, *, hash_if_size: int | None) -> FileEntry | None:
    """Re-stat ONE local file RIGHT NOW (not from a pre-built manifest) so the pull decision uses
    live content — Syncthing may have delivered the same bytes since the loop's manifest was built.
    Hashes the file only when its size matches the remote candidate (a size mismatch already proves
    they differ, so hashing would be wasted)."""
    try:
        st = path.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise TransportError(f"cannot inspect local file {path}: {exc}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return None
    try:
        digest = (
            sha256_file(path)
            if hash_if_size is not None and st.st_size == hash_if_size
            else None
        )
    except FileNotFoundError as exc:
        raise TransportError(
            f"local file changed while hashing {path}; retry the command"
        ) from exc
    except OSError as exc:
        raise TransportError(f"cannot hash local file {path}: {exc}") from exc
    return FileEntry(path=path.name, kind="file", size=st.st_size, mtime_ns=st.st_mtime_ns,
                     sha256=digest, identity=stat_identity(st))


def _still_identical(path: Path, seen: FileEntry, remote_entry: FileEntry) -> FileEntry | None:
    """The local file as it is now, when it still holds ``remote_entry``'s bytes; None
    when it no longer can be shown to. Unmoved since ``seen`` (the same identity) keeps
    that proof; otherwise the content is hashed again."""
    try:
        now = path.lstat()
    except FileNotFoundError:
        return None
    if seen.identity is not None and stat_identity(now) == seen.identity:
        return seen
    fresh = _fresh_local_entry(path, hash_if_size=remote_entry.size)
    return fresh if fresh is not None and _entries_content_same(fresh, remote_entry) else None


def _build_local_manifest(
    root: Path,
    excludes: list[str],
    *,
    hash_below_bytes: int | None,
    include_paths: list[str] | tuple[str, ...] = (),
    within: list[str] | tuple[str, ...] | None = None,
) -> Manifest:
    """Map trustworthy-snapshot failures onto the run transfer-error seam."""
    try:
        return build_manifest(
            root,
            excludes,
            hash_below_bytes=hash_below_bytes,
            include_paths=include_paths,
            within=within,
        )
    except ManifestError as exc:
        raise TransportError(str(exc)) from exc


def _remote_manifest(
    transport: BaseTransport,
    remote_root: str,
    excludes: list[str],
    hash_below_bytes: int,
    include_paths: list[str] | tuple[str, ...],
    unhashed: list[str] | tuple[str, ...] = (),
) -> Manifest:
    """Fetch a remote manifest, preserving compatibility with test transports.

    The keywords are only needed for a declared bootstrap input or a commit run.
    Legacy/custom transports that implement the original manifest signature remain
    valid for ordinary runs, while production backends all support both.
    """
    keywords = {"include_paths": include_paths, "unhashed": unhashed}
    return transport.manifest(
        remote_root, excludes, hash_below_bytes,
        **{name: value for name, value in keywords.items() if value},
    )


def _already_converged(local_path: Path, remote_entry: FileEntry | None) -> bool:
    """Has the local file become byte-identical to the remote candidate since planning?

    Fails CLOSED: a missing remote entry, a remote entry with no hash, or an unreadable
    local file all return False, so the planned transfer still happens. A skip is only ever
    taken on positive proof of equal content, never on absence of evidence. Costs one stat,
    plus one local hash when the sizes match (a size mismatch already proves they differ).

    Scope: this re-reads the LOCAL side only. ``remote_entry`` is still the value from the
    manifest fetched during planning, so a change made on the REMOTE inside the same window
    is not visible here — catching that would need a per-file round-trip on every transfer.
    That is the right trade: the observed churn comes from an external writer delivering to
    the controller mid-reconcile, which this does catch, in both the pull and push
    directions (a push is skipped when local reverts to the bytes the remote already holds).
    """
    if remote_entry is None or remote_entry.kind != "file" or remote_entry.sha256 is None:
        return False
    local_now = _fresh_local_entry(local_path, hash_if_size=remote_entry.size)
    if local_now is None or local_now.sha256 is None:
        return False
    return local_now.sha256 == remote_entry.sha256


def _drop_identical_conflicts(
    conflicts: list[ClassifiedPath],
    *,
    transport: BaseTransport,
    local_root: Path,
    remote_root: str,
    local_manifest: Manifest,
    remote_manifest: Manifest,
) -> list[ClassifiedPath]:
    """Return the conflicts that survive a real content comparison.

    Re-examines both `both-changed` and `both-present-unverified`: each means both
    sides hold bytes that the manifests could not prove equal. Deletion conflicts
    and the vanished-root guard are about intent, not content, so they pass through.

    Fails CLOSED in every uncertain case — a missing manifest entry, a hash the
    transport cannot supply, a mismatched size, an unreadable local file, or any
    transport error all keep the conflict. A conflict is dropped only on two hashes
    that exist and match.
    """
    survivors: list[ClassifiedPath] = []
    for item in conflicts:
        if item.state not in {"both-changed", "both-present-unverified"}:
            survivors.append(item)
            continue
        le = local_manifest.get(item.path)
        re_ = remote_manifest.get(item.path)
        if le is None or re_ is None or le.kind != "file" or re_.kind != "file":
            survivors.append(item)
            continue
        if le.size != re_.size:      # different sizes already prove divergence
            survivors.append(item)
            continue
        try:
            local_hash = le.sha256 or sha256_file(local_root / item.path)
            remote_hash = re_.sha256 or transport.hash_file(
                transport.remote_join(remote_root, item.path)
            )
        except (TransportError, NotImplementedError, OSError, ValueError):
            survivors.append(item)
            continue
        if not local_hash or not remote_hash or len(str(remote_hash).strip()) != 64:
            survivors.append(item)
            continue
        if str(local_hash).strip().lower() != str(remote_hash).strip().lower():
            survivors.append(item)
    return survivors


def _remote_root_present(transport: BaseTransport, remote_root: str) -> bool:
    """Best-effort 'does the remote root exist?' for the vanished-root guard.

    Any uncertainty (backend without the probe, transient error) is treated as
    'not present' so the guard errs toward aborting rather than mass-deleting.
    """
    try:
        return bool(transport.remote_dir_exists(remote_root))
    except (TransportError, NotImplementedError, OSError):
        return False


def _backup_local(local_root: Path, rel: str, backup_root: Path, max_bytes: int = 0) -> bool:
    """Snapshot a local file aside before it's overwritten/deleted. Returns whether a
    copy was made. Skips a file larger than ``max_bytes`` (when >0) to bound state
    growth — large files are regenerable/re-syncable, and snapshotting them on every
    run is the main growth risk; the size budget in prune_state is the hard backstop."""
    src = local_root / rel
    if not src.exists():
        return False
    if max_bytes and src.stat().st_size > max_bytes:
        return False
    dest = backup_root / rel
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)
    return True


@contextmanager
def _local_writes(local_root: Path, report: Callable[..., None] | None) -> Iterator[None]:
    """Hold the local tree's write lock for one check-then-write phase.

    Another controller process's pullback or preflight may write the same local file;
    while this is held, it cannot, so each re-check below sees every earlier write.
    """
    lock = local_write_lock(
        local_root,
        report=None if report is None else (
            lambda event, **fields: report(event, lock="local_writes", **fields)
        ),
    )
    try:
        lock.acquire(wait_seconds=LOCAL_WRITE_WAIT_SECONDS)
    except LockError as exc:
        raise TransportError(
            f"another remrun process is still writing into {local_root}; nothing was "
            f"written there: {exc}"
        ) from exc
    try:
        yield
    finally:
        lock.release()


def _save_remote_copies(
    transport: BaseTransport, remote_root: str, root: Path, entries: Manifest,
) -> None:
    """Save the target's versions of ``entries`` under ``root``, outside the project."""
    for rel in entries:
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
    for batch in transfer_batches(entries, entries):
        transport.pull_files(remote_root, root, batch, destinations={
            rel: replace(PullDestination.snapshot(root / rel), incoming=entries[rel])
            for rel in batch
        })


@contextmanager
def _settled_or_partial(result: PullbackResult) -> Iterator[None]:
    """Turn a transfer or filesystem failure inside a pullback into
    ``PullbackIncomplete`` carrying ``result``: exactly what had settled."""
    try:
        yield
    except PullbackIncomplete:
        raise
    except (TransportError, OSError) as exc:
        raise PullbackIncomplete(str(exc), result) from exc


def _local_moved(path: Path, planned: FileEntry | None) -> bool:
    """Has the local file changed since the manifest a plan was built from?

    By content when the plan hashed the file, otherwise by its recorded identity.
    """
    hashed = planned is not None and planned.sha256 is not None
    now = _fresh_local_entry(path, hash_if_size=planned.size if hashed else None)
    return _changed_since(planned, now)


def _matches_any_scope_path(rel: str, patterns: list[str] | tuple[str, ...]) -> bool:
    return any(should_exclude(rel, [pattern]) for pattern in patterns)


def estimate_push(
    *,
    transport: BaseTransport,
    local_root: Path,
    remote_root: str,
    excludes: list[str],
    hash_below_bytes: int,
    prev_local: Manifest | None,
    prev_remote: Manifest | None,
    max_push_files: int | None,
    max_push_bytes: int | None,
    include_paths: list[str] | tuple[str, ...] = (),
) -> PushSize:
    """Read-only estimate of what preflight would push now, for ``remrun plan``.

    Uses the same manifests and classification as preflight_reconcile; disputed paths
    are not hashed here, so a path preflight would later prove identical is not counted.
    """
    local_manifest = _build_local_manifest(
        local_root, excludes, hash_below_bytes=hash_below_bytes or None,
        include_paths=include_paths,
    )
    remote_manifest = _remote_manifest(
        transport, remote_root, excludes, hash_below_bytes, include_paths
    )
    plan = compare_manifests(local_manifest, remote_manifest, prev_local, prev_remote)
    pushes = [item.path for item in plan.paths if item.action == PUSH]
    return measure_push(pushes, local_manifest,
                        max_files=max_push_files, max_bytes=max_push_bytes)


def preflight_reconcile(
    *,
    transport: BaseTransport,
    local_root: Path,
    remote_root: str,
    excludes: list[str],
    hash_below_bytes: int,
    prev_local: Manifest | None,
    prev_remote: Manifest | None,
    backup_root: Path,
    conflict_remote_root: Path,
    backup_below_bytes: int = 0,
    progress: Callable[[int, int, dict[str, int]], None] | None = None,
    is_fallback: bool = False,
    include_paths: list[str] | tuple[str, ...] = (),
    max_push_files: int | None = None,
    max_push_bytes: int | None = None,
    report: Callable[..., None] | None = None,
) -> ReconcileResult:
    """Reconcile the active run surface before running the command (Mode 1/safe).

    Conflicts abort *before* any mutation, as does a push plan larger than
    ``max_push_files`` / ``max_push_bytes`` (``result.push_refused``; None = no limit). Otherwise pulls remote-newer/-only,
    pushes local-newer/-only, and applies only known-safe deletes (backing up
    local files before deleting them). A fallback candidate may push local bytes
    outward but may not pull or delete anything locally while candidate selection
    is still in progress. Returns converged manifests to serve as pre-run baselines.
    Local pulls and deletes hold the local tree's write lock; ``report`` receives
    its wait and reclaim events. A pull that finds its local file changed after the
    plan keeps the download under ``conflict_remote_root`` and reports a conflict.
    """
    result = ReconcileResult()

    local_manifest = _build_local_manifest(
        local_root,
        excludes,
        hash_below_bytes=hash_below_bytes or None,
        include_paths=include_paths,
    )
    remote_manifest = _remote_manifest(
        transport, remote_root, excludes, hash_below_bytes, include_paths
    )

    # Vanished-root guard. If a side comes back *entirely empty* while its previous
    # baseline had files, that is either a legitimate "user deleted everything" or a
    # missing/unreachable root (remote project_root wrong/unmounted; local wrong cwd).
    # The two are indistinguishable by emptiness alone — only root existence tells
    # them apart — so we probe it *only* in this rare case (no extra round-trip on the
    # normal path). If the root is gone, refuse: otherwise compare_manifests would
    # classify every still-present file on the other side as a known deletion and
    # mirror it, gutting a real tree. (An existing-but-empty root is treated as a
    # genuine wipe and allowed, so a one-file project deleting its last file still
    # works.) Let the caller abort (exit 2).
    have_prev = prev_local is not None and prev_remote is not None
    if have_prev:
        vanished = None
        if prev_remote and not remote_manifest and not _remote_root_present(transport, remote_root):
            vanished = ("remote", "remote root missing/unreachable but the prior baseline "
                        "had files — refusing to mirror wholesale deletions")
        elif prev_local and not local_manifest and not local_root.exists():
            vanished = ("local", "local project root missing but the prior baseline had "
                        "files (wrong cwd?) — refusing to mirror wholesale deletions")
        if vanished:
            side, reason = vanished
            result.conflicts = [ClassifiedPath(f"<{side} root>", f"{side}-vanished",
                                               ABORT_CONFLICT, reason)]
            result.local_manifest = local_manifest
            result.remote_manifest = remote_manifest
            return result

    plan = compare_manifests(local_manifest, remote_manifest, prev_local, prev_remote)

    if plan.has_conflicts:
        # Before refusing, PROVE the disputed paths actually differ. compare_manifests can
        # only use what the manifests carry, and a file above `hash_small_files_below_mb`
        # carries no hash. Both a no-history equality decision and a both-changed
        # convergence decision therefore remain unverified until this narrow seam hashes
        # the disputed paths. Hashing only conflicts keeps the normal path metadata-fast.
        resolved = _drop_identical_conflicts(
            plan.conflicts(), transport=transport, local_root=local_root,
            remote_root=remote_root, local_manifest=local_manifest,
            remote_manifest=remote_manifest,
        )
        if resolved:
            # Genuinely divergent bytes: do not mutate either side; let the caller abort
            # (exit 2). Any conflict we could not disprove stays a conflict — fail closed.
            result.conflicts = resolved
            result.local_manifest = local_manifest
            result.remote_manifest = remote_manifest
            return result
        # Every conflict was disproved: both sides already hold identical content, so there
        # is nothing to transfer for them. Fall through and reconcile the rest of the tree.
        result.converged_conflicts.extend(item.path for item in plan.conflicts())
        plan = replace(plan, paths=[item for item in plan.paths
                                    if item.action != ABORT_CONFLICT])

    # Exact bootstrap inputs are included so a fresh target receives them even
    # when a global pattern (notably ``*.lock``) excludes them. Inclusion must
    # not make those controller identity bytes bidirectional: a target edit may
    # never overwrite/delete the controller copy. A missing target is repaired
    # by pushing the authoritative local file; any other reverse/destructive
    # direction is refused before ensure_remote_dir or a file write.
    authoritative = frozenset(include_paths)
    if authoritative:
        normalized: list[ClassifiedPath] = []
        authority_conflicts: list[ClassifiedPath] = []
        for item in plan.paths:
            if item.path not in authoritative:
                normalized.append(item)
                continue
            local_entry = local_manifest.get(item.path)
            remote_entry = remote_manifest.get(item.path)
            if local_entry is not None and remote_entry is None:
                normalized.append(ClassifiedPath(
                    item.path,
                    "bootstrap-input-remote-missing",
                    PUSH,
                    "declared bootstrap input is controller-authoritative",
                ))
            elif item.action in {PULL, DELETE_LOCAL, DELETE_REMOTE}:
                authority_conflicts.append(ClassifiedPath(
                    item.path,
                    "bootstrap-input-diverged",
                    ABORT_CONFLICT,
                    "target divergence cannot mutate a controller-authoritative "
                    "bootstrap input",
                ))
            else:
                normalized.append(item)
        if authority_conflicts:
            result.conflicts = authority_conflicts
            result.local_manifest = local_manifest
            result.remote_manifest = remote_manifest
            return result
        plan = replace(plan, paths=normalized)

    # PREFLIGHT candidate-shopping must not mutate the controller. Scope, precisely:
    # this covers preflight reconciliation on a FALLBACK attempt only. It is deliberately
    # NOT a claim that a fallback run never writes locally — postrun pullback still returns
    # the command's own outputs to their local paths (invariant 2, the whole point of the
    # tool), and the first attempt reconciles normally.
    #
    # The rule is blanket rather than per-path on purpose. Tracking WHICH paths an earlier
    # candidate disputed put safety on the wrong side of string comparison: a case-fold
    # collision is recorded as the synthetic path "Foo | foo", which never equals "Foo", so
    # the guard silently missed it — plus normalization and symlink spellings behind that.
    # Refusing every PULL/DELETE_LOCAL needs no path matching, so that whole bug class is
    # gone rather than patched. Measured cost: of 714 real runs, 89.9% mutated nothing
    # locally in preflight, so this almost never changes what a fallback would have done.
    #
    # PUSH stays allowed: it sends local bytes outward and cannot destroy them. A candidate
    # is refused before ensure_remote_dir or any transfer occurs.
    local_mutations = [
        item for item in plan.paths
        if is_fallback and item.action in (PULL, DELETE_LOCAL)
    ]
    if local_mutations:
        result.conflicts = [
            ClassifiedPath(
                item.path,
                "fallback-local-mutation",
                ABORT_CONFLICT,
                f"fallback plan would {item.action.lower()} the local tree",
            )
            for item in local_mutations
        ]
        result.local_manifest = local_manifest
        result.remote_manifest = remote_manifest
        return result

    # Case-fold collision guard (APFS/NTFS): two distinct paths that fold to the same name collapse
    # into one file on a case-insensitive TARGET (silent data loss). Abort before any mutation.
    collisions: dict[str, list[str]] = {}
    pulls = [p.path for p in plan.paths if p.action == PULL]
    pushes = [p.path for p in plan.paths if p.action == PUSH]
    if case_insensitive(current_os_key()):                     # local is the pull target
        collisions.update(casefold_collisions(list(local_manifest) + pulls))
    if case_insensitive(device_os_key(transport.device)):      # remote is the push target
        collisions.update(casefold_collisions(list(remote_manifest) + pushes))
    if collisions:
        result.conflicts = [
            ClassifiedPath(
                " | ".join(paths),
                "casefold-collision",
                ABORT_CONFLICT,
                "would collapse on a case-insensitive target: " + ", ".join(paths),
            )
            for paths in collisions.values()
        ]
        result.local_manifest = local_manifest
        result.remote_manifest = remote_manifest
        return result

    # Push guard: an accidental whole-tree push (an unexcluded scratch folder, a fresh
    # target) can run for many minutes before anyone notices. Refuse it while nothing
    # has been pulled, pushed, or deleted, and say where the bulk is.
    push_size = measure_push(pushes, local_manifest,
                             max_files=max_push_files, max_bytes=max_push_bytes)
    if push_size.refused:
        result.push_refused = push_size
        result.local_manifest = local_manifest
        result.remote_manifest = remote_manifest
        return result

    transport.ensure_remote_dir(remote_root)

    actions = [item for item in plan.paths if item.action != NONE]
    action_totals = {
        "pulls": sum(item.action == PULL for item in actions),
        "pushes": sum(item.action == PUSH for item in actions),
        "deletes_local": sum(item.action == DELETE_LOCAL for item in actions),
        "deletes_remote": sum(item.action == DELETE_REMOTE for item in actions),
    }
    total = len(actions)
    if progress:
        progress(0, total, action_totals)

    completed = 0

    def advance() -> None:
        nonlocal completed
        completed += 1
        if progress and (completed == total or completed % 25 == 0):
            progress(completed, total, action_totals)

    refused_deletes: set[str] = set()

    def record_delete(rel: str, expected: FileEntry, *, local: bool) -> None:
        outcome = transport.mirror_delete(
            local_root, remote_root, rel, expected=expected, delete_local=local,
            backup=lambda: _backup_local(local_root, rel, backup_root, backup_below_bytes),
        )
        if outcome == "deleted":
            (result.deleted_local if local else result.deleted_remote).append(rel)
        elif outcome == "absent":
            result.skipped_identical.append(rel)
        else:
            refused_deletes.add(rel)

    # Local writes first, under the local tree's write lock: another remrun process (a
    # commit run's pullback) may write these files too. Each is re-checked under the
    # lock against the manifest it was planned from; one that changed since is left as
    # it is, and the final pair check below reports it, so the run does not start.
    local_actions = [item for item in actions if item.action in (PULL, DELETE_LOCAL)]
    saved: set[str] = set()
    if local_actions:
        with _local_writes(local_root, report):
            for item in local_actions:
                local_path = local_root / item.path
                if item.action == PULL:
                    # Re-check the LOCAL file RIGHT BEFORE writing it. The plan above was
                    # built from a manifest snapshot; an external writer (Syncthing) may have
                    # delivered the very bytes we are about to pull in the meantime.
                    # Rewriting an already-converged file is not just wasted work — it
                    # re-touches a path Syncthing is actively watching, which is how remrun
                    # ends up racing the delivery it was trying to stay clear of. This is
                    # the same guard postrun_pullback already applies; see below.
                    planned = local_manifest.get(item.path)
                    if _already_converged(local_path, remote_manifest.get(item.path)):
                        result.skipped_identical.append(item.path)
                    elif not _local_moved(local_path, planned):
                        # Snapshot the prior local version before overwriting it, so a
                        # wrong pull is recoverable (no-op when the file is new or over
                        # the backup size cap).
                        _backup_local(local_root, item.path, backup_root, backup_below_bytes)
                        make_local_parents(local_root, item.path)
                        # The planned identity is the one the scan the plan came from saw.
                        outcome = transport.pull_files(remote_root, local_root, [item.path],
                                                       destinations={item.path: PullDestination(
                            planned, conflict_remote_root / item.path,
                            planned.identity if planned is not None else None,
                            incoming=remote_manifest[item.path],
                        )})[item.path]
                        # A conflict keeps the download aside; the final pair check
                        # below reports the changed path.
                        if outcome == "conflict":
                            saved.add(item.path)
                        else:
                            paths = result.skipped_identical if outcome == "skipped" else result.pulled
                            paths.append(item.path)
                else:
                    record_delete(item.path, local_manifest[item.path], local=True)
                advance()

    for item in actions:
        if item.action in (PULL, DELETE_LOCAL):
            continue
        local_path = local_root / item.path
        if item.action == PUSH:
            # The same guard in the other direction: if the remote already holds these exact
            # bytes there is nothing to send. Compares the freshly-stat'd local file against
            # the remote entry from the manifest already fetched above, so no extra
            # round-trip.
            if _already_converged(local_path, remote_manifest.get(item.path)):
                result.skipped_identical.append(item.path)
            else:
                # The target file is replaced only while it is still what the plan saw;
                # otherwise it stays and the final pair check below reports the path.
                outcome = transport.push_files(
                    local_root, remote_root, [item.path], expected=remote_manifest,
                )[item.path]
                if outcome != "conflict":
                    paths = result.skipped_identical if outcome == "skipped" else result.pushed
                    paths.append(item.path)
        elif item.action == DELETE_REMOTE:
            record_delete(item.path, remote_manifest[item.path], local=False)
        advance()

    # A writer can change either tree after an applied transfer. Verify the final
    # pair before accepting it as both the execution snapshot and a new baseline.
    result.local_manifest = _build_local_manifest(
        local_root,
        excludes,
        hash_below_bytes=hash_below_bytes or None,
        include_paths=include_paths,
    )
    result.remote_manifest = _remote_manifest(
        transport, remote_root, excludes, hash_below_bytes, include_paths
    )
    if not local_root.is_dir() or (
        remote_manifest and not result.remote_manifest
        and not _remote_root_present(transport, remote_root)
    ):
        result.conflicts.append(ClassifiedPath(
            "<project root>", "preflight-changed", ABORT_CONFLICT,
            "a project root disappeared during preflight reconciliation",
        ))
    touched = set(result.pushed + result.pulled + result.skipped_identical
                  + result.converged_conflicts)
    for rel in sorted(refused_deletes | set(result.local_manifest) | set(result.remote_manifest)):
        if rel in refused_deletes:
            result.conflicts.append(ClassifiedPath(
                rel, "preflight-changed", ABORT_CONFLICT,
                "the planned deletion could no longer be verified",
            ))
            continue
        left = result.local_manifest.get(rel)
        right = result.remote_manifest.get(rel)
        if left is not None and right is not None:
            if left.sha256 is not None and right.sha256 is not None:
                if left.kind == right.kind and left.size == right.size and left.sha256 == right.sha256:
                    continue
            elif (
                rel not in touched and have_prev
                and prev_local.get(rel) is not None and prev_remote.get(rel) is not None
                and not _changed_since(prev_local[rel], local_manifest.get(rel))
                and not _changed_since(prev_remote[rel], remote_manifest.get(rel))
                and not _changed_since(local_manifest.get(rel), left)
                and not _changed_since(remote_manifest.get(rel), right)
            ):
                # Retain an untouched historical generation without rehashing it.
                continue
            try:
                fresh = _fresh_local_entry(local_root / rel, hash_if_size=right.size)
                remote_hash = right.sha256 or transport.hash_file(
                    transport.remote_join(remote_root, rel)
                )
                if (
                    fresh is not None and fresh.kind == right.kind
                    and fresh.size == right.size and fresh.sha256 is not None
                    and fresh.sha256 == remote_hash
                ):
                    result.local_manifest[rel] = fresh
                    result.remote_manifest[rel] = replace(right, sha256=remote_hash)
                    continue
            except (TransportError, NotImplementedError, OSError, ValueError):
                pass  # Unavailable identity keeps the conflict.
        why = "the final preflight file pair is divergent or could not be verified; retry reconciliation"
        if rel in saved:
            why += f"; the target's version is saved at {conflict_remote_root / rel}"
        result.conflicts.append(ClassifiedPath(rel, "preflight-changed", ABORT_CONFLICT, why))
    return result


def _strong_remote_hash(transport: BaseTransport, remote_path: str, listed: FileEntry) -> str:
    """The SHA-256 of the remote file as ``listed``, or ``TransportError`` when that
    cannot be proved. The target reports the size, mtime and identity of the version it
    hashed: one rewritten or replaced since the listing fails here instead of lending it
    its hash."""
    observed = transport.hash_entry(remote_path)
    digest = observed.sha256
    if (
        not isinstance(digest, str)
        or len(digest) != 64
        or any(char not in "0123456789abcdef" for char in digest)
    ):
        raise TransportError(f"hash {remote_path} returned an invalid SHA-256")
    if (observed.size, observed.mtime_ns) != (listed.size, listed.mtime_ns) or (
        listed.identity is not None and observed.identity != listed.identity
    ):
        raise TransportError(f"{remote_path} changed on the target after it was listed")
    return digest


def _require_listed_root(
    transport: BaseTransport, remote_root: str, listing: Manifest, before: Manifest,
) -> None:
    """A listing with nothing in it, where files were listed before, may only mean they
    were deleted when the target confirms the root is still a directory: the manifest
    runner lists a missing root as empty, and that must never read as every file
    deleted."""
    if not listing and before and not transport.remote_dir_exists(remote_root):
        raise TransportError(
            f"the target's project root {remote_root} is missing or not a directory; "
            "nothing was deleted"
        )


def completion_manifest(
    *,
    transport: BaseTransport,
    remote_root: str,
    excludes: list[str],
    hash_below_bytes: int,
    include_paths: list[str] | tuple[str, ...],
    pre_remote_manifest: Manifest,
) -> Manifest:
    """The remote tree as it stands now, for ``postrun_pullback`` to deliver later.

    Callers capture it when they first see the command's completion, which can be long
    after it exited: changes made in between are part of it. Each file changed since
    launch carries a strong hash where the target can compute one, so a later pullback
    installs exactly those bytes: a file changed on the target after the capture fails
    verification instead of being delivered. A file that cannot be hashed keeps no
    hash and is handled by the pullback as usual.
    """
    post = _remote_manifest(transport, remote_root, excludes, hash_below_bytes, include_paths)
    _require_listed_root(transport, remote_root, post, pre_remote_manifest)
    changed, _ = diff_remote_changes(pre_remote_manifest, post)
    for rel in changed:
        if post[rel].sha256 is None:
            try:
                digest = _strong_remote_hash(
                    transport, transport.remote_join(remote_root, rel), post[rel],
                )
            except (TransportError, NotImplementedError, OSError, ValueError):
                continue
            post[rel] = replace(post[rel], sha256=digest)
    return post


def checkout_refusal(local_root: Path, checkout: object) -> str | None:
    """Why ``local_root`` may not receive a run's outputs, or None when it may.

    ``checkout`` is the directory identity (``state.directory_identity``) recorded when
    the run launched. A missing directory, another directory now at the same path, or
    an identity that cannot tell directories apart is refused: outputs go only into
    the checkout the run came from.
    """
    if not isinstance(checkout, str):
        return f"pullback refused: the run recorded no identity for its checkout {local_root}"
    try:
        current = directory_identity(local_root)
    except OSError:
        return f"pullback refused: saved checkout {local_root} is missing"
    if NO_FILE_IDENTITY in checkout or NO_FILE_IDENTITY in current:
        # Every directory on such a filesystem has this identity, so a replacement
        # would pass: refuse rather than accept an identity that proves nothing.
        return (
            f"pullback refused: the filesystem of {local_root} reports no inode numbers, "
            "so the checkout cannot be identified"
        )
    if current != checkout:
        return (
            f"pullback refused: {local_root} is no longer the checkout this run was "
            "launched from"
        )
    return None


def postrun_pullback(
    *,
    transport: BaseTransport,
    local_root: Path,
    checkout: str | None,
    remote_root: str,
    excludes: list[str],
    hash_below_bytes: int,
    pre_remote_manifest: Manifest,
    pre_local_manifest: Manifest,
    backup_root: Path,
    conflict_remote_root: Path,
    backup_below_bytes: int = 0,
    write_scope_paths: list[str] | tuple[str, ...] | None = None,
    include_paths: list[str] | tuple[str, ...] = (),
    within: list[str] | tuple[str, ...] | None = None,
    held: list[str] | tuple[str, ...] = (),
    unhashed: list[str] | tuple[str, ...] = (),
    report: Callable[..., None] | None = None,
    post_remote_manifest: Manifest | None = None,
    launch_equal_deletes: bool = False,
    implicit_folders: list[str] | tuple[str, ...] = (),
) -> PullbackResult:
    """Pull command-caused remote changes back to local project paths.

    A path is only overwritten locally if the local copy did not independently
    change during the run; otherwise the remote version is saved outside the
    project tree and the path is flagged as a conflict. Command-caused remote
    deletions are mirrored locally (with backup) only when the local copy is
    unchanged.

    ``within`` (files and ``dir/`` prefixes) limits both the pullback and the local
    walk to those paths; every other command-caused change is listed in
    ``outside`` and left on the remote side. Changes at or under a ``held`` path,
    compared ignoring case and Unicode form, are neither pulled nor mirrored as
    deletions: the caller found something there the manifests cannot represent (a
    symlink or special file). ``unhashed`` patterns mark remote scratch (see
    ``build_manifest``); give the pre-run remote manifest the same ones.

    A deletion is held as a conflict, the local file kept, while the remote tree still
    holds a path that differs from it only in case or Unicode form: the command renamed
    it, and on a controller that ignores case the deletion would remove the renamed
    file too. With ``launch_equal_deletes`` (a command that started from a copy other
    than the local tree, such as a commit run's HEAD), a deletion is mirrored only when
    the launch manifests hash the local and remote copies to the same bytes; otherwise
    deleting the command's copy says nothing about the local one, which is kept.
    At or under ``implicit_folders`` (``dir/`` prefixes: folders that slash-less outputs
    became) the pullback only adds files: a deletion is never mirrored, and an incoming
    file that would replace a different local one is saved as a conflict. A held deletion is a conflict only while a local copy is there to keep;
    its absence is proved without ever unlinking, and one already gone is no conflict.

    Each local re-check and the write it decides happen under the local tree's write
    lock, so a concurrent pullback or preflight of another remrun process that wrote
    the same path first is seen as a local change: a saved conflict, never an
    overwrite. ``report`` receives the lock's wait and reclaim events.

    Every write into ``local_root`` (a pulled file, a directory made for one, a
    mirrored deletion) first re-checks that it is still the checkout identified by
    ``checkout``; otherwise ``TransportError`` stops the pullback. Missing directories
    are created only beneath that verified root, never the root itself.

    ``post_remote_manifest`` is the remote tree captured by ``completion_manifest``
    when the command ended; without one the remote tree is read now.
    """
    def require_checkout() -> None:
        refusal = checkout_refusal(local_root, checkout)
        if refusal is not None:
            raise TransportError(refusal)

    require_checkout()
    result = PullbackResult()

    post_remote = post_remote_manifest if post_remote_manifest is not None else _remote_manifest(
        transport, remote_root, excludes, hash_below_bytes, include_paths, unhashed
    )
    _require_listed_root(transport, remote_root, post_remote, pre_remote_manifest)
    changed, deleted = diff_remote_changes(pre_remote_manifest, post_remote)
    # Every spelling the remote tree holds, inside the outputs or not: each listed file
    # and each folder above one, so a file renamed into a folder of its own name counts.
    remote_spellings: dict[str, set[str]] = {}
    for rel in post_remote:
        parts = rel.split("/")
        for depth in range(1, len(parts) + 1):
            name = "/".join(parts[:depth])
            remote_spellings.setdefault(path_identity(name), set()).add(name)
    if within is not None:
        result.outside = [
            rel for rel in [*changed, *deleted] if not path_within(rel, within)
        ]
        changed = [rel for rel in changed if path_within(rel, within)]
        deleted = [rel for rel in deleted if path_within(rel, within)]
    if held:
        # By ``path_identity``: on a case-insensitive controller a held link
        # ``out/Sub`` is also ``out/sub``, so a pull of ``out/sub/x`` would be written
        # through it, and a deletion of ``out/keep.txt`` would remove the file a held
        # ``out/KEEP.txt`` stands for. Over-matching on a case-sensitive one only holds more.
        held_dirs = [path.rstrip("/") + "/" for path in held]
        changed = [rel for rel in changed if not path_within(rel + "/", held_dirs, fold=True)]
        deleted = [rel for rel in deleted if not path_within(rel + "/", held_dirs, fold=True)]
    cur_local = _build_local_manifest(
        local_root,
        excludes,
        hash_below_bytes=hash_below_bytes or None,
        include_paths=include_paths,
        within=within,
    )
    # Baseline advancement is path-attributed, not a whole-tree snapshot. An
    # unrelated local writer may create, edit, or delete a path while the remote
    # command runs; retaining that path's preflight generation makes the next
    # preflight detect and reconcile the local work.
    next_local = dict(pre_local_manifest)
    next_remote = dict(pre_remote_manifest)

    if write_scope_paths:
        escaped = [
            rel for rel in [*changed, *deleted]
            if not _matches_any_scope_path(rel, write_scope_paths)
        ]
        if escaped:
            _save_remote_copies(transport, remote_root, conflict_remote_root, {
                rel: post_remote[rel] for rel in escaped if rel in post_remote
            })
            result.conflicts.extend(escaped)
            result.post_remote_manifest = post_remote
            result.local_manifest_after = cur_local
            return result

    # Case-fold collision guard for the local pull target (APFS/NTFS): an incoming output whose name
    # folds onto an existing/other local path would collapse into one file — flag it, don't collapse.
    collide: set[str] = set()
    # A controller that tells case apart holds both spellings as two files; one that
    # ignores it cannot, so a deletion whose name survives in another spelling is held.
    fold_names = case_insensitive(current_os_key())
    if fold_names:
        groups = casefold_collisions(list(cur_local) + list(changed))
        collide = {p for ps in groups.values() for p in ps if p in set(changed)}

    # Everything that reads only the remote side comes first, outside the local tree's
    # write lock; the lock then covers each local re-check and the write it decides.
    candidates: Manifest = {}
    unverifiable: Manifest = {}
    for rel in changed:
        if rel in collide:
            result.conflicts.append(rel)   # would collapse on a case-insensitive local FS — skip
            continue
        remote_entry = post_remote.get(rel)
        remote_path = transport.remote_join(remote_root, rel)
        if remote_entry is None:
            # ``changed`` is derived from ``post_remote``, so this can only happen
            # if a malformed/unstable transport response broke attribution. Fail
            # closed rather than pulling an unmanifested path.
            result.conflicts.append(rel)
            continue

        # Strong remote hash for the candidate: the manifest caps hashing at hash_below_bytes, so
        # a >64 MB output has sha256=None. Hash it now so the idempotent skip below is content-based
        # for large outputs too. If the hash cannot be obtained, preserve the remote candidate as a
        # conflict instead of silently degrading equality to size/mtime.
        if remote_entry.sha256 is None:
            try:
                remote_entry = replace(
                    remote_entry, sha256=_strong_remote_hash(transport, remote_path, remote_entry)
                )
            except (TransportError, NotImplementedError, OSError, ValueError):
                unverifiable[rel] = remote_entry
                result.conflicts.append(rel)
                continue
        candidates[rel] = remote_entry
    _save_remote_copies(transport, remote_root, conflict_remote_root, unverifiable)

    # Nothing to write locally takes no lock, so it never waits on another process.
    with _local_writes(local_root, report) if candidates or deleted else nullcontext(), \
            _settled_or_partial(result):
        # Candidates travel in bounded archive batches, each checked just before its
        # transfer; the destination is checked again right before each write.
        for batch in transfer_batches(candidates, candidates):
            pulls: dict[str, PullDestination] = {}
            saves: Manifest = {}
            for rel in batch:
                remote_entry = candidates[rel]
                # The plan stands on the post-run scan: its entry, and for a file above
                # the hash cap its identity, are what a later edit is detected against.
                planned = cur_local.get(rel)
                local_now = planned
                if planned is not None and planned.sha256 is None and planned.size == remote_entry.size:
                    # Equal size above the hash cap: prove equal content before skipping.
                    local_now = _fresh_local_entry(local_root / rel, hash_if_size=remote_entry.size)
                if local_now is not None and _entries_content_same(local_now, remote_entry):
                    # Syncthing (or another writer) delivered the output already: SKIP
                    # the pull rather than race that delivery with an identical rewrite.
                    # Counted, and its baseline advanced, only once a look at this point
                    # confirms the file still holds those bytes; otherwise it is decided
                    # below like any other change.
                    confirmed = _still_identical(local_root / rel, local_now, remote_entry)
                    if confirmed is not None:
                        result.skipped_identical.append(rel)
                        next_local[rel] = replace(confirmed, path=rel)
                        next_remote[rel] = post_remote[rel]
                        continue
                if planned is not None and path_within(rel, implicit_folders):
                    # A different local file under a folder a slash-less output became:
                    # writing there once changed nothing locally, so it is kept and the
                    # output saved beside it.
                    saves[rel] = remote_entry
                    continue
                if _changed_since(pre_local_manifest.get(rel), planned):
                    # Local edited during the run and differs from the remote output ->
                    # preserve both.
                    saves[rel] = remote_entry
                    continue
                _backup_local(local_root, rel, backup_root, backup_below_bytes)  # rollback snapshot
                # The checkout is re-checked once the bytes are local, right before the
                # rename that installs them: a transfer can outlast the checkout.
                pulls[rel] = PullDestination(
                    planned, conflict_remote_root / rel,
                    planned.identity if planned is not None else None, incoming=remote_entry,
                    before_install=require_checkout,
                )
            _save_remote_copies(transport, remote_root, conflict_remote_root, saves)
            result.conflicts.extend(saves)
            for rel in pulls:
                make_local_parents(local_root, rel, require_checkout)
            failure: TransferIncomplete | None = None
            try:
                outcomes = (
                    transport.pull_files(remote_root, local_root, list(pulls), destinations=pulls)
                    if pulls else {}
                )
            except TransferIncomplete as exc:
                failure, outcomes = exc, exc.outcomes
            # Each member's outcome is recorded as it settled, whatever happens to the
            # others in the batch; failures are raised only once all are recorded.
            unverified: list[str] = []
            for rel in pulls:
                outcome = outcomes.get(rel)
                if outcome in (None, "failed"):
                    if outcome == "failed":
                        result.failed.append(rel)
                    continue
                if outcome == "conflict":
                    result.conflicts.append(rel)
                    continue
                # It landed (or was already in place): recorded before the controller's
                # own look at it, so a failing look never hides it.
                paths = result.skipped_identical if outcome == "skipped" else result.pulled
                paths.append(rel)
                # Every candidate has a strong remote hash by this point, so a successful
                # pull always has positive content verification before its baseline path
                # advances. A look that cannot be made fails this member alone.
                try:
                    verify = _fresh_local_entry(local_root / rel, hash_if_size=candidates[rel].size)
                except (TransportError, OSError):
                    verify = None
                if verify is None or not entries_same(verify, candidates[rel]):
                    result.failed.append(rel)
                    unverified.append(rel)
                    continue
                next_local[rel] = replace(verify, path=rel)
                next_remote[rel] = post_remote[rel]
            if failure is not None:
                raise failure
            if unverified:
                raise TransportError(f"pull verification failed for {', '.join(unverified)}")

        for rel in deleted:
            local_path = local_root / rel
            pre_local_entry = pre_local_manifest.get(rel)
            seeded = pre_remote_manifest.get(rel)
            keep = (
                # Under a folder a slash-less output became: its deletions are never
                # mirrored, as when such an output covered only a file.
                path_within(rel, implicit_folders)
                # Renamed in case or form only on a controller that cannot hold both.
                or (fold_names and bool(remote_spellings.get(path_identity(rel), set()) - {rel}))
                # The command never saw the local bytes.
                or (launch_equal_deletes and pre_local_entry is not None and (
                    seeded is None or seeded.sha256 is None
                    or pre_local_entry.sha256 != seeded.sha256
                ))
            )
            if keep:
                # Prove the local path absent without ever unlinking it: a copy that is
                # there, or comes back, is kept as a conflict; one already gone is no
                # conflict, since the deletion removes nothing.
                outcome = transport.mirror_delete(
                    local_root, remote_root, rel, expected=None, delete_local=True,
                )
                if outcome == "absent":
                    next_local.pop(rel, None)
                    next_remote.pop(rel, None)
                else:
                    result.conflicts.append(rel)
                continue
            if pre_local_entry is not None and pre_local_entry.legacy_metadata:
                # Compare the old launch record using the evidence it actually held.
                # Pin the current version for the subsequent backup and unlink.
                current = cur_local.get(rel)
                if current is not None and _changed_since(pre_local_entry, current):
                    result.conflicts.append(rel)
                    continue
                pre_local_entry = current
            outcome = transport.mirror_delete(
                local_root, remote_root, rel, expected=pre_local_entry, delete_local=True,
                backup=lambda: _backup_local(local_root, rel, backup_root, backup_below_bytes),
                before_unlink=require_checkout,
            )
            if outcome == "conflict":
                result.conflicts.append(rel)
                continue
            if outcome == "deleted":
                if _fresh_local_entry(local_path, hash_if_size=None) is not None:
                    raise TransportError(f"delete verification failed for {rel}")
                result.deleted_local.append(rel)
            next_local.pop(rel, None)
            next_remote.pop(rel, None)

    require_checkout()
    result.post_remote_manifest = post_remote
    result.local_manifest_after = _build_local_manifest(
        local_root,
        excludes,
        hash_below_bytes=hash_below_bytes or None,
        include_paths=include_paths,
        within=within,
    )
    # A delivered output must still be at its path when the run is judged: one a local
    # rename has moved since its install was not delivered there. Each is looked at
    # directly after the scan, through its own parents and never through a link. A move
    # made after this look is the local user's, as for any delivered file.
    for paths in (result.pulled, result.skipped_identical):
        for rel in list(paths):
            if not _regular_file_at(local_root, rel):
                paths.remove(rel)
                result.conflicts.append(rel)
                next_local.pop(rel, None)
                next_remote.pop(rel, None)
    if not result.conflicts:
        # Retire unchanged legacy records without adopting unrelated edits that
        # still belong to the next preflight.
        for baseline, fresh in ((next_local, result.local_manifest_after), (next_remote, post_remote)):
            for rel, saved in baseline.items():
                if saved.legacy_metadata:
                    current = fresh.get(rel)
                    if current is not None and not _changed_since(saved, current):
                        baseline[rel] = current
        result.next_baseline = NextBaseline(
            local_manifest=next_local,
            remote_manifest=next_remote,
        )
    return result


# Re-exported so callers can catch transfer failures distinctly.
__all__ = [
    "ReconcileResult",
    "NextBaseline",
    "PullbackIncomplete",
    "PullbackResult",
    "PushSize",
    "checkout_refusal",
    "completion_manifest",
    "estimate_push",
    "measure_push",
    "preflight_reconcile",
    "postrun_pullback",
    "TransportError",
]
