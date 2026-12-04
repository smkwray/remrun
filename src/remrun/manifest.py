from __future__ import annotations

import fnmatch
import hashlib
import json
import os
import stat
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable


@dataclass(frozen=True)
class FileEntry:
    path: str
    kind: str
    size: int
    mtime_ns: int
    sha256: str | None = None
    # POSIX permission bits (design 11.1 "identity v2"). Populated by build_manifest but
    # DELIBERATELY excluded from comparable_tuple() below, so adding it does not change any
    # current comparison/transfer behavior — it is groundwork for the future transaction
    # engine, inert until that wires it in.
    mode: int | None = None
    # Where the scan observed this version (``stat_identity``: device, inode, size, mtime
    # and, on POSIX, ctime), never compared as content. A plan formed from the scan
    # replaces or delivers an unhashed file only while it still has this identity.
    identity: tuple[int, ...] | None = field(default=None, compare=False, repr=False)

    # Only a version-1 record without identity or hash permits metadata-only comparison.
    legacy_metadata: bool = field(default=False, compare=False, repr=False)

    def comparable_tuple(self) -> tuple[str, int, int, str | None]:
        return (self.kind, self.size, self.mtime_ns, self.sha256)


Manifest = dict[str, FileEntry]


def stat_identity(info: os.stat_result) -> tuple[int, ...] | None:
    """A file's device, inode, size and mtime, plus its ctime on POSIX, which a writer
    cannot set back: an edit that restores size and mtime still changes this."""
    if not info.st_ino:
        return None
    ctime = (info.st_ctime_ns,) if os.name == "posix" else ()
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, *ctime)


class ManifestError(RuntimeError):
    """A local tree could not be scanned into a trustworthy snapshot.

    Raised instead of returning a partial manifest, so a transient scan/stat error
    can never be mistaken for files having been deleted.
    """


def _is_directory_link(path: Path) -> bool:
    """Return whether a directory entry can redirect traversal outside its parent tree.

    ``os.walk(..., followlinks=False)`` prunes POSIX symlinks, but Windows junctions are
    a separate reparse-point type and can still be descended. Python 3.12 added
    ``os.path.isjunction``; the lstat fallback preserves the same check on Python 3.11.
    """
    if path.is_symlink():
        return True
    isjunction = getattr(os.path, "isjunction", None)
    if isjunction is not None:
        return bool(isjunction(path))
    if os.name != "nt":
        return False
    item = os.lstat(path)
    mount_point_tag = getattr(stat, "IO_REPARSE_TAG_MOUNT_POINT", 0xA0000003)
    return getattr(item, "st_reparse_tag", None) == mount_point_tag


def should_exclude(rel_posix: str, patterns: Iterable[str]) -> bool:
    """Whether a pattern matches project path ``rel_posix`` (``/``-separated, relative).

    Case-sensitive on every OS, and ``*`` crosses ``/``. The target runner carries an
    identical copy: ``fnmatch.fnmatch`` would fold case and separators on Windows, so
    a target there would judge paths differently from its controller.
    """
    rel = rel_posix.strip("/")
    for pattern in patterns:
        pat = pattern.strip()
        if not pat:
            continue
        if pat.endswith("/**"):
            prefix = pat[:-3].strip("/")
            if rel == prefix or rel.startswith(prefix + "/"):
                return True
        if fnmatch.fnmatchcase(rel, pat) or fnmatch.fnmatchcase("/" + rel, pat):
            return True
    return False


def covers_directory(rel_dir: str, patterns: Iterable[str]) -> bool:
    """Whether ``patterns`` exclude every path under directory ``rel_dir``.

    Only a pattern ending in ``*`` can: once it matches the directory, or the directory
    followed by ``/``, that ``*`` takes any rest. Sound, not complete: ``cache/?*``
    covers everything in ``cache/`` but is not recognised, so that walk goes on.
    """
    rel = rel_dir.strip("/")
    return any(
        pat.endswith("*") and (
            should_exclude(rel, [pat])
            or fnmatch.fnmatchcase(rel + "/", pat)
            or fnmatch.fnmatchcase("/" + rel + "/", pat)
        )
        for pat in (pattern.strip() for pattern in patterns)
    )


def path_identity(path: str) -> str:
    """``path`` as a case- and normalization-insensitive filesystem (APFS by default,
    NTFS) identifies it: Unicode NFC, then case-folded. Paths with one identity may
    name one file there. On a case-sensitive filesystem, treating them as one
    over-matches, which only ever refuses or flags more: it fails closed."""
    return unicodedata.normalize("NFC", path).casefold()


def path_within(rel: str, paths: Iterable[str], *, fold: bool = False) -> bool:
    """Whether project-relative file ``rel`` is one of ``paths`` or under one of its
    directories (a path ending in ``/``); with ``fold``, compared by ``path_identity``."""
    if fold:
        rel, paths = path_identity(rel), [path_identity(path) for path in paths]
    return any(rel == path or (path.endswith("/") and rel.startswith(path)) for path in paths)


def output_scope(outputs: Iterable[str]) -> tuple[str, ...]:
    """The paths that ``--output`` values cover, as ``path_within``, ``build_manifest``
    and ``nonregular_paths`` take them. ``X/`` is the folder X only; a slash-less ``X``
    is the file X or everything under the folder X (a path cannot be both), so it adds
    ``X/``. Spelled out this way, a target runner reads them as its controller does."""
    return tuple(dict.fromkeys(
        spelling for path in outputs
        for spelling in ((path,) if path.endswith("/") else (path, path + "/"))
    ))


def nonregular_paths(root: Path, paths: Iterable[str]) -> list[str]:
    """Project paths at, above or under ``paths`` (files, or ``dir/``) that are neither
    regular files nor plain directories: symlinks, junctions, FIFOs, sockets, devices.

    An ancestor counts because a link there redirects every path below it. Excludes do
    not apply, and a missing path has nothing to report. An entry that cannot be
    inspected raises ``ManifestError`` rather than reading as plain.
    """
    found: set[str] = set()

    def plain(path: Path, rel: str) -> bool:
        try:
            mode = path.lstat().st_mode
            return stat.S_ISREG(mode) or (stat.S_ISDIR(mode) and not _is_directory_link(path))
        except OSError as exc:
            raise ManifestError(f"cannot inspect {rel}: {exc}") from exc

    def _abort(err: OSError) -> None:
        raise ManifestError(f"cannot scan a directory under {root}: {err}") from err

    for declared in paths:
        parts = [part for part in declared.split("/") if part]
        current, rel = root, ""
        for part in parts:
            current, rel = current / part, f"{rel}/{part}" if rel else part
            if not os.path.lexists(current):
                break
            if not plain(current, rel):
                found.add(rel)
                break
        else:
            if not declared.endswith("/") or not current.is_dir():
                continue
            for dirpath, dirnames, filenames in os.walk(current, onerror=_abort):
                here = Path(dirpath)
                base = here.relative_to(root).as_posix()
                for name in [*dirnames, *filenames]:
                    if not plain(here / name, f"{base}/{name}"):
                        found.add(f"{base}/{name}")
                dirnames[:] = [name for name in dirnames if f"{base}/{name}" not in found]
    return sorted(found)


def build_manifest(
    root: Path,
    exclude_patterns: Iterable[str],
    *,
    hash_below_bytes: int | None = None,
    always_hash: bool = False,
    include_paths: Iterable[str] = (),
    within: Iterable[str] | None = None,
    unhashed: Iterable[str] = (),
) -> Manifest:
    """Build a manifest for a local filesystem tree.

    This is intentionally local. Remote backends should produce the same schema.

    ``always_hash=True`` hashes every included file regardless of ``hash_below_bytes``
    (design 11.1: commit-gate manifests must hash every file; the size cap may stay only
    as a planning/cache optimization). Default False preserves current behavior.

    ``within`` limits the walk to those files and ``dir/`` prefixes (see
    ``path_within``), matched by ``path_identity`` so that ``OUT/a`` on a
    case-insensitive filesystem is in ``out/``; on a case-sensitive one the walk takes
    in a little more, never less. Directories that cannot hold one are never entered.

    ``unhashed`` (a commit run's transfer excludes) marks scratch, which needs no
    content identity: a file one of these patterns matches is listed without a hash,
    and a directory they cover entirely (``covers_directory``) is not entered. Forced
    paths are still hashed, and the directories holding them still walked.
    """
    exclude_patterns = list(exclude_patterns)
    scratch = [pattern for pattern in unhashed if pattern not in exclude_patterns]
    scope = None if within is None else tuple(path_identity(path) for path in within)
    root = root.resolve()
    # A declared bootstrap lock input is an exact, opt-in exception to the
    # normal excludes (for example the global ``*.lock`` rule).  Keep this
    # narrow: only the enumerated relative path, and parents needed to reach
    # it, are retained.  No exclude pattern is changed for any other path.
    # A ``dir/`` entry (a commit run's directory --output) also keeps everything
    # under it.
    # Compared by ``path_identity``: on a target that ignores case, the command's
    # `Results/x` is in `--output results/`, so no spelling of an output or of a
    # directory above one is pruned or left unhashed (over-keeping elsewhere is safe).
    forced = frozenset(path_identity(path.strip("/")) for path in include_paths if path)
    forced_dirs = tuple(path_identity(path) for path in include_paths if path.endswith("/"))

    def forced_or_descendant(rel: str) -> bool:
        rel = path_identity(rel)
        return (
            rel in forced
            or any(path.startswith(rel + "/") for path in forced)
            or any(rel.startswith(path) for path in forced_dirs)
        )

    def excluded(rel: str, patterns: list[str]) -> bool:
        return bool(patterns) and should_exclude(rel, patterns) and not forced_or_descendant(rel)

    def scratch_dir(rel: str) -> bool:
        return bool(scratch) and covers_directory(rel, scratch) and not forced_or_descendant(rel)
    manifest: Manifest = {}
    if not root.exists():
        return manifest
    if not root.is_dir():
        # Listed as empty it would read as every file deleted.
        raise ManifestError(f"{root} exists but is not a directory")

    def _abort(err: OSError) -> None:
        # Fail CLOSED: a directory we cannot enumerate must NOT silently vanish from the
        # manifest, or the planner would read the missing subtree as a deletion and could
        # delete the healthy copy on the other side.
        raise ManifestError(f"cannot scan a directory under {root}: {err}") from err

    for dirpath, dirnames, filenames in os.walk(root, onerror=_abort):
        current = Path(dirpath)
        rel_dir = current.relative_to(root).as_posix()
        if rel_dir == ".":
            rel_dir = ""

        # Prune excluded directories and any link-like directory before descent. A
        # junction can resolve outside ``root`` even though it is not a symlink.
        kept_dirs = []
        for dirname in dirnames:
            rel = f"{rel_dir}/{dirname}" if rel_dir else dirname
            if excluded(rel, exclude_patterns) or scratch_dir(rel):
                continue
            if scope is not None and not any(
                path.startswith(path_identity(rel) + "/")
                or path_within(path_identity(rel) + "/", [path])
                for path in scope
            ):
                continue
            try:
                if _is_directory_link(current / dirname):
                    continue
            except OSError as exc:
                raise ManifestError(f"cannot inspect directory {rel}: {exc}") from exc
            kept_dirs.append(dirname)
        dirnames[:] = kept_dirs

        for filename in filenames:
            path = current / filename
            rel = path.relative_to(root).as_posix()
            if excluded(rel, exclude_patterns) or (
                scope is not None and not path_within(path_identity(rel), scope)
            ):
                continue
            try:
                # A symlink would manifest content OUTSIDE the tree, and a later pull
                # through it could overwrite an external target — skip it. Directory
                # symlinks and junctions were already pruned above.
                if path.is_symlink():
                    continue
                st = path.stat()
            except FileNotFoundError:
                # Genuinely gone between listing and observation (e.g. a transient temp).
                continue
            except OSError as exc:
                # Exists but unreadable (permission/mount/IO): we can't prove it's absent,
                # so refuse rather than drop it and risk a phantom deletion downstream.
                raise ManifestError(f"cannot read {rel}: {exc}") from exc
            if not stat.S_ISREG(st.st_mode):
                continue
            digest = None
            if (
                always_hash or (hash_below_bytes is not None and st.st_size <= hash_below_bytes)
            ) and not excluded(rel, scratch):
                try:
                    digest = sha256_file(path)
                except FileNotFoundError as exc:
                    # Unlike a pre-stat disappearance, this path was already admitted
                    # into the snapshot. Dropping it now could manufacture a deletion;
                    # abort with a retryable explanation instead.
                    raise ManifestError(
                        f"file changed while hashing {rel}; retry the command"
                    ) from exc
                except OSError as exc:
                    raise ManifestError(f"cannot hash {rel}: {exc}") from exc
            manifest[rel] = FileEntry(
                path=rel,
                kind="file",
                size=st.st_size,
                mtime_ns=st.st_mtime_ns,
                sha256=digest,
                mode=stat.S_IMODE(st.st_mode) & 0o777,
                identity=stat_identity(st),
            )
    return manifest


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def canonical_identity(entry: FileEntry) -> dict:
    """The identity-v2 record for one file (design 11.1): full content identity.

    Not yet used by the live path — a primitive for the future transaction/generation
    engine. Requires ``sha256`` to be populated (build with ``always_hash=True`` for a
    commit-gate manifest).
    """
    return {
        "kind": entry.kind,
        "size": entry.size,
        "mtime_ns": entry.mtime_ns,
        "sha256": entry.sha256,
        "mode": entry.mode,
    }


def strong_manifest_digest(manifest: Manifest) -> str:
    """Deterministic, order-independent content digest of a whole manifest (design 11.1).

    Covers path + CONTENT identity (kind, size, sha256, mode). It deliberately EXCLUDES
    mtime_ns, so two byte-for-byte-identical trees produce the same digest even if a
    background sync (Syncthing) bumped mtimes — this is a content-equality certificate,
    the basis for a future "both sides equal -> advance generation" decision. Callers that
    need a trustworthy digest must build the manifest with ``always_hash=True`` (a None
    sha256 is included verbatim and would make the digest untrustworthy).
    """
    h = hashlib.sha256()
    for path in sorted(manifest):
        e = manifest[path]
        record = json.dumps(
            {"path": path, "kind": e.kind, "size": e.size, "sha256": e.sha256, "mode": e.mode},
            sort_keys=True,
            separators=(",", ":"),
        )
        h.update(record.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()
