"""Target-side stdlib-only implementation for :mod:`remrun.bootstrap`.

This file is copied into the target state root and executed as a standalone
script.  It intentionally accepts only argv arrays and never invokes a shell.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

try:  # POSIX advisory lock; Windows uses msvcrt below.
    import fcntl  # type: ignore
except ImportError:  # pragma: no cover - exercised on Windows targets
    fcntl = None
    import msvcrt  # type: ignore

SCHEMA = "remrun.bootstrap"
VERSION = 1
MAX_OUTPUT = 8 * 1024
MAX_RECEIPT_BYTES = 64 * 1024
ENVIRONMENT_MARKER_SCHEMA = "remrun.bootstrap.environment"
ENVIRONMENT_MARKER_NAME = ".remrun-bootstrap-v1.json"


def _short(value: object) -> str:
    text = str(value or "")
    return text if len(text) <= MAX_OUTPUT else text[:MAX_OUTPUT] + "...[truncated]"


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}")
    tmp.write_text(json.dumps(data, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


def _inside(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True


def _usable_interpreter(path: Path) -> bool:
    """Return whether ``path`` can actually be launched on this target.

    ``Path.is_file`` alone is not enough: a regular file without execute
    permission is not an interpreter on POSIX, and accepting it lets a later
    bare command resolve from the system PATH.  Windows has no POSIX execute
    bit, so the native executable suffix is the portable check there.
    """
    if not path.is_file():
        return False
    if os.name == "nt":
        return path.suffix.lower() == ".exe"
    return os.access(path, os.X_OK)


def _environment_state(
    payload: dict, *, require_ready: bool, require_interpreter: bool = False
) -> tuple[bool, str]:
    """Validate the target-local external environment and its marker."""
    environment = payload.get("environment")
    project_root_raw = payload.get("project_root")
    if not isinstance(environment, dict) or not isinstance(project_root_raw, str):
        return False, "bootstrap payload has no managed environment"
    if set(environment) != {"root", "path", "interpreter", "marker"}:
        return False, "bootstrap environment identity is malformed"
    expected = {
        key: environment.get(key)
        for key in ("root", "path", "interpreter", "marker")
    }
    if any(not isinstance(value, str) or not value for value in expected.values()):
        return False, "bootstrap environment identity is malformed"
    if any(value == "~" or value.startswith(("~/", "~\\")) for value in expected.values()):
        return False, "bootstrap environment paths were not expanded"
    try:
        absolute_paths = [Path(value).expanduser().is_absolute() for value in expected.values()]
        project_absolute = Path(project_root_raw).expanduser().is_absolute()
    except (RuntimeError, ValueError):
        return False, "bootstrap environment paths are unresolved"
    if not all(absolute_paths):
        return False, "bootstrap environment paths must be absolute"
    if not project_absolute:
        return False, "bootstrap project root must be absolute"
    root = Path(expected["root"]).expanduser()
    venv = Path(expected["path"]).expanduser()
    interpreter = Path(expected["interpreter"]).expanduser()
    marker = Path(expected["marker"]).expanduser()
    project_root = Path(project_root_raw).expanduser()
    try:
        root_c = root.resolve(strict=False)
        venv_c = venv.resolve(strict=False)
        project_c = project_root.resolve(strict=False)
    except OSError as exc:
        return False, f"bootstrap environment path could not be resolved: {exc}"
    if not root_c.is_absolute() or not venv_c.is_absolute():
        return False, "bootstrap environment paths must be absolute"
    if not _inside(venv_c, root_c) or venv_c == root_c:
        return False, "bootstrap environment is outside its configured root"
    if _inside(venv_c, project_c) or venv_c == project_c:
        return False, "bootstrap environment must be external to the project"
    expected_marker = venv / ENVIRONMENT_MARKER_NAME
    if marker != expected_marker:
        return False, "bootstrap environment marker path is not environment-local"
    expected_interpreter = venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if interpreter != expected_interpreter:
        return False, "bootstrap environment interpreter path is malformed"
    # Resolve the executable directory independently of the environment path.
    # A post-bootstrap replacement can leave ``venv/bin``/``Scripts`` present
    # while redirecting that directory outside the managed environment.  A
    # normal Python venv may, however, use a file symlink from ``bin/python``
    # to the interpreter installed by the target OS, so the *entry path* is
    # confined while its normal symlink target need not be.
    try:
        bindir_c = (venv / ("Scripts" if os.name == "nt" else "bin")).resolve(
            strict=False
        )
    except OSError as exc:
        return False, f"bootstrap environment executable could not be resolved: {exc}"
    if not _inside(bindir_c, venv_c):
        return False, "bootstrap environment executable escapes its managed environment"
    if (require_interpreter or require_ready) and not _usable_interpreter(interpreter):
        return False, "bootstrap environment interpreter is missing or not executable"
    if not require_ready:
        return True, "bootstrap environment identity is valid"
    if not root.is_dir() or not venv.is_dir():
        return False, "bootstrap environment directory is missing"
    if not marker.is_file():
        return False, "bootstrap environment marker is missing"
    if marker.is_symlink():
        return False, "bootstrap environment marker must not be a symlink"
    try:
        if marker.stat().st_size > MAX_RECEIPT_BYTES:
            return False, "bootstrap environment marker exceeds the size limit"
        marker_data = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
        return False, f"bootstrap environment marker is malformed: {exc}"
    expected_marker_data = {
        "schema": ENVIRONMENT_MARKER_SCHEMA,
        "version": VERSION,
        "project_id": payload["project_id"],
        "fingerprint": payload["fingerprint"],
        "environment": expected,
    }
    if marker_data != expected_marker_data:
        return False, "bootstrap environment marker is stale or unauthenticated"
    return True, "bootstrap environment is ready"


def _digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _validate_lock_inputs(payload: dict, project_root: Path) -> tuple[bool, str]:
    """Validate declared lock bytes without changing the target filesystem."""
    try:
        root = project_root.resolve(strict=True)
    except OSError as exc:
        return False, f"bootstrap project root could not be resolved: {exc}"
    for item in payload["lock_digests"]:
        candidate = root / item["path"]
        if candidate.is_symlink():
            return False, f"declared lock input is a symlink on target: {item['path']}"
        try:
            path = candidate.resolve(strict=True)
        except OSError:
            return False, f"declared lock input is missing on target: {item['path']}"
        if not _inside(path, root) or not path.is_file():
            return False, f"declared lock input is missing on target: {item['path']}"
        try:
            digest = _digest(path)
        except OSError as exc:
            return False, f"declared lock input could not be read: {item['path']}: {exc}"
        if digest != item["sha256"]:
            return False, f"declared lock input differs on target: {item['path']}"
    return True, ""


def _result(status: str, detail: str = "", **extra: object) -> int:
    data = {"schema": SCHEMA, "version": VERSION, "status": status, "detail": detail or None}
    data.update(extra)
    print(json.dumps(data, sort_keys=True, separators=(",", ":")))
    return 0 if status in {"ready", "bootstrapped"} else 1


_PLACEHOLDER = re.compile(r"\{([^{}]+)\}")
_VALUE_NAMES = ("python", "venv", "venv_python", "state_root")


def _render(templates: list, values: dict) -> list:
    """Expand the declared placeholders of each argv template in one pass.

    Only placeholders written in the declaration are expanded; text a value brings
    in, such as a path that happens to contain ``{project_root}``, is never rescanned.
    """
    def one(match: re.Match) -> str:
        name = match.group(1)
        if name not in values:
            raise ValueError(f"bootstrap step uses an unsupported placeholder {{{name}}}")
        return values[name]

    return [[_PLACEHOLDER.sub(one, token) for token in step] for step in templates]


def _load_payload(encoded: str) -> dict:
    try:
        payload = json.loads(base64.urlsafe_b64decode(encoded.encode("ascii")).decode("utf-8"))
    except (ValueError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"bootstrap payload is malformed: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError("bootstrap payload is not an object")
    if payload.get("schema") != SCHEMA or payload.get("version") != VERSION:
        raise ValueError("bootstrap payload schema/version is unsupported")
    project_id = payload.get("project_id")
    declaration_fingerprint = payload.get("declaration_fingerprint")
    fingerprint = payload.get("fingerprint")
    templates = payload.get("templates")
    values = payload.get("values")
    lock_digests = payload.get("lock_digests")
    if (
        not isinstance(project_id, str) or not project_id
        or not isinstance(declaration_fingerprint, str)
        or len(declaration_fingerprint) != 64
        or not isinstance(fingerprint, str) or not fingerprint
        or not isinstance(templates, list) or not templates
        or not isinstance(values, dict) or set(values) != set(_VALUE_NAMES)
        or any(not isinstance(values[name], str) for name in _VALUE_NAMES)
        or not isinstance(lock_digests, list)
    ):
        raise ValueError("bootstrap payload is incomplete")
    for index, step in enumerate(templates):
        if not isinstance(step, list) or not step or any(
            not isinstance(token, str) or not token or "\x00" in token for token in step
        ):
            raise ValueError(f"bootstrap step {index} is not a valid argv array")
    clean_inputs = []
    for item in lock_digests:
        if not isinstance(item, dict):
            raise ValueError("bootstrap lock digest is malformed")
        path, digest = item.get("path"), item.get("sha256")
        if (
            not isinstance(path, str) or not path or "\\" in path or "\x00" in path
            or Path(path).is_absolute() or any(part in {"", ".", ".."} for part in Path(path).parts)
            or not isinstance(digest, str) or len(digest) != 64
        ):
            raise ValueError("bootstrap lock digest has an invalid path or digest")
        clean_inputs.append({"path": path, "sha256": digest})
    payload["lock_digests"] = clean_inputs
    environment = payload.get("environment")
    project_root = payload.get("project_root")
    if (
        not isinstance(environment, dict)
        or set(environment) != {"root", "path", "interpreter", "marker"}
        or any(not isinstance(environment.get(key), str) or not environment[key]
               for key in ("root", "path", "interpreter", "marker"))
        or not isinstance(project_root, str)
        or not project_root
    ):
        raise ValueError("bootstrap payload has an invalid managed environment")
    # The fingerprint covers the steps with ``{project_root}`` left symbolic: where
    # setup runs never changes which environment it describes.
    payload["steps"] = _render(templates, {**values, "project_root": "{project_root}"})
    effective = hashlib.sha256(json.dumps(
        {
            "declaration_fingerprint": declaration_fingerprint,
            "steps": payload["steps"],
            "environment": environment,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")).hexdigest()
    if effective != fingerprint:
        raise ValueError("bootstrap effective fingerprint is invalid")
    return payload


def _state_paths(payload: dict, state_root: Path) -> tuple[Path, Path]:
    """The lock and receipt of the environment's physical directory.

    Keyed by the target's resolved path, so two spellings of one directory (a
    symlink alias, or a case variant where the platform folds case) share one lock.
    """
    real = os.path.normcase(os.path.realpath(payload["environment"]["path"]))
    if sys.platform in {"darwin", "win32"}:
        real = real.casefold()
    token = hashlib.sha256(real.encode("utf-8")).hexdigest()
    directory = state_root / "bootstrap"
    return directory / f"{token}.lock", directory / f"{token}.json"


def _site_packages(venv: Path) -> list[Path]:
    found = {path for path in venv.glob("lib*/python*/site-packages") if path.is_dir()}
    if (venv / "Lib" / "site-packages").is_dir():
        found.add(venv / "Lib" / "site-packages")
    return sorted(found)


def _relocation_problem(payload: dict, roots: list[Path]) -> str:
    """An environment entry that points into a checkout or a private tree, if any.

    The environment is shared by every checkout and commit run of the project, and a
    commit run's tree is removed after it, so nothing in it may depend on the folder
    setup ran in.  Files are only read: nothing in the environment is executed.
    """
    venv = Path(payload["environment"]["path"])
    texts = sorted({str(root) for root in roots} | {str(root.resolve()) for root in roots})

    def into(target: Path) -> Path | None:
        return next((root for root in roots if _inside(target, root)), None)

    fix = (
        "install the project non-editable or not at all (for example "
        "`uv sync --no-install-project`): the environment is shared by every checkout "
        "and commit run, and a commit run's tree is removed after it"
    )
    for site in _site_packages(venv):
        for pth in sorted(site.glob("*.pth")):
            try:
                lines = pth.read_text(encoding="utf-8", errors="replace").splitlines()
            except OSError as exc:
                return f"bootstrap environment file {pth} could not be read: {exc}"
            for line in lines:
                entry = line.strip()
                if not entry or entry.startswith("#"):
                    continue
                if entry.startswith(("import ", "import\t")):
                    hit = next((text for text in texts if text in entry), None)
                    if hit is not None:
                        return f"{pth} runs code naming {hit}; {fix}"
                    continue
                target = Path(entry) if Path(entry).is_absolute() else site / entry
                root = into(target)
                if root is not None:
                    return f"{pth} adds {entry}, inside {root}; {fix}"
        for record in sorted(site.glob("*.dist-info/direct_url.json")):
            try:
                data = json.loads(record.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                return f"bootstrap environment file {record} could not be read: {exc}"
            info = data.get("dir_info") if isinstance(data, dict) else None
            url = data.get("url") if isinstance(data, dict) else None
            if not (isinstance(info, dict) and info.get("editable") is True):
                continue
            if not isinstance(url, str) or not url.startswith("file:"):
                continue
            root = into(Path(url2pathname(urlparse(url).path)))
            if root is not None:
                return f"{record} is an editable install of {url}, inside {root}; {fix}"
    return ""


def _completion(payload: dict, roots: list[Path]) -> tuple[str, str]:
    """``absent``, ``ready`` or ``other`` for the environment, with a detail.

    The marker is written only after every step succeeded, so its presence means the
    environment is complete and may be in use: remrun never sets it up again.
    """
    marker = Path(payload["environment"]["marker"])
    venv = payload["environment"]["path"]
    if not os.path.lexists(marker):
        return "absent", f"bootstrap environment {venv} has no completed-setup marker"
    ready, detail = _environment_state(payload, require_ready=True)
    if ready:
        problem = _relocation_problem(payload, roots)
        if not problem:
            return "ready", detail
        detail = problem
    return "other", (
        f"bootstrap environment {venv} already holds a completed setup that this run "
        f"cannot use ({detail}); remrun never changes a completed environment that runs "
        f"may be using: remove {venv} to set it up again"
    )


def _lock(lock) -> None:  # noqa: ANN001
    if fcntl is not None:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return
    lock.seek(0)
    if not lock.read(1):
        lock.seek(0)
        lock.write(b"0")
        lock.flush()
    lock.seek(0)
    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)


def _unlock(lock) -> None:  # noqa: ANN001
    if fcntl is not None:
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    else:  # pragma: no cover - exercised on Windows targets
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="remrun-bootstrap")
    parser.add_argument("--state-root", required=True)
    parser.add_argument("--payload", required=True)
    parser.add_argument(
        "--check", action="store_true",
        help="inspect the environment without creating or changing files",
    )
    parser.add_argument(
        "--checkout",
        help="with --check, the target checkout whose lock inputs must match; without "
             "it only the environment is inspected",
    )
    parser.add_argument("--exit-marker")
    args = parser.parse_args(argv)
    code = _run(args)
    if args.exit_marker:
        sys.stderr.write(f"{args.exit_marker}{code};")
    return code


def _run(args: argparse.Namespace) -> int:
    try:
        payload = _load_payload(args.payload)
        valid_environment, environment_detail = _environment_state(
            payload, require_ready=False
        )
        if not valid_environment:
            return _result("unsupported", environment_detail)
        state_root = Path(args.state_root).expanduser().resolve()
        if not state_root.is_absolute():
            return _result("unsupported", "bootstrap state root must be absolute")
        lock_path, receipt_path = _state_paths(payload, state_root)
        # Nothing in the environment may point into the project's checkout (which
        # holds every lane's), a commit run's private tree, or where setup ran.
        roots = [Path(payload["project_root"]), state_root / "work"]
        if args.check:
            # A check runs from the state root: the checkout it names may not exist.
            if args.checkout is not None:
                checkout = Path(args.checkout).expanduser()
                if not checkout.is_dir():
                    return _result(
                        "bootstrap-needed", f"target checkout {args.checkout} is missing",
                        checkout="missing",
                    )
                lock_inputs_valid, lock_detail = _validate_lock_inputs(payload, checkout)
                if not lock_inputs_valid:
                    return _result(
                        "bootstrap-needed",
                        f"target checkout {args.checkout} is behind: {lock_detail}",
                        checkout="behind",
                    )
            state, detail = _completion(payload, roots)
            status = {"ready": "ready", "absent": "bootstrap-needed"}.get(state, "unsupported")
            return _result(status, detail)
        # Setup runs in its working directory: the target's checkout for an ordinary
        # run, or a commit run's private tree.
        project_root = Path.cwd().resolve()
        roots.append(project_root)
        lock_path.parent.mkdir(parents=True, exist_ok=True)
    except (OSError, ValueError) as exc:
        return _result("unsupported", str(exc))

    try:
        lock = lock_path.open("a+b")
    except OSError as exc:
        return _result("unsupported", f"cannot open bootstrap lock: {exc}")
    try:
        try:
            _lock(lock)
        except (BlockingIOError, OSError) as exc:
            if isinstance(exc, BlockingIOError) or getattr(exc, "errno", None) in {11, 35, 37}:
                return _result("locked", "another bootstrap is running")
            return _result("unsupported", f"cannot acquire bootstrap lock: {exc}")

        receipt = {"receipt_path": str(receipt_path)}
        lock_inputs_valid, lock_detail = _validate_lock_inputs(payload, project_root)
        if not lock_inputs_valid:
            return _result("unsupported", lock_detail, **receipt)

        # A completed environment may be in use by runs, so it is only ever reused,
        # never set up again; one this setup cannot use is refused.
        state, detail = _completion(payload, roots)
        if state == "ready":
            return _result("ready", detail, **receipt)
        if state == "other":
            return _result("unsupported", detail, **receipt)

        common = {
            "schema": SCHEMA,
            "version": VERSION,
            "project_id": payload["project_id"],
            "fingerprint": payload["fingerprint"],
            "declaration": payload.get("declaration"),
            "lock_digests": payload["lock_digests"],
            "steps": payload["steps"],
            "environment": payload["environment"],
            "project_root": payload["project_root"],
            "setup_root": str(project_root),
            "started_at": time.time(),
        }

        def fail(detail: str, **extra: object) -> int:
            _write_json(receipt_path, {
                **common, "status": "failed", "detail": detail, **extra,
                "ended_at": time.time(),
            })
            return _result("failed", detail, **receipt, **{
                key: value for key, value in extra.items() if key == "output"
            })

        _write_json(receipt_path, {**common, "status": "running"})
        # ``{project_root}`` is the folder setup runs in; every placeholder is
        # expanded once, from the declaration.
        steps = _render(
            payload["templates"], {**payload["values"], "project_root": str(project_root)}
        )
        output: list[str] = []
        for index, step in enumerate(steps):
            try:
                proc = subprocess.run(step, cwd=str(project_root), capture_output=True, text=True, check=False)
            except (OSError, ValueError) as exc:
                return fail(f"bootstrap step {index} could not start: {exc}", step=index)
            step_output = "".join([proc.stdout or "", proc.stderr or ""])
            if step_output:
                output.append(step_output)
            if proc.returncode != 0:
                return fail(
                    f"bootstrap step {index} exited {proc.returncode}", step=index,
                    exit_code=proc.returncode, output=_short(step_output),
                )
        for item in payload["lock_digests"]:
            candidate = project_root / item["path"]
            if candidate.is_symlink():
                return fail(
                    f"bootstrap step changed a lock input into a symlink: {item['path']}"
                )
            try:
                path = candidate.resolve(strict=True)
            except OSError:
                path = candidate
            if (
                not _inside(path, project_root)
                or not path.is_file()
                or _digest(path) != item["sha256"]
            ):
                return fail(f"bootstrap step changed a declared lock input: {item['path']}")
        valid_environment, environment_detail = _environment_state(
            payload, require_ready=False, require_interpreter=True
        )
        if not valid_environment:
            return fail(environment_detail)
        problem = _relocation_problem(payload, roots)
        if problem:
            return fail(problem)
        marker_data = {
            "schema": ENVIRONMENT_MARKER_SCHEMA,
            "version": VERSION,
            "project_id": payload["project_id"],
            "fingerprint": payload["fingerprint"],
            "environment": payload["environment"],
        }
        try:
            _write_json(Path(payload["environment"]["marker"]), marker_data)
        except OSError as exc:
            return fail(f"bootstrap environment marker could not be written: {exc}")
        _write_json(receipt_path, {
            **common, "status": "complete", "exit_code": 0,
            "output": _short("".join(output)), "ended_at": time.time(),
        })
        return _result(
            "bootstrapped", "bootstrap completed", **receipt, output=_short("".join(output))
        )
    finally:
        try:
            _unlock(lock)
        finally:
            lock.close()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
