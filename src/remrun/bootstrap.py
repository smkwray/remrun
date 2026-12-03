"""Opt-in, project-declared target environment bootstrap.

Bootstrap is deliberately a small protocol rather than an ecosystem adapter.  A
project supplies lock-input paths and one or more argv arrays.  Remrun fingerprints
those declarations and lock bytes locally; the target helper then serializes and
records the setup before a command is allowed to start.

Readiness belongs to the environment, not to a checkout: the receipt and lock are keyed
by the resolved environment, and a lane under a project's worktree folder shares its
project's identity, so lanes with identical lock inputs share one environment and
receipt.  Setup runs in the target's checkout (an ordinary run) or in a private tree of
the commit (a commit run, ``remrun bootstrap``); the fingerprint never names either.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
import ntpath
import posixpath
import re
import secrets
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from .manifest import sha256_file
from .models import Device, ProjectContext
from .profile import profile_project_id
from .runenv import RunEnv, _safe_venv_name, with_venv
from .transport import ExecResult, TransportError, _guard_command_start_evidence

SCHEMA = "remrun.bootstrap"
VERSION = 1
DEFAULT_TIMEOUT_SECONDS = 30 * 60
MAX_TIMEOUT_SECONDS = 24 * 60 * 60
ENVIRONMENT_MARKER_NAME = ".remrun-bootstrap-v1.json"
_PLACEHOLDER = re.compile(r"\{([^{}]+)\}")
_ALLOWED_PLACEHOLDERS = frozenset(
    {"project_root", "python", "venv", "venv_python", "state_root"}
)


class BootstrapConfigError(ValueError):
    """A project bootstrap declaration is malformed or cannot be fingerprinted."""


@dataclass(frozen=True)
class BootstrapPlan:
    """Validated bootstrap declaration and its local lock-input identity."""

    status: str
    detail: str = ""
    steps: tuple[tuple[str, ...], ...] = ()
    lock_inputs: tuple[str, ...] = ()
    lock_digests: tuple[tuple[str, str], ...] = ()
    fingerprint: str | None = None
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS
    # Set by a target probe: the environment the status describes, and ``missing`` or
    # ``behind`` when the run's checkout on the target is unusable.
    environment: str | None = None
    checkout: str | None = None

    @property
    def configured(self) -> bool:
        return self.status != "disabled"

    def declaration(self) -> dict[str, Any]:
        return {
            "schema": VERSION,
            "steps": [list(step) for step in self.steps],
            "lock_inputs": list(self.lock_inputs),
            "timeout_seconds": self.timeout_seconds,
        }

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "schema": SCHEMA,
            "version": VERSION,
            "status": self.status,
            "detail": self.detail or None,
            "steps": [list(step) for step in self.steps],
            "lock_inputs": [
                {"path": path, "sha256": digest}
                for path, digest in self.lock_digests
            ],
            "fingerprint": self.fingerprint,
            "timeout_seconds": self.timeout_seconds,
            "environment": self.environment,
            "checkout": self.checkout,
        }
        return data


@dataclass(frozen=True)
class BootstrapResult:
    """Target bootstrap outcome returned to the controller."""

    status: str
    detail: str = ""
    fingerprint: str | None = None
    receipt_path: str | None = None
    output: str = ""
    helper_stdout: str = ""
    helper_stderr: str = ""
    environment: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "detail": self.detail or None,
            "fingerprint": self.fingerprint,
            "receipt_path": self.receipt_path,
            "output": self.output or None,
            "environment": self.environment,
        }


def _invalid_path(raw: object) -> str | None:
    if not isinstance(raw, str) or not raw or "\x00" in raw:
        return "lock input must be a non-empty string"
    # Project declarations use POSIX relative paths on every controller.  Reject
    # backslashes as well as absolute/parent paths instead of letting a target OS
    # reinterpret the authority outside the project root.
    if "\\" in raw:
        return f"lock input path must use relative POSIX syntax: {raw!r}"
    path = Path(raw)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        return f"lock input path must be relative and stay inside the project: {raw!r}"
    return None


def _check_placeholders(value: str) -> None:
    for match in _PLACEHOLDER.finditer(value):
        name = match.group(1)
        if name not in _ALLOWED_PLACEHOLDERS:
            raise BootstrapConfigError(
                f"unsupported bootstrap placeholder {{{name}}}; allowed: "
                + ", ".join(sorted(_ALLOWED_PLACEHOLDERS))
            )


def _steps(raw: object) -> tuple[tuple[str, ...], ...]:
    # `argv=[...]` is the concise one-step form.  `steps=[[...], [...]]` is the
    # multi-step form needed for venv creation followed by a pinned installer.
    if isinstance(raw, dict):
        if set(raw) - {"argv", "steps"}:
            raise BootstrapConfigError(
                "bootstrap supports only argv or steps; shell commands are not supported"
            )
        if "argv" in raw and "steps" in raw:
            raise BootstrapConfigError("bootstrap must declare argv or steps, not both")
        if "argv" in raw:
            raw = [raw["argv"]]
        else:
            raw = raw.get("steps")
    if raw is None:
        raise BootstrapConfigError("bootstrap requires non-empty argv or steps")
    if not isinstance(raw, list) or not raw:
        raise BootstrapConfigError("bootstrap steps must be a non-empty array")
    # A flat array is one argv; an array of arrays is a sequence of argv arrays.
    if all(isinstance(value, str) for value in raw):
        raw = [raw]
    if not isinstance(raw, list):  # pragma: no cover - narrowed above
        raise BootstrapConfigError("bootstrap steps must be arrays of argv strings")
    out: list[tuple[str, ...]] = []
    for index, step in enumerate(raw):
        if not isinstance(step, list) or not step:
            raise BootstrapConfigError(f"bootstrap step {index} must be a non-empty argv array")
        if any(not isinstance(token, str) or not token or "\x00" in token for token in step):
            raise BootstrapConfigError(
                f"bootstrap step {index} must contain only non-empty argv strings"
            )
        for token in step:
            _check_placeholders(token)
        out.append(tuple(step))
    return tuple(out)


def _canonical_fingerprint(
    declaration: dict[str, Any], lock_digests: tuple[tuple[str, str], ...]
) -> str:
    payload = {
        "declaration": declaration,
        "lock_digests": [
            {"path": path, "sha256": digest} for path, digest in lock_digests
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _effective_fingerprint(
    plan: BootstrapPlan,
    steps: tuple[tuple[str, ...], ...],
    environment: dict[str, str] | None = None,
) -> str:
    """Bind a portable declaration to the concrete target paths it will use."""
    payload = {
        "declaration_fingerprint": plan.fingerprint,
        "steps": [list(step) for step in steps],
    }
    if environment is not None:
        payload["environment"] = environment
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _canonical_target_path(raw: str, *, windows: bool, label: str) -> str:
    """Canonicalize an already-expanded target path without filesystem access."""
    if not isinstance(raw, str) or not raw or "\x00" in raw:
        raise BootstrapConfigError(f"{label} must be a non-empty path")
    if "~" == raw or raw.startswith(("~/", "~\\")):
        raise BootstrapConfigError(f"{label} was not expanded before bootstrap")
    if windows:
        if not ntpath.isabs(raw):
            raise BootstrapConfigError(f"{label} must be an absolute target path")
        return ntpath.normpath(raw)
    if "\\" in raw or not posixpath.isabs(raw):
        raise BootstrapConfigError(f"{label} must be an absolute native target path")
    return posixpath.normpath(raw)


def _target_environment(
    *, device: Device, runenv: RunEnv, remote_root: str, transport
) -> dict[str, str]:  # noqa: ANN001
    """Resolve the external environment and prove its target-side boundaries."""
    if not runenv.managed or not runenv.venv or not runenv.venv_root:
        raise BootstrapConfigError(
            "[run.bootstrap] requires a configured external virtualenv"
        )
    root = _canonical_target_path(
        transport.expand_remote(runenv.venv_root),
        windows=device.is_windows,
        label="target environment root",
    )
    venv = _canonical_target_path(
        transport.expand_remote(runenv.venv),
        windows=device.is_windows,
        label="target virtualenv",
    )
    path_fn = ntpath if device.is_windows else posixpath
    norm_root = path_fn.normcase(path_fn.normpath(root)).rstrip("\\/")
    norm_venv = path_fn.normcase(path_fn.normpath(venv)).rstrip("\\/")
    separator = "\\" if device.is_windows else "/"
    if norm_venv == norm_root or not norm_venv.startswith(norm_root + separator):
        raise BootstrapConfigError(
            "target virtualenv must be strictly under device.venv_root"
        )
    canonical_project = _canonical_target_path(
        transport.expand_remote(remote_root),
        windows=device.is_windows,
        label="remote project root",
    )
    norm_project = path_fn.normcase(path_fn.normpath(canonical_project)).rstrip("\\/")
    if norm_venv == norm_project or norm_venv.startswith(norm_project + separator):
        raise BootstrapConfigError(
            f"target virtualenv {venv} must be outside the target's project checkout "
            f"{canonical_project}"
        )
    bindir = "Scripts" if device.is_windows else "bin"
    interpreter = transport.native_join(venv, bindir, "python.exe" if device.is_windows else "python")
    marker = transport.native_join(venv, ENVIRONMENT_MARKER_NAME)
    return {
        "root": root,
        "path": venv,
        "interpreter": interpreter,
        "marker": marker,
    }


def bootstrap_inputs_match(
    plan: BootstrapPlan, *, project_root: Path
) -> tuple[bool, str]:
    """Recheck controller lock bytes immediately before and after setup."""
    root = project_root.resolve(strict=True)
    for relative, expected in plan.lock_digests:
        candidate = root / relative
        if candidate.is_symlink():
            return False, f"bootstrap lock input became a symlink: {relative}"
        try:
            path = candidate.resolve(strict=True)
            path.relative_to(root)
        except (OSError, ValueError):
            return False, f"bootstrap lock input disappeared or escaped: {relative}"
        if not path.is_file():
            return False, f"bootstrap lock input is no longer a regular file: {relative}"
        try:
            actual = sha256_file(path)
        except OSError as exc:
            return False, f"bootstrap lock input could not be read: {relative}: {exc}"
        if actual != expected:
            return False, f"bootstrap lock input changed during the run: {relative}"
    return True, "declared bootstrap inputs still match"


def parse_bootstrap(
    project_config: dict[str, Any] | None,
    *,
    project_root: Path,
) -> BootstrapPlan | None:
    """Validate and fingerprint the optional project bootstrap declaration.

    The returned plan is controller-local and read-only.  No target probing or
    filesystem mutation occurs here, so it is safe for the default `plan` path.
    """
    config = project_config or {}
    if "bootstrap" in config:
        return BootstrapPlan(
            status="unsupported",
            detail="bootstrap must be declared under [run.bootstrap]",
        )
    run_cfg = config.get("run")
    if not isinstance(run_cfg, dict) or "bootstrap" not in run_cfg:
        return None
    raw = run_cfg.get("bootstrap")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        return BootstrapPlan(status="unsupported", detail="[run.bootstrap] must be a table")
    try:
        if run_cfg.get("use_venv") is not True:
            raise BootstrapConfigError(
                "[run.bootstrap] requires [run] use_venv = true"
            )
        layout = run_cfg.get("venv_layout")
        overrides = run_cfg.get("venv")
        if layout is not None and layout != "external":
            raise BootstrapConfigError(
                "[run.bootstrap] requires venv_layout = 'external'"
            )
        if layout is None and not isinstance(overrides, dict):
            raise BootstrapConfigError(
                "[run.bootstrap] requires venv_layout = 'external' or per-device venv overrides"
            )
        if layout is None and not overrides:
            raise BootstrapConfigError(
                "[run.bootstrap] requires venv_layout = 'external' or per-device venv overrides"
            )
        if "venv_name" in run_cfg:
            _safe_venv_name(run_cfg["venv_name"])
        allowed = {"schema", "enabled", "argv", "steps", "lock_inputs", "timeout_seconds"}
        unknown = sorted(set(raw) - allowed)
        if unknown:
            raise BootstrapConfigError(
                "unknown [run.bootstrap] key(s): " + ", ".join(unknown)
            )
        if (
            isinstance(raw.get("schema"), bool)
            or not isinstance(raw.get("schema"), int)
            or raw.get("schema") != VERSION
        ):
            raise BootstrapConfigError("[run.bootstrap] schema must be 1")
        enabled = raw.get("enabled", True)
        if not isinstance(enabled, bool):
            raise BootstrapConfigError("[run.bootstrap] enabled must be a boolean")
        if not enabled:
            return BootstrapPlan(status="disabled")
        timeout = raw.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise BootstrapConfigError("[run.bootstrap] timeout_seconds must be a number")
        timeout = float(timeout)
        if not math.isfinite(timeout) or not (0 < timeout <= MAX_TIMEOUT_SECONDS):
            raise BootstrapConfigError(
                f"[run.bootstrap] timeout_seconds must be between 0 and {MAX_TIMEOUT_SECONDS}"
            )
        steps_raw: object
        if "steps" in raw or "argv" in raw:
            steps_raw = {key: raw[key] for key in ("steps", "argv") if key in raw}
        else:
            raise BootstrapConfigError("bootstrap requires argv or steps")
        steps = _steps(steps_raw)
        lock_raw = raw.get("lock_inputs")
        if not isinstance(lock_raw, list):
            raise BootstrapConfigError("bootstrap requires a lock_inputs array")
        lock_inputs: list[str] = []
        lock_digests: list[tuple[str, str]] = []
        root = project_root.resolve(strict=True)
        for value in lock_raw:
            error = _invalid_path(value)
            if error:
                raise BootstrapConfigError(error)
            assert isinstance(value, str)
            if value in lock_inputs:
                raise BootstrapConfigError(f"duplicate bootstrap lock input: {value}")
            candidate = root / Path(value)
            if candidate.is_symlink():
                raise BootstrapConfigError(
                    f"bootstrap lock input must not be a symlink: {value!r}"
                )
            path = candidate.resolve(strict=True)
            try:
                path.relative_to(root)
            except ValueError as exc:
                raise BootstrapConfigError(
                    f"bootstrap lock input escapes the project: {value!r}"
                ) from exc
            if path.is_symlink() or not path.is_file():
                raise BootstrapConfigError(
                    f"bootstrap lock input is not a regular file: {value!r}"
                )
            lock_inputs.append(value)
            lock_digests.append((value, sha256_file(path)))
        declaration = {
            "schema": VERSION,
            "steps": [list(step) for step in steps],
            "lock_inputs": lock_inputs,
            "timeout_seconds": timeout,
        }
        fingerprint = _canonical_fingerprint(declaration, tuple(lock_digests))
    except (OSError, TypeError, ValueError, BootstrapConfigError) as exc:
        return BootstrapPlan(status="unsupported", detail=str(exc))
    return BootstrapPlan(
        status="bootstrap-needed",
        steps=steps,
        lock_inputs=tuple(lock_inputs),
        lock_digests=tuple(lock_digests),
        fingerprint=fingerprint,
        timeout_seconds=timeout,
    )


def _replace_token(token: str, values: dict[str, str]) -> str:
    return _PLACEHOLDER.sub(lambda match: values[match.group(1)], token)


def render_steps(
    plan: BootstrapPlan,
    *,
    device: Device,
    project: ProjectContext,
    runenv: RunEnv,
    remote_root: str,
    state_root: str,
    transport,
) -> tuple[tuple[str, ...], ...]:  # noqa: ANN001
    """Render only the explicitly supported argv placeholders for one target.

    ``{project_root}`` stays symbolic: the target helper fills in the directory setup
    runs in, so the fingerprint, and with it readiness, never depends on that directory.
    ``remote_root`` is the target checkout the environment must stay outside of.
    """
    if plan.status != "bootstrap-needed" or plan.fingerprint is None:
        raise BootstrapConfigError("bootstrap plan is not executable")
    del project
    _environment, values = _step_values(
        device=device, runenv=runenv, remote_root=remote_root, state_root=state_root,
        transport=transport,
    )
    values = {**values, "project_root": "{project_root}"}
    return tuple(
        tuple(_replace_token(token, values) for token in step) for step in plan.steps
    )


def _python(device: Device) -> str:
    return device.remote_python or ("python" if device.is_windows else "python3")


def _step_values(
    *, device: Device, runenv: RunEnv, remote_root: str, state_root: str, transport,  # noqa: ANN001
) -> tuple[dict[str, str], dict[str, str]]:
    """The environment's identity and every placeholder value but ``{project_root}``."""
    environment = _target_environment(
        device=device, runenv=runenv, remote_root=remote_root, transport=transport
    )
    return environment, {
        "python": _python(device),
        "venv": environment["path"],
        "venv_python": environment["interpreter"],
        "state_root": state_root,
    }


def _state_root(transport, device: Device) -> str:  # noqa: ANN001
    state_root = transport.expand_remote(device.state_root)
    if not state_root:
        raise BootstrapConfigError("target state_root is empty")
    return state_root


def environment_candidates(
    plan: BootstrapPlan, *, device: Device, runenv: RunEnv, state_root: str
) -> list[str]:
    """The environments a run may use, the one setup would create first.

    A completed environment may be in use, so it is never set up again. A pinned path
    (``venv_name`` or ``[run.venv]``) is the only candidate. Otherwise each setup gets
    its own folder, ``<name>-<12 hex>``, named by the declaration, lock bytes, Python
    and state root it is built from; the ``<name>`` folder is still used for the one
    setup it already holds, so an environment made before this naming is not rebuilt.
    """
    if runenv.pinned or not runenv.venv:
        return [runenv.venv] if runenv.venv else []
    identity = json.dumps(
        {"declaration_fingerprint": plan.fingerprint, "python": _python(device),
         "state_root": state_root},
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    suffix = hashlib.sha256(identity).hexdigest()[:12]
    base = runenv.venv.rstrip("/\\")
    return [f"{base}-{suffix}", runenv.venv]


def commit_lock_input_problems(
    plan: BootstrapPlan, *, project_root: Path, commit: str, inputs: dict[str, str]
) -> list[dict[str, str]]:
    """Lock inputs a commit run's tree would not hold with the fingerprinted bytes.

    A commit run's tree is the commit plus its ``--input`` files, so each lock input
    must be one of those, byte for byte, whether or not setup will run.
    """
    problems: list[dict[str, str]] = []
    for path, digest in plan.lock_digests:
        if path in inputs:
            actual = inputs[path]
        else:
            proc = subprocess.run(
                ["git", "--no-optional-locks", "-C", str(project_root), "cat-file", "blob",
                 f"{commit}:{path}"],
                capture_output=True, check=False,
            )
            actual = hashlib.sha256(proc.stdout).hexdigest() if proc.returncode == 0 else None
        if actual == digest:
            continue
        problems.append({
            "path": path,
            "state": "lock-input-outside-commit",
            "reason": (
                f"bootstrap lock input {path} is "
                + ("not in HEAD" if actual is None else "different in HEAD")
                + "; a commit run sets up and runs from HEAD, so commit it, or pass it "
                f"with --input {path}"
            ),
        })
    return problems


@dataclass(frozen=True)
class _TargetSetup:
    """One candidate environment's identity and the payload that describes it."""

    state_root: str
    fingerprint: str
    helper_path: str
    bootstrap_root: str
    payload: str
    python: str


def _target_setup(
    transport,  # noqa: ANN001
    *,
    device: Device,
    project: ProjectContext,
    plan: BootstrapPlan,
    runenv: RunEnv,
) -> _TargetSetup:
    """Describe setup into ``runenv.venv``; nothing is read or written on the target.

    A lane under a project's worktree folder takes its project's identity (as learned
    costs do), so lanes with identical lock inputs share one environment.  The
    environment must stay outside the project's checkout on the target, which also
    holds every lane's.  The target helper keys the lock and receipt by the
    environment's resolved path, which only the target can compute.
    """
    state_root = _state_root(transport, device)
    project_id = profile_project_id(project.project_id)
    checkout = transport.remote_project_path(replace(project, project_id=project_id))
    environment, values = _step_values(
        device=device, runenv=runenv, remote_root=checkout, state_root=state_root,
        transport=transport,
    )
    steps = render_steps(
        plan, device=device, project=project, runenv=runenv,
        remote_root=checkout, state_root=state_root, transport=transport,
    )
    fingerprint = _effective_fingerprint(plan, steps, environment)
    bootstrap_root = transport.native_join(state_root, "bootstrap")
    payload = {
        "schema": SCHEMA,
        "version": VERSION,
        "project_id": project_id,
        "declaration_fingerprint": plan.fingerprint,
        "fingerprint": fingerprint,
        "declaration": plan.declaration(),
        "lock_digests": [
            {"path": path, "sha256": digest} for path, digest in plan.lock_digests
        ],
        "templates": [list(step) for step in plan.steps],
        "values": values,
        "environment": environment,
        "project_root": checkout,
    }
    return _TargetSetup(
        state_root=state_root,
        fingerprint=fingerprint,
        helper_path=transport.native_join(bootstrap_root, "remrun_bootstrap_v1.py"),
        bootstrap_root=bootstrap_root,
        payload=base64.urlsafe_b64encode(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).decode("ascii"),
        python=_python(device),
    )


def _helper_argv(target: _TargetSetup) -> list[str]:
    return [
        target.python, "-S", target.helper_path,
        "--state-root", target.state_root,
        "--payload", target.payload,
    ]


def validate_managed_command(
    transport, *, device: Device, runenv: RunEnv, command: list[str]
) -> list[str]:  # noqa: ANN001
    """Reject a bare command that would fall through to the system PATH.

    The managed environment's executable directory is intentionally checked
    directly after bootstrap.  PATH prepending alone is not a proof: a missing
    executable would otherwise resolve to an unrelated system installation.
    Explicit paths remain explicit and are not rewritten.
    """
    if not runenv.managed or not command or not runenv.path_prepend:
        return list(command)
    if not runenv.venv or not runenv.venv_root:
        raise BootstrapConfigError(
            "managed environment is missing its configured external root"
        )
    token = command[0]
    if "/" in token or "\\" in token:
        return list(command)
    bindir = runenv.path_prepend[0]
    try:
        resolved = transport.resolve_managed_executable(
            bindir,
            token,
            managed_root=runenv.venv,
            configured_root=runenv.venv_root,
        )
    except (TransportError, OSError, ValueError) as exc:
        raise BootstrapConfigError(
            f"managed environment executable is missing or not executable: {token!r}; "
            "refusing system PATH fallback"
        ) from exc
    return [resolved, *command[1:]]


def inspect_bootstrap(
    transport,  # noqa: ANN001
    *,
    device: Device,
    project: ProjectContext,
    plan: BootstrapPlan | None,
    remote_root: str | None,
    runenv: RunEnv,
) -> BootstrapPlan | None:
    """Read target-authoritative readiness without changing the target.

    ``remote_root`` is the target checkout a run will execute in (an ordinary or
    untransferred run); its lock inputs must match the controller's, and when they do
    not the result's ``checkout`` says why.  ``None`` reads readiness from the
    environment alone, for a commit run, which brings its own tree.  The helper always
    runs from the target's state root, so a missing checkout is reported as one.  The
    result names the environment it describes: the first ready candidate, otherwise
    the one setup would create.

    A controller-side ``exists`` probe cannot authenticate a managed
    environment: the environment directory may have been replaced by a
    symlink after bootstrap, and a present interpreter may not be runnable.
    Use the same stdlib-only target helper that performs setup, in read-only
    check mode, so planning and execution share one readiness authority.
    """
    if plan is None or plan.status != "bootstrap-needed":
        return plan
    try:
        state_root = _state_root(transport, device)
        candidates = environment_candidates(
            plan, device=device, runenv=runenv, state_root=state_root
        )
        if not candidates:
            raise BootstrapConfigError("[run.bootstrap] requires a configured external virtualenv")
    except (BootstrapConfigError, ValueError) as exc:
        return replace(plan, status="unsupported", detail=str(exc))
    # Describe every candidate first: an environment setup could never use is
    # unsupported whatever the target holds.  An unusable earlier-naming candidate is
    # only skipped.
    resolved = []
    for index, venv in enumerate(candidates):
        candidate_env = with_venv(runenv, venv, windows=device.is_windows)
        try:
            resolved.append((venv, candidate_env, _target_setup(
                transport, device=device, project=project, plan=plan, runenv=candidate_env,
            )))
        except (BootstrapConfigError, KeyError, ValueError) as exc:
            if index == 0:
                return replace(plan, status="unsupported", detail=str(exc), environment=venv)
    helper_path = resolved[0][2].helper_path
    helper_source = Path(__file__).with_name("_bootstrap.py")
    try:
        # Inspection is genuinely read-only.  Setup owns staging the helper;
        # a probe may only use an already-present, byte-identical helper.
        if not transport.remote_path_exists(helper_path):
            return replace(
                plan, detail="bootstrap readiness helper is missing", environment=candidates[0]
            )
        try:
            if transport.hash_file(helper_path) != sha256_file(helper_source):
                return replace(
                    plan, detail="bootstrap readiness helper is stale",
                    environment=candidates[0],
                )
        except Exception as exc:  # transport implementations expose different errors
            return replace(plan, status="unsupported", detail=str(exc))
        checkout = [] if remote_root is None else ["--checkout", remote_root]
        first: BootstrapPlan | None = None
        for venv, candidate_env, target in resolved:
            result = transport.exec_control(
                [*_helper_argv(target), "--check", *checkout],
                cwd=target.state_root,
                env=candidate_env.env,
                # The managed bin/Scripts directory must never choose the helper
                # interpreter itself.  Device-configured paths remain available.
                path_prepend=candidate_env.path_prepend[1:],
                timeout=plan.timeout_seconds,
            )
            found = _readiness(plan, result, venv)
            # The checkout is the same for every candidate.
            if found.status == "ready" or found.checkout is not None:
                return found
            first = first or found
        return first
    except (OSError, TransportError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return replace(plan, status="unsupported", detail=str(exc))


def _readiness(plan: BootstrapPlan, result, venv: str) -> BootstrapPlan:  # noqa: ANN001
    data = json.loads(result.stdout)
    if not isinstance(data, dict):
        return replace(
            plan, status="unsupported", detail="bootstrap helper returned a non-object",
            environment=venv,
        )
    status = data.get("status")
    detail = str(data.get("detail") or "")
    if status == "ready" and result.exit_code == 0:
        return replace(plan, status="ready", detail=detail, environment=venv)
    if status == "bootstrap-needed":
        checkout = data.get("checkout")
        return replace(
            plan, detail=detail, environment=venv,
            checkout=checkout if checkout in {"missing", "behind"} else None,
        )
    return replace(
        plan, status="unsupported",
        detail=detail or "bootstrap helper returned an invalid status", environment=venv,
    )


def execute_bootstrap(
    transport,  # noqa: ANN001
    *,
    device: Device,
    project: ProjectContext,
    plan: BootstrapPlan | None,
    remote_root: str,
    runenv: RunEnv,
    memory_reservation=None,  # noqa: ANN001
    dispatch_setup: Callable[[Callable[[], ExecResult]], ExecResult] | None = None,
) -> BootstrapResult | None:
    """Run target bootstrap under the target-local receipt/lock protocol.

    The steps run in ``remote_root``: the target's checkout for an ordinary run, or a
    commit run's private tree, which holds that commit's lock inputs.  They set up the
    first of :func:`environment_candidates`, and never one already complete.
    """
    if plan is None or plan.status == "disabled":
        return None
    if plan.status != "bootstrap-needed" or not plan.fingerprint:
        raise BootstrapConfigError(plan.detail or "bootstrap declaration is unsupported")
    try:
        state_root = _state_root(transport, device)
        candidates = environment_candidates(
            plan, device=device, runenv=runenv, state_root=state_root
        )
        if not candidates:
            raise BootstrapConfigError("[run.bootstrap] requires a configured external virtualenv")
        venv = candidates[0]
        setup_env = with_venv(runenv, venv, windows=device.is_windows)
        target = _target_setup(
            transport, device=device, project=project, plan=plan, runenv=setup_env
        )
    except (KeyError, ValueError) as exc:
        raise BootstrapConfigError(str(exc)) from exc
    transport.ensure_remote_dir(target.bootstrap_root)
    transport.push_file(Path(__file__).with_name("_bootstrap.py"), target.helper_path)
    # A probe could not look at the earlier-named environment while the helper was
    # missing or stale; now that it is current, use that environment if it holds
    # this setup rather than build another.
    for earlier in candidates[1:]:
        earlier_env = with_venv(runenv, earlier, windows=device.is_windows)
        try:
            check = _target_setup(
                transport, device=device, project=project, plan=plan, runenv=earlier_env
            )
        except (BootstrapConfigError, KeyError, ValueError):
            continue
        probe = transport.exec_control(
            [*_helper_argv(check), "--check"], cwd=check.state_root, env=earlier_env.env,
            path_prepend=earlier_env.path_prepend[1:], timeout=plan.timeout_seconds,
        )
        try:
            if _readiness(plan, probe, earlier).status == "ready":
                return BootstrapResult(
                    status="ready", detail="an earlier-named environment holds this setup",
                    fingerprint=check.fingerprint, environment=earlier,
                )
        except (TypeError, ValueError):
            continue
    exec_kwargs: dict[str, Any] = {
        "env": setup_env.env,
        # The helper is controller-owned setup code.  Do not let a managed
        # environment entry (for example a forged ``bin/python3``) counterfeit
        # setup or receipt reuse; retain only device-configured PATH entries.
        "path_prepend": setup_env.path_prepend[1:],
        "timeout": plan.timeout_seconds,
    }
    if memory_reservation is not None:
        exec_kwargs["memory_reservation"] = memory_reservation
    execute = transport.exec_control if device.is_windows else transport.exec
    marker = f"__REMRUN_SETUP_EXIT_{secrets.token_hex(16)}__"

    def invoke() -> ExecResult:
        result = execute([*_helper_argv(target), "--exit-marker", marker],
                         cwd=remote_root, **exec_kwargs)
        if result.memory_guard and _guard_command_start_evidence(result.memory_guard) is False:
            return result
        receipt = f"{marker}{result.exit_code};"
        if result.exit_code not in (0, 1) or receipt not in result.stderr:
            raise TransportError("target result could not confirm bootstrap completion")
        return replace(result, stderr=result.stderr.replace(receipt, "", 1))

    result = dispatch_setup(invoke) if dispatch_setup is not None else invoke()
    common = {
        "fingerprint": target.fingerprint, "environment": venv,
        "helper_stdout": result.stdout, "helper_stderr": result.stderr,
    }
    if result.memory_guard and _guard_command_start_evidence(result.memory_guard) is False:
        detail = result.memory_guard.get("reason") or "target memory guard refused setup before launch"
        return BootstrapResult(status="refused", detail=str(detail), **common)
    try:
        data = json.loads(result.stdout)
    except (TypeError, json.JSONDecodeError) as exc:
        return BootstrapResult(
            status="unsupported", detail=f"bootstrap helper returned malformed JSON: {exc}",
            **common,
        )
    if not isinstance(data, dict):
        return BootstrapResult(
            status="unsupported", detail="bootstrap helper returned a non-object", **common,
        )
    status = str(data.get("status", "unsupported"))
    if result.exit_code != 0 and status in {"ready", "bootstrapped"}:
        status = "failed"
    if result.exit_code != 0 and status not in {"failed", "unsupported", "locked"}:
        status = "failed"
    receipt_path = data.get("receipt_path")
    return BootstrapResult(
        status=status,
        detail=str(data.get("detail") or ""),
        receipt_path=receipt_path if isinstance(receipt_path, str) else None,
        output=str(data.get("output") or ""),
        **common,
    )


def main(argv: list[str] | None = None) -> int:
    """Target-side entrypoint; intentionally stdlib-only and never shell based."""
    from ._bootstrap import main as helper_main

    return helper_main(argv)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv[1:]))
