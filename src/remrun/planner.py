from __future__ import annotations

from pathlib import Path

from .bootstrap import parse_bootstrap
from .config import (
    RemrunConfig,
    global_excludes,
    hash_below_bytes,
    load_project_config,
    push_limits,
    resolve_excludes,
    scheduler_config,
)
from .manifest import output_scope, path_identity, should_exclude
from .models import RunPlan
from .project import detect_project, find_project_config
from .resource_context import select_workload
from .scheduler import order_devices
from .scopes import resolve_write_scope

# The transfer modes `run` implements. `safe` reconciles the project tree before and
# after the command; `none` runs in the target's existing checkout and moves no files;
# `commit` runs a clean HEAD in a run-private tree and returns only declared outputs.
TRANSFER_MODES = ("safe", "none", "commit")


def _transfer_mode(config: RemrunConfig, requested: str | None) -> str:
    """The run's transfer mode: ``requested`` (the per-run flag) or ``[transfer] mode``."""
    if requested is not None:
        mode, source = requested, "--transfer"
    else:
        mode, source = config.defaults.get("transfer", {}).get("mode", "safe"), "[transfer] mode"
    if not isinstance(mode, str) or mode not in TRANSFER_MODES:
        raise ValueError(
            f"{source} must be one of {', '.join(TRANSFER_MODES)}; got {mode!r}"
        )
    return mode


def _project_path(raw: object, flag: str, *, directory_ok: bool = False) -> str:
    """One path flag value as a root-anchored, normalized, project-relative POSIX path.

    No globs, so two paths overlap exactly when one is a prefix of the other. With
    ``directory_ok``, a trailing ``/`` keeps only the folder (see ``output_scope``).
    """
    text = str(raw).strip().replace("\\", "/")
    is_dir = directory_ok and text.endswith("/") and len(text) > 1
    body = text[:-1] if is_dir else text
    parts = body.split("/")
    if (
        not body
        or body.startswith("/")
        or any(part in {"", ".", ".."} for part in parts)
        or any(char in body for char in ":*?[]\x00")
    ):
        kind = "a file or folder path" if directory_ok else "a file path"
        raise ValueError(
            f"{flag} takes {kind} relative to the project root, without globs: {raw!r}"
        )
    return body + "/" if is_dir else body


def _verify_path(raw: object) -> str:
    """One ``--verify`` file as a root-anchored, project-relative POSIX path."""
    return _project_path(raw, "--verify")


def paths_overlap(first: str, second: str) -> bool:
    """Whether two normalized ``--output`` paths may name a common file: a prefix test on
    their ``path_identity``. Either may be a folder (a slash-less ``out`` covers the
    folder ``out/`` too), so ``out`` overlaps ``out/sub``. The controller's filesystem
    may ignore case and Unicode normalization, so ``out/`` and ``OUT/`` overlap; on a
    case-sensitive one this over-matches, which only refuses a lease (fail closed)."""
    first, second = path_identity(first).rstrip("/"), path_identity(second).rstrip("/")
    return first == second or second.startswith(first + "/") or first.startswith(second + "/")


def make_run_plan(
    *,
    cwd: Path,
    config: RemrunConfig,
    target_name: str | None,
    command: list[str],
    scope_name: str | None = None,
    json_events: bool = False,
    requested_workload: str | None = None,
    allow_default_workload: bool = True,
    transfer_mode: str | None = None,
    verify: list[str] | tuple[str, ...] = (),
    outputs: list[str] | tuple[str, ...] = (),
    inputs: list[str] | tuple[str, ...] = (),
    setup_only: bool = False,
    literal_outputs: bool = False,
    declared: bool = False,
) -> RunPlan:
    """Plan one run. ``setup_only`` is `remrun bootstrap`: a commit run with no command,
    so it declares no outputs. ``literal_outputs`` rebuilds a durable commit run saved
    before its output scope was: each output covers only what it names, and only a
    ``dir/`` output is refused for what a global exclude matches inside it. ``declared``
    says the run takes a turn from admission, which widens where ``--auto`` may go."""
    mode = _transfer_mode(config, transfer_mode)
    verify_paths = tuple(dict.fromkeys(_verify_path(path) for path in verify))
    output_paths = tuple(
        dict.fromkeys(_project_path(path, "--output", directory_ok=True) for path in outputs)
    )
    input_paths = tuple(dict.fromkeys(_project_path(path, "--input") for path in inputs))
    if verify_paths and mode != "none":
        raise ValueError("--verify applies only to --transfer none")
    if (output_paths or input_paths) and mode != "commit":
        raise ValueError("--output and --input apply only to --transfer commit")
    if mode != "safe" and scope_name:
        raise ValueError(
            f"--transfer {mode} cannot take --scope: --scope narrows a reconciling pullback"
        )
    tree_excludes = global_excludes(config)
    if mode == "commit":
        if not output_paths and not setup_only:
            raise ValueError("--transfer commit needs at least one --output PATH")
        # Everything under a declared output returns, but an output that is itself under
        # a global exclude names VCS, environment, cache, sync or remrun-private paths
        # (`.git/`, `node_modules/`, `results.tmp/`, `.remrun-*`); returning those is
        # never intended. A pattern may match the output itself, one of its directories
        # (`*.tmp` matches `results.tmp`, not `results.tmp/x`), or, since any output may
        # be a folder, only what is inside it (`**/dist/**`); each one refuses it.
        for path in output_paths:
            parts = path.rstrip("/").split("/")
            probes = ["/".join(parts[:depth]) for depth in range(1, len(parts) + 1)]
            inside = path.rstrip("/") + "/x"
            if path.endswith("/") or not literal_outputs:
                probes.append(inside)
            matched = next((probe for probe in probes if should_exclude(probe, tree_excludes)), None)
            if matched is not None:
                where = "what is under it" if matched == inside else matched
                raise ValueError(
                    f"--output {path} is under a [transfer] global_exclude pattern "
                    f"(one matches {where}); remrun never returns such paths"
                )
    project = detect_project(cwd, config)
    project_config_path = find_project_config(project.local_project_root)
    project_config = load_project_config(project_config_path)
    bootstrap = parse_bootstrap(
        project_config, project_root=project.local_project_root
    )

    workload = (
        select_workload(project_config, requested_workload)
        if requested_workload is not None or allow_default_workload
        else None
    )

    candidates = order_devices(
        config.devices, target_name, project_config=project_config, command=command,
        scheduler_cfg=scheduler_config(config),
        declared=declared, private_tree=mode == "commit",
    )
    if mode != "safe" and workload is not None:
        raise ValueError(
            f"--transfer {mode} does not support workload envelopes/receipts "
            f"(workload {workload.name!r} is selected)"
        )
    write_scope = resolve_write_scope(project_config, scope_name)
    max_push_files, max_push_bytes = push_limits(config, project_config)

    return RunPlan(
        target=candidates[0],
        candidates=candidates,
        project=project,
        command=command,
        transfer_mode=mode,
        verify=verify_paths,
        outputs=output_paths,
        inputs=input_paths,
        output_scope=(
            output_scope(output_paths) if mode == "commit" and not literal_outputs else None
        ),
        tree_excludes=tree_excludes,
        project_config_path=project_config_path,
        excludes=resolve_excludes(config, project_config),
        hash_below_bytes=hash_below_bytes(config),
        max_push_files=max_push_files,
        max_push_bytes=max_push_bytes,
        project_config=project_config,
        json=json_events,
        write_scope=write_scope.name,
        write_scope_paths=list(write_scope.paths),
        workload=workload,
        bootstrap=bootstrap,
    )
