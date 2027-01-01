from __future__ import annotations

import argparse
import json
import math
import os
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Collection
from contextlib import ExitStack
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Any, NoReturn

from . import __version__
from .bootstrap import (
    BootstrapConfigError,
    MAX_TIMEOUT_SECONDS as MAX_SETUP_SECONDS,
    bootstrap_inputs_match,
    commit_lock_input_problems,
    execute_bootstrap,
    inspect_bootstrap,
    validate_managed_command,
)
from .config import (
    admission_settings, load_config, load_project_config, load_retention, offload_policy,
    offload_threshold, scheduler_config,
)
from .gitsync import HOOK_BEGIN, GitSyncError
from .isolated import (
    CandidateRefusal,
    CommitSourceError,
    CommitWork,
    clean_work_trees,
    commit_source,
    discard_unstarted_work,
    finalize_commit_outputs,
    forget_work_target,
    lease_conflicts,
    remove_commit_work,
    retain_commit_work,
    seed_commit_tree,
    work_paths,
)
from .job_observation import (
    JobObservation, command_label, controller_label, job_observation_enabled, local_device,
    local_registry_root, observed_job_id, observed_project_id,
)
from .manifest import sha256_file
from .memory_guard import MIB, MemoryAdmissionResult, MemoryReservation
from .models import ProjectContext, RunPlan, WorkloadSpec
from .output import Reporter, emit_json_document
from .planner import TRANSFER_MODES, make_run_plan
from .project import (
    ProjectDetectionError, detect_project, find_project_config, project_root_base,
)
from .profile import (
    LOCAL_DEVICE, TripEstimates, WorkloadObservation, command_key, device_profile, estimate_trips, load_job_costs,
    load_profiles, merge_job_costs, predict_job, profile_project_id,
    recommend_offload, target_rss_mb, update_profile, update_workload_profile, usual_cores,
)
from .protocol import (
    build_capabilities_document, build_error_document, format_capabilities_human,
)
from .presence import PresencePolicy, at_owner_cap, has_owner_cap, load_presence, local_now
from .scheduler import pick_by_load, rank_by_speed
from .reconcile import (
    checkout_refusal, completion_manifest, estimate_push, postrun_pullback, preflight_reconcile,
)
from .resource_context import (
    MAX_RESOURCE_DOCUMENT_BYTES,
    ReceiptValidation,
    ResourceContextError,
    build_resource_envelope,
    build_run_context,
    envelope_meets_required_minimum,
    validate_workload_receipt_bytes,
    write_bounded_json,
)
from .resource_envelope import (
    MissingResourcePolicy,
    ResourcePolicy,
    ResourcePolicyError,
    parse_device_resource_policy,
)
from .resource_probe import probe_target_resources, unavailable_snapshot
from .runenv import RunEnv, local_command_env, resolve_run_env, with_venv
from .scopes import configured_scope_names
from .state import (
    ManifestFormatError,
    ProjectLock,
    LockError,
    RetentionPolicy,
    UnknownCompletionHazardError,
    cap_text,
    clear_unknown_completion_hazard,
    conflict_dir,
    default_state_root,
    directory_identity,
    fence_age,
    new_run_id,
    per_run_completion_fences,
    local_component,
    prune_state,
    read_baseline,
    read_json,
    read_manifest,
    read_unknown_completion_hazard,
    abandonment,
    abandonment_owes,
    run_dir,
    run_lock_key,
    unknown_completion_fences,
    utc_now_iso,
    write_baseline,
    write_json,
    write_manifest,
    write_text_atomic,
    write_unknown_completion_hazard,
)
from .transport import (
    CommandCancelledError, CommandNotStartedError, DurablePrestartError, DurableStateError, ExecResult, TelemetryRequest,
    GuardFinalizationError, TransportError, _guard_command_start_evidence, finalize_durable_result, make_transport,
)

KNOWN_COMMANDS = {
    "capabilities", "devices", "doctor", "plan", "run", "status", "logs", "clean", "bench", "sync",
    "git-sync", "runner", "action", "resolve-unknown", "resume", "observe", "cancel", "admit",
    "bootstrap",
}

# Exit codes (see docs/AGENT_OUTPUT_SPEC.md).
EXIT_OK = 0
EXIT_INTERNAL = 1
EXIT_CONFLICT = 2
EXIT_TRANSFER = 3
EXIT_INFRA = 4
EXIT_GUARD = 5
EXIT_CANCELLED = 130
# `admit acquire`: the request is recorded and queued, not granted (sysexits EX_TEMPFAIL).
EXIT_ADMISSION_WAITING = 75
# How long a durable wait keeps retrying a failed status read (an SSH drop, a
# sleeping laptop's network coming back) before it stops waiting and reports the
# run as detached. Reads are read-only, so retrying is always safe.
DURABLE_STATUS_RETRY_SECONDS = 300.0
# How long `cancel` waits, after the target confirmed the stop, for the durable
# supervisor to record the command's exit before leaving completion unknown.
DURABLE_CANCEL_SETTLE_SECONDS = 60.0
# How long finalization waits for a pending `cancel` to record whether it stopped the
# job. The target observer's own cancel takes at most its 10 s grace, a 5 s settle
# and the round trips around them.
DURABLE_CANCEL_PENDING_SECONDS = 120.0
RUN_CONTEXT_ENV = "REMRUN_RUN_CONTEXT"


@dataclass(frozen=True)
class _WorkloadRuntime:
    resources: dict
    remote_context_path: str | None
    remote_receipt_path: str | None
    context_staged: bool
    staging_error: str = ""


class _WorkloadAdmissionError(RuntimeError):
    """The selected workload cannot safely launch on the chosen target."""


class _PreflightConflict(Exception):
    """Preflight refused this candidate before mutating either side.

    Internal control flow only: it never escapes ``cmd_run``, which converts it to
    ``exit_code`` once no candidate is left. Carries the already-written conflict
    receipt so a skipped candidate stays diagnosable.
    """

    def __init__(
        self, *, exit_code: int, conflict_dir: Path, detail: str, retryable: bool,
    ) -> None:
        super().__init__(detail)
        self.exit_code = exit_code
        self.conflict_dir = conflict_dir
        self.detail = detail
        # Whether this conflict is candidate-LOCAL (try the next device) or a GLOBAL
        # condition like local-vanished, which must abort the whole run.
        self.retryable = retryable


class _LiveStdoutLog:
    """Best-effort streaming log whose file never exceeds its configured cap."""

    _MARKER = b"\n...[remrun truncated live log output]...\n"

    def __init__(self, path: Path, max_bytes: int) -> None:
        self.max_bytes = max_bytes
        self.handle = None
        self.written = 0
        self.truncated = False
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            self.handle = path.open("w+b")
        except OSError:
            self.handle = None

    def append(self, chunk: str) -> None:
        if self.handle is None or self.truncated:
            return
        data = chunk.encode("utf-8", "replace")
        try:
            if self.max_bytes <= 0 or self.written + len(data) <= self.max_bytes:
                self.handle.write(data)
                self.handle.flush()
                self.written += len(data)
                return

            marker = self._MARKER
            if len(marker) > self.max_bytes:
                marker = b"...[remrun truncated]..."[:self.max_bytes]
                head_limit = 0
            else:
                head_limit = self.max_bytes - len(marker)
            self.handle.seek(0)
            head = self.handle.read(head_limit)
            if len(head) < head_limit:
                head += data[:head_limit - len(head)]
            head = head.decode("utf-8", "ignore").encode("utf-8")
            self.handle.seek(0)
            self.handle.write(head)
            self.handle.write(marker)
            self.handle.truncate()
            self.handle.flush()
            self.written = len(head) + len(marker)
            self.truncated = True
        except (OSError, ValueError):
            self.close()

    def close(self) -> None:
        if self.handle is None:
            return
        try:
            self.handle.close()
        except OSError:
            pass
        finally:
            self.handle = None


def split_command(argv: list[str]) -> tuple[list[str], list[str]]:
    """Split argv at the first standalone ``--`` separator.

    Everything before is remrun's own args (target + flags, order-independent);
    everything after is the verbatim command. This avoids argparse REMAINDER
    swallowing remrun flags that appear after the target.
    """
    if "--" in argv:
        i = argv.index("--")
        return argv[:i], argv[i + 1:]
    return argv, []


_JOB_LABEL_LIMIT = 64


def _recovery_id(value: str) -> str:
    """A run ID as `resume`, `cancel` and `resolve-unknown` take it: one safe path
    component on this controller (``local_component``), as every run ID remrun made
    here is."""
    if not local_component(value):
        raise argparse.ArgumentTypeError("expected a run ID, not a path")
    return value


def _job_label(value: str) -> str:
    """A short human label for ``fleet jobs``; spaces are stored as underscores."""
    text = value.strip()
    allowed = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:@+- ")
    if not text or len(text) > _JOB_LABEL_LIMIT or not set(text) <= allowed:
        raise argparse.ArgumentTypeError(
            f"must be 1-{_JOB_LABEL_LIMIT} letters, digits, spaces or . _ : @ + -"
        )
    return text


def _positive_mib(value: str) -> int:
    try:
        result = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer MiB value") from exc
    if result <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer MiB value")
    return result


def _wait_seconds(value: str) -> float:
    try:
        result = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a non-negative number of seconds") from exc
    if not math.isfinite(result) or result < 0:
        raise argparse.ArgumentTypeError("must be a non-negative number of seconds")
    return result


def _add_declaration(p: argparse.ArgumentParser, *, holder: str, device: str) -> None:
    """The flags that declare what a command will hold. Declaring any of them makes it
    take a turn from shared admission before it starts."""
    p.add_argument("--cpu", type=int, metavar="N",
                   help=f"admission: {holder} holds N cores of {device}")
    p.add_argument("--ram-gib", dest="ram_mib", type=_ram_gib_as_mib, metavar="G",
                   help=f"admission: {holder} holds G GiB of RAM on {device}")
    p.add_argument("--key", action="append", default=[], metavar="K",
                   help=f"admission: a capacity-one resource key {holder} holds, e.g. "
                        "pool/gpu (repeatable)")
    p.add_argument("--device-bound", action="store_true",
                   help=f"admission: {holder} needs something only {device} has")
    p.add_argument("--critical", action="store_true",
                   help=f"admission: {holder} is on a blocked critical path")
    p.add_argument("--thread", help="admission: the owning agent thread "
                                    "(default: $T3CODE_THREAD_ID)")
    p.add_argument("--logical-thread",
                   help="admission: the logical work stream (default: the owning thread)")
    p.add_argument("--admission-wait", type=_wait_seconds, metavar="SECONDS",
                   help="admission: give up after SECONDS without a grant "
                        "(default: [admission] run_wait_seconds)")


def _declared_admission(args: argparse.Namespace) -> dict | None:
    """A run's admission declaration as request fields, or None when it declares nothing."""
    get = partial(getattr, args)
    declared = (get("cpu", None) is not None or get("ram_mib", None) is not None
                or get("key", None) or get("device_bound", False) or get("critical", False))
    if not declared:
        stray = [flag for flag, name in (("--thread", "thread"),
                                         ("--logical-thread", "logical_thread"),
                                         ("--admission-wait", "admission_wait"))
                 if get(name, None) is not None]
        if stray:
            raise ValueError(
                f"{', '.join(stray)} need a resource declaration "
                "(--cpu, --ram-gib, --key, --device-bound or --critical)"
            )
        return None
    return {
        "cpu_cores": get("cpu", None) or 0,
        "ram_mib": get("ram_mib", None) or 0,
        "keys": tuple(get("key", None) or ()),
        "device_bound": bool(get("device_bound", False)),
        "critical": bool(get("critical", False)),
        "owner_thread": (get("thread", None) or os.environ.get("T3CODE_THREAD_ID")
                         or f"{controller_label()}/pid-{os.getpid()}"),
        "logical_thread": get("logical_thread", None) or "",
    }


def _ram_gib_as_mib(value: str) -> int:
    try:
        result = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a non-negative number of GiB") from exc
    if not math.isfinite(result) or result < 0:
        raise argparse.ArgumentTypeError("must be a non-negative number of GiB")
    return math.ceil(result * 1024)


def _add_transfer_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--transfer", choices=TRANSFER_MODES,
        help="safe: reconcile the project tree before and after the command; none: run in "
             "the target's existing checkout and transfer nothing; commit: run a clean "
             "HEAD in a private tree on the target and return only --output paths "
             "(default: [transfer] mode)",
    )
    p.add_argument(
        "--verify", action="append", default=[], metavar="PATH",
        help="with --transfer none, refuse to run unless the target's copy of this "
             "project-relative file has the same SHA-256 as the local one (repeatable)",
    )
    p.add_argument(
        "--output", action="append", default=[], metavar="PATH",
        help="with --transfer commit, a project-relative file or folder that the command "
             "produces and remrun pulls back; a trailing / accepts only a folder "
             "(repeatable, required)",
    )
    p.add_argument(
        "--input", action="append", default=[], metavar="PATH",
        help="with --transfer commit, a working-tree file copied over the commit before "
             "the command runs, recorded with its SHA-256 (repeatable)",
    )


def main(argv: list[str] | None = None) -> int:
    # On Windows the console defaults to a legacy codepage (e.g. cp1252).
    # Remote command output is decoded as UTF-8 and may contain characters that
    # codepage cannot encode, which would crash on write. Force UTF-8 on our
    # streams so captured remote output is emitted faithfully.
    for _stream in (sys.stdout, sys.stderr):
        try:
            _stream.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass
    argv = list(sys.argv[1:] if argv is None else argv)

    # Fleet mode is a self-contained subcommand tree (plan/submit/run/status);
    # delegate before the bare-target alias rewrite so it isn't treated as a device.
    if argv and argv[0] == "fleet":
        from .fleet.cli import main as fleet_main
        return fleet_main(argv[1:])

    # Compatibility alias for future ergonomic use: remrun <device> -- cmd
    if argv and argv[0] not in KNOWN_COMMANDS and not argv[0].startswith("-"):
        argv = ["run", argv[0], *argv[1:]]

    head, cmd_tokens = split_command(argv)
    parser = build_parser()
    args = parser.parse_args(head)
    if args.command_name in {"run", "plan", "bench", "observe"}:
        args.cmd = cmd_tokens
    if args.command_name == "capabilities":
        try:
            return cmd_capabilities(args)
        except Exception as exc:
            emit_json_document(build_error_document(str(exc)), stream=sys.stderr)
            return EXIT_INTERNAL
    reporter = Reporter(json_events=getattr(args, "json", False),
                        quiet=getattr(args, "quiet", False))

    try:
        if args.command_name == "devices":
            return cmd_devices(args, reporter)
        if args.command_name == "doctor":
            return cmd_doctor(args, reporter)
        if args.command_name == "plan":
            return cmd_plan(args, reporter)
        if args.command_name == "run":
            return cmd_run(args, reporter)
        if args.command_name == "bootstrap":
            return cmd_bootstrap(args, reporter)
        if args.command_name == "observe":
            return cmd_observe(args, reporter)
        if args.command_name == "resume":
            return cmd_resume(args, reporter)
        if args.command_name == "cancel":
            return cmd_cancel(args, reporter)
        if args.command_name == "status":
            return cmd_status(args, reporter)
        if args.command_name == "logs":
            return cmd_logs(args, reporter)
        if args.command_name == "clean":
            return cmd_clean(args, reporter)
        if args.command_name == "bench":
            return cmd_bench(args, reporter)
        if args.command_name == "sync":
            return cmd_sync(args, reporter)
        if args.command_name == "git-sync":
            return cmd_git_sync(args, reporter)
        if args.command_name == "runner":
            return cmd_runner(args, reporter)
        if args.command_name == "admit":
            return cmd_admit(args, reporter)
        if args.command_name == "action":
            return cmd_action(args, reporter)
        if args.command_name == "resolve-unknown":
            return cmd_resolve_unknown(args, reporter)
        parser.print_help()
        return EXIT_INTERNAL
    except KeyboardInterrupt:
        reporter.event(
            "cancelled", message="interrupted by user", exit_code=EXIT_CANCELLED
        )
        return EXIT_CANCELLED
    except Exception as exc:  # Keep agent-visible error concise.
        reporter.event("error", type=type(exc).__name__, message=str(exc))
        return EXIT_INTERNAL


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="remrun")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command_name", required=True)

    p = sub.add_parser("capabilities", help="Show the public remrun protocol contract")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("devices", help="List configured devices")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("doctor", help="Check basic local configuration")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("plan", help="Plan a remote run without mutating files")
    p.add_argument("target", nargs="?", default="auto")
    p.add_argument("--auto", action="store_true", help="Pick the target device automatically")
    p.add_argument("--scope", help="declared [parallel.scopes.<name>] write scope for this run")
    p.add_argument("--workload", help="selected schema-1 project resource workload")
    _add_transfer_arguments(p)
    p.add_argument("--probe", action="store_true",
                   help="probe each candidate for reachability and live CPU load "
                        "(costs a round-trip per device; off by default)")
    p.add_argument("--check-git", action="store_true",
                   help="also compare each candidate's project checkout against this one "
                        "(implies --probe; excluded paths are NOT reconciled, so a diverged "
                        "device can hold stale inputs)")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("run", help="Run a command remotely")
    p.add_argument("target", nargs="?", default="auto")
    p.add_argument("--json", action="store_true")
    p.add_argument("--auto", action="store_true", help="Pick the target device automatically")
    p.add_argument("--scope", help="declared [parallel.scopes.<name>] write scope for this run")
    p.add_argument("--workload", help="selected schema-1 project resource workload")
    p.add_argument("--label", type=_job_label,
                   help="short label shown by `fleet jobs`, e.g. 'regen 2019'")
    _add_transfer_arguments(p)
    p.add_argument("--dry-run", action="store_true", help="Print plan and do not execute")
    p.add_argument("--no-pullback", action="store_true", help="Skip post-run pullback")
    p.add_argument("--no-telemetry", action="store_true", help="Skip resource telemetry")
    p.add_argument(
        "--allow-large-push", action="store_true",
        help="skip the [transfer] max_push_files / max_push_mb preflight guard "
             "(for a legitimate first sync of a large project)",
    )
    p.add_argument(
        "--memory-limit-mib",
        type=_positive_mib,
        metavar="N",
        help="hard process-tree memory limit for this run; target safety limits still apply",
    )
    p.add_argument(
        "--bypass-memory-guard",
        action="store_true",
        help="explicit-target owner override: skip memory admission, reserve, and command guard",
    )
    p.add_argument(
        "--durable", action="store_true",
        help="opt into a target-supervised run resumable by this controller; "
             "with --auto, selection freezes before launch",
    )
    p.add_argument(
        "--wait-lock", type=_wait_seconds, default=0.0, metavar="SECONDS",
        help="when another running remrun holds this project's lock, wait up to "
             "SECONDS for it instead of failing at once (default 0)",
    )
    _add_declaration(p, holder="the run", device="its target")

    p = sub.add_parser(
        "bootstrap",
        help="Set up the project's declared [run.bootstrap] environment on a target "
             "from HEAD, with no command",
    )
    p.add_argument("target")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser(
        "observe",
        help="Run a command on this machine, registered so `fleet jobs` can see it",
    )
    p.add_argument("--label", type=_job_label,
                   help="short label shown by `fleet jobs`, e.g. 'regen 2019'")
    _add_declaration(p, holder="the command", device="this machine")

    p = sub.add_parser("resume", help="Resume an exact controller-owned durable run")
    p.add_argument("run_id", type=_recovery_id, help="the exact durable run ID")
    p.add_argument("--no-wait", action="store_true", help="report a running state and return")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser(
        "cancel",
        help="Stop an exact controller-owned durable run, then finalize it like resume",
    )
    p.add_argument("run_id", type=_recovery_id, help="the exact durable run ID")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("status", help="Show recent remrun status")
    p.add_argument("device", nargs="?", help="show only runs targeting this device")
    p.add_argument("--json", action="store_true")
    p.add_argument("--limit", type=int, default=10)

    p = sub.add_parser("logs", help="Show run logs")
    p.add_argument("run", nargs="?", default="last")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("clean", help="Prune the run journal / state folder")
    p.add_argument("--older-than", metavar="DAYS",
                   help="Delete whole runs older than DAYS (e.g. 30 or 30d)")
    p.add_argument("--keep", type=int, metavar="N",
                   help="Keep only the most recent N runs; delete older")
    p.add_argument("--work", action="store_true",
                   help="Instead, remove the private trees that --transfer commit runs kept "
                        "on targets, once they may be pruned")
    p.add_argument("--target", metavar="NAME", help="with --work, only this device")
    p.add_argument("--include-unmarked", action="store_true",
                   help="with --work, also remove trees that have no owner marker (seeded "
                        "before markers existed); check them first")
    p.add_argument("--forget-target", metavar="NAME",
                   help="with --work, drop this controller's records of a device that is no "
                        "longer configured; nothing on any target is touched")
    p.add_argument("--dry-run", action="store_true", help="Report what would be removed")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser(
        "resolve-unknown",
        help="Clear a controller-local unknown-completion hazard after confirming the run ended",
    )
    p.add_argument("run_id", type=_recovery_id, help="the exact unknown run ID reported by remrun")
    p.add_argument(
        "--confirmed-ended",
        action="store_true",
        required=True,
        help="confirm a read-only check proved the remote command has ended",
    )
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("bench", help="Benchmark a command on multiple devices")
    p.add_argument("targets", nargs="?", default=None,
                   help="comma-separated devices; defaults to the configured scheduler order")
    p.add_argument("--no-local", action="store_true",
                   help="Skip the local baseline leg and assume offload (for jobs too "
                        "heavy to run on this machine); records only the remote round-trip")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("sync", help="Sync a folder with a device (pull-biased; "
                                    "local may be older than remote)")
    p.add_argument("folder", help="a configured [sync_roots] tree like 'outputs/audio', "
                                  "or a path under one")
    p.add_argument("device", help="configured device to sync with")
    p.add_argument("--remote", dest="remote",
                   help="explicit remote folder path (escape hatch for arbitrary folders)")
    p.add_argument("--pull", dest="direction", action="store_const", const="pull",
                   help="only pull remote→local (treat local as a read mirror)")
    p.add_argument("--push", dest="direction", action="store_const", const="push",
                   help="only push local→remote")
    p.add_argument("--both", dest="direction", action="store_const", const="both",
                   help="bidirectional, pull-biased (default)")
    p.add_argument("--exclude", action="append", default=[], metavar="PATTERN",
                   help="extra exclude pattern (repeatable)")
    p.add_argument("--dry-run", action="store_true", help="show the plan; change nothing")
    p.add_argument("--json", action="store_true")
    p.set_defaults(direction="both")

    p = sub.add_parser("action", help="Stage files and run an allowlisted target-side action")
    p.add_argument("device", help="configured target device")
    p.add_argument("action", help="action name configured under [devices.<name>.actions]")
    p.add_argument("--input", action="append", default=[], metavar="FILE",
                   help="file to place in the action inbox (repeatable)")
    p.add_argument("--key", help="idempotency key; required when there are no inputs")
    p.add_argument("--dry-run", action="store_true", help="validate and print the action plan")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("git-sync", help="Sync Git commits with a device without syncing .git/")
    p.add_argument("device", nargs="?", help="configured device to exchange git history with")
    p.add_argument("--pull", dest="direction", action="store_const", const="pull",
                   help="only pull peer commits into this repo")
    p.add_argument("--push", dest="direction", action="store_const", const="push",
                   help="only push this repo's commits to the peer")
    p.add_argument("--both", dest="direction", action="store_const", const="both",
                   help="pull then push (default)")
    p.add_argument(
        "--branch",
        help="transfer this branch plus tags and only fast-forward this branch",
    )
    p.add_argument("--bootstrap", action="store_true",
                   help="seed a repo-less project from the selected peer history (git init + "
                        "branch-plus-tags fetch with --branch, else full-history fetch); "
                        "the working tree is left untouched")
    p.add_argument("--dry-run", action="store_true",
                   help="verify both repos but do not fetch or fast-forward")
    p.add_argument("--status", action="store_true",
                   help="report branch state, dirty flags, hook, and diagnostics without mutating")
    p.add_argument(
        "--remote-memory-limit-mib",
        type=int,
        help=("hard per-command process-tree limit for repository-scaling Git work on "
              "a guarded target; overrides [git_sync].remote_memory_limit_mib"),
    )
    hook = p.add_mutually_exclusive_group()
    hook.add_argument("--install-hook", action="store_true",
                      help="install a non-blocking post-commit push hook")
    hook.add_argument("--uninstall-hook", action="store_true",
                      help="remove remrun's post-commit hook and restore any backup")
    p.add_argument("--quiet", action="store_true", help="suppress progress events")
    p.add_argument("--json", action="store_true")
    p.set_defaults(direction="both")

    p = sub.add_parser("runner", help="Install or probe the inert versioned remote runner")
    runner_sub = p.add_subparsers(dest="runner_command", required=True)
    for action in ("install", "probe"):
        rp = runner_sub.add_parser(action)
        rp.add_argument("device")
        rp.add_argument("--json", action="store_true")

    p = sub.add_parser(
        "admit", help="Queue for, hold, and release shared compute on a device",
    )
    admit_sub = p.add_subparsers(dest="admit_command", required=True)
    for action, text in (
        ("acquire", "Queue a request, or replay one; exit 0 granted, 75 still waiting"),
        ("withdraw", "End your own request whatever its acquire did, even before it lands"),
    ):
        ap = admit_sub.add_parser(action, help=text)
        ap.add_argument("--device", required=True)
        ap.add_argument("--project", required=True, help="root project the work belongs to")
        ap.add_argument("--thread", required=True, help="agent thread that owns the request")
        ap.add_argument("--logical-thread", default="",
                        help="logical work stream the request belongs to (default: --thread)")
        ap.add_argument("--cpu", type=int, default=0, metavar="N", help="cores to hold")
        ap.add_argument("--ram-gib", dest="ram_mib", type=_ram_gib_as_mib, default=0,
                        metavar="G", help="RAM to hold, in GiB")
        ap.add_argument("--key", action="append", default=[], metavar="K",
                        help="capacity-one resource key to hold, e.g. pool/gpu (repeatable)")
        ap.add_argument("--device-bound", action="store_true",
                        help="the work needs something only this device has")
        ap.add_argument("--critical", action="store_true",
                        help="the work is on a blocked critical path")
        ap.add_argument("--passing", action="store_true",
                        help="let requests behind this one start while it does not fit; for "
                             "work also waiting on another device")
        ap.add_argument("--label", default="")
        ap.add_argument("--json", action="store_true")
    ap.add_argument("--request-id", required=True, help="the id the acquire used")
    ap = admit_sub.choices["acquire"]
    ap.add_argument("--request-id", help="idempotency key; default: a new random id")
    ap.add_argument("--wait", type=_wait_seconds, default=0.0, metavar="SECONDS",
                    help="keep the request alive and retry until granted or SECONDS pass")
    for action, text in (("status", "Show one request"), ("release", "End a grant"),
                         ("cancel", "Withdraw a waiting request")):
        ap = admit_sub.add_parser(action, help=text)
        ap.add_argument("request_id")
        ap.add_argument("--json", action="store_true")
    ap = admit_sub.add_parser("list", help="Show granted and waiting requests in queue order")
    ap.add_argument("--device")
    ap.add_argument("--json", action="store_true")

    return parser


def cmd_capabilities(args: argparse.Namespace) -> int:
    document = build_capabilities_document()
    if args.json:
        emit_json_document(document)
    else:
        sys.stdout.write(format_capabilities_human(document))
        sys.stdout.flush()
    return EXIT_OK


def cmd_action(args: argparse.Namespace, reporter: Reporter) -> int:
    from .action import run_action

    result = run_action(load_config(), args.device, args.action, args.input,
                        key=args.key, dry_run=args.dry_run)
    reporter.event("action_result", **result.as_dict())
    return result.exit_code


def _import_legacy_job_costs(config) -> bool:
    """Honor the retired writer knob as read-only import for one compatibility release."""
    return config.defaults.get("profile", {}).get("store_in_project", False) is True


def normalize_cmd(cmd: list[str]) -> list[str]:
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        raise ValueError("missing command after --")
    return cmd


def cmd_devices(args: argparse.Namespace, reporter: Reporter) -> int:
    config = load_config()
    if args.json:
        print(json.dumps({"devices": {k: v.__dict__ for k, v in config.devices.items()}}, indent=2))
    else:
        for name, device in sorted(config.devices.items()):
            enabled = "enabled" if device.enabled else "disabled"
            print(f"{name}\t{enabled}\t{device.kind}\t{device.role}\t{','.join(device.tags)}")
    return EXIT_OK


def _offload_directive(host: str, policy: str, thr: dict) -> str:
    """One-line, agent-actionable summary of this host's offload posture."""
    bar = f"jobs over ~{thr['ram_gb']:g} GB RAM or ~{thr['wall_sec']}s (or that peg all cores)"
    if policy == "auto":
        msg = f"on {host}: auto-offload {bar} via `remrun run --auto` without asking; quick commands stay local"
    elif policy == "never":
        msg = f"on {host}: always run local (never offload)"
    else:
        msg = f"on {host}: run local unless the user asks; offload candidates are {bar}"
    note = thr.get("note")
    return f"{msg}. {note}" if note else msg


def _syncthing_candidates() -> list[str]:
    candidates: list[str] = []
    env_bin = os.environ.get("SYNCTHING_BIN")
    if env_bin:
        candidates.append(env_bin)
    found = shutil.which("syncthing")
    if found:
        candidates.append(found)
    if os.name == "nt":
        appdata = os.environ.get("APPDATA", "")
        localappdata = os.environ.get("LOCALAPPDATA", "")
        program_files = os.environ.get("ProgramFiles", "")
        candidates.extend([
            str(Path(appdata) / "SyncTrayzor" / "syncthing.exe") if appdata else "",
            str(Path(localappdata) / "Programs" / "Syncthing" / "syncthing.exe")
            if localappdata else "",
            str(Path(localappdata) / "Syncthing" / "syncthing.exe") if localappdata else "",
            str(Path(program_files) / "Syncthing" / "syncthing.exe") if program_files else "",
            r"C:\ProgramData\chocolatey\bin\syncthing.exe",
        ])
    seen: set[str] = set()
    out: list[str] = []
    for candidate in candidates:
        if candidate and candidate not in seen:
            seen.add(candidate)
            out.append(candidate)
    return out


def _syncthing_info() -> dict[str, object]:
    for candidate in _syncthing_candidates():
        path = shutil.which(candidate) or candidate
        if not Path(path).exists():
            continue
        version = ""
        try:
            proc = subprocess.run([path, "--version"], check=False,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, timeout=5)
            version = (proc.stdout or "").strip().splitlines()[0] if proc.stdout else ""
        except (OSError, subprocess.SubprocessError):
            version = ""
        return {"available": True, "path": path, "version": version}
    return {"available": False, "path": None, "version": ""}


def _git_hook_path(repo: Path) -> Path | None:
    try:
        proc = subprocess.run(["git", "-C", str(repo), "rev-parse", "--git-path",
                               "hooks/post-commit"], check=False,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              text=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    raw = proc.stdout.strip()
    if not raw:
        return None
    path = Path(raw)
    return path if path.is_absolute() else repo / path


def _fleet_state_summary(state_root: Path) -> dict[str, object]:
    from .fleet.queue import _wal_reset_safe

    db = state_root / "fleet" / "fleet.db"
    summary: dict[str, object] = {
        "db": str(db),
        "exists": db.exists(),
        "sqlite_version": sqlite3.sqlite_version,
        "sqlite_wal_reset_safe": _wal_reset_safe(sqlite3.sqlite_version_info),
        "journal_mode": None,
    }
    if not db.exists():
        return summary
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
    except sqlite3.Error as exc:
        summary["error"] = str(exc)
        return summary
    try:
        mode = conn.execute("PRAGMA journal_mode").fetchone()
        summary["journal_mode"] = str(mode[0]).lower() if mode else None
        tables = {
            r["name"] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if "jobs" in tables:
            rows = conn.execute("SELECT state, COUNT(*) c FROM jobs GROUP BY state").fetchall()
            summary["counts"] = {r["state"]: r["c"] for r in rows}
            active = conn.execute(
                "SELECT assigned_device d, COUNT(*) c FROM jobs "
                "WHERE state IN ('leased','staging','running','fetching') "
                "AND assigned_device IS NOT NULL GROUP BY assigned_device"
            ).fetchall()
            summary["active_by_device"] = {r["d"]: r["c"] for r in active}
        if "resource_leases" in tables:
            summary["resource_leases"] = conn.execute(
                "SELECT COUNT(*) c FROM resource_leases"
            ).fetchone()["c"]
        if "cooldowns" in tables:
            summary["active_cooldowns"] = conn.execute(
                "SELECT COUNT(*) c FROM cooldowns WHERE until > ?", (utc_now_iso(),)
            ).fetchone()["c"]
    except sqlite3.Error as exc:
        summary["error"] = str(exc)
    finally:
        conn.close()
    return summary


def cmd_doctor(args: argparse.Namespace, reporter: Reporter) -> int:
    config = load_config()
    state_root = default_state_root()
    reporter.event("config_root", path=str(config.repo_root))
    reporter.event("devices_loaded", count=len(config.devices), names=sorted(config.devices))
    reporter.event("project_roots", roots=config.project_roots)
    reporter.event("coordination", mode=str(config.coordination.get("mode", "legacy")),
                   device=config.coordination.get("device"),
                   protocol=config.coordination.get("protocol"))
    reporter.event("state_root", path=str(state_root))
    host = socket.gethostname()
    policy = offload_policy(config)
    thr = offload_threshold(config)
    reporter.event("offload_policy", host=host, policy=policy)
    reporter.event("offload_threshold", host=host, ram_gb=thr["ram_gb"],
                   wall_sec=thr["wall_sec"], note=thr["note"])
    reporter.event("offload_directive", text=_offload_directive(host, policy, thr))
    reporter.event("syncthing", **_syncthing_info())
    reporter.event("fleet_state", **_fleet_state_summary(state_root))
    try:
        project = detect_project(Path.cwd(), config)
        project_config = load_project_config(find_project_config(project.local_project_root))
    except ProjectDetectionError as exc:
        reporter.event("project_context", available=False, reason=str(exc))
    else:
        scopes = configured_scope_names(project_config)
        reporter.event("project_write_scopes", project_id=project.project_id,
                       count=len(scopes), scopes=scopes,
                       default_lock="project")
        git_hook = _git_hook_path(project.local_project_root)
        installed = False
        if git_hook and git_hook.exists():
            text = git_hook.read_text(encoding="utf-8", errors="replace")
            installed = HOOK_BEGIN in text
        peers = (project_config.get("git_sync", {}) or {}).get(
            "peers", (config.git_sync or {}).get("peers", []))
        reporter.event("git_sync_hook", project_id=project.project_id,
                       installed=installed,
                       path=str(git_hook) if git_hook else None,
                       peers=peers if isinstance(peers, list) else [peers])
    return EXIT_OK


def cmd_runner(args: argparse.Namespace, reporter: Reporter) -> int:
    from .runner_client import RunnerClientError, ensure_versioned_runner

    config = load_config()
    try:
        info = ensure_versioned_runner(
            config, args.device, install=args.runner_command == "install")
    except (RunnerClientError, TransportError) as exc:
        reporter.event("runner_error", device=args.device, message=str(exc), exit_code=EXIT_INFRA)
        return EXIT_INFRA
    reporter.event(
        "runner_ready",
        device=info.device,
        installed_path=info.installed_path,
        source_sha256=info.source_sha256,
        reused=info.reused,
        schema_version=info.probe.get("schema_version"),
        device_id=info.probe.get("device_id"),
        filesystem=info.probe.get("filesystem"),
        sqlite_version=info.probe.get("sqlite_version"),
    )
    if args.json:
        print(json.dumps(info.as_dict(), indent=2, sort_keys=True))
    return EXIT_OK


def cmd_admit(args: argparse.Namespace, reporter: Reporter) -> int:
    """The deployment's admission ledger; see docs/SCHEDULING_AND_TELEMETRY.md."""
    from .admission import AdmissionClient, AdmissionError, AdmissionRequest, admit_first

    config = load_config()
    _settle_before_admission(reporter, config)
    client = AdmissionClient.for_config(config)
    if args.admit_command == "list":
        client.retry_withdrawals(reporter.event)
        documents = client.list_requests(args.device)
        if args.json:
            emit_json_document(
                {"schema": "remrun.admission-list", "version": 1, "requests": documents}
            )
        else:
            for document in documents:
                print(_admission_line(document))
        return EXIT_OK
    if args.admit_command in {"acquire", "withdraw"}:
        if args.device not in config.devices:
            raise AdmissionError(f"unknown device {args.device!r}")
        request = AdmissionRequest(
            request_id=args.request_id or secrets.token_hex(16), device=args.device,
            root_project=args.project, owner_thread=args.thread,
            logical_thread=args.logical_thread, label=args.label, cpu_cores=args.cpu,
            ram_mib=args.ram_mib, keys=tuple(args.key), device_bound=args.device_bound,
            critical=args.critical, passing=args.passing,
        )
    if args.admit_command == "acquire":
        document = admit_first(
            client, [request], wait_seconds=args.wait, keep_waiting=True,
            report=lambda doc: reporter.event("admission_waiting", **_admission_place(doc)),
            unresolved=partial(_report_unresolved, reporter, client),
        )
    elif args.admit_command == "withdraw":
        document = client.withdraw(request)
    else:
        document = getattr(client, args.admit_command)(args.request_id)
    if args.json:
        emit_json_document(document)
    else:
        print(_admission_line(document))
    if args.admit_command != "acquire" or document["state"] == "granted":
        return EXIT_OK
    if document["state"] == "waiting":
        return EXIT_ADMISSION_WAITING
    reporter.event(
        "admission_ended", request_id=document["request_id"], state=document["state"],
        reason=document["end_reason"], message="this request id is spent; acquire with a new one",
    )
    return EXIT_INTERNAL


def _report_unresolved(
    reporter: Reporter, client, request_ids: list[str], unsaved: dict[str, str],  # noqa: ANN001
) -> None:
    saved = [request_id for request_id in request_ids if request_id not in unsaved]
    if saved:
        reporter.event(
            "admission_unresolved", request_ids=saved, authority=client.authority,
            guidance="run `remrun admit list` on this controller to retry these withdrawals",
        )
    for request_id, message in unsaved.items():
        reporter.event(
            "admission_unresolved", request_ids=[request_id], authority=client.authority,
            message=f"its retry record could not be saved: {message}",
            guidance=f"it may still hold a place or a grant; once that ledger answers, check "
                     f"`remrun admit status {request_id}` and release a grant or cancel a "
                     "waiting request",
        )


def _admission_place(document: dict) -> dict:
    """Where a waiting request stands, and why the head of its queue is blocked."""
    blocked = (document.get("promotion") or {}).get("blocked") or {}
    return {
        "request_id": document["request_id"], "device": document["device"],
        "position": document["position"], "ahead": document["ahead"],
        "head_blocked": blocked.get("reason"),
        **({"also_on": document["also_on"]} if document.get("also_on") else {}),
        "room": {device: None if room is None else
                 f"--cpu {room['cpu_cores']} --ram-gib {math.floor(room['ram_mib'] / 102.4) / 10:g}"
                 for device, room in (document.get("room") or {}).items()} or None,
    }


def _admission_line(document: dict) -> str:
    fields = [document["request_id"], document["state"], document["device"],
              document["root_project"], f"cpu={document['cpu_cores']}",
              f"ram_gib={document['ram_mib'] / 1024:g}"]
    if document["label"]:
        fields.append(f"label={document['label']}")
    since = document["granted_at"] if document["state"] == "granted" else document["created_at"]
    fields.append(f"since={since}")
    if document["position"] is not None:
        fields.append(f"position={document['position']}")
        fields.append(f"ahead={','.join(document['ahead']) or '-'}")
    blocked = (document.get("promotion") or {}).get("blocked")
    if document["state"] == "waiting" and blocked:
        fields.append(f"head_blocked={blocked['reason']}")
    if document["end_reason"]:
        fields.append(f"reason={document['end_reason']}")
    return "\t".join(fields)


def _candidate_probe_entry(device, sched: dict) -> dict:
    eff_w = float(sched.get("eff_core_weight", 1.0))
    capacity = device.cpu_capacity(eff_w)
    return {
        "name": device.name,
        "perf_cores": device.perf_cores,
        "eff_cores": device.eff_cores,
        "ram_gb": device.ram_gb,
        "capacity_perf_core_equiv": round(capacity, 2) or None,
        "reachable": None, "cpu_busy_pct": None, "spare_perf_core_equiv": None,
        "max_jobs": device.max_jobs,
        "recommended": False,
    }


def _job_prediction(config, plan: RunPlan) -> dict | None:
    """Read the exact learned inputs used by ordinary ``run --auto`` placement."""
    profiles = load_profiles(default_state_root())
    profile_id = profile_project_id(plan.project.project_id)
    profile_key = command_key(plan.command)
    if _import_legacy_job_costs(config):
        profiles = merge_job_costs(
            profiles, profile_id, load_job_costs(plan.project.local_project_root))
    return predict_job(profiles, profile_id, profile_key)


def _candidate_git_state(transport, device, plan: RunPlan) -> dict:
    """Whether this device's checkout of the project agrees with the controller's.

    Motivating hazard: remrun excludes `.git/**`, so it reconciles WORKING FILES and
    never history. That is normally the right call — but it only guarantees agreement
    for paths inside the transfer surface. A device whose checkout is behind can hold
    stale copies of EXCLUDED paths (bulk `data/**`, say) that no reconcile will fix and
    nothing currently warns about. Surfacing the head comparison lets an orchestrator
    refuse to route work to a diverged device.

    Advisory only: any failure returns `status: "unknown"` — never a bare False that
    would read as "in sync". Not a substitute for `remrun git-sync <device> --status`,
    which does the real branch comparison; this is the cheap head check an orchestrator
    can afford per routing decision.
    """
    from .gitsync import _local_git, _remote_git
    rev = ["rev-parse", "--verify", "--quiet", "HEAD"]
    try:
        local_proc = _local_git(plan.project.local_project_root, rev)
        mine = local_proc.stdout.strip() if local_proc.returncode == 0 else ""
    except (OSError, subprocess.SubprocessError) as exc:
        return {"status": "unknown", "detail": f"local git failed: {exc}"}
    try:
        remote_root = transport.remote_project_path(plan.project)
        remote_proc = _remote_git(transport, remote_root, rev)
        theirs = remote_proc.stdout.strip() if remote_proc.exit_code == 0 else ""
    except (TransportError, OSError) as exc:
        return {"status": "unknown", "local": mine or None,
                "detail": f"remote git failed: {exc}"}
    if not mine or not theirs:
        return {"status": "unknown", "local": mine or None, "remote": theirs or None,
                "detail": "one or both checkouts have no resolvable HEAD "
                          "(not a git repo, or an unborn branch)"}
    if mine == theirs:
        return {"status": "same", "local": mine, "remote": theirs}
    return {"status": "diverged", "local": mine, "remote": theirs,
            "detail": "device checkout differs from this one. remrun excludes .git/** and "
                      "reconciles WORKING FILES, so tracked in-surface paths still converge "
                      "— but EXCLUDED paths (bulk data, artifacts) are never reconciled and "
                      "may be stale here. Run `remrun git-sync <device> --status`."}


def cmd_plan(args: argparse.Namespace, reporter: Reporter) -> int:
    config = load_config()
    command = normalize_cmd(args.cmd)
    target_name = "auto" if args.auto else args.target
    plan = make_run_plan(
        cwd=Path.cwd(),
        config=config,
        target_name=target_name,
        command=command,
        scope_name=args.scope,
        json_events=args.json,
        requested_workload=args.workload,
        transfer_mode=args.transfer,
        verify=args.verify,
        outputs=args.output,
        inputs=args.input,
    )
    candidates = None
    target_reason = None
    presence = None
    untransferred = plan.transfer_mode != "safe"
    # Measuring the push needs the target's manifest, a round-trip, so only with --probe.
    push: dict = (
        {"status": "not_applicable",
         "detail": f"--transfer {plan.transfer_mode} reconciles no project tree"}
        if untransferred else
        {"status": "not_measured", "max_files": plan.max_push_files,
         "max_bytes": plan.max_push_bytes, "hint": "add --probe to measure it"}
    )
    if args.probe or args.check_git:
        candidates = []
        presence = load_presence(config)
        selection = _resolve_targets(
            plan, target_name, scheduler_config(config), reporter,
            _job_prediction(config, plan), diagnostics=candidates,
            check_git=args.check_git, emit_events=False, presence=presence)
        if selection:
            plan = replace(plan, target=selection[0][0])
            target_reason = selection[0][3]
            if plan.bootstrap is not None:
                try:
                    bootstrap_transport = selection[0][1]
                    # A commit run brings its own tree; the others use the checkout.
                    bootstrap_remote_root = (
                        None if plan.transfer_mode == "commit"
                        else bootstrap_transport.remote_project_path(plan.project)
                    )
                    bootstrap_runenv = resolve_run_env(
                        device=plan.target,
                        project=plan.project,
                        project_config=plan.project_config,
                    )
                    plan = replace(
                        plan,
                        bootstrap=inspect_bootstrap(
                            bootstrap_transport,
                            device=plan.target,
                            project=plan.project,
                            plan=plan.bootstrap,
                            remote_root=bootstrap_remote_root,
                            runenv=bootstrap_runenv,
                        ),
                    )
                except (OSError, TransportError, ValueError) as exc:
                    plan = replace(
                        plan,
                        bootstrap=replace(
                            plan.bootstrap, status="unsupported", detail=str(exc)
                        ),
                    )
            if not untransferred:
                push = _plan_push_estimate(plan, selection[0][1])
        else:
            target_reason = "unreachable"
            if not untransferred:
                push = {"status": "unavailable", "max_files": plan.max_push_files,
                        "max_bytes": plan.max_push_bytes, "error": "target unreachable"}
    if args.json:
        payload = plan.as_dict()
        if candidates is not None:
            payload["target_reason"] = target_reason
            payload["candidates_probed"] = candidates
            payload["owner_presence"] = presence.as_dict()
        payload["push"] = push
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        reporter.event("project", project_id=plan.project.project_id, relative_cwd=plan.project.relative_cwd)
        if target_reason is None:
            reporter.event("target", name=plan.target.name, kind=plan.target.kind)
        else:
            reporter.event("target", name=plan.target.name, kind=plan.target.kind,
                           reason=target_reason)
        reporter.event("command", argv=plan.command)
        reporter.event("transfer_mode", mode=plan.transfer_mode, **_mode_paths(plan))
        reporter.event("write_scope", name=plan.write_scope or "project",
                       paths=plan.write_scope_paths)
        if plan.workload is not None:
            reporter.event("workload", **plan.workload.as_dict())
        reporter.event("active_surface", excludes=len(plan.excludes), hash_below_bytes=plan.hash_below_bytes)
        if plan.bootstrap is not None:
            reporter.event("bootstrap", **plan.bootstrap.as_dict())
        reporter.event("push_estimate", **{
            k: v for k, v in push.items()
            if k not in {"message", "top_by_files", "top_by_bytes"}
        })
        if push.get("message"):
            reporter.event("push_would_refuse", message=push["message"])
        for entry in (candidates or []):
            reporter.event("candidate_probe", **entry)
        reporter.event("project_config", path=str(plan.project_config_path) if plan.project_config_path else None)
        rec = recommend_offload(
            load_profiles(default_state_root()),
            profile_project_id(plan.project.project_id),
            command_key(plan.command), devices=[d.name for d in plan.candidates],
            bias=float(scheduler_config(config).get("offload_bias", 1.25)))
        if rec.get("recommend") != "unknown":
            # Measured reality wins: a learned local-vs-trip comparison exists.
            reporter.event("offload_recommendation", **rec)
        else:
            # No bench data yet → fall back to this host's static offload posture
            # so `plan <cmd>` is still a self-sufficient "should I offload?" view.
            # A project `[run] offload` overrides the per-host policy. Run
            # `remrun bench <cmd>` to replace this with a measured recommendation.
            host = socket.gethostname()
            policy = offload_policy(config, project_config=plan.project_config)
            thr = offload_threshold(config)
            reporter.event("offload_policy", host=host, policy=policy,
                           basis="no-measurement",
                           hint="run `remrun bench` to measure local-vs-remote",
                           text=_offload_directive(host, policy, thr))
    return EXIT_OK


def _plan_push_estimate(plan: RunPlan, transport) -> dict:
    """What a run's preflight would push to this target now, and whether the push
    guard would refuse it. Read-only; a failure is reported, never guessed."""
    bootstrap_inputs = (
        plan.bootstrap.lock_inputs
        if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed"
        else ()
    )
    prev_local, prev_remote = read_baseline(plan.target.name, plan.project.project_id)
    try:
        size = estimate_push(
            transport=transport,
            local_root=plan.project.local_project_root,
            remote_root=transport.remote_project_path(plan.project),
            excludes=plan.excludes,
            hash_below_bytes=plan.hash_below_bytes,
            prev_local=prev_local,
            prev_remote=prev_remote,
            max_push_files=plan.max_push_files,
            max_push_bytes=plan.max_push_bytes,
            include_paths=bootstrap_inputs,
        )
    except (OSError, TransportError) as exc:
        return {"status": "unavailable", "max_files": plan.max_push_files,
                "max_bytes": plan.max_push_bytes, "error": str(exc)}
    result = {"status": "measured", **size.as_dict()}
    if size.refused:
        result["message"] = size.message()
    return result


def _resolve_targets(plan: RunPlan, target_name: str | None, sched: dict, reporter: Reporter,
                     prediction: dict | None = None, *, diagnostics: list[dict] | None = None,
                     check_git: bool = False, emit_events: bool = True,
                     presence: PresencePolicy | None = None,
                     estimates: TripEstimates | None = None):
    """Probe and rank once for both ``run`` and opt-in, read-only ``plan`` diagnostics.

    Returns ``[(device, transport, probe, reason), ...]``. Diagnostics only record
    observations from this path; they never choose or mutate a target.

    A heavy job (predicted at least ``heavy_job_seconds``, or never measured) avoids a
    device inside an owner presence window whenever another reachable candidate exists;
    such a device stays a last resort, chosen with reason ``presence-fallback``.

    ``estimates`` (a declared run's, from ``estimate_trips``) ranks an automatic run by
    how long the job should take on each device instead of by load: admission probes a
    device's live load itself and grants only what fits. All the devices returned are
    then ones the run may wait on, so one in an owner window is among them only when
    nothing else is reachable or its policy has an owner CPU cap.
    """
    entries: dict[str, dict] = {}
    pred_dur = (prediction or {}).get("dur_s")
    heavy = pred_dur is None or pred_dur >= float(sched.get("heavy_job_seconds", 300))
    now = local_now()
    owner_until: dict[str, str] = {}
    if presence is not None and heavy:
        for device in plan.candidates:
            if estimates is not None and has_owner_cap(device):
                continue  # admission holds a declared run to the device's owner cap
            end = presence.window_end(device.name, now)
            if end is not None:
                owner_until[device.name] = end.isoformat(timespec="minutes")
    if diagnostics is not None:
        for device in plan.candidates:
            entry = _candidate_probe_entry(device, sched)
            entries[device.name] = entry
            diagnostics.append(entry)

    def event(event_name: str, **fields) -> None:
        if emit_events:
            reporter.event(event_name, **fields)

    def record(device, transport, probe, busy) -> None:
        entry = entries.get(device.name)
        if entry is None:
            return
        entry["reachable"] = bool(probe.reachable)
        entry["cpu_busy_pct"] = busy
        cap = device.cpu_capacity(float(sched.get("eff_core_weight", 1.0)))
        if busy is not None and cap:
            entry["spare_perf_core_equiv"] = round(
                cap * (1.0 - min(max(busy, 0.0), 100.0) / 100.0), 2)
        if check_git and probe.reachable:
            entry["git"] = _candidate_git_state(transport, device, plan)

    def probe_failure(device, exc) -> bool:
        entry = entries.get(device.name)
        if entry is None:
            return False
        entry["reachable"] = False
        entry["detail"] = str(exc)
        return True

    # Presence never refuses work: a schedule that is not valid applies no rule, and
    # the event says so (with a repair hint when a routing file is configured).
    if presence is not None and emit_events and heavy and (
            owner_until or presence.status != "valid"):
        reporter.event("owner_presence", **presence.as_dict(), heavy=heavy,
                       predicted_dur_s=pred_dur, evaluated_at=now.isoformat(timespec="minutes"),
                       devices_in_window=owner_until or None)
    for name, until in owner_until.items():
        if name in entries:
            entries[name]["owner_window_until"] = until

    if target_name and target_name != "auto":
        device = plan.target
        try:
            transport = make_transport(device)
            probe = transport.probe()
        except (TransportError, OSError) as exc:
            if not probe_failure(device, exc):
                raise
            return []
        if not probe.reachable:
            record(device, transport, probe, None)
            entries.get(device.name, {})["detail"] = probe.detail
            event("unreachable", target=device.name, detail=probe.detail)
            return []
        busy = None
        if diagnostics is not None:
            try:
                busy = transport.sample_load()
            except (TransportError, OSError) as exc:
                entries[device.name]["detail"] = f"load probe failed: {exc}"
        record(device, transport, probe, busy)
        if device.name in entries:
            entries[device.name]["recommended"] = True
        return [(device, transport, probe, "explicit")]

    prefer_reachable = bool(sched.get("prefer_reachable_primary", True))
    load_balance = bool(sched.get("load_balance", True)) and estimates is None
    candidates = plan.candidates if prefer_reachable else plan.candidates[:1]

    # Job-cost-aware adjustments (advisory; only when a learned profile exists). Every
    # candidate is judged on the largest peak any device reached: one command key
    # groups different inputs, so a small host's own small batches say nothing about
    # the batch being placed.
    pred_rss = (prediction or {}).get("rss_mb")
    if pred_rss:
        frac = float(sched.get("ram_headroom_pct", 80)) / 100.0
        fits = [d for d in candidates
                if d.ram_gb <= 0 or pred_rss <= d.ram_gb * 1024.0 * frac]
        if fits and len(fits) < len(candidates):
            for d in candidates:
                if d not in fits:
                    detail = f"predicted ~{pred_rss}MB > {frac:.0%} of {d.ram_gb}GB"
                    event("candidate_skipped", name=d.name, reason="insufficient_ram",
                          detail=detail)
                    if d.name in entries:
                        entries[d.name]["detail"] = detail
            candidates = fits
        elif not fits:
            event("ram_warning",
                  detail=f"predicted ~{pred_rss}MB exceeds all candidates; using largest-RAM")
            candidates = sorted(candidates, key=lambda d: d.ram_gb, reverse=True)
    if pred_dur is not None and pred_dur < float(sched.get("trivial_job_seconds", 30)):
        if load_balance:
            event("trivial_job", predicted_dur_s=pred_dur,
                  note="skipping load probe/reallocation")
        load_balance = False

    reachable: list = []  # (device, transport, probe, busy used by scheduler)
    for device in candidates:
        try:
            transport = make_transport(device)
            probe = transport.probe()
        except (TransportError, OSError) as exc:
            if not probe_failure(device, exc):
                raise
            continue
        if not probe.reachable:
            record(device, transport, probe, None)
            entries.get(device.name, {})["detail"] = probe.detail
            event("candidate_skipped", name=device.name, reason="unreachable",
                  detail=probe.detail)
            continue
        busy = None
        if load_balance or diagnostics is not None:
            try:
                observed_busy = transport.sample_load()
            except (TransportError, OSError) as exc:
                if diagnostics is None:
                    raise
                entries[device.name]["detail"] = f"load probe failed: {exc}"
                observed_busy = None
            record(device, transport, probe, observed_busy)
            if load_balance:
                busy = observed_busy
        else:
            record(device, transport, probe, None)
        event("candidate", name=device.name, cpu_busy_pct=busy,
              perf_cores=device.perf_cores, eff_cores=device.eff_cores)
        reachable.append((device, transport, probe, busy))

    if not reachable:
        first = plan.candidates[0].name if plan.candidates else "?"
        event("unreachable", target=first, detail="no candidate reachable")
        return []

    # Owner-present devices leave the ranking while any other candidate is reachable.
    clear = [x for x in reachable if x[0].name not in owner_until]
    pool = clear or reachable
    if estimates is not None:
        ranked_all = rank_by_speed([x[0] for x in reachable], estimates.seconds)
        order = [d for d in ranked_all if any(d is x[0] for x in pool)]
        event("placement", order=[d.name for d in order],
              estimated_s={d.name: round(estimates.seconds[d.name]) for d in order
                           if d.name in estimates.seconds} or None if estimates.measured
              else None)
        reason = ("presence-fallback" if not clear
                  else "auto" if order[0] is ranked_all[0] else "presence-avoided")
        found = {x[0].name: x for x in pool}
        return [(d, found[d.name][1], found[d.name][2],
                 reason if d is order[0] or reason == "presence-fallback"
                 else "auto-loadbalance") for d in order]
    ranked = [(d, busy) for (d, _t, _pr, busy) in pool]
    chosen_device, balance_reason = pick_by_load(ranked, sched)
    device, transport, probe, _busy = next(x for x in reachable if x[0] is chosen_device)
    # Presence is named as the reason only when it changed the pick; otherwise the
    # reason is what ranking every reachable candidate would have said.
    unfiltered, reason = (
        pick_by_load([(d, busy) for (d, _t, _pr, busy) in reachable], sched)
        if pool is not reachable else (device, balance_reason)
    )
    if not clear:
        reason = "presence-fallback"
    elif unfiltered is not device:
        reason = "presence-avoided"
    elif reason == "auto" and plan.candidates and device is not plan.candidates[0]:
        reason = "auto-failover"  # preferred candidate was unreachable
    if device.name in entries:
        entries[device.name]["recommended"] = True
    # pick_by_load names the winner; the rest stay in preference order behind it as
    # fallbacks. Their reason is "auto-failover": reaching them means the winner
    # failed for a candidate-local reason. Owner-present devices come last.
    rest = [(d, t, pr, "auto-failover") for (d, t, pr, _b) in clear if d is not device]
    rest += [(d, t, pr, "presence-fallback") for (d, t, pr, _b) in reachable
             if d is not device and d.name in owner_until]
    return [(device, transport, probe, reason), *rest]


def _mode_paths(plan: RunPlan) -> dict[str, list[str]]:
    """The per-mode path lists a plan carries, for events."""
    if plan.transfer_mode == "none":
        return {"verify": list(plan.verify)}
    if plan.transfer_mode == "commit":
        return {"outputs": list(plan.outputs), "inputs": list(plan.inputs)}
    return {}


def _settled_pullback(exc: BaseException) -> dict[str, Any]:
    """What a pullback that stopped part-way had settled, for its summary and event:
    the exact paths it delivered, found already delivered, kept as conflicts, deleted,
    and the one it failed on. Empty when the failure carries no such record."""
    partial = getattr(exc, "partial", None)
    if partial is None:
        return {}
    return {
        "files_pulled_post": len(partial.pulled),
        "files_skipped_identical_post": len(partial.skipped_identical),
        "pullback_settled": {
            "pulled": partial.pulled, "skipped_identical": partial.skipped_identical,
            "conflicts": partial.conflicts, "deleted_local": partial.deleted_local,
            "failed": partial.failed,
        },
    }


def _kept_lease_guidance(run_id: str, plan: RunPlan, tree: object, why: str) -> str:
    """How to end the --output lease a commit run keeps after its command ended.

    It keeps the lease while its outputs are not all in the project: an overlapping run
    would race the undelivered files, and the lease keeps the retained tree that holds
    them from being pruned.
    """
    return (
        f"{why}; its outputs stay in the retained private tree {tree} on "
        f"{plan.target.name}, and this run keeps its --output lease. Copy what you need "
        f"from there, then run `remrun resolve-unknown {run_id} --confirmed-ended` to "
        "release the lease"
    )


def _undelivered_outputs_why(command_exit_code: object, undelivered: list[str]) -> str:
    listed = ", ".join(undelivered[:5]) + (
        f" and {len(undelivered) - 5} more" if len(undelivered) > 5 else ""
    )
    return (
        f"the command ended (exit {command_exit_code}) but {len(undelivered)} path(s) at "
        f"or under --output were not cleanly delivered ({listed}): symlinks or special "
        "files remrun does not return, or output conflicts (a case-fold collision saves "
        "neither copy); the retained private tree still holds them"
    )


def _unknown_completion_guidance(hazard: dict[str, object], *, per_run: bool = False) -> str:
    run_id = str(hazard["run_id"])
    if per_run:
        # An untransferred run fences only itself; nothing was pushed and nothing will be
        # pulled back, so finalizing it changes no project files. A commit run's fence
        # also leases its declared outputs, which resume pulls back.
        outputs = hazard.get("outputs")
        first = (
            f"run `remrun resume {run_id}` on this controller: it reattaches, waits and "
            "finalizes. Only if resume reports the target's durable state is missing or "
            "failed, use"
            if _durable_record_path(run_dir(run_id)).is_file()
            else "use"
        )
        kind, blocks = (
            ("commit run", f"holds its --output lease ({', '.join(map(str, outputs))}) "
                           "but blocks no other run of this project")
            if isinstance(outputs, list) else
            ("untransferred run", "blocks only that run, not other runs of this project")
        )
        return (
            f"completion of {kind} {run_id} is not confirmed; its fence {blocks}. To "
            f"clear it, {first} a read-only process/artifact probe to prove the command "
            f"ended, then run `remrun resolve-unknown {run_id} --confirmed-ended`"
        ) + _abandon_note()
    if _durable_record_path(run_dir(run_id)).is_file():
        # A durable run's target supervisor may still own the job and its result.
        # Resuming finalizes it and pulls outputs back; resolving it as ended would
        # discard that finalization.
        return (
            f"project is blocked by durable run {run_id}, whose completion this controller "
            "has not yet confirmed; do not retry this project. First run "
            f"`remrun resume {run_id}` on this controller: it reattaches, waits, finalizes "
            "and pulls outputs back. Only if resume reports the target's durable state is "
            "missing or failed, use a read-only process/artifact probe to prove the command "
            f"ended, then run `remrun resolve-unknown {run_id} --confirmed-ended`"
        ) + _abandon_note()
    return (
        f"project is blocked by controller-local unknown-completion hazard for run {run_id}; "
        "do not retry this project; use a read-only process/artifact probe to prove the prior "
        "command ended, then run "
        f"`remrun resolve-unknown {run_id} --confirmed-ended`. This legacy-mode hazard does "
        "not fence another controller that uses a different state root"
    ) + _abandon_note()


def _abandon_note() -> str:
    """Says that nobody needs to settle a fence: remrun settles it once it expires."""
    days = load_retention(load_config()).abandon_unresolved_days
    return (
        f". Nothing needs deciding: once {days} days have passed since the run's fence was "
        f"written, or {2 * days} days if it is durable ({4 * days} while its target's job "
        "registry cannot be read), remrun abandons it by itself and delivers nothing, unless "
        "its job is seen running. Until then `remrun resume` finalizes a "
        "durable run and delivers its result, and the steps above settle any run sooner"
    )


def _report_unknown_completion_hazard(
    project_id: str,
    reporter: Reporter,
    *,
    wait_for_live_owner: bool = False,
) -> dict[str, object] | None:
    """Report and return a hazard that blocks this project, once one that has expired
    is settled (``_settle_fence``).

    With ``wait_for_live_owner``, a hazard owned by a run that still holds this
    project's lock with a running pid is the in-progress run's own fence: the
    caller waits on the lock and re-checks the hazard after acquiring it.
    """
    hazard = read_unknown_completion_hazard(project_id)
    if hazard is not None and _settled_away(hazard, per_run=False, reporter=reporter):
        hazard = read_unknown_completion_hazard(project_id)
    if hazard is None:
        return None
    if wait_for_live_owner and hazard["run_id"] in ProjectLock(
        project_id, "", scope=None
    ).live_holder_run_ids():
        return None
    reporter.event(
        "unknown_completion_hazard",
        project_id=project_id,
        target=hazard["target"],
        run_id=hazard["run_id"],
        created_at=hazard["created_at"],
        guidance=_unknown_completion_guidance(hazard),
    )
    return hazard


def _local_verify_digests(plan: RunPlan) -> dict[str, str]:
    """SHA-256 of each ``--verify`` file in this controller's tree, taken once per run."""
    digests: dict[str, str] = {}
    for rel in plan.verify:
        path = plan.project.local_project_root.joinpath(*rel.split("/"))
        if not path.is_file():
            raise ValueError(f"--verify {rel}: no such file in this project")
        digests[rel] = sha256_file(path)
    return digests


def _verify_untransferred_target(
    transport, plan: RunPlan, remote_root: str, remote_cwd: str, local: dict[str, str],
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """Check an untransferred run's target before dispatch, writing nothing.

    Returns ``(verified, conflicts)``. The checkout, including the run's working
    directory, must already exist, and every ``--verify`` file must hash the same as the
    local copy. A digest the target cannot produce refuses too: equality is proved,
    never assumed.
    """
    if not transport.remote_path_exists(remote_cwd):
        return [], [{
            "path": plan.project.relative_cwd or ".",
            "state": "target-checkout-missing",
            "reason": f"{remote_cwd} does not exist on {plan.target.name}; --transfer none "
                      "runs only in the target's existing checkout",
        }]
    verified: list[dict[str, str]] = []
    conflicts: list[dict[str, str]] = []
    for rel, mine in local.items():
        try:
            theirs = transport.hash_file(transport.remote_join(remote_root, rel))
        except (TransportError, NotImplementedError, OSError, ValueError) as exc:
            conflicts.append({"path": rel, "state": "verify-unavailable",
                              "reason": f"target hash failed: {type(exc).__name__}: {exc}"})
            continue
        digest = theirs.strip().lower() if isinstance(theirs, str) else ""
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            conflicts.append({"path": rel, "state": "verify-unavailable",
                              "reason": "target returned no valid SHA-256"})
        elif digest != mine:
            conflicts.append({"path": rel, "state": "verify-mismatch",
                              "reason": f"local sha256 {mine}, target sha256 {digest}"})
        else:
            verified.append({"path": rel, "sha256": mine})
    return verified, conflicts


def _refuse_candidate(
    *,
    reporter: Reporter,
    plan: RunPlan,
    run_id: str,
    summary_path: Path,
    started_at: str,
    phase: str,
    conflicts: list[dict[str, str]],
    verified: list[dict[str, str]],
    retryable: bool = True,
) -> NoReturn:
    """Record why a run cannot start on this candidate, then skip it.

    Nothing was written to either tree and no fence exists yet, so ``--auto`` may try
    the next candidate, unless ``retryable`` is false (the refusal holds on every
    target).
    """
    cdir = conflict_dir(run_id)
    write_json(cdir / "conflicts.json", {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "conflicts": conflicts,
    })
    for item in conflicts:
        reporter.event("conflict", **item)
    reporter.event("action", value="not running command")
    reporter.event("conflict_state", path=str(cdir))
    write_json(summary_path, {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "started_at": started_at,
        "ended_at": utc_now_iso(),
        "exit_code": EXIT_CONFLICT,
        "phase": phase,
        "completion_state": "not_started",
        "command_started": False,
        "terminal": True,
        "conflicts": len(conflicts),
        "conflict_state": str(cdir),
        **({"verify": verified} if plan.transfer_mode == "none" else {}),
        "plan": plan.as_dict(),
    })
    first = conflicts[0]
    raise _PreflightConflict(
        exit_code=EXIT_CONFLICT,
        conflict_dir=cdir,
        detail=f"{len(conflicts)} refused path(s); first: {first['path']} ({first['state']})",
        retryable=retryable,
    )


def _publish_completion_fence(
    *,
    reporter: Reporter,
    plan: RunPlan,
    run_id: str,
    summary_path: Path,
    started_at: str,
    verified: list[dict[str, str]],
) -> dict[str, object]:
    """Write the fence that marks this run's completion unknown, just before dispatch.

    An ordinary run holds the project lock, so it writes the project-wide fence. An
    untransferred run takes no project lock: it checks for an ordinary run on its
    target and publishes its own fence in one step under the lock table's guard, which
    every project-lock acquisition also holds. Both orders are then safe. Lock first:
    the check below sees the holder and refuses this candidate. Fence first: the
    ordinary run takes its lock afterwards, and its per-run-fence check, made while it
    holds that lock, sees this fence and refuses. An ordinary durable run that detached
    wrote its project-wide fence before it released its lock, so the fence read below,
    which follows the lock read, sees it.
    """
    project_id = plan.project.project_id
    if plan.transfer_mode == "safe":
        return write_unknown_completion_hazard(
            project_id, plan.target.name, run_id, controller=controller_label())
    table = ProjectLock(project_id, plan.target.name)
    if plan.transfer_mode == "commit":
        # A commit run never touches the target's checkout, so an ordinary run working
        # there is no obstacle. Its fence is its lease on the declared outputs: checked
        # against every other live commit run of the project and taken in one step under
        # the guard. An overlap holds on every target, so it is not candidate-local.
        with table.guarded():
            leased = lease_conflicts(project_id, plan.outputs)
            if not leased and read_unknown_completion_hazard(project_id) is None:
                return write_unknown_completion_hazard(
                    project_id, plan.target.name, run_id, per_run=True,
                    outputs=plan.outputs, controller=controller_label(),
                )
        if leased:
            _refuse_candidate(
                reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
                started_at=started_at, phase="dispatch", verified=verified,
                conflicts=leased, retryable=False,
            )
        hazard = _report_unknown_completion_hazard(project_id, reporter)
        raise UnknownCompletionHazardError(
            _unknown_completion_guidance(hazard) if hazard is not None
            else "an ordinary run's completion fence changed while this run was starting"
        )
    with table.guarded():
        busy = table.busy_on_target()
        if not busy and read_unknown_completion_hazard(project_id) is None:
            return write_unknown_completion_hazard(
                project_id, plan.target.name, run_id, per_run=True,
                controller=controller_label(),
            )
    if busy:
        _refuse_candidate(
            reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
            started_at=started_at, phase="dispatch", verified=verified,
            conflicts=[{
                "path": plan.project.relative_cwd or ".",
                "state": "target-busy-ordinary",
                "reason": (
                    f"an ordinary run of this project may be reconciling or running in "
                    f"{plan.target.name}'s checkout ({busy[0]}); wait for it or choose "
                    "another target"
                ),
            }],
        )
    # An ordinary run's fence appeared after this run's admission check; it blocks
    # every target, so this is not a candidate-local refusal.
    hazard = _report_unknown_completion_hazard(project_id, reporter)
    raise UnknownCompletionHazardError(
        _unknown_completion_guidance(hazard) if hazard is not None
        else "an ordinary run's completion fence changed while this run was starting"
    )


def _stage_workload_context(
    *,
    plan: RunPlan,
    transport,
    policy: ResourcePolicy,
    run_id: str,
    rdir: Path,
    reporter: Reporter,
) -> _WorkloadRuntime:
    """Capture and stage one selected workload's non-project launch context."""
    workload = plan.workload
    if workload is None:  # pragma: no cover - caller guards the inactive path
        raise AssertionError("workload context requested without a selected workload")

    if isinstance(policy, MissingResourcePolicy):
        snapshot = unavailable_snapshot(
            "unavailable",
            "device resource_policy is missing; live probe was not attempted",
        )
    else:
        snapshot = probe_target_resources(
            transport,
            plan.target,
            timeout_sec=policy.probe_timeout_sec,
        )
    captured_at = utc_now_iso()
    resources = build_resource_envelope(
        snapshot=snapshot,
        policy=policy,
        device=plan.target,
        captured_at=captured_at,
    )
    reporter.event(
        "resource_envelope",
        workload=workload.name,
        status=resources["status"],
        probe_status=resources["probe_status"],
        cpu_status=resources["offered"]["cpu"]["status"],
        ram_status=resources["offered"]["ram"]["status"],
    )

    if workload.require_envelope and not envelope_meets_required_minimum(resources):
        raise _WorkloadAdmissionError(
            "selected workload requires a usable resource envelope, but the chosen "
            f"target reported {resources['status']!r}"
        )
    remote_context_path: str | None = None
    remote_receipt_path: str | None = None
    try:
        if not plan.target.state_root.strip():
            raise ResourceContextError(
                f"device {plan.target.name} has no state_root for workload context"
            )
        state_root = transport.expand_remote(plan.target.state_root)
        if not state_root:
            raise ResourceContextError(
                f"device {plan.target.name} state_root resolved to an empty path"
            )
        remote_run_dir = transport.native_join(state_root, "runs", run_id)
        remote_context_path = transport.native_join(
            remote_run_dir, "run-context.v1.json"
        )
        remote_receipt_path = transport.native_join(
            remote_run_dir, "workload-receipt.v1.json"
        )
        context = build_run_context(
            run_id=run_id,
            created_at=utc_now_iso(),
            workload=workload,
            receipt_path=remote_receipt_path,
            resources=resources,
        )
        # Keep the controller copy under a distinct name: LocalSim may map target
        # state to this same run directory, and source==destination is not atomic.
        local_context = rdir / "run-context.controller.v1.json"
        write_bounded_json(local_context, context)
        transport.ensure_remote_dir(remote_run_dir)
        transport.push_file(local_context, remote_context_path)
    except (OSError, ResourceContextError, TransportError, ValueError) as exc:
        detail = f"{type(exc).__name__}: {exc}"
        reporter.event(
            "workload_context",
            workload=workload.name,
            staged=False,
            detail=detail,
        )
        if workload.require_envelope or workload.require_receipt:
            raise _WorkloadAdmissionError(
                "selected workload requires a staged run context: " + detail
            ) from exc
        return _WorkloadRuntime(
            resources=resources,
            remote_context_path=remote_context_path,
            remote_receipt_path=remote_receipt_path,
            context_staged=False,
            staging_error=detail,
        )

    reporter.event(
        "workload_context",
        workload=workload.name,
        staged=True,
        path=remote_context_path,
    )
    return _WorkloadRuntime(
        resources=resources,
        remote_context_path=remote_context_path,
        remote_receipt_path=remote_receipt_path,
        context_staged=True,
    )


def _collect_workload_receipt(
    *,
    plan: RunPlan,
    transport,
    runtime: _WorkloadRuntime,
    run_id: str,
    rdir: Path,
    reporter: Reporter,
) -> ReceiptValidation | None:
    """Collect and validate bounded adapter evidence after pullback."""
    workload = plan.workload
    if workload is None or not runtime.context_staged:
        return None
    receipt_path = runtime.remote_receipt_path
    if receipt_path is None:  # pragma: no cover - staged runtime invariant
        return ReceiptValidation("missing", detail="receipt path was not staged")
    try:
        raw = transport.read_small_file(
            receipt_path,
            MAX_RESOURCE_DOCUMENT_BYTES,
        )
    except TransportError as exc:
        detail = str(exc)
        status = "missing" if "small file missing:" in detail else "malformed"
        validation = ReceiptValidation(status, detail=detail)
    else:
        # Distinct from the target filename for LocalSim, whose target state root
        # may intentionally be the controller state root in production-path tests.
        local_receipt = rdir / "workload-receipt.controller.v1.json"
        try:
            local_receipt.write_bytes(raw)
        except OSError as exc:
            # Validation is over the transferred bytes; a controller-journal write
            # failure is evidence loss, so fail the receipt rather than claiming it.
            validation = ReceiptValidation(
                "malformed",
                detail=f"controller receipt write failed: {type(exc).__name__}: {exc}",
            )
        else:
            validation = validate_workload_receipt_bytes(
                raw,
                run_id=run_id,
                workload=workload,
            )
    reporter.event(
        "workload_receipt",
        workload=workload.name,
        status=validation.status,
        detail=validation.detail or None,
    )
    return validation


def _cleanup_workload_files(
    *,
    transport,
    runtime: _WorkloadRuntime,
    reporter: Reporter,
) -> dict[str, str]:
    """Best-effort exact-file cleanup; never remove an entire target run tree."""
    cleanup: dict[str, str] = {}
    for name, path in (
        ("context", runtime.remote_context_path),
        ("receipt", runtime.remote_receipt_path),
    ):
        if path is None:
            cleanup[name] = "not_staged"
            continue
        try:
            transport.delete_remote(path)
        except (OSError, TransportError) as exc:
            cleanup[name] = f"failed: {type(exc).__name__}: {exc}"
        else:
            cleanup[name] = "deleted"
    reporter.event("workload_cleanup", **cleanup)
    return cleanup


def _workload_observation_from_run(
    *,
    project_id: str,
    command: list[str],
    device: str,
    workload: WorkloadSpec,
    receipt: ReceiptValidation | None,
    telemetry: dict | None,
    trip_s: float,
    updated: str,
) -> tuple[WorkloadObservation | None, str]:
    """Build one setting-specific observation from already-admitted run evidence.

    Command/pullback admission is intentionally owned by the caller.  This helper
    validates only the generic receipt, work count, and normalized telemetry
    semantics.  Unknown metrics are never converted to plausible zeroes.
    """
    if receipt is None or not receipt.valid or not isinstance(receipt.data, dict):
        return None, "receipt is missing or invalid"
    data = receipt.data
    if data.get("status") == "blocked":
        return None, "adapter reported blocked"
    if not math.isfinite(trip_s) or trip_s <= 0:
        return None, "trip duration is not positive"

    work = data.get("work")
    count = work.get("count") if isinstance(work, dict) else None
    if (
        isinstance(count, bool)
        or not isinstance(count, (int, float))
        or not math.isfinite(count)
        or count <= 0
    ):
        return None, "receipt work count is not positive"

    if (
        not isinstance(telemetry, dict)
        or telemetry.get("schema") != 1
        or isinstance(telemetry.get("schema"), bool)
    ):
        return None, "detailed telemetry is unavailable"
    command_wall_s = telemetry.get("wall_sec")
    if (
        isinstance(command_wall_s, bool)
        or not isinstance(command_wall_s, (int, float))
        or not math.isfinite(command_wall_s)
        or command_wall_s <= 0
    ):
        return None, "target-measured command duration is not positive"
    if telemetry.get("process_tree_drained") is not True:
        return None, "process tree was not proven drained"
    memory = telemetry.get("memory")
    cpu = telemetry.get("cpu")
    gpu = telemetry.get("gpu")
    if not all(isinstance(section, dict) for section in (memory, cpu, gpu)):
        return None, "detailed telemetry sections are malformed"

    memory_metric = memory.get("metric")
    memory_coverage = memory.get("coverage")
    memory_peak = memory.get("peak_bytes")
    if (
        memory_metric not in {"rss_sum_sampled", "job_memory_peak"}
        or not isinstance(memory_coverage, str)
        or memory_coverage
        not in {"short_lived_sampled", "known_tree_drained", "job_object_drained"}
        or isinstance(memory_peak, bool)
        or not isinstance(memory_peak, (int, float))
        or not math.isfinite(memory_peak)
        or memory_peak < 0
    ):
        return None, "memory telemetry is not setting-comparable"

    cpu_coverage = cpu.get("coverage")
    cpu_sec = cpu.get("cpu_sec")
    avg_cpu_pct = cpu.get("avg_cpu_pct")
    if (
        not isinstance(cpu_coverage, str)
        or cpu_coverage
        not in {
            "wait4_known_tree_drained_detached_possible",
            "job_object_drained",
        }
        or any(
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value < 0
            for value in (cpu_sec, avg_cpu_pct)
        )
    ):
        return None, "CPU telemetry is not setting-comparable"

    gpu_scope = gpu.get("scope")
    gpu_status = gpu.get("status")
    if (
        gpu_scope != "whole_device"
        or gpu_status not in {"measured", "partial", "unavailable", "not_applicable"}
    ):
        return None, "GPU telemetry labels are malformed"
    for key in (
        "max_util_pct",
        "min_vram_free_bytes",
        "unified_memory_min_available_bytes",
    ):
        value = gpu.get(key)
        if value is not None and (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value < 0
        ):
            return None, f"GPU telemetry {key} is malformed"
    if (
        isinstance(gpu.get("max_util_pct"), (int, float))
        and not isinstance(gpu.get("max_util_pct"), bool)
        and gpu["max_util_pct"] > 100
    ):
        return None, "GPU telemetry max_util_pct is malformed"
    if gpu_status in {"unavailable", "not_applicable"} and any(
        gpu.get(key) is not None
        for key in ("max_util_pct", "min_vram_free_bytes")
    ):
        return None, "unavailable GPU telemetry carries plausible values"

    return (
        WorkloadObservation(
            project_id=project_id,
            command_key=command_key(command),
            device=device,
            workload_name=workload.name,
            adapter_version=workload.adapter_version,
            setting_fingerprint=data["setting_fingerprint"],
            receipt_status=data["status"],
            work_unit=workload.work_unit,
            evaluation=data["evaluation"],
            updated=updated,
            setting=data["setting"],
            constraints=data["constraints"],
            exec_s=float(command_wall_s),
            trip_s=trip_s,
            throughput=float(count) / float(command_wall_s),
            memory={
                "peak_bytes": memory_peak,
                "metric": memory_metric,
                "coverage": memory_coverage,
            },
            cpu={
                "cpu_sec": cpu_sec,
                "avg_cpu_pct": avg_cpu_pct,
                "coverage": cpu_coverage,
            },
            gpu={
                "scope": gpu_scope,
                "max_util_pct": gpu.get("max_util_pct"),
                "min_vram_free_bytes": gpu.get("min_vram_free_bytes"),
                "unified_memory_min_available_bytes": gpu.get(
                    "unified_memory_min_available_bytes"
                ),
                "status": gpu_status,
            },
        ),
        "",
    )


def cmd_bootstrap(args: argparse.Namespace, reporter: Reporter) -> int:
    """Set a target's declared environment up from HEAD's lock inputs, with no command.

    A commit run that stops after setup: readiness is read from the target's state
    root, and when setup is needed it runs in a private tree of HEAD under the
    target's bootstrap lock; the tree is then removed.
    """
    return cmd_run(argparse.Namespace(
        target=args.target, auto=False, cmd=[], json=args.json, transfer="commit",
        output=[], input=[], dry_run=False, no_pullback=False, no_telemetry=False,
        workload=None, suppress_default_workload=True, setup_only=True,
    ), reporter)


def cmd_run(args: argparse.Namespace, reporter: Reporter) -> int:
    fields = _declared_admission(args)
    with ExitStack() as handlers:
        if fields is not None and threading.current_thread() is threading.main_thread():
            from .admission import DeclaredRunInterrupt

            interrupt = DeclaredRunInterrupt()
            for sig in (signal.SIGTERM, getattr(signal, "SIGHUP", None), signal.SIGINT):
                if sig is None:
                    continue
                previous = signal.getsignal(sig)
                if sig != signal.SIGINT or previous is signal.default_int_handler:
                    handlers.callback(signal.signal, sig, previous)
                    signal.signal(sig, interrupt)
        refused: set[str] = set()
        while True:
            held: dict = {}
            try:
                code = _cmd_run(args, reporter, held, fields, refused)
            finally:
                if "admission" in held:
                    release = partial(_release_admission, held["admission"], held["project_id"],
                                      sorted(held["run_ids"]), reporter, held["config"],
                                      target=held["target"])
                    try:
                        release()
                    except KeyboardInterrupt:
                        # A signal during release can lose its reply as well.
                        release()
                        raise
            if "refused_by" not in held:
                return code
            # The device that granted a turn could not take the run, and nothing was
            # started there. With its grant returned, wait for a turn on the others.
            refused.add(held["refused_by"])


def _command_end_proven(code: object, started: object, guard: object) -> bool:
    """Whether a result proves the command is not running.

    A guarded result proves it only by refusing before the command started, or by
    reporting the started command's exit code and a completed process-tree cleanup.
    """
    if guard is None:
        return type(code) is int or started is False
    if not isinstance(guard, dict):
        return False
    if _guard_command_start_evidence(guard) is False:
        return True
    return guard.get("cleanup_complete") is True and type(guard.get("command_exit_code")) is int


def _checkpoint_unknown_result(result: ExecResult, summary_path: Path, reporter: Reporter) -> bool:
    if _command_end_proven(result.exit_code, True, result.memory_guard):
        return False
    _record_unknown_completion(read_json(summary_path), summary_path, reporter, result.memory_guard)
    return True


def _record_unknown_completion(
    summary: dict, summary_path: Path, reporter: Reporter, guard: object,
) -> None:
    summary.update(completion_state="unknown", terminal=True, ended_at=utc_now_iso(),
                   error="target result could not confirm command completion", memory_guard=guard)
    if isinstance(guard, dict):
        summary["command_started"] = guard.get("command_started")
    write_json(summary_path, summary)
    reporter.event("completion_unknown", run_id=summary["run_id"], reason=summary["error"],
                   guidance=summary.get("guidance"))


def _possibly_running(
    project_id: str, run_ids: list[str], admission: dict, *, confirmed_ended: bool = False,
) -> str | None:
    """The first run whose command remrun cannot prove has stopped, else None.

    An unknown-completion fence naming the run, or a summary left ``unknown`` or
    ``detached``, means the command may still be running; so does anything unreadable.
    ``confirmed_ended`` trusts an operator's `resolve-unknown --confirmed-ended` over the
    summary. A commit output lease outlives the command it fenced.
    """
    for run_id in run_ids:
        try:
            project_fence = read_unknown_completion_hazard(project_id) or {}
            if project_fence.get("run_id") == run_id:
                return run_id
            fence = read_unknown_completion_hazard(project_id, run_id=run_id)
            summary = None if confirmed_ended else read_json(run_dir(run_id) / "summary.json")
            if isinstance(summary, dict) and summary.get("completion_state") in {
                "command_complete", "finalization_complete", "complete", "finalization_failed",
            } and not _command_end_proven(summary.get("command_exit_code"),
                                          summary.get("command_started"), summary.get("memory_guard")):
                # Older finalizers could checkpoint a guard stop with surviving processes.
                return run_id
            if fence is not None:
                # Only an output lease with this command's own completion checkpoint
                # may stand after its compute grant goes back to the queue.
                plan = summary.get("plan") if isinstance(summary, dict) else None
                if not (isinstance(plan, dict) and plan.get("transfer_mode") == "commit"
                        and plan.get("admission") == admission and "outputs" in fence
                        and plan.get("outputs") == fence["outputs"]
                        and plan.get("target", {}).get("name") == fence["target"]
                        and plan.get("project", {}).get("project_id") == project_id
                        and summary.get("run_id") == run_id
                        and summary.get("completion_state") in {
                            "command_complete", "complete", "finalization_failed",
                            "finalization_complete"}):
                    return run_id
        except (UnknownCompletionHazardError, OSError, ValueError):
            return run_id
        if summary is not None and (
            not isinstance(summary, dict)
            or summary.get("completion_state") in {"unknown", "detached"}
        ):
            return run_id
    return None


def _release_admission(
    admission: dict,
    project_id: str,
    run_ids: list[str],
    reporter: Reporter,
    config=None,  # noqa: ANN001
    *,
    confirmed_ended: bool = False,
    target: str,
) -> None:
    """Release a run's grant unless its command may still run; never raise."""
    request_id = admission.get("request_id")
    try:
        running = _possibly_running(project_id, run_ids, admission, confirmed_ended=confirmed_ended)
        if running is not None:
            reporter.event(
                "admission_held", request_id=request_id, run_id=running,
                note=f"the grant is released when `remrun resume {running}` finalizes the run "
                     f"or `remrun resolve-unknown {running} --confirmed-ended` records its end",
            )
            return
        from .admission import AdmissionClient

        client = AdmissionClient(config or load_config(), admission.get("coordinator"))
        # A declared run selects exactly one candidate. Before it has a run id,
        # only its launcher can release. Afterwards, cancel and recovery can race it.
        if run_ids:
            run_id, = run_ids
            receipt = run_dir(run_id) / "admission-released.json"
            lock = _cancel_lock(project_id, target, run_id, reporter)
            lock.acquire(wait_seconds=DURABLE_CANCEL_PENDING_SECONDS)
            try:
                if receipt.exists():
                    if read_json(receipt) != admission:
                        raise ValueError(f"release receipt does not match the grant at {receipt}")
                    return
                client.release(str(request_id))
                write_json(receipt, admission)
            finally:
                lock.release()
        else:
            client.release(str(request_id))
    except Exception as exc:  # noqa: BLE001 - never mask the run's own outcome
        reporter.event(
            "admission_release_failed", request_id=request_id, message=str(exc),
            guidance=f"once the run is known to have ended, `remrun admit release {request_id}`",
        )
        return
    reporter.event("admission_released", request_id=request_id)


def _release_after_recovery(
    plan: RunPlan, run_id: str, reporter: Reporter, config,  # noqa: ANN001
) -> None:
    """Release a recovered run's grant, but only on affirmative evidence that it ended.

    Callers have already validated the saved run and own its finalization. The summary
    must still be terminal and record that the command completed or never started; a
    missing, unreadable or nonterminal summary keeps it held on this recovery path.
    A nonterminal ``not_started`` receipt belongs to an owner that may still launch.
    """
    if plan.admission is None:
        return
    try:
        summary = read_json(run_dir(run_id) / "summary.json")
    except (OSError, ValueError):
        summary = None
    if not (isinstance(summary, dict) and summary.get("terminal") is True
            and summary.get("completion_state") in {
                "complete", "not_started", "finalization_failed"}):
        reporter.event(
            "admission_held", request_id=plan.admission.get("request_id"), run_id=run_id,
            note="the run's summary does not yet show that its command ended",
        )
        return
    _release_admission(plan.admission, plan.project.project_id, [run_id], reporter, config,
                       target=plan.target.name)


def _release_confirmed_ended(run_id: str, target: str, reporter: Reporter) -> None:
    """After `resolve-unknown --confirmed-ended`: release the grant the run recorded, or,
    when its records are gone, the one this controller's holder records name for it."""
    rdir = run_dir(run_id)
    try:
        record = read_json(_durable_record_path(rdir)) or read_json(rdir / "summary.json")
    except (OSError, ValueError):
        record = None
    plan_doc = record.get("plan") if isinstance(record, dict) else None
    admission = plan_doc.get("admission") if isinstance(plan_doc, dict) else None
    project = plan_doc.get("project") if isinstance(plan_doc, dict) else None
    if plan_doc is not None and not (isinstance(admission, dict) and isinstance(project, dict)):
        return
    try:
        config = load_config()
        if plan_doc is None:
            _end_orphaned_grants(reporter, config)
            return
    except Exception as exc:  # noqa: BLE001
        reporter.event("admission_release_failed", request_id=(admission or {}).get("request_id"),
                       message=str(exc))
        return
    _release_admission(admission, str(project.get("project_id")), [run_id], reporter, config,
                       confirmed_ended=True, target=target)


def _owning_locks(
    project_id: str, mode: str, run_id: str, target: str, reporter: Reporter,
    settling: dict[str, Any] | None = None,
) -> list[ProjectLock]:
    """The locks that own a run while it is settled: the whole project lock for an
    ordinary run (which may reclaim the dead holders of exactly ``settling``), else both
    of the run's own locks, the commit one and the untransferred one, which ``_run_lock``
    takes for ``run``, ``resume`` and ``cancel``. Which of those the run took follows from
    its fence's ``outputs``, which an edited fence can misstate, so both are taken. Each
    holder records that it is ``SETTLING`` the run, which it never finalizes."""
    if mode == "safe":
        return [ProjectLock(project_id, target, run_id=run_id, report=reporter.event,
                            settling=settling, purpose=SETTLING)]
    return [ProjectLock(run_lock_key(project_id, kind, run_id), target, run_id=run_id,
                        report=reporter.event, purpose=SETTLING)
            for kind in ("commit", "none")]


def _acquire_all(locks: list[ProjectLock]) -> list[ProjectLock]:
    """Take every lock, without waiting, or none: a failure releases those taken."""
    held: list[ProjectLock] = []
    try:
        for lock in locks:
            held.append(lock.acquire())
    except BaseException:
        _release_all(held)
        raise
    return held


def _release_all(held: list[ProjectLock]) -> None:
    for lock in reversed(held):
        lock.release()


# What a lock taken by ``_owning_locks`` records as its purpose.
SETTLING = "settle"


def _finalizer_holds(plan: RunPlan, run_id: str, reporter: Reporter) -> bool:
    """Whether a live process that will finalize the run holds its lock: the `run` that
    launched it, a `resume` or another `cancel`. A process settling it never finalizes
    it, so `cancel` refuses meanwhile rather than stop the job and leave its fence and
    outputs behind."""
    purposes = _run_lock(plan, run_id, reporter).live_holder_purposes(run_id)
    if SETTLING in purposes:
        raise LockError(
            f"run {run_id} is busy: another remrun process is settling it right now, so "
            f"nothing was stopped; try `remrun cancel {run_id}` again shortly"
        )
    return bool(purposes)


def _present(path: Path) -> bool:
    """Whether ``path`` exists; only a file that provably does not is absent."""
    try:
        path.stat()
    except FileNotFoundError:
        return False
    return True


def _settle_records(
    run_id: str, project_id: str, target: str,
) -> tuple[dict | None, dict | None, str | None]:
    """``(summary, grant, problem)`` for a run about to be settled.

    The summary (None only when the file is missing) and the durable record must parse
    as documents of this run, and anything they say about its project, target, plan or
    admission grant must match the fence. The run's journal folder must be where the
    journal keeps it, not reached through a link. ``problem`` says what does not;
    settling then changes nothing.
    """
    rdir = run_dir(run_id)
    # The state root itself may be a link; the journal folder and ``runs`` may not, or
    # settling would read and write wherever the link leads.
    where = rdir.resolve()
    if where != default_state_root().resolve() / "runs" / rdir.name:
        return None, None, f"its journal folder {rdir} is a link, or lies under one, to {where}"
    docs: list[tuple[str, dict]] = []
    summary = None
    for name, path in (("summary", rdir / "summary.json"),
                       ("durable record", _durable_record_path(rdir))):
        try:
            if not _present(path):
                continue
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None, None, f"its {name} at {path} is unreadable"
        if not isinstance(doc, dict) or doc.get("run_id") != run_id:
            return None, None, f"its {name} at {path} is not a record of this run"
        docs.append((name, doc))
        if name == "summary":
            summary = doc
    grant = None
    for name, doc in docs:
        for key, want in (("project_id", project_id), ("target", target)):
            if key in doc and doc[key] != want:
                return None, None, f"its {name} names {key} {doc[key]!r}, not {want!r}"
        if "plan" not in doc:
            continue
        plan_doc = doc["plan"]
        project = plan_doc.get("project") if isinstance(plan_doc, dict) else None
        plan_target = plan_doc.get("target") if isinstance(plan_doc, dict) else None
        if not (isinstance(project, dict) and project.get("project_id") == project_id
                and isinstance(plan_target, dict) and plan_target.get("name") == target):
            return None, None, f"its {name} carries a plan for another project or target"
        admission = plan_doc.get("admission")
        if admission is None:
            continue
        if not (isinstance(admission, dict) and isinstance(admission.get("request_id"), str)
                and admission["request_id"]
                and isinstance(admission.get("coordinator"), (str, type(None)))):
            return None, None, f"its {name} carries a malformed admission grant"
        if grant is not None and grant != admission:
            return None, None, "its summary and durable record name different grants"
        grant = admission
    return summary, grant, None


def _grant_released(run_id: str, grant: dict) -> bool:
    try:
        return read_json(run_dir(run_id) / "admission-released.json") == grant
    except (OSError, ValueError):
        return False


# How a settled run's end was established: its controller is provably gone (a run that
# is not durable); it was assumed once a durable run stayed unresolved for twice
# [logging] abandon_unresolved_after_days and its target's registry showed it not
# running, or for four times that while the registry could not be read; or an operator
# confirmed it afterwards.
CONTROLLER_GONE, ASSUMED_END, CONFIRMED_END = "controller gone", "assumed after 2x", "confirmed"
REGISTRY_UNAVAILABLE_END = "assumed after 4x, registry unavailable"


def _grant_is_local(grant: dict, config) -> bool:  # noqa: ANN001
    """Whether releasing ``grant`` needs no other device: it is on this controller's own
    ledger, or its coordinator is this device."""
    coordinator = grant.get("coordinator")
    here = local_device(config)
    return not coordinator or (here is not None and here.name == coordinator)


def _registry_answer(
    run_id: str, project_id: str, target: str, controller: str | None,
    config,  # noqa: ANN001
    *, ask: bool, durable: bool, payloads: dict[str, object] | None = None,
) -> str | None:
    """What ``target``'s job registry says about the run's command: ``running`` (an
    exact RUNNING row), ``absent`` (the registry was read in full and has no row for it)
    or ``unknown`` (it could not be read, or only in part, or cannot tell whether this
    job is running). None when ``ask`` is false and there is a target to ask.

    A ``partial`` answer that lists no errors was read in full: some rows' own state or
    usage is unclear, and those rows are listed. Another job's unclear row, which can
    stand until its target restarts, says nothing about this run.

    A durable run's target is always asked, since launching a durable run registers its
    job whether or not the target observes runs; a durable run on a target no longer
    configured is ``unknown``. A run that is not durable registers only on a target that
    observes its jobs (``observe_jobs``); any other has nothing to say about it.

    ``controller`` is the label the job registered under, as its durable record or
    fence saved it at launch, so renaming this controller since cannot hide the job.
    A fence written before remrun saved that label gives None, and a row naming the
    run from any controller then counts. That is the conservative choice: a run id
    carries its start time, target, project and a random suffix, so such a row is
    this run's job registered under an earlier label, and counting it only keeps a
    fence; it never clears one.

    ``payloads`` keeps each target's answer for a caller asking about several runs.
    """
    device = config.devices.get(target)
    if not durable and (device is None or not job_observation_enabled(device)):
        return "absent"
    if device is None:
        return "unknown"
    if not ask:
        return None
    payload = (payloads or {}).get(target)
    if payload is None:
        try:
            payload = make_transport(device).query_observed_jobs(
                sample_interval=0.05, timeout=30.0)
        except (TransportError, OSError, ValueError):
            payload = {}
        if payloads is not None:
            payloads[target] = payload
    jobs = payload.get("jobs") if isinstance(payload, dict) else None
    # The identity the run registered under, encoded as the registry records it: a
    # raw name such as ``worker one`` is stored as ``worker_one``. Only these fields
    # are compared, so the command is a placeholder.
    mine = JobObservation.for_command(
        job_id=run_id, project=project_id, target=target, phase="command", command=["-"],
        source_controller=controller,
    ).payload()
    keys = ("job_id", "project", "target") + (
        ("source_controller",) if controller is not None else ())
    states = {
        job.get("state") for job in (jobs if isinstance(jobs, list) else ())
        if isinstance(job, dict) and all(job.get(key) == mine[key] for key in keys)
    }
    if "RUNNING" in states:
        return "running"
    if not isinstance(jobs, list):
        return "unknown"
    in_full = payload.get("status") == "ok" or (
        payload.get("status") == "partial" and payload.get("errors") == [] and not states)
    return "absent" if in_full else "unknown"


def _release_bound_grant(
    grant: dict, project_id: str, target: str, run_id: str, reporter: Reporter,
    config,  # noqa: ANN001
) -> bool:
    """Release an abandoned run's grant, but only one the ledger binds to its run.

    The coordinator must report the request granted on the fence's target for the
    fenced run's project; one already ended is done; anything else is left alone and
    reported. Returns whether nothing is owed any more. A request id comes only from
    remrun's own records, so two runs of one project on one target could swap grants
    only through a corrupted summary, and then a grant is released early: lost capacity
    for a while, never lost data. Leases that expire without a heartbeat would remove
    even that.
    """
    from .admission import AdmissionClient

    request_id = str(grant["request_id"])
    try:
        client = AdmissionClient(config, grant.get("coordinator"))
        document = client.status(request_id)
        if document.get("state") in {"released", "cancelled"}:
            write_json(run_dir(run_id) / "admission-released.json", grant)
            return True
        if not (document.get("state") == "granted" and document.get("device") == target
                and document.get("root_project") == project_id):
            reporter.event(
                "stale_run_grant_unbound", run_id=run_id, request_id=request_id,
                reason=f"the coordinator reports it {document.get('state')} on "
                       f"{document.get('device')} for {document.get('root_project')}, not "
                       f"granted on {target} for {project_id}; it is left alone",
            )
            return True
        client.release(request_id)
    except Exception as exc:  # noqa: BLE001 - retried by the next sweep
        reporter.event("admission_release_failed", request_id=request_id, message=str(exc))
        return False
    write_json(run_dir(run_id) / "admission-released.json", grant)
    reporter.event("admission_released", request_id=request_id)
    return True


def _settled_away(fence: dict[str, Any], **kwargs: Any) -> bool:
    """Whether settling took ``fence`` away: it no longer refuses anything."""
    return bool((_settle_fence(fence, **kwargs) or {}).get("fence_cleared"))


def _launch_controller(run_id: str, fence: dict[str, Any], durable: bool) -> str | None:
    """The controller label a run's job registered under: a durable run's saved one,
    else its fence's; None when neither was saved (``_registry_answer``)."""
    if durable:
        try:
            label = (read_json(_durable_record_path(run_dir(run_id))) or {}).get("controller")
        except (OSError, ValueError):
            label = None
    else:
        label = fence.get("controller")
    return label if isinstance(label, str) and label else None


def _settles_after(run_id: str, days: int) -> tuple[bool, timedelta]:
    """``(durable, age)``: how old a run's fence must be before settling may abandon it.
    ``days`` (``[logging] abandon_unresolved_after_days``) for a run that is not durable,
    twice that for a durable one, which waits on to four times that while its target's
    job registry cannot be read (``_settle_fence``)."""
    durable = _present(_durable_record_path(run_dir(run_id)))
    return durable, timedelta(days=2 * days if durable else days)


def _settle_fence(
    fence: dict[str, Any],
    *,
    per_run: bool,
    reporter: Reporter,
    config=None,  # noqa: ANN001
    probe: bool = True,
    dry_run: bool = False,
    now: datetime | None = None,
    payloads: dict[str, object] | None = None,
    owned: bool = False,
) -> dict[str, object] | None:
    """Settle a run whose completion has stayed unknown too long, so no one has to.

    The one step every site takes: a run a fence would refuse, the project lock's
    reclaim (``owned``: it holds the table guard, and every holder must be provably
    gone), ``clean``, the prune after a run and the pass before talking to the admission
    coordinator. Without ``probe`` (the reclaim and the prune) nothing that needs another
    device is done: a target is not asked, so a durable run, or one on a target that
    observes its jobs, is left for a site that may contact it, and so is a run whose
    grant is on another device's ledger. Returns what
    was settled (with ``dry_run``, what would be), its ``fence_cleared`` included; None
    while the fence stands untouched.

    ``payloads`` shares each target's registry answer between the fences of one pass.

    A run that is not durable is driven by its controller, so it settles once its fence
    is ``[logging] abandon_unresolved_after_days`` (1x) old: owning its lock proves that
    controller gone. A durable job outlives its controller: its run settles at 2x once
    its target's job registry, read in full, shows it not running, and at 4x if the
    registry cannot be read meanwhile; before then, `remrun resume` finalizes it and
    delivers its result. Settling never asks a target for durable status. The run is
    owned first: its lock (``_owning_locks``) and its cancel lock are taken without
    waiting, and a holder of either that is running, or not provably gone, keeps
    everything. The fence is then read again and only that exact record is settled. A
    ``RUNNING`` row for exactly this run in its target's job registry
    (``_registry_answer``) keeps everything, at any age.

    Settling writes the abandonment durably into the run's summary, with the grant
    release it owes, then clears the fence, then releases the grant through
    ``_release_bound_grant`` and records that it did (``_settle_pending``). A retry that
    finds the summary already abandoned finishes those steps. Nothing else changes:
    nothing is delivered, and the run's work tree and the target's durable record stay
    as an unfenced run's do. Records that fail ``_settle_records`` leave everything
    untouched, reported as ``stale_run_unsettled``. A malformed fence never gets here:
    reading it raises.
    """
    config = config or load_config()
    days = load_retention(config).abandon_unresolved_days
    now = now or datetime.now(timezone.utc)
    run_id, project_id = str(fence["run_id"]), str(fence["project_id"])
    target = str(fence["target"])
    found: dict[str, object] = {"run_id": run_id, "project_id": project_id, "target": target}
    age = fence_age(fence, now)
    if age is None:
        if probe:
            reporter.event("stale_run_unsettled", **found,
                           reason=f"its fence's created_at {fence['created_at']!r} does not "
                                  "parse, so its age is unknown; nothing was changed")
        return None
    durable, settles_after = _settles_after(run_id, days)
    if age < settles_after:
        return None
    found["age_days"] = round(age / timedelta(days=1), 1)
    # Where the fence lies decides whose lock owns the run, before anything it says.
    mode = ("commit" if "outputs" in fence else "none") if per_run else "safe"

    def kept(reason: str) -> None:
        if probe:
            reporter.event("stale_run_kept", **found, reason=reason)

    owners = _owning_locks(project_id, mode, run_id, target, reporter, settling=fence)
    # A `cancel` holds the run's cancel lock from deciding to hand the run off until it
    # owns the run itself; settling takes it too, so neither acts under the other.
    cancel = _cancel_lock(project_id, target, run_id, reporter)
    held: list[ProjectLock] = []
    if dry_run or owned:
        if any(lock.possibly_held() for lock in owners) or (dry_run and cancel.possibly_held()):
            return kept("a remrun process on this controller may still hold its lock")
    if not dry_run:
        try:
            held = _acquire_all(([] if owned else owners) + [cancel])
        except LockError as exc:
            return kept(f"its lock is held, or its holder cannot be proved gone: {exc}")
    try:
        fence_run = run_id if per_run else None
        if read_unknown_completion_hazard(project_id, run_id=fence_run) != fence:
            return None  # settled or replaced meanwhile
        summary, grant, problem = _settle_records(run_id, project_id, target)
        if problem is not None:
            if probe:
                reporter.event("stale_run_unsettled", **found, reason=problem,
                               guidance="repair or remove that file; nothing was changed")
            return None
        resolution = abandonment(summary)
        newly = resolution is None
        if not newly and abandonment_owes(resolution) is None:
            if probe:
                reporter.event("stale_run_unsettled", **found,
                               reason="its abandonment record's pending is not a list of "
                                      "names; nothing was changed")
            return None
        # Asked again even when an interrupted settle already recorded its decision: the
        # fence still stands, and a job seen running now keeps it.
        answer = _registry_answer(
            run_id, project_id, target, _launch_controller(run_id, fence, durable),
            config, ask=probe and not dry_run, durable=durable, payloads=payloads)
        if answer is None:
            if dry_run:
                reporter.event("stale_run_needs_live_check", **found)
            return None  # left for a site that may contact the target
        if answer == "running":
            if not newly and not dry_run and _withdraw_abandonment(summary, resolution, run_id):
                return kept(f"{target}'s job registry shows its command running; the "
                            "abandonment recorded for it is withdrawn")
            return kept(f"{target}'s job registry shows its command running")
        # A durable job outlives its controller, so a registry that could not be read
        # proves nothing: such a run waits until four times the age. A run that is not
        # durable ends with its controller, which owning its lock proved gone.
        unread = durable and answer == "unknown"
        if unread and age < timedelta(days=4 * days):
            return kept(f"{target}'s job registry could not be read; the run settles once it "
                        f"can be, or once unresolved for {4 * days} days")
        if newly:
            if not probe and grant is not None and not _grant_is_local(grant, config):
                return None  # its grant goes back through another device's ledger
            if unread:
                reason = (f"its durable job stayed unresolved for {4 * days} days and its "
                          f"target's job registry could not be read")
                end = REGISTRY_UNAVAILABLE_END
            elif durable:
                reason = (f"its durable job stayed unresolved for {2 * days} days and its "
                          "target's job registry shows it not running")
                end = ASSUMED_END
            else:
                reason = "its controller is gone and nothing shows its command running; " \
                         "by policy a command that is not durable is assumed to have ended"
                end = CONTROLLER_GONE
            pending = ["release_grant"] if grant is not None and not _grant_released(
                run_id, grant) else []
            resolution = {
                "action": "abandoned", "reason": reason,
                "resolved_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "end": end,
                "pending": pending, "project_id": project_id, "target": target, "mode": mode,
                # What the summary said before, should the decision be withdrawn.
                "previous": {key: (summary or {}).get(key)
                             for key in ("completion_state", "terminal")},
            }
        owed = abandonment_owes(resolution)
        if owed is None:
            if probe:
                reporter.event("stale_run_unsettled", **found,
                               reason="its abandonment record's pending is not a list of "
                                      "names; nothing was changed")
            return None
        found.update(reason=resolution.get("reason"), end=resolution.get("end"), pending=owed)
        if summary is None:
            found["summary"] = "missing"  # a minimal one records the abandonment
        if dry_run:
            reporter.event("stale_run_abandonable", **found)
            return found
        if newly:
            if summary is None:
                summary = {"run_id": run_id, "project_id": project_id, "target": target}
            summary.update(completion_state="abandoned", terminal=True,
                           unknown_resolution=resolution)
            write_json(run_dir(run_id) / "summary.json", summary, durable=True)
        cleared = clear_unknown_completion_hazard(
            project_id, run_id, per_run=per_run, expected=fence
        )
        _settle_pending(run_id, reporter, config, network=probe, owned=True)
        found["fence_cleared"] = read_unknown_completion_hazard(
            project_id, run_id=fence_run) != fence
        if newly or cleared:
            reporter.event("stale_run_abandoned", **found)
        return found
    finally:
        _release_all(held)


def _withdraw_abandonment(summary: dict, resolution: dict, run_id: str) -> bool:
    """Withdraw an abandonment recorded by a settle that stopped before clearing the fence,
    once the job is seen running: the summary's completion fields go back to what they
    were before (``previous``), so the run reads as it did and a later settle decides
    afresh. A record without ``previous`` stays; the fence keeps the run fenced anyway."""
    previous = resolution.get("previous")
    if not isinstance(previous, dict):
        return False
    for key in ("completion_state", "terminal"):
        if previous.get(key) is None:
            summary.pop(key, None)
        else:
            summary[key] = previous[key]
    summary.pop("unknown_resolution", None)
    write_json(run_dir(run_id) / "summary.json", summary, durable=True)
    return True


def _settle_pending(
    run_id: str,
    reporter: Reporter,
    config=None,  # noqa: ANN001
    *,
    network: bool,
    owned: bool = False,
    dry_run: bool = False,
    end_confirmed: bool = False,
) -> list[str]:
    """Pay what abandoning a run still owes in its summary; return what remains.

    That is ``release_grant``, through ``_release_bound_grant``, paid only once no fence
    names the run (``_fence_names``), and retried by every later sweep (the prune after a
    run, ``clean``, ``resume``, ``cancel`` or ``resolve-unknown`` of the run, and the pass
    before talking to the admission coordinator) until it is done; without ``network``,
    only a grant whose ledger is on this device is released. ``end_confirmed`` records an operator's word that the
    command ended. The run is owned (``_owning_locks``) meanwhile; a busy owner leaves it.
    """
    config = config or load_config()
    summary_path = run_dir(run_id) / "summary.json"
    try:
        resolution = abandonment(read_json(summary_path))
    except (OSError, ValueError):
        return []
    if resolution is None:
        return []
    pending = abandonment_owes(resolution)
    project_id, target, mode = (resolution.get(key) for key in ("project_id", "target", "mode"))
    if pending is not None and not pending and not end_confirmed:
        return []
    if pending is None or not all(isinstance(value, str) for value in (project_id, target, mode)):
        reporter.event("stale_run_unsettled", run_id=run_id,
                       reason=f"its abandonment record in {summary_path} is malformed")
        return pending or []
    if dry_run:
        reporter.event("stale_run_owes", run_id=run_id, pending=pending)
        return pending
    held: list[ProjectLock] = []
    if not owned:
        try:
            held = _acquire_all(_owning_locks(project_id, mode, run_id, target, reporter))
        except LockError:
            return pending
    try:
        summary, grant, problem = _settle_records(run_id, project_id, target)
        resolution = abandonment(summary)
        if problem is not None or resolution is None:
            if problem is not None:
                reporter.event("stale_run_unsettled", run_id=run_id, reason=problem)
            return pending
        pending = abandonment_owes(resolution)
        if pending is None:
            reporter.event("stale_run_unsettled", run_id=run_id,
                           reason=f"its abandonment record in {summary_path} is malformed")
            return []
        if end_confirmed and resolution.get("end") != CONFIRMED_END:
            resolution["end"] = CONFIRMED_END
            write_json(summary_path, summary, durable=True)
        if "release_grant" in pending and (
            grant is None or network or _grant_is_local(grant, config)
        ):
            try:
                fenced = _fence_names(project_id, run_id)
            except UnknownCompletionHazardError as exc:
                reporter.event("stale_run_unsettled", run_id=run_id,
                               reason=f"its grant release waits on a fence that does not "
                                      f"parse: {exc}")
                return pending
            if fenced:
                # A settle stopped before clearing the fence: settling it again, under
                # its lock, clears the fence first and pays this afterwards.
                return pending
            if grant is None or _grant_released(run_id, grant) or _release_bound_grant(
                grant, project_id, target, run_id, reporter, config
            ):
                pending.remove("release_grant")
                resolution["pending"] = pending
                write_json(summary_path, summary, durable=True)
        return pending
    finally:
        _release_all(held)


def _fence_names(project_id: str, run_id: str) -> bool:
    """Whether a fence of ``project_id`` still names ``run_id``. Any of the project's
    fences that does not parse raises, so nothing of that project is released then."""
    return (read_unknown_completion_hazard(project_id) or {}).get("run_id") == run_id or any(
        fence["run_id"] == run_id for fence in per_run_completion_fences(project_id))


def _owed_releases(reporter: Reporter) -> list[str]:
    """Abandoned runs on this controller still owing a grant release, in run-id order. A
    malformed abandonment record is reported and passed over; the rest are still found."""
    runs_root = default_state_root() / "runs"
    owed = []
    for rdir in sorted(runs_root.iterdir()) if runs_root.is_dir() else ():
        try:
            resolution = abandonment(read_json(rdir / "summary.json"))
        except (OSError, ValueError):
            continue
        pending = None if resolution is None else abandonment_owes(resolution)
        if resolution is not None and pending is None:
            reporter.event("stale_run_unsettled", run_id=rdir.name,
                           reason=f"its abandonment record in {rdir / 'summary.json'} is "
                                  "malformed: pending is not a list of names")
        elif pending and "release_grant" in pending:
            owed.append(rdir.name)
    return owed


def _in_turn(kind: str, names: list[str], limit: int) -> list[str]:
    """Up to ``limit`` of ``names``, in sorted order from just after the last one the
    previous bounded pass of this ``kind`` took, wrapping around.

    The place is saved before any attempt is made, so a name whose attempt is refused
    (its run's lock is busy) or fails still gives up its turn: each name is reached
    within ``len(names) / limit`` passes. Any text in the place file is a place in the
    order; like the rest of the controller's state it is safe to delete.
    """
    ordered = sorted(set(names))
    if len(ordered) <= limit:
        return ordered
    place = default_state_root() / "settle-turns" / kind
    try:
        after = place.read_text(encoding="utf-8", errors="replace").strip()
    except FileNotFoundError:
        after = ""
    start = next((i for i, name in enumerate(ordered) if name > after), 0)
    turn = (ordered[start:] + ordered[:start])[:limit]
    write_text_atomic(place, turn[-1])
    return turn


# How long a launched command may take to appear in its target's job registry.
_REGISTRATION_GRACE = timedelta(minutes=2)
# How long after its fence a run may still be setting up its environment.
_SETUP_OVER = timedelta(seconds=MAX_SETUP_SECONDS) + _REGISTRATION_GRACE
# How long a dead process's job that may still be running is not looked for again.
_REGISTRY_RECHECK_SECONDS = 60.0


def _end_orphaned_grants(reporter: Reporter, config) -> None:  # noqa: ANN001
    """End every admission request whose process on this controller died holding it and
    whose command, if it launched one, is not running (``_held_command_ended``).

    A killed controller never releases its grant, and its run's fence may stand for
    days; meanwhile the device refused work it had room for. The two are not the same
    promise. A fence protects files, so it waits for proof. A grant only keeps a place on
    the device, whose live probe counts a command that is still there anyway, so the
    target's job registry is enough. The fence is not touched.
    """
    from .admission import (
        AdmissionClient, AdmissionConflict, AdmissionUnavailable, begin_ending, holders,
        note_checked,
    )

    payloads: dict[str, object] = {}
    clients: dict[str | None, AdmissionClient] = {}
    unreachable: set[str | None] = set()
    for holder in holders(reporter.event):
        request, run_id = holder.request, holder.run_id
        if holder.coordinator in unreachable:
            continue
        if not holder.ending and (not holder.gone or (
                0 <= time.time() - holder.checked_at < _REGISTRY_RECHECK_SECONDS)):
            continue
        try:
            if not holder.ending and run_id is not None and not _held_command_ended(
                    holder, config, payloads):
                note_checked(holder)
                continue
            if not begin_ending(holder):
                continue  # its command took it over since the list was read
            client = clients.get(holder.coordinator)
            if client is None:
                client = clients[holder.coordinator] = AdmissionClient(
                    config, holder.coordinator)
            try:
                client.withdraw(request)
            except AdmissionConflict:
                client.forget(request.request_id)  # the id was never this process's
                continue
            if run_id is not None and run_dir(run_id).is_dir():
                write_json(run_dir(run_id) / "admission-released.json", holder.grant)
        except Exception as exc:  # noqa: BLE001 - retried by the next call
            if isinstance(exc, AdmissionUnavailable):
                unreachable.add(holder.coordinator)
            reporter.event("admission_release_failed", request_id=request.request_id,
                           message=str(exc))
            continue
        reporter.event("admission_released", request_id=request.request_id, run_id=run_id,
                       reason="the process holding it is gone and nothing it started is running")


def _held_command_ended(holder, config, payloads: dict[str, object]) -> bool:  # noqa: ANN001
    """Whether a dead process's run is not running its command: its records prove it, or
    its target's job registry, read in full, shows no such job.

    A run whose journal folder was deleted has no records to say it was past environment
    setup, which registers no job, so it waits until setup must have timed out."""
    request, run_id = holder.request, holder.run_id
    project_id, target = request.root_project, request.device
    if _possibly_running(project_id, [run_id], holder.grant) is None:
        return True
    durable = _present(_durable_record_path(run_dir(run_id)))
    lost = not durable and not _present(run_dir(run_id) / "summary.json")
    summary = read_json(run_dir(run_id) / "summary.json")
    if not lost and (not isinstance(summary, dict) or summary.get("phase") == "bootstrap"):
        return False  # environment setup runs on the target but registers no job
    fence = read_unknown_completion_hazard(project_id, run_id=run_id)
    if fence is None:
        fence = read_unknown_completion_hazard(project_id)
    if fence is None or fence.get("run_id") != run_id:
        # It stood from before the launch until the run was finalized, settled or
        # confirmed ended; only the release that should have followed is missing.
        return True
    age = fence_age(fence, datetime.now(timezone.utc))
    device = config.devices.get(target)
    if (age is None or age < (_SETUP_OVER if lost else _REGISTRATION_GRACE)
            or not durable and (device is None or not job_observation_enabled(device))):
        return False
    return _registry_answer(
        run_id, project_id, target, _launch_controller(run_id, fence, durable), config,
        ask=True, durable=durable, payloads=payloads,
    ) == "absent"


def _settle_before_admission(reporter: Reporter, config, *, limit: int = 8) -> None:  # noqa: ANN001
    """Before talking to the admission coordinator anyway, end the grants of processes that
    died holding them (``_end_orphaned_grants``), settle up to ``limit`` expired fences,
    then retry up to ``limit`` owed grant releases, so neither a stale grant nor a dead
    run's fence, which keeps its work tree on the target, waits for someone to run
    ``remrun clean``. A run whose journal folder was deleted has no grant on record and
    is settled all the same. Each target's job registry is read at most once.

    Only fences old enough to settle (``_settles_after``) count toward the limit, and each
    bounded list is taken in turn (``_in_turn``), so runs whose locks stay busy, or whose
    attempts keep failing, never keep the rest from theirs. A request another controller
    forwarded to this coordinator does none of it: its answer must not wait on this
    device's own cleanup. Never raises: the caller's own admission comes first.
    """
    from .admission import FORWARDED_ENV

    if FORWARDED_ENV in os.environ:
        return
    _end_orphaned_grants(reporter, config)
    now = datetime.now(timezone.utc)
    try:
        days = load_retention(config).abandon_unresolved_days
        due: dict[str, tuple[dict[str, Any], bool]] = {}
        # A fence that does not parse keeps its bytes and its project fenced; the other
        # projects' fences are still settled, and owed releases retried, below.
        errors: list[UnknownCompletionHazardError] = []
        fences_found = unknown_completion_fences(errors=errors)
        for exc in errors:
            reporter.event("stale_run_unsettled", reason=f"settling before admission: {exc}")
        for fence, per_run in fences_found:
            run_id = str(fence["run_id"])
            age = fence_age(fence, now)
            if age is None or age < _settles_after(run_id, days)[1]:
                continue
            _summary, _grant, problem = _settle_records(
                run_id, str(fence["project_id"]), str(fence["target"]))
            if problem is None:
                due[run_id] = (fence, per_run)
        fences = _in_turn("fences", list(due), limit)
        releases = _in_turn("releases", _owed_releases(reporter), limit)
    except Exception as exc:  # noqa: BLE001
        reporter.event("stale_run_unsettled", reason=f"settling before admission: {exc}")
        return
    payloads: dict[str, object] = {}
    for run_id in fences:
        fence, per_run = due[run_id]
        try:
            _settle_fence(fence, per_run=per_run, reporter=reporter, config=config, now=now,
                          payloads=payloads)
        except Exception as exc:  # noqa: BLE001
            reporter.event("stale_run_unsettled", run_id=run_id,
                           reason=f"settling before admission: {exc}")
    for run_id in releases:
        try:
            _settle_pending(run_id, reporter, config, network=True)
        except Exception as exc:  # noqa: BLE001
            reporter.event("stale_run_unsettled", run_id=run_id,
                           reason=f"settling before admission: {exc}")


def _settle_expired(
    reporter: Reporter,
    config=None,  # noqa: ANN001
    *,
    probe: bool,
    dry_run: bool = False,
    now: datetime | None = None,
) -> list[dict[str, object]]:
    """``_settle_fence`` for every fence on this controller, then ``_settle_pending``
    for every abandoned run that still owes a release. Bad fence bytes raise, once the
    other projects' fences are settled and owed releases retried; the bad fence's own
    project stays fenced, and its releases held (``_fence_names``)."""
    config = config or load_config()
    settled = []
    errors: list[UnknownCompletionHazardError] = []
    fences = unknown_completion_fences(errors=errors)
    for fence, per_run in fences:
        found = _settle_fence(fence, per_run=per_run, reporter=reporter, config=config,
                              probe=probe, dry_run=dry_run, now=now)
        if found is not None:
            settled.append(found)
    for run_id in _owed_releases(reporter):
        _settle_pending(run_id, reporter, config, network=probe, dry_run=dry_run)
    if errors:
        raise UnknownCompletionHazardError("; ".join(str(exc) for exc in errors))
    return settled


def _abandoned_run(run_id: str) -> dict[str, object] | None:
    """How remrun abandoned this run, from its summary, once no fence names it."""
    try:
        summary = read_json(run_dir(run_id) / "summary.json")
    except (OSError, ValueError):
        return None
    if not isinstance(summary, dict) or summary.get("run_id") != run_id:
        return None
    resolution = abandonment(summary)
    project_id = resolution.get("project_id") if resolution is not None else None
    if not isinstance(project_id, str) or not project_id:
        return None
    if (read_unknown_completion_hazard(project_id) or {}).get("run_id") == run_id or (
        read_unknown_completion_hazard(project_id, run_id=run_id) is not None
    ):
        return None
    return resolution


def _report_abandoned(
    run_id: str, reporter: Reporter, *, owned: bool = False, end_confirmed: bool = False,
) -> int:
    """Say what became of an abandoned run, after paying what it still owes."""
    pending = _settle_pending(run_id, reporter, network=True, owned=owned,
                              end_confirmed=end_confirmed)
    resolution = _abandoned_run(run_id) or {}
    reporter.event(
        "run_abandoned", run_id=run_id, abandoned_at=resolution.get("resolved_at"),
        reason=resolution.get("reason"), end=resolution.get("end"), pending=pending,
        note="remrun abandoned this run after its completion stayed unknown; nothing is "
             "left to resume, resolve or deliver, and its outputs, if any, stay on the target",
    )
    return EXIT_OK


def _take_turn(
    args: argparse.Namespace, client, requests: list, reporter: Reporter, config,  # noqa: ANN001
    *, on_grant: Callable[[Any], None],
) -> dict[str, Any] | int:
    """Wait for one of a declared command's requests; its granted document, or the exit
    code to end with when no turn came."""
    from .admission import AdmissionError, AdmissionTimeout, AdmissionUnavailable, admit_first

    wait = getattr(args, "admission_wait", None)
    if wait is None:
        wait = admission_settings(config)["run_wait_seconds"]
    _settle_before_admission(reporter, config)
    try:
        document = admit_first(
            client, requests, wait_seconds=wait, on_grant=on_grant, hold=True,
            report=lambda doc: reporter.event("admission_waiting", **_admission_place(doc)),
            unresolved=partial(_report_unresolved, reporter, client),
        )
    except AdmissionTimeout as exc:
        reporter.event("admission_timeout", waited_seconds=wait,
                       exit_code=EXIT_ADMISSION_WAITING, **_admission_place(exc.document))
        return EXIT_ADMISSION_WAITING
    except AdmissionUnavailable as exc:
        reporter.event("admission_unavailable", message=str(exc), exit_code=EXIT_INFRA)
        return EXIT_INFRA
    if document["state"] != "granted":
        raise AdmissionError(
            f"admission request {document['request_id']} on {document['device']} "
            f"ended: {document['end_reason']}"
        )
    return document


def _cmd_run(args: argparse.Namespace, reporter: Reporter, held: dict,
             admission_fields: dict | None, refused: Collection[str] = ()) -> int:
    config = load_config()
    policy = load_retention(config)
    telemetry_default = bool(config.defaults.get("telemetry", {}).get("enabled", True))
    setup_only = bool(getattr(args, "setup_only", False))
    command = [] if setup_only else normalize_cmd(args.cmd)
    target_name = "auto" if args.auto else args.target
    bypass_memory_guard = bool(getattr(args, "bypass_memory_guard", False))
    if bypass_memory_guard and target_name == "auto":
        raise ValueError("--bypass-memory-guard requires an explicitly named target")
    if bypass_memory_guard and getattr(args, "memory_limit_mib", None) is not None:
        raise ValueError(
            "--bypass-memory-guard cannot be combined with --memory-limit-mib"
        )
    plan = make_run_plan(
        cwd=Path.cwd(),
        config=config,
        target_name=target_name,
        command=command,
        scope_name=getattr(args, "scope", None),
        json_events=args.json,
        requested_workload=getattr(args, "workload", None),
        allow_default_workload=not getattr(args, "suppress_default_workload", False),
        transfer_mode=getattr(args, "transfer", None),
        verify=getattr(args, "verify", None) or (),
        outputs=getattr(args, "output", None) or (),
        inputs=getattr(args, "input", None) or (),
        setup_only=setup_only,
        declared=admission_fields is not None,
    )
    if setup_only and (plan.bootstrap is None or not plan.bootstrap.configured):
        raise ValueError(f"{plan.project.project_id} declares no enabled [run.bootstrap]")
    # An untransferred or commit run never reconciles the target's checkout, so it takes
    # no project lock and fences only itself (a commit run's fence also leases its
    # outputs); it still refuses while an ordinary run's project-wide fence stands.
    untransferred = plan.transfer_mode != "safe"
    if plan.transfer_mode == "commit" and getattr(args, "no_pullback", False):
        raise ValueError("--transfer commit returns its outputs by pullback; drop --no-pullback")

    if getattr(args, "durable", False):
        if (
            target_name != "auto"
            and plan.target.kind not in {"ssh-posix", "ssh-powershell"}
        ):
            raise ValueError(
                "durable runs support only built-in ssh-posix and ssh-powershell transports"
            )
        if plan.workload is not None:
            raise ValueError(
                "durable ordinary-run v1 does not support workload envelopes/receipts"
            )

    if not args.dry_run and _report_unknown_completion_hazard(
        plan.project.project_id, reporter,
        wait_for_live_owner=getattr(args, "wait_lock", 0.0) > 0 and not untransferred,
    ):
        return EXIT_INTERNAL

    if args.dry_run:
        run_id = new_run_id(plan.target.name, plan.project.project_id)
        reporter.event("run_id", run_id=run_id)
        reporter.event("project", project_id=plan.project.project_id, relative_cwd=plan.project.relative_cwd)
        reporter.event("target", name=plan.target.name, kind=plan.target.kind,
                       reason="explicit" if target_name != "auto" else "auto",
                       candidates=[d.name for d in plan.candidates])
        reporter.event("write_scope", name=plan.write_scope or "project",
                       paths=plan.write_scope_paths)
        reporter.event("dry_run", action="not executing")
        write_json(run_dir(run_id) / "summary.json",
                   {"run_id": run_id, "dry_run": True, "plan": plan.as_dict()})
        return EXIT_OK

    verify_digests = _local_verify_digests(plan)
    source = None
    if plan.transfer_mode == "commit":
        # Both refusals hold on every target, so they come before any is chosen.
        try:
            source = commit_source(plan)
        except CommitSourceError as exc:
            for path in exc.paths[:200]:
                reporter.event("conflict", path=path, state="source-dirty",
                               reason="tracked file differs from HEAD")
            reporter.event("source_refused", message=str(exc), paths=len(exc.paths))
            return EXIT_CONFLICT
        leased = lease_conflicts(
            plan.project.project_id, plan.outputs,
            partial(_settled_away, per_run=True, reporter=reporter, config=config),
        )
        if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed":
            # Whether or not setup runs, the tree must hold the bytes readiness is
            # keyed to.
            leased += commit_lock_input_problems(
                plan.bootstrap, project_root=plan.project.local_project_root,
                commit=source.commit,
                inputs={item["path"]: item["sha256"] for item in source.inputs},
            )
        for item in leased:
            reporter.event("conflict", **item)
        if leased:
            reporter.event("action", value="not running command")
            return EXIT_CONFLICT
        reporter.event("source", commit=source.commit, inputs=list(source.inputs))
    sched = scheduler_config(config)
    # When explicitly enabled, placement overlays the project's PORTABLE job costs so
    # --auto can use prior measurements from another controller.
    profile_id = profile_project_id(plan.project.project_id)
    profile_key = command_key(plan.command)
    prediction = _job_prediction(config, plan)
    memory_limit_mib = getattr(args, "memory_limit_mib", None)
    if prediction:
        reporter.event(
            "job_profile",
            project_id=profile_id,
            key=profile_key,
            predicted_rss_mb=(
                None if memory_limit_mib is not None else prediction.get("rss_mb")
            ),
            predicted_dur_s=prediction.get("dur_s"),
            explicit_memory_limit_mib=memory_limit_mib,
        )
    declared_cpu = getattr(args, "cpu", None)
    usual = usual_cores(load_profiles(default_state_root()), profile_id, profile_key)
    if declared_cpu and usual is not None:
        cores, where = usual
        need = max(1, math.ceil(cores * 1.25))
        if declared_cpu >= 2 * need:
            # Cores held and not used leave the device idle while other runs wait.
            reporter.event("resource_use", average_cores=round(cores, 1), measured_on=where,
                           declared_cpu=declared_cpu, suggest=f"--cpu {need}")
    placement_prediction = prediction
    if memory_limit_mib is not None and prediction is not None:
        placement_prediction = {"dur_s": prediction.get("dur_s")}
    if refused:
        plan = replace(plan, candidates=[
            device for device in plan.candidates if device.name not in refused])
    selection = _resolve_targets(
        plan, target_name, sched, reporter, placement_prediction,
        presence=load_presence(config),
        estimates=None if admission_fields is None else estimate_trips(
            load_profiles(default_state_root()), profile_id, profile_key),
    )
    if getattr(args, "durable", False) and target_name == "auto":
        durable_selection = []
        for candidate in selection:
            if candidate[0].kind not in {"ssh-posix", "ssh-powershell"}:
                reporter.event(
                    "candidate_skipped",
                    name=candidate[0].name,
                    reason="durable_unsupported_transport",
                    detail="durable runs require a built-in SSH transport",
                )
                continue
            durable_selection.append(candidate)
        selection = durable_selection
    if not selection:
        run_id = new_run_id(plan.target.name, plan.project.project_id)
        error = (
            "no reachable durable-capable target"
            if getattr(args, "durable", False)
            else "target unreachable"
        )
        write_json(run_dir(run_id) / "summary.json",
                   {"run_id": run_id, "error": error, "plan": plan.as_dict()})
        return EXIT_INFRA

    elsewhere = False  # whether a declared run may still take its turn on another device
    if admission_fields is not None:
        # A declared run takes its turn before anything that could start user code, keeps
        # the candidate order, and is then bound to the device that granted it, unless
        # that device refuses it before anything starts (``cmd_run``).
        from .admission import AdmissionClient, AdmissionRequest, bind_holder

        client = AdmissionClient.for_config(config)
        token = secrets.token_hex(8)
        label = getattr(args, "label", None) or command_label(plan.command)
        requests = [
            AdmissionRequest(
                request_id=f"run-{token}-{index}", device=candidate[0].name,
                root_project=plan.project.project_id, label=label, **admission_fields,
            )
            for index, candidate in enumerate(selection)
        ]

        def hold_grant(request: AdmissionRequest) -> None:
            grant = {"request_id": request.request_id, "coordinator": client.coordinator}
            held.update(admission=grant, project_id=plan.project.project_id, config=config,
                        run_ids=set(), target=request.device)

        document = _take_turn(args, client, requests, reporter, config, on_grant=hold_grant)
        if isinstance(document, int):
            return document
        plan = replace(plan, admission=held["admission"])
        elsewhere = len(selection) > 1
        selection = [selection[[item.request_id for item in requests].index(
            document["request_id"])]]
        reporter.event("admission_granted", request_id=document["request_id"],
                       device=document["device"])

    # Walk the ranked candidates. A preflight conflict is a property of ONE candidate's
    # tree, not of the job, and it is raised before that candidate mutates either side — so
    # with --auto we may try the next reachable candidate. Fallback preflight is stricter:
    # it may push local bytes outward but never pull/delete locally while choosing a device.
    # Each attempt keeps its own run_id, so skipped conflict evidence is retained rather than
    # overwritten. Only this pre-mutation case fails over: a transport error may have
    # already transferred files, and the project lock is keyed by project (not device), so
    # another candidate would meet the same lock.
    base_plan = plan
    last_conflict_exit = EXIT_CONFLICT
    # Every attempted run_id, so retention can't prune a skipped candidate's receipt.
    attempted_run_ids: set[str] = held.get("run_ids", set())
    for attempt, (chosen, transport, probe, reason) in enumerate(selection):
        plan = replace(base_plan, target=chosen, target_reason=reason,
                       label=getattr(args, "label", None))
        remaining = len(selection) - attempt - 1

        run_id = new_run_id(plan.target.name, plan.project.project_id)
        if plan.admission is not None:
            bind_holder(plan.admission["request_id"], run_id)
        attempted_run_ids.add(run_id)
        rdir = run_dir(run_id)
        summary_path = rdir / "summary.json"
        started_at = utc_now_iso()

        reporter.event("run_id", run_id=run_id)
        reporter.event("project", project_id=plan.project.project_id,
                       relative_cwd=plan.project.relative_cwd)
        reporter.event("target", name=plan.target.name, kind=plan.target.kind, reason=reason)
        reporter.event("target_reachable", address=probe.address, remote_os=probe.remote_os)
        reporter.event("write_scope", name=plan.write_scope or "project",
                       paths=plan.write_scope_paths)
        if bypass_memory_guard:
            transport.memory_guard = None
            reporter.event(
                "memory_guard_bypassed",
                target=plan.target.name,
                reason="explicit_owner_override",
            )
        if plan.workload is not None:
            reporter.event("workload", **plan.workload.as_dict())
        # Create the receipt before any target mutation or other failure-prone phase.
        # If the controller is killed, status still has a durable attempt row rather
        # than silently implying that no run existed.
        write_json(summary_path, {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "started_at": started_at,
            "phase": "preflight",
            "completion_state": "not_started",
            "command_started": False,
            "terminal": False,
            "plan": plan.as_dict(),
        })
        # A commit run's command runs in a private tree under the target's state root.
        work: CommitWork | None = None
        if source is not None:
            try:
                work = work_paths(transport, plan)
            except ValueError as exc:
                write_json(summary_path, {
                    "run_id": run_id, "error": str(exc), "phase": "preflight",
                    "completion_state": "not_started", "command_started": False,
                    "terminal": True, "plan": plan.as_dict(),
                })
                raise

        resource_policy: ResourcePolicy | None = None
        if plan.workload is not None:
            try:
                resource_policy = parse_device_resource_policy(
                    at_owner_cap(plan.target, config).resource_policy)
            except ResourcePolicyError as exc:
                reporter.event(
                    "resource_policy_error",
                    target=plan.target.name,
                    message=str(exc),
                )
                write_json(
                    summary_path,
                    {
                        "run_id": run_id,
                        "error": str(exc),
                        "phase": "resource_policy",
                        "plan": plan.as_dict(),
                    },
                )
                return EXIT_INTERNAL

        reservation: MemoryReservation | None = None
        admission: MemoryAdmissionResult | None = None
        predicted_rss_mb = target_rss_mb(prediction, plan.target.name)
        if memory_limit_mib is not None and getattr(transport, "memory_guard", None) is None:
            admission = MemoryAdmissionResult.refused(
                "guard_not_configured",
                "explicit memory limit requires a configured target memory guard",
            )
        elif getattr(transport, "memory_guard", None) is not None:
            if memory_limit_mib is not None:
                admission = _reserve_command(
                    args, transport, plan, explicit_limit_mib=memory_limit_mib)
            else:
                admission = _reserve_command(
                    args, transport, plan, predicted_rss_mb=predicted_rss_mb)
        if admission is not None:
            reporter.event(
                "memory_admission",
                target=plan.target.name,
                status=admission.status,
                reason=admission.reason,
                detail=admission.detail,
                phase="pre_mutation",
            )
            if not admission.admitted:
                write_json(
                    summary_path,
                    {
                        "run_id": run_id,
                        "error": "no safe target capacity",
                        "phase": "memory_admission",
                        "memory_admission": admission.payload,
                        "job_profile": {
                            "status": (
                                "explicit_limit"
                                if memory_limit_mib is not None
                                else "learned" if prediction else "unprofiled"
                            ),
                            "project_id": profile_id,
                            "key": profile_key,
                            "predicted_rss_mb": (
                                None if memory_limit_mib is not None else predicted_rss_mb
                            ),
                            "explicit_memory_limit_mib": memory_limit_mib,
                        },
                        "plan": plan.as_dict(),
                    },
                )
                if remaining:
                    reporter.event(
                        "candidate_skipped",
                        name=plan.target.name,
                        reason="memory_admission",
                        detail=admission.detail,
                    )
                    continue
                return EXIT_GUARD
            reservation = admission.reservation

        if work is not None:
            remote_root = work.tree
        else:
            remote_root = transport.remote_project_path(plan.project)
        remote_cwd = transport.remote_join(remote_root, plan.project.relative_cwd)
        reporter.event("remote_cwd", path=remote_cwd)

        lock: ProjectLock | None = None
        if untransferred:
            # Held while this controller drives the run, and released, like the project
            # lock, when it stops: a live holder keeps the run's fence from expiring.
            lock = _run_lock(plan, run_id, reporter).acquire()
        if not untransferred:
            try:
                lock = ProjectLock(
                    plan.project.project_id,
                    plan.target.name,
                    scope=plan.write_scope,
                    run_id=run_id,
                    report=reporter.event,
                    # Under the lock table's guard: never ask a target.
                    abandon_expired=partial(
                        _settled_away, per_run=False, reporter=reporter,
                        config=config, probe=False, owned=True,
                    ),
                ).acquire(wait_seconds=getattr(args, "wait_lock", 0.0))
            except LockError as exc:
                if reservation is not None:
                    transport.release_memory_guard(reservation, reserved_only=True)
                reporter.event("locked", message=str(exc))
                write_json(summary_path, {"run_id": run_id, "error": str(exc), "plan": plan.as_dict()})
                return EXIT_INTERNAL
        # The pre-planning hazard check is stale by now: a holder waited on (or one
        # that finished while this run was planning) may have left its fence behind.
        def _drop_lock() -> None:
            if lock is not None:
                lock.release()
            if reservation is not None:
                transport.release_memory_guard(reservation, reserved_only=True)

        try:
            hazard = _report_unknown_completion_hazard(plan.project.project_id, reporter)
        except BaseException:
            _drop_lock()
            raise
        if hazard is not None:
            _drop_lock()
            write_json(summary_path, {
                "run_id": run_id,
                "error": _unknown_completion_guidance(hazard),
                "plan": plan.as_dict(),
            })
            return EXIT_INTERNAL

        t0 = time.monotonic()
        reservation_ref: dict[str, MemoryReservation | None] = {"value": reservation}
        dispatch_begun = False

        def begin_dispatch() -> None:
            nonlocal dispatch_begun
            if work is not None:
                work.dispatched = True
            dispatch_begun = True

        try:
            return _run_locked(args, reporter, plan, transport, remote_root, remote_cwd,
                               run_id, rdir, summary_path, started_at, t0, policy,
                               telemetry_default, attempt > 0 or bool(refused),
                               attempted_run_ids,
                               resource_policy, reservation, begin_dispatch,
                               memory_limit_mib=memory_limit_mib,
                               predicted_rss_mb=predicted_rss_mb,
                               memory_reservation_ref=reservation_ref,
                               verify_digests=verify_digests, work=work, source=source)
        except _PreflightConflict as exc:
            last_conflict_exit = exc.exit_code
            # A non-retryable conflict (e.g. local-vanished) is global: stop the whole run.
            if not exc.retryable or not remaining and not elsewhere:
                return exc.exit_code
            if elsewhere:
                held["refused_by"] = plan.target.name
            reporter.event("candidate_skipped", name=plan.target.name,
                           reason="preflight_conflict", detail=exc.detail,
                           conflict_state=str(exc.conflict_dir))
            if elsewhere:
                return exc.exit_code  # its grant goes back before it waits for another
        except KeyboardInterrupt:
            checkpoint = read_json(summary_path) or {"run_id": run_id}
            checkpoint.update({
                "error": "cancelled by user",
                "terminal": True,
                "ended_at": utc_now_iso(),
            })
            completion_state = checkpoint.get("completion_state")
            if checkpoint.get("phase") == "bootstrap" and completion_state == "unknown":
                reporter.event("completion_unknown", guidance=checkpoint["guidance"])
            elif not dispatch_begun:
                clear_unknown_completion_hazard(plan.project.project_id, run_id,
                                                per_run=plan.transfer_mode != "safe")
                _durable_record_path(rdir).unlink(missing_ok=True)
                if work is not None:
                    work.dispatched = False
                checkpoint.pop("guidance", None)
                checkpoint.update(completion_state="cancelled", command_started=False)
            elif completion_state == "command_complete":
                # The command's checkpoint remains authoritative: cancellation while
                # finalizing must never turn a completed mutating command into a retry.
                checkpoint["completion_state"] = "finalization_failed"
            elif completion_state != "unknown":
                checkpoint["completion_state"] = "cancelled"
                checkpoint["command_started"] = False
            write_json(summary_path, checkpoint)
            raise
        except Exception as exc:
            # Normal Python finalization failures must still terminate the durable
            # receipt. BaseException deliberately escapes: an interrupted/killed
            # controller retains the last checkpoint and any unknown-completion fence.
            checkpoint = read_json(summary_path) or {"run_id": run_id}
            checkpoint.update({
                "error": f"{type(exc).__name__}: {exc}",
                "terminal": True,
                "ended_at": utc_now_iso(),
            })
            if checkpoint.get("completion_state") == "command_complete":
                checkpoint["completion_state"] = "finalization_failed"
            elif checkpoint.get("completion_state") != "unknown":
                checkpoint["completion_state"] = "failed_before_completion"
            write_json(summary_path, checkpoint)
            raise
        finally:
            if work is not None and work.seeded and not work.dispatched:
                discard_unstarted_work(transport, plan, work, reporter.event)
            if lock is not None:
                lock.release()
            current_reservation = reservation_ref["value"]
            if current_reservation is not None:
                transport.release_memory_guard(current_reservation, reserved_only=True)
            # Prune even when a run errors out early (preflight/exec/pullback may already have
            # written backups), so repeated failures can't grow the state unbounded.
            try:
                # Only what needs no target: this run must never wait on another's.
                _settle_expired(reporter, config, probe=False)
            except Exception:  # noqa: BLE001
                pass
            try:
                # Keep every receipt from this command alive until candidate selection ends.
                prune_state(policy, exempt_run_ids=attempted_run_ids)
            except Exception:  # noqa: BLE001
                pass

    return last_conflict_exit


def _reserve_command(
    args: argparse.Namespace, transport, plan: RunPlan, **allowance: object,  # noqa: ANN001
) -> MemoryAdmissionResult:
    """Reserve the run's memory on a guarded target. A run granted the RAM it declared
    takes no ``max_jobs`` slot: the ledger already bounds what its device's grants may
    use together, and a second count would refuse a run the first one just let start.
    One that declared no RAM is bounded by nothing but that count, so it keeps its slot."""
    if plan.admission is not None and getattr(args, "ram_mib", None):
        allowance["job_slot"] = False
    return transport.reserve_memory_guard(**allowance)


def _run_locked(
    args: argparse.Namespace,
    reporter: Reporter,
    plan: RunPlan,
    transport,
    remote_root: str,
    remote_cwd: str,
    run_id: str,
    rdir: Path,
    summary_path: Path,
    started_at: str,
    t0: float,
    policy: RetentionPolicy,
    telemetry_default: bool,
    is_fallback: bool,
    attempted_run_ids: set[str],
    resource_policy: ResourcePolicy | None,
    memory_reservation: MemoryReservation | None,
    begin_dispatch: Callable[[], None],
    memory_limit_mib: int | None = None,
    predicted_rss_mb: object = None,
    memory_reservation_ref: dict[str, MemoryReservation | None] | None = None,
    verify_digests: dict[str, str] | None = None,
    work: CommitWork | None = None,
    source=None,  # noqa: ANN001 - isolated.CommitSource for a commit run
) -> int:
    local_root = plan.project.local_project_root
    # Outputs return only into this exact checkout, never into a directory that later
    # takes its path (see reconcile.checkout_refusal). A root already gone is reported
    # by preflight, and nothing is ever delivered without an identity.
    try:
        checkout: str | None = directory_identity(local_root)
    except OSError:
        checkout = None
    # An untransferred run neither reconciles, nor reads or writes a baseline, nor pulls
    # back: the command runs on whatever the target's checkout holds.
    untransferred = plan.transfer_mode == "none"
    # A commit run neither reconciles nor writes a baseline: it seeds a private tree
    # from git and pulls back only its declared outputs.
    commit = work is not None
    # `remrun bootstrap`: a commit run with no command, which stops after setup.
    setup_only = bool(getattr(args, "setup_only", False))
    backup_root = conflict_dir(run_id) / "backup"

    def fail_unsupported_bootstrap(readiness) -> int:  # noqa: ANN001
        detail = readiness.detail or "bootstrap declaration is unsupported"
        write_json(summary_path, {
            "run_id": run_id, "project_id": plan.project.project_id,
            "target": plan.target.name, "command": plan.command,
            "started_at": started_at, "ended_at": utc_now_iso(),
            "phase": "bootstrap", "completion_state": "not_started",
            "command_started": False, "terminal": True, "error": detail,
            "bootstrap": readiness.as_dict(), "plan": plan.as_dict(),
        })
        return EXIT_INTERNAL

    if plan.bootstrap is not None and plan.bootstrap.status == "unsupported":
        detail = plan.bootstrap.detail or "bootstrap declaration is unsupported"
        reporter.event("bootstrap_failed", status="unsupported", detail=detail)
        return fail_unsupported_bootstrap(plan.bootstrap)

    runenv = resolve_run_env(
        device=plan.target, project=plan.project, project_config=plan.project_config
    )
    # Keep the owner-requested argv in ``plan`` and summaries, but dispatch a
    # managed bare entrypoint only after the target has resolved it to its
    # canonical absolute executable.  This prevents PATH from selecting a
    # system executable if the managed file is replaced between validation and
    # launch.
    dispatch_command = list(plan.command)
    bootstrap_inputs = (
        plan.bootstrap.lock_inputs
        if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed"
        else ()
    )
    bootstrap_result = None
    # Bootstrap must complete before resolving a managed bare command, even when
    # a declaration has no lock inputs: otherwise validation can reject the
    # interpreter before the setup step has had a chance to create it.
    defer_command_validation = (
        plan.bootstrap is not None
        and plan.bootstrap.status == "bootstrap-needed"
    )

    def validate_user_command() -> int | None:
        nonlocal dispatch_command
        try:
            dispatch_command = validate_managed_command(
                transport,
                device=plan.target,
                runenv=runenv,
                command=plan.command,
            )
            transport.validate_command_context(
                dispatch_command, env=runenv.env, path_prepend=runenv.path_prepend
            )
        except (BootstrapConfigError, CommandNotStartedError) as exc:
            reporter.event("command_rejected", phase="preflight", message=str(exc))
            write_json(summary_path, {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "command": plan.command,
                "started_at": started_at,
                "ended_at": utc_now_iso(),
                "error": str(exc),
                "phase": "preflight",
                "completion_state": "not_started",
                "command_started": False,
                "terminal": True,
                "bootstrap": (
                    bootstrap_result.as_dict()
                    if bootstrap_result is not None
                    else None
                ),
                "plan": plan.as_dict(),
            })
            return EXIT_INFRA
        except TransportError as exc:
            reporter.event("transfer_error", phase="command_validation", message=str(exc))
            write_json(summary_path, {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "command": plan.command,
                "started_at": started_at,
                "ended_at": utc_now_iso(),
                "error": str(exc),
                "phase": "command_validation",
                "completion_state": "not_started",
                "command_started": False,
                "terminal": True,
                "bootstrap": (
                    bootstrap_result.as_dict()
                    if bootstrap_result is not None
                    else None
                ),
                "plan": plan.as_dict(),
            })
            return EXIT_TRANSFER
        return None

    # The untransferred target check runs first: a missing checkout or a differing
    # --verify file is this candidate's problem, so --auto may try the next one.
    verified: list[dict[str, str]] = []
    if untransferred:
        try:
            verified, problems = _verify_untransferred_target(
                transport, plan, remote_root, remote_cwd, verify_digests or {}
            )
        except TransportError as exc:
            reporter.event("transfer_error", phase="verify", message=str(exc))
            write_json(summary_path, {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "command": plan.command,
                "started_at": started_at,
                "ended_at": utc_now_iso(),
                "exit_code": EXIT_TRANSFER,
                "error": str(exc),
                "phase": "verify",
                "completion_state": "not_started",
                "command_started": False,
                "terminal": True,
                "plan": plan.as_dict(),
            })
            # This check only reads the target, so --auto may try the next candidate.
            raise _PreflightConflict(
                exit_code=EXIT_TRANSFER, conflict_dir=rdir,
                detail=f"target check failed: {exc}", retryable=True,
            ) from exc
        if problems:
            _refuse_candidate(
                reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
                started_at=started_at, phase="verify", conflicts=problems, verified=verified,
            )
        for item in verified:
            reporter.event("verify", path=item["path"], sha256=item["sha256"], status="match")
    # Untransferred summaries carry what --verify proved about the code that ran; commit
    # summaries carry the commit, the --input receipts and the private tree.
    verify_fields: dict[str, object] = {"verify": verified} if untransferred else {}
    if commit:
        verify_fields = {"source": source.as_dict(), "work": work.as_dict()}

    # Preserve the ordinary path's pre-mutation rejection boundary.  Only a
    # declared bootstrap may defer validation, because it can install the
    # requested entrypoint.
    if not defer_command_validation:
        validation_exit = validate_user_command()
        if validation_exit is not None:
            return validation_exit

    def inspect_target_bootstrap(checkout: str | None):  # noqa: ANN202
        try:
            readiness = inspect_bootstrap(
                transport, device=plan.target, project=plan.project,
                plan=plan.bootstrap, remote_root=checkout, runenv=runenv,
            )
        except (OSError, TransportError, ValueError) as exc:
            readiness = replace(plan.bootstrap, status="unsupported", detail=str(exc))
        reporter.event("bootstrap", **readiness.as_dict())
        return readiness

    def finish_setup_only(outcome: dict) -> int:
        reporter.event("bootstrap_result", target=plan.target.name, **outcome)
        write_json(summary_path, {
            "run_id": run_id, "project_id": plan.project.project_id,
            "target": plan.target.name, "command": plan.command,
            "started_at": started_at, "ended_at": utc_now_iso(), "exit_code": EXIT_OK,
            "phase": "bootstrap", "completion_state": "not_started",
            "command_started": False, "terminal": True, "setup_only": True,
            "bootstrap": outcome, "plan": plan.as_dict(),
        })
        return EXIT_OK

    # A commit run brings its own tree, so its readiness is read from the target's state
    # root alone, before anything is written to the target.
    target_bootstrap = None
    if commit and plan.bootstrap is not None:
        target_bootstrap = inspect_target_bootstrap(None)
        if target_bootstrap.status == "unsupported":
            return fail_unsupported_bootstrap(target_bootstrap)
        if setup_only and target_bootstrap.status == "ready":
            return finish_setup_only(target_bootstrap.as_dict())

    # --- preflight reconcile -------------------------------------------------
    def report_preflight_progress(
        completed: int, total: int, action_totals: dict[str, int]
    ) -> None:
        reporter.event(
            "preflight_progress",
            completed=completed,
            total=total,
            **action_totals,
        )

    pre = None
    if untransferred:
        reporter.event(
            "transfer_skipped", mode=plan.transfer_mode,
            note="no reconcile, baseline or pullback; outputs stay on the target",
        )
    elif commit:
        # Seeding runs guarded git commands, each holding its own lease on a
        # memory-guarded target, while this run's reservation (held, unused until
        # dispatch) can occupy the target's only guarded slot. Release it for the
        # seed and admit the command again afterwards.
        reseat = memory_reservation is not None
        if reseat:
            transport.release_memory_guard(memory_reservation, reserved_only=True)
            memory_reservation = None
            if memory_reservation_ref is not None:
                memory_reservation_ref["value"] = None
        try:
            seed_commit_tree(
                transport=transport, plan=plan, config=load_config(), policy=policy,
                run_id=run_id, rdir=rdir, work=work, source=source, remote_cwd=remote_cwd,
                report=reporter.event,
            )
        except CandidateRefusal as exc:
            _refuse_candidate(
                reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
                started_at=started_at, phase="seed", verified=[],
                conflicts=[{"path": ".", "state": exc.state, "reason": exc.reason}],
            )
        except (TransportError, GitSyncError, CommitSourceError, OSError) as exc:
            reporter.event("transfer_error", phase="seed", message=str(exc))
            write_json(summary_path, {
                "run_id": run_id, "project_id": plan.project.project_id,
                "target": plan.target.name, "command": plan.command,
                "started_at": started_at, "ended_at": utc_now_iso(), "error": str(exc),
                "phase": "seed", "completion_state": "not_started",
                "command_started": False, "terminal": True, **verify_fields,
                "plan": plan.as_dict(),
            })
            return EXIT_TRANSFER
        reporter.event("work_seeded", path=work.tree, commit=source.commit,
                       inputs=len(source.inputs))
        if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed":
            for rel, digest in plan.bootstrap.lock_digests:
                try:
                    seeded = str(transport.hash_file(transport.remote_join(work.tree, rel)))
                except (TransportError, NotImplementedError, OSError, ValueError) as exc:
                    seeded = f"unreadable ({exc})"
                if seeded.strip().lower() != digest:
                    # The same commit seeds the same bytes on every target.
                    _refuse_candidate(
                        reporter=reporter, plan=plan, run_id=run_id,
                        summary_path=summary_path, started_at=started_at, phase="seed",
                        verified=[], retryable=False, conflicts=[{
                            "path": rel, "state": "lock-input-changed-by-checkout",
                            "reason": (
                                f"git's checkout of HEAD gives bootstrap lock input {rel} "
                                f"other bytes than this checkout has (sha256 {seeded}, "
                                f"not {digest}); a .gitattributes rule or filter changes "
                                "it, so the environment would not match the tree"
                            ),
                        }],
                    )
        if reseat:
            if memory_limit_mib is not None:
                admission = _reserve_command(
                    args, transport, plan, explicit_limit_mib=memory_limit_mib)
            else:
                admission = _reserve_command(
                    args, transport, plan, predicted_rss_mb=predicted_rss_mb)
            if not admission.admitted:
                # The seeded tree is removed by the caller: the command never started.
                detail = "target capacity was unavailable after seeding: " + admission.detail
                reporter.event("memory_admission", target=plan.target.name,
                               status=admission.status, reason=admission.reason,
                               detail=detail, phase="post_seed")
                write_json(summary_path, {
                    "run_id": run_id, "project_id": plan.project.project_id,
                    "target": plan.target.name, "command": plan.command,
                    "started_at": started_at, "ended_at": utc_now_iso(),
                    "phase": "memory_admission", "completion_state": "not_started",
                    "command_started": False, "terminal": True, "error": detail,
                    "memory_admission": admission.payload, "plan": plan.as_dict(),
                })
                return EXIT_GUARD
            memory_reservation = admission.reservation
            if memory_reservation_ref is not None:
                memory_reservation_ref["value"] = memory_reservation
    else:
        # Untransferred runs work in this target's checkout without the project lock.
        # Reconciling that tree under them could change files they are reading and pull
        # back their half-written outputs, so a reconciling run takes another target.
        # This check runs while this run holds the project lock, and an untransferred
        # run publishes its fence under that lock table's guard only when no live
        # holder is on its target (_publish_completion_fence). Whichever of the two
        # goes first, the other sees it.
        # A commit run's fence (it has outputs) names a private tree, not this checkout,
        # so it is no obstacle here. Nor does its lease need a guard in this run: both
        # runs write local files only under the local tree's write lock, re-checking
        # each file there, so whichever writes a leased output second saves its copy as
        # a conflict instead of overwriting the first (invariant 6).
        busy = [
            fence
            for fence in per_run_completion_fences(plan.project.project_id)
            if fence["target"] == plan.target.name and "outputs" not in fence
            and not _settled_away(fence, per_run=True, reporter=reporter)
        ]
        if busy:
            names = ", ".join(fence["run_id"] for fence in busy)
            _refuse_candidate(
                reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
                started_at=started_at, phase="preflight", verified=[],
                conflicts=[{
                    "path": plan.project.relative_cwd or ".",
                    "state": "target-busy-untransferred",
                    "reason": (
                        f"untransferred run(s) {names} may still be working in "
                        f"{plan.target.name}'s checkout; wait for them (`remrun resume "
                        f"{busy[0]['run_id']}`) or choose another target"
                    ) + _abandon_note(),
                }],
            )
        prev_local, prev_remote = read_baseline(plan.target.name, plan.project.project_id)
        allow_large_push = getattr(args, "allow_large_push", False)
        try:
            pre = preflight_reconcile(
                transport=transport,
                local_root=local_root,
                remote_root=remote_root,
                excludes=plan.excludes,
                hash_below_bytes=plan.hash_below_bytes,
                prev_local=prev_local,
                prev_remote=prev_remote,
                backup_root=backup_root,
                conflict_remote_root=conflict_dir(run_id) / "remote",
                backup_below_bytes=policy.backup_below_bytes,
                progress=report_preflight_progress,
                is_fallback=is_fallback,
                include_paths=bootstrap_inputs,
                max_push_files=None if allow_large_push else plan.max_push_files,
                max_push_bytes=None if allow_large_push else plan.max_push_bytes,
                report=reporter.event,
            )
        except TransportError as exc:
            reporter.event("transfer_error", phase="preflight", message=str(exc))
            write_json(summary_path, {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "command": plan.command,
                "started_at": started_at,
                "ended_at": utc_now_iso(),
                "error": str(exc),
                "exit_code": EXIT_TRANSFER,
                "phase": "preflight",
                "completion_state": "not_started",
                "command_started": False,
                "terminal": True,
                "plan": plan.as_dict(),
            })
            return EXIT_TRANSFER

        if pre.push_refused is not None:
            # Not a candidate-local conflict: the bulk is in the local tree, so failing over
            # would only repeat the same push elsewhere. Stop and let the user decide.
            message = pre.push_refused.message()
            reporter.event("push_refused", files=pre.push_refused.files,
                           bytes=pre.push_refused.bytes, max_files=pre.push_refused.max_files,
                           max_bytes=pre.push_refused.max_bytes, message=message)
            write_json(summary_path, {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "command": plan.command,
                "started_at": started_at,
                "ended_at": utc_now_iso(),
                "exit_code": EXIT_GUARD,
                "error": message,
                "phase": "preflight",
                "completion_state": "not_started",
                "command_started": False,
                "terminal": True,
                "push_guard": pre.push_refused.as_dict(),
                "plan": plan.as_dict(),
            })
            return EXIT_GUARD

        if pre.has_conflicts:
            cdir = conflict_dir(run_id)
            write_json(cdir / "conflicts.json", {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "conflicts": [
                    {"path": c.path, "state": c.state, "reason": c.reason}
                    for c in pre.conflicts
                ],
            })
            for c in pre.conflicts:
                reporter.event("conflict", path=c.path, state=c.state, reason=c.reason)
            reporter.event("action", value="not running command")
            reporter.event("conflict_state", path=str(cdir))
            write_json(summary_path, {
                "run_id": run_id, "exit_code": EXIT_CONFLICT, "conflicts": len(pre.conflicts),
                "conflict_state": str(cdir), "plan": plan.as_dict(),
            })
            # Signal rather than return so `cmd_run` can retry only conflicts positively
            # classified as candidate-local. Global failures (notably local-vanished) abort.
            # The receipt is exempted from pruning until the whole candidate loop exits.
            raise _PreflightConflict(
                exit_code=EXIT_CONFLICT,
                conflict_dir=cdir,
                detail=f"{len(pre.conflicts)} conflicting path(s); first: {pre.conflicts[0].path}",
                retryable=pre.conflicts_are_candidate_local,
            )

        write_manifest(rdir / "pre_local_manifest.json", pre.local_manifest)
        write_manifest(rdir / "pre_remote_manifest.json", pre.remote_manifest)
        # This positively reconciled generation survives bootstrap failure, transport
        # loss and cancellation. Later local edits must compare against the last push,
        # while command outputs remain unbaselined until verified pullback.
        write_baseline(plan.target.name, plan.project.project_id,
                       pre.local_manifest, pre.remote_manifest)
        reporter.event("preflight_summary", pulled=len(pre.pulled), pushed=len(pre.pushed),
                       deleted_remote=len(pre.deleted_remote), deleted_local=len(pre.deleted_local),
                       skipped_identical=len(pre.skipped_identical),
                       converged_conflicts=len(pre.converged_conflicts), conflicts=0)

    def fail_bootstrap_input_drift(detail: str) -> int:
        reporter.event("bootstrap_failed", status="input_changed", detail=detail)
        write_json(summary_path, {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "started_at": started_at,
            "ended_at": utc_now_iso(),
            "phase": "bootstrap",
            "completion_state": "not_started",
            "command_started": False,
            "terminal": True,
            "error": detail,
            "bootstrap": {
                "status": "input_changed",
                "detail": detail,
            },
            "plan": plan.as_dict(),
        })
        return EXIT_CONFLICT

    if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed":
        inputs_current, detail = bootstrap_inputs_match(
            plan.bootstrap, project_root=local_root
        )
        if not inputs_current:
            return fail_bootstrap_input_drift(detail)

    # Bootstrap is deliberately after reconciliation (or seeding): declared lock inputs
    # are now present where setup runs, and no setup command can run against a stale
    # project surface.  It is also before both ordinary and durable dispatch, so a
    # failed or uncertain setup can never be mistaken for a user-command attempt.
    if plan.bootstrap is not None:
        if target_bootstrap is None:
            # An ordinary or untransferred run uses the target's checkout, whose lock
            # inputs must match.
            target_bootstrap = inspect_target_bootstrap(remote_root)
        if target_bootstrap.status == "disabled":
            pass
        elif target_bootstrap.status == "unsupported":
            return fail_unsupported_bootstrap(target_bootstrap)
        elif untransferred and target_bootstrap.status != "ready":
            # An untransferred run has pushed no lock inputs to its checkout, so it
            # never runs setup there. A checkout that differs from this one needs
            # syncing, which setup cannot do; only a stale environment needs setup.
            if target_bootstrap.checkout is not None:
                state = f"target-checkout-{target_bootstrap.checkout}"
                reason = (
                    f"{target_bootstrap.detail}; --transfer none runs the target's "
                    "checkout as it is, so bring it up to date (one ordinary run, "
                    "`--transfer safe`, does), then rerun; `remrun bootstrap` does not "
                    "change the checkout"
                )
            else:
                state = "bootstrap-not-ready"
                reason = (
                    f"the target's declared environment is not ready "
                    f"({target_bootstrap.detail or target_bootstrap.status}); "
                    "--transfer none never runs setup: run `remrun bootstrap "
                    f"{plan.target.name}` first"
                )
            _refuse_candidate(
                reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
                started_at=started_at, phase="bootstrap", verified=verified,
                conflicts=[{"path": ".", "state": state, "reason": reason}],
            )
        elif target_bootstrap.status != "ready":
            used_existing_guard = (
                memory_reservation is not None
                and getattr(transport, "memory_guard", None) is not None
            )
            # Only the setup helper needs this fence. Preparing or probing the helper
            # cannot start setup, and a later user command has its own dispatch fence.
            setup_checkpoint = {
                "run_id": run_id, "project_id": plan.project.project_id,
                "target": plan.target.name, "command": plan.command, "started_at": started_at,
                "phase": "bootstrap", "completion_state": "not_started", "command_started": False,
                "terminal": False, **verify_fields, "plan": plan.as_dict(),
            }

            setup_invoked = False

            def dispatch_setup(invoke: Callable[[], ExecResult]) -> ExecResult:
                nonlocal setup_invoked
                fence = _publish_completion_fence(
                    reporter=reporter, plan=plan, run_id=run_id,
                    summary_path=summary_path, started_at=started_at, verified=verified,
                )
                guidance = _unknown_completion_guidance(fence, per_run=commit)
                if work is not None:
                    work.dispatched = True
                    guidance = f"setup may still be running in {work.tree}, which is kept; " + guidance
                setup_checkpoint.update(completion_state="unknown", guidance=guidance)
                write_json(summary_path, setup_checkpoint)

                def clear_setup_fence() -> None:
                    setup_checkpoint.update(completion_state="not_started")
                    del setup_checkpoint["guidance"]
                    write_json(summary_path, setup_checkpoint)
                    clear_unknown_completion_hazard(plan.project.project_id, run_id, per_run=commit)
                    if work is not None:
                        work.dispatched = False

                try:
                    setup_invoked = True
                    result = invoke()
                except GuardFinalizationError as exc:
                    if exc.command_started is False:
                        clear_setup_fence()
                    raise
                if not _command_end_proven(result.exit_code, True, result.memory_guard):
                    raise TransportError("target result could not confirm bootstrap completion")
                clear_setup_fence()
                return result

            try:
                bootstrap_result = execute_bootstrap(
                    transport, device=plan.target, project=plan.project,
                    plan=target_bootstrap, remote_root=remote_root, runenv=runenv,
                    dispatch_setup=dispatch_setup,
                    memory_reservation=memory_reservation if used_existing_guard else None,
                )
            except (
                BootstrapConfigError,
                OSError,
                TransportError,
                ValueError,
                subprocess.TimeoutExpired,
            ) as exc:
                detail = f"{type(exc).__name__}: {exc}"
                reporter.event("bootstrap_failed", detail=detail)
                in_flight = setup_checkpoint["completion_state"] == "unknown"
                if in_flight:
                    reporter.event("completion_unknown", guidance=setup_checkpoint["guidance"])
                setup_checkpoint.update(
                    ended_at=utc_now_iso(), terminal=True, error=detail,
                    bootstrap={"status": "unknown" if in_flight else "failed", "detail": detail},
                )
                write_json(summary_path, setup_checkpoint)
                return EXIT_INFRA
            # A transport consumes/releases a supplied lease when its bootstrap
            # helper returns.  Make the holder agree before any pre-dispatch
            # failure can be finalized by the outer cleanup. A bootstrap that found
            # its environment ready never ran setup, so the lease is still unconsumed
            # and stays with the holder for the command (or for outer cleanup).
            used_existing_guard = used_existing_guard and setup_invoked
            if used_existing_guard:
                memory_reservation = None
                if memory_reservation_ref is not None:
                    memory_reservation_ref["value"] = None
            if bootstrap_result is None or bootstrap_result.status not in {"ready", "bootstrapped"}:
                if bootstrap_result is not None:
                    for name, text in (
                        ("bootstrap.stdout.log", bootstrap_result.helper_stdout),
                        ("bootstrap.stderr.log", bootstrap_result.helper_stderr),
                    ):
                        (rdir / name).write_text(
                            cap_text(text, policy.max_log_bytes), encoding="utf-8"
                        )
                detail = (
                    bootstrap_result.detail if bootstrap_result is not None
                    else "bootstrap did not return an outcome"
                )
                reporter.event(
                    "bootstrap_failed",
                    status=bootstrap_result.status if bootstrap_result else "unknown",
                    detail=detail,
                )
                write_json(summary_path, {
                    "run_id": run_id, "project_id": plan.project.project_id,
                    "target": plan.target.name, "command": plan.command,
                    "started_at": started_at, "ended_at": utc_now_iso(),
                    "phase": "bootstrap", "completion_state": "not_started",
                    "command_started": False, "terminal": True, "error": detail,
                    "bootstrap": bootstrap_result.as_dict() if bootstrap_result else None,
                    "plan": plan.as_dict(),
                })
                return EXIT_INFRA
            if used_existing_guard and not setup_only:
                if memory_limit_mib is not None:
                    admission = _reserve_command(
                        args, transport, plan, explicit_limit_mib=memory_limit_mib)
                else:
                    admission = _reserve_command(
                        args, transport, plan, predicted_rss_mb=predicted_rss_mb)
                if not admission.admitted:
                    detail = "target capacity was unavailable after bootstrap: " + admission.detail
                    reporter.event("memory_admission", target=plan.target.name,
                                   status=admission.status, reason=admission.reason,
                                   detail=detail, phase="post_bootstrap")
                    write_json(summary_path, {
                        "run_id": run_id, "project_id": plan.project.project_id,
                        "target": plan.target.name, "command": plan.command,
                        "started_at": started_at, "ended_at": utc_now_iso(),
                        "phase": "memory_admission", "completion_state": "not_started",
                        "command_started": False, "terminal": True, "error": detail,
                        "bootstrap": bootstrap_result.as_dict(),
                        "memory_admission": admission.payload, "plan": plan.as_dict(),
                    })
                    return EXIT_GUARD
                memory_reservation = admission.reservation
                if memory_reservation_ref is not None:
                    memory_reservation_ref["value"] = memory_reservation
        elif target_bootstrap.status == "ready":
            bootstrap_result = None

    chosen = (
        bootstrap_result.environment if bootstrap_result is not None
        else target_bootstrap.environment if target_bootstrap is not None else None
    )
    if chosen:
        runenv = with_venv(runenv, chosen, windows=plan.target.is_windows)

    if setup_only:
        return finish_setup_only(
            bootstrap_result.as_dict() if bootstrap_result is not None
            else target_bootstrap.as_dict()
        )

    if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed":
        inputs_current, detail = bootstrap_inputs_match(
            plan.bootstrap, project_root=local_root
        )
        if not inputs_current:
            return fail_bootstrap_input_drift(detail)

    if defer_command_validation:
        validation_exit = validate_user_command()
        if validation_exit is not None:
            return validation_exit

    if getattr(args, "durable", False):
        reporter.event(
            "durable_target_bound",
            run_id=run_id,
            target=plan.target.name,
            note="selection is permanent; no candidate fallback after launch is attempted",
        )
        return _run_durable_locked(
            args=args, reporter=reporter, plan=plan, transport=transport,
            remote_root=remote_root, remote_cwd=remote_cwd, run_id=run_id,
            rdir=rdir, summary_path=summary_path, started_at=started_at, t0=t0,
            policy=policy, telemetry_default=telemetry_default, pre=pre,
            backup_root=backup_root, memory_reservation=memory_reservation,
            bootstrap_result=bootstrap_result, command=dispatch_command,
            verify_fields=verify_fields, work=work, begin_dispatch=begin_dispatch,
            runenv=runenv, checkout=checkout,
        )

    # --- execute -------------------------------------------------------------
    if runenv.venv:
        reporter.event("venv", path=runenv.venv)
    exec_env = runenv.env
    workload_runtime: _WorkloadRuntime | None = None
    if plan.workload is not None:
        if resource_policy is None:  # pragma: no cover - cmd_run constructs it
            raise AssertionError("selected workload has no parsed resource policy")
        try:
            if RUN_CONTEXT_ENV in runenv.env:
                raise _WorkloadAdmissionError(
                    f"{RUN_CONTEXT_ENV} is reserved when a workload is selected"
                )
            workload_runtime = _stage_workload_context(
                plan=plan,
                transport=transport,
                policy=resource_policy,
                run_id=run_id,
                rdir=rdir,
                reporter=reporter,
            )
        except _WorkloadAdmissionError as exc:
            reporter.event("workload_admission_failed", message=str(exc))
            write_json(
                summary_path,
                {
                    "run_id": run_id,
                    "error": str(exc),
                    "phase": "workload_admission",
                    "workload": plan.workload.as_dict(),
                    "plan": plan.as_dict(),
                },
            )
            return EXIT_INTERNAL
        if workload_runtime.context_staged:
            exec_env = {**runenv.env, RUN_CONTEXT_ENV: workload_runtime.remote_context_path}
    if exec_env or runenv.path_prepend:
        reporter.event("run_env", vars=sorted(exec_env), path_prepend=len(runenv.path_prepend))
    telemetry_on = telemetry_default and not args.no_telemetry
    if not untransferred:  # an untransferred run never writes into the target's tree
        transport.ensure_remote_dir(remote_cwd)
    guarded_dispatch = (
        getattr(transport, "memory_guard", None) is not None
        or transport.command_start_requires_confirmation()
    )
    # Fence before dispatch, not after a transport exception. A controller can be
    # killed without Python regaining control; in that case the remote start/result
    # is unknowable and an automatic retry is unsafe.
    hazard = _publish_completion_fence(
        reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
        started_at=started_at, verified=verified,
    )
    guidance = _unknown_completion_guidance(hazard, per_run=untransferred or commit)
    write_json(summary_path, {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "started_at": started_at,
        "phase": "exec",
        "completion_state": "unknown",
        "command_started": None,
        "terminal": False,
        "guidance": guidance,
        **verify_fields,
        "plan": plan.as_dict(),
    })
    reporter.event(
        "command_dispatch" if guarded_dispatch else "command_started",
        run_id=run_id,
        command=" ".join(plan.command),
    )
    cmd_t0 = time.monotonic()
    # Tee stdout as it arrives without letting a verbose process exhaust controller
    # storage. Once the cap is reached, retain a bounded head plus a visible marker; the
    # completed result below is rewritten with cap_text's head+tail form. All live-log IO
    # is best-effort and cannot prevent the remote command from running.
    live_log = _LiveStdoutLog(rdir / "stdout.log", policy.max_log_bytes)

    def tee_stdout(chunk: str) -> None:
        live_log.append(chunk)

    try:
        exec_kwargs: dict[str, object] = {
            "env": exec_env,
            "path_prepend": runenv.path_prepend,
            "telemetry": telemetry_on,
            "on_stdout": tee_stdout,
        }
        if plan.workload is not None and telemetry_on:
            exec_kwargs["telemetry_request"] = TelemetryRequest()
        if memory_reservation is not None:
            exec_kwargs["memory_reservation"] = memory_reservation
        observed_exec = getattr(transport, "exec_observed", None)
        if not job_observation_enabled(plan.target) or observed_exec is None:
            # Observation is dormant unless the target declares observe_jobs.
            # Third-party/test doubles continue through their established exec seam.
            begin_dispatch()
            result = transport.exec(dispatch_command, cwd=remote_cwd, **exec_kwargs)
        else:
            observation = JobObservation.for_command(
                job_id=run_id,
                project=plan.project.project_id,
                target=plan.target.name,
                phase="command",
                command=dispatch_command,
                declared_label=getattr(args, "label", None),
                # The label the fence saved, not a fresh reading: a rename in between
                # would register the job under a label settling never compares.
                source_controller=hazard.get("controller"),
            )
            begin_dispatch()
            result = observed_exec(
                dispatch_command,
                cwd=remote_cwd,
                observation=observation,
                **exec_kwargs,
            )
    except CommandCancelledError as exc:
        # The observer permits explicit breakaway for arbitrary-command compatibility.
        # Cancelling its exact Job cannot prove that escaped work has ended.
        reporter.event("completion_unknown", guidance=guidance)
        reporter.event("command_cancelled", owned_job_cancelled=exc.owned_job_cancelled,
                       message=str(exc))
        write_json(summary_path, {
            "run_id": run_id, "project_id": plan.project.project_id,
            "target": plan.target.name, "command": plan.command,
            "started_at": started_at, "ended_at": utc_now_iso(), "phase": "exec",
            "completion_state": "unknown", "command_started": None,
            "terminal": True, "error": str(exc),
            "owned_job_cancelled": exc.owned_job_cancelled,
            "guidance": guidance, **verify_fields, "plan": plan.as_dict(),
        })
        return EXIT_CANCELLED
    except CommandNotStartedError as exc:
        # The same target process that resolves a bare Windows command can prove it
        # refused the unsupported entry point before invoking user code. Remove the
        # conservative fence rather than manufacturing UNKNOWN.
        clear_unknown_completion_hazard(
            plan.project.project_id, run_id, per_run=untransferred or commit
        )
        if work is not None:
            work.dispatched = False  # proved never started: its tree is removed
        reporter.event("command_rejected", phase="exec", message=str(exc))
        rejected_summary = {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "started_at": started_at,
            "ended_at": utc_now_iso(),
            "error": str(exc),
            "phase": "exec",
            "completion_state": "not_started",
            "command_started": False,
            "terminal": True,
            **verify_fields,
            "plan": plan.as_dict(),
        }
        if plan.workload is not None and workload_runtime is not None:
            rejected_summary["workload"] = plan.workload.as_dict()
            rejected_summary["run_context"] = {
                "staged": workload_runtime.context_staged,
                "remote_path": workload_runtime.remote_context_path,
                "retained": True,
            }
            rejected_summary["resource_envelope"] = workload_runtime.resources
        write_json(summary_path, rejected_summary)
        return EXIT_INFRA
    except TransportError as exc:
        reporter.event("exec_error", message=str(exc))
        reporter.event("completion_unknown", guidance=guidance)
        unknown_summary = {
            "run_id": run_id,
            "error": str(exc),
            "phase": "exec",
            "completion_state": "unknown",
            "command_started": None,
            "terminal": True,
            "ended_at": utc_now_iso(),
            "guidance": guidance,
            **verify_fields,
            "plan": plan.as_dict(),
        }
        if plan.workload is not None and workload_runtime is not None:
            unknown_summary["workload"] = plan.workload.as_dict()
            unknown_summary["run_context"] = {
                "staged": workload_runtime.context_staged,
                "remote_path": workload_runtime.remote_context_path,
                "retained": True,
            }
            unknown_summary["resource_envelope"] = workload_runtime.resources
        write_json(
            summary_path,
            unknown_summary,
        )
        # Whatever the command printed before the transport dropped is the only
        # evidence of how far it got; it is already capped on disk.
        return EXIT_INFRA
    finally:
        live_log.close()

    if plan.admission is not None and _checkpoint_unknown_result(result, summary_path, reporter):
        return EXIT_INFRA
    # Checkpoint the conclusive result before removing the fence or pulling outputs.
    command_exit_code_checkpoint = (
        result.memory_guard.get("command_exit_code")
        if isinstance(result.memory_guard, dict)
        else result.exit_code
    )
    guarded_started = (
        result.memory_guard.get("command_started")
        if isinstance(result.memory_guard, dict)
        else True
    )
    write_json(summary_path, {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "started_at": started_at,
        "phase": "finalize" if untransferred or args.no_pullback else "pullback",
        "completion_state": "command_complete",
        "command_started": guarded_started,
        "command_exit_code": command_exit_code_checkpoint,
        "terminal": False,
        **verify_fields,
        "plan": plan.as_dict(),
    })
    if commit and plan.admission is not None:
        _release_admission(plan.admission, plan.project.project_id, [run_id], reporter,
                           target=plan.target.name)
    if not commit:
        # A commit run's fence is also its output lease: it stands through the pullback.
        clear_unknown_completion_hazard(
            plan.project.project_id, run_id, per_run=untransferred
        )

    for log_name, text in (("stdout.log", result.stdout), ("stderr.log", result.stderr)):
        try:
            (rdir / log_name).write_text(
                cap_text(text, policy.max_log_bytes), encoding="utf-8"
            )
        except OSError:
            pass
    if result.stdout:
        sys.stdout.write(result.stdout)
        sys.stdout.flush()
    if result.stderr:
        sys.stderr.write(result.stderr)
        sys.stderr.flush()
    guard_result = result.memory_guard if isinstance(result.memory_guard, dict) else None
    guard_status = guard_result.get("status") if guard_result is not None else None
    guard_failed = guard_result is not None and guard_status != "ok"
    final_memory_reservation = (
        result.memory_reservation
        if result.memory_reservation is not None
        else memory_reservation
    )
    memory_limit_guidance: dict[str, object] | None = None
    if (
        guard_failed
        and guard_result is not None
        and guard_result.get("reason") == "command_memory_limit"
        and final_memory_reservation is not None
        and final_memory_reservation.effective_command_limit_bytes is not None
    ):
        memory_limit_guidance = {
            "allowance_basis": final_memory_reservation.allowance_basis,
            "allocation_rule": final_memory_reservation.allocation_rule,
            "enforced_command_limit_bytes": (
                final_memory_reservation.effective_command_limit_bytes
            ),
            "observed_peak_lower_bound_bytes": guard_result.get(
                "peak_command_bytes"
            ),
            "policy_command_ceiling_bytes": (
                final_memory_reservation.max_command_bytes
            ),
            "host_reserve_bytes": final_memory_reservation.min_available_bytes,
            "partial_effects_may_exist": True,
            "profile_recorded": False,
        }
        reporter.event("memory_limit_guidance", **memory_limit_guidance)
    command_exit_code = (
        guard_result.get("command_exit_code")
        if guard_result is not None
        else result.exit_code
    )
    reported_exit_code = EXIT_GUARD if guard_failed else result.exit_code
    if guarded_dispatch and guard_result is None:
        reporter.event(
            "command_started",
            run_id=run_id,
            command=" ".join(plan.command),
            confirmed_by="transport_result",
        )
    if guard_result is not None:
        if guard_result.get("command_started") is True:
            reporter.event(
                "command_started",
                run_id=run_id,
                command=" ".join(plan.command),
                confirmed_by="memory_guard",
            )
        reporter.event(
            "memory_guard",
            status=guard_status,
            reason=guard_result.get("reason"),
            command_started=guard_result.get("command_started"),
            command_exit_code=command_exit_code,
            peak_command_bytes=guard_result.get("peak_command_bytes"),
            min_host_available_bytes=guard_result.get("min_host_available_bytes"),
            cleanup_complete=guard_result.get("cleanup_complete"),
        )
    finished_fields = {
        "exit_code": reported_exit_code,
        "command_exit_code": command_exit_code,
        "duration_sec": round(time.monotonic() - t0, 3),
    }
    if result.telemetry:
        finished_fields["peak_rss_mb"] = result.telemetry.get("peak_rss_mb")
        finished_fields["avg_cpu_pct"] = result.telemetry.get("avg_cpu_pct")
    reporter.event("command_finished", **finished_fields)

    # Remote command exec time (excludes reconcile/pullback); folded into the
    # per-device profile after pullback so trip_s captures the full round-trip.
    exec_s = round(time.monotonic() - cmd_t0, 3)
    use = _resource_use(args, result.telemetry, exec_s)
    if use is not None:
        reporter.event("resource_use", **use)

    # --- post-run pullback ---------------------------------------------------
    post = None
    commit_final = None
    lease_guidance: str | None = None
    if untransferred:
        # Outputs stay where the command wrote them in the target's tree. There are no
        # launch manifests to attribute changes against, and no baseline to advance.
        pass
    elif commit:
        try:
            commit_final = finalize_commit_outputs(
                transport=transport, plan=plan, checkout=checkout, run_id=run_id, rdir=rdir,
                work=work.as_dict(), policy=policy,
                command_clean=not guard_failed and result.exit_code == 0,
                command_note=(
                    f"memory guard {guard_status}" if guard_failed
                    else f"command exited {result.exit_code}"
                ),
                report=reporter.event,
            )
        except TransportError as exc:
            failed_exit = EXIT_GUARD if guard_failed else EXIT_TRANSFER
            # Delivery is incomplete, so the fence stays (see _kept_lease_guidance).
            guidance = _kept_lease_guidance(
                run_id, plan, work.tree,
                f"the command ended (exit {command_exit_code}) but its outputs were not "
                f"all returned ({exc})",
            )
            reporter.event("transfer_error", phase="pullback", message=str(exc),
                           **_settled_pullback(exc))
            reporter.event("output_lease_kept", run_id=run_id, guidance=guidance)
            write_json(summary_path, {
                "run_id": run_id,
                "exit_code": failed_exit,
                "command_exit_code": command_exit_code,
                "error": str(exc),
                **_settled_pullback(exc),
                "guidance": guidance,
                "phase": "pullback",
                "completion_state": "finalization_failed",
                "command_started": guarded_started,
                "terminal": True,
                "ended_at": utc_now_iso(),
                **verify_fields,
                "work": {**work.as_dict(), "state": "retained", "reason": str(exc)},
                "plan": plan.as_dict(),
            })
            return failed_exit
        if commit_final.undelivered:
            # An output that was not cleanly delivered lives only in the retained tree:
            # the fence stays, so the tree is protected and overlapping runs wait.
            lease_guidance = _kept_lease_guidance(
                run_id, plan, work.tree,
                _undelivered_outputs_why(command_exit_code, commit_final.undelivered),
            )
            reporter.event("output_lease_kept", run_id=run_id, guidance=lease_guidance)
        else:
            # The outputs are delivered; the lease ends with the pullback.
            clear_unknown_completion_hazard(plan.project.project_id, run_id, per_run=True)
        post = commit_final.post
        verify_fields = {
            **verify_fields,
            "work": remove_commit_work(
                transport, plan.target.name, commit_final.work, reporter.event
            ),
        }
        for rel in post.conflicts:
            reporter.event("postrun_conflict", path=rel,
                           saved=str(conflict_dir(run_id) / "remote" / rel))
    elif not args.no_pullback:
        try:
            post = postrun_pullback(
                transport=transport,
                local_root=local_root,
                checkout=checkout,
                remote_root=remote_root,
                excludes=plan.excludes,
                hash_below_bytes=plan.hash_below_bytes,
                pre_remote_manifest=pre.remote_manifest,
                pre_local_manifest=pre.local_manifest,
                backup_root=backup_root,
                conflict_remote_root=conflict_dir(run_id) / "remote",
                backup_below_bytes=policy.backup_below_bytes,
                write_scope_paths=plan.write_scope_paths or None,
                include_paths=bootstrap_inputs,
                report=reporter.event,
            )
        except TransportError as exc:
            failed_exit = EXIT_GUARD if guard_failed else EXIT_TRANSFER
            reporter.event("transfer_error", phase="pullback", message=str(exc),
                           **_settled_pullback(exc))
            pullback_summary = {
                "run_id": run_id,
                "exit_code": failed_exit,
                "command_exit_code": command_exit_code,
                "error": str(exc),
                **_settled_pullback(exc),
                "phase": "pullback",
                "completion_state": "finalization_failed",
                "command_started": guarded_started,
                "terminal": True,
                "ended_at": utc_now_iso(),
                "plan": plan.as_dict(),
            }
            if plan.workload is not None and workload_runtime is not None:
                pullback_summary["workload"] = plan.workload.as_dict()
                pullback_summary["run_context"] = {
                    "staged": workload_runtime.context_staged,
                    "remote_path": workload_runtime.remote_context_path,
                    "retained": True,
                }
            write_json(summary_path, pullback_summary)
            # A later pullback failure must not erase the primary safety result: the
            # guard outcome outranks the transfer error in both the summary and the
            # process exit, and the summary still records the error.
            return failed_exit

        write_manifest(rdir / "post_remote_manifest.json", post.post_remote_manifest)
        if post.conflicts:
            for rel in post.conflicts:
                reporter.event("postrun_conflict", path=rel,
                               saved=str(conflict_dir(run_id) / "remote" / rel))
            reporter.event("postrun_conflict_unresolved", count=len(post.conflicts),
                           note="local edits during the run diverge from remote outputs; "
                                "baseline NOT advanced so the next run re-detects them")
            # Do NOT advance the baseline. Leaving the prior baseline in place makes the
            # next preflight classify these paths as both-changed and abort until the
            # user resolves them, instead of silently mtime-resolving the divergence.
        elif post.next_baseline is not None:
            # Reconciliation owns path attribution. Persist only its typed pair:
            # unrelated local work deliberately retains the pre-run generation and
            # remains visible to the next preflight.
            write_baseline(plan.target.name, plan.project.project_id,
                           post.next_baseline.local_manifest,
                           post.next_baseline.remote_manifest)
        else:  # defensive: uncertain attribution can never manufacture a baseline
            reporter.event(
                "baseline_not_advanced",
                note="postrun reconciliation returned no attributable baseline",
            )
    else:
        # Still record a baseline so future runs have delete evidence.
        write_baseline(plan.target.name, plan.project.project_id,
                       pre.local_manifest, pre.remote_manifest)

    receipt_validation: ReceiptValidation | None = None
    workload_cleanup: dict[str, str] | None = None
    if workload_runtime is not None:
        receipt_validation = _collect_workload_receipt(
            plan=plan,
            transport=transport,
            runtime=workload_runtime,
            run_id=run_id,
            rdir=rdir,
            reporter=reporter,
        )
        workload_cleanup = _cleanup_workload_files(
            transport=transport,
            runtime=workload_runtime,
            reporter=reporter,
        )

    duration = round(time.monotonic() - t0, 3)

    # A post-run conflict means the command ran but remrun could not converge local
    # state. If the command itself succeeded, surface that as a conflict (exit 2)
    # rather than reporting a clean success; the command's own code is preserved in
    # the summary as command_exit_code and in the command_finished event.
    postrun_unresolved = bool(post and post.conflicts) or bool(
        commit_final and commit_final.unresolved
    )
    required_receipt_invalid = bool(
        plan.workload is not None
        and plan.workload.require_receipt
        and (receipt_validation is None or not receipt_validation.valid)
    )
    if required_receipt_invalid:
        reporter.event(
            "workload_contract_failed",
            workload=plan.workload.name if plan.workload is not None else None,
            receipt_status=(
                receipt_validation.status
                if receipt_validation is not None
                else "not_collected"
            ),
        )
    if guard_failed:
        final_exit = EXIT_GUARD
    elif result.exit_code != 0:
        final_exit = result.exit_code
    elif postrun_unresolved:
        final_exit = EXIT_CONFLICT
    elif required_receipt_invalid:
        final_exit = EXIT_INTERNAL
    else:
        final_exit = EXIT_OK

    # Scheduler-consumed profiles are admitted only after a successful command and
    # positively attributable pullback. Failed commands, disabled pullback, scope
    # escapes, invalid required receipts, and uncertain baselines are not evidence
    # of a reusable job cost. An untransferred run has no pullback to attribute, so a
    # successful command under a clean guard is the whole evidence. Best-effort
    # storage must never break a valid run.
    profile_admissible = bool(
        not guard_failed
        and result.exit_code == 0
        and final_exit == EXIT_OK
        and (
            untransferred
            # A clean commit pullback (no conflicts, no unexpected writes) is attributable.
            or commit_final is not None
            or (
                not args.no_pullback
                and post is not None
                and not post.conflicts
                and post.next_baseline is not None
            )
        )
    )
    if profile_admissible:
        profile_exec_s = exec_s
        target_wall = (result.telemetry or {}).get("wall_sec")
        if plan.workload is not None and _positive_number(target_wall):
            profile_exec_s = float(target_wall)
        _record_job_profile(
            plan, result.telemetry, guard_result, exec_s=profile_exec_s, trip_s=duration
        )
    elif _stopped_for_memory(guard_result, result.exit_code):
        _record_job_profile(
            plan, result.telemetry, guard_result, exec_s=None, trip_s=None, truncated=True
        )

    workload_profile_result: dict[str, str] | None = None
    if plan.workload is not None:
        observation: WorkloadObservation | None = None
        if final_exit != EXIT_OK or result.exit_code != 0:
            detail = "final run result is not successful"
        elif args.no_pullback:
            detail = "pullback was disabled"
        elif post is None or post.conflicts or post.next_baseline is None:
            detail = "pullback did not yield a verified attributable baseline"
        elif workload_runtime is None or not workload_runtime.context_staged:
            detail = "workload context was not staged"
        elif not telemetry_on:
            detail = "detailed telemetry was disabled"
        else:
            observation, detail = _workload_observation_from_run(
                project_id=plan.project.project_id,
                command=plan.command,
                device=plan.target.name,
                workload=plan.workload,
                receipt=receipt_validation,
                telemetry=result.telemetry,
                trip_s=duration,
                updated=utc_now_iso(),
            )
        if observation is not None:
            try:
                recorded = update_workload_profile(default_state_root(), observation)
            except Exception:
                recorded = False
            if recorded:
                workload_profile_result = {"status": "recorded", "detail": ""}
            else:
                workload_profile_result = {
                    "status": "not_recorded",
                    "detail": "controller profile store rejected the observation",
                }
        else:
            workload_profile_result = {"status": "not_recorded", "detail": detail}
        reporter.event(
            "workload_profile",
            workload=plan.workload.name,
            **workload_profile_result,
        )

    summary = {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "exit_code": final_exit,
        "command_exit_code": command_exit_code,
        "started_at": started_at,
        "ended_at": utc_now_iso(),
        "completion_state": "complete",
        "terminal": True,
        "duration_sec": duration,
        "files_pushed": len(pre.pushed) if pre else 0,
        "files_pulled_pre": len(pre.pulled) if pre else 0,
        "files_deleted_remote_pre": len(pre.deleted_remote) if pre else 0,
        "files_deleted_local_pre": len(pre.deleted_local) if pre else 0,
        "files_skipped_identical_pre": len(pre.skipped_identical) if pre else 0,
        "files_converged_conflicts_pre": len(pre.converged_conflicts) if pre else 0,
        "files_pulled_post": len(post.pulled) if post else 0,
        "files_skipped_identical_post": len(post.skipped_identical) if post else 0,
        "files_deleted_local_post": len(post.deleted_local) if post else 0,
        "preflight_conflicts": 0,
        "postrun_conflicts": len(post.conflicts) if post else 0,
        "telemetry": result.telemetry,
        "memory_guard": guard_result,
        "memory_admission": (
            final_memory_reservation.as_dict()
            if final_memory_reservation is not None
            else None
        ),
        "memory_limit_guidance": memory_limit_guidance,
        "bootstrap": bootstrap_result.as_dict() if bootstrap_result is not None else None,
        "peak_rss_mb": result.telemetry.get("peak_rss_mb") if result.telemetry else None,
        "avg_cpu_pct": result.telemetry.get("avg_cpu_pct") if result.telemetry else None,
        **verify_fields,
        **({"guidance": lease_guidance} if lease_guidance else {}),
        "plan": plan.as_dict(),
    }
    if plan.workload is not None and workload_runtime is not None:
        summary["workload"] = plan.workload.as_dict()
        summary["run_context"] = {
            "staged": workload_runtime.context_staged,
            "remote_path": workload_runtime.remote_context_path,
            "staging_error": workload_runtime.staging_error or None,
        }
        summary["resource_envelope"] = workload_runtime.resources
        summary["receipt"] = {
            "status": (
                receipt_validation.status
                if receipt_validation is not None
                else "not_collected"
            ),
            "detail": (
                receipt_validation.detail
                if receipt_validation is not None
                else "workload context was not staged"
            ),
            "data": receipt_validation.data if receipt_validation is not None else None,
            "required": plan.workload.require_receipt,
        }
        summary["workload_cleanup"] = workload_cleanup
        summary["workload_profile"] = workload_profile_result
    write_json(summary_path, summary)
    reporter.event("summary", run_id=run_id, exit_code=final_exit,
                   files_pushed=summary["files_pushed"], files_pulled_post=summary["files_pulled_post"],
                   files_skipped_identical_post=summary["files_skipped_identical_post"],
                   duration_sec=duration, summary_path=str(summary_path))

    # Self-limiting: apply the retention policy. Never let cleanup break a run.
    try:
        report = prune_state(policy, exempt_run_ids=attempted_run_ids)
        if report.runs_deleted or report.runs_trimmed:
            reporter.event("retention", runs_deleted=report.runs_deleted,
                           runs_trimmed=report.runs_trimmed,
                           freed_mb=round(report.bytes_freed / (1024 * 1024), 2))
    except Exception:  # pragma: no cover - cleanup must not affect exit code
        pass

    return final_exit


def _resource_use(args: argparse.Namespace, telemetry: dict | None, seconds: float) -> dict | None:
    """What a long enough command used against what it declared, when the two differ by
    enough to act on: undeclared parallel work, cores declared at least twice, or less than
    three quarters of, the average, or a GiB more memory than three times the peak. A
    sampled average hides short peaks, so it is advice for the next launch and changes
    nothing."""
    average, peak = (telemetry or {}).get("avg_cpu_pct"), (telemetry or {}).get("peak_rss_mb")
    if seconds < 30 or average is None or peak is None:
        return None
    cores, declared = average / 100, getattr(args, "cpu", None)
    ram_mib = getattr(args, "ram_mib", None)
    need = max(1, math.ceil(cores * 1.25))
    cpu_fits = 0.75 * cores <= declared < 2 * need if declared else cores <= 1.5
    if cpu_fits and not (ram_mib and ram_mib > 3 * peak + 1024):
        return None
    ram = max(0.5, math.ceil(peak / 1024 * 1.25 * 2) / 2)
    return {"average_cores": round(cores, 1), "declared_cpu": declared,
            "peak_ram_gib": round(peak / 1024, 1),
            "declared_ram_gib": None if ram_mib is None else round(ram_mib / 1024, 1),
            "suggest": f"--cpu {need} --ram-gib {ram:g}"}


def _observed_project(cwd: Path, config, device) -> str:  # noqa: ANN001
    """The project directory a local command runs in, for display in ``fleet jobs``.

    Projects on this machine live under its own device ``project_root``; the
    controller project root is the fallback. A command started anywhere inside a
    project, including its ``.worktrees``, is that project's work.
    """
    here = cwd.resolve()
    bases = []
    if device is not None and device.project_root:
        bases.append(Path(device.project_root).expanduser())
    try:
        bases.append(project_root_base(config))
    except ProjectDetectionError:
        pass
    for base in bases:
        try:
            parts = here.relative_to(base.resolve()).parts
        except (OSError, ValueError):
            continue
        if parts:
            return parts[0]
    return here.name or "project"


def _exit_status(code: int) -> int:
    return (128 - code) if code < 0 else code


def _claim_terminal() -> tuple[int, int] | None:
    """Return this process's controlling terminal and group when it holds the foreground."""
    try:
        fd = os.open("/dev/tty", os.O_RDWR)
    except OSError:
        return None
    try:
        if os.tcgetpgrp(fd) == os.getpgrp():
            return fd, os.getpgrp()
    except OSError:
        pass
    os.close(fd)
    return None


def _set_foreground(fd: int, pgid: int) -> None:
    import signal

    previous = signal.signal(signal.SIGTTOU, signal.SIG_IGN)
    try:
        os.tcsetpgrp(fd, pgid)
    finally:
        signal.signal(signal.SIGTTOU, previous)


def _popen_owned(command: list[str], own: Callable[[int], None] | None,
                 **options: Any) -> subprocess.Popen:
    """Start ``command``, calling ``own`` with its process id first.

    There is no moment at which the command runs and nobody is recorded as holding its
    grant, and if ``own`` raises, it never runs. On POSIX the new process calls ``own``
    itself before it becomes the command; on Windows it stays suspended until this one has,
    and ends with this one if that is killed first.
    """
    env = local_command_env()
    if own is None:
        return subprocess.Popen(command, env=env, **options)
    if os.name == "posix":
        return subprocess.Popen(
            command, env=env, preexec_fn=lambda: own(os.getpid()), **options)
    from ._win_telemetry import release_when

    create_suspended = 0x4
    proc = subprocess.Popen(command, env=env, creationflags=create_suspended, **options)
    try:
        release_when(int(proc._handle), lambda: own(proc.pid))
    except BaseException:
        proc.kill()
        raise
    return proc


def _observe_posix(command: list[str], root: Path, observation: JobObservation,
                   own: Callable[[int], None] | None = None) -> int:
    """Run ``command`` as its own process group, registered as that group.

    The group is what ``fleet jobs`` measures, and it is the foreground job when a
    terminal is attached, so Ctrl-C and terminal input reach the command exactly as
    they would without remrun. Signals sent to remrun are passed to the group, and
    remrun returns only when the command itself has exited, with the command's status:
    observation, terminal restoration and registry cleanup can only warn.
    """
    import signal

    from . import _job_observer as observer

    started: list[subprocess.Popen] = []
    pending: list[int] = []

    def signal_group(pid: int, signum: int) -> None:
        try:
            os.killpg(pid, signum)
        except (ProcessLookupError, PermissionError):
            pass  # the group has already exited

    def forward(signum, _frame) -> None:  # noqa: ANN001
        if not started:
            pending.append(signum)
            return
        signal_group(started[0].pid, signum)

    previous = {
        sig: signal.signal(sig, forward)
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    }
    terminal = None
    try:
        terminal = _claim_terminal()
        proc = _popen_owned(command, own, process_group=0)
        started.append(proc)
        if terminal is not None:
            try:
                _set_foreground(terminal[0], proc.pid)
            except OSError as exc:
                if proc.poll() is None:
                    # A command left outside the terminal stops on its first read and
                    # nothing would resume it, so end it rather than leave it running.
                    print(f"remrun observe: could not give the command the terminal ({exc}); "
                          "stopping it", file=sys.stderr, flush=True)
                    signal_group(proc.pid, signal.SIGTERM)
                    try:
                        return _exit_status(proc.wait(timeout=10))
                    except subprocess.TimeoutExpired:
                        signal_group(proc.pid, signal.SIGKILL)
                        return _exit_status(proc.wait())
            signal_group(proc.pid, signal.SIGCONT)
        for signum in pending:
            signal_group(proc.pid, signum)
        try:
            child = observer._child_row(proc)
            owner = observer._processes().get(os.getpid())
            if child is None or owner is None:
                raise RuntimeError("process identity is unavailable")
            token = observer._register(
                root, observation.payload(), child,
                owner_kind="posix_pgid", owner_key=str(proc.pid),
                owner_process=owner, witness=child,
            )
        except Exception as exc:  # noqa: BLE001 - observation never decides the run
            token = None
            print(f"remrun observation unavailable; command runs unobserved: {exc}",
                  file=sys.stderr, flush=True)
        code = proc.wait()
        if token is not None:
            # Descendants left in the group are still this job; keep one as its witness.
            try:
                survivors = [row for row in observer._processes().values()
                             if row.pgid == proc.pid and row.identity is not None]
                if survivors:
                    observer._update_record_processes(root, token, witness=survivors[0])
                else:
                    observer._unregister(root, token)
            except Exception as exc:  # noqa: BLE001
                print(f"remrun observation cleanup unavailable: {exc}", file=sys.stderr)
        return _exit_status(code)
    finally:
        try:
            if terminal is not None:
                try:
                    _set_foreground(*terminal)
                finally:
                    os.close(terminal[0])
        except OSError as exc:
            print(f"remrun observe: could not restore the terminal: {exc}", file=sys.stderr)
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)


def _observe_windows(command: list[str], root: Path, observation: JobObservation,
                     own: Callable[[int], None] | None = None) -> int:
    """Run ``command`` under the job-object observer; the console delivers Ctrl-C to it."""
    from . import _job_observer

    proc = _popen_owned([
        sys.executable, "-S", str(Path(_job_observer.__file__)), "run",
        "--state-root", str(root), "--metadata-b64", observation.encoded(), "--", *command,
    ], own)
    while True:
        try:
            return _exit_status(proc.wait())
        except KeyboardInterrupt:
            continue


def cmd_observe(args: argparse.Namespace, reporter: Reporter) -> int:
    """Run a command on this machine, registered in its active-job registry.

    Other controllers see it through ``fleet jobs`` exactly like a job launched here
    by ``run``. Observation is fail-open: the command runs and its exit status is
    returned whether or not it could be registered.

    A command that declares what it needs first takes this machine's turn from shared
    admission, exactly as a declared ``run`` does, so local work and work sent here queue
    together. The grant goes back when the command ends.
    """
    command = normalize_cmd(args.cmd)
    config = load_config()
    device = local_device(config)
    fields = _declared_admission(args)
    if fields is None:
        return _observe(args, reporter, config, device, command)
    if device is None:
        raise ValueError("this machine is not a configured remrun device, so there is no "
                         "admission queue for it; drop the declaration to run anyway")
    from .admission import AdmissionClient, AdmissionRequest, hand_over

    client = AdmissionClient.for_config(config)
    request = AdmissionRequest(
        request_id=f"observe-{secrets.token_hex(8)}", device=device.name,
        root_project=_observed_project(Path.cwd(), config, device),
        label=getattr(args, "label", None) or command_label(command), **fields,
    )
    held = threading.Event()
    try:
        document = _take_turn(args, client, [request], reporter, config,
                              on_grant=lambda _request: held.set())
        if isinstance(document, int):
            return document
        reporter.event("admission_granted", request_id=request.request_id, device=device.name)
        return _observe(args, reporter, config, device, command,
                        own=partial(hand_over, request.request_id))
    finally:
        if held.is_set():
            try:
                client.release(request.request_id)
            except Exception as exc:  # noqa: BLE001 - never mask the command's own outcome
                reporter.event("admission_release_failed", request_id=request.request_id,
                               message=str(exc),
                               guidance="the next remrun admission call here retries it")


def _observe(args: argparse.Namespace, reporter: Reporter, config, device,  # noqa: ANN001
             command: list[str], *, own: Callable[[int], None] | None = None) -> int:
    """Run ``command`` here. ``own`` is called with its process id before it executes
    (``_popen_owned``)."""
    if device is not None and device.nice:
        os.nice(device.nice)  # inherited by the command; this process only waits for it
    if not job_observation_enabled(device):
        reporter.event(
            "observation_unavailable",
            reason=(
                "this machine is not a configured remrun device" if device is None
                else f"{device.name} does not declare observe_jobs"
            ),
            detail="command runs unobserved",
        )
        with _popen_owned(command, own) as proc:
            try:
                return _exit_status(proc.wait())
            except BaseException:
                proc.kill()
                raise
    project = _observed_project(Path.cwd(), config, device)
    observation = JobObservation.for_command(
        job_id=new_run_id(device.name, project),
        project=project,
        target=device.name,
        phase="native",
        command=command,
        declared_label=getattr(args, "label", None),
        source_controller=device.name,
    )
    root = local_registry_root(config)
    if os.name == "posix":
        return _observe_posix(command, root, observation, own)
    return _observe_windows(command, root, observation, own)


def cmd_bench(args: argparse.Namespace, reporter: Reporter) -> int:
    """Benchmark a command: time it locally and via the full remrun trip to each
    target, fold both into the profile, and print an offload recommendation.

    Gathers data + recommends only — it changes no run behavior. The local leg runs
    the job on THIS machine, so only bench where running locally is acceptable (not
    a heavy job on a low-power controller). For a job too heavy to run here, pass
    ``--no-local``: it skips the baseline leg, measures only the remote round-trip,
    and assumes offload (there is nothing to compare against).
    """
    config = load_config()
    command = normalize_cmd(args.cmd)
    if args.targets:
        targets = [t.strip() for t in str(args.targets).split(",") if t.strip()]
        ineligible = [
            name for name in targets
            if name not in config.devices or not config.devices[name].enabled
        ]
        if ineligible:
            raise ValueError(
                "bench requires enabled target device(s): " + ", ".join(ineligible)
                + "; allow_explicit_run applies only to ordinary plan/run"
            )
    else:
        sched = scheduler_config(config)
        ordered = [sched.get("primary"), *list(sched.get("fallback", []))]
        targets = [
            str(name) for name in ordered
            if name and str(name) in config.devices and config.devices[str(name)].enabled
        ]
        if not targets:
            targets = [name for name, device in config.devices.items() if device.enabled]
    skip_local = bool(getattr(args, "no_local", False))
    probe_plan = make_run_plan(
        cwd=Path.cwd(), config=config,
        target_name=targets[0] if targets else "auto",
        command=command, json_events=args.json,
        allow_default_workload=False,
    )
    project = probe_plan.project
    if _report_unknown_completion_hazard(project.project_id, reporter):
        return EXIT_INTERNAL
    key = command_key(command)
    profile_id = profile_project_id(project.project_id)
    state_root = default_state_root()

    # 1. Local baseline (timed wall on this machine) — unless --no-local.
    if skip_local:
        reporter.event("bench_local_skipped",
                       note="--no-local: not running the job here; assuming offload")
    else:
        reporter.event("bench_local_started", command=" ".join(command), cwd=str(project.local_cwd))
        t0 = time.monotonic()
        try:
            rc = subprocess.run(
                command, cwd=str(project.local_cwd), env=local_command_env()
            ).returncode
        except OSError as exc:
            reporter.event("bench_local_error", message=str(exc))
            rc = None
        local_s = round(time.monotonic() - t0, 3)
        if rc == 0:
            update_profile(state_root, profile_id, key, LOCAL_DEVICE,
                           exec_s=local_s, trip_s=local_s, now=utc_now_iso())
            reporter.event("bench_local", exec_s=local_s, exit_code=rc)
        else:
            reporter.event("bench_local_unrecorded", exec_s=local_s, exit_code=rc,
                           note="non-zero/failed local run not folded into the baseline")

    # 2. Each target via the full remrun trip (cmd_run records its per-device row).
    # A leg only contributes to the verdict if its round-trip actually completed;
    # a remrun-level failure (unreachable/transfer/conflict/internal) recorded no
    # fresh row, so an unrelated stale row must not silently drive the recommendation.
    infra_failures = {
        EXIT_INTERNAL, EXIT_CONFLICT, EXIT_TRANSFER, EXIT_INFRA, EXIT_GUARD
    }
    ran: list[str] = []
    for dev in targets:
        reporter.event("bench_remote_started", device=dev)
        run_args = argparse.Namespace(
            target=dev, auto=False, cmd=command, json=args.json,
            dry_run=False, no_pullback=False, no_telemetry=False,
            workload=None, suppress_default_workload=True,
        )
        rc = cmd_run(run_args, reporter)
        reporter.event("bench_remote_finished", device=dev, exit_code=rc)
        if rc not in infra_failures:
            ran.append(dev)
    failed = [d for d in targets if d not in ran]
    if failed:
        reporter.event("bench_legs_failed", devices=failed,
                       note="round-trip did not complete; excluded from the verdict")

    # 3. Verdict — only from targets whose round-trip completed in THIS bench.
    bias = float(scheduler_config(config).get("offload_bias", 1.25))
    profiles = load_profiles(state_root)
    if skip_local:
        # No local baseline to compare against: recommend the fastest measured
        # target outright (the explicit point of --no-local).
        rec = _best_remote_verdict(profiles, profile_id, key, ran)
    else:
        rec = recommend_offload(profiles, profile_id, key, devices=ran, bias=bias)
    reporter.event("bench_verdict", **rec)
    # If no remote leg completed, the bench gathered no remote data — report failure.
    return EXIT_OK if ran else EXIT_INFRA


def _best_remote_verdict(profiles: dict, project_id: str, key: str,
                         targets: list[str]) -> dict:
    """Verdict for ``bench --no-local``: pick the fastest target by measured
    round-trip and recommend it. 'unknown' when no target produced a trip time
    (e.g. every target was unreachable)."""
    timed: dict[str, float] = {}
    for dev in targets:
        entry = device_profile(profiles, project_id, key, dev)
        if entry and entry.get("trip_s") is not None:
            timed[dev] = float(entry["trip_s"])
    if not timed:
        return {"recommend": "unknown", "basis": "no-local",
                "note": "no target round-trip recorded (targets unreachable?)"}
    best = min(timed, key=timed.get)
    return {"recommend": "remote", "basis": "no-local", "best_device": best,
            "best_trip_s": round(float(timed[best]), 3),
            "note": "local baseline skipped; recommending fastest measured target"}


def cmd_sync(args: argparse.Namespace, reporter: Reporter) -> int:
    """Pull-biased, project-less folder sync for configured output trees.

    Delegates to ``sync.run_sync``; the heavy lifting (manifest + classification)
    is the same engine ``run`` uses, but stateless (no baseline → additive, never
    proposes a destructive delete) and never clobbers a newer remote with an older
    local.
    """
    from . import sync as sync_mod

    config = load_config()
    return sync_mod.run_sync(
        config,
        arg=args.folder,
        device_name=args.device,
        remote_override=args.remote,
        direction=args.direction,
        dry_run=args.dry_run,
        extra_excludes=args.exclude,
        reporter=reporter,
        as_json=args.json,
    )


def cmd_git_sync(args: argparse.Namespace, reporter: Reporter) -> int:
    """Exchange Git history with a peer device using bundles over remrun transport.

    `.git/` stays out of remrun/Syncthing file reconciliation; only Git-created
    bundle files cross the transport, and branches advance by fast-forward only.
    """
    from . import gitsync as gitsync_mod

    config = load_config()
    if args.install_hook:
        return gitsync_mod.install_git_sync_hook(
            config, device_name=args.device, reporter=reporter)
    if args.uninstall_hook:
        return gitsync_mod.uninstall_git_sync_hook(config, reporter=reporter)
    if args.status:
        if not args.device:
            reporter.event("git_sync_error", message="missing device", exit_code=EXIT_INTERNAL)
            return EXIT_INTERNAL
        return gitsync_mod.run_git_sync_status(
            config,
            device_name=args.device,
            branch=args.branch,
            remote_memory_limit_mib=args.remote_memory_limit_mib,
            reporter=reporter,
            as_json=args.json,
        )
    if not args.device:
        reporter.event("git_sync_error", message="missing device", exit_code=EXIT_INTERNAL)
        return EXIT_INTERNAL
    return gitsync_mod.run_git_sync(
        config,
        device_name=args.device,
        direction=args.direction,
        dry_run=args.dry_run,
        branch=args.branch,
        bootstrap=args.bootstrap,
        remote_memory_limit_mib=args.remote_memory_limit_mib,
        reporter=reporter,
        as_json=args.json,
    )


def cmd_status(args: argparse.Namespace, reporter: Reporter) -> int:
    state_root = default_state_root()
    runs_root = state_root / "runs"
    fleet_state = _fleet_state_summary(state_root)
    if not runs_root.exists():
        if args.json:
            print(json.dumps({"runs": [], "fleet_state": fleet_state}, indent=2, sort_keys=True))
            return EXIT_OK
        reporter.event("no_runs", path=str(runs_root))
        return EXIT_OK
    summaries = []
    run_ids = sorted((d.name for d in runs_root.iterdir() if d.is_dir()), reverse=True)
    limit = max(0, args.limit)
    for rid in run_ids:
        if len(summaries) >= limit:
            break
        s = read_json(runs_root / rid / "summary.json") or {"run_id": rid}
        target = s.get("target") or ((s.get("plan") or {}).get("target") or {}).get("name")
        if args.device and target != args.device:
            continue
        summaries.append(s)
    if args.json:
        print(json.dumps({"runs": summaries, "fleet_state": fleet_state}, indent=2, sort_keys=True))
    else:
        if not summaries:
            reporter.event("no_runs", path=str(runs_root), device=args.device)
        for s in summaries:
            print(f"{s.get('run_id')}\texit={s.get('exit_code', '?')}\t"
                  f"pushed={s.get('files_pushed', '?')}\tpulled_post={s.get('files_pulled_post', '?')}\t"
                  f"conflicts={s.get('postrun_conflicts', s.get('conflicts', '?'))}\t"
                  f"peak_rss_mb={s.get('peak_rss_mb', '-')}")
    return EXIT_OK


def cmd_logs(args: argparse.Namespace, reporter: Reporter) -> int:
    runs_root = default_state_root() / "runs"
    if not runs_root.exists():
        reporter.event("no_runs", path=str(runs_root))
        return EXIT_INTERNAL
    if args.run == "last":
        dirs = sorted((d for d in runs_root.iterdir() if d.is_dir()), reverse=True)
        if not dirs:
            reporter.event("no_runs", path=str(runs_root))
            return EXIT_INTERNAL
        target = dirs[0]
    else:
        target = runs_root / args.run
        if not target.exists():
            reporter.event("unknown_run", run=args.run)
            return EXIT_INTERNAL

    if args.json:
        print(json.dumps(read_json(target / "summary.json") or {}, indent=2, sort_keys=True))
        return EXIT_OK
    for name in ("stdout.log", "stderr.log"):
        f = target / name
        if f.exists() and f.read_text(encoding="utf-8"):
            print(f"=== {name} ({target.name}) ===")
            stream = sys.stderr if name == "stderr.log" else sys.stdout
            stream.write(f.read_text(encoding="utf-8"))
    return EXIT_OK


def _positive_number(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


_MEMORY_STOP_REASONS = frozenset({"command_memory_limit", "host_memory_reserve"})


def _stopped_for_memory(guard_result: dict | None, exit_code: object) -> bool:
    """Whether a run ended for memory, so its observed peak is only a lower bound:
    the memory guard stopped it, or it was SIGKILLed (exit 137) as kernel
    out-of-memory killers do."""
    if guard_result is not None and guard_result.get("status") != "ok" and (
        guard_result.get("reason") in _MEMORY_STOP_REASONS
        or guard_result.get("trigger_reason") in _MEMORY_STOP_REASONS
    ):
        return True
    return exit_code == 137


def _record_job_profile(
    plan: RunPlan,
    telemetry: dict | None,
    guard_result: dict | None,
    *,
    exec_s: float | None,
    trip_s: float | None,
    truncated: bool = False,
) -> None:
    """Fold one run's measured cost into the learned job profiles.

    Callers decide admissibility (successful command, attributable pullback), or
    pass ``truncated`` for a run stopped for memory, whose peak is kept only as a
    lower bound. Best-effort storage must never break a valid run.
    """
    try:
        tel = telemetry or {}
        peak_rss_mb = tel.get("peak_rss_mb")
        if not _positive_number(peak_rss_mb):
            guard_peak = (
                guard_result.get("peak_command_bytes")
                if guard_result is not None
                and (truncated or guard_result.get("status") == "ok")
                else None
            )
            peak_rss_mb = (
                guard_peak / MIB
                if isinstance(guard_peak, int)
                and not isinstance(guard_peak, bool)
                and guard_peak > 0
                else None
            )
        update_profile(
            default_state_root(),
            profile_project_id(plan.project.project_id),
            command_key(plan.command),
            plan.target.name,
            peak_rss_mb=peak_rss_mb,
            avg_cpu_pct=tel.get("avg_cpu_pct"),
            exec_s=exec_s,
            trip_s=trip_s,
            now=utc_now_iso(),
            truncated=truncated,
        )
    except Exception:
        pass


def _durable_command_seconds(status: dict[str, object]) -> float | None:
    """The command's runtime on the target's own clock, or None when unproven.

    The target records when the command was confirmed started (``started_at`` on
    the accepted path, ``acknowledged_at`` otherwise) and when it ended. Both are
    target epoch seconds, so controller clock skew and detached time do not count.
    """
    ended = status.get("ended_at")
    began = status.get("started_at")
    if not _positive_number(began):
        began = status.get("acknowledged_at")
    if not (_positive_number(ended) and _positive_number(began)):
        return None
    seconds = float(ended) - float(began)
    return round(seconds, 3) if seconds >= 0 else None


def _durable_record_path(rdir: Path) -> Path:
    return rdir / "durable.json"


def _run_lock(
    plan: RunPlan, run_id: str, reporter: Reporter, *, adopt_dead_run: bool = False
) -> ProjectLock:
    """The lock held by the one process driving a run: launching, waiting on or
    finalizing it.

    An ordinary run is serialized by its project lock. An untransferred or commit run
    takes none, so whoever drives it (the launching ``run`` for its whole life, or
    ``resume`` or ``cancel`` for a durable one) holds a lock keyed to that run alone.
    It never conflicts with the project's own lock, keeps two finalizations of one run
    from racing, tells ``cancel`` that a controller is still waiting, and keeps a live
    run's fence from being abandoned. Dead holders are reclaimed like any project lock.
    """
    return ProjectLock(
        _run_lock_key(plan.project.project_id, plan.transfer_mode, run_id), plan.target.name,
        scope=plan.write_scope if plan.transfer_mode == "safe" else None,
        run_id=run_id, adopt_dead_run=adopt_dead_run, report=reporter.event,
    )


def _run_lock_key(project_id: str, transfer_mode: str, run_id: str) -> str:
    """Whose lock ``_run_lock`` takes: the project's own for an ordinary run."""
    return project_id if transfer_mode == "safe" else run_lock_key(
        project_id, transfer_mode, run_id
    )


def _durable_record_token(record: dict[str, object]) -> str:
    """Return the saved resume token, refusing to invent one from malformed state.

    ``str(record["resume_token"])`` turns a missing or null credential into the
    literal ``"None"`` — a non-empty string that satisfies every later validity
    check and reaches the target looking like a real token.  The target then
    reports an authentication failure, which reads as "the credential was
    rejected" rather than "this controller no longer has one".  A record that
    cannot produce its credential keeps its fence and says why.
    """
    token = record.get("resume_token")
    if not isinstance(token, str) or not token:
        raise TransportError(
            "saved durable record has no usable resume token; "
            "its target state must be resolved by hand"
        )
    return token


def _saved_pullback_scope(saved: dict) -> tuple[list[str], int, list[str]]:
    """The excludes, hash threshold and re-included paths a durable run launched with.

    They decide which remote files are the run's outputs, so they come from the saved
    launch plan, which also holds when the checkout and its config are gone.
    """
    excludes, hash_below_bytes = saved.get("excludes"), saved.get("hash_below_bytes")
    bootstrap = saved.get("bootstrap")
    lock_inputs = (
        bootstrap.get("lock_inputs")
        if isinstance(bootstrap, dict) and bootstrap.get("status") == "bootstrap-needed"
        else []
    )
    if (
        not isinstance(excludes, list) or not all(isinstance(item, str) for item in excludes)
        or isinstance(hash_below_bytes, bool) or not isinstance(hash_below_bytes, int)
        or not isinstance(lock_inputs, list)
        or not all(isinstance(item, dict) and isinstance(item.get("path"), str)
                   for item in lock_inputs)
    ):
        raise UnknownCompletionHazardError("saved durable plan is malformed")
    return excludes, hash_below_bytes, [item["path"] for item in lock_inputs]


def _validate_durable_identity(
    status: dict[str, object], record: dict[str, object], *, require_complete: bool = False
) -> None:
    expected = {
        "run_id": record["run_id"],
        "project_id": record["project_id"],
        "target": record["target"],
        "controller": record["controller"],
        "command_sha256": record["command_sha256"],
    }
    for field, value in expected.items():
        if status.get(field) != value:
            raise DurableStateError(f"durable target state {field} mismatch")
    state = status.get("state")
    if state not in {"launching", "pending", "running", "complete", "failed"}:
        raise DurableStateError("durable target state is invalid")
    if require_complete and state != "complete":
        raise DurableStateError("durable target result is not complete")


def _detached_durable(
    reporter: Reporter,
    summary_path: Path,
    record: dict[str, object],
    status: dict[str, object],
    *,
    reason: str,
    exit_code: int,
) -> int:
    """Stop waiting on an acknowledged durable run without finalizing it.

    ``exit_code`` is EXIT_OK only when the caller asked to stop waiting (``--no-wait``
    or an interrupt); a lost connection is EXIT_INFRA so ``run --durable && next``
    never proceeds as if the job had finished.
    """
    guidance = (
        f"the job keeps running on {record['target']}; run `remrun resume {record['run_id']}` "
        "to wait for it, finalize, and pull its outputs back"
    )
    summary = read_json(summary_path) or {"run_id": record["run_id"]}
    summary.update(
        phase="durable_wait",
        completion_state="detached",
        terminal=False,
        durable_state=status.get("state", "running_or_pending"),
        durable_acknowledged=True,
        detached_reason=reason,
        guidance=guidance,
        plan=record["plan"],
    )
    write_json(summary_path, summary)
    reporter.event(
        "durable_detached",
        run_id=record["run_id"],
        state=status.get("state", "running_or_pending"),
        exit_code=exit_code,
        note=guidance,
    )
    return exit_code


def _running_observation_matches(transport, record: dict[str, object]) -> bool:  # noqa: ANN001
    payload = transport.query_observed_jobs(sample_interval=0.05, timeout=30.0)
    jobs = payload.get("jobs") if isinstance(payload, dict) else None
    if not isinstance(jobs, list):
        raise DurableStateError("observer query returned malformed jobs")
    run_id = observed_job_id(record["run_id"])
    matches = [job for job in jobs if isinstance(job, dict) and job.get("job_id") == run_id]
    if len(matches) != 1:
        return False
    job = matches[0]
    expected = {
        "project": observed_project_id(record["project_id"]),
        "source_controller": record["controller"],
        "target": record["target"],
    }
    for field, value in expected.items():
        if job.get(field) != value:
            raise DurableStateError(f"durable observer {field} mismatch")
    command = job.get("command")
    if not isinstance(command, dict) or command.get("sha256") != record["command_sha256"]:
        raise DurableStateError("durable observer command digest mismatch")
    if job.get("observation_status") == "unknown":
        raise DurableStateError("durable observer ownership is unknown")
    return True


def _cancel_gate(reporter: Reporter, rdir: Path, run_id: str) -> str | None:
    """None when no cancel stands between this run and finalization, else why one does.

    The target reports a cancelled run complete as soon as the observer wrapping it
    exits, which on POSIX is at the first SIGTERM; a member that ignores it runs on
    until the cancel's SIGKILL. So the saved cancel request, re-read from disk because
    another process may be making it, decides: none, or a confirmed stop, proceeds; a
    refusal that signalled nothing proves the completion genuine; a pending request is
    waited on for a bounded time; anything else leaves completion unknown.
    """
    deadline: float | None = None
    while True:
        record = read_json(_durable_record_path(rdir))
        if not isinstance(record, dict):
            return "the saved durable record is missing"
        cancel = record.get("cancel")
        if cancel is None:
            return None
        if not isinstance(cancel, dict):
            return "the saved cancel request is malformed"
        outcome = cancel.get("owned_job_cancelled")
        if outcome is True or (outcome is False and cancel.get("signals_sent") is False):
            return None
        if outcome is not None:
            return (
                "a cancel signalled the job but the target did not confirm that all of "
                "its processes are gone"
            )
        if deadline is None:
            deadline = time.monotonic() + DURABLE_CANCEL_PENDING_SECONDS
            reporter.event(
                "cancel_pending", run_id=run_id, wait_s=DURABLE_CANCEL_PENDING_SECONDS,
                note="waiting for the cancel to confirm the job's processes are gone",
            )
        if time.monotonic() >= deadline:
            return "a cancel request has not recorded whether it stopped the job"
        time.sleep(0.5)


def _finalize_durable_run(
    *,
    args: argparse.Namespace,
    reporter: Reporter,
    plan: RunPlan,
    transport,
    remote_root: str,
    run_id: str,
    rdir: Path,
    summary_path: Path,
    policy: RetentionPolicy,
    record: dict[str, object],
) -> int:
    existing = read_json(summary_path)
    if (
        isinstance(existing, dict)
        and existing.get("completion_state") == "complete"
        and existing.get("terminal") is True
    ):
        code = existing.get("exit_code")
        if isinstance(code, int) and not isinstance(code, bool):
            return code
        raise UnknownCompletionHazardError("completed durable summary has no valid exit code")

    untransferred = plan.transfer_mode == "none"
    commit = plan.transfer_mode == "commit"
    per_run = plan.transfer_mode != "safe"
    blocked = _cancel_gate(reporter, rdir, run_id)
    if blocked is not None:
        guidance = (
            f"if that `remrun cancel {run_id}` is still running, run `remrun resume "
            f"{run_id}` after it ends; otherwise use a read-only "
            "process/artifact probe to prove the command's processes ended, then run "
            f"`remrun resolve-unknown {run_id} --confirmed-ended`"
        )
        summary = existing if isinstance(existing, dict) else {"run_id": run_id}
        summary.update(
            phase="durable_wait", completion_state="unknown", terminal=True,
            error=blocked, guidance=guidance, durable=True, plan=record["plan"],
        )
        write_json(summary_path, summary)
        reporter.event("completion_unknown", run_id=run_id, reason=blocked, guidance=guidance)
        return EXIT_INFRA

    payload = transport.durable_status(
        run_id, _durable_record_token(record), include_logs=True
    )
    if not isinstance(payload, dict) or not isinstance(payload.get("status"), dict):
        raise TransportError("durable result payload is malformed")
    status = payload["status"]
    _validate_durable_identity(status, record, require_complete=True)
    execution = record.get("execution")
    if not isinstance(execution, dict):
        raise UnknownCompletionHazardError("saved durable execution metadata is missing")
    verify_fields: dict[str, object] = (
        {"verify": record.get("verify")} if untransferred
        else {"source": record.get("source"), "work": record.get("work")} if commit
        else {}
    )
    work = record.get("work") if commit else None
    if commit and not (
        isinstance(work, dict)
        and all(isinstance(work.get(key), str) for key in ("id", "path", "tree"))
    ):
        raise UnknownCompletionHazardError("saved commit-run work record is malformed")
    try:
        result = finalize_durable_result(payload, execution)
    except CommandNotStartedError as exc:
        clear_unknown_completion_hazard(
            plan.project.project_id, run_id, per_run=per_run
        )
        if work is not None:  # proved never started: its tree goes
            remove_commit_work(
                transport, plan.target.name, {**work, "state": "pending_removal"},
                reporter.event,
            )
        reporter.event("command_rejected", phase="durable_exec", message=str(exc))
        write_json(summary_path, {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "started_at": record["started_at"],
            "ended_at": utc_now_iso(),
            "error": str(exc),
            "phase": "durable_exec",
            "completion_state": "not_started",
            "command_started": False,
            "terminal": True,
            "exit_code": EXIT_INFRA,
            "durable": True,
            "plan": record["plan"],
        })
        try:
            transport.durable_cleanup(run_id, _durable_record_token(record))
        except TransportError as cleanup_exc:
            reporter.event(
                "durable_cleanup_deferred", run_id=run_id, message=str(cleanup_exc)
            )
        return EXIT_INFRA

    if plan.admission is not None and _checkpoint_unknown_result(result, summary_path, reporter):
        return EXIT_INFRA
    command_exit_code_checkpoint = (
        result.memory_guard.get("command_exit_code")
        if isinstance(result.memory_guard, dict)
        else result.exit_code
    )
    guarded_started = (
        result.memory_guard.get("command_started")
        if isinstance(result.memory_guard, dict)
        else status.get("command_started")
    )
    write_json(summary_path, {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "started_at": record["started_at"],
        "phase": "finalize" if untransferred or bool(record["no_pullback"]) else "pullback",
        "completion_state": "command_complete",
        "command_started": guarded_started,
        "command_exit_code": command_exit_code_checkpoint,
        "terminal": False,
        "durable": True,
        "bootstrap": record.get("bootstrap"),
        **verify_fields,
        "plan": record["plan"],
    })

    if commit and plan.admission is not None:
        _release_admission(plan.admission, plan.project.project_id, [run_id], reporter,
                           target=plan.target.name)

    # Cleaning the target deletes its copy of the logs, so they must be durable here
    # first. Otherwise the target keeps its record and a later `resume` retries.
    try:
        for log_name, text in (("stdout.log", result.stdout), ("stderr.log", result.stderr)):
            write_text_atomic(rdir / log_name, cap_text(text, policy.max_log_bytes), durable=True)
    except OSError as exc:
        error = f"the run's logs could not be saved on this controller: {exc}"
        guidance = (
            f"the target keeps the logs and outputs; free space or fix access in {rdir} "
            f"and run `remrun resume {run_id}`"
        )
        reporter.event("journal_failed", run_id=run_id, message=error, guidance=guidance)
        try:
            write_json(summary_path, {
                "run_id": run_id,
                "project_id": plan.project.project_id,
                "target": plan.target.name,
                "phase": "journal",
                "completion_state": "finalization_failed",
                "terminal": True,
                "exit_code": EXIT_INFRA,
                "command_exit_code": command_exit_code_checkpoint,
                "error": error,
                "guidance": guidance,
                "durable": True,
                **verify_fields,
                "plan": record["plan"],
            })
        except OSError:
            pass  # the command_complete checkpoint above keeps the run resumable
        return EXIT_INFRA
    if result.stdout:
        sys.stdout.write(result.stdout)
        sys.stdout.flush()
    if result.stderr:
        sys.stderr.write(result.stderr)
        sys.stderr.flush()

    guard_result = result.memory_guard if isinstance(result.memory_guard, dict) else None
    guard_status = guard_result.get("status") if guard_result is not None else None
    guard_failed = guard_result is not None and guard_status != "ok"
    command_exit_code = (
        guard_result.get("command_exit_code") if guard_result is not None else result.exit_code
    )
    if guard_result is not None:
        reporter.event(
            "memory_guard",
            status=guard_status,
            reason=guard_result.get("reason"),
            command_started=guard_result.get("command_started"),
            command_exit_code=command_exit_code,
            peak_command_bytes=guard_result.get("peak_command_bytes"),
            min_host_available_bytes=guard_result.get("min_host_available_bytes"),
            cleanup_complete=guard_result.get("cleanup_complete"),
        )

    backup_root = conflict_dir(run_id) / "backup"
    post = None
    commit_final = None
    refusal = None
    if commit or (not untransferred and not record["no_pullback"]):
        root = plan.project.local_project_root
        refusal = checkout_refusal(root, record.get("checkout"))
        if refusal is None and plan.checkout_unavailable:
            refusal = f"pullback refused: saved checkout {root} reappeared during this recovery"

    def delivery_failed(
        error: str, outputs: str | None = None, settled: dict[str, Any] | None = None,
    ) -> int:
        # The fence, the target's record and the outputs all stay, so a later `resume`
        # retries delivery from this point.
        failed_exit = EXIT_GUARD if guard_failed else EXIT_TRANSFER
        settled = settled or {}
        reporter.event("transfer_error", phase="pullback", message=error, **settled)
        summary = {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "phase": "pullback",
            "completion_state": "finalization_failed",
            "terminal": True,
            "exit_code": failed_exit,
            "command_exit_code": command_exit_code,
            "error": error,
            **settled,
            "durable": True,
            **verify_fields,
            "plan": record["plan"],
        }
        if outputs is not None:
            restore = (
                f"restore the original checkout at {plan.project.local_project_root} and run "
                f"`remrun resume {run_id}` to deliver them, or "
                if isinstance(record.get("checkout"), str) else ""
            )
            summary["guidance"] = (
                f"outputs remain at {outputs} on {plan.target.name}; {restore}recover them "
                f"by hand and clear the fence with `remrun resolve-unknown {run_id} "
                "--confirmed-ended`. Clearing the fence leaves this run's durable record, "
                f"the `durable-runs/{run_id}` folder under `{plan.target.state_root}` on "
                f"{plan.target.name}: no remrun command removes it afterwards, and it counts "
                "toward that target's limit on durable runs, so delete it by hand once the "
                "outputs are recovered"
            )
            reporter.event("pullback_refused", run_id=run_id, guidance=summary["guidance"])
        write_json(summary_path, summary)
        return failed_exit

    try:
        pre_local = read_manifest(rdir / "pre_local_manifest.json")
        pre_remote = read_manifest(rdir / "pre_remote_manifest.json")
    except ManifestFormatError as exc:
        # A malformed launch record attributes nothing: deliver and delete nothing, and
        # keep the fence so the outputs stay protected.
        return delivery_failed(f"a stored run manifest is malformed: {exc}")
    if untransferred:
        # No launch manifests exist for this run (both read back empty), so a pullback
        # here would treat every target path as a command output. Outputs stay put.
        pass
    elif commit:
        if refusal is not None:
            retained = retain_commit_work(plan, run_id, work, refusal, reporter.event)
            verify_fields["work"] = {**work, "state": retained, "reason": refusal}
            return delivery_failed(refusal, work["tree"])
        try:
            commit_final = finalize_commit_outputs(
                transport=transport, plan=plan, checkout=record["checkout"], run_id=run_id,
                rdir=rdir, work=work, policy=policy,
                command_clean=not guard_failed and result.exit_code == 0,
                command_note=(
                    f"memory guard {guard_status}" if guard_failed
                    else f"command exited {result.exit_code}"
                ),
                report=reporter.event,
            )
        except TransportError as exc:
            # The fence (and the output lease) stands, so `resume` retries this pullback.
            return delivery_failed(str(exc), settled=_settled_pullback(exc))
        post = commit_final.post
        verify_fields = {**verify_fields, "work": commit_final.work}
        for rel in post.conflicts:
            reporter.event(
                "postrun_conflict", path=rel, saved=str(conflict_dir(run_id) / "remote" / rel),
            )
    elif not bool(record["no_pullback"]):
        # The target's tree is shared and keeps changing, so what the command left there
        # is captured once, when its completion is first seen, and only that is delivered.
        completion_path = rdir / "completion_remote_manifest.json"
        try:
            if not completion_path.is_file():
                excludes, hash_below_bytes, include_paths = _saved_pullback_scope(record["plan"])
                write_manifest(completion_path, completion_manifest(
                    transport=transport, remote_root=remote_root, excludes=excludes,
                    hash_below_bytes=hash_below_bytes, include_paths=include_paths,
                    pre_remote_manifest=pre_remote,
                ))
            if refusal is not None:
                return delivery_failed(refusal, remote_root)
            post = postrun_pullback(
                transport=transport,
                local_root=plan.project.local_project_root,
                checkout=record["checkout"],
                remote_root=remote_root,
                excludes=plan.excludes,
                hash_below_bytes=plan.hash_below_bytes,
                pre_remote_manifest=pre_remote,
                pre_local_manifest=pre_local,
                backup_root=backup_root,
                conflict_remote_root=conflict_dir(run_id) / "remote",
                backup_below_bytes=policy.backup_below_bytes,
                write_scope_paths=plan.write_scope_paths or None,
                include_paths=(
                    plan.bootstrap.lock_inputs
                    if plan.bootstrap is not None and plan.bootstrap.status == "bootstrap-needed"
                    else ()
                ),
                report=reporter.event,
                post_remote_manifest=read_manifest(completion_path),
            )
        except ManifestFormatError as exc:
            return delivery_failed(f"the run's completion record is malformed: {exc}")
        except TransportError as exc:
            return delivery_failed(str(exc), settled=_settled_pullback(exc))
        write_manifest(rdir / "post_remote_manifest.json", post.post_remote_manifest)
        if post.conflicts:
            for rel in post.conflicts:
                reporter.event(
                    "postrun_conflict", path=rel,
                    saved=str(conflict_dir(run_id) / "remote" / rel),
                )
        elif post.next_baseline is not None:
            write_baseline(
                plan.target.name,
                plan.project.project_id,
                post.next_baseline.local_manifest,
                post.next_baseline.remote_manifest,
            )
    else:
        write_baseline(plan.target.name, plan.project.project_id, pre_local, pre_remote)

    postrun_unresolved = bool(post and post.conflicts) or bool(
        commit_final and commit_final.unresolved
    )
    if guard_failed:
        final_exit = EXIT_GUARD
    elif result.exit_code != 0:
        final_exit = result.exit_code
    elif postrun_unresolved:
        final_exit = EXIT_CONFLICT
    else:
        final_exit = EXIT_OK

    # A durable run's controller may have been detached for hours, so its own wall
    # clock says nothing about the job. Report the command's runtime as the target
    # recorded it, or None when the target did not record both ends.
    duration = _durable_command_seconds(status)
    checkpoint = {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "exit_code": final_exit,
        "command_exit_code": command_exit_code,
        "started_at": record["started_at"],
        "ended_at": utc_now_iso(),
        "completion_state": "finalization_complete",
        "terminal": False,
        "duration_sec": duration,
        "files_pulled_post": len(post.pulled) if post else 0,
        "files_skipped_identical_post": len(post.skipped_identical) if post else 0,
        "postrun_conflicts": len(post.conflicts) if post else 0,
        "telemetry": result.telemetry,
        "memory_guard": guard_result,
        "durable": True,
        "bootstrap": record.get("bootstrap"),
        **verify_fields,
        "plan": record["plan"],
    }
    if commit_final is not None and commit_final.undelivered:
        # An output not cleanly delivered lives only in the retained tree: the fence
        # stays, and the summary goes straight to complete, so `resume` never reaches
        # the finalization_complete step that clears it.
        checkpoint["guidance"] = _kept_lease_guidance(
            run_id, plan, work["tree"],
            _undelivered_outputs_why(command_exit_code, commit_final.undelivered),
        )
        reporter.event("output_lease_kept", run_id=run_id, guidance=checkpoint["guidance"])
    else:
        write_json(summary_path, checkpoint, durable=True)
        if not clear_unknown_completion_hazard(
            plan.project.project_id, run_id, per_run=per_run
        ):
            raise UnknownCompletionHazardError(
                f"durable completion fence changed before finalization for {run_id!r}"
            )
    checkpoint["completion_state"] = "complete"
    checkpoint["terminal"] = True
    # Durable before the target's record (and its copy of the logs) is cleaned below.
    write_json(summary_path, checkpoint, durable=True)
    # Same admission rule as an ordinary run: only a successful command with a
    # positively attributable pullback (none for an untransferred run) is evidence of
    # a reusable job cost. The trip time is not comparable (the controller may have
    # been detached), so only the target-measured command time is learned.
    pullback_attributable = untransferred or commit_final is not None or (
        not bool(record["no_pullback"])
        and post is not None
        and not post.conflicts
        and post.next_baseline is not None
    )
    if (
        not guard_failed
        and result.exit_code == 0
        and final_exit == EXIT_OK
        and pullback_attributable
        and duration is not None
    ):
        _record_job_profile(
            plan, result.telemetry, guard_result, exec_s=duration, trip_s=None
        )
    elif _stopped_for_memory(guard_result, command_exit_code):
        _record_job_profile(
            plan, result.telemetry, guard_result, exec_s=None, trip_s=None, truncated=True
        )
    reporter.event(
        "command_finished",
        exit_code=final_exit,
        command_exit_code=command_exit_code,
        durable=True,
    )
    if commit_final is not None:
        # After the checkpoint, so a crash here can never re-run the pullback against a
        # removed tree: resume sees the checkpoint and only retries this removal.
        checkpoint["work"] = remove_commit_work(
            transport, plan.target.name, commit_final.work, reporter.event
        )
        write_json(summary_path, checkpoint)
    try:
        transport.durable_cleanup(run_id, _durable_record_token(record))
    except TransportError as exc:
        reporter.event("durable_cleanup_deferred", run_id=run_id, message=str(exc))
    else:
        checkpoint["durable_cleanup_complete"] = True
        write_json(summary_path, checkpoint)
    return final_exit


def _poll_durable(
    *,
    args: argparse.Namespace,
    reporter: Reporter,
    plan: RunPlan,
    transport,
    remote_root: str,
    run_id: str,
    rdir: Path,
    summary_path: Path,
    policy: RetentionPolicy,
    record: dict[str, object],
    initial_status: dict[str, object],
    no_wait: bool = False,
) -> int:
    status = initial_status
    acknowledged = bool(status.get("acknowledged"))
    ownership_checked = False
    # durable.json keeps the run's --verify proof (or its commit source and tree); a
    # summary rewritten here after a failure must not lose it.
    saved = {key: record[key] for key in ("verify", "source", "work") if key in record}
    if acknowledged:
        reporter.event("durable_acknowledged", run_id=run_id, state=status.get("state"))
    if status.get("detached_after_ack") and acknowledged:
        # The launch stream dropped, but an authenticated status read already
        # succeeded, so the target is reachable: keep waiting rather than detach.
        reporter.event(
            "durable_launch_reconnected", run_id=run_id, state=status.get("state")
        )
    # Separate budgets: a working status read must not reset the ownership check's.
    failure_since: dict[str, float] = {}
    failures: dict[str, int] = {}
    poll_delay = 1.0

    def retry_read(kind: str, exc: TransportError) -> bool:
        """Schedule a backed-off re-read; False once this read's retry budget is spent.

        The wait itself happens in the poll's sleep below, where an interrupt after
        acknowledgement still detaches cleanly.
        """
        nonlocal poll_delay
        now = time.monotonic()
        since = failure_since.setdefault(kind, now)
        failures[kind] = failures.get(kind, 0) + 1
        if now - since >= DURABLE_STATUS_RETRY_SECONDS:
            return False
        poll_delay = min(30.0, 2.0 ** min(failures[kind], 5))
        reporter.event(
            "durable_status_retry",
            run_id=run_id,
            read=kind,
            attempt=failures[kind],
            retry_in_s=poll_delay,
            message=str(exc),
        )
        return True

    while True:
        _validate_durable_identity(status, record)
        state = status.get("state")
        if state == "complete":
            return _finalize_durable_run(
                args=args, reporter=reporter, plan=plan, transport=transport,
                remote_root=remote_root, run_id=run_id, rdir=rdir,
                summary_path=summary_path, policy=policy, record=record,
            )
        if state == "failed":
            write_json(summary_path, {
                "run_id": run_id,
                "phase": "durable_wait",
                "completion_state": "unknown",
                "terminal": True,
                "error": status.get("error", "durable target state failed closed"),
                "durable": True,
                **saved,
                "plan": record["plan"],
            })
            reporter.event(
                "completion_unknown",
                run_id=run_id,
                guidance=(
                    "target durable state is missing, corrupt, mismatched, or "
                    "ambiguous; do not retry user code"
                ),
            )
            return EXIT_INFRA
        if state == "running" and acknowledged and not ownership_checked:
            try:
                if not _running_observation_matches(transport, record):
                    status = transport.durable_status(
                        run_id, _durable_record_token(record)
                    )
                    _validate_durable_identity(status, record)
                    if status.get("state") != "complete":
                        raise DurableStateError(
                            "durable state says running but the exact observer "
                            "ownership row is absent"
                        )
                    continue
                ownership_checked = True
            except DurableStateError as exc:
                write_json(summary_path, {
                    "run_id": run_id,
                    "phase": "durable_wait",
                    "completion_state": "unknown",
                    "terminal": True,
                    "error": str(exc),
                    "durable": True,
                    **saved,
                    "plan": record["plan"],
                })
                reporter.event(
                    "completion_unknown", run_id=run_id,
                    guidance=(
                        "authenticated durable state or observer ownership failed "
                        "validation; do not retry user code"
                    ),
                )
                return EXIT_INFRA
            except TransportError as exc:
                # Retried on the next pass, after the poll below waits out the backoff.
                if not retry_read("ownership", exc):
                    return _detached_durable(
                        reporter, summary_path, record, status, reason=str(exc),
                        exit_code=EXIT_INFRA,
                    )
        if no_wait and acknowledged:
            return _detached_durable(
                reporter, summary_path, record, status, reason="resume requested --no-wait",
                exit_code=EXIT_OK,
            )
        try:
            time.sleep(poll_delay)
            next_status = transport.durable_status(
                run_id, _durable_record_token(record)
            )
            _validate_durable_identity(next_status, record)
            status = next_status
            failure_since.pop("status", None)
            failures.pop("status", None)
            poll_delay = 1.0
            if status.get("acknowledged") and not acknowledged:
                acknowledged = True
                reporter.event(
                    "durable_acknowledged",
                    run_id=run_id,
                    state=status.get("state"),
                )
        except KeyboardInterrupt:
            if acknowledged:
                return _detached_durable(
                    reporter, summary_path, record, status,
                    reason="controller interrupted after acknowledgement",
                    exit_code=EXIT_OK,
                )
            raise
        except DurableStateError as exc:
            write_json(summary_path, {
                "run_id": run_id,
                "phase": "durable_wait",
                "completion_state": "unknown",
                "terminal": True,
                "error": str(exc),
                "durable": True,
                **saved,
                "plan": record["plan"],
            })
            reporter.event(
                "completion_unknown",
                run_id=run_id,
                guidance=(
                    "authenticated durable state or observer ownership failed "
                    "validation; do not retry user code"
                ),
            )
            return EXIT_INFRA
        except TransportError as exc:
            if retry_read("status", exc):
                continue
            if acknowledged:
                return _detached_durable(
                    reporter, summary_path, record, status, reason=str(exc),
                    exit_code=EXIT_INFRA,
                )
            reporter.event(
                "completion_unknown",
                run_id=run_id,
                guidance=(
                    "connection lost before durable acknowledgement; do not retry "
                    "user code"
                ),
            )
            write_json(summary_path, {
                "run_id": run_id,
                "phase": "durable_launch",
                "completion_state": "unknown",
                "terminal": True,
                "error": str(exc),
                "durable": True,
                **saved,
                "plan": record["plan"],
            })
            return EXIT_INFRA


def _run_durable_locked(
    *,
    args: argparse.Namespace,
    reporter: Reporter,
    plan: RunPlan,
    transport,
    runenv: RunEnv,
    remote_root: str,
    remote_cwd: str,
    run_id: str,
    rdir: Path,
    summary_path: Path,
    started_at: str,
    t0: float,
    policy: RetentionPolicy,
    telemetry_default: bool,
    pre,
    backup_root: Path,
    memory_reservation: MemoryReservation | None,
    begin_dispatch: Callable[[], None],
    bootstrap_result=None,
    command: list[str] | None = None,
    verify_fields: dict[str, object] | None = None,
    work: CommitWork | None = None,
    checkout: str | None,
) -> int:
    del t0, pre, backup_root
    untransferred = plan.transfer_mode == "none"
    # Untransferred and commit runs fence only themselves.
    per_run = plan.transfer_mode != "safe"
    verify_fields = verify_fields or {}
    dispatch_command = list(command if command is not None else plan.command)
    if not untransferred:  # an untransferred run never writes into the target's tree
        transport.ensure_remote_dir(remote_cwd)
    resume_token = secrets.token_urlsafe(32)
    source_controller = controller_label()
    observation = JobObservation.for_command(
        job_id=run_id,
        project=plan.project.project_id,
        target=plan.target.name,
        phase="command",
        command=dispatch_command,
        declared_label=getattr(args, "label", None),
        source_controller=source_controller,
    )
    record: dict[str, object] = {
        "schema": 1,
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "controller": source_controller,
        "command_sha256": observation.command_sha256,
        "resume_token": resume_token,
        "started_at": started_at,
        "remote_root": remote_root,
        "remote_cwd": remote_cwd,
        "no_pullback": bool(args.no_pullback),
        "checkout": checkout,
        "plan": plan.as_dict(),
        "bootstrap": bootstrap_result.as_dict() if bootstrap_result is not None else None,
        "execution": None,
        **verify_fields,
    }
    write_json(_durable_record_path(rdir), record)
    try:
        hazard = _publish_completion_fence(
            reporter=reporter, plan=plan, run_id=run_id, summary_path=summary_path,
            started_at=started_at, verified=list(verify_fields.get("verify") or []),
        )
    except (_PreflightConflict, LockError, UnknownCompletionHazardError):
        # Refused before launch: a run that never started keeps no launch record.
        _durable_record_path(rdir).unlink(missing_ok=True)
        raise
    write_json(summary_path, {
        "run_id": run_id,
        "project_id": plan.project.project_id,
        "target": plan.target.name,
        "command": plan.command,
        "started_at": started_at,
        "phase": "durable_launch",
        "completion_state": "unknown",
        "command_started": None,
        "terminal": False,
        "guidance": _unknown_completion_guidance(hazard, per_run=per_run),
        "durable": True,
        **verify_fields,
        "plan": plan.as_dict(),
    })
    telemetry_on = telemetry_default and not args.no_telemetry
    reporter.event("durable_launch", run_id=run_id, target=plan.target.name)
    try:
        begin_dispatch()
        status, execution = transport.launch_durable(
            dispatch_command,
            remote_cwd,
            run_id=run_id,
            resume_token=resume_token,
            observation=observation,
            controller=source_controller,
            project_id=plan.project.project_id,
            max_log_bytes=policy.max_log_bytes,
            created_at=started_at,
            env=runenv.env,
            path_prepend=runenv.path_prepend,
            telemetry=telemetry_on,
            telemetry_request=None,
            memory_reservation=memory_reservation,
        )
    except CommandNotStartedError as exc:
        clear_unknown_completion_hazard(
            plan.project.project_id, run_id, per_run=per_run
        )
        if work is not None:
            work.dispatched = False  # proved never started: its tree is removed
        reporter.event(
            "durable_prestart_refused", run_id=run_id, target=plan.target.name,
            detail=str(exc),
        )
        write_json(summary_path, {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "started_at": started_at,
            "phase": "durable_prestart_refused",
            "completion_state": "not_started",
            "command_started": False,
            "terminal": True,
            "exit_code": EXIT_INFRA,
            "error": str(exc),
            "durable": True,
            "plan": plan.as_dict(),
        })
        return EXIT_INFRA
    except DurablePrestartError as exc:
        clear_unknown_completion_hazard(
            plan.project.project_id, run_id, per_run=per_run
        )
        if work is not None:
            work.dispatched = False  # proved never started: its tree is removed
        reporter.event(
            "durable_prestart_refused", run_id=run_id, target=plan.target.name,
            detail=str(exc),
        )
        write_json(summary_path, {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "started_at": started_at,
            "phase": "durable_prestart_refused",
            "completion_state": "not_started",
            "command_started": False,
            "terminal": True,
            "exit_code": exc.exit_code,
            "error": str(exc),
            "durable": True,
            "plan": plan.as_dict(),
        })
        return exc.exit_code
    except TransportError as exc:
        reporter.event(
            "completion_unknown",
            run_id=run_id,
            guidance=(
                "connection or target state failed before positive durable "
                "acknowledgement; do not retry user code"
            ),
        )
        write_json(summary_path, {
            "run_id": run_id,
            "project_id": plan.project.project_id,
            "target": plan.target.name,
            "command": plan.command,
            "phase": "durable_launch",
            "completion_state": "unknown",
            "terminal": True,
            "error": str(exc),
            "durable": True,
            **verify_fields,
            "plan": plan.as_dict(),
        })
        return EXIT_INFRA
    record["execution"] = execution
    record["last_target_status"] = status
    write_json(_durable_record_path(rdir), record)
    return _poll_durable(
        args=args, reporter=reporter, plan=plan, transport=transport,
        remote_root=remote_root, run_id=run_id, rdir=rdir,
        summary_path=summary_path, policy=policy, record=record,
        initial_status=status,
    )


def _load_resume_plan(
    run_id: str,
) -> tuple[RunPlan, dict[str, object], Path, Path, object]:
    rdir = run_dir(run_id)
    record = read_json(_durable_record_path(rdir))
    if (
        not isinstance(record, dict)
        or record.get("schema") != 1
        or record.get("run_id") != run_id
    ):
        raise UnknownCompletionHazardError(
            f"durable controller state is missing or malformed for {run_id!r}; without it "
            "nothing can be delivered, so once the command has ended run "
            f"`remrun resolve-unknown {run_id} --confirmed-ended`"
        )
    saved_plan = record.get("plan")
    if not isinstance(saved_plan, dict):
        raise UnknownCompletionHazardError("saved durable plan is missing")
    saved_project = saved_plan.get("project")
    saved_target = saved_plan.get("target")
    command = saved_plan.get("command")
    if (
        not isinstance(saved_project, dict)
        or not isinstance(saved_target, dict)
        or not isinstance(command, list)
    ):
        raise UnknownCompletionHazardError("saved durable plan is malformed")
    # Why the target was chosen and the run's label describe the run; they are carried,
    # while every field that decides what runs where must still rebuild exactly.
    saved_reason, saved_label = saved_plan.get("target_reason"), saved_plan.get("label")
    if not all(value is None or isinstance(value, str) for value in (saved_reason, saved_label)):
        raise UnknownCompletionHazardError("saved durable plan is malformed")
    # So is the admission grant the run holds until it is proven to have ended.
    saved_admission = saved_plan.get("admission")
    if saved_admission is not None and not isinstance(saved_admission, dict):
        raise UnknownCompletionHazardError("saved durable plan is malformed")
    # The run's transfer mode and its verified, output and input files are part of what
    # ran, so they come from the saved plan, never from today's [transfer] mode default.
    saved_mode = saved_plan.get("transfer_mode")
    saved_paths = {
        key: saved_plan.get(key, []) for key in ("verify", "outputs", "inputs")
    }
    if not isinstance(saved_mode, str) or not all(
        isinstance(paths, list) and all(isinstance(path, str) for path in paths)
        for paths in saved_paths.values()
    ):
        raise UnknownCompletionHazardError("saved durable plan is malformed")
    config = load_config()
    project_id = record.get("project_id")
    if (not isinstance(project_id, str) or not project_id
            or project_id != saved_project.get("project_id")
            or not isinstance(saved_target.get("name"), str)
            or record.get("target") != saved_target.get("name")
            or not isinstance(record.get("no_pullback"), bool)
            or not all(isinstance(token, str) for token in command)):
        raise UnknownCompletionHazardError("saved durable identity is malformed")
    base = project_root_base(config)
    root = (base / project_id).resolve()
    local_cwd = Path(str(saved_project.get("local_cwd", "")))
    if (not root.is_relative_to(base) or root == base
            or root.relative_to(base).as_posix() != project_id
            or str(root) != saved_project.get("local_project_root")
            or local_cwd != local_cwd.resolve() or not local_cwd.is_relative_to(root)
            or local_cwd.relative_to(root).as_posix() != saved_project.get("relative_cwd")):
        raise UnknownCompletionHazardError("saved durable project path does not match its identity")
    if checkout_refusal(root, record.get("checkout")) is None:
        plan = make_run_plan(
            cwd=local_cwd, config=config, target_name=saved_target["name"],
            command=command, scope_name=saved_plan.get("write_scope"), json_events=False,
            requested_workload=None, allow_default_workload=False, transfer_mode=saved_mode,
            verify=saved_paths["verify"], outputs=saved_paths["outputs"], inputs=saved_paths["inputs"],
            # What the outputs cover is part of what ran: a run saved without its scope
            # covers what its outputs literally name.
            literal_outputs=saved_mode == "commit" and "output_scope" not in saved_plan,
        )
        plan = replace(plan, target_reason=saved_reason, label=saved_label, admission=saved_admission)
        if plan.as_dict() != saved_plan:
            raise UnknownCompletionHazardError(
                "current project/config no longer matches the exact saved durable plan"
            )
    else:
        # The original checkout is missing, replaced, or was never identified. Only the
        # recovery lock, target and admission grant are actionable: logs and exit status
        # are recovered, and delivery waits for that checkout (see _finalize_durable_run).
        # The serialized launch plan remains authoritative in every recovery checkpoint.
        target = config.devices.get(saved_target["name"])
        scope = saved_plan.get("write_scope")
        if (target is None or saved_mode not in TRANSFER_MODES
                or (scope is not None and not isinstance(scope, str))):
            raise UnknownCompletionHazardError("saved durable plan is malformed")
        plan = RunPlan(
            target=target, project=ProjectContext(root, project_id, saved_project["relative_cwd"],
                                                  local_cwd),
            command=command, transfer_mode=saved_mode, project_config_path=None,
            write_scope=scope, admission=saved_admission, checkout_unavailable=True,
        )
        if plan.as_dict()["target"] != saved_target:
            raise UnknownCompletionHazardError("current target differs from saved durable target")
    if plan.target.kind not in {"ssh-posix", "ssh-powershell"}:
        raise UnknownCompletionHazardError("saved durable target transport is unsupported")
    saved_controller = record.get("controller")
    if not isinstance(saved_controller, str) or controller_label() != saved_controller:
        raise UnknownCompletionHazardError(
            "resume is restricted to the controller that created the durable run"
        )
    summary_path = rdir / "summary.json"
    return plan, record, rdir, summary_path, config


def _retry_commit_work_removal(
    plan: RunPlan, summary: dict, summary_path: Path, reporter: Reporter
) -> None:
    """Finish removing a finalized commit run's clean tree, or retry a failed removal."""
    work = summary.get("work")
    if (
        plan.transfer_mode != "commit"
        or not isinstance(work, dict)
        or work.get("state") not in {"pending_removal", "remove_failed"}
    ):
        return
    summary["work"] = remove_commit_work(
        make_transport(plan.target), plan.target.name, work, reporter.event
    )
    write_json(summary_path, summary)


def cmd_resume(args: argparse.Namespace, reporter: Reporter) -> int:
    if _abandoned_run(args.run_id) is not None:
        return _report_abandoned(args.run_id, reporter)
    plan, record, rdir, summary_path, config = _load_resume_plan(args.run_id)
    code = _finalized_exit_code(plan, args.run_id, summary_path)
    if code is not None:
        # Nothing is left to write, so no lock is taken: another live run of the
        # project cannot make this answer fail.
        reporter.event("durable_already_finalized", run_id=args.run_id, exit_code=code)
        return code
    # Everything else owns the run, as settling an expired fence does, so neither acts
    # on a decision the other has overtaken.
    lock = _run_lock(plan, args.run_id, reporter, adopt_dead_run=True).acquire()
    try:
        return _resume_owned(args, reporter, plan, record, rdir, summary_path, config)
    finally:
        lock.release()


def _finalized_exit_code(plan: RunPlan, run_id: str, summary_path: Path) -> int | None:
    """The saved exit code of a run whose receipt leaves `resume` nothing to write:
    complete and terminal, its target record cleaned up, no private tree removal
    outstanding, its grant released, and no fence naming it. Read without any lock;
    None whenever anything is left, unreadable or malformed."""
    try:
        summary = read_json(summary_path)
        if not (isinstance(summary, dict) and summary.get("completion_state") == "complete"
                and summary.get("terminal") is True
                and summary.get("durable_cleanup_complete") is True):
            return None
        code, work = summary.get("exit_code"), summary.get("work")
        if (isinstance(code, bool) or not isinstance(code, int)
                or (isinstance(work, dict)
                    and work.get("state") in {"pending_removal", "remove_failed"})
                or (plan.admission is not None and not _grant_released(run_id, plan.admission))):
            return None
        project_id = plan.project.project_id
        if (read_unknown_completion_hazard(project_id) or {}).get("run_id") == run_id or (
            read_unknown_completion_hazard(project_id, run_id=run_id) is not None
        ):
            return None
    except (OSError, ValueError, UnknownCompletionHazardError):
        return None
    return code


def _resume_owned(
    args: argparse.Namespace, reporter: Reporter, plan: RunPlan, record: dict,
    rdir: Path, summary_path: Path, config,  # noqa: ANN001
) -> int:
    """``resume``, holding the run's lock."""
    if _abandoned_run(args.run_id) is not None:
        return _report_abandoned(args.run_id, reporter, owned=True)
    summary = read_json(summary_path)
    if (
        isinstance(summary, dict)
        and summary.get("completion_state") == "complete"
        and summary.get("terminal") is True
    ):
        code = summary.get("exit_code")
        if isinstance(code, int) and not isinstance(code, bool):
            _retry_commit_work_removal(plan, summary, summary_path, reporter)
            if summary.get("durable_cleanup_complete") is not True:
                try:
                    make_transport(plan.target).durable_cleanup(
                        args.run_id, _durable_record_token(record)
                    )
                except TransportError as exc:
                    reporter.event(
                        "durable_cleanup_deferred", run_id=args.run_id, message=str(exc)
                    )
                else:
                    summary["durable_cleanup_complete"] = True
                    write_json(summary_path, summary)
            reporter.event("durable_already_finalized", run_id=args.run_id, exit_code=code)
            _release_after_recovery(plan, args.run_id, reporter, config)
            return code
        raise UnknownCompletionHazardError("completed durable summary has invalid exit code")
    # An untransferred or commit run is fenced by its own record and never held the
    # project lock.
    untransferred = plan.transfer_mode != "safe"
    fence_run = args.run_id if untransferred else None
    if (
        isinstance(summary, dict)
        and summary.get("completion_state") == "finalization_complete"
        and summary.get("terminal") is False
    ):
        code = summary.get("exit_code")
        if isinstance(code, bool) or not isinstance(code, int):
            raise UnknownCompletionHazardError(
                "durable finalization checkpoint has invalid exit code"
            )
        hazard = read_unknown_completion_hazard(plan.project.project_id, run_id=fence_run)
        if hazard is not None and (
            hazard.get("run_id") != args.run_id or hazard.get("target") != plan.target.name
        ):
            raise UnknownCompletionHazardError(
                "durable completion fence changed after finalization checkpoint"
            )
        if plan.admission is not None and not _command_end_proven(
            summary.get("command_exit_code"), summary.get("command_started"),
            summary.get("memory_guard"),
        ):
            # Older finalizers could checkpoint a guard stop whose processes may survive.
            # Its fence stays so that `resolve-unknown` can record the end and release.
            if hazard is not None:
                summary["guidance"] = _unknown_completion_guidance(hazard, per_run=untransferred)
            _record_unknown_completion(summary, summary_path, reporter,
                                       summary.get("memory_guard"))
            _release_after_recovery(plan, args.run_id, reporter, config)
            return EXIT_INFRA
        if hazard is not None and not clear_unknown_completion_hazard(
            plan.project.project_id, args.run_id, per_run=untransferred
        ):
            raise UnknownCompletionHazardError(
                "durable completion fence could not be cleared"
            )
        summary["completion_state"] = "complete"
        summary["terminal"] = True
        write_json(summary_path, summary, durable=True)
        reporter.event(
            "durable_finalization_recovered", run_id=args.run_id, exit_code=code
        )
        _retry_commit_work_removal(plan, summary, summary_path, reporter)
        try:
            make_transport(plan.target).durable_cleanup(
                args.run_id, _durable_record_token(record)
            )
        except TransportError as exc:
            reporter.event(
                "durable_cleanup_deferred", run_id=args.run_id, message=str(exc)
            )
        else:
            summary["durable_cleanup_complete"] = True
            write_json(summary_path, summary)
        _release_after_recovery(plan, args.run_id, reporter, config)
        return code
    hazard = read_unknown_completion_hazard(plan.project.project_id, run_id=fence_run)
    if hazard is None or hazard.get("run_id") != args.run_id or hazard.get("target") != plan.target.name:
        raise UnknownCompletionHazardError(
            "durable completion fence is missing or names a different run"
        )
    transport = make_transport(plan.target)
    status = transport.durable_status(args.run_id, _durable_record_token(record))
    _validate_durable_identity(status, record)
    code = _poll_durable(
        args=args, reporter=reporter, plan=plan, transport=transport,
        remote_root=str(record["remote_root"]), run_id=args.run_id,
        rdir=rdir, summary_path=summary_path, policy=load_retention(load_config()),
        record=record, initial_status=status, no_wait=bool(args.no_wait),
    )
    _release_after_recovery(plan, args.run_id, reporter, config)
    return code


def _durable_observation(record: dict[str, object], plan: RunPlan) -> JobObservation:
    """The exact observer identity this durable run registered at launch.

    ``_run_durable_locked`` registers durable runs in phase ``command``. The saved
    digest is authoritative because the dispatched argv can differ from the plan's.
    The label is display-only and plays no part in the observer's match.
    """
    return replace(
        JobObservation.for_command(
            job_id=str(record["run_id"]), project=str(record["project_id"]),
            target=str(record["target"]), phase="command", command=plan.command,
            source_controller=str(record["controller"]),
        ),
        command_sha256=str(record["command_sha256"]),
    )


def _cancel_lock(project_id: str, target: str, run_id: str, reporter: Reporter) -> ProjectLock:
    return ProjectLock(run_lock_key(project_id, "cancel", run_id), target, run_id=run_id,
                       report=reporter.event)


def _request_durable_stop(
    *,
    reporter: Reporter,
    transport,  # noqa: ANN001
    plan: RunPlan,
    record: dict[str, object],
    rdir: Path,
    status: dict[str, object],
    hazard: dict[str, object],
    summary_path: Path | None,
    cancel_held: bool = False,
) -> bool:
    """Record the request, then ask the target observer to stop exactly this run.

    Nothing is signalled until the target has acknowledged a running command and
    the saved launch record is complete: before that, ownership is not published.
    ``summary_path`` is None when another controller process is waiting on the run
    and owns its summary. ``cancel_held``: the caller already holds the run's cancel
    lock. True only when the observer confirms the tree is gone.
    """
    run_id = str(record["run_id"])
    guidance = _unknown_completion_guidance(hazard, per_run=plan.transfer_mode != "safe")
    if (
        status.get("state") != "running"
        or status.get("acknowledged") is not True
        or not isinstance(record.get("execution"), dict)
    ):
        reporter.event(
            "cancel_refused", run_id=run_id, state=status.get("state"),
            reason="the run is still starting; its process ownership is not published yet",
            guidance=guidance,
        )
        return False
    # One cancel of a run at a time: the earlier evidence is read, the job signalled
    # and the outcome saved as one step, so a concurrent cancel that signals nothing
    # can never overwrite another's "signalled but unconfirmed" with "nothing sent".
    if cancel_held:
        return _request_durable_stop_locked(
            reporter=reporter, transport=transport, plan=plan, record=record, rdir=rdir,
            summary_path=summary_path, run_id=run_id, guidance=guidance,
        )
    cancel_lock = _cancel_lock(plan.project.project_id, plan.target.name, run_id, reporter)
    try:
        cancel_lock.acquire(wait_seconds=DURABLE_CANCEL_PENDING_SECONDS)
    except LockError as exc:
        reporter.event(
            "cancel_refused", run_id=run_id,
            reason=f"another cancel, or a settle, of this run is still in progress: {exc}",
            guidance=guidance,
        )
        return False
    try:
        return _request_durable_stop_locked(
            reporter=reporter, transport=transport, plan=plan, record=record, rdir=rdir,
            summary_path=summary_path, run_id=run_id, guidance=guidance,
        )
    finally:
        cancel_lock.release()


def _request_durable_stop_locked(
    *,
    reporter: Reporter,
    transport,  # noqa: ANN001
    plan: RunPlan,
    record: dict[str, object],
    rdir: Path,
    summary_path: Path | None,
    run_id: str,
    guidance: str,
) -> bool:
    # An earlier cancel that may have signalled the job without confirming the stop
    # stays unproven: this cancel signalling nothing does not show nothing was stopped.
    earlier = (read_json(_durable_record_path(rdir)) or {}).get("cancel")
    earlier_unproven = (
        isinstance(earlier, dict)
        and earlier.get("owned_job_cancelled") is not True
        and earlier.get("signals_sent") is not False
    )
    request: dict[str, object] = {"requested_at": utc_now_iso(), "owned_job_cancelled": None}

    def save() -> None:
        # Merge into the record as it is on disk now, not the copy loaded earlier.
        current = read_json(_durable_record_path(rdir))
        if not isinstance(current, dict):
            current = record
        current["cancel"] = request
        record["cancel"] = request
        write_json(_durable_record_path(rdir), current)
        if summary_path is not None:
            summary = read_json(summary_path) or {"run_id": run_id}
            summary["cancel"] = request
            write_json(summary_path, summary)

    save()
    reporter.event("cancel_requested", run_id=run_id, target=plan.target.name)
    try:
        cancelled, signals_sent, detail = transport.cancel_observed(
            _durable_observation(record, plan), cwd=str(record["remote_cwd"]), timeout=60.0
        )
    except TransportError as exc:
        cancelled, signals_sent, detail = False, None, str(exc)
    if not cancelled and signals_sent is False and earlier_unproven:
        signals_sent = None
    # A waiting controller finalizes only once this outcome is saved (_cancel_gate).
    request["owned_job_cancelled"] = cancelled
    request["signals_sent"] = signals_sent
    if detail:
        request["detail"] = detail
    save()
    if not cancelled:
        reporter.event(
            "completion_unknown", run_id=run_id,
            reason=f"the target did not confirm the stop: {detail}", guidance=guidance,
        )
    return cancelled


def cmd_cancel(args: argparse.Namespace, reporter: Reporter) -> int:
    """Stop a durable run's exact registered process tree, then finalize it as resume does.

    The stop goes to the target observer's registry row for this run (job id,
    command digest, project, target, source controller and phase), never to a
    process group read from ``ps``. A run whose completion is already recorded is
    handled exactly like ``resume``. When another controller process is still
    waiting on the run, this only requests the stop and that process finalizes.
    Anything that cannot be proved leaves completion unknown.
    """
    run_id = args.run_id
    if _abandoned_run(run_id) is not None:
        return _report_abandoned(run_id, reporter)
    resume_args = argparse.Namespace(run_id=run_id, no_wait=False, json=args.json)
    plan, record, rdir, summary_path, config = _load_resume_plan(run_id)
    summary = read_json(summary_path)
    if isinstance(summary, dict) and summary.get("completion_state") in {
        "complete", "finalization_complete",
    }:
        if plan.admission and _finalizer_holds(plan, run_id, reporter):
            reporter.event("cancel_handed_off", run_id=run_id, state="complete")
            return EXIT_OK
        return cmd_resume(resume_args, reporter)
    # An untransferred or commit run is fenced by its own record, not the project's.
    hazard = read_unknown_completion_hazard(
        plan.project.project_id, run_id=run_id if plan.transfer_mode != "safe" else None
    )
    if hazard is None or hazard.get("run_id") != run_id or hazard.get("target") != plan.target.name:
        raise UnknownCompletionHazardError(
            "durable completion fence is missing or names a different run"
        )
    transport = make_transport(plan.target)
    token = _durable_record_token(record)
    stop = {
        "reporter": reporter, "transport": transport, "plan": plan, "record": record,
        "rdir": rdir, "hazard": hazard,
    }
    # The run's cancel lock, which settling also takes, is held until this cancel has
    # either handed the run to the process waiting on it or owns the run itself, so a
    # settle can never abandon a run this cancel stops in between.
    cancel_lock = _cancel_lock(plan.project.project_id, plan.target.name, run_id, reporter)
    try:
        cancel_lock.acquire(wait_seconds=DURABLE_CANCEL_PENDING_SECONDS)
    except LockError as exc:
        reporter.event(
            "cancel_refused", run_id=run_id,
            reason=f"another cancel, or a settle, of this run is still in progress: {exc}",
            guidance=_unknown_completion_guidance(hazard, per_run=plan.transfer_mode != "safe"),
        )
        return EXIT_INFRA
    overtaken = False
    try:
        # The fence read above may be stale: everything below acts only while that exact
        # record still stands, checked again under each lock.
        overtaken = not _fence_stands(plan, run_id, hazard)
        if not overtaken:
            code = _cancel_for_finalizer(run_id, plan, reporter, transport, token, record,
                                         hazard, stop)
            if code is not None:
                return code
            lock = _run_lock(plan, run_id, reporter, adopt_dead_run=True).acquire()
    finally:
        cancel_lock.release()
    if overtaken:
        if _abandoned_run(run_id) is not None:
            return _report_abandoned(run_id, reporter)
        summary = read_json(summary_path)
        if isinstance(summary, dict) and summary.get("completion_state") in {
            "complete", "finalization_complete",
        }:
            return cmd_resume(resume_args, reporter)  # finalized by the process that waited
        return _cancel_overtaken(run_id, reporter)
    try:
        if _abandoned_run(run_id) is not None:  # settled while this cancel started
            return _report_abandoned(run_id, reporter, owned=True)
        summary = read_json(summary_path)
        if isinstance(summary, dict) and summary.get("completion_state") in {
            "complete", "finalization_complete",
        }:
            # The process that waited on the run finalized it, or checkpointed its
            # finalization, before it left: recover from that as `resume` does.
            return _resume_owned(resume_args, reporter, plan, record, rdir, summary_path,
                                 config)
        if not _fence_stands(plan, run_id, hazard):
            return _cancel_overtaken(run_id, reporter)
        status = transport.durable_status(run_id, token)
        _validate_durable_identity(status, record)
        if status.get("state") not in {"complete", "failed"}:
            # A stop already confirmed (by this cancel before the waiting process left)
            # keeps its receipt: only the exit is still to come, so it is waited for.
            confirmed = (read_json(_durable_record_path(rdir)) or {}).get("cancel")
            if not (isinstance(confirmed, dict) and confirmed.get("owned_job_cancelled") is True
                    ) and not _request_durable_stop(**stop, status=status,
                                                    summary_path=summary_path):
                return EXIT_INFRA
            deadline = time.monotonic() + DURABLE_CANCEL_SETTLE_SECONDS
            while status.get("state") not in {"complete", "failed"}:
                if time.monotonic() >= deadline:
                    reporter.event(
                        "completion_unknown", run_id=run_id,
                        reason="the stop was confirmed but the target has not recorded "
                               "the command's exit yet",
                        guidance=f"run `remrun resume {run_id}`",
                    )
                    return EXIT_INFRA
                time.sleep(0.5)
                try:
                    status = transport.durable_status(run_id, token)
                except DurableStateError:
                    raise
                except TransportError:
                    continue
                _validate_durable_identity(status, record)
        code = _poll_durable(
            args=resume_args, reporter=reporter, plan=plan, transport=transport,
            remote_root=str(record["remote_root"]), run_id=run_id, rdir=rdir,
            summary_path=summary_path, policy=load_retention(config), record=record,
            initial_status=status,
        )
        if "cancel" in record:
            final = read_json(summary_path) or {"run_id": run_id}
            final["cancel"] = record["cancel"]
            write_json(summary_path, final)
        _release_after_recovery(plan, run_id, reporter, config)
        return code
    finally:
        lock.release()


def _fence_stands(plan: RunPlan, run_id: str, hazard: dict[str, object]) -> bool:
    """Whether the exact fence record a command read for ``run_id`` still stands."""
    return read_unknown_completion_hazard(
        plan.project.project_id, run_id=run_id if plan.transfer_mode != "safe" else None
    ) == hazard


def _cancel_overtaken(run_id: str, reporter: Reporter) -> int:
    """A cancel whose run another process resolved or settled meanwhile does nothing:
    it stops nothing, delivers nothing and writes nothing."""
    reporter.event(
        "cancel_overtaken", run_id=run_id,
        note="another remrun process resolved or settled this run while the cancel "
             "waited; nothing was stopped or delivered",
    )
    return EXIT_OK


def _cancel_for_finalizer(
    run_id: str, plan: RunPlan, reporter: Reporter, transport, token: str,  # noqa: ANN001
    record: dict[str, object], hazard: dict[str, object], stop: dict[str, object],
) -> int | None:
    """Under the run's cancel lock: stop the run for the process still waiting on it (the
    original `run`, or a `resume`), which owns its summary and finalization, so that
    racing it never pulls outputs back twice. Returns the exit code, or None when no
    such process waits on the run, or it stopped waiting before the stop was done:
    then this cancel finalizes the run itself."""
    if not _finalizer_holds(plan, run_id, reporter):
        return None
    status = transport.durable_status(run_id, token)
    _validate_durable_identity(status, record)
    if status.get("state") == "failed":
        # Completion is unknown, exactly as the waiting controller will report it.
        reporter.event(
            "completion_unknown", run_id=run_id,
            reason="target durable state is missing, corrupt, mismatched, or ambiguous",
            guidance=_unknown_completion_guidance(hazard, per_run=plan.transfer_mode != "safe"),
        )
        return EXIT_INFRA
    if status.get("state") != "complete" and not _request_durable_stop(
        **stop, status=status, summary_path=None, cancel_held=True
    ):
        return EXIT_INFRA
    if not _finalizer_holds(plan, run_id, reporter):
        reporter.event("cancel_takes_over", run_id=run_id,
                       note="the process waiting on this run stopped waiting; this cancel "
                            "finalizes it")
        return None
    reporter.event(
        "cancel_handed_off", run_id=run_id, state=status.get("state"),
        note=(
            "the controller already waiting on this run finalizes it; if that "
            f"process stops waiting, run `remrun resume {run_id}`"
        ),
    )
    return EXIT_OK


def cmd_resolve_unknown(args: argparse.Namespace, reporter: Reporter) -> int:
    """Clear this project's local admission hazard after an explicit ended check.

    Resolution is deliberately narrow: it records the operator action in the
    original summary, then removes only the matching hazard. It neither infers
    outputs nor changes a baseline, so the next run performs normal preflight from
    the last positively completed generation. It owns the run while it does, as
    settling does, and reads everything again once it does.
    """
    if not args.confirmed_ended:  # argparse requires it; retain a direct-call guard.
        raise ValueError("--confirmed-ended is required")
    if _abandoned_run(args.run_id) is not None:
        # The operator's word confirms the end that abandoning could not.
        return _report_abandoned(args.run_id, reporter, end_confirmed=True)
    try:
        *_, project_id, hazard, per_run = _resolve_lookup(args.run_id)
    except UnknownCompletionHazardError:
        if _abandoned_run(args.run_id) is not None:  # settled just now
            return _report_abandoned(args.run_id, reporter, end_confirmed=True)
        raise
    mode = ("commit" if "outputs" in hazard else "none") if per_run else "safe"
    held = _acquire_all(_owning_locks(project_id, mode, args.run_id, str(hazard["target"]),
                                      reporter, settling=hazard))
    try:
        if _abandoned_run(args.run_id) is not None:
            return _report_abandoned(args.run_id, reporter, owned=True, end_confirmed=True)
        # A `cancel` holds the run's cancel lock from deciding to hand the run off until
        # it owns the run; holding it too while the fence goes keeps the two apart. It is
        # let go before the grant release, which takes it itself.
        cancel = _acquire_all([_cancel_lock(project_id, str(hazard["target"]), args.run_id,
                                            reporter)])
        try:
            summary_path, summary, project_id, hazard, per_run = _resolve_lookup(args.run_id)
            existing = summary.get("unknown_resolution")
            half_settled = abandonment(summary) is not None
            if half_settled:
                # Abandoned while its fence stood (a settle that stopped half way): the
                # operator confirms the end, and what abandoning still owes stays recorded.
                existing["end"] = CONFIRMED_END
            elif not isinstance(existing, dict) or existing.get("action") != "confirmed-ended":
                summary["unknown_resolution"] = {
                    "action": "confirmed-ended",
                    "resolved_at": utc_now_iso(),
                }
            write_json(summary_path, summary, durable=True)
            if not clear_unknown_completion_hazard(
                project_id, args.run_id, per_run=per_run, expected=hazard
            ):
                raise UnknownCompletionHazardError(
                    f"unknown-completion hazard changed while resolving run {args.run_id!r}"
                )
        finally:
            _release_all(cancel)
        if half_settled:
            # Its grant is paid as settling pays it: only one the ledger binds to the run.
            _settle_pending(args.run_id, reporter, network=True, owned=True)
        else:
            _release_confirmed_ended(args.run_id, str(hazard["target"]), reporter)
    finally:
        _release_all(held)
    reporter.event(
        "unknown_completion_resolved",
        project_id=project_id,
        target=hazard["target"],
        run_id=args.run_id,
        note=(
            "commit run: its output lease is released; resolving pulls nothing back, and "
            "its private tree stays on the target until a later commit run prunes it"
            if per_run and "outputs" in hazard
            else "untransferred run: nothing was transferred and no baseline exists"
            if per_run
            else "baseline unchanged; next run will perform normal whole-project preflight"
        ),
    )
    return EXIT_OK


def _resolve_lookup(run_id: str) -> tuple[Path, dict, str, dict, bool]:
    """``(summary_path, summary, project_id, fence, per_run)`` for `resolve-unknown`,
    raising when the run has no fence of its own or its summary is unreadable. A missing
    summary (the journal folder was deleted) is replaced by a minimal one, as settling
    does, with the identity its fence holds."""
    summary_path = run_dir(run_id) / "summary.json"
    summary = read_json(summary_path)
    if summary is None and not _present(summary_path):
        fences = unknown_completion_fences(errors=[])
        summary = next(({"run_id": run_id, "project_id": fence["project_id"],
                         "target": fence["target"]}
                        for fence, _per_run in fences if fence["run_id"] == run_id), None)
    if not isinstance(summary, dict) or summary.get("run_id") != run_id:
        raise UnknownCompletionHazardError(
            f"cannot record resolution: no unknown-completion fence names run {run_id!r}, and "
            f"its summary at {summary_path} is missing or not a record of it"
        )
    # Some interrupted durable summaries carry identity only in their saved plan.
    project_id = summary.get("project_id")
    plan = summary.get("plan")
    if isinstance(plan, dict) and isinstance(plan.get("project"), dict):
        saved_id = plan["project"].get("project_id")
        if project_id is not None and project_id != saved_id:
            raise UnknownCompletionHazardError("saved project identities disagree")
        project_id = saved_id
    if not isinstance(project_id, str) or not project_id:
        raise UnknownCompletionHazardError("original summary has no project identity")
    hazard = read_unknown_completion_hazard(project_id)
    # An untransferred run's fence is its own record; it never blocks the project.
    per_run = hazard is None or hazard["run_id"] != run_id
    if per_run:
        run_fence = read_unknown_completion_hazard(project_id, run_id=run_id)
        if run_fence is not None:
            hazard = run_fence
        elif hazard is None:
            raise UnknownCompletionHazardError(
                f"project {project_id!r} has no unknown-completion hazard "
                f"for run {run_id!r}"
            )
        else:
            raise UnknownCompletionHazardError(
                f"project {project_id!r} is blocked by run {hazard['run_id']!r}, "
                f"not {run_id!r}"
            )
    return summary_path, summary, project_id, hazard, per_run


def _parse_days(value: str | None) -> int | None:
    if value is None:
        return None
    cleaned = value.strip().lower().rstrip("d")
    try:
        return int(cleaned)
    except ValueError as exc:
        raise ValueError(f"invalid --older-than value: {value!r}") from exc


def cmd_clean(args: argparse.Namespace, reporter: Reporter) -> int:
    config = load_config()
    policy = load_retention(config)
    if args.work:
        if args.older_than is not None or args.keep is not None:
            raise ValueError("--older-than and --keep prune the run journal, not --work")
        if args.forget_target is not None:
            if args.target is not None or args.include_unmarked:
                raise ValueError("--forget-target takes neither --target nor --include-unmarked")
            forget_work_target(
                config.devices, args.forget_target, reporter.event, dry_run=args.dry_run,
            )
            return EXIT_OK
        done = clean_work_trees(
            config.devices, policy, reporter.event, target=args.target, dry_run=args.dry_run,
            include_unmarked=args.include_unmarked,
        )
        return EXIT_OK if done else EXIT_INFRA
    if args.target is not None or args.forget_target is not None or args.include_unmarked:
        raise ValueError("--target, --forget-target and --include-unmarked apply only with --work")
    older_than_days = _parse_days(args.older_than)  # refused before anything is settled
    abandoned = _settle_expired(reporter, config, probe=True, dry_run=args.dry_run)
    report = prune_state(
        policy,
        older_than_days=older_than_days,
        keep=args.keep,
        dry_run=args.dry_run,
    )
    freed_mb = round(report.bytes_freed / (1024 * 1024), 2)
    if args.json:
        print(json.dumps({
            "dry_run": args.dry_run,
            "runs_abandoned": abandoned,
            "runs_deleted": report.runs_deleted,
            "runs_trimmed": report.runs_trimmed,
            "freed_mb": freed_mb,
            "details": report.details,
        }, indent=2, sort_keys=True))
    else:
        prefix = "would remove" if args.dry_run else "removed"
        reporter.event("clean", action=prefix, runs_abandoned=len(abandoned),
                       runs_deleted=report.runs_deleted,
                       runs_trimmed=report.runs_trimmed, freed_mb=freed_mb)
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
