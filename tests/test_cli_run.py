"""Integration tests driving remrun.cli.main end-to-end via LOCAL_SIM."""
from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import remrun.cli as cli_module
from remrun import __version__
from remrun.cli import (
    EXIT_CONFLICT, EXIT_GUARD, EXIT_INFRA, EXIT_INTERNAL, EXIT_OK, EXIT_TRANSFER,
    _best_remote_verdict,
    _workload_observation_from_run, main,
)
from remrun.output import Reporter
from remrun.models import WorkloadSpec
from remrun.profile import (
    LOCAL_DEVICE, WORKLOAD_PROFILES_KEY, command_key, device_profile, load_profiles,
    update_profile,
)
from remrun.resource_context import ReceiptValidation
import remrun.state as state_module
from remrun.state import (
    ProjectLock, clear_unknown_completion_hazard, read_unknown_completion_hazard,
    unknown_completion_hazard_path, write_unknown_completion_hazard,
)
from remrun.transport import ExecResult, LocalSimTransport, TransportError


def test_cli_reports_package_version(capsys) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--version"])

    assert exc_info.value.code == 0
    assert capsys.readouterr().out == f"remrun {__version__}\n"


def posix(p: Path) -> str:
    return str(p).replace("\\", "/")


def set_log_cap(env: dict, max_bytes: int) -> None:
    defaults = env["remrun_root"] / "config" / "defaults.toml"
    defaults.write_text(
        defaults.read_text(encoding="utf-8")
        + f'\n[logging]\nmax_full_log_mb = {max_bytes / (1024 * 1024)!r}\n',
        encoding="utf-8",
    )


def configure_workload(
    env: dict,
    *,
    require_envelope: bool = False,
    require_receipt: bool = False,
    default: bool = False,
    device_policy: bool = True,
) -> None:
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True, exist_ok=True)
    default_line = 'default_workload = "demo.work"\n' if default else ""
    (cfgdir / "remrun.toml").write_text(
        "[resources]\n"
        "schema = 1\n"
        f"{default_line}"
        '[resources.workloads."demo.work"]\n'
        "protocol = 1\n"
        'adapter_id = "demo.policy"\n'
        "adapter_version = 1\n"
        'work_unit = "case"\n'
        f"require_envelope = {str(require_envelope).lower()}\n"
        f"require_receipt = {str(require_receipt).lower()}\n",
        encoding="utf-8",
    )
    if device_policy:
        devices = env["remrun_root"] / "config" / "devices.toml"
        devices.write_text(
            devices.read_text(encoding="utf-8")
            + "\n[devices.LOCAL_SIM.resource_policy]\n"
            + "schema = 1\n"
            + 'mode = "unattended"\n'
            + "probe_timeout_sec = 5\n"
            + "cpu_reserve_cores = 0\n"
            + "cpu_max_fraction = 1.0\n"
            + "ram_reserve_mib = 0\n"
            + "ram_max_fraction = 1.0\n"
            + "gpu_busy_ceiling_pct = 100\n"
            + "vram_reserve_mib = 0\n"
            + "vram_max_fraction = 1.0\n"
            + "allow_static_fallback = false\n",
            encoding="utf-8",
        )


def configure_memory_guard(
    env: dict,
    *,
    ram_gb: int = 8,
    max_command_mib: int = 512,
    min_available_mib: int = 16,
) -> None:
    # Schema 2 derives exact rounded test thresholds from measured physical RAM.
    # ``ram_gb`` remains in the helper signature only to keep older callers clear
    # that declared placement RAM is not a protection authority.
    del ram_gb
    from remrun import _posix_telemetry as telemetry

    total_bytes, _available = telemetry._host_memory()
    command_fraction = ((max_command_mib + 0.25) * 1024**2) / total_bytes
    reserve_fraction = ((min_available_mib - 0.25) * 1024**2) / total_bytes
    assert 0 < command_fraction < 1
    assert 0 < reserve_fraction < 1
    assert command_fraction + reserve_fraction < 1
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8")
        + "\n[devices.LOCAL_SIM.memory_guard]\n"
        + "schema = 3\n"
        + f"command_limit_fraction = {command_fraction!r}\n"
        + f"host_reserve_fraction = {reserve_fraction!r}\n",
        encoding="utf-8",
    )


def receipt_writing_command(output: str = "adapted") -> list[str]:
    script = (
        "import json,os,pathlib\n"
        "ctx=json.load(open(os.environ['REMRUN_RUN_CONTEXT'],encoding='utf-8'))\n"
        "receipt={"
        "'schema':'remrun.workload-receipt','version':1,"
        "'run_id':ctx['run_id'],'workload':ctx['workload']['name'],"
        "'adapter_id':ctx['workload']['adapter_id'],"
        "'adapter_version':ctx['workload']['adapter_version'],"
        "'status':'applied','evaluation':'accepted',"
        "'setting':{'workers':1},'constraints':{'process_cap':1},"
        "'work':{'unit':ctx['workload']['work_unit'],'count':1},"
        "'setting_fingerprint':'sha256:test','written_at':'2026-07-28T23:18:21Z'}\n"
        "dest=pathlib.Path(ctx['workload']['receipt']['path'])\n"
        "tmp=dest.with_suffix(dest.suffix+'.tmp')\n"
        "tmp.write_text(json.dumps(receipt),encoding='utf-8')\n"
        "tmp.replace(dest)\n"
        f"pathlib.Path('adapted.txt').write_text({output!r},encoding='utf-8')\n"
    )
    return ["python", "-c", script]


@pytest.fixture()
def env(tmp_path: Path, monkeypatch):
    remrun_root = tmp_path / "remrun"
    (remrun_root / "config").mkdir(parents=True)
    local_base = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    state_root = tmp_path / "state"
    local_base.mkdir(parents=True)
    remote_base.mkdir(parents=True)

    (remrun_root / "config" / "defaults.toml").write_text(
        '[transfer]\n'
        'mode = "safe"\n'
        'global_exclude = ["node_modules/**", ".git/**"]\n'
        'hash_small_files_below_mb = 8\n'
    )
    (remrun_root / "config" / "devices.toml").write_text(
        '[project_roots]\n'
        f'default = "{posix(local_base)}"\n'
        f'macos = "{posix(local_base)}"\n'
        f'windows = "{posix(local_base)}"\n'
        '\n'
        '[devices.LOCAL_SIM]\n'
        'enabled = true\n'
        'role = "simulation"\n'
        'kind = "local-sim"\n'
        'os = "posix"\n'
        f'project_root = "{posix(remote_base)}"\n'
        f'state_root = "{posix(state_root)}"\n'
        f'venv_root = "{posix(tmp_path / "venvs")}"\n'
        f'cache_root = "{posix(tmp_path / "cache")}"\n'
    )

    monkeypatch.setenv("REMRUN_ROOT", str(remrun_root))
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(state_root))

    proj = local_base / "proj1"
    proj.mkdir()
    monkeypatch.chdir(proj)
    return {
        "proj": proj,
        "remote_proj": remote_base / "proj1",
        "state": state_root,
        "venv_root": tmp_path / "venvs",
        "remrun_root": remrun_root,
    }


def managed_environment(env: dict) -> Path:
    """The one environment setup made: ``<project>-<12 hex>`` under the venv root."""
    (managed,) = env["venv_root"].glob("proj1-*")
    assert re.fullmatch(r"proj1-[0-9a-f]{12}", managed.name)
    return managed


def configure_managed_bootstrap(env: dict, *, observable_entrypoint: bool = False) -> None:
    """Declare a minimal idempotent external environment for CLI courts."""
    (env["proj"] / "uv.lock").write_text("lock-v1", encoding="utf-8")
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True, exist_ok=True)
    if observable_entrypoint:
        step = (
            "import os,sys; from pathlib import Path; "
            "v=Path(sys.argv[1]); b=v/'bin'; b.mkdir(parents=True,exist_ok=True); "
            "p=b/'python'; p.write_text('#!/bin/sh\\nexport REMRUN_TEST_ENTRYPOINT=\"$0\"\\nexec ' "
            "+ repr(sys.executable) + ' \"$@\"\\n'); os.chmod(p,0o755)"
        )
    else:
        step = (
            "import sys; from pathlib import Path; "
            "v=Path(sys.argv[1]); b=v/'bin'; b.mkdir(parents=True,exist_ok=True); "
            "p=b/'python'; p.exists() or p.symlink_to(sys.executable)"
        )
    (cfgdir / "remrun.toml").write_text(
        "[run]\n"
        "use_venv = true\n"
        "venv_layout = \"external\"\n"
        "[run.bootstrap]\n"
        "schema = 1\n"
        'lock_inputs = ["uv.lock"]\n'
        f"argv = [\"{{python}}\", \"-c\", {json.dumps(step)}, \"{{venv}}\"]\n",
        encoding="utf-8",
    )


def test_run_happy_path_pulls_output(env, capsys):
    (env["proj"] / "input.txt").write_text("in")
    code = main(["run", "LOCAL_SIM", "--",
                 "python", "-c", "open('result.txt','w').write('ok')"])
    assert code == EXIT_OK
    # Output created remotely is pulled back to the local project path.
    assert (env["proj"] / "result.txt").read_text() == "ok"
    assert (env["remote_proj"] / "input.txt").read_text() == "in"
    assert not (env["proj"] / "do").exists()
    err = capsys.readouterr().err
    assert "preflight_progress completed=0 total=1 pulls=0 pushes=1" in err
    assert "preflight_progress completed=1 total=1 pulls=0 pushes=1" in err


def test_explicit_only_device_allows_named_plan_and_run(env, capsys):
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8").replace(
            "enabled = true",
            "enabled = false\nallow_explicit_run = true",
            1,
        ),
        encoding="utf-8",
    )

    code = main([
        "plan", "LOCAL_SIM", "--json", "--",
        "python", "-c", "raise SystemExit(0)",
    ])
    assert code == EXIT_OK
    assert json.loads(capsys.readouterr().out)["target"]["name"] == "LOCAL_SIM"

    code = main([
        "run", "LOCAL_SIM", "--",
        "python", "-c", "open('explicit.txt','w').write('ok')",
    ])
    assert code == EXIT_OK
    assert (env["proj"] / "explicit.txt").read_text(encoding="utf-8") == "ok"

    assert main([
        "plan", "--auto", "--json", "--",
        "python", "-c", "raise SystemExit(0)",
    ]) == EXIT_INTERNAL
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "no enabled devices" in captured.err.lower()


def test_bench_refuses_explicit_only_target_before_any_leg(env, monkeypatch, capsys):
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8").replace(
            "enabled = true",
            "enabled = false\nallow_explicit_run = true",
            1,
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "remrun.cli.subprocess.run",
        lambda *_args, **_kwargs: pytest.fail("local bench leg ran"),
    )
    monkeypatch.setattr(
        "remrun.cli.cmd_run",
        lambda *_args, **_kwargs: pytest.fail("remote bench leg ran"),
    )

    assert main([
        "bench", "LOCAL_SIM", "--no-local", "--",
        "python", "-c", "print(1)",
    ]) == EXIT_INTERNAL
    assert "bench requires enabled target device(s): LOCAL_SIM" in capsys.readouterr().err


def test_default_bench_skips_explicit_only_scheduler_target(
    env, monkeypatch, capsys,
):
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8").replace(
            "enabled = true",
            "enabled = false\nallow_explicit_run = true",
            1,
        )
        + "\n[devices.ENABLED_SIM]\n"
        + "enabled = true\n"
        + 'role = "simulation"\n'
        + 'kind = "local-sim"\n'
        + 'os = "posix"\n'
        + f'project_root = "{posix(env["remote_proj"].parent / "enabled")}"\n'
        + f'state_root = "{posix(env["state"] / "enabled")}"\n'
        + f'cache_root = "{posix(env["state"] / "enabled-cache")}"\n',
        encoding="utf-8",
    )
    scheduler = env["remrun_root"] / "config" / "defaults.toml"
    scheduler.write_text(
        scheduler.read_text(encoding="utf-8")
        + '\n[scheduler]\nprimary = "LOCAL_SIM"\nfallback = ["ENABLED_SIM"]\n',
        encoding="utf-8",
    )
    called: list[str] = []

    def record_target(args, _reporter):  # noqa: ANN001, ANN202
        called.append(args.target)
        return EXIT_OK

    monkeypatch.setattr("remrun.cli.cmd_run", record_target)

    assert main([
        "bench", "--no-local", "--", "python", "-c", "print(1)",
    ]) == EXIT_OK
    assert called == ["ENABLED_SIM"]
    assert "LOCAL_SIM" not in capsys.readouterr().err


def test_declared_bootstrap_runs_before_user_once_and_is_reported_ready(env, capsys):
    (env["proj"] / "uv.lock").write_text("lock-v1", encoding="utf-8")
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    step = (
        "import sys; from pathlib import Path; "
        "v=Path(sys.argv[1]); (v/'bin').mkdir(parents=True,exist_ok=True); "
        "entry=v/'bin'/'python'; entry.exists() or entry.symlink_to(sys.executable); "
        "p=Path('bootstrap-count'); "
        "p.write_text(str(int(p.read_text())+1 if p.exists() else 1))"
    )
    (cfgdir / "remrun.toml").write_text(
        "[run]\n"
        "use_venv = true\n"
        "venv_layout = \"external\"\n"
        "[run.bootstrap]\n"
        "schema = 1\n"
        'lock_inputs = ["uv.lock"]\n'
        f"steps = [[\"{{python}}\", \"-c\", {json.dumps(step)}, \"{{venv}}\"]]\n",
        encoding="utf-8",
    )
    user = [
        "python", "-c",
        "from pathlib import Path; Path('bootstrap-observed').write_text(Path('bootstrap-count').read_text())",
    ]
    assert main(["run", "LOCAL_SIM", "--", *user]) == EXIT_OK
    assert (env["proj"] / "bootstrap-observed").read_text() == "1"
    assert (env["remote_proj"] / "bootstrap-count").read_text() == "1"

    # The target receipt makes the second run a no-op for bootstrap while the
    # ordinary user command still runs.
    assert main(["run", "LOCAL_SIM", "--", *user]) == EXIT_OK
    assert (env["remote_proj"] / "bootstrap-count").read_text() == "1"
    receipts = list((env["state"] / "bootstrap").glob("*.json"))
    assert len(receipts) == 1
    err = capsys.readouterr().err
    assert "bootstrap" in err

    code = main(["plan", "LOCAL_SIM", "--probe", "--json", "--", *user])
    assert code == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["bootstrap"]["status"] == "ready"


def test_bootstrap_with_no_lock_inputs_defers_managed_command_validation(env):
    """A setup-only declaration can create the managed entrypoint first."""
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    step = (
        "import sys; from pathlib import Path; "
        "v=Path(sys.argv[1]); (v/'bin').mkdir(parents=True,exist_ok=True); "
        "entry=v/'bin'/'python'; entry.exists() or entry.symlink_to(sys.executable)"
    )
    (cfgdir / "remrun.toml").write_text(
        "[run]\n"
        "use_venv = true\n"
        "venv_layout = \"external\"\n"
        "[run.bootstrap]\n"
        "schema = 1\n"
        "lock_inputs = []\n"
        f"argv = [\"{{python}}\", \"-c\", {json.dumps(step)}, \"{{venv}}\"]\n",
        encoding="utf-8",
    )

    assert main([
        "run", "LOCAL_SIM", "--", "python", "-c",
        "from pathlib import Path; Path('empty-lock-inputs').write_text('ok')",
    ]) == EXIT_OK
    assert (env["proj"] / "empty-lock-inputs").read_text(encoding="utf-8") == "ok"


def test_run_never_reuses_environment_resolving_outside_venv_root(env, capsys):
    configure_managed_bootstrap(env)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "pass"]) == EXIT_OK
    managed = managed_environment(env)
    capsys.readouterr()
    command = [
        "python", "-c",
        "from pathlib import Path; Path('must-not-run-after-escape').write_text('ran')",
    ]
    escaped = env["proj"].parents[2] / "escaped-managed-environment"
    managed.rename(escaped)
    managed.symlink_to(escaped, target_is_directory=True)

    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_INTERNAL
    assert not (env["remote_proj"] / "must-not-run-after-escape").exists()
    assert "outside its configured root" in capsys.readouterr().err


def test_nonexecutable_managed_entrypoint_never_falls_through(env, capsys):
    configure_managed_bootstrap(env)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "pass"]) == EXIT_OK
    managed = managed_environment(env)
    capsys.readouterr()
    command = [
        "python", "-c",
        "from pathlib import Path; Path('must-not-run-after-nonexec').write_text('ran')",
    ]
    interpreter = managed / "bin" / "python"
    interpreter.unlink()
    interpreter.write_text("not executable", encoding="utf-8")
    interpreter.chmod(0o644)
    # A completed environment may be in use, so a damaged one is refused, never set
    # up again in place, and the command never falls through to the system PATH.
    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_INTERNAL
    assert not (env["remote_proj"] / "must-not-run-after-nonexec").exists()
    err = capsys.readouterr().err
    assert "not executable" in err and f"remove {managed}" in err


def test_managed_command_dispatches_absolute_environment_entrypoint(env, capsys):
    configure_managed_bootstrap(env, observable_entrypoint=True)
    observed = "managed-executable-path"
    command = [
        "python", "-c",
        f"import os,pathlib; pathlib.Path({observed!r}).write_text(os.environ['REMRUN_TEST_ENTRYPOINT'])",
    ]
    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_OK
    capsys.readouterr()
    observed_path = (env["proj"] / observed).read_text(encoding="utf-8")
    assert observed_path == str(managed_environment(env) / "bin" / "python")
    assert Path(observed_path).is_absolute()


def test_removed_managed_entrypoint_fails_without_path_fallback(env, monkeypatch, capsys):
    configure_managed_bootstrap(env)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "pass"]) == EXIT_OK
    capsys.readouterr()
    command = [
        "python", "-c",
        "from pathlib import Path; Path('must-not-run-after-removal').write_text('ran')",
    ]
    original_resolve = LocalSimTransport.resolve_managed_executable

    def resolve_then_remove(self, bindir, requested, **kwargs):
        resolved = original_resolve(
            self, bindir, requested, **kwargs
        )
        Path(resolved).unlink()
        return resolved

    monkeypatch.setattr(
        LocalSimTransport,
        "resolve_managed_executable",
        resolve_then_remove,
    )
    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_INFRA
    assert not (env["remote_proj"] / "must-not-run-after-removal").exists()
    assert "command not found" in capsys.readouterr().err
    summaries = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "runs").glob("*/summary.json")
    ]
    rejected = [
        item for item in summaries
        if "command not found" in str(item.get("error") or "")
    ]
    assert len(rejected) == 1
    summary = rejected[0]
    assert summary["completion_state"] == "not_started"
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_declared_bootstrap_preserves_memory_guard_boundary(env):
    configure_memory_guard(env, max_command_mib=256, min_available_mib=16)
    (env["proj"] / "uv.lock").write_text("lock-v1", encoding="utf-8")
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    step = (
        "import sys; from pathlib import Path; v=Path(sys.argv[1]); "
        "(v/'bin').mkdir(parents=True,exist_ok=True); entry=v/'bin'/'python'; "
        "entry.exists() or entry.symlink_to(sys.executable); Path('booted').write_text('yes')"
    )
    (cfgdir / "remrun.toml").write_text(
        "[run]\n"
        "use_venv = true\n"
        "venv_layout = \"external\"\n"
        "[run.bootstrap]\n"
        "schema = 1\n"
        'lock_inputs = ["uv.lock"]\n'
        f"argv = [\"{{python}}\", \"-c\", {json.dumps(step)}, \"{{venv}}\"]\n",
        encoding="utf-8",
    )
    command = [
        "python", "-c", "from pathlib import Path; assert Path('booted').read_text() == 'yes'",
    ]
    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_OK
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["bootstrap"]["status"] == "bootstrapped"
    assert summary["memory_admission"] is not None


def test_unsupported_bootstrap_stops_before_preflight_mutation(env):
    (env["proj"] / "input.txt").write_text("must not push", encoding="utf-8")
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text(
        "[run.bootstrap]\n"
        "schema = 1\n"
        'lock_inputs = ["missing.lock"]\n'
        'argv = ["python", "-c", "print(1)"]\n',
        encoding="utf-8",
    )
    code = main([
        "run", "LOCAL_SIM", "--", "python", "-c",
        "open('must-not-run.txt','w').write('ran')",
    ])
    assert code == EXIT_INTERNAL
    assert not (env["remote_proj"] / "input.txt").exists()
    assert not (env["remote_proj"] / "must-not-run.txt").exists()


def test_run_passes_through_nonzero_exit(env):
    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "import sys; sys.exit(7)"])
    assert code == 7
    assert load_profiles(env["state"]) == {}


def test_ctrl_c_during_preflight_returns_130_and_terminalizes_not_started_receipt(
    env, monkeypatch, capsys
):
    (env["proj"] / "input.txt").write_text("push me", encoding="utf-8")

    def interrupt_push(*_args, **_kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(LocalSimTransport, "push_files", interrupt_push)
    try:
        code = main([
            "run", "LOCAL_SIM", "--", "python", "-c",
            "open('must-not-run.txt','w').write('ran')",
        ])
    except KeyboardInterrupt:
        pytest.fail("ordinary-run preflight leaked KeyboardInterrupt")

    assert code == 130
    assert not (env["remote_proj"] / "must-not-run.txt").exists()
    err = capsys.readouterr().err
    assert "cancelled" in err
    assert "KeyboardInterrupt" not in err
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    assert len(summaries) == 1
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["phase"] == "preflight"
    assert summary["completion_state"] == "cancelled"
    assert summary["command_started"] is False
    assert summary["terminal"] is True
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


@pytest.mark.parametrize("failure", [KeyboardInterrupt, TransportError])
def test_completed_preflight_survives_interrupted_execution(env, monkeypatch, failure):
    path = env["proj"] / "input.txt"
    path.write_text("initial", encoding="utf-8")
    command = ["run", "LOCAL_SIM", "--", "python", "-c", "pass"]
    assert main(command) == EXIT_OK
    path.write_text("pushed-before-interruption", encoding="utf-8")
    original_exec = LocalSimTransport.exec

    def interrupt(*_args, **_kwargs):
        raise failure("interrupted")

    monkeypatch.setattr(LocalSimTransport, "exec", interrupt)
    assert main(command) in {130, EXIT_INFRA}
    summaries = [json.loads(p.read_text(encoding="utf-8"))
                 for p in (env["state"] / "runs").glob("*/summary.json")]
    interrupted = next(row for row in summaries if row["completion_state"] == "unknown")
    assert main(["resolve-unknown", interrupted["run_id"], "--confirmed-ended"]) == EXIT_OK
    path.write_text("edited-after-interruption", encoding="utf-8")
    monkeypatch.setattr(LocalSimTransport, "exec", original_exec)
    assert main(command) == EXIT_OK
    assert (env["remote_proj"] / "input.txt").read_text() == "edited-after-interruption"


@pytest.mark.parametrize("owned_job_cancelled", [True, False])
def test_observed_cancellation_retains_unknown_completion(env, monkeypatch, owned_job_cancelled):
    from remrun.transport import CommandCancelledError

    def cancelled(_self, _command, **kwargs):
        assert kwargs["observation"].phase == "command"
        raise CommandCancelledError("cancelled", owned_job_cancelled=owned_job_cancelled)

    monkeypatch.setattr("remrun.cli.job_observation_enabled", lambda _device: True)
    monkeypatch.setattr(LocalSimTransport, "exec_observed", cancelled, raising=False)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "pass"]) == 130
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["completion_state"] == "unknown"
    assert summary["command_started"] is None
    assert summary["owned_job_cancelled"] is owned_job_cancelled
    hazards = list((env["state"] / "hazards" / "project").glob("*/unknown.json"))
    assert hazards


def test_disappearing_file_during_preflight_hash_is_concise_retryable_failure(
    env, monkeypatch, capsys
):
    import remrun.manifest as manifest_mod

    transient = env["proj"] / "generated.tmp"
    transient.write_text("transient", encoding="utf-8")
    real_sha256 = manifest_mod.sha256_file
    injected = False

    def disappear_while_hashing(path: Path) -> str:
        nonlocal injected
        if Path(path) == transient and not injected:
            injected = True
            transient.unlink()
            raise FileNotFoundError(2, "generated file vanished", str(path))
        return real_sha256(path)

    monkeypatch.setattr(manifest_mod, "sha256_file", disappear_while_hashing)
    code = main([
        "run", "LOCAL_SIM", "--", "python", "-c",
        "open('must-not-run.txt','w').write('ran')",
    ])

    assert code == EXIT_TRANSFER
    assert not (env["remote_proj"] / "must-not-run.txt").exists()
    err = capsys.readouterr().err
    assert "transfer_error" in err
    assert "changed while hashing generated.tmp" in err
    assert "retry" in err
    assert "FileNotFoundError" not in err
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["phase"] == "preflight"
    assert summary.get("exit_code") == code
    assert summary["completion_state"] == "not_started"
    assert summary["command_started"] is False
    assert summary["terminal"] is True


def test_conclusive_predispatch_rejection_never_installs_unknown_fence(
    env, monkeypatch, capsys
):
    import remrun.cli as cli_mod
    import remrun.transport as transport_mod

    rejection = getattr(transport_mod, "CommandNotStartedError", TransportError)
    real_make_transport = cli_mod.make_transport

    def make_rejecting_transport(device):
        transport = real_make_transport(device)

        def reject(_command, *, env=None, path_prepend=None):
            assert env == {}
            assert path_prepend == []
            raise rejection("unsupported top-level .cmd/.bat")

        monkeypatch.setattr(
            transport, "validate_command_context", reject, raising=False
        )
        monkeypatch.setattr(
            transport,
            "exec",
            lambda *_args, **_kwargs: pytest.fail("rejected argv reached dispatch"),
        )
        return transport

    monkeypatch.setattr(cli_mod, "make_transport", make_rejecting_transport)
    code = main(["run", "LOCAL_SIM", "--", "native_probe.cmd", "literal&arg"])

    assert code == EXIT_INFRA
    err = capsys.readouterr().err
    assert "command_rejected" in err
    assert "command_started" not in err
    assert "completion_unknown" not in err
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["completion_state"] == "not_started"
    assert summary["command_started"] is False
    assert summary["terminal"] is True
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_command_validation_transport_failure_is_conclusive_not_started(
    env, monkeypatch, capsys
):
    import remrun.cli as cli_mod

    real_make_transport = cli_mod.make_transport

    def make_failing_transport(device):
        transport = real_make_transport(device)

        def fail(_command, *, env=None, path_prepend=None):
            del env, path_prepend
            raise TransportError("injected command discovery disconnect")

        monkeypatch.setattr(
            transport, "validate_command_context", fail, raising=False
        )
        monkeypatch.setattr(
            transport,
            "exec",
            lambda *_args, **_kwargs: pytest.fail("failed validation reached dispatch"),
        )
        return transport

    monkeypatch.setattr(cli_mod, "make_transport", make_failing_transport)
    code = main(["run", "LOCAL_SIM", "--", "native_probe", "literal&arg"])

    assert code == EXIT_TRANSFER
    err = capsys.readouterr().err
    assert "transfer_error" in err
    assert "command_validation" in err
    assert "command_started" not in err
    assert "completion_unknown" not in err
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["phase"] == "command_validation"
    assert summary["completion_state"] == "not_started"
    assert summary["command_started"] is False
    assert summary["terminal"] is True
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_conclusive_remote_boundary_rejection_clears_fence_without_false_unknown(
    env, monkeypatch, capsys
):
    import remrun.cli as cli_mod
    import remrun.transport as transport_mod

    rejection = getattr(transport_mod, "CommandNotStartedError", TransportError)
    real_make_transport = cli_mod.make_transport

    def make_guarded_transport(device):
        transport = real_make_transport(device)
        monkeypatch.setattr(
            transport,
            "command_start_requires_confirmation",
            lambda: True,
            raising=False,
        )

        def reject_after_remote_resolution(*_args, **_kwargs):
            raise rejection("PATH command resolved to unsupported .cmd/.bat")

        monkeypatch.setattr(transport, "exec", reject_after_remote_resolution)
        return transport

    monkeypatch.setattr(cli_mod, "make_transport", make_guarded_transport)
    code = main(["run", "LOCAL_SIM", "--", "native_probe", "literal&arg"])

    assert code == EXIT_INFRA
    err = capsys.readouterr().err
    assert "command_dispatch" in err
    assert "command_started" not in err
    assert "command_rejected" in err
    assert "completion_unknown" not in err
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["completion_state"] == "not_started"
    assert summary["command_started"] is False
    assert summary["terminal"] is True
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_exec_transport_failure_records_unknown_completion_guidance(
    env, monkeypatch, capsys
):
    def disconnect_after_start(*_args, **_kwargs):
        raise TransportError("injected connection reset")

    real_release = ProjectLock.release

    def release_after_hazard(self):
        hazards = list((env["state"] / "hazards" / "project").glob("*/unknown.json"))
        assert len(hazards) == 1
        real_release(self)

    monkeypatch.setattr(LocalSimTransport, "exec", disconnect_after_start)
    monkeypatch.setattr(ProjectLock, "release", release_after_hazard)
    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "print('maybe ran')"])

    assert code == EXIT_INFRA
    err = capsys.readouterr().err
    assert "completion_unknown" in err
    assert "do not retry" in err
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    assert len(summaries) == 1
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["phase"] == "exec"
    assert summary["completion_state"] == "unknown"
    assert summary["terminal"] is True
    assert "read-only process/artifact probe" in summary["guidance"]
    assert not list((env["state"] / "locks").glob("**/*.lock"))


def test_unknown_completion_hazard_blocks_clean_and_resolves_explicitly(
    env, monkeypatch, capsys
):
    tracked = env["proj"] / "tracked.txt"
    tracked.write_text("before")
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('seed')"]) == EXIT_OK
    capsys.readouterr()

    real_exec = LocalSimTransport.exec

    def disconnect_after_start(*_args, **_kwargs):
        raise TransportError("injected connection reset")

    monkeypatch.setattr(LocalSimTransport, "exec", disconnect_after_start)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('maybe ran')"]) == EXIT_INFRA

    hazards = list((env["state"] / "hazards" / "project").glob("*/unknown.json"))
    assert len(hazards) == 1
    hazard = json.loads(hazards[0].read_text(encoding="utf-8"))
    assert hazard["version"] == 1
    assert hazard["project_id"] == "proj1"
    assert hazard["target"] == "LOCAL_SIM"
    unknown_run_id = hazard["run_id"]

    # A new invocation (the controller process may have restarted) must fail before
    # preflight or execution.  Another controller state root is intentionally not fenced.
    monkeypatch.setattr(LocalSimTransport, "exec", real_exec)
    assert main([
        "run", "LOCAL_SIM", "--", "python", "-c",
        "open('must-not-run.txt','w').write('unsafe')",
    ]) == EXIT_INTERNAL
    assert not (env["remote_proj"] / "must-not-run.txt").exists()
    err = capsys.readouterr().err
    assert "unknown_completion_hazard" in err
    assert "controller-local" in err

    local_bench_called = False

    def fail_if_local_bench_runs(*_args, **_kwargs):
        nonlocal local_bench_called
        local_bench_called = True
        raise AssertionError("bench local leg ran despite unknown-completion hazard")

    with monkeypatch.context() as bench_patch:
        bench_patch.setattr("remrun.cli.subprocess.run", fail_if_local_bench_runs)
        assert main([
            "bench", "LOCAL_SIM", "--", "python", "-c", "print('must-not-bench')",
        ]) == EXIT_INTERNAL
    assert not local_bench_called

    # Ordinary cleanup cannot erase the admission hazard or its resolution evidence.
    assert main(["clean", "--keep", "0"]) == EXIT_OK
    assert hazards[0].exists()
    summary_path = env["state"] / "runs" / unknown_run_id / "summary.json"
    assert summary_path.exists()

    # Resolution records only the operator's confirmed-ended action.  It does not
    # infer outputs or advance the last good baseline: a remote edit made while the
    # outcome was unknown must still be discovered by the next normal preflight.
    (env["remote_proj"] / "tracked.txt").write_text("remote-after-unknown")
    assert main(["resolve-unknown", unknown_run_id, "--confirmed-ended"]) == EXIT_OK
    assert not hazards[0].exists()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["unknown_resolution"]["action"] == "confirmed-ended"

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('safe-next')"]) == EXIT_OK
    assert tracked.read_text() == "remote-after-unknown"


def _foreign_lock(pid: int, run_id: str = "run-holder") -> ProjectLock:
    """A project lock as another controller process on this host would leave it."""
    holder = ProjectLock("proj1", "LOCAL_SIM", run_id=run_id).acquire()
    info_path = holder.path / "info.json"
    info = json.loads(info_path.read_text(encoding="utf-8"))
    # A stand-in pid, whose liveness each test sets; its start time is unknown.
    info.update(pid=pid, start=None)
    info_path.write_text(json.dumps(info), encoding="utf-8")
    return holder


def _holder_pid_is(monkeypatch, pid: int, alive: bool) -> None:
    real = state_module.pid_liveness
    monkeypatch.setattr(
        state_module, "pid_liveness", lambda p: alive if p == pid else real(p)
    )


def test_run_reclaims_lock_left_by_dead_controller(env, monkeypatch, capsys):
    holder = _foreign_lock(4242)
    _holder_pid_is(monkeypatch, 4242, alive=False)

    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"])

    assert code == EXIT_OK
    assert (env["proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "stale_lock_reclaimed" in err
    assert "run_id=run-holder" in err and "pid=4242" in err
    assert not holder.path.exists()


def test_run_refuses_lock_of_live_controller_without_wait(env, monkeypatch, capsys):
    holder = _foreign_lock(4242)
    _holder_pid_is(monkeypatch, 4242, alive=True)

    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"])

    assert code == EXIT_INTERNAL
    assert not (env["remote_proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "already locked" in err and "holder pid 4242 is running" in err
    assert "lock_wait" not in err
    holder.release()


def test_run_wait_lock_proceeds_after_live_holder_finishes(env, monkeypatch, capsys):
    # The holder is mid-command: its own unknown-completion fence is recorded. With
    # --wait-lock the new run waits for it instead of reporting a blocking hazard.
    holder = _foreign_lock(4242)
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", "run-holder")
    _holder_pid_is(monkeypatch, 4242, alive=True)

    def finish():
        clear_unknown_completion_hazard("proj1", "run-holder")
        holder.release()

    finisher = threading.Timer(0.3, finish)
    finisher.start()
    try:
        code = main([
            "run", "LOCAL_SIM", "--wait-lock", "30", "--",
            "python", "-c", "open('ran.txt','w')",
        ])
    finally:
        finisher.join()

    assert code == EXIT_OK
    assert (env["proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert err.count("remrun: lock_wait") == 1
    assert "unknown_completion_hazard" not in err


def test_run_wait_lock_refuses_hazard_left_by_finished_holder(env, monkeypatch, capsys):
    # The holder released its lock but its command's completion is unknown: taking
    # the project now could race a remote command that is still writing.
    holder = _foreign_lock(4242)
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", "run-holder")
    _holder_pid_is(monkeypatch, 4242, alive=True)
    finisher = threading.Timer(0.3, holder.release)
    finisher.start()
    try:
        code = main([
            "run", "LOCAL_SIM", "--wait-lock", "30", "--",
            "python", "-c", "open('ran.txt','w')",
        ])
    finally:
        finisher.join()

    assert code == EXIT_INTERNAL
    assert not (env["remote_proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "remrun: lock_wait" in err
    assert "unknown_completion_hazard" in err
    assert not list((env["state"] / "locks").glob("**/*.lock"))


def test_run_unreadable_hazard_after_wait_releases_the_lock(env, monkeypatch, capsys):
    holder = _foreign_lock(4242)
    _holder_pid_is(monkeypatch, 4242, alive=True)
    hazard = state_module.unknown_completion_hazard_path("proj1")

    def leave_torn_hazard():
        hazard.parent.mkdir(parents=True, exist_ok=True)
        hazard.write_text("{torn", encoding="utf-8")
        holder.release()

    finisher = threading.Timer(0.3, leave_torn_hazard)
    finisher.start()
    try:
        code = main([
            "run", "LOCAL_SIM", "--wait-lock", "30", "--",
            "python", "-c", "open('ran.txt','w')",
        ])
    finally:
        finisher.join()

    assert code == EXIT_INTERNAL
    assert not (env["remote_proj"] / "ran.txt").exists()
    assert "hazard is unreadable" in capsys.readouterr().err
    assert not list((env["state"] / "locks").glob("**/*.lock"))
    assert hazard.read_text(encoding="utf-8") == "{torn"


def test_run_wait_lock_refuses_hazard_without_live_owner_at_once(env, monkeypatch, capsys):
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", "run-gone")
    monkeypatch.setattr(
        state_module.time, "sleep", lambda _s: pytest.fail("waited on a hazard")
    )

    code = main([
        "run", "LOCAL_SIM", "--wait-lock", "30", "--", "python", "-c", "print(1)",
    ])

    assert code == EXIT_INTERNAL
    err = capsys.readouterr().err
    assert "unknown_completion_hazard" in err
    assert "lock_wait" not in err


def _days_ago(days: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _stale_run(
    env: dict, run_id: str, *, days: float, project_id: str = "proj1",
    per_run: bool = False, summary: bool = True,
) -> Path:
    """A run whose completion stayed unknown, fenced ``days`` ago, as a controller that
    died mid-command leaves it. Returns its summary's path."""
    write_unknown_completion_hazard(
        project_id, "LOCAL_SIM", run_id, per_run=per_run, created_at=_days_ago(days)
    )
    summary_path = env["state"] / "runs" / run_id / "summary.json"
    if summary:
        summary_path.parent.mkdir(parents=True)
        summary_path.write_text(json.dumps({
            "run_id": run_id, "project_id": project_id, "completion_state": "unknown",
            "terminal": True, "error": "target result could not confirm command completion",
        }), encoding="utf-8")
    return summary_path


# Run ids sort and age by their timestamp; these are long past every retention window.
OLD_RUN = "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa"
OTHER_OLD_RUN = "20260101T000000Z-LOCAL_SIM-proj1-bbbbbb"


def test_an_expired_unknown_completion_is_abandoned_and_the_next_run_proceeds(env, capsys):
    """No one has to decide what to do with a run whose controller died long ago: once
    its fence is older than [logging] abandon_unresolved_after_days, the next run of the
    project abandons it, records why in its summary, and runs. Later, resolve-unknown
    says what became of the run instead of failing on a fence that is gone."""
    summary_path = _stale_run(env, OLD_RUN, days=3)

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"]) == EXIT_OK

    assert (env["proj"] / "ran.txt").exists()
    assert not unknown_completion_hazard_path("proj1").exists()
    err = capsys.readouterr().err
    assert "remrun: stale_run_abandoned" in err and OLD_RUN in err
    assert "unknown_completion_hazard" not in err
    # Retention ages an abandoned run from its abandonment, so its summary outlives the
    # prune that follows the run although its run id is months old.
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert (summary["completion_state"], summary["terminal"]) == ("abandoned", True)
    resolution = summary["unknown_resolution"]
    assert resolution["action"] == "abandoned" and "not durable" in resolution["reason"]

    assert main(["resolve-unknown", OLD_RUN, "--confirmed-ended"]) == EXIT_OK
    err = capsys.readouterr().err
    assert "remrun: run_abandoned" in err and resolution["resolved_at"] in err


def test_an_unexpired_unknown_completion_still_blocks_and_says_when_it_expires(env, capsys):
    summary_path = _stale_run(env, OLD_RUN, days=2.9)
    fence = unknown_completion_hazard_path("proj1")
    fence_bytes, summary_bytes = fence.read_bytes(), summary_path.read_bytes()

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"]) == EXIT_INTERNAL

    assert not (env["remote_proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "unknown_completion_hazard" in err and "stale_run" not in err
    assert f"remrun resolve-unknown {OLD_RUN} --confirmed-ended" in err
    assert ("once 3 days have passed since the run's fence was written, or 6 days if it "
            "is durable (12 while its target's job registry cannot be read), remrun "
            "abandons it by itself") in err
    assert (fence.read_bytes(), summary_path.read_bytes()) == (fence_bytes, summary_bytes)


def test_a_fence_expires_exactly_at_the_configured_age(env):
    """The configured age is the whole rule for a run that is not durable: a second
    short of it the fence stands, at it the run is abandoned."""
    defaults = env["remrun_root"] / "config" / "defaults.toml"
    defaults.write_text(
        defaults.read_text(encoding="utf-8")
        + "\n[logging]\nabandon_unresolved_after_days = 3\n", encoding="utf-8",
    )
    write_unknown_completion_hazard(
        "proj1", "LOCAL_SIM", OLD_RUN, created_at="2026-01-01T00:00:00Z"
    )
    fence = read_unknown_completion_hazard("proj1")
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)

    assert cli_module._settle_fence(
        fence, per_run=False, reporter=Reporter(),
        now=created + timedelta(days=3) - timedelta(seconds=1),
    ) is None
    assert read_unknown_completion_hazard("proj1") == fence

    found = cli_module._settle_fence(
        fence, per_run=False, reporter=Reporter(), now=created + timedelta(days=3)
    )
    assert found is not None and found["summary"] == "missing"
    assert read_unknown_completion_hazard("proj1") is None


def test_an_untransferred_run_whose_controller_is_gone_settles_at_once(env, capsys):
    """A run that is not durable is driven by its controller. Once its fence has
    expired and its controller is provably gone, nothing more can come of it: the run
    settles whole, and the ordinary run its fence refused goes ahead."""
    summary_path = _stale_run(env, OLD_RUN, days=8, per_run=True)

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"]) == EXIT_OK

    assert (env["proj"] / "ran.txt").exists()
    assert read_unknown_completion_hazard("proj1", run_id=OLD_RUN) is None
    assert json.loads(summary_path.read_text())["unknown_resolution"]["end"] \
        == "controller gone"


def test_wait_lock_abandons_an_expired_fence_its_dead_holder_left(env, monkeypatch, capsys):
    """A run waits on a live holder whose own fence has expired; the holder then dies.
    The lock's reclaim abandons the fence instead of refusing, without asking a target."""
    holder = _foreign_lock(4242)
    write_unknown_completion_hazard(
        "proj1", "LOCAL_SIM", "run-holder", created_at=_days_ago(8)
    )
    alive = {4242: True}
    real = state_module.pid_liveness
    monkeypatch.setattr(state_module, "pid_liveness", lambda p: alive.get(p, real(p)))
    finisher = threading.Timer(0.3, alive.update, args=({4242: False},))
    finisher.start()
    try:
        code = main([
            "run", "LOCAL_SIM", "--wait-lock", "30", "--",
            "python", "-c", "open('ran.txt','w')",
        ])
    finally:
        finisher.join()

    assert code == EXIT_OK
    assert (env["proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    # While its holder ran, the expired fence was kept: that run was still going.
    assert "stale_run_kept" in err and "its lock is held" in err
    assert "stale_run_abandoned run_id=run-holder" in err
    assert "stale_lock_reclaimed" in err
    assert not holder.path.exists()
    assert read_unknown_completion_hazard("proj1") is None


def test_clean_abandons_expired_fences_and_dry_run_only_lists_them(env, capsys):
    stale = _stale_run(env, OLD_RUN, days=30, per_run=True)
    _stale_run(env, "run-without-summary", days=30, project_id="proj2", summary=False)
    _stale_run(env, OTHER_OLD_RUN, days=1, per_run=True)
    fences = sorted((env["state"] / "hazards").rglob("*.json"))
    assert len(fences) == 3
    before = {path: path.read_bytes() for path in fences}
    stale_bytes = stale.read_bytes()

    assert main(["clean", "--dry-run", "--json"]) == EXIT_OK
    listed = json.loads(capsys.readouterr().out)["runs_abandoned"]
    assert sorted(item["run_id"] for item in listed) == [OLD_RUN, "run-without-summary"]
    assert {item["run_id"]: item.get("summary") for item in listed}["run-without-summary"] \
        == "missing"
    assert {path: path.read_bytes() for path in fences} == before
    assert stale.read_bytes() == stale_bytes

    assert main(["clean", "--json"]) == EXIT_OK
    out = capsys.readouterr()
    done = json.loads(out.out)["runs_abandoned"]
    assert sorted(item["run_id"] for item in done) == [OLD_RUN, "run-without-summary"]
    assert out.err.count('"event": "stale_run_abandoned"') == 2
    remaining = [json.loads(path.read_text())["run_id"]
                 for path in (env["state"] / "hazards").rglob("*.json")]
    # At 30 days the abandoned untransferred run's target hold has already lifted.
    assert remaining == [OTHER_OLD_RUN]
    assert json.loads(stale.read_text())["completion_state"] == "abandoned"


@pytest.mark.parametrize("summary", [
    "{torn",
    json.dumps({"run_id": OTHER_OLD_RUN, "completion_state": "unknown"}),
    json.dumps({"run_id": OLD_RUN, "plan": {"project": {"project_id": "other"},
                                            "target": {"name": "LOCAL_SIM"}}}),
    json.dumps({"run_id": OLD_RUN, "plan": {"project": {"project_id": "proj1"},
                                            "target": {"name": "LOCAL_SIM"},
                                            "admission": "not a grant"}}),
], ids=["unreadable", "another-run", "foreign-plan", "malformed-grant"])
def test_settling_leaves_a_run_with_bad_records_untouched(env, capsys, summary):
    """A summary that does not parse, names another run, or carries a plan or grant
    that does not match the fence could make settling act on someone else's records.
    The fence, the summary and everything else stay as they are, and it is reported."""
    summary_path = _stale_run(env, OLD_RUN, days=30)
    summary_path.write_text(summary, encoding="utf-8")
    fence = unknown_completion_hazard_path("proj1")
    fence_bytes = fence.read_bytes()

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"]) \
        == EXIT_INTERNAL

    assert not (env["remote_proj"] / "ran.txt").exists()
    assert "stale_run_unsettled" in capsys.readouterr().err
    assert fence.read_bytes() == fence_bytes
    assert summary_path.read_text(encoding="utf-8") == summary


def test_a_grant_release_that_fails_is_retried_by_later_sweeps(env, monkeypatch, capsys):
    """Abandoning records the grant release it owes before clearing the fence, so an
    admission coordinator that is offline then, or a process that dies in between, never
    leaves the grant held for good: each later sweep retries it until it succeeds."""
    import remrun.admission as admission_module

    grant = {"request_id": "req-1", "coordinator": None}
    summary_path = _stale_run(env, OLD_RUN, days=30)
    summary_path.write_text(json.dumps({
        "run_id": OLD_RUN, "project_id": "proj1", "completion_state": "unknown",
        "plan": {"project": {"project_id": "proj1"}, "target": {"name": "LOCAL_SIM"},
                 "admission": grant},
    }), encoding="utf-8")
    released: list[str] = []
    offline = {"now": True}

    class Coordinator:
        def __init__(self, config, coordinator) -> None:  # noqa: ANN001
            del config, coordinator

        def status(self, request_id: str) -> dict:
            if offline["now"]:
                raise admission_module.AdmissionUnavailable("coordinator offline")
            return {"state": "granted", "device": "LOCAL_SIM", "root_project": "proj1"}

        def release(self, request_id: str) -> dict:
            if offline["now"]:
                raise admission_module.AdmissionUnavailable("coordinator offline")
            released.append(request_id)
            return {"state": "released"}

    monkeypatch.setattr(admission_module, "AdmissionClient", Coordinator)

    assert main(["clean"]) == EXIT_OK
    resolution = json.loads(summary_path.read_text())["unknown_resolution"]
    assert resolution["pending"] == ["release_grant"]
    assert not unknown_completion_hazard_path("proj1").exists()
    assert released == []

    offline["now"] = False
    assert main(["clean"]) == EXIT_OK
    assert released == ["req-1"]
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] == []


def test_auto_placement_settles_an_expired_fence_instead_of_excluding_its_target(
    two_device_env, monkeypatch, capsys
):
    """`--auto` does not leave out a target whose expired fence could be settled: the
    fence is settled when that target is tried, so an auto run whose other candidate
    is unreachable still runs."""
    gone = "20260101T000000Z-SIM_A-proj1-aaaaaa"
    write_unknown_completion_hazard("proj1", "SIM_A", gone, per_run=True,
                                    created_at=_days_ago(8))
    real_probe = LocalSimTransport.probe

    def sim_b_unreachable(self):  # noqa: ANN001, ANN202
        if self.device.name == "SIM_B":
            return type(real_probe(self))(False, None, "injected: unreachable")
        return real_probe(self)

    monkeypatch.setattr(LocalSimTransport, "probe", sim_b_unreachable)

    assert main(["run", "--auto", "--", "python", "-c", "open('ran.txt','w')"]) == EXIT_OK

    assert (two_device_env["remote_a"] / "ran.txt").exists()
    assert read_unknown_completion_hazard("proj1", run_id=gone) is None


def _owing_grant(env: dict, run_id: str, *, coordinator: str | None,
                 project: str = "proj1") -> Path:
    write_unknown_completion_hazard(project, "LOCAL_SIM", run_id, created_at=_days_ago(30))
    summary_path = env["state"] / "runs" / run_id / "summary.json"
    summary_path.parent.mkdir(parents=True)
    summary_path.write_text(json.dumps({
        "run_id": run_id, "project_id": project, "completion_state": "unknown",
        "plan": {"project": {"project_id": project}, "target": {"name": "LOCAL_SIM"},
                 "admission": {"request_id": f"req-{run_id}", "coordinator": coordinator}},
    }), encoding="utf-8")
    return summary_path


def _fake_coordinator(monkeypatch, released: list[str], offline: dict,
                      ledger: dict | None = None) -> None:
    import remrun.admission as admission_module

    ledger = ledger or {}

    class Coordinator:
        def __init__(self, config, coordinator) -> None:  # noqa: ANN001
            del config, coordinator

        @classmethod
        def for_config(cls, config):  # noqa: ANN001, ANN206
            return cls(config, "COORD")

        def retry_withdrawals(self, report) -> None:  # noqa: ANN001
            del report

        def list_requests(self, device):  # noqa: ANN001, ANN201
            del device
            return []

        def status(self, request_id: str) -> dict:
            if offline["now"]:
                raise admission_module.AdmissionUnavailable("coordinator offline")
            return ledger.get(request_id, {"state": "granted", "device": "LOCAL_SIM",
                                           "root_project": "proj1"})

        def release(self, request_id: str) -> dict:
            if offline["now"] or request_id in offline.get("refuse", ()):
                raise admission_module.AdmissionUnavailable("coordinator offline")
            released.append(request_id)
            return {"state": "released"}

    monkeypatch.setattr(admission_module, "AdmissionClient", Coordinator)


def test_owed_grant_releases_ride_along_on_the_next_coordinator_contact(
    env, monkeypatch, capsys
):
    """A coordinator outage cannot hold an abandoned run's grant past the next time this
    controller talks to the coordinator anyway: owed releases are retried first."""
    released: list[str] = []
    offline = {"now": True}
    _fake_coordinator(monkeypatch, released, offline)
    summary_path = _owing_grant(env, OLD_RUN, coordinator="COORD")
    assert main(["clean"]) == EXIT_OK
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] \
        == ["release_grant"]

    offline["now"] = False
    assert main(["admit", "list"]) == EXIT_OK

    assert released == [f"req-{OLD_RUN}"]
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] == []


def test_the_prune_after_a_run_releases_grants_held_on_this_device(env, monkeypatch, capsys):
    """When the admission coordinator is this very device, releasing a grant needs no
    network, so the prune after any run settles such a run and releases its grant."""
    released: list[str] = []
    other = "20260101T000000Z-LOCAL_SIM-proj2-aaaaaa"
    _fake_coordinator(monkeypatch, released, {"now": False}, {f"req-{other}": {
        "state": "granted", "device": "LOCAL_SIM", "root_project": "proj2"}})
    monkeypatch.setattr(cli_module, "local_device",
                        lambda config: type("Here", (), {"name": "HERE"})())
    summary_path = _owing_grant(env, other, coordinator="HERE", project="proj2")

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print(1)"]) == EXIT_OK

    assert released == [f"req-{other}"]
    assert not state_module.unknown_completion_hazard_path("proj2").exists()
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] == []


def test_a_grant_the_ledger_does_not_bind_to_the_run_is_left_alone(
    env, monkeypatch, capsys
):
    """A grant is released automatically only when the coordinator reports it granted
    on the fence's target for the fenced run's project; a summary naming another
    project's request releases nothing, and says so."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False}, {f"req-{OLD_RUN}": {
        "state": "granted", "device": "LOCAL_SIM", "root_project": "another-project"}})
    summary_path = _owing_grant(env, OLD_RUN, coordinator=None)

    assert main(["clean"]) == EXIT_OK

    assert released == []
    assert "stale_run_grant_unbound" in capsys.readouterr().err
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] == []


def test_a_summary_that_is_json_null_is_not_taken_as_missing(env, capsys):
    summary_path = _stale_run(env, OLD_RUN, days=30)
    summary_path.write_text("null", encoding="utf-8")

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print(1)"]) == EXIT_INTERNAL

    assert "stale_run_unsettled" in capsys.readouterr().err
    assert summary_path.read_text(encoding="utf-8") == "null"
    assert unknown_completion_hazard_path("proj1").exists()


def test_resolve_unknown_owns_the_run_and_keeps_what_settling_owes(
    env, monkeypatch, capsys
):
    """`resolve-unknown` reads the run again once it owns it: a settle that started in
    between, recording a grant release it still owes, keeps that debt recorded."""
    released: list[str] = []
    offline = {"now": True}
    _fake_coordinator(monkeypatch, released, offline)
    summary_path = _owing_grant(env, OLD_RUN, coordinator=None)
    real_read = cli_module.read_unknown_completion_hazard
    settled: list[str] = []

    def settle_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        record = real_read(*args, **kwargs)
        if not settled:  # resolve-unknown has read the fence; a settle runs now
            settled.append("started")
            main(["clean"])
        return record

    monkeypatch.setattr(cli_module, "read_unknown_completion_hazard", settle_meanwhile)

    assert main(["resolve-unknown", OLD_RUN, "--confirmed-ended"]) == EXIT_OK

    assert settled == ["started"]
    resolution = json.loads(summary_path.read_text())["unknown_resolution"]
    assert resolution["pending"] == ["release_grant"]


def test_a_stale_grant_is_settled_before_the_next_coordinator_contact(
    env, monkeypatch, capsys
):
    """Before talking to the admission coordinator anyway, expired fences whose runs
    hold grants are settled first, so a stale grant cannot outlast the next declared
    run or `remrun admit`, even when nothing else ever touched that fence."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    summary_path = _owing_grant(env, OLD_RUN, coordinator="COORD")

    assert main(["admit", "list"]) == EXIT_OK

    assert released == [f"req-{OLD_RUN}"]
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] == []


def test_a_dead_run_without_a_grant_is_settled_before_the_next_coordinator_contact(
    env, monkeypatch, capsys
):
    """A run whose journal folder was deleted has no grant on record. Its fence still
    keeps its work tree on the target, so it is settled like any other; the target's job
    registry is read once for all of them, and a job it shows running is left alone."""
    _fake_coordinator(monkeypatch, [], {"now": False})
    monkeypatch.setattr(cli_module, "job_observation_enabled", lambda _device: True)
    dead = [f"20260101T0000{i:02d}Z-LOCAL_SIM-proj1-aaaaaa" for i in range(3)]
    live = "20260101T000100Z-LOCAL_SIM-proj1-bbbbbb"
    for run_id in (*dead, live):
        _stale_run(env, run_id, days=30, per_run=True, summary=False)
    reads: list[str] = []

    class Target:
        def query_observed_jobs(self, **_kwargs):  # noqa: ANN003, ANN202
            reads.append("read")
            return {"status": "ok", "errors": [], "jobs": [{
                "job_id": live, "project": "proj1", "target": "LOCAL_SIM",
                "state": "RUNNING"}]}

    monkeypatch.setattr(cli_module, "make_transport", lambda _device: Target())

    assert main(["admit", "list"]) == EXIT_OK

    left = {run_id for run_id in (*dead, live)
            if read_unknown_completion_hazard("proj1", run_id=run_id)}
    assert left == {live} and reads == ["read"]


def test_owed_releases_that_keep_failing_never_starve_the_rest(env, monkeypatch, capsys):
    """Each contact retries a bounded batch, taken in turn: releases that keep failing
    give up their place, so they never starve one that would succeed."""
    released: list[str] = []
    offline = {"now": False, "refuse": set()}
    _fake_coordinator(monkeypatch, released, offline)
    runs = [f"20260101T0000{i:02d}Z-LOCAL_SIM-proj1-aaaaaa" for i in range(9)]
    for run_id in runs:
        path = env["state"] / "runs" / run_id / "summary.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({
            "run_id": run_id, "project_id": "proj1", "completion_state": "abandoned",
            "plan": {"project": {"project_id": "proj1"}, "target": {"name": "LOCAL_SIM"},
                     "admission": {"request_id": f"req-{run_id}", "coordinator": "COORD"}},
            "unknown_resolution": {"action": "abandoned", "resolved_at": _days_ago(1),
                                   "end": "controller gone", "pending": ["release_grant"],
                                   "project_id": "proj1", "target": "LOCAL_SIM",
                                   "mode": "safe"},
        }), encoding="utf-8")
    offline["refuse"] = {f"req-{run_id}" for run_id in runs[:8]}

    assert main(["admit", "list"]) == EXIT_OK
    assert main(["admit", "list"]) == EXIT_OK

    assert released == [f"req-{runs[8]}"]


def _granted_run(env: dict, run_id: str, *, days: float, abandoned: bool = False) -> Path:
    """An untransferred run of proj1 on LOCAL_SIM holding grant ``req-<run_id>``: fenced
    ``days`` ago, or, with ``abandoned``, already settled and still owing the release."""
    summary = {
        "run_id": run_id, "project_id": "proj1", "completion_state": "unknown",
        "plan": {"project": {"project_id": "proj1"}, "target": {"name": "LOCAL_SIM"},
                 "admission": {"request_id": f"req-{run_id}", "coordinator": "COORD"}},
    }
    if abandoned:
        summary.update(completion_state="abandoned", terminal=True, unknown_resolution={
            "action": "abandoned", "resolved_at": _days_ago(1), "end": "controller gone",
            "pending": ["release_grant"], "project_id": "proj1", "target": "LOCAL_SIM",
            "mode": "none"})
    else:
        write_unknown_completion_hazard("proj1", "LOCAL_SIM", run_id, per_run=True,
                                        created_at=_days_ago(days))
    path = env["state"] / "runs" / run_id / "summary.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(summary), encoding="utf-8")
    return path


@pytest.mark.parametrize("ahead", ["unexpired-fences", "busy-fences", "busy-releases"])
def test_the_pass_before_admission_reaches_every_stale_grant_in_turn(
    env, monkeypatch, capsys, ahead
):
    """The pass before each coordinator contact is bounded, so what it cannot act on must
    not use up its turns: fences too young to settle are not counted, and runs whose
    locks stay busy give up their place. A stale grant sorted after eight of either is
    released within two contacts."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    blockers = [f"20260101T0000{i:02d}Z-LOCAL_SIM-proj1-aaaaaa" for i in range(8)]
    stale = "20260101T000100Z-LOCAL_SIM-proj1-bbbbbb"
    held = []
    for run_id in blockers:
        if ahead == "unexpired-fences":
            _granted_run(env, run_id, days=1)
            continue
        _granted_run(env, run_id, days=30, abandoned=ahead == "busy-releases")
        # A live process drives each of these runs.
        held.append(ProjectLock(state_module.run_lock_key("proj1", "none", run_id),
                                "LOCAL_SIM", run_id=run_id).acquire())
    summary_path = _granted_run(env, stale, days=30, abandoned=ahead == "busy-releases")
    try:
        assert main(["admit", "list"]) == EXIT_OK
        assert main(["admit", "list"]) == EXIT_OK
    finally:
        for lock in held:
            lock.release()

    assert released == [f"req-{stale}"]
    assert json.loads(summary_path.read_text())["unknown_resolution"]["pending"] == []


def test_an_interrupted_settle_is_finished_by_the_next_attempt(env, monkeypatch, capsys):
    """Settling stops part way when its process dies after recording the abandonment but
    before clearing the fence. The next run the fence would refuse finishes the job on
    that record, decided once: it clears the fence and releases the grant, bound to the
    ledger, and runs."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    summary_path = _owing_grant(env, OLD_RUN, coordinator="COORD")
    real_clear = cli_module.clear_unknown_completion_hazard

    def dies(*args, **kwargs):  # noqa: ANN002, ANN003
        raise KeyboardInterrupt  # the process is killed here

    monkeypatch.setattr(cli_module, "clear_unknown_completion_hazard", dies)
    assert main(["clean"]) == cli_module.EXIT_CANCELLED
    monkeypatch.setattr(cli_module, "clear_unknown_completion_hazard", real_clear)
    decided = json.loads(summary_path.read_text())["unknown_resolution"]
    assert decided["pending"] == ["release_grant"] and released == []
    assert unknown_completion_hazard_path("proj1").exists()

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"]) == EXIT_OK

    assert (env["proj"] / "ran.txt").exists()
    assert not unknown_completion_hazard_path("proj1").exists()
    assert released == [f"req-{OLD_RUN}"]
    finished = json.loads(summary_path.read_text())["unknown_resolution"]
    decision = ("action", "reason", "end", "resolved_at", "mode")
    assert [finished[key] for key in decision] == [decided[key] for key in decision]
    assert finished["pending"] == []


def test_resolve_unknown_of_a_half_settled_run_releases_only_a_grant_bound_to_it(
    env, monkeypatch, capsys
):
    """A settle that stopped after recording the abandonment still owes the release it
    recorded. `resolve-unknown` pays it as settling does: the coordinator reports this
    request granted for another project, so it is left alone and reported."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False}, {f"req-{OLD_RUN}": {
        "state": "granted", "device": "LOCAL_SIM", "root_project": "another-project"}})
    summary_path = _owing_grant(env, OLD_RUN, coordinator="COORD")
    real_clear = cli_module.clear_unknown_completion_hazard

    def dies(*args, **kwargs):  # noqa: ANN002, ANN003
        raise KeyboardInterrupt

    monkeypatch.setattr(cli_module, "clear_unknown_completion_hazard", dies)
    assert main(["clean"]) == cli_module.EXIT_CANCELLED
    monkeypatch.setattr(cli_module, "clear_unknown_completion_hazard", real_clear)
    capsys.readouterr()

    assert main(["resolve-unknown", OLD_RUN, "--confirmed-ended"]) == EXIT_OK

    assert released == []
    assert "stale_run_grant_unbound" in capsys.readouterr().err
    assert not unknown_completion_hazard_path("proj1").exists()
    resolution = json.loads(summary_path.read_text())["unknown_resolution"]
    assert (resolution["end"], resolution["pending"]) == ("confirmed", [])


def test_a_bad_older_than_is_refused_before_anything_is_settled(env, capsys):
    """`clean --older-than` with a value that does not parse changes nothing: no fence
    is settled on the way to refusing it."""
    summary_path = _stale_run(env, OLD_RUN, days=30)
    fence = unknown_completion_hazard_path("proj1")
    fence_bytes, summary_bytes = fence.read_bytes(), summary_path.read_bytes()

    assert main(["clean", "--older-than", "soon"]) != EXIT_OK

    err = capsys.readouterr().err
    assert "invalid --older-than value" in err and "stale_run_abandoned" not in err
    assert (fence.read_bytes(), summary_path.read_bytes()) == (fence_bytes, summary_bytes)


def test_a_run_seen_running_under_an_encoded_target_name_is_kept(env, monkeypatch, capsys):
    """The job registry records names in its own safe encoding: a target configured as
    `lab/win` registers its jobs as `lab_win`. A row for exactly this run, compared in
    that encoding, keeps the run however old its fence; missing it would abandon a
    command that is still running."""
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8") + (
        '\n[devices."lab/win"]\nenabled = true\nrole = "simulation"\nkind = "local-sim"\n'
        'os = "posix"\nobserve_jobs = true\n'
        f'project_root = "{posix(env["remote_proj"].parent)}"\n'
        f'state_root = "{posix(env["state"])}"\n'
    ), encoding="utf-8")
    write_unknown_completion_hazard("proj1", "lab/win", OLD_RUN, per_run=True,
                                    created_at=_days_ago(30))
    rows = [{"job_id": OLD_RUN, "project": "proj1", "target": "lab_win", "state": "RUNNING",
             "source_controller": cli_module.controller_label(), "phase": "command"}]

    class Registry:
        def query_observed_jobs(self, **_kwargs):  # noqa: ANN003, ANN201
            return {"status": "ok", "jobs": list(rows)}

    monkeypatch.setattr(cli_module, "make_transport", lambda device: Registry())

    assert main(["clean"]) == EXIT_OK
    assert read_unknown_completion_hazard("proj1", run_id=OLD_RUN) is not None
    assert "lab/win's job registry shows its command running" in capsys.readouterr().err

    rows.clear()
    assert main(["clean"]) == EXIT_OK
    assert read_unknown_completion_hazard("proj1", run_id=OLD_RUN) is None


@pytest.mark.parametrize("fence", ["saved-label", "written-before-labels"])
def test_renaming_the_controller_never_hides_a_running_job(env, monkeypatch, capsys, fence):
    """A target's job registry keeps the controller label a job registered under. The
    fence keeps that label too, so renaming this controller afterwards cannot make the
    run's RUNNING row look like another controller's and get a live command abandoned.
    A fence written before remrun kept the label matches a row for this exact run from
    any controller."""
    import remrun.job_observation as job_observation

    def disconnect_after_start(*_args, **_kwargs):
        raise TransportError("injected connection reset")

    monkeypatch.setattr(LocalSimTransport, "exec", disconnect_after_start)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('maybe ran')"]) == EXIT_INFRA
    path = unknown_completion_hazard_path("proj1")
    record = json.loads(path.read_text(encoding="utf-8"))
    if fence == "written-before-labels":
        record.pop("controller", None)
    else:
        assert record["controller"] == cli_module.controller_label()
    record["created_at"] = _days_ago(30)
    path.write_text(json.dumps(record), encoding="utf-8")
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.LOCAL_SIM]\n", "[devices.LOCAL_SIM]\nobserve_jobs = true\n"), encoding="utf-8")
    row = {"job_id": record["run_id"], "project": "proj1", "target": "LOCAL_SIM",
           "state": "RUNNING", "source_controller": cli_module.controller_label(),
           "phase": "command"}

    class Registry:
        def query_observed_jobs(self, **_kwargs):  # noqa: ANN003, ANN201
            return {"status": "ok", "jobs": [row]}

    monkeypatch.setattr(cli_module, "make_transport", lambda device: Registry())
    monkeypatch.setattr(job_observation.platform, "node", lambda: "renamed-box")
    assert cli_module.controller_label() != row["source_controller"]
    capsys.readouterr()

    assert main(["clean"]) == EXIT_OK

    assert read_unknown_completion_hazard("proj1") == record
    assert "job registry shows its command running" in capsys.readouterr().err


def test_a_rename_during_dispatch_never_splits_a_jobs_label_from_its_fence(
    env, monkeypatch, capsys
):
    """The controller is renamed after the run's fence is written but before its job
    registers. The job registers under the label the fence saved, so settling still
    finds its RUNNING row and keeps the fence."""
    import remrun.job_observation as job_observation

    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.LOCAL_SIM]\n", "[devices.LOCAL_SIM]\nobserve_jobs = true\n"), encoding="utf-8")
    real_write = cli_module.write_unknown_completion_hazard

    def renamed_once_fenced(*args, **kwargs):  # noqa: ANN002, ANN003
        record = real_write(*args, **kwargs)
        monkeypatch.setattr(job_observation.platform, "node", lambda: "renamed-box")
        return record

    registered: list[dict] = []

    def lost_after_registering(self, command, cwd, *, observation, **kwargs):  # noqa: ANN001, ANN003
        registered.append(observation.payload())
        raise TransportError("injected connection reset")

    monkeypatch.setattr(cli_module, "write_unknown_completion_hazard", renamed_once_fenced)
    monkeypatch.setattr(LocalSimTransport, "exec_observed", lost_after_registering)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('maybe ran')"]) == EXIT_INFRA
    path = unknown_completion_hazard_path("proj1")
    record = json.loads(path.read_text(encoding="utf-8"))
    record["created_at"] = _days_ago(30)
    path.write_text(json.dumps(record), encoding="utf-8")
    (row,) = registered

    class Registry:
        def query_observed_jobs(self, **_kwargs):  # noqa: ANN003, ANN201
            return {"status": "ok", "jobs": [{**row, "state": "RUNNING"}]}

    monkeypatch.setattr(cli_module, "make_transport", lambda device: Registry())
    capsys.readouterr()

    assert main(["clean"]) == EXIT_OK

    assert read_unknown_completion_hazard("proj1") == record
    assert "job registry shows its command running" in capsys.readouterr().err


def test_a_forwarded_admission_request_answers_without_settling_anything(
    env, monkeypatch, capsys
):
    """A request another controller forwarded to this coordinator must answer within its
    deadline, so it skips this device's own pre-admission cleanup: no fence is settled,
    no target registry read and no grant released on its way to the ledger."""
    from remrun.admission import FORWARDED_ENV

    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    summary_path = _owing_grant(env, OLD_RUN, coordinator="COORD")
    fence = unknown_completion_hazard_path("proj1")
    before = (fence.read_bytes(), summary_path.read_bytes())
    monkeypatch.setenv(FORWARDED_ENV, "LOCAL_SIM")

    assert main(["admit", "list"]) == EXIT_OK

    assert released == []
    assert (fence.read_bytes(), summary_path.read_bytes()) == before
    assert "stale_run" not in capsys.readouterr().err


def test_a_grant_is_never_released_while_its_runs_fence_still_stands(
    env, monkeypatch, capsys
):
    """A settle that stopped after recording the abandonment leaves the run's fence
    standing with its grant release owed. While eight busy fences take the bounded
    fence turns, the separate release turn must not pay that grant: the fence still says
    the command may run. Settling the fence, under its lock, pays it afterwards."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    blockers = [f"20260101T0000{i:02d}Z-LOCAL_SIM-proj1-aaaaaa" for i in range(8)]
    held = []
    for run_id in blockers:
        _granted_run(env, run_id, days=30)
        held.append(ProjectLock(state_module.run_lock_key("proj1", "none", run_id),
                                "LOCAL_SIM", run_id=run_id).acquire())
    stopped = "20260101T000100Z-LOCAL_SIM-proj1-bbbbbb"
    _granted_run(env, stopped, days=30, abandoned=True)
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", stopped, per_run=True,
                                    created_at=_days_ago(30))
    try:
        assert main(["admit", "list"]) == EXIT_OK
        assert released == []
        assert read_unknown_completion_hazard("proj1", run_id=stopped) is not None
    finally:
        for lock in held:
            lock.release()

    assert main(["clean"]) == EXIT_OK
    assert f"req-{stopped}" in released
    assert read_unknown_completion_hazard("proj1", run_id=stopped) is None


@pytest.mark.parametrize("sweep", ["admit", "clean"])
def test_a_malformed_fence_never_keeps_another_projects_stale_run_unsettled(
    env, monkeypatch, capsys, sweep
):
    """A fence that does not parse keeps its own project fenced, but another project's
    expired fence is still settled, so its grant goes back instead of waiting for a
    repair that may never come. The bad bytes stay and are reported."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    _owing_grant(env, OLD_RUN, coordinator="COORD")
    beside = "20260101T000000Z-LOCAL_SIM-proj2-dddddd"
    write_unknown_completion_hazard("proj2", "LOCAL_SIM", beside, per_run=True,
                                    created_at=_days_ago(30))
    bad = unknown_completion_hazard_path("proj2")
    bad.write_text("{torn", encoding="utf-8")

    code = main(["admit", "list"] if sweep == "admit" else ["clean"])

    assert released == [f"req-{OLD_RUN}"]
    assert not unknown_completion_hazard_path("proj1").exists()
    # The bad fence's own project stays fenced, its readable fences included.
    assert unknown_completion_hazard_path("proj2", run_id=beside).exists()
    assert bad.read_text(encoding="utf-8") == "{torn"
    assert str(bad) in capsys.readouterr().err
    assert code == (EXIT_OK if sweep == "admit" else EXIT_INTERNAL)


@pytest.mark.parametrize("sweep", ["admit", "clean"])
def test_a_malformed_fence_holds_only_its_own_projects_grant_releases(
    env, monkeypatch, capsys, sweep
):
    """A fence that does not parse stops every check of its project, but never the grant
    releases other projects' abandoned runs still owe: both sweeps pay those, keep the
    bad bytes and report them, and hold the releases of the bad fence's own project."""
    released: list[str] = []
    elsewhere = "20260101T000000Z-LOCAL_SIM-proj2-cccccc"
    _fake_coordinator(monkeypatch, released, {"now": False}, {f"req-{elsewhere}": {
        "state": "granted", "device": "LOCAL_SIM", "root_project": "proj2"}})
    owed = "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa"
    _granted_run(env, owed, days=30, abandoned=True)
    summary = env["state"] / "runs" / elsewhere / "summary.json"
    summary.parent.mkdir(parents=True)
    summary.write_text(json.dumps({
        "run_id": elsewhere, "project_id": "proj2", "completion_state": "abandoned",
        "plan": {"project": {"project_id": "proj2"}, "target": {"name": "LOCAL_SIM"},
                 "admission": {"request_id": f"req-{elsewhere}", "coordinator": "COORD"}},
        "unknown_resolution": {"action": "abandoned", "resolved_at": _days_ago(1),
                               "end": "controller gone", "pending": ["release_grant"],
                               "project_id": "proj2", "target": "LOCAL_SIM", "mode": "safe"},
    }), encoding="utf-8")
    bad = unknown_completion_hazard_path("proj2")
    bad.parent.mkdir(parents=True)
    bad.write_text("{torn", encoding="utf-8")

    code = main(["admit", "list"] if sweep == "admit" else ["clean"])

    assert released == [f"req-{owed}"]
    assert bad.read_text(encoding="utf-8") == "{torn"
    err = capsys.readouterr().err
    assert str(bad) in err
    # `clean` still refuses to prune while a fence it cannot read pins the journal.
    assert code == (EXIT_OK if sweep == "admit" else EXIT_INTERNAL)


def test_a_project_wide_fence_claiming_outputs_never_bypasses_the_project_lock(
    env, capsys
):
    """Only a commit run's own fence leases outputs. A project-wide fence that claims
    some is malformed: settling must not take it for a commit run, take that run's lock
    instead of the live project lock, and abandon a run still in progress."""
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", OLD_RUN, created_at=_days_ago(30))
    fence = unknown_completion_hazard_path("proj1")
    record = json.loads(fence.read_text(encoding="utf-8"))
    fence.write_text(json.dumps({**record, "outputs": ["out/"]}), encoding="utf-8")
    fence_bytes = fence.read_bytes()
    live = ProjectLock("proj1", "LOCAL_SIM", run_id=OLD_RUN).acquire()
    try:
        code = main(["clean"])
    finally:
        live.release()

    err = capsys.readouterr().err
    assert "stale_run_abandoned" not in err and "cannot lease outputs" in err
    assert fence.read_bytes() == fence_bytes
    assert code == EXIT_INTERNAL  # reported, and pruning refused while it stands


def test_a_fence_whose_run_id_is_a_path_never_reaches_outside_the_journal(env, capsys):
    """A fence's run id names the run's folder in the journal. One that is a path is
    malformed: settling must neither write an abandonment outside the state folder nor
    clear the fence; the fence is kept and reported."""
    escaped = "../../outside-run"
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", escaped, created_at=_days_ago(30))
    fence = unknown_completion_hazard_path("proj1")
    fence_bytes = fence.read_bytes()
    outside = env["state"] / "runs" / escaped

    code = main(["clean"])

    assert not outside.exists()
    assert fence.read_bytes() == fence_bytes
    assert "is not a single path component" in capsys.readouterr().err
    assert code == EXIT_INTERNAL


def test_a_run_id_is_one_path_component_whatever_its_target_is_called():
    """Device names such as `lab/win` are allowed, so a run id must not carry them raw:
    its journal folder and fence would otherwise nest or be refused."""
    run_id = state_module.new_run_id("lab/win", "proj1")
    assert "/" not in run_id and "\\" not in run_id and "-lab-win-proj1-" in run_id


@pytest.mark.parametrize("sweep", ["admit", "clean"])
def test_a_malformed_abandonment_record_never_blocks_other_grant_releases(
    env, monkeypatch, capsys, sweep
):
    """An abandonment record whose `pending` is not a list is reported and left as it
    is; the sweep goes on and still pays the grant release another run owes."""
    released: list[str] = []
    _fake_coordinator(monkeypatch, released, {"now": False})
    broken = _granted_run(env, "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa", days=30,
                          abandoned=True)
    record = json.loads(broken.read_text(encoding="utf-8"))
    record["unknown_resolution"]["pending"] = True
    broken.write_text(json.dumps(record), encoding="utf-8")
    broken_bytes = broken.read_bytes()
    owed = "20260101T000100Z-LOCAL_SIM-proj1-bbbbbb"
    _granted_run(env, owed, days=30, abandoned=True)

    code = main(["admit", "list"] if sweep == "admit" else ["clean"])

    assert code == EXIT_OK
    assert released == [f"req-{owed}"]
    assert broken.read_bytes() == broken_bytes
    assert "pending is not a list of names" in capsys.readouterr().err


@pytest.mark.parametrize("step", ["clean", "resolve-unknown"])
def test_a_commit_fence_stripped_of_its_outputs_never_bypasses_the_runs_lock(
    env, capsys, step
):
    """A commit run holds its commit lock. If its fence loses `outputs` by hand, it reads
    as an untransferred run's: settling and `resolve-unknown` take both of a run's own
    locks, so the commit run's live lock still keeps its fence and journal."""
    _stale_run(env, OLD_RUN, days=30, per_run=True)
    fence = unknown_completion_hazard_path("proj1", run_id=OLD_RUN)
    fence_bytes = fence.read_bytes()
    live = ProjectLock(state_module.run_lock_key("proj1", "commit", OLD_RUN), "LOCAL_SIM",
                       run_id=OLD_RUN).acquire()
    try:
        code = main(["clean"] if step == "clean" else
                    ["resolve-unknown", OLD_RUN, "--confirmed-ended"])
    finally:
        live.release()

    assert fence.read_bytes() == fence_bytes
    err = capsys.readouterr().err
    assert "stale_run_abandoned" not in err and "unknown_completion_resolved" not in err
    assert code == (EXIT_OK if step == "clean" else EXIT_INTERNAL)


@pytest.mark.parametrize(("name", "windows", "safe"), [
    ("C:x", True, False), ("x:stream", True, False), ("nul.txt", True, False),
    ("run.", True, False), ("a\\b", True, False),
    ("C:x", False, True), ("lab?win", False, True), ("research|notes", False, True),
    ("a/b", False, False), ("..", False, False), ("a\x00b", False, False),
])
def test_a_run_id_is_read_when_it_is_one_safe_component_on_this_controller(
    name, windows, safe
):
    """An existing run id is read and recovered when it is one safe path component here.
    On Windows `C:x` names a drive's folder and `x:stream` a stream, so neither is one;
    on POSIX both are plain names, as are `?` and `|`."""
    assert state_module.local_component(name, windows=windows) is safe


@pytest.mark.parametrize("command", [
    ["resume", "a/b"], ["cancel", ".."], ["resolve-unknown", "x\x00y", "--confirmed-ended"],
])
def test_recovery_refuses_a_run_id_that_is_not_one_path_component(env, capsys, command):
    """`resume`, `cancel` and `resolve-unknown` take a run ID as the journal names it:
    one safe path component on this controller."""
    with pytest.raises(SystemExit) as refused:
        main(command)
    assert refused.value.code == 2
    assert "expected a run ID, not a path" in capsys.readouterr().err


@pytest.mark.skipif(os.name == "nt", reason="these names cannot exist on Windows")
@pytest.mark.parametrize("step", ["resolve-unknown", "clean"])
def test_a_run_an_older_remrun_named_with_posix_only_characters_is_still_settled(
    env, capsys, step
):
    """An older remrun put raw target and project names in run ids. On POSIX, `lab?win`
    or `research|notes` there still make one safe folder name, so such a run can be
    resolved or settled as before."""
    run_id = "20260101T000000Z-lab?win-research|notes-aaaaaa"
    _stale_run(env, run_id, days=30, per_run=True)

    command = (["resolve-unknown", run_id, "--confirmed-ended"] if step == "resolve-unknown"
               else ["clean"])
    assert main(command) == EXIT_OK

    assert read_unknown_completion_hazard("proj1", run_id=run_id) is None


def test_every_new_run_id_is_one_portable_path_component():
    """Device and project names may hold characters a path component cannot; the run id
    made from them must still be one on every platform."""
    for target, project in (("lab/win", "proj1"), ("lab:win", "a\\b"), ("x|y", 'q"r')):
        run_id = state_module.new_run_id(target, project)
        assert state_module.portable_component(run_id), run_id


def test_a_fence_named_in_other_case_still_pins_its_run(env, capsys):
    """On a filesystem that ignores case, `X.JSON` is the run's fence for a direct read,
    so listing must find it too: `clean --keep 0` keeps the journal it pins."""
    from remrun.config import case_insensitive, current_os_key

    _stale_run(env, OLD_RUN, days=1, per_run=True)
    fence = unknown_completion_hazard_path("proj1", run_id=OLD_RUN)
    shouted = fence.with_suffix(".JSON")
    fence.rename(shouted)
    if not (case_insensitive(current_os_key()) and fence.exists()):
        pytest.skip("this platform's filesystem tells names apart by case")
    assert read_unknown_completion_hazard("proj1", run_id=OLD_RUN) is not None

    assert main(["clean", "--keep", "0"]) == EXIT_OK

    assert (env["state"] / "runs" / OLD_RUN / "summary.json").exists()
    assert shouted.exists()


@pytest.mark.parametrize("pending", [False, None, "missing"])
def test_prune_never_deletes_a_malformed_abandonment_record(
    env, monkeypatch, capsys, pending
):
    """A record must say what it still owes as an explicit list of names. One whose
    `pending` is anything else, missing or null included, may still owe a grant
    release: it is reported for repair, and pruning keeps it, even under
    `clean --keep 0`."""
    _fake_coordinator(monkeypatch, [], {"now": False})
    broken = _granted_run(env, OLD_RUN, days=30, abandoned=True)
    record = json.loads(broken.read_text(encoding="utf-8"))
    if pending == "missing":
        del record["unknown_resolution"]["pending"]
    else:
        record["unknown_resolution"]["pending"] = pending
    broken.write_text(json.dumps(record), encoding="utf-8")
    broken_bytes = broken.read_bytes()

    assert main(["clean", "--keep", "0"]) == EXIT_OK

    assert "pending is not a list of names" in capsys.readouterr().err
    assert broken.read_bytes() == broken_bytes


def test_a_fence_an_older_remrun_wrote_for_a_slashed_target_names_the_file_to_delete(
    env, capsys
):
    """An older remrun put a target's raw name in its run ids, so a run on `lab/win`
    got an id that is two path components. remrun cannot settle such a fence soundly;
    every place that refuses it says which file to delete once the command has ended,
    so nobody has to work that out."""
    legacy = "20260101T000000Z-lab/win-proj1-abcdef"
    write_unknown_completion_hazard("proj1", "lab/win", legacy, created_at=_days_ago(30))
    fence = unknown_completion_hazard_path("proj1")
    fence_bytes = fence.read_bytes()

    assert main(["clean"]) == EXIT_INTERNAL
    assert f"delete {fence} to lift the fence" in capsys.readouterr().err
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print(1)"]) == EXIT_INTERNAL
    assert f"delete {fence} to lift the fence" in capsys.readouterr().err
    assert fence.read_bytes() == fence_bytes


def test_a_retried_settle_asks_the_registry_again_and_withdraws_if_the_job_runs(
    env, monkeypatch, capsys
):
    """A registry outage let a settle record its abandonment; it stopped before clearing
    the fence. The retry asks the registry again: the job is seen running, so the fence
    stays and the recorded abandonment is withdrawn, leaving the summary as it was."""
    summary_path = _stale_run(env, OLD_RUN, days=30, per_run=True)
    original = json.loads(summary_path.read_text(encoding="utf-8"))
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.LOCAL_SIM]\n", "[devices.LOCAL_SIM]\nobserve_jobs = true\n"), encoding="utf-8")
    outage = {"now": True}
    row = {"job_id": OLD_RUN, "project": "proj1", "target": "LOCAL_SIM", "state": "RUNNING",
           "source_controller": cli_module.controller_label(), "phase": "command"}

    class Registry:
        def query_observed_jobs(self, **_kwargs):  # noqa: ANN003, ANN201
            if outage["now"]:
                raise TransportError("injected registry outage")
            return {"status": "ok", "jobs": [row]}

    monkeypatch.setattr(cli_module, "make_transport", lambda device: Registry())
    real_clear = cli_module.clear_unknown_completion_hazard

    def dies(*args, **kwargs):  # noqa: ANN002, ANN003
        raise KeyboardInterrupt  # the process is killed here

    monkeypatch.setattr(cli_module, "clear_unknown_completion_hazard", dies)
    assert main(["clean"]) == cli_module.EXIT_CANCELLED
    assert json.loads(summary_path.read_text())["completion_state"] == "abandoned"
    monkeypatch.setattr(cli_module, "clear_unknown_completion_hazard", real_clear)
    outage["now"] = False
    capsys.readouterr()

    assert main(["clean"]) == EXIT_OK

    assert read_unknown_completion_hazard("proj1", run_id=OLD_RUN) is not None
    assert "abandonment recorded for it is withdrawn" in capsys.readouterr().err
    assert json.loads(summary_path.read_text(encoding="utf-8")) == original


def test_settling_never_writes_through_a_linked_journal_folder(env, tmp_path, capsys):
    """A run's journal folder replaced by a link would let settling write its summary
    wherever the link leads. The run is left unsettled and reported, its fence kept."""
    _stale_run(env, OLD_RUN, days=30, per_run=True, summary=False)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (env["state"] / "runs").mkdir(parents=True, exist_ok=True)
    (env["state"] / "runs" / OLD_RUN).symlink_to(elsewhere, target_is_directory=True)
    fence = unknown_completion_hazard_path("proj1", run_id=OLD_RUN)
    fence_bytes = fence.read_bytes()

    assert main(["clean"]) == EXIT_OK

    assert list(elsewhere.iterdir()) == []
    assert fence.read_bytes() == fence_bytes
    err = capsys.readouterr().err
    assert "stale_run_unsettled" in err and "is a link" in err


def test_a_listed_fence_that_is_not_the_file_its_run_reads_is_reported(
    env, monkeypatch, capsys
):
    """Listing matches fence names the way the platform's usual filesystem folds them,
    but a volume can tell apart names that fold alike (a case-sensitive one under macOS
    or Windows). A listed fence that a direct read of its run would not find is not
    taken for that run's fence: it is reported as malformed and its project stays
    fenced, instead of a cleanup that exits 0 while the file blocks for good. A fold
    that equates `_` and `-`, which this volume does not, stands in for such a volume."""
    _stale_run(env, OLD_RUN, days=30, per_run=True)
    fence = unknown_completion_hazard_path("proj1", run_id=OLD_RUN)
    misnamed = fence.with_name(fence.name.replace("LOCAL_SIM", "LOCAL-SIM"))
    fence.rename(misnamed)
    monkeypatch.setattr(state_module, "_fs_name",
                        lambda name: name.replace("_", "-").casefold())
    assert read_unknown_completion_hazard("proj1", run_id=OLD_RUN) is None

    assert main(["clean"]) == EXIT_INTERNAL

    assert str(misnamed) in capsys.readouterr().err
    assert misnamed.exists()


def test_a_fence_name_differing_only_in_case_is_not_the_same_file_by_name_alone():
    """Windows path equality ignores case, so on a case-sensitive Windows volume it would
    take `X.JSON` for the run's `X.json` without asking the filesystem. Only the exact
    name, or the filesystem's own word, makes them one file."""
    from pathlib import PureWindowsPath

    listed = PureWindowsPath(r"C:\state\hazards\project\p\runs\X.JSON")
    canonical = PureWindowsPath(r"C:\state\hazards\project\p\runs\X.json")
    assert listed == canonical  # what Windows path equality says
    assert state_module._same_file(listed, canonical) is False  # neither exists here


def test_a_fence_whose_age_cannot_be_read_is_reported(env, capsys):
    """A fence whose created_at does not parse never expires. It is reported as an error
    of its project, which stays fenced: its other expired fences are not settled either,
    and `clean` fails rather than prune past it."""
    fence = unknown_completion_hazard_path("proj1")
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", OLD_RUN, created_at="yesterday")
    _stale_run(env, OTHER_OLD_RUN, days=30, per_run=True)

    assert main(["clean"]) == EXIT_INTERNAL

    err = capsys.readouterr().err
    assert "does not parse" in err and "stale_run_abandoned" not in err
    assert fence.exists()
    assert unknown_completion_hazard_path("proj1", run_id=OTHER_OLD_RUN).exists()


def test_a_fence_folder_that_cannot_be_read_keeps_its_project_fenced(env, capsys):
    """A project whose per-run fences cannot be listed may hide a fence that pins a
    run's journal. Nothing of that project is settled, its readable project-wide fence
    included, and `clean --keep 0` refuses to prune rather than delete what the hidden
    fence protects."""
    _stale_run(env, OLD_RUN, days=30)
    hidden = _stale_run(env, OTHER_OLD_RUN, days=30, per_run=True)
    fence = unknown_completion_hazard_path("proj1")
    fence_bytes = fence.read_bytes()
    runs = unknown_completion_hazard_path("proj1", run_id=OTHER_OLD_RUN).parent
    runs.chmod(0)
    try:
        if os.access(runs, os.R_OK):
            pytest.skip("this account can read a folder with no permissions")
        code = main(["clean", "--keep", "0"])
    finally:
        runs.chmod(0o755)

    assert code == EXIT_INTERNAL
    assert str(runs) in capsys.readouterr().err
    assert fence.read_bytes() == fence_bytes
    assert hidden.exists()


def test_a_malformed_expired_fence_is_never_abandoned(env, capsys):
    fence = unknown_completion_hazard_path("proj1")
    fence.parent.mkdir(parents=True)
    bad = json.dumps({
        "version": 1, "project_id": "proj1", "target": "LOCAL_SIM", "run_id": OLD_RUN,
        "created_at": _days_ago(30), "completion_state": "maybe",
    })
    fence.write_text(bad, encoding="utf-8")

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w')"]) == EXIT_INTERNAL
    assert main(["clean"]) == EXIT_INTERNAL

    assert not (env["remote_proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "hazard is malformed" in err and "stale_run" not in err
    assert fence.read_text(encoding="utf-8") == bad


def test_run_wait_lock_gives_up_after_timeout(env, monkeypatch, capsys):
    holder = _foreign_lock(4242)
    _holder_pid_is(monkeypatch, 4242, alive=True)

    code = main([
        "run", "LOCAL_SIM", "--wait-lock", "0.6", "--",
        "python", "-c", "open('ran.txt','w')",
    ])

    assert code == EXIT_INTERNAL
    assert not (env["remote_proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert err.count("remrun: lock_wait") == 1
    assert "gave up after waiting 0.6s" in err
    assert holder.path.is_dir()
    holder.release()


@pytest.mark.parametrize("value", ["-1", "nan", "inf", "soon"])
def test_run_wait_lock_rejects_invalid_seconds(env, value, capsys):
    with pytest.raises(SystemExit) as exc:
        main(["run", "LOCAL_SIM", "--wait-lock", value, "--", "true"])
    assert exc.value.code == 2


def test_controller_loss_during_dispatch_leaves_receipt_and_unknown_hazard(
    env, monkeypatch
):
    class ControllerLost(BaseException):
        pass

    def vanish_during_dispatch(*_args, **_kwargs):
        raise ControllerLost("injected controller loss")

    monkeypatch.setattr(LocalSimTransport, "exec", vanish_during_dispatch)
    with pytest.raises(ControllerLost):
        main(["run", "LOCAL_SIM", "--", "python", "-c", "print('maybe')"])

    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    assert len(summaries) == 1
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["phase"] == "exec"
    assert summary["completion_state"] == "unknown"
    assert summary["terminal"] is False
    hazards = list((env["state"] / "hazards" / "project").glob("*/unknown.json"))
    assert len(hazards) == 1


def test_finalization_exception_after_known_completion_writes_terminal_receipt(
    env, monkeypatch
):
    import remrun.cli as climod

    def fail_finalization(**_kwargs):
        raise RuntimeError("injected finalization failure")

    monkeypatch.setattr(climod, "postrun_pullback", fail_finalization)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('done')"]) == EXIT_INTERNAL

    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["terminal"] is True
    assert summary["completion_state"] == "finalization_failed"
    assert summary["command_exit_code"] == 0
    assert summary["phase"] == "pullback"
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_pullback_transport_failure_keeps_completed_command_conclusive(
    env, monkeypatch, capsys
):
    import remrun.cli as climod

    def fail_pullback(**_kwargs):
        raise TransportError("injected locked local temp")

    monkeypatch.setattr(climod, "postrun_pullback", fail_pullback)
    code = main([
        "run", "LOCAL_SIM", "--", "python", "-c",
        "open('ran-once.txt','a').write('x')",
    ])

    assert code == EXIT_TRANSFER
    assert (env["remote_proj"] / "ran-once.txt").read_text(encoding="utf-8") == "x"
    err = capsys.readouterr().err
    assert "transfer_error" in err
    assert "completion_unknown" not in err
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["phase"] == "pullback"
    assert summary["completion_state"] == "finalization_failed"
    assert summary["command_started"] is True
    # Automation reads either the process exit or the summary; both must say the
    # run failed in transfer, while the command's own success stays recorded.
    assert summary["exit_code"] == code
    assert summary["command_exit_code"] == 0
    assert summary["terminal"] is True
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_pullback_failure_after_guard_failure_keeps_guard_exit_in_summary(
    env, monkeypatch
):
    import remrun.cli as climod

    configure_memory_guard(env)

    def guard_terminated(self, command, cwd, **kwargs):
        del self, command, cwd
        reservation = kwargs["memory_reservation"]
        guard = {
            "schema": 1, "status": "terminated", "reason": "host_memory_reserve",
            "detail": "test", "command_started": True, "command_exit_code": None,
            "helper_exit_code": 125, "max_command_bytes": None,
            "command_limit_enforced": False, "command_limit_bytes": None,
            "enforced_command_limit_bytes": None,
            "min_available_bytes": reservation.min_available_bytes,
            "peak_command_bytes": 1, "cleanup_complete": True,
            "min_host_available_bytes": reservation.min_available_bytes + 1,
        }
        return ExecResult(125, "", "", None, guard, memory_reservation=reservation)

    def fail_pullback(**_kwargs):
        raise TransportError("injected locked local temp")

    monkeypatch.setattr(LocalSimTransport, "exec", guard_terminated)
    monkeypatch.setattr(climod, "postrun_pullback", fail_pullback)
    code = main(["run", "LOCAL_SIM", "--no-telemetry", "--", "python", "-c", "pass"])

    # The guard outcome outranks the later transfer error in both places.
    assert code == EXIT_GUARD
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["phase"] == "pullback"
    assert summary["exit_code"] == EXIT_GUARD
    assert "injected locked local temp" in summary["error"]


def test_auto_resolves_target(env):
    # With only LOCAL_SIM configured, --auto resolves to it.
    code = main(["run", "--auto", "--", "python", "-c", "open('auto.txt','w').write('ok')"])
    assert code == EXIT_OK
    assert (env["proj"] / "auto.txt").read_text() == "ok"


def test_dry_run_does_not_execute(env):
    code = main(["run", "LOCAL_SIM", "--dry-run", "--",
                 "python", "-c", "open('nope.txt','w').write('x')"])
    assert code == EXIT_OK
    assert not (env["proj"] / "nope.txt").exists()
    assert not (env["remote_proj"]).exists() or not (env["remote_proj"] / "nope.txt").exists()


def test_no_workload_uses_exact_legacy_exec_path(env, monkeypatch):
    import remrun.cli as climod

    def forbidden_probe(*_args, **_kwargs):
        raise AssertionError("ordinary run must not probe resources")

    real_exec = LocalSimTransport.exec
    calls: list[tuple[list[str], dict]] = []

    def capture_exec(self, command, **kwargs):
        calls.append((command, kwargs))
        return real_exec(self, command, **kwargs)

    monkeypatch.setattr(climod, "probe_target_resources", forbidden_probe)
    monkeypatch.setattr(LocalSimTransport, "exec", capture_exec)
    command = ["python", "-c", "open('legacy.txt','w').write('ok')"]

    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_OK
    assert calls == [
        (
            command,
            {
                "cwd": str(env["remote_proj"]),
                "env": {},
                "path_prepend": [],
                "telemetry": True,
                "on_stdout": calls[0][1]["on_stdout"],
            },
        )
    ]
    assert "REMRUN_RUN_CONTEXT" not in calls[0][1]["env"]
    run = next((env["state"] / "runs").iterdir())
    assert not list(run.glob("run-context*"))
    summary = json.loads((run / "summary.json").read_text(encoding="utf-8"))
    assert "workload" not in summary
    assert "workload" not in summary["plan"]


def test_unselected_malformed_resources_remain_inert(env, monkeypatch):
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text(
        '[resources.default]\ncores = "not-an-integer"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "remrun.cli.probe_target_resources",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("unselected legacy config must remain inert")
        ),
    )
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('legacy')"]) == EXIT_OK


def test_workload_context_is_target_native_and_argv_is_unchanged(
    env, monkeypatch
):
    from remrun.resource_envelope import Metric
    from remrun.resource_probe import ResourceSnapshot

    configure_workload(env, require_receipt=True)

    def measured(value):
        return Metric(value, "measured", "test", "exact")

    monkeypatch.setattr(
        "remrun.cli.probe_target_resources",
        lambda *_a, **_k: ResourceSnapshot(
            status="ok",
            platform="test",
            machine="test",
            logical_cores=measured(8),
            effective_cores=measured(8),
            cpu_busy_pct=measured(25),
            cpu_sample_interval_ms=500,
            ram_total_bytes=measured(16 * 1024**3),
            ram_available_bytes=measured(8 * 1024**3),
            gpu_kind="none",
        ),
    )
    real_exec = LocalSimTransport.exec
    calls: list[tuple[list[str], dict]] = []

    def capture_exec(self, command, **kwargs):
        calls.append((command, kwargs))
        return real_exec(self, command, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec", capture_exec)
    command = receipt_writing_command()
    assert main(["run", "LOCAL_SIM", "--workload", "demo.work", "--", *command]) == EXIT_OK

    assert calls[-1][0] == command
    context_path = calls[-1][1]["env"]["REMRUN_RUN_CONTEXT"]
    assert context_path.startswith(str(env["state"] / "runs"))
    assert not context_path.startswith(str(env["proj"]))
    run = next((env["state"] / "runs").iterdir())
    context = json.loads(
        (run / "run-context.controller.v1.json").read_text(encoding="utf-8")
    )
    assert context["workload"]["receipt"]["path"].endswith(
        "workload-receipt.v1.json"
    )
    assert context["resources"]["status"] == "ok"
    assert (env["proj"] / "adapted.txt").read_text() == "adapted"
    summary = json.loads((run / "summary.json").read_text(encoding="utf-8"))
    assert summary["receipt"]["status"] == "valid"
    assert summary["command"] == command
    assert summary["telemetry"]["memory"]["metric"] == "rss_sum_sampled"
    assert summary["workload_profile"]["status"] == "recorded"
    assert summary["workload_cleanup"] == {
        "context": "deleted",
        "receipt": "deleted",
    }
    workload_rows = load_profiles(env["state"])[WORKLOAD_PROFILES_KEY]["entries"]
    assert len(workload_rows) == 1
    row = next(iter(workload_rows.values()))
    assert row["setting"] == {"workers": 1}
    assert row["work_unit"] == "case"
    assert row["throughput"] > 0
    assert (run / "workload-receipt.controller.v1.json").exists()
    assert not Path(context_path).exists()


def test_workload_profiles_use_target_wall_not_controller_staging_time(
    env, monkeypatch
):
    from remrun.resource_probe import unavailable_snapshot

    configure_workload(env, require_receipt=True)
    monkeypatch.setattr(
        "remrun.cli.probe_target_resources",
        lambda *_a, **_k: unavailable_snapshot("unavailable", "test"),
    )
    real_exec = LocalSimTransport.exec

    def delayed_exec(self, *args, **kwargs):
        time.sleep(0.35)
        return real_exec(self, *args, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec", delayed_exec)
    command = receipt_writing_command("timed")

    assert main([
        "run", "LOCAL_SIM", "--workload", "demo.work", "--", *command
    ]) == EXIT_OK

    summary = json.loads(
        next((env["state"] / "runs").glob("*/summary.json")).read_text(
            encoding="utf-8"
        )
    )
    target_wall = summary["telemetry"]["wall_sec"]
    assert summary["duration_sec"] - target_wall >= 0.3
    profiles = load_profiles(env["state"])
    generic = device_profile(
        profiles,
        "proj1",
        command_key(command),
        "LOCAL_SIM",
    )
    workload_row = next(
        iter(profiles[WORKLOAD_PROFILES_KEY]["entries"].values())
    )
    assert generic["exec_s"] == pytest.approx(target_wall, abs=0.001)
    assert workload_row["exec_s"] == pytest.approx(target_wall, abs=0.001)
    assert workload_row["throughput"] == pytest.approx(
        1 / target_wall,
        abs=0.001,
    )


def test_default_workload_is_explicit_project_opt_in(env):
    configure_workload(env, require_receipt=True, default=True)
    command = receipt_writing_command("default")
    assert main(["run", "LOCAL_SIM", "--", *command]) == EXIT_OK
    assert (env["proj"] / "adapted.txt").read_text() == "default"


def test_required_envelope_missing_policy_aborts_before_command(env):
    configure_workload(env, require_envelope=True, device_policy=False)
    code = main([
        "run",
        "LOCAL_SIM",
        "--workload",
        "demo.work",
        "--",
        "python",
        "-c",
        "open('must-not-run.txt','w').write('x')",
    ])
    assert code == EXIT_INTERNAL
    assert not (env["remote_proj"] / "must-not-run.txt").exists()
    summary = json.loads(
        next((env["state"] / "runs").glob("*/summary.json")).read_text(
            encoding="utf-8"
        )
    )
    assert summary["phase"] == "workload_admission"


def test_optional_missing_policy_stages_explicit_fallback_context(env):
    configure_workload(env, device_policy=False)
    script = (
        "import json,os,pathlib;"
        "ctx=json.load(open(os.environ['REMRUN_RUN_CONTEXT']));"
        "pathlib.Path('policy.txt').write_text(ctx['resources']['status'])"
    )
    assert main([
        "run", "LOCAL_SIM", "--workload", "demo.work", "--", "python", "-c", script
    ]) == EXIT_OK
    assert (env["proj"] / "policy.txt").read_text() == "policy_missing"


@pytest.mark.parametrize(
    "require_receipt,expected",
    [(False, EXIT_OK), (True, EXIT_INTERNAL)],
)
def test_context_staging_failure_obeys_required_boundary(
    env, monkeypatch, require_receipt, expected
):
    configure_workload(env, require_receipt=require_receipt)
    real_push = LocalSimTransport.push_file

    def fail_context(self, local_path, remote_path):
        if remote_path.endswith("run-context.v1.json"):
            raise TransportError("injected context staging failure")
        return real_push(self, local_path, remote_path)

    monkeypatch.setattr(LocalSimTransport, "push_file", fail_context)
    command = (
        "import os,pathlib;"
        "pathlib.Path('staging.txt').write_text("
        "'context' if 'REMRUN_RUN_CONTEXT' in os.environ else 'legacy')"
    )
    code = main([
        "run", "LOCAL_SIM", "--workload", "demo.work", "--", "python", "-c", command
    ])
    assert code == expected
    if require_receipt:
        assert not (env["remote_proj"] / "staging.txt").exists()
    else:
        assert (env["proj"] / "staging.txt").read_text() == "legacy"


@pytest.mark.parametrize(
    "require_receipt,expected",
    [(False, EXIT_OK), (True, EXIT_INTERNAL)],
)
def test_missing_receipt_is_checked_only_after_pullback(
    env, require_receipt, expected
):
    configure_workload(env, require_receipt=require_receipt)
    code = main([
        "run",
        "LOCAL_SIM",
        "--workload",
        "demo.work",
        "--",
        "python",
        "-c",
        "open('pulled-before-contract.txt','w').write('yes')",
    ])
    assert code == expected
    assert (env["proj"] / "pulled-before-contract.txt").read_text() == "yes"
    summary = json.loads(
        next((env["state"] / "runs").glob("*/summary.json")).read_text(
            encoding="utf-8"
        )
    )
    assert summary["command_exit_code"] == 0
    assert summary["receipt"]["status"] == "missing"
    assert summary["workload_profile"]["status"] == "not_recorded"
    profiles = load_profiles(env["state"])
    assert WORKLOAD_PROFILES_KEY not in profiles
    if require_receipt:
        assert profiles == {}


@pytest.mark.parametrize(
    "extra_arg,detail",
    [
        ("--no-telemetry", "detailed telemetry was disabled"),
        ("--no-pullback", "pullback was disabled"),
    ],
)
def test_workload_profile_requires_telemetry_and_verified_pullback(
    env, extra_arg, detail
):
    configure_workload(env, require_receipt=True)
    command = receipt_writing_command()

    assert main([
        "run",
        "LOCAL_SIM",
        "--workload",
        "demo.work",
        extra_arg,
        "--",
        *command,
    ]) == EXIT_OK

    summary = json.loads(
        next((env["state"] / "runs").glob("*/summary.json")).read_text(
            encoding="utf-8"
        )
    )
    assert summary["receipt"]["status"] == "valid"
    assert summary["workload_profile"] == {
        "status": "not_recorded",
        "detail": detail,
    }
    profiles = load_profiles(env["state"])
    assert WORKLOAD_PROFILES_KEY not in profiles
    if extra_arg == "--no-pullback":
        assert profiles == {}


def test_workload_profile_rejects_failed_command_even_with_valid_receipt(env):
    configure_workload(env, require_receipt=True)
    command = receipt_writing_command()
    command[-1] += "\nraise SystemExit(7)\n"

    assert main([
        "run", "LOCAL_SIM", "--workload", "demo.work", "--", *command
    ]) == 7

    summary = json.loads(
        next((env["state"] / "runs").glob("*/summary.json")).read_text(
            encoding="utf-8"
        )
    )
    assert summary["receipt"]["status"] == "valid"
    assert summary["workload_profile"]["status"] == "not_recorded"
    assert load_profiles(env["state"]) == {}


def test_workload_observation_rejects_unknown_metrics_and_zero_work():
    workload = WorkloadSpec(
        name="demo.work",
        protocol=1,
        adapter_id="demo.policy",
        adapter_version=1,
        work_unit="case",
        require_envelope=False,
        require_receipt=False,
    )
    receipt_data = {
        "status": "applied",
        "evaluation": "trial",
        "setting": {"workers": 2},
        "constraints": {"process_cap": 2},
        "work": {"unit": "case", "count": 1},
        "setting_fingerprint": "sha256:test",
    }
    telemetry = {
        "schema": 1,
        "wall_sec": 1.0,
        "process_tree_drained": True,
        "memory": {
            "peak_bytes": None,
            "metric": "rss_sum_sampled",
            "coverage": "sampler_failed",
        },
        "cpu": {
            "cpu_sec": None,
            "avg_cpu_pct": None,
            "coverage": "sampler_failed",
        },
        "gpu": {
            "scope": "whole_device",
            "max_util_pct": None,
            "min_vram_free_bytes": None,
            "unified_memory_min_available_bytes": None,
            "status": "unavailable",
        },
    }

    observation, detail = _workload_observation_from_run(
        project_id="proj",
        command=["python", "run.py"],
        device="LOCAL_SIM",
        workload=workload,
        receipt=ReceiptValidation("valid", data=receipt_data),
        telemetry=telemetry,
        trip_s=2,
        updated="now",
    )
    assert observation is None
    assert "memory telemetry" in detail

    telemetry["memory"] = {
        "peak_bytes": 1024,
        "metric": "rss_sum_sampled",
        "coverage": "known_tree_drained",
    }
    telemetry["cpu"] = {
        "cpu_sec": 1,
        "avg_cpu_pct": 100,
        "coverage": "wait4_known_tree_drained_detached_possible",
    }
    telemetry["process_tree_drained"] = False
    observation, detail = _workload_observation_from_run(
        project_id="proj",
        command=["python", "run.py"],
        device="LOCAL_SIM",
        workload=workload,
        receipt=ReceiptValidation("valid", data=receipt_data),
        telemetry=telemetry,
        trip_s=2,
        updated="now",
    )
    assert observation is None
    assert "not proven drained" in detail

    telemetry["process_tree_drained"] = True
    telemetry["gpu"] = {
        "scope": "garbage",
        "max_util_pct": 999,
        "min_vram_free_bytes": 1,
        "status": "fabricated",
    }
    observation, detail = _workload_observation_from_run(
        project_id="proj",
        command=["python", "run.py"],
        device="LOCAL_SIM",
        workload=workload,
        receipt=ReceiptValidation("valid", data=receipt_data),
        telemetry=telemetry,
        trip_s=2,
        updated="now",
    )
    assert observation is None
    assert "GPU telemetry" in detail

    receipt_data["work"]["count"] = 0
    observation, detail = _workload_observation_from_run(
        project_id="proj",
        command=["python", "run.py"],
        device="LOCAL_SIM",
        workload=workload,
        receipt=ReceiptValidation("valid", data=receipt_data),
        telemetry=telemetry,
        trip_s=2,
        updated="now",
    )
    assert observation is None
    assert "work count" in detail


def test_workload_observation_keeps_unified_memory_pressure():
    workload = WorkloadSpec(
        name="demo.work",
        protocol=1,
        adapter_id="demo.policy",
        adapter_version=1,
        work_unit="case",
        require_envelope=False,
        require_receipt=False,
    )
    receipt = ReceiptValidation(
        "valid",
        data={
            "status": "applied",
            "evaluation": "trial",
            "setting": {"workers": 2},
            "constraints": {"process_cap": 2},
            "work": {"unit": "case", "count": 2},
            "setting_fingerprint": "sha256:test",
        },
    )
    telemetry = {
        "schema": 1,
        "wall_sec": 1.0,
        "process_tree_drained": True,
        "memory": {
            "peak_bytes": 1024,
            "metric": "rss_sum_sampled",
            "coverage": "known_tree_drained",
        },
        "cpu": {
            "cpu_sec": 1,
            "avg_cpu_pct": 100,
            "coverage": "wait4_known_tree_drained_detached_possible",
        },
        "gpu": {
            "scope": "whole_device",
            "max_util_pct": None,
            "min_vram_free_bytes": None,
            "unified_memory_min_available_bytes": 4096,
            "status": "unavailable",
        },
    }

    observation, detail = _workload_observation_from_run(
        project_id="proj",
        command=["python", "run.py"],
        device="LOCAL_SIM",
        workload=workload,
        receipt=receipt,
        telemetry=telemetry,
        trip_s=2,
        updated="now",
    )

    assert detail == ""
    assert observation is not None
    assert observation.gpu["min_vram_free_bytes"] is None
    assert observation.gpu["unified_memory_min_available_bytes"] == 4096


def test_workload_dry_run_does_not_probe_or_stage(env, monkeypatch):
    configure_workload(env, require_receipt=True)
    monkeypatch.setattr(
        "remrun.cli.probe_target_resources",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("dry run must not sample resources")
        ),
    )
    assert main([
        "run",
        "LOCAL_SIM",
        "--workload",
        "demo.work",
        "--dry-run",
        "--",
        "python",
        "-c",
        "print('dry')",
    ]) == EXIT_OK
    run = next((env["state"] / "runs").iterdir())
    assert not list(run.glob("run-context*"))


def test_scoped_run_pulls_declared_output(env):
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text(
        '[parallel.scopes.spec_a]\npaths = ["results/spec_a/**"]\n',
        encoding="utf-8",
    )
    code = main(["run", "LOCAL_SIM", "--scope", "spec_a", "--",
                 "python", "-c",
                 "import pathlib; p=pathlib.Path('results/spec_a/out.txt'); "
                 "p.parent.mkdir(parents=True, exist_ok=True); p.write_text('ok')"])
    assert code == EXIT_OK
    assert (env["proj"] / "results" / "spec_a" / "out.txt").read_text() == "ok"


def test_scoped_run_rejects_output_outside_declared_paths(env):
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text(
        '[parallel.scopes.spec_a]\npaths = ["results/spec_a/**"]\n',
        encoding="utf-8",
    )
    code = main(["run", "LOCAL_SIM", "--scope", "spec_a", "--",
                 "python", "-c",
                 "import pathlib; p=pathlib.Path('results/spec_b/out.txt'); "
                 "p.parent.mkdir(parents=True, exist_ok=True); p.write_text('escaped')"])
    assert code == EXIT_CONFLICT
    assert not (env["proj"] / "results" / "spec_b" / "out.txt").exists()
    saved = list((env["state"] / "conflicts").glob("*/remote/results/spec_b/out.txt"))
    assert saved and saved[0].read_text() == "escaped"


def test_unknown_scope_is_rejected_before_execution(env):
    code = main(["run", "LOCAL_SIM", "--scope", "missing", "--",
                 "python", "-c", "open('nope.txt','w').write('x')"])
    assert code == EXIT_INTERNAL
    assert not (env["proj"] / "nope.txt").exists()


def test_conflict_aborts_with_exit_2(env):
    # First run establishes a baseline with shared.txt on both sides.
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('first')"]) == EXIT_OK

    # Diverge both sides, then a run must abort before executing the command.
    (env["proj"] / "shared.txt").write_text("local-edit")
    (env["remote_proj"] / "shared.txt").write_text("remote-edit")
    code = main(["run", "LOCAL_SIM", "--",
                 "python", "-c", "open('should_not_exist.txt','w').write('x')"])
    assert code == EXIT_CONFLICT
    assert not (env["remote_proj"] / "should_not_exist.txt").exists()
    # Conflict metadata recorded outside the project tree.
    conflicts = list((env["state"] / "conflicts").glob("*/conflicts.json"))
    assert conflicts


def set_transfer_mode(env: dict, mode: str) -> None:
    """Set the deployment default ``[transfer] mode``, as an owner would."""
    defaults = env["remrun_root"] / "config" / "defaults.toml"
    text = defaults.read_text(encoding="utf-8")
    defaults.write_text(
        re.sub(r'(?m)^mode = "[a-z]+"$', f'mode = "{mode}"', text), encoding="utf-8"
    )


def test_untransferred_run_never_reconciles_or_pulls_back(env, capsys):
    """An untransferred run runs on whatever the target's checkout holds. A local-only
    file is never pushed and a local edit never overwrites the target; a file the
    command writes is never pulled back; no baseline, lock or fence is left behind;
    and the command's own exit code passes through."""
    set_transfer_mode(env, "none")
    env["remote_proj"].mkdir()
    (env["remote_proj"] / "input.txt").write_text("target copy")
    (env["proj"] / "input.txt").write_text("local copy")
    (env["proj"] / "local-only.txt").write_text("never leaves")
    job = (
        "import pathlib,sys; "
        "pathlib.Path('result.txt').write_text(pathlib.Path('input.txt').read_text()); "
        "sys.exit(3)"
    )

    assert main(["run", "LOCAL_SIM", "--", "python", "-c", job]) == 3
    assert (env["remote_proj"] / "result.txt").read_text() == "target copy"
    assert (env["remote_proj"] / "input.txt").read_text() == "target copy"
    assert not (env["remote_proj"] / "local-only.txt").exists()
    assert (env["proj"] / "input.txt").read_text() == "local copy"
    assert not (env["proj"] / "result.txt").exists()
    assert not (env["state"] / "manifests").exists()
    # It holds the lock table's guard only while publishing its fence; no lock is taken.
    assert not list((env["state"] / "locks").glob("**/*.lock"))
    assert not list((env["state"] / "hazards").glob("**/*.json"))
    (summary_path,) = (env["state"] / "runs").glob("*/summary.json")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert (summary["exit_code"], summary["command_exit_code"]) == (3, 3)
    assert (summary["files_pushed"], summary["files_pulled_post"], summary["verify"]) == (0, 0, [])
    assert "transfer_skipped" in capsys.readouterr().err


def test_untransferred_run_refuses_unready_bootstrap_without_running_setup(env, capsys):
    """Setup rebuilds an environment that other in-flight runs may be importing from,
    so an untransferred run never runs it: on a target that is not ready it refuses
    before the command, and once an ordinary run has set the target up it runs in
    place, only reading that readiness."""
    configure_managed_bootstrap(env)
    env["remote_proj"].mkdir()
    (env["remote_proj"] / "uv.lock").write_text("lock-v1", encoding="utf-8")
    job = ["python", "-c", "from pathlib import Path; Path('ran.txt').write_text('ran')"]
    set_transfer_mode(env, "none")

    assert main(["run", "LOCAL_SIM", "--", *job]) == EXIT_CONFLICT
    assert not env["venv_root"].exists()
    assert not list((env["state"] / "bootstrap").glob("*.json"))
    assert not (env["remote_proj"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "state=bootstrap-not-ready" in err and "run `remrun bootstrap LOCAL_SIM` first" in err

    set_transfer_mode(env, "safe")
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "pass"]) == EXIT_OK
    (receipt,) = (env["state"] / "bootstrap").glob("*.json")
    ready = receipt.read_bytes()
    set_transfer_mode(env, "none")
    assert main(["run", "LOCAL_SIM", "--", *job]) == EXIT_OK
    assert (env["remote_proj"] / "ran.txt").read_text() == "ran"
    assert not (env["proj"] / "ran.txt").exists()
    assert receipt.read_bytes() == ready


def test_status_and_logs(env, capsys):
    main(["run", "LOCAL_SIM", "--", "python", "-c", "print('hello-logs')"])
    capsys.readouterr()
    assert main(["status"]) == EXIT_OK
    assert main(["logs", "last"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "hello-logs" in out


def test_status_json_includes_fleet_state(env, capsys):
    assert main(["status", "--json"]) == EXIT_OK
    payload = capsys.readouterr().out
    assert '"fleet_state"' in payload
    assert '"runs"' in payload


def test_status_device_filter_applies_before_limit(env, capsys):
    runs = env["state"] / "runs"
    for run_id, target in (
        ("20260724T030000Z-WINBOX-demo-3", "WINBOX"),
        ("20260724T020000Z-MACBOX-demo-2", "MACBOX"),
        ("20260724T010000Z-WINBOX-demo-1", "WINBOX"),
    ):
        run = runs / run_id
        run.mkdir(parents=True)
        (run / "summary.json").write_text(
            json.dumps({"run_id": run_id, "target": target, "exit_code": 0}),
            encoding="utf-8",
        )

    assert main(["status", "WINBOX", "--limit", "2", "--json"]) == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert [run["run_id"] for run in payload["runs"]] == [
        "20260724T030000Z-WINBOX-demo-3",
        "20260724T010000Z-WINBOX-demo-1",
    ]
    assert main(["status", "WINBOX", "--limit", "0", "--json"]) == EXIT_OK
    assert json.loads(capsys.readouterr().out)["runs"] == []


def test_bench_records_local_and_remote_rows(env, capsys):
    cmd = ["python", "-c", "print('bench')"]
    code = main(["bench", "LOCAL_SIM", "--", *cmd])
    assert code == EXIT_OK
    key = command_key(cmd)
    profs = load_profiles(env["state"])
    # Both a LOCAL baseline row and the per-target trip row land in the profile.
    assert device_profile(profs, "proj1", key, LOCAL_DEVICE) is not None
    sim = device_profile(profs, "proj1", key, "LOCAL_SIM")
    assert sim is not None and sim["trip_s"] is not None
    assert "bench_verdict" in capsys.readouterr().err


def test_bench_no_local_skips_baseline_and_recommends_remote(env, capsys):
    cmd = ["python", "-c", "print('nl')"]
    code = main(["bench", "LOCAL_SIM", "--no-local", "--", *cmd])
    assert code == EXIT_OK
    key = command_key(cmd)
    profs = load_profiles(env["state"])
    # No local leg ran → no LOCAL baseline row, but the target trip is recorded.
    assert device_profile(profs, "proj1", key, LOCAL_DEVICE) is None
    assert device_profile(profs, "proj1", key, "LOCAL_SIM") is not None
    err = capsys.readouterr().err
    assert "bench_local_skipped" in err
    assert "recommend=remote" in err and "basis=no-local" in err


def test_plan_offload_policy_fallback_without_profile(env, capsys):
    # No bench data yet → plan still emits actionable offload guidance, falling
    # back to the host's static policy (the empty [offload] table → "ask").
    code = main(["plan", "LOCAL_SIM", "--", "python", "-c", "print('p')"])
    assert code == EXIT_OK
    err = capsys.readouterr().err
    assert "offload_policy" in err and "basis=no-measurement" in err


def test_plan_is_probe_free_by_default(env, capsys, monkeypatch):
    # Probing costs a round-trip per device, so `plan` must not do it unless asked.
    from remrun import transport as transport_mod

    def boom(self):
        raise AssertionError("plan sampled load without --probe")

    monkeypatch.setattr(transport_mod.LocalSimTransport, "sample_load", boom, raising=False)
    code = main(["plan", "LOCAL_SIM", "--json", "--", "python", "-c", "print('p')"])
    assert code == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert "candidates_probed" not in payload


def test_plan_probe_reports_live_load_and_spare_capacity(env, capsys, monkeypatch):
    # --probe exposes the same `spare` figure pick_by_load ranks on, so an orchestrator
    # sees the scheduler's own number rather than re-deriving it from a raw percentage.
    from remrun import transport as transport_mod

    monkeypatch.setattr(transport_mod.LocalSimTransport, "sample_load",
                        lambda self: 25.0, raising=False)
    code = main(["plan", "LOCAL_SIM", "--probe", "--json", "--", "python", "-c", "print('p')"])
    assert code == EXIT_OK
    probed = json.loads(capsys.readouterr().out)["candidates_probed"]
    entry = next(e for e in probed if e["name"] == "LOCAL_SIM")
    assert entry["reachable"] is True
    assert entry["cpu_busy_pct"] == 25.0
    # Nothing was asked about git, so the key is absent rather than a misleading default.
    assert "git" not in entry


def test_plan_auto_probe_displays_load_balanced_target_read_only(
    env, capsys, monkeypatch
):
    from remrun import transport as transport_mod

    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8")
        + "\n[scheduler]\n"
        + 'primary = "SIM_A"\n'
        + 'fallback = ["SIM_B"]\n'
        + "busy_floor_pct = 40\n"
        + "headroom_margin_cores = 4\n"
        + "eff_core_weight = 1.0\n"
        + "\n[devices.SIM_A]\n"
        + 'kind = "local-sim"\n'
        + 'os = "posix"\n'
        + f'project_root = "{posix(env["proj"].parent.parent / "remote-a")}"\n'
        + "perf_cores = 8\n"
        + "\n[devices.SIM_B]\n"
        + 'kind = "local-sim"\n'
        + 'os = "posix"\n'
        + f'project_root = "{posix(env["proj"].parent.parent / "remote-b")}"\n'
        + "perf_cores = 8\n",
        encoding="utf-8",
    )
    sentinel = env["proj"] / "sentinel.txt"
    sentinel.write_text("unchanged", encoding="utf-8")

    busy = {"SIM_A": 95.0, "SIM_B": 0.0, "LOCAL_SIM": 50.0}
    monkeypatch.setattr(
        transport_mod.LocalSimTransport,
        "sample_load",
        lambda self: busy[self.device.name],
        raising=False,
    )

    code = main([
        "plan", "--auto", "--probe", "--json", "--",
        "python", "-c", "print('p')",
    ])

    assert code == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["target"]["name"] == "SIM_B"
    assert payload["target_reason"] == "auto-loadbalance"
    recommended = {entry["name"]: entry["recommended"]
                   for entry in payload["candidates_probed"]}
    assert recommended["SIM_A"] is False
    assert recommended["SIM_B"] is True
    assert sentinel.read_text(encoding="utf-8") == "unchanged"
    assert not (env["proj"].parent.parent / "remote-a").exists()
    assert not (env["proj"].parent.parent / "remote-b").exists()


def _two_sims_with_presence(env, monkeypatch, routing: str, *, busy=None, now=None):
    """SIM_A is preferred and idle; SIM_B is busier. The routing file names SIM_A."""
    from datetime import datetime

    from remrun import cli as cli_mod
    from remrun import transport as transport_mod

    routing_path = env["remrun_root"] / "ROUTING.md"
    routing_path.write_text(routing, encoding="utf-8")
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8")
        + "\n[scheduler]\n"
        + 'primary = "SIM_A"\n'
        + 'fallback = ["SIM_B"]\n'
        + "\n[scheduler.routing_file]\n"
        + f'default = "{posix(routing_path)}"\n'
        + f'macos = "{posix(routing_path)}"\n'
        + f'windows = "{posix(routing_path)}"\n'
        + "".join(
            f"\n[devices.{name}]\n"
            + 'kind = "local-sim"\n'
            + 'os = "posix"\n'
            + f'project_root = "{posix(env["proj"].parent.parent / ("remote-" + name))}"\n'
            + f'state_root = "{posix(env["state"])}"\n'
            + "perf_cores = 8\n"
            for name in ("SIM_A", "SIM_B")
        ),
        encoding="utf-8",
    )
    load = busy or {"SIM_A": 0.0, "SIM_B": 10.0, "LOCAL_SIM": 50.0}
    monkeypatch.setattr(transport_mod.LocalSimTransport, "sample_load",
                        lambda self: load[self.device.name], raising=False)
    monkeypatch.setattr(cli_mod, "local_now", lambda: now or datetime(2026, 10, 21, 6, 0))


_SIM_A_WEDNESDAY = "# Routing\n\n## Owner presence\n\n- SIM_A: Wed 04:30-09:30 (owner)\n"


def _probe_plan(capsys) -> dict:
    code = main(["plan", "--auto", "--probe", "--json", "--", "python", "-c", "print('p')"])
    assert code == EXIT_OK
    return json.loads(capsys.readouterr().out)


def test_auto_keeps_an_unmeasured_job_off_the_device_the_owner_is_at(env, capsys, monkeypatch):
    """The owner sits at SIM_A on Wednesday morning: the less busy, preferred device
    must still lose to SIM_B, because a job never measured counts as heavy."""
    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_B"
    assert payload["target_reason"] == "presence-avoided"
    assert payload["owner_presence"]["status"] == "valid"
    entry = {e["name"]: e for e in payload["candidates_probed"]}
    assert entry["SIM_A"]["owner_window_until"] == "2026-10-21T09:30"
    assert "owner_window_until" not in entry["SIM_B"]


def test_auto_returns_to_the_preferred_device_once_the_window_ends(env, capsys, monkeypatch):
    from datetime import datetime

    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY,
                            now=datetime(2026, 10, 21, 9, 30))
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_A"
    assert payload["target_reason"] == "auto"


def test_an_asterisk_bullet_is_honoured_like_a_dash(env, capsys, monkeypatch):
    """A standard Markdown `*` item must switch presence on, not read as a valid empty schedule."""
    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY.replace("- SIM_A", "* SIM_A"))
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_B"
    assert payload["target_reason"] == "presence-avoided"


def test_presence_is_not_the_reason_when_load_alone_moves_the_job(env, capsys, monkeypatch):
    """The busy owner device would have lost on load anyway, so the run says so."""
    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY,
                            busy={"SIM_A": 95.0, "SIM_B": 0.0, "LOCAL_SIM": 50.0})
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_B"
    assert payload["target_reason"] == "auto-loadbalance"


def test_a_job_measured_as_short_may_use_the_owner_device(env, capsys, monkeypatch):
    """Presence avoidance is for heavy work; a two-minute job does not disturb the owner."""
    from remrun import cli as cli_mod

    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    monkeypatch.setattr(cli_mod, "_job_prediction",
                        lambda config, plan: {"dur_s": 120.0, "rss_mb": None})
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_A"
    assert "owner_window_until" not in payload["candidates_probed"][0]


def test_the_owner_device_is_a_last_resort_not_a_refusal(env, capsys, monkeypatch):
    routing = "# Routing\n\n## Owner presence\n\n- SIM_A, SIM_B: Wed 00:00-24:00\n"
    _two_sims_with_presence(env, monkeypatch, routing)
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_A"
    assert payload["target_reason"] == "presence-fallback"


@pytest.mark.parametrize(("status", "broken"), [
    ("malformed", lambda root: (root / "ROUTING.md").write_text(
        _SIM_A_WEDNESDAY + "- SIM_B: Wednesday mornings\n", encoding="utf-8")),
    ("absent", lambda root: (root / "ROUTING.md").write_text("# Routing\n", encoding="utf-8")),
    ("unavailable", lambda root: (root / "ROUTING.md").unlink()),
])
def test_a_broken_configured_schedule_never_refuses_heavy_auto_work(
        env, capsys, monkeypatch, status, broken):
    """Owner decision: presence never refuses work. A broken schedule applies no rule,
    so the preferred idle SIM_A wins exactly as if no schedule existed, and the plan
    says loudly that the configured schedule needs repair."""
    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    broken(env["remrun_root"])
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_A"
    assert payload["target_reason"] == "auto"
    presence = payload["owner_presence"]
    assert presence["status"] == status
    assert presence["detail"]
    assert presence["source"].endswith("ROUTING.md")
    assert "## Owner presence" in presence["hint"]


def test_a_routing_path_that_cannot_be_opened_never_stops_the_run(env, capsys, monkeypatch):
    """TOML can carry a NUL in a path, which no filesystem can open. That is an
    unavailable schedule like any other unreadable one, never a failed run."""
    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        'ROUTING.md"', 'ROUT\\u0000ING.md"'), encoding="utf-8")
    code = main(["run", "--auto", "--json", "--", "python", "-c", "print('ran')"])
    err = capsys.readouterr().err
    assert code == EXIT_OK, err
    events = [json.loads(line) for line in err.splitlines() if line.startswith("{")]
    presence = next(event for event in events if event["event"] == "owner_presence")
    assert presence["status"] == "unavailable"
    assert "null" in presence["detail"]
    assert "\x00" in presence["source"]
    assert "## Owner presence" in presence["hint"]


def test_a_malformed_schedule_warns_and_the_heavy_run_still_executes(env, capsys, monkeypatch):
    routing = _SIM_A_WEDNESDAY + "- SIM_B: Wednesday mornings\n"
    _two_sims_with_presence(env, monkeypatch, routing)
    marker = env["proj"] / "ran-despite-broken-schedule"
    code = main(["run", "--auto", "--", "python", "-c",
                 "from pathlib import Path; Path('ran-despite-broken-schedule').touch()"])
    err = capsys.readouterr().err
    assert code == EXIT_OK, err
    assert marker.exists()
    warning = next(line for line in err.splitlines() if "owner_presence" in line)
    assert "status=malformed" in warning and "line 6" in warning
    assert "ROUTING.md" in warning and "## Owner presence" in warning


def test_broken_schedule_still_allows_measured_short_work(env, capsys, monkeypatch):
    from remrun import cli as cli_mod

    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY + "- SIM_B: broken\n")
    monkeypatch.setattr(cli_mod, "_job_prediction", lambda config, plan: {"dur_s": 120.0})
    assert _probe_plan(capsys)["target"]["name"] == "SIM_A"


def test_dated_override_affects_heavy_auto_placement(env, capsys, monkeypatch):
    routing = _SIM_A_WEDNESDAY + "\n## Owner presence overrides\n- SIM_A: 2026-10-21 none\n"
    _two_sims_with_presence(env, monkeypatch, routing)
    assert _probe_plan(capsys)["target"]["name"] == "SIM_A"


def test_dated_override_can_add_heavy_auto_protection(env, capsys, monkeypatch):
    from datetime import datetime

    routing = _SIM_A_WEDNESDAY + "\n## Owner presence overrides\n- SIM_A: 2026-10-21 11:00-13:00\n"
    _two_sims_with_presence(env, monkeypatch, routing, now=datetime(2026, 10, 21, 12, 0))
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_B"
    assert payload["target_reason"] == "presence-avoided"


def test_run_records_why_its_device_was_chosen_and_its_label(env, capsys, monkeypatch):
    """Without the reason in the run record, nobody can tell whether --auto is used."""
    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    code = main(["run", "--auto", "--label", "regen 2019", "--",
                 "python", "-c", "print('ran')"])
    assert code == EXIT_OK
    err = capsys.readouterr().err
    assert "owner_presence" in err and "SIM_A" in err
    summary = json.loads(next((env["state"] / "runs").glob("*/summary.json")).read_text())
    assert summary["target"] == "SIM_B"
    assert summary["plan"]["target_reason"] == "presence-avoided"
    assert summary["plan"]["label"] == "regen 2019"


def _idle_sims_with_ram(env, monkeypatch, ram_gb: dict[str, int]) -> None:
    """Idle local-sim candidates in the given preference order, each declaring its RAM."""
    from remrun import transport as transport_mod

    names = list(ram_gb)
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8")
        + "\n[scheduler]\n"
        + f'primary = "{names[0]}"\n'
        + f"fallback = {json.dumps(names[1:])}\n"
        + "".join(
            f"\n[devices.{name}]\n"
            + 'kind = "local-sim"\n'
            + 'os = "posix"\n'
            + f'project_root = "{posix(env["proj"].parent.parent / ("remote-" + name))}"\n'
            + f'state_root = "{posix(env["state"])}"\n'
            + "perf_cores = 8\n"
            + f"ram_gb = {gb}\n"
            for name, gb in ram_gb.items()
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(transport_mod.LocalSimTransport, "sample_load",
                        lambda self: 0.0, raising=False)


def test_auto_places_on_the_largest_learned_peak_not_a_small_hosts_own(
    env, capsys, monkeypatch
):
    """One command key covers 3.7 GB batches (seen on the small host) and 29 GB batches
    (seen on the big one). Placement cannot tell which batch it is placing, so the
    small host's own history must not pull the job off the big host."""
    _idle_sims_with_ram(env, monkeypatch, {"SIM_SMALL": 16, "SIM_BIG": 64})
    key = command_key(["python", "-c", "print('p')"])
    update_profile(env["state"], "proj1", key, "SIM_SMALL", peak_rss_mb=3700, now="t1")
    update_profile(env["state"], "proj1", key, "SIM_BIG", peak_rss_mb=29000, now="t2")

    payload = _probe_plan(capsys)

    assert payload["target"]["name"] == "SIM_BIG"
    entry = {e["name"]: e for e in payload["candidates_probed"]}
    assert entry["SIM_SMALL"]["reachable"] is None
    assert entry["SIM_SMALL"]["detail"] == "predicted ~29000.0MB > 80% of 16.0GB"


def test_auto_keeps_a_reachable_host_above_the_ram_cutoff_when_the_fit_is_offline(
    env, monkeypatch
):
    """The RAM cutoff is advisory: with the only host that fits offline, the run must
    still go to the reachable host rather than report no target."""
    from remrun import transport as transport_mod
    from remrun.transport import ProbeResult

    _idle_sims_with_ram(env, monkeypatch, {"SIM_SMALL": 16, "SIM_MID": 32})
    argv = ["python", "-c", "open('ran.txt','w').write('ok')"]
    key = command_key(argv)
    update_profile(env["state"], "proj1", key, "SIM_SMALL", peak_rss_mb=3700, now="t1")
    update_profile(env["state"], "proj1", key, "SIM_MID", peak_rss_mb=29000, now="t2")
    real_probe = transport_mod.LocalSimTransport.probe
    monkeypatch.setattr(
        transport_mod.LocalSimTransport, "probe",
        lambda self: ProbeResult(False, None, "offline")
        if self.device.name == "SIM_SMALL" else real_probe(self),
    )

    assert main(["run", "--auto", "--", *argv]) == EXIT_OK

    summary = json.loads(next((env["state"] / "runs").glob("*/summary.json")).read_text())
    assert summary["target"] == "SIM_MID"
    assert (env["proj"] / "ran.txt").read_text() == "ok"


def test_plan_probe_reports_unknown_load_as_null_not_zero(env, capsys, monkeypatch):
    # A backend that cannot measure must yield null. Zero would read as "totally idle"
    # and attract every routing decision to the device we know least about.
    from remrun import transport as transport_mod

    monkeypatch.setattr(transport_mod.LocalSimTransport, "sample_load",
                        lambda self: None, raising=False)
    code = main(["plan", "LOCAL_SIM", "--probe", "--json", "--", "python", "-c", "print('p')"])
    assert code == EXIT_OK
    entry = json.loads(capsys.readouterr().out)["candidates_probed"][0]
    assert entry["cpu_busy_pct"] is None
    assert entry["spare_perf_core_equiv"] is None


def test_plan_check_git_reports_unknown_for_a_non_git_checkout(env, capsys, monkeypatch):
    # The live-observed case: a Syncthing-delivered working tree with no .git at all.
    # It must report `unknown`, never `same` — remrun excludes .git/**, so EXCLUDED
    # paths on such a device are unreconciled and may be stale.
    from remrun import transport as transport_mod

    monkeypatch.setattr(transport_mod.LocalSimTransport, "sample_load",
                        lambda self: 10.0, raising=False)
    code = main(["plan", "LOCAL_SIM", "--check-git", "--json", "--",
                 "python", "-c", "print('p')"])
    assert code == EXIT_OK
    entry = json.loads(capsys.readouterr().out)["candidates_probed"][0]
    assert entry["git"]["status"] == "unknown"
    assert entry["reachable"] is True          # unknown git != unreachable device


def test_doctor_reports_project_scopes_and_fleet_state(env, capsys):
    from remrun.fleet.queue import FleetQueue

    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text(
        '[parallel.scopes.spec_a]\npaths = ["results/spec_a/**"]\n'
        '[git_sync]\npeers = ["LOCAL_SIM"]\n',
        encoding="utf-8",
    )
    FleetQueue(env["state"] / "fleet" / "fleet.db").close()
    code = main(["doctor"])
    assert code == EXIT_OK
    err = capsys.readouterr().err
    assert "syncthing" in err
    assert "fleet_state" in err
    assert "sqlite_version" in err and "sqlite_wal_reset_safe=true" in err
    assert "journal_mode=wal" in err
    assert "project_write_scopes" in err and "spec_a" in err
    assert "git_sync_hook" in err and "LOCAL_SIM" in err


def test_postrun_conflict_is_terminal_and_preserves_baseline(env):
    # Establish a baseline with conflict.txt identical on both sides.
    (env["proj"] / "conflict.txt").write_text("orig")
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('A')"]) == EXIT_OK
    profile_path = env["state"] / "profiles.json"
    admitted_profile_bytes = profile_path.read_bytes()

    # A run whose command rewrites the remote copy while the local copy also
    # changes (simulated via absolute-path write) is an unresolved post-run conflict.
    lp = posix(env["proj"])
    code = main(["run", "LOCAL_SIM", "--", "python", "-c",
                 f"open('conflict.txt','w').write('REMOTE'); "
                 f"open(r'{lp}/conflict.txt','w').write('LOCAL')"])
    # Command exited 0, but remrun could not converge -> reported as a conflict.
    assert code == EXIT_CONFLICT
    assert profile_path.read_bytes() == admitted_profile_bytes
    assert (env["proj"] / "conflict.txt").read_text() == "LOCAL"      # local not clobbered
    saved = list((env["state"] / "conflicts").glob("*/remote/conflict.txt"))
    assert saved and saved[0].read_text() == "REMOTE"                  # remote copy saved aside

    # Baseline was NOT advanced: the next plain run sees both sides diverged from the
    # preserved baseline and aborts in preflight (proves the baseline wasn't poisoned).
    assert main(["run", "LOCAL_SIM", "--", "python", "-c",
                 "open('should_not_exist.txt','w').write('x')"]) == EXIT_CONFLICT
    assert not (env["remote_proj"] / "should_not_exist.txt").exists()


@pytest.mark.parametrize("local_action", ["create", "modify", "delete"])
def test_postrun_baseline_advances_only_command_attributed_paths(
    env, monkeypatch, local_action
):
    """A local-only edit during exec must remain visible to the next preflight.

    The remote command changes ``remote-output.txt``.  The injected local change to
    ``unrelated.txt`` happens only after preflight, inside the production exec seam.
    The old implementation wrote the whole postrun local and remote manifests as one
    baseline pair, teaching each half a different value for the unrelated path.  The
    next preflight then called that divergence unchanged and did nothing.
    """
    unrelated = env["proj"] / "unrelated.txt"
    if local_action != "create":
        unrelated.write_text("before")
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('seed')"]) == EXIT_OK

    real_exec = LocalSimTransport.exec

    def exec_after_unrelated_local_change(self, *args, **kwargs):
        if local_action == "delete":
            unrelated.unlink()
        else:
            unrelated.write_text("local-during-run")
        return real_exec(self, *args, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec", exec_after_unrelated_local_change)
    assert main([
        "run", "LOCAL_SIM", "--", "python", "-c",
        "open('remote-output.txt','w').write('remote-command')",
    ]) == EXIT_OK
    assert (env["proj"] / "remote-output.txt").read_text() == "remote-command"

    # The injection was for the prior run only.  This next run must reconcile the
    # still-unattributed local edit from the retained pre-run baseline.
    monkeypatch.setattr(LocalSimTransport, "exec", real_exec)
    assert main(["run", "LOCAL_SIM", "--", "python", "-c", "print('reconcile')"]) == EXIT_OK
    remote_unrelated = env["remote_proj"] / "unrelated.txt"
    if local_action == "delete":
        assert not remote_unrelated.exists()
    else:
        assert remote_unrelated.read_text() == "local-during-run"


def test_best_remote_verdict_ignores_excluded_devices():
    profs = {"p": {"k": {"MACBOX": {"trip_s": 5.0}, "WINBOX": {"trip_s": 9.0}}}}
    # Only WINBOX completed this bench; MACBOX's row is stale and must be ignored.
    rec = _best_remote_verdict(profs, "p", "k", ["WINBOX"])
    assert rec["recommend"] == "remote" and rec["best_device"] == "WINBOX"
    # No target completed -> unknown, never a stale recommendation.
    assert _best_remote_verdict(profs, "p", "k", [])["recommend"] == "unknown"


def test_bench_returns_infra_when_no_remote_leg_completes(env, monkeypatch, capsys):
    import remrun.cli as climod
    # Simulate every remote leg failing the round-trip.
    monkeypatch.setattr(climod, "cmd_run", lambda a, r: climod.EXIT_INFRA)
    code = main(["bench", "LOCAL_SIM", "--no-local", "--", "python", "-c", "print(1)"])
    assert code == EXIT_INFRA
    err = capsys.readouterr().err
    assert "bench_legs_failed" in err and "recommend=unknown" in err


def test_invalid_env_var_name_is_rejected(env):
    # A project config carrying a shell-injecting env var name must be refused.
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text('[env]\n"BAD; rm -rf x" = "1"\n')
    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "print(1)"])
    assert code == EXIT_INTERNAL   # rejected, not executed


def test_clean_keep_prunes_old_runs(env):
    for i in range(3):
        main(["run", "LOCAL_SIM", "--", "python", "-c", f"print({i})"])
    runs_root = env["state"] / "runs"
    assert len(list(runs_root.iterdir())) == 3

    # Dry-run keeps everything.
    assert main(["clean", "--keep", "1", "--dry-run"]) == EXIT_OK
    assert len(list(runs_root.iterdir())) == 3

    # Real clean keeps only the newest run.
    assert main(["clean", "--keep", "1"]) == EXIT_OK
    assert len(list(runs_root.iterdir())) == 1


@pytest.fixture()
def two_device_env(tmp_path: Path, monkeypatch):
    """Two reachable sim devices, SIM_A preferred, each with its own remote tree.

    Mirrors the field topology behind the 2026-07-27 reports: --auto ranks one device
    first, that device's tree has a conflict, and a second reachable device is clean.
    """
    remrun_root = tmp_path / "remrun"
    (remrun_root / "config").mkdir(parents=True)
    local_base = tmp_path / "local" / "proj"
    remote_a = tmp_path / "remote_a"
    remote_b = tmp_path / "remote_b"
    state_root = tmp_path / "state"
    for d in (local_base, remote_a, remote_b):
        d.mkdir(parents=True)

    (remrun_root / "config" / "defaults.toml").write_text(
        '[transfer]\n'
        'mode = "safe"\n'
        'global_exclude = ["node_modules/**", ".git/**"]\n'
        'hash_small_files_below_mb = 8\n'
        '\n'
        '[scheduler]\n'
        'primary = "SIM_A"\n'
        'fallback = ["SIM_B"]\n'
        'load_balance = false\n'
        '\n'
        '[logging]\n'
        'backup_below_mb = 1\n'
    )
    devices = '[project_roots]\n' + "".join(
        f'{k} = "{posix(local_base)}"\n' for k in ("default", "macos", "windows")
    )
    for name, root in (("SIM_A", remote_a), ("SIM_B", remote_b)):
        devices += (
            f'\n[devices.{name}]\n'
            'enabled = true\n'
            'role = "simulation"\n'
            'kind = "local-sim"\n'
            'os = "posix"\n'
            f'project_root = "{posix(root)}"\n'
            f'state_root = "{posix(state_root)}"\n'
            f'cache_root = "{posix(tmp_path / ("cache_" + name))}"\n'
        )
    (remrun_root / "config" / "devices.toml").write_text(devices)

    monkeypatch.setenv("REMRUN_ROOT", str(remrun_root))
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(state_root))

    proj = local_base / "proj1"
    proj.mkdir()
    monkeypatch.chdir(proj)
    return {
        "proj": proj,
        "remote_a": remote_a / "proj1",
        "remote_b": remote_b / "proj1",
        "state": state_root,
        "remrun_root": remrun_root,
    }


@pytest.fixture()
def three_device_env(two_device_env):
    env = two_device_env
    root = env["remrun_root"].parent
    remote_c = root / "remote_c"
    remote_c.mkdir()
    defaults = env["remrun_root"] / "config" / "defaults.toml"
    defaults.write_text(
        defaults.read_text(encoding="utf-8").replace(
            'fallback = ["SIM_B"]', 'fallback = ["SIM_B", "SIM_C"]'
        ),
        encoding="utf-8",
    )
    devices = env["remrun_root"] / "config" / "devices.toml"
    with devices.open("a", encoding="utf-8") as handle:
        handle.write(
            '\n[devices.SIM_C]\n'
            'enabled = true\n'
            'role = "simulation"\n'
            'kind = "local-sim"\n'
            'os = "posix"\n'
            f'project_root = "{posix(remote_c)}"\n'
            f'state_root = "{posix(env["state"])}"\n'
            f'cache_root = "{posix(root / "cache_SIM_C")}"\n'
        )
    return {**env, "remote_c": remote_c / "proj1"}


def test_auto_fails_over_to_next_candidate_on_preflight_conflict(two_device_env, capsys):
    """A conflict on the first-ranked candidate must not abandon the run.

    Reported three times from separate projects: --auto stopped on the first candidate's
    `both-changed` paths while a reachable, conflict-free device sat unused. The conflict
    is a property of ONE candidate's tree and is raised before any mutation, so the next
    ranked candidate must be tried.
    """
    env = two_device_env
    # Baseline shared.txt on the local tree and on BOTH remotes.
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    assert main(["run", "SIM_B", "--", "python", "-c", "print('seed-b')"]) == EXIT_OK
    capsys.readouterr()

    # Diverge ONLY SIM_A: local and SIM_A both changed since their shared baseline.
    # SIM_B still matches its own baseline, so it can reconcile cleanly.
    (env["proj"] / "shared.txt").write_text("local-edit")
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")

    code = main(["run", "--auto", "--",
                 "python", "-c", "open('ran.txt','w').write('ok')"])

    # The run completed on the fallback rather than aborting on the preferred device.
    assert code == EXIT_OK
    assert (env["remote_b"] / "ran.txt").exists()
    assert not (env["remote_a"] / "ran.txt").exists()
    assert (env["proj"] / "ran.txt").read_text() == "ok"

    err = capsys.readouterr().err
    assert "candidate_skipped name=SIM_A reason=preflight_conflict" in err
    assert "target name=SIM_B" in err

    # The skipped candidate's conflict evidence is retained, not discarded.
    receipts = [json.loads(p.read_text())
                for p in (env["state"] / "conflicts").glob("*/conflicts.json")]
    assert [r for r in receipts if r["target"] == "SIM_A"
            and any(c["path"] == "shared.txt" for c in r["conflicts"])]
    # SIM_A's diverged bytes were left alone — failover must not "fix" the skipped device.
    assert (env["remote_a"] / "shared.txt").read_text() == "remote-a-edit"


def test_auto_casefold_collision_then_fallback_pull_leaves_local_unchanged(
    two_device_env, monkeypatch, capsys
):
    env = two_device_env
    local_path = env["proj"] / "Foo"
    local_path.write_text("LOCAL")
    assert main(["run", "SIM_B", "--", "python", "-c", "print('seed-b')"]) == EXIT_OK
    (env["remote_b"] / "Foo").write_text("REMOTE-B")
    env["remote_a"].mkdir(parents=True)
    (env["remote_a"] / "foo").write_text("REMOTE-A")
    monkeypatch.setattr("remrun.reconcile.current_os_key", lambda: "macos")
    capsys.readouterr()

    code = main(["run", "--auto", "--", "python", "-c", "print('must-not-run')"])

    assert code == EXIT_CONFLICT
    assert local_path.read_text() == "LOCAL"
    receipts = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "conflicts").glob("*/conflicts.json")
    ]
    first = next(receipt for receipt in receipts if receipt["target"] == "SIM_A")
    assert any(
        conflict["path"] == "Foo | foo" and conflict["state"] == "casefold-collision"
        for conflict in first["conflicts"]
    )
    fallback = next(receipt for receipt in receipts if receipt["target"] == "SIM_B")
    assert any(
        conflict["path"] == "Foo" and conflict["state"] == "fallback-local-mutation"
        for conflict in fallback["conflicts"]
    )


def test_auto_retries_after_fallback_local_mutation_and_reaches_safe_third_candidate(
    three_device_env, capsys
):
    env = three_device_env
    shared = env["proj"] / "shared.txt"
    shared.write_text("v0")
    for name in ("SIM_A", "SIM_B", "SIM_C"):
        assert main(["run", name, "--", "python", "-c", f"print('seed-{name}')"]) == EXIT_OK

    shared.write_text("local-disputed")
    assert main(["run", "SIM_B", "--", "python", "-c", "print('baseline-b')"]) == EXIT_OK
    (env["remote_b"] / "shared.txt").write_text("remote-b-new")
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")
    capsys.readouterr()

    code = main([
        "run", "--auto", "--", "python", "-c", "open('ran.txt','w').write('safe')"
    ])

    assert code == EXIT_OK
    assert shared.read_text() == "local-disputed"
    assert (env["remote_b"] / "shared.txt").read_text() == "remote-b-new"
    assert not (env["remote_b"] / "ran.txt").exists()
    assert (env["remote_c"] / "shared.txt").read_text() == "local-disputed"
    assert (env["remote_c"] / "ran.txt").read_text() == "safe"
    err = capsys.readouterr().err
    assert "candidate_skipped name=SIM_B reason=preflight_conflict" in err
    assert "target name=SIM_C" in err
    receipts = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "conflicts").glob("*/conflicts.json")
    ]
    fallback = next(receipt for receipt in receipts if receipt["target"] == "SIM_B")
    assert any(
        conflict["path"] == "shared.txt"
        and conflict["state"] == "fallback-local-mutation"
        for conflict in fallback["conflicts"]
    )


def test_auto_skips_fallback_that_would_pull_any_path(two_device_env, capsys):
    """A fallback may not pull even a path unrelated to the first candidate's conflict."""
    env = two_device_env
    shared = env["proj"] / "shared.txt"
    unrelated = env["proj"] / "unrelated.txt"
    shared.write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    assert main(["run", "SIM_B", "--", "python", "-c", "print('seed-b')"]) == EXIT_OK

    shared.write_text("local-disputed")
    unrelated.write_text("local-baseline")
    assert main(["run", "SIM_B", "--", "python", "-c", "print('baseline-b')"]) == EXIT_OK
    (env["remote_b"] / "unrelated.txt").write_text("remote-b-new")
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")
    capsys.readouterr()

    code = main(["run", "--auto", "--",
                 "python", "-c", "open('ran.txt','w').write('unsafe')"])

    assert code == EXIT_CONFLICT
    assert shared.read_text() == "local-disputed"
    assert unrelated.read_text() == "local-baseline"
    assert (env["remote_b"] / "unrelated.txt").read_text() == "remote-b-new"
    assert not (env["remote_b"] / "ran.txt").exists()
    err = capsys.readouterr().err
    assert "candidate_skipped name=SIM_A reason=preflight_conflict" in err
    receipts = [json.loads(p.read_text())
                for p in (env["state"] / "conflicts").glob("*/conflicts.json")]
    fallback = next(r for r in receipts if r["target"] == "SIM_B")
    assert any(c["path"] == "unrelated.txt" and c["state"] == "fallback-local-mutation"
               for c in fallback["conflicts"])


def test_auto_skips_fallback_that_would_delete_local_earlier_conflict_above_backup_cap(
    two_device_env, capsys
):
    """Failover must preserve a disputed local file even when no backup would be retained."""
    env = two_device_env
    disputed = "L" * (2 * 1024 * 1024)
    path = env["proj"] / "shared.txt"
    path.write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    assert main(["run", "SIM_B", "--", "python", "-c", "print('seed-b')"]) == EXIT_OK

    # SIM_B records the large local edit, then sees a clean remote-side deletion.
    path.write_text(disputed)
    assert main(["run", "SIM_B", "--", "python", "-c", "print('baseline-b')"]) == EXIT_OK
    (env["remote_b"] / "shared.txt").unlink()

    # SIM_A still has the old baseline and independently changed bytes: a real conflict.
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")
    capsys.readouterr()
    code = main(["run", "--auto", "--",
                 "python", "-c", "open('ran.txt','w').write('unsafe')"])

    assert code == EXIT_CONFLICT
    assert path.exists()
    assert path.read_text() == disputed
    assert not list((env["state"] / "conflicts").glob("*/backup/shared.txt"))
    assert not (env["remote_b"] / "ran.txt").exists()
    receipts = [json.loads(p.read_text())
                for p in (env["state"] / "conflicts").glob("*/conflicts.json")]
    fallback = next(r for r in receipts if r["target"] == "SIM_B")
    assert any(c["path"] == "shared.txt" and c["state"] == "fallback-local-mutation"
               for c in fallback["conflicts"])


def test_auto_returns_conflict_when_every_candidate_conflicts(two_device_env, capsys):
    """Failover must not mask a genuine all-candidates-conflicted state as success."""
    env = two_device_env
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    assert main(["run", "SIM_B", "--", "python", "-c", "print('seed-b')"]) == EXIT_OK
    capsys.readouterr()

    (env["proj"] / "shared.txt").write_text("local-edit")
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")
    (env["remote_b"] / "shared.txt").write_text("remote-b-edit")

    code = main(["run", "--auto", "--",
                 "python", "-c", "open('ran.txt','w').write('ok')"])
    assert code == EXIT_CONFLICT
    assert not (env["remote_a"] / "ran.txt").exists()
    assert not (env["remote_b"] / "ran.txt").exists()


def test_explicit_target_never_fails_over_on_conflict(two_device_env, capsys):
    """An explicitly named device is a user instruction, not a placement hint."""
    env = two_device_env
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    capsys.readouterr()

    (env["proj"] / "shared.txt").write_text("local-edit")
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")

    code = main(["run", "SIM_A", "--", "python", "-c", "open('ran.txt','w').write('ok')"])
    assert code == EXIT_CONFLICT
    # SIM_B was never touched: naming a device must not silently redirect the work.
    assert not (env["remote_b"] / "ran.txt").exists()
    assert "SIM_B" not in capsys.readouterr().err


def test_auto_local_vanished_aborts_without_trying_another_candidate(
    two_device_env, monkeypatch, capsys
):
    env = two_device_env
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    env["remote_b"].mkdir(parents=True)
    (env["remote_b"] / "from-b.txt").write_text("must not be pulled")
    capsys.readouterr()

    from remrun import cli as cli_mod

    real_resolve = cli_mod._resolve_targets
    vanished = env["proj"].with_name("proj1-vanished")

    def resolve_then_vanish(*args, **kwargs):
        selection = real_resolve(*args, **kwargs)
        # Windows will not rename a directory while it is the process cwd. Move
        # outside first, then create the same live product condition: the project
        # resolved at command start has vanished before preflight.
        monkeypatch.chdir(env["proj"].parent)
        env["proj"].rename(vanished)
        return selection

    monkeypatch.setattr(cli_mod, "_resolve_targets", resolve_then_vanish)
    try:
        code = main([
            "run", "--auto", "--", "python", "-c", "open('ran.txt','w').write('wrong')"
        ])
        err = capsys.readouterr().err
        assert code == EXIT_CONFLICT
        assert not env["proj"].exists()
        assert not (env["remote_b"] / "ran.txt").exists()
        assert "target name=SIM_B" not in err
    finally:
        if env["proj"].exists():
            shutil.rmtree(env["proj"])
        if vanished.exists():
            vanished.rename(env["proj"])


def test_auto_remote_vanished_still_fails_over(two_device_env, capsys):
    # Guard, not a regression test: remote-vanished failover already worked before this fix set.
    env = two_device_env
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    shutil.rmtree(env["remote_a"])
    capsys.readouterr()

    code = main([
        "run", "--auto", "--", "python", "-c", "open('ran.txt','w').write('ok')"
    ])

    assert code == EXIT_OK
    assert (env["remote_b"] / "ran.txt").read_text() == "ok"
    err = capsys.readouterr().err
    assert "candidate_skipped name=SIM_A reason=preflight_conflict" in err
    assert "target name=SIM_B" in err


def test_skipped_candidate_conflict_receipt_survives_successful_fallback_retention(
    two_device_env, capsys
):
    env = two_device_env
    (env["proj"] / "shared.txt").write_text("v0")
    assert main(["run", "SIM_A", "--", "python", "-c", "print('seed-a')"]) == EXIT_OK
    assert main(["run", "SIM_B", "--", "python", "-c", "print('seed-b')"]) == EXIT_OK
    defaults = env["remrun_root"] / "config" / "defaults.toml"
    defaults.write_text(
        defaults.read_text(encoding="utf-8")
        + "\nbackup_retention_days = 999\nmax_backup_mb = 0.000001\n",
        encoding="utf-8",
    )
    (env["proj"] / "shared.txt").write_text("local-edit")
    (env["remote_a"] / "shared.txt").write_text("remote-a-edit")
    capsys.readouterr()

    code = main(["run", "--auto", "--", "python", "-c", "print('fallback')"])

    assert code == EXIT_OK
    receipts = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "conflicts").glob("*/conflicts.json")
    ]
    assert any(receipt["target"] == "SIM_A" for receipt in receipts)


def test_stdout_reaches_the_log_before_the_command_exits(env):
    """A long run must not be indistinguishable from a hang.

    Before streaming, `stdout.log` was written only after transport.exec returned, so a
    multi-hour run left a zero-byte log and an agent watching it could not tell live from
    dead (two independent field reports). Here a watcher thread
    releases the remote command only once it has seen the marker IN THE LOG — so the
    command can only exit if the bytes were really flushed mid-run, and the buffered
    implementation deadlocks until its own timeout instead of passing.
    """
    seen: dict[str, object] = {}
    state_root = env["state"]

    def watch() -> None:
        deadline = time.time() + 30
        while time.time() < deadline:
            for log in (state_root / "runs").glob("*/stdout.log"):
                if "LIVE-MARKER" in log.read_text(errors="replace"):
                    seen["mid_run"] = True
                    (env["proj"] / "observed.flag").write_text("1")
                    return
            time.sleep(0.05)

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    code = main(["run", "LOCAL_SIM", "--", "python", "-c",
                 "import time,os\n"
                 "print('LIVE-MARKER', flush=True)\n"
                 "deadline = time.time() + 30\n"
                 f"while not os.path.exists({str(env['proj'] / 'observed.flag')!r}):\n"
                 "    if time.time() > deadline: raise SystemExit('log never observed')\n"
                 "    time.sleep(0.05)\n"])
    watcher.join(timeout=5)

    assert code == EXIT_OK
    # The marker was in the log while the remote command was still running.
    assert seen.get("mid_run") is True


def test_streaming_stdout_log_is_capped_before_transport_returns(env, monkeypatch):
    max_bytes = 256
    set_log_cap(env, max_bytes)
    observed: dict[str, object] = {}
    payload = "x" * 10_000

    def verbose_exec(self, command, cwd, **kwargs):
        on_stdout = kwargs["on_stdout"]
        on_stdout(payload)
        log = next((env["state"] / "runs").glob("*/stdout.log"))
        data = log.read_bytes()
        observed["size"] = len(data)
        observed["truncated"] = b"remrun truncated" in data
        return ExecResult(0, payload, "")

    monkeypatch.setattr(LocalSimTransport, "exec", verbose_exec)

    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "print('unused')"])

    assert code == EXIT_OK
    assert 0 < int(observed["size"]) <= max_bytes
    assert observed["truncated"] is True


def test_streaming_stdout_log_stays_capped_after_transport_error(env, monkeypatch):
    max_bytes = 256
    set_log_cap(env, max_bytes)

    def failing_exec(self, command, cwd, **kwargs):
        kwargs["on_stdout"]("x" * 10_000)
        raise TransportError("injected disconnect after output")

    monkeypatch.setattr(LocalSimTransport, "exec", failing_exec)

    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "print('unused')"])

    assert code == EXIT_INFRA
    log = next((env["state"] / "runs").glob("*/stdout.log"))
    assert log.stat().st_size <= max_bytes
    assert "remrun truncated" in log.read_text(encoding="utf-8", errors="replace")


def test_unwritable_stdout_log_does_not_abort_run(env, monkeypatch):
    real_open = Path.open

    def deny_stdout_log(self, mode="r", *args, **kwargs):
        if self.name == "stdout.log" and any(flag in mode for flag in "wax+"):
            raise PermissionError("injected unwritable stdout log")
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", deny_stdout_log)

    code = main([
        "run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt','w').write('ok')"
    ])

    assert code == EXIT_OK
    assert (env["proj"] / "ran.txt").read_text() == "ok"


def test_guarded_ordinary_run_preserves_real_exit_with_no_telemetry(env):
    configure_memory_guard(env)

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            "print('guarded ordinary'); raise SystemExit(7)",
        ]
    )

    assert code == 7
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    assert len(summaries) == 1
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["exit_code"] == 7
    assert summary["command_exit_code"] == 7
    assert summary["telemetry"] is None
    assert summary["memory_guard"]["status"] == "ok"
    assert summary["memory_guard"]["command_started"] is True


def test_no_telemetry_allows_unprofiled_command_above_allowance(env, capsys):
    configure_memory_guard(env, max_command_mib=160)
    program = (
        "import time;"
        "x=bytearray(160*1024*1024);"
        "[x.__setitem__(i,1) for i in range(0,len(x),4096)];"
        "time.sleep(0.5)"
    )

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            program,
        ]
    )

    assert code == EXIT_OK
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    assert len(summaries) == 1
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["exit_code"] == EXIT_OK
    assert summary["command_exit_code"] == EXIT_OK
    assert summary["telemetry"] is None
    assert summary["memory_guard"]["status"] == "ok"
    assert summary["memory_guard"]["command_limit_enforced"] is False
    assert summary["memory_guard"]["max_command_bytes"] is None
    assert summary["memory_guard"]["enforced_command_limit_bytes"] is None
    assert summary["memory_limit_guidance"] is None
    assert load_profiles(env["state"])
    assert not list((env["state"] / "hazards" / "project").glob("*/unknown.json"))
    events = capsys.readouterr().err
    assert "memory_guard status=ok" in events
    assert "memory_limit_guidance" not in events


def test_guard_prelaunch_refusal_is_distinct_and_user_code_never_runs(
    env, monkeypatch
):
    from remrun.memory_guard import MemoryAdmissionResult

    configure_memory_guard(env)
    monkeypatch.setattr(
        LocalSimTransport,
        "reserve_memory_guard",
        lambda self, *, predicted_rss_mb=None: MemoryAdmissionResult.refused(
            "insufficient_live_memory", "deterministic pre-mutation refusal"
        ),
    )

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            "open('must-not-run.txt','w').write('unsafe')",
        ]
    )

    assert code == EXIT_GUARD
    assert not (env["remote_proj"] / "must-not-run.txt").exists()
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["phase"] == "memory_admission"
    assert summary["error"] == "no safe target capacity"
    assert summary["memory_admission"]["status"] == "refused"
    assert summary["memory_admission"]["reason"] == "insufficient_live_memory"
    assert summary["job_profile"]["status"] == "unprofiled"
    assert summary["job_profile"]["project_id"] == "proj1"
    assert summary["job_profile"]["predicted_rss_mb"] is None


def test_explicit_owner_override_bypasses_memory_admission(env, monkeypatch, capsys):
    configure_memory_guard(env)

    def must_not_reserve(self, **_kwargs):
        raise AssertionError("memory admission must be bypassed")

    monkeypatch.setattr(LocalSimTransport, "reserve_memory_guard", must_not_reserve)
    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--bypass-memory-guard",
            "--",
            sys.executable,
            "-c",
            "open('owner-override-ran.txt','w').write('ok')",
        ]
    )

    assert code == EXIT_OK
    assert (env["proj"] / "owner-override-ran.txt").read_text() == "ok"
    events = capsys.readouterr().err
    assert "memory_guard_bypassed" in events
    assert "reason=explicit_owner_override" in events


def test_memory_guard_bypass_rejects_auto_and_explicit_limit(env, capsys):
    code = main(
        [
            "run",
            "--auto",
            "--bypass-memory-guard",
            "--",
            sys.executable,
            "-c",
            "print('must not run')",
        ]
    )
    assert code == EXIT_INTERNAL
    assert "requires an explicitly named target" in capsys.readouterr().err

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--bypass-memory-guard",
            "--memory-limit-mib",
            "64",
            "--",
            sys.executable,
            "-c",
            "print('must not run')",
        ]
    )
    assert code == EXIT_INTERNAL
    assert "cannot be combined" in capsys.readouterr().err


def test_run_memory_limit_is_remrun_option_and_same_post_separator_token_is_user_argv(
    env, capsys
):
    configure_memory_guard(env, max_command_mib=256)
    program = (
        "import json,sys; from pathlib import Path; "
        "Path('explicit-argv.json').write_text(json.dumps(sys.argv[1:]))"
    )

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--memory-limit-mib",
            "64",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            program,
            "--memory-limit-mib",
            "777",
        ]
    )

    assert code == EXIT_OK
    assert json.loads((env["proj"] / "explicit-argv.json").read_text()) == [
        "--memory-limit-mib",
        "777",
    ]
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["memory_admission"]["allowance_basis"] == "explicit_command_limit"
    assert summary["memory_admission"]["allowance_bytes"] == 64 * 1024**2
    assert "lease_token" not in summary["memory_admission"]
    events = capsys.readouterr().err
    assert "remrun: memory_admission" in events
    assert "status=admitted" in events


def test_run_memory_limit_refuses_unguarded_target_before_project_mutation(env):
    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--memory-limit-mib",
            "64",
            "--",
            sys.executable,
            "-c",
            "open('must-not-run.txt','w').write('unsafe')",
        ]
    )

    assert code == EXIT_GUARD
    assert not env["remote_proj"].exists()
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["phase"] == "memory_admission"
    assert summary["memory_admission"]["reason"] == "guard_not_configured"


def test_run_memory_limit_over_target_ceiling_refuses_before_project_mutation(env):
    configure_memory_guard(env, max_command_mib=64)

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--memory-limit-mib",
            "65",
            "--",
            sys.executable,
            "-c",
            "open('must-not-run.txt','w').write('unsafe')",
        ]
    )

    assert code == EXIT_GUARD
    assert not env["remote_proj"].exists()
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["memory_admission"]["reason"] == (
        "explicit_limit_exceeds_command_limit"
    )


def test_run_memory_limit_overrides_learned_rss_for_placement_and_admission(
    env, monkeypatch
):
    from remrun import cli as cli_mod

    configure_memory_guard(env, max_command_mib=256)
    learned = {"rss_mb": 4096.0, "dur_s": 12.5}
    monkeypatch.setattr(cli_mod, "_job_prediction", lambda config, plan: learned)

    placement_predictions: list[dict | None] = []
    real_resolve = cli_mod._resolve_targets

    def resolve(plan, target_name, sched, reporter, prediction=None, **kwargs):
        placement_predictions.append(prediction)
        return real_resolve(
            plan, target_name, sched, reporter, prediction, **kwargs
        )

    reserve_calls: list[dict[str, object]] = []
    real_reserve = LocalSimTransport.reserve_memory_guard

    def reserve(self, **kwargs):
        reserve_calls.append(kwargs)
        return real_reserve(self, **kwargs)

    monkeypatch.setattr(cli_mod, "_resolve_targets", resolve)
    monkeypatch.setattr(LocalSimTransport, "reserve_memory_guard", reserve)

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--memory-limit-mib",
            "64",
            "--",
            sys.executable,
            "-c",
            "from pathlib import Path; Path('explicit-won.txt').write_text('ok')",
        ]
    )

    assert code == EXIT_OK
    assert placement_predictions == [{"dur_s": 12.5}]
    assert reserve_calls == [{"explicit_limit_mib": 64}]
    assert (env["proj"] / "explicit-won.txt").read_text() == "ok"


@pytest.mark.parametrize("own_peak_mib, sized_on_mib", [(64, 64), (None, 4096)])
def test_guarded_admission_sizes_on_the_targets_own_learned_peak(
    env, own_peak_mib, sized_on_mib
):
    """A 4 GiB peak learned on another host must not size this target when it has its
    own history for the key; without that history the largest peak is the floor."""
    configure_memory_guard(env, max_command_mib=512)
    argv = [sys.executable, "-c", "print('sized')"]
    key = command_key(argv)
    update_profile(env["state"], "proj1", key, "BIGBOX", peak_rss_mb=4096, now="t1")
    if own_peak_mib is not None:
        update_profile(env["state"], "proj1", key, "LOCAL_SIM", peak_rss_mb=own_peak_mib,
                       now="t2")

    assert main(["run", "LOCAL_SIM", "--", *argv]) == EXIT_OK

    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    admission = json.loads(summary_path.read_text(encoding="utf-8"))["memory_admission"]
    assert admission["allowance_basis"] == "learned_profile_plus_25_percent"
    assert admission["predicted_rss_bytes"] == sized_on_mib * 1024**2


def test_post_bootstrap_readmission_keeps_the_targets_own_learned_peak(env, monkeypatch):
    """Bootstrap spends the run's lease and the run is admitted again afterwards; that
    second admission must size on the same per-target peak as the first."""
    configure_managed_bootstrap(env)
    configure_memory_guard(env, max_command_mib=512)
    argv = ["python", "-c", "print('sized')"]
    key = command_key(argv)
    update_profile(env["state"], "proj1", key, "BIGBOX", peak_rss_mb=4096, now="t1")
    update_profile(env["state"], "proj1", key, "LOCAL_SIM", peak_rss_mb=64, now="t2")
    calls: list[dict[str, object]] = []
    real_reserve = LocalSimTransport.reserve_memory_guard

    def reserve(self, **kwargs):
        calls.append(kwargs)
        return real_reserve(self, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "reserve_memory_guard", reserve)

    assert main(["run", "LOCAL_SIM", "--", *argv]) == EXIT_OK
    assert calls == [{"predicted_rss_mb": 64.0}, {"predicted_rss_mb": 64.0}]


def test_a_guard_stopped_run_raises_the_targets_estimate_as_a_lower_bound(env, monkeypatch):
    """A run the guard stops for memory never completed, so its peak is only a lower
    bound. Dropping it would leave the target sized on its old, smaller history."""
    from remrun.memory_guard import MemoryAdmissionResult

    configure_memory_guard(env, max_command_mib=512)
    argv = [
        sys.executable, "-c",
        "import time; x=bytearray(160*1024*1024); "
        "[x.__setitem__(i,1) for i in range(0,len(x),4096)]; time.sleep(2)",
    ]
    key = command_key(argv)
    update_profile(env["state"], "proj1", key, "LOCAL_SIM", peak_rss_mb=8, exec_s=1, now="t1")

    assert main(["run", "LOCAL_SIM", "--memory-limit-mib", "64", "--", *argv]) == EXIT_GUARD

    row = load_profiles(env["state"])["proj1"][key]["LOCAL_SIM"]
    assert row["n"] == 1 and row["rss_high_mb"] == 8.0 and row["exec_s"] == 1.0
    assert row["rss_floor_mb"] >= 64
    calls: list[dict[str, object]] = []

    def reserve(self, **kwargs):
        calls.append(kwargs)
        return MemoryAdmissionResult.refused("insufficient_live_memory", "stop here")

    monkeypatch.setattr(LocalSimTransport, "reserve_memory_guard", reserve)
    assert main(["run", "LOCAL_SIM", "--", *argv]) == EXIT_GUARD
    assert calls == [{"predicted_rss_mb": row["rss_floor_mb"]}]


def test_a_sigkilled_run_is_kept_only_as_a_lower_bound(env):
    """Exit 137 is how a kernel out-of-memory kill ends a command, even under a guard
    that had not yet stepped in; its peak bounds the job from below and must not count
    as a completed run's cost."""
    configure_memory_guard(env, max_command_mib=512)
    argv = [
        sys.executable, "-c",
        "import os,time; x=bytearray(48*1024*1024); "
        "[x.__setitem__(i,1) for i in range(0,len(x),4096)]; time.sleep(1); "
        "os.kill(os.getpid(), 9)",
    ]
    key = command_key(argv)

    assert main(["run", "LOCAL_SIM", "--", *argv]) == 137

    row = load_profiles(env["state"])["proj1"][key]["LOCAL_SIM"]
    assert row["n"] == 0 and "rss_high_mb" not in row
    assert row["rss_floor_mb"] >= 48


def test_successful_explicit_no_telemetry_run_seeds_learned_rss(env):
    configure_memory_guard(env, max_command_mib=256)
    program = (
        "from pathlib import Path; "
        "x=bytearray(8*1024*1024); "
        "[x.__setitem__(i,1) for i in range(0,len(x),4096)]; "
        "Path('explicit-profile.txt').write_text(str(len(x)),encoding='utf-8')"
    )
    argv = [sys.executable, "-c", program]

    first = main(
        [
            "run",
            "LOCAL_SIM",
            "--memory-limit-mib",
            "224",
            "--no-telemetry",
            "--",
            *argv,
        ]
    )

    assert first == EXIT_OK
    profiles = load_profiles(env["state"])
    row = profiles["proj1"][command_key(argv)]["LOCAL_SIM"]
    assert row["rss_mb"] > 0
    assert row["rss_high_mb"] > 0

    second = main(["run", "LOCAL_SIM", "--no-telemetry", "--", *argv])

    assert second == EXIT_OK
    summaries = sorted(
        (env["state"] / "runs").glob("*/summary.json"),
        key=lambda path: path.stat().st_mtime_ns,
    )
    summary = json.loads(summaries[-1].read_text(encoding="utf-8"))
    assert summary["memory_admission"]["allowance_basis"] == (
        "learned_profile_plus_25_percent"
    )


def test_final_summary_uses_transport_authenticated_renewed_reservation(
    env, monkeypatch
):
    configure_memory_guard(env, max_command_mib=512)
    renewed_allowance = 128 * 1024**2

    def execute(self, command, cwd, **kwargs):
        del self, command
        original = kwargs["memory_reservation"]
        renewed = replace(
            original,
            allowance_bytes=renewed_allowance,
            capacity_bytes=renewed_allowance + original.control_overhead_bytes,
        )
        Path(cwd, "renewed-summary.txt").write_text("ok", encoding="utf-8")
        guard = {
            "schema": 1,
            "status": "ok",
            "reason": "completed",
            "detail": "test",
            "command_started": True,
            "command_exit_code": 0,
            "helper_exit_code": 0,
            "max_command_bytes": renewed.allowance_bytes,
            "min_available_bytes": renewed.min_available_bytes,
            "peak_command_bytes": 1,
            "min_host_available_bytes": renewed.min_available_bytes + 1,
            "cleanup_complete": True,
        }
        return ExecResult(
            0,
            "",
            "",
            None,
            guard,
            memory_reservation=renewed,
        )

    monkeypatch.setattr(LocalSimTransport, "exec", execute)

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            "print('unused')",
        ]
    )

    assert code == EXIT_OK
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["memory_guard"]["max_command_bytes"] == renewed_allowance
    assert summary["memory_admission"]["allowance_bytes"] == renewed_allowance


def test_unprofiled_guard_receipt_uses_transport_authenticated_renewed_reservation(
    env, monkeypatch
):
    configure_memory_guard(env, max_command_mib=512)
    renewed_allowance = 192 * 1024**2
    observed_peak = 208 * 1024**2

    def execute(self, command, cwd, **kwargs):
        del self, command, cwd
        original = kwargs["memory_reservation"]
        renewed = replace(
            original,
            allowance_bytes=renewed_allowance,
            capacity_bytes=renewed_allowance + original.control_overhead_bytes,
        )
        guard = {
            "schema": 1,
            "status": "terminated",
            "reason": "host_memory_reserve",
            "detail": "test",
            "command_started": True,
            "command_exit_code": None,
            "helper_exit_code": 125,
            "max_command_bytes": None,
            "command_limit_enforced": False,
            "command_limit_bytes": None,
            "enforced_command_limit_bytes": None,
            "min_available_bytes": renewed.min_available_bytes,
            "peak_command_bytes": observed_peak,
            "min_host_available_bytes": renewed.min_available_bytes + 1,
            "cleanup_complete": True,
        }
        return ExecResult(
            125,
            "",
            "",
            None,
            guard,
            memory_reservation=renewed,
        )

    monkeypatch.setattr(LocalSimTransport, "exec", execute)

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            "print('unused')",
        ]
    )

    assert code == EXIT_GUARD
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["memory_admission"]["allowance_bytes"] == renewed_allowance
    assert summary["memory_guard"]["command_limit_enforced"] is False
    assert summary["memory_guard"]["max_command_bytes"] is None
    assert summary["memory_limit_guidance"] is None


def test_auto_memory_limit_skips_unguarded_target_before_mutation(two_device_env):
    env = two_device_env
    devices = env["remrun_root"] / "config" / "devices.toml"
    with devices.open("a", encoding="utf-8") as handle:
        handle.write(
            "\n[devices.SIM_B.memory_guard]\n"
            "schema = 3\n"
            "command_limit_fraction = 0.25\n"
            # Keep this candidate safely inside live capacity.  The test covers
            # guarded failover, not refusal at a host-reserve boundary.
            "host_reserve_fraction = 0.01\n"
        )
    (env["proj"] / "input.txt").write_text("source", encoding="utf-8")

    code = main(
        [
            "run",
            "--auto",
            "--memory-limit-mib",
            "64",
            "--",
            sys.executable,
            "-c",
            "from pathlib import Path; Path('explicit-auto.txt').write_text('ok')",
        ]
    )

    assert code == EXIT_OK
    assert not env["remote_a"].exists()
    assert (env["remote_b"] / "input.txt").read_text(encoding="utf-8") == "source"
    assert (env["proj"] / "explicit-auto.txt").read_text(encoding="utf-8") == "ok"
    summaries = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "runs").glob("*/summary.json")
    ]
    refused = next(
        item for item in summaries if item["plan"]["target"]["name"] == "SIM_A"
    )
    assert refused["phase"] == "memory_admission"
    assert refused["memory_admission"]["reason"] == "guard_not_configured"


def test_selected_workload_allows_unprofiled_command_above_allowance(env):
    configure_workload(env, require_receipt=False)
    configure_memory_guard(env, max_command_mib=160)
    program = (
        "import time;"
        "x=bytearray(160*1024*1024);"
        "[x.__setitem__(i,1) for i in range(0,len(x),4096)];"
        "time.sleep(0.5)"
    )

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--workload",
            "demo.work",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            program,
        ]
    )

    assert code == EXIT_OK
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["workload"]["name"] == "demo.work"
    assert summary["telemetry"] is None
    assert summary["memory_guard"]["status"] == "ok"
    assert summary["memory_guard"]["command_limit_enforced"] is False
    assert summary["memory_guard"]["max_command_bytes"] is None
    assert summary["memory_guard"]["enforced_command_limit_bytes"] is None


def _enable_relative_guards_for_two_sim_devices(env: dict) -> None:
    devices = env["remrun_root"] / "config" / "devices.toml"
    with devices.open("a", encoding="utf-8") as handle:
        for name in ("SIM_A", "SIM_B"):
            handle.write(
                f"\n[devices.{name}.memory_guard]\n"
                "schema = 3\n"
                "command_limit_fraction = 0.25\n"
                "host_reserve_fraction = 0.25\n"
            )


def test_auto_memory_admission_skips_unsafe_candidate_before_project_mutation(
    two_device_env, monkeypatch
):
    from remrun.memory_guard import MemoryAdmissionResult, MemoryReservation

    env = two_device_env
    _enable_relative_guards_for_two_sim_devices(env)
    (env["proj"] / "input.txt").write_text("source", encoding="utf-8")

    def reserve(self, *, predicted_rss_mb=None):
        del predicted_rss_mb
        if self.device.name == "SIM_A":
            return MemoryAdmissionResult.refused(
                "insufficient_live_memory", "deterministic unsafe candidate"
            )
        reservation = MemoryReservation(
            lease_id="b" * 32,
            lease_token="c" * 32,
            state_root=self.device.state_root,
            allowance_bytes=16 * 1024**3,
            control_overhead_bytes=256 * 1024**2,
            capacity_bytes=16 * 1024**3 + 256 * 1024**2,
            max_command_bytes=16 * 1024**3,
            min_available_bytes=16 * 1024**3,
            host_total_bytes=64 * 1024**3,
            safe_concurrency=2,
            expires_at=time.time() + 60,
        )
        return MemoryAdmissionResult(
            "admitted", "reserved", "safe", {"schema": 1, "status": "admitted"},
            reservation,
        )

    def release(self, reservation, *, reserved_only=True):
        del self, reservation, reserved_only
        return MemoryAdmissionResult(
            "released", "released", "released",
            {"schema": 1, "status": "released", "reason": "released", "detail": "released"},
        )

    def execute(self, command, cwd, **kwargs):
        del command
        assert self.device.name == "SIM_B"
        assert kwargs["memory_reservation"].lease_id == "b" * 32
        Path(cwd, "ran.txt").write_text("ok", encoding="utf-8")
        guard = {
            "schema": 1,
            "status": "ok",
            "reason": "completed",
            "detail": "test",
            "command_started": True,
            "command_exit_code": 0,
            "helper_exit_code": 0,
            "max_command_bytes": 16 * 1024**3,
            "min_available_bytes": 16 * 1024**3,
            "peak_command_bytes": 1,
            "min_host_available_bytes": 32 * 1024**3,
            "cleanup_complete": True,
        }
        return ExecResult(0, "", "", None, guard)

    monkeypatch.setattr(LocalSimTransport, "reserve_memory_guard", reserve)
    monkeypatch.setattr(LocalSimTransport, "release_memory_guard", release)
    monkeypatch.setattr(LocalSimTransport, "exec", execute)

    code = main(["run", "--auto", "--", "python", "-c", "print('unused')"])

    assert code == EXIT_OK
    assert not env["remote_a"].exists()
    assert (env["remote_b"] / "input.txt").read_text(encoding="utf-8") == "source"
    assert (env["proj"] / "ran.txt").read_text(encoding="utf-8") == "ok"
    summaries = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "runs").glob("*/summary.json")
    ]
    refused = next(item for item in summaries if item["plan"]["target"]["name"] == "SIM_A")
    assert refused["phase"] == "memory_admission"
    assert refused["error"] == "no safe target capacity"


def test_auto_no_safe_memory_candidate_returns_structured_exit_five_without_mutation(
    two_device_env, monkeypatch
):
    from remrun.memory_guard import MemoryAdmissionResult

    env = two_device_env
    _enable_relative_guards_for_two_sim_devices(env)
    (env["proj"] / "input.txt").write_text("source", encoding="utf-8")

    def refuse(self, *, predicted_rss_mb=None):
        del predicted_rss_mb
        return MemoryAdmissionResult.refused(
            "insufficient_live_memory", f"{self.device.name} has no safe capacity"
        )

    monkeypatch.setattr(LocalSimTransport, "reserve_memory_guard", refuse)

    code = main(["run", "--auto", "--", "python", "-c", "print('must not run')"])

    assert code == EXIT_GUARD
    assert not env["remote_a"].exists()
    assert not env["remote_b"].exists()
    summaries = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (env["state"] / "runs").glob("*/summary.json")
    ]
    assert len(summaries) == 2
    assert all(item["phase"] == "memory_admission" for item in summaries)
    assert all(item["error"] == "no safe target capacity" for item in summaries)


def test_main_memory_guard_live_path_reserves_renews_executes_and_releases(
    env, monkeypatch
):
    """Exercise the real CLI/admission/helper/argv/result/ledger-release path."""
    configure_memory_guard(env, max_command_mib=512, min_available_mib=16)
    operations: list[str] = []
    real_invoke = LocalSimTransport._invoke_memory_admission

    def recording_invoke(self, request):
        operations.append(str(request.get("op")))
        return real_invoke(self, request)

    monkeypatch.setattr(LocalSimTransport, "_invoke_memory_admission", recording_invoke)

    code = main(
        [
            "run",
            "LOCAL_SIM",
            "--no-telemetry",
            "--",
            sys.executable,
            "-c",
            "from pathlib import Path; Path('guard-e2e.txt').write_text('ok')",
        ]
    )

    assert code == EXIT_OK
    assert (env["proj"] / "guard-e2e.txt").read_text(encoding="utf-8") == "ok"
    assert operations[:2] == ["reserve", "renew"]
    summary_path = next((env["state"] / "runs").glob("*/summary.json"))
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["command_exit_code"] == 0
    assert summary["memory_guard"]["status"] == "ok"
    assert summary["memory_guard"]["command_started"] is True
    ledger_path = env["state"] / "memory-guard" / "v2" / "ledger.json"
    ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert ledger["leases"] == []


def _declare_observed_target(env) -> None:
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(devices.read_text() + "observe_jobs = true\n")


def test_run_routes_command_through_observation_seam(env, monkeypatch):
    _declare_observed_target(env)
    captured = []
    original = LocalSimTransport.exec_observed

    def record(self, command, cwd, *, observation, **kwargs):
        captured.append(observation)
        return original(self, command, cwd, observation=observation, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec_observed", record)
    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "print('observed')"])
    assert code == EXIT_OK
    assert len(captured) == 1
    item = captured[0]
    assert item.project == "proj1"
    assert item.target == "LOCAL_SIM"
    assert item.phase == "command"
    assert item.command_label == "python"
    assert item.job_id


def test_run_label_is_what_fleet_jobs_shows_instead_of_the_executable(env, monkeypatch):
    """Without a label every Python job reads `python`; the label names the work."""
    _declare_observed_target(env)
    captured = []
    original = LocalSimTransport.exec_observed

    def record(self, command, cwd, *, observation, **kwargs):
        captured.append(observation)
        return original(self, command, cwd, observation=observation, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec_observed", record)
    code = main(["run", "LOCAL_SIM", "--label", "regen 2019", "--", "python", "-c", "pass"])
    assert code == EXIT_OK
    assert [item.command_label for item in captured] == ["regen_2019"]


@pytest.mark.parametrize("label", ["", "   ", "a/b", "x" * 65, "régen"])
def test_run_label_refuses_text_the_registry_would_rewrite(env, label):
    """A label is refused before any work rather than silently mangled into another."""
    with pytest.raises(SystemExit) as excinfo:
        main(["run", "LOCAL_SIM", "--label", label, "--", "python", "-c", "pass"])
    assert excinfo.value.code == 2


def test_durable_ownership_accepts_the_registry_form_of_a_worktree_project():
    """A worktree project id holds `/` and a run id may hold a space; the registry stores
    both bounded, and that is the same run, not a mismatch."""
    from remrun import cli

    record = {
        "run_id": "20260905T111326Z-TARGET-my project-60b59f",
        "project_id": "proj-a/.worktrees/wt",
        "controller": "CTRL",
        "target": "TARGET",
        "command_sha256": "c" * 64,
    }
    job = {
        "job_id": "20260905T111326Z-TARGET-my_project-60b59f",
        "project": "proj-a_.worktrees_wt",
        "source_controller": "CTRL",
        "target": "TARGET",
        "command": {"sha256": "c" * 64},
        "observation_status": "ok",
    }
    transport = type("T", (), {"query_observed_jobs": lambda self, **_: {"jobs": [job]}})()
    assert cli._running_observation_matches(transport, record) is True
    job["project"] = "other"
    with pytest.raises(cli.DurableStateError, match="project mismatch"):
        cli._running_observation_matches(transport, record)


def test_a_native_job_is_named_by_the_project_it_runs_in_on_that_machine(tmp_path):
    """Each machine keeps projects under its own root, and a worktree run is its project's work."""
    from types import SimpleNamespace

    from remrun import cli

    machine_root = tmp_path / "sync" / "proj"
    controller_root = tmp_path / "proj"
    (machine_root / "proj-a" / ".worktrees" / "wt" / "sub").mkdir(parents=True)
    (controller_root / "proj-b").mkdir(parents=True)
    (tmp_path / "elsewhere").mkdir()
    config = SimpleNamespace(project_roots={"default": str(controller_root)})
    device = SimpleNamespace(project_root=str(machine_root))

    inside = machine_root / "proj-a" / ".worktrees" / "wt" / "sub"
    assert cli._observed_project(inside, config, device) == "proj-a"
    assert cli._observed_project(controller_root / "proj-b", config, device) == "proj-b"
    assert cli._observed_project(controller_root / "proj-b", config, None) == "proj-b"
    assert cli._observed_project(tmp_path / "elsewhere", config, device) == "elsewhere"


def _observe_env(env, monkeypatch, *, observe: bool) -> Path:
    """Declare this test host as configured device CTRL with its own registry."""
    import remrun.job_observation as observation_module

    registry = env["state"] / "ctrl-registry"
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text()
        + "\n[devices.CTRL]\n"
        + 'kind = "ssh-posix"\n'
        + 'os = "posix"\n'
        + f'state_root = "{posix(registry)}"\n'
        + f"observe_jobs = {'true' if observe else 'false'}\n"
    )
    monkeypatch.setattr(observation_module.platform, "node", lambda: "ctrl.local")
    return registry


@pytest.mark.skipif(os.name != "posix", reason="POSIX process-group observer")
def test_observe_registers_a_native_command_where_other_controllers_query(env, monkeypatch):
    """A job an agent runs on its own machine appears in `fleet jobs` with its
    project, label and live threads/RAM, and its real exit status is returned."""
    from remrun import _job_observer

    registry = _observe_env(env, monkeypatch, observe=True)
    seen = env["proj"] / "seen.json"
    script = (
        "import pathlib, subprocess, sys\n"
        f"out = subprocess.run([sys.executable, '-S', {str(Path(_job_observer.__file__))!r}, "
        f"'query', '--state-root', {str(registry)!r}], capture_output=True, text=True).stdout\n"
        f"pathlib.Path({str(seen)!r}).write_text(out)\n"
        "sys.exit(7)\n"
    )

    code = main(["observe", "--label", "regen", "--", sys.executable, "-c", script])

    assert code == 7
    payload = json.loads(seen.read_text())
    assert payload["status"] == "ok"
    [job] = payload["jobs"]
    assert job["state"] == "RUNNING"
    assert job["project"] == "proj1"
    assert job["command"]["label"] == "regen"
    assert job["target"] == "CTRL"
    assert job["source_controller"] == "CTRL"
    assert job["phase"] == "native"
    assert job["threads"]["current_os_threads"] >= 1
    assert job["memory"]["current_bytes"] > 0
    assert _job_observer._query(registry, 0.05)["jobs"] == []


def _observe_subprocess_env(env) -> dict:
    """A real `remrun observe` process: this host is a configured, observed device."""
    import platform

    name = platform.node().split(".", 1)[0] or "HOST"
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text(
        devices.read_text()
        + f"\n[devices.{name}]\n"
        + 'kind = "ssh-posix"\n'
        + 'os = "posix"\n'
        + f'state_root = "{posix(env["state"] / "host-registry")}"\n'
        + "observe_jobs = true\n"
    )
    src = str(Path(__file__).resolve().parents[1] / "src")
    return {**os.environ, "PYTHONPATH": src}


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal forwarding")
def test_observe_returns_only_when_the_command_has_finished_its_own_shutdown(env, tmp_path):
    """An agent's cancel must not report a job finished while it is still cleaning up,
    and the status reported is the command's, not remrun's."""
    import signal
    import subprocess

    ready = tmp_path / "ready"
    cleaned = tmp_path / "cleaned"
    script = (
        "import pathlib, signal, sys, time\n"
        "def stop(*_):\n"
        "    time.sleep(1.0)\n"
        f"    pathlib.Path({str(cleaned)!r}).write_text('done')\n"
        "    sys.exit(5)\n"
        "signal.signal(signal.SIGTERM, stop)\n"
        f"pathlib.Path({str(ready)!r}).write_text('up')\n"
        "time.sleep(60)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "remrun.cli", "observe", "--", sys.executable, "-c", script],
        env=_observe_subprocess_env(env), cwd=env["proj"],
    )
    deadline = time.monotonic() + 20
    while not ready.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert ready.exists(), "the observed command never started"

    proc.send_signal(signal.SIGTERM)
    code = proc.wait(timeout=20)

    assert cleaned.exists(), "remrun returned before the command finished shutting down"
    assert code == 5


def _observe_with_fake_terminal(monkeypatch, tmp_path, command, *, fail_on=None,
                                failure=OSError("tcsetpgrp failed"), before_fail=None):
    """Run the POSIX observer with a stand-in terminal whose handoff or restore can fail."""
    import signal

    from remrun import cli as cli_mod
    from remrun.job_observation import JobObservation

    calls: list[int] = []

    def set_foreground(fd, pgid):  # noqa: ANN001
        calls.append(pgid)
        step = "handoff" if len(calls) == 1 else "restore"
        if step == fail_on:
            if before_fail is not None:
                before_fail()
            raise failure

    monkeypatch.setattr(cli_mod, "_claim_terminal",
                        lambda: (os.open(os.devnull, os.O_RDWR), os.getpgrp()))
    monkeypatch.setattr(cli_mod, "_set_foreground", set_foreground)
    handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    observation = JobObservation.for_command(
        job_id="job-1", project="proj1", target="CTRL", phase="native", command=command)
    started = time.monotonic()
    code = cli_mod._observe_posix(command, tmp_path / "registry", observation)
    assert {sig: signal.getsignal(sig) for sig in handlers} == handlers
    return code, time.monotonic() - started


@pytest.mark.skipif(os.name != "posix", reason="POSIX terminal job control")
def test_observe_keeps_the_command_status_when_terminal_restore_fails(monkeypatch, tmp_path):
    """The command finished with 7; a terminal cleanup failure must not turn that into remrun's."""
    code, _ = _observe_with_fake_terminal(
        monkeypatch, tmp_path, [sys.executable, "-c", "raise SystemExit(7)"], fail_on="restore")
    assert code == 7


@pytest.mark.skipif(os.name != "posix", reason="POSIX terminal job control")
def test_observe_keeps_the_status_when_the_group_is_gone_before_signals(monkeypatch, tmp_path):
    def vanished(pid, signum):  # noqa: ANN001
        raise ProcessLookupError(pid)

    monkeypatch.setattr(os, "killpg", vanished)
    code, _ = _observe_with_fake_terminal(
        monkeypatch, tmp_path, [sys.executable, "-c", "raise SystemExit(7)"])
    assert code == 7


@pytest.mark.skipif(os.name != "posix", reason="POSIX terminal job control")
def test_observe_handoff_failure_after_a_fast_exit_keeps_its_status(monkeypatch, tmp_path):
    code, _ = _observe_with_fake_terminal(
        monkeypatch, tmp_path, [sys.executable, "-c", "raise SystemExit(7)"],
        fail_on="handoff", failure=ProcessLookupError("group already exited"),
        before_fail=lambda: time.sleep(1.0))
    assert code == 7


@pytest.mark.skipif(os.name != "posix", reason="POSIX terminal job control")
def test_observe_stops_a_command_it_could_not_give_the_terminal(monkeypatch, tmp_path, capsys):
    """A live command left outside the terminal would hang on its first read; end it."""
    code, elapsed = _observe_with_fake_terminal(
        monkeypatch, tmp_path, [sys.executable, "-c", "import time; time.sleep(30)"],
        fail_on="handoff")
    assert code == 128 + 15
    assert elapsed < 20
    assert "could not give the command the terminal" in capsys.readouterr().err


@pytest.mark.skipif(os.name != "posix", reason="POSIX terminal job control")
def test_observe_in_a_terminal_lets_the_command_use_it_instead_of_stopping(env):
    """A command that touches its terminal (stty, prompts, raw-mode tools) runs in the
    foreground under observe; in a background group the kernel would stop it forever."""
    import pty
    import select

    environment = _observe_subprocess_env(env)
    pid, master = pty.fork()
    if pid == 0:  # pragma: no cover - child
        os.chdir(env["proj"])
        os.execve(sys.executable, [
            sys.executable, "-m", "remrun.cli", "observe", "--",
            "sh", "-c", "stty -echo </dev/tty && stty echo </dev/tty && exit 3",
        ], environment)
    deadline = time.monotonic() + 20
    status = None
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            break
        if select.select([master], [], [], 0.1)[0]:
            try:
                os.read(master, 4096)
            except OSError:
                pass
    else:
        os.kill(pid, 9)
        os.waitpid(pid, 0)
        pytest.fail("observe hung: the command was stopped touching its terminal")
    os.close(master)
    assert os.waitstatus_to_exitcode(status) == 3


def _launcher_environment(env, caller: str | None) -> tuple[Path, dict]:
    """A copy of bin/remrun rooted at this test's remrun root, and the environment of
    a shell whose own PYTHONPATH is ``caller`` (None: unset)."""
    repo = Path(__file__).resolve().parents[1]
    launcher = env["remrun_root"] / "bin" / "remrun"
    launcher.parent.mkdir()
    shutil.copy2(repo / "bin" / "remrun", launcher)
    (env["remrun_root"] / "src").symlink_to(repo / "src", target_is_directory=True)
    environment = {**_observe_subprocess_env(env), "REMRUN_PYTHON": sys.executable}
    environment.pop("PYTHONPATH")
    if caller is not None:
        environment["PYTHONPATH"] = caller
    return launcher, environment


def _pythonpath_probe(seen: Path) -> list[str]:
    """A command recording the PYTHONPATH it got and whether remrun's record leaked."""
    return [sys.executable, "-c", (
        "import json, os, pathlib\n"
        f"pathlib.Path({str(seen)!r}).write_text(json.dumps([os.environ.get('PYTHONPATH'), "
        "any(k.startswith('REMRUN_') and k.endswith('_PYTHONPATH') for k in os.environ)]))\n"
    )]


@pytest.mark.skipif(os.name != "posix", reason="POSIX launcher")
@pytest.mark.parametrize("caller", ["libs", "", None], ids=["set", "empty", "unset"])
def test_observed_command_gets_the_callers_pythonpath_not_the_launchers(env, caller):
    """The launcher puts remrun's src first on PYTHONPATH. A command importing a package
    named remrun, such as a remrun checkout's own tests, must import its own copy."""
    launcher, environment = _launcher_environment(
        env, caller and str(env["proj"] / caller)
    )
    seen = env["proj"] / "seen.json"

    result = subprocess.run(
        ["/bin/bash", str(launcher), "observe", "--", *_pythonpath_probe(seen)],
        cwd=env["proj"], env=environment, capture_output=True, text=True, timeout=60,
    )

    assert result.returncode == 0, result.stderr
    assert "observation_unavailable" not in result.stderr  # the observed path ran
    assert json.loads(seen.read_text()) == [environment.get("PYTHONPATH"), False]


@pytest.mark.skipif(os.name != "posix", reason="POSIX launcher")
def test_two_launches_from_one_shell_each_restore_the_shells_pythonpath(env):
    """Nothing the launcher sets may outlive it in the calling shell: a second call
    must see the shell's own PYTHONPATH, not the first call's injected src."""
    launcher, environment = _launcher_environment(env, str(env["proj"] / "libs"))
    first, second = env["proj"] / "first.json", env["proj"] / "second.json"
    script = " && ".join(
        shlex.join(["/bin/bash", str(launcher), "observe", "--", *_pythonpath_probe(seen)])
        for seen in (first, second)
    )

    result = subprocess.run(
        ["/bin/bash", "-c", script], cwd=env["proj"], env=environment,
        capture_output=True, text=True, timeout=60,
    )

    assert result.returncode == 0, result.stderr
    expected = [environment["PYTHONPATH"], False]
    assert [json.loads(first.read_text()), json.loads(second.read_text())] == [expected] * 2


def test_a_launcher_record_whose_pythonpath_changed_is_ignored(env, monkeypatch):
    """A record inherited from an outer launcher describes a PYTHONPATH that has since
    changed; restoring it would discard the change the current caller made."""
    import remrun.job_observation as observation_module

    monkeypatch.setattr(observation_module.platform, "node", lambda: "unconfigured")
    monkeypatch.setenv("REMRUN_CALLER_PYTHONPATH", "set:/outer/caller")
    monkeypatch.setenv("REMRUN_LAUNCHER_PYTHONPATH", "/outer/src:/outer/caller")
    monkeypatch.setenv("PYTHONPATH", "/changed/since")
    seen = env["proj"] / "seen.json"

    assert main(["observe", "--", *_pythonpath_probe(seen)]) == EXIT_OK
    assert json.loads(seen.read_text()) == ["/changed/since", False]


def test_local_sim_command_gets_the_callers_pythonpath(env, monkeypatch):
    monkeypatch.setenv("REMRUN_CALLER_PYTHONPATH", "unset")
    monkeypatch.setenv("REMRUN_LAUNCHER_PYTHONPATH", "/launcher/src:")
    monkeypatch.setenv("PYTHONPATH", "/launcher/src:")
    code = main(["run", "LOCAL_SIM", "--", "python", "-c",
                 "import os; open('seen.txt', 'w').write(repr(os.environ.get('PYTHONPATH')))"])
    assert code == EXIT_OK
    assert (env["proj"] / "seen.txt").read_text() == "None"


def test_a_malformed_launcher_record_stops_a_local_sim_command_before_it_starts(
    env, monkeypatch
):
    """The command never ran, so the run must end not-started, not as an unknown
    completion that blocks the project until resolve-unknown."""
    monkeypatch.setenv("REMRUN_CALLER_PYTHONPATH", "garbled")
    monkeypatch.setenv("REMRUN_LAUNCHER_PYTHONPATH", "/launcher/src:")
    monkeypatch.setenv("PYTHONPATH", "/launcher/src:")

    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "open('ran.txt', 'w')"])

    assert code != EXIT_OK
    assert not (env["remote_proj"] / "ran.txt").exists()
    summary = json.loads(next((env["state"] / "runs").glob("*/summary.json")).read_text())
    assert (summary["completion_state"], summary["command_started"]) == ("not_started", False)
    assert "REMRUN_CALLER_PYTHONPATH" in summary["error"]
    assert not list((env["state"] / "hazards").glob("**/*.json"))


@pytest.mark.parametrize("declared", [False, None])
def test_observe_without_an_activated_local_device_still_runs_the_command(
    env, monkeypatch, capsys, declared
):
    """Observation never decides whether the work runs or what it returns."""
    if declared is None:
        import remrun.job_observation as observation_module

        monkeypatch.setattr(observation_module.platform, "node", lambda: "unconfigured")
        registry = env["state"] / "ctrl-registry"
    else:
        registry = _observe_env(env, monkeypatch, observe=declared)

    code = main(["observe", "--", sys.executable, "-c", "import sys; sys.exit(5)"])

    assert code == 5
    assert "observation_unavailable" in capsys.readouterr().err
    assert not (registry / "jobs").exists()


def test_run_observation_is_dormant_by_default(env, monkeypatch):
    from remrun import cli

    def unexpected(*_args, **_kwargs):
        raise AssertionError("default-off run must not enter observation code")

    monkeypatch.setattr(LocalSimTransport, "exec_observed", unexpected)
    monkeypatch.setattr(cli.JobObservation, "for_command", classmethod(unexpected))
    code = main(["run", "LOCAL_SIM", "--", "python", "-c", "print('plain')"])
    assert code == EXIT_OK


# --- push guard -------------------------------------------------------------------


def _set_push_limits(env: dict, *, max_files: int | None = None,
                     max_mb: float | None = None) -> None:
    defaults = env["remrun_root"] / "config" / "defaults.toml"
    lines = ""
    if max_files is not None:
        lines += f"max_push_files = {max_files}\n"
    if max_mb is not None:
        lines += f"max_push_mb = {max_mb!r}\n"
    text = defaults.read_text(encoding="utf-8")
    anchor = "hash_small_files_below_mb = 8\n"
    assert anchor in text
    defaults.write_text(text.replace(anchor, anchor + lines, 1), encoding="utf-8")


def _stray_scratch_tree(env: dict) -> None:
    """Five scratch files plus one real input locally, and one remote-only file that
    an unrefused preflight would pull."""
    scratch = env["proj"] / "scratch" / "deep"
    scratch.mkdir(parents=True)
    for i in range(5):
        (scratch / f"s{i}.txt").write_text("x" * 10, encoding="utf-8")
    (env["proj"] / "input.txt").write_text("in", encoding="utf-8")
    env["remote_proj"].mkdir(parents=True)
    (env["remote_proj"] / "remote_only.txt").write_text("remote", encoding="utf-8")


_MARK = ["python", "-c", "open('ran.txt','w').write('ran')"]


def test_push_guard_refuses_whole_tree_push_before_any_mutation(env, capsys):
    # A stray scratch tree must not turn a run into a long whole-tree push: refuse
    # while neither side has been touched, and point at the directory responsible.
    _set_push_limits(env, max_files=3)
    _stray_scratch_tree(env)

    code = main(["run", "LOCAL_SIM", "--", *_MARK])

    assert code == EXIT_GUARD
    assert sorted(p.name for p in env["remote_proj"].iterdir()) == ["remote_only.txt"]
    assert not (env["proj"] / "remote_only.txt").exists()
    assert not (env["proj"] / "ran.txt").exists()
    summaries = list((env["state"] / "runs").glob("*/summary.json"))
    assert len(summaries) == 1
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
    assert summary["exit_code"] == EXIT_GUARD
    assert summary["phase"] == "preflight"
    assert summary["command_started"] is False
    assert summary["completion_state"] == "not_started"
    guard = summary["push_guard"]
    assert (guard["files"], guard["max_files"], guard["refused"]) == (6, 3, True)
    assert guard["top_by_files"][0] == {"dir": "scratch/deep", "files": 5}
    assert "--allow-large-push" in summary["error"]
    assert "scratch/deep (5)" in summary["error"]
    assert "push_refused" in capsys.readouterr().err


def test_allow_large_push_runs_the_refused_plan(env):
    _set_push_limits(env, max_files=3)
    _stray_scratch_tree(env)
    assert main(["run", "LOCAL_SIM", "--", *_MARK]) == EXIT_GUARD

    code = main(["run", "LOCAL_SIM", "--allow-large-push", "--", *_MARK])

    assert code == EXIT_OK
    assert (env["remote_proj"] / "scratch" / "deep" / "s4.txt").exists()
    assert (env["proj"] / "remote_only.txt").read_text(encoding="utf-8") == "remote"
    assert (env["proj"] / "ran.txt").read_text(encoding="utf-8") == "ran"


def test_project_transfer_table_can_raise_the_push_limit(env):
    _set_push_limits(env, max_files=3)
    _stray_scratch_tree(env)
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text("[transfer]\nmax_push_files = 4\n",
                                        encoding="utf-8")
    assert main(["run", "LOCAL_SIM", "--", *_MARK]) == EXIT_GUARD   # 7 files > 4
    (cfgdir / "remrun.toml").write_text("[transfer]\nmax_push_files = 100\n",
                                        encoding="utf-8")

    assert main(["run", "LOCAL_SIM", "--", *_MARK]) == EXIT_OK
    assert (env["proj"] / "ran.txt").exists()


def test_malformed_project_push_limit_is_a_config_error_not_a_default(env):
    _set_push_limits(env, max_files=3)
    _stray_scratch_tree(env)
    cfgdir = env["proj"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text('[transfer]\nmax_push_files = "lots"\n',
                                        encoding="utf-8")

    assert main(["run", "LOCAL_SIM", "--", *_MARK]) == EXIT_INTERNAL
    assert sorted(p.name for p in env["remote_proj"].iterdir()) == ["remote_only.txt"]


def test_plan_probe_reports_push_size_and_refusal(env, capsys, monkeypatch):
    monkeypatch.setattr(LocalSimTransport, "sample_load", lambda self: 0.0, raising=False)
    _set_push_limits(env, max_files=3)
    _stray_scratch_tree(env)

    code = main(["plan", "LOCAL_SIM", "--probe", "--json", "--", *_MARK])

    assert code == EXIT_OK
    push = json.loads(capsys.readouterr().out)["push"]
    assert push["status"] == "measured"
    assert (push["files"], push["bytes"], push["refused"]) == (6, 52, True)
    assert push["top_by_files"][0] == {"dir": "scratch/deep", "files": 5}
    assert "--allow-large-push" in push["message"]
    # plan is read-only: nothing moved in either direction.
    assert sorted(p.name for p in env["remote_proj"].iterdir()) == ["remote_only.txt"]
    assert not (env["proj"] / "remote_only.txt").exists()

    code = main(["plan", "LOCAL_SIM", "--probe", "--", *_MARK])
    assert code == EXIT_OK
    err = capsys.readouterr().err
    assert "push_estimate status=measured files=6 bytes=52" in err
    assert "refused=true" in err and "push_would_refuse" in err


def test_plan_without_probe_says_push_was_not_measured(env, capsys):
    _set_push_limits(env, max_files=3)
    _stray_scratch_tree(env)

    assert main(["plan", "LOCAL_SIM", "--json", "--", *_MARK]) == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["push"]["status"] == "not_measured"
    assert payload["push"]["max_files"] == 3


def test_schedule_without_this_os_path_keeps_presence_optional(env, capsys, monkeypatch):
    from remrun import presence as presence_mod

    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text("\n".join(line for line in devices.read_text().splitlines()
                                  if not line.startswith("default =")))
    monkeypatch.setattr(presence_mod, "current_os_key", lambda: "linux")
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_A"
    assert payload["owner_presence"]["status"] == "unavailable"
    assert "hint" not in payload["owner_presence"]


def test_a_blank_os_path_without_default_is_configured_but_unavailable(env, capsys, monkeypatch):
    """A blank path is a configured schedule that cannot be read, not an opt-out."""
    from remrun import presence as presence_mod

    _two_sims_with_presence(env, monkeypatch, _SIM_A_WEDNESDAY)
    devices = env["remrun_root"] / "config" / "devices.toml"
    devices.write_text("\n".join('linux = ""' if line.startswith("default =") else line
                                  for line in devices.read_text().splitlines()))
    monkeypatch.setattr(presence_mod, "current_os_key", lambda: "linux")
    payload = _probe_plan(capsys)
    assert payload["target"]["name"] == "SIM_A"
    presence = payload["owner_presence"]
    assert presence["status"] == "unavailable"
    assert "linux path is blank" in presence["detail"]
    assert "## Owner presence" in presence["hint"]


def test_summary_counts_outputs_already_delivered_identically(env, capsys):
    """An output that another writer (Syncthing) delivered before the pullback is not
    pulled again. The run still reports it, so no command output goes uncounted."""
    delivered = env["proj"] / "delivered.txt"
    job = (
        "import pathlib,sys; "
        "pathlib.Path('pulled.txt').write_text('pulled'); "
        "pathlib.Path('delivered.txt').write_text('same bytes'); "
        "pathlib.Path(sys.argv[1]).write_text('same bytes')"
    )

    assert main(["run", "LOCAL_SIM", "--json", "--", "python", "-c", job, str(delivered)]) == 0
    (summary_path,) = (env["state"] / "runs").glob("*/summary.json")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert (summary["files_pulled_post"], summary["files_skipped_identical_post"]) == (1, 1)
    events = [json.loads(line) for line in capsys.readouterr().err.splitlines()
              if line.startswith("{")]
    (final,) = [event for event in events if event["event"] == "summary"]
    assert (final["files_pulled_post"], final["files_skipped_identical_post"]) == (1, 1)


def test_failed_pullback_summary_lists_exactly_what_landed(env, monkeypatch, capsys):
    """The first output lands and the second fails verification. The failure summary
    and event say which landed and which failed, so a retry that finds the first one
    already in place is not mistaken for a delivery nobody recorded."""
    import remrun.reconcile as reconcile_module

    listed = reconcile_module._remote_manifest
    second = env["remote_proj"] / "b.txt"

    def then_corrupt(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        entries = listed(*args, **kwargs)
        if "b.txt" in entries and second.read_text() == "second":
            mtime = second.stat().st_mtime_ns
            second.write_text("SECOND")  # same size and mtime, other bytes
            os.utime(second, ns=(mtime, mtime))
        return entries

    monkeypatch.setattr(reconcile_module, "_remote_manifest", then_corrupt)
    job = "import pathlib; pathlib.Path('a.txt').write_text('first'); pathlib.Path('b.txt').write_text('second')"
    assert main(["run", "LOCAL_SIM", "--json", "--", "python", "-c", job]) == 3
    (summary_path,) = (env["state"] / "runs").glob("*/summary.json")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    settled = summary["pullback_settled"]
    assert (settled["pulled"], settled["failed"]) == (["a.txt"], ["b.txt"])
    assert summary["files_pulled_post"] == 1
    assert (env["proj"] / "a.txt").read_text() == "first" and not (env["proj"] / "b.txt").exists()
    events = [json.loads(line) for line in capsys.readouterr().err.splitlines()
              if line.startswith("{")]
    (failure,) = [event for event in events if event["event"] == "transfer_error"]
    assert failure["pullback_settled"]["pulled"] == ["a.txt"]
