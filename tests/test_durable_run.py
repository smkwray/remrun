"""Focused regressions for opt-in durable ordinary runs."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import remrun.cli as cli
import remrun._durable_runner as durable_runner
import remrun.state as state_module
from remrun.cli import EXIT_CONFLICT, EXIT_GUARD, EXIT_INFRA, EXIT_INTERNAL, EXIT_OK, main
from remrun._durable_runner import TRUNCATION_MARKER, _BoundedWriter, _boot_marker
from remrun.job_observation import JobObservation, command_label
from remrun.memory_guard import MemoryAdmissionResult, MemoryReservation
from remrun.state import LockError, ProjectLock
from remrun.transport import (
    DurablePrestartError,
    LocalSimTransport,
    ProbeResult,
    SSHPosixTransport,
    SSHPowerShellTransport,
    TransportError,
)
from remrun.models import Device
from remrun.output import Reporter
from remrun.profile import command_key, load_profiles


def _posix(path: Path) -> str:
    return str(path).replace("\\", "/")


@pytest.fixture()
def durable_env(tmp_path: Path, monkeypatch):
    remrun_root = tmp_path / "remrun"
    (remrun_root / "config").mkdir(parents=True)
    local_base = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    remote_other = tmp_path / "remote-other"
    state_root = tmp_path / "state"
    local_base.mkdir(parents=True)
    remote_base.mkdir(parents=True)
    remote_other.mkdir(parents=True)
    (remrun_root / "config" / "defaults.toml").write_text(
        '[transfer]\nmode = "safe"\n'
        'global_exclude = ["node_modules/**", ".git/**"]\n'
        'hash_small_files_below_mb = 8\n'
        '[telemetry]\nenabled = false\n',
        encoding="utf-8",
    )
    (remrun_root / "config" / "devices.toml").write_text(
        '[project_roots]\n'
        f'default = "{_posix(local_base)}"\n'
        f'macos = "{_posix(local_base)}"\n'
        f'windows = "{_posix(local_base)}"\n\n'
        '[devices.TEST]\n'
        'enabled = true\nrole = "runner"\nkind = "ssh-posix"\nos = "posix"\n'
        'address_candidates = ["test.invalid"]\n'
        f'project_root = "{_posix(remote_base)}"\n'
        f'state_root = "{_posix(state_root / "target")}"\n'
        f'cache_root = "{_posix(tmp_path / "cache")}"\n'
        'perf_cores = 8\n'
        '[devices.OTHER]\n'
        'enabled = true\nrole = "runner"\nkind = "ssh-posix"\nos = "posix"\n'
        'address_candidates = ["other.invalid"]\n'
        f'project_root = "{_posix(remote_other)}"\n'
        f'state_root = "{_posix(state_root / "target-other")}"\n'
        f'cache_root = "{_posix(tmp_path / "cache-other")}"\n'
        'perf_cores = 8\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("REMRUN_ROOT", str(remrun_root))
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(state_root))
    project = local_base / "proj1"
    project.mkdir()
    monkeypatch.chdir(project)
    return {
        "project": project,
        "remote_project": remote_base / "proj1",
        "state": state_root,
    }


class _FakeDurableTransport(LocalSimTransport):
    def __init__(self, device: Device, mode: str = "complete") -> None:
        super().__init__(device)
        self.mode = mode
        self.launch_calls = 0
        self.cleanup_calls = 0
        self.exec_calls = 0
        self.status: dict[str, object] | None = None
        self.stdout = ""
        self.stderr = ""
        self.command_seen: list[str] = []
        self.reservation_seen: MemoryReservation | None = None
        self.load: float | None = None
        # Connection-loss simulation for the controller's wait loop: status and
        # observer reads raise while ``unreachable`` is set, or for the next
        # ``fail_status_reads`` status reads.
        self.unreachable = False
        self.fail_status_reads = 0
        self.status_reads = 0
        self.final_status: dict[str, object] | None = None
        if mode == "flaky":
            self.fail_status_reads = 2
        # The target observer's registry row for the launched run, and how the
        # target answers `cancel`: "confirm" (the supervisor then records the
        # stop), "confirm_unsettled" (stop confirmed, exit not yet recorded),
        # "refuse" (no exact row, nothing signalled), or "signalled" (SIGTERM
        # ended the observer, so the supervisor records the run complete, but a
        # member outlived SIGKILL and the stop is unconfirmed).
        self.observation_seen: JobObservation | None = None
        self.cancel_mode = "confirm"
        self.cancel_calls: list[tuple[JobObservation, str]] = []

    def probe(self) -> ProbeResult:
        return ProbeResult(True, "fake", remote_os="posix")

    def sample_load(self) -> float | None:
        return self.load

    def exec(self, *args, **kwargs):  # noqa: ANN002, ANN003
        self.exec_calls += 1
        return super().exec(*args, **kwargs)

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
        telemetry_request=None,  # noqa: ANN001
        memory_reservation: MemoryReservation | None = None,
    ) -> tuple[dict[str, object], dict[str, object]]:
        del resume_token, max_log_bytes, created_at, telemetry, telemetry_request
        self.launch_calls += 1
        self.command_seen = list(command)
        self.observation_seen = observation
        self.reservation_seen = memory_reservation
        identity = {
            "schema": 1,
            "run_id": run_id,
            "project_id": project_id,
            "target": self.device.name,
            "controller": controller,
            "command_sha256": observation.command_sha256,
            "wrapper_exit_code": None,
        }
        if self.mode == "preack_loss":
            raise TransportError("injected request loss before acknowledgement")
        if self.mode == "prestart_refusal":
            raise DurablePrestartError("injected guard renewal refusal")
        if self.mode == "detached":
            # The launch stream drops after acknowledgement and the target then
            # stays unreachable for the controller.
            self.status = {
                **identity,
                "state": "running",
                "acknowledged": True,
                "command_started": True,
                "detached_after_ack": True,
            }
            self.unreachable = True
            return dict(self.status), {"platform": "POSIX", "telemetry": "none"}
        result = super().exec(
            command,
            cwd,
            env=env,
            path_prepend=path_prepend,
            telemetry=False,
        )
        self.stdout, self.stderr = result.stdout, result.stderr
        complete = {
            **identity,
            "state": "complete",
            "acknowledged": True,
            "command_started": True,
            "wrapper_exit_code": result.exit_code,
            # Target-clock timestamps, as the durable supervisor records them.
            "acknowledged_at": 1000.0,
            "ended_at": 1012.5,
        }
        if self.mode in ("reconnect", "flaky"):
            # The command finished on the target, but the launch stream dropped
            # after acknowledgement while the target stays reachable.
            self.final_status = complete
            self.status = {
                **identity,
                "state": "running",
                "acknowledged": True,
                "command_started": True,
                "detached_after_ack": True,
            }
            return dict(self.status), {"platform": "POSIX", "telemetry": "none"}
        self.status = complete
        return dict(self.status), {"platform": "POSIX", "telemetry": "none"}

    def durable_status(
        self, run_id: str, resume_token: str, *, include_logs: bool = False
    ) -> dict[str, object]:
        del run_id, resume_token
        if self.status is None:
            raise TransportError("no target durable state")
        if not include_logs:
            self.status_reads += 1
            if self.unreachable:
                raise TransportError("injected connection loss during status read")
            if self.fail_status_reads > 0:
                self.fail_status_reads -= 1
                raise TransportError("injected transient status read failure")
            if self.final_status is not None:
                # The first successful status read observes the finished command.
                self.status, self.final_status = self.final_status, None
        if include_logs:
            return {
                "status": dict(self.status),
                "stdout_b64": base64.b64encode(self.stdout.encode()).decode(),
                "stderr_b64": base64.b64encode(self.stderr.encode()).decode(),
            }
        return dict(self.status)

    def durable_cleanup(self, run_id: str, resume_token: str) -> dict[str, object]:
        del run_id, resume_token
        self.cleanup_calls += 1
        return {"cleaned": True}

    def cancel_observed(self, observation, *, cwd, timeout=30.0):  # noqa: ANN001
        del timeout
        self.cancel_calls.append((observation, cwd))
        registered = self.observation_seen
        exact = ("job_id", "project", "source_controller", "target", "phase", "command_sha256")
        if self.cancel_mode == "refuse" or registered is None or any(
            getattr(observation, key) != getattr(registered, key) for key in exact
        ):
            return False, False, "remrun cancel refused: no registered job has this exact identity"
        # The command had written partial output before it was stopped.
        (Path(cwd) / "partial.txt").write_text("partial", encoding="utf-8")
        if self.cancel_mode in {"confirm", "signalled"}:
            assert self.status is not None
            self.status = {
                **self.status, "state": "complete", "wrapper_exit_code": 137,
                "acknowledged_at": 1000.0, "ended_at": 1001.0,
            }
        if self.cancel_mode == "signalled":
            return False, True, "remrun cancel refused: the process group still has members"
        return True, True, ""

    def query_observed_jobs(self, *, sample_interval=0.05, timeout=30.0):  # noqa: ANN001
        del sample_interval, timeout
        assert self.status is not None
        if self.unreachable:
            raise TransportError("injected connection loss during observer query")
        return {
            "status": "ok",
            "jobs": [{
                "job_id": self.status["run_id"],
                "project": self.status["project_id"],
                "source_controller": self.status["controller"],
                "target": self.status["target"],
                "command": {"sha256": self.status["command_sha256"]},
                "observation_status": "observed",
            }],
        }


def _install_fake(monkeypatch, mode: str = "complete"):
    holder: dict[str, _FakeDurableTransport] = {}

    def factory(device: Device):
        if "transport" not in holder:
            holder["transport"] = _FakeDurableTransport(device, mode)
        return holder["transport"]

    monkeypatch.setattr(cli, "make_transport", factory)
    return holder


def _only_run_id(state: Path) -> str:
    runs = [path.name for path in (state / "runs").iterdir() if path.is_dir()]
    assert len(runs) == 1
    return runs[0]


def test_complete_result_logs_and_pullback_finalize_exactly_once(
    durable_env, monkeypatch, capsys
):
    holder = _install_fake(monkeypatch)
    pullbacks = 0
    real_pullback = cli.postrun_pullback

    def counted_pullback(*args, **kwargs):  # noqa: ANN002, ANN003
        nonlocal pullbacks
        pullbacks += 1
        return real_pullback(*args, **kwargs)

    monkeypatch.setattr(cli, "postrun_pullback", counted_pullback)
    script = (
        "import pathlib,sys; "
        "pathlib.Path('result.txt').write_text('durable'); "
        "print('durable-out'); print('durable-err', file=sys.stderr); sys.exit(7)"
    )
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", script]) == 7
    fake = holder["transport"]
    assert fake.launch_calls == 1
    assert fake.cleanup_calls == 1
    assert pullbacks == 1
    assert (durable_env["project"] / "result.txt").read_text() == "durable"
    captured = capsys.readouterr()
    assert "durable-out" in captured.out
    assert "durable-err" in captured.err

    run_id = _only_run_id(durable_env["state"])
    assert main(["resume", run_id]) == 7
    assert fake.launch_calls == 1
    assert fake.cleanup_calls == 1
    assert pullbacks == 1


def test_resume_of_a_finalized_run_answers_without_taking_its_lock(
    durable_env, monkeypatch, capsys
):
    """A run whose receipt leaves nothing to write (complete, terminal, its target
    record removed, no fence) is only read: another live run holding the project's lock
    cannot make `resume` fail to report its exit code. A receipt that still owes a step
    takes the lock as before, so it waits its turn."""
    holder = _install_fake(monkeypatch)
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c",
                 "import sys; sys.exit(7)"]) == 7
    run_id = _only_run_id(durable_env["state"])
    summary_path = durable_env["state"] / "runs" / run_id / "summary.json"
    finalized = summary_path.read_bytes()
    live = ProjectLock("proj1", "TEST", run_id="another-run").acquire()
    try:
        assert main(["resume", run_id]) == 7
        assert summary_path.read_bytes() == finalized
        assert "durable_already_finalized" in capsys.readouterr().err

        owing = json.loads(finalized)
        del owing["durable_cleanup_complete"]  # the target record is still to remove
        summary_path.write_text(json.dumps(owing), encoding="utf-8")
        assert main(["resume", run_id]) == EXIT_INTERNAL
        assert "locked" in capsys.readouterr().err
    finally:
        live.release()
    assert main(["resume", run_id]) == 7
    assert holder["transport"].cleanup_calls == 2


def test_a_labelled_durable_run_resumes_with_its_recorded_reason_and_label(
    durable_env, monkeypatch, capsys
):
    """The run record names why its device was chosen; resume must still accept it,
    while every field that decides what runs where is rebuilt and compared exactly."""
    _install_fake(monkeypatch)
    assert main(["run", "--durable", "TEST", "--label", "regen 2019", "--",
                 sys.executable, "-c", "print('ok')"]) == 0
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert (summary["plan"]["target_reason"], summary["plan"]["label"]) == ("explicit", "regen 2019")
    capsys.readouterr()
    assert main(["resume", run_id]) == 0


def test_durable_managed_command_dispatches_absolute_entrypoint(
    durable_env, monkeypatch, capsys
):
    devices = Path(durable_env["state"]).parent / "remrun" / "config" / "devices.toml"
    device_config = devices.read_text(encoding="utf-8")
    venv_root = Path(durable_env["state"]).parent / "venvs"
    devices.write_text(
        device_config.replace(
            'address_candidates = ["test.invalid"]\n',
            'address_candidates = ["test.invalid"]\n'
            f'venv_root = "{_posix(venv_root)}"\n',
            1,
        ),
        encoding="utf-8",
    )
    (durable_env["project"] / "uv.lock").write_text("lock-v1", encoding="utf-8")
    cfgdir = durable_env["project"] / "do" / "remrun"
    cfgdir.mkdir(parents=True)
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
    holder = _install_fake(monkeypatch)

    assert main([
        "run", "--durable", "TEST", "--", "python", "-c", "print('ok')"
    ]) == EXIT_OK
    capsys.readouterr()
    fake = holder["transport"]
    # The durable launch runs in the environment setup made, `<project>-<12 hex>`.
    (managed,) = venv_root.glob("proj1-*")
    assert fake.command_seen == [str(managed / "bin" / "python"), "-c", "print('ok')"]


def test_resume_completes_finalization_checkpoint_without_second_pullback(
    durable_env, monkeypatch
):
    holder = _install_fake(monkeypatch)
    pullbacks = 0
    real_pullback = cli.postrun_pullback

    def counted_pullback(*args, **kwargs):  # noqa: ANN002, ANN003
        nonlocal pullbacks
        pullbacks += 1
        return real_pullback(*args, **kwargs)

    monkeypatch.setattr(cli, "postrun_pullback", counted_pullback)
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print('ok')"]) == EXIT_OK
    run_id = _only_run_id(durable_env["state"])
    summary_path = durable_env["state"] / "runs" / run_id / "summary.json"
    summary = json.loads(summary_path.read_text())
    summary["completion_state"] = "finalization_complete"
    summary["terminal"] = False
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    cli.write_unknown_completion_hazard("proj1", "TEST", run_id)

    assert main(["resume", run_id]) == EXIT_OK
    assert pullbacks == 1
    assert holder["transport"].launch_calls == 1
    recovered = json.loads(summary_path.read_text())
    assert recovered["completion_state"] == "complete"
    assert recovered["terminal"] is True
    assert not list((durable_env["state"] / "hazards" / "project").glob("*/unknown.json"))


def test_durable_pullback_failure_records_the_process_exit_in_its_summary(
    durable_env, monkeypatch
):
    _install_fake(monkeypatch)

    def fail_pullback(**_kwargs):  # noqa: ANN003
        raise TransportError("injected pullback failure")

    monkeypatch.setattr(cli, "postrun_pullback", fail_pullback)
    code = main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print('ok')"])

    assert code == cli.EXIT_TRANSFER
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["completion_state"] == "finalization_failed"
    assert summary["exit_code"] == code
    assert summary["command_exit_code"] == 0


def test_lost_connection_after_ack_detaches_nonzero_blocks_new_run_and_rejects_mismatch(
    durable_env, monkeypatch, capsys
):
    """Losing the target after acknowledgement is not success: `run --durable && next`
    must not proceed. The job keeps running, so every message points at `resume`."""
    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print(1)"]) == EXIT_INFRA
    fake = holder["transport"]
    assert fake.launch_calls == 1
    run_id = _only_run_id(durable_env["state"])
    assert "durable_detached" in capsys.readouterr().err
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["completion_state"] == "detached"
    assert f"remrun resume {run_id}" in summary["guidance"]

    # The existing one-writer completion fence blocks any new mutating run, and its
    # guidance sends the operator to resume rather than to resolve-unknown first.
    assert main(["run", "TEST", "--", sys.executable, "-c", "print('duplicate')"]) == EXIT_INTERNAL
    assert f"remrun resume {run_id}" in capsys.readouterr().err
    assert fake.launch_calls == 1
    assert fake.exec_calls == 0

    fake.unreachable = False
    assert main(["resume", run_id, "--no-wait"]) == EXIT_OK
    assert fake.launch_calls == 1
    assert fake.status is not None
    fake.status["target"] = "OTHER"
    assert main(["resume", run_id]) == EXIT_INTERNAL


def test_resume_rejects_a_different_controller_identity(durable_env, monkeypatch):
    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    monkeypatch.setattr(cli, "controller_label", lambda: "controller-a")
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print(1)"]) == EXIT_INFRA
    run_id = _only_run_id(durable_env["state"])
    holder["transport"].unreachable = False
    monkeypatch.setattr(cli, "controller_label", lambda: "controller-b")
    assert main(["resume", run_id, "--no-wait"]) == EXIT_INTERNAL
    assert holder["transport"].launch_calls == 1


def test_launch_stream_loss_after_ack_keeps_waiting_and_finalizes(
    durable_env, monkeypatch, capsys
):
    """A dropped launch stream is not completion: while the target stays reachable
    the controller keeps waiting, then finalizes once and pulls outputs back."""
    holder = _install_fake(monkeypatch, "reconnect")
    script = "import pathlib,sys; pathlib.Path('result.txt').write_text('late'); sys.exit(7)"
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", script]) == 7
    assert (durable_env["project"] / "result.txt").read_text() == "late"
    assert holder["transport"].cleanup_calls == 1
    err = capsys.readouterr().err
    assert "durable_launch_reconnected" in err
    assert "durable_detached" not in err


def test_transient_status_read_failures_are_retried_with_backoff(
    durable_env, monkeypatch, capsys
):
    """An SSH blip during the wait is retried (read-only, always safe) with a growing
    delay instead of detaching on the first failed read."""
    holder = _install_fake(monkeypatch, "flaky")
    sleeps: list[float] = []
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)
    script = "import pathlib,sys; pathlib.Path('result.txt').write_text('ok'); sys.exit(7)"
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", script]) == 7
    assert holder["transport"].fail_status_reads == 0
    assert sleeps[:3] == [1.0, 2.0, 4.0]
    err = capsys.readouterr().err
    assert err.count("durable_status_retry") == 2
    assert "durable_detached" not in err
    assert (durable_env["project"] / "result.txt").read_text() == "ok"


def test_durable_run_records_target_measured_duration_and_learns_its_cost(
    durable_env, monkeypatch
):
    """Durable jobs must feed the learned costs that admission and --auto use, timed
    by the target's own clock; a failed command teaches nothing."""
    _install_fake(monkeypatch)
    ok_cmd = [sys.executable, "-c", "print('ok')"]
    assert main(["run", "--durable", "TEST", "--", *ok_cmd]) == EXIT_OK
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["duration_sec"] == 12.5
    learned = load_profiles(durable_env["state"])["proj1"][command_key(ok_cmd)]["TEST"]
    assert learned["exec_s"] == 12.5

    fail_cmd = [sys.executable, "-c", "raise SystemExit(3)"]
    assert main(["run", "--durable", "TEST", "--", *fail_cmd]) == 3
    assert command_key(fail_cmd) not in load_profiles(durable_env["state"])["proj1"]


def test_loss_before_positive_ack_is_unknown_and_never_retried(durable_env, monkeypatch):
    holder = _install_fake(monkeypatch, "preack_loss")
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print(1)"]) == EXIT_INFRA
    fake = holder["transport"]
    assert fake.launch_calls == 1
    assert fake.exec_calls == 0
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["completion_state"] == "unknown"
    assert main(["resume", run_id]) == EXIT_INTERNAL
    assert fake.launch_calls == 1


def test_auto_selects_once_then_binds_the_durable_target(
    durable_env, monkeypatch, capsys
):
    transports: dict[str, _FakeDurableTransport] = {}

    def factory(device: Device):
        transport = transports.setdefault(device.name, _FakeDurableTransport(device))
        transport.load = 90.0 if device.name == "TEST" else 0.0
        return transport

    monkeypatch.setattr(cli, "make_transport", factory)
    assert main([
        "run", "--durable", "--auto", "--", sys.executable, "-c", "print('bound')",
    ]) == EXIT_OK

    assert transports["TEST"].launch_calls == 0
    assert transports["OTHER"].launch_calls == 1
    run_id = _only_run_id(durable_env["state"])
    record = json.loads(
        (durable_env["state"] / "runs" / run_id / "durable.json").read_text()
    )
    assert record["target"] == "OTHER"
    assert record["plan"]["target"]["name"] == "OTHER"
    assert "durable_target_bound" in capsys.readouterr().err


def test_auto_never_falls_back_after_a_durable_launch_attempt(
    durable_env, monkeypatch
):
    transports: dict[str, _FakeDurableTransport] = {}

    def factory(device: Device):
        mode = "preack_loss" if device.name == "TEST" else "complete"
        transport = transports.setdefault(device.name, _FakeDurableTransport(device, mode))
        transport.load = None
        return transport

    monkeypatch.setattr(cli, "make_transport", factory)
    assert main([
        "run", "--durable", "--auto", "--", sys.executable, "-c", "print('once')",
    ]) == EXIT_INFRA

    assert transports["TEST"].launch_calls == 1
    assert transports["OTHER"].launch_calls == 0
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads(
        (durable_env["state"] / "runs" / run_id / "summary.json").read_text()
    )
    assert summary["target"] == "TEST"
    assert summary["completion_state"] == "unknown"


def test_auto_skips_candidates_without_a_durable_transport(
    durable_env, monkeypatch, capsys
):
    unsupported = Device(
        name="LOCAL",
        enabled=True,
        role="runner",
        kind="local-sim",
        os="posix",
        address_candidates=(),
        project_root=str(durable_env["remote_project"].parent),
        state_root=str(durable_env["state"] / "local-target"),
        cache_root=str(durable_env["state"] / "local-cache"),
    )
    transport = _FakeDurableTransport(unsupported)
    monkeypatch.setattr(
        cli,
        "_resolve_targets",
        lambda *_args, **_kwargs: [
            (unsupported, transport, ProbeResult(True, "local", remote_os="posix"), "auto")
        ],
    )

    assert main([
        "run", "--durable", "--auto", "--", sys.executable, "-c", "print('no')",
    ]) == EXIT_INFRA
    assert transport.launch_calls == 0
    assert "durable_unsupported_transport" in capsys.readouterr().err


def test_conclusive_prestart_refusal_clears_completion_fence(durable_env, monkeypatch):
    holder = _install_fake(monkeypatch, "prestart_refusal")
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print(1)"]) == EXIT_GUARD
    fake = holder["transport"]
    assert fake.launch_calls == 1
    assert not list((durable_env["state"] / "hazards" / "project").glob("*/unknown.json"))
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["completion_state"] == "not_started"
    assert summary["command_started"] is False


def test_ordinary_run_without_flag_does_not_enter_durable_path(durable_env, monkeypatch):
    holder = _install_fake(monkeypatch)
    assert main([
        "run", "TEST", "--", sys.executable, "-c",
        "import pathlib; pathlib.Path('ordinary.txt').write_text('ordinary')",
    ]) == EXIT_OK
    fake = holder["transport"]
    assert fake.launch_calls == 0
    assert fake.exec_calls == 1
    assert (durable_env["project"] / "ordinary.txt").read_text() == "ordinary"


# --- untransferred runs (--transfer none) ---------------------------------------


class _ConcurrentDurableTransport(_FakeDurableTransport):
    """A target that keeps every launched run's durable state, as a real one does.

    Launches detach after acknowledgement (the target then looks unreachable) until a
    test calls ``finish`` and clears ``unreachable``.
    """

    def __init__(self, device: Device) -> None:
        super().__init__(device, "detached")
        self.runs: dict[str, dict[str, object]] = {}
        self.observations: list[JobObservation] = []
        self.pulls = 0

    def launch_durable(self, command, cwd, *, run_id, observation, **kwargs):  # noqa: ANN001, ANN003
        status, execution = super().launch_durable(
            command, cwd, run_id=run_id, observation=observation, **kwargs
        )
        self.runs[run_id] = dict(status)
        self.observations.append(observation)
        return status, execution

    def exec_observed(self, command, cwd, *, observation, **kwargs):  # noqa: ANN001, ANN003
        self.observations.append(observation)
        return self.exec(command, cwd, **kwargs)

    def finish(self, run_id: str, exit_code: int = 0) -> None:
        self.runs[run_id].update(
            state="complete", wrapper_exit_code=exit_code,
            acknowledged_at=1000.0, ended_at=1012.5,
        )

    def durable_status(self, run_id, resume_token, *, include_logs=False):  # noqa: ANN001
        del resume_token
        if self.unreachable:
            raise TransportError("injected connection loss during status read")
        status = dict(self.runs[run_id])
        if include_logs:
            return {"status": status, "stdout_b64": "", "stderr_b64": ""}
        return status

    def query_observed_jobs(self, *, sample_interval=0.05, timeout=30.0):  # noqa: ANN001
        del sample_interval, timeout
        if self.unreachable:
            raise TransportError("injected connection loss during observer query")
        return {"status": "ok", "jobs": [
            {
                "job_id": status["run_id"], "project": status["project_id"],
                "source_controller": status["controller"], "target": status["target"],
                "command": {"sha256": status["command_sha256"]},
                "observation_status": "observed",
            }
            for status in self.runs.values() if status["state"] != "complete"
        ]}

    def pull_file(self, *args, **kwargs):  # noqa: ANN002, ANN003
        self.pulls += 1
        return super().pull_file(*args, **kwargs)

    def pull_files(self, *args, **kwargs):  # noqa: ANN002, ANN003
        self.pulls += 1
        return super().pull_files(*args, **kwargs)


def _install_concurrent(monkeypatch) -> dict[str, _ConcurrentDurableTransport]:
    transports: dict[str, _ConcurrentDurableTransport] = {}
    monkeypatch.setattr(
        cli, "make_transport",
        lambda device: transports.setdefault(device.name, _ConcurrentDurableTransport(device)),
    )
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    return transports


def _set_transfer_mode(env: dict, mode: str) -> None:
    """Set the deployment default ``[transfer] mode``, as an owner would."""
    defaults = env["state"].parent / "remrun" / "config" / "defaults.toml"
    text = defaults.read_text(encoding="utf-8")
    defaults.write_text(
        re.sub(r'(?m)^mode = "[a-z]+"$', f'mode = "{mode}"', text), encoding="utf-8"
    )


def _run_ids(state: Path) -> set[str]:
    runs = state / "runs"
    return {path.name for path in runs.iterdir() if path.is_dir()} if runs.exists() else set()


def _launch(state: Path, argv: list[str]) -> tuple[int, str | None]:
    """Run ``main(argv)``; return its exit code and the one run it recorded, if any."""
    before = _run_ids(state)
    code = main(argv)
    new = _run_ids(state) - before
    assert len(new) <= 1
    return code, next(iter(new), None)


def _summary(state: Path, run_id: str) -> dict:
    return json.loads((state / "runs" / run_id / "summary.json").read_text(encoding="utf-8"))


def _run_fences(state: Path) -> set[str]:
    return {
        json.loads(path.read_text(encoding="utf-8"))["run_id"]
        for path in (state / "hazards" / "project").glob("*/runs/*.json")
    }


def _project_fences(state: Path) -> list[Path]:
    return list((state / "hazards" / "project").glob("*/unknown.json"))


def _counted_pullbacks(monkeypatch) -> list[int]:
    calls: list[int] = []
    real_pullback = cli.postrun_pullback

    def counted(*args, **kwargs):  # noqa: ANN002, ANN003
        calls.append(1)
        return real_pullback(*args, **kwargs)

    monkeypatch.setattr(cli, "postrun_pullback", counted)
    return calls


LONG_JOB = [sys.executable, "-c", "print('long job')"]


def test_two_untransferred_durable_runs_on_one_project_launch_concurrently(
    durable_env, monkeypatch
):
    """Two long jobs of one project must both be in flight at once. The per-project
    completion fence, not the lock, used to refuse the second for as long as the first
    ran. Neither job moved a file, so neither may take the project lock or write a
    baseline that a later ordinary run would trust."""
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    transports = _install_concurrent(monkeypatch)

    first_code, first = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    second_code, second = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])

    # Both detached while still running on the target (exit 4 is "not finished").
    assert (first_code, second_code) == (EXIT_INFRA, EXIT_INFRA)
    assert transports["TEST"].launch_calls == 2
    assert _run_fences(state) == {first, second}
    assert not _project_fences(state)
    for run_id in (first, second):
        summary = _summary(state, run_id)
        assert summary["completion_state"] == "detached"
        assert summary["plan"]["transfer_mode"] == "none"
    # Neither took the project's own lock (only per-run waiter locks exist); they only
    # held its table's guard while publishing their fences.
    project_locks = state / "locks" / "project" / hashlib.sha256(b"proj1").hexdigest()[:16]
    assert not (project_locks / "whole.lock").exists()
    assert not (project_locks / "scopes").exists()
    assert not (state / "manifests").exists()


def test_reconciling_run_refuses_a_target_where_an_untransferred_run_works(
    durable_env, monkeypatch, capsys
):
    """An untransferred job works in the target's checkout without the project lock.
    A reconciling run there could change files under it and pull back its half-written
    outputs, so that target is refused (a candidate-local conflict, so --auto moves on);
    other targets stay usable."""
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    transports = _install_concurrent(monkeypatch)
    code, untransferred = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    assert code == EXIT_INFRA and _run_fences(state) == {untransferred}
    capsys.readouterr()

    code, refused = _launch(state, ["run", "--transfer", "safe", "TEST", "--", *LONG_JOB])
    assert code == cli.EXIT_CONFLICT
    assert "target-busy-untransferred" in capsys.readouterr().err
    assert _summary(state, refused)["completion_state"] == "not_started"
    assert transports["TEST"].exec_calls == 0
    assert _run_fences(state) == {untransferred}

    code, _other = _launch(state, ["run", "--transfer", "safe", "OTHER", "--", *LONG_JOB])
    assert code == EXIT_OK


_MARK_JOB = [sys.executable, "-c", "import pathlib; pathlib.Path('ran.txt').write_text('ran')"]


def _ranked_fakes(monkeypatch) -> dict[str, _FakeDurableTransport]:  # noqa: ANN001
    """One fake per device, with TEST ranked first under --auto."""
    transports: dict[str, _FakeDurableTransport] = {}

    def factory(device: Device):
        transport = transports.setdefault(device.name, _FakeDurableTransport(device))
        transport.load = 0.0 if device.name == "TEST" else 90.0
        return transport

    monkeypatch.setattr(cli, "make_transport", factory)
    return transports


@pytest.mark.parametrize(
    ("holder_target", "liveness", "refused"),
    [
        ("TEST", True, True),
        ("TEST", None, True),  # a holder not proven dead may still be reconciling
        ("TEST", False, False),
        ("OTHER", True, False),
    ],
)
def test_untransferred_run_refuses_a_target_an_ordinary_run_holds(
    durable_env, monkeypatch, capsys, holder_target, liveness, refused
):
    """An ordinary run holding the project lock may be reconciling the target's checkout
    or pulling it back. An untransferred job launched there would read files as they
    change and leave half-written outputs for that pullback, so the target is refused
    before anything is dispatched, as a candidate-local conflict. A dead holder, or one
    working on another target, is no reason to refuse."""
    state = durable_env["state"]
    remote = durable_env["remote_project"]
    other_remote = remote.parent.parent / "remote-other" / "proj1"
    for root in (remote, other_remote):
        root.mkdir()
    transports = _ranked_fakes(monkeypatch)
    owner = ProjectLock("proj1", holder_target, run_id="ordinary-run").acquire()
    info_path = owner.path / "info.json"
    info_path.write_text(
        json.dumps({**json.loads(info_path.read_text()), "pid": 4242, "start": None}),
        encoding="utf-8",
    )
    real_liveness = state_module.pid_liveness
    monkeypatch.setattr(
        state_module, "pid_liveness",
        lambda pid: liveness if pid == 4242 else real_liveness(pid),
    )
    try:
        capsys.readouterr()
        code, run_id = _launch(state, ["run", "--transfer", "none", "TEST", "--", *_MARK_JOB])
        if not refused:
            assert code == EXIT_OK
            assert (remote / "ran.txt").read_text() == "ran"
            return
        assert code == EXIT_CONFLICT
        assert "target-busy-ordinary" in capsys.readouterr().err
        assert transports["TEST"].exec_calls == 0
        assert not (remote / "ran.txt").exists()
        assert not list((state / "hazards").glob("**/*.json"))
        assert _summary(state, run_id)["completion_state"] == "not_started"
        conflicts = json.loads((state / "conflicts" / run_id / "conflicts.json").read_text())
        assert [c["state"] for c in conflicts["conflicts"]] == ["target-busy-ordinary"]

        code, run_id = _launch(
            state, ["run", "--durable", "--transfer", "none", "TEST", "--", *_MARK_JOB]
        )
        assert code == EXIT_CONFLICT
        assert transports["TEST"].launch_calls == 0
        assert not (state / "runs" / run_id / "durable.json").exists()
        assert not list((state / "hazards").glob("**/*.json"))

        # Candidate-local: --auto moves on to a target the ordinary run is not using.
        assert main(["run", "--auto", "--transfer", "none", "--", *_MARK_JOB]) == EXIT_OK
        assert transports["TEST"].exec_calls == 0
        assert (other_remote / "ran.txt").read_text() == "ran"
        assert not (remote / "ran.txt").exists()
    finally:
        owner.release()


def test_untransferred_run_started_mid_reconcile_is_refused(durable_env, monkeypatch, capsys):
    """The race itself: an ordinary run has taken the lock and passed its per-run-fence
    check, and is reconciling, when an untransferred run of the project starts on the
    same target. Checking for the ordinary run and publishing the untransferred fence
    happen under the lock table's guard, so the late starter is refused."""
    durable_env["remote_project"].mkdir()
    transports = _ranked_fakes(monkeypatch)
    real_preflight = cli.preflight_reconcile
    nested: list[int] = []

    def preflight(*args, **kwargs):  # noqa: ANN002, ANN003
        if not nested:
            nested.append(main(["run", "--transfer", "none", "TEST", "--", *_MARK_JOB]))
        return real_preflight(*args, **kwargs)

    monkeypatch.setattr(cli, "preflight_reconcile", preflight)
    capsys.readouterr()

    assert main(["run", "--transfer", "safe", "TEST", "--", *LONG_JOB]) == EXIT_OK

    assert nested == [EXIT_CONFLICT]
    assert "target-busy-ordinary" in capsys.readouterr().err
    assert transports["TEST"].exec_calls == 1  # only the ordinary run's command
    assert not (durable_env["project"] / "ran.txt").exists()
    assert not (durable_env["remote_project"] / "ran.txt").exists()


def test_ordinary_run_started_after_an_untransferred_fence_is_refused(
    durable_env, monkeypatch, capsys
):
    """The other order: an untransferred run has published its fence and is running when
    an ordinary run starts on its target; the ordinary run's fence check sees it."""
    durable_env["remote_project"].mkdir()
    transports = _ranked_fakes(monkeypatch)
    fake_exec = _FakeDurableTransport.exec
    nested: list[int] = []

    def exec_and_race(self, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        if not nested:
            nested.append(main(["run", "--transfer", "safe", "TEST", "--", *LONG_JOB]))
        return fake_exec(self, *args, **kwargs)

    monkeypatch.setattr(_FakeDurableTransport, "exec", exec_and_race)
    capsys.readouterr()

    assert main(["run", "--transfer", "none", "TEST", "--", *_MARK_JOB]) == EXIT_OK

    assert nested == [EXIT_CONFLICT]
    assert "target-busy-untransferred" in capsys.readouterr().err
    assert transports["TEST"].exec_calls == 1
    assert (durable_env["remote_project"] / "ran.txt").read_text() == "ran"


def test_verify_mismatch_refuses_before_dispatch_without_fence(
    durable_env, monkeypatch, capsys
):
    """An untransferred run trusts the target's checkout, so --verify is the proof of
    which code runs. A differing or unreadable copy must stop the command before it
    starts and leave no fence to resolve; under --auto the job moves on to a target
    whose copy matches."""
    state = durable_env["state"]
    stale = durable_env["remote_project"]
    current = stale.parent.parent / "remote-other" / "proj1"
    for root in (stale, current):
        root.mkdir()
    (durable_env["project"] / "model.py").write_text("v2")
    (stale / "model.py").write_text("v1")
    (current / "model.py").write_text("v2")
    transports: dict[str, _FakeDurableTransport] = {}

    def factory(device: Device):
        transport = transports.setdefault(device.name, _FakeDurableTransport(device))
        transport.load = 0.0 if device.name == "TEST" else 90.0  # rank the stale one first
        return transport

    monkeypatch.setattr(cli, "make_transport", factory)
    flags = ["--transfer", "none", "--verify", "model.py"]
    job = [sys.executable, "-c", "import pathlib; pathlib.Path('ran.txt').write_text('ran')"]

    code, refused = _launch(state, ["run", "TEST", *flags, "--", *job])
    assert code == EXIT_CONFLICT
    assert transports["TEST"].exec_calls == 0
    assert not (stale / "ran.txt").exists()
    assert not list((state / "hazards").glob("**/*.json"))
    conflicts = json.loads((state / "conflicts" / refused / "conflicts.json").read_text())
    assert [(c["path"], c["state"]) for c in conflicts["conflicts"]] == [
        ("model.py", "verify-mismatch")
    ]
    assert _summary(state, refused)["command_started"] is False

    # A copy the target cannot hash refuses the same way: equality is proved, not assumed.
    (stale / "model.py").unlink()
    code, refused = _launch(state, ["run", "TEST", *flags, "--", *job])
    assert code == EXIT_CONFLICT
    assert transports["TEST"].exec_calls == 0
    conflicts = json.loads((state / "conflicts" / refused / "conflicts.json").read_text())
    assert [c["state"] for c in conflicts["conflicts"]] == ["verify-unavailable"]

    capsys.readouterr()
    before = _run_ids(state)
    assert main(["run", "--auto", *flags, "--", *job]) == EXIT_OK
    assert transports["TEST"].exec_calls == 0
    assert transports["OTHER"].exec_calls == 1
    assert (current / "ran.txt").read_text() == "ran"
    assert not (durable_env["project"] / "ran.txt").exists()
    assert "reason=preflight_conflict" in capsys.readouterr().err
    (ran,) = [r for r in _run_ids(state) - before if _summary(state, r)["target"] == "OTHER"]
    assert _summary(state, ran)["verify"] == [
        {"path": "model.py", "sha256": hashlib.sha256(b"v2").hexdigest()}
    ]
    assert not list((state / "hazards").glob("**/*.json"))


def test_untransferred_run_reports_an_unreachable_target_not_a_missing_checkout(
    durable_env, monkeypatch
):
    state = durable_env["state"]
    holder = _install_fake(monkeypatch)

    def unreachable(self, remote_path):  # noqa: ANN001
        raise TransportError("ssh connection failed (exit 255) checking it: refused")

    monkeypatch.setattr(_FakeDurableTransport, "remote_path_exists", unreachable)
    code, run_id = _launch(state, ["run", "TEST", "--transfer", "none", "--", *LONG_JOB])

    assert code == cli.EXIT_TRANSFER
    assert holder["transport"].exec_calls == 0
    summary = _summary(state, run_id)
    assert (summary["phase"], summary["command_started"]) == ("verify", False)
    assert "ssh connection failed" in summary["error"]
    assert not (state / "conflicts" / run_id).exists()


def test_auto_untransferred_run_moves_on_when_a_candidate_cannot_be_checked(
    durable_env, monkeypatch, capsys
):
    """Checking a target's checkout only reads it, so a candidate whose check loses its
    connection is skipped, with the transfer error reported, like a missing checkout."""
    state = durable_env["state"]
    reachable = durable_env["remote_project"].parent.parent / "remote-other" / "proj1"
    for root in (durable_env["remote_project"], reachable):
        root.mkdir()
    transports: dict[str, _FakeDurableTransport] = {}

    def factory(device: Device):
        transport = transports.setdefault(device.name, _FakeDurableTransport(device))
        transport.load = 0.0 if device.name == "TEST" else 90.0  # rank TEST first
        return transport

    def unreachable(self, remote_path):  # noqa: ANN001
        if self.device.name == "TEST":
            raise TransportError("ssh connection failed (exit 255) checking it: refused")
        return LocalSimTransport.remote_path_exists(self, remote_path)

    monkeypatch.setattr(cli, "make_transport", factory)
    monkeypatch.setattr(_FakeDurableTransport, "remote_path_exists", unreachable)
    before = _run_ids(state)

    assert main(["run", "--auto", "--transfer", "none", "--", *_MARK_JOB]) == EXIT_OK

    assert transports["TEST"].exec_calls == 0
    assert transports["OTHER"].exec_calls == 1
    assert (reachable / "ran.txt").read_text() == "ran"
    err = capsys.readouterr().err
    assert "transfer_error" in err and "ssh connection failed" in err
    assert "candidate_skipped" in err
    (skipped,) = [r for r in _run_ids(state) - before if _summary(state, r)["target"] == "TEST"]
    assert _summary(state, skipped)["phase"] == "verify"


@pytest.mark.parametrize("failure", ["invalid_state", "failed_state", "lost_before_ack"])
def test_polling_failure_keeps_the_verify_proof_in_the_summary(
    durable_env, monkeypatch, failure
):
    """--verify is the only proof of which code an untransferred run ran. A failed poll
    or a launch lost before acknowledgement leaves the run unknown, and its summary
    must still say what was verified."""
    state = durable_env["state"]
    durable_env["remote_project"].mkdir()
    for root in (durable_env["project"], durable_env["remote_project"]):
        (root / "model.py").write_text("v2")
    _install_fake(monkeypatch, "preack_loss" if failure == "lost_before_ack" else "reconnect")
    monkeypatch.setattr(cli.time, "sleep", lambda _seconds: None)

    def failing_status(self, run_id, resume_token, *, include_logs=False):  # noqa: ANN001
        if failure == "invalid_state":
            raise cli.DurableStateError("injected status validation failure")
        return {**self.status, "state": "failed", "error": "injected failed state"}

    monkeypatch.setattr(_FakeDurableTransport, "durable_status", failing_status)
    code, run_id = _launch(state, [
        "run", "--durable", "TEST", "--transfer", "none", "--verify", "model.py", "--",
        *LONG_JOB,
    ])

    assert code == EXIT_INFRA
    summary = _summary(state, run_id)
    assert summary["completion_state"] == "unknown"
    assert "injected" in summary["error"]
    proof = [{"path": "model.py", "sha256": hashlib.sha256(b"v2").hexdigest()}]
    assert json.loads((state / "runs" / run_id / "durable.json").read_text())["verify"] == proof
    assert summary["verify"] == proof


def test_resume_finalizes_one_untransferred_run_and_clears_only_its_fence(
    durable_env, monkeypatch
):
    """Finalizing an untransferred job must pull nothing back: it has no launch
    manifests, so a pullback would claim every file on the target as its output. It
    must also leave a sibling job's fence standing, and resolve-unknown likewise clears
    only the run it names."""
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    (durable_env["remote_project"] / "target-only.txt").write_text("stays on the target")
    transports = _install_concurrent(monkeypatch)
    pullbacks = _counted_pullbacks(monkeypatch)
    _, first = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    _, second = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    fake = transports["TEST"]
    fake.unreachable = False
    fake.finish(first)

    assert main(["resume", first]) == EXIT_OK
    assert pullbacks == []
    assert fake.pulls == 0
    assert not (durable_env["project"] / "target-only.txt").exists()
    assert _run_fences(state) == {second}
    summary = _summary(state, first)
    assert (summary["completion_state"], summary["terminal"], summary["exit_code"]) == (
        "complete", True, EXIT_OK
    )
    assert fake.cleanup_calls == 1

    assert main(["resolve-unknown", first, "--confirmed-ended"]) == EXIT_INTERNAL
    assert main(["resolve-unknown", second, "--confirmed-ended"]) == EXIT_OK
    assert _run_fences(state) == set()
    assert _summary(state, second)["unknown_resolution"]["action"] == "confirmed-ended"


def test_untransferred_run_respects_an_ordinary_unknown_fence(
    durable_env, monkeypatch, capsys
):
    """An untransferred job never starts beside an ordinary run whose completion is
    unknown: that run may be rewriting the checkout the job would read. A sibling
    untransferred job's own fence, by contrast, blocks nobody."""
    state = durable_env["state"]
    durable_env["remote_project"].mkdir()
    transports = _install_concurrent(monkeypatch)
    _set_transfer_mode(durable_env, "none")
    _, untransferred = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    _set_transfer_mode(durable_env, "safe")
    # The ordinary run reconciles, so it must use a target where no untransferred job
    # works; its project-wide fence still applies to every target.
    code, ordinary = _launch(state, ["run", "--durable", "OTHER", "--", *LONG_JOB])
    assert code == EXIT_INFRA and ordinary is not None
    assert len(_project_fences(state)) == 1
    capsys.readouterr()

    code, refused = _launch(
        state, ["run", "--durable", "--transfer", "none", "TEST", "--", *LONG_JOB]
    )
    assert (code, refused) == (EXIT_INTERNAL, None)
    assert transports["TEST"].launch_calls == 1
    assert transports["OTHER"].launch_calls == 1
    assert f"remrun resume {ordinary}" in capsys.readouterr().err
    assert _run_fences(state) == {untransferred}


def test_untransferred_resume_rebuilds_the_exact_saved_plan(durable_env, monkeypatch):
    """Resume finalizes a job as the mode and verified files it ran with. Rebuilding
    from today's [transfer] mode would refuse the job (or, worse, pull back every
    target file) after an owner changes the default. A local edit made while the job
    runs must not block its resume, and resume must not wait on the project lock it
    never held."""
    state = durable_env["state"]
    durable_env["remote_project"].mkdir()
    (durable_env["project"] / "model.py").write_text("v1")
    (durable_env["remote_project"] / "model.py").write_text("v1")
    transports = _install_concurrent(monkeypatch)
    pullbacks = _counted_pullbacks(monkeypatch)
    code, run_id = _launch(state, [
        "run", "--durable", "--transfer", "none", "--verify", "model.py", "TEST",
        "--", *LONG_JOB,
    ])
    assert code == EXIT_INFRA
    record = json.loads((state / "runs" / run_id / "durable.json").read_text())
    digest = hashlib.sha256(b"v1").hexdigest()
    assert (record["plan"]["transfer_mode"], record["plan"]["verify"]) == ("none", ["model.py"])
    assert record["verify"] == [{"path": "model.py", "sha256": digest}]

    (durable_env["project"] / "model.py").write_text("v2")  # local work continues
    holder = ProjectLock("proj1", "TEST", run_id="ordinary-run").acquire()  # a live holder
    try:
        transports["TEST"].unreachable = False
        transports["TEST"].finish(run_id)
        assert main(["resume", run_id]) == EXIT_OK
        assert holder.path.is_dir()
    finally:
        holder.release()
    assert pullbacks == []
    summary = _summary(state, run_id)
    assert summary["completion_state"] == "complete"
    assert summary["verify"] == [{"path": "model.py", "sha256": digest}]


def test_untransferred_observation_uses_real_project_and_label(durable_env, monkeypatch):
    """`fleet jobs` must show concurrent untransferred jobs as what they are: the real
    project, each under its own label, never a synthetic per-job project id."""
    state = durable_env["state"]
    devices = state.parent / "remrun" / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        'address_candidates = ["test.invalid"]\n',
        'address_candidates = ["test.invalid"]\nobserve_jobs = true\n', 1,
    ), encoding="utf-8")
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    transports = _install_concurrent(monkeypatch)
    for label in ("regen 2019", "regen 2020"):
        _launch(state, ["run", "--durable", "TEST", "--label", label, "--", *LONG_JOB])
    transports["TEST"].unreachable = False
    assert main(["run", "TEST", "--label", "smoke", "--", *LONG_JOB]) == EXIT_OK

    assert [(o.project, o.command_label) for o in transports["TEST"].observations] == [
        ("proj1", command_label(LONG_JOB, label))
        for label in ("regen 2019", "regen 2020", "smoke")
    ]


def test_successful_untransferred_run_records_learned_cost(durable_env, monkeypatch):
    """Placement and admission learn job costs from completed runs. An untransferred
    run pulls nothing back, so its successful command is the whole evidence, for
    ordinary and durable runs alike; a failed command still teaches nothing."""
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    _install_fake(monkeypatch)
    write = "import pathlib; pathlib.Path('out.txt').write_text({!r})"
    ordinary = [sys.executable, "-c", write.format("ordinary")]
    durable = [sys.executable, "-c", write.format("durable")]
    failing = [sys.executable, "-c", "raise SystemExit(3)"]

    assert main(["run", "TEST", "--", *ordinary]) == EXIT_OK
    assert main(["run", "--durable", "TEST", "--", *durable]) == EXIT_OK
    assert main(["run", "TEST", "--", *failing]) == 3

    learned = load_profiles(state)["proj1"]
    assert learned[command_key(ordinary)]["TEST"]["exec_s"] > 0
    assert learned[command_key(durable)]["TEST"]["exec_s"] == 12.5  # the target's clock
    assert command_key(failing) not in learned
    assert (durable_env["remote_project"] / "out.txt").read_text() == "durable"
    assert not (durable_env["project"] / "out.txt").exists()


def test_prune_keeps_summaries_pinned_by_per_run_fences(durable_env, monkeypatch):
    """Retention must never delete the summary a per-run fence points at: resume and
    resolve-unknown record their outcome there. An unreadable fence stops pruning
    rather than being taken as absent; a resolved run is ordinary history again."""
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    _install_concurrent(monkeypatch)
    _, run_id = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])

    assert main(["clean", "--keep", "0"]) == EXIT_OK
    assert (state / "runs" / run_id / "summary.json").is_file()
    assert _run_fences(state) == {run_id}

    (fence,) = (state / "hazards" / "project").glob("*/runs/*.json")
    good = fence.read_bytes()
    fence.write_text("{corrupt", encoding="utf-8")
    assert main(["clean", "--keep", "0"]) == EXIT_INTERNAL
    assert (state / "runs" / run_id / "summary.json").is_file()
    assert fence.read_text(encoding="utf-8") == "{corrupt"
    fence.write_bytes(good)

    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert main(["clean", "--keep", "0"]) == EXIT_OK
    assert not (state / "runs" / run_id).exists()


def _age_fence(fence: Path, days: float) -> None:
    """Make ``fence`` look written ``days`` ago, as if its controller had died then."""
    record = json.loads(fence.read_text(encoding="utf-8"))
    record["created_at"] = (
        datetime.now(timezone.utc) - timedelta(days=days)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    fence.write_text(json.dumps(record), encoding="utf-8")


def _detached_durable_run(durable_env, monkeypatch, *, days: float):
    """A durable run on TEST whose controller lost it ``days`` ago; the target still has
    the job (running) and is reachable again. Returns the transports, the run id, its
    fence and the run ids of every durable status read from then on."""
    state = durable_env["state"]
    transports = _install_concurrent(monkeypatch)
    code, run_id = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    assert code == EXIT_INFRA and run_id is not None
    (fence,) = _project_fences(state)
    _age_fence(fence, days)
    fake = transports["TEST"]
    fake.unreachable = False
    status_reads: list[str] = []
    real_status = fake.durable_status

    def counted(run, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        status_reads.append(run)
        return real_status(run, *args, **kwargs)

    monkeypatch.setattr(fake, "durable_status", counted)
    return transports, run_id, fence, status_reads


def test_a_durable_run_settles_at_twice_the_age_once_its_registry_shows_no_job(
    durable_env, monkeypatch, capsys
):
    """A durable run nobody resumed settles at twice the age once its target's job
    registry, read in full, shows no such job running: settling never reads durable
    status, delivers nothing and removes nothing on the target. Afterwards resume,
    cancel and resolve-unknown report the abandonment instead of failing."""
    state = durable_env["state"]
    transports, run_id, _fence, status_reads = _detached_durable_run(
        durable_env, monkeypatch, days=14)
    fake = transports["TEST"]
    monkeypatch.setattr(fake, "query_observed_jobs",
                        lambda **_kwargs: {"status": "ok", "jobs": []})
    pullbacks = _counted_pullbacks(monkeypatch)
    capsys.readouterr()

    assert main(["run", "OTHER", "--", *LONG_JOB]) == EXIT_OK

    err = capsys.readouterr().err
    assert "stale_run_abandoned" in err and "registry shows it not running" in err
    assert _project_fences(state) == []
    assert status_reads == [] and fake.cleanup_calls == 0
    assert pullbacks == [1]  # only the new run's own pullback
    summary = _summary(state, run_id)
    assert (summary["completion_state"], summary["terminal"]) == ("abandoned", True)
    assert summary["unknown_resolution"]["end"] == "assumed after 2x"
    assert "exit_code" not in summary

    assert main(["resume", run_id]) == EXIT_OK
    assert main(["cancel", run_id]) == EXIT_OK
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    err = capsys.readouterr().err
    assert err.count("remrun: run_abandoned") == 3
    assert summary["unknown_resolution"]["resolved_at"] in err
    assert status_reads == [] and fake.cleanup_calls == 0 and pullbacks == [1]


@pytest.mark.parametrize(("days", "abandoned"), [(13.9, False), (14, True)])
def test_an_expired_durable_run_waits_twice_as_long_and_resume_is_the_way_sooner(
    durable_env, monkeypatch, capsys, days, abandoned
):
    """Past the configured age but short of twice it, a durable run keeps its fence and
    the refusal points at `remrun resume`, which delivers its result; at twice the age it
    settles, whatever the target would have said."""
    state = durable_env["state"]
    transports, run_id, fence, status_reads = _detached_durable_run(
        durable_env, monkeypatch, days=days)
    capsys.readouterr()

    code = main(["run", "OTHER", "--", *LONG_JOB])

    err = capsys.readouterr().err
    if abandoned:
        assert code == EXIT_OK and "stale_run_abandoned" in err
        assert _project_fences(state) == []
        assert _summary(state, run_id)["completion_state"] == "abandoned"
    else:
        assert code == EXIT_INTERNAL and "stale_run" not in err
        assert f"remrun resume {run_id}" in err
        assert _project_fences(state) == [fence]
    assert status_reads == [] and transports["TEST"].cleanup_calls == 0


def test_a_durable_fence_expires_exactly_at_twice_the_configured_age(
    durable_env, monkeypatch
):
    _transports, run_id, fence, _reads = _detached_durable_run(durable_env, monkeypatch, days=0)
    record = json.loads(fence.read_text(encoding="utf-8"))
    created = datetime.strptime(record["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc
    )

    def abandon(after: timedelta):  # noqa: ANN202
        return cli._settle_fence(
            record, per_run=False, reporter=Reporter(), now=created + after
        )

    assert abandon(timedelta(days=14) - timedelta(seconds=1)) is None
    assert _project_fences(durable_env["state"]) == [fence]
    assert abandon(timedelta(days=14))["run_id"] == run_id
    assert _project_fences(durable_env["state"]) == []


def test_the_prune_after_a_run_never_contacts_a_target(
    durable_env, monkeypatch, capsys
):
    """The prune after a run needs no other device to settle a run that is not durable on
    a target that does not observe its jobs: its controller is provably gone. A durable
    run needs its target's job registry, so the prune leaves it to `clean` or to a run
    its fence refuses; neither the target's durable status nor its registry is read."""
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    transports = _install_concurrent(monkeypatch)
    _, durable_run = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    (durable_fence,) = (state / "hazards" / "project").glob("*/runs/*.json")
    _age_fence(durable_fence, 30)
    plain = "20260101T000000Z-TEST-proj1-aaaaaa"
    state_module.write_unknown_completion_hazard(
        "proj1", "TEST", plain, per_run=True,
        created_at=(datetime.now(timezone.utc) - timedelta(days=10)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"),
    )
    fake = transports["TEST"]
    fake.unreachable = True  # any contact would fail
    contacts: list[str] = []
    monkeypatch.setattr(fake, "durable_status",
                        lambda run, *_a, **_k: contacts.append(run) or {})
    monkeypatch.setattr(fake, "query_observed_jobs",
                        lambda **_k: contacts.append("registry") or {})
    _set_transfer_mode(durable_env, "safe")
    capsys.readouterr()

    # Neither fence names OTHER, so only the prune that follows this run sees them.
    assert main(["run", "OTHER", "--", *LONG_JOB]) == EXIT_OK

    assert contacts == []
    assert _run_fences(state) == {durable_run}
    assert f"stale_run_abandoned run_id={plain}" in capsys.readouterr().err
    assert _summary(state, plain)["unknown_resolution"]["end"] == "controller gone"
    assert fake.cleanup_calls == 0


def _expired_untransferred_durable_run(durable_env, monkeypatch, *, days: float):
    state = durable_env["state"]
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    transports = _install_concurrent(monkeypatch)
    _, run_id = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    (fence,) = (state / "hazards" / "project").glob("*/runs/*.json")
    _age_fence(fence, days)
    transports["TEST"].unreachable = False
    return transports["TEST"], run_id, fence


def test_renaming_the_controller_never_hides_a_running_durable_job(
    durable_env, monkeypatch, capsys
):
    """A durable job registers under the controller label its durable record saves.
    Settling compares the registry's row with that saved label, so a controller renamed
    since still sees its job running and keeps the fence."""
    import remrun.job_observation as job_observation

    fake, run_id, fence = _expired_untransferred_durable_run(durable_env, monkeypatch, days=30)
    saved = json.loads((durable_env["state"] / "runs" / run_id / "durable.json").read_text(
        encoding="utf-8"))["controller"]
    devices = durable_env["state"].parent / "remrun" / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.TEST]\n", "[devices.TEST]\nobserve_jobs = true\n"), encoding="utf-8")
    row = {"job_id": run_id, "project": "proj1", "target": "TEST", "state": "RUNNING",
           "source_controller": saved, "phase": "command"}
    monkeypatch.setattr(fake, "query_observed_jobs",
                        lambda **_kwargs: {"status": "ok", "jobs": [row]})
    monkeypatch.setattr(job_observation.platform, "node", lambda: "renamed-box")
    assert cli.controller_label() != saved
    fence_bytes = fence.read_bytes()

    assert main(["clean"]) == EXIT_OK

    assert fence.read_bytes() == fence_bytes
    assert "job registry shows its command running" in capsys.readouterr().err


def test_cancel_refuses_while_a_settle_holds_the_run_and_stops_nothing(
    durable_env, monkeypatch, capsys
):
    """A process settling a run holds its locks but never finalizes it. A `cancel` that
    starts meanwhile must not take it for the controller that will finalize the run,
    stop the job and report a hand-off: that would leave the fence and the outputs
    behind. It waits for the settle (here not at all), is refused, stops nothing, and
    can be tried again."""
    fake, run_id, _fence = _expired_untransferred_durable_run(durable_env, monkeypatch, days=30)
    monkeypatch.setattr(cli, "DURABLE_CANCEL_PENDING_SECONDS", 0.0)
    cancelled: list[int] = []
    real_check = cli._registry_answer

    def cancel_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        if not cancelled:
            cancelled.append(main(["cancel", run_id]))
        return real_check(*args, **kwargs)

    monkeypatch.setattr(cli, "_registry_answer", cancel_meanwhile)
    capsys.readouterr()

    assert main(["clean"]) == EXIT_OK

    err = capsys.readouterr().err
    assert cancelled == [EXIT_INFRA] and "cancel_refused" in err and "a settle" in err
    assert "cancel_handed_off" not in err and fake.cancel_calls == []


def _clock_ahead(monkeypatch, days: float) -> None:  # noqa: ANN001
    """Make remrun's clock read ``days`` later than now."""
    class Later(datetime):
        @classmethod
        def now(cls, tz=None):  # noqa: ANN001, ANN206
            return datetime.now(tz) + timedelta(days=days)

    monkeypatch.setattr(cli, "datetime", Later)


def _registered_row(durable_env, run_id: str) -> dict:
    """The RUNNING row a durable launch registers on its target for ``run_id``."""
    record = json.loads((durable_env["state"] / "runs" / run_id / "durable.json").read_text(
        encoding="utf-8"))
    return {"job_id": run_id, "project": "proj1", "target": "TEST", "state": "RUNNING",
            "source_controller": record["controller"], "phase": "command"}


@pytest.mark.parametrize("registry", ["failing for now", "observe_jobs off"])
def test_a_durable_job_still_running_keeps_its_fence_past_twice_the_age(
    durable_env, monkeypatch, capsys, registry
):
    """A durable run that detached normally, 15 days on, while its target still runs the
    job. Its launch registered the job whether or not the target observes runs, so the
    registry is asked either way, and a registry that cannot be read for now proves
    nothing: the fence stays, and the next ordinary run of the project is still kept
    out of the checkout the job is working in."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    (fence,) = _project_fences(durable_env["state"])
    row = _registered_row(durable_env, run_id)
    if registry == "failing for now":
        devices = durable_env["state"].parent / "remrun" / "config" / "devices.toml"
        devices.write_text(devices.read_text(encoding="utf-8").replace(
            "[devices.TEST]\n", "[devices.TEST]\nobserve_jobs = true\n"), encoding="utf-8")

        def unreadable(**_kwargs):  # noqa: ANN003, ANN202
            raise TransportError("injected connection loss during observer query")

        monkeypatch.setattr(fake, "query_observed_jobs", unreadable)
    else:
        monkeypatch.setattr(fake, "query_observed_jobs",
                            lambda **_kwargs: {"status": "ok", "jobs": [row]})
    _clock_ahead(monkeypatch, 15)
    fence_bytes = fence.read_bytes()

    assert main(["clean"]) == EXIT_OK
    assert main(["run", "TEST", "--", *LONG_JOB]) == EXIT_INTERNAL

    assert fence.read_bytes() == fence_bytes
    assert "stale_run_abandoned" not in capsys.readouterr().err


@pytest.mark.parametrize(("days", "registry", "end"), [
    (29, "unreadable", "assumed after 4x, registry unavailable"),
    (15, "read, no such job", "assumed after 2x"),
])
def test_a_durable_run_settles_at_4x_if_its_registry_stays_unreadable(
    durable_env, monkeypatch, capsys, days, registry, end
):
    """A target that never answers must not keep a run fenced forever: past four times
    the age the run settles, its end recorded as assumed with the registry unavailable.
    A registry read in full with no row for the job still settles it at twice the age."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    if registry == "unreadable":
        def unreadable(**_kwargs):  # noqa: ANN003, ANN202
            raise TransportError("injected: target gone")

        monkeypatch.setattr(fake, "query_observed_jobs", unreadable)
    else:
        monkeypatch.setattr(fake, "query_observed_jobs",
                            lambda **_kwargs: {"status": "ok", "jobs": []})
    _clock_ahead(monkeypatch, days)

    assert main(["clean"]) == EXIT_OK

    assert _project_fences(durable_env["state"]) == []
    assert _summary(durable_env["state"], run_id)["unknown_resolution"]["end"] == end


def test_settling_owns_the_run_so_a_recovery_cannot_start_meanwhile(
    durable_env, monkeypatch, capsys
):
    """Settling takes the run's lock before it decides, so a `resume` that starts while
    it is deciding cannot take the run and finalize it too."""
    fake, run_id, fence = _expired_untransferred_durable_run(durable_env, monkeypatch, days=14)
    resumed: list[bool] = []
    real_check = cli._registry_answer

    def resume_starts_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        if not resumed:
            try:
                ProjectLock(f"proj1 untransferred run {run_id}", "TEST",
                            run_id=run_id).acquire()
            except LockError:
                resumed.append(False)
            else:
                resumed.append(True)
        return real_check(*args, **kwargs)

    monkeypatch.setattr(cli, "_registry_answer", resume_starts_meanwhile)

    assert main(["clean"]) == EXIT_OK

    assert resumed == [False]
    assert not fence.exists() and fake.cleanup_calls == 0


def test_resume_finalizing_a_checkpoint_keeps_a_concurrent_settle_out(
    durable_env, monkeypatch, capsys
):
    """`resume` finishing a finalization checkpoint owns the run while it does; a
    settle that starts then keeps its hands off instead of abandoning the run under it."""
    state = durable_env["state"]
    transports = _install_concurrent(monkeypatch)
    _, run_id = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    (fence,) = _project_fences(state)
    _age_fence(fence, 14)
    fake = transports["TEST"]
    fake.unreachable = False
    fake.finish(run_id)
    summary_path = state / "runs" / run_id / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary.update(completion_state="finalization_complete", terminal=False, exit_code=0,
                   command_exit_code=0, command_started=True)
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    real_read = cli.read_unknown_completion_hazard
    settled: list[str] = []

    def settle_starts_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        if not settled:
            settled.append("started")
            main(["clean"])
        return real_read(*args, **kwargs)

    monkeypatch.setattr(cli, "read_unknown_completion_hazard", settle_starts_meanwhile)
    capsys.readouterr()

    assert main(["resume", run_id]) == EXIT_OK

    assert settled == ["started"]
    err = capsys.readouterr().err
    assert "stale_run_abandoned" not in err
    assert _summary(state, run_id)["completion_state"] == "complete"
    assert fake.cleanup_calls == 1


def test_a_dry_run_clean_contacts_no_target(durable_env, monkeypatch, capsys):
    """`clean --dry-run` changes nothing anywhere and contacts no target: helpers are
    installed and state roots made by the calls themselves. An expired durable run,
    which only its target's job registry can let settle, is listed as needing that
    live check."""
    fake, run_id, fence = _expired_untransferred_durable_run(durable_env, monkeypatch, days=30)
    status_reads: list[str] = []
    monkeypatch.setattr(fake, "durable_status",
                        lambda run, *_a, **_k: status_reads.append(run) or {})
    fence_bytes = fence.read_bytes()

    assert main(["clean", "--dry-run"]) == EXIT_OK

    assert status_reads == []
    assert f"stale_run_needs_live_check run_id={run_id}" in capsys.readouterr().err
    assert fence.read_bytes() == fence_bytes


def test_resumes_already_complete_branch_owns_the_run(durable_env, monkeypatch, capsys):
    """A run already finalized can still hold its fence (a commit run's kept lease, say).
    `resume` of it owns the run before it rewrites the summary, so a concurrent settle
    cannot abandon the run only to have that abandonment overwritten."""
    state = durable_env["state"]
    transports = _install_concurrent(monkeypatch)
    _, run_id = _launch(state, ["run", "--durable", "TEST", "--", *LONG_JOB])
    (fence,) = _project_fences(state)
    _age_fence(fence, 14)
    fake = transports["TEST"]
    fake.unreachable = False
    fake.finish(run_id)
    summary_path = state / "runs" / run_id / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary.update(completion_state="complete", terminal=True, exit_code=0)
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    real_cleanup = fake.durable_cleanup
    settled: list[str] = []

    def settle_meanwhile(run, token, **kwargs):  # noqa: ANN001, ANN003
        if not settled:
            settled.append("started")
            main(["clean"])
        return real_cleanup(run, token, **kwargs)

    monkeypatch.setattr(fake, "durable_cleanup", settle_meanwhile)
    capsys.readouterr()

    assert main(["resume", run_id]) == EXIT_OK

    assert settled == ["started"]
    after = json.loads(summary_path.read_text(encoding="utf-8"))
    abandoned = after.get("completion_state") == "abandoned"
    assert abandoned or fence.exists(), "the abandonment was lost while its fence went"


def test_a_job_seen_running_keeps_everything_its_grant_included(
    durable_env, monkeypatch, capsys
):
    """A job its target's registry positively shows running keeps its fence and its
    admission grant at any age; once the row is gone, the run settles."""
    devices = durable_env["state"].parent / "remrun" / "config" / "devices.toml"
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.TEST]\n", "[devices.TEST]\nobserve_jobs = true\n"), encoding="utf-8")
    transports = _install_concurrent(monkeypatch)
    durable_env["remote_project"].mkdir()
    held = "20260101T000000Z-TEST-proj1-aaaaaa"
    state_module.write_unknown_completion_hazard(
        "proj1", "TEST", held, per_run=True,
        created_at=(datetime.now(timezone.utc) - timedelta(days=20)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"))
    summary = durable_env["state"] / "runs" / held / "summary.json"
    summary.parent.mkdir(parents=True)
    summary.write_text(json.dumps({"run_id": held, "plan": {
        "project": {"project_id": "proj1"}, "target": {"name": "TEST"},
        "admission": {"request_id": "req-held", "coordinator": None}}}))
    releases: list[str] = []
    import remrun.admission as admission_module

    class Ledger:
        def __init__(self, config, coordinator) -> None:  # noqa: ANN001
            del config, coordinator

        def status(self, request_id: str) -> dict:
            return {"request_id": request_id, "state": "granted", "device": "TEST",
                    "root_project": "proj1"}

        def release(self, request_id: str) -> dict:
            releases.append(request_id)
            return {"state": "released"}

    monkeypatch.setattr(admission_module, "AdmissionClient", Ledger)
    rows = [{"job_id": held, "project": "proj1", "target": "TEST", "state": "RUNNING",
             "source_controller": cli.controller_label(), "phase": "command"}]
    fake = transports.setdefault("TEST", cli.make_transport(cli.load_config().devices["TEST"]))
    monkeypatch.setattr(fake, "query_observed_jobs",
                        lambda **_kwargs: {"status": "ok", "jobs": list(rows)})
    capsys.readouterr()

    assert main(["clean"]) == EXIT_OK
    assert releases == []
    assert _run_fences(durable_env["state"]) == {held}
    assert "registry shows its command" in capsys.readouterr().err

    rows.clear()
    assert main(["clean"]) == EXIT_OK
    assert _run_fences(durable_env["state"]) == set()
    assert releases == ["req-held"]


def _helper_call(helper: Path, *args: str, input_bytes: bytes | None = None):
    return subprocess.run(
        [sys.executable, "-S", str(helper), *args],
        input=input_bytes,
        capture_output=True,
        check=False,
        timeout=10,
    )


def _target_spec(root: Path, run_id: str, token: str, *, output_bytes: int = 32):
    digest = hashlib.sha256(run_id.encode()).hexdigest()
    ready = root / "durable-runs" / run_id / "observer-ready.json"
    script = (
        "import json,pathlib,sys,time; "
        "p=pathlib.Path(sys.argv[1]); "
        "p.write_text(json.dumps({'schema':1,'job_id':sys.argv[2],"
        "'command_sha256':sys.argv[3]})); "
        "print('X'*int(sys.argv[4])); print('stderr-line',file=sys.stderr); "
        "time.sleep(.15); raise SystemExit(9)"
    )
    return {
        "schema": 1,
        "run_id": run_id,
        "resume_token": token,
        "controller": "controller-a",
        "project_id": "project-a",
        "target": "target-a",
        "command_sha256": digest,
        "argv": [sys.executable, "-c", script, str(ready), run_id, digest, str(output_bytes)],
        "ready_path": str(ready),
        "max_log_bytes": 96,
        "created_at": "2026-08-03T18:00:00Z",
    }


@pytest.mark.skipif(os.name != "posix", reason="POSIX observer ordering gate")
def test_observer_ready_record_exists_before_user_code(tmp_path: Path):
    observer = Path(cli.__file__).with_name("_job_observer.py")
    root = tmp_path / "observer-state"
    ready = root / "durable-runs" / "run-ready" / "observer-ready.json"
    observed = JobObservation.for_command(
        job_id="run-ready", project="project", target="target", phase="command",
        command=[sys.executable, "-c", "user"], source_controller="controller",
    )
    user = (
        "import pathlib,sys; "
        "p=pathlib.Path(sys.argv[1]); "
        "assert p.exists(); pathlib.Path(sys.argv[2]).write_text('started-after-ready')"
    )
    marker_path = tmp_path / "user-started.txt"
    proc = subprocess.run(
        [
            sys.executable, "-S", str(observer), "run", "--state-root", str(root),
            "--metadata-b64", observed.encoded(), "--ready-file", str(ready), "--",
            sys.executable, "-c", user, str(ready), str(marker_path),
        ],
        capture_output=True, check=False, timeout=10,
    )
    assert proc.returncode == 0, proc.stderr.decode()
    assert marker_path.read_text() == "started-after-ready"
    payload = json.loads(ready.read_text())
    assert payload["job_id"] == "run-ready"
    assert payload["command_sha256"] == observed.command_sha256


def test_target_supervisor_ack_order_no_duplicate_exact_result_and_bounded_cleanup(tmp_path: Path):
    helper = Path(cli.__file__).with_name("_durable_runner.py")
    root = tmp_path / "target-state"
    spec = _target_spec(root, "run-a", "secret-token", output_bytes=1000)
    raw = json.dumps(spec, separators=(",", ":")).encode()
    launch = _helper_call(helper, "launch", "--state-root", str(root), input_bytes=raw)
    assert launch.returncode == 0, launch.stderr.decode()
    launched = json.loads(launch.stdout)
    assert launched["acknowledged"] is True
    assert launched["state"] in {"running", "complete"}

    # Reissuing the exact launch adopts state and must not execute user code again.
    duplicate = _helper_call(helper, "launch", "--state-root", str(root), input_bytes=raw)
    assert duplicate.returncode == 0
    deadline = time.monotonic() + 5
    result = None
    while time.monotonic() < deadline:
        probe = _helper_call(
            helper, "status", "--state-root", str(root), "--run-id", "run-a",
            "--resume-token", "secret-token", "--include-logs",
        )
        if probe.returncode == 0:
            result = json.loads(probe.stdout)
            break
        time.sleep(0.05)
    assert result is not None
    status = result["status"]
    assert status["state"] == "complete"
    assert status["wrapper_exit_code"] == 9
    assert status["stdout_truncated"] is True
    stdout = base64.b64decode(result["stdout_b64"])
    stderr = base64.b64decode(result["stderr_b64"])
    assert len(stdout) <= 96
    # The helper writes this through Python's text stream, so the line terminator is
    # the target platform's (CRLF on Windows). Compare the semantic line: the runner's
    # contract is that it returns the child's bytes unaltered, not that it rewrites
    # them to LF. Asserting a literal \n here tests the platform, not the runner.
    assert stderr.decode().splitlines() == ["stderr-line"]

    wrong = _helper_call(
        helper, "status", "--state-root", str(root), "--run-id", "run-a",
        "--resume-token", "wrong-token",
    )
    assert wrong.returncode == 2
    cleanup = _helper_call(
        helper, "cleanup", "--state-root", str(root), "--run-id", "run-a",
        "--resume-token", "secret-token",
    )
    assert cleanup.returncode == 0
    assert not (root / "durable-runs" / "run-a").exists()


def test_status_cannot_replace_terminal_write_after_its_fresh_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "target-state"
    run_id = "run-terminal-race"
    token = "secret-token"
    rdir = root / "durable-runs" / run_id
    ready = rdir / "observer-ready.json"
    gate = rdir / "start-gate.json"
    started = rdir / "started.json"
    release = tmp_path / "release-command"
    ledger = tmp_path / "resource-ledger.json"
    operations = tmp_path / "resource-operations.log"
    resource_runner = tmp_path / "resource-runner.py"
    request_sha = hashlib.sha256(b"terminal-status-race").hexdigest()
    receipt = {
        "allocation_id": run_id,
        "operation_id": run_id,
        "request_sha256": request_sha,
        "fence": 1,
        "policy_generation": 0,
        "policy_digest": "0" * 64,
        "state": "RESERVED",
        "command_start_state": "NO",
    }
    ledger.write_text(json.dumps(receipt), encoding="utf-8")
    resource_runner.write_text(
        """from __future__ import annotations
import json
import sys
from pathlib import Path

request = json.loads(sys.stdin.buffer.read().decode("utf-8"))
ledger = Path(sys.argv[2]) / "resource-ledger.json"
operations = Path(sys.argv[2]) / "resource-operations.log"
receipt = json.loads(ledger.read_text(encoding="utf-8"))
operation = request["operation"]
with operations.open("a", encoding="utf-8") as handle:
    handle.write(operation + "\\n")
if operation == "claim":
    receipt.update(state="CLAIMED", command_start_state="NO")
elif operation == "start":
    receipt["command_start_state"] = request["values"]["state"]
elif operation == "exec_confirm":
    receipt["command_start_state"] = "YES"
elif operation == "finish":
    receipt.update(state="RELEASED", terminal_reason="explicit_finish")
ledger.write_text(json.dumps(receipt), encoding="utf-8")
sys.stdout.write(json.dumps({"ok": True, "receipt": receipt}))
""",
        encoding="utf-8",
    )
    command = [
        sys.executable,
        "-S",
        "-c",
        (
            "import sys,time\n"
            "from pathlib import Path\n"
            "path=Path(sys.argv[1])\n"
            "while not path.exists(): time.sleep(0.01)\n"
        ),
        str(release),
    ]
    observation = JobObservation.for_command(
        job_id=run_id,
        project="@fleet",
        source_controller="controller-a",
        target="TARGET",
        phase="fleet-worker",
        command=command,
    )
    spec = {
        "schema": 1,
        "run_id": run_id,
        "resume_token": token,
        "controller": "controller-a",
        "project_id": "@fleet",
        "target": "TARGET",
        "command_sha256": observation.command_sha256,
        "argv": [
            sys.executable,
            "-S",
            str(Path(cli.__file__).with_name("_job_observer.py")),
            "run",
            "--state-root", str(root),
            "--metadata-b64", observation.encoded(),
            "--ready-file", str(ready),
            "--start-gate-file", str(gate),
            "--started-file", str(started),
            "--",
            *command,
        ],
        "ready_path": str(ready),
        "max_log_bytes": 1024 * 1024,
        "created_at": "2026-08-26T00:00:00Z",
        "acceptance": {
            "schema": 1,
            "runner_path": str(resource_runner),
            "state_root": str(tmp_path),
            "operation_id": run_id,
            "request_sha256": request_sha,
            "reservation": {
                "allocation_id": run_id,
                "fence": 1,
                "policy_generation": 0,
                "policy_digest": "0" * 64,
            },
            "start_gate_path": str(gate),
            "started_path": str(started),
        },
    }
    launched = durable_runner._launch(
        root, json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()
    )
    assert launched["state"] == "running"
    assert launched["command_started"] is True

    def finish_after_supervisor_commits(
        _acceptance: dict[str, object], _token: str,
        operation: str, _values: dict[str, object],
    ) -> dict[str, object]:
        assert operation == "finish"
        release.write_text("go", encoding="utf-8")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            terminal = json.loads((rdir / "status.json").read_text(encoding="utf-8"))
            if terminal.get("state") == "complete":
                return json.loads(ledger.read_text(encoding="utf-8"))
            time.sleep(0.01)
        pytest.fail("real supervisor did not commit its terminal status")

    # Force the real status path into its absent-supervisor recovery branch, then
    # arrange for the real detached supervisor to commit complete after the
    # branch's authenticated re-read but before its attempted failed write.
    monkeypatch.setattr(durable_runner, "_pid_alive", lambda _pid: False)
    monkeypatch.setattr(durable_runner, "_resource_transition", finish_after_supervisor_commits)

    observed = durable_runner._status(root, run_id, token, False)

    assert observed["state"] == "complete"
    assert observed["wrapper_exit_code"] == 0
    assert json.loads((rdir / "status.json").read_text(encoding="utf-8"))["state"] == "complete"
    assert operations.read_text(encoding="utf-8").splitlines()[-1] == "finish"


def test_target_corrupt_or_missing_state_fails_closed(tmp_path: Path):
    helper = Path(cli.__file__).with_name("_durable_runner.py")
    root = tmp_path / "target-state"
    missing = _helper_call(
        helper, "status", "--state-root", str(root), "--run-id", "missing",
        "--resume-token", "token",
    )
    assert missing.returncode == 2

    spec = _target_spec(root, "run-b", "token-b")
    launch = _helper_call(
        helper, "launch", "--state-root", str(root),
        input_bytes=json.dumps(spec, separators=(",", ":")).encode(),
    )
    assert launch.returncode == 0
    # Launch acknowledgement intentionally precedes detached completion. Wait
    # until the supervisor has made its final legitimate write before corrupting
    # the durable record; otherwise the test races that write and may observe a
    # newly valid status instead of the injected corruption.
    status_path = root / "durable-runs" / "run-b" / "status.json"
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            settled_status = json.loads(status_path.read_text(encoding="utf-8"))
            if settled_status.get("state") == "complete":
                break
        except (FileNotFoundError, json.JSONDecodeError):
            pass
        time.sleep(0.05)
    else:
        pytest.fail("durable supervisor did not reach terminal state")
    status_path.write_text("{corrupt", encoding="utf-8")
    corrupt = _helper_call(
        helper, "status", "--state-root", str(root), "--run-id", "run-b",
        "--resume-token", "token-b",
    )
    assert corrupt.returncode == 2


def test_bounded_spool_preserves_control_tail(tmp_path: Path):
    path = tmp_path / "stderr.log"
    writer = _BoundedWriter(path, 96)
    writer.write(b"H" * 1000)
    writer.write(b"TAIL-CONTROL-RECORD")
    writer.close()
    data = path.read_bytes()
    assert len(data) <= 96
    assert data.startswith(b"H")
    assert TRUNCATION_MARKER in data
    assert data.endswith(b"TAIL-CONTROL-RECORD")


def test_boot_marker_is_stable_across_immediate_status_samples():
    samples = {_boot_marker() for _ in range(20)}
    assert len(samples) == 1
    if sys.platform == "darwin":
        assert next(iter(samples)).startswith("darwin:")


def test_windows_supervisor_breaks_away_from_the_source_ssh_job(monkeypatch):
    monkeypatch.setattr(durable_runner.os, "name", "nt")
    flags = durable_runner._detached_flags()["creationflags"]
    assert flags & getattr(subprocess, "CREATE_BREAKAWAY_FROM_JOB", 0x01000000)


def test_resume_lock_adopts_only_the_exact_dead_durable_run(
    tmp_path: Path, monkeypatch
):
    original = ProjectLock(
        "project", "TARGET", state_root=tmp_path, run_id="run-a"
    ).acquire()
    # Resume runs only while the durable run's completion fence stands; that fence
    # keeps any other run from reclaiming the dead holder's lock.
    state_module.write_unknown_completion_hazard("project", "TARGET", "run-a", tmp_path)
    monkeypatch.setattr(state_module, "pid_liveness", lambda _pid: False)

    with pytest.raises(LockError):
        ProjectLock(
            "project", "TARGET", state_root=tmp_path,
            run_id="run-b", adopt_dead_run=True,
        ).acquire()

    adopted = ProjectLock(
        "project", "TARGET", state_root=tmp_path,
        run_id="run-a", adopt_dead_run=True,
    ).acquire()
    info = json.loads((adopted.path / "info.json").read_text(encoding="utf-8"))
    assert info["run_id"] == "run-a"
    adopted.release()
    # The original holder represents the killed process; never release it after adoption.
    del original


def test_durable_helper_integrity_check_is_cached_per_transport(
    tmp_path: Path, monkeypatch
):
    transport = SSHPosixTransport(_posix_device(tmp_path))
    calls: list[tuple[Path, str]] = []
    monkeypatch.setattr(
        transport,
        "_ensure_remote_helper_exact",
        lambda source, target: calls.append((source, target)),
    )
    assert transport._ensure_durable_runner() == transport._ensure_durable_runner()
    assert len(calls) == 1


def _posix_device(tmp_path: Path, *, guarded: bool = False) -> Device:
    raw_guard = None
    if guarded:
        raw_guard = {
            "schema": 3,
            "command_limit_fraction": 0.5,
            "host_reserve_fraction": 0.1,
        }
    return Device(
        name="POSIX", enabled=True, role="runner", kind="ssh-posix", os="posix",
        address_candidates=["host"], project_root="/projects", state_root=str(tmp_path),
        cache_root=str(tmp_path / "cache"), memory_guard=raw_guard,
    )


def test_posix_transport_forwards_guard_and_observer_before_user(tmp_path: Path, monkeypatch):
    transport = SSHPosixTransport(_posix_device(tmp_path, guarded=True))
    reservation = MemoryReservation(
        lease_id="lease", lease_token="lease-token", state_root=str(tmp_path),
        allowance_bytes=100, control_overhead_bytes=10, capacity_bytes=110,
        max_command_bytes=100, min_available_bytes=20, host_total_bytes=1000,
        safe_concurrency=1, expires_at=time.time() + 60,
        allowance_basis="unprofiled_available_backed",
    )
    admitted = MemoryAdmissionResult(
        "admitted", "ok", "renewed", {"schema": 1}, reservation
    )
    captured: dict[str, object] = {}
    monkeypatch.setattr(transport, "_ensure_job_observer", lambda: (str(tmp_path), "/observer.py"))
    monkeypatch.setattr(transport, "_ensure_durable_runner", lambda: (str(tmp_path), "/durable.py"))
    monkeypatch.setattr(transport, "_ensure_memory_guard_helper", lambda: "/guard.py")
    monkeypatch.setattr(transport, "renew_memory_guard", lambda value: admitted)

    def control(operation, **kwargs):  # noqa: ANN001
        captured.update(json.loads(kwargs["input_bytes"]))
        return {
            "schema": 1, "run_id": "run", "project_id": "project", "target": "POSIX",
            "controller": "controller", "command_sha256": observation.command_sha256,
            "state": "running", "acknowledged": True, "command_started": True,
        }

    monkeypatch.setattr(transport, "_durable_control", control)
    observation = JobObservation.for_command(
        job_id="run", project="project", target="POSIX", phase="command",
        command=["python", "job.py"], source_controller="controller",
    )
    _status, execution = transport.launch_durable(
        ["python", "job.py"], "/projects/project", run_id="run",
        resume_token="resume-token", observation=observation, controller="controller",
        project_id="project", max_log_bytes=1024, created_at="now",
        memory_reservation=reservation,
    )
    argv = captured["argv"]
    assert isinstance(argv, list)
    assert "/guard.py" in argv
    assert "/observer.py" in argv
    assert argv.index("/guard.py") < argv.index("/observer.py")
    assert "--ready-file" in argv
    assert execution["memory_reservation"]["lease_token"] == "lease-token"
    assert execution["memory_reservation"]["allowance_basis"] == (
        "unprofiled_available_backed"
    )


def test_windows_transport_builds_noninteractive_observed_durable_spec(tmp_path: Path, monkeypatch):
    device = Device(
        name="WIN", enabled=True, role="runner", kind="ssh-powershell", os="windows",
        address_candidates=["win"], project_root=r"C:\\projects", state_root=r"C:\\state",
        cache_root=r"C:\\cache", remote_python="python", shell="powershell",
    )
    transport = SSHPowerShellTransport(device)
    captured: dict[str, object] = {}
    monkeypatch.setattr(transport, "_ps_exe", lambda: "pwsh")
    monkeypatch.setattr(transport, "validate_command_context", lambda *a, **k: None)
    monkeypatch.setattr(transport, "_ensure_job_observer", lambda: (r"C:\\state", r"C:\\observer.py"))
    monkeypatch.setattr(transport, "_ensure_durable_runner", lambda: (r"C:\\state", r"C:\\durable.py"))
    monkeypatch.setattr(transport, "_ensure_remote_helper_exact", lambda source, target: None)

    def control(operation, **kwargs):  # noqa: ANN001
        captured.update(json.loads(kwargs["input_bytes"]))
        return {
            "schema": 1, "run_id": "run", "project_id": "project", "target": "WIN",
            "controller": "controller", "command_sha256": observation.command_sha256,
            "state": "running", "acknowledged": True, "command_started": True,
        }

    monkeypatch.setattr(transport, "_durable_control", control)
    observation = JobObservation.for_command(
        job_id="run", project="project", target="WIN", phase="command",
        command=["python", "job.py"], source_controller="controller",
    )
    transport.launch_durable(
        ["python", "job.py"], r"C:\\projects\\project", run_id="run",
        resume_token="resume", observation=observation, controller="controller",
        project_id="project", max_log_bytes=1024, created_at="now",
        telemetry=True,
    )
    argv = captured["argv"]
    assert isinstance(argv, list)
    assert r"C:\\observer.py" in argv
    assert r"C:\\state\helpers\remrun_win_telemetry_v1.py" in argv
    assert "--allow-observed-breakaway" in argv
    assert "--telemetry" in argv
    assert "--ready-file" in argv
    assert "-NonInteractive" in argv
    assert "-EncodedCommand" in argv


# --- remrun cancel -------------------------------------------------------------


def _detached_run(durable_env, monkeypatch):  # noqa: ANN001
    """A durable run that is still running on the target after its controller left."""
    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print(1)"]) == EXIT_INFRA
    fake = holder["transport"]
    fake.unreachable = False
    return fake, _only_run_id(durable_env["state"])


def _count_pullbacks(monkeypatch) -> list[int]:  # noqa: ANN001
    counter = [0]
    real = cli.postrun_pullback

    def counted(*args, **kwargs):  # noqa: ANN002, ANN003
        counter[0] += 1
        return real(*args, **kwargs)

    monkeypatch.setattr(cli, "postrun_pullback", counted)
    return counter


_IDENTITY = ("job_id", "project", "source_controller", "target", "phase", "command_sha256")


def test_cancel_stops_the_exact_registered_job_then_finalizes_like_resume(
    durable_env, monkeypatch, capsys
):
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    rdir = durable_env["state"] / "runs" / run_id

    assert main(["cancel", run_id]) == 137

    (observation, _cwd), = fake.cancel_calls
    registered = fake.observation_seen
    assert registered is not None
    assert [getattr(observation, key) for key in _IDENTITY] == [
        getattr(registered, key) for key in _IDENTITY
    ]
    # Outputs come back as for any nonzero exit, and the fence is cleared only by
    # the ordinary finalization.
    assert pullbacks[0] == 1
    assert (durable_env["project"] / "partial.txt").read_text() == "partial"
    summary = json.loads((rdir / "summary.json").read_text())
    assert (summary["completion_state"], summary["terminal"], summary["exit_code"]) == (
        "complete", True, 137,
    )
    assert summary["cancel"]["owned_job_cancelled"] is True
    record = json.loads((rdir / "durable.json").read_text())
    assert record["cancel"]["owned_job_cancelled"] is True
    assert cli.read_unknown_completion_hazard("proj1") is None
    assert (fake.launch_calls, fake.cleanup_calls) == (1, 1)
    assert "cancel_requested" in capsys.readouterr().err

    # Repeating either verb neither signals again nor pulls outputs twice.
    assert main(["cancel", run_id]) == 137
    assert main(["resume", run_id]) == 137
    assert len(fake.cancel_calls) == 1
    assert pullbacks[0] == 1


def test_cancel_that_cannot_prove_ownership_leaves_completion_unknown(
    durable_env, monkeypatch, capsys
):
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    fake.cancel_mode = "refuse"
    capsys.readouterr()

    assert main(["cancel", run_id]) == EXIT_INFRA

    err = capsys.readouterr().err
    assert "completion_unknown" in err
    assert f"remrun resume {run_id}" in err
    assert fake.status is not None and fake.status["state"] == "running"
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["completion_state"] == "detached"
    assert summary["cancel"]["owned_job_cancelled"] is False
    assert "no registered job" in summary["cancel"]["detail"]
    hazard = cli.read_unknown_completion_hazard("proj1")
    assert hazard is not None and hazard["run_id"] == run_id
    assert (pullbacks[0], fake.cleanup_calls) == (0, 0)
    # The completion fence still blocks a new run in this project.
    assert main(["run", "TEST", "--", sys.executable, "-c", "print('next')"]) == EXIT_INTERNAL
    assert fake.exec_calls == 0


def test_cancel_never_signals_a_run_that_is_still_starting(durable_env, monkeypatch, capsys):
    fake, run_id = _detached_run(durable_env, monkeypatch)
    assert fake.status is not None
    fake.status.update(state="pending", acknowledged=False)
    capsys.readouterr()

    assert main(["cancel", run_id]) == EXIT_INFRA

    assert fake.cancel_calls == []
    assert "cancel_refused" in capsys.readouterr().err
    hazard = cli.read_unknown_completion_hazard("proj1")
    assert hazard is not None and hazard["run_id"] == run_id


def test_cancel_while_the_original_controller_waits_only_requests_the_stop(
    durable_env, monkeypatch, capsys
):
    """The waiting controller owns the summary and finalization; cancel must not race it."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    rdir = durable_env["state"] / "runs" / run_id
    summary_before = (rdir / "summary.json").read_bytes()
    # A live process holding this run's project lock is exactly a controller still
    # polling it (the original `run --durable`, or a `resume`).
    waiting = ProjectLock("proj1", "TEST", run_id=run_id).acquire()
    try:
        capsys.readouterr()
        assert main(["cancel", run_id]) == EXIT_OK
        assert len(fake.cancel_calls) == 1
        assert "cancel_handed_off" in capsys.readouterr().err
        assert (rdir / "summary.json").read_bytes() == summary_before
        assert (pullbacks[0], fake.cleanup_calls) == (0, 0)
        hazard = cli.read_unknown_completion_hazard("proj1")
        assert hazard is not None and hazard["run_id"] == run_id
        record = json.loads((rdir / "durable.json").read_text())
        assert record["cancel"]["owned_job_cancelled"] is True
    finally:
        waiting.release()
    # The waiting controller then finalizes the stopped command once.
    assert main(["resume", run_id]) == 137
    assert pullbacks[0] == 1
    assert (durable_env["project"] / "partial.txt").read_text() == "partial"


@pytest.mark.parametrize(("state", "expected"), [("failed", EXIT_INFRA), ("complete", EXIT_OK)])
def test_cancel_handed_off_reports_a_failed_target_state_as_unknown(
    durable_env, monkeypatch, capsys, state, expected
):
    """A target whose durable state failed closed cannot say whether the command
    ended; `cancel` must not exit 0 as if it had handed off a finished run. A
    complete run, by contrast, is the waiting controller's to finalize."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    assert fake.status is not None
    fake.status = {**fake.status, "state": state}
    waiting = ProjectLock("proj1", "TEST", run_id=run_id).acquire()
    try:
        capsys.readouterr()
        assert main(["cancel", run_id]) == expected
        err = capsys.readouterr().err
    finally:
        waiting.release()
    assert fake.cancel_calls == []
    assert ("completion_unknown" in err) is (state == "failed")
    assert ("cancel_handed_off" in err) is (state == "complete")
    hazard = cli.read_unknown_completion_hazard("proj1")
    assert hazard is not None and hazard["run_id"] == run_id


def _detached_untransferred_run(durable_env, monkeypatch):  # noqa: ANN001
    """An untransferred durable run still running on the target after its controller left."""
    _set_transfer_mode(durable_env, "none")
    durable_env["remote_project"].mkdir()
    return _detached_run(durable_env, monkeypatch)


def test_cancel_stops_an_untransferred_run_and_clears_only_its_own_fence(
    durable_env, monkeypatch
):
    """An untransferred run is fenced by its own record, not the project's, and moved
    no files: cancel must find that record, stop the job, finalize it without a
    pullback, and leave the project unfenced."""
    fake, run_id = _detached_untransferred_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    assert _run_fences(durable_env["state"]) == {run_id}

    assert main(["cancel", run_id]) == 137

    assert len(fake.cancel_calls) == 1
    assert pullbacks[0] == 0
    assert not (durable_env["project"] / "partial.txt").exists()
    assert _run_fences(durable_env["state"]) == set()
    assert not _project_fences(durable_env["state"])
    summary = _summary(durable_env["state"], run_id)
    assert (summary["completion_state"], summary["exit_code"]) == ("complete", 137)


def test_a_cancel_whose_waiting_controller_leaves_finalizes_the_run_itself(
    durable_env, monkeypatch, capsys
):
    """The controller waiting on a run stops waiting while `cancel` reads the run's
    status, and `clean` then tries to settle the expired run. The cancel lock keeps
    that settle out, and the cancel, finding nobody left to hand the run to, finalizes
    it itself instead of reporting a hand-off: nothing is abandoned under the stop."""
    fake, run_id = _detached_untransferred_run(durable_env, monkeypatch)
    (fence,) = (durable_env["state"] / "hazards" / "project").glob("*/runs/*.json")
    _age_fence(fence, 30)
    waiting = ProjectLock(f"proj1 untransferred run {run_id}", "TEST", run_id=run_id).acquire()
    real_status = fake.durable_status
    cleaned: list[int] = []

    def waiter_leaves_and_clean_runs(*args, **kwargs):  # noqa: ANN002, ANN003
        if not cleaned:
            waiting.release()
            cleaned.append(main(["clean"]))
        return real_status(*args, **kwargs)

    monkeypatch.setattr(fake, "durable_status", waiter_leaves_and_clean_runs)
    capsys.readouterr()

    code = main(["cancel", run_id])

    err = capsys.readouterr().err
    assert cleaned == [EXIT_OK] and "stale_run_abandoned" not in err
    assert code == 137 and "cancel_handed_off" not in err
    summary = _summary(durable_env["state"], run_id)
    assert (summary["completion_state"], summary["exit_code"]) == ("complete", 137)
    assert _run_fences(durable_env["state"]) == set()


def test_a_take_over_keeps_the_stop_it_confirmed_and_waits_for_the_exit(
    durable_env, monkeypatch, capsys
):
    """The waiting controller leaves just after `cancel` confirmed the stop, while the
    target still reports the run running. Taking over, the cancel keeps that confirmed
    receipt and waits for the exit instead of stopping again: a second request that
    fails must never overwrite the confirmation and strand the run's output remotely."""
    fake, run_id = _detached_untransferred_run(durable_env, monkeypatch)
    waiting = ProjectLock(f"proj1 untransferred run {run_id}", "TEST", run_id=run_id).acquire()
    real_cancel, real_status = fake.cancel_observed, fake.durable_status
    before_stop: list[dict] = []
    stopped: list[int] = []

    def stop_then_waiter_leaves(observation, *, cwd, timeout=30.0):  # noqa: ANN001, ANN202
        if stopped:
            raise TransportError("injected connection loss during a second stop")
        stopped.append(1)
        result = real_cancel(observation, cwd=cwd, timeout=timeout)
        waiting.release()
        return result

    def exit_published_a_moment_later(*args, **kwargs):  # noqa: ANN002, ANN003
        status = real_status(*args, **kwargs)
        if not before_stop:
            before_stop.append(status)
        elif len(stopped) == 1 and len(before_stop) == 1:
            before_stop.append(status)
            return before_stop[0]  # the supervisor has not recorded the exit yet
        return status

    monkeypatch.setattr(fake, "cancel_observed", stop_then_waiter_leaves)
    monkeypatch.setattr(fake, "durable_status", exit_published_a_moment_later)
    capsys.readouterr()

    assert main(["cancel", run_id]) == 137

    assert stopped == [1] and "cancel_takes_over" in capsys.readouterr().err
    record = json.loads((durable_env["state"] / "runs" / run_id / "durable.json").read_text())
    assert record["cancel"]["owned_job_cancelled"] is True
    summary = _summary(durable_env["state"], run_id)
    assert (summary["completion_state"], summary["exit_code"]) == ("complete", 137)
    assert _run_fences(durable_env["state"]) == set()


def test_a_take_over_reports_the_result_the_leaving_controller_finalized(
    durable_env, monkeypatch, capsys
):
    """The waiting controller finalizes the run, and removes the target's record of it,
    while `cancel` reads the run's status. The cancel then takes over a run that is
    already finalized, and reports that result as `resume` would."""
    fake, run_id = _detached_untransferred_run(durable_env, monkeypatch)
    assert fake.status is not None
    fake.status = {**fake.status, "state": "complete", "wrapper_exit_code": 3,
                   "acknowledged_at": 1000.0, "ended_at": 1001.0}
    waiting = ProjectLock(f"proj1 untransferred run {run_id}", "TEST", run_id=run_id).acquire()
    real_status = fake.durable_status
    finalized: list[int] = []

    def waiter_finalizes_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        if finalized:
            raise cli.DurableStateError("the target holds no durable state for this run")
        status = real_status(*args, **kwargs)
        if not hasattr(waiter_finalizes_meanwhile, "busy"):
            waiter_finalizes_meanwhile.busy = True
            waiting.release()
            finalized.append(main(["resume", run_id]))
        return status

    monkeypatch.setattr(fake, "durable_status", waiter_finalizes_meanwhile)
    capsys.readouterr()

    assert main(["cancel", run_id]) == 3

    assert finalized == [3]
    assert "durable_already_finalized" in capsys.readouterr().err
    assert _summary(durable_env["state"], run_id)["completion_state"] == "complete"


@pytest.mark.parametrize("paused_before", ["_cancel_lock"])
def test_a_cancel_whose_run_is_resolved_meanwhile_does_nothing(
    durable_env, monkeypatch, capsys, paused_before
):
    """`cancel` reads the run's fence, then pauses, and the run is resolved before the
    cancel takes its cancel lock. Under each lock it takes, the cancel checks that exact
    fence again: finding it gone, it stops nothing and pulls nothing back over the
    project's files. (Once the cancel holds its cancel lock, `resolve-unknown` waits:
    test_resolve_unknown_cannot_interleave_with_a_cancel_handing_off.)"""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    real = getattr(cli, paused_before)
    resolved: list[int] = []

    def resolved_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        if not resolved:
            resolved.append(-1)
            resolved[0] = main(["resolve-unknown", run_id, "--confirmed-ended"])
        return real(*args, **kwargs)

    monkeypatch.setattr(cli, paused_before, resolved_meanwhile)
    capsys.readouterr()

    assert main(["cancel", run_id]) == EXIT_OK

    assert resolved == [EXIT_OK]
    assert "cancel_overtaken" in capsys.readouterr().err
    assert fake.cancel_calls == [] and pullbacks == [0]


def test_a_cancel_whose_run_is_settled_and_pruned_meanwhile_recreates_nothing(
    durable_env, monkeypatch, capsys
):
    """`clean --keep 0` settles the expired run and prunes its journal before the cancel
    takes its lock. The cancel then stops nothing and writes nothing back."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    (fence,) = _project_fences(durable_env["state"])
    _age_fence(fence, 30)
    real = cli._cancel_lock
    cleaned: list[int] = []

    def cleaned_meanwhile(*args, **kwargs):  # noqa: ANN002, ANN003
        if not cleaned:  # settling takes the cancel lock too: only the first call cleans
            cleaned.append(-1)
            cleaned[0] = main(["clean", "--keep", "0"])
        return real(*args, **kwargs)

    monkeypatch.setattr(cli, "_cancel_lock", cleaned_meanwhile)

    assert main(["cancel", run_id]) == EXIT_OK

    assert cleaned == [EXIT_OK]
    assert fake.cancel_calls == []
    assert not (durable_env["state"] / "runs" / run_id).exists()


def test_resolve_unknown_cannot_interleave_with_a_cancel_handing_off(
    durable_env, monkeypatch, capsys
):
    """While `cancel` reads the run's status for the process waiting on it, that process
    exits, and `resolve-unknown` then `clean --keep 0` run. `resolve-unknown` takes the
    run's cancel lock as well, so it waits its turn instead of clearing the fence under
    the cancel: the journal stays, and the cancel finalizes the run whole."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    waiting = ProjectLock("proj1", "TEST", run_id=run_id).acquire()
    real_status = fake.durable_status
    meanwhile: list[int] = []

    def waiter_exits_and_others_run(*args, **kwargs):  # noqa: ANN002, ANN003
        if not meanwhile:
            meanwhile.append(-1)
            waiting.release()
            meanwhile[0] = main(["resolve-unknown", run_id, "--confirmed-ended"])
            meanwhile.append(main(["clean", "--keep", "0"]))
        return real_status(*args, **kwargs)

    monkeypatch.setattr(fake, "durable_status", waiter_exits_and_others_run)

    assert main(["cancel", run_id]) == 137

    assert meanwhile == [EXIT_INTERNAL, EXIT_OK]
    summary = _summary(durable_env["state"], run_id)
    assert (summary["completion_state"], summary["exit_code"]) == ("complete", 137)
    assert "unknown_resolution" not in summary


def test_one_process_at_a_time_waits_on_an_untransferred_run(durable_env, monkeypatch, capsys):
    """With no project lock, the per-run lock is what stops two processes finalizing
    one untransferred run, and what tells cancel a controller is still waiting."""
    fake, run_id = _detached_untransferred_run(durable_env, monkeypatch)
    waiting = ProjectLock(f"proj1 untransferred run {run_id}", "TEST", run_id=run_id).acquire()
    try:
        assert main(["resume", run_id]) not in {EXIT_OK, 137}
        assert _summary(durable_env["state"], run_id)["completion_state"] == "detached"
        capsys.readouterr()
        assert main(["cancel", run_id]) == EXIT_OK
        assert "cancel_handed_off" in capsys.readouterr().err
        assert _run_fences(durable_env["state"]) == {run_id}
    finally:
        waiting.release()
    # The stop was requested; the next waiter finalizes it exactly once.
    assert main(["resume", run_id]) == 137
    assert _run_fences(durable_env["state"]) == set()


def test_a_concurrent_cancel_never_erases_another_cancels_unconfirmed_signal(
    durable_env, monkeypatch
):
    """Cancel A signals the job but cannot confirm every process is gone; cancel B,
    racing it, finds nothing left to signal. B must not overwrite A's evidence with
    "nothing was sent", or finalization would clear the fence while a process runs."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    record_path = durable_env["state"] / "runs" / run_id / "durable.json"
    a_holds = ProjectLock(f"proj1 cancel {run_id}", "TEST", run_id=run_id).acquire()

    def cancel_a_finishes() -> None:
        time.sleep(0.3)
        saved = json.loads(record_path.read_text())
        saved["cancel"] = {
            "requested_at": "earlier", "owned_job_cancelled": False, "signals_sent": True,
            "detail": "the process group still has members",
        }
        record_path.write_text(json.dumps(saved))
        a_holds.release()

    def slow_refusal(observation, *, cwd, timeout=30.0):  # noqa: ANN001
        del observation, cwd, timeout
        time.sleep(0.6)  # the remote call outlasts A's write
        return False, False, "remrun cancel refused: no registered job has this exact identity"

    monkeypatch.setattr(fake, "cancel_observed", slow_refusal)
    racer = threading.Thread(target=cancel_a_finishes)
    racer.start()
    try:
        assert main(["cancel", run_id]) == EXIT_INFRA
    finally:
        racer.join()
    saved = json.loads(record_path.read_text())["cancel"]
    assert saved["owned_job_cancelled"] is False and saved["signals_sent"] is not False
    assert fake.status is not None
    fake.status.update(state="complete", wrapper_exit_code=143,
                       acknowledged_at=1000.0, ended_at=1001.0)
    monkeypatch.setattr(cli, "DURABLE_CANCEL_PENDING_SECONDS", 0.0)
    assert main(["resume", run_id]) == EXIT_INFRA  # the fence stays; nothing finalized
    assert cli.read_unknown_completion_hazard("proj1") is not None


def test_cancel_of_a_run_that_already_finished_behaves_like_resume(durable_env, monkeypatch):
    fake, run_id = _detached_run(durable_env, monkeypatch)
    assert fake.status is not None
    fake.status = {
        **fake.status, "state": "complete", "wrapper_exit_code": 0,
        "acknowledged_at": 1000.0, "ended_at": 1002.0,
    }

    assert main(["cancel", run_id]) == EXIT_OK

    assert fake.cancel_calls == []
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert (summary["completion_state"], summary["exit_code"]) == ("complete", 0)
    assert "cancel" not in summary


def test_cancel_is_restricted_to_the_creating_controller(
    durable_env, monkeypatch
):
    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    monkeypatch.setattr(cli, "controller_label", lambda: "controller-a")
    assert main(["run", "--durable", "TEST", "--", sys.executable, "-c", "print(1)"]) == EXIT_INFRA
    run_id = _only_run_id(durable_env["state"])
    fake = holder["transport"]
    fake.unreachable = False

    monkeypatch.setattr(cli, "controller_label", lambda: "controller-b")
    assert main(["cancel", run_id]) == EXIT_INTERNAL
    monkeypatch.setattr(cli, "controller_label", lambda: "controller-a")
    other = durable_env["project"].parent / "proj2"
    other.mkdir()
    monkeypatch.chdir(other)
    assert fake.cancel_calls == []
    assert main(["cancel", run_id]) == 137
    assert len(fake.cancel_calls) == 1
    assert not (other / "partial.txt").exists()
    assert (durable_env["project"] / "partial.txt").exists()


def test_confirmed_stop_without_a_recorded_exit_stays_unknown(
    durable_env, monkeypatch, capsys
):
    fake, run_id = _detached_run(durable_env, monkeypatch)
    fake.cancel_mode = "confirm_unsettled"
    monkeypatch.setattr(cli, "DURABLE_CANCEL_SETTLE_SECONDS", 0.0)
    capsys.readouterr()

    assert main(["cancel", run_id]) == EXIT_INFRA

    assert "completion_unknown" in capsys.readouterr().err
    hazard = cli.read_unknown_completion_hazard("proj1")
    assert hazard is not None and hazard["run_id"] == run_id
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["completion_state"] == "detached"
    assert summary["cancel"]["owned_job_cancelled"] is True


def _record_cancel(durable_env, run_id: str, **cancel: object) -> None:  # noqa: ANN001
    """Save a cancel request to the run's record, as a concurrent `cancel` does."""
    path = durable_env["state"] / "runs" / run_id / "durable.json"
    record = json.loads(path.read_text(encoding="utf-8"))
    record["cancel"] = {"requested_at": "2026-11-08T00:00:00Z", **cancel}
    path.write_text(json.dumps(record), encoding="utf-8")


def _stopped_at_sigterm(fake) -> None:  # noqa: ANN001
    """SIGTERM ended the observer wrapping the job, so the target says complete."""
    assert fake.status is not None
    fake.status = {
        **fake.status, "state": "complete", "wrapper_exit_code": 143,
        "acknowledged_at": 1000.0, "ended_at": 1001.0,
    }


def test_waiting_controller_finalizes_only_after_a_pending_cancel_confirms(
    durable_env, monkeypatch, capsys
):
    """A cancel's SIGTERM ends the observer at once, so the target reports the run
    complete while a member that ignores SIGTERM runs on until SIGKILL. The controller
    waiting on the run must not pull outputs back or clear the fence until the cancel
    has confirmed the group is empty."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    _record_cancel(durable_env, run_id, owned_job_cancelled=None)
    _stopped_at_sigterm(fake)
    seen_while_pending: list[tuple[int, bool]] = []

    def cancel_finishes(_seconds: float) -> None:
        # Each wait: record what the waiting controller had done, then let the
        # cancel process confirm the stop.
        fence = cli.read_unknown_completion_hazard("proj1")
        seen_while_pending.append((pullbacks[0], fence is not None))
        _record_cancel(durable_env, run_id, owned_job_cancelled=True, signals_sent=True)

    monkeypatch.setattr(cli.time, "sleep", cancel_finishes)
    capsys.readouterr()

    assert main(["resume", run_id]) == 143

    assert seen_while_pending == [(0, True)]
    assert "cancel_pending" in capsys.readouterr().err
    assert pullbacks[0] == 1
    assert cli.read_unknown_completion_hazard("proj1") is None


def test_pending_cancel_that_never_confirms_leaves_completion_unknown(
    durable_env, monkeypatch, capsys
):
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    _record_cancel(durable_env, run_id, owned_job_cancelled=None)
    _stopped_at_sigterm(fake)
    monkeypatch.setattr(cli, "DURABLE_CANCEL_PENDING_SECONDS", 0.0)
    capsys.readouterr()

    assert main(["resume", run_id]) == EXIT_INFRA

    err = capsys.readouterr().err
    assert "completion_unknown" in err and f"remrun resume {run_id}" in err
    assert (pullbacks[0], fake.cleanup_calls) == (0, 0)
    hazard = cli.read_unknown_completion_hazard("proj1")
    assert hazard is not None and hazard["run_id"] == run_id
    assert _summary(durable_env["state"], run_id)["completion_state"] == "unknown"


def test_signalled_but_unconfirmed_cancel_leaves_completion_unknown(
    durable_env, monkeypatch, capsys
):
    """The cancel signalled the job and then could not show its processes were gone.
    The target still reports the run complete (its observer died at SIGTERM), so only
    the saved outcome keeps finalization from treating the job as ended."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    rdir = durable_env["state"] / "runs" / run_id
    fake.cancel_mode = "signalled"

    assert main(["cancel", run_id]) == EXIT_INFRA
    record = json.loads((rdir / "durable.json").read_text())
    assert (record["cancel"]["owned_job_cancelled"], record["cancel"]["signals_sent"]) == (
        False, True,
    )
    assert fake.status is not None and fake.status["state"] == "complete"
    capsys.readouterr()

    assert main(["resume", run_id]) == EXIT_INFRA

    assert "completion_unknown" in capsys.readouterr().err
    assert (pullbacks[0], fake.cleanup_calls) == (0, 0)
    hazard = cli.read_unknown_completion_hazard("proj1")
    assert hazard is not None and hazard["run_id"] == run_id
    assert _summary(durable_env["state"], run_id)["completion_state"] == "unknown"


@pytest.mark.parametrize("signals_sent", [True, None])
def test_waiting_controller_keeps_the_fence_after_an_unconfirmed_signalled_cancel(
    durable_env, monkeypatch, signals_sent
):
    """The same outcome saved by a concurrent `cancel` while another controller waits;
    an unreadable receipt (None) may have signalled too."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    _record_cancel(durable_env, run_id, owned_job_cancelled=False, signals_sent=signals_sent)
    _stopped_at_sigterm(fake)

    assert main(["resume", run_id]) == EXIT_INFRA

    assert pullbacks[0] == 0
    assert cli.read_unknown_completion_hazard("proj1") is not None


def test_cancel_refused_before_any_signal_does_not_block_a_later_resume(
    durable_env, monkeypatch
):
    """The job ended just as cancel ran, so the observer refused without signalling
    anything. The completion the target then reports is genuine and finalizes."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    pullbacks = _count_pullbacks(monkeypatch)
    fake.cancel_mode = "refuse"
    assert main(["cancel", run_id]) == EXIT_INFRA
    record = json.loads((durable_env["state"] / "runs" / run_id / "durable.json").read_text())
    assert (record["cancel"]["owned_job_cancelled"], record["cancel"]["signals_sent"]) == (
        False, False,
    )
    assert fake.status is not None
    fake.status = {
        **fake.status, "state": "complete", "wrapper_exit_code": 0,
        "acknowledged_at": 1000.0, "ended_at": 1002.0,
    }

    assert main(["resume", run_id]) == EXIT_OK

    assert pullbacks[0] == 1
    assert cli.read_unknown_completion_hazard("proj1") is None


def test_a_later_refusal_does_not_clear_an_earlier_unconfirmed_signal(
    durable_env, monkeypatch
):
    """Repeating cancel after one that signalled without confirming: the second
    observer finds nothing to signal, which says nothing about what the first left."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    _record_cancel(durable_env, run_id, owned_job_cancelled=False, signals_sent=True)
    fake.cancel_mode = "refuse"

    assert main(["cancel", run_id]) == EXIT_INFRA

    record = json.loads((durable_env["state"] / "runs" / run_id / "durable.json").read_text())
    assert (record["cancel"]["owned_job_cancelled"], record["cancel"]["signals_sent"]) == (
        False, None,
    )


def test_posix_cancel_observed_requires_the_exact_confirmed_receipt(tmp_path, monkeypatch):
    from remrun.transport import ExecResult

    transport = SSHPosixTransport(_posix_device(tmp_path))
    monkeypatch.setattr(transport, "_ensure_job_observer", lambda: (str(tmp_path), "/observer.py"))
    observation = JobObservation.for_command(
        job_id="run", project="project", target="POSIX", phase="command",
        command=["python", "job.py"], source_controller="controller",
    )
    exact = {
        "schema": 1, "job_id": "run", "command_sha256": observation.command_sha256,
        "owned_job_cancelled": True,
    }
    refused = {**exact, "owned_job_cancelled": False}
    replies = {
        "confirmed": ExecResult(0, json.dumps(exact), ""),
        "other job": ExecResult(0, json.dumps({**exact, "job_id": "other"}), ""),
        "refused": ExecResult(
            2, json.dumps({**refused, "signals_sent": False}),
            "remrun cancel refused: no registered job has this exact identity\n",
        ),
        "refused after signals": ExecResult(
            2, json.dumps({**refused, "signals_sent": True}),
            "remrun cancel refused: the process group still has members\n",
        ),
        # Anything short of an exact refusal receipt cannot say nothing was signalled.
        "refusal for other job": ExecResult(
            2, json.dumps({**refused, "job_id": "other", "signals_sent": False}), "",
        ),
        "refusal without signals_sent": ExecResult(2, json.dumps(refused), ""),
        "refusal with odd signals_sent": ExecResult(
            2, json.dumps({**refused, "signals_sent": 0}), "",
        ),
        "refusal with wrong exit": ExecResult(
            1, json.dumps({**refused, "signals_sent": False}), "",
        ),
        "malformed": ExecResult(0, "not json", ""),
    }
    seen: list[tuple[list[str], str]] = []
    outcomes = {}
    for case, reply in replies.items():
        def control(command, *, cwd, timeout, reply=reply):  # noqa: ANN001
            del timeout
            seen.append((command, cwd))
            return reply

        monkeypatch.setattr(transport, "exec_control", control)
        outcomes[case] = transport.cancel_observed(observation, cwd="/projects/project")

    assert outcomes["confirmed"] == (True, True, "")
    assert outcomes["other job"][:2] == (False, None)
    assert outcomes["refused"] == (
        False, False, "remrun cancel refused: no registered job has this exact identity",
    )
    assert outcomes["refused after signals"][:2] == (False, True)
    for case in (
        "refusal for other job", "refusal without signals_sent",
        "refusal with odd signals_sent", "refusal with wrong exit", "malformed",
    ):
        assert outcomes[case][:2] == (False, None), case
    assert seen[0] == (
        ["python3", "-S", "/observer.py", "cancel", "--state-root", str(tmp_path),
         "--metadata-b64", observation.encoded()],
        "/projects/project",
    )


@pytest.mark.parametrize("verb", ["resume", "cancel", "resolve-unknown"])
def test_recover_by_id_after_checkout_removed(durable_env, monkeypatch, verb):
    project = durable_env["project"]
    # A checkout-specific rule cannot be rebuilt from its parent after removal.
    cfg = project / "do" / "remrun"
    cfg.mkdir(parents=True)
    (cfg / "remrun.toml").write_text('[transfer]\nexclude = ["scratch/**"]\n')
    fake, run_id = _detached_untransferred_run(durable_env, monkeypatch)
    monkeypatch.chdir(project.parent)
    project.rename(project.with_name("archived"))
    if verb == "resolve-unknown":
        assert main([verb, run_id, "--confirmed-ended"]) == EXIT_OK
        assert _run_fences(durable_env["state"]) == set()
    else:
        fake.stdout = "recovered output"
        if verb == "resume":
            fake.status.update(state="complete", wrapper_exit_code=0)
        assert main([verb, run_id]) == (137 if verb == "cancel" else EXIT_OK)
        journal = durable_env["state"] / "runs" / run_id
        assert (journal / "stdout.log").read_text() == fake.stdout
        assert _summary(durable_env["state"], run_id)["plan"] == json.loads(
            (journal / "durable.json").read_text()
        )["plan"]
        assert fake.cleanup_calls == 1
    assert not project.exists()


def _finished_detached_run(durable_env, monkeypatch):  # noqa: ANN001
    """A detached ordinary run whose command has since written result.txt and ended."""
    fake, run_id = _detached_run(durable_env, monkeypatch)
    fake.stdout = "completed remotely"
    fake.status.update(state="complete", wrapper_exit_code=0)
    (durable_env["remote_project"] / "result.txt").write_text("remote result")
    monkeypatch.chdir(durable_env["project"].parent)
    return fake, run_id


def test_resume_never_delivers_into_a_replacement_checkout(durable_env, monkeypatch, capsys):
    # The checkout is moved away and an unrelated directory created at its path. The
    # run's outputs belong to the original checkout, never to the newcomer.
    project = durable_env["project"]
    fake, run_id = _finished_detached_run(durable_env, monkeypatch)
    project.rename(project.with_name("archived"))
    project.mkdir()
    assert main(["resume", run_id]) == cli.EXIT_TRANSFER
    assert "no longer the checkout" in capsys.readouterr().err
    assert list(project.iterdir()) == []
    assert not (project.with_name("archived") / "result.txt").exists()
    assert fake.cleanup_calls == 0
    assert _project_fences(durable_env["state"])


def test_restored_checkout_receives_the_outputs_captured_at_completion(
    durable_env, monkeypatch, capsys
):
    project = durable_env["project"]
    archived = project.with_name("archived")
    fake, run_id = _finished_detached_run(durable_env, monkeypatch)
    project.rename(archived)
    assert main(["resume", run_id]) == cli.EXIT_TRANSFER
    assert "pullback refused" in capsys.readouterr().err
    assert not project.exists()
    # Logs and exit status are recovered at once, while the target keeps its record
    # and outputs and the fence stays, so delivery can still happen later.
    assert (durable_env["state"] / "runs" / run_id / "stdout.log").read_text() == fake.stdout
    assert _summary(durable_env["state"], run_id)["command_exit_code"] == 0
    assert fake.cleanup_calls == 0
    assert _project_fences(durable_env["state"])
    # Written to the shared target tree after the command ended: not this run's output.
    (durable_env["remote_project"] / "later.txt").write_text("another writer")
    archived.rename(project)
    assert main(["resume", run_id]) == EXIT_OK
    assert (project / "result.txt").read_text() == "remote result"
    assert not (project / "later.txt").exists()
    assert fake.cleanup_calls == 1
    assert not _project_fences(durable_env["state"])
    assert main(["resume", run_id]) == EXIT_OK
    assert fake.cleanup_calls == 1


def test_logs_that_fail_to_journal_keep_the_target_record(durable_env, monkeypatch, capsys):
    # Cleaning the target deletes its spool, the only other copy of the logs: a full
    # disk while saving them must leave the target's record for a later resume.
    import errno

    project = durable_env["project"]
    fake, run_id = _finished_detached_run(durable_env, monkeypatch)
    real_open = Path.open

    def disk_full(self, mode="r", *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        if self.name.startswith("stdout.log") and any(flag in mode for flag in "wax+"):
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", disk_full)
    assert main(["resume", run_id]) == EXIT_INFRA
    assert "journal_failed" in capsys.readouterr().err
    assert fake.cleanup_calls == 0
    summary = _summary(durable_env["state"], run_id)
    assert summary["completion_state"] == "finalization_failed"
    assert "durable_cleanup_complete" not in summary
    assert _project_fences(durable_env["state"])
    assert not (project / "result.txt").exists()
    monkeypatch.setattr(Path, "open", real_open)
    assert main(["resume", run_id]) == EXIT_OK
    assert (durable_env["state"] / "runs" / run_id / "stdout.log").read_text() == fake.stdout
    assert (project / "result.txt").read_text() == "remote result"
    assert fake.cleanup_calls == 1


@pytest.mark.parametrize(("record", "stored"), [
    ("completion_remote_manifest.json", "null"),
    ("pre_local_manifest.json", "{}"),
])
def test_malformed_stored_run_record_keeps_the_fence_and_deletes_nothing(
    durable_env, monkeypatch, capsys, record, stored,
):
    """A stored manifest of the run that does not parse as a complete one (JSON null
    reads as no files) must not attribute anything: resume fails delivery, writes its
    summary, keeps the fence, and deletes no unchanged local file."""
    project = durable_env["project"]
    (project / "keep.txt").write_text("unchanged")
    fake, run_id = _finished_detached_run(durable_env, monkeypatch)
    (durable_env["state"] / "runs" / run_id / record).write_text(stored)
    assert main(["resume", run_id]) == cli.EXIT_TRANSFER
    assert "malformed" in capsys.readouterr().err
    assert (project / "keep.txt").read_text() == "unchanged"
    assert not (project / "result.txt").exists()
    summary = _summary(durable_env["state"], run_id)
    assert (summary["phase"], summary["completion_state"]) == ("pullback", "finalization_failed")
    assert fake.cleanup_calls == 0
    assert _project_fences(durable_env["state"])
