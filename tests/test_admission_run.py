"""`remrun run` taking its turn from shared admission before it launches."""
from __future__ import annotations

import io
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import asdict
from pathlib import Path

import pytest

import remrun.admission as admission
import remrun.cli as cli
import remrun.state as cli_state
from remrun.admission import (
    AdmissionClient, AdmissionError, AdmissionLedger, AdmissionRequest, AdmissionUnavailable,
    DeviceFacts,
)
from remrun.config import load_config
from remrun.cli import EXIT_ADMISSION_WAITING, EXIT_CANCELLED, EXIT_INFRA, EXIT_OK, main
from remrun.resource_envelope import Metric
from remrun.resource_probe import ResourceSnapshot
from remrun.transport import ExecResult, ProbeResult, TransportError
from test_durable_run import (  # noqa: F401 - durable_env is a fixture
    _FakeDurableTransport,
    _install_fake,
    _only_run_id,
    durable_env,
)

GIB = 1024**3
POLICY = (
    'schema = 1\nmode = "unattended"\nprobe_timeout_sec = 5\ncpu_reserve_cores = 0\n'
    'cpu_max_fraction = 1.0\nram_reserve_mib = 0\nram_max_fraction = 1.0\n'
    'gpu_busy_ceiling_pct = 100\nvram_reserve_mib = 0\nvram_max_fraction = 1.0\n'
    "allow_static_fallback = false\n"
)
WRITE_RAN = "import pathlib; pathlib.Path('ran.txt').write_text('ran')"


def _config_path(env: dict, name: str) -> Path:
    return env["state"].parent / "remrun" / "config" / name


def _append(path: Path, text: str) -> None:
    path.write_text(path.read_text(encoding="utf-8") + text, encoding="utf-8")


@pytest.fixture()
def admitted(durable_env, monkeypatch):  # noqa: F811
    """Both devices have an 8-core, 16 GiB policy budget and probe idle."""
    _append(_config_path(durable_env, "defaults.toml"),
            "[admission]\nsettle_seconds = 60\nwait_ttl_seconds = 300\n"
            'run_wait_seconds = 0\ncoordinator = ""\n')
    _append(_config_path(durable_env, "devices.toml"),
            f"\n[devices.TEST.resource_policy]\n{POLICY}"
            f"\n[devices.OTHER.resource_policy]\n{POLICY}")

    def measured(value):
        return Metric(value, "measured", "resource-probe", "exact")

    idle = ResourceSnapshot(
        status="ok", platform="linux", machine="x86_64", logical_cores=measured(8),
        effective_cores=measured(8), cpu_busy_pct=measured(0.0), cpu_sample_interval_ms=500,
        ram_total_bytes=measured(16 * GIB), ram_available_bytes=measured(16 * GIB),
        gpu_kind="none",
    )
    monkeypatch.setattr(admission, "probe_target_resources", lambda *_a, **_k: idle)
    ledger = AdmissionLedger(durable_env["state"], settle_seconds=60, wait_ttl_seconds=300)
    yield {**durable_env, "ledger": ledger}
    ledger.close()


def _hold(ledger: AdmissionLedger, device: str = "TEST", cpu: int = 8) -> None:
    """Another project's grant fills the device."""
    held = ledger.acquire(
        AdmissionRequest(request_id=f"holder-{device}", device=device,
                         root_project="other-project", owner_thread="other-thread",
                         cpu_cores=cpu),
        DeviceFacts(device, time.time(), 8, 16384, 8, 16384),
    )
    assert held["state"] == "granted"


def _run_admission(env: dict, run_id: str) -> dict:
    summary = json.loads((env["state"] / "runs" / run_id / "summary.json").read_text())
    return summary["plan"]["admission"]


def test_undeclared_run_never_touches_admission(durable_env, monkeypatch):  # noqa: F811
    # Invariant 1: a run that declares no resource behaves exactly as before. defaults
    # here has no [admission] section, and devices.toml's is malformed: validating
    # either would fail the run.
    def forbidden(*_args, **_kwargs):
        raise AssertionError("an undeclared run used admission")

    devices = _config_path(durable_env, "devices.toml")
    devices.write_text("admission = 5\n" + devices.read_text(encoding="utf-8"), encoding="utf-8")

    monkeypatch.setattr(signal, "signal", forbidden)
    monkeypatch.setattr(admission, "AdmissionClient", forbidden)
    monkeypatch.setattr(admission, "AdmissionLedger", forbidden)
    _install_fake(monkeypatch)
    assert main(["run", "TEST", "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    run_id = _only_run_id(durable_env["state"])
    summary = json.loads((durable_env["state"] / "runs" / run_id / "summary.json").read_text())
    assert "admission" not in summary["plan"]
    assert not (durable_env["state"] / "admission").exists()


def test_admission_flags_without_a_declaration_are_refused(durable_env, monkeypatch):  # noqa: F811
    # A wait or thread with nothing declared would otherwise be silently ignored.
    holder = _install_fake(monkeypatch)
    code = main(["run", "TEST", "--admission-wait", "5", "--", sys.executable, "-c", "pass"])
    assert code == cli.EXIT_INTERNAL
    assert "transport" not in holder


def test_declared_run_waits_for_its_turn_then_launches_and_releases(
    admitted, monkeypatch, capsys,
):
    # The device is full, so the run must not start user code until it is granted, and
    # once its command has finished the grant must go back to the queue.
    _hold(admitted["ledger"])
    holder = _install_fake(monkeypatch)
    polls: list[float] = []

    def poll(seconds: float) -> None:
        polls.append(seconds)
        assert not (admitted["remote_project"] / "ran.txt").exists()
        admitted["ledger"].release("holder-TEST")

    monkeypatch.setattr(admission, "_sleep", poll)
    code = main(["run", "TEST", "--cpu", "4", "--thread", "t1", "--admission-wait", "60",
                 "--", sys.executable, "-c", WRITE_RAN])

    assert code == EXIT_OK and len(polls) == 1
    assert (admitted["project"] / "ran.txt").read_text() == "ran"
    err = capsys.readouterr().err
    assert "admission_waiting" in err and "head_blocked=ledger_cpu" in err
    assert "admission_released" in err
    request_id = _run_admission(admitted, _only_run_id(admitted["state"]))["request_id"]
    released = admitted["ledger"].status(request_id)
    assert (released["state"], released["owner_thread"], released["root_project"]) == (
        "released", "t1", "proj1",
    )
    assert holder["transport"].exec_calls >= 1


def test_failed_command_releases_its_grant(admitted, monkeypatch):
    # A nonzero exit is still a known end: holding the grant would starve the queue.
    _install_fake(monkeypatch)
    code = main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", "raise SystemExit(3)"])
    assert code == 3
    request_id = _run_admission(admitted, _only_run_id(admitted["state"]))["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "released"


def test_interrupt_before_launch_releases_its_grant(admitted, monkeypatch):
    # Nothing was launched, so holding the grant would only starve the queue.
    _install_fake(monkeypatch)

    def interrupted(*_args, **_kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "preflight_reconcile", interrupted)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_CANCELLED
    request_id = _run_admission(admitted, _only_run_id(admitted["state"]))["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "released"


class _LostMidCommand(_FakeDurableTransport):
    """The connection drops while the user's command runs."""

    def exec(self, command, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        if any("ran.txt" in str(token) for token in command):
            raise TransportError("connection lost mid-command")
        return super().exec(command, *args, **kwargs)


def test_lost_completion_keeps_the_grant_until_the_end_is_confirmed(
    admitted, monkeypatch, capsys,
):
    # The command may still be running: releasing would hand its cores to someone else.
    monkeypatch.setattr(cli, "make_transport", _LostMidCommand)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "granted"
    assert "admission_held" in capsys.readouterr().err

    # Only the operator's confirmation that the command ended gives the grant back.
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


def test_release_recovers_a_lock_table_left_by_a_killed_process(admitted, monkeypatch):
    # A process killed inside the release lock table must not keep the grant forever.
    monkeypatch.setattr(cli, "make_transport", _LostMidCommand)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    table = cli._cancel_lock("proj1", "TEST", run_id, cli.Reporter()).project_id
    killed = ("import os; from remrun.state import ProjectLock; "
              f"ProjectLock({table!r}, 'TEST')._acquire_guard(); os._exit(9)")
    env = {**os.environ, "PYTHONPATH": str(Path(admission.__file__).resolve().parents[1])}
    assert subprocess.run([sys.executable, "-c", killed], env=env, timeout=60).returncode == 9
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


def test_detached_durable_run_keeps_its_grant_until_resume_finalizes_it(
    admitted, monkeypatch,
):
    # Exit 4 after acknowledgement means the job is still running on the target.
    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    assert main(["run", "--durable", "TEST", "--cpu", "4", "--",
                 sys.executable, "-c", "print(1)"]) == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "granted"

    fake = holder["transport"]
    fake.unreachable = False
    assert main(["resume", run_id, "--no-wait"]) == EXIT_OK  # still running: still held
    assert admitted["ledger"].status(request_id)["state"] == "granted"

    assert fake.status is not None
    fake.status = {**fake.status, "state": "complete", "wrapper_exit_code": 0,
                   "acknowledged_at": 1000.0, "ended_at": 1001.0}
    assert main(["resume", run_id]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


def test_timeout_cancels_the_waiting_request_without_running(admitted, monkeypatch, capsys):
    # A run that gives up must not leave a request that later wins a turn nobody uses.
    # The wait comes from [admission] run_wait_seconds (0 here), not a code default.
    _hold(admitted["ledger"])
    holder = _install_fake(monkeypatch)
    code = main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN])
    assert code == EXIT_ADMISSION_WAITING == 75
    assert "admission_timeout" in capsys.readouterr().err
    assert holder["transport"].exec_calls == 0
    assert not (admitted["state"] / "runs").exists()
    states = [item["state"] for item in admitted["ledger"].list_requests("TEST")]
    assert states == ["granted"]  # only the holder; the run's request was cancelled


def test_auto_runs_on_the_first_candidate_that_grants(admitted, monkeypatch, capsys):
    # TEST ranks first but is full; the run lands on OTHER and gives TEST's place back.
    from test_durable_run import _ranked_fakes

    _hold(admitted["ledger"], "TEST")
    transports = _ranked_fakes(monkeypatch)
    assert main(["run", "--auto", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_OK
    assert transports["OTHER"].exec_calls >= 1 and transports["TEST"].exec_calls == 0
    test_queue = admitted["ledger"].list_requests("TEST")
    assert [item["request_id"] for item in test_queue] == ["holder-TEST"]
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    assert admitted["ledger"].status(request_id)["device"] == "OTHER"


@pytest.mark.parametrize("full", [{"TEST"}, {"TEST", "OTHER"}], ids=["one", "every"])
def test_auto_moves_on_from_a_device_whose_disk_is_full(admitted, monkeypatch, capsys, full):
    # The device had cores to spare, so it kept granting turns to runs it then refused:
    # each ended there, with other devices free, and so did every run sent after it.
    from test_durable_run import _ranked_fakes

    _prepare_commit(admitted)
    transports = _ranked_fakes(monkeypatch)
    real = _FakeDurableTransport.work_probe

    def probe(self, path, caches=None):  # noqa: ANN001
        answer = real(self, path, caches)
        return {**answer, "free_bytes": 0} if self.device.name in full else answer

    monkeypatch.setattr(_FakeDurableTransport, "work_probe", probe)
    defaults = _config_path(admitted, "defaults.toml")
    defaults.write_text(defaults.read_text().replace(
        "work_min_free_fraction = 0.0", "work_min_free_fraction = 0.000001"))
    code = main(["run", "--auto", "--cpu", "4", "--transfer", "commit", "--output", "ran.txt",
                 "--", sys.executable, "-c", WRITE_RAN])
    err = capsys.readouterr().err
    assert "disk-floor" in err and "candidate_skipped" in err
    assert transports["TEST"].exec_calls == 0
    if full == {"TEST"}:
        assert code == EXIT_OK and (admitted["project"] / "ran.txt").read_text() == "ran"
    else:
        assert code == cli.EXIT_CONFLICT and not (admitted["project"] / "ran.txt").exists()
    for device in ("TEST", "OTHER"):  # every turn it was given has gone back
        assert admitted["ledger"].list_requests(device) == []


def test_a_declared_run_moves_on_under_the_fallback_rules(admitted, monkeypatch):
    # After one device's copy conflicts, the next may receive local files but must not
    # change them: the local tree is the one the conflict was found against.
    from test_durable_run import _ranked_fakes

    _ranked_fakes(monkeypatch)
    seen, real = [], cli.preflight_reconcile

    def reconcile(**kwargs):  # noqa: ANN003
        seen.append(kwargs["is_fallback"])
        if len(seen) == 1:
            raise cli._PreflightConflict(exit_code=cli.EXIT_CONFLICT, detail="differs",
                                         conflict_dir=admitted["state"], retryable=True)
        return real(**kwargs)

    monkeypatch.setattr(cli, "preflight_reconcile", reconcile)
    assert main(["run", "--auto", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_OK
    assert seen == [False, True]


def _learned(env: dict, seconds: dict[str, float]) -> None:
    from remrun.profile import update_profile

    for device, value in seconds.items():
        update_profile(env["state"], "proj1", "python", device,
                       exec_s=value, trip_s=value, now="2026-01-01T00:00:00Z")


def test_auto_prefers_the_device_that_runs_this_command_fastest(admitted, monkeypatch, capsys):
    # TEST is first in the configured order and idle, but this command takes three times
    # as long there. Configuration order used to win whatever had been measured.
    from test_durable_run import _ranked_fakes

    monkeypatch.setattr(cli, "command_key", lambda _command: "python")
    _learned(admitted, {"TEST": 900.0, "OTHER": 300.0})
    transports = _ranked_fakes(monkeypatch)
    assert main(["run", "--auto", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_OK
    assert transports["OTHER"].exec_calls >= 1 and transports["TEST"].exec_calls == 0
    assert 'placement order=["OTHER", "TEST"]' in capsys.readouterr().err


def test_a_run_that_gets_no_turn_learns_what_each_device_could_have_granted(
    admitted, monkeypatch, capsys,
):
    # "live_ram" alone left callers retrying a request that would have fitted if smaller.
    from test_durable_run import _ranked_fakes

    _hold(admitted["ledger"], "TEST", cpu=8)
    _hold(admitted["ledger"], "OTHER", cpu=5)
    _ranked_fakes(monkeypatch)
    assert main(["run", "--auto", "--cpu", "4", "--ram-gib", "2", "--admission-wait", "0",
                 "--", sys.executable, "-c", "pass"]) == EXIT_ADMISSION_WAITING
    timeout = next(line for line in capsys.readouterr().err.splitlines()
                   if "admission_timeout" in line)
    assert 'room={"TEST": "--cpu 0 --ram-gib 16", "OTHER": "--cpu 3 --ram-gib 16"}' in timeout


@pytest.mark.parametrize(("declared", "warned"), [("8", True), ("7", False), (None, False)])
def test_a_launch_says_when_its_command_never_needed_that_many_cores(
    admitted, monkeypatch, capsys, declared, warned,
):
    # Two jobs once held 15 of a device's 16 cores and used 2 while four runs waited. That
    # device reports no CPU use, so only what other devices measured could tell them.
    from remrun.profile import update_profile

    monkeypatch.setattr(cli, "command_key", lambda _command: "python")
    for device, percent in (("ELSEWHERE", 310.0), ("OTHER", 110.0)):
        update_profile(admitted["state"], "proj1", "python", device, avg_cpu_pct=percent,
                       exec_s=60.0, now="2026-01-01T00:00:00Z")
    _install_fake(monkeypatch)
    flags = ["--cpu", declared] if declared else []
    assert main(["run", "TEST", *flags, "--", sys.executable, "-c", "pass"]) == EXIT_OK
    said = [line for line in capsys.readouterr().err.splitlines() if "resource_use" in line]
    assert bool(said) is warned
    if warned:
        assert 'measured_on=ELSEWHERE' in said[0] and 'suggest="--cpu 4"' in said[0]


def test_auto_moves_to_whichever_device_frees_first(admitted, monkeypatch):
    from test_durable_run import _ranked_fakes

    for device in ("TEST", "OTHER"):
        _hold(admitted["ledger"], device)
    transports = _ranked_fakes(monkeypatch)
    monkeypatch.setattr(admission, "_sleep",
                        lambda _seconds: admitted["ledger"].release("holder-OTHER"))
    assert main(["run", "--auto", "--cpu", "4", "--admission-wait", "60",
                 "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    assert transports["OTHER"].exec_calls >= 1 and transports["TEST"].exec_calls == 0
    assert [item["request_id"] for item in admitted["ledger"].list_requests()] == ["holder-TEST"]


def test_a_busy_fleet_never_pushes_a_run_onto_a_device_its_owner_is_using(
    admitted, monkeypatch,
):
    # OTHER is full and TEST has room, but its owner is there: wait for OTHER.
    from remrun.presence import PresencePolicy
    from test_durable_run import _ranked_fakes

    _hold(admitted["ledger"], "OTHER")
    transports = _ranked_fakes(monkeypatch)
    monkeypatch.setattr(PresencePolicy, "window_end", lambda _self, name, now: (
        now if name == "TEST" else None))
    monkeypatch.setattr(admission, "_sleep",
                        lambda _seconds: admitted["ledger"].release("holder-OTHER"))
    assert main(["run", "--auto", "--cpu", "4", "--admission-wait", "60",
                 "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    assert transports["OTHER"].exec_calls >= 1 and transports["TEST"].exec_calls == 0


@pytest.mark.parametrize(("declared", "ran_on"), [(["--cpu", "4"], "TEST"), ([], "OTHER")],
                         ids=["declared", "undeclared"])
def test_an_owner_capped_device_takes_only_work_that_can_be_held_to_the_cap(
    admitted, monkeypatch, declared, ran_on,
):
    # The owner is at TEST, which shares half its CPU with them: 4 of 8 cores. A run that
    # takes a turn may use those. One that declares nothing could take the whole machine.
    from remrun.presence import PresencePolicy
    from test_durable_run import _ranked_fakes

    path = _config_path(admitted, "devices.toml")
    path.write_text(path.read_text(encoding="utf-8").replace(
        "[devices.TEST.resource_policy]\n",
        "[devices.TEST.resource_policy]\nowner_cpu_max_fraction = 0.5\n"), encoding="utf-8")
    transports = _ranked_fakes(monkeypatch)
    monkeypatch.setattr(PresencePolicy, "window_end", lambda _self, name, now: (
        now if name == "TEST" else None))
    assert main(["run", "--auto", *declared, "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    assert {name for name, fake in transports.items() if fake.exec_calls} == {ran_on}
    if declared:  # and no more than the cap, though 8 cores are idle
        assert main(["run", "TEST", "--cpu", "5", "--admission-wait", "0",
                     "--", sys.executable, "-c", WRITE_RAN]) not in (EXIT_OK, None)
        assert transports[ran_on].exec_calls == 1


class _Guarded(_FakeDurableTransport):
    """A memory-guarded target that records how each reservation was asked for."""

    asked: list[dict] = []

    def __init__(self, device) -> None:  # noqa: ANN001
        super().__init__(device)
        self.memory_guard = object()

    def reserve_memory_guard(self, **allowance):  # noqa: ANN003, ANN201
        from remrun.memory_guard import MemoryAdmissionResult

        self.asked.append(allowance)
        return MemoryAdmissionResult.refused("guarded_job_limit", "one job at a time")


@pytest.mark.parametrize(("declaration", "takes_a_slot"), [
    (["--cpu", "4", "--ram-gib", "1"], False),
    # Nothing else bounds how many jobs of unknown size share the target's memory.
    (["--cpu", "4"], True), ([], True)])
def test_a_run_with_a_grant_never_competes_for_the_guards_job_slots(
    admitted, monkeypatch, declaration, takes_a_slot,
):
    # The ledger granted 415 runs in a week that the guard's own count then refused.
    monkeypatch.setattr(_Guarded, "asked", [])
    monkeypatch.setattr(cli, "make_transport", _Guarded)
    main(["run", "TEST", *declaration, "--", sys.executable, "-c", "pass"])
    assert [ask.get("job_slot", True) for ask in _Guarded.asked] == [takes_a_slot]


def test_auto_offers_a_declared_only_device_to_declared_runs_alone(admitted, monkeypatch):
    from test_durable_run import _ranked_fakes

    devices = _config_path(admitted, "devices.toml")
    text = devices.read_text(encoding="utf-8")
    devices.write_text(text.replace(
        "[devices.OTHER]\n", '[devices.OTHER]\nautomatic_placement = "declared"\n'
    ), encoding="utf-8")
    _hold(admitted["ledger"], "TEST")
    transports = _ranked_fakes(monkeypatch)
    command = ["--", sys.executable, "-c", WRITE_RAN]
    assert main(["run", "--auto", "--cpu", "4", *command]) == EXIT_OK
    assert transports["OTHER"].exec_calls >= 1
    transports.clear()
    assert main(["run", "--auto", *command]) == EXIT_OK
    assert "OTHER" not in transports


def test_a_shut_start_gate_stops_a_declared_run_at_the_door(admitted, monkeypatch, capsys):
    _append(_config_path(admitted, "devices.toml"),
            '\n[devices.TEST.start_gate]\ncommand = ["sensors"]\n'
            "pattern = '([0-9]+) C'\nmax = 85\n")

    class Hot(_FakeDurableTransport):
        def exec_control(self, command, _cwd, **_kwargs):  # noqa: ANN001, ANN003, ANN201
            assert command == ["sensors"]
            return ExecResult(0, "91 C", "")

    monkeypatch.setattr(admission, "make_transport", Hot)
    holder = _install_fake(monkeypatch)
    assert main(["run", "TEST", "--cpu", "1", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_ADMISSION_WAITING
    assert "head_blocked=start_gate" in capsys.readouterr().err
    assert holder["transport"].exec_calls == 0


def test_a_finished_run_reports_what_it_used(admitted, monkeypatch, capsys):
    seen: list[tuple] = []

    def use(args, telemetry, seconds):  # noqa: ANN001, ANN202
        seen.append((args.cpu, telemetry, seconds > 0))
        return {"suggest": "--cpu 1 --ram-gib 0.5"}

    monkeypatch.setattr(cli, "_resource_use", use)
    _install_fake(monkeypatch)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    assert len(seen) == 1 and seen[0][0] == 4 and seen[0][2]
    assert 'resource_use suggest="--cpu 1 --ram-gib 0.5"' in capsys.readouterr().err


class _Receiver:
    """The coordinator's end of the transport. Each forwarded `remrun admit` call runs in
    this process through the real receiving `cli.main`, with the receiver's own config,
    state root and machine identity."""

    def __init__(self, env: dict, who: dict, *, coordinator: str, identity: str | None,
                 reachable: bool = True) -> None:
        self.root = env["state"].parent / "receiver"
        (self.root / "config").mkdir(parents=True)
        for name in ("defaults.toml", "devices.toml"):
            text = _config_path(env, name).read_text(encoding="utf-8")
            if name == "devices.toml":
                text += f'\n[admission]\ncoordinator = "{coordinator}"\n'
            (self.root / "config" / name).write_text(text, encoding="utf-8")
        self.state = self.root / "state"
        self.who, self.identity, self.reachable = who, identity, reachable
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def probe(self) -> ProbeResult:
        if not self.reachable:
            return ProbeResult(False, None, "ssh: connect to host timed out")
        return ProbeResult(True, "fake", remote_os="posix")

    def exec_control(self, command, cwd, *, env=None, timeout=None, path_prepend=None):  # noqa: ANN001
        del cwd, timeout, path_prepend
        assert command[:2] == ["remrun", "admit"]
        self.calls.append((list(command), dict(env or {})))
        overrides = {"REMRUN_ROOT": str(self.root), "REMRUN_STATE_ROOT": str(self.state),
                     **(env or {})}
        saved = {key: os.environ.get(key) for key in overrides}
        sender, self.who["name"] = self.who["name"], self.identity
        os.environ.update(overrides)
        out, err = io.StringIO(), io.StringIO()
        try:
            with redirect_stdout(out), redirect_stderr(err):
                code = cli.main(command[1:])
        finally:
            self.who["name"] = sender
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
        return ExecResult(code, out.getvalue(), err.getvalue())

    def ledger(self) -> AdmissionLedger:
        return AdmissionLedger(self.state, settle_seconds=60, wait_ttl_seconds=300)


def _coordinated(env: dict, monkeypatch, *, coordinator: str = "OTHER",  # noqa: ANN001
                 identity: str | None = "OTHER", reachable: bool = True) -> _Receiver:
    """This controller (no configured identity) names OTHER as its coordinator."""
    who: dict[str, str | None] = {"name": None}
    receiver = _Receiver(env, who, coordinator=coordinator, identity=identity,
                         reachable=reachable)
    _append(_config_path(env, "devices.toml"), '\n[admission]\ncoordinator = "OTHER"\n')
    monkeypatch.setattr(admission, "local_device",
                        lambda config: config.devices.get(who["name"] or ""))
    monkeypatch.setattr(admission, "make_transport", lambda _device: receiver)
    return receiver


def test_another_coordinator_owns_every_admission_call(admitted, monkeypatch):
    # One authority: this controller asks the coordinator over its transport and never
    # opens a ledger of its own, or two controllers could grant the same cores.
    receiver = _coordinated(admitted, monkeypatch)
    _install_fake(monkeypatch)
    assert main(["run", "TEST", "--cpu", "4", "--key", "pool/gpu", "--",
                 sys.executable, "-c", WRITE_RAN]) == EXIT_OK

    assert [command[:3] for command, _env in receiver.calls] == [
        ["remrun", "admit", "acquire"], ["remrun", "admit", "release"]]
    acquire, env = receiver.calls[0]
    assert {"--device=TEST", "--cpu=4", "--key=pool/gpu", "--json"} <= set(acquire)
    assert env == {admission.FORWARDED_ENV: "OTHER"}  # the coordinator the sender meant
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    with receiver.ledger() as ledger:
        assert ledger.status(request_id)["state"] == "released"
    assert admitted["ledger"].list_requests() == []  # nothing in this controller's ledger
    assert _run_admission(admitted, run_id)["coordinator"] == "OTHER"


def test_waiting_on_several_devices_goes_through_the_coordinator(admitted, monkeypatch):
    # The passing places must reach the ledger that queues them, and ending one must not
    # depend on a flag that a coordinator from before it would reject.
    from test_durable_run import _ranked_fakes

    receiver = _coordinated(admitted, monkeypatch)
    _ranked_fakes(monkeypatch)
    with receiver.ledger() as ledger:
        for device in ("TEST", "OTHER"):
            _hold(ledger, device)
    passing: list[list[bool]] = []

    def poll(_seconds: float) -> None:
        with receiver.ledger() as ledger:
            mine = [item for item in ledger.list_requests() if item["state"] == "waiting"]
            passing.append(sorted(item["passing"] for item in mine))
            if len(passing) == 2:
                ledger.release("holder-OTHER")

    monkeypatch.setattr(admission, "_sleep", poll)
    assert main(["run", "--auto", "--cpu", "4", "--admission-wait", "60",
                 "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    assert passing == [[True, True], [False, True]]
    withdrawn = [command for command, _env in receiver.calls if command[2] == "withdraw"]
    assert withdrawn and not any("--passing" in command for command in withdrawn)


def test_an_unreachable_coordinator_is_tried_once_for_all_dead_holders(
    admitted, monkeypatch,
):
    receiver = _coordinated(admitted, monkeypatch, reachable=False)
    client = AdmissionClient(load_config(), "OTHER")
    for index in range(5):
        client.hold(AdmissionRequest(request_id=f"dead-{index}", device="TEST", cpu_cores=1,
                                     root_project="proj1", owner_thread="t"))
    _holder_dies(admitted["state"])
    probes: list[int] = []
    probe = receiver.probe
    monkeypatch.setattr(receiver, "probe", lambda: probes.append(1) or probe())
    cli._end_orphaned_grants(cli.Reporter(), load_config())
    assert len(probes) == 1
    # The decision stands, so whichever call next reaches the coordinator finishes it.
    assert [row["ending"] for row in _held(admitted["state"])] == [1] + [0] * 4


def test_a_withdrawal_saved_before_requests_could_be_passing_is_still_retried(
    admitted, monkeypatch,
):
    # An upgrade must finish what the previous version left owing, or its grant stays held.
    import hashlib

    lost = AdmissionRequest(request_id="lost", device="TEST", root_project="proj1",
                            owner_thread="t", cpu_cores=4)
    admitted["ledger"].acquire(lost, DeviceFacts("TEST", time.time(), 8, 16384, 8, 16384))
    fields = {key: value for key, value in asdict(lost).items() if key != "passing"}
    data = json.dumps({"coordinator": None, "request": fields}, sort_keys=True).encode()
    pending = admitted["state"] / "admission" / "withdrawals"
    pending.mkdir(parents=True)
    (pending / f"{hashlib.sha256(data).hexdigest()}.json").write_bytes(data)
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status("lost")["state"] == "released"
    assert not list(pending.iterdir())


def test_unreachable_coordinator_fails_closed(admitted, monkeypatch, capsys):
    # Falling back to a local ledger would grant cores the coordinator may have given away.
    receiver = _coordinated(admitted, monkeypatch, reachable=False)
    holder = _install_fake(monkeypatch)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_INFRA
    assert "admission_unavailable" in capsys.readouterr().err
    assert holder["transport"].exec_calls == 0
    assert admitted["ledger"].list_requests() == []
    assert not (receiver.state / "admission").exists()


@pytest.mark.parametrize(
    ("coordinator", "identity", "accepted"),
    [
        ("", "OTHER", False),       # the receiver has no coordinator: it is nobody's ledger
        ("OTHER", "TEST", False),   # the route reached the wrong machine
        ("TEST", "TEST", False),    # a machine that coordinates a different deployment
        ("OTHER", "OTHER", True),   # the coordinator the sender meant
    ],
    ids=["unset", "wrong-host", "different-self-coordinator", "intended"],
)
def test_forwarded_call_reaches_only_the_intended_coordinator(
    admitted, monkeypatch, coordinator, identity, accepted,
):
    # A forwarded call answered by any other ledger makes two authorities over one fleet.
    receiver = _coordinated(admitted, monkeypatch, coordinator=coordinator, identity=identity)
    client = AdmissionClient(load_config(), "OTHER")
    if accepted:
        assert client.list_requests() == []
        assert (receiver.state / "admission").exists()
        return
    with pytest.raises(AdmissionError, match="refusing an admission call forwarded to OTHER"):
        client.list_requests()
    assert not (receiver.state / "admission").exists()  # refused before any ledger opened


@pytest.mark.parametrize("durable", [False, True], ids=["ordinary", "durable"])
@pytest.mark.parametrize("recovery", ["resume", "cancel"])
def test_recovery_during_preflight_keeps_live_owners_grant(
    admitted, monkeypatch, recovery, durable,
):
    # A recovery command run against a run still in preflight fails, as it must; it must
    # not release that run's grant, or the run launches without its reservation.
    state = admitted["state"]

    def grant(run_id: str) -> str:
        return admitted["ledger"].status(_run_admission(admitted, run_id)["request_id"])["state"]

    seen: dict[str, object] = {"dispatch": []}

    class Dispatch(_FakeDurableTransport):
        def exec(self, command, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
            if any("ran.txt" in str(token) for token in command):
                seen["dispatch"].append(grant(_only_run_id(state)))
            return super().exec(command, *args, **kwargs)

        def launch_durable(self, command, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
            seen["dispatch"].append(grant(_only_run_id(state)))
            return super().launch_durable(command, *args, **kwargs)

    transports: dict[str, Dispatch] = {}
    monkeypatch.setattr(cli, "make_transport",
                        lambda device: transports.setdefault(device.name, Dispatch(device)))
    real_preflight = cli.preflight_reconcile

    def preflight(*args, **kwargs):  # noqa: ANN002, ANN003
        if "recovery" not in seen:
            run_id = _only_run_id(state)
            seen["recovery"] = main([recovery, run_id])
            seen["after_recovery"] = grant(run_id)
        return real_preflight(*args, **kwargs)

    monkeypatch.setattr(cli, "preflight_reconcile", preflight)
    argv = ["run", *(["--durable"] if durable else []), "TEST", "--cpu", "4", "--",
            sys.executable, "-c", WRITE_RAN]
    assert main(argv) == EXIT_OK
    assert seen["recovery"] != EXIT_OK
    assert seen["after_recovery"] == "granted"
    assert seen["dispatch"] == ["granted"]
    assert grant(_only_run_id(state)) == "released"


@pytest.mark.parametrize("cleanup_fails", [False, True], ids=["withdrawn", "unresolved"])
def test_lost_acquire_reply_never_launches_and_names_the_request(
    admitted, monkeypatch, capsys, cleanup_fails,
):
    # The grant committed but its reply was lost. The run must not launch, and the grant
    # must be withdrawn by the id it sent, or be named so someone can release it.
    acquire = AdmissionClient.acquire

    def lost(self, request):  # noqa: ANN001
        acquire(self, request)
        raise AdmissionUnavailable("the reply was lost")

    monkeypatch.setattr(AdmissionClient, "acquire", lost)
    if cleanup_fails:
        def unreachable(self, request):  # noqa: ANN001
            raise AdmissionUnavailable("still unreachable")

        monkeypatch.setattr(AdmissionClient, "withdraw", unreachable)
    holder = _install_fake(monkeypatch)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_INFRA
    assert holder["transport"].exec_calls == 0
    assert not (admitted["state"] / "runs").exists()
    (request_id, state, end_reason), = admitted["ledger"]._db.execute(
        "SELECT request_id, state, end_reason FROM requests").fetchall()
    err = capsys.readouterr().err
    if cleanup_fails:
        assert state == "granted"
        assert f'request_ids=["{request_id}"]' in err and "admission_unresolved" in err
    else:
        assert (state, end_reason) == ("released", "withdrawn")
        assert "admission_unresolved" not in err


class _Answers:
    """A coordinator transport that answers every call with one fixed document."""

    def __init__(self, document: dict) -> None:
        self.document = document

    def probe(self) -> ProbeResult:
        return ProbeResult(True, "fake", remote_os="posix")

    def exec_control(self, command, cwd, **_kwargs):  # noqa: ANN001, ANN003
        return ExecResult(0, json.dumps(self.document) + "\n", "")


@pytest.mark.parametrize("document", [
    {"schema": "remrun.admission-request", "version": 1, "request_id": "someone-else",
     "state": "released"},
    {"schema": "remrun.admission-request", "version": 1, "request_id": "mine",
     "state": "granted"},
    {"request_id": "mine", "state": "released"},
], ids=["other-request", "not-released", "no-schema"])
def test_forwarded_reply_must_answer_the_call_that_was_made(admitted, monkeypatch, document):
    # A reply about another request, or one that did not do what was asked, is not proof
    # that this grant was released.
    _coordinated(admitted, monkeypatch)
    monkeypatch.setattr(admission, "make_transport", lambda _device: _Answers(document))
    with pytest.raises(AdmissionUnavailable, match="malformed or mismatched"):
        AdmissionClient(load_config(), "OTHER").release("mine")


@pytest.mark.parametrize(("kind", "refused"), [
    ("AdmissionError", True), ("OperationalError", False),
])
def test_only_the_ledgers_own_refusal_ends_a_forwarded_wait(admitted, monkeypatch, kind, refused):
    # A coordinator too busy to open its ledger has not judged the request. Taken for a
    # refusal, that ended the wait of every run on another machine.
    class Fails(_Answers):
        def exec_control(self, command, cwd, **_kwargs):  # noqa: ANN001, ANN003
            return ExecResult(1, "", json.dumps(self.document) + "\n")

    _coordinated(admitted, monkeypatch)
    monkeypatch.setattr(admission, "make_transport", lambda _device: Fails(
        {"event": "error", "type": kind, "message": "why"}))
    with pytest.raises(AdmissionError, match="why") as raised:
        AdmissionClient(load_config(), "OTHER").release("mine")
    assert isinstance(raised.value, AdmissionUnavailable) is not refused


def test_forwarded_list_without_its_requests_is_not_an_empty_ledger(admitted, monkeypatch):
    _coordinated(admitted, monkeypatch)
    monkeypatch.setattr(admission, "make_transport", lambda _device: _Answers(
        {"schema": "remrun.admission-list", "version": 1}))
    with pytest.raises(AdmissionUnavailable):
        AdmissionClient(load_config(), "OTHER").list_requests()


def _count_releases(monkeypatch):
    releases = []
    release = AdmissionClient.release

    def counted(client, request_id):
        releases.append(request_id)
        return release(client, request_id)

    monkeypatch.setattr(AdmissionClient, "release", counted)
    return releases


def _prepare_commit(env):
    from test_commit_run import _git

    project = env["project"]
    _git(project, "init", "-q")
    _git(project, "commit", "--allow-empty", "-qm", "base")
    defaults = _config_path(env, "defaults.toml")
    defaults.write_text(defaults.read_text().replace(
        "[transfer]", "[transfer]\nwork_min_free_fraction = 0.0"))


@pytest.mark.parametrize("durable", [False, True], ids=["ordinary", "durable"])
def test_commit_grant_ends_before_failed_delivery(admitted, monkeypatch, durable):
    from test_commit_run import _lease_fences

    _prepare_commit(admitted)
    _install_fake(monkeypatch)
    releases = _count_releases(monkeypatch)
    observed = []

    def broken_pull(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN003
        run_id = _only_run_id(admitted["state"])
        request_id = _run_admission(admitted, run_id)["request_id"]
        observed.append((admitted["ledger"].status(request_id)["state"], _lease_fences(admitted)))
        raise TransportError("output transfer interrupted")

    monkeypatch.setattr(_FakeDurableTransport, "pull_files", broken_pull)
    assert main(["run", *(["--durable"] if durable else []), "TEST", "--cpu", "1",
                 "--transfer", "commit", "--output", "ran.txt", "--",
                 sys.executable, "-c", WRITE_RAN]) == cli.EXIT_TRANSFER
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    assert observed == [("released", {run_id: ["ran.txt"]})]
    assert _lease_fences(admitted) == {run_id: ["ran.txt"]}
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert _lease_fences(admitted) == {}
    assert releases == [request_id]


@pytest.mark.parametrize("sig", [signal.SIGTERM] + ([signal.SIGHUP] if hasattr(signal, "SIGHUP") else []))
@pytest.mark.parametrize("when", ["waiting", "granted", "dispatched"])
def test_declared_python_signal_cleans_up_and_restores_handler(admitted, monkeypatch, sig, when):
    # An innocuous previous disposition also lets a missing handler fail the test safely.
    previous = signal.signal(sig, lambda *_: None)
    old_handler = signal.getsignal(sig)
    ledger = admitted["ledger"]
    _install_fake(monkeypatch)
    if when == "waiting":
        _hold(ledger)

        def interrupt_wait(_seconds):
            signal.raise_signal(sig)
            ledger.release("holder-TEST")  # bounded even with the old disposition

        monkeypatch.setattr(admission, "_sleep", interrupt_wait)
    elif when == "granted":
        real = admission.admit_first

        def just_granted(*args, **kwargs):
            doc = real(*args, **kwargs)
            signal.raise_signal(sig)
            return doc

        monkeypatch.setattr(admission, "admit_first", just_granted)
    else:
        real_exec = _FakeDurableTransport.exec

        def dispatched(self, command, *args, **kwargs):
            if WRITE_RAN in command:
                signal.raise_signal(sig)
            return real_exec(self, command, *args, **kwargs)

        monkeypatch.setattr(_FakeDurableTransport, "exec", dispatched)

    try:
        code = main(["run", "TEST", "--cpu", "1", "--admission-wait", "5",
                     "--", sys.executable, "-c", WRITE_RAN])
        assert signal.getsignal(sig) is old_handler
    finally:
        signal.signal(sig, previous)
    assert code == EXIT_CANCELLED
    assert not (admitted["remote_project"] / "ran.txt").exists()
    row, = ledger._db.execute("SELECT request_id, state FROM requests WHERE request_id != ?",
                              ("holder-TEST",))
    if when == "dispatched":
        run_id = _only_run_id(admitted["state"])
        assert row["state"] == "granted"
        assert cli.read_unknown_completion_hazard("proj1")["run_id"] == run_id
        assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    else:
        assert row["state"] == ("cancelled" if when == "waiting" else "released")


def test_fresh_admit_list_retries_lost_withdrawal_once(admitted, monkeypatch):
    ledger = admitted["ledger"]
    _hold(ledger, cpu=1)
    acquire = AdmissionClient.acquire

    def lost(client, request):
        acquire(client, request)
        raise AdmissionUnavailable("reply lost")

    saved_before_withdraw = []

    def offline(client, request):
        pending = admitted["state"] / "admission" / "withdrawals"
        saved_before_withdraw.extend(json.loads(path.read_bytes())["request"]["request_id"]
                                     for path in pending.glob("*.json"))
        raise AdmissionUnavailable("withdrawal unreachable")

    _install_fake(monkeypatch)
    monkeypatch.setattr(AdmissionClient, "acquire", lost)
    monkeypatch.setattr(AdmissionClient, "withdraw", offline)
    assert main(["run", "TEST", "--cpu", "1", "--", sys.executable, "-c", WRITE_RAN]) == EXIT_INFRA
    request_id, = [item["request_id"] for item in ledger.list_requests()
                   if item["request_id"] != "holder-TEST"]
    assert saved_before_withdraw == [request_id]
    env = {**os.environ, "PYTHONPATH": str(Path(admission.__file__).resolve().parents[1])}
    argv = [sys.executable, "-m", "remrun.cli", "admit", "list", "--json"]
    first = subprocess.run(argv, env=env, capture_output=True, text=True, check=True, timeout=15)
    assert [item["request_id"] for item in json.loads(first.stdout)["requests"]] == ["holder-TEST"]
    assert ledger.status(request_id)["end_reason"] == "withdrawn"
    # The next independent invocation has no pending withdrawal to send.
    assert "admission_withdrawn" in first.stderr
    second = subprocess.run(argv, env=env, capture_output=True, text=True, check=True, timeout=15)
    assert "admission_withdrawn" not in second.stderr


@pytest.mark.parametrize("id_conflict", [False, True])
def test_retry_pins_original_coordinator_and_request(admitted, monkeypatch, id_conflict):
    receiver = _coordinated(admitted, monkeypatch)
    send = receiver.exec_control
    request_args = ["--request-id=job", "--device=TEST", "--project=example-project",
                    "--thread=worker", "--cpu=1"]

    def lose_reply(command, *args, **kwargs):
        if command[2] == "acquire":
            if id_conflict:
                # A different caller used this id before our delayed acquire.
                command = ["--thread=other" if arg == "--thread=worker" else arg for arg in command]
            send(command, *args, **kwargs)
        raise TransportError("coordinator unreachable")

    monkeypatch.setattr(receiver, "exec_control", lose_reply)
    assert main(["admit", "acquire", *request_args]) != EXIT_OK
    monkeypatch.setattr(receiver, "exec_control", send)
    devices = _config_path(admitted, "devices.toml")
    devices.write_text(devices.read_text().replace('coordinator = "OTHER"', 'coordinator = ""'))
    # Same id and fields in today's authority. It must keep its grant.
    assert main(["admit", "acquire", *request_args]) == EXIT_OK
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status("job")["state"] == "granted"
    assert [cmd[2] for cmd, _ in receiver.calls] == ["acquire", "withdraw"]
    with receiver.ledger() as remote:
        row = remote.status("job")
        assert row["state"] == ("granted" if id_conflict else "released")
    assert main(["admit", "list"]) == EXIT_OK
    # A digest conflict retains the record for inspection and retry.
    assert len(receiver.calls) == (3 if id_conflict else 2)


def test_cancel_handoff_releases_only_after_live_waiter_finalizes(admitted, monkeypatch, capsys):
    from test_durable_run import _count_pullbacks

    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    releases = _count_releases(monkeypatch)
    assert main(["run", "--durable", "TEST", "--cpu", "1", "--",
                 sys.executable, "-c", WRITE_RAN]) == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    fake = holder["transport"]
    fake.unreachable = False
    pullbacks = _count_pullbacks(monkeypatch)
    read_jobs = fake.query_observed_jobs

    def cancel_while_waiting(**kwargs):
        jobs = read_jobs(**kwargs)
        assert main(["cancel", run_id]) == EXIT_OK
        assert "cancel_handed_off" in capsys.readouterr().err
        assert admitted["ledger"].status(request_id)["state"] == "granted"
        assert releases == [] and pullbacks == [0]
        return jobs

    monkeypatch.setattr(fake, "query_observed_jobs", cancel_while_waiting)
    assert main(["resume", run_id]) == 137
    assert admitted["ledger"].status(request_id)["state"] == "released"
    assert main(["cancel", run_id]) == 137
    assert releases == [request_id] and pullbacks == [1]
    assert len(fake.cancel_calls) == 1


def test_signal_during_grant_release_reconciles_the_outcome(admitted, monkeypatch):
    _install_fake(monkeypatch)
    release = AdmissionClient.release
    attempts = []

    def interrupted(client, request_id):
        attempts.append(request_id)
        if len(attempts) == 1:
            signal.raise_signal(signal.SIGTERM)
        return release(client, request_id)

    monkeypatch.setattr(AdmissionClient, "release", interrupted)
    previous = signal.signal(signal.SIGTERM, lambda *_: None)
    try:
        assert main(["run", "TEST", "--cpu", "1", "--", sys.executable, "-c", WRITE_RAN]) \
            == EXIT_CANCELLED
    finally:
        signal.signal(signal.SIGTERM, previous)
    request_id = _run_admission(admitted, _only_run_id(admitted["state"]))["request_id"]
    assert attempts == [request_id, request_id]
    assert admitted["ledger"].status(request_id)["state"] == "released"


def _guarded(admitted, monkeypatch, durable: bool, guard: dict, prefix: str = "") -> str:
    """Make the target's memory guard report ``guard``; return the command that does it."""
    from remrun.memory_guard import MemoryReservation
    from remrun.transport import _finalize_guarded_result

    reservation = MemoryReservation(
        lease_id="lease", lease_token="lease-token", state_root=str(admitted["state"]),
        allowance_bytes=GIB, control_overhead_bytes=GIB, capacity_bytes=2 * GIB,
        max_command_bytes=GIB, min_available_bytes=GIB, host_total_bytes=8 * GIB,
        safe_concurrency=1, expires_at=time.time() + 60, command_limit_bytes=GIB,
        allowance_basis="explicit_command_limit",
    )
    marker = "\n__REMRUN_GUARD_RESULT_test__ " + json.dumps(
        {**asdict(reservation), "schema": 1, **guard})
    helper_exit = guard["command_exit_code"] if guard["status"] == "ok" else 125
    command = f"{prefix}import sys; print({marker!r}, file=sys.stderr); sys.exit({helper_exit})"
    if durable:
        launch = _FakeDurableTransport.launch_durable

        def guarded_launch(self, *args, **kwargs):
            status, execution = launch(self, *args, **kwargs)
            return status, {**execution, "guard_token": "test",
                            "memory_reservation": reservation.as_dict(include_token=True)}

        monkeypatch.setattr(_FakeDurableTransport, "launch_durable", guarded_launch)
    else:
        execute = _FakeDurableTransport.exec

        def guarded_exec(self, argv, *args, **kwargs):
            result = execute(self, argv, *args, **kwargs)
            if command not in argv:
                return result
            return _finalize_guarded_result(
                helper_exit_code=result.exit_code, stdout=result.stdout, stderr=result.stderr,
                token="test", reservation=reservation, telemetry=None, platform_name="test",
            )

        monkeypatch.setattr(_FakeDurableTransport, "exec", guarded_exec)
    return command


@pytest.mark.parametrize("durable", [False, True], ids=["ordinary", "durable"])
@pytest.mark.parametrize(("status", "command_code", "cleanup"), [
    ("terminated", None, False), ("terminated", 137, False), ("terminated", None, True),
    # A started command's exit code says nothing about processes it left behind.
    ("ok", 0, "absent"),
])
def test_inconclusive_guard_keeps_compute_and_outputs(
    admitted, monkeypatch, durable, status, command_code, cleanup,
):
    from test_commit_run import _lease_fences

    _prepare_commit(admitted)
    _install_fake(monkeypatch)
    guard = {"status": status, "reason": "command_memory_limit", "command_started": True,
             "command_exit_code": command_code}
    if cleanup != "absent":
        guard["cleanup_complete"] = cleanup
    command = _guarded(admitted, monkeypatch, durable, guard, prefix=f"{WRITE_RAN}; ")
    code = main(["run", *(["--durable"] if durable else []), "TEST", "--cpu", "1",
                 "--transfer", "commit", "--output", "ran.txt", "--", sys.executable, "-c", command])
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "granted"
    summary = cli.read_json(admitted["state"] / "runs" / run_id / "summary.json")
    assert summary["memory_guard"].get("cleanup_complete") is (
        None if cleanup == "absent" else cleanup)
    assert summary["completion_state"] == "unknown"
    assert code == EXIT_INFRA and _lease_fences(admitted) == {run_id: ["ran.txt"]}
    assert not (admitted["project"] / "ran.txt").exists()
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


@pytest.mark.parametrize("durable", [False, True], ids=["ordinary", "durable"])
def test_guard_refusal_before_start_releases_compute_and_fence(admitted, monkeypatch, durable):
    from remrun._win_telemetry import _guard_payload

    # The target guard refused before creating any process, so it has no cleanup to
    # report: its own payload says cleanup_complete is null, not true.
    refusal = _guard_payload(status="refused", reason="host_memory_reserve",
                             detail="available memory is at the reserve", command_started=False,
                             command_exit_code=None, max_command_bytes=GIB, min_available_bytes=GIB)
    assert refusal["cleanup_complete"] is None
    _install_fake(monkeypatch)
    command = _guarded(admitted, monkeypatch, durable, refusal)
    code = main(["run", *(["--durable"] if durable else []), "TEST", "--cpu", "1", "--",
                 sys.executable, "-c", command])
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    summary = cli.read_json(admitted["state"] / "runs" / run_id / "summary.json")
    assert (code, summary["completion_state"]) == (cli.EXIT_GUARD, "complete")
    assert cli.read_unknown_completion_hazard("proj1") is None
    assert admitted["ledger"].status(request_id)["state"] == "released"


@pytest.mark.parametrize("durable", [False, True], ids=["ordinary", "durable"])
@pytest.mark.parametrize("transfer", ["safe", "commit"])
def test_signal_after_fencing_before_dispatch_releases(admitted, monkeypatch, durable, transfer):
    _install_fake(monkeypatch)
    publish = cli._publish_completion_fence
    if transfer == "commit":
        _prepare_commit(admitted)

    def interrupt(**kwargs):
        publish(**kwargs)
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr(cli, "_publish_completion_fence", interrupt)
    code = main(["run", *(["--durable"] if durable else []), "TEST", "--cpu", "1",
                 "--transfer", transfer, *(["--output", "ran.txt"] if transfer == "commit" else []),
                 "--", sys.executable, "-c", WRITE_RAN])
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "released"
    assert code == EXIT_CANCELLED
    assert cli.read_unknown_completion_hazard("proj1", run_id=run_id if transfer == "commit" else None) is None
    assert not (admitted["state"] / "runs" / run_id / "durable.json").exists()
    assert not (admitted["remote_project"] / "ran.txt").exists()


def test_second_signal_during_withdrawal_save_keeps_recovery(admitted, monkeypatch):
    _install_fake(monkeypatch)
    acquire = AdmissionClient.acquire
    save = AdmissionClient.save_withdrawal
    pending = admitted["state"] / "admission" / "withdrawals"
    attempts = []

    def interrupted(client, request):
        acquire(client, request)
        signal.raise_signal(signal.SIGTERM)

    def second_signal(client, request):
        signal.raise_signal(getattr(signal, "SIGHUP", signal.SIGTERM))
        return save(client, request)

    def unavailable(client, request):
        attempts.append(bool(list(pending.glob("*.json"))))
        raise AdmissionUnavailable("offline")

    with monkeypatch.context() as m:
        m.setattr(AdmissionClient, "acquire", interrupted)
        m.setattr(AdmissionClient, "save_withdrawal", second_signal)
        m.setattr(AdmissionClient, "withdraw", unavailable)
        assert main(["run", "TEST", "--cpu", "1", "--", sys.executable, "-c", WRITE_RAN]) == EXIT_CANCELLED
    saved, = pending.glob("*.json")
    assert attempts == []  # deferred signal delivered after publication, before withdrawal
    request_id = json.loads(saved.read_bytes())["request"]["request_id"]
    assert admitted["ledger"].status(request_id)["state"] == "granted"
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"
    assert not saved.exists()


@pytest.mark.parametrize("withdraw_fails", [False, True], ids=["withdrawn", "unresolved"])
def test_unsaved_withdrawal_is_still_sent_and_the_signal_kept(
    admitted, monkeypatch, capsys, withdraw_fails,
):
    # Without a retry record, the ledger call is the only cleanup the request gets.
    _install_fake(monkeypatch)
    acquire, withdraw = AdmissionClient.acquire, AdmissionClient.withdraw

    def lost(client, request):
        acquire(client, request)
        raise AdmissionUnavailable("reply lost")

    def disk_full(client, request):
        signal.raise_signal(signal.SIGTERM)  # arrives while records are being saved
        raise OSError(28, "No space left on device")

    def offline_or_withdraw(client, request):
        if withdraw_fails:
            raise AdmissionUnavailable("offline")
        return withdraw(client, request)

    monkeypatch.setattr(AdmissionClient, "acquire", lost)
    monkeypatch.setattr(AdmissionClient, "save_withdrawal", disk_full)
    monkeypatch.setattr(AdmissionClient, "withdraw", offline_or_withdraw)
    previous = signal.signal(signal.SIGTERM, lambda *_: None)
    try:
        code = main(["run", "TEST", "--cpu", "1", "--", sys.executable, "-c", WRITE_RAN])
    finally:
        signal.signal(signal.SIGTERM, previous)
    assert code == EXIT_CANCELLED
    (request_id, state, end_reason), = admitted["ledger"]._db.execute(
        "SELECT request_id, state, end_reason FROM requests").fetchall()
    unresolved = [line for line in capsys.readouterr().err.splitlines()
                  if "admission_unresolved" in line]
    if withdraw_fails:
        line, = unresolved
        assert state == "granted" and "No space left on device" in line
        assert f"remrun admit status {request_id}" in line and "admit list" not in line
    else:
        assert (state, end_reason, unresolved) == ("released", "withdrawn", [])


def test_corrupt_withdrawal_does_not_block_intact_request(admitted, capsys):
    client = AdmissionClient.for_config(load_config())
    item = AdmissionRequest("job", "TEST", "example-project", "worker", cpu_cores=1)
    assert client.acquire(item)["state"] == "granted"
    client.save_withdrawal(item)
    pending = admitted["state"] / "admission" / "withdrawals"
    corrupt = pending / "0.json"
    corrupt.write_bytes(b"{")
    code = main(["admit", "list"])
    assert admitted["ledger"].status("job")["state"] == "released"
    assert code == EXIT_OK and list(pending.iterdir()) == [corrupt]
    assert corrupt.read_bytes() == b"{" and str(corrupt) in capsys.readouterr().err


@pytest.mark.parametrize("status_down", [False, True], ids=["concurrent-cancel", "status-down"])
def test_cancel_handoff_has_one_release_owner(admitted, monkeypatch, status_down):
    holder = _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    assert main(["run", "--durable", "TEST", "--cpu", "1", "--",
                 sys.executable, "-c", WRITE_RAN]) == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    fake = holder["transport"]
    fake.unreachable = False
    query = fake.query_observed_jobs

    def handoff(**kwargs):
        jobs = query(**kwargs)
        assert main(["cancel", run_id]) == EXIT_OK
        return jobs

    release = AdmissionClient.release
    calls = []

    concurrent = []

    def overlapping_release(client, request_id):
        calls.append(request_id)
        if len(calls) == 1 and not status_down:
            concurrent.append(main(["cancel", run_id]))  # terminal summary, first release still in flight
        return release(client, request_id)

    def unavailable(*args):
        raise AdmissionUnavailable("status unavailable")

    monkeypatch.setattr(fake, "query_observed_jobs", handoff)
    monkeypatch.setattr(AdmissionClient, "release", overlapping_release)
    if status_down:
        monkeypatch.setattr(AdmissionClient, "status", unavailable)
    assert main(["resume", run_id]) == 137
    assert calls == [request_id] and concurrent == ([] if status_down else [EXIT_OK])
    assert main(["cancel", run_id]) == 137
    assert calls == [request_id] and admitted["ledger"].status(request_id)["state"] == "released"


def test_declared_signal_docs_cover_windows_external_termination():
    guide = Path(__file__).resolve().parents[1] / "docs" / "SCHEDULING_AND_TELEMETRY.md"
    paragraph, = (p for p in guide.read_text(encoding="utf-8").split("\n\n")
                  if "SIGHUP" in p and "SIGTERM" in p)
    assert "Windows" in paragraph and "TerminateProcess" in paragraph
    assert "os.kill" in paragraph and "cleanup" in paragraph


def test_recovery_honors_guard_evidence_in_older_terminal_summary(admitted, monkeypatch):
    _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    assert main(["run", "--durable", "TEST", "--cpu", "1", "--",
                 sys.executable, "-c", WRITE_RAN]) == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    path = admitted["state"] / "runs" / run_id / "summary.json"
    summary = cli.read_json(path)
    # Older finalizers could finish delivery, clear the fence and write this summary
    # even when the guard had surviving processes and the release hadn't succeeded.
    summary.update(completion_state="complete", terminal=True, exit_code=cli.EXIT_GUARD,
                   command_exit_code=137, durable_cleanup_complete=True,
                   memory_guard={"command_started": True, "command_exit_code": 137,
                                 "cleanup_complete": False, "status": "terminated"})
    cli.write_json(path, summary)
    assert cli.clear_unknown_completion_hazard("proj1", run_id)
    main(["resume", run_id])
    assert admitted["ledger"].status(request_id)["state"] == "granted"


def test_resumed_older_checkpoint_keeps_fence_for_inconclusive_guard(
    admitted, monkeypatch, capsys,
):
    _install_fake(monkeypatch, "detached")
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    assert main(["run", "--durable", "TEST", "--cpu", "1", "--",
                 sys.executable, "-c", WRITE_RAN]) == EXIT_INFRA
    run_id = _only_run_id(admitted["state"])
    request_id = _run_admission(admitted, run_id)["request_id"]
    path = admitted["state"] / "runs" / run_id / "summary.json"
    summary = cli.read_json(path)
    # An older finalizer checkpointed a guard stop whose process tree it could not
    # confirm had ended, then stopped before clearing the fence.
    summary.update(completion_state="finalization_complete", terminal=False,
                   exit_code=cli.EXIT_GUARD, command_exit_code=None,
                   memory_guard={"status": "failed_safe", "command_started": True,
                                 "command_exit_code": None, "cleanup_complete": False})
    cli.write_json(path, summary)
    capsys.readouterr()
    assert main(["resume", run_id]) == EXIT_INFRA
    assert cli.read_unknown_completion_hazard("proj1")["run_id"] == run_id
    assert cli.read_json(path)["completion_state"] == "unknown"
    assert admitted["ledger"].status(request_id)["state"] == "granted"
    err = capsys.readouterr().err
    assert "completion_unknown" in err and f"resolve-unknown {run_id} --confirmed-ended" in err
    # The fence it kept is what lets the operator's confirmation give the grant back.
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


# --- a grant whose holder died ------------------------------------------------------

def _held(state: Path) -> list[sqlite3.Row]:
    """This controller's holder records."""
    path = state / "admission" / "holders.sqlite3"
    if not path.exists():
        return []
    with closing(sqlite3.connect(path)) as book:
        book.row_factory = sqlite3.Row
        return book.execute("SELECT * FROM holders ORDER BY request_id").fetchall()


def _holder_becomes(state: Path, pid: int) -> None:
    with closing(sqlite3.connect(state / "admission" / "holders.sqlite3")) as book, book:
        book.execute("UPDATE holders SET pid=?, start=NULL", (pid,))


def _exited_pid() -> int:
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    return child.pid


def _holder_dies(state: Path) -> None:
    """Rewrite every holder record as if its process had since exited."""
    _holder_becomes(state, _exited_pid())


def _age_fences(state: Path, minutes: int) -> None:
    from datetime import datetime, timedelta, timezone

    then = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    for path in (state / "hazards").rglob("*.json"):
        record = json.loads(path.read_text())
        if "created_at" in record:
            path.write_text(json.dumps(
                {**record, "created_at": then.strftime("%Y-%m-%dT%H:%M:%SZ")}))


class _Registry(_LostMidCommand):
    """A target that also answers what its job registry shows."""

    answer: dict = {}

    def query_observed_jobs(self, **_kwargs):  # noqa: ANN003
        if not self.answer:
            raise TransportError("registry unreadable")
        return self.answer


def _lost_run(env: dict, monkeypatch) -> tuple[str, str]:  # noqa: ANN001
    """A declared run whose connection dropped mid-command, its controller since gone."""
    devices = _config_path(env, "devices.toml")
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.TEST]\n", "[devices.TEST]\nobserve_jobs = true\n"), encoding="utf-8")
    monkeypatch.setattr(cli, "make_transport", _Registry)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_INFRA
    run_id = _only_run_id(env["state"])
    _holder_dies(env["state"])
    _age_fences(env["state"], minutes=10)
    return run_id, _run_admission(env, run_id)["request_id"]


def test_a_dead_holders_grant_returns_once_the_registry_shows_its_job_gone(
    admitted, monkeypatch, capsys,
):
    # A killed controller left its device looking full for days, although nothing ran
    # there. The next admission call must see that; the fence still protects the files.
    run_id, request_id = _lost_run(admitted, monkeypatch)
    monkeypatch.setattr(_Registry, "answer", {"status": "ok", "jobs": []})
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"
    assert cli.read_unknown_completion_hazard("proj1")["run_id"] == run_id
    receipt = admitted["state"] / "runs" / run_id / "admission-released.json"
    assert json.loads(receipt.read_text()) == _run_admission(admitted, run_id)
    # Settling it later owes nothing more, and must not fail on the ended grant.
    capsys.readouterr()
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert "admission_release_failed" not in capsys.readouterr().err


def _unclear_row(run_id: str) -> dict:
    """A registry row whose job the target can no longer tell is running or not."""
    return {"job_id": run_id, "project": "proj1", "target": "TEST", "state": "UNKNOWN",
            "source_controller": cli.controller_label()}


def test_another_jobs_unclear_row_does_not_hold_a_dead_runs_grant(admitted, monkeypatch):
    # One leftover row can stay unclear until its target restarts. It made the registry
    # answer "partial", and no dead run on that device got its cores back for days.
    run_id, request_id = _lost_run(admitted, monkeypatch)
    monkeypatch.setattr(_Registry, "answer", {
        "status": "partial", "errors": [], "jobs": [_unclear_row("some-other-run")]})
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"
    assert cli.read_unknown_completion_hazard("proj1")["run_id"] == run_id


def test_a_dead_runs_grant_returns_although_its_journal_folder_was_deleted(
    admitted, monkeypatch, capsys,
):
    # State is safe to delete, and a disk cleanup deleted these folders: without a
    # summary nothing ever asked the target, so the cores stayed taken for good.
    run_id, request_id = _lost_run(admitted, monkeypatch)
    shutil.rmtree(admitted["state"] / "runs" / run_id)
    monkeypatch.setattr(_Registry, "answer", {"status": "ok", "errors": [], "jobs": []})
    # Its records can no longer say it was past environment setup, which registers no
    # job, so it waits out the longest setup allowed.
    _age_fences(admitted["state"], minutes=23 * 60)
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "granted"
    monkeypatch.setattr(cli, "_REGISTRY_RECHECK_SECONDS", 0.0)
    _age_fences(admitted["state"], minutes=25 * 60)
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"
    assert cli.read_unknown_completion_hazard("proj1")["run_id"] == run_id


def test_an_ended_run_can_be_resolved_after_its_journal_folder_was_deleted(
    admitted, monkeypatch, capsys,
):
    # The command remrun's own guidance names must not need the records that are gone,
    # or the project stays fenced and the device short of cores with no way out.
    run_id, request_id = _lost_run(admitted, monkeypatch)
    shutil.rmtree(admitted["state"] / "runs" / run_id)
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert cli.read_unknown_completion_hazard("proj1") is None
    assert admitted["ledger"].status(request_id)["state"] == "released"
    summary = json.loads(
        (admitted["state"] / "runs" / run_id / "summary.json").read_text())
    assert summary["unknown_resolution"]["action"] == "confirmed-ended"
    # A run no fence names is still refused: there is nothing to resolve.
    assert main(["resolve-unknown", run_id[:-6] + "ffffff", "--confirmed-ended"]) != EXIT_OK


@pytest.mark.parametrize("why", [
    "running", "unreadable", "partial", "bad row", "unclear", "just launched", "alive",
    "setup", "unobserved"])
def test_a_grant_stays_while_its_command_may_be_running(admitted, monkeypatch, why):
    run_id, request_id = _lost_run(admitted, monkeypatch)
    gone = {"status": "ok", "jobs": []}
    job = {"job_id": run_id, "project": "proj1", "target": "TEST", "state": "RUNNING",
           "source_controller": cli.controller_label()}
    answer = {"running": {"status": "ok", "jobs": [job]}, "unreadable": {},
              "partial": {"status": "partial", "jobs": []},
              # A row that could not be read may be this run's.
              "bad row": {"status": "partial", "errors": [{"kind": "invalid"}], "jobs": []},
              "unclear": {"status": "partial", "errors": [],
                          "jobs": [_unclear_row(run_id)]}}.get(why, gone)
    monkeypatch.setattr(_Registry, "answer", answer)
    if why == "just launched":  # it may not have registered yet
        _age_fences(admitted["state"], minutes=0)
    if why == "setup":  # it runs on the target but registers no job
        path = admitted["state"] / "runs" / run_id / "summary.json"
        path.write_text(json.dumps({**json.loads(path.read_text()), "phase": "bootstrap"}))
    if why == "unobserved":  # the registry of a target that observes nothing proves nothing
        devices = _config_path(admitted, "devices.toml")
        devices.write_text(devices.read_text(encoding="utf-8").replace(
            "observe_jobs = true\n", ""), encoding="utf-8")
    if why == "alive":
        _holder_becomes(admitted["state"], os.getpid())
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "granted"


def test_a_job_still_running_is_not_looked_for_by_every_new_run(admitted, monkeypatch):
    # A detached job can run for hours, and an unreachable target takes 30 s to say so:
    # every remrun started meanwhile would pay for the question again.
    run_id, request_id = _lost_run(admitted, monkeypatch)
    asked: list[float] = []

    class Counting(_Registry):
        def query_observed_jobs(self, **_kwargs):  # noqa: ANN003
            asked.append(time.time())
            raise TransportError("registry unreadable")

    monkeypatch.setattr(cli, "make_transport", Counting)
    for _ in range(3):
        assert main(["admit", "list"]) == EXIT_OK
    assert len(asked) == 1
    monkeypatch.setattr(cli, "_REGISTRY_RECHECK_SECONDS", 0.0)
    monkeypatch.setattr(cli, "make_transport", _Registry)
    monkeypatch.setattr(_Registry, "answer", {"status": "ok", "jobs": []})
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


def test_a_process_killed_while_queued_leaves_no_grant_behind(admitted, monkeypatch):
    # Another request's poll grants the head of the queue, so a run killed while it waited
    # could be granted afterwards, with no run, fence or process to ever give it back.
    _hold(admitted["ledger"])
    client = AdmissionClient(load_config(), None)
    queued = AdmissionRequest(request_id="run-dead-0", device="TEST", root_project="proj1",
                              owner_thread="t1", cpu_cores=4)
    client.hold(queued)
    assert client.acquire(queued)["state"] == "waiting"
    admitted["ledger"].release("holder-TEST")
    _holder_dies(admitted["state"])
    admitted["ledger"].promote("TEST", DeviceFacts("TEST", time.time(), 8, 16384, 8, 16384))
    assert admitted["ledger"].status("run-dead-0")["state"] == "granted"

    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status("run-dead-0")["state"] == "released"
    assert not _held(admitted["state"])


def test_a_finished_run_leaves_no_holder_record(admitted, monkeypatch):
    _install_fake(monkeypatch)
    assert main(["run", "TEST", "--cpu", "4", "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK
    assert not _held(admitted["state"])


# --- work started on this machine ----------------------------------------------------

@pytest.fixture()
def at_home(admitted, monkeypatch):
    """This controller is the configured device TEST."""
    for module in (cli, admission):
        monkeypatch.setattr(module, "local_device", lambda config: config.devices["TEST"])
    return admitted


def test_declared_local_work_waits_its_turn_and_gives_it_back(at_home, monkeypatch, capsys):
    # Work started here by several agents used to pile onto the machine in use, while
    # admission, which only `run` asked, believed it idle.
    _hold(at_home["ledger"])
    ran = at_home["project"] / "ran.txt"

    def poll(_seconds: float) -> None:
        assert not ran.exists()
        at_home["ledger"].release("holder-TEST")

    monkeypatch.setattr(admission, "_sleep", poll)
    during = (f"{WRITE_RAN}; import sqlite3, sys; "
              "db = sqlite3.connect(sys.argv[1]); "
              "print(db.execute('select device, root_project, cpu_cores, label from requests "
              "where state=?', ('granted',)).fetchall())")
    code = main(["observe", "--cpu", "3", "--label", "local tests", "--admission-wait", "60",
                 "--", sys.executable, "-c", during, str(at_home["ledger"].path)])
    assert code == EXIT_OK and ran.exists()
    assert "admission_waiting" in capsys.readouterr().err
    assert at_home["ledger"].list_requests() == []
    assert not _held(at_home["state"])


def test_declared_local_work_that_gets_no_turn_does_not_run(at_home):
    _hold(at_home["ledger"])
    assert main(["observe", "--cpu", "3", "--", sys.executable, "-c", WRITE_RAN]) \
        == EXIT_ADMISSION_WAITING
    assert not (at_home["project"] / "ran.txt").exists()


def test_local_work_returns_its_grant_and_status_when_it_fails(at_home):
    assert main(["observe", "--cpu", "3", "--", sys.executable, "-c",
                 "raise SystemExit(7)"]) == 7
    assert at_home["ledger"].list_requests() == []


def test_undeclared_local_work_never_touches_admission(at_home, monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("undeclared work used admission")

    monkeypatch.setattr(admission, "AdmissionClient", forbidden)
    assert main(["observe", "--", sys.executable, "-c", WRITE_RAN]) == EXIT_OK


def test_a_command_outlives_a_killed_observe_and_keeps_its_cores(at_home, tmp_path):
    # The command goes on running when remrun is killed. Its grant used to be swept as if
    # nothing had been launched, and the next job was let in beside it.
    driver = tmp_path / "driver.py"
    driver.write_text(
        "import sys, time\n"
        "import remrun.admission as admission, remrun.cli as cli\n"
        "for module in (cli, admission):\n"
        "    module.local_device = lambda config: config.devices['TEST']\n"
        "admission.probe_device_facts = lambda device, **_: admission.DeviceFacts(\n"
        "    device.name, time.time(), 8, 16384, 8, 16384)\n"
        "sys.exit(cli.main(['observe', '--cpu', '6', '--', sys.executable, '-c',\n"
        "    'import os, pathlib, time; '\n"
        "    'pathlib.Path(\"pid\").write_text(str(os.getpid())); time.sleep(60)']))\n")
    env = {**os.environ, "PYTHONPATH": str(Path(admission.__file__).resolve().parents[1])}
    remrun = subprocess.Popen([sys.executable, str(driver)], env=env)
    pid_file = at_home["project"] / "pid"
    deadline = time.monotonic() + 60
    while not (pid_file.exists() and pid_file.read_text()) and time.monotonic() < deadline:
        time.sleep(0.05)
    command = int(pid_file.read_text())
    try:
        time.sleep(0.5)  # the hand-over follows the start
        remrun.kill()
        remrun.wait()
        assert main(["admit", "list"]) == EXIT_OK
        assert [item["state"] for item in at_home["ledger"].list_requests()] == ["granted"]
    finally:
        os.kill(command, getattr(signal, "SIGKILL", signal.SIGTERM))
    deadline = time.monotonic() + 30
    while at_home["ledger"].list_requests() and time.monotonic() < deadline:
        assert main(["admit", "list"]) == EXIT_OK
        time.sleep(0.05)
    assert at_home["ledger"].list_requests() == []


def test_local_work_is_recorded_as_the_holder_before_it_runs(at_home):
    # Killed between launching a command and recording it, remrun left cores in use that
    # the next sweep gave away. The command checks the record as its first act. On Windows
    # a virtual environment's python.exe is a launcher, so only "no longer remrun" holds.
    check = ("import os, sqlite3, sys; "
             "((pid,),) = sqlite3.connect(sys.argv[1]).execute('SELECT pid FROM holders'); "
             "sys.exit(pid == int(sys.argv[2]) or os.name == 'posix' and pid != os.getpid())")
    book = at_home["state"] / "admission" / "holders.sqlite3"
    assert main(["observe", "--cpu", "3", "--", sys.executable, "-c", check, str(book),
                 str(os.getpid())]) == 0


@pytest.mark.skipif(os.name != "nt", reason="POSIX starts nothing suspended")
@pytest.mark.parametrize("when", ["before", "after"])
def test_a_windows_command_never_stays_suspended_when_remrun_dies(tmp_path, when):
    # Left suspended, it would be alive, and so hold its grant, for ever. Once let go it
    # is on its own, as it is when remrun is killed later.
    driver = tmp_path / "driver.py"
    driver.write_text(
        "import os, subprocess, sys\n"
        "import remrun.cli as cli\n"
        "def own(pid):\n"
        "    print(pid, flush=True)\n"
        f"    if {when == 'before'}: os._exit(9)\n"
        "cli._popen_owned([sys.executable, '-c', 'import time; time.sleep(120)'], own,\n"
        "                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        "os._exit(9)\n")
    env = {**os.environ, "PYTHONPATH": str(Path(admission.__file__).resolve().parents[1])}
    done = subprocess.run([sys.executable, str(driver)], env=env, capture_output=True,
                          text=True, timeout=60)
    pid = int(done.stdout)
    assert done.returncode == 9, done.stderr
    try:
        deadline = time.monotonic() + (15 if when == "before" else 2)
        while cli_state.pid_liveness(pid) is not False and time.monotonic() < deadline:
            time.sleep(0.05)
        assert cli_state.pid_liveness(pid) is (when == "after")
    finally:
        if when == "after":
            os.kill(pid, signal.SIGTERM)


def test_a_sweep_leaves_a_grant_its_command_claimed_meanwhile(admitted, monkeypatch):
    # The same through the command line: the list is read, then the command takes over.
    client = AdmissionClient(load_config(), None)
    request = AdmissionRequest(request_id="claimed", device="TEST", root_project="proj1",
                               owner_thread="t", cpu_cores=4)
    client.hold(request)
    assert client.acquire(request)["state"] == "granted"
    _holder_dies(admitted["state"])
    listed = admission.holders

    def then_claimed(report):  # noqa: ANN001, ANN202
        found = listed(report)
        admission.hand_over("claimed", os.getpid())
        return found

    monkeypatch.setattr(admission, "holders", then_claimed)
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status("claimed")["state"] == "granted"


def test_a_grant_is_either_taken_over_or_ended_never_both(admitted):
    # A sweep acts on a list it read earlier. In between, the command of a killed remrun
    # may have made the grant its own; ending it then gives cores in use to someone else.
    client = AdmissionClient(load_config(), None)

    def swept_list(name: str) -> admission.Holder:
        client.hold(AdmissionRequest(request_id=name, device="TEST", root_project="proj1",
                                     owner_thread="t", cpu_cores=1))
        _holder_dies(admitted["state"])
        return next(item for item in admission.holders(lambda *_a, **_k: None)
                    if item.request.request_id == name)

    command_first = swept_list("command-first")
    admission.hand_over("command-first", os.getpid())
    assert admission.begin_ending(command_first) is False
    client.forget("command-first")

    sweep_first = swept_list("sweep-first")
    assert admission.begin_ending(sweep_first) is True
    with pytest.raises(AdmissionError, match="was ended before its command ran"):
        admission.hand_over("sweep-first", os.getpid())


def test_local_work_never_starts_on_a_grant_that_was_ended(at_home, monkeypatch):
    granted = admission.admit_first

    def swept(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        document = granted(*args, **kwargs)
        AdmissionClient.forget(document["request_id"])
        return document

    monkeypatch.setattr(admission, "admit_first", swept)
    assert main(["observe", "--cpu", "3", "--", sys.executable, "-c", WRITE_RAN]) != EXIT_OK
    assert not (at_home["project"] / "ran.txt").exists()
    assert at_home["ledger"].list_requests() == []


def test_a_release_that_failed_after_the_run_was_settled_is_made_up_for(
    admitted, monkeypatch,
):
    # The fence is gone and the summary still says "unknown"; the grant would stay held.
    run_id, request_id = _lost_run(admitted, monkeypatch)
    monkeypatch.setattr(AdmissionClient, "release", lambda *_a: (_ for _ in ()).throw(
        AdmissionUnavailable("unreachable")))
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "granted"
    assert main(["admit", "list"]) == EXIT_OK
    assert admitted["ledger"].status(request_id)["state"] == "released"


@pytest.mark.skipif(os.name != "posix", reason="nice is a POSIX device setting")
def test_local_work_runs_at_the_devices_niceness(at_home, monkeypatch):
    devices = _config_path(at_home, "devices.toml")
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.TEST]\n", "[devices.TEST]\nnice = 7\n"), encoding="utf-8")
    lowered: list[int] = []
    monkeypatch.setattr(cli.os, "nice", lowered.append)  # not this test process itself
    assert main(["observe", "--", sys.executable, "-c", "raise SystemExit(5)"]) == 5
    assert lowered == [7]


@pytest.mark.parametrize(("cpu", "ram_gib", "average", "suggest"), [
    (None, None, 400.0, "--cpu 5 --ram-gib 2.5"),  # parallel work nobody declared
    (None, None, 100.0, None),
    (8, 2, 160.0, "--cpu 2 --ram-gib 2.5"),  # holds eight cores, uses under two
    (2, 2, 700.0, "--cpu 9 --ram-gib 2.5"),  # crowds everything admitted beside it
    (8, 4, 640.0, None),
    (4, 7, 320.0, None),
    (4, 8, 320.0, "--cpu 4 --ram-gib 2.5"),  # keeps a small-memory device looking full
])
def test_a_run_is_told_when_its_declaration_does_not_match_its_use(
    cpu, ram_gib, average, suggest,
):
    # Declarations are what every other job's place is decided on, and most were guesses:
    # runs declaring 8 cores averaged under 2, and jobs asking 4 GiB to use 0.4 were
    # refused by a device with idle cores and 1 GiB to give.
    import argparse

    args = argparse.Namespace(cpu=cpu, ram_mib=None if ram_gib is None else ram_gib * 1024)
    telemetry = {"avg_cpu_pct": average, "peak_rss_mb": 2048.0}
    assert (cli._resource_use(args, telemetry, 300.0) or {}).get("suggest") == suggest
    assert cli._resource_use(args, telemetry, 5.0) is None
