from __future__ import annotations

import base64
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("resource")

# _posix_telemetry imports fcntl at module scope, so this module cannot even be
# collected off POSIX. Skip the module rather than aborting the whole run.
pytest.importorskip("fcntl", reason="POSIX-only telemetry surface")

from remrun import _posix_telemetry as telemetry


HELPER = Path(telemetry.__file__).resolve()


def _run(program: str, *, timeout: float = 10.0) -> tuple[subprocess.CompletedProcess, dict]:
    result = subprocess.run(
        [
            sys.executable,
            str(HELPER),
            "--detailed",
            "--",
            sys.executable,
            "-c",
            program,
        ],
        text=True,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    marker = "__REMRUN_TELEMETRY__ "
    payload = json.loads(result.stderr.rsplit(marker, 1)[1].splitlines()[0])
    return result, payload


def test_overlapping_children_report_concurrent_rss_sum_not_largest_child():
    child = "import time; x=bytearray(24*1024*1024); time.sleep(0.65)"
    concurrent = (
        "import subprocess,sys\n"
        f"code={child!r}\n"
        "children=[subprocess.Popen([sys.executable,'-c',code]) for _ in range(2)]\n"
        "[item.wait() for item in children]\n"
    )
    result, payload = _run(concurrent)

    assert result.returncode == 0
    assert payload["memory"]["metric"] == "rss_sum_sampled"
    assert payload["memory"]["sample_interval_ms"] == int(
        telemetry.SAMPLE_INTERVAL_S * 1000
    )
    assert payload["memory"]["sample_count"] >= 2
    assert payload["memory"]["shared_page_semantics"] == "may_double_count"
    # Two simultaneous 24 MiB private buffers plus interpreter RSS must be
    # materially larger than either child by itself.
    assert payload["memory"]["peak_bytes"] > 48 * 1024 * 1024
    assert payload["peak_rss_mb"] == round(payload["memory"]["peak_bytes"] / 1048576, 1)


def test_sequential_children_do_not_report_a_false_simultaneous_sum():
    child = "import time; x=bytearray(24*1024*1024); time.sleep(0.45)"
    sequential = (
        "import subprocess,sys\n"
        f"code={child!r}\n"
        "subprocess.run([sys.executable,'-c',code],check=True)\n"
        "subprocess.run([sys.executable,'-c',code],check=True)\n"
    )
    concurrent = (
        "import subprocess,sys\n"
        f"code={child!r}\n"
        "children=[subprocess.Popen([sys.executable,'-c',code]) for _ in range(2)]\n"
        "[item.wait() for item in children]\n"
    )

    sequential_result, sequential_payload = _run(sequential)
    concurrent_result, concurrent_payload = _run(concurrent)

    assert sequential_result.returncode == concurrent_result.returncode == 0
    assert (
        concurrent_payload["memory"]["peak_bytes"]
        > sequential_payload["memory"]["peak_bytes"] * 1.3
    )


def test_short_job_has_explicit_lower_confidence_coverage():
    result, payload = _run("pass")

    assert result.returncode == 0
    assert payload["memory"]["coverage"] in {
        "short_lived_sampled",
        "short_lived_unobserved",
    }
    assert payload["memory"]["coverage"] != "known_tree_drained"


def test_detached_child_wait_is_bounded_and_direct_exit_is_authoritative():
    program = (
        "import subprocess,sys,time\n"
        "subprocess.Popen([sys.executable,'-c','import time;time.sleep(3)'],"
        " start_new_session=True,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,"
        " stderr=subprocess.DEVNULL)\n"
        "time.sleep(0.3)\n"
        "sys.exit(7)\n"
    )
    result, payload = _run(program, timeout=4.0)

    assert result.returncode == 7
    assert payload["wall_sec"] < 2.0
    assert payload["process_tree_drained"] is False
    assert payload["active_processes_at_cutoff"] >= 1
    assert payload["detached_children_possible"] is True
    assert payload["memory"]["coverage"] == "known_tree_cutoff"


def test_sampler_failure_preserves_command_result_with_explicit_unknown(monkeypatch):
    monkeypatch.setattr(
        telemetry,
        "_processes",
        lambda: (_ for _ in ()).throw(RuntimeError("process table unavailable")),
    )

    rc, payload = telemetry._detailed_run([sys.executable, "-c", "raise SystemExit(5)"])

    assert rc == 5
    assert payload["status"] == "partial"
    assert payload["memory"]["peak_bytes"] is None
    assert payload["memory"]["coverage"] == "sampler_failed"
    assert payload["peak_rss_mb"] is None
    assert payload["cpu"]["cpu_sec"] is not None
    assert payload["cpu"]["coverage"] == "wait4_known_tree_cutoff"
    assert payload["process_tree_drained"] is False
    assert "active_processes_at_cutoff" not in payload


def test_post_command_payload_failure_never_executes_command_twice(
    tmp_path, monkeypatch
):
    marker = tmp_path / "executions.txt"
    program = (
        "from pathlib import Path\n"
        f"p=Path({str(marker)!r})\n"
        "p.write_text(p.read_text()+'x' if p.exists() else 'x')\n"
        "raise SystemExit(9)\n"
    )
    monkeypatch.setattr(
        telemetry.Samples,
        "gpu_payload",
        lambda _self: (_ for _ in ()).throw(RuntimeError("late payload failure")),
    )

    rc, payload = telemetry._detailed_run([sys.executable, "-c", program])

    assert rc == 9
    assert marker.read_text() == "x"
    assert payload["status"] == "unavailable"
    assert payload["memory"]["coverage"] == "sampler_failed"
    assert "after command start" in payload["detail"]


def test_broken_telemetry_stderr_cannot_replace_command_exit(monkeypatch):
    class BrokenStderr:
        def write(self, _value):
            raise OSError("closed stderr")

        def flush(self):
            raise OSError("closed stderr")

    monkeypatch.setattr(
        telemetry,
        "_detailed_run",
        lambda _argv: (7, telemetry._unknown_payload("test")),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["_posix_telemetry.py", "--detailed", "--", "command"],
    )
    monkeypatch.setattr(sys, "stderr", BrokenStderr())

    assert telemetry.main() == 7


@pytest.mark.parametrize(
    "row",
    [
        "0, GPU, nan, 100, 200\n",
        "0, GPU, 101, 100, 200\n",
        "0, GPU, -1, 100, 200\n",
        "0, GPU, 50, -1, 200\n",
        "0, GPU, 50, 201, 200\n",
        "0, GPU, 50, 100, inf\n",
    ],
)
def test_nvidia_parser_rejects_nonfinite_and_out_of_range_values(
    row, monkeypatch
):
    monkeypatch.setattr(telemetry.sys, "platform", "linux")
    monkeypatch.setattr(
        telemetry.subprocess,
        "run",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout=row),
    )

    kind, status, devices = telemetry._gpu_reading()

    assert kind == "unknown"
    assert status == "unavailable"
    assert devices == []


def test_gpu_aggregate_downgrades_after_later_failed_sample(monkeypatch):
    valid = {
        "id": "GPU-a",
        "name": "GPU",
        "util_pct": 25.0,
        "vram_free_bytes": 100,
        "vram_total_bytes": 200,
    }
    readings = iter(
        [
            ("discrete", "measured", [valid]),
            ("unknown", "unavailable", []),
        ]
    )
    monkeypatch.setattr(telemetry, "_gpu_reading", lambda: next(readings))
    samples = telemetry.Samples()

    samples._sample_gpu()
    samples._sample_gpu()
    payload = samples.gpu_payload()

    assert payload["status"] == "partial"
    assert payload["sample_count"] == 2
    assert payload["failed_sample_count"] == 1
    assert payload["max_util_pct"] == 25.0
    assert payload["min_vram_free_bytes"] == 100


def test_unified_gpu_pressure_uses_system_available_memory(monkeypatch):
    samples = telemetry.Samples()
    samples.min_available_bytes = 12_345
    monkeypatch.setattr(
        telemetry,
        "_gpu_reading",
        lambda: (
            "unified",
            "unavailable",
            [
                {
                    "id": "unified",
                    "name": "Apple GPU",
                    "util_pct": None,
                    "vram_free_bytes": None,
                    "vram_total_bytes": None,
                }
            ],
        ),
    )

    samples._sample_gpu()
    payload = samples.gpu_payload()

    assert payload["kind"] == "unified"
    assert payload["status"] == "unavailable"
    assert payload["min_vram_free_bytes"] is None
    assert payload["unified_memory_min_available_bytes"] == 12_345


def test_darwin_host_cpu_reuses_single_host_port(monkeypatch):
    calls = {"mach_host_self": 0, "host_statistics": 0}

    class FakeFunction:
        def __init__(self, function):
            self.function = function
            self.restype = None
            self.argtypes = None

        def __call__(self, *args):
            return self.function(*args)

    class FakeLib:
        def __init__(self):
            self.mach_host_self = FakeFunction(self._mach_host_self)
            self.host_statistics = FakeFunction(self._host_statistics)

        @staticmethod
        def _mach_host_self():
            calls["mach_host_self"] += 1
            return 77

        @staticmethod
        def _host_statistics(_port, _flavor, _values, _count):
            calls["host_statistics"] += 1
            return 0

    fake = FakeLib()
    monkeypatch.setattr(telemetry, "_DARWIN_HOST_PORT", None)
    monkeypatch.setattr(telemetry, "_DARWIN_LIBSYSTEM", fake)

    telemetry._darwin_host_cpu()
    telemetry._darwin_host_cpu()

    assert calls == {"mach_host_self": 1, "host_statistics": 2}


class _FakeDarwinProcessList:
    def __init__(self, estimate: int, count: int) -> None:
        self.estimate = estimate
        self.count = count

    def proc_listallpids(self, buffer, _size):  # noqa: ANN001
        return self.estimate if buffer is None else self.count


@pytest.mark.parametrize(
    ("estimate", "count", "message"),
    [
        (0, 0, "size query failed"),
        (1, 0, "proc_listallpids failed"),
        (1, 65, "result was truncated"),
    ],
)
def test_darwin_process_list_failures_are_not_empty_success(
    monkeypatch, estimate, count, message
):
    monkeypatch.setattr(
        telemetry,
        "_DARWIN_LIBSYSTEM",
        _FakeDarwinProcessList(estimate, count),
    )

    with pytest.raises(RuntimeError, match=message):
        telemetry._darwin_processes()


@pytest.mark.skipif(sys.platform != "darwin", reason="native macOS libproc gate")
def test_darwin_libproc_process_table_reports_current_process():
    rows = telemetry._darwin_processes()
    current = rows[os.getpid()]

    assert current.ppid == os.getppid()
    assert current.pgid > 0
    assert current.rss_bytes > 0
    assert current.identity.startswith(f"{os.getpid()}:")
    assert current.identity != str(os.getpid())


def _guard_payload_from_stderr(stderr: str, token: str) -> dict:
    marker = f"__REMRUN_GUARD_RESULT_{token}__ "
    return json.loads(stderr.rsplit(marker, 1)[1].splitlines()[0])


MIB = 1024**2


def _guard_request(
    state_root: Path,
    *,
    max_command_mib: int = 128,
    min_available_mib: int = 16,
    predicted_rss_bytes: int | None = None,
    explicit_limit_bytes: int | None = None,
    max_jobs: int = 1,
) -> dict[str, object]:
    total, _available = telemetry._host_memory()
    command_fraction = ((max_command_mib + 0.25) * MIB) / total
    reserve_fraction = ((min_available_mib - 0.25) * MIB) / total
    assert 0 < command_fraction < 1
    assert 0 < reserve_fraction < 1
    assert command_fraction + reserve_fraction < 1
    return {
        "schema": 2,
        "op": "reserve",
        "state_root": str(state_root),
        "lease_id": uuid.uuid4().hex,
        "lease_token": uuid.uuid4().hex,
        "predicted_rss_bytes": predicted_rss_bytes,
        "explicit_limit_bytes": explicit_limit_bytes,
        "command_limit_fraction": command_fraction,
        "host_reserve_fraction": reserve_fraction,
        "max_jobs": max_jobs,
        "reservation_ttl_seconds": 120.0,
    }


def _lease_request(payload: dict[str, object], *, op: str = "renew") -> dict[str, object]:
    lease = payload["lease"]
    policy = payload["policy"]
    assert isinstance(lease, dict) and isinstance(policy, dict)
    return {
        "schema": 2,
        "op": op,
        "state_root": lease["state_root"],
        "lease_id": lease["lease_id"],
        "lease_token": lease["lease_token"],
        "allowance_bytes": lease["allowance_bytes"],
        "control_overhead_bytes": lease["control_overhead_bytes"],
        "capacity_bytes": lease["capacity_bytes"],
        "command_limit_fraction": policy["command_limit_fraction"],
        "host_reserve_fraction": policy["host_reserve_fraction"],
        "max_jobs": policy["max_jobs"],
        "reservation_ttl_seconds": policy["reservation_ttl_seconds"],
    }


def _production_lease_request(
    payload: dict[str, object], *, op: str = "renew"
) -> dict[str, object]:
    """Build the post-repair transport lease shape, including limit semantics."""
    request = _lease_request(payload, op=op)
    lease = payload["lease"]
    assert isinstance(lease, dict)
    request.update(
        {
            "allowance_basis": lease.get("allowance_basis"),
            "allocation_rule": lease.get("allocation_rule"),
            "command_limit_bytes": lease.get("command_limit_bytes"),
        }
    )
    return request


def _reserve_guard(
    state_root: Path,
    *,
    max_command_mib: int = 128,
    min_available_mib: int = 16,
    predicted_rss_bytes: int | None = None,
    explicit_limit_bytes: int | None = None,
    max_jobs: int = 1,
) -> dict[str, object]:
    payload = telemetry._handle_admission_request(
        _guard_request(
            state_root,
            max_command_mib=max_command_mib,
            min_available_mib=min_available_mib,
            predicted_rss_bytes=predicted_rss_bytes,
            explicit_limit_bytes=explicit_limit_bytes,
            max_jobs=max_jobs,
        )
    )
    assert payload["status"] == "admitted", payload
    return payload


def _renew_guard(payload: dict[str, object]) -> dict[str, object]:
    renewed = telemetry._handle_admission_request(_production_lease_request(payload))
    assert renewed["status"] == "admitted", renewed
    return renewed


def _ledger_leases(state_root: Path) -> list[dict[str, object]]:
    ledger = state_root / "memory-guard" / "v2" / "ledger.json"
    if not ledger.exists():
        return []
    return json.loads(ledger.read_text(encoding="utf-8"))["leases"]


def test_learned_prediction_over_live_headroom_clips_to_inferred_admission(
    tmp_path: Path, monkeypatch,
) -> None:
    total = 1024 * MIB
    available = 512 * MIB
    monkeypatch.setattr(telemetry, "_host_memory", lambda: (total, available))

    request = _guard_request(
        tmp_path,
        max_command_mib=768,
        min_available_mib=128,
        predicted_rss_bytes=512 * MIB,
    )
    payload = telemetry._handle_admission_request(request)

    assert payload["status"] == "admitted", payload
    lease = payload["lease"]
    assert isinstance(lease, dict)
    assert lease["allowance_basis"] == "learned_profile_live_headroom"
    assert lease["command_limit_enforced"] is False
    assert lease["command_limit_bytes"] is None
    assert lease["learned_allowance_bytes"] == 640 * MIB
    assert lease["predicted_rss_bytes"] == 512 * MIB
    assert lease["live_backed_allowance_bytes"] == lease["allowance_bytes"]
    assert lease["learned_allowance_live_backed"] is False
    assert payload["capacity"]["predicted_rss_bytes"] == 512 * MIB


def test_versioned_private_profile_payload_is_the_only_admission_profile_metric() -> None:
    trusted = telemetry._memory_profile_payload(
        peak_bytes=12 * MIB,
        sample_count=3,
        sampling_complete=True,
        process_tree_drained=True,
        forced_cleanup=False,
    )
    untrusted = telemetry._memory_profile_payload(
        peak_bytes=12 * MIB,
        sample_count=3,
        sampling_complete=False,
        process_tree_drained=True,
        forced_cleanup=False,
    )
    incomplete = telemetry._memory_profile_payload(
        peak_bytes=12 * MIB,
        sample_count=3,
        sampling_complete=True,
        process_tree_drained=False,
        forced_cleanup=False,
    )
    forced = telemetry._memory_profile_payload(
        peak_bytes=12 * MIB,
        sample_count=3,
        sampling_complete=True,
        process_tree_drained=True,
        forced_cleanup=True,
    )

    assert trusted["metric"] == telemetry.MEMORY_PROFILE_METRIC
    assert trusted["shared_page_semantics"] == "excluded"
    assert untrusted["metric"] is None
    assert untrusted["peak_bytes"] is None
    assert incomplete["metric"] is None
    assert incomplete["coverage"] == "tree_not_drained"
    assert forced["metric"] is None
    assert forced["coverage"] == "forced_cleanup"


def test_detailed_guard_sample_records_private_profile_and_drops_stale_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The production detailed sampler must feed the trusted profile path."""
    row = telemetry.ProcessRow(
        pid=123,
        ppid=1,
        rss_bytes=7,
        cpu_sec=0.0,
        identity="123:start",
    )
    private_samples = iter(
        [
            64,
            telemetry._PrivateSampleStale("process exited during private memory read"),
            128,
        ]
    )

    def private_sum(_tree):
        value = next(private_samples)
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(telemetry, "_private_resident_sum", private_sum)
    samples = telemetry.Samples()
    samples._next_pressure_at = float("inf")
    samples._next_gpu_at = float("inf")

    for now in (1.0, 2.0, 3.0):
        telemetry._record_detailed_guard_sample(
            samples,
            [row],
            host_total=1024,
            host_available=900,
            now=now,
        )

    assert samples.private_sampling_complete is True
    assert samples.private_sample_count == 2
    assert samples.peak_private_resident_bytes == 128


def test_detailed_private_profile_marks_stable_read_failure_incomplete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = telemetry.ProcessRow(
        pid=123,
        ppid=1,
        rss_bytes=7,
        cpu_sec=0.0,
        identity="123:start",
    )
    monkeypatch.setattr(
        telemetry,
        "_private_resident_sum",
        lambda _tree: (_ for _ in ()).throw(PermissionError()),
    )
    samples = telemetry.Samples()
    samples._next_pressure_at = float("inf")
    samples._next_gpu_at = float("inf")

    telemetry._record_detailed_guard_sample(
        samples,
        [row],
        host_total=1024,
        host_available=900,
        now=1.0,
    )

    assert samples.private_sampling_complete is False
    assert samples.private_sample_count == 0
    assert samples.peak_private_resident_bytes is None


def _tree(rss: int) -> list[telemetry.ProcessRow]:
    return [telemetry.ProcessRow(pid=123, ppid=1, rss_bytes=rss, cpu_sec=0.0,
                                 identity="123:start")]


def test_private_memory_is_read_rarely_but_never_misses_growth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Reading private memory walks every page the command has mapped. Done at every
    # sample, it cost up to half a core per guarded command on machines short of cores.
    # The learned peak must stay right all the same: a run that needs more than it
    # learned is refused, or admitted beside work it has no room for.
    clock = [100.0]
    monkeypatch.setattr(telemetry.time, "monotonic", lambda: clock[0])
    reads: list[int] = []

    def private_sum(tree: list[telemetry.ProcessRow]) -> int:
        reads.append(tree[0].rss_bytes)
        return tree[0].rss_bytes // 2

    monkeypatch.setattr(telemetry, "_private_resident_sum", private_sum)
    samples = telemetry.Samples()

    def sample(rss: int, times: int) -> None:
        for _ in range(times):
            samples.record_private_tree(_tree(rss))
            clock[0] += telemetry.SAMPLE_INTERVAL_S

    sample(1000, 2)
    assert len(reads) == 2  # a command that ends within a second is still profiled
    sample(1000, 150)
    assert len(reads) <= 2 + 31 / telemetry.PRIVATE_SAMPLE_INTERVAL_S

    # A spike that lasts one sample, between two regular reads.
    clock[0] += 0.01
    samples.record_private_tree(_tree(1000))
    before = len(reads)
    sample(4000, 1)
    sample(1000, 3)
    assert reads[before:before + 1] == [4000]
    assert samples.peak_private_resident_bytes == 2000


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads /proc")
def test_linux_scan_sees_a_process_whose_name_is_not_ascii() -> None:
    # A process may name itself anything. One the scan skipped was outside its guard's
    # memory limit and was not stopped with the rest of its command.
    child = subprocess.Popen(
        [sys.executable, "-c",
         "import time; open('/proc/self/comm', 'wb').write('caf\u00e9) 1 x'.encode()); "
         "print('ready', flush=True); time.sleep(60)"],
        stdout=subprocess.PIPE,
    )
    try:
        assert child.stdout is not None and child.stdout.readline() == b"ready\n"
        row = telemetry._processes()[child.pid]
        assert (row.ppid, row.rss_bytes > 0) == (os.getpid(), True)
        assert telemetry._identity_for_pid(child.pid) == row.identity
    finally:
        child.kill()
        child.wait()


def _guarded_helper_argv(
    payload: dict[str, object],
    *,
    token: str,
    command: list[str],
    telemetry_enabled: bool = False,
    allowance_only: bool = False,
    production_protocol: bool = True,
) -> list[str]:
    lease = payload["lease"]
    assert isinstance(lease, dict)
    lease_request = (
        _production_lease_request(payload)
        if production_protocol
        else _lease_request(payload)
    )
    encoded = base64.urlsafe_b64encode(
        json.dumps(lease_request, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    argv = [sys.executable, str(HELPER)]
    if not allowance_only and (
        not production_protocol or lease.get("command_limit_bytes") is not None
    ):
        argv.extend(["--guard-max-bytes", str(lease["allowance_bytes"])])
    argv.extend([
        "--guard-min-available-bytes",
        str(lease["min_available_bytes"]),
        "--guard-token",
        token,
        "--guard-lease-b64",
        encoded,
    ])
    if telemetry_enabled:
        argv.append("--telemetry")
    return [*argv, "--", *command]


def _run_allowance_only_guard(
    payload: dict[str, object],
    *,
    tmp_path: Path,
    production_protocol: bool = True,
) -> dict[str, object]:
    token = uuid.uuid4().hex
    lease = payload["lease"]
    assert isinstance(lease, dict)
    allocation_mib = max(48, int(lease["allowance_bytes"]) // MIB + 32)
    program = (
        f"import time; x=bytearray({allocation_mib}*1024*1024); "
        "x[::4096]=b'x'*((len(x)+4095)//4096); time.sleep(0.5)"
    )
    result = subprocess.run(
        _guarded_helper_argv(
            payload,
            token=token,
            command=[sys.executable, "-c", program],
            allowance_only=True,
            production_protocol=production_protocol,
        ),
        text=True,
        capture_output=True,
        timeout=8,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return _guard_payload_from_stderr(result.stderr, token)


def test_learned_allowance_is_not_a_process_tree_kill_ceiling(tmp_path: Path):
    state_root = tmp_path / "learned"
    reserved = _renew_guard(
        _reserve_guard(state_root, max_command_mib=128, predicted_rss_bytes=4 * MIB)
    )
    lease = reserved["lease"]
    assert isinstance(lease, dict)
    payload = _run_allowance_only_guard(reserved, tmp_path=tmp_path)

    assert payload["status"] == "ok"
    assert payload["command_limit_enforced"] is False
    assert payload["max_command_bytes"] is None
    assert payload["enforced_command_limit_bytes"] is None
    assert payload["peak_command_bytes"] > int(lease["allowance_bytes"])
    assert _ledger_leases(state_root) == []


def test_unprofiled_allowance_is_not_a_process_tree_kill_ceiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    real_host_memory = telemetry._host_memory
    total, _available = real_host_memory()
    reserve = 16 * MIB
    # Constrain only admission sizing. The runtime helper sees the real,
    # healthy host counters, proving the allowance is not a kill threshold.
    monkeypatch.setattr(
        telemetry, "_host_memory", lambda: (total, reserve + 1024 * MIB)
    )
    reserved = _reserve_guard(
        tmp_path / "unprofiled", max_command_mib=128, min_available_mib=16
    )
    monkeypatch.setattr(telemetry, "_host_memory", real_host_memory)
    lease = reserved["lease"]
    assert isinstance(lease, dict)
    assert lease["allowance_basis"] == "unprofiled_available_backed"
    payload = _run_allowance_only_guard(reserved, tmp_path=tmp_path)

    assert payload["status"] == "ok"
    assert payload["command_limit_enforced"] is False
    assert payload["max_command_bytes"] is None
    assert payload["enforced_command_limit_bytes"] is None
    assert payload["peak_command_bytes"] > int(lease["allowance_bytes"])


def test_explicit_limit_above_ceiling_terminates(tmp_path: Path):
    state_root = tmp_path / "explicit"
    reserved = _renew_guard(
        _reserve_guard(
            state_root,
            max_command_mib=32,
            explicit_limit_bytes=32 * MIB,
        )
    )
    token = uuid.uuid4().hex
    program = (
        "import time; x=bytearray(64*1024*1024); "
        "x[::4096]=b'x'*((len(x)+4095)//4096); time.sleep(10)"
    )
    result = subprocess.run(
        _guarded_helper_argv(
            reserved,
            token=token,
            command=[sys.executable, "-c", program],
            production_protocol=True,
        ),
        text=True,
        capture_output=True,
        timeout=8,
        check=False,
    )
    payload = _guard_payload_from_stderr(result.stderr, token)

    assert result.returncode == 125
    assert payload["status"] == "terminated"
    assert payload["reason"] == "command_memory_limit"
    assert payload["command_limit_enforced"] is True
    assert payload["max_command_bytes"] == 32 * MIB
    assert payload["enforced_command_limit_bytes"] == 32 * MIB
    assert _ledger_leases(state_root) == []


@pytest.mark.parametrize("basis", ["explicit", "learned", "unprofiled"])
def test_host_reserve_termination_applies_to_every_allowance_basis(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, basis: str
):
    real_host_memory = telemetry._host_memory
    total, _available = real_host_memory()
    state_root = tmp_path / basis
    if basis == "explicit":
        reserved = _reserve_guard(
            state_root, max_command_mib=128, explicit_limit_bytes=128 * MIB
        )
    elif basis == "learned":
        reserved = _reserve_guard(
            state_root, max_command_mib=128, predicted_rss_bytes=4 * MIB
        )
    else:
        reserve = 16 * MIB
        monkeypatch.setattr(
            telemetry, "_host_memory", lambda: (total, reserve + 1024 * MIB)
        )
        reserved = _reserve_guard(
            state_root, max_command_mib=128, min_available_mib=16
        )
        monkeypatch.setattr(telemetry, "_host_memory", real_host_memory)

    lease = reserved["lease"]
    assert isinstance(lease, dict)
    reserve_bytes = int(lease["min_available_bytes"])
    # The guard performs one initial read, one claim read, and three reads in
    # the claim transaction before its first post-launch sample. The sixth
    # read is the deliberate runtime reserve violation.
    readings = iter([(total, total)] * 5 + [(total, reserve_bytes)])
    monkeypatch.setattr(telemetry, "_host_memory", lambda: next(readings))
    token = uuid.uuid4().hex
    lease_request = _production_lease_request(reserved)
    max_command_bytes = (
        int(lease["command_limit_bytes"])
        if basis == "explicit"
        else None
    )
    rc = telemetry._guarded_run(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        max_command_bytes=max_command_bytes,
        min_available_bytes=reserve_bytes,
        token=token,
        detailed=False,
        telemetry=False,
        lease_request=lease_request,
    )
    payload = _guard_payload_from_stderr(capsys.readouterr().err, token)

    assert rc == 125
    assert payload["status"] == "terminated"
    assert payload["reason"] == "host_memory_reserve"
    assert payload["command_limit_enforced"] is (basis == "explicit")
    assert _ledger_leases(state_root) == []


def test_guard_refuses_low_initial_host_memory_before_user_code(
    tmp_path, monkeypatch, capsys
):
    state_root = tmp_path / "state"
    reserved = _reserve_guard(state_root)
    lease = reserved["lease"]
    assert isinstance(lease, dict)
    marker = tmp_path / "must-not-run.txt"
    total = int(lease["host_total_bytes"])
    reserve = int(lease["min_available_bytes"])
    monkeypatch.setattr(telemetry, "_host_memory", lambda: (total, reserve))
    token = uuid.uuid4().hex

    rc = telemetry._guarded_run(
        [sys.executable, "-c", f"open({str(marker)!r},'w').write('ran')"],
        max_command_bytes=None,
        min_available_bytes=reserve,
        token=token,
        detailed=False,
        telemetry=False,
        lease_request=_production_lease_request(reserved),
    )

    payload = _guard_payload_from_stderr(capsys.readouterr().err, token)
    assert rc == 125
    assert payload["status"] == "refused"
    assert payload["reason"] == "host_memory_reserve"
    assert payload["command_started"] is False
    assert not marker.exists()
    assert _ledger_leases(state_root) == []


def test_guard_refuses_when_initial_host_memory_read_is_unavailable(
    tmp_path, monkeypatch, capsys
):
    state_root = tmp_path / "state"
    reserved = _reserve_guard(state_root)
    lease = reserved["lease"]
    assert isinstance(lease, dict)
    marker = tmp_path / "must-not-run.txt"
    monkeypatch.setattr(
        telemetry,
        "_host_memory",
        lambda: (_ for _ in ()).throw(OSError("host counters unavailable")),
    )
    token = uuid.uuid4().hex

    rc = telemetry._guarded_run(
        [sys.executable, "-c", f"open({str(marker)!r},'w').write('ran')"],
        max_command_bytes=None,
        min_available_bytes=int(lease["min_available_bytes"]),
        token=token,
        detailed=False,
        telemetry=False,
        lease_request=_production_lease_request(reserved),
    )

    payload = _guard_payload_from_stderr(capsys.readouterr().err, token)
    assert rc == 125
    assert payload["status"] == "refused"
    assert payload["reason"] == "guard_initialization_failed"
    assert payload["command_started"] is False
    assert not marker.exists()
    assert _ledger_leases(state_root) == []


def test_guard_sampling_failure_after_launch_kills_instead_of_waiting(
    tmp_path, monkeypatch, capsys
):
    state_root = tmp_path / "state"
    reserved = _reserve_guard(state_root)
    lease = reserved["lease"]
    assert isinstance(lease, dict)
    child_pid_file = tmp_path / "child.pid"
    real_processes = telemetry._processes

    def processes():
        if child_pid_file.exists():
            raise RuntimeError("process table unavailable")
        return real_processes()

    monkeypatch.setattr(telemetry, "_processes", processes)
    token = uuid.uuid4().hex
    started = time.monotonic()
    rc = telemetry._guarded_run(
        [
            sys.executable,
            "-c",
            (
                "import os,time,pathlib;"
                f"pathlib.Path({str(child_pid_file)!r}).write_text(str(os.getpid()));"
                "time.sleep(10)"
            ),
        ],
        max_command_bytes=None,
        min_available_bytes=int(lease["min_available_bytes"]),
        token=token,
        detailed=False,
        telemetry=False,
        lease_request=_production_lease_request(reserved),
    )
    elapsed = time.monotonic() - started

    payload = _guard_payload_from_stderr(capsys.readouterr().err, token)
    assert rc == 125
    assert elapsed < 6.0
    assert payload["status"] == "failed_safe"
    assert payload["reason"] == "enforcement_sampling_failed"
    assert payload["cleanup_complete"] is True
    if child_pid_file.exists():
        pid = int(child_pid_file.read_text())
        for _ in range(50):
            if telemetry._identity_for_pid(pid) is None:
                break
            time.sleep(0.02)
        assert telemetry._identity_for_pid(pid) is None
    assert _ledger_leases(state_root) == []


def test_guard_reports_failed_safe_when_process_tree_drain_is_unverified(
    tmp_path, monkeypatch, capsys
):
    state_root = tmp_path / "state"
    reserved = _reserve_guard(
        state_root, max_command_mib=64, explicit_limit_bytes=2 * MIB
    )
    lease = reserved["lease"]
    assert isinstance(lease, dict)
    monkeypatch.setattr(telemetry, "_terminate_guarded_tree", lambda *_args: False)
    token = uuid.uuid4().hex

    rc = telemetry._guarded_run(
        [sys.executable, "-c", "import time; x=bytearray(8*1024*1024); time.sleep(30)"],
        max_command_bytes=int(lease["allowance_bytes"]),
        min_available_bytes=int(lease["min_available_bytes"]),
        token=token,
        detailed=False,
        telemetry=False,
        lease_request=_production_lease_request(reserved),
    )

    payload = _guard_payload_from_stderr(capsys.readouterr().err, token)
    assert rc == 125
    assert payload["status"] == "failed_safe"
    assert payload["reason"] == "termination_cleanup_failed"
    assert payload["trigger_reason"] == "command_memory_limit"
    assert payload["cleanup_complete"] is False
    leases = _ledger_leases(state_root)
    assert len(leases) == 1 and leases[0]["state"] == "quarantined"
    pgid = int(leases[0]["pgid"])
    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        os.waitpid(pgid, 0)
    except (ChildProcessError, ProcessLookupError):
        pass
    for _ in range(100):
        if not telemetry._group_alive(pgid):
            break
        time.sleep(0.02)
    later = _reserve_guard(
        state_root, max_command_mib=64, predicted_rss_bytes=MIB
    )
    assert later["stale_reaped"] == 1


def test_guard_threshold_terminates_allocating_descendant_and_reports_result(tmp_path):
    state_root = tmp_path / "state"
    reserved = _renew_guard(
        _reserve_guard(
            state_root,
            max_command_mib=32,
            explicit_limit_bytes=32 * MIB,
        )
    )
    token = uuid.uuid4().hex
    pid_file = tmp_path / "grandchild.pid"
    child_code = (
        "import os,time,pathlib;"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()));"
        "x=bytearray(48*1024*1024);"
        "x[::4096]=b'x'*((len(x)+4095)//4096);"
        "time.sleep(10)"
    )
    parent_code = (
        "import subprocess,sys,time;"
        f"subprocess.Popen([sys.executable,'-c',{child_code!r}]);"
        "time.sleep(10)"
    )
    result = subprocess.run(
        _guarded_helper_argv(
            reserved,
            token=token,
            command=[sys.executable, "-c", parent_code],
        ),
        text=True,
        capture_output=True,
        timeout=8,
        check=False,
    )

    payload = _guard_payload_from_stderr(result.stderr, token)
    assert result.returncode == 125
    assert payload["status"] == "terminated"
    assert payload["reason"] == "command_memory_limit"
    assert payload["peak_command_bytes"] >= 32 * MIB
    assert payload["cleanup_complete"] is True
    if pid_file.exists():
        pid = int(pid_file.read_text())
        for _ in range(50):
            if telemetry._identity_for_pid(pid) is None:
                break
            time.sleep(0.02)
        assert telemetry._identity_for_pid(pid) is None
    assert _ledger_leases(state_root) == []


def test_guard_cleans_fast_parent_same_group_child_before_return(tmp_path):
    state_root = tmp_path / "state"
    reserved = _renew_guard(_reserve_guard(state_root, max_command_mib=128))
    token = uuid.uuid4().hex
    pid_file = tmp_path / "orphaned-child.pid"
    child_code = (
        "import os,time,pathlib;"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()));"
        "time.sleep(10)"
    )
    parent_code = (
        "import os,subprocess,sys;"
        "subprocess.Popen("
        f"[sys.executable,'-c',{child_code!r}],"
        "stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,"
        "stderr=subprocess.DEVNULL,close_fds=True);"
        "os._exit(0)"
    )

    result = subprocess.run(
        _guarded_helper_argv(
            reserved,
            token=token,
            command=[sys.executable, "-c", parent_code],
        ),
        text=True,
        capture_output=True,
        timeout=8,
        check=False,
    )

    payload = _guard_payload_from_stderr(result.stderr, token)
    assert result.returncode == 0
    assert payload["status"] == "ok"
    assert payload["command_exit_code"] == 0
    assert payload["forced_descendant_cleanup"] is True
    assert payload["cleanup_complete"] is True
    assert pid_file.exists()
    pid = int(pid_file.read_text())
    for _ in range(50):
        if telemetry._identity_for_pid(pid) is None:
            break
        time.sleep(0.02)
    assert telemetry._identity_for_pid(pid) is None
    assert _ledger_leases(state_root) == []


def test_guard_preserves_real_exit_and_emits_telemetry_when_not_triggered(tmp_path):
    state_root = tmp_path / "state"
    reserved = _renew_guard(_reserve_guard(state_root, max_command_mib=128))
    token = uuid.uuid4().hex
    result = subprocess.run(
        _guarded_helper_argv(
            reserved,
            token=token,
            telemetry_enabled=True,
            command=[sys.executable, "-c", "print('guarded'); raise SystemExit(7)"],
        ),
        text=True,
        capture_output=True,
        timeout=8,
        check=False,
    )

    payload = _guard_payload_from_stderr(result.stderr, token)
    assert result.returncode == 7
    assert result.stdout == "guarded\n"
    assert payload["status"] == "ok"
    assert payload["command_exit_code"] == 7
    assert payload["sample_count"] >= 1
    assert "__REMRUN_TELEMETRY__ " in result.stderr
    assert _ledger_leases(state_root) == []


def test_guard_preserves_shell_signal_exit_semantics(tmp_path):
    state_root = tmp_path / "state"
    reserved = _renew_guard(_reserve_guard(state_root, max_command_mib=128))
    token = uuid.uuid4().hex
    result = subprocess.run(
        _guarded_helper_argv(
            reserved,
            token=token,
            command=[
                sys.executable,
                "-c",
                "import os,signal; os.kill(os.getpid(), signal.SIGTERM)",
            ],
        ),
        text=True,
        capture_output=True,
        timeout=8,
        check=False,
    )

    payload = _guard_payload_from_stderr(result.stderr, token)
    assert result.returncode == 128 + signal.SIGTERM
    assert payload["status"] == "ok"
    assert payload["command_exit_code"] == 128 + signal.SIGTERM
    assert payload["helper_exit_code"] == 128 + signal.SIGTERM
    assert _ledger_leases(state_root) == []


# --- the helper leads the job's process group --------------------------------
#
# Some SSH servers run a session's command inside the server's own process group,
# so "the job's group" was the server's: signalling it ended unrelated sessions.
# The top-level helper must lead a group of its own, except under a controlling
# terminal, where terminal hangup/interrupt delivery has to stay as it was.

_SESSION_LEADER = (
    "import fcntl,os,subprocess,sys,termios,time\n"
    "tty, marker = sys.argv[1], sys.argv[2]\n"
    "if tty:\n"
    "    fd = os.open(tty, os.O_RDWR)\n"
    "    fcntl.ioctl(fd, termios.TIOCSCTTY, 0)\n"
    "p = subprocess.Popen(sys.argv[3:], stdin=subprocess.DEVNULL)\n"
    "deadline = time.monotonic() + 20\n"
    "while not os.path.exists(marker) and p.poll() is None and time.monotonic() < deadline:\n"
    "    time.sleep(0.01)\n"
    "print(os.getpgrp(), os.getpgid(p.pid), p.pid, flush=True)\n"
    "sys.exit(p.wait())\n"
)


def _helper_group(tmp_path: Path, build, *, terminal: bool = False) -> tuple[int, int, int]:  # noqa: ANN001
    """(session leader's group, helper's group, helper pid), read once the command runs.

    The helper is a non-leader child of a fresh session leader, which is how an SSH
    server that does not create a session per command starts it.
    """
    marker = tmp_path / f"started-{uuid.uuid4().hex}"
    probe = [
        sys.executable, "-c",
        f"import pathlib,time; pathlib.Path({str(marker)!r}).write_text('x'); time.sleep(0.5)",
    ]
    master = slave = None
    tty = ""
    if terminal:
        master, slave = os.openpty()
        tty = os.ttyname(slave)
    try:
        result = subprocess.run(
            [sys.executable, "-c", _SESSION_LEADER, tty, str(marker), *build(probe)],
            start_new_session=True, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=30, check=False,
        )
    finally:
        for fd in (master, slave):
            if fd is not None:
                os.close(fd)
    assert result.returncode == 0, result.stderr
    leader_group, helper_group, helper_pid = map(int, result.stdout.splitlines()[0].split())
    return leader_group, helper_group, helper_pid


def _assert_private_group_only_without_terminal(tmp_path: Path, build) -> None:  # noqa: ANN001
    leader_group, helper_group, helper_pid = _helper_group(tmp_path, build)
    assert helper_group == helper_pid
    assert helper_group != leader_group
    leader_group, helper_group, _pid = _helper_group(tmp_path, build, terminal=True)
    assert helper_group == leader_group


def test_detailed_helper_leads_its_own_process_group(tmp_path: Path):
    _assert_private_group_only_without_terminal(
        tmp_path, lambda probe: [sys.executable, str(HELPER), "--detailed", "--", *probe]
    )


def test_guarded_helper_leads_its_own_process_group(tmp_path: Path):
    def build(probe: list[str]) -> list[str]:
        reserved = _renew_guard(
            _reserve_guard(tmp_path / f"state-{uuid.uuid4().hex}", max_command_mib=128)
        )
        return _guarded_helper_argv(reserved, token=uuid.uuid4().hex, command=probe)

    _assert_private_group_only_without_terminal(tmp_path, build)


def test_legacy_telemetry_sampler_leads_its_own_process_group(tmp_path: Path):
    from remrun.transport import _POSIX_TELEMETRY_SAMPLER

    _assert_private_group_only_without_terminal(
        tmp_path, lambda probe: [sys.executable, "-c", _POSIX_TELEMETRY_SAMPLER, "--", *probe]
    )


def test_guarded_observed_job_reports_the_cancelled_command_exit(tmp_path: Path):
    """A durable guarded run is guard -> observer -> command. Cancelling the observer's
    group must surface as the command's own signal exit with the guard clean, so the
    ordinary finalization reports the command's exit instead of a guard failure."""
    from remrun import _job_observer as observer
    from remrun.job_observation import JobObservation

    state_root = tmp_path / "state"
    observer_root = tmp_path / "observer"
    reserved = _renew_guard(_reserve_guard(state_root, max_command_mib=128))
    token = uuid.uuid4().hex
    command = [sys.executable, "-S", "-c", "import time; time.sleep(60)"]
    item = JobObservation.for_command(
        job_id="run-guarded", project="example-project", target="POSIXBOX",
        phase="command", command=command, source_controller="CTRL",
    )
    observed = [
        sys.executable, "-S", str(Path(observer.__file__)), "run",
        "--state-root", str(observer_root), "--metadata-b64", item.encoded(), "--", *command,
    ]
    guarded = subprocess.Popen(
        _guarded_helper_argv(reserved, token=token, command=observed),
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 10
        while True:
            records, _ = observer._read_records(observer_root)
            if records and int(records[0]["root_pid"]) != int(records[0]["owner_pid"]):
                break
            assert time.monotonic() < deadline, "guarded observed job did not start"
            time.sleep(0.02)
        cancel = subprocess.run(
            [sys.executable, "-S", str(Path(observer.__file__)), "cancel",
             "--state-root", str(observer_root), "--metadata-b64", item.encoded()],
            capture_output=True, text=True, timeout=20, check=False,
        )
        assert cancel.returncode == 0, cancel.stderr
        _out, err = guarded.communicate(timeout=20)
        payload = _guard_payload_from_stderr(err, token)
        assert guarded.returncode == 128 + signal.SIGTERM
        assert payload["status"] == "ok"
        assert payload["command_exit_code"] == 128 + signal.SIGTERM
        assert _ledger_leases(state_root) == []
    finally:
        if guarded.poll() is None:
            os.killpg(guarded.pid, signal.SIGKILL)
            guarded.wait(timeout=5)
        for row in observer._read_records(observer_root)[0]:
            try:
                os.killpg(int(row["owner_key"]), signal.SIGKILL)
            except (ProcessLookupError, PermissionError, ValueError):
                pass
