"""One arbitrary configured workflow through every supported fleet boundary."""
from __future__ import annotations

import json
import os
import socket
import sys
from pathlib import Path

from remrun.config import RemrunConfig
from remrun.fleet import adapters, cli, dispatcher, executor, placement, probes, queue as queue_mod
from remrun.fleet.models import DeviceSnapshot
from remrun.fleet.prepared import as_fleet_task, prepare_task_job
from remrun.fleet.queue import FleetQueue
from remrun.fleet.resources import ResourceView
from remrun.fleet.task_contract import resolve_task_spec
from remrun.models import Device
from remrun.output import Reporter
from remrun.transport import ExecResult, ProbeResult


def _definition(worker: Path, output_root: Path) -> dict:
    return {
        "input": {"mode": "files", "extensions": [".zot"], "split": "per-item",
                  "file_identity": "sha256"},
        "prepare": {"mode": "none"},
        "routing": {"requirements": ["zot.v1"], "requirements_by_option": {
            "quality": {"compact": [], "archival": ["zot.archive"]},
        }},
        "execution": {"batching": "compatible", "replay": "at-most-once-v1"},
        "cost": {"measure": "input-bytes", "unit": "bytes", "divisor": 1,
                 "bucket_options": ["quality"]},
        "output": {"reservation": "content-work-stem-v1", "allow_root_override": False,
                   "verification": "none"},
        "completion": {"protocol": "item-result-v2", "evidence": "always",
                       "companion": "forbidden", "allowed_publication": ["produced"],
                       "unstructured_memory": "ignore"},
        "options": {"quality": {"type": "string", "required": False,
                                  "default": "compact", "values": ["compact", "archival"]}},
        "adapters": {"LOCAL_SIM": {
            "engine": "zot-engine", "argv": ["python", str(worker), "{opt:quality}"],
            "output_root": str(output_root), "pool": False, "memory_kind": "cpu",
            "capability_paths": [str(worker)], "provides": ["zot.v1", "zot.archive"],
        }},
    }


def _config(
    tmp_path: Path, task: dict, *, sync_roots: dict | None = None,
) -> RemrunConfig:
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim", "os": "windows" if os.name == "nt" else "posix",
        "address_candidates": ["localhost"],
        "remote_python": sys.executable,
        "project_root": str(tmp_path / "remote"), "cache_root": str(tmp_path / "cache"),
        "state_root": str(tmp_path / "device-state"), "max_jobs": 1,
    })
    return RemrunConfig(
        repo_root=tmp_path, defaults={"fleet": {"pools": {}}},
        devices={"LOCAL_SIM": device}, project_roots={}, offload={},
        fleet_tasks={"zotomatic": task}, sync_roots=sync_roots or {},
    )


def test_output_is_not_certified_new_against_a_failed_baseline_snapshot(
    tmp_path, monkeypatch,
) -> None:
    """A failed pre-run snapshot is unknown, not empty: once the probe recovers, a file
    left by an earlier run would otherwise be certified as this run's new output."""
    output_root = tmp_path / "outputs"
    output_root.mkdir()
    (output_root / "earlier.zout").write_text("from an earlier run", encoding="utf-8")
    worker = tmp_path / "worker.py"
    worker.write_text("raise SystemExit(0)\n", encoding="utf-8")
    definition = _definition(worker, output_root)
    definition["output"].update({
        "verification": "mapped-tree-change-v1", "missing_mapping": "final",
        "no_change": "final",
    })
    config = _config(tmp_path, definition, sync_roots={"outputs": {"default": str(output_root)}})
    spec = resolve_task_spec("zotomatic", definition, devices=config.devices, repo_root=tmp_path)
    source = tmp_path / "input.zot"
    source.write_bytes(b"one")
    head = as_fleet_task(prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)]), spec)
    real_make_transport = dispatcher.make_transport
    snapshots = 0

    def baseline_probe_drops(device):  # noqa: ANN001
        nonlocal snapshots
        snapshots += 1
        transport = real_make_transport(device)
        if snapshots == 1:
            transport.probe = lambda: ProbeResult(False, None, "connection dropped")
        return transport

    monkeypatch.setattr(dispatcher, "make_transport", baseline_probe_drops)
    baseline = dispatcher._remote_output_mtimes(config, "LOCAL_SIM", head)
    verify = dispatcher._verify_batch_output(
        config, "LOCAL_SIM", head, Reporter(json_events=False), baseline,
    )

    assert verify["status"] == "skip" and "new_files" not in verify
    assert "not verified" in verify["detail"]
    assert baseline is None


def test_an_output_root_replaced_by_a_file_fails_a_contract_that_requires_output(
    tmp_path, monkeypatch,
) -> None:
    """A mapped output root that a run replaced with a regular file holds no output. When
    the contract requires new output, verification must fail the batch, never treat the
    root as unknown and let the worker's own success through."""
    output_root = tmp_path / "outputs"
    output_root.mkdir()
    worker = tmp_path / "worker.py"
    worker.write_text("raise SystemExit(0)\n", encoding="utf-8")
    definition = _definition(worker, output_root)
    definition["output"].update({
        "verification": "mapped-tree-change-v1", "missing_mapping": "final",
        "no_change": "final",
    })
    config = _config(tmp_path, definition, sync_roots={"outputs": {"default": str(output_root)}})
    spec = resolve_task_spec("zotomatic", definition, devices=config.devices, repo_root=tmp_path)
    source = tmp_path / "input.zot"
    source.write_bytes(b"one")
    head = as_fleet_task(prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)]), spec)

    baseline = dispatcher._remote_output_mtimes(config, "LOCAL_SIM", head)
    output_root.rmdir()
    output_root.write_text("not a directory", encoding="utf-8")
    verify = dispatcher._verify_batch_output(
        config, "LOCAL_SIM", head, Reporter(json_events=False), baseline,
    )

    assert baseline == {}
    assert verify["status"] == "final"


def test_novel_name_submits_claims_executes_closes_and_validates(
    tmp_path, monkeypatch,
) -> None:
    output_root = tmp_path / "outputs"
    output_root.mkdir()
    worker = tmp_path / "worker.py"
    worker.write_text(
        "import json,os,pathlib,sys\n"
        "m=json.loads(pathlib.Path(os.environ['REMRUN_BATCH_MANIFEST']).read_text())\n"
        "assert sys.argv[1]=='compact'\n"
        "i=m['items'][0]; out=i['reservations'][0]['stem']+'.zout'\n"
        "(pathlib.Path(m['output_root'])/out).write_text('ok')\n"
        "r={'schema':2,'batch_id':m['batch_id'],'spec_id':m['spec_id'],"
        "'adapter_id':m['adapter_id'],'items':[{'job_id':i['job_id'],"
        "'prepared_id':i['prepared_id'],'index':i['index'],'outcome':'succeeded',"
        "'disposition':'none','retry_after_s':None,'publication':'produced',"
        "'work_performed':True,'outputs':[out],'companion':None,'message':None,"
        "'failure_code':None,'resource':'none','work_units':{'unit':'bytes','value':3,"
        "'measure_id':i['cost']['measure_id']},"
        "'elapsed_s':0.01,'details':{}}]}\n"
        "pathlib.Path(os.environ['REMRUN_BATCH_METRICS']).write_text(json.dumps(r))\n",
        encoding="utf-8",
    )
    definition = _definition(worker, output_root)
    config = _config(tmp_path, definition)
    spec = resolve_task_spec(
        "zotomatic", definition, devices=config.devices, repo_root=tmp_path,
    )
    source = tmp_path / "sample.zot"
    source.write_bytes(b"zot")
    prepared = prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)])
    task = as_fleet_task(prepared, spec)

    state_root = tmp_path / "state"
    queue_path = state_root / "fleet" / "fleet.db"
    queue = FleetQueue(queue_path)
    try:
        job_id = queue.enqueue_prepared(
            prepared, spec=spec, current_spec_id=lambda: spec["spec_id"],
        )
        assert queue.get(job_id)["state"] == "queued"
    finally:
        queue.close()

    snapshot = DeviceSnapshot(
        name="LOCAL_SIM", reachable=True, enabled=True, max_jobs=1,
        engine_status={"zot-engine": "present"},
    )
    plan = placement.plan_jobs(
        [task], [adapters.extract_features(task)], {"LOCAL_SIM": snapshot}, {},
        {"pools": {}},
    )
    assert plan.batches[0].device == "LOCAL_SIM"
    rendered = adapters.render_command(task, "LOCAL_SIM", "/stage", str(output_root))
    assert rendered == ["python", str(worker), "compact"]

    monkeypatch.setattr(dispatcher, "load_config", lambda _repo_root=None: config)
    result = dispatcher.drain_once(
        config, state_root=state_root, max_parallel=1,
    )
    assert result["placed"] == 1 and result["ran"] == 1 and result["ok"] == 1

    queue = FleetQueue(queue_path)
    try:
        row = queue.get(job_id)
        assert row["state"] == "done"
        batch = queue.get_batch(row["batch_id"])
        assert batch["state"] == "done"
        assert row["placement_explanation"] == batch["placement_explanation"]
        assert batch["placement_explanation"]["selected"] == {
            "device": "LOCAL_SIM",
            "selection_basis": "sole_qualified",
            "reason": "batched",
            "estimated_finish_s": None,
            "estimate_reason": "uncalibrated",
            "quantities": {},
        }
    finally:
        queue.close()
    assert [path.read_text() for path in output_root.glob("*.zout")] == ["ok"]


class _CapabilityTransport:
    def __init__(self) -> None:
        self.calls = []

    def exec(self, command, cwd, **kwargs):
        self.calls.append((command, cwd, kwargs))
        paths = json.loads(command[3])
        values = {
            "/present": True,
            "/missing": False,
            "/raises": None,
        }
        return ExecResult(0, json.dumps([values[path] for path in paths]), "")


def test_capability_probe_preserves_mixed_per_engine_outcomes() -> None:
    transport = _CapabilityTransport()
    device = Device.from_mapping("REMOTE", {
        "kind": "ssh-posix", "os": "posix", "address": "example.invalid",
        "project_root": "/work", "cache_root": "/cache",
    })
    status = probes._capability_engines(transport, [
        {"engine": "yes", "capability_paths": ["/present"]},
        {"engine": "no", "capability_paths": ["/missing"]},
        {"engine": "maybe", "capability_paths": ["/raises"]},
        {"engine": "unprobed", "capability_paths": []},
    ], device=device)
    assert status == {
        "yes": "present", "no": "absent", "maybe": "unknown", "unprobed": "unknown",
    }
    assert len(transport.calls) == 1
    assert transport.calls[0][2]["telemetry"] is False


def test_json_submit_enqueues_without_speculative_route_probe(
    tmp_path, monkeypatch, capsys,
) -> None:
    worker = tmp_path / "worker.py"
    worker.write_text("pass\n", encoding="utf-8")
    definition = _definition(worker, tmp_path / "outputs")
    config = _config(tmp_path, definition)
    spec = resolve_task_spec(
        "zotomatic", definition, devices=config.devices, repo_root=tmp_path,
    )
    source = tmp_path / "sample.zot"
    source.write_bytes(b"zot")
    prepared = prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)])
    task = as_fleet_task(prepared, spec)
    state_root = tmp_path / "state"

    monkeypatch.setattr(cli, "load_config", lambda _repo_root=None: config)
    monkeypatch.setattr(cli, "default_state_root", lambda: state_root)
    monkeypatch.setattr(cli, "_prepare_configured", lambda _args, _config: (
        spec, [prepared], [task],
    ))

    def unexpected_preview(*_args, **_kwargs):
        raise AssertionError("queue-only JSON submission must not probe placement")

    monkeypatch.setattr(cli, "_route_preview", unexpected_preview)
    args = cli.build_parser().parse_args([
        "submit", "zotomatic", "--input", str(source), "--json",
    ])

    assert cli.cmd_submit(args, Reporter()) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["queued_total"] == 1
    assert payload["route_preview"] is False
    assert "device_busy" not in payload

    monkeypatch.setattr(
        cli, "_route_preview",
        lambda *_args, **_kwargs: {
            "device": "LOCAL_SIM", "device_busy": False,
            "active_on_device": 0, "estimated_finish_s": 1.0,
        },
    )
    preview_args = cli.build_parser().parse_args([
        "submit", "zotomatic", "--input", str(source), "--json", "--preview-route",
    ])
    assert cli.cmd_submit(preview_args, Reporter()) == 0
    preview_payload = json.loads(capsys.readouterr().out)
    assert preview_payload["route_preview"] is True
    assert preview_payload["device"] == "LOCAL_SIM"


def test_configured_controller_snapshot_is_local_and_never_uses_ssh(
    tmp_path, monkeypatch,
) -> None:
    worker = tmp_path / "worker.py"
    worker.write_text("pass\n", encoding="utf-8")
    local_windows = os.name == "nt"
    local_os = "windows" if local_windows else ("macos" if sys.platform == "darwin" else "linux")
    local_host = (socket.gethostname() or "controller").split(".")[0]
    device = Device.from_mapping(local_host, {
        "role": "controller",
        "kind": "ssh-powershell" if local_windows else "ssh-posix",
        "os": local_os, "address_candidates": ["localhost"],
        "project_root": str(tmp_path), "cache_root": str(tmp_path / "cache"),
        "max_jobs": 2,
    })

    class NoSSH:
        def __getattr__(self, name):
            raise AssertionError(f"self snapshot attempted transport operation {name}")

    monkeypatch.setattr(
        "remrun.fleet.local_resources.local_view",
        lambda name="", timeout=20.0: ResourceView(
            name=name, reachable=True, detail="local controller", cpu_busy_pct=12.5,
            ram_free_mb=8192, ram_total_mb=16384, is_local=True,
        ),
    )
    snapshot = probes.build_snapshot(
        device, NoSSH(), {"pools": {"gpu": 1}}, active_jobs=1,
        pool_used={"gpu": 1},
        adapter_specs=[{"engine": "zot-engine", "capability_paths": [str(worker)]}],
    )

    assert snapshot.reachable is True
    assert snapshot.cpu_busy_pct == 12.5
    assert snapshot.ram_free_mb == 8192
    assert snapshot.active_jobs == 1
    assert snapshot.pool_free == {"gpu": 0}
    assert snapshot.engine_status == {"zot-engine": "present"}
    assert snapshot.detail == "local controller"


def test_controller_local_substitution_fails_closed_on_os_collision(
    tmp_path, monkeypatch,
) -> None:
    cross_windows = os.name != "nt"
    device = Device.from_mapping("SELF", {
        "role": "controller",
        "kind": "ssh-powershell" if cross_windows else "ssh-posix",
        "os": "windows" if cross_windows else "linux",
        "address_candidates": ["localhost"],
        "project_root": str(tmp_path), "cache_root": str(tmp_path / "cache"),
    })

    class RemoteEvidence:
        def probe(self):
            return ProbeResult(True, "remote", "remote evidence", device.os)

    monkeypatch.setattr(
        "remrun.fleet.local_resources.local_view",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("cross-platform target must not use controller evidence")
        ),
    )
    monkeypatch.setattr(probes, "probe_target_resources", lambda *_args, **_kwargs: None)

    snapshot = probes.build_snapshot(device, RemoteEvidence(), {}, adapter_specs=[])

    assert snapshot.reachable is True
    assert snapshot.detail == "remote evidence"


def test_controller_local_substitution_requires_explicit_marker(
    tmp_path, monkeypatch,
) -> None:
    local_windows = os.name == "nt"
    local_os = "windows" if local_windows else ("macos" if sys.platform == "darwin" else "linux")
    device = Device.from_mapping("SELF", {
        "role": "runner",
        "kind": "ssh-powershell" if local_windows else "ssh-posix",
        "os": local_os, "address_candidates": ["localhost"],
        "project_root": str(tmp_path), "cache_root": str(tmp_path / "cache"),
    })

    class RemoteEvidence:
        def probe(self):
            return ProbeResult(True, "remote", "remote evidence", device.os)

    monkeypatch.setattr(
        "remrun.fleet.local_resources.local_view",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("unmarked target must not use controller evidence")
        ),
    )
    monkeypatch.setattr(probes, "probe_target_resources", lambda *_args, **_kwargs: None)

    snapshot = probes.build_snapshot(device, RemoteEvidence(), {}, adapter_specs=[])

    assert snapshot.reachable is True
    assert snapshot.detail == "remote evidence"


def test_fixed_snapshot_probe_strips_memory_guard_before_transport_creation(
    tmp_path, monkeypatch,
) -> None:
    device = Device.from_mapping("REMOTE", {
        "kind": "ssh-posix", "os": "linux",
        "address_candidates": ["remote.invalid"],
        "project_root": str(tmp_path), "cache_root": str(tmp_path / "cache"),
        "memory_guard": {"schema": 3, "command_limit_fraction": 0.25},
    })
    seen = []

    class FixedProbeTransport:
        def probe(self):
            return ProbeResult(True, "remote.invalid", "fixed probe", "linux")

    def fake_make_transport(probe_device):
        seen.append(probe_device)
        return FixedProbeTransport()

    monkeypatch.setattr(probes, "make_transport", fake_make_transport)
    monkeypatch.setattr(probes, "probe_target_resources", lambda *_args, **_kwargs: None)

    snapshot = probes.build_snapshot(device, None, {}, adapter_specs=[])

    assert snapshot.reachable is True
    assert len(seen) == 1
    assert seen[0].memory_guard is None


def test_preview_route_requires_json_before_prepare_or_enqueue(monkeypatch) -> None:
    monkeypatch.setattr(
        cli, "load_config",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("must fail first")),
    )
    args = cli.build_parser().parse_args(["submit", "zotomatic", "--preview-route"])

    try:
        cli.cmd_submit(args, Reporter())
    except ValueError as exc:
        assert str(exc) == "--preview-route requires --json"
    else:
        raise AssertionError("preview without JSON must be rejected")


def test_partial_result_does_not_verify_after_ownership_loss(
    tmp_path, monkeypatch,
) -> None:
    """A mixed result must reacquire a live owner heartbeat before mapped verification."""
    monkeypatch.setattr(queue_mod, "_wal_reset_safe", lambda _version: True)
    output_root = tmp_path / "outputs"
    output_root.mkdir()
    worker = tmp_path / "worker.py"
    worker.write_text("raise SystemExit(0)\n", encoding="utf-8")
    definition = _definition(worker, output_root)
    definition["output"].update({
        "verification": "mapped-tree-change-v1",
        "missing_mapping": "final",
        "no_change": "final",
    })
    config = _config(
        tmp_path, definition,
        sync_roots={"outputs": {"default": str(output_root)}},
    )
    spec = resolve_task_spec(
        "zotomatic", definition, devices=config.devices, repo_root=tmp_path,
    )
    records = []
    for index, payload in enumerate((b"one", b"two")):
        source = tmp_path / f"input-{index}.zot"
        source.write_bytes(payload)
        records.append(prepare_task_job(
            spec, repo_root=tmp_path, inputs=[str(source)],
        ))
    tasks = [as_fleet_task(record, spec) for record in records]

    state_root = tmp_path / "state"
    db_path = state_root / "fleet" / "fleet.db"
    queue = FleetQueue(db_path)
    try:
        job_ids = [
            queue.enqueue_prepared(
                record, spec=spec, job_id=f"job-{index}",
                current_spec_id=lambda: spec["spec_id"],
            )
            for index, record in enumerate(records)
        ]
        batch_id = "partial-owner-loss"
        owner_token = queue.claim_many(
            job_ids, "LOCAL_SIM", batch_id=batch_id,
            lease_until=dispatcher._lease_until(dispatcher.utc_now_iso(), 60),
            pool=None, task_name="zotomatic", engine="zot-engine", bucket="",
            current_spec_ids=lambda: {
                job_id: spec["spec_id"] for job_id in job_ids
            },
        )
        assert owner_token is not None
    finally:
        queue.close()

    monkeypatch.setattr(dispatcher, "load_config", lambda _root=None: config)
    remote_snapshot_calls = 0

    def remote_snapshot(*_args):
        nonlocal remote_snapshot_calls
        remote_snapshot_calls += 1
        return {}

    monkeypatch.setattr(dispatcher, "_remote_output_mtimes", remote_snapshot)

    def partial_result(_device, _tasks, _config, **kwargs):
        assert kwargs["prelaunch_gate"]() is True
        assert kwargs["before_output_return"]() is True
        return {
            "ok": False, "exit_code": 1, "elapsed_s": 0.01,
            "item_results": [
                {
                    "job_id": job_ids[0],
                    "prepared_id": records[0]["prepared_id"],
                    "outcome": "succeeded", "disposition": "none",
                    "publication": "produced", "outputs": ["one.zout"],
                },
                {
                    "job_id": job_ids[1],
                    "prepared_id": records[1]["prepared_id"],
                    "outcome": "review", "disposition": "none",
                    "publication": "produced", "outputs": ["two.zout"],
                    "message": "output return failed",
                },
            ],
        }

    monkeypatch.setattr(executor, "run_batch", partial_result)
    original_maps = executor.item_result_maps
    recovered = False

    def recover_before_verify(rows):
        nonlocal recovered
        if not recovered:
            contender = FleetQueue(db_path)
            try:
                assert contender.recover_stale("9999-01-01T00:00:00Z") == 1
            finally:
                contender.close()
            recovered = True
        return original_maps(rows)

    monkeypatch.setattr(executor, "item_result_maps", recover_before_verify)
    result = dispatcher._run_claimed_batch(
        config, state_root, {
            "batch_id": batch_id, "device": "LOCAL_SIM",
            "owner_token": owner_token, "btasks": tasks,
            "engine": "zot-engine", "job_ids": job_ids,
        }, 60, Reporter(json_events=False),
    )

    assert recovered is True
    assert remote_snapshot_calls == 1  # pre-run baseline only; no post-loss verify
    assert result["ran"] == 1 and result["ownership_lost"] == 1
