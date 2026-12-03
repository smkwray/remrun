"""Prepared fleet execution end to end through the LOCAL_SIM transport."""
from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path

import pytest

from remrun import transport as transport_mod
from remrun.config import RemrunConfig
from remrun.fleet import cli, executor, profiles
from remrun.fleet.prepared import (
    RAW_COMMAND_SPEC,
    RAW_COMMAND_SPEC_ID,
    as_fleet_task,
    prepare_raw_command,
    prepare_task_job,
)
from remrun.fleet.queue import FleetQueue
from remrun.fleet.task_contract import resolve_task_spec
from remrun.models import Device
from remrun.output import Reporter
from remrun.transport import TransportError, make_transport


def _config(tmp_path) -> RemrunConfig:  # noqa: ANN001
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim", "os": "windows" if os.name == "nt" else "posix",
        "address_candidates": ["localhost"],
        "project_root": str(tmp_path / "remote"), "cache_root": str(tmp_path / "cache"),
        "state_root": str(tmp_path / "devstate"), "max_jobs": 2,
    })
    return RemrunConfig(
        repo_root=tmp_path, defaults={}, devices={"LOCAL_SIM": device},
        project_roots={}, offload={},
    )


def _definition(worker: str, output_root: str) -> dict:
    return {
        "input": {"mode": "files", "extensions": [".zot"], "split": "per-item",
                  "file_identity": "sha256"},
        "prepare": {"mode": "none"},
        "routing": {"requirements": [], "requirements_by_option": {}},
        "execution": {"batching": "compatible", "replay": "at-most-once-v1"},
        "cost": {"measure": "item-count", "unit": "items", "divisor": 1,
                 "bucket_options": []},
        "output": {"reservation": "content-work-stem-v1", "allow_root_override": False,
                   "verification": "none"},
        "completion": {"protocol": "item-result-v2", "evidence": "always",
                       "companion": "forbidden", "allowed_publication": ["produced"],
                       "unstructured_memory": "ignore"},
        "options": {},
        "adapters": {"LOCAL_SIM": {
            "engine": "zot", "argv": ["python", worker, "{stage}", "{manifest}"],
            "output_root": output_root,
            "pool": False, "memory_kind": "cpu", "capability_paths": [], "provides": [],
        }},
    }


def test_prepared_raw_command_runs_exact_argv_once_per_submission(tmp_path) -> None:
    marker = tmp_path / "raw-invocations.jsonl"
    hostile = ["", "a b", "*.txt", ">", "--flag", "☃", "~/must-remain-literal"]
    argv = [
        "python", "-c",
        "import json,pathlib,sys; p=pathlib.Path(sys.argv[1]); "
        "p.open('a',encoding='utf-8').write(json.dumps(sys.argv[2:])+'\\n')",
        str(marker), *hostile,
    ]
    spec = {**RAW_COMMAND_SPEC, "spec_id": RAW_COMMAND_SPEC_ID}
    for _ in range(2):
        task = as_fleet_task(prepare_raw_command(argv, device="LOCAL_SIM"), spec)
        result = executor.run_batch(
            "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        )
        assert result["ok"] is True
    assert [json.loads(line) for line in marker.read_text(encoding="utf-8").splitlines()] == [
        hostile, hostile,
    ]


def test_intrinsic_command_plan_produces_route_without_adapter(tmp_path, monkeypatch, capsys) -> None:
    config = _config(tmp_path)
    monkeypatch.setattr(cli, "load_config", lambda: config)
    monkeypatch.setattr(cli, "default_state_root", lambda: tmp_path / "state")

    args = type("CommandArgs", (), {
        "command_action": "plan", "device": "LOCAL_SIM", "argv": [
            "--", "python", "-c", "print(1)",
        ], "input": [], "memory_limit_mib": None, "json": True,
    })()

    assert cli.cmd_command(args, Reporter(json_events=False)) == 0

    planned = json.loads(capsys.readouterr().out)
    assert planned["batches"] == [{
        "device": "LOCAL_SIM", "estimate_reason": "uncalibrated",
        "estimated_finish_s": None, "jobs": [0], "reason": "forced",
        "selection_basis": "forced",
        "placement_explanation": {
            "schema": 1,
            "selected": {
                "device": "LOCAL_SIM", "estimate_reason": "uncalibrated",
                "estimated_finish_s": None, "quantities": {}, "reason": "forced",
                "selection_basis": "forced",
            },
            "alternatives": [],
            "retention": {
                "alternative_limit": 32, "total_alternatives": 0,
                "retained_alternatives": 0, "omitted": {},
            },
        },
    }]
    assert planned["skipped"] == {}


def test_materialize_input_reads_in_bounded_chunks_and_returns_receipt(
    tmp_path, monkeypatch,
) -> None:
    payload = b"z" * (3 * 1024 * 1024 + 17)

    class ChunkOnly(io.BytesIO):
        def read(self, size: int = -1) -> bytes:
            assert 0 < size <= 1024 * 1024
            return super().read(size)

    target = tmp_path / "target" / "input.bin"
    transport = make_transport(_config(tmp_path).devices["LOCAL_SIM"])
    receipt = transport.materialize_input(
        ChunkOnly(payload), str(target), expected_bytes=len(payload),
        expected_sha256=hashlib.sha256(payload).hexdigest(),
    )

    assert target.read_bytes() == payload
    assert receipt == {
        "schema": "verified-input-v1", "route": "stream", "bytes": len(payload),
        "sha256": "sha256:" + hashlib.sha256(payload).hexdigest(),
    }

    remote_output = tmp_path / "remote-output.bin"
    remote_output.write_bytes(b"new result")
    conflicting = tmp_path / "controller" / "result.bin"
    conflicting.parent.mkdir()
    conflicting.write_bytes(b"local edit")
    with pytest.raises(TransportError, match="different bytes"):
        transport.fetch_output(str(remote_output), conflicting)
    assert conflicting.read_bytes() == b"local edit"

    return_root = tmp_path / "return-root"
    return_root.mkdir()
    linked = return_root / "linked"
    linked.mkdir()
    monkeypatch.setattr(
        executor.os.path, "isjunction", lambda path: Path(path) == linked, raising=False,
    )
    with pytest.raises(TransportError, match="link or mount"):
        executor._confined_return_path(return_root, ["linked", "result.bin"])


def test_prepared_source_change_stops_before_worker_launch(tmp_path) -> None:
    source = tmp_path / "source.bin"
    marker = tmp_path / "worker-launched"
    source.write_bytes(b"original")
    argv = ["python", "-c", f"import pathlib; pathlib.Path({str(marker)!r}).write_text('yes')"]
    spec = {**RAW_COMMAND_SPEC, "spec_id": RAW_COMMAND_SPEC_ID}
    task = as_fleet_task(
        prepare_raw_command(argv, device="LOCAL_SIM", inputs=[str(source)]), spec,
    )
    source.write_bytes(b"changed!")

    result = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"],
    )

    assert result["ok"] is False and result["error"] == "source_changed"
    assert result["item_results"][0]["disposition"] == "review"
    assert not marker.exists()


def test_state_during_output_return_and_delivery_failure_status(tmp_path, monkeypatch) -> None:
    output_root = tmp_path / "prepared-output"
    output_root.mkdir()
    worker = tmp_path / "worker.py"
    worker.write_text(
        "import json,os,pathlib,sys\n"
        "assert pathlib.Path(sys.argv[1]).resolve()==pathlib.Path(os.environ['REMRUN_STAGE_IN']).resolve()\n"
        "assert pathlib.Path(sys.argv[2]).resolve()==pathlib.Path(os.environ['REMRUN_BATCH_MANIFEST']).resolve()\n"
        "assert pathlib.Path(sys.argv[2]).parent.resolve()==pathlib.Path(sys.argv[1]).parent.resolve()\n"
        "m=json.loads(pathlib.Path(os.environ['REMRUN_BATCH_MANIFEST']).read_text())\n"
        "i=m['items'][0]; out=i['reservations'][0]['stem']+'.bin'\n"
        "(pathlib.Path(m['output_root'])/out).write_text('done')\n"
        "r={'schema':2,'batch_id':m['batch_id'],'spec_id':m['spec_id'],"
        "'adapter_id':m['adapter_id'],'items':[{'job_id':i['job_id'],"
        "'prepared_id':i['prepared_id'],'index':i['index'],'outcome':'succeeded',"
        "'disposition':'none','retry_after_s':None,'publication':'produced',"
        "'work_performed':True,'outputs':[out],'companion':None,'message':None,"
        "'failure_code':None,'resource':'none','work_units':{'unit':'items','value':1,"
        "'measure_id':i['cost']['measure_id']},"
        "'elapsed_s':0.01,'details':{}}]}\n"
        "pathlib.Path(os.environ['REMRUN_BATCH_METRICS']).write_text(json.dumps(r))\n",
        encoding="utf-8",
    )
    definition = _definition(str(worker), str(output_root))
    definition["output"]["allow_return"] = True
    spec = resolve_task_spec(
        "zotomatic", definition,
        devices={"LOCAL_SIM"}, repo_root=tmp_path,
    )
    source = tmp_path / "input.zot"
    source.write_text("payload", encoding="utf-8")
    return_root = tmp_path / "returned"
    prepared = prepare_task_job(
        spec, repo_root=tmp_path, inputs=[str(source)], return_root=str(return_root),
    )
    task = as_fleet_task(prepared, spec)
    queue = FleetQueue(tmp_path / "state" / "fleet" / "fleet.db")
    job_id = queue.enqueue_prepared(
        prepared, spec=spec, job_id="j1", current_spec_id=lambda: spec["spec_id"],
    )
    owner = queue.claim_many(
        [job_id], "LOCAL_SIM", batch_id="batch1",
        lease_until="2099-01-01T00:00:00Z", pool=None,
        current_spec_ids=lambda: {job_id: spec["spec_id"]},
    )
    assert owner is not None
    assert queue.set_batch_state(
        "batch1", "staging", expected_state="leased", owner_token=owner,
    )
    assert queue.set_batch_state(
        "batch1", "running", expected_state="staging", owner_token=owner,
    )

    phases: list[str] = []
    check_queue = [True]
    original_fetch = transport_mod.LocalSimTransport.fetch_output

    def observed_fetch(self, remote_path, local_path):  # noqa: ANN001
        assert phases == ["fetching"]
        if check_queue[0]:
            assert queue.get_batch("batch1")["state"] == "fetching"
        return original_fetch(self, remote_path, local_path)

    monkeypatch.setattr(transport_mod.LocalSimTransport, "fetch_output", observed_fetch)

    def queue_output_gate() -> bool:
        if phases:
            return True
        phases.append("fetching")
        return queue.set_batch_state(
            "batch1", "fetching", expected_state="running", owner_token=owner,
        )

    result = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"], observation_id="batch1", prelaunch_gate=lambda: True,
        before_output_return=queue_output_gate,
    )

    assert result["ok"] is True and result["completion_evidence"] == "complete"
    assert result["item_results"][0]["prepared_id"] == prepared["prepared_id"]
    output = result["item_results"][0]["outputs"][0]
    assert (output_root / output).read_text() == "done"
    assert (return_root / output).read_text() == "done"
    assert result["item_results"][0]["delivery"]["status"] == "complete"
    assert phases == ["fetching"]
    succeeded, failed = executor.item_result_maps(result["item_results"])
    assert queue.complete_batch_items(
        "batch1", succeeded, failed, expected_state="fetching", owner_token=owner,
        max_attempts=1, dispositions=executor.item_dispositions(result["item_results"]),
    )
    assert queue.get(job_id)["state"] == "done"
    queue.close()
    # Raw execution evidence is admitted only by the queue's atomic terminal
    # transition, never by the executor on its own.
    assert profiles.prepared_profile_key(task, "LOCAL_SIM") not in profiles.load_profiles(
        tmp_path / "state"
    )

    # A delivery failure changes the overall result and the item disposition; it
    # cannot be reported as a successful completed dispatch.
    (return_root / output).write_text("controller edit", encoding="utf-8")
    phases.clear()
    check_queue[0] = False

    def direct_output_gate() -> bool:
        if not phases:
            phases.append("fetching")
        return True

    failed = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"], observation_id="batch2", prelaunch_gate=lambda: True,
        before_output_return=direct_output_gate,
    )
    assert failed["ok"] is False
    assert failed["item_results"][0]["outcome"] == "review"
    assert failed["item_results"][0]["failure_code"] == "output_return_failed"
    assert phases == ["fetching"]

    def forbidden_fetch(*_args, **_kwargs):
        raise AssertionError("stale owner must not begin output transfer")

    monkeypatch.setattr(transport_mod.LocalSimTransport, "fetch_output", forbidden_fetch)
    lost = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"], observation_id="batch3", prelaunch_gate=lambda: True,
        before_output_return=lambda: False,
    )
    assert lost["ok"] is False and lost["ownership_lost"] is True
    assert (return_root / output).read_text(encoding="utf-8") == "controller edit"


def test_concurrent_destination_is_preserved_during_local_output_fetch(
    tmp_path, monkeypatch,
) -> None:
    remote = tmp_path / "remote.bin"
    remote.write_bytes(b"remote result")
    destination = tmp_path / "returned" / "result.bin"
    transport = make_transport(_config(tmp_path).devices["LOCAL_SIM"])
    original_install = transport_mod._install_output_no_replace

    def race(tmp: Path, dest: Path) -> None:
        dest.write_bytes(b"controller edit")
        original_install(tmp, dest)

    monkeypatch.setattr(transport_mod, "_install_output_no_replace", race)
    with pytest.raises(TransportError, match="appeared with different bytes"):
        transport.fetch_output(str(remote), destination)
    assert destination.read_bytes() == b"controller edit"


def test_exit_code_worker_is_not_asked_for_structured_metrics(tmp_path) -> None:
    """Legacy exit-only workers must not see the item-result-v2 output contract."""
    output_root = tmp_path / "exit-only-output"
    output_root.mkdir()
    worker = tmp_path / "exit-only-worker.py"
    worker.write_text(
        "import os\n"
        "assert 'REMRUN_BATCH_MANIFEST' in os.environ\n"
        "assert 'REMRUN_BATCH_METRICS' not in os.environ\n",
        encoding="utf-8",
    )
    definition = _definition(str(worker), str(output_root))
    definition["execution"] = {"batching": "never", "replay": "at-most-once-v1"}
    definition["output"] = {
        "reservation": "none", "allow_root_override": False, "verification": "none",
    }
    definition["completion"] = {
        "protocol": "exit-code-v1", "evidence": "never", "companion": "forbidden",
        "allowed_publication": ["none"], "unstructured_memory": "ignore",
    }
    spec = resolve_task_spec(
        "zotomatic", definition, devices={"LOCAL_SIM"}, repo_root=tmp_path,
    )
    source = tmp_path / "input.zot"
    source.write_text("payload", encoding="utf-8")
    task = as_fleet_task(
        prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)]), spec,
    )

    result = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"], observation_id="batch1", prelaunch_gate=lambda: True,
    )

    assert result["ok"] is True
    assert result["item_results"] == []


def test_connection_lost_while_reading_results_keeps_the_batch_result(
    tmp_path, monkeypatch
) -> None:
    """The worker exited 0, then the connection dropped while its result envelope was
    read: the batch still reports a result, with its evidence missing, never raises."""
    output_root = tmp_path / "lost-result-output"
    output_root.mkdir()
    worker = tmp_path / "lost-result-worker.py"
    worker.write_text("pass\n", encoding="utf-8")
    spec = resolve_task_spec(
        "zotomatic", _definition(str(worker), str(output_root)),
        devices={"LOCAL_SIM"}, repo_root=tmp_path,
    )
    source = tmp_path / "input.zot"
    source.write_text("payload", encoding="utf-8")
    task = as_fleet_task(prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)]), spec)
    real_exists = transport_mod.LocalSimTransport.remote_path_exists

    def dropped(self, remote_path):  # noqa: ANN001
        if Path(remote_path).name in {executor.BATCH_METRICS_NAME, executor.DONE_JSON_NAME}:
            raise TransportError("ssh connection failed (exit 255)")
        return real_exists(self, remote_path)

    monkeypatch.setattr(transport_mod.LocalSimTransport, "remote_path_exists", dropped)
    result = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"], observation_id="batch-lost", prelaunch_gate=lambda: True,
    )

    assert result["exit_code"] == 0
    assert result["ok"] is False and result["completion_evidence"] == "missing"
    assert "result envelope is unreadable" in result["error"]
    assert "ssh connection failed" in result["error"]


def test_malformed_result_digest_is_terminal_and_not_learned(tmp_path) -> None:
    output_root = tmp_path / "malformed-result-output"
    output_root.mkdir()
    worker = tmp_path / "malformed-result-worker.py"
    worker.write_text(
        "import json,os,pathlib\n"
        "m=json.loads(pathlib.Path(os.environ['REMRUN_BATCH_MANIFEST']).read_text())\n"
        "i=m['items'][0]\n"
        "r={'schema':2,'batch_id':m['batch_id'],'spec_id':m['spec_id'],"
        "'adapter_id':m['adapter_id'],'items':[{'job_id':i['job_id'],"
        "'prepared_id':[],'index':i['index'],'outcome':'succeeded',"
        "'disposition':'none','retry_after_s':None,'publication':'produced',"
        "'work_performed':True,'outputs':[i['reservations'][0]['stem']+'.bin'],"
        "'companion':None,'message':None,'failure_code':None,'resource':'none',"
        "'work_units':{'unit':'items','value':1,'measure_id':i['cost']['measure_id']},"
        "'elapsed_s':0.01,'details':{}}]}\n"
        "pathlib.Path(os.environ['REMRUN_BATCH_METRICS']).write_text(json.dumps(r))\n",
        encoding="utf-8",
    )
    spec = resolve_task_spec(
        "zotomatic", _definition(str(worker), str(output_root)),
        devices={"LOCAL_SIM"}, repo_root=tmp_path,
    )
    source = tmp_path / "input.zot"
    source.write_text("payload", encoding="utf-8")
    prepared = prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)])
    task = as_fleet_task(prepared, spec)

    result = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
        job_ids=["j1"], observation_id="batch1", prelaunch_gate=lambda: True,
    )

    assert result["ok"] is False and result["no_retry"] is True
    assert result["item_results"] == [] and "prepared_id" in result["error"]
    assert profiles.load_profiles(tmp_path / "state") == {}


def test_stage_setup_failure_removes_remote_root_without_controller_snapshot(
    tmp_path, monkeypatch,
) -> None:
    output_root = tmp_path / "prepared-output"
    output_root.mkdir()
    worker = tmp_path / "worker.py"
    worker.write_text("raise SystemExit(99)", encoding="utf-8")
    spec = resolve_task_spec(
        "zotomatic", _definition(str(worker), str(output_root)),
        devices={"LOCAL_SIM"}, repo_root=tmp_path,
    )
    source = tmp_path / "input.zot"
    source.write_bytes(b"private payload")
    task = as_fleet_task(
        prepare_task_job(spec, repo_root=tmp_path, inputs=[str(source)]), spec,
    )

    stage = str(tmp_path / "remote-stage")
    removed: list[str] = []

    class FailingTransport:
        def remote_temp_dir(self, _prefix: str) -> str:
            return stage

        def native_join(self, *parts: str) -> str:
            return str(Path(*parts))

        def expand_remote(self, path: str) -> str:
            return path

        def ensure_remote_dir(self, _path: str) -> None:
            raise TransportError("synthetic stage failure")

        def remove_remote_tree(self, path: str) -> None:
            removed.append(path)

    monkeypatch.setattr(executor, "make_transport", lambda _device: FailingTransport())

    result = executor.run_batch(
        "LOCAL_SIM", [task], _config(tmp_path), state_root=tmp_path / "state",
    )

    assert result["ok"] is False and result["error"].startswith("stage failed:")
    assert removed == [stage]
