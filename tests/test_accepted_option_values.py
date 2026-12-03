"""The task-routes document (version 3) tells a submitter exactly which input suffixes
and closed option values each device route accepts, using the task grammar itself."""
from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

from remrun.fleet import cli
from remrun.fleet.prepared import PreparationError, prepare_task_job
from remrun.fleet.task_contract import (
    TaskContractError,
    resolve_tasks,
    resolved_route_eligibility,
    task_routes_document,
    validate_task_routes_document,
)


def _definition(mode: str = "files") -> dict:
    file_input = mode in {"files", "text-or-files"}
    input_spec = {"mode": mode, "split": "never"}
    if file_input:
        input_spec.update({"extensions": [".unit"], "file_identity": "metadata"})
    return {
        "input": input_spec,
        "prepare": {"mode": "none"},
        "routing": {"requirements": ["worker.transcode.v1"], "requirements_by_option": {
            "profile": {
                "compact": ["worker.transcode.av1_cpu"],
                "fast": ["worker.transcode.av1_hw"],
                "fast-hq": ["worker.transcode.av1_hw_hq"],
                "legacy": ["worker.transcode.h264_cpu"],
                "portable": ["worker.transcode.hevc_cpu"],
            },
        }},
        "execution": {"batching": "never", "replay": "at-most-once-v1"},
        "cost": {"measure": "none", "bucket_options": []},
        "output": {"reservation": "none", "allow_root_override": False, "verification": "none"},
        "completion": {
            "protocol": "exit-code-v1", "evidence": "never", "companion": "forbidden",
            "allowed_publication": ["none"], "unstructured_memory": "ignore",
        },
        "options": {
            "profile": {
                "type": "string", "required": True,
                "values": ["compact", "fast", "fast-hq", "legacy", "portable"],
            },
            "quality": {
                "type": "string", "required": False, "default": "standard",
                "values": ["standard", "high"],
            },
            "cpu_percent": {"type": "integer", "required": False, "default": 80},
        },
        "adapters": {},
    }


def _adapter(provides: list[str]) -> dict:
    return {
        "engine": "unit-engine", "argv": ["/workers/unit"], "pool": False,
        "memory_kind": "cpu", "capability_paths": [], "provides": provides,
    }


def test_explicit_only_without_adapter_is_missing_adapter_not_explicit_only(
    tmp_path: Path,
) -> None:
    """Pinning may waive Auto exclusion; it may not invent a missing adapter."""
    raw = _definition("text")
    raw["routing"] = {"requirements": [], "requirements_by_option": {}}
    raw["options"] = {}
    raw["adapters"] = {"HAS": _adapter([])}
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={
            "HAS": SimpleNamespace(enabled=True, automatic_placement=False),
            "MISSING": SimpleNamespace(enabled=True, automatic_placement=False),
        },
        fleet_tasks={"synth.task": raw},
    )
    spec = resolve_tasks(config)["synth.task"]
    document = task_routes_document({"synth.task": spec}, config.devices)
    by_dev = {row["device"]: row["eligibility"] for row in document["routes"]}
    assert by_dev["HAS"] == {"status": "ineligible", "reason": "explicit_only"}
    assert by_dev["MISSING"] == {"status": "ineligible", "reason": "missing_adapter"}
    assert resolved_route_eligibility(
        spec, "MISSING", device_enabled=True, device_automatic=False,
        allow_explicit_only=True,
    ) == ("ineligible", "missing_adapter")


def test_missing_fixed_capabilities_reason(tmp_path: Path) -> None:
    raw = _definition()
    raw["adapters"] = {"WEAK": _adapter([])}  # lacks worker.transcode.v1
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={"WEAK": SimpleNamespace(enabled=True, automatic_placement=True)},
        fleet_tasks={"cap.task": raw},
    )
    spec = resolve_tasks(config)["cap.task"]
    route = task_routes_document({"cap.task": spec}, config.devices)["routes"][0]
    assert route["eligibility"] == {
        "status": "ineligible", "reason": "missing_capabilities",
    }


def test_accepted_option_values_projects_closed_strings_only(tmp_path: Path) -> None:
    raw = _definition()
    raw["adapters"] = {
        "CPU": _adapter([
            "worker.transcode.v1",
            "worker.transcode.av1_cpu",
            "worker.transcode.h264_cpu",
            "worker.transcode.hevc_cpu",
        ]),
    }
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={"CPU": SimpleNamespace(enabled=True, automatic_placement=True)},
        fleet_tasks={"encode.task": raw},
    )
    document = task_routes_document(resolve_tasks(config), config.devices)
    assert document["schema"] == "remrun.fleet.task-routes"
    assert document["version"] == 3
    route = document["routes"][0]
    assert route["eligibility"] == {"status": "eligible", "reason": "configured"}
    assert route["accepted_option_values"] == {
        "profile": ["compact", "legacy", "portable"],
        "quality": ["standard", "high"],
    }
    assert "cpu_percent" not in route["accepted_option_values"]
    assert "fast" not in route["accepted_option_values"]["profile"]
    assert "fast-hq" not in route["accepted_option_values"]["profile"]
    validate_task_routes_document(document)


def test_fast_versus_fast_hq_are_exact_wire_ids(tmp_path: Path) -> None:
    raw = _definition()
    raw["adapters"] = {
        "HQ": _adapter([
            "worker.transcode.v1",
            "worker.transcode.av1_hw_hq",
            "worker.transcode.h264_cpu",
        ]),
    }
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={"HQ": SimpleNamespace(enabled=True)},
        fleet_tasks={"encode.task": raw},
    )
    values = task_routes_document(resolve_tasks(config), config.devices)["routes"][0][
        "accepted_option_values"
    ]["profile"]
    assert "fast-hq" in values
    assert "fast" not in values


def test_empty_accepted_domain_is_not_unrestricted(tmp_path: Path) -> None:
    raw = _definition()
    # Has v1 but no encoder family tags → profile domain empties → route rejected.
    raw["adapters"] = {"EMPTY": _adapter(["worker.transcode.v1"])}
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={"EMPTY": SimpleNamespace(enabled=True)},
        fleet_tasks={"encode.task": raw},
    )
    route = task_routes_document(resolve_tasks(config), config.devices)["routes"][0]
    assert route["eligibility"]["reason"] == "missing_capabilities"
    assert route["accepted_option_values"]["profile"] == []


def test_explicit_only_preserves_auto_exclusion_after_capability_pass(
    tmp_path: Path,
) -> None:
    raw = _definition()
    raw["adapters"] = {
        "PIN": _adapter([
            "worker.transcode.v1",
            "worker.transcode.av1_cpu",
            "worker.transcode.h264_cpu",
            "worker.transcode.hevc_cpu",
        ]),
    }
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={"PIN": SimpleNamespace(enabled=True, automatic_placement=False)},
        fleet_tasks={"encode.task": raw},
    )
    route = task_routes_document(resolve_tasks(config), config.devices)["routes"][0]
    assert route["eligibility"] == {"status": "ineligible", "reason": "explicit_only"}
    assert route["accepted_option_values"]["profile"] == [
        "compact", "legacy", "portable",
    ]
    assert resolved_route_eligibility(
        resolve_tasks(config)["encode.task"], "PIN",
        device_enabled=True, device_automatic=False, allow_explicit_only=True,
    ) == ("eligible", "configured")


def test_v2_validator_rejects_missing_map_and_v1_documents() -> None:
    row = {
        "task": "same", "spec_id": "sha256:" + "0" * 64,
        "device": "A", "input_mode": "text",
        "accepted_file_extensions": [],
        "accepted_option_ids": ["profile"],
        "accepted_option_values": {"profile": ["compact"]},
        "eligibility": {"status": "eligible", "reason": "configured"},
    }
    with pytest.raises(TaskContractError):
        validate_task_routes_document({
            "schema": "remrun.fleet.task-routes", "version": 1, "routes": [row],
        })
    with pytest.raises(TaskContractError):
        validate_task_routes_document({
            "schema": "remrun.fleet.task-routes", "version": 2, "routes": [row],
        })
    bare = deepcopy(row)
    del bare["accepted_option_values"]
    with pytest.raises(TaskContractError):
        validate_task_routes_document({
            "schema": "remrun.fleet.task-routes", "version": 3, "routes": [bare],
        })
    empty_means_none = deepcopy(row)
    empty_means_none["accepted_option_values"] = {"profile": []}
    validate_task_routes_document({
        "schema": "remrun.fleet.task-routes", "version": 3, "routes": [empty_means_none],
    })


def test_cross_device_value_maps_may_differ(tmp_path: Path) -> None:
    raw = _definition()
    raw["adapters"] = {
        "CPU": _adapter([
            "worker.transcode.v1", "worker.transcode.av1_cpu",
            "worker.transcode.h264_cpu", "worker.transcode.hevc_cpu",
        ]),
        "HQ": _adapter([
            "worker.transcode.v1", "worker.transcode.av1_hw_hq",
            "worker.transcode.h264_cpu", "worker.transcode.hevc_cpu",
        ]),
    }
    config = SimpleNamespace(
        repo_root=tmp_path,
        devices={
            "CPU": SimpleNamespace(enabled=True),
            "HQ": SimpleNamespace(enabled=True),
        },
        fleet_tasks={"encode.task": raw},
    )
    document = task_routes_document(resolve_tasks(config), config.devices)
    validate_task_routes_document(document)
    by_dev = {row["device"]: row["accepted_option_values"]["profile"]
              for row in document["routes"]}
    assert by_dev["CPU"] == ["compact", "legacy", "portable"]
    assert by_dev["HQ"] == ["fast-hq", "legacy", "portable"]


def test_routes_project_the_sealed_input_suffixes_for_file_input_only(tmp_path: Path) -> None:
    files = _definition()
    files["adapters"] = {"CPU": _adapter(["worker.transcode.v1", "worker.transcode.av1_cpu"])}
    text = _definition("text")
    text["routing"] = {"requirements": [], "requirements_by_option": {}}
    text["options"] = {}
    text["adapters"] = {"CPU": _adapter([])}
    config = SimpleNamespace(repo_root=tmp_path,
                             devices={"CPU": SimpleNamespace(enabled=True)},
                             fleet_tasks={"files.task": files, "text.task": text})
    document = task_routes_document(resolve_tasks(config), config.devices)
    extensions = {row["task"]: row["accepted_file_extensions"] for row in document["routes"]}
    assert extensions == {"files.task": [".unit"], "text.task": []}
    for index, wrong in ((0, []), (1, [".unit"])):
        drifted = deepcopy(document)
        drifted["routes"][index]["accepted_file_extensions"] = wrong
        with pytest.raises(TaskContractError, match="accepted_file_extensions"):
            validate_task_routes_document(drifted)


def _strict_route_reader_accepts(route: dict) -> bool:
    """A strict reader's rule for one route, restated: suffixes are sorted and unique,
    each '*' or '.' plus lowercase ASCII letters and digits, present exactly for file
    input, and any '*' means every file; closed values are unique non-empty strings."""
    extensions = route["accepted_file_extensions"]
    file_input = route["input_mode"] in {"files", "text-or-files"}
    return (extensions == sorted(set(extensions))
            and all(ext == "*" or (ext.startswith(".") and len(ext) > 1 and all(
                char in "abcdefghijklmnopqrstuvwxyz0123456789" for char in ext[1:]))
                for ext in extensions)
            and bool(extensions) == file_input
            and all(value and len(values) == len(set(values))
                    for values in route["accepted_option_values"].values() for value in values))


@pytest.mark.parametrize(("mutate", "needle"), [
    (lambda raw: raw["input"].__setitem__("extensions", [".foo-bar"]), "lowercase suffixes"),
    (lambda raw: raw["input"].__setitem__("extensions", [".tar.gz"]), "lowercase suffixes"),
    (lambda raw: raw["input"].__setitem__("extensions", [".caf\u00e9"]), "lowercase suffixes"),
    (lambda raw: raw["input"].__setitem__("extensions", ["*", ".unit"]), "stand alone"),
    (lambda raw: raw["options"]["quality"].__setitem__("values", ["", "high"]),
     "non-empty strings"),
])
def test_task_grammar_refuses_what_a_strict_route_reader_would_refuse(
    tmp_path: Path, mutate, needle,  # noqa: ANN001
) -> None:
    """The producer must never emit a route a strict reader rejects, because one such
    route invalidates the whole document there. A '*' beside specific suffixes would also
    read as unrestricted while preparation still refuses other suffixes."""
    raw = _definition()
    raw["adapters"] = {"CPU": _adapter(["worker.transcode.v1", "worker.transcode.av1_cpu"])}
    mutate(raw)
    config = SimpleNamespace(repo_root=tmp_path, devices={"CPU": SimpleNamespace(enabled=True)},
                             fleet_tasks={"strict.task": raw})
    with pytest.raises(TaskContractError, match=needle):
        resolve_tasks(config)


def test_every_route_the_grammar_allows_round_trips_to_a_strict_reader(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    every_file = _definition()
    every_file["input"]["extensions"] = ["*"]
    suffixes = _definition()
    suffixes["input"]["extensions"] = [".mp4", ".3gp", ".mp4"]
    text = _definition("text")
    for raw in (every_file, suffixes, text):
        raw["adapters"] = {"CPU": _adapter(["worker.transcode.v1", "worker.transcode.av1_cpu"])}
    config = SimpleNamespace(
        repo_root=tmp_path, devices={"CPU": SimpleNamespace(enabled=True)},
        fleet_tasks={"every.file": every_file, "some.suffixes": suffixes, "text.only": text},
    )
    specs = resolve_tasks(config)
    sample = tmp_path / "notes.txt"
    sample.write_text("payload", encoding="utf-8")
    options = {"profile": "compact"}
    prepare_task_job(specs["every.file"], repo_root=tmp_path, inputs=[str(sample)],
                     options=options)
    with pytest.raises(PreparationError, match="extension is not allowed"):
        prepare_task_job(specs["some.suffixes"], repo_root=tmp_path, inputs=[str(sample)],
                         options=options)

    monkeypatch.setattr(cli, "load_config", lambda: config)
    assert cli.main(["task-interfaces", "--json"]) == cli.EXIT_OK
    document = json.loads(capsys.readouterr().out)
    validate_task_routes_document(document)
    assert all(_strict_route_reader_accepts(route) for route in document["routes"])
    extensions = {route["task"]: route["accepted_file_extensions"] for route in document["routes"]}
    assert extensions == {"every.file": ["*"], "some.suffixes": [".3gp", ".mp4"], "text.only": []}
