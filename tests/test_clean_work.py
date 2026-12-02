"""`remrun clean --work`: prune kept `--transfer commit` trees on every seeded target.

Kept trees used to be pruned only by a later commit launch to the same target, so a
target nobody launched to again kept them indefinitely. Every tree here is left by a
real failing commit run on a LocalSim target, each target with its own state root.
"""
from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path

import pytest

from remrun.cli import EXIT_INFRA, EXIT_INTERNAL, EXIT_OK, main
from remrun.state import clear_unknown_completion_hazard, write_unknown_completion_hazard
from remrun.transport import LocalSimTransport, ProbeResult
from test_commit_run import _events, _git, _posix

TARGETS = ("sim_a", "sim_b", "sim_c")


@pytest.fixture()
def fleet(tmp_path: Path, monkeypatch):
    remrun_root = tmp_path / "remrun"
    (remrun_root / "config").mkdir(parents=True)
    local_base = tmp_path / "local"
    local_base.mkdir()
    (remrun_root / "config" / "defaults.toml").write_text(
        '[transfer]\nmode = "safe"\n'
        'global_exclude = [".git/**", "__pycache__/**"]\n'
        "work_min_free_fraction = 0.0\n"
        "[telemetry]\nenabled = false\n",
        encoding="utf-8",
    )
    devices = (
        "[project_roots]\n"
        f'default = "{_posix(local_base)}"\nmacos = "{_posix(local_base)}"\n'
        f'windows = "{_posix(local_base)}"\n'
    )
    for name in TARGETS:
        devices += (
            f'\n[devices.{name}]\nenabled = true\nrole = "simulation"\nkind = "local-sim"\n'
            f'os = "posix"\nproject_root = "{_posix(tmp_path / "remote")}"\n'
            f'state_root = "{_posix(tmp_path / name)}"\n'
            f'cache_root = "{_posix(tmp_path / "cache" / name)}"\n'
        )
    (remrun_root / "config" / "devices.toml").write_text(devices, encoding="utf-8")
    monkeypatch.setenv("REMRUN_ROOT", str(remrun_root))
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    project = local_base / "proj1"
    (project / "out").mkdir(parents=True)
    (project / "out" / "keep.txt").write_text("tracked output\n", encoding="utf-8")
    _git(project, "init", "-q")
    _git(project, "add", ".")
    _git(project, "commit", "-qm", "base")
    monkeypatch.chdir(project)
    return tmp_path


def _kept_tree(root: Path, target: str, *, expired: bool = True) -> str:
    """A commit run on ``target`` that fails, so its private tree is kept; its id."""
    before = set(_records(root, target))
    assert main(["run", target, "--transfer", "commit", "--output", "out/", "--",
                 sys.executable, "-c", "raise SystemExit(3)"]) == 3
    (work_id,) = set(_records(root, target)) - before
    if expired:
        path = root / "state" / "commit-work" / target / f"{work_id}.json"
        record = json.loads(path.read_text(encoding="utf-8"))
        assert record["state"] == "retained"
        record["created_at"] = "2000-01-01T00:00:00Z"
        path.write_text(json.dumps(record), encoding="utf-8")
    return work_id


def _records(root: Path, target: str) -> dict[str, dict]:
    folder = root / "state" / "commit-work" / target
    return {
        path.stem: json.loads(path.read_text(encoding="utf-8"))
        for path in folder.glob("*.json")
    } if folder.is_dir() else {}


def _trees(root: Path, target: str) -> set[str]:
    work = root / target / "work"
    return {p.name for p in work.iterdir() if p.name != "git"} if work.is_dir() else set()


def _on_disk(path: Path) -> int:
    """Bytes of the regular files under ``path``, symlinks not followed."""
    total = 0
    for dirpath, _dirs, files in os.walk(path):
        for name in files:
            info = os.lstat(os.path.join(dirpath, name))
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
    return total


def _clean(capsys, *args: str) -> tuple[int, list[dict]]:
    capsys.readouterr()
    code = main(["clean", "--work", "--json", *args])
    return code, _events(capsys)


def _named(events: list[dict], name: str) -> list[dict]:
    return [event for event in events if event["event"] == name]


def test_expired_trees_are_pruned_on_every_target_this_controller_seeded(fleet, capsys):
    """No later commit launch reaches these targets, so only `clean --work` frees them;
    `--target` limits it to one device and leaves the others' trees alone."""
    a, b = _kept_tree(fleet, "sim_a"), _kept_tree(fleet, "sim_b")
    assert _trees(fleet, "sim_a") == {a} and _trees(fleet, "sim_b") == {b}

    code, events = _clean(capsys, "--target", "sim_a")
    assert code == EXIT_OK
    assert _trees(fleet, "sim_a") == set() and _records(fleet, "sim_a") == {}
    assert _trees(fleet, "sim_b") == {b} and set(_records(fleet, "sim_b")) == {b}
    assert [(e["target"], e["work_id"], e["outcome"]) for e in _named(events, "work_pruned")] \
        == [("sim_a", a, "removed")]

    code, events = _clean(capsys)
    assert code == EXIT_OK
    assert _trees(fleet, "sim_b") == set() and _records(fleet, "sim_b") == {}
    (summary,) = _named(events, "clean_work")
    assert summary["removed"] == 1 and summary["failed"] == 0
    assert main(["clean", "--work", "--target", "nosuchbox"]) == EXIT_INTERNAL


def test_a_tree_whose_run_holds_its_fence_is_kept_and_reported(fleet, capsys):
    """A fenced run may still be using its tree, and its output lease says the tree may
    hold the only copy of an output, so age alone never removes it."""
    work_id = _kept_tree(fleet, "sim_a")
    record = _records(fleet, "sim_a")[work_id]
    write_unknown_completion_hazard(record["project_id"], "sim_a", record["run_id"],
                                    per_run=True, outputs=["out/"])
    code, events = _clean(capsys)
    assert code == EXIT_OK
    assert _trees(fleet, "sim_a") == {work_id}
    assert [(e["work_id"], e["reason"]) for e in _named(events, "work_kept")] \
        == [(work_id, "fenced")]
    assert _named(events, "work_pruned") == []

    assert clear_unknown_completion_hazard(record["project_id"], record["run_id"],
                                           per_run=True)
    assert _clean(capsys)[0] == EXIT_OK
    assert _trees(fleet, "sim_a") == set()


def test_a_tree_inside_its_retention_is_kept(fleet, capsys):
    """A kept tree is evidence of a failed run for `failed_log_retention_days`; only the
    expired one beside it goes."""
    young = _kept_tree(fleet, "sim_a", expired=False)
    old = _kept_tree(fleet, "sim_a")
    code, events = _clean(capsys)
    assert code == EXIT_OK
    assert _trees(fleet, "sim_a") == {young} and set(_records(fleet, "sim_a")) == {young}
    assert [(e["work_id"], e["reason"]) for e in _named(events, "work_kept")] \
        == [(young, "retention")]
    assert [e["work_id"] for e in _named(events, "work_pruned")] == [old]


def test_an_unreachable_target_is_reported_and_the_others_are_still_pruned(
    fleet, capsys, monkeypatch
):
    trees = {target: _kept_tree(fleet, target) for target in TARGETS}
    before = _records(fleet, "sim_b")
    real_probe = LocalSimTransport.probe

    def probe(self):  # noqa: ANN001
        if self.device.name == "sim_b":
            return ProbeResult(reachable=False, address=None, detail="connection timed out")
        return real_probe(self)

    monkeypatch.setattr(LocalSimTransport, "probe", probe)
    code, events = _clean(capsys)
    assert code == EXIT_INFRA
    assert _trees(fleet, "sim_a") == set() and _trees(fleet, "sim_c") == set()
    # Nothing was attempted there: the tree and its record are as they were.
    assert _trees(fleet, "sim_b") == {trees["sim_b"]} and _records(fleet, "sim_b") == before
    (failed,) = _named(events, "work_target_failed")
    assert (failed["target"], failed["work_ids"]) == ("sim_b", [trees["sim_b"]])
    assert "timed out" in failed["detail"]
    (summary,) = _named(events, "clean_work")
    assert (summary["removed"], summary["failed_targets"]) == (2, ["sim_b"])


def test_a_record_naming_any_other_directory_is_refused_dry_or_not(fleet, capsys):
    """Removal is recursive and the path comes from a controller-local record, so a
    record that names anything but `<state_root>/work/<its id>` is never measured as
    prunable nor deleted; the refusal is reported and the exit is nonzero."""
    victim = fleet / "victim"
    victim.mkdir()
    (victim / "keep.txt").write_text("precious", encoding="utf-8")
    work_id = _kept_tree(fleet, "sim_a")
    path = fleet / "state" / "commit-work" / "sim_a" / f"{work_id}.json"
    record = json.loads(path.read_text(encoding="utf-8"))
    record["path"] = str(victim)
    path.write_text(json.dumps(record), encoding="utf-8")
    for args in (("--dry-run",), ()):
        code, events = _clean(capsys, *args)
        assert code == EXIT_INFRA
        assert [e["work_id"] for e in _named(events, "work_remove_refused")] == [work_id]
        assert _named(events, "work_prunable") == []
        assert (victim / "keep.txt").read_text(encoding="utf-8") == "precious"
        assert _trees(fleet, "sim_a") == {work_id} and path.exists()


def test_a_dry_run_removes_nothing_and_lists_what_a_real_run_removes(fleet, capsys):
    a, b = _kept_tree(fleet, "sim_a"), _kept_tree(fleet, "sim_b")
    records = {target: _records(fleet, target) for target in ("sim_a", "sim_b")}
    sizes = {a: _on_disk(fleet / "sim_a" / "work" / a), b: _on_disk(fleet / "sim_b" / "work" / b)}
    assert all(sizes.values())

    code, events = _clean(capsys, "--dry-run")
    assert code == EXIT_OK
    assert _trees(fleet, "sim_a") == {a} and _trees(fleet, "sim_b") == {b}
    assert {target: _records(fleet, target) for target in ("sim_a", "sim_b")} == records
    listed = {e["work_id"]: e["bytes"] for e in _named(events, "work_prunable")}
    assert listed == sizes
    (summary,) = _named(events, "clean_work")
    assert (summary["prunable"], summary["bytes"], summary["unmeasured"]) \
        == (2, sum(sizes.values()), 0)

    code, events = _clean(capsys)
    assert code == EXIT_OK
    assert {e["work_id"] for e in _named(events, "work_pruned")} == set(listed)
