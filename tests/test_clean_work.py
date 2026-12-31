"""`remrun clean --work`: prune kept `--transfer commit` trees on every seeded target.

Kept trees used to be pruned only by a later commit launch to the same target, so a
target nobody launched to again kept them indefinitely. Every tree here is left by a
real failing commit run on a LocalSim target, each target with its own state root.
Pruning at a commit launch shares the same rules, so the safety tests run both.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import remrun.isolated as isolated
import remrun.state as state_module
from remrun.cli import EXIT_INFRA, EXIT_INTERNAL, EXIT_OK, main
from remrun.config import load_config, load_retention
from remrun.models import Device
from remrun.remote import runner
from remrun.state import (
    clear_unknown_completion_hazard,
    write_json,
    write_unknown_completion_hazard,
)
from remrun.transport import LocalSimTransport, ProbeResult, SSHPowerShellTransport, TransportError
from test_commit_run import _events, _git, _posix

TARGETS = ("sim_a", "sim_b", "sim_c")


def _write_devices(root: Path, devices: dict[str, Path]) -> None:
    """Configure each named local-sim device with ``state_root``."""
    local_base = root / "local"
    text = (
        "[project_roots]\n"
        f'default = "{_posix(local_base)}"\nmacos = "{_posix(local_base)}"\n'
        f'windows = "{_posix(local_base)}"\n'
    )
    for name, state_root in devices.items():
        text += (
            f'\n[devices."{name}"]\nenabled = true\nrole = "simulation"\nkind = "local-sim"\n'
            f'os = "posix"\nproject_root = "{_posix(root / "remote")}"\n'
            f'state_root = "{_posix(state_root)}"\n'
            f'cache_root = "{_posix(root / "cache" / name.replace("/", "-"))}"\n'
        )
    (root / "remrun" / "config" / "devices.toml").write_text(text, encoding="utf-8")


@pytest.fixture()
def fleet(tmp_path: Path, monkeypatch):
    (tmp_path / "remrun" / "config").mkdir(parents=True)
    (tmp_path / "local").mkdir()
    (tmp_path / "remrun" / "config" / "defaults.toml").write_text(
        '[transfer]\nmode = "safe"\n'
        'global_exclude = [".git/**", "__pycache__/**"]\n'
        "work_min_free_fraction = 0.0\n"
        "[telemetry]\nenabled = false\n",
        encoding="utf-8",
    )
    _write_devices(tmp_path, {name: tmp_path / name for name in TARGETS})
    monkeypatch.setenv("REMRUN_ROOT", str(tmp_path / "remrun"))
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    project = tmp_path / "local" / "proj1"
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
        _edit_record(root, target, work_id, created_at="2000-01-01T00:00:00Z",
                     updated_at="2000-01-01T00:00:00Z")
    return work_id


def _edit_record(root: Path, target: str, work_id: str, **changes: object) -> dict:
    path = _registry(root, target) / f"{work_id}.json"
    record = json.loads(path.read_text(encoding="utf-8"))
    record.update(changes)
    path.write_text(json.dumps(record), encoding="utf-8")
    return record


def _registry(root: Path, target: str) -> Path:
    return root / "state" / "commit-work" / target.replace("/", "-")


def _records(root: Path, target: str) -> dict[str, dict]:
    folder = _registry(root, target)
    return {
        path.stem: json.loads(path.read_text(encoding="utf-8"))
        for path in folder.glob("*.json")
    } if folder.is_dir() else {}


def _trees(root: Path, target: str) -> set[str]:
    work = root / target / "work"
    return {p.name for p in work.iterdir() if p.name not in {"git", "inputs"}} \
        if work.is_dir() else set()


def _freed(path: Path) -> int:
    """What removing ``path`` frees, counted independently of remrun: each regular file
    once, and nothing for a file also hard-linked from outside ``path``."""
    sizes: dict[tuple[int, int], tuple[int, int]] = {}
    seen: dict[tuple[int, int], int] = {}
    for dirpath, _dirs, files in os.walk(path):
        for name in files:
            info = os.lstat(os.path.join(dirpath, name))
            if stat.S_ISREG(info.st_mode):
                key = (info.st_dev, info.st_ino)
                sizes[key] = (info.st_size, info.st_nlink)
                seen[key] = seen.get(key, 0) + 1
    return sum(size for key, (size, links) in sizes.items() if seen[key] >= links)


def _clean(capsys, *args: str) -> tuple[int, list[dict]]:
    capsys.readouterr()
    code = main(["clean", "--work", "--json", *args])
    return code, _events(capsys)


def _named(events: list[dict], name: str) -> list[dict]:
    return [event for event in events if event["event"] == name]


def _launch_prunes(target: str) -> None:
    """A commit launch on ``target``: it prunes that target's trees before seeding."""
    main(["run", target, "--transfer", "commit", "--output", "other/", "--",
          sys.executable, "-c", "print(1)"])


# --- what clean --work removes ------------------------------------------------------

def test_a_kept_tree_ages_from_the_end_of_its_run(fleet, capsys):
    # Counted from its start, a run longer than the limit lost its evidence, and any
    # output not yet delivered, minutes after it failed.
    target = TARGETS[0]
    work_id = _kept_tree(fleet, target, expired=False)
    _edit_record(fleet, target, work_id, created_at="2000-01-01T00:00:00Z")
    assert _clean(capsys, "--target", target)[0] == EXIT_OK
    assert _trees(fleet, target) == {work_id}


def test_clean_work_reaches_a_target_where_every_run_succeeded(fleet, capsys):
    # Nothing is recorded for it any more, but the git caches it left are still there.
    target = TARGETS[0]
    assert main(["run", target, "--transfer", "commit", "--output", "out/", "--",
                 sys.executable, "-c", "print(1)"]) == EXIT_OK
    assert _records(fleet, target) == {}
    (cache,) = (fleet / target / "work" / "git").iterdir()
    for path in (cache / "refs" / "remrun" / "runs", cache):
        os.utime(path, (1, 1))
    code, events = _clean(capsys, "--target", target)
    assert code == EXIT_OK and not cache.exists()


def test_clean_work_removes_idle_git_caches(fleet, capsys):
    # A target nobody launches on any more would otherwise keep them all.
    target = TARGETS[0]
    _kept_tree(fleet, target, expired=False)
    (used,) = (fleet / target / "work" / "git").iterdir()
    idle = used.with_name(f"{1:016x}.git")
    (idle / "refs").mkdir(parents=True)
    os.utime(idle, (1, 1))
    code, events = _clean(capsys, "--target", target, "--dry-run")
    assert code == EXIT_OK and idle.exists()
    assert [event["count"] for event in _named(events, "git_caches_prunable")] == [1]
    code, events = _clean(capsys, "--target", target)
    assert code == EXIT_OK and used.exists() and not idle.exists()
    assert [event["count"] for event in _named(events, "git_caches_pruned")] == [1]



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
    _edit_record(fleet, "sim_a", work_id, path=str(victim))
    for args in (("--dry-run",), ()):
        code, events = _clean(capsys, *args)
        assert code == EXIT_INFRA
        assert [e["work_id"] for e in _named(events, "work_remove_refused")] == [work_id]
        assert _named(events, "work_prunable") == []
        assert (victim / "keep.txt").read_text(encoding="utf-8") == "precious"
        assert _trees(fleet, "sim_a") == {work_id} and work_id in _records(fleet, "sim_a")


def test_a_dry_run_removes_nothing_and_reports_the_bytes_a_removal_frees(
    fleet, capsys, monkeypatch
):
    """The listing is what a real run then removes, and its bytes are what removing
    each tree frees: a hard link inside the tree counts once, and git objects the tree
    shares with the target's cache count not at all. The sum is made on the target, so
    no per-file listing of a tree crosses the connection."""
    a, b = _kept_tree(fleet, "sim_a"), _kept_tree(fleet, "sim_b")
    tree = fleet / "sim_a" / "work" / a / "tree"
    (tree / "big.bin").write_bytes(b"x" * 100_000)
    os.link(tree / "big.bin", tree / "big-again.bin")
    shared = [p for p in (tree / ".git").rglob("*") if p.is_file() and p.stat().st_nlink > 1]
    assert shared  # the clone hard-links the cache's objects
    records = {target: _records(fleet, target) for target in ("sim_a", "sim_b")}
    sizes = {a: _freed(fleet / "sim_a" / "work" / a), b: _freed(fleet / "sim_b" / "work" / b)}
    every_path = sum(p.lstat().st_size for p in (fleet / "sim_a" / "work" / a).rglob("*")
                     if p.is_file() and not p.is_symlink())
    assert every_path - sizes[a] == 100_000 + sum(p.stat().st_size for p in shared)

    def no_manifest(self, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        pytest.fail("a dry run must not fetch a tree's manifest")

    monkeypatch.setattr(LocalSimTransport, "manifest", no_manifest)
    code, events = _clean(capsys, "--dry-run")
    assert code == EXIT_OK
    assert _trees(fleet, "sim_a") == {a} and _trees(fleet, "sim_b") == {b}
    assert {target: _records(fleet, target) for target in ("sim_a", "sim_b")} == records
    listed = {e["work_id"]: e["bytes"] for e in _named(events, "work_prunable")}
    assert listed == sizes
    (summary,) = _named(events, "clean_work")
    assert (summary["prunable"], summary["bytes"]) == (2, sum(sizes.values()))

    code, events = _clean(capsys)
    assert code == EXIT_OK
    assert {e["work_id"] for e in _named(events, "work_pruned")} == set(listed)


# --- review regressions: each holds for clean --work and for a commit launch ---------


def test_a_linked_work_root_is_never_measured_or_emptied(fleet, capsys):
    """`<state_root>/work` replaced by a link (a junction on Windows) would carry a
    recursive removal outside the state root; the target refuses it."""
    work_id = _kept_tree(fleet, "sim_a")
    outside = fleet / "outside"
    shutil.move(fleet / "sim_a" / "work", outside)
    (fleet / "sim_a" / "work").symlink_to(outside, target_is_directory=True)
    for args in (("--dry-run",), ()):
        code, events = _clean(capsys, *args)
        assert code == EXIT_INFRA
        assert _named(events, "work_prunable") == []
        (refused,) = _named(events, "work_remove_refused")
        assert refused["work_id"] == work_id and "link" in refused["reason"]
        assert (outside / work_id / "tree" / "out" / "keep.txt").is_file()
    _launch_prunes("sim_a")
    assert (outside / work_id / "tree" / "out" / "keep.txt").is_file()
    assert work_id in _records(fleet, "sim_a")


def test_a_fence_published_as_its_controller_exits_keeps_the_tree(fleet, capsys, monkeypatch):
    """A tree recorded `active` is protected by its controller until the controller
    publishes the run's fence at dispatch and, for a durable run, exits. A pruner that
    read the fence before seeing the controller gone would delete a running tree."""
    work_id = _kept_tree(fleet, "sim_a")
    record = _edit_record(fleet, "sim_a", work_id, state="active", pid=999_999)
    real_liveness = state_module.pid_liveness

    def dispatch_then_exit(pid):  # noqa: ANN001
        if pid == 999_999:
            write_unknown_completion_hazard(record["project_id"], "sim_a", record["run_id"],
                                            per_run=True, outputs=["elsewhere/"])
            return False
        return real_liveness(pid)

    monkeypatch.setattr(state_module, "pid_liveness", dispatch_then_exit)
    code, events = _clean(capsys)
    assert code == EXIT_OK and _trees(fleet, "sim_a") == {work_id}
    assert [e["reason"] for e in _named(events, "work_kept")] == ["fenced"]

    assert clear_unknown_completion_hazard(record["project_id"], record["run_id"],
                                           per_run=True)
    _launch_prunes("sim_a")
    assert work_id in _trees(fleet, "sim_a")


def test_clean_judges_a_tree_again_just_before_removing_it(fleet, capsys, monkeypatch):
    """Reaching a target can take seconds; a fence published meanwhile keeps the tree."""
    work_id = _kept_tree(fleet, "sim_a")
    record = _records(fleet, "sim_a")[work_id]
    real_probe = LocalSimTransport.probe

    def probe_while_a_fence_appears(self):  # noqa: ANN001
        write_unknown_completion_hazard(record["project_id"], "sim_a", record["run_id"],
                                        per_run=True, outputs=["elsewhere/"])
        return real_probe(self)

    monkeypatch.setattr(LocalSimTransport, "probe", probe_while_a_fence_appears)
    code, events = _clean(capsys)
    assert code == EXIT_OK and _trees(fleet, "sim_a") == {work_id}
    assert [e["reason"] for e in _named(events, "work_kept")] == ["fenced"]


def test_device_names_that_share_a_record_folder_never_act_on_each_others_trees(
    fleet, capsys
):
    """`lab/win` and `lab-win` keep their records in one folder. Each record names its
    target, and only that target may remove its tree."""
    shared = fleet / "lab-state"
    _write_devices(fleet, {"lab-win": shared, "lab/win": shared})
    work_id = _kept_tree(fleet, "lab-win")
    for args in (("--target", "lab/win"), ()):
        code, events = _clean(capsys, *args)
        assert code == EXIT_INFRA
        (failed,) = _named(events, "work_target_failed")
        assert failed["work_ids"] == [work_id] and "share" in failed["detail"]
        assert (shared / "work" / work_id).is_dir()
    config = load_config()
    isolated.prune_work_trees(
        LocalSimTransport(config.devices["lab/win"]),
        SimpleNamespace(target=SimpleNamespace(name="lab/win")),
        load_retention(config), lambda *a, **k: None,
    )
    assert (shared / "work" / work_id).is_dir() and work_id in _records(fleet, "lab-win")


def test_a_tree_another_run_made_at_the_same_path_is_never_removed(fleet, capsys):
    """A stale record whose work id another run later reused names a tree that is not
    its own: the owner marker written at seeding tells them apart on the target. A tree
    seeded before markers existed has none, and stays removable by its own record."""
    work_id = _kept_tree(fleet, "sim_a")
    seeded = _records(fleet, "sim_a")[work_id].get("owner")
    _edit_record(fleet, "sim_a", work_id, owner="0123456789abcdef")
    code, events = _clean(capsys)
    assert code == EXIT_INFRA
    (refused,) = _named(events, "work_remove_refused")
    assert "another run" in refused["reason"]
    assert work_id in _trees(fleet, "sim_a")
    _launch_prunes("sim_a")
    assert work_id in _trees(fleet, "sim_a")
    marker = fleet / "sim_a" / "work" / work_id / "owner"
    assert marker.read_text(encoding="ascii") == seeded

    _edit_record(fleet, "sim_a", work_id, owner=None)  # a pre-marker record never
    assert _clean(capsys, "--include-unmarked")[0] == EXIT_INFRA  # takes a marked tree
    assert work_id in _trees(fleet, "sim_a")


def test_a_record_that_cannot_be_deleted_does_not_stop_the_sweep(fleet, capsys, monkeypatch):
    a = _kept_tree(fleet, "sim_a")
    _kept_tree(fleet, "sim_b")
    blocked = _registry(fleet, "sim_a") / f"{a}.json"
    real_unlink = Path.unlink

    def unlink(self, missing_ok=False):  # noqa: ANN001
        if self == blocked:
            raise PermissionError(13, "Permission denied", str(self))
        return real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", unlink)
    code, events = _clean(capsys)
    assert code == EXIT_INFRA
    assert _trees(fleet, "sim_b") == set() and _records(fleet, "sim_b") == {}
    assert _trees(fleet, "sim_a") == set() and a in _records(fleet, "sim_a")
    (stuck,) = _named(events, "work_record_unremovable")
    assert stuck["work_id"] == a and "Permission denied" in stuck["detail"]
    monkeypatch.setattr(Path, "unlink", real_unlink)
    assert _clean(capsys)[0] == EXIT_OK and _records(fleet, "sim_a") == {}


def test_a_target_lost_while_measuring_fails_the_dry_run(fleet, capsys, monkeypatch):
    _kept_tree(fleet, "sim_a")
    b = _kept_tree(fleet, "sim_b")
    real = {name: getattr(LocalSimTransport, name, None) for name in ("work_tree", "manifest")}

    def disconnecting(name):  # noqa: ANN001
        def call(self, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
            if self.device.name == "sim_a":
                raise TransportError("ssh: connection reset by peer")
            return real[name](self, *args, **kwargs)
        return call

    # The tree is measured through the runner op (a manifest before it).
    for name in real:
        monkeypatch.setattr(LocalSimTransport, name, disconnecting(name), raising=False)
    code, events = _clean(capsys, "--dry-run")
    assert code == EXIT_INFRA
    (failed,) = _named(events, "work_target_failed")
    assert failed["target"] == "sim_a" and "connection reset" in failed["detail"]
    assert [e["work_id"] for e in _named(events, "work_prunable")] == [b]
    assert all(e["bytes"] is not None for e in _named(events, "work_prunable"))


def test_a_windows_tree_that_can_be_neither_inspected_nor_deleted_keeps_its_record(fleet):
    """PowerShell's `Test-Path` answers false when access is denied, so a removal
    judged by it reported success while the tree stayed. The runner op reports the
    failure, and the record stays to be retried."""
    device = Device.from_mapping("winbox", {
        "kind": "ssh-powershell", "os": "windows", "shell": "pwsh",
        "address_candidates": ["winbox.invalid"], "project_root": "C:\\p",
        "state_root": "C:\\remrun-state",
    })
    transport = SSHPowerShellTransport(device)
    transport._address = "winbox.invalid"
    sent: list[dict] = []

    def windows_host_denying_access(address, script, input_bytes=None, **kwargs):  # noqa: ANN001, ANN003
        if input_bytes is not None:  # the runner, piped to the target's python
            slot = re.search(rb"\n_LEGACY_REQUEST = '([^']+)'\n", input_bytes)
            sent.append(json.loads(base64.b64decode(slot.group(1))))
            return subprocess.CompletedProcess(
                script, 1, b"", b"PermissionError: [WinError 5] Access is denied")
        # Remove-Item -ErrorAction SilentlyContinue fails quietly, and Test-Path
        # reports a path it may not inspect as absent.
        return subprocess.CompletedProcess(script, 0, b"", b"")

    transport._remote = windows_host_denying_access
    work_id, path = "0123456789", "C:\\remrun-state\\work\\0123456789"
    write_json(fleet / "state" / "commit-work" / "winbox" / f"{work_id}.json", {
        "version": 1, "work_id": work_id, "run_id": "r1", "project_id": "proj1",
        "target": "winbox", "path": path, "state": "retained",
    })
    outcome = isolated.remove_work(transport, "winbox", work_id, path, lambda *a, **k: None)
    assert outcome == "remove_failed"
    assert [(r["op"], r["action"], r["work_id"]) for r in sent] == [
        ("work_tree", "remove", work_id)
    ]
    record = _records(fleet, "winbox")[work_id]
    assert record["state"] == "remove_failed" and "Access is denied" in record["reason"]


def test_the_runner_reports_a_tree_it_cannot_inspect_as_a_failure(tmp_path):
    """On the target, a permission error is never read as the tree being absent."""
    if os.name == "nt" or os.geteuid() == 0:
        pytest.skip("POSIX permission bits do not deny the owner here")
    root = tmp_path / "st"
    assert runner.work_tree({"action": "mark", "state_root": str(root),
                             "work_id": "0123456789", "owner": "o1"}) == {"status": "marked"}
    (root / "work").chmod(0)
    try:
        for action in ("size", "remove"):
            with pytest.raises(PermissionError):
                runner.work_tree({"action": action, "state_root": str(root),
                                  "work_id": "0123456789", "owner": "o1"})
    finally:
        (root / "work").chmod(0o700)
    assert (root / "work" / "0123456789" / "owner").read_text(encoding="ascii") == "o1"


def test_a_retired_targets_records_can_be_forgotten_here_only(fleet, capsys):
    """A target removed from the configuration can never be reached again, so its
    records would fail every `clean --work`. Forgetting them is explicit, refused for a
    configured device, and never touches the trees themselves."""
    _kept_tree(fleet, "sim_a")
    retired = _kept_tree(fleet, "sim_c", expired=False)
    _write_devices(fleet, {name: fleet / name for name in ("sim_a", "sim_b")})
    code, events = _clean(capsys, "--dry-run")
    assert code == EXIT_INFRA
    (failed,) = _named(events, "work_target_failed")
    assert failed["target"] == "sim_c" and "--forget-target" in failed["detail"]

    assert main(["clean", "--work", "--forget-target", "sim_a"]) == EXIT_INTERNAL
    assert _records(fleet, "sim_a")
    code, events = _clean(capsys, "--forget-target", "sim_c", "--dry-run")
    assert code == EXIT_OK and set(_records(fleet, "sim_c")) == {retired}
    assert _named(events, "work_target_forgotten")[0]["work_ids"] == [retired]
    assert _clean(capsys, "--forget-target", "sim_c")[0] == EXIT_OK
    assert not _registry(fleet, "sim_c").exists()
    assert _trees(fleet, "sim_c") == {retired}  # nothing remote is touched
    assert _clean(capsys)[0] == EXIT_OK
    assert main(["clean", "--work", "--forget-target", "sim_c"]) == EXIT_INTERNAL


# --- second review: removal races, unmarked trees, folder aliases --------------------

WID = "0123456789"


def _remove(root: Path, owner: str | None = "o1", **extra: object) -> dict:
    return runner.work_tree({"action": "remove", "state_root": str(root), "work_id": WID,
                             "owner": owner, **extra})


def _marked_tree(root: Path) -> Path:
    assert runner.work_tree({"action": "mark", "state_root": str(root), "work_id": WID,
                             "owner": "o1"}) == {"status": "marked"}
    tree = root / "work" / WID / "tree"
    tree.mkdir()
    (tree / "f.txt").write_text("run output", encoding="utf-8")
    return tree


def _decoy(tmp_path: Path, *, marked: bool) -> Path:
    """A directory outside the state root, at the same relative name."""
    decoy = tmp_path / "outside" / WID
    decoy.mkdir(parents=True)
    (decoy / "precious.txt").write_text("precious", encoding="utf-8")
    if marked:
        (decoy / "owner").write_text("o1", encoding="ascii")
    return decoy


def _swap_work_for_link(root: Path, tmp_path: Path) -> None:
    (root / "work").rename(tmp_path / "work-moved")
    (root / "work").symlink_to(tmp_path / "outside", target_is_directory=True)


@pytest.mark.skipif(os.name == "nt", reason="Windows has no directory handles; see the docs")
def test_a_removal_is_not_redirected_by_an_ancestor_replaced_after_the_checks(
    tmp_path, monkeypatch
):
    """The checks and the removal reach the tree through directories opened without
    following links, so replacing `work` with a link in between changes nothing: the
    tree that was checked is the one removed."""
    assert runner._PINNED  # every POSIX target takes the directory-handle path
    root = tmp_path / "st"
    _marked_tree(root)
    decoy = _decoy(tmp_path, marked=True)
    real = runner._remove_tree

    def swap_then_remove(*args):  # noqa: ANN002
        _swap_work_for_link(root, tmp_path)
        return real(*args)

    monkeypatch.setattr(runner, "_remove_tree", swap_then_remove)
    assert _remove(root) == {"status": "removed"}
    assert (decoy / "precious.txt").read_text(encoding="utf-8") == "precious"
    assert not (tmp_path / "work-moved" / WID).exists()


def test_a_check_by_path_is_repeated_just_before_the_removal(tmp_path, monkeypatch):
    """Without directory handles (Windows), a link swapped in after the first checks is
    caught by checking again just before removing."""
    root = tmp_path / "st"
    _marked_tree(root)
    decoy = _decoy(tmp_path, marked=True)
    monkeypatch.setattr(runner, "_PINNED", False, raising=False)
    real = getattr(runner, "_marker", None)

    def swap_while_reading_the_marker(*args):  # noqa: ANN002
        _swap_work_for_link(root, tmp_path)
        return real(*args)

    monkeypatch.setattr(runner, "_marker", swap_while_reading_the_marker, raising=False)
    answer = _remove(root)
    assert answer["status"] == "refused" and "link" in answer["reason"]
    assert (decoy / "precious.txt").read_text(encoding="utf-8") == "precious"
    assert (tmp_path / "work-moved" / WID / "tree" / "f.txt").is_file()


def test_both_sides_of_the_resolution_check_drop_a_long_path_prefix(tmp_path, monkeypatch):
    """Windows may return a `\\\\?\\` path for a long tree path but not for its state
    root; the same directory must not be refused for that."""
    root = tmp_path / "st"
    _marked_tree(root)
    monkeypatch.setattr(runner, "_PINNED", False, raising=False)
    real = os.path.realpath

    def long_path_realpath(path, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        resolved = real(path, *args, **kwargs)
        return "\\\\?\\" + resolved if str(path).endswith(WID) else resolved

    monkeypatch.setattr(runner.os.path, "realpath", long_path_realpath)
    assert _remove(root) == {"status": "removed"}
    assert not (root / "work" / WID).exists()


def test_seeding_never_claims_a_directory_it_did_not_create(fleet, monkeypatch):
    """A new run that draws the id of an existing, unmarked tree must neither adopt it
    nor, when it gives up, remove it as its own."""
    tree = fleet / "sim_a" / "work" / WID / "tree"
    tree.mkdir(parents=True)
    (tree / "result.csv").write_text("another controller's output", encoding="utf-8")
    real = isolated.secrets.token_hex
    monkeypatch.setattr(isolated.secrets, "token_hex",
                        lambda n=None: WID if n == 5 else real(n))
    assert main(["run", "sim_a", "--transfer", "commit", "--output", "out/", "--",
                 sys.executable, "-c", "print(1)"]) != EXIT_OK
    assert (tree / "result.csv").read_text(encoding="utf-8") == "another controller's output"
    assert _records(fleet, "sim_a") == {}


def test_an_unmarked_tree_is_kept_until_an_operator_includes_it(fleet, capsys):
    """A tree without an owner marker cannot be told from another controller's, so no
    sweep removes it by default; it is reported with its path and size. Its own
    pre-marker record removes it once `--include-unmarked` says the operator checked."""
    work_id = _kept_tree(fleet, "sim_a")
    work = fleet / "sim_a" / "work" / work_id
    (work / "owner").unlink()
    _edit_record(fleet, "sim_a", work_id, owner=None)
    size = _freed(work)
    for args in (("--dry-run",), ()):
        code, events = _clean(capsys, *args)
        assert code == EXIT_OK and work.is_dir()
        (kept,) = _named(events, "work_kept")
        assert (kept["reason"], kept["path"], kept["bytes"]) == (
            "legacy-unmarked", str(work), size)
        assert _named(events, "work_prunable") == _named(events, "work_pruned") == []
    _launch_prunes("sim_a")
    assert work.is_dir() and work_id in _records(fleet, "sim_a")

    code, events = _clean(capsys, "--include-unmarked", "--dry-run")
    assert code == EXIT_OK and [e["bytes"] for e in _named(events, "work_prunable")] == [size]
    code, events = _clean(capsys, "--include-unmarked")
    assert code == EXIT_OK and not work.exists() and _records(fleet, "sim_a") == {}


def test_records_are_matched_to_devices_by_folder_identity(fleet, capsys):
    """On a case-insensitive volume a retired `WinBox` and a configured `winbox` keep
    their records in one folder. The configured device's trees are still cleaned, and
    forgetting the retired one deletes only its own records."""
    _write_devices(fleet, {"winbox": fleet / "winbox"})
    write_json(fleet / "state" / "commit-work" / "WinBox" / "fedcba9876.json", {
        "version": 1, "work_id": "fedcba9876", "run_id": "r-retired", "project_id": "proj1",
        "target": "WinBox", "path": str(fleet / "elsewhere"), "state": "retained",
        "created_at": "2000-01-01T00:00:00Z",
    })
    old = _kept_tree(fleet, "winbox", expired=False)
    young = _kept_tree(fleet, "winbox", expired=False)
    _edit_record(fleet, "winbox", old, updated_at="2000-01-01T00:00:00Z")
    _clean(capsys)
    assert _trees(fleet, "winbox") == {young} and old not in _records(fleet, "winbox")

    assert _clean(capsys, "--forget-target", "WinBox")[0] == EXIT_OK
    assert young in _records(fleet, "winbox")
    assert "fedcba9876" not in _records(fleet, "WinBox")
    assert _clean(capsys)[0] == EXIT_OK


def test_a_tree_under_a_state_root_that_is_gone_is_absent(tmp_path, monkeypatch):
    """A state root removed on the target leaves nothing to remove: the record goes,
    whether the target checks through directory handles or by path."""
    for pinned in (True, False):
        monkeypatch.setattr(runner, "_PINNED", pinned)
        assert _remove(tmp_path / f"gone-{pinned}") == {"status": "absent"}


# --- the targets' --input caches ------------------------------------------------------


def _input_run(target: str, data: bytes, *, fail: bool = False) -> str:
    """A commit run on ``target`` with ``data`` as its --input; the input's digest. A
    failing run keeps its tree, which goes on naming the input."""
    (Path.cwd() / "data").mkdir(exist_ok=True)
    (Path.cwd() / "data" / "in.bin").write_bytes(data)
    assert main(["run", target, "--transfer", "commit", "--output", "out/",
                 "--input", "data/in.bin", "--", sys.executable, "-c",
                 "raise SystemExit(3)" if fail else "print(1)"]) == (3 if fail else EXIT_OK)
    return hashlib.sha256(data).hexdigest()


def _inputs(root: Path, target: str) -> set[str]:
    cache = root / target / "work" / "inputs"
    return {p.name for p in cache.iterdir() if not p.name.startswith(".")} \
        if cache.is_dir() else set()


def _unused_since_2000(root: Path, target: str, digest: str) -> None:
    os.utime(root / target / "work" / "inputs" / digest, (946684800, 946684800))


def test_cached_inputs_are_pruned_once_no_tree_names_them_and_they_go_unused(fleet, capsys):
    """A cached --input outlives the runs that used it. `clean --work` frees it once no
    live or kept tree names it and no run has used it for the retention, also on a
    target where no tree record is left; a commit launch does the same on its target.
    One a kept tree still names stays until that tree goes."""
    kept_by_tree = _input_run("sim_a", b"the kept tree's input", fail=True)
    unused = _input_run("sim_a", b"a finished run's input")
    alone = _input_run("sim_b", b"the only input on sim_b")
    at_launch = _input_run("sim_c", b"pruned by a launch")
    assert _records(fleet, "sim_b") == {}
    for target, digest in (("sim_a", kept_by_tree), ("sim_a", unused), ("sim_b", alone),
                           ("sim_c", at_launch)):
        _unused_since_2000(fleet, target, digest)

    _launch_prunes("sim_c")
    assert _inputs(fleet, "sim_c") == set()

    due = {("sim_a", unused, len(b"a finished run's input")),
           ("sim_b", alone, len(b"the only input on sim_b"))}
    code, events = _clean(capsys, "--dry-run")
    assert code == EXIT_OK
    assert {(e["target"], e["sha256"], e["bytes"]) for e in _named(events, "input_prunable")} \
        == due
    assert _inputs(fleet, "sim_a") == {kept_by_tree, unused} and _inputs(fleet, "sim_b")
    (summary,) = _named(events, "clean_work")
    assert (summary["inputs_prunable"], summary["input_bytes"]) == (2, sum(s for *_, s in due))

    code, events = _clean(capsys)
    assert code == EXIT_OK
    assert _inputs(fleet, "sim_a") == {kept_by_tree} and _inputs(fleet, "sim_b") == set()
    assert {(e["target"], e["sha256"], e["bytes"]) for e in _named(events, "input_pruned")} \
        == due
    assert [(e["sha256"], e["reason"]) for e in _named(events, "input_kept")] \
        == [(kept_by_tree, "referenced")]
    assert not (_registry(fleet, "sim_b") / "input-cache").exists()  # nothing left there
    (summary,) = _named(events, "clean_work")
    assert (summary["inputs_removed"], summary["input_bytes"]) == (2, sum(s for *_, s in due))

    (work_id,) = _records(fleet, "sim_a")
    _edit_record(fleet, "sim_a", work_id, updated_at="2000-01-01T00:00:00Z")
    code, events = _clean(capsys, "--dry-run")  # lists the input with the tree naming it
    assert code == EXIT_OK and _inputs(fleet, "sim_a") == {kept_by_tree}
    assert [e["work_id"] for e in _named(events, "work_prunable")] == [work_id]
    assert [e["sha256"] for e in _named(events, "input_prunable")] == [kept_by_tree]
    assert _clean(capsys)[0] == EXIT_OK
    assert _trees(fleet, "sim_a") == set() and _inputs(fleet, "sim_a") == set()


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX symlinks")
def test_a_linked_input_cache_is_never_pruned(fleet, capsys):
    """`<state_root>/work/inputs` replaced by a link would carry the removals outside
    the state root; the target refuses it, for `clean --work` and a launch alike."""
    digest = _input_run("sim_a", b"cached input")
    _unused_since_2000(fleet, "sim_a", digest)
    outside = fleet / "outside-inputs"
    shutil.move(fleet / "sim_a" / "work" / "inputs", outside)
    (fleet / "sim_a" / "work" / "inputs").symlink_to(outside, target_is_directory=True)
    code, events = _clean(capsys)
    assert code == EXIT_INFRA
    (failed,) = _named(events, "input_cache_failed")
    assert failed["target"] == "sim_a" and "link" in failed["detail"]
    _launch_prunes("sim_a")
    assert (outside / digest).is_file()
