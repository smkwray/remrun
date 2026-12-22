"""The remote runner must produce a manifest identical to the local builder.

This pipes the *actual* runner.py, carrying its request, to a `python -` subprocess
as the SSH backends do (it is self-contained), which validates the remote manifest
path without needing a live SSH host.
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from remrun.config import global_excludes, load_config
from remrun.manifest import build_manifest
from remrun.remote import runner as remote_runner
from remrun.state import manifest_from_json
from remrun.transport import _runner_program

def _pipe(request: dict) -> dict:
    """Run one legacy request as a target does: the program on stdin to `python -`."""
    proc = subprocess.run(
        [sys.executable, "-"], input=_runner_program(request), capture_output=True,
        check=True,
    )
    return json.loads(proc.stdout)


def run_runner(root: Path, exclude, hash_below):
    result = _pipe({"op": "manifest", "reply_version": 2, "root": str(root),
                    "exclude": list(exclude), "hash_below_bytes": hash_below})
    assert result["version"] == 2
    return manifest_from_json(result)


def test_runner_exclude_matcher_preserves_codex_project_policy():
    patterns = global_excludes(load_config(Path(__file__).resolve().parents[1]))

    for path in (
        ".codex/config.toml",
        ".codex/hooks.json",
        ".codex/rules/default.rules",
    ):
        assert not remote_runner.should_exclude(path, patterns)
    for path in (
        ".worktrees/agent/src/app.py",
        ".claude/worktrees/agent/src/app.py",
        ".delegate-worktrees/agent/src/app.py",
    ):
        assert remote_runner.should_exclude(path, patterns)


def test_runner_manifest_matches_local_builder(tmp_path: Path):
    (tmp_path / "a.txt").write_text("alpha")
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "b.bin").write_bytes(b"\x00\x01\x02beta")
    (tmp_path / "node_modules").mkdir()
    (tmp_path / "node_modules" / "junk.js").write_text("x")

    excludes = ["node_modules/**"]
    remote = run_runner(tmp_path, excludes, 1_000_000)
    local = build_manifest(tmp_path, excludes, hash_below_bytes=1_000_000)
    assert remote == local
    assert set(remote) == {"a.txt", "sub/b.bin"}
    assert all(entry.sha256 is not None for entry in remote.values())


def test_runner_probe():
    data = _pipe({"op": "probe"})
    assert "os" in data and "python" in data


def test_runner_serves_a_request_passed_the_way_older_controllers_pass_it(tmp_path: Path):
    """File sync delivers a new checkout file by file, so an older controller can pipe
    this runner with its request as the first argument. It must still be served."""
    (tmp_path / "a.txt").write_text("a", encoding="utf-8")
    request = base64.b64encode(json.dumps(
        {"op": "manifest", "root": str(tmp_path), "exclude": [], "hash_below_bytes": 0}
    ).encode("utf-8")).decode("ascii")
    source = (Path(remote_runner.__file__)).read_bytes()
    proc = subprocess.run(
        [sys.executable, "-", request], input=source, capture_output=True, check=True,
    )
    assert set(manifest_from_json(json.loads(proc.stdout))) == {"a.txt"}


def test_manifest_reply_is_version_2_only_when_the_controller_asks_for_it(tmp_path: Path):
    """A controller that predates version-2 manifests (file sync delivers a checkout file by
    file, so it can meet this runner) gets the version-1 map it reads; a current
    controller asks for version 2 and gets it."""
    (tmp_path / "a.txt").write_text("a", encoding="utf-8")
    request = {"op": "manifest", "root": str(tmp_path), "exclude": [], "hash_below_bytes": 1 << 20}

    old = _pipe(request)
    assert old["version"] == 1 and isinstance(old["files"], dict)
    entry = old["files"]["a.txt"]
    assert (entry["kind"], entry["size"]) == ("file", 1) and isinstance(entry["mtime_ns"], int)
    assert entry["sha256"]

    new = _pipe({**request, "reply_version": 2})
    assert new["version"] == 2 and [r["path"] for r in new["files"]] == ["a.txt"]


def test_a_transport_beside_an_older_runner_says_the_checkout_is_mid_update(monkeypatch):
    import remrun.transport as transport

    monkeypatch.setattr(transport, "_RUNNER_SOURCE", "def main(argv):\n    return 0\n")
    with pytest.raises(transport.TransportError, match="mid-update"):
        _runner_program({"op": "probe"})


def test_runner_missing_root_is_empty(tmp_path: Path):
    out = run_runner(tmp_path / "does-not-exist", [], 0)
    assert out == {}


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory-symlink coverage; Windows uses junction test")
def test_runner_manifest_prunes_directory_symlinks(tmp_path: Path):
    # Guard, not a regression test: runner symlink pruning predates this fix set.
    root = tmp_path / "project"
    external = tmp_path / "external"
    root.mkdir()
    external.mkdir()
    (external / "outside.txt").write_text("must stay outside")
    (root / "linked").symlink_to(external, target_is_directory=True)

    out = run_runner(root, [], 1024)

    assert "linked/outside.txt" not in out


def test_runner_manifest_prunes_directory_reported_as_junction(tmp_path: Path, monkeypatch):
    root = tmp_path / "project"
    junction = root / "junction"
    junction.mkdir(parents=True)
    (junction / "outside.txt").write_text("simulated external content")
    monkeypatch.setattr(
        remote_runner.os.path,
        "isjunction",
        lambda path: Path(path).name == "junction",
        raising=False,
    )

    files = remote_runner.build_manifest(str(root), [], 1024)

    assert "junction/outside.txt" not in files


@pytest.mark.skipif(os.name != "nt", reason="NTFS directory-junction coverage requires Windows")
def test_local_and_runner_manifests_prune_windows_junctions(tmp_path: Path):
    root = tmp_path / "project"
    external = tmp_path / "external"
    root.mkdir()
    external.mkdir()
    (external / "outside.txt").write_text("must stay outside")
    junction = root / "junction"
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(junction), str(external)],
        check=True,
        capture_output=True,
        text=True,
    )

    local = build_manifest(root, [], hash_below_bytes=1024)
    remote = run_runner(root, [], 1024)

    assert "junction/outside.txt" not in local
    assert "junction/outside.txt" not in remote


@pytest.mark.parametrize("missing", ["_stage_owner.py", "remote/transfer_paths.py"])
def test_cli_loads_during_partial_helper_delivery(tmp_path, missing):
    import shutil

    src = Path(remote_runner.__file__).parents[2]
    shutil.copytree(src / "remrun", tmp_path / "remrun")
    (tmp_path / "remrun" / missing).unlink()
    env = {**os.environ, "PYTHONPATH": str(tmp_path)}
    for command in (["--help"], ["fleet", "--help"]):
        subprocess.run([sys.executable, "-m", "remrun.cli", *command], cwd=tmp_path,
                       env=env, check=True, capture_output=True)
    probe = """
import sys
from pathlib import Path
from remrun import state
from remrun.models import Device
from remrun.transport import LocalSimTransport, TransportError

transport = LocalSimTransport(Device.from_mapping("LOCAL_SIM", {"kind": "local-sim"}))
def exercise_controller():
    if sys.argv[1] == '_stage_owner.py':
        state.started(1)
    else:
        transport.mirror_delete(Path.cwd(), str(Path.cwd()), 'file', expected=None, delete_local=True)

for operation in (exercise_controller, lambda: transport.push_files(Path.cwd(), str(Path.cwd()), [], expected={})):
    try:
        operation()
    except TransportError as exc:
        assert 'mid-update' in str(exc) and 'retry once file sync' in str(exc)
    else:
        raise AssertionError('missing helper accepted')
"""
    subprocess.run([sys.executable, "-c", probe, missing], cwd=tmp_path, env=env, check=True)


@pytest.mark.parametrize("helper", ["_stage_owner.py", "remote/transfer_paths.py"])
@pytest.mark.parametrize("change", ["old", "after-load"])
def test_transfer_uses_one_compatible_helper_snapshot(tmp_path, helper, change):
    import shutil

    package = tmp_path / "remrun"
    shutil.copytree(Path(remote_runner.__file__).parents[1], package)
    probe = """
from pathlib import Path
import sys
from remrun import transport

path = Path('remrun') / sys.argv[1]
name = sys.argv[1][:-3].replace('/', '.')
if sys.argv[2] == 'old':
    with path.open('a') as f:
        f.write('\\nPROTOCOL = 0\\n')
    for load in (lambda: transport._checkout_helper(name), lambda: transport._transfer_program('')):
        try:
            load()
        except transport.TransportError as exc:
            assert 'mid-update' in str(exc)
        else:
            raise AssertionError('incompatible helper accepted')
else:
    transport._checkout_helper(name)
    with path.open('a') as f:
        f.write('\\nraise RuntimeError("changed on disk")\\n')
    exec(transport._transfer_program(''), {})
"""
    subprocess.run([sys.executable, "-c", probe, helper, change], cwd=tmp_path, check=True,
                   env={**os.environ, "PYTHONPATH": str(tmp_path)})


@pytest.mark.skipif(os.name == "nt", reason="Windows asks for the drive type instead")
def test_local_filesystem_check_starts_no_process(tmp_path, monkeypatch) -> None:
    # Every admission step of every waiting run makes this check. When it ran a system tool
    # that serves one caller at a time, a few dozen waiting runs slowed it past its own
    # time limit: they lost their turns, and idle devices were given no work.
    def refuse(*args, **_kwargs):
        raise AssertionError(f"started a process: {args}")

    monkeypatch.setattr(remote_runner.subprocess, "Popen", refuse)
    probe = remote_runner.filesystem_probe(str(tmp_path / "not" / "there" / "yet"))
    assert probe["local"], probe
    assert probe["path"] == str(tmp_path)


@pytest.mark.skipif(sys.platform != "darwin", reason="reads the macOS kernel's own record")
def test_darwin_filesystem_reads_the_type_and_local_flag() -> None:
    # A wrong structure layout would return other bytes as the type or the flag.
    assert remote_runner._darwin_filesystem("/dev") == ("devfs", True)
    assert remote_runner._darwin_filesystem("/System/Volumes/Data/home") == ("autofs", False)
    with pytest.raises(FileNotFoundError):
        remote_runner._darwin_filesystem("/no/such/path")


@pytest.mark.skipif(os.name == "nt", reason="Windows asks for the drive type instead")
@pytest.mark.parametrize(("answer", "local"), [
    (("apfs", True), True),
    (("smbfs", False), False),
    (("nfs", True), False),  # a type that is never local, whatever its flag says
    (("macfuse", True), False),  # `-o local` marks a remote volume as local
    (OSError("no answer"), False),
])
def test_darwin_volume_that_may_be_remote_is_not_local(monkeypatch, answer, local) -> None:
    def ask(_path):
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(remote_runner.sys, "platform", "darwin")
    monkeypatch.setattr(remote_runner, "_darwin_filesystem", ask)
    assert remote_runner.filesystem_probe("/")["local"] is local
