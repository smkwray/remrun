"""`--transfer commit`: a clean HEAD runs in a private tree; only declared outputs return.

Every run goes through ``main([...])``. Non-durable runs use the LocalSim target, whose
"remote" paths are local directories; durable runs fake only the SSH transport. The
projects are real git repositories.
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import remrun.admission as admission
import remrun.cli as cli
from remrun.cli import EXIT_CONFLICT, EXIT_INFRA, EXIT_INTERNAL, EXIT_OK, EXIT_TRANSFER, main
from remrun.models import Device
from remrun.profile import command_key, load_profiles
import remrun.state as cli_state
from remrun.state import (
    ProjectLock, clear_unknown_completion_hazard, write_unknown_completion_hazard,
)
from remrun.transport import (
    ExecResult,
    LocalSimTransport,
    SSHPosixTransport,
    SSHPowerShellTransport,
    TransportError,
)
from test_durable_run import _ConcurrentDurableTransport


def _posix(path: Path) -> str:
    return str(path).replace("\\", "/")


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo, check=True, capture_output=True, text=True, timeout=60,
    ).stdout.strip()


@pytest.fixture()
def commit_env(tmp_path: Path, monkeypatch):
    remrun_root = tmp_path / "remrun"
    (remrun_root / "config").mkdir(parents=True)
    local_base = tmp_path / "local"
    remote_base = tmp_path / "remote"
    target_state = tmp_path / "target-state"
    state = tmp_path / "state"
    for path in (local_base, remote_base):
        path.mkdir(parents=True)
    (remrun_root / "config" / "defaults.toml").write_text(
        '[transfer]\nmode = "safe"\n'
        'global_exclude = ["node_modules/**", ".git/**", "__pycache__/**"]\n'
        'hash_small_files_below_mb = 8\n'
        "work_min_free_fraction = 0.0\n"
        "[telemetry]\nenabled = false\n",
        encoding="utf-8",
    )
    common = (
        f'project_root = "{_posix(remote_base)}"\n'
        f'state_root = "{_posix(target_state)}"\n'
        f'cache_root = "{_posix(tmp_path / "cache")}"\n'
    )
    (remrun_root / "config" / "devices.toml").write_text(
        "[project_roots]\n"
        f'default = "{_posix(local_base)}"\nmacos = "{_posix(local_base)}"\n'
        f'windows = "{_posix(local_base)}"\n\n'
        '[devices.LOCAL_SIM]\nenabled = true\nrole = "simulation"\nkind = "local-sim"\n'
        'os = "posix"\n' + common
        + '[devices.TEST]\nenabled = true\nrole = "runner"\nkind = "ssh-posix"\n'
        'os = "posix"\naddress_candidates = ["test.invalid"]\n' + common,
        encoding="utf-8",
    )
    monkeypatch.setenv("REMRUN_ROOT", str(remrun_root))
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(state))
    project = local_base / "proj1"
    (project / "src").mkdir(parents=True)
    (project / "out").mkdir()
    (project / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
    (project / "out" / "keep.txt").write_text("tracked output\n", encoding="utf-8")
    _git(project, "init", "-q")
    _git(project, "add", ".")
    _git(project, "commit", "-qm", "base")
    monkeypatch.chdir(project)
    return {
        "project": project, "remote_project": remote_base / "proj1", "state": state,
        "target_state": target_state, "defaults": remrun_root / "config" / "defaults.toml",
    }


def _py(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def _write(path: str, text: str) -> str:
    return f"import pathlib;p=pathlib.Path({path!r});p.parent.mkdir(parents=True,exist_ok=True);p.write_text({text!r})"


def _runs(state: Path) -> set[str]:
    runs = state / "runs"
    return {p.name for p in runs.iterdir() if p.is_dir()} if runs.exists() else set()


def _summary(state: Path, run_id: str) -> dict:
    return json.loads((state / "runs" / run_id / "summary.json").read_text(encoding="utf-8"))


def _launch(state: Path, argv: list[str]) -> tuple[int, str | None]:
    before = _runs(state)
    code = main(argv)
    new = _runs(state) - before
    assert len(new) <= 1
    return code, next(iter(new), None)


def _work_dirs(env: dict) -> set[str]:
    work = env["target_state"] / "work"
    return {p.name for p in work.iterdir() if p.name not in {"git", "inputs"}} \
        if work.exists() else set()


def _registry(env: dict) -> dict[str, dict]:
    root = env["state"] / "commit-work"
    return {
        p.stem: json.loads(p.read_text(encoding="utf-8")) for p in root.glob("*/*.json")
    } if root.exists() else {}


def _lease_fences(env: dict) -> dict[str, list[str]]:
    return {
        data["run_id"]: data.get("outputs")
        for data in (
            json.loads(p.read_text(encoding="utf-8"))
            for p in (env["state"] / "hazards" / "project").glob("*/runs/*.json")
        )
    }


def _failing_removal(monkeypatch) -> None:
    """Every target-side work tree removal fails until the test restores ``work_tree``."""
    real = LocalSimTransport.work_tree

    def work_tree(self, action, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        if action == "remove":
            raise TransportError("injected removal failure")
        return real(self, action, *args, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "work_tree", work_tree)


def _events(capsys) -> list[dict]:
    lines = capsys.readouterr().err.splitlines()
    return [json.loads(line) for line in lines if line.startswith("{")]


# --- the run itself ---------------------------------------------------------------


def test_clean_commit_run_returns_only_outputs_and_removes_its_tree(commit_env, capsys):
    """The command sees the commit, writes only its declared output, and that output is
    the only thing that reaches the project. The target's synced checkout is never
    created, no project lock or baseline appears, and a clean pullback removes the tree.
    """
    env = commit_env
    head = _git(env["project"], "rev-parse", "HEAD")
    code = (
        "import pathlib; a=pathlib.Path('src/a.py').read_text(); "
        "pathlib.Path('out/result.txt').write_text('saw '+a)"
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--json", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_OK
    assert (env["project"] / "out" / "result.txt").read_text() == "saw A = 1\n"
    assert not env["remote_project"].exists()  # the synced checkout was never touched
    summary = _summary(env["state"], run_id)
    assert summary["source"] == {"commit": head, "inputs": []}
    assert summary["work"]["state"] == "removed"
    assert (summary["files_pulled_post"], summary["files_skipped_identical_post"]) == (1, 0)
    (pulled,) = [event for event in _events(capsys) if event["event"] == "work_pulled"]
    assert (pulled["pulled"], pulled["skipped_identical"]) == (1, 0)
    assert _work_dirs(env) == set() and _registry(env) == {}
    assert not (env["state"] / "manifests").exists()  # no baseline
    assert not list((env["state"] / "locks").glob("project/*/whole.lock"))
    assert _lease_fences(env) == {}
    learned = load_profiles(env["state"])["proj1"][command_key(_py(code))]["LOCAL_SIM"]
    assert learned["exec_s"] > 0


def test_a_fenced_tree_of_another_project_is_never_pruned(commit_env):
    """The registry is per target, shared by every project this controller runs there.
    A tree whose run (of any project) still holds its fence may be in use."""
    env = commit_env
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py("raise SystemExit(3)"),
    ])
    assert status == 3
    (record_path,) = (env["state"] / "commit-work").glob("*/*.json")
    record = json.loads(record_path.read_text())
    record.update(created_at="2000-01-01T00:00:00Z", project_id="other", run_id="r-other")
    record_path.write_text(json.dumps(record))
    write_unknown_completion_hazard("other", "LOCAL_SIM", "r-other", per_run=True,
                                    outputs=["x/"])
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert _work_dirs(env) == {record["work_id"]}


def test_no_work_path_falls_inside_a_project_tree(commit_env, monkeypatch):
    """Work trees, bundles and the cache live under the target's state root. A state
    root inside the target's project root would put them in the synced tree, so that
    configuration is refused before anything is written."""
    env = commit_env
    paths: list[str] = []
    real_seed = cli.seed_commit_tree

    def record(**kwargs):  # noqa: ANN003
        paths.extend([kwargs["work"].path, kwargs["work"].tree, kwargs["work"].cache])
        return real_seed(**kwargs)

    monkeypatch.setattr(cli, "seed_commit_tree", record)
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/x.txt", "--",
                 *_py(_write("out/x.txt", "x"))]) == EXIT_OK
    assert paths
    for path in paths:
        assert Path(path).is_relative_to(env["target_state"] / "work")
        assert not Path(path).is_relative_to(env["project"])
        assert not Path(path).is_relative_to(env["remote_project"].parent)

    devices = env["defaults"].parent / "devices.toml"
    inside = env["remote_project"].parent / "state-inside"
    devices.write_text(
        devices.read_text().replace(_posix(env["target_state"]), _posix(inside)),
        encoding="utf-8",
    )
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_INTERNAL
    assert not inside.exists()


def test_dirty_tracked_file_outside_outputs_is_refused_before_any_target(commit_env):
    """A commit run is the commit plus exactly the files it names. A tracked edit
    anywhere else would silently not run, so it refuses before choosing a target;
    an edited tracked output is fine, because the pullback owns it."""
    env = commit_env
    marker = env["project"].parent / "ran.txt"
    (env["project"] / "src" / "a.py").write_text("A = 2\n", encoding="utf-8")
    argv = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
            *_py(_write(str(marker), "ran"))]
    status, run_id = _launch(env["state"], argv)
    assert (status, run_id) == (EXIT_CONFLICT, None)
    assert not marker.exists() and not env["target_state"].exists()

    _git(env["project"], "checkout", "--", "src/a.py")
    (env["project"] / "out" / "keep.txt").write_text("edited output\n", encoding="utf-8")
    assert main(argv) == EXIT_OK
    assert marker.read_text() == "ran"


def test_input_overlay_is_copied_hashed_and_recorded(commit_env):
    """An untracked input reaches the command only when named, and the summary records
    the exact bytes (SHA-256) that ran, so the result can be traced to its inputs."""
    env = commit_env
    data = env["project"] / "data" / "in.csv"
    data.parent.mkdir()
    data.write_bytes(b"1,2,3\n")  # exact bytes on every OS (no newline translation)
    copy = "import pathlib; pathlib.Path('out/copy.csv').write_text(pathlib.Path('data/in.csv').read_text())"
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/copy.csv",
        "--input", "data/in.csv", "--", *_py(copy),
    ])
    assert status == EXIT_OK
    assert (env["project"] / "out" / "copy.csv").read_text() == "1,2,3\n"
    assert _summary(env["state"], run_id)["source"]["inputs"] == [{
        "path": "data/in.csv", "bytes": 6,
        "sha256": hashlib.sha256(b"1,2,3\n").hexdigest(),
    }]
    # Without --input the untracked file is not part of the run.
    status, _ = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/copy.csv", "--",
        *_py(copy),
    ])
    assert status == 1


_posix_links = pytest.mark.skipif(os.name == "nt", reason="needs POSIX symlinks")


@_posix_links
def test_input_through_a_symlinked_directory_is_refused(commit_env):
    """A committed `data -> /elsewhere` makes `data/in.csv` a file outside the project:
    reading it would ship foreign bytes, and on the target the checked-out link would
    carry the overlay's write out of the private tree. Refused before any target."""
    env = commit_env
    elsewhere = env["project"].parent.parent / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "in.csv").write_bytes(b"foreign\n")
    (env["project"] / "data").symlink_to(elsewhere, target_is_directory=True)
    _git(env["project"], "add", "data")
    _git(env["project"], "commit", "-qm", "link")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/copy.csv",
        "--input", "data/in.csv", "--", *_py(_write("out/copy.csv", "ran")),
    ])
    assert (status, run_id) == (EXIT_CONFLICT, None)
    assert not (env["project"] / "out" / "copy.csv").exists()
    assert not env["target_state"].exists()


@_posix_links
@pytest.mark.parametrize("link", ["data", "Data"])
def test_input_under_a_symlink_only_head_has_is_refused(commit_env, link):
    """The working tree can disagree with HEAD where git does not look (skip-worktree,
    sparse checkouts). The private tree is HEAD's, so a symlink HEAD has above an input
    would carry the overlay's write outside it, even though the local path is plain.
    A case variant counts too: the target's filesystem may ignore case."""
    env = commit_env
    elsewhere = env["project"].parent.parent / "elsewhere"
    elsewhere.mkdir()
    (env["project"] / link).symlink_to(elsewhere, target_is_directory=True)
    _git(env["project"], "add", link)
    _git(env["project"], "commit", "-qm", "link")
    _git(env["project"], "update-index", "--skip-worktree", link)
    (env["project"] / link).unlink()
    (env["project"] / "data").mkdir()
    (env["project"] / "data" / "in.csv").write_bytes(b"local\n")
    assert _git(env["project"], "status", "--porcelain", "--untracked-files=no") == ""
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/copy.csv",
        "--input", "data/in.csv", "--", *_py(_write("out/copy.csv", "ran")),
    ])
    assert (status, run_id) == (EXIT_CONFLICT, None)
    assert list(elsewhere.iterdir()) == []
    assert not env["target_state"].exists()


def test_unexpected_write_keeps_the_tree_exits_2_and_still_returns_outputs(
    commit_env, capsys
):
    """A write outside the outputs that no exclude covers may be work the caller meant
    to keep. It is never pulled into the project and never deleted: the tree stays for
    inspection and the run exits 2, while the declared output still comes back."""
    env = commit_env
    code = _write("out/r.txt", "result") + ";" + _write("src/new.py", "surprise")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit",
        "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    assert (env["project"] / "out" / "r.txt").read_text() == "result"
    assert not (env["project"] / "src" / "new.py").exists()
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained" and work["unexpected_writes"] == 1
    assert work["unexpected_paths"] == ["src/new.py"]
    assert (Path(work["tree"]) / "src" / "new.py").read_text() == "surprise"
    (record,) = _registry(env).values()
    assert record["state"] == "retained" and "unexpected" in record["reason"]
    assert _lease_fences(env) == {}  # the lease ends with the pullback


def _project_excludes(env: dict, *patterns: str) -> None:
    cfg = env["project"] / "do" / "remrun"
    cfg.mkdir(parents=True)
    (cfg / "remrun.toml").write_text(
        "[transfer]\nexclude = [" + ", ".join(f'"{p}"' for p in patterns) + "]\n"
    )
    _git(env["project"], "add", ".")
    _git(env["project"], "commit", "-qm", "config")


def _post_manifest(env: dict, run_id: str) -> dict[str, dict]:
    path = env["state"] / "runs" / run_id / "post_remote_manifest.json"
    return {entry["path"]: entry for entry in json.loads(path.read_text(encoding="utf-8"))["files"]}


def test_scratch_under_project_excludes_is_discarded(commit_env):
    """Scratch never reaches the project and never keeps the tree. A file an exclude
    matches by name is listed and counted; a directory an exclude covers entirely is
    not walked, so what the command left there is discarded uncounted."""
    env = commit_env
    _project_excludes(env, ".cache/**", "*.log", "do/**")
    code = ";".join([
        _write("out/r.txt", "result"), _write(".cache/tmp.bin", "scratch"),
        _write("src/run.log", "log"),
    ])
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_OK
    work = _summary(env["state"], run_id)["work"]
    assert (work["state"], work["scratch_writes"], work["unexpected_writes"]) == (
        "removed", 1, 0
    )
    assert not (env["project"] / ".cache").exists()
    assert not (env["project"] / "src" / "run.log").exists()


def test_scratch_is_never_hashed(commit_env, monkeypatch):
    """Classifying a write outside --output needs content identity only where it could
    be unexpected. Hashing every cache and scratch file of the private tree, before and
    after the command, cost a large project minutes between exit and summary; scratch
    is discarded either way, so none of it is read."""
    import remrun.manifest as manifest_module

    env = commit_env
    (env["project"] / "data" / "raw").mkdir(parents=True)
    (env["project"] / "data" / "raw" / "tracked.csv").write_text("1,2\n", encoding="utf-8")
    _project_excludes(env, ".cache/**", "data/raw/**", "*.log")
    hashed: list[str] = []
    real_hash = manifest_module.sha256_file

    def spy(path: Path) -> str:
        hashed.append(Path(path).as_posix())
        return real_hash(path)

    monkeypatch.setattr(manifest_module, "sha256_file", spy)
    code = ";".join([
        _write("out/r.txt", "result"), _write(".cache/a/b.bin", "cache"),
        _write(".cache/top.bin", "cache"), _write("data/raw/new.csv", "3,4"),
        _write("src/run.log", "log"),
    ])
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_OK
    work_root = (env["target_state"] / "work").resolve().as_posix() + "/"
    parts = [path[len(work_root):].split("/", 2) for path in hashed if path.startswith(work_root)]
    in_tree = {part[2] for part in parts if len(part) == 3 and part[1] == "tree"}
    # Content identity is still taken for the outputs and the rest of the checkout ...
    assert {"out/r.txt", "out/keep.txt", "src/a.py"} <= in_tree
    # ... and for no scratch, before or after the command.
    assert [
        rel for rel in in_tree
        if rel.startswith((".cache/", "data/raw/")) or rel.endswith(".log")
    ] == []
    post = _post_manifest(env, run_id)
    assert post["src/run.log"]["sha256"] is None
    assert not [rel for rel in post if rel.startswith((".cache/", "data/raw/"))]
    assert _summary(env["state"], run_id)["work"]["state"] == "removed"


def test_an_unexpected_write_is_judged_by_content_beside_project_excludes(commit_env):
    """With scratch left unhashed, every other path keeps its content identity. A
    same-size rewrite of a tracked file with its timestamp restored differs only in
    content, and is still caught. A pattern that names a directory without covering
    what is under it (`*.out` matches `res.out`, not `res.out/x.csv`) leaves that
    directory walked, so a write there is still unexpected."""
    env = commit_env
    _project_excludes(env, ".cache/**", "*.out")
    code = ";".join([
        _write("out/r.txt", "result"), _write(".cache/tmp.bin", "scratch"),
        _write("res.out/x.csv", "kept?"),
        "import os;p=pathlib.Path('src/a.py');st=p.stat();p.write_bytes(b'A = 9\\n');"
        "os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))",
    ])
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    assert (env["project"] / "out" / "r.txt").read_text() == "result"
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained"
    assert work["unexpected_paths"] == ["res.out/x.csv", "src/a.py"]
    assert (env["project"] / "src" / "a.py").read_text() == "A = 1\n"


def test_output_under_a_project_exclude_still_returns(commit_env):
    """Projects exclude their output trees from ordinary transfer; a declared output
    must come back anyway, with its content identity taken like any other output's,
    while the excluded scratch around it is neither hashed nor returned."""
    env = commit_env
    _project_excludes(env, "results/**")
    code = ";".join([
        _write("results/final/r.csv", "final"), _write("results/one.csv", "one"),
        _write("results/tmp/x.bin", "scratch"), _write("results/loose.bin", "scratch"),
    ])
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "results/final/",
        "--output", "results/one.csv", "--", *_py(code),
    ])
    assert status == EXIT_OK
    results = env["project"] / "results"
    assert (results / "final" / "r.csv").read_text() == "final"
    assert (results / "one.csv").read_text() == "one"
    assert sorted(p.name for p in results.iterdir()) == ["final", "one.csv"]
    post = _post_manifest(env, run_id)
    for rel, text in (("results/final/r.csv", "final"), ("results/one.csv", "one")):
        assert post[rel]["sha256"] == hashlib.sha256(text.encode()).hexdigest()
    assert post["results/loose.bin"]["sha256"] is None
    assert not [rel for rel in post if rel.startswith("results/tmp/")]
    summary = _summary(env["state"], run_id)
    assert summary["files_pulled_post"] == 2
    assert (summary["work"]["state"], summary["work"]["scratch_writes"]) == ("removed", 1)


class _WindowsMatchingTarget(LocalSimTransport):
    """A target whose manifests come from the runner's own builder as Windows runs it,
    where `os.path.normcase` folds case and turns `/` into `\\`. With
    ``upgraded_mid_run`` the launch manifest is one an earlier remrun wrote: no
    scratch patterns, so every file listed and hashed."""

    def __init__(self, device: Device, *, upgraded_mid_run: bool = False) -> None:
        super().__init__(device)
        self.upgraded_mid_run = upgraded_mid_run
        self.manifests = 0

    def manifest(self, remote_root, exclude_patterns, hash_below_bytes=0, *,  # noqa: ANN001
                 include_paths=(), unhashed=()):
        import ntpath

        from remrun.remote import runner as remote_runner
        from remrun.state import manifest_from_json

        if self.upgraded_mid_run and self.manifests == 0:
            unhashed = ()
        self.manifests += 1
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(os.path, "normcase", ntpath.normcase)
            files = remote_runner.build_manifest(
                remote_root, list(exclude_patterns), hash_below_bytes, False,
                list(include_paths), list(unhashed),
            )
        return manifest_from_json({"version": 1, "files": files})


def _windows_matching_target(monkeypatch, **kwargs) -> None:  # noqa: ANN003
    targets: dict[str, _WindowsMatchingTarget] = {}
    monkeypatch.setattr(cli, "make_transport", lambda device: targets.setdefault(
        device.name, _WindowsMatchingTarget(device, **kwargs)))


def test_a_windows_target_judges_writes_as_its_controller_does(commit_env, monkeypatch):
    """`CACHE*` once pruned `cache/` on a Windows target, whose matcher folded case,
    while the controller called `cache/result.csv` unexpected: the clean run removed
    the only copy. `DATA/*.csv` there left `data/x.csv` unhashed, hiding a same-size
    rewrite with its timestamp restored. Both writes are now reported and kept."""
    env = commit_env
    (env["project"] / "data").mkdir()
    (env["project"] / "data" / "x.csv").write_text("1,2\n", encoding="utf-8")
    _project_excludes(env, "CACHE*", "DATA/*.csv")
    _windows_matching_target(monkeypatch)
    code = ";".join([
        _write("out/r.txt", "result"), _write("cache/result.csv", "only copy"),
        "import os;p=pathlib.Path('data/x.csv');st=p.stat();p.write_bytes(b'9,9\\n');"
        "os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))",
    ])
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained"
    assert work["unexpected_paths"] == ["cache/result.csv", "data/x.csv"]
    assert (Path(work["tree"]) / "cache" / "result.csv").read_text() == "only copy"


def test_a_run_launched_before_the_upgrade_finalizes_after_it(commit_env, monkeypatch):
    """A durable run can outlive an upgrade: its launch manifest lists and hashes
    scratch, and the post-run one prunes or leaves it unhashed. Paths the scratch
    patterns cover are scratch however either manifest holds them, so an unchanged
    cached file never reads as an unexpected deletion; and the target matches as the
    controller does, so `CACHE*` leaves `cache/` alone on Windows too."""
    env = commit_env
    for rel in ("cache/seed.bin", ".cache/s.bin", "src/old.log"):
        path = env["project"] / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rel, encoding="utf-8")
    _project_excludes(env, "CACHE*", ".cache/**", "*.log")
    _windows_matching_target(monkeypatch, upgraded_mid_run=True)
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "result")),
    ])
    assert status == EXIT_OK
    work = _summary(env["state"], run_id)["work"]
    assert (work["state"], work["unexpected_writes"]) == ("removed", 0)
    assert (env["project"] / "out" / "r.txt").read_text() == "result"


@pytest.mark.parametrize("argv", [
    ["--output", "Results/"],                                  # HEAD has results/
    ["--output", "data/out.csv", "--input", "Data/in.csv"],    # an --input's spelling
    ["--output", "results/a.csv", "--output", "RESULTS/b.csv"],  # outputs disagree
])
def test_an_output_spelled_unlike_the_tree_is_refused_before_any_target(commit_env, argv):
    """On a target that ignores case, `--output Results/` is HEAD's `results/`: the
    command writes under HEAD's spelling, the pullback looks under the declared one,
    and an exclude such as `results*` discarded the output as scratch. Refused before
    a target is chosen, naming the spelling to use."""
    env = commit_env
    (env["project"] / "results").mkdir()
    (env["project"] / "results" / "keep.csv").write_text("k", encoding="utf-8")
    _project_excludes(env, "results*")
    (env["project"] / "Data").mkdir()
    (env["project"] / "Data" / "in.csv").write_text("i", encoding="utf-8")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", *argv, "--",
        *_py(_write("results/r.csv", "r")),
    ])
    assert (status, run_id) == (EXIT_CONFLICT, None)
    assert not env["target_state"].exists()


@pytest.mark.parametrize("scratch", ["RESULTS*", "*.csv"])
def test_an_output_the_command_spells_otherwise_is_kept_and_reported(commit_env, scratch):
    """A command given `--output results/` that writes `RESULTS/a.csv` has, on a
    target that ignores case, written the output under another spelling. A scratch
    pattern matching that spelling once pruned it or called it scratch, and the clean
    run deleted it. It is now an unexpected write: reported, and the tree keeps it."""
    env = commit_env
    _project_excludes(env, scratch)
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "results/", "--",
        *_py(_write("RESULTS/a.csv", "a")),
    ])
    assert status == EXIT_CONFLICT
    work = _summary(env["state"], run_id)["work"]
    assert (work["state"], work["unexpected_paths"]) == ("retained", ["RESULTS/a.csv"])
    assert (Path(work["tree"]) / "RESULTS" / "a.csv").read_text() == "a"


def test_everything_under_a_directory_output_returns_even_globally_excluded_names(
    commit_env,
):
    """`--output results/` names the whole directory. A file there that a global
    exclude matches (`*.tmp`, `__pycache__/`) is still the command's output: before,
    it was neither returned nor reported, and the clean run then deleted the tree that
    held it. An unchanged tracked file of that kind is not pulled again."""
    env = commit_env
    env["defaults"].write_text(env["defaults"].read_text().replace(
        '"__pycache__/**"]', '"__pycache__/**", "**/__pycache__/**", "*.tmp"]'
    ))
    (env["project"] / "results").mkdir()
    (env["project"] / "results" / "old.tmp").write_text("tracked", encoding="utf-8")
    _git(env["project"], "add", ".")
    _git(env["project"], "commit", "-qm", "results")
    code = ";".join([
        _write("results/r.txt", "r"), _write("results/x.tmp", "temp result"),
        _write("results/__pycache__/m.pyc", "cache"),
    ])
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "results/", "--",
        *_py(code),
    ])
    assert status == EXIT_OK
    results = env["project"] / "results"
    assert (results / "x.tmp").read_text() == "temp result"
    assert (results / "__pycache__" / "m.pyc").read_text() == "cache"
    assert (results / "r.txt").read_text() == "r"
    summary = _summary(env["state"], run_id)
    assert summary["files_pulled_post"] == 3 and summary["work"]["state"] == "removed"


@pytest.mark.parametrize("folder", [True, False])
def test_a_slash_less_output_returns_a_file_or_a_whole_folder(commit_env, folder):
    """A path cannot be both a file and a folder, so `--output reports` means the file
    `reports` or everything under the folder `reports/`. A command that made the folder
    once had every file there judged an unexpected write: nothing returned, exit 2."""
    env = commit_env
    code = (
        _write("reports/a.txt", "a") + ";" + _write("reports/sub/b.txt", "b")
        if folder else _write("reports", "one file")
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "reports", "--", *_py(code),
    ])
    assert status == EXIT_OK
    reports = env["project"] / "reports"
    if folder:
        assert (reports / "a.txt").read_text() == "a"
        assert (reports / "sub" / "b.txt").read_text() == "b"
    else:
        assert reports.read_text() == "one file"
    summary = _summary(env["state"], run_id)
    assert summary["files_pulled_post"] == (2 if folder else 1)
    assert summary["work"]["state"] == "removed" and summary["work"]["unexpected_writes"] == 0


def test_a_write_beside_a_slash_less_output_is_still_unexpected(commit_env):
    """Only the path itself and what is under it belong to `--output reports`; a
    sibling sharing its name as a prefix is outside every output, as before."""
    env = commit_env
    code = _write("reports/a.txt", "a") + ";" + _write("reports2/b.txt", "b")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "reports", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    assert (env["project"] / "reports" / "a.txt").read_text() == "a"
    assert not (env["project"] / "reports2").exists()
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained" and work["unexpected_paths"] == ["reports2/b.txt"]


@pytest.mark.parametrize("tracked", [True, False])
def test_a_folder_made_where_the_project_has_a_file_never_replaces_it(commit_env, tracked):
    """`--output result` may come back as a folder while the project holds a file
    `result`. The two cannot both exist, so the run must not end clean, and the local
    file is never deleted or overwritten."""
    env = commit_env
    local = env["project"] / "result"
    local.write_text("local file", encoding="utf-8")
    if tracked:
        _git(env["project"], "add", "result")
        _git(env["project"], "commit", "-qm", "result")
    code = (
        "import os;os.path.isfile('result') and os.remove('result');"
        + _write("result/a.txt", "folder")
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "result", "--", *_py(code),
    ])
    assert status == EXIT_TRANSFER  # no folder can be made through the file
    assert local.is_file() and local.read_text() == "local file"
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained"
    assert (Path(work["tree"]) / "result" / "a.txt").read_text() == "folder"


@pytest.mark.parametrize("tracked", [True, False])
def test_a_file_made_where_the_project_has_a_folder_never_replaces_it(commit_env, tracked):
    """`--output result` may come back as a file while the project holds a folder
    `result/`. Nothing under the local folder is deleted or overwritten, and the run
    does not end clean."""
    env = commit_env
    held = env["project"] / "result" / "old.txt"
    held.parent.mkdir()
    held.write_text("local folder", encoding="utf-8")
    if tracked:
        _git(env["project"], "add", "result")
        _git(env["project"], "commit", "-qm", "result")
    code = "import shutil;shutil.rmtree('result',ignore_errors=True);" + _write("result", "file")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "result", "--", *_py(code),
    ])
    # The pullback stops at the folder (exit 3); were it to reach the install, that
    # never replaces an unplanned path and saves the file as a conflict (exit 2).
    assert status in (EXIT_TRANSFER, EXIT_CONFLICT)
    assert held.read_text() == "local folder"
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained"
    assert (Path(work["tree"]) / "result").read_text() == "file"


def test_an_edited_tracked_file_under_a_slash_less_output_is_a_dirty_source(commit_env):
    """`--output out` admits no edit to a tracked file under a folder `out`: the command
    starts from HEAD, and before slash-less outputs covered folders such an edit was a
    dirty source too. Written `out/`, the pullback owns the folder and the edit."""
    env = commit_env
    (env["project"] / "out" / "keep.txt").write_text("edited output\n", encoding="utf-8")
    status, _run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out", "--",
        *_py(_write("out/r.txt", "r")),
    ])
    assert status == EXIT_CONFLICT
    assert not (env["project"] / "out" / "r.txt").exists()
    status, _run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "r")),
    ])
    assert status == EXIT_OK
    assert (env["project"] / "out" / "r.txt").read_text() == "r"


@_posix_links
def test_symlinks_the_command_leaves_under_an_output_are_held_never_dropped(commit_env):
    """Manifests cannot represent a symlink, so a link the command makes under
    `--output` would be silently left behind with its tree, and a regular output it
    replaced with a link would read as deleted and delete the local copy. Both paths
    are held: nothing is pulled or deleted there, the other outputs still return, the
    tree is kept and the run exits 2. What is held was not delivered, so, as for a
    failed pullback, the lease stands until resolve-unknown: it refuses an overlapping
    run and keeps the retained tree from being pruned."""
    env = commit_env
    code = _write("out/r.txt", "r") + (
        ";import os;os.symlink('r.txt','out/link');"
        "os.remove('out/keep.txt');os.symlink('r.txt','out/keep.txt')"
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    out = env["project"] / "out"
    assert (out / "r.txt").read_text() == "r"
    assert (out / "keep.txt").read_text() == "tracked output\n"  # never read as deleted
    assert not os.path.lexists(out / "link")
    summary = _summary(env["state"], run_id)
    work = summary["work"]
    assert work["state"] == "retained" and "unsupported" in work["reason"]
    assert work["unsupported_paths"] == ["out/keep.txt", "out/link"]
    assert (Path(work["tree"]) / "out" / "link").is_symlink()
    assert (summary["exit_code"], summary["command_exit_code"]) == (EXIT_CONFLICT, 0)
    assert _lease_fences(env) == {run_id: ["out/"]}
    for named in (work["tree"], "out/keep.txt", "out/link",
                  f"remrun resolve-unknown {run_id} --confirmed-ended"):
        assert named in summary["guidance"]
    assert _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/link", "--",
        *_py("print(1)"),
    ]) == (EXIT_CONFLICT, None)
    (record_path,) = (env["state"] / "commit-work").glob("*/*.json")
    record = json.loads(record_path.read_text())
    record_path.write_text(json.dumps({**record, "updated_at": "2000-01-01T00:00:00Z"}))
    disjoint = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "other/", "--",
                *_py("print(1)")]
    assert main(disjoint) == EXIT_OK
    assert _work_dirs(env) == {work["id"]}  # past retention, but leased
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert _lease_fences(env) == {}
    assert main(disjoint) == EXIT_OK
    assert _work_dirs(env) == set()


@_posix_links
def test_a_local_symlink_appearing_under_an_output_is_never_written_through(commit_env):
    """A directory link made locally under an output while the job ran would carry the
    pullback's write out of the project. The path is held instead."""
    env = commit_env
    elsewhere = env["project"].parent.parent / "elsewhere"
    elsewhere.mkdir()
    local_link = env["project"] / "out" / "sub"
    code = (
        _write("out/sub/x.txt", "remote")
        + f";import os;os.symlink({str(elsewhere)!r},{str(local_link)!r})"
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    assert list(elsewhere.iterdir()) == []
    assert local_link.is_symlink()
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained" and work["unsupported_paths"] == ["out/sub"]


@_posix_links
def test_a_symlink_at_an_output_before_launch_is_refused(commit_env):
    """A link already at, above or under an output, locally or only in HEAD, refuses
    the run before any target: remrun returns only regular files."""
    env = commit_env
    argv = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
            *_py("print(1)")]
    (env["project"] / "out" / "link").symlink_to("keep.txt")
    assert _launch(env["state"], argv) == (EXIT_CONFLICT, None)
    _git(env["project"], "add", "out/link")
    _git(env["project"], "commit", "-qm", "link")
    _git(env["project"], "update-index", "--skip-worktree", "out/link")
    (env["project"] / "out" / "link").unlink()
    assert _git(env["project"], "status", "--porcelain", "--untracked-files=no") == ""
    assert _launch(env["state"], argv) == (EXIT_CONFLICT, None)
    assert not env["target_state"].exists()


@_posix_links
def test_a_symlink_under_a_slash_less_output_before_launch_is_refused(commit_env):
    """`--output out` covers the folder `out/`, so a link inside it, locally or only in
    HEAD, refuses the run before any target, exactly as `--output out/` does."""
    env = commit_env
    argv = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out", "--",
            *_py("print(1)")]
    (env["project"] / "out" / "link").symlink_to("keep.txt")
    assert _launch(env["state"], argv) == (EXIT_CONFLICT, None)
    _git(env["project"], "add", "out/link")
    _git(env["project"], "commit", "-qm", "link")
    _git(env["project"], "update-index", "--skip-worktree", "out/link")
    (env["project"] / "out" / "link").unlink()
    assert _launch(env["state"], argv) == (EXIT_CONFLICT, None)
    assert not env["target_state"].exists()


def test_local_edit_during_the_run_is_saved_as_a_conflict(commit_env):
    """Invariant 6: an output edited locally while the job ran is never overwritten.
    The command's copy is saved outside the project and the run exits 2."""
    env = commit_env
    local_copy = env["project"] / "out" / "keep.txt"
    code = (
        _write("out/keep.txt", "remote result")
        + f";pathlib.Path({str(local_copy)!r}).write_text('local edit')"
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_CONFLICT
    assert local_copy.read_text() == "local edit"
    saved = env["state"] / "conflicts" / run_id / "remote" / "out" / "keep.txt"
    assert saved.read_text() == "remote result"
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"


def _case_sensitive_target_lookups(monkeypatch) -> None:
    """The LocalSim target shares this filesystem, which may ignore case. Make its
    absence checks spelling-exact, as a case-sensitive target's are."""
    real = LocalSimTransport._remote_planned_delete

    def exact(self, root, rel, expected, origin_absent=None):  # noqa: ANN001
        here = Path(root)
        for part in rel.split("/"):
            if not here.is_dir() or part not in os.listdir(here):
                return "absent"
            here = here / part
        return real(self, root, rel, expected, origin_absent)

    monkeypatch.setattr(LocalSimTransport, "_remote_planned_delete", exact)


@pytest.mark.parametrize("output", ["out", "out/"])
@pytest.mark.parametrize("rename", [("out/keep.txt", "out/KEEP.txt"), ("out", "OUT")])
def test_a_rename_in_case_only_never_deletes_the_local_file(
    commit_env, monkeypatch, output, rename
):
    """On a case-sensitive target, renaming `out/keep.txt` to `out/KEEP.txt` (or `out`
    to `OUT`) lists the old spelling as deleted. A controller that ignores case cannot
    take the new spelling beside the old one, so mirroring that deletion would lose the
    file: it is held as a conflict, and the tree and the lease are kept."""
    env = commit_env
    _case_sensitive_target_lookups(monkeypatch)
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", output, "--",
        *_py(f"import os;os.rename({rename[0]!r},{rename[1]!r})"),
    ])
    assert status == EXIT_CONFLICT
    assert "keep.txt" in os.listdir(env["project"] / "out")
    assert (env["project"] / "out" / "keep.txt").read_text() == "tracked output\n"
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"
    assert _lease_fences(env) == {run_id: [output]}


@pytest.mark.parametrize("output", ["out/"])  # `out` refuses the edit at launch
def test_a_deletion_with_nothing_left_to_delete_is_not_a_conflict(commit_env, output):
    """A local edit the command never saw holds its deletion; but once the local copy is
    gone as well, the deletion removes nothing, so it is no conflict and the lease goes."""
    env = commit_env
    keep = env["project"] / "out" / "keep.txt"
    keep.write_text("edited output\n", encoding="utf-8")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", output, "--",
        *_py(f"import os;os.remove('out/keep.txt');os.remove({str(keep)!r})"),
    ])
    assert status == EXIT_OK
    assert not keep.exists()
    assert _lease_fences(env) == {}


@pytest.mark.parametrize("output", ["out/"])  # `out` refuses the edit at launch
def test_a_command_deleting_its_copy_never_deletes_a_local_edit(commit_env, output):
    """An edited tracked output may launch (the pullback owns it), but the command
    starts from HEAD's copy. Its deleting that copy says nothing about the local edit,
    which is kept as a conflict rather than deleted, possibly beyond any backup."""
    env = commit_env
    keep = env["project"] / "out" / "keep.txt"
    keep.write_text("edited output\n", encoding="utf-8")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", output, "--",
        *_py("import os;os.remove('out/keep.txt')"),
    ])
    assert status == EXIT_CONFLICT
    assert keep.read_text() == "edited output\n"
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"


def test_a_command_deletion_is_mirrored_only_when_the_launch_bytes_are_proven_equal(
    commit_env,
):
    """An unedited output the command deletes is deleted locally too. Equality must be
    proven by hash: with hashing off, the launch copies cannot be compared, so the
    local file is kept and the run reports a conflict."""
    env = commit_env
    keep = env["project"] / "out" / "keep.txt"
    argv = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
            *_py("import os;os.remove('out/keep.txt')")]
    assert _launch(env["state"], argv)[0] == EXIT_OK
    assert not keep.exists()

    _git(env["project"], "checkout", "--", "out/keep.txt")
    env["defaults"].write_text(env["defaults"].read_text().replace(
        "hash_small_files_below_mb = 8", "hash_small_files_below_mb = 0"
    ))
    assert _launch(env["state"], argv)[0] == EXIT_CONFLICT
    assert keep.read_text() == "tracked output\n"


def test_a_slash_less_output_never_mirrors_a_deletion_inside_its_folder(commit_env):
    """A slash-less output that turns out to be a folder returns what the command wrote
    there, but deletes nothing locally: before it covered folders, such a deletion was
    an unexpected write that changed nothing, and it still changes nothing."""
    env = commit_env
    keep = env["project"] / "out" / "keep.txt"
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out", "--",
        *_py("import os;os.remove('out/keep.txt');open('out/new.txt','w').write('new')"),
    ])
    assert status == EXIT_CONFLICT
    assert keep.read_text() == "tracked output\n"
    assert (env["project"] / "out" / "new.txt").read_text() == "new"
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"


def test_a_slash_less_output_never_replaces_a_local_file_inside_its_folder(commit_env):
    """Writing a file that already exists locally under a folder a slash-less output
    became once changed nothing locally (an unexpected write). It still replaces
    nothing: the local file is kept and the command's copy saved as a conflict, while a
    new file is delivered."""
    env = commit_env
    local = env["project"] / "out" / "local.txt"
    local.write_text("mine\n", encoding="utf-8")
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out", "--",
        *_py("open('out/local.txt','w').write('theirs\\n');open('out/new.txt','w').write('new')"),
    ])
    assert status == EXIT_CONFLICT
    assert local.read_text() == "mine\n"
    assert (env["project"] / "out" / "new.txt").read_text() == "new"
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"


def test_a_slash_less_output_returning_a_local_files_own_bytes_is_no_conflict(commit_env):
    env = commit_env
    local = env["project"] / "out" / "local.txt"
    local.write_text("mine\n", encoding="utf-8")
    status, _ = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out", "--",
        *_py("open('out/local.txt','w').write('mine\\n')"),
    ])
    assert status == EXIT_OK
    assert local.read_text() == "mine\n"


def test_a_case_fold_collision_keeps_the_lease_and_the_tree(commit_env, monkeypatch):
    """A case-sensitive target can write `out/A.txt` beside `out/a.txt`; a case-insensitive
    controller can hold only one, so the pullback skips both as a conflict and saves
    neither. Those outputs then exist only in the retained tree: the lease must stay
    (an overlapping run waits, pruning keeps the tree) until resolve-unknown."""
    env = commit_env
    import remrun.isolated as isolated

    real_pullback = isolated.postrun_pullback

    def colliding_pullback(**kwargs):  # noqa: ANN003
        result = real_pullback(**kwargs)
        result.conflicts.extend(["out/A.txt", "out/a.txt"])  # as the collision guard reports
        return result

    monkeypatch.setattr(isolated, "postrun_pullback", colliding_pullback)
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "made")),
    ])
    assert status == EXIT_CONFLICT
    summary = _summary(env["state"], run_id)
    assert summary["work"]["state"] == "retained"
    assert "not cleanly delivered" in summary["guidance"]
    assert f"remrun resolve-unknown {run_id} --confirmed-ended" in summary["guidance"]
    assert _lease_fences(env) == {run_id: ["out/"]}

    monkeypatch.setattr(isolated, "postrun_pullback", real_pullback)
    blocked, _ = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/sub/", "--",
        *_py(_write("out/sub/x.txt", "x")),
    ])
    assert blocked != EXIT_OK
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert _lease_fences(env) == {}


def test_tree_is_removed_only_after_a_clean_pullback(commit_env, monkeypatch):
    """A failed command keeps its tree; so does a pullback that cannot finish. Only a
    clean, verified pullback removes it, and a failed removal is reported and kept on
    record for a later retry."""
    env = commit_env
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "partial") + ";raise SystemExit(3)"),
    ])
    assert status == 3
    assert (env["project"] / "out" / "r.txt").read_text() == "partial"
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"
    assert len(_work_dirs(env)) == 1

    def broken_pull(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001
        raise TransportError("injected pull failure")

    real_pull, real_work_tree = LocalSimTransport.pull_files, LocalSimTransport.work_tree
    monkeypatch.setattr(LocalSimTransport, "pull_files", broken_pull)
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r2.txt", "lost?")),
    ])
    assert status == 3  # EXIT_TRANSFER
    summary = _summary(env["state"], run_id)
    assert (summary["exit_code"], summary["command_exit_code"]) == (3, 0)
    assert summary["work"]["state"] == "retained"
    assert len(_work_dirs(env)) == 2
    # Delivery is incomplete, so the lease stands: it refuses an overlapping run and
    # keeps the retained tree, which holds the undelivered output, from being pruned.
    assert _lease_fences(env) == {run_id: ["out/"]}
    assert summary["work"]["tree"] in summary["guidance"]
    assert f"remrun resolve-unknown {run_id} --confirmed-ended" in summary["guidance"]
    assert _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/r2.txt", "--",
        *_py("print(1)"),
    ]) == (EXIT_CONFLICT, None)
    monkeypatch.setattr(LocalSimTransport, "pull_files", real_pull)
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert _lease_fences(env) == {}

    _failing_removal(monkeypatch)
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r3.txt", "ok")),
    ])
    assert status == EXIT_OK
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "remove_failed"
    assert _registry(env)[work["id"]]["state"] == "remove_failed"
    monkeypatch.setattr(LocalSimTransport, "work_tree", real_work_tree)
    # The next commit launch on this target retries the failed removal at once and
    # leaves the two retained trees (younger than the failed-log retention) alone.
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert work["id"] not in _work_dirs(env)
    assert len(_work_dirs(env)) == 2


def _overlapping_refusal(env: dict, capsys) -> str:
    """Launch a run whose output overlaps out/; return its refusal's stderr."""
    capsys.readouterr()
    assert _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py("print(1)"),
    ]) == (EXIT_CONFLICT, None)
    return capsys.readouterr().err


@pytest.mark.parametrize("evidence", ["none", "another_runs_summary"])
def test_an_overlap_with_a_running_holder_says_to_wait(commit_env, capsys, evidence):
    """A holder that may still be running releases its lease when it finishes. Only its
    own terminal summary proves otherwise; a summary naming another run proves nothing."""
    holder = "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa"
    write_unknown_completion_hazard(
        "proj1", "LOCAL_SIM", holder, per_run=True, outputs=["out/"],
    )
    if evidence == "another_runs_summary":
        other = "20260101T000000Z-LOCAL_SIM-proj1-bbbbbb"
        summary = commit_env["state"] / "runs" / holder / "summary.json"
        summary.parent.mkdir(parents=True)
        summary.write_text(json.dumps({
            "run_id": other, "terminal": True, "completion_state": "complete",
            "guidance": f"run `remrun resolve-unknown {other} --confirmed-ended`",
        }), encoding="utf-8")
    err = _overlapping_refusal(commit_env, capsys)
    assert f"commit run {holder} on LOCAL_SIM holds --output out/" in err
    assert "wait for it" in err and "resolve-unknown" not in err


def test_an_overlap_while_the_holder_saves_a_conflict_says_to_wait(
    commit_env, monkeypatch, capsys
):
    """A pullback creates the conflict copy's directory before it copies the file. Asked
    at that moment, the refusal must not offer resolve-unknown: clearing the fence then
    would release the lease while the holder is still delivering."""
    env = commit_env
    local_copy = env["project"] / "out" / "keep.txt"
    real_pull = LocalSimTransport.pull_files
    seen: list[str] = []

    def pull(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        if "conflicts" in Path(local_root).parts and not seen:
            seen.append(_overlapping_refusal(env, capsys))
        return real_pull(self, remote_root, local_root, rel_paths, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "pull_files", pull)
    code = (
        _write("out/keep.txt", "remote result")
        + f";pathlib.Path({str(local_copy)!r}).write_text('local edit')"
    )
    status, holder = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])

    assert status == EXIT_CONFLICT  # the holder saved its conflict and kept the lease
    (err,) = seen
    assert f"commit run {holder} on LOCAL_SIM holds --output out/" in err
    assert "wait for it" in err and "resolve-unknown" not in err


def test_an_overlap_with_an_ended_holder_says_how_to_release_its_lease(
    commit_env, monkeypatch, capsys
):
    """An ended run's kept lease clears only once it expires: the refusal says how to
    release it sooner rather than to wait."""
    env = commit_env

    def broken_pull(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        raise TransportError("injected pull failure")

    monkeypatch.setattr(LocalSimTransport, "pull_files", broken_pull)
    status, holder = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "kept")),
    ])
    assert status == 3  # EXIT_TRANSFER: the lease is kept

    err = _overlapping_refusal(env, capsys)
    assert f"commit run {holder} on LOCAL_SIM has ended but keeps its lease" in err
    assert f"remrun resolve-unknown {holder} --confirmed-ended" in err
    assert "wait for it" not in err


def test_an_expired_kept_lease_is_abandoned_and_the_overlapping_run_proceeds(
    commit_env, monkeypatch, capsys
):
    """A lease kept because a pullback failed is abandoned once it has been unresolved
    for [logging] abandon_unresolved_after_days: the overlapping run proceeds, nothing of
    the old run is delivered, and its retained tree is no longer fenced from pruning."""
    env = commit_env
    real_pull = LocalSimTransport.pull_files

    def broken_pull(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        raise TransportError("injected pull failure")

    monkeypatch.setattr(LocalSimTransport, "pull_files", broken_pull)
    status, holder = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/old.txt", "never delivered")),
    ])
    assert status == 3  # EXIT_TRANSFER: the lease is kept
    monkeypatch.setattr(LocalSimTransport, "pull_files", real_pull)
    (fence,) = (env["state"] / "hazards" / "project").glob("*/runs/*.json")
    record = json.loads(fence.read_text(encoding="utf-8"))
    record["created_at"] = record["updated_at"] = "2026-01-01T00:00:00Z"
    fence.write_text(json.dumps(record), encoding="utf-8")
    capsys.readouterr()

    status, _run = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/new.txt", "delivered")),
    ])

    assert status == EXIT_OK
    assert "stale_run_abandoned" in capsys.readouterr().err
    assert (env["project"] / "out" / "new.txt").read_text() == "delivered"
    assert not (env["project"] / "out" / "old.txt").exists()
    assert not fence.exists()
    assert _summary(env["state"], holder)["completion_state"] == "abandoned"
    assert main(["clean", "--work", "--dry-run", "--json"]) == EXIT_OK
    err = capsys.readouterr().err
    # Kept now only by the tree retention window, which `clean --work` applies.
    assert '"reason": "retention"' in err and holder in err


def test_a_live_commit_runs_expired_lease_is_kept(commit_env, monkeypatch, capsys):
    """A commit run that is not durable holds its own run lock for as long as its
    controller drives it. Still running past abandon_unresolved_after_days, it keeps
    its lease, so an overlapping run waits instead of taking the same outputs."""
    env = commit_env
    real_exec = LocalSimTransport.exec
    seen: list[str] = []
    asked: list[int] = []

    def exec_after_the_lease_expired(self, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        # Seeding the tree also runs commands; the run's own starts once it is fenced.
        fences = list((env["state"] / "hazards" / "project").glob("*/runs/*.json"))
        if fences and not asked:
            asked.append(1)
            (fence,) = fences
            record = json.loads(fence.read_text(encoding="utf-8"))
            record["created_at"] = record["updated_at"] = "2026-01-01T00:00:00Z"
            fence.write_text(json.dumps(record), encoding="utf-8")
            seen.append(_overlapping_refusal(env, capsys))
        return real_exec(self, *args, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec", exec_after_the_lease_expired)
    status, holder = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/live.txt", "delivered")),
    ])

    assert status == EXIT_OK
    (err,) = seen
    assert f"commit run {holder} on LOCAL_SIM holds --output out/" in err
    assert "stale_run_kept" in err and "its lock is held" in err
    assert "stale_run_abandoned" not in err
    assert (env["project"] / "out" / "live.txt").read_text() == "delivered"
    assert _summary(env["state"], holder)["completion_state"] == "complete"
    assert not list((env["state"] / "locks").rglob("*.lock"))


def test_a_crashed_commit_runs_expired_lease_is_abandoned(commit_env, capsys):
    """A controller that crashed leaves its run lock behind. Once the OS has given its
    pid to another process, the lock's recorded start time shows the holder is gone,
    so the expired lease is abandoned and the overlapping run proceeds."""
    env = commit_env
    crashed = "20260101T000000Z-LOCAL_SIM-proj1-cccccc"
    write_unknown_completion_hazard(
        "proj1", "LOCAL_SIM", crashed, per_run=True, outputs=["out/"],
        created_at="2026-01-01T00:00:00Z",
    )
    summary = env["state"] / "runs" / crashed / "summary.json"
    summary.parent.mkdir(parents=True)
    summary.write_text(json.dumps({"run_id": crashed, "completion_state": "unknown"}))
    lock = ProjectLock(
        cli._run_lock_key("proj1", "commit", crashed), "LOCAL_SIM", run_id=crashed
    ).acquire()
    info = json.loads((lock.path / "info.json").read_text(encoding="utf-8"))
    info["start"] += 1  # this pid is running, but it started after the lock was taken
    (lock.path / "info.json").write_text(json.dumps(info), encoding="utf-8")

    status, _run = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/next.txt", "delivered")),
    ])

    assert status == EXIT_OK
    err = capsys.readouterr().err
    assert f"stale_run_abandoned run_id={crashed}" in err
    assert (env["project"] / "out" / "next.txt").read_text() == "delivered"


@pytest.mark.parametrize("where", ["hazard_recheck", "command"])
def test_an_interrupted_commit_run_releases_its_run_lock(commit_env, monkeypatch, where):
    """The run lock goes with the controller on every exit, an interrupt included,
    whether it lands just after the lock is taken or while the command runs."""
    env = commit_env
    real_report = cli._report_unknown_completion_hazard
    calls: list[int] = []

    def report(*args, **kwargs):  # noqa: ANN002, ANN003
        calls.append(1)
        if len(calls) == 2:  # the re-check made once the run's lock is held
            raise KeyboardInterrupt
        return real_report(*args, **kwargs)

    def interrupt(self, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
        if list((env["state"] / "hazards" / "project").glob("*/runs/*.json")):
            raise KeyboardInterrupt
        return real_exec(self, *args, **kwargs)

    real_exec = LocalSimTransport.exec
    if where == "hazard_recheck":
        monkeypatch.setattr(cli, "_report_unknown_completion_hazard", report)
    else:
        monkeypatch.setattr(LocalSimTransport, "exec", interrupt)
    assert main([
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py("print(1)"),
    ]) == cli.EXIT_CANCELLED
    assert where == "command" or len(calls) == 2
    assert not list((env["state"] / "locks").rglob("*.lock"))


def test_a_lease_whose_holder_cannot_be_proved_gone_is_kept(commit_env, monkeypatch, capsys):
    """Settling owns the run first. When the pid holding the run's lock can be neither
    proved running nor gone, the expired lease stays and an overlapping run waits."""
    env = commit_env
    holder = "20260101T000000Z-LOCAL_SIM-proj1-dddddd"
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", holder, per_run=True,
                                    outputs=["out/"], created_at="2026-01-01T00:00:00Z")
    lock = ProjectLock(f"proj1 commit run {holder}", "LOCAL_SIM", run_id=holder).acquire()
    info = json.loads((lock.path / "info.json").read_text(encoding="utf-8"))
    info.update(pid=4242, start=None)
    (lock.path / "info.json").write_text(json.dumps(info), encoding="utf-8")
    real = cli_state.pid_liveness
    monkeypatch.setattr(cli_state, "pid_liveness", lambda p: None if p == 4242 else real(p))

    err = _overlapping_refusal(env, capsys)

    assert f"commit run {holder} on LOCAL_SIM holds --output out/" in err
    assert "stale_run_kept" in err and "stale_run_abandoned" not in err


def test_a_fence_saved_under_another_runs_name_never_releases_that_runs_lease(
    commit_env, capsys
):
    """A per-run fence file whose record names another run is malformed: reading it
    raises and nothing is settled, so it can never clear the other run's real lease."""
    env = commit_env
    fresh = "20261201T000000Z-LOCAL_SIM-proj1-eeeeee"
    write_unknown_completion_hazard("proj1", "LOCAL_SIM", fresh, per_run=True,
                                    outputs=["out/"])
    (real,) = (env["state"] / "hazards" / "project").glob("*/runs/*.json")
    impostor = real.with_name("20260101T000000Z-LOCAL_SIM-proj1-ffffff.json")
    impostor.write_text(json.dumps({
        **json.loads(real.read_text(encoding="utf-8")),
        "created_at": "2026-01-01T00:00:00Z",
    }), encoding="utf-8")
    real_bytes, impostor_bytes = real.read_bytes(), impostor.read_bytes()

    assert main([
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py("print(1)"),
    ]) == EXIT_INTERNAL

    assert "stored under another name" in capsys.readouterr().err
    assert (real.read_bytes(), impostor.read_bytes()) == (real_bytes, impostor_bytes)


def test_retained_trees_are_pruned_after_the_failed_log_retention(commit_env):
    env = commit_env
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py("raise SystemExit(3)"),
    ])
    assert status == 3
    (record_path,) = (env["state"] / "commit-work").glob("*/*.json")
    record = json.loads(record_path.read_text())
    record["created_at"] = record["updated_at"] = "2000-01-01T00:00:00Z"
    record_path.write_text(json.dumps(record))
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert _work_dirs(env) == set() and _registry(env) == {}


def test_pruning_removes_only_the_work_directory_a_record_names_for_its_own_id(
    commit_env, capsys
):
    """A registry path is deleted recursively, so a record that names any directory
    other than `<state_root>/work/<its id>` is refused and reported, never trusted;
    so is a record whose id disagrees with its file name. Both stay for inspection,
    and each later launch that prunes refuses and reports the record again."""
    env = commit_env
    victim = env["project"].parent.parent / "victim"
    victim.mkdir()
    (victim / "keep.txt").write_text("precious", encoding="utf-8")
    status, _ = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py("raise SystemExit(3)"),
    ])
    assert status == 3
    (record_path,) = (env["state"] / "commit-work").glob("*/*.json")
    record = json.loads(record_path.read_text())
    record.update(created_at="2000-01-01T00:00:00Z",
                  updated_at="2000-01-01T00:00:00Z", path=str(victim))
    record_path.write_text(json.dumps(record))
    misnamed = record_path.with_name("0123456789.json")
    misnamed.write_text(json.dumps(record))
    capsys.readouterr()
    assert main(["run", "LOCAL_SIM", "--json", "--transfer", "commit", "--output", "out/",
                 "--", *_py("print(1)")]) == EXIT_OK
    assert (victim / "keep.txt").read_text() == "precious"
    events = _events(capsys)
    refused = [e for e in events if e.get("event") == "work_remove_refused"]
    assert [e["work_id"] for e in refused] == [record["work_id"]]
    assert [e["path"] for e in events if e.get("event") == "work_record_unreadable"] == [
        str(misnamed)
    ]
    assert record_path.exists() and misnamed.exists()
    assert main(["run", "LOCAL_SIM", "--json", "--transfer", "commit", "--output", "out/",
                 "--", *_py("print(1)")]) == EXIT_OK
    refused = [e for e in _events(capsys) if e.get("event") == "work_remove_refused"]
    assert [e["work_id"] for e in refused] == [record["work_id"]]
    assert (victim / "keep.txt").read_text() == "precious" and record_path.exists()


def test_a_tree_being_seeded_is_never_pruned_by_a_concurrent_launch(commit_env, monkeypatch):
    """Seeding records the tree before writing it, but the run's fence comes only at
    dispatch. Another launch that prunes in between, with zero-day retention, must
    leave a tree whose controller is still running alone."""
    from dataclasses import replace
    from datetime import datetime, timedelta, timezone

    from remrun.isolated import prune_work_trees

    env = commit_env
    seen: dict = {}
    real_seed, real_push = cli.seed_commit_tree, LocalSimTransport.push_file

    def capture(**kwargs):  # noqa: ANN003
        seen.update(kwargs)
        return real_seed(**kwargs)

    def push_then_concurrent_prune(self, local_path, remote_path):  # noqa: ANN001
        real_push(self, local_path, remote_path)
        if str(remote_path).endswith("seed.bundle"):
            prune_work_trees(
                self, seen["plan"], replace(seen["policy"], failed_log_days=0),
                lambda *a, **k: None, now=datetime.now(timezone.utc) + timedelta(seconds=5),
            )

    monkeypatch.setattr(cli, "seed_commit_tree", capture)
    monkeypatch.setattr(LocalSimTransport, "push_file", push_then_concurrent_prune)
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py(_write("out/r.txt", "r"))]) == EXIT_OK
    assert (env["project"] / "out" / "r.txt").read_text() == "r"


def test_an_active_tree_is_pruned_only_once_its_controller_is_gone(commit_env):
    """A tree left `active` by a controller that died before dispatch is an orphan and
    is pruned after retention; one whose controller still runs is not."""
    env = commit_env
    for _ in range(2):
        assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                     *_py("raise SystemExit(3)")]) == 3
    records = sorted((env["state"] / "commit-work").glob("*/*.json"))
    exited = subprocess.Popen([sys.executable, "-c", "pass"])
    exited.wait()
    for record_path, pid in zip(records, (os.getpid(), exited.pid)):
        record = json.loads(record_path.read_text())
        record.update(state="active", pid=pid, created_at="2000-01-01T00:00:00Z")
        record_path.write_text(json.dumps(record))
    live_id = records[0].stem
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert _work_dirs(env) == {live_id} and set(_registry(env)) == {live_id}


def test_an_active_tree_whose_controllers_pid_was_reused_is_pruned(commit_env):
    """A pid outlives its process: once another process has it, the controller that was
    seeding the tree is gone, however long the new process runs."""
    env = commit_env
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("raise SystemExit(3)")]) == 3
    (record_path,) = (env["state"] / "commit-work").glob("*/*.json")
    record = json.loads(record_path.read_text())
    assert record["pid"] == os.getpid() and record["start"] > 1
    record.update(state="active", start=record["start"] - 1, created_at="2000-01-01T00:00:00Z")
    record_path.write_text(json.dumps(record))
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert _work_dirs(env) == set() and _registry(env) == {}


def test_a_home_relative_state_root_is_resolved_before_a_removal(commit_env, monkeypatch):
    """Resume and cleanup use a transport that has not probed, so a `~` state root is
    resolved with one read-only probe before the path is checked. If it still cannot
    be resolved, nothing is removed and the removal is left to retry."""
    from remrun.isolated import remove_work

    t = SSHPosixTransport(Device.from_mapping("POSIX", {
        "kind": "ssh-posix", "os": "posix", "address_candidates": ["h"],
        "project_root": "/p", "state_root": "~/st",
    }))
    removed: list[tuple[str, str, str]] = []

    def work_tree(action, state_root, work_id, owner, unmarked=False):  # noqa: ANN001
        removed.append((action, state_root, work_id))
        return {"status": "removed"}

    monkeypatch.setattr(t, "work_tree", work_tree)
    monkeypatch.setattr(t, "probe", lambda: None)  # unreachable: home stays unknown
    path = "/srv/u/st/work/0123456789"
    assert remove_work(t, "POSIX", "0123456789", path, lambda *a, **k: None) == "remove_failed"
    assert removed == [] and _registry(commit_env)["0123456789"]["state"] == "remove_failed"

    def probe() -> None:
        t._remote_home = "/srv/u"

    monkeypatch.setattr(t, "probe", probe)
    assert remove_work(t, "POSIX", "0123456789", path, lambda *a, **k: None) == "removed"
    assert removed == [("remove", "/srv/u/st", "0123456789")] and _registry(commit_env) == {}


# --- seeding --------------------------------------------------------------------------


def test_second_run_sends_an_incremental_bundle(commit_env, capsys, monkeypatch):
    """The cache keeps what earlier runs sent, so a later commit costs only its new
    objects, and a commit the cache already holds sends nothing."""
    env = commit_env
    pushed: list[int] = []
    real_push = LocalSimTransport.push_file

    def counted(self, local_path, remote_path):  # noqa: ANN001
        if str(remote_path).endswith("seed.bundle"):
            pushed.append(Path(local_path).stat().st_size)
        return real_push(self, local_path, remote_path)

    monkeypatch.setattr(LocalSimTransport, "push_file", counted)
    argv = ["run", "LOCAL_SIM", "--json", "--transfer", "commit", "--output", "out/",
            "--", *_py("print(1)")]

    def bundle_kind() -> str:
        (event,) = [e for e in _events(capsys) if e.get("event") == "work_disk"]
        return event["bundle"]

    # Incompressible, so the first (full) bundle is large and the next is not.
    (env["project"] / "src" / "big.txt").write_text(
        base64.b64encode(os.urandom(150_000)).decode(), encoding="utf-8"
    )
    _git(env["project"], "add", ".")
    _git(env["project"], "commit", "-qm", "big")
    assert main(argv) == EXIT_OK
    assert bundle_kind() == "full"
    (env["project"] / "src" / "b.py").write_text("B = 2\n", encoding="utf-8")
    _git(env["project"], "add", ".")
    _git(env["project"], "commit", "-qm", "second")
    assert main(argv) == EXIT_OK
    assert bundle_kind() == "incremental"
    assert len(pushed) == 2 and pushed[1] < pushed[0] / 10
    assert main(argv) == EXIT_OK
    assert bundle_kind() == "cached"
    assert len(pushed) == 2


def test_disk_floor_refuses_before_any_target_write(commit_env, capsys, monkeypatch):
    """Below the configured free-space floor nothing is written to the target: no work
    directory, no cache, no record. A target whose free space cannot be measured is
    refused the same way, never assumed to have room."""
    env = commit_env
    marker = env["project"].parent / "ran.txt"
    argv = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
            *_py(_write(str(marker), "ran"))]
    env["defaults"].write_text(env["defaults"].read_text().replace(
        "work_min_free_fraction = 0.0", "work_min_free_fraction = 0.9999999"
    ))
    assert main(argv) == EXIT_CONFLICT
    assert "disk-floor" in capsys.readouterr().err
    assert not marker.exists()
    assert not (env["target_state"] / "work").exists() and _registry(env) == {}

    env["defaults"].write_text(env["defaults"].read_text().replace(
        "work_min_free_fraction = 0.9999999", "work_min_free_fraction = 0.0"
    ))

    def unmeasured(self, remote_path, caches=None):  # noqa: ANN001
        raise TransportError("probe failed")

    monkeypatch.setattr(LocalSimTransport, "work_probe", unmeasured)
    assert main(argv) == EXIT_CONFLICT
    assert "disk-unmeasured" in capsys.readouterr().err
    assert not marker.exists() and not (env["target_state"] / "work").exists()

    monkeypatch.setattr(LocalSimTransport, "work_probe", lambda self, path, caches=None: {
        "path": path, "exists": False, "free_bytes": 10**12, "total_bytes": 10**12,
        "git": None,
    })
    assert main(argv) == EXIT_CONFLICT
    assert "git-unavailable" in capsys.readouterr().err
    assert not marker.exists() and not (env["target_state"] / "work").exists()


@pytest.mark.skipif(os.name != "posix", reason="the local memory-admission helper is POSIX")
def test_a_one_slot_guarded_target_seeds_then_readmits_the_command(commit_env):
    """On a memory-guarded target every seeding git command takes a guard slot of its
    own, while the run's reservation for its command (held from admission until
    dispatch) would occupy the only one (`max_jobs = 1`). The run gives it up for the
    seed and is admitted again before dispatch; the real admission helper decides, and
    a second run proves no slot was left behind."""
    from remrun import _posix_telemetry as telemetry

    env = commit_env
    total_bytes, _available = telemetry._host_memory()
    devices = env["defaults"].parent / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8")
        + "\n[git_sync]\nremote_memory_limit_mib = 256\n"
        + "\n[devices.LOCAL_SIM.memory_guard]\nschema = 3\n"
        + f"command_limit_fraction = {(512.25 * 1024**2) / total_bytes!r}\n"
        + f"host_reserve_fraction = {(15.75 * 1024**2) / total_bytes!r}\n",
        encoding="utf-8",
    )
    for name in ("a", "b"):
        status, run_id = _launch(env["state"], [
            "run", "LOCAL_SIM", "--transfer", "commit", "--output", f"out/{name}.txt",
            "--", *_py(_write(f"out/{name}.txt", name)),
        ])
        assert status == EXIT_OK
        assert (env["project"] / "out" / f"{name}.txt").read_text() == name
        summary = _summary(env["state"], run_id)
        assert summary["memory_guard"]["status"] == "ok"
        assert summary["work"]["state"] == "removed"


def test_floor_is_a_required_config_value(commit_env):
    env = commit_env
    env["defaults"].write_text(
        env["defaults"].read_text().replace("work_min_free_fraction = 0.0\n", "")
    )
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_INTERNAL
    assert not (env["target_state"] / "work").exists()


def test_commit_run_returns_many_outputs_in_bounded_batches(commit_env, monkeypatch):
    """Thousands of small outputs must not cost a transfer each: the pullback asks the
    target for whole archives of up to 64 files, and every output still arrives."""
    env = commit_env
    archives: list[int] = []
    real_pull_files = LocalSimTransport.pull_files

    def counted(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        archives.append(len(rel_paths))
        return real_pull_files(self, remote_root, local_root, rel_paths, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "pull_files", counted)
    code = "import pathlib\nfor i in range(130): pathlib.Path(f'out/r{i:03d}.txt').write_text(str(i))"
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--", *_py(code),
    ])
    assert status == EXIT_OK
    assert archives == [64, 64, 2]
    assert all((env["project"] / "out" / f"r{i:03d}.txt").read_text() == str(i) for i in range(130))
    assert _summary(env["state"], run_id)["files_pulled_post"] == 130


# --- declared environment bootstrap ---------------------------------------------------
# Setup appends the directory it ran in to ``setup.log`` beside the environment, so a
# test can tell whether, and where, setup ran.

_SETUP_STEP = (
    "import os,sys; from pathlib import Path; v=Path(sys.argv[1]); "
    "b=v/'bin'; b.mkdir(parents=True,exist_ok=True); p=b/'python'; "
    "p.exists() or p.symlink_to(sys.executable); "
    "open(v.parent/'setup.log','a').write(os.getcwd()+'\\n')"
)


# A real virtual environment, for tests where what the interpreter imports matters.
_REAL_VENV = ["{python}", "-m", "venv", "--without-pip", "{venv}"]


def _declare_bootstrap(
    root: Path, extra: str = "", steps: list[list[str]] | None = None
) -> None:
    cfgdir = root / "do" / "remrun"
    cfgdir.mkdir(parents=True, exist_ok=True)
    steps = steps or [["{python}", "-c", _SETUP_STEP, "{venv}"]]
    (cfgdir / "remrun.toml").write_text(
        '[run]\nuse_venv = true\nvenv_layout = "external"\n'
        '[run.bootstrap]\nschema = 1\nlock_inputs = ["uv.lock"]\n'
        f"steps = {json.dumps(steps)}\n" + extra,
        encoding="utf-8",
    )


def _bootstrap_project(
    env: dict, *, venv_root: Path | None = None, extra: str = "",
    steps: list[list[str]] | None = None,
) -> Path:
    """Give LOCAL_SIM an environment root, exclude lanes, and commit a lock input.

    Returns the setup log."""
    venvs = env["venvs"] = venv_root or env["project"].parents[1] / "venvs"
    devices = env["defaults"].with_name("devices.toml")
    devices.write_text(devices.read_text(encoding="utf-8").replace(
        "[devices.LOCAL_SIM]\n",
        f'[devices.LOCAL_SIM]\nvenv_root = "{_posix(venvs)}"\n',
    ), encoding="utf-8")
    env["defaults"].write_text(env["defaults"].read_text(encoding="utf-8").replace(
        '"__pycache__/**"', '"__pycache__/**", "**/.worktrees/**"',
    ), encoding="utf-8")
    _declare_bootstrap(env["project"], extra, steps)
    (env["project"] / "uv.lock").write_text("lock-v1", encoding="utf-8")
    _git(env["project"], "add", "uv.lock")
    _git(env["project"], "commit", "-qm", "lock")
    return venvs / "setup.log"


def _setups(log: Path) -> list[Path]:
    return [Path(line) for line in log.read_text(encoding="utf-8").splitlines()] if log.exists() else []


def _in_private_tree(path: Path, env: dict) -> bool:
    return path.is_relative_to((env["target_state"] / "work").resolve())


def _commit_run(env: dict, rel: str, text: str) -> tuple[int, str | None]:
    return _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write(rel, text)),
    ])


def test_lane_commit_run_is_ready_through_the_projects_environment(commit_env, monkeypatch):
    """A lane under `.worktrees/` has no checkout on any target. Its commit run must read
    readiness from the project's environment and receipt (same lock inputs), not from a
    lane checkout that does not exist, and must not run setup again."""
    env = commit_env
    log = _bootstrap_project(env)
    assert main(["run", "LOCAL_SIM", "--", *_py("pass")]) == EXIT_OK
    assert _setups(log) == [env["remote_project"].resolve()]
    lane = env["project"] / ".worktrees" / "lane"
    _git(env["project"], "clone", "-q", str(env["project"]), str(lane))
    _declare_bootstrap(lane)
    monkeypatch.chdir(lane)

    status, run_id = _commit_run(env, "out/lane.txt", "from the lane")

    assert status == EXIT_OK, _summary(env["state"], run_id)
    assert (lane / "out" / "lane.txt").read_text(encoding="utf-8") == "from the lane"
    assert len(_setups(log)) == 1
    assert not (env["remote_project"] / ".worktrees").exists()
    assert len(list((env["target_state"] / "bootstrap").glob("*.json"))) == 1


def test_stale_environment_is_set_up_by_the_commit_run_itself(commit_env):
    """After a lock-input change a commit run sets the environment up from its own
    commit's lock inputs, in its private tree, then runs; the next one reuses it."""
    env = commit_env
    log = _bootstrap_project(env)
    assert main(["run", "LOCAL_SIM", "--", *_py("pass")]) == EXIT_OK
    (env["project"] / "uv.lock").write_text("lock-v2", encoding="utf-8")
    _git(env["project"], "commit", "-qam", "new lock")

    status, run_id = _commit_run(env, "out/first.txt", "1")

    assert status == EXIT_OK, _summary(env["state"], run_id)
    assert (env["project"] / "out" / "first.txt").read_text(encoding="utf-8") == "1"
    setups = _setups(log)
    assert len(setups) == 2 and _in_private_tree(setups[1], env)
    summary = _summary(env["state"], run_id)
    assert summary["bootstrap"]["status"] == "bootstrapped"
    assert summary["work"]["state"] == "removed"
    assert _commit_run(env, "out/second.txt", "2")[0] == EXIT_OK
    assert len(_setups(log)) == 2


def test_bootstrap_verb_sets_up_a_target_that_commit_runs_reuse(commit_env, capsys):
    """`remrun bootstrap TARGET` runs setup from HEAD's lock inputs with no command and
    no target checkout; a later commit run and a repeat of the verb find it ready."""
    env = commit_env
    log = _bootstrap_project(env)

    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK

    setups = _setups(log)
    assert len(setups) == 1 and _in_private_tree(setups[0], env)
    assert not env["remote_project"].exists()
    assert _work_dirs(env) == set()
    assert "status=bootstrapped" in capsys.readouterr().err
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK
    assert "status=ready" in capsys.readouterr().err
    assert _commit_run(env, "out/after.txt", "ok")[0] == EXIT_OK
    assert (env["project"] / "out" / "after.txt").read_text(encoding="utf-8") == "ok"
    assert len(_setups(log)) == 1


def test_untransferred_readiness_names_a_missing_checkout(commit_env, monkeypatch, capsys):
    """`--transfer none` runs in the target's checkout, so its readiness is read there;
    when that checkout is absent the probe says so instead of a helper parse error."""
    env = commit_env
    _bootstrap_project(env)
    assert main(["run", "LOCAL_SIM", "--", *_py("pass")]) == EXIT_OK  # stages the helper
    lane = env["project"] / ".worktrees" / "lane"
    _git(env["project"], "clone", "-q", str(env["project"]), str(lane))
    _declare_bootstrap(lane)
    monkeypatch.chdir(lane)
    capsys.readouterr()

    code = main(["plan", "LOCAL_SIM", "--transfer", "none", "--probe", "--json", "--",
                 *_py("pass")])

    assert code == EXIT_OK
    readiness = json.loads(capsys.readouterr().out)["bootstrap"]
    missing = env["remote_project"] / ".worktrees" / "lane"
    assert readiness["status"] == "bootstrap-needed"
    assert readiness["detail"] == f"target checkout {missing} is missing"


def test_commit_run_checks_readiness_before_seeding(commit_env, capsys):
    """An environment inside the target's synced checkout is refused before the run
    writes anything to the target: no cache, no tree, no checkout."""
    env = commit_env
    remote_base = env["remote_project"].parent
    _bootstrap_project(
        env, venv_root=remote_base,
        extra=f'[run.venv]\nLOCAL_SIM = "{_posix(env["remote_project"] / ".venv")}"\n',
    )

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert status == EXIT_INTERNAL
    assert "work_seeded" not in capsys.readouterr().err
    assert not (env["target_state"] / "work").exists()
    assert not env["remote_project"].exists()
    assert "outside the target's project checkout" in _summary(env["state"], run_id)["error"]


def _lane(env: dict, name: str, steps: list[list[str]] | None = None) -> Path:
    lane = env["project"] / ".worktrees" / name
    _git(env["project"], "clone", "-q", str(env["project"]), str(lane))
    _declare_bootstrap(lane, steps=steps)
    return lane


def _remrun_subprocess(argv: list[str], cwd: Path) -> subprocess.CompletedProcess:
    """remrun in its own process, for a second controller working at the same time."""
    src = Path(cli.__file__).parents[1]
    return subprocess.run(
        [sys.executable, "-m", "remrun.cli", *argv], cwd=cwd, capture_output=True,
        text=True, timeout=120, env={**os.environ, "PYTHONPATH": str(src)},
    )


def test_a_running_command_never_sees_its_environment_set_up_again(
    commit_env, monkeypatch, tmp_path
):
    """Lane A's command runs while lane B, with different lock inputs, sets up the
    shared project environment. A completed environment may be in use, so B gets its
    own; A's interpreter reads the same environment before and after B's setup."""
    env = commit_env
    record_lock = (
        "import pathlib,sys; "
        "pathlib.Path(sys.prefix, 'lock-seen').write_text(pathlib.Path('uv.lock').read_text())"
    )
    steps = [_REAL_VENV, ["{venv_python}", "-c", record_lock]]
    _bootstrap_project(env, steps=steps)
    lane_a = _lane(env, "a", steps)
    lane_b = _lane(env, "b", steps)
    (lane_b / "uv.lock").write_text("lock-v2", encoding="utf-8")
    _git(lane_b, "commit", "-qam", "lock v2")
    started, go = tmp_path / "a-started", tmp_path / "a-go"
    reader = (
        "import pathlib,sys,time; seen=lambda: pathlib.Path(sys.prefix,'lock-seen').read_text(); "
        f"first=seen(); pathlib.Path({str(started)!r}).write_text('x'); end=time.time()+60\n"
        f"while not pathlib.Path({str(go)!r}).exists() and time.time()<end: time.sleep(0.05)\n"
        "pathlib.Path('out').mkdir(exist_ok=True); "
        "pathlib.Path('out/seen.txt').write_text(first+'|'+seen())"
    )
    monkeypatch.chdir(lane_a)
    outcome: dict[str, int] = {}
    lane_a_run = threading.Thread(target=lambda: outcome.update(code=main([
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        "python", "-c", reader,
    ])))
    lane_a_run.start()
    try:
        deadline = time.monotonic() + 60
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert started.exists(), "lane A's command did not start"
        lane_b_setup = _remrun_subprocess(["bootstrap", "LOCAL_SIM"], lane_b)
    finally:
        go.write_text("go")
        lane_a_run.join(timeout=120)
    assert lane_b_setup.returncode == EXIT_OK, lane_b_setup.stderr
    assert outcome["code"] == EXIT_OK
    assert (lane_a / "out" / "seen.txt").read_text(encoding="utf-8") == "lock-v1|lock-v1"
    environments = sorted(p.name for p in (env["venvs"]).glob("proj1-*"))
    assert len(environments) == 2


_EDITABLE_PTH = (
    "import os,pathlib,sysconfig; site=pathlib.Path(sysconfig.get_paths()['purelib']); "
    "(site/'_proj1_editable.pth').write_text(os.path.join(os.getcwd(),'src')+'\\n')"
)
_EDITABLE_DIRECT_URL = (
    "import json,os,pathlib,sysconfig; site=pathlib.Path(sysconfig.get_paths()['purelib']); "
    "d=site/'proj1-0.0.dist-info'; d.mkdir(); (d/'direct_url.json').write_text(json.dumps("
    "dict(url=pathlib.Path(os.getcwd()).as_uri(), dir_info=dict(editable=True))))"
)


@pytest.mark.parametrize(("editable", "entry"), [
    (_EDITABLE_PTH, "_proj1_editable.pth"), (_EDITABLE_DIRECT_URL, "direct_url.json"),
])
def test_setup_that_ties_the_environment_to_its_tree_is_refused(commit_env, editable, entry):
    """An editable install made during a commit run's setup points into the private
    tree, which is removed afterwards. Readiness is never published for it."""
    env = commit_env
    _bootstrap_project(env, steps=[_REAL_VENV, ["{venv_python}", "-c", editable]])

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert status == EXIT_INFRA
    error = _summary(env["state"], run_id)["error"]
    assert entry in error and "--no-install-project" in error
    assert str((env["target_state"] / "work").resolve()) in error
    assert not list(env["venvs"].glob("proj1-*/.remrun-bootstrap-v1.json"))
    assert _work_dirs(env) == set()


def test_a_ready_environment_tied_to_a_checkout_is_not_reused(commit_env):
    """An environment that already depends on the project's checkout on the target (an
    editable install from an earlier setup) is not shared with a commit run."""
    env = commit_env
    _bootstrap_project(env, steps=[_REAL_VENV])
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK
    (site,) = env["venvs"].glob("proj1*/lib/python*/site-packages")
    (site / "_proj1_editable.pth").write_text(
        str(env["remote_project"] / "src") + "\n", encoding="utf-8"
    )

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert status == EXIT_INTERNAL
    error = _summary(env["state"], run_id)["error"]
    assert "_proj1_editable.pth" in error and str(env["remote_project"]) in error
    assert not (env["project"] / "out" / "x.txt").exists()


@pytest.mark.parametrize(("mode", "interrupt"), [
    ("commit", "disconnect"), ("commit", "incomplete_guard"),
    ("commit", "signal_exit"), ("commit", "unframed_success"), ("commit", "ssh_255"), ("bootstrap", "SIGINT"),
    ("safe", "SIGTERM"), ("commit", "SIGINT"), ("commit", "SIGTERM"),
    *([("commit", "SIGHUP")] if hasattr(signal, "SIGHUP") else []),
])
def test_bootstrap_interrupt_keeps_running_helpers_tree_and_grant(
    commit_env, monkeypatch, tmp_path, mode, interrupt,
):
    env = commit_env
    started, finish, seen = (tmp_path / name for name in ("started", "finish", "seen"))
    wait_for_controller = (
        "import sys,time; from pathlib import Path; "
        "started,finish,seen=map(Path,sys.argv[1:]); started.touch(); end=time.monotonic()+60\n"
        "while not finish.exists() and time.monotonic()<end: time.sleep(0.02)\n"
        "assert finish.exists(); seen.write_text(Path('uv.lock').read_text())"
    )
    _bootstrap_project(env, steps=[
        ["{python}", "-c", wait_for_controller, str(started), str(finish), str(seen)],
        ["{python}", "-c", _SETUP_STEP, "{venv}"],
    ])
    with env["defaults"].open("a", encoding="utf-8") as config:
        config.write('[admission]\nsettle_seconds = 60\nwait_ttl_seconds = 300\n'
                     'run_wait_seconds = 0\ncoordinator = ""\n')
    monkeypatch.setattr(admission, "probe_device_facts", lambda device: admission.DeviceFacts(
        device.name, time.time(), 8, 16384, 8, 16384,
    ))
    helpers: list[subprocess.Popen] = []
    real_exec = LocalSimTransport.exec

    def interrupted(self, command, cwd, **kwargs):  # noqa: ANN001, ANN003
        if str(command[2]).endswith("remrun_bootstrap_v1.py"):
            helper = subprocess.Popen(
                command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, env={**os.environ, **(kwargs.get("env") or {})},
            )
            helpers.append(helper)
            deadline = time.monotonic() + 30
            while not started.exists() and helper.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            assert started.exists()
            if interrupt in {"signal_exit", "unframed_success", "ssh_255"}:
                code = {"signal_exit": -15, "unframed_success": 0, "ssh_255": 255}[interrupt]
                return ExecResult(code, '{"status":"bootstrapped"}', "")
            if interrupt == "disconnect":
                raise TransportError("connection lost after the helper started")
            if interrupt == "incomplete_guard":
                return ExecResult(125, "", "", memory_guard={"command_started": True,
                                                            "cleanup_complete": False})
            signal.raise_signal(getattr(signal, interrupt))
            pytest.fail("the controller ignored the interrupt")
        return real_exec(self, command, cwd, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec", interrupted)
    argv = ["bootstrap", "LOCAL_SIM"]
    if mode != "bootstrap":
        outputs = ["--output", "out/"] if mode == "commit" else []
        argv = ["run", "LOCAL_SIM", "--transfer", mode, *outputs, "--cpu", "1",
                "--", *_py(_write("out/x.txt", "ran"))]
    try:
        status, run_id = _launch(env["state"], argv)
        assert status == (cli.EXIT_CANCELLED if interrupt.startswith("SIG") else EXIT_INFRA)
        assert helpers[0].poll() is None
        summary = _summary(env["state"], run_id)
        assert (summary["phase"], summary["completion_state"]) == ("bootstrap", "unknown")
        assert summary["terminal"] and summary["command_started"] is False
        assert f"remrun resolve-unknown {run_id} --confirmed-ended" in summary["guidance"]
        if mode == "safe":
            assert cli.read_unknown_completion_hazard("proj1")["run_id"] == run_id
        else:
            assert run_id in _lease_fences(env)
            (kept,) = _work_dirs(env)
            assert _registry(env)[kept]["run_id"] == run_id
            tree = env["target_state"] / "work" / kept / "tree"
            assert (tree / "uv.lock").read_text() == "lock-v1"
        if mode != "bootstrap":
            client = admission.AdmissionClient.for_config(cli.load_config())
            grant = summary["plan"]["admission"]["request_id"]
            assert client.status(grant)["state"] == "granted"
    finally:
        finish.touch()
        for helper in helpers:
            stdout, _stderr = helper.communicate(timeout=60)

    assert json.loads(stdout)["status"] == "bootstrapped"
    assert seen.read_text() == "lock-v1"
    assert not (env["project"] / "out" / "x.txt").exists()
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert run_id not in _lease_fences(env) and cli.read_unknown_completion_hazard("proj1") is None
    if mode != "bootstrap":
        assert client.status(grant)["state"] == "released"


def test_interrupt_before_command_after_bootstrap_cleans_up(commit_env, monkeypatch):
    log = _bootstrap_project(commit_env)
    publish = cli._publish_completion_fence

    def interrupt_after_setup(**kwargs):
        fence = publish(**kwargs)
        if log.exists():
            raise KeyboardInterrupt
        return fence

    monkeypatch.setattr(cli, "_publish_completion_fence", interrupt_after_setup)
    status, run_id = _commit_run(commit_env, "out/x.txt", "ran")
    assert status == cli.EXIT_CANCELLED and len(_setups(log)) == 1
    assert _summary(commit_env["state"], run_id)["completion_state"] == "cancelled"
    assert not _lease_fences(commit_env) and not _work_dirs(commit_env)


def test_lock_inputs_must_be_in_the_commit_ready_or_not(commit_env):
    """A commit run runs HEAD. A lock input that is not in HEAD would be missing from
    its tree, so the run is refused before any target whether or not setup would run;
    passing the file with --input brings it along."""
    env = commit_env
    log = _bootstrap_project(env)
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK  # ready for lock-v1
    _git(env["project"], "rm", "-q", "--cached", "uv.lock")
    _git(env["project"], "commit", "-qm", "untrack the lock")
    assert (env["project"] / "uv.lock").read_text(encoding="utf-8") == "lock-v1"

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert (status, run_id) == (EXIT_CONFLICT, None)
    assert _work_dirs(env) == set() and len(_setups(log)) == 1
    status, _run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--input", "uv.lock",
        "--", *_py(_write("out/x.txt", "with input")),
    ])
    assert status == EXIT_OK
    assert (env["project"] / "out" / "x.txt").read_text(encoding="utf-8") == "with input"


def test_seeded_lock_input_bytes_are_verified(commit_env, capsys):
    """git's checkout can change bytes (here a line-ending rule), so a ready
    environment is used only when the seeded lock input is the fingerprinted one."""
    env = commit_env
    _bootstrap_project(env)
    (env["project"] / ".gitattributes").write_text("uv.lock text eol=crlf\n", encoding="utf-8")
    (env["project"] / "uv.lock").write_text("lock-v1\n", encoding="utf-8")
    _git(env["project"], "add", ".gitattributes", "uv.lock")
    _git(env["project"], "commit", "-qm", "crlf on checkout")
    assert main(["run", "LOCAL_SIM", "--", *_py("pass")]) == EXIT_OK  # ready, from LF bytes
    capsys.readouterr()

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert status == EXIT_CONFLICT
    assert "state=lock-input-changed-by-checkout" in capsys.readouterr().err
    assert not (env["project"] / "out" / "x.txt").exists()
    assert _work_dirs(env) == set()


def test_untransferred_refusal_names_a_checkout_that_is_behind(commit_env, capsys):
    """After `remrun bootstrap` from a newer HEAD the environment is ready, but the
    target's checkout still has the old lock input. That needs syncing, which setup
    cannot do, so the refusal says so instead of asking for setup again."""
    env = commit_env
    _bootstrap_project(env)
    assert main(["run", "LOCAL_SIM", "--", *_py("pass")]) == EXIT_OK  # checkout at v1
    (env["project"] / "uv.lock").write_text("lock-v2", encoding="utf-8")
    _git(env["project"], "commit", "-qam", "lock v2")
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK
    capsys.readouterr()

    assert main(["run", "LOCAL_SIM", "--transfer", "none", "--", *_py("pass")]) == EXIT_CONFLICT

    err = capsys.readouterr().err
    assert "state=target-checkout-behind" in err and "remrun bootstrap" in err
    assert "run `remrun bootstrap LOCAL_SIM` first" not in err
    assert main(["run", "LOCAL_SIM", "--", *_py("pass")]) == EXIT_OK  # syncs the checkout
    assert main(["run", "LOCAL_SIM", "--transfer", "none", "--", *_py("pass")]) == EXIT_OK


def test_placeholders_in_configured_paths_are_never_expanded_again(commit_env):
    """A configured path may contain spaces or text that looks like a placeholder; only
    placeholders written in the declaration are expanded, once."""
    env = commit_env
    venvs = env["project"].parents[1] / "venv root {project_root} x"
    log = _bootstrap_project(env, venv_root=venvs)

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert status == EXIT_OK, _summary(env["state"], run_id).get("error")
    assert len(_setups(log)) == 1
    assert list(venvs.glob("proj1-*/bin/python"))


def test_a_pinned_environment_is_never_set_up_again_for_new_lock_inputs(commit_env):
    """A pinned path (`venv_name`) is one folder that runs may be using. New lock
    inputs refuse, before anything is written to the target, rather than rebuild it."""
    env = commit_env
    log = _bootstrap_project(env, extra="")
    config = env["project"] / "do" / "remrun" / "remrun.toml"
    config.write_text(config.read_text(encoding="utf-8").replace(
        'venv_layout = "external"\n', 'venv_layout = "external"\nvenv_name = "pinned"\n'
    ), encoding="utf-8")
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK
    (env["project"] / "uv.lock").write_text("lock-v2", encoding="utf-8")
    _git(env["project"], "commit", "-qam", "lock v2")

    status, run_id = _commit_run(env, "out/x.txt", "x")

    assert status == EXIT_INTERNAL
    assert f"remove {env['venvs'] / 'pinned'}" in _summary(env["state"], run_id)["error"]
    assert len(_setups(log)) == 1 and _work_dirs(env) == set()


def test_an_environment_named_before_per_setup_folders_is_still_used(commit_env):
    """`<project>` from before per-setup folders keeps the one setup it holds, so an
    upgrade does not rebuild an environment that is already ready."""
    env = commit_env
    log = _bootstrap_project(env)
    config = env["project"] / "do" / "remrun" / "remrun.toml"
    declared = config.read_text(encoding="utf-8")
    config.write_text(declared.replace(
        'venv_layout = "external"\n', 'venv_layout = "external"\nvenv_name = "proj1"\n'
    ), encoding="utf-8")
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK  # sets up `proj1` itself
    config.write_text(declared, encoding="utf-8")

    assert _commit_run(env, "out/x.txt", "x")[0] == EXIT_OK
    # Also after an upgrade replaced the target's helper, when only setup can look.
    (helper,) = (env["target_state"] / "bootstrap").glob("remrun_bootstrap_v1.py")
    helper.write_text(helper.read_text(encoding="utf-8") + "\n# older\n", encoding="utf-8")
    assert _commit_run(env, "out/y.txt", "y")[0] == EXIT_OK

    assert len(_setups(log)) == 1
    assert not list(env["venvs"].glob("proj1-*"))


@pytest.mark.skipif(os.name != "posix", reason="the local memory-admission helper is POSIX")
@pytest.mark.parametrize("operation", ["commit run", "bootstrap only"])
def test_bootstrap_legacy_env_preserves_memory_reservation(commit_env, operation):
    """After an upgrade refreshes the target's helper, setup finds the environment from
    before per-setup folders already ready and never runs. The memory-guard slot reserved
    for setup is then still unconsumed: it must serve the command or be released, never be
    dropped. On a one-slot target a dropped reservation refuses every guarded run until
    it expires, so an immediate second invocation proves nothing was left behind."""
    from remrun import _posix_telemetry as telemetry

    env = commit_env
    _bootstrap_project(env)
    config = env["project"] / "do" / "remrun" / "remrun.toml"
    declared = config.read_text(encoding="utf-8")
    config.write_text(declared.replace(
        'venv_layout = "external"\n', 'venv_layout = "external"\nvenv_name = "proj1"\n'
    ), encoding="utf-8")
    assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK  # sets up `proj1` itself
    config.write_text(declared, encoding="utf-8")
    total_bytes, _available = telemetry._host_memory()
    devices = env["defaults"].parent / "devices.toml"
    devices.write_text(
        devices.read_text(encoding="utf-8")
        + "\n[git_sync]\nremote_memory_limit_mib = 256\n"
        + "\n[devices.LOCAL_SIM.memory_guard]\nschema = 3\n"
        + f"command_limit_fraction = {(512.25 * 1024**2) / total_bytes!r}\n"
        + f"host_reserve_fraction = {(15.75 * 1024**2) / total_bytes!r}\n",
        encoding="utf-8",
    )
    (helper,) = (env["target_state"] / "bootstrap").glob("remrun_bootstrap_v1.py")
    helper.write_text(helper.read_text(encoding="utf-8") + "\n# older\n", encoding="utf-8")

    for name in ("a", "b"):
        if operation == "commit run":
            assert _commit_run(env, f"out/{name}.txt", name)[0] == EXIT_OK
            assert (env["project"] / "out" / f"{name}.txt").read_text() == name
        else:
            assert main(["bootstrap", "LOCAL_SIM"]) == EXIT_OK


# --- the target's --input cache ---------------------------------------------------------

_SEED = bytes(range(256)) * 4096  # 1 MiB, standing in for a large batch seed
_HASH_SEED = (
    "import hashlib,pathlib; pathlib.Path('out/seed.sha').write_text("
    "hashlib.sha256(pathlib.Path('data/seed.tar').read_bytes()).hexdigest())"
)


def _seed_file(env: dict, data: bytes = _SEED) -> tuple[Path, str]:
    """``data/seed.tar`` in the project; its cache entry's path on the target, and digest."""
    path = env["project"] / "data" / "seed.tar"
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    return env["target_state"] / "work" / "inputs" / digest, digest


def _seed_run(code: str) -> list[str]:
    return ["run", "LOCAL_SIM", "--json", "--transfer", "commit", "--output", "out/",
            "--input", "data/seed.tar", "--", *_py(code)]


def _uploads(monkeypatch) -> list[int]:
    """The size of every streamed --input upload, as the transport reads it."""
    sent: list[int] = []
    real = LocalSimTransport.materialize_input

    def counted(self, source, remote_path, **kwargs):  # noqa: ANN001, ANN003
        data = source.read()
        sent.append(len(data))
        return real(self, io.BytesIO(data), remote_path, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "materialize_input", counted)
    return sent


def test_a_second_run_with_the_same_input_sends_no_input_bytes(
    commit_env, monkeypatch, capsys
):
    """A batch seed is the same bytes on every rerun. The target keeps one verified copy
    per content under its state root, so only the first run sends it and the next
    copies it from there. The disk check counts the cached copy only while the target
    has none."""
    env = commit_env
    entry, digest = _seed_file(env)
    sent = _uploads(monkeypatch)
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK  # the git cache holds HEAD from now on
    needed, hits = [], []
    for _ in range(2):
        capsys.readouterr()
        assert main(_seed_run(_HASH_SEED)) == EXIT_OK
        assert (env["project"] / "out" / "seed.sha").read_text() == digest
        events = _events(capsys)
        (disk,) = [e for e in events if e["event"] == "work_disk"]
        assert disk["bundle"] == "cached"
        needed.append(disk["needed_bytes"])
        hits.append([e["path"] for e in events if e["event"] == "input_cache_hit"])
    assert sent == [len(_SEED)]
    assert hits == [[], ["data/seed.tar"]]
    assert needed[0] - needed[1] == len(_SEED)
    assert hashlib.sha256(entry.read_bytes()).hexdigest() == digest


def test_a_run_that_rewrites_its_input_leaves_the_cached_copy_intact(commit_env, monkeypatch):
    """The run gets its own copy, never a link to the cached one: a command that makes
    its input writable and rewrites it in place changes only its own tree, and the next
    run still receives the original bytes from the cache."""
    env = commit_env
    entry, digest = _seed_file(env)
    sent = _uploads(monkeypatch)
    rewrite = (
        "import os,pathlib; p=pathlib.Path('data/seed.tar'); os.chmod(p,0o644); "
        "f=open(p,'r+b'); f.write(b'the run wrote here'); f.close()"
    )
    status, run_id = _launch(env["state"], _seed_run(rewrite))
    assert status == EXIT_CONFLICT  # a write outside --output keeps the tree
    tree = Path(_summary(env["state"], run_id)["work"]["tree"])
    assert (tree / "data" / "seed.tar").read_bytes().startswith(b"the run wrote here")
    assert hashlib.sha256(entry.read_bytes()).hexdigest() == digest
    assert entry.stat().st_nlink == 1
    assert main(_seed_run(_HASH_SEED)) == EXIT_OK
    assert (env["project"] / "out" / "seed.sha").read_text() == digest
    assert sent == [len(_SEED)]


@pytest.mark.parametrize("damage", ["flipped", "truncated"])
def test_a_corrupted_cache_entry_is_discarded_and_the_input_sent_again(
    commit_env, monkeypatch, capsys, damage
):
    """A cached copy whose bytes no longer match its name is never handed to a run, even
    when its size and modification time look untouched: the copy into the tree hashes
    what it reads, the entry is discarded and the input is sent again."""
    env = commit_env
    entry, digest = _seed_file(env)
    sent = _uploads(monkeypatch)
    assert main(_seed_run(_HASH_SEED)) == EXIT_OK
    info = entry.stat()
    data = bytearray(entry.read_bytes())
    if damage == "flipped":
        data[len(data) // 2] ^= 0xFF
    else:
        del data[-1]
    entry.write_bytes(bytes(data))
    os.utime(entry, ns=(info.st_atime_ns, info.st_mtime_ns))
    capsys.readouterr()
    assert main(_seed_run(_HASH_SEED)) == EXIT_OK
    assert (env["project"] / "out" / "seed.sha").read_text() == digest
    assert sent == [len(_SEED)] * 2
    assert [e["reason"] for e in _events(capsys) if e["event"] == "input_cache_miss"] \
        == ["corrupt"]
    assert hashlib.sha256(entry.read_bytes()).hexdigest() == digest


def _cache_entries(root: Path) -> list[str]:
    return sorted(p.name for p in (root / "work" / "inputs").iterdir()
                  if not p.name.startswith("."))


def _mark_runs(runner, root: Path, *work_ids: str) -> None:
    for index, work_id in enumerate(work_ids):
        assert runner.work_tree({"action": "mark", "state_root": str(root),
                                 "work_id": work_id, "owner": f"o{index}"}) \
            == {"status": "marked"}


def _use(runner, root: Path, work_id: str, owner: str, *, staged: bool = False) -> dict:
    return runner.input_cache({
        "action": "use", "state_root": str(root), "work_id": work_id, "owner": owner,
        "sha256": hashlib.sha256(_SEED).hexdigest(), "bytes": len(_SEED),
        "path": "data/seed.tar", "staged": staged,
    })


def _prune(runner, root: Path) -> dict:
    return runner.input_cache({"action": "prune", "state_root": str(root),
                               "max_age_seconds": 3600, "keep": [], "removing": []})


def _unused_old_entry(runner, root: Path) -> Path:
    """The seed, published by run ``0123456789`` long ago; no tree names it now."""
    (root / "work" / "0123456789" / runner.INPUT_STAGED).write_bytes(_SEED)
    assert _use(runner, root, "0123456789", "o0", staged=True)["status"] == "materialized"
    (root / "work" / "0123456789" / "input-digests").unlink()
    entry = root / "work" / "inputs" / hashlib.sha256(_SEED).hexdigest()
    os.utime(entry, (946684800, 946684800))
    return entry


@pytest.mark.parametrize("platform", ["posix", "windows"])
def test_two_runs_publishing_one_input_at_once_leave_one_valid_entry(
    tmp_path, monkeypatch, platform
):
    """Two runs on one target that both missed the cache send the same input and reach
    the cache at the same moment. Each upload is verified in its own run's directory and
    published under the digest's lock, so the entry is always one whole, verified file
    and each run copies a whole one. The Windows case is simulated: the runner takes its
    by-path checks."""
    from remrun.remote import runner

    if platform == "windows":
        monkeypatch.setattr(runner, "_PINNED", False)
    root = tmp_path / "st"
    runs = ("0123456789", "abcdef0123")
    _mark_runs(runner, root, *runs)
    for work_id in runs:
        (root / "work" / work_id / runner.INPUT_STAGED).write_bytes(_SEED)
    together, real_lock = threading.Barrier(len(runs)), runner._digest_lock

    def lock_together(*args, **kwargs):  # noqa: ANN002, ANN003
        together.wait(timeout=30)
        return real_lock(*args, **kwargs)

    monkeypatch.setattr(runner, "_digest_lock", lock_together)
    answers: dict[str, dict] = {}
    threads = [
        threading.Thread(target=lambda w=work_id, o=f"o{index}": answers.update(
            {w: _use(runner, root, w, o, staged=True)}))
        for index, work_id in enumerate(runs)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert [answers.get(work_id, {}).get("status") for work_id in runs] \
        == ["materialized"] * 2
    digest = hashlib.sha256(_SEED).hexdigest()
    assert _cache_entries(root) == [digest]
    assert hashlib.sha256((root / "work" / "inputs" / digest).read_bytes()).hexdigest() \
        == digest
    for work_id in runs:
        assert os.listdir(root / "work" / work_id / "tree" / "data") == ["seed.tar"]
        assert (root / "work" / work_id / "tree" / "data" / "seed.tar").read_bytes() == _SEED
        assert not (root / "work" / work_id / runner.INPUT_STAGED).exists()


def test_a_windows_target_opens_cached_inputs_in_binary_mode(tmp_path, monkeypatch):
    """Simulated Windows target: there `os.open` defaults to text mode, which rewrites
    line ends and stops reading at Ctrl-Z, so every cached input would hash wrong and be
    discarded as corrupt. The runner asks for binary mode wherever the platform has it;
    here a stand-in flag shows which opens ask for it."""
    from remrun.remote import runner

    binary = 1 << 30
    monkeypatch.setattr(runner, "_PINNED", False)
    monkeypatch.setattr(runner.os, "O_BINARY", binary, raising=False)
    real_open = os.open
    opened: list[tuple[str, bool]] = []

    def open_(path, flags, mode=0o777, *, dir_fd=None):  # noqa: ANN001
        opened.append((os.path.basename(path), bool(flags & binary)))
        return real_open(path, flags & ~binary, mode, dir_fd=dir_fd)

    root = tmp_path / "st"
    data = b"line\r\nend\x1a" + _SEED
    digest = hashlib.sha256(data).hexdigest()
    assert runner.work_tree({"action": "mark", "state_root": str(root),
                             "work_id": "0123456789", "owner": "o1"}) == {"status": "marked"}
    (root / "work" / "0123456789" / runner.INPUT_STAGED).write_bytes(data)
    monkeypatch.setattr(runner.os, "open", open_)
    assert runner.input_cache({
        "action": "use", "state_root": str(root), "work_id": "0123456789", "owner": "o1",
        "sha256": digest, "bytes": len(data), "path": "data/seed.tar", "staged": True,
    })["status"] == "materialized"
    assert {name: wanted for name, wanted in opened if name in {digest, "input-digests"}} \
        == {digest: True, "input-digests": True}


@pytest.mark.parametrize("taken_by", ["a refresh", "a new upload"])
def test_a_prune_never_removes_an_input_another_run_takes_as_it_decides(
    tmp_path, monkeypatch, taken_by
):
    """A prune judges an unused entry no tree names due, but another run may take it
    just then: name it from its tree and refresh it, or publish its own upload over it.
    A seam starts that run at the moment the prune removes the entry. Use and prune hold
    the digest's lock, so the run waits, then finds the entry gone (and sends it) or
    publishes its upload after the removal: it never holds an entry the prune deletes."""
    from remrun.remote import runner

    root = tmp_path / "st"
    _mark_runs(runner, root, "0123456789", "abcdef0123")
    entry = _unused_old_entry(runner, root)
    staged = taken_by == "a new upload"
    if staged:
        (root / "work" / "abcdef0123" / runner.INPUT_STAGED).write_bytes(_SEED)
    answers: dict[str, dict] = {}
    other = threading.Thread(target=lambda: answers.update(
        use=_use(runner, root, "abcdef0123", "o1", staged=staged)))
    real_unlink = os.unlink

    def unlink(path, *, dir_fd=None):  # noqa: ANN001
        if os.path.basename(path) == entry.name and not other.ident:
            other.start()  # the other run goes now, while the prune removes the entry
            other.join(timeout=0.5)
        return real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(runner.os, "unlink", unlink)
    assert [item["sha256"] for item in _prune(runner, root)["removed"]] == [entry.name]
    other.join(timeout=30)
    monkeypatch.undo()
    answer = answers["use"]
    assert answer["status"] == ("materialized" if staged else "missing")
    if answer["status"] == "materialized":  # the entry it published is still there
        assert hashlib.sha256(entry.read_bytes()).hexdigest() == entry.name


def test_an_input_pruned_after_the_launch_counted_it_is_sent_only_within_the_floor(
    commit_env, monkeypatch, capsys
):
    """A launch budgets a cached input once, for the run's copy. Another controller may
    prune that entry before it is placed, and sending it again needs room for a second
    copy. The disk is measured again before that upload, so a target with room for only
    one copy is refused, and its tree removed, instead of filled past the floor."""
    env = commit_env
    entry, _digest = _seed_file(env)
    sent = _uploads(monkeypatch)
    assert main(_seed_run(_HASH_SEED)) == EXIT_OK
    env["defaults"].write_text(env["defaults"].read_text().replace(
        "work_min_free_fraction = 0.0", "work_min_free_fraction = 0.5"
    ))
    total, real_probe = 10**12, LocalSimTransport.work_probe

    def probe(self, path, caches=None):  # noqa: ANN001
        answer = real_probe(self, path, caches)
        if entry.exists():
            entry.unlink()  # another controller's prune, after this launch's inventory
        # Room above the floor for one copy of the input, not for two.
        return {**answer, "total_bytes": total, "free_bytes": total // 2 + len(_SEED) * 3 // 2}

    monkeypatch.setattr(LocalSimTransport, "work_probe", probe)
    capsys.readouterr()
    assert main(_seed_run(_HASH_SEED)) == EXIT_CONFLICT
    assert "disk-floor" in capsys.readouterr().err
    assert sent == [len(_SEED)]  # the first run's upload only
    assert _work_dirs(env) == set()


@pytest.mark.parametrize("held", ["throughout", "for two tries"])
def test_a_corrupt_entry_held_open_on_windows_never_stops_the_run(
    tmp_path, monkeypatch, held
):
    """Simulated Windows target: another process holds a corrupt cached copy open, so it
    can be neither deleted nor replaced. The run sends its input, and its upload replaces
    the corrupt copy once the holder lets go within the retries; if it never does, the
    run copies its own upload and the stuck entry is reported."""
    from remrun.remote import runner

    monkeypatch.setattr(runner, "_PINNED", False)
    monkeypatch.setattr(runner, "_REPLACE_RETRY_DELAYS", (0, 0, 0), raising=False)
    root = tmp_path / "st"
    _mark_runs(runner, root, "0123456789")
    entry = root / "work" / "inputs" / hashlib.sha256(_SEED).hexdigest()
    entry.parent.mkdir(parents=True)
    corrupt = bytes(len(_SEED))
    entry.write_bytes(corrupt)
    busy = {"tries": 10**6 if held == "throughout" else 2}
    real = {name: getattr(os, name) for name in ("unlink", "replace", "rename")}

    def in_use(path: str) -> PermissionError:
        return PermissionError(13, "The process cannot access the file because it is "
                                   "being used by another process", path)

    def unlink(path, *, dir_fd=None):  # noqa: ANN001
        if path == str(entry) and busy["tries"] > 0:
            raise in_use(path)
        return real["unlink"](path, dir_fd=dir_fd)

    def replace(src, dst, *, src_dir_fd=None, dst_dir_fd=None):  # noqa: ANN001
        if dst == str(entry) and busy["tries"] > 0:
            busy["tries"] -= 1
            raise in_use(dst)
        return real["replace"](src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

    def rename(src, dst, *, src_dir_fd=None, dst_dir_fd=None):  # noqa: ANN001
        if os.path.lexists(dst):  # MoveFileEx without MOVEFILE_REPLACE_EXISTING
            raise FileExistsError(17, "Cannot create a file when that file already exists",
                                  dst)
        return real["rename"](src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

    for name, fake in (("unlink", unlink), ("replace", replace), ("rename", rename)):
        monkeypatch.setattr(runner.os, name, fake)
    first = _use(runner, root, "0123456789", "o0")
    assert first["status"] == "corrupt" and "being used" in first["stuck"]
    (root / "work" / "0123456789" / runner.INPUT_STAGED).write_bytes(_SEED)
    second = _use(runner, root, "0123456789", "o0", staged=True)
    assert second["status"] == "materialized"
    assert (root / "work" / "0123456789" / "tree" / "data" / "seed.tar").read_bytes() == _SEED
    if held == "throughout":
        assert "being used" in second["stuck"] and entry.read_bytes() == corrupt
    else:
        assert "stuck" not in second and entry.read_bytes() == _SEED


@_posix_links
def test_a_link_never_enters_the_input_cache_and_one_found_there_is_cleared(tmp_path):
    """An upload that became a link after it was checked must not be published: the
    cache would hold a link that every later run refuses and no prune removes. A link
    found in the cache is removed itself, by a run and by a prune, never what it names."""
    from remrun.remote import runner

    root = tmp_path / "st"
    _mark_runs(runner, root, "0123456789")
    outside = tmp_path / "outside.bin"
    outside.write_bytes(_SEED)
    (root / "work" / "0123456789" / runner.INPUT_STAGED).symlink_to(outside)
    entry = root / "work" / "inputs" / hashlib.sha256(_SEED).hexdigest()
    assert _use(runner, root, "0123456789", "o0", staged=True)["status"] == "refused"
    assert not os.path.lexists(entry)

    entry.symlink_to(outside)
    assert _use(runner, root, "0123456789", "o0")["status"] == "corrupt"
    assert not os.path.lexists(entry) and outside.read_bytes() == _SEED
    entry.symlink_to(outside)
    assert [item["sha256"] for item in _prune(runner, root)["removed"]] == [entry.name]
    assert not os.path.lexists(entry) and outside.read_bytes() == _SEED


@_posix_links
@pytest.mark.parametrize("checks", ["by path", "through handles"])
def test_a_prune_never_follows_a_cache_swapped_for_a_link(tmp_path, monkeypatch, checks):
    """`work/inputs` replaced by a link (a junction on Windows) as a due entry is looked
    at would carry its removal outside the cache. Through directory handles (POSIX) the
    swap changes nothing. By path (Windows, simulated here) the cache is checked again
    immediately before the removal, which is refused."""
    from remrun.remote import runner

    if checks == "by path":
        monkeypatch.setattr(runner, "_PINNED", False)
    root = tmp_path / "st"
    _mark_runs(runner, root, "0123456789")
    entry = _unused_old_entry(runner, root)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / entry.name).write_bytes(b"precious")
    os.utime(outside / entry.name, (946684800, 946684800))
    real_stat, swapped = os.stat, []

    def stat_then_swap(path, *, dir_fd=None, follow_symlinks=True):  # noqa: ANN001
        # The entry's last look before its removal (not its lock file's).
        if os.path.basename(path) == entry.name and ".locks" not in path and not swapped:
            swapped.append(path)
            entry.parent.rename(entry.parent.with_name("inputs-moved"))
            entry.parent.symlink_to(outside, target_is_directory=True)
        return real_stat(path, dir_fd=dir_fd, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(runner.os, "stat", stat_then_swap)
    answer = _prune(runner, root)
    monkeypatch.undo()
    assert swapped and (outside / entry.name).read_bytes() == b"precious"
    moved = entry.parent.with_name("inputs-moved") / entry.name
    if checks == "by path":
        assert [item["sha256"] for item in answer["failed"]] == [entry.name]
        assert "link" in answer["failed"][0]["reason"] and moved.exists()
    else:
        assert [item["sha256"] for item in answer["removed"]] == [entry.name]
        assert not moved.exists()


def _hold_lock(path: Path, seconds: float) -> subprocess.Popen:
    """Another process holding ``path``'s lock for ``seconds``, as a stuck run would."""
    holder = subprocess.Popen(
        [sys.executable, "-c",
         "import fcntl,os,sys,time\n"
         "fd=os.open(sys.argv[1],os.O_RDWR|os.O_CREAT,0o600)\n"
         "fcntl.flock(fd,fcntl.LOCK_EX)\n"
         "print('held',flush=True)\n"
         "time.sleep(float(sys.argv[2]))\n", str(path), str(seconds)],
        stdout=subprocess.PIPE, text=True,
    )
    assert holder.stdout.readline().strip() == "held"
    return holder


@pytest.mark.skipif(os.name == "nt", reason="the holder takes a POSIX flock")
def test_a_run_never_waits_on_a_stuck_holder_of_its_cached_input(
    commit_env, monkeypatch, capsys
):
    """A process that holds a cached input's lock and never lets go (a stuck target
    process) must not block every later run of that input. Past the bound, here cut to
    one second in the runner program the target receives, the run leaves the cache alone,
    sends its own copy straight into its tree, and reports the bypass."""
    import remrun.transport as transport_module

    env = commit_env
    entry, digest = _seed_file(env)
    sent = _uploads(monkeypatch)
    assert main(_seed_run(_HASH_SEED)) == EXIT_OK
    shortened = re.sub(rb"\n_INPUT_LOCK_WAIT_SECONDS = [0-9]+\n",
                       b"\n_INPUT_LOCK_WAIT_SECONDS = 1\n", transport_module._runner_source())
    monkeypatch.setattr(transport_module, "_RUNNER_SOURCE", shortened.decode("utf-8"))
    holder = _hold_lock(entry.parent / ".locks" / digest, 20)
    try:
        capsys.readouterr()
        started = time.monotonic()
        assert main(_seed_run(_HASH_SEED)) == EXIT_OK
        assert time.monotonic() - started < 15  # long before the holder lets go
        assert holder.poll() is None
    finally:
        holder.kill()
        holder.wait()
    assert (env["project"] / "out" / "seed.sha").read_text() == digest
    (bypassed,) = [e for e in _events(capsys) if e["event"] == "input_cache_bypassed"]
    assert bypassed["sha256"] == digest and "1 s" in bypassed["reason"]
    assert sent == [len(_SEED)] * 2
    assert hashlib.sha256(entry.read_bytes()).hexdigest() == digest  # the cache untouched


@pytest.mark.skipif(os.name == "nt", reason="the holder takes a POSIX flock")
def test_a_sent_upload_is_copied_into_the_tree_when_the_cache_stays_busy(
    tmp_path, monkeypatch
):
    """The lock can stay held after the run has already sent its input; then the runner
    copies that upload into the tree itself, checked as it is read, and publishes
    nothing. Asked before sending, it answers busy so the controller sends the input."""
    from remrun.remote import runner

    monkeypatch.setattr(runner, "_INPUT_LOCK_WAIT_SECONDS", 0.3, raising=False)
    root = tmp_path / "st"
    _mark_runs(runner, root, "0123456789")
    locks = root / "work" / "inputs" / ".locks"
    locks.mkdir(parents=True)
    holder = _hold_lock(locks / hashlib.sha256(_SEED).hexdigest(), 5)
    try:
        busy = _use(runner, root, "0123456789", "o0")
        (root / "work" / "0123456789" / runner.INPUT_STAGED).write_bytes(_SEED)
        placed = _use(runner, root, "0123456789", "o0", staged=True)
        assert holder.poll() is None
    finally:
        holder.kill()
        holder.wait()
    assert busy["status"] == "busy" and "0.3 s" in busy["reason"]
    assert placed["status"] == "materialized" and "0.3 s" in placed["bypassed"]
    assert (root / "work" / "0123456789" / "tree" / "data" / "seed.tar").read_bytes() == _SEED
    assert _cache_entries(root) == []

# --- leases ------------------------------------------------------------------------------


def _detached_commit_transport(monkeypatch):
    """A durable target whose launched commands have already written their files and
    keep running until the test finishes them."""

    class _Target(_ConcurrentDurableTransport):
        def launch_durable(self, command, cwd, *, run_id, observation, **kwargs):  # noqa: ANN001, ANN003
            LocalSimTransport.exec(self, command, cwd)
            return super().launch_durable(
                command, cwd, run_id=run_id, observation=observation, **kwargs
            )

        def cancel_observed(self, observation, *, cwd, timeout=30.0):  # noqa: ANN001
            outcome = super().cancel_observed(observation, cwd=cwd, timeout=timeout)
            if outcome[0]:  # the supervisor records the stopped command's exit
                self.runs[str(self.status["run_id"])].update(self.status)
            return outcome

    transports: dict[str, _Target] = {}
    monkeypatch.setattr(
        cli, "make_transport",
        lambda device: transports.setdefault(device.name, _Target(device)),
    )
    monkeypatch.setattr(cli, "DURABLE_STATUS_RETRY_SECONDS", 0.0)
    monkeypatch.setattr(cli, "DURABLE_CANCEL_SETTLE_SECONDS", 5.0)
    return transports


def test_overlapping_outputs_are_refused_and_disjoint_runs_share_a_project(
    commit_env, monkeypatch
):
    """Two long jobs of one project may run at once when their outputs are disjoint.
    An overlap would make two jobs race to return one path, and it holds on every
    target, so it refuses before any target is touched."""
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    first_code, first = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/a.txt", "a")),
    ])
    assert first_code == EXIT_INFRA  # detached while the job runs
    assert _lease_fences(env) == {first: ["out/"]}
    seeded = _work_dirs(env)

    overlap_code, overlap = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/sub/b.txt",
        "--", *_py("print(1)"),
    ])
    assert (overlap_code, overlap) == (EXIT_CONFLICT, None)
    assert _work_dirs(env) == seeded and transports["TEST"].launch_calls == 1

    second_code, second = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "other/", "--",
        *_py(_write("other/b.txt", "b")),
    ])
    assert second_code == EXIT_INFRA
    assert _lease_fences(env) == {first: ["out/"], second: ["other/"]}
    assert transports["TEST"].launch_calls == 2
    assert not list((env["state"] / "locks").glob("project/*/whole.lock"))


def test_lease_taken_at_dispatch_refuses_a_run_that_raced_past_the_early_check(
    commit_env, monkeypatch, capsys
):
    """The early check is advisory; the lease is taken under the lock table's guard at
    dispatch. A run that lost that race never starts and its seeded tree is removed."""
    env = commit_env
    real_seed = cli.seed_commit_tree

    def seed_then_lose_race(**kwargs):  # noqa: ANN003
        real_seed(**kwargs)
        write_unknown_completion_hazard(
            "proj1", "LOCAL_SIM", "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa",
            per_run=True, outputs=["out/x/"],
        )

    monkeypatch.setattr(cli, "seed_commit_tree", seed_then_lose_race)
    marker = env["project"].parent / "ran.txt"
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write(str(marker), "ran")),
    ])
    assert status == EXIT_CONFLICT
    assert not marker.exists()
    assert _work_dirs(env) == set() and _registry(env) == {}
    assert "output-leased" in capsys.readouterr().err


def test_a_lease_differing_only_in_case_or_unicode_form_still_overlaps(commit_env, capsys):
    """APFS and NTFS (the usual controller filesystems) ignore case and Unicode
    normalization, so `OUT/` and `out/`, or a composed and a decomposed `é`, are one
    directory there. Two leases on it would let two runs return the same files."""
    env = commit_env
    for held, mine in (("OUT/", "out/"), ("caf\u00e9/", "cafe\u0301/")):
        write_unknown_completion_hazard(
            "proj1", "LOCAL_SIM", "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa",
            per_run=True, outputs=[held],
        )
        status, run_id = _launch(env["state"], [
            "run", "LOCAL_SIM", "--transfer", "commit", "--output", mine, "--",
            *_py("print(1)"),
        ])
        assert (status, run_id) == (EXIT_CONFLICT, None)
        assert "output-leased" in capsys.readouterr().err
        assert not (env["target_state"] / "work").exists()
        clear_unknown_completion_hazard(
            "proj1", "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa", per_run=True
        )


def test_a_slash_less_lease_overlaps_an_output_inside_it(commit_env, monkeypatch):
    """Two runs whose outputs are `out` and `out/sub` may both return `out/sub/...`,
    since `out` may come back as a folder; the second is refused before any target."""
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    first_code, first = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out", "--",
        *_py(_write("out/a.txt", "a")),
    ])
    assert first_code == EXIT_INFRA  # detached while the job runs
    assert _lease_fences(env) == {first: ["out"]}
    seeded = _work_dirs(env)
    overlap_code, overlap = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/sub", "--",
        *_py("print(1)"),
    ])
    assert (overlap_code, overlap) == (EXIT_CONFLICT, None)
    assert _work_dirs(env) == seeded and transports["TEST"].launch_calls == 1


def test_an_older_slash_less_lease_blocks_an_output_inside_it(commit_env, capsys):
    """A lease stored as `out` by a run launched before slash-less outputs covered
    folders still holds `out/inner`: that run may yet return a folder there."""
    env = commit_env
    write_unknown_completion_hazard(
        "proj1", "LOCAL_SIM", "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa",
        per_run=True, outputs=["out"],
    )
    status, run_id = _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/inner", "--",
        *_py("print(1)"),
    ])
    assert (status, run_id) == (EXIT_CONFLICT, None)
    assert "output-leased" in capsys.readouterr().err
    assert not (env["target_state"] / "work").exists()


def test_an_ordinary_run_is_not_blocked_by_a_commit_lease(commit_env):
    """A commit run works in a private tree, not the target's checkout, so a reconciling
    run on the same target may proceed; same-path collisions on the controller are
    settled under the local tree's write lock (test_reconcile's concurrent-writer tests)."""
    env = commit_env
    write_unknown_completion_hazard(
        "proj1", "LOCAL_SIM", "20260101T000000Z-LOCAL_SIM-proj1-aaaaaa",
        per_run=True, outputs=["out/"],
    )
    assert main(["run", "LOCAL_SIM", "--", *_py(_write("other.txt", "x"))]) == EXIT_OK
    assert (env["project"] / "other.txt").read_text() == "x"


# --- durable runs ------------------------------------------------------------------------


def test_durable_commit_run_resumes_finalizes_once_and_learns_its_cost(
    commit_env, monkeypatch
):
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    command = _py(_write("out/r.txt", "durable"))
    status, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--label", "nightly", "--transfer", "commit",
        "--output", "out/", "--", *command,
    ])
    assert status == EXIT_INFRA
    fake = transports["TEST"]
    assert fake.observations[-1].project == "proj1"
    assert not (env["project"] / "out" / "r.txt").exists()
    fake.unreachable = False
    fake.finish(run_id)

    assert main(["resume", run_id]) == EXIT_OK
    assert (env["project"] / "out" / "r.txt").read_text() == "durable"
    summary = _summary(env["state"], run_id)
    assert (summary["completion_state"], summary["work"]["state"]) == ("complete", "removed")
    assert summary["plan"]["outputs"] == ["out/"] and summary["plan"]["label"] == "nightly"
    assert _lease_fences(env) == {} and _work_dirs(env) == set()
    assert load_profiles(env["state"])["proj1"][command_key(command)]["TEST"]["exec_s"] == 12.5

    (env["project"] / "out" / "r.txt").write_text("edited after", encoding="utf-8")
    assert main(["resume", run_id]) == EXIT_OK  # already finalized: nothing pulled again
    assert (env["project"] / "out" / "r.txt").read_text() == "edited after"


def _as_launched_before_output_scopes(env: dict, run_id: str, dropped: tuple = ()) -> None:
    """Rewrite a durable run's saved state as an older controller left it: no saved
    output scope, and no launch-manifest entry that only the folder scope added."""
    def strip(node) -> bool:  # noqa: ANN001
        if isinstance(node, dict):
            found = node.pop("output_scope", None) is not None
            return any([strip(value) for value in node.values()]) or found
        return isinstance(node, list) and any([strip(value) for value in node])

    for path in env["state"].rglob("*.json"):
        data = json.loads(path.read_text(encoding="utf-8"))
        if strip(data):
            path.write_text(json.dumps(data), encoding="utf-8")
    manifest = env["state"] / "runs" / run_id / "pre_remote_manifest.json"
    data = json.loads(manifest.read_text(encoding="utf-8"))
    data["files"] = [entry for entry in data["files"] if entry["path"] not in dropped]
    manifest.write_text(json.dumps(data), encoding="utf-8")


def test_a_run_launched_with_literal_outputs_resumes_with_them(commit_env, monkeypatch):
    """A durable run launched before outputs covered folders resumes as it launched:
    `--output out` names the file `out` only. Read with today's scope, an excluded
    HEAD file under `out/` that neither launch manifest listed would come back as the
    command's write and be copied into the project."""
    env = commit_env
    env["defaults"].write_text(env["defaults"].read_text().replace(
        '"__pycache__/**"]', '"__pycache__/**", "*.tmp"]'
    ))
    (env["project"] / "out" / "x.tmp").write_text("tracked scratch", encoding="utf-8")
    _git(env["project"], "add", "out/x.tmp")
    _git(env["project"], "commit", "-qm", "scratch")
    # Absent locally, yet no dirty source under the literal output `out`.
    _git(env["project"], "update-index", "--assume-unchanged", "out/x.tmp")
    (env["project"] / "out" / "x.tmp").unlink()
    transports = _detached_commit_transport(monkeypatch)
    status, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out", "--",
        *_py("print(1)"),
    ])
    assert status == EXIT_INFRA
    _as_launched_before_output_scopes(env, run_id, dropped=("out/x.tmp",))
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)
    assert main(["resume", run_id]) == EXIT_OK
    assert not (env["project"] / "out" / "x.tmp").exists()
    assert _lease_fences(env) == {}


def test_a_literal_file_output_resumes_under_the_checks_it_launched_with(
    commit_env, monkeypatch
):
    """A file output `a/dist` launched beside a `**/dist/**` global exclude before
    outputs covered folders. Its resume must not refuse it under today's check for
    what a folder there would hold, or the run never delivers and keeps its lease."""
    env = commit_env
    env["defaults"].write_text(env["defaults"].read_text().replace(
        '"__pycache__/**"]', '"__pycache__/**", "**/dist/**"]'
    ))
    import remrun.planner as planner

    transports = _detached_commit_transport(monkeypatch)
    with monkeypatch.context() as old_controller:
        # An older controller did not check what a folder at a file output would hold.
        real = planner.should_exclude
        old_controller.setattr(
            planner, "should_exclude",
            lambda rel, patterns: not rel.endswith("/x") and real(rel, patterns),
        )
        status, run_id = _launch(env["state"], [
            "run", "--durable", "TEST", "--transfer", "commit", "--output", "a/dist", "--",
            *_py(_write("a/dist", "built")),
        ])
    assert status == EXIT_INFRA
    _as_launched_before_output_scopes(env, run_id)
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)
    assert main(["resume", run_id]) == EXIT_OK
    assert (env["project"] / "a" / "dist").read_text() == "built"
    assert _lease_fences(env) == {}


def test_durable_resume_retries_a_failed_tree_removal(commit_env, monkeypatch):
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "durable")),
    ])
    fake = transports["TEST"]
    fake.unreachable = False
    fake.finish(run_id)
    real_work_tree = LocalSimTransport.work_tree
    _failing_removal(monkeypatch)
    assert main(["resume", run_id]) == EXIT_OK
    assert _summary(env["state"], run_id)["work"]["state"] == "remove_failed"
    assert len(_work_dirs(env)) == 1
    monkeypatch.setattr(LocalSimTransport, "work_tree", real_work_tree)
    assert main(["resume", run_id]) == EXIT_OK
    assert _summary(env["state"], run_id)["work"]["state"] == "removed"
    assert _work_dirs(env) == set() and _registry(env) == {}


def test_durable_commit_pullback_failure_records_the_process_exit(
    commit_env, monkeypatch, capsys
):
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "durable")),
    ])
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)

    def broken_pull(self, remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        raise TransportError("injected pull failure")

    monkeypatch.setattr(LocalSimTransport, "pull_files", broken_pull)
    status = main(["resume", run_id])
    assert status == 3  # EXIT_TRANSFER
    summary = _summary(env["state"], run_id)
    assert summary["completion_state"] == "finalization_failed"
    assert (summary["exit_code"], summary["command_exit_code"]) == (status, 0)
    # The run has ended; its lease stands until resume retries the pullback.
    capsys.readouterr()
    assert _launch(env["state"], [
        "run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/x.txt", "--",
        *_py("print(1)"),
    ]) == (EXIT_CONFLICT, None)
    err = capsys.readouterr().err
    assert f"remrun resume {run_id}` from this project to retry its pullback" in err
    assert "wait for it" not in err


def test_resume_never_removes_a_work_path_its_summary_was_given(commit_env, monkeypatch):
    """The retry takes the tree's path from the run's summary. A path there that is
    not this target's `<state_root>/work/<id>` is refused, and nothing is deleted."""
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "durable")),
    ])
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)
    real_work_tree = LocalSimTransport.work_tree
    _failing_removal(monkeypatch)
    assert main(["resume", run_id]) == EXIT_OK
    monkeypatch.setattr(LocalSimTransport, "work_tree", real_work_tree)
    victim = env["project"].parent.parent / "victim"
    victim.mkdir()
    (victim / "keep.txt").write_text("precious", encoding="utf-8")
    summary_path = env["state"] / "runs" / run_id / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["work"]["state"] == "remove_failed"
    summary["work"]["path"] = str(victim)
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    assert main(["resume", run_id]) == EXIT_OK
    assert (victim / "keep.txt").read_text() == "precious"
    assert _summary(env["state"], run_id)["work"]["state"] == "remove_refused"
    assert len(_work_dirs(env)) == 1


def test_cancel_of_a_durable_commit_run_returns_outputs_and_keeps_its_tree(
    commit_env, monkeypatch
):
    """Cancel stops the exact registered job, then finalizes like resume: outputs come
    back as for any nonzero exit, the tree is retained, and the lease is released."""
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "half")),
    ])
    transports["TEST"].unreachable = False
    assert main(["cancel", run_id]) == 137
    assert len(transports["TEST"].cancel_calls) == 1
    assert (env["project"] / "out" / "r.txt").read_text() == "half"
    work = _summary(env["state"], run_id)["work"]
    assert work["state"] == "retained" and "137" in work["reason"]
    assert _lease_fences(env) == {}
    assert (Path(work["tree"]) / "partial.txt").exists()  # the fake's cancel output


@_posix_links
def test_durable_unsupported_outputs_keep_the_lease_through_resume(commit_env, monkeypatch):
    """A durable run's held outputs are as undelivered as a foreground run's: the lease
    stays when it finalizes, a later `resume` reports the finished run without clearing
    it, and only resolve-unknown releases it."""
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/r.txt", "r") + ";import os;os.symlink('r.txt','out/link')"),
    ])
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)
    assert main(["resume", run_id]) == EXIT_CONFLICT
    assert (env["project"] / "out" / "r.txt").read_text() == "r"
    assert _lease_fences(env) == {run_id: ["out/"]}
    summary = _summary(env["state"], run_id)
    assert (summary["completion_state"], summary["exit_code"]) == ("complete", EXIT_CONFLICT)
    assert summary["work"]["unsupported_paths"] == ["out/link"]
    assert summary["work"]["tree"] in summary["guidance"] and "out/link" in summary["guidance"]
    assert main(["resume", run_id]) == EXIT_CONFLICT
    assert _lease_fences(env) == {run_id: ["out/"]}
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert _lease_fences(env) == {}


def test_resolve_unknown_releases_a_commit_lease(commit_env, monkeypatch, capsys):
    env = commit_env
    _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py("print(1)"),
    ])
    capsys.readouterr()
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK
    assert "output lease is released" in capsys.readouterr().err
    assert _lease_fences(env) == {}


# --- plan validation --------------------------------------------------------------------


@pytest.mark.parametrize("argv", [
    ["--transfer", "commit", "--"],                                   # no output
    ["--transfer", "commit", "--output", "out/*.csv", "--"],          # a glob
    ["--transfer", "commit", "--output", "../x", "--"],               # escapes
    ["--transfer", "commit", "--output", "__pycache__/", "--"],       # globally excluded
    ["--transfer", "commit", "--output", "out/", "--no-pullback", "--"],
    ["--transfer", "none", "--output", "out/", "--"],
    ["--transfer", "commit", "--output", "out/", "--verify", "src/a.py", "--"],
])
def test_malformed_commit_requests_are_refused(commit_env, argv):
    env = commit_env
    assert main(["run", "LOCAL_SIM", *argv, *_py("print(1)")]) == EXIT_INTERNAL
    assert not (env["target_state"] / "work").exists()


# --- target-side commands on both transports -------------------------------------------


def _ps_device() -> Device:
    return Device.from_mapping("WINBOX", {
        "kind": "ssh-powershell", "os": "windows", "address_candidates": ["winbox"],
        "project_root": "C:\\Users\\you\\projects", "state_root": "D:\\remrun\\state",
        "cache_root": "D:\\remrun\\cache", "remote_python": "python", "shell": "pwsh",
    })


def _piped_request(program: bytes) -> dict:
    """The legacy request a runner program piped to `python -` carries."""
    encoded = program.split(b"\n_LEGACY_REQUEST = '", 1)[1].split(b"'", 1)[0]
    return json.loads(base64.b64decode(encoded))


def _recorder(stdout: bytes):
    calls: list[dict] = []

    def run(argv, input_bytes=None, timeout=None, on_stdout=None):  # noqa: ANN001
        calls.append({"argv": argv, "input": input_bytes})
        return subprocess.CompletedProcess(argv, 0, stdout, b"")

    return calls, run


@pytest.mark.parametrize("transport_cls,device,python", [
    (SSHPowerShellTransport, _ps_device(), "python"),
    (SSHPosixTransport, Device.from_mapping("POSIX", {
        "kind": "ssh-posix", "os": "posix", "address_candidates": ["h"],
        "project_root": "/p", "state_root": "/s", "remote_python": "python3",
    }), "python3"),
])
def test_work_probe_pipes_the_runner_and_fails_closed(transport_cls, device, python, monkeypatch):
    t = transport_cls(device)
    t._address = "h"
    answer = {"path": "x", "exists": False, "free_bytes": 5, "total_bytes": 10, "git": "/g"}
    calls, run = _recorder(json.dumps(answer).encode())
    monkeypatch.setattr(t, "_run", run)
    assert t.work_probe("D:\\remrun\\state\\work\\git\\p.git") == answer
    assert calls[-1]["argv"][-1] == f"{python} -"
    assert calls[-1]["input"].startswith(b"#!/usr/bin/env python3")
    assert _piped_request(calls[-1]["input"]) == {
        "op": "work_probe", "path": "D:\\remrun\\state\\work\\git\\p.git",
    }
    for bad in ({**answer, "free_bytes": None}, {**answer, "total_bytes": 0}, {"git": "/g"}):
        _calls, run = _recorder(json.dumps(bad).encode())
        monkeypatch.setattr(t, "_run", run)
        with pytest.raises(TransportError):
            t.work_probe("/s/work/git/p.git")


@pytest.mark.parametrize("transport_cls,device,python", [
    (SSHPowerShellTransport, _ps_device(), "python"),
    (SSHPosixTransport, Device.from_mapping("POSIX", {
        "kind": "ssh-posix", "os": "posix", "address_candidates": ["h"],
        "project_root": "/p", "state_root": "/s", "remote_python": "python3",
    }), "python3"),
])
def test_output_scan_pipes_the_runner_and_fails_closed(
    transport_cls, device, python, monkeypatch
):
    """The target-side symlink scan runs the same runner op as the local simulation;
    an answer that is not a list of paths is an error, never "nothing found"."""
    t = transport_cls(device)
    t._address = "h"
    calls, run = _recorder(json.dumps({"paths": ["out/link"]}).encode())
    monkeypatch.setattr(t, "_run", run)
    assert t.nonregular_paths("D:\\w\\tree", ["out/"]) == ["out/link"]
    assert calls[-1]["argv"][-1] == f"{python} -"
    assert _piped_request(calls[-1]["input"]) == {
        "op": "nonregular", "root": "D:\\w\\tree", "paths": ["out/"],
    }
    for bad in (b"{}", b'{"paths": "out/link"}', b'{"paths": [""]}', b"not json"):
        _calls, run = _recorder(bad)
        monkeypatch.setattr(t, "_run", run)
        with pytest.raises(TransportError):
            t.nonregular_paths("/w/tree", ["out/"])


def _run_piped_runner(argv, input_bytes=None, timeout=None, on_stdout=None):  # noqa: ANN001
    """A target's python, here: run the piped program as the remote `python -` would,
    with whatever the command line passes after the `-`."""
    extra = argv[-1].partition(" -")[2].split()
    return subprocess.run([sys.executable, "-", *extra], input=input_bytes,
                          capture_output=True, check=False, timeout=60)


_SSH_TARGETS = [
    (SSHPowerShellTransport, _ps_device()),
    (SSHPosixTransport, Device.from_mapping("POSIX", {
        "kind": "ssh-posix", "os": "posix", "address_candidates": ["h"],
        "project_root": "/p", "state_root": "/s", "remote_python": "python3",
    })),
]


@pytest.mark.parametrize("transport_cls,device", _SSH_TARGETS)
def test_manifest_hands_scratch_patterns_to_the_target_runner(
    transport_cls, device, tmp_path, monkeypatch
):
    """A real target builds a commit run's manifests with the piped runner, so the
    scratch patterns must travel in the request; otherwise every target but the local
    simulation would go on hashing all scratch. The runner here is the piped source,
    run locally."""
    for rel in ("src/a.py", "src/run.log", ".cache/x/y.bin", "out/r.txt"):
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rel)
    t = transport_cls(device)
    t._address = "h"
    monkeypatch.setattr(t, "_run", _run_piped_runner)
    files = t.manifest(str(tmp_path), [".git/**"], 1 << 20, include_paths=["out/"],
                       unhashed=[".git/**", ".cache/**", "*.log"])
    assert {rel: entry.sha256 is not None for rel, entry in files.items()} == {
        "src/a.py": True, "src/run.log": False, "out/r.txt": True,
    }


@pytest.mark.parametrize("transport_cls,device", _SSH_TARGETS)
def test_many_patterns_keep_the_target_command_line_short(
    transport_cls, device, tmp_path, monkeypatch
):
    """Windows OpenSSH may run the remote command through cmd.exe, which refuses a
    line over 8,191 characters. A project with many excludes must still get its
    manifest, so the patterns travel on stdin and every pattern still applies."""
    from remrun.transport import _WINDOWS_REMOTE_COMMAND_LINE_LIMIT

    for rel in ("src/a.py", "gen/d042/x.bin", "gen/d199/y.bin"):
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rel)
    t = transport_cls(device)
    t._address = "h"
    commands: list[str] = []

    def run(argv, input_bytes=None, timeout=None, on_stdout=None):  # noqa: ANN001
        commands.append(argv[-1])
        return _run_piped_runner(argv, input_bytes, timeout, on_stdout)

    monkeypatch.setattr(t, "_run", run)
    patterns = [f"gen/d{index:03d}/**" for index in range(200)]
    files = t.manifest(str(tmp_path), patterns, 1 << 20, unhashed=patterns)
    assert set(files) == {"src/a.py"}
    assert commands and max(map(len, commands)) <= _WINDOWS_REMOTE_COMMAND_LINE_LIMIT


def test_windows_seeding_uses_native_paths_and_long_path_git(commit_env, monkeypatch):
    """Every target-side step on a Windows target: the private tree sits under the
    state root in backslash form, git clones and checks out with core.longpaths, and
    PowerShell runs each git argv as literal tokens in that directory."""
    env = commit_env
    t = SSHPowerShellTransport(_ps_device())
    t._address = "winbox"
    from remrun.config import load_config, load_retention
    from remrun.planner import make_run_plan

    config = load_config()
    plan = make_run_plan(
        cwd=env["project"], config=config, target_name="LOCAL_SIM", command=["python", "x"],
        transfer_mode="commit", outputs=["out/"],
    )
    from dataclasses import replace

    plan = replace(plan, target=t.device)
    from remrun.isolated import commit_source, seed_commit_tree, work_paths

    work = work_paths(t, plan)
    assert work.tree == f"D:\\remrun\\state\\work\\{work.work_id}\\tree"
    assert work.cache.startswith("D:\\remrun\\state\\work\\git\\") and work.cache.endswith(".git")
    execs: list[tuple[list[str], str]] = []

    def fake_exec(command, cwd, **kwargs):  # noqa: ANN001, ANN003
        execs.append((list(command), cwd))
        return ExecResult(0, "", "", None)

    monkeypatch.setattr(t, "work_probe", lambda path, caches=None: {
        "path": path, "exists": False, "free_bytes": 10**12, "total_bytes": 10**12,
        "git": "C:\\Program Files\\Git\\cmd\\git.exe",
    })
    monkeypatch.setattr(t, "exec", fake_exec)
    marks: list[tuple] = []
    monkeypatch.setattr(t, "work_tree", lambda *args: marks.append(args) or {"status": "marked"})
    for name in ("ensure_remote_dir", "push_file", "delete_remote"):
        monkeypatch.setattr(t, name, lambda *a, **k: None)
    monkeypatch.setattr(t, "manifest", lambda *a, **k: {})
    rdir = env["state"] / "runs" / "r"
    rdir.mkdir(parents=True)
    seed_commit_tree(
        transport=t, plan=plan, config=config, policy=load_retention(config), run_id="r",
        rdir=rdir, work=work, source=commit_source(plan),
        remote_cwd=t.remote_join(work.tree, "."), report=lambda *a, **k: None,
    )
    assert marks == [("mark", "D:\\remrun\\state", work.work_id, work.owner)]
    by_verb = {argv[1] if argv[1] != "-c" else argv[3]: (argv, cwd) for argv, cwd in execs}
    clone, clone_cwd = by_verb["clone"]
    assert clone_cwd == work.path
    assert clone[-2:] == [work.cache, work.tree]
    assert "core.longpaths=true" in clone and "core.autocrlf=false" in clone
    checkout, checkout_cwd = by_verb["checkout"]
    assert checkout_cwd == work.tree and checkout[:3] == ["git", "-c", "core.longpaths=true"]

    # The real PowerShell construction of that clone: literal tokens, native cwd.
    t = SSHPowerShellTransport(_ps_device())
    t._address = "winbox"
    calls, run = _recorder(b"")
    monkeypatch.setattr(t, "_run", run)
    t.exec(clone, cwd=clone_cwd)
    encoded = calls[-1]["argv"][-1].split("-EncodedCommand ", 1)[1].split(";", 1)[0].strip()
    script = base64.b64decode(encoded).decode("utf-16-le")
    assert f"Set-Location -LiteralPath '{work.path}'" in script
    assert "'clone' '--no-checkout' '-q' '--config' 'core.longpaths=true'" in script
    assert f"'{work.cache}' '{work.tree}'" in script


def test_a_windows_target_places_inputs_from_its_cache_by_native_paths(commit_env, monkeypatch):
    """Simulated Windows target (no Windows host in this suite): the PowerShell transport
    pipes the runner, carrying its input_cache request, to the target's `python -`,
    naming the state root in backslash form. A cached input is copied there without any upload; a missing one is
    streamed to the run's directory, then published from there."""
    from dataclasses import replace

    from remrun.config import load_config, load_retention
    from remrun.isolated import commit_source, seed_commit_tree, work_paths
    from remrun.planner import make_run_plan

    env = commit_env
    _seed_file(env)
    (env["project"] / "data" / "other.bin").write_bytes(b"not cached yet")
    config = load_config()
    plan = replace(make_run_plan(
        cwd=env["project"], config=config, target_name="LOCAL_SIM", command=["python", "x"],
        transfer_mode="commit", outputs=["out/"], inputs=["data/seed.tar", "data/other.bin"],
    ), target=_ps_device())
    t = SSHPowerShellTransport(plan.target)
    t._address = "winbox"
    source = commit_source(plan)
    digests = {item["path"]: item["sha256"] for item in source.inputs}
    requests: list[dict] = []
    cached = {digests["data/seed.tar"]}

    def target(address, script, input_bytes=None, **kwargs):  # noqa: ANN001, ANN003
        assert script == "python -"  # the request rides in the piped runner
        request = _piped_request(input_bytes)
        assert request.pop("op") == "input_cache"
        requests.append(request)
        if request["action"] == "prune":
            answer = {"status": "pruned", "removed": [], "failed": [], "kept": [
                {"sha256": digest, "bytes": len(_SEED), "reason": "in-use"}
                for digest in cached
            ]}
        elif request["sha256"] in cached or request.get("staged"):
            answer = {"status": "materialized", "bytes": request["bytes"],
                      "sha256": "sha256:" + request["sha256"]}
        else:
            answer = {"status": "missing"}
        return subprocess.CompletedProcess(script, 0, json.dumps(answer).encode(), b"")

    uploads: list[str] = []

    def upload(handle, remote_path, *, expected_bytes, expected_sha256):  # noqa: ANN001
        uploads.append(remote_path)
        return {"sha256": "sha256:" + expected_sha256}

    monkeypatch.setattr(t, "_remote", target)
    monkeypatch.setattr(t, "materialize_input", upload)
    monkeypatch.setattr(t, "work_probe", lambda path, caches=None: {
        "path": path, "exists": False, "free_bytes": 10**12, "total_bytes": 10**12,
        "git": "C:\\Program Files\\Git\\cmd\\git.exe",
    })
    monkeypatch.setattr(t, "exec", lambda *a, **k: ExecResult(0, "", "", None))
    monkeypatch.setattr(t, "work_tree", lambda *args: {"status": "marked"})
    for name in ("ensure_remote_dir", "push_file", "delete_remote"):
        monkeypatch.setattr(t, name, lambda *a, **k: None)
    monkeypatch.setattr(t, "manifest", lambda *a, **k: {})
    work = work_paths(t, plan)
    rdir = env["state"] / "runs" / "r"
    rdir.mkdir(parents=True)
    seed_commit_tree(
        transport=t, plan=plan, config=config, policy=load_retention(config), run_id="r",
        rdir=rdir, work=work, source=source, remote_cwd=t.remote_join(work.tree, "."),
        report=lambda *a, **k: None,
    )
    assert uploads == [f"D:\\remrun\\state\\work\\{work.work_id}\\input.upload"]
    assert [(r["action"], r.get("path"), bool(r.get("staged"))) for r in requests] == [
        ("prune", None, False),
        ("use", "data/seed.tar", False),
        ("use", "data/other.bin", False),
        ("use", "data/other.bin", True),
    ]
    assert {r["state_root"] for r in requests} == {"D:\\remrun\\state"}
    assert all(r["owner"] == work.owner and r["work_id"] == work.work_id
               for r in requests[1:])


def test_missing_checkout_preserves_durable_commit_outputs(commit_env, monkeypatch):
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/result.txt", "result")),
    ])
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)
    project = env["project"]
    monkeypatch.chdir(project.parent)
    project.rename(project.with_name("archived"))
    assert main(["resume", run_id]) == cli.EXIT_TRANSFER
    assert not project.exists()
    summary = _summary(env["state"], run_id)
    assert summary["work"]["state"] == "retained"
    assert (Path(summary["work"]["tree"]) / "out" / "result.txt").read_text() == "result"
    assert _lease_fences(env) == {run_id: ["out/"]}
    assert main(["resolve-unknown", run_id, "--confirmed-ended"]) == EXIT_OK


def test_restored_checkout_receives_retained_durable_commit_outputs(commit_env, monkeypatch):
    # A refused delivery keeps the private tree and the target's record, so the
    # outputs still arrive once the original checkout is back.
    env = commit_env
    transports = _detached_commit_transport(monkeypatch)
    _, run_id = _launch(env["state"], [
        "run", "--durable", "TEST", "--transfer", "commit", "--output", "out/", "--",
        *_py(_write("out/result.txt", "result")),
    ])
    transports["TEST"].unreachable = False
    transports["TEST"].finish(run_id)
    project = env["project"]
    archived = project.with_name("archived")
    monkeypatch.chdir(project.parent)
    project.rename(archived)
    assert main(["resume", run_id]) == cli.EXIT_TRANSFER
    assert _summary(env["state"], run_id)["work"]["state"] == "retained"
    archived.rename(project)
    assert main(["resume", run_id]) == EXIT_OK
    assert (project / "out" / "result.txt").read_text() == "result"
    assert _lease_fences(env) == {}
    assert _summary(env["state"], run_id)["durable_cleanup_complete"] is True


@pytest.mark.parametrize("finalization_error", [False, True])
def test_bootstrap_memory_refusal_clears_fence_and_tree(commit_env, monkeypatch, finalization_error):
    from remrun.transport import GuardFinalizationError

    log = _bootstrap_project(commit_env)
    execute = LocalSimTransport.exec

    def refuse_setup(self, command, cwd, **kwargs):
        if "--exit-marker" in command:
            guard = {"status": "refused", "command_started": False, "reason": "insufficient memory"}
            if finalization_error:
                raise GuardFinalizationError("insufficient memory; guard helper exit mismatch",
                                             command_started=False, memory_guard=guard)
            return ExecResult(125, "", "", memory_guard=guard)
        return execute(self, command, cwd, **kwargs)

    monkeypatch.setattr(LocalSimTransport, "exec", refuse_setup)
    status, run_id = _commit_run(commit_env, "out/x.txt", "ran")
    summary = _summary(commit_env["state"], run_id)
    assert status == EXIT_INFRA
    assert (summary["phase"], summary["completion_state"]) == ("bootstrap", "not_started")
    assert "insufficient memory" in summary["error"]
    assert not _lease_fences(commit_env) and not _work_dirs(commit_env)
    assert not log.exists() and not (commit_env["project"] / "out/x.txt").exists()


def test_runs_launched_together_all_create_a_new_projects_cache(tmp_path):
    """The first runs of a project on a target used to fail unless a caller staggered them:
    each creates the shared git cache, and git fails whichever loses a race for a file."""
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    from remrun import isolated

    class Target:
        def exec(self, command, cwd, env=None):  # noqa: ANN001, ANN202
            done = subprocess.run(command, cwd=cwd, capture_output=True, text=True)
            return ExecResult(done.returncode, done.stdout, done.stderr)

    for index in range(3):
        cache = tmp_path / f"cache-{index}.git"
        work = SimpleNamespace(path=str(tmp_path), cache=str(cache))
        with ThreadPoolExecutor(8) as pool:
            for made in [pool.submit(isolated._init_cache, Target(), work) for _ in range(8)]:
                made.result()
        assert _git(cache, "rev-parse", "--is-bare-repository") == "true"


def test_a_half_made_cache_is_finished_rather_than_fatal(commit_env):
    """Another run may be part-way through creating the cache: the folder is there, but it
    is no repository yet."""
    state = commit_env["state"]
    code, run_id = _launch(state, ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                                   *_py(_write("out/a.txt", "one"))])
    assert code == 0
    (cache,) = (commit_env["target_state"] / "work" / "git").glob("*.git")
    (cache / "HEAD").unlink()
    code, run_id = _launch(state, ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                                   *_py(_write("out/a.txt", "two"))])
    assert code == 0, _summary(state, run_id)
    assert (commit_env["project"] / "out" / "a.txt").read_text() == "two"


# --- idle git caches and a target short of disk --------------------------------------

_DAY = 86400


def _git_cache(state_root: Path, name: str, idle_days: float) -> Path:
    """A cache another project's run left on the target, last used ``idle_days`` ago."""
    cache = state_root / "work" / "git" / name
    refs = cache / "refs" / "remrun" / "runs"
    refs.mkdir(parents=True)
    (cache / "objects").mkdir()
    blob = cache / "objects" / "pack"
    blob.write_bytes(b"x" * 1000)
    blob.chmod(0o444)  # as git leaves its object files
    then = time.time() - idle_days * _DAY
    for path in (refs, cache):
        os.utime(path, (then, then))
    return cache


def _prune_caches(root: Path, **request) -> dict:  # noqa: ANN003
    from remrun.remote import runner

    return runner.git_caches({"state_root": str(root), "max_idle_seconds": _DAY, **request})


@pytest.fixture(params=[True, False], ids=["by-handle", "by-path"])
def either_way(request, monkeypatch):
    """The removal through directory handles, and by path as on Windows."""
    from remrun.remote import runner

    if request.param and not runner._PINNED:
        pytest.skip("no directory handles here")
    monkeypatch.setattr(runner, "_PINNED", request.param)
    return runner


def test_idle_git_caches_go_and_nothing_else_does(tmp_path, either_way):
    # One cache per worktree, never removed, filled a target's disk until it refused work.
    names = [f"{index:016x}.git" for index in range(5)]
    oldest, older, fresh, mine, stopped = (
        _git_cache(tmp_path, name, days) for name, days in zip(names, (9, 3, 0.5, 30, 0.1)))
    stopped = stopped.rename(stopped.with_name(stopped.name + ".removing"))
    os.utime(stopped, (1, 1))
    os.utime(stopped / "refs" / "remrun" / "runs", (1, 1))
    strange = _git_cache(tmp_path, "notes.git", 30)
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    link = tmp_path / "work" / "git" / f"{9:016x}.git"
    link.symlink_to(outside, target_is_directory=True)

    listed = _prune_caches(tmp_path, keep=mine.name, dry_run=True)
    assert [item["cache"] for item in listed["removed"]] == [stopped.name[:-9], names[0], names[1]]
    assert [item["bytes"] for item in listed["removed"]] == [1000] * 3
    assert oldest.exists() and stopped.exists()

    first = _prune_caches(tmp_path, keep=mine.name, limit=2)
    assert [item["cache"] for item in first["removed"]] == [stopped.name[:-9], names[0]]
    assert older.exists()  # the limit keeps one launch from doing all the work

    second = _prune_caches(tmp_path, keep=mine.name)
    assert second["removed"] == [{"cache": names[1]}] and second["failed"] == []
    assert not any(path.exists() for path in (stopped, oldest, older))
    assert fresh.exists() and mine.exists() and strange.exists()
    assert (outside / "keep.txt").read_text() == "keep"
    # Named as about to be used, it now counts as used: another launch leaves it.
    assert _prune_caches(tmp_path)["removed"] == [] and mine.exists()


def test_a_git_cache_used_just_as_it_is_removed_is_put_back(tmp_path, either_way, monkeypatch):
    cache = _git_cache(tmp_path, f"{1:016x}.git", 5)
    real = os.rename

    def rename(old, new, **where):  # noqa: ANN001, ANN003
        if str(new).endswith(".removing"):
            os.utime(cache)  # another controller's run, after this one judged it idle
        return real(old, new, **where)

    monkeypatch.setattr(either_way.os, "rename", rename)
    answer = _prune_caches(tmp_path)
    assert (answer["removed"], answer["kept"]) == ([], 1)
    assert (cache / "objects" / "pack").read_bytes() == b"x" * 1000


def test_a_git_cache_used_while_others_are_removed_is_never_moved(
    tmp_path, either_way, monkeypatch,
):
    # Removing many takes minutes. A run that starts meanwhile must find its cache in
    # place at every moment, not only have it put back.
    first = _git_cache(tmp_path, f"{1:016x}.git", 9)
    second = _git_cache(tmp_path, f"{2:016x}.git", 5)
    real, moved = os.rename, []

    def rename(old, new, **where):  # noqa: ANN001, ANN003
        moved.append(Path(old).name)
        os.utime(second)  # its run starts while the first is being removed
        return real(old, new, **where)

    monkeypatch.setattr(either_way.os, "rename", rename)
    answer = _prune_caches(tmp_path)
    assert answer["removed"] == [{"cache": first.name}] and answer["kept"] == 1
    assert moved == [first.name]


def test_a_launch_removes_idle_caches_and_kept_trees_still_work(commit_env):
    """A kept tree is a failed run's evidence. It must stay a whole checkout once the
    cache it was cloned from has gone."""
    env = commit_env
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("raise SystemExit(3)")]) == 3
    (work_id,) = _work_dirs(env)
    (own,) = (env["target_state"] / "work" / "git").iterdir()
    gone = own.rename(own.with_name(f"{1:016x}.git"))  # as if from another worktree
    for path in (gone / "refs" / "remrun" / "runs", gone):
        os.utime(path, (1, 1))
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert not gone.exists() and own.exists()
    tree = env["target_state"] / "work" / work_id / "tree"
    assert "dangling" not in _git(tree, "fsck", "--full") and _git(tree, "status", "--short") == ""


def test_a_target_short_of_disk_first_drops_what_old_runs_left(commit_env, monkeypatch, capsys):
    """A full target used to refuse every run while remrun's own leftovers filled it.
    They go first; the last day's failed runs stay, since someone may be reading them."""
    env = commit_env
    fail = ["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
            *_py("raise SystemExit(3)")]
    assert main(fail) == 3
    (old,) = _work_dirs(env)
    record = next((env["state"] / "commit-work").glob(f"*/{old}.json"))
    then = datetime.now(timezone.utc) - timedelta(days=2)
    record.write_text(json.dumps({**json.loads(record.read_text()),
                                  "updated_at": then.strftime("%Y-%m-%dT%H:%M:%SZ")}))
    assert main(fail) == 3
    (recent,) = _work_dirs(env) - {old}
    caches = [_git_cache(env["target_state"], f"{index:016x}.git", 2) for index in range(6)]
    env["defaults"].write_text(env["defaults"].read_text().replace(
        "work_min_free_fraction = 0.0", "work_min_free_fraction = 0.5"))
    real = LocalSimTransport.work_probe
    total = 10**12

    def probe(self, path, caches_request=None):  # noqa: ANN001
        answer = real(self, path, caches_request)
        full = old in _work_dirs(env) or any(cache.exists() for cache in caches)
        return {**answer, "total_bytes": total,
                "free_bytes": total // 2 + (0 if full else 10**9)}

    monkeypatch.setattr(LocalSimTransport, "work_probe", probe)
    capsys.readouterr()
    assert main(["run", "LOCAL_SIM", "--transfer", "commit", "--output", "out/", "--",
                 *_py("print(1)")]) == EXIT_OK
    assert _work_dirs(env) == {recent}


def test_a_removal_that_stopped_half_way_can_be_finished_later(tmp_path, either_way, monkeypatch):
    # Another program held one file open. The first attempt had already deleted the owner
    # marker, so every later one was refused as another run's tree and it stayed forever.
    runner = either_way
    _mark_runs(runner, tmp_path, "0123456789")
    tree = tmp_path / "work" / "0123456789"
    (tree / "held.png").write_text("x")
    request = {"action": "remove", "state_root": str(tmp_path), "work_id": "0123456789",
               "owner": "o0"}

    def interrupted(*_args):
        (tree / "owner").unlink()
        raise PermissionError("held.png is open in another program")

    with monkeypatch.context() as patched:
        patched.setattr(runner, "_remove_tree", interrupted)
        patched.setattr(runner, "_remove_tree_by_path", interrupted)
        with pytest.raises(PermissionError):
            runner.work_tree(request)
    assert runner.work_tree(request) == {"status": "removed"} and not tree.exists()
