from __future__ import annotations

import json
import os
import shlex
import socket
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

import remrun.gitsync as gitsync_module
from remrun import _job_observer as observer
from remrun.config import RemrunConfig, current_os_key
from remrun.gitsync import (
    EXIT_DIVERGED,
    EXIT_INFRA,
    EXIT_OK,
    GitSyncError,
    _ensure_remote_git_repo,
    _parse_dirty_summary,
    _ref_namespace,
    git_sync_status_result,
    install_git_sync_hook,
    run_git_sync,
    run_git_sync_result,
    run_git_sync_status,
    uninstall_git_sync_hook,
)
from remrun.models import Device
from remrun.output import Reporter
from remrun.transport import ExecResult, LocalSimTransport


def posix(p: Path) -> str:
    return str(p).replace("\\", "/")


def git(repo: Path, *args: str) -> str:
    res = subprocess.run(["git", *args], cwd=str(repo), text=True, capture_output=True,
                         check=False)
    assert res.returncode == 0, res.stderr or res.stdout
    return res.stdout.strip()


def commit(repo: Path, name: str, text: str) -> str:
    (repo / name).write_text(text, encoding="utf-8")
    git(repo, "add", name)
    git(repo, "commit", "-m", f"add {name}")
    return git(repo, "rev-parse", "HEAD")


def commit_on(repo: Path, branch: str, name: str, text: str) -> str:
    git(repo, "checkout", "-q", branch)
    head = commit(repo, name, text)
    git(repo, "checkout", "-q", "main")
    return head


def reflog_subject(repo: Path, branch: str) -> str:
    """The message of the branch's newest reflog entry."""
    return git(repo, "reflog", "-1", "--format=%gs", f"refs/heads/{branch}", "--")


# The namespace a push from this controller uses in the peer repository.
LOCAL_NS = _ref_namespace(socket.gethostname() or "LOCAL")


@pytest.fixture()
def repos(tmp_path: Path, monkeypatch):
    local_base = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    cache = tmp_path / "cache"
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    local = local_base / "demo"
    remote = remote_base / "demo"
    local.mkdir(parents=True)
    remote_base.mkdir(parents=True)

    subprocess.run(["git", "init", "-b", "main"], cwd=str(local), check=True,
                   capture_output=True, text=True)
    for repo in [local]:
        git(repo, "config", "user.email", "remrun-test@example.invalid")
        git(repo, "config", "user.name", "remrun Test")
    commit(local, "base.txt", "base")
    subprocess.run(["git", "clone", str(local), str(remote)], check=True,
                   capture_output=True, text=True)
    git(remote, "config", "user.email", "remrun-test@example.invalid")
    git(remote, "config", "user.name", "remrun Test")

    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim",
        "os": "posix",
        "project_root": posix(remote_base),
        "cache_root": posix(cache),
    })
    cfg = RemrunConfig(
        repo_root=tmp_path / "remrun",
        defaults={},
        devices={"LOCAL_SIM": device},
        project_roots={"default": posix(local_base), "windows": posix(local_base),
                       "macos": posix(local_base)},
    )
    monkeypatch.chdir(local)
    return cfg, local, remote


def sync(cfg: RemrunConfig, **kwargs) -> int:
    return run_git_sync(cfg, device_name="LOCAL_SIM", reporter=Reporter(), **kwargs)


def _with_observed_controller(cfg, monkeypatch, state_root: Path, *, observe: bool):
    """Make this test host a configured controller device with its own registry root."""
    import remrun.job_observation as observation_module

    monkeypatch.setattr(observation_module.platform, "node", lambda: "ctrl.local")
    controller = Device.from_mapping("CTRL", {
        "kind": "ssh-posix",
        "os": "posix",
        "state_root": posix(state_root),
        "observe_jobs": observe,
    })
    return replace(cfg, devices={**cfg.devices, "CTRL": controller})


def test_git_sync_registers_opt_in_controller_operation_for_its_full_lifecycle(
    repos, monkeypatch
):
    cfg, _local, _remote = repos
    state_root = Path(os.environ["REMRUN_STATE_ROOT"]) / "controller"
    cfg = _with_observed_controller(cfg, monkeypatch, state_root, observe=True)
    seen = []

    def fake_result(_config, **_kwargs):
        payload = observer._query(state_root, 0.05)
        seen.extend(payload["jobs"])
        return type("Result", (), {"exit_code": EXIT_OK})()

    monkeypatch.setattr(gitsync_module, "run_git_sync_result", fake_result)

    assert run_git_sync(cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter()) == EXIT_OK
    assert len(seen) == 1
    job = seen[0]
    assert job["state"] == "RUNNING"
    assert job["project"] == "demo"
    assert job["target"] == "LOCAL_SIM"
    assert job["phase"] == "git-sync"
    assert job["command"]["label"] == "git-sync:push"
    assert job["cpu"]["current_pct_one_logical_cpu"] is None
    assert observer._query(state_root, 0.05)["jobs"] == []


def test_git_sync_writes_no_row_unless_this_controller_declares_observation(
    repos, monkeypatch
):
    cfg, _local, _remote = repos
    state_root = Path(os.environ["REMRUN_STATE_ROOT"]) / "controller"
    cfg = _with_observed_controller(cfg, monkeypatch, state_root, observe=False)
    monkeypatch.setattr(
        gitsync_module, "run_git_sync_result",
        lambda _config, **_kwargs: type("Result", (), {"exit_code": EXIT_OK})(),
    )

    assert run_git_sync(cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter()) == EXIT_OK
    assert not observer._db_path(state_root).exists()


def test_git_sync_can_use_broader_roots_for_a_sibling_repository(tmp_path, monkeypatch):
    local_base = tmp_path / "local"
    remote_base = tmp_path / "remote"
    local = local_base / "remrun"
    remote = remote_base / "remrun"
    local.mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=str(local), check=True,
                   capture_output=True, text=True)
    git(local, "config", "user.email", "remrun-test@example.invalid")
    git(local, "config", "user.name", "remrun Test")
    commit(local, "base.txt", "base")
    subprocess.run(["git", "clone", str(local), str(remote)], check=True,
                   capture_output=True, text=True)

    remote_os = "remote-test"
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim",
        "os": remote_os,
        "project_root": posix(remote_base / "proj"),
        "cache_root": posix(tmp_path / "cache"),
    })
    cfg = RemrunConfig(
        repo_root=tmp_path / "tool",
        defaults={},
        devices={"LOCAL_SIM": device},
        project_roots={"default": posix(local_base / "proj")},
        git_sync={
            "project_roots": {
                current_os_key(): posix(local_base),
                remote_os: posix(remote_base),
                "default": posix(local_base),
            },
        },
    )
    monkeypatch.chdir(local)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", dry_run=True, reporter=Reporter())

    assert result.local_project == str(local)
    assert Path(result.remote_project) == remote


@pytest.fixture()
def bootstrap_repos(tmp_path: Path, monkeypatch):
    """A peer repo with authoritative history + a repo-less local working tree.

    Mirrors the production case: a Syncthing-delivered project arrives on a new
    device with a full working tree and no `.git`, while the peer holds history.
    """
    local_base = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    cache = tmp_path / "cache"
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    local = local_base / "demo"
    remote = remote_base / "demo"
    local.mkdir(parents=True)
    remote.mkdir(parents=True)

    # Authoritative peer repo with real history (two commits, a nested path).
    subprocess.run(["git", "init", "-b", "main"], cwd=str(remote), check=True,
                   capture_output=True, text=True)
    git(remote, "config", "user.email", "remrun-test@example.invalid")
    git(remote, "config", "user.name", "remrun Test")
    commit(remote, "base.txt", "base contents")
    (remote / "pkg").mkdir()
    peer_head = commit(remote, "pkg/mod.txt", "module contents")

    # Repo-less local working tree: copy the peer's committed files (Syncthing),
    # then introduce a deliberate tracked modification and an untracked file.
    (local / "base.txt").write_text("base contents", encoding="utf-8")
    (local / "pkg").mkdir()
    (local / "pkg" / "mod.txt").write_text("module contents", encoding="utf-8")
    (local / "base.txt").write_text("LOCAL UNCOMMITTED EDIT", encoding="utf-8")  # modified vs HEAD
    (local / "scratch.txt").write_text("local-only work", encoding="utf-8")     # untracked

    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim",
        "os": "posix",
        "project_root": posix(remote_base),
        "cache_root": posix(cache),
    })
    cfg = RemrunConfig(
        repo_root=tmp_path / "remrun",
        defaults={},
        devices={"LOCAL_SIM": device},
        project_roots={"default": posix(local_base), "windows": posix(local_base),
                       "macos": posix(local_base)},
    )
    monkeypatch.chdir(local)
    return cfg, local, remote, peer_head


def test_bootstrap_seeds_repoless_project_and_leaves_worktree_untouched(bootstrap_repos):
    cfg, local, remote, peer_head = bootstrap_repos
    assert not (local / ".git").exists()

    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())
    assert rc == EXIT_OK

    # Repo created, HEAD points at the peer's history, full history arrived.
    assert (local / ".git").exists()
    assert git(local, "rev-parse", "HEAD") == peer_head
    assert git(local, "rev-parse", "--abbrev-ref", "HEAD") == "main"
    assert git(local, "rev-list", "--count", "HEAD") == "2"

    # ABSOLUTE RULE: the working tree is byte-for-byte untouched.
    assert (local / "base.txt").read_text(encoding="utf-8") == "LOCAL UNCOMMITTED EDIT"
    assert (local / "scratch.txt").read_text(encoding="utf-8") == "local-only work"
    assert (local / "pkg" / "mod.txt").read_text(encoding="utf-8") == "module contents"

    # base.txt reads as modified vs HEAD; scratch.txt as untracked; nothing reset.
    porcelain = git(local, "status", "--porcelain", "--untracked-files=all").splitlines()
    assert any(line.endswith("base.txt") and not line.startswith("??") for line in porcelain)
    assert any(line.startswith("??") and line.endswith("scratch.txt") for line in porcelain)

    # Windows-safety + cross-platform config applied.
    assert git(local, "config", "core.autocrlf") == "false"

    # Every ref the bootstrap wrote says it was remrun, and from which peer.
    for ref in ("refs/heads/main", "HEAD"):
        subjects = git(local, "reflog", "--format=%gs", ref, "--").splitlines()
        assert subjects
        assert all("remrun git-sync from LOCAL_SIM" in s for s in subjects), subjects


def test_bootstrap_result_reports_counts(bootstrap_repos):
    cfg, local, remote, peer_head = bootstrap_repos
    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", direction="pull",
                                 reporter=Reporter())
    boot = result.bootstrap
    assert boot is not None
    assert boot.head == peer_head
    assert boot.branch == "main"
    assert boot.commits_fetched == 2
    assert boot.modified == 1
    assert boot.untracked == 1
    assert result.as_dict()["bootstrap"]["head"] == peer_head


def test_bootstrap_sets_hooks_path_when_githooks_present(bootstrap_repos, tmp_path, monkeypatch):
    cfg, local, remote, _peer_head = bootstrap_repos
    (local / ".githooks").mkdir()
    empty = tmp_path / "empty.gitconfig"
    empty.write_text("", encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(empty))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(empty))

    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", direction="pull",
                                 reporter=Reporter())
    assert result.bootstrap is not None
    assert result.bootstrap.hooks_path_set is True
    assert git(local, "config", "core.hooksPath") == ".githooks"


def _local_hooks_path(repo):
    return subprocess.run(
        ["git", "config", "--local", "--get", "core.hooksPath"], cwd=repo,
        capture_output=True, text=True, check=False,
    )


@pytest.mark.parametrize("user_config", [
    # Set directly, through an included file, and set to empty on purpose: each is a
    # hooks path git resolves for every repository, which a repository-level setting
    # would silently replace.
    "[core]\n\thooksPath = /example/user-hooks\n",
    "[include]\n\tpath = {included}\n",
    "[core]\n\thooksPath =\n",
], ids=["direct", "include", "empty"])
def test_bootstrap_keeps_a_user_wide_hooks_path_in_charge(
    bootstrap_repos, tmp_path, monkeypatch, user_config,
):
    cfg, local, remote, _peer_head = bootstrap_repos
    (local / ".githooks").mkdir()
    included = tmp_path / "included.gitconfig"
    included.write_text("[core]\n\thooksPath = /example/user-hooks\n", encoding="utf-8")
    user = tmp_path / "user.gitconfig"
    user.write_text(user_config.format(included=included.as_posix()), encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(user))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(tmp_path / "no-system.gitconfig"))

    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", direction="pull",
                                 reporter=Reporter())
    assert result.bootstrap is not None
    assert result.bootstrap.hooks_path_set is False
    assert _local_hooks_path(local).returncode == 1


def test_bootstrap_resolves_the_hooks_path_on_the_peers_branch(
    bootstrap_repos, tmp_path, monkeypatch,
):
    # A hooks path included only on the branch the peer is on is not visible right
    # after `git init` (another default branch), only once that branch is checked out.
    cfg, local, remote, _peer_head = bootstrap_repos
    (local / ".githooks").mkdir()
    included = tmp_path / "included.gitconfig"
    included.write_text("[core]\n\thooksPath = /example/user-hooks\n", encoding="utf-8")
    user = tmp_path / "user.gitconfig"
    user.write_text(
        "[init]\n\tdefaultBranch = placeholder\n"
        f'[includeIf "onbranch:main"]\n\tpath = {included.as_posix()}\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(user))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(tmp_path / "no-system.gitconfig"))

    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", direction="pull",
                                 reporter=Reporter())
    assert result.bootstrap is not None and result.bootstrap.branch == "main"
    assert result.bootstrap.hooks_path_set is False
    assert _local_hooks_path(local).returncode == 1


def test_only_remruns_own_git_config_calls_drop_git_config(tmp_path, monkeypatch):
    # Hooks that git runs for other commands see the caller's environment unchanged.
    from remrun import gitsync

    seen = {}

    def fake_run(argv, **kwargs):
        seen[argv[1]] = kwargs["env"]
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setenv("GIT_CONFIG", str(tmp_path / "elsewhere.gitconfig"))
    monkeypatch.setattr(gitsync.subprocess, "run", fake_run)
    gitsync._local_git(tmp_path, ["config", "--get", "core.hooksPath"])
    gitsync._local_git(tmp_path, ["merge", "--ff-only", "peer"])
    assert "GIT_CONFIG" not in seen["config"]
    assert seen["merge"]["GIT_CONFIG"] == str(tmp_path / "elsewhere.gitconfig")


def test_bootstrap_writes_its_settings_into_the_repository_even_with_git_config_set(
    bootstrap_repos, tmp_path, monkeypatch,
):
    # GIT_CONFIG sends a bare `git config` to another file: the repository's own
    # settings must still land in it, and that file must not decide the hooks path.
    cfg, local, remote, _peer_head = bootstrap_repos
    (local / ".githooks").mkdir()
    empty = tmp_path / "empty.gitconfig"
    empty.write_text("", encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(empty))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(empty))
    elsewhere = tmp_path / "elsewhere.gitconfig"
    elsewhere.write_text("[core]\n\thooksPath = /example/elsewhere\n", encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG", str(elsewhere))

    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", direction="pull",
                                 reporter=Reporter())
    assert result.bootstrap is not None
    assert result.bootstrap.hooks_path_set is True
    assert elsewhere.read_text(encoding="utf-8") == "[core]\n\thooksPath = /example/elsewhere\n"
    monkeypatch.delenv("GIT_CONFIG")
    assert git(local, "config", "--local", "core.autocrlf") == "false"
    assert _local_hooks_path(local).stdout.strip() == ".githooks"


def test_bootstrap_dry_run_creates_no_repo(bootstrap_repos):
    cfg, local, remote, peer_head = bootstrap_repos
    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", direction="pull",
                                 dry_run=True, reporter=Reporter())
    assert not (local / ".git").exists()
    assert result.bootstrap is not None
    assert result.bootstrap.head == peer_head


def test_bootstrap_push_only_refuses_repoless(bootstrap_repos):
    cfg, local, remote, _peer_head = bootstrap_repos
    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter())
    assert rc == EXIT_INFRA
    assert not (local / ".git").exists()


def test_bootstrap_flag_rejects_existing_repo(repos):
    cfg, local, _remote = repos
    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="pull", bootstrap=True,
                      reporter=Reporter())
    assert rc == EXIT_INFRA


def test_bootstrap_empty_peer_reports_cleanly(tmp_path, monkeypatch):
    local_base = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    local = local_base / "demo"
    remote = remote_base / "demo"
    local.mkdir(parents=True)
    remote.mkdir(parents=True)
    (local / "work.txt").write_text("local work", encoding="utf-8")
    # Peer is an unborn repo: initialized, no commits.
    subprocess.run(["git", "init", "-b", "main"], cwd=str(remote), check=True,
                   capture_output=True, text=True)

    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim", "os": "posix",
        "project_root": posix(remote_base), "cache_root": posix(tmp_path / "cache"),
    })
    cfg = RemrunConfig(
        repo_root=tmp_path / "remrun", defaults={}, devices={"LOCAL_SIM": device},
        project_roots={"default": posix(local_base), "windows": posix(local_base),
                       "macos": posix(local_base)},
    )
    monkeypatch.chdir(local)

    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())
    assert rc == EXIT_INFRA
    assert not (local / ".git").exists()  # no half-initialized repo left behind


def test_branch_scoped_bootstrap_fetches_only_named_branch(bootstrap_repos):
    cfg, local, remote, _peer_head = bootstrap_repos
    git(remote, "checkout", "-b", "side")
    side_head = commit(remote, "side.txt", "side")
    git(remote, "checkout", "main")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", branch="side",
        reporter=Reporter(),
    )

    assert result.bootstrap is not None
    assert result.bootstrap.branch == "side"
    assert result.bootstrap.head == side_head
    assert git(local, "rev-parse", "--abbrev-ref", "HEAD") == "side"
    assert subprocess.run(
        ["git", "show-ref", "--verify", "--quiet", "refs/heads/main"],
        cwd=str(local), capture_output=True, text=True,
    ).returncode != 0


def test_bootstrap_recovers_existing_unborn_repo(bootstrap_repos):
    cfg, local, _remote, peer_head = bootstrap_repos
    subprocess.run(["git", "init", "-b", "master"], cwd=str(local), check=True,
                   capture_output=True, text=True)

    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert rc == EXIT_OK
    assert git(local, "rev-parse", "HEAD") == peer_head
    assert git(local, "rev-parse", "--abbrev-ref", "HEAD") == "main"
    assert git(local, "rev-list", "--count", "HEAD") == "2"
    assert (local / "base.txt").read_text(encoding="utf-8") == "LOCAL UNCOMMITTED EDIT"


def test_bootstrap_missing_bundle_cannot_report_success(bootstrap_repos, monkeypatch):
    cfg, local, _remote, _peer_head = bootstrap_repos

    def omit_bundle(_self, _remote_path, _local_path):
        return None

    monkeypatch.setattr(LocalSimTransport, "pull_file", omit_bundle)

    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert rc != EXIT_OK
    assert not (local / ".git").exists()


def test_interrupted_bootstrap_removes_git_dir_it_created(bootstrap_repos, monkeypatch):
    cfg, local, _remote, _peer_head = bootstrap_repos

    def interrupt_pull(_self, _remote_path, _local_path):
        raise KeyboardInterrupt

    monkeypatch.setattr(LocalSimTransport, "pull_file", interrupt_pull)

    with pytest.raises(KeyboardInterrupt):
        gitsync_module.run_git_sync_result(
            cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert not (local / ".git").exists()


def test_pull_fast_forwards_current_branch(repos):
    cfg, local, remote = repos
    remote_head = commit(remote, "remote.txt", "from remote")

    assert sync(cfg, direction="pull") == EXIT_OK

    assert git(local, "rev-parse", "HEAD") == remote_head
    assert (local / "remote.txt").read_text(encoding="utf-8") == "from remote"
    assert git(local, "rev-parse", "refs/remotes/LOCAL_SIM/main") == remote_head


def test_push_fast_forwards_remote_current_branch(repos):
    cfg, local, remote = repos
    local_head = commit(local, "local.txt", "from local")

    assert sync(cfg, direction="push") == EXIT_OK

    assert git(remote, "rev-parse", "HEAD") == local_head
    assert (remote / "local.txt").read_text(encoding="utf-8") == "from local"


def test_both_pulls_then_pushes_when_peer_is_ahead(repos):
    cfg, local, remote = repos
    remote_head = commit(remote, "peer.txt", "peer ahead")

    assert sync(cfg, direction="both") == EXIT_OK

    assert git(local, "rev-parse", "HEAD") == remote_head
    assert git(remote, "rev-parse", "HEAD") == remote_head


def test_divergence_exits_two_and_clobbers_nothing(repos):
    cfg, local, remote = repos
    local_head = commit(local, "local.txt", "local")
    remote_head = commit(remote, "remote.txt", "remote")

    assert sync(cfg, direction="pull") == EXIT_DIVERGED

    assert git(local, "rev-parse", "HEAD") == local_head
    assert git(remote, "rev-parse", "HEAD") == remote_head
    assert git(local, "rev-parse", "refs/remotes/LOCAL_SIM/main") == remote_head
    assert not (local / "remote.txt").exists()


def test_dirty_current_branch_fetches_but_does_not_advance(repos):
    cfg, local, remote = repos
    old_local = git(local, "rev-parse", "HEAD")
    remote_head = commit(remote, "remote.txt", "remote")
    (local / "base.txt").write_text("dirty local edit", encoding="utf-8")

    assert sync(cfg, direction="pull") == EXIT_OK

    assert git(local, "rev-parse", "HEAD") == old_local
    assert git(local, "rev-parse", "refs/remotes/LOCAL_SIM/main") == remote_head
    assert not (local / "remote.txt").exists()


def test_synced_controller_advances_dirty_pull_without_touching_worktree(repos):
    cfg, local, remote = repos
    cfg = replace(cfg, git_sync={"advance_dirty_worktree": True})
    remote_head = commit(remote, "remote.txt", "remote")
    (local / "base.txt").write_text("dirty local edit", encoding="utf-8")
    before = {path.relative_to(local).as_posix(): path.read_bytes()
              for path in local.rglob("*") if path.is_file() and ".git" not in path.parts}

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())
    assert result.exit_code == EXIT_OK

    after = {path.relative_to(local).as_posix(): path.read_bytes()
             for path in local.rglob("*") if path.is_file() and ".git" not in path.parts}
    assert git(local, "rev-parse", "HEAD") == remote_head
    assert after == before
    assert (local / "base.txt").read_text(encoding="utf-8") == "dirty local edit"
    assert not (local / "remote.txt").exists()
    assert "local worktree remains dirty" in result.pulled[0].detail
    assert "do not treat it as a clean checkout" in result.pulled[0].detail
    assert "remrun git-sync from LOCAL_SIM" in reflog_subject(local, "main")


def test_untracked_litter_does_not_block_fast_forward(repos):
    cfg, local, remote = repos
    local_head = commit(local, "local.txt", "from local")
    (remote / ".DS_Store").write_text("platform litter", encoding="utf-8")

    assert sync(cfg, direction="push") == EXIT_OK

    assert git(remote, "rev-parse", "HEAD") == local_head
    assert (remote / ".DS_Store").read_text(encoding="utf-8") == "platform litter"


def test_push_dirty_remote_is_skipped_by_default(repos):
    cfg, local, remote = repos
    old_remote = git(remote, "rev-parse", "HEAD")
    local_head = commit(local, "local.txt", "from local")
    (remote / "base.txt").write_text("remote uncommitted edit", encoding="utf-8")

    assert sync(cfg, direction="push") == EXIT_OK

    assert git(remote, "rev-parse", "HEAD") == old_remote
    assert git(remote, "cat-file", "-t", local_head) == "commit"  # fetch completed
    assert (remote / "base.txt").read_text(encoding="utf-8") == "remote uncommitted edit"


def test_history_hub_advances_dirty_remote_without_touching_worktree(repos):
    cfg, local, remote = repos
    cfg = replace(cfg, git_sync={"advance_dirty_worktree": True})
    local_head = commit(local, "local.txt", "from local")
    (remote / "base.txt").write_text("remote uncommitted edit", encoding="utf-8")
    before = {path.relative_to(remote).as_posix(): path.read_bytes()
              for path in remote.rglob("*") if path.is_file() and ".git" not in path.parts}

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter())
    assert result.exit_code == EXIT_OK

    after = {path.relative_to(remote).as_posix(): path.read_bytes()
             for path in remote.rglob("*") if path.is_file() and ".git" not in path.parts}
    assert git(remote, "rev-parse", "HEAD") == local_head
    assert after == before  # reset --mixed changed HEAD/index only
    assert (remote / "base.txt").read_text(encoding="utf-8") == "remote uncommitted edit"
    assert not (remote / "local.txt").exists()  # Syncthing may deliver it later
    assert "remote worktree remains dirty" in result.pushed[0].detail
    assert "do not treat it as a clean checkout" in result.pushed[0].detail
    assert f"remrun git-sync from {LOCAL_NS}" in reflog_subject(remote, "main")


def test_dry_run_does_not_fetch_or_fast_forward(repos):
    cfg, local, remote = repos
    old_local = git(local, "rev-parse", "HEAD")
    remote_head = commit(remote, "remote.txt", "remote")

    assert sync(cfg, direction="pull", dry_run=True) == EXIT_OK

    assert git(local, "rev-parse", "HEAD") == old_local
    assert git(remote, "rev-parse", "HEAD") == remote_head
    assert subprocess.run(["git", "rev-parse", "--verify", "refs/remotes/LOCAL_SIM/main"],
                          cwd=str(local), capture_output=True, text=True).returncode != 0


def test_status_reports_peer_state_without_mutating_refs(repos):
    cfg, local, remote = repos
    remote_head = commit(remote, "remote.txt", "remote")

    status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())

    assert status.exit_code == EXIT_OK
    assert status.branches[0].branch == "main"
    assert status.branches[0].state == "would_fast_forward"
    assert status.branches[0].new == remote_head
    assert status.local_history_present is True
    assert status.local_dirty_summary.as_dict() == {
        "tracked": 0, "content": 0, "mode_only": 0, "untracked": 0,
    }
    assert subprocess.run(["git", "rev-parse", "--verify", "refs/remotes/LOCAL_SIM/main"],
                          cwd=str(local), capture_output=True, text=True).returncode != 0


def test_status_reports_repoless_peer_without_creating_git_metadata(bootstrap_repos):
    cfg, local, _remote, peer_head = bootstrap_repos
    assert not (local / ".git").exists()

    status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())

    assert status.exit_code == EXIT_OK
    assert status.local_history_present is False
    assert status.local_dirty is False
    assert status.hook_installed is False
    assert [(a.branch, a.state, a.new) for a in status.branches] == [
        ("main", "bootstrap_available", peer_head),
    ]
    assert not (local / ".git").exists()


def test_dirty_summary_distinguishes_content_mode_and_untracked():
    summary = _parse_dirty_summary(
        " M content.py\n M mode.py\n?? scratch.txt\n",
        "2\t1\tcontent.py\n0\t0\tmode.py\n",
        " mode change 100644 => 100755 mode.py\n",
    )
    assert summary.as_dict() == {
        "tracked": 2, "content": 1, "mode_only": 1, "untracked": 1,
    }


def test_status_reports_divergence_exit_two(repos):
    cfg, _local, remote = repos
    commit(Path.cwd(), "local.txt", "local")
    commit(remote, "remote.txt", "remote")

    assert run_git_sync_status(cfg, device_name="LOCAL_SIM", reporter=Reporter()) == EXIT_DIVERGED


def test_branch_option_limits_fast_forward(repos):
    cfg, local, remote = repos
    git(local, "checkout", "-b", "side")
    commit(local, "side.txt", "side base")
    git(local, "checkout", "main")
    subprocess.run(["git", "fetch", str(local), "side:side"], cwd=str(remote), check=True,
                   capture_output=True, text=True)
    git(remote, "checkout", "side")
    side_head = commit(remote, "side-remote.txt", "side remote")
    git(remote, "checkout", "main")
    main_head = commit(remote, "main-remote.txt", "main remote")

    assert sync(cfg, direction="pull", branch="side") == EXIT_OK

    assert git(local, "rev-parse", "side") == side_head
    assert git(local, "rev-parse", "main") != main_head
    assert subprocess.run(
        ["git", "rev-parse", "--verify", "refs/remotes/LOCAL_SIM/main"],
        cwd=str(local), capture_output=True, text=True,
    ).returncode != 0


def test_branch_option_limits_push_bundle_and_remote_fetch(repos):
    cfg, local, remote = repos
    git(local, "checkout", "-b", "side")
    commit(local, "side-base.txt", "side base")
    git(local, "checkout", "main")
    subprocess.run(
        ["git", "fetch", str(local), "side:side"], cwd=str(remote), check=True,
        capture_output=True, text=True,
    )
    git(local, "checkout", "side")
    side_head = commit(local, "side.txt", "side")
    git(local, "checkout", "main")
    main_head = commit(local, "main.txt", "main")

    assert sync(cfg, direction="push", branch="side") == EXIT_OK

    assert git(remote, "rev-parse", "side") == side_head
    assert git(remote, "rev-parse", "main") != main_head
    local_ns = _ref_namespace(socket.gethostname() or "LOCAL")
    assert subprocess.run(
        ["git", "rev-parse", "--verify", f"refs/remotes/{local_ns}/main"],
        cwd=str(remote), capture_output=True, text=True,
    ).returncode != 0


def test_status_branch_scope_uses_single_branch_bundle_and_fetch(repos, monkeypatch):
    cfg, _local, _remote = repos
    remote_calls = []
    local_calls = []
    real_remote = gitsync_module._remote_git_ok
    real_local = gitsync_module._local_git_ok

    def record_remote(transport, cwd, args):
        remote_calls.append(list(args))
        return real_remote(transport, cwd, args)

    def record_local(cwd, args):
        local_calls.append(list(args))
        return real_local(cwd, args)

    monkeypatch.setattr(gitsync_module, "_remote_git_ok", record_remote)
    monkeypatch.setattr(gitsync_module, "_local_git_ok", record_local)

    status = git_sync_status_result(
        cfg, device_name="LOCAL_SIM", branch="main", reporter=Reporter(),
    )

    assert status.exit_code == EXIT_OK
    bundle = next(args for args in remote_calls if args[:2] == ["bundle", "create"])
    assert "refs/heads/main" in bundle
    assert "--branches" not in bundle
    fetch = next(args for args in local_calls if args and args[0] == "fetch")
    assert "+refs/heads/main:refs/remotes/LOCAL_SIM/main" in fetch
    assert not any("refs/heads/*" in arg for arg in fetch)


def test_install_hook_uses_project_config_peers(repos):
    cfg, local, _remote = repos
    cfgdir = local / "do" / "remrun"
    cfgdir.mkdir(parents=True)
    (cfgdir / "remrun.toml").write_text('[git_sync]\npeers = ["LOCAL_SIM"]\n',
                                        encoding="utf-8")

    assert install_git_sync_hook(cfg, reporter=Reporter()) == EXIT_OK

    hook = local / ".git" / "hooks" / "post-commit"
    text = hook.read_text(encoding="utf-8")
    assert "remrun git-sync hook" in text
    assert "git-sync LOCAL_SIM --push --quiet" in text
    assert "gitsync-hook/demo.log" in text.replace("\\", "/")
    assert "tail -c 65536" in text


def test_install_hook_keeps_the_stable_interpreter_link_and_status_flags_a_vanished_one(
    repos, tmp_path, monkeypatch, capsys
):
    """A package manager upgrade removes its versioned install folder. The hook must
    name the stable link Python reports, and status must say when the interpreter a
    hook names is gone, because the hook itself fails silently on every commit."""
    cfg, local, _remote = repos
    real = Path(os.path.realpath(sys.executable))
    link_dir = tmp_path / "stable-bin"
    link_dir.mkdir()
    link = link_dir / "python3"
    link.symlink_to(real)
    monkeypatch.setattr(gitsync_module.sys, "executable", str(link))

    assert install_git_sync_hook(cfg, device_name="LOCAL_SIM", reporter=Reporter()) == EXIT_OK
    text = (local / ".git" / "hooks" / "post-commit").read_text(encoding="utf-8")
    assert str(link).replace("\\", "/") in text.replace("\\", "/")
    assert str(real).replace("\\", "/") not in text.replace("\\", "/")

    status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())
    assert status.hook_installed is True
    assert status.hook_interpreter_ok is True

    link.unlink()  # the upgrade removed what the hook names
    capsys.readouterr()
    status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())
    assert status.hook_installed is True
    assert status.hook_interpreter_ok is False
    assert status.as_dict()["hook_interpreter_ok"] is False
    assert "git_sync_hook_broken" in capsys.readouterr().err


def test_install_hook_uses_global_git_sync_peers(repos):
    cfg, local, _remote = repos
    cfg = replace(cfg, git_sync={"peers": ["LOCAL_SIM"]})

    assert install_git_sync_hook(cfg, reporter=Reporter()) == EXIT_OK

    hook = local / ".git" / "hooks" / "post-commit"
    assert "git-sync LOCAL_SIM --push --quiet" in hook.read_text(encoding="utf-8")


def test_install_hook_backs_up_and_uninstall_restores_existing_hook(repos):
    cfg, local, _remote = repos
    hook = local / ".git" / "hooks" / "post-commit"
    hook.write_text("#!/bin/sh\necho prior\n", encoding="utf-8")

    assert install_git_sync_hook(cfg, device_name="LOCAL_SIM", reporter=Reporter()) == EXIT_OK

    backup = local / ".git" / "hooks" / "post-commit.remrun-backup"
    assert backup.read_text(encoding="utf-8") == "#!/bin/sh\necho prior\n"
    assert "git-sync LOCAL_SIM --push --quiet" in hook.read_text(encoding="utf-8")

    assert uninstall_git_sync_hook(cfg, reporter=Reporter()) == EXIT_OK

    assert hook.read_text(encoding="utf-8") == "#!/bin/sh\necho prior\n"
    assert not backup.exists()


def test_uninstall_hook_removes_managed_hook_without_backup(repos):
    cfg, local, _remote = repos

    assert install_git_sync_hook(cfg, device_name="LOCAL_SIM", reporter=Reporter()) == EXIT_OK
    assert uninstall_git_sync_hook(cfg, reporter=Reporter()) == EXIT_OK

    assert not (local / ".git" / "hooks" / "post-commit").exists()


@pytest.mark.parametrize("local_os_key", ["macos", "windows"])
def test_repoless_broader_roots_preserve_leaf_for_status_and_pull(
    tmp_path, monkeypatch, local_os_key
):
    local_sync_root = tmp_path / "local"
    local_run_root = local_sync_root / "proj"
    local = local_run_root / "fixture-project"
    remote_sync_root = tmp_path / "remote"
    remote_run_root = remote_sync_root / "proj"
    remote = remote_run_root / "fixture-project"
    local.mkdir(parents=True)
    remote.mkdir(parents=True)
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    monkeypatch.setattr("remrun.project.current_os_key", lambda: local_os_key)

    subprocess.run(
        ["git", "init", "-b", "main"], cwd=str(remote), check=True,
        capture_output=True, text=True,
    )
    git(remote, "config", "user.email", "remrun-test@example.invalid")
    git(remote, "config", "user.name", "remrun Test")
    peer_head = commit(remote, "base.txt", "peer bytes")

    (local / "base.txt").write_text("local edited bytes", encoding="utf-8")
    (local / "scratch.txt").write_text("local-only", encoding="utf-8")
    before = {
        path.relative_to(local).as_posix(): path.read_bytes()
        for path in local.rglob("*") if path.is_file()
    }

    remote_os = "peer-test"
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim",
        "os": remote_os,
        "project_root": posix(remote_run_root),
        "cache_root": posix(tmp_path / "cache"),
    })
    cfg = RemrunConfig(
        repo_root=tmp_path / "tool",
        defaults={},
        devices={"LOCAL_SIM": device},
        project_roots={
            local_os_key: posix(local_run_root),
            "default": posix(local_run_root),
        },
        git_sync={
            "project_roots": {
                local_os_key: posix(local_sync_root),
                remote_os: posix(remote_sync_root),
                "default": posix(local_sync_root),
            },
        },
    )
    monkeypatch.chdir(local)

    status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())

    assert status.local_project == str(local)
    assert Path(status.remote_project) == remote
    assert status.local_history_present is False
    assert not (local / ".git").exists()
    assert {
        path.relative_to(local).as_posix(): path.read_bytes()
        for path in local.rglob("*") if path.is_file()
    } == before

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter()
    )

    assert result.local_project == str(local)
    assert Path(result.remote_project) == remote
    assert result.bootstrap is not None
    assert result.bootstrap.head == peer_head
    after = {
        path.relative_to(local).as_posix(): path.read_bytes()
        for path in local.rglob("*")
        if path.is_file() and ".git" not in path.parts
    }
    assert after == before


class _RemoteRepoProbeTransport:
    def __init__(self, *, old_result: ExecResult, new_result: ExecResult) -> None:
        self.old_result = old_result
        self.new_result = new_result
        self.calls: list[tuple[list[str], str]] = []

    def exec(self, command, cwd, **_kwargs):
        self.calls.append((list(command), cwd))
        if command == ["git", "rev-parse", "--is-inside-work-tree"]:
            return self.old_result
        return self.new_result


def test_remote_repo_probe_rejects_real_mapped_child_of_parent_repo(tmp_path):
    parent = tmp_path / "parent"
    child = parent / "child"
    child.mkdir(parents=True)
    subprocess.run(
        ["git", "init", "-b", "main"], cwd=str(parent), check=True,
        capture_output=True, text=True,
    )
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim",
        "os": "posix",
        "project_root": posix(tmp_path),
        "cache_root": posix(tmp_path / "cache"),
    })

    with pytest.raises(GitSyncError, match="inside a parent repository"):
        _ensure_remote_git_repo(LocalSimTransport(device), str(child))


def test_remote_repo_probe_accepts_login_shell_chatter_before_git_output():
    remote_root = "/srv/projects/example"
    transport = _RemoteRepoProbeTransport(
        old_result=ExecResult(0, "profile banner\ntrue\n", ""),
        new_result=ExecResult(
            0,
            "profile banner\n\n/srv/projects/example\n",
            "",
        ),
    )

    _ensure_remote_git_repo(transport, remote_root)

    assert transport.calls == [(
        ["git", "rev-parse", "--show-prefix", "--show-toplevel"],
        remote_root,
    )]


@pytest.mark.parametrize(
    ("result", "reason"),
    [
        (ExecResult(127, "", "git: command not found\n"), "git command failed"),
        (ExecResult(0, "profile output only\n", ""), "git returned unexpected output"),
    ],
)
def test_remote_repo_probe_diagnostics_classify_execution_and_output_failures(
    result, reason
):
    remote_root = "/srv/projects/example"
    transport = _RemoteRepoProbeTransport(old_result=result, new_result=result)

    with pytest.raises(GitSyncError) as exc_info:
        _ensure_remote_git_repo(transport, remote_root)

    message = str(exc_info.value)
    assert f"reason={reason}" in message
    assert f"stdout_raw={json.dumps(result.stdout)}" in message
    assert f"stderr_raw={json.dumps(result.stderr)}" in message


def test_remote_repo_probe_rejects_parent_repo_and_retains_raw_diagnostics():
    remote_root = "/srv/projects/example"
    argv = ["git", "rev-parse", "--show-prefix", "--show-toplevel"]
    stdout = "example/\n/srv/projects\n"
    stderr = "remote warning\n"
    transport = _RemoteRepoProbeTransport(
        old_result=ExecResult(0, "true\n", ""),
        new_result=ExecResult(0, stdout, stderr),
    )

    with pytest.raises(GitSyncError) as exc_info:
        _ensure_remote_git_repo(transport, remote_root)

    message = str(exc_info.value)
    assert "mapped cwd is inside a parent repository" in message
    assert f"cwd={json.dumps(remote_root)}" in message
    assert f"argv={json.dumps(argv)}" in message
    assert "exit_code=0" in message
    assert f"stdout_raw={json.dumps(stdout)}" in message
    assert f"stderr_raw={json.dumps(stderr)}" in message


def test_branch_scoped_missing_remote_source_preserves_status_pull_and_tags(repos):
    cfg, local, remote = repos
    git(local, "checkout", "-b", "side")
    commit(local, "side-local.txt", "local side")
    git(local, "checkout", "main")
    git(remote, "tag", "remote-tag")

    status = git_sync_status_result(
        cfg, device_name="LOCAL_SIM", branch="side", reporter=Reporter(),
    )
    assert [(a.branch, a.state) for a in status.branches] == [
        ("side", "missing_peer_ref"),
    ]

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", branch="side",
        reporter=Reporter(),
    )
    assert [(a.branch, a.state) for a in result.pulled] == [
        ("side", "skipped_missing_peer_ref"),
    ]
    assert git(local, "tag", "--list", "remote-tag") == "remote-tag"
    assert subprocess.run(
        ["git", "show-ref", "--verify", "--quiet", "refs/remotes/LOCAL_SIM/main"],
        cwd=str(local), capture_output=True, text=True,
    ).returncode != 0


def test_branch_scoped_missing_local_source_preserves_push_and_tags(repos):
    cfg, local, remote = repos
    git(remote, "checkout", "-b", "side")
    commit(remote, "side-remote.txt", "remote side")
    git(remote, "checkout", "main")
    git(local, "tag", "local-tag")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="push", branch="side",
        reporter=Reporter(),
    )
    assert [(a.branch, a.state) for a in result.pushed] == [
        ("side", "skipped_missing_peer_ref"),
    ]
    assert git(remote, "tag", "--list", "local-tag") == "local-tag"
    local_ns = _ref_namespace(socket.gethostname() or "LOCAL")
    assert subprocess.run(
        ["git", "show-ref", "--verify", "--quiet", f"refs/remotes/{local_ns}/main"],
        cwd=str(remote), capture_output=True, text=True,
    ).returncode != 0


@pytest.mark.parametrize("branch", ["", "bad..name", "bad name", "*"])
def test_branch_is_validated_before_transport(repos, monkeypatch, branch):
    cfg, _local, _remote = repos
    calls = []

    def unexpected_transport(*_args, **_kwargs):
        calls.append(True)
        raise AssertionError("invalid branch must fail before transport")

    monkeypatch.setattr(gitsync_module, "make_transport", unexpected_transport)

    with pytest.raises(GitSyncError) as exc_info:
        run_git_sync_result(
            cfg, device_name="LOCAL_SIM", direction="pull", branch=branch,
            reporter=Reporter(),
        )
    assert exc_info.value.exit_code == gitsync_module.EXIT_INTERNAL
    assert not calls

    with pytest.raises(GitSyncError) as exc_info:
        git_sync_status_result(
            cfg, device_name="LOCAL_SIM", branch=branch, reporter=Reporter(),
        )
    assert exc_info.value.exit_code == gitsync_module.EXIT_INTERNAL
    assert not calls


def test_branch_scoped_bootstrap_uses_named_branch_when_peer_head_is_invalid(
    bootstrap_repos,
):
    cfg, local, remote, _peer_head = bootstrap_repos
    git(remote, "branch", "side")
    side_head = git(remote, "rev-parse", "refs/heads/side")
    git(remote, "tag", "peer-tag", side_head)
    (remote / ".git" / "HEAD").write_text("ref: refs/heads/missing\n", encoding="utf-8")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", branch="side",
        reporter=Reporter(),
    )

    assert result.bootstrap is not None
    assert result.bootstrap.branch == "side"
    assert result.bootstrap.head == side_head
    assert git(local, "rev-parse", "HEAD") == side_head
    assert git(local, "tag", "--list", "peer-tag") == "peer-tag"


def test_pull_does_not_move_a_rewound_lane_back_onto_the_commit_it_pushed(repos, tmp_path):
    """The field incident: a lane in a linked worktree commits C, the commit hook pushes
    C to the hub, the lane runs `git reset --hard HEAD~1`, and the next git-sync must not
    put the lane back on C behind that worktree's index and files."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    git(local, "branch", "lane")
    git(remote, "branch", "lane")
    lane_wt = tmp_path / "lane-wt"
    git(local, "worktree", "add", "-q", str(lane_wt), "lane")
    git(lane_wt, "config", "user.email", "remrun-test@example.invalid")
    git(lane_wt, "config", "user.name", "remrun Test")
    pushed = commit(lane_wt, "temp.txt", "temporary")
    assert sync(cfg, direction="push") == EXIT_OK  # what the post-commit hook runs
    assert git(remote, "rev-parse", "lane") == pushed
    git(lane_wt, "reset", "-q", "--hard", "HEAD~1")

    result = run_git_sync_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())

    assert result.exit_code == EXIT_OK
    assert git(local, "rev-parse", "lane") == base
    assert git(lane_wt, "status", "--porcelain") == ""
    assert not (lane_wt / "temp.txt").exists()
    lane = next(a for a in result.pulled if a.branch == "lane")
    assert lane.state == "skipped_checked_out_elsewhere"
    assert "'lane-wt'" in lane.detail
    assert str(tmp_path) not in lane.detail
    assert lane.state in {a["state"] for a in result.as_dict()["skipped"]}


def test_deliberately_rewound_branch_is_not_fast_forwarded_again(repos, capsys):
    """A branch that held the peer tip and was moved back off it is a decision the user
    made; fast-forwarding it again would silently resurrect the discarded commit."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    git(local, "branch", "side")
    git(remote, "branch", "side")
    commit(local, "temp.txt", "temporary")
    commit_on(local, "side", "side-temp.txt", "temporary")
    assert sync(cfg, direction="push") == EXIT_OK
    git(local, "reset", "-q", "--hard", "HEAD~1")   # the checked-out branch
    git(local, "branch", "-f", "side", base)        # a branch that is not checked out

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert result.exit_code == EXIT_OK
    assert git(local, "rev-parse", "main") == base
    assert git(local, "rev-parse", "side") == base
    assert not (local / "temp.txt").exists()
    assert {a.branch: a.state for a in result.pulled} == {
        "main": "skipped_local_rewind", "side": "skipped_local_rewind",
    }
    detail = result.pulled[0].detail
    assert "git merge --ff-only refs/remotes/LOCAL_SIM/main" in detail
    assert "reset the peer's branch" in detail
    assert {a["branch"] for a in result.as_dict()["skipped"]} == {"main", "side"}

    capsys.readouterr()
    assert run_git_sync_status(
        cfg, device_name="LOCAL_SIM", reporter=Reporter(), as_json=True) == EXIT_OK
    status = json.loads(capsys.readouterr().out)
    assert {b["branch"]: b["state"] for b in status["branches"]} == {
        "main": "local_rewind", "side": "local_rewind",
    }


def test_rewind_holds_when_the_peer_builds_on_the_dropped_commit_until_the_user_merges(repos):
    """Installing the peer's next commit D would bring the dropped commit C back with
    it. Only the user's own `git merge --ff-only` accepts C again, and after that
    ordinary syncing resumes."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    commit(local, "temp.txt", "temporary")
    assert sync(cfg, direction="push") == EXIT_OK
    git(local, "reset", "-q", "--hard", "HEAD~1")
    peer_next = commit(remote, "next.txt", "built on the dropped commit")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert [(a.branch, a.state) for a in result.pulled] == [("main", "skipped_local_rewind")]
    assert git(local, "rev-parse", "main") == base
    assert not (local / "temp.txt").exists()

    git(local, "merge", "-q", "--ff-only", "refs/remotes/LOCAL_SIM/main")  # the user accepts
    assert git(local, "rev-parse", "main") == peer_next
    later = commit(remote, "later.txt", "after acceptance")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert [(a.branch, a.state) for a in result.pulled] == [("main", "fast_forwarded")]
    assert git(local, "rev-parse", "main") == later


def test_rewind_is_caught_after_the_dropped_commits_own_reflog_entry_expired(repos):
    """The branch held C and then C2 on top of it before moving back. With C's own
    entry gone, C2's entry still shows the branch contained C."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    dropped = commit(local, "temp.txt", "temporary")
    assert sync(cfg, direction="push") == EXIT_OK
    commit(local, "more.txt", "local only")
    git(local, "reset", "-q", "--hard", base)
    git(local, "reflog", "delete", "refs/heads/main@{2}")
    assert dropped not in git(local, "reflog", "--format=%H", "refs/heads/main", "--").split()

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert [(a.branch, a.state) for a in result.pulled] == [("main", "skipped_local_rewind")]
    assert git(local, "rev-parse", "main") == base


@pytest.mark.parametrize("side", ["local", "remote"])
def test_branch_checked_out_in_another_worktree_is_never_moved(repos, tmp_path, side):
    """Moving a ref under a linked worktree leaves that worktree's index and files on the
    old commit, so its next commit would silently revert the peer's changes."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    git(local, "branch", "lane")
    git(remote, "branch", "lane")
    if side == "local":
        holder, source, direction = local, remote, "pull"
    else:
        holder, source, direction = remote, local, "push"
    lane_wt = tmp_path / f"{side}-lane-wt"
    git(holder, "worktree", "add", "-q", str(lane_wt), "lane")
    commit_on(source, "lane", "lane.txt", "peer work")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction=direction, reporter=Reporter())

    assert result.exit_code == EXIT_OK
    assert git(holder, "rev-parse", "lane") == base
    assert git(lane_wt, "status", "--porcelain") == ""
    actions = result.pulled if side == "local" else result.pushed
    lane = next(a for a in actions if a.branch == "lane")
    assert lane.state == "skipped_checked_out_elsewhere"
    assert f"'{side}-lane-wt'" in lane.detail
    assert str(tmp_path) not in lane.detail
    if side == "local":
        status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())
        assert {a.branch: a.state for a in status.branches}["lane"] == "checked_out_elsewhere"


def test_behind_branches_still_fast_forward_and_their_reflog_names_remrun(repos):
    """The rewind guard must not block ordinary work: a branch whose reflog holds only
    older commits still advances, and every move says it was remrun and from where."""
    cfg, local, remote = repos
    git(local, "branch", "side")
    git(remote, "branch", "side")
    pushed = commit(local, "local.txt", "local")
    assert sync(cfg, direction="push") == EXIT_OK
    assert git(remote, "rev-parse", "main") == pushed
    assert f"remrun git-sync from {LOCAL_NS}" in reflog_subject(remote, "main")
    main_head = commit(remote, "remote.txt", "remote")
    side_head = commit_on(remote, "side", "side.txt", "side")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert {a.branch: a.state for a in result.pulled} == {
        "main": "fast_forwarded", "side": "fast_forwarded",
    }
    assert git(local, "rev-parse", "main") == main_head
    assert git(local, "rev-parse", "side") == side_head
    assert "remrun git-sync from LOCAL_SIM" in reflog_subject(local, "main")
    assert "remrun git-sync from LOCAL_SIM" in reflog_subject(local, "side")


def test_branch_without_reflog_fast_forwards_and_says_the_rewind_check_was_skipped(repos):
    cfg, local, remote = repos
    git(local, "config", "core.logAllRefUpdates", "false")
    git(local, "branch", "side")
    git(remote, "branch", "side")
    side_head = commit_on(remote, "side", "side.txt", "side")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    side = next(a for a in result.pulled if a.branch == "side")
    assert side.state == "fast_forwarded"
    assert git(local, "rev-parse", "side") == side_head
    assert "no reflog" in side.detail


@pytest.mark.parametrize("seam", ["transfer", "apply"])
def test_branch_moved_during_the_sync_is_reported_and_others_still_sync(
    repos, monkeypatch, seam
):
    """A branch the user moves while git-sync runs keeps the user's value. The skip is
    reported, and it neither aborts nor holds back the other branches."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    for repo in (local, remote):
        git(repo, "branch", "alpha")
        git(repo, "branch", "zeta")
    main_head = commit(remote, "main.txt", "main")
    commit_on(remote, "alpha", "alpha.txt", "alpha")
    zeta_head = commit_on(remote, "zeta", "zeta.txt", "zeta")
    concurrent = git(local, "commit-tree", "-p", base, "-m", "concurrent", f"{base}^{{tree}}")

    def move_alpha() -> None:
        git(local, "update-ref", "refs/heads/alpha", concurrent)

    if seam == "transfer":
        real_pull = LocalSimTransport.pull_file

        def pull_then_move(self, remote_path, local_path, **kwargs):  # noqa: ANN003
            real_pull(self, remote_path, local_path, **kwargs)
            move_alpha()

        monkeypatch.setattr(LocalSimTransport, "pull_file", pull_then_move)
    else:
        real_git = gitsync_module._local_git

        def move_before_update(repo, args, *rest, **kwargs):
            if args[0] == "update-ref" and "refs/heads/alpha" in args:
                move_alpha()
            return real_git(repo, args, *rest, **kwargs)

        monkeypatch.setattr(gitsync_module, "_local_git", move_before_update)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert result.exit_code == EXIT_OK
    assert git(local, "rev-parse", "alpha") == concurrent
    assert git(local, "rev-parse", "main") == main_head
    assert git(local, "rev-parse", "zeta") == zeta_head
    states = {a.branch: a.state for a in result.pulled}
    assert states == {
        "alpha": "skipped_ref_moved", "main": "fast_forwarded", "zeta": "fast_forwarded",
    }
    alpha = next(a for a in result.pulled if a.branch == "alpha")
    assert alpha.old == base
    assert concurrent in alpha.detail


def test_hub_branch_moved_just_before_the_write_is_not_overwritten(repos, monkeypatch):
    """On a dirty hub, a branch someone moves after git-sync's last check keeps its
    new value: the write is a compare-and-swap, not `reset --mixed` to the incoming tip."""
    cfg, local, remote = repos
    cfg = replace(cfg, git_sync={"advance_dirty_worktree": True})
    base = git(remote, "rev-parse", "HEAD")
    commit(local, "local.txt", "from local")
    (remote / "base.txt").write_text("hub edit", encoding="utf-8")
    hub_work = git(remote, "commit-tree", "-p", base, "-m", "hub work", f"{base}^{{tree}}")
    real_git = gitsync_module._remote_git
    moved = []

    def move_before_write(transport, root, args, *rest, **kwargs):
        writes = args[0] in {"merge", "reset"} or (
            args[0] == "update-ref" and "refs/heads/main" in args)
        if writes and not moved:
            moved.append(True)
            git(remote, "update-ref", "refs/heads/main", hub_work)
        return real_git(transport, root, args, *rest, **kwargs)

    monkeypatch.setattr(gitsync_module, "_remote_git", move_before_write)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter())

    assert moved
    assert git(remote, "rev-parse", "main") == hub_work
    assert [(a.branch, a.state) for a in result.pushed] == [("main", "skipped_ref_moved")]
    assert git(remote, "ls-files", "local.txt") == ""
    assert (remote / "base.txt").read_text(encoding="utf-8") == "hub edit"


@pytest.mark.parametrize("seam", ["before_recheck", "inside_merge"])
def test_switching_branches_during_a_pull_is_never_reported_as_a_clean_move(
    repos, monkeypatch, seam
):
    """git merge takes no expected old value. A switch before git-sync's last re-check
    leaves everything alone; a switch in the instant after it, which only git itself
    could close, lets git merge advance the new checkout. That case is reported as
    `error` with what moved, and nothing is moved back behind the user's back."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    git(local, "branch", "spare")
    remote_head = commit(remote, "remote.txt", "from remote")
    real_git = gitsync_module._local_git
    switched = []
    trigger = (lambda args: args[:2] == ["reflog", "show"]) if seam == "before_recheck" \
        else (lambda args: args[0] == "merge")

    def switch_at_seam(repo, args, *rest, **kwargs):
        if trigger(args) and not switched:
            switched.append(True)
            git(local, "checkout", "-q", "spare")
        return real_git(repo, args, *rest, **kwargs)

    monkeypatch.setattr(gitsync_module, "_local_git", switch_at_seam)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert switched
    assert git(local, "symbolic-ref", "--short", "HEAD") == "spare"
    assert git(local, "rev-parse", "main") == base
    main = next(a for a in result.pulled if a.branch == "main")
    if seam == "before_recheck":
        assert main.state == "skipped_ref_moved"
        assert git(local, "rev-parse", "spare") == base
        assert not (local / "remote.txt").exists()
    else:
        assert main.state == "error"
        assert git(local, "rev-parse", "spare") == remote_head  # git merge moved it
        assert "spare" in main.detail and remote_head in main.detail
        assert "nothing was moved back" in main.detail
        assert result.exit_code == gitsync_module.EXIT_TRANSFER


def test_branch_being_rebased_in_another_worktree_is_never_moved(repos, tmp_path):
    """A rebase detaches that worktree's HEAD, so `git worktree list` no longer names
    the branch, but git still refuses to move it until the rebase ends."""
    cfg, local, remote = repos
    git(local, "branch", "lane")
    lane_wt = tmp_path / "rebase-wt"
    git(local, "worktree", "add", "-q", str(lane_wt), "lane")
    lane_tip = commit(lane_wt, "base.txt", "lane edit")
    git(remote, "fetch", "-q", str(local), "lane:lane")
    commit_on(remote, "lane", "peer.txt", "peer work")
    commit(local, "base.txt", "conflicting main edit")
    rebase = subprocess.run(["git", "rebase", "main"], cwd=str(lane_wt),
                            capture_output=True, text=True, check=False)
    assert rebase.returncode != 0  # stopped on the conflict, HEAD detached
    assert "branch refs/heads/lane" not in git(local, "worktree", "list", "--porcelain")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert git(local, "rev-parse", "lane") == lane_tip
    lane = next(a for a in result.pulled if a.branch == "lane")
    assert lane.state == "skipped_checked_out_elsewhere"
    assert "'rebase-wt'" in lane.detail
    assert str(tmp_path) not in lane.detail


def test_current_checkout_listed_under_an_alias_path_still_fast_forwards(
    tmp_path, monkeypatch
):
    """git lists a linked worktree under the path it was registered with, which can be
    an alias of where it is (another letter case on a case-insensitive disk, or a
    symlinked folder). This checkout's branch is the one its HEAD names, so it still
    advances. A hub can be such a worktree; locally remrun needs an explicit opt-in."""
    monkeypatch.setenv("REMRUN_ALLOW_WORKTREE", "1")
    store = tmp_path / "store"
    local_base = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    local = local_base / "demo"
    remote = remote_base / "demo"
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "state"))
    local_base.mkdir(parents=True)
    remote_base.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(store)], check=True)
    for repo in (store,):
        git(repo, "config", "user.email", "remrun-test@example.invalid")
        git(repo, "config", "user.name", "remrun Test")
    commit(store, "base.txt", "base")
    git(store, "worktree", "add", "-q", "-b", "work", str(local))
    subprocess.run(["git", "clone", "-q", str(store), str(remote)], check=True)
    git(remote, "config", "user.email", "remrun-test@example.invalid")
    git(remote, "config", "user.name", "remrun Test")
    git(remote, "branch", "work")
    alias = tmp_path / "alias"
    alias.symlink_to(local_base, target_is_directory=True)
    gitdir = store / ".git" / "worktrees" / "demo" / "gitdir"
    gitdir.write_text(posix(alias / "demo" / ".git") + "\n", encoding="utf-8")
    assert posix(alias / "demo") in git(local, "worktree", "list", "--porcelain")
    peer_head = commit_on(remote, "work", "work.txt", "peer work")
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim", "os": "posix",
        "project_root": posix(remote_base), "cache_root": posix(tmp_path / "cache"),
    })
    cfg = RemrunConfig(
        repo_root=tmp_path / "remrun", defaults={}, devices={"LOCAL_SIM": device},
        project_roots={"default": posix(local_base), "windows": posix(local_base),
                       "macos": posix(local_base)},
    )
    monkeypatch.chdir(local)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert {a.branch: a.state for a in result.pulled}["work"] == "fast_forwarded"
    assert git(local, "rev-parse", "HEAD") == peer_head
    assert (local / "work.txt").read_text(encoding="utf-8") == "peer work"


def test_branch_deleted_during_the_transfer_is_reported_and_others_still_sync(
    repos, monkeypatch
):
    cfg, local, remote = repos
    for repo in (local, remote):
        git(repo, "branch", "alpha")
        git(repo, "branch", "zeta")
    main_head = commit(remote, "main.txt", "main")
    commit_on(remote, "alpha", "alpha.txt", "alpha")
    zeta_head = commit_on(remote, "zeta", "zeta.txt", "zeta")
    real_pull = LocalSimTransport.pull_file

    def pull_then_delete(self, remote_path, local_path, **kwargs):  # noqa: ANN003
        real_pull(self, remote_path, local_path, **kwargs)
        git(local, "branch", "-q", "-D", "alpha")

    monkeypatch.setattr(LocalSimTransport, "pull_file", pull_then_delete)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert result.exit_code == EXIT_OK
    assert {a.branch: a.state for a in result.pulled} == {
        "alpha": "skipped_ref_deleted", "main": "fast_forwarded", "zeta": "fast_forwarded",
    }
    assert git(local, "rev-parse", "main") == main_head
    assert git(local, "rev-parse", "zeta") == zeta_head


def test_branch_name_with_a_unicode_line_separator_syncs(repos):
    """Git accepts U+2028 in a branch name; it must not split the name in two."""
    cfg, local, remote = repos
    name = "topic x"
    git(local, "branch", name)
    git(remote, "branch", name)
    peer_head = commit_on(remote, name, "topic.txt", "topic")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert result.exit_code == EXIT_OK
    assert (name, "fast_forwarded") in [(a.branch, a.state) for a in result.pulled]
    assert git(local, "rev-parse", f"refs/heads/{name}") == peer_head


def test_branch_error_keeps_earlier_moves_and_quiet_output_still_shows_it(
    repos, monkeypatch, capsys
):
    """A git failure on one branch must not hide the moves already made, and the
    post-commit hook runs --quiet, so its log only ever sees what --quiet still prints."""
    cfg, local, remote = repos
    for repo in (local, remote):
        git(repo, "branch", "alpha")
        git(repo, "branch", "zeta")
    alpha_head = commit_on(remote, "alpha", "alpha.txt", "alpha")
    zeta_head = commit_on(remote, "zeta", "zeta.txt", "zeta")
    real_git = gitsync_module._local_git

    def fail_zeta_graph(repo, args, *rest, **kwargs):
        if args[0] == "merge-base" and (zeta_head in args or any("zeta" in a for a in args)):
            return subprocess.CompletedProcess(["git", *args], 128, "", "simulated graph error")
        return real_git(repo, args, *rest, **kwargs)

    monkeypatch.setattr(gitsync_module, "_local_git", fail_zeta_graph)
    capsys.readouterr()

    rc = run_git_sync(cfg, device_name="LOCAL_SIM", direction="pull",
                      reporter=Reporter(quiet=True), as_json=True)

    out, err = capsys.readouterr()
    assert rc == gitsync_module.EXIT_TRANSFER
    report = json.loads(out)
    assert {a["branch"]: a["state"] for a in report["pulled"]} == {
        "alpha": "fast_forwarded", "main": "up_to_date", "zeta": "error",
    }
    assert "simulated graph error" in report["errors"][0]["detail"]
    assert git(local, "rev-parse", "alpha") == alpha_head
    assert "state=error" in err and "simulated graph error" in err
    assert "exit_code=3" in err
    assert "state=fast_forwarded" not in err  # routine progress stays quiet

    assert run_git_sync(cfg, device_name="NO_SUCH_PEER", reporter=Reporter(quiet=True)) != 0
    assert "git_sync_error" in capsys.readouterr().err


def test_clean_pull_keeps_git_merge_semantics(repos):
    """The checked-out branch advances through git merge, so post-merge hooks run and
    ORIG_HEAD records where it was, as for any fast-forward the user makes."""
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    marker = local.parent / "post-merge-ran"
    hook = local / ".git" / "hooks" / "post-merge"
    hook.write_text(f"#!/bin/sh\necho ran > {shlex.quote(posix(marker))}\n", encoding="utf-8")
    hook.chmod(0o755)
    remote_head = commit(remote, "remote.txt", "from remote")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert [(a.branch, a.state) for a in result.pulled] == [("main", "fast_forwarded")]
    assert git(local, "rev-parse", "HEAD") == remote_head
    assert marker.exists()
    assert git(local, "rev-parse", "ORIG_HEAD") == base
    assert "remrun git-sync from LOCAL_SIM" in reflog_subject(local, "main")


def test_post_merge_worktree_occupancy_is_rechecked_for_later_branches(repos, tmp_path):
    """Occupancy is observed again before each branch moves. A post-merge hook that runs
    while an earlier branch advances can check a later branch out in a new worktree; that
    branch must then be left alone, not moved under the new worktree's files and index."""
    cfg, local, remote = repos
    git(local, "branch", "side")
    git(remote, "fetch", "-q", str(local), "side:side")
    side_tip = git(local, "rev-parse", "side")
    commit(remote, "main-peer.txt", "main peer work")
    commit_on(remote, "side", "side-peer.txt", "side peer work")
    side_wt = tmp_path / "side-wt"
    hook = local / ".git" / "hooks" / "post-merge"
    hook.write_text(
        "#!/bin/sh\nunset GIT_INDEX_FILE\n"
        f"git -C {shlex.quote(posix(local))} worktree add -q {shlex.quote(posix(side_wt))} side\n",
        encoding="utf-8",
    )
    hook.chmod(0o755)

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    states = {a.branch: a.state for a in result.pulled}
    assert states["main"] == "fast_forwarded"
    assert side_wt.is_dir()
    assert git(local, "rev-parse", "side") == side_tip
    assert states["side"] == "skipped_checked_out_elsewhere"
    assert git(side_wt, "status", "--porcelain") == ""


def test_branch_being_bisected_in_another_worktree_is_never_moved(repos, tmp_path):
    cfg, local, remote = repos
    base = git(local, "rev-parse", "HEAD")
    commit(local, "two.txt", "2")
    commit(local, "three.txt", "3")
    git(local, "branch", "bis")
    git(remote, "fetch", "-q", str(local), "bis:bis")
    bis_tip = git(local, "rev-parse", "bis")
    commit_on(remote, "bis", "peer.txt", "peer work")
    bisect_wt = tmp_path / "bisect-wt"
    git(local, "worktree", "add", "-q", str(bisect_wt), "bis")
    git(bisect_wt, "bisect", "start", "bis", base)  # checks out a midpoint, detached
    assert "branch refs/heads/bis" not in git(local, "worktree", "list", "--porcelain")

    result = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="pull", reporter=Reporter())

    assert git(local, "rev-parse", "bis") == bis_tip
    bis = next(a for a in result.pulled if a.branch == "bis")
    assert bis.state == "skipped_checked_out_elsewhere"
    assert "'bisect-wt'" in bis.detail


def test_status_leaves_git_metadata_byte_identical(repos, tmp_path):
    """--status promises to change nothing: no index refresh, no ref transaction, no
    lockfile, even with a stale index, a rebase in progress and a branch to examine."""
    cfg, local, remote = repos
    git(local, "branch", "side")
    git(remote, "branch", "side")
    commit_on(remote, "side", "side.txt", "peer side")
    git(local, "branch", "lane")
    lane_wt = tmp_path / "rebase-wt"
    git(local, "worktree", "add", "-q", str(lane_wt), "lane")
    commit(lane_wt, "base.txt", "lane edit")
    commit(local, "base.txt", "conflicting main edit")
    assert subprocess.run(["git", "rebase", "main"], cwd=str(lane_wt), capture_output=True,
                          check=False).returncode != 0
    stamp = (local / "base.txt").stat().st_mtime + 60
    os.utime(local / "base.txt", (stamp, stamp))  # same bytes, stale index entry
    marker = tmp_path / "ref-transaction-ran"
    hook = local / ".git" / "hooks" / "reference-transaction"
    hook.write_text(f"#!/bin/sh\necho \"$1\" >> {shlex.quote(posix(marker))}\n",
                    encoding="utf-8")
    hook.chmod(0o755)

    def snapshot() -> dict[str, bytes]:
        root = local / ".git"
        return {p.relative_to(root).as_posix(): p.read_bytes()
                for p in sorted(root.rglob("*")) if p.is_file()}

    before = snapshot()
    status = git_sync_status_result(cfg, device_name="LOCAL_SIM", reporter=Reporter())

    states = {a.branch: a.state for a in status.branches}
    assert states["side"] == "would_fast_forward"  # so the worktree checks ran
    assert snapshot() == before
    assert not marker.exists()


def test_hub_index_refresh_failure_is_reported_and_repaired_on_retry(repos, monkeypatch):
    """A hub sync that moves the branch and then fails to refresh the index must say so,
    and the next sync must repair the index instead of calling the branch up to date."""
    cfg, local, remote = repos
    cfg = replace(cfg, git_sync={"advance_dirty_worktree": True})
    local_head = commit(local, "local.txt", "from local")
    (remote / "base.txt").write_text("hub edit", encoding="utf-8")
    real_git = gitsync_module._remote_git
    failed = []

    def fail_index_refresh(transport, root, args, *rest, **kwargs):
        if args[0] in {"read-tree", "reset"} and not failed:
            failed.append(True)
            return ExecResult(128, "", "simulated index failure")
        return real_git(transport, root, args, *rest, **kwargs)

    monkeypatch.setattr(gitsync_module, "_remote_git", fail_index_refresh)
    first = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter())

    assert failed
    assert [(a.branch, a.state) for a in first.pushed] == [("main", "error")]
    assert "simulated index failure" in first.pushed[0].detail
    assert first.exit_code == gitsync_module.EXIT_TRANSFER
    assert git(remote, "rev-parse", "main") == local_head
    assert subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=str(remote),
                          check=False).returncode == 1  # index still on the old tree

    retry = run_git_sync_result(
        cfg, device_name="LOCAL_SIM", direction="push", reporter=Reporter())

    assert [(a.branch, a.state) for a in retry.pushed] == [("main", "index_refreshed")]
    assert subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=str(remote),
                          check=False).returncode == 0
    assert (remote / "base.txt").read_text(encoding="utf-8") == "hub edit"
    assert not (remote / "local.txt").exists()
