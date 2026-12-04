"""End-to-end reconcile-engine tests against the LOCAL_SIM transport."""
from __future__ import annotations

import os
import threading
from pathlib import Path

import pytest

import remrun.reconcile as reconcile_module
import remrun.state as state_module
from remrun.manifest import build_manifest
from remrun.models import Device
from remrun.reconcile import ReconcileResult, preflight_reconcile
from remrun.reconcile import postrun_pullback as _postrun_pullback
from remrun.state import directory_identity
from remrun.transfer_plan import ABORT_CONFLICT, ClassifiedPath
from remrun.transport import LocalSimTransport, TransportError


def postrun_pullback(**kwargs):
    """Pull back into the checkout the test launched from, unless it names another."""
    if "checkout" not in kwargs:
        kwargs["checkout"] = directory_identity(kwargs["local_root"])
    return _postrun_pullback(**kwargs)


@pytest.fixture(autouse=True)
def _controller_state(tmp_path: Path, monkeypatch):
    """Keep the local-write lock table out of the real controller state."""
    monkeypatch.setenv("REMRUN_STATE_ROOT", str(tmp_path / "controller-state"))


def make_transport(remote_base: Path) -> LocalSimTransport:
    device = Device.from_mapping("LOCAL_SIM", {"kind": "local-sim", "project_root": str(remote_base)})
    return LocalSimTransport(device)


def setup(tmp_path: Path):
    local = tmp_path / "local" / "proj"
    remote_base = tmp_path / "remote"
    local.mkdir(parents=True)
    remote_base.mkdir(parents=True)
    transport = make_transport(remote_base)
    remote_root = str(remote_base / "proj")
    backup = tmp_path / "state" / "backup"
    return local, remote_root, transport, backup


def test_preflight_refuses_local_edit_after_push(tmp_path: Path, monkeypatch):
    local, remote_root, transport, backup = setup(tmp_path)
    path = local / "input.txt"
    path.write_text("initial", encoding="utf-8")
    first = reconcile(local, remote_root, transport, backup)
    path.write_text("intended push", encoding="utf-8")
    original_push = transport.push_files

    def push_then_edit(local_root, remote_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        outcomes = original_push(local_root, remote_root, rel_paths, **kwargs)
        (local_root / "input.txt").write_text("concurrent local edit", encoding="utf-8")
        return outcomes

    monkeypatch.setattr(transport, "push_files", push_then_edit)
    result = reconcile(
        local, remote_root, transport, backup, first.local_manifest, first.remote_manifest,
    )
    assert result.has_conflicts
    assert result.conflicts[0].path == "input.txt"
    assert path.read_text() == "concurrent local edit"
    assert (Path(remote_root) / "input.txt").read_text() == "intended push"


def test_preflight_does_not_rehash_untouched_large_historical_file(tmp_path, monkeypatch):
    local, remote_root, transport, backup = setup(tmp_path)
    (local / "large.bin").write_bytes(b"unchanged content")
    kwargs = dict(transport=transport, local_root=local, remote_root=remote_root,
                  excludes=[], hash_below_bytes=1, backup_root=backup,
                  conflict_remote_root=backup.parent / "remote")
    first = preflight_reconcile(**kwargs, prev_local=None, prev_remote=None)
    assert not first.has_conflicts
    monkeypatch.setattr(transport, "hash_file", lambda *_args: pytest.fail("untouched historical file"))
    result = preflight_reconcile(
        **kwargs, prev_local=first.local_manifest, prev_remote=first.remote_manifest,
    )
    assert not result.has_conflicts


def test_fresh_local_entry_fails_closed_on_unexplained_inspection_error(
    tmp_path: Path, monkeypatch
):
    import remrun.reconcile as reconcile_mod

    path = tmp_path / "output.bin"
    path.write_bytes(b"complete output")
    real_lstat = Path.lstat

    def denied_lstat(self: Path):
        if self == path:
            raise PermissionError(13, "scanner denied inspection", str(self))
        return real_lstat(self)

    monkeypatch.setattr(Path, "lstat", denied_lstat)
    with pytest.raises(TransportError, match=r"cannot inspect local file.*scanner denied"):
        reconcile_mod._fresh_local_entry(path, hash_if_size=path.stat().st_size)


def reconcile(local, remote_root, transport, backup, prev_local=None, prev_remote=None):
    return preflight_reconcile(
        transport=transport,
        local_root=local,
        remote_root=remote_root,
        excludes=["node_modules/**"],
        hash_below_bytes=1_000_000,
        prev_local=prev_local,
        prev_remote=prev_remote,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
    )


def manifest(root: Path):
    return build_manifest(root, ["node_modules/**"], hash_below_bytes=1_000_000)


def test_first_run_pushes_local_only(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "a.txt").write_text("hello")
    (local / "sub").mkdir()
    (local / "sub" / "b.txt").write_text("world")

    res = reconcile(local, remote_root, t, backup)
    assert not res.has_conflicts
    assert sorted(res.pushed) == ["a.txt", "sub/b.txt"]
    assert (Path(remote_root) / "a.txt").read_text() == "hello"
    assert (Path(remote_root) / "sub" / "b.txt").read_text() == "world"


def test_preflight_force_includes_declared_lock_input_over_global_exclude(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "uv.lock").write_text("pinned", encoding="utf-8")
    (local / "other.lock").write_text("not declared", encoding="utf-8")

    result = preflight_reconcile(
        transport=t,
        local_root=local,
        remote_root=remote_root,
        excludes=["*.lock"],
        hash_below_bytes=1_000_000,
        prev_local=None,
        prev_remote=None,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        include_paths=("uv.lock",),
    )

    assert result.pushed == ["uv.lock"]
    assert (Path(remote_root) / "uv.lock").read_text(encoding="utf-8") == "pinned"
    assert not (Path(remote_root) / "other.lock").exists()
    assert "uv.lock" in result.local_manifest
    assert "uv.lock" in result.remote_manifest


def test_bootstrap_input_target_edit_cannot_overwrite_controller(tmp_path: Path):
    local, remote_root, transport, backup = setup(tmp_path)
    (local / "uv.lock").write_text("controller", encoding="utf-8")
    first = preflight_reconcile(
        transport=transport,
        local_root=local,
        remote_root=remote_root,
        excludes=["*.lock"],
        hash_below_bytes=1_000_000,
        prev_local=None,
        prev_remote=None,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        include_paths=("uv.lock",),
    )
    (Path(remote_root) / "uv.lock").write_text("target-tampered", encoding="utf-8")

    result = preflight_reconcile(
        transport=transport,
        local_root=local,
        remote_root=remote_root,
        excludes=["*.lock"],
        hash_below_bytes=1_000_000,
        prev_local=first.local_manifest,
        prev_remote=first.remote_manifest,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        include_paths=("uv.lock",),
    )

    assert result.has_conflicts
    assert result.conflicts[0].state == "bootstrap-input-diverged"
    assert (local / "uv.lock").read_text(encoding="utf-8") == "controller"
    assert (Path(remote_root) / "uv.lock").read_text(encoding="utf-8") == "target-tampered"


def test_bootstrap_input_missing_on_target_is_repaired_from_controller(tmp_path: Path):
    local, remote_root, transport, backup = setup(tmp_path)
    (local / "uv.lock").write_text("controller", encoding="utf-8")
    first = preflight_reconcile(
        transport=transport,
        local_root=local,
        remote_root=remote_root,
        excludes=["*.lock"],
        hash_below_bytes=1_000_000,
        prev_local=None,
        prev_remote=None,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        include_paths=("uv.lock",),
    )
    (Path(remote_root) / "uv.lock").unlink()

    result = preflight_reconcile(
        transport=transport,
        local_root=local,
        remote_root=remote_root,
        excludes=["*.lock"],
        hash_below_bytes=1_000_000,
        prev_local=first.local_manifest,
        prev_remote=first.remote_manifest,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        include_paths=("uv.lock",),
    )

    assert not result.has_conflicts
    assert result.pushed == ["uv.lock"]
    assert (local / "uv.lock").read_text(encoding="utf-8") == "controller"
    assert (Path(remote_root) / "uv.lock").read_text(encoding="utf-8") == "controller"


def test_remote_only_pulled(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    Path(remote_root).mkdir(parents=True)
    (Path(remote_root) / "gen.txt").write_text("generated")

    res = reconcile(local, remote_root, t, backup)
    assert res.pulled == ["gen.txt"]
    assert (local / "gen.txt").read_text() == "generated"


def test_fallback_preflight_refuses_local_pull_without_mutation(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    (remote / "remote.txt").write_text("REMOTE")

    result = preflight_reconcile(
        transport=t,
        local_root=local,
        remote_root=remote_root,
        excludes=["node_modules/**"],
        hash_below_bytes=1_000_000,
        prev_local=None,
        prev_remote=None,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        is_fallback=True,
    )

    assert [conflict.path for conflict in result.conflicts] == ["remote.txt"]
    assert [conflict.state for conflict in result.conflicts] == ["fallback-local-mutation"]
    assert not (local / "remote.txt").exists()


def test_fallback_preflight_refuses_local_delete_without_mutation(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    local_path = local / "shared.txt"
    local_path.write_text("LOCAL")
    first = reconcile(local, remote_root, t, backup)
    (Path(remote_root) / "shared.txt").unlink()

    result = preflight_reconcile(
        transport=t,
        local_root=local,
        remote_root=remote_root,
        excludes=["node_modules/**"],
        hash_below_bytes=1_000_000,
        prev_local=first.local_manifest,
        prev_remote=first.remote_manifest,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        is_fallback=True,
    )

    assert [conflict.path for conflict in result.conflicts] == ["shared.txt"]
    assert [conflict.state for conflict in result.conflicts] == ["fallback-local-mutation"]
    assert local_path.read_text() == "LOCAL"


def test_fallback_local_mutation_is_retryable_only_when_all_conflicts_are_candidate_local():
    result = ReconcileResult(conflicts=[
        ClassifiedPath("shared.txt", "fallback-local-mutation", ABORT_CONFLICT, "candidate B"),
    ])
    assert result.conflicts_are_candidate_local

    result.conflicts.append(
        ClassifiedPath("<local root>", "local-vanished", ABORT_CONFLICT, "global")
    )
    assert not result.conflicts_are_candidate_local


def test_preflight_reports_planned_counts_and_bounded_progress(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    for index in range(26):
        (remote / f"remote-{index:02}.txt").write_text("remote")
    for index in range(2):
        (local / f"local-{index:02}.txt").write_text("local")

    events: list[tuple[int, int, dict[str, int]]] = []
    result = preflight_reconcile(
        transport=t,
        local_root=local,
        remote_root=remote_root,
        excludes=["node_modules/**"],
        hash_below_bytes=1_000_000,
        prev_local=None,
        prev_remote=None,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
        progress=lambda completed, total, counts: events.append(
            (completed, total, counts.copy())
        ),
    )

    assert not result.has_conflicts
    assert [completed for completed, _total, _counts in events] == [0, 25, 28]
    assert all(total == 28 for _completed, total, _counts in events)
    assert all(
        counts
        == {"pulls": 26, "pushes": 2, "deletes_local": 0, "deletes_remote": 0}
        for _completed, _total, counts in events
    )


def test_postrun_pullback_of_command_output(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "run.txt").write_text("input")
    pre = reconcile(local, remote_root, t, backup)

    # Simulate the remote command creating + modifying outputs.
    t.exec(["python", "-c",
            "open('out.txt','w').write('result'); open('run.txt','w').write('input2')"],
           cwd=remote_root)

    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
    )
    assert sorted(post.pulled) == ["out.txt", "run.txt"]
    assert (local / "out.txt").read_text() == "result"
    assert (local / "run.txt").read_text() == "input2"
    assert not post.conflicts


def test_postrun_next_baseline_retains_unrelated_local_create(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "input.txt").write_text("input")
    pre = reconcile(local, remote_root, t, backup)

    (Path(remote_root) / "remote-output.txt").write_text("remote-created")
    (local / "local-work.txt").write_text("local-created-during-run")

    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
    )

    assert post.next_baseline is not None
    assert "remote-output.txt" in post.next_baseline.local_manifest
    assert "remote-output.txt" in post.next_baseline.remote_manifest
    assert "local-work.txt" not in post.next_baseline.local_manifest
    assert "local-work.txt" not in post.next_baseline.remote_manifest

    next_preflight = reconcile(
        local, remote_root, t, backup,
        post.next_baseline.local_manifest, post.next_baseline.remote_manifest,
    )
    assert next_preflight.pushed == ["local-work.txt"]
    assert not next_preflight.has_conflicts


def test_postrun_next_baseline_retains_unrelated_local_modify(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "remote-output.txt").write_text("remote-v0")
    (local / "local-work.txt").write_text("local-v0")
    pre = reconcile(local, remote_root, t, backup)

    (Path(remote_root) / "remote-output.txt").write_text("remote-v1")
    (local / "local-work.txt").write_text("local-v1-during-run")

    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
    )

    assert post.next_baseline is not None
    assert (
        post.next_baseline.local_manifest["remote-output.txt"].sha256
        != pre.local_manifest["remote-output.txt"].sha256
    )
    assert (
        post.next_baseline.remote_manifest["remote-output.txt"]
        == post.post_remote_manifest["remote-output.txt"]
    )
    assert post.next_baseline.local_manifest["local-work.txt"] == pre.local_manifest["local-work.txt"]
    assert post.next_baseline.remote_manifest["local-work.txt"] == pre.remote_manifest["local-work.txt"]

    next_preflight = reconcile(
        local, remote_root, t, backup,
        post.next_baseline.local_manifest, post.next_baseline.remote_manifest,
    )
    assert next_preflight.pushed == ["local-work.txt"]
    assert not next_preflight.has_conflicts


def test_postrun_next_baseline_retains_unrelated_local_delete(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "remote-output.txt").write_text("remote-v0")
    (local / "local-work.txt").write_text("local-v0")
    pre = reconcile(local, remote_root, t, backup)

    (Path(remote_root) / "remote-output.txt").unlink()
    (local / "local-work.txt").unlink()

    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
    )

    assert post.next_baseline is not None
    assert "remote-output.txt" not in post.next_baseline.local_manifest
    assert "remote-output.txt" not in post.next_baseline.remote_manifest
    assert post.next_baseline.local_manifest["local-work.txt"] == pre.local_manifest["local-work.txt"]
    assert post.next_baseline.remote_manifest["local-work.txt"] == pre.remote_manifest["local-work.txt"]

    next_preflight = reconcile(
        local, remote_root, t, backup,
        post.next_baseline.local_manifest, post.next_baseline.remote_manifest,
    )
    assert next_preflight.deleted_remote == ["local-work.txt"]
    assert not next_preflight.has_conflicts


def test_postrun_skips_pull_when_syncthing_already_delivered_identical(tmp_path: Path):
    # Idempotent external-writer: if Syncthing already delivered the identical output bytes to local
    # before pullback, remrun must NOT re-pull (the unnecessary overwrite that races Syncthing).
    local, remote_root, t, backup = setup(tmp_path)
    (local / "run.txt").write_text("input")
    pre = reconcile(local, remote_root, t, backup)

    (Path(remote_root) / "out.txt").write_text("RESULT-DATA")   # remote command produced out.txt
    (local / "out.txt").write_text("RESULT-DATA")               # ...Syncthing already delivered it

    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
    )
    assert post.skipped_identical == ["out.txt"]
    assert "out.txt" not in post.pulled
    assert (local / "out.txt").read_text() == "RESULT-DATA"
    assert post.next_baseline is not None
    assert "out.txt" in post.next_baseline.local_manifest
    assert "out.txt" in post.next_baseline.remote_manifest


def _converge_after_manifest(transport, write_side):
    """Make the transport's remote manifest call also perform ``write_side()`` once.

    That lands the converging write in the exact gap the guard exists for: after the plan
    is built from both manifests, before the transfer applies. Restores the real method
    immediately so the manifests rebuilt at the end of preflight are truthful.
    """
    real = transport.manifest

    def once(*args, **kwargs):
        result = real(*args, **kwargs)
        transport.manifest = real
        write_side()
        return result

    transport.manifest = once


def test_preflight_skips_pull_when_local_converged_between_plan_and_apply(tmp_path: Path):
    # Preflight counterpart of the postrun guard above. A pull is PLANNED from a manifest
    # snapshot, then Syncthing delivers those exact bytes locally before the transfer runs.
    # Rewriting the file would re-touch a path Syncthing is watching — the race remrun is
    # supposed to stay clear of. The transport fails loudly if the pull is attempted.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    (remote / "delivered.txt").write_text("SAME-BYTES")

    _converge_after_manifest(t, lambda: (local / "delivered.txt").write_text("SAME-BYTES"))

    def fail_pull(*args, **kwargs):
        raise AssertionError("preflight pulled a file that was already byte-identical")

    t.pull_file = fail_pull

    res = reconcile(local, remote_root, t, backup)
    assert res.skipped_identical == ["delivered.txt"]
    assert res.pulled == []
    assert (local / "delivered.txt").read_text() == "SAME-BYTES"


def test_preflight_skips_push_when_local_reverts_to_remote_bytes_before_apply(tmp_path: Path):
    # Same guard, push direction. A PUSH is planned because local changed; then Syncthing
    # delivers the remote's copy over the local file before the transfer runs, so local now
    # holds exactly what the remote already has and there is nothing to send.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    (local / "shared.txt").write_text("ORIGINAL")
    first = reconcile(local, remote_root, t, backup)
    assert first.pushed == ["shared.txt"]

    (local / "shared.txt").write_text("LOCAL-EDIT")     # local changed -> PUSH planned
    # ...then the remote's copy lands back on top of the local edit, mid-reconcile.
    _converge_after_manifest(t, lambda: (local / "shared.txt").write_text("ORIGINAL"))

    def fail_push(*args, **kwargs):
        raise AssertionError("preflight pushed a file the remote already had")

    t.push_file = fail_push

    res = reconcile(local, remote_root, t, backup,
                    prev_local=first.local_manifest, prev_remote=first.remote_manifest)
    assert res.skipped_identical == ["shared.txt"]
    assert res.pushed == []
    assert (remote / "shared.txt").read_text() == "ORIGINAL"


def test_preflight_still_transfers_when_content_genuinely_differs(tmp_path: Path):
    # The guard must not swallow real work: differing bytes still move, in both directions.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    (remote / "pull-me.txt").write_text("REMOTE-ONLY")
    (local / "push-me.txt").write_text("LOCAL-ONLY")

    res = reconcile(local, remote_root, t, backup)
    assert res.pulled == ["pull-me.txt"]
    assert res.pushed == ["push-me.txt"]
    assert res.skipped_identical == []
    assert (local / "pull-me.txt").read_text() == "REMOTE-ONLY"
    assert (remote / "push-me.txt").read_text() == "LOCAL-ONLY"


def test_preflight_guard_fails_closed_when_remote_hash_is_unavailable(tmp_path: Path):
    # No remote hash (file above the hashing threshold) means no positive proof of equality,
    # so the transfer MUST still happen. Absence of evidence never becomes a skip.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    (remote / "big.bin").write_bytes(b"R" * 2048)

    res = preflight_reconcile(
        transport=t,
        local_root=local,
        remote_root=remote_root,
        excludes=["node_modules/**"],
        hash_below_bytes=1024,          # below the file size => manifests carry no sha256
        prev_local=None,
        prev_remote=None,
        backup_root=backup, conflict_remote_root=backup.parent / "remote",
    )
    assert res.pulled == ["big.bin"]
    assert res.skipped_identical == []


def test_hash_file_matches_sha256_file(tmp_path: Path):
    from remrun.manifest import sha256_file
    base = tmp_path / "remote"
    base.mkdir()
    f = base / "big.bin"
    f.write_bytes(b"x" * 5000)
    t = make_transport(base)
    assert t.hash_file(str(f)) == sha256_file(f)


@pytest.mark.parametrize(
    "hash_result",
    [
        TransportError("injected hash failure"),
        NotImplementedError("hash unsupported"),
        ValueError("malformed hash response"),
        "not-a-sha256",
        "",
        None,
        123,
    ],
)
def test_postrun_unverifiable_hash_cannot_silently_skip_large_equal_metadata(
    tmp_path: Path,
    monkeypatch,
    hash_result,
):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "run.txt").write_text("input")
    pre = reconcile(local, remote_root, t, backup)

    size = 1_000_001  # Above this test's manifest hashing threshold.
    remote_output = Path(remote_root) / "out.bin"
    local_output = local / "out.bin"
    remote_output.write_bytes(b"R" * size)
    local_output.write_bytes(b"L" * size)
    same_ns = 1_700_000_000_000_000_000
    os.utime(remote_output, ns=(same_ns, same_ns))
    os.utime(local_output, ns=(same_ns, same_ns))

    def unverifiable_hash(_remote_path: str) -> str:
        if isinstance(hash_result, Exception):
            raise hash_result
        return hash_result

    monkeypatch.setattr(t, "hash_file", unverifiable_hash)
    conflict_remote = tmp_path / "state" / "remote"
    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=conflict_remote,
    )

    assert post.conflicts == ["out.bin"]
    assert not post.skipped_identical
    assert not post.pulled
    assert local_output.read_bytes() == b"L" * size
    assert (conflict_remote / "out.bin").read_bytes() == b"R" * size
    assert post.next_baseline is None


def test_postrun_pull_verification_failure_cannot_return_a_baseline(
    tmp_path: Path,
    monkeypatch,
):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "run.txt").write_text("input")
    pre = reconcile(local, remote_root, t, backup)
    (Path(remote_root) / "out.txt").write_text("expected-remote-output")

    def corrupt_pull(_remote_root: str, local_root: Path, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        for rel in rel_paths:
            (local_root / rel).write_text("corrupt-transfer")
        return dict.fromkeys(rel_paths, "pulled")

    monkeypatch.setattr(t, "pull_files", corrupt_pull)

    with pytest.raises(TransportError, match="pull verification failed for out.txt"):
        postrun_pullback(
            transport=t, local_root=local, remote_root=remote_root,
            excludes=["node_modules/**"], hash_below_bytes=1_000_000,
            pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
            backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
        )


def test_postrun_scope_escape_withholds_next_baseline(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "run.txt").write_text("input")
    pre = reconcile(local, remote_root, t, backup)
    remote_escaped = Path(remote_root) / "escaped" / "out.txt"
    remote_escaped.parent.mkdir(parents=True)
    remote_escaped.write_text("outside declared write scope")

    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
        write_scope_paths=["allowed/**"],
    )

    assert post.conflicts == ["escaped/out.txt"]
    assert post.next_baseline is None


def test_postrun_local_change_during_run_is_conflict(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "shared.txt").write_text("v0")
    pre = reconcile(local, remote_root, t, backup)

    # Remote modifies shared.txt...
    (Path(remote_root) / "shared.txt").write_text("remote-v1")
    # ...and local also changes it during the run.
    (local / "shared.txt").write_text("local-v1")

    conflict_remote = tmp_path / "state" / "remote"
    post = postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=1_000_000,
        pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
        backup_root=backup, conflict_remote_root=conflict_remote,
    )
    assert post.conflicts == ["shared.txt"]
    assert post.next_baseline is None
    # Local edit preserved; remote version saved outside the project tree.
    assert (local / "shared.txt").read_text() == "local-v1"
    assert (conflict_remote / "shared.txt").read_text() == "remote-v1"


def test_known_local_deletion_propagates_to_remote(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "keep.txt").write_text("k")
    (local / "drop.txt").write_text("d")
    first = reconcile(local, remote_root, t, backup)
    # baseline = converged manifests from first run
    prev_local, prev_remote = first.local_manifest, first.remote_manifest

    # Locally delete drop.txt; next reconcile should mirror the deletion remotely.
    (local / "drop.txt").unlink()
    second = reconcile(local, remote_root, t, backup, prev_local, prev_remote)
    assert second.deleted_remote == ["drop.txt"]
    assert not (Path(remote_root) / "drop.txt").exists()
    assert (Path(remote_root) / "keep.txt").exists()


def test_known_remote_deletion_backs_up_then_deletes_local(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "x.txt").write_text("content")
    first = reconcile(local, remote_root, t, backup)
    prev_local, prev_remote = first.local_manifest, first.remote_manifest

    # Remote drops x.txt; local unchanged -> known remote deletion mirrored locally.
    (Path(remote_root) / "x.txt").unlink()
    second = reconcile(local, remote_root, t, backup, prev_local, prev_remote)
    assert second.deleted_local == ["x.txt"]
    assert not (local / "x.txt").exists()
    assert (backup / "x.txt").read_text() == "content"  # backed up before deleting


def test_vanished_remote_root_aborts_instead_of_deleting_local(tmp_path: Path):
    # A prior baseline exists; then the entire remote root disappears (wrong path,
    # unmounted, etc.). remrun must NOT treat that as "remote deleted everything"
    # and wipe the local tree — it must abort.
    local, remote_root, t, backup = setup(tmp_path)
    (local / "keep1.txt").write_text("one")
    (local / "keep2.txt").write_text("two")
    first = reconcile(local, remote_root, t, backup)
    prev_local, prev_remote = first.local_manifest, first.remote_manifest

    import shutil as _sh
    _sh.rmtree(remote_root)  # remote root vanishes entirely

    res = reconcile(local, remote_root, t, backup, prev_local, prev_remote)
    assert res.has_conflicts
    assert res.conflicts[0].state == "remote-vanished"
    # Local files are untouched.
    assert (local / "keep1.txt").read_text() == "one"
    assert (local / "keep2.txt").read_text() == "two"
    assert not res.deleted_local


def test_empty_but_present_remote_still_mirrors_last_deletion(tmp_path: Path):
    # Distinct from the vanished case: the remote root still EXISTS but its only
    # file was legitimately deleted. That must still mirror as a known deletion.
    local, remote_root, t, backup = setup(tmp_path)
    (local / "only.txt").write_text("x")
    first = reconcile(local, remote_root, t, backup)
    prev_local, prev_remote = first.local_manifest, first.remote_manifest

    (Path(remote_root) / "only.txt").unlink()  # root still present, now empty
    res = reconcile(local, remote_root, t, backup, prev_local, prev_remote)
    assert not res.has_conflicts
    assert res.deleted_local == ["only.txt"]
    assert not (local / "only.txt").exists()


def _reconcile_unhashed(local, remote_root, transport, backup, prev_local, prev_remote):
    """Reconcile with hashing effectively disabled, so manifests carry size+mtime only.

    That is what a real run looks like for any file above `hash_small_files_below_mb`.
    """
    return preflight_reconcile(
        transport=transport, local_root=local, remote_root=remote_root,
        excludes=["node_modules/**"], hash_below_bytes=0,
        prev_local=prev_local, prev_remote=prev_remote, backup_root=backup,
        conflict_remote_root=backup.parent / "remote",
    )


def test_identical_bytes_are_not_a_conflict_even_when_manifests_carry_no_hash(tmp_path: Path):
    # FIELD-REPORTED (2026-07-25, three lanes, one lost ~54 min): Syncthing delivers the same
    # edit to both devices. Each side therefore differs from its own baseline, and with no
    # hash in the manifest the equality test falls back to mtime — which differs — so the run
    # aborted `both-changed` with nothing actually to reconcile. Identical content must never
    # be a conflict, whatever the metadata says.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    (local / "shared.txt").write_text("base")
    first = reconcile(local, remote_root, t, backup)

    # The same edit lands on both sides, with deliberately different mtimes.
    (local / "shared.txt").write_text("SAME-EDIT")
    (remote / "shared.txt").write_text("SAME-EDIT")
    os.utime(local / "shared.txt", ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
    os.utime(remote / "shared.txt", ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))

    res = _reconcile_unhashed(local, remote_root, t, backup,
                              first.local_manifest, first.remote_manifest)

    assert not res.has_conflicts
    assert res.converged_conflicts == ["shared.txt"]
    assert not res.pushed and not res.pulled
    assert (local / "shared.txt").read_text() == "SAME-EDIT"
    assert (remote / "shared.txt").read_text() == "SAME-EDIT"


def test_converged_conflict_does_not_stall_unrelated_work(tmp_path: Path):
    # The reported cost was not just the false alarm: one converged path blocked every other
    # lane in the same run. Once disproved, the rest of the tree must still reconcile.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    (local / "shared.txt").write_text("base")
    first = reconcile(local, remote_root, t, backup)

    (local / "shared.txt").write_text("SAME-EDIT")
    (remote / "shared.txt").write_text("SAME-EDIT")
    os.utime(local / "shared.txt", ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
    os.utime(remote / "shared.txt", ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))
    (local / "unrelated.txt").write_text("NEW-LOCAL-WORK")

    res = _reconcile_unhashed(local, remote_root, t, backup,
                              first.local_manifest, first.remote_manifest)

    assert not res.has_conflicts
    assert res.converged_conflicts == ["shared.txt"]
    assert res.pushed == ["unrelated.txt"]
    assert (remote / "unrelated.txt").read_text() == "NEW-LOCAL-WORK"


def test_genuinely_divergent_bytes_still_conflict_without_hashes(tmp_path: Path):
    # The guard must not weaken the real protection: different bytes still abort, and
    # neither side is mutated.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    (local / "shared.txt").write_text("base")
    first = reconcile(local, remote_root, t, backup)

    (local / "shared.txt").write_text("LOCAL-EDIT")
    (remote / "shared.txt").write_text("OTHER-EDIT")   # same length, different content

    res = _reconcile_unhashed(local, remote_root, t, backup,
                              first.local_manifest, first.remote_manifest)

    assert res.has_conflicts
    assert [c.path for c in res.conflicts] == ["shared.txt"]
    assert not res.converged_conflicts
    assert (local / "shared.txt").read_text() == "LOCAL-EDIT"
    assert (remote / "shared.txt").read_text() == "OTHER-EDIT"


def test_same_metadata_cannot_hide_divergent_unhashed_bytes(tmp_path: Path):
    """A large-file edit may preserve both size and mtime; metadata is not equality proof."""
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    local_path = local / "shared.bin"
    remote_path = remote / "shared.bin"
    local_path.write_bytes(b"BASE")
    first = reconcile(local, remote_root, t, backup)

    local_path.write_bytes(b"LEFT")
    remote_path.write_bytes(b"RGHT")
    same_mtime = 1_700_000_000_000_000_000
    os.utime(local_path, ns=(same_mtime, same_mtime))
    os.utime(remote_path, ns=(same_mtime, same_mtime))

    res = _reconcile_unhashed(
        local,
        remote_root,
        t,
        backup,
        first.local_manifest,
        first.remote_manifest,
    )

    assert res.has_conflicts
    assert [c.path for c in res.conflicts] == ["shared.bin"]
    assert not res.pushed and not res.pulled
    assert local_path.read_bytes() == b"LEFT"
    assert remote_path.read_bytes() == b"RGHT"


def test_same_metadata_identical_unhashed_bytes_converge_after_content_proof(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    local_path = local / "shared.bin"
    remote_path = remote / "shared.bin"
    local_path.write_bytes(b"SAME")
    remote_path.write_bytes(b"SAME")
    same_mtime = 1_700_000_000_000_000_000
    os.utime(local_path, ns=(same_mtime, same_mtime))
    os.utime(remote_path, ns=(same_mtime, same_mtime))

    res = _reconcile_unhashed(local, remote_root, t, backup, None, None)

    assert not res.has_conflicts
    assert res.converged_conflicts == ["shared.bin"]
    assert not res.pushed and not res.pulled


def test_same_metadata_without_remote_hash_stays_unverified(tmp_path: Path, monkeypatch):
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    (local / "shared.bin").write_bytes(b"SAME")
    (remote / "shared.bin").write_bytes(b"SAME")
    same_mtime = 1_700_000_000_000_000_000
    os.utime(local / "shared.bin", ns=(same_mtime, same_mtime))
    os.utime(remote / "shared.bin", ns=(same_mtime, same_mtime))

    def unavailable(_remote_path: str) -> str:
        raise TransportError("injected hash failure")

    monkeypatch.setattr(t, "hash_file", unavailable)
    res = _reconcile_unhashed(local, remote_root, t, backup, None, None)

    assert res.has_conflicts
    assert [item.state for item in res.conflicts] == ["both-present-unverified"]
    assert not res.converged_conflicts


@pytest.mark.parametrize(
    "hash_result",
    [
        TransportError("injected hash failure"),
        NotImplementedError("hash unsupported"),
        "not-a-sha256",
        "",
    ],
)
def test_unverifiable_remote_hash_keeps_the_conflict(tmp_path: Path, monkeypatch, hash_result):
    # Fail CLOSED: if the remote hash cannot be obtained or is malformed, equality is
    # UNPROVEN, so the conflict must stand. Absence of evidence is never convergence.
    local, remote_root, t, backup = setup(tmp_path)
    remote = Path(remote_root)
    (local / "shared.txt").write_text("base")
    first = reconcile(local, remote_root, t, backup)

    (local / "shared.txt").write_text("SAME-EDIT")
    (remote / "shared.txt").write_text("SAME-EDIT")

    def unverifiable(_remote_path: str) -> str:
        if isinstance(hash_result, Exception):
            raise hash_result
        return hash_result

    monkeypatch.setattr(t, "hash_file", unverifiable)

    res = _reconcile_unhashed(local, remote_root, t, backup,
                              first.local_manifest, first.remote_manifest)

    assert res.has_conflicts
    assert not res.converged_conflicts


def test_both_changed_aborts_without_mutation(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    (local / "c.txt").write_text("base")
    first = reconcile(local, remote_root, t, backup)
    prev_local, prev_remote = first.local_manifest, first.remote_manifest

    (local / "c.txt").write_text("local-edit")
    (Path(remote_root) / "c.txt").write_text("remote-edit")

    res = reconcile(local, remote_root, t, backup, prev_local, prev_remote)
    assert res.has_conflicts
    # Neither side mutated.
    assert (local / "c.txt").read_text() == "local-edit"
    assert (Path(remote_root) / "c.txt").read_text() == "remote-edit"
    assert not res.pushed and not res.pulled


# --- push guard -------------------------------------------------------------------


def test_push_guard_byte_limit_refuses_before_creating_the_remote_root(tmp_path: Path):
    # A few huge files are as costly as many small ones: the byte limit alone refuses,
    # and it does so before ensure_remote_dir or any transfer.
    local, remote_root, t, backup = setup(tmp_path)
    (local / "data").mkdir()
    (local / "data" / "big.bin").write_bytes(b"x" * 4000)
    (local / "a.txt").write_text("small")

    res = preflight_reconcile(
        transport=t, local_root=local, remote_root=remote_root, excludes=[],
        hash_below_bytes=1_000_000, prev_local=None, prev_remote=None,
        backup_root=backup,
        conflict_remote_root=backup.parent / "remote", max_push_files=100, max_push_bytes=1000,
    )

    assert res.push_refused is not None and res.push_refused.refused
    assert (res.push_refused.files, res.push_refused.bytes) == (2, 4005)
    assert res.push_refused.top_by_bytes[0] == ("data", 4000)
    assert res.pushed == [] and res.pulled == [] and not res.has_conflicts
    assert not Path(remote_root).exists()


def test_push_guard_at_the_limit_still_pushes(tmp_path: Path):
    local, remote_root, t, backup = setup(tmp_path)
    for name in ("a.txt", "b.txt"):
        (local / name).write_text("v")

    res = preflight_reconcile(
        transport=t, local_root=local, remote_root=remote_root, excludes=[],
        hash_below_bytes=1_000_000, prev_local=None, prev_remote=None,
        backup_root=backup,
        conflict_remote_root=backup.parent / "remote", max_push_files=2, max_push_bytes=2,
    )

    assert res.push_refused is None
    assert sorted(res.pushed) == ["a.txt", "b.txt"]


def test_push_guard_counts_only_the_push_not_the_whole_tree(tmp_path: Path):
    # After a first sync, a one-file edit must pass a limit the whole tree exceeds.
    local, remote_root, t, backup = setup(tmp_path)
    for i in range(5):
        (local / f"f{i}.txt").write_text("v1")
    first = reconcile(local, remote_root, t, backup)
    (local / "f0.txt").write_text("v2")

    res = preflight_reconcile(
        transport=t, local_root=local, remote_root=remote_root, excludes=[],
        hash_below_bytes=1_000_000, prev_local=first.local_manifest,
        prev_remote=first.remote_manifest, backup_root=backup,
        conflict_remote_root=backup.parent / "remote", max_push_files=1,
    )

    assert res.push_refused is None and res.pushed == ["f0.txt"]


def test_measure_push_groups_by_first_two_directories():
    from remrun.manifest import FileEntry
    from remrun.reconcile import measure_push

    paths = ["root.txt", "a/x.txt", "a/b/c/d.txt", "a/b/e.txt", "z/y/q.txt"]
    manifest = {p: FileEntry(path=p, kind="file", size=1, mtime_ns=0) for p in paths}
    size = measure_push(paths, manifest, max_files=None, max_bytes=None)

    assert dict(size.top_by_files) == {".": 1, "a": 1, "a/b": 2, "z/y": 1}
    assert size.top_by_files[0] == ("a/b", 2)
    assert not size.refused


class _ScriptedRemote:
    """A target whose post-run manifest and file bytes are given, and whose pulls are
    recorded: the pullback's decisions are observed without any filesystem's own case
    rules deciding where a write lands."""

    def __init__(self, files: dict[str, bytes]):
        import hashlib

        from remrun.manifest import FileEntry

        self.files = files
        self.pulls: list[str] = []
        self.post = {
            rel: FileEntry(path=rel, kind="file", size=len(data), mtime_ns=1,
                           sha256=hashlib.sha256(data).hexdigest())
            for rel, data in files.items()
        }

    def manifest(self, remote_root, excludes, hash_below_bytes, include_paths=()):  # noqa: ANN001
        return dict(self.post)

    def remote_dir_exists(self, path: str) -> bool:
        return True

    def remote_join(self, root: str, rel: str) -> str:
        return f"{root}/{rel}"

    def pull_files(self, remote_root: str, local_root: Path, rel_paths, *,  # noqa: ANN001
                   destinations=None):  # noqa: ANN001
        for rel in rel_paths:
            self.pulls.append(rel)
            # Install as the transport does: into an existing directory, after the
            # destination's own final check.
            destination = (destinations or {}).get(rel)
            if destination is not None and destination.before_install is not None:
                destination.before_install()
            (local_root / rel).write_bytes(self.files[rel])
        return dict.fromkeys(rel_paths, "pulled")


def _held_pullback(tmp_path: Path, remote: _ScriptedRemote, pre_remote, held):  # noqa: ANN001
    local = tmp_path / "local"
    return postrun_pullback(
        transport=remote, local_root=local, remote_root="tree", excludes=[],
        hash_below_bytes=1_000_000, pre_remote_manifest=pre_remote,
        pre_local_manifest=build_manifest(local, [], hash_below_bytes=1_000_000),
        backup_root=tmp_path / "backup", conflict_remote_root=tmp_path / "conflict",
        include_paths=["out/"], within=["out/"], held=held,
    )


@pytest.mark.parametrize(("held", "incoming"), [
    ("out/Sub", "out/sub/x.txt"),
    ("out/café", "out/café/x.txt"),
])
def test_held_link_holds_every_spelling_of_the_paths_below_it(tmp_path: Path, held, incoming):
    """A link the command left locally at ``out/Sub`` is ``out/sub`` too on a
    case-insensitive controller (APFS, NTFS), so pulling ``out/sub/x.txt`` would write
    through it, out of the project, and mirroring a deletion under it would delete
    there. Every spelling of a held path is held; other outputs still return."""
    local = tmp_path / "local"
    gone = incoming.rsplit("/", 1)[0] + "/old.txt"
    (local / gone).parent.mkdir(parents=True)
    (local / gone).write_text("local copy")
    remote = _ScriptedRemote({incoming: b"through the link?", "out/other.txt": b"fine"})
    pre_remote = build_manifest(local, [], hash_below_bytes=1_000_000)

    post = _held_pullback(tmp_path, remote, pre_remote, [held])

    assert remote.pulls == ["out/other.txt"] and post.pulled == ["out/other.txt"]
    assert post.deleted_local == [] and (local / gone).read_text() == "local copy"


def test_held_link_with_another_case_keeps_the_file_it_replaced(tmp_path: Path):
    """The command replaced ``out/keep.txt`` with a link named ``out/KEEP.txt``. The
    manifests skip links, so the file reads as deleted remotely; on a case-insensitive
    controller both names are one file, which must stay as it is, not be deleted."""
    local = tmp_path / "local"
    (local / "out").mkdir(parents=True)
    (local / "out" / "keep.txt").write_text("keep me")
    pre_remote = build_manifest(local, [], hash_below_bytes=1_000_000)

    post = _held_pullback(tmp_path, _ScriptedRemote({}), pre_remote, ["out/KEEP.txt"])

    assert post.deleted_local == [] and post.conflicts == []
    assert (local / "out" / "keep.txt").read_text() == "keep me"


# --- concurrent writers of one local tree ---------------------------------------------
#
# Ordinary runs hold the project lock and commit runs do not, so two controller
# processes can pull files into the same local tree at once. Each pullback checks a
# local file (unchanged since launch?) and then writes it; unless those steps are
# serialized, the second writer's check passes against bytes the first is about to
# replace, and one run's result silently overwrites the other's.


class _PausingTransport(LocalSimTransport):
    """Holds its pull into one local path until released: the window after a phase
    has checked the local file (and backed it up) and before it writes."""

    def __init__(self, device: Device, pause_at: Path):
        super().__init__(device)
        self.pause_at = pause_at
        self.paused = threading.Event()
        self.resume = threading.Event()

    def pull_files(self, remote_root: str, local_root: Path, rel_paths, **kwargs):  # noqa: ANN001
        if self.pause_at in [Path(local_root) / rel for rel in rel_paths] \
                and not self.paused.is_set():
            self.paused.set()
            if not self.resume.wait(timeout=30):
                raise AssertionError("the paused pull was never released")
        return super().pull_files(remote_root, local_root, rel_paths, **kwargs)


def _interleave(first, second, pausing: _PausingTransport) -> dict[str, object]:
    """Run ``first`` until it pauses in its write, let ``second`` run (to completion,
    unless something makes it wait), then release ``first``. Returns each outcome."""
    outcomes: dict[str, object] = {}

    def call(name, fn):  # noqa: ANN001
        try:
            outcomes[name] = fn()
        except BaseException as exc:  # noqa: BLE001 - reported by the assertions
            outcomes[name] = exc

    one = threading.Thread(target=call, args=("first", first), daemon=True)
    one.start()
    assert pausing.paused.wait(timeout=10), "the first phase never reached its write"
    two = threading.Thread(target=call, args=("second", second), daemon=True)
    two.start()
    two.join(timeout=2)  # unserialized, the second phase finishes inside this window
    pausing.resume.set()
    one.join(timeout=30)
    two.join(timeout=30)
    assert not one.is_alive() and not two.is_alive(), "a phase never finished"
    for name, outcome in outcomes.items():
        assert not isinstance(outcome, BaseException), f"{name} phase failed: {outcome!r}"
    return outcomes


def _sim_device(tmp_path: Path) -> Device:
    return Device.from_mapping(
        "LOCAL_SIM", {"kind": "local-sim", "project_root": str(tmp_path / "remote")}
    )


@pytest.mark.parametrize("first", ["commit", "ordinary"])
def test_concurrent_pullbacks_of_one_path_never_overwrite_each_other(
    tmp_path: Path, monkeypatch, first: str,
):
    """A commit run and an ordinary run both changed ``out/r.txt``. Whichever pullback
    writes it first wins; the other must see that write as a local change and save its
    own result as a conflict, never overwrite it (invariant 6)."""
    monkeypatch.setattr(reconcile_module, "LOCAL_WRITE_WAIT_SECONDS", 20.0, raising=False)
    local = tmp_path / "local" / "proj"
    (local / "out").mkdir(parents=True)
    target = local / "out" / "r.txt"
    target.write_text("as launched")
    pre_local = manifest(local)
    roots = {"commit": tmp_path / "remote" / "tree", "ordinary": tmp_path / "remote" / "proj"}
    produced = {"commit": "commit run result", "ordinary": "ordinary run's result"}
    pre_remote = {}
    for name, root in roots.items():
        (root / "out").mkdir(parents=True)
        (root / "out" / "r.txt").write_text("as launched")
        pre_remote[name] = manifest(root)
        (root / "out" / "r.txt").write_text(produced[name])  # the command's output

    def pullback(name: str, transport: LocalSimTransport):  # noqa: ANN202
        scoped = {"within": ["out/"], "include_paths": ["out/"]} if name == "commit" else {}
        return lambda: postrun_pullback(
            transport=transport, local_root=local, remote_root=str(roots[name]),
            excludes=["node_modules/**"], hash_below_bytes=1_000_000,
            pre_remote_manifest=pre_remote[name], pre_local_manifest=pre_local,
            backup_root=tmp_path / name / "backup",
            conflict_remote_root=tmp_path / name / "remote", **scoped,
        )

    second = "ordinary" if first == "commit" else "commit"
    pausing = _PausingTransport(_sim_device(tmp_path), target)
    outcomes = _interleave(
        pullback(first, pausing), pullback(second, make_transport(tmp_path / "remote")),
        pausing,
    )
    won, lost = outcomes["first"], outcomes["second"]

    # The phase that checked first writes first; the other sees its write.
    assert target.read_text() == produced[first]
    assert (won.pulled, won.conflicts) == (["out/r.txt"], [])
    assert (lost.pulled, lost.conflicts) == ([], ["out/r.txt"])
    assert (tmp_path / second / "remote" / "out" / "r.txt").read_text() == produced[second]
    assert lost.next_baseline is None


@pytest.mark.parametrize("first", ["preflight", "commit"])
def test_preflight_local_pull_and_a_commit_pullback_never_overwrite_each_other(
    tmp_path: Path, monkeypatch, first: str,
):
    """An ordinary run's preflight plans to pull a newer ``out/r.txt`` from its target
    while a commit run's pullback writes the same local file. If the commit result
    lands first, preflight must leave it and refuse to start; if preflight's pull lands
    first, the commit pullback must save its result as a conflict."""
    monkeypatch.setattr(reconcile_module, "LOCAL_WRITE_WAIT_SECONDS", 20.0, raising=False)
    local, remote_root, transport, backup = setup(tmp_path)
    (local / "out").mkdir()
    target = local / "out" / "r.txt"
    target.write_text("as launched")
    synced = reconcile(local, remote_root, transport, backup)
    assert not synced.has_conflicts
    (Path(remote_root) / "out" / "r.txt").write_text("newer on the target")
    tree = tmp_path / "remote" / "tree"
    (tree / "out").mkdir(parents=True)
    (tree / "out" / "r.txt").write_text("as launched")
    tree_pre = manifest(tree)
    (tree / "out" / "r.txt").write_text("commit run result")
    commit_conflicts = tmp_path / "commit" / "remote"

    def preflight(t: LocalSimTransport):  # noqa: ANN202
        return lambda: reconcile(
            local, remote_root, t, backup,
            prev_local=synced.local_manifest, prev_remote=synced.remote_manifest,
        )

    def commit_pullback(t: LocalSimTransport):  # noqa: ANN202
        return lambda: postrun_pullback(
            transport=t, local_root=local, remote_root=str(tree),
            excludes=["node_modules/**"], hash_below_bytes=1_000_000,
            pre_remote_manifest=tree_pre, pre_local_manifest=synced.local_manifest,
            backup_root=tmp_path / "commit" / "backup",
            conflict_remote_root=commit_conflicts,
            within=["out/"], include_paths=["out/"],
        )

    pausing = _PausingTransport(_sim_device(tmp_path), target)
    plain = make_transport(tmp_path / "remote")
    if first == "preflight":
        outcomes = _interleave(preflight(pausing), commit_pullback(plain), pausing)
        pre, post = outcomes["first"], outcomes["second"]
        assert target.read_text() == "newer on the target"
        assert (pre.pulled, pre.conflicts) == (["out/r.txt"], [])
        assert (post.pulled, post.conflicts) == ([], ["out/r.txt"])
        assert (commit_conflicts / "out" / "r.txt").read_text() == "commit run result"
    else:
        outcomes = _interleave(commit_pullback(pausing), preflight(plain), pausing)
        post, pre = outcomes["first"], outcomes["second"]
        assert target.read_text() == "commit run result"
        assert (post.pulled, post.conflicts) == (["out/r.txt"], [])
        # Preflight left the commit result in place and does not let the run start.
        assert pre.pulled == []
        assert [c.path for c in pre.conflicts] == ["out/r.txt"]
        assert (Path(remote_root) / "out" / "r.txt").read_text() == "newer on the target"


def _one_output(tmp_path: Path):  # noqa: ANN202
    """A run whose command changed ``out.txt``; returns the pullback to finish it."""
    local, remote_root, transport, backup = setup(tmp_path)
    (local / "out.txt").write_text("before")
    pre = reconcile(local, remote_root, transport, backup)
    (Path(remote_root) / "out.txt").write_text("after the run")
    events: list[tuple[str, dict]] = []

    def pullback(t=transport):  # noqa: ANN001, ANN202
        return postrun_pullback(
            transport=t, local_root=local, remote_root=remote_root,
            excludes=["node_modules/**"], hash_below_bytes=1_000_000,
            pre_remote_manifest=pre.remote_manifest, pre_local_manifest=pre.local_manifest,
            backup_root=backup, conflict_remote_root=tmp_path / "state" / "remote",
            report=lambda event, **fields: events.append((event, fields)),
        )
    return local, pullback, events


def test_local_write_lock_is_released_when_the_pullback_fails(tmp_path: Path):
    """A pullback that raises mid-write must not leave the tree locked: every later
    run of the project would otherwise wait on a holder that is still alive."""
    from remrun.state import LockError, local_write_lock

    local, pullback, _events = _one_output(tmp_path)
    held_during_write: list[bool] = []

    class FailingPull(LocalSimTransport):
        def pull_files(self, remote_root: str, local_root: Path, rel_paths, **kwargs):  # noqa: ANN001
            probe = local_write_lock(local)
            try:
                probe.acquire()
            except LockError:
                held_during_write.append(True)
            else:
                probe.release()
                held_during_write.append(False)
            raise TransportError("injected pull failure")

    with pytest.raises(TransportError, match="injected pull failure"):
        pullback(FailingPull(_sim_device(tmp_path)))
    assert held_during_write == [True]
    assert (local / "out.txt").read_text() == "before"
    local_write_lock(local).acquire().release()  # free again


def _case_insensitive(directory: Path) -> bool:
    probe = directory / "CaseProbe"
    probe.mkdir()
    try:
        return (directory / "caseprobe").exists()
    finally:
        probe.rmdir()


def test_every_spelling_of_a_project_root_shares_one_local_write_lock(tmp_path: Path):
    """On a case-insensitive filesystem `proj` and `PROJ` are one directory; a lock keyed
    on the spelling would let two runs write the same files unserialized."""
    from remrun.state import LockError, local_write_lock

    local = tmp_path / "proj"
    local.mkdir()
    (tmp_path / "alias").symlink_to(local, target_is_directory=True)
    spellings = [tmp_path / "alias"]
    if _case_insensitive(tmp_path):
        spellings.append(tmp_path / "PROJ")
    held = local_write_lock(local, tmp_path / "state").acquire()
    try:
        for other in spellings:
            with pytest.raises(LockError):
                local_write_lock(other, tmp_path / "state").acquire()
    finally:
        held.release()


def test_without_file_identity_every_spelling_still_shares_one_lock(tmp_path: Path, monkeypatch):
    """A filesystem that reports no inode cannot tell two spellings of one directory
    apart, so the lock must not fall back to the spelling."""
    import os as _os
    from remrun.state import LockError, local_write_lock

    a, b = tmp_path / "proj", tmp_path / "other"
    a.mkdir()
    b.mkdir()
    real_stat = Path.stat

    def no_inode(self, *args, **kwargs):  # noqa: ANN002, ANN003
        st = real_stat(self, *args, **kwargs)
        if self in (a.resolve(), b.resolve()):
            return _os.stat_result((st.st_mode, 0, st.st_dev, *tuple(st)[3:10]))
        return st

    monkeypatch.setattr(Path, "stat", no_inode)
    held = local_write_lock(a, tmp_path / "state").acquire()
    try:
        with pytest.raises(LockError):  # b stands in for a spelling that cannot be identified
            local_write_lock(b, tmp_path / "state").acquire()
    finally:
        held.release()


def test_dead_local_write_holder_is_reclaimed(tmp_path: Path, monkeypatch):
    """A controller killed mid-pullback leaves its lock behind; once its process has
    provably exited, the next writer reclaims it and says so."""
    from remrun.state import local_write_lock

    local, pullback, events = _one_output(tmp_path)
    stale = local_write_lock(local)
    stale.acquire()
    info = state_module.read_json(stale.path / "info.json")
    state_module.write_json(stale.path / "info.json", {**info, "pid": 4242})
    real = state_module.pid_liveness
    monkeypatch.setattr(
        state_module, "pid_liveness", lambda pid: False if pid == 4242 else real(pid)
    )

    post = pullback()

    assert post.pulled == ["out.txt"] and (local / "out.txt").read_text() == "after the run"
    assert [(e, f["lock"], f["pid"]) for e, f in events if e == "stale_lock_reclaimed"] == [
        ("stale_lock_reclaimed", "local_writes", 4242)
    ]
    assert not stale.path.exists()


def test_live_local_write_holder_bounds_the_wait_and_writes_nothing(
    tmp_path: Path, monkeypatch,
):
    """Another live process still writing into the tree is waited on, but not forever:
    the pullback then fails as a transfer error before touching the file."""
    from remrun.state import local_write_lock

    monkeypatch.setattr(reconcile_module, "LOCAL_WRITE_WAIT_SECONDS", 0.3)
    local, pullback, events = _one_output(tmp_path)
    holder = local_write_lock(local).acquire()
    try:
        with pytest.raises(TransportError, match="still writing into"):
            pullback()
    finally:
        holder.release()
    assert (local / "out.txt").read_text() == "before"
    assert [(e, f["lock"]) for e, f in events] == [("lock_wait", "local_writes")]

def _during_transfer(monkeypatch, action) -> None:
    """Run ``action`` once, while the first pulled file's bytes are arriving: after
    every check made before the transfer and before anything is written."""
    import remrun.transport as transport_module

    install = transport_module._install_pulled
    done: list[bool] = []

    def arriving(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        if not done:
            done.append(True)
            action()
        return install(*args, **kwargs)

    monkeypatch.setattr(transport_module, "_install_pulled", arriving)


@pytest.mark.parametrize("before", [None, b"original"])
@pytest.mark.parametrize("delivered", [b"my edits", b"incoming"])
def test_pullback_rechecks_after_download(tmp_path, monkeypatch, before, delivered):
    local, root, transport, backup = setup(tmp_path)
    dest = local / "out"
    if before:
        dest.write_bytes(before)
    pre = reconcile(local, root, transport, backup)
    source = Path(root) / "out"
    source.write_bytes(b"incoming")
    planned_mtime = dest.stat().st_mtime_ns if before else None
    installed = []

    def deliver() -> None:
        dest.write_bytes(delivered)
        if planned_mtime is not None:
            os.utime(dest, ns=(planned_mtime, planned_mtime))
        installed.append(dest.stat().st_ino)

    _during_transfer(monkeypatch, deliver)
    conflict = tmp_path / "conflict"
    result = postrun_pullback(
        transport=transport, local_root=local, remote_root=root, excludes=[],
        hash_below_bytes=1, pre_remote_manifest=pre.remote_manifest,
        pre_local_manifest=build_manifest(local, [], hash_below_bytes=1), backup_root=backup, conflict_remote_root=conflict,
    )
    assert dest.read_bytes() == delivered and dest.stat().st_ino == installed[0]
    assert not result.pulled
    if delivered == b"incoming":
        assert result.skipped_identical == ["out"] and result.next_baseline
    else:
        assert result.conflicts == ["out"] and result.next_baseline is None
        assert (conflict / "out").read_bytes() == b"incoming"


def _edit_during_download(monkeypatch, source: Path, dest: Path, edit: bytes) -> None:
    """While ``source`` downloads, rewrite ``dest`` and set its mtime back."""
    planned = dest.stat().st_mtime_ns

    def deliver() -> None:
        dest.write_bytes(edit)
        os.utime(dest, ns=(planned, planned))

    _during_transfer(monkeypatch, deliver)


def test_pullback_keeps_a_same_size_edit_of_an_unhashed_file(tmp_path, monkeypatch):
    """Above the hash threshold a planned file is known by size and mtime alone. An
    edit during the download that keeps both is still a local change: the ctime and
    file identity recorded before the check expose it, so it is never overwritten."""
    local, root, transport, backup = setup(tmp_path)
    dest = local / "out"
    dest.write_bytes(b"original")
    pre = reconcile(local, root, transport, backup)
    source = Path(root) / "out"
    source.write_bytes(b"remote output")
    _edit_during_download(monkeypatch, source, dest, b"my edits")
    conflict = tmp_path / "conflict"
    result = postrun_pullback(
        transport=transport, local_root=local, remote_root=root, excludes=[],
        hash_below_bytes=1, pre_remote_manifest=pre.remote_manifest,
        pre_local_manifest=build_manifest(local, [], hash_below_bytes=1),
        backup_root=backup, conflict_remote_root=conflict,
    )
    assert dest.read_bytes() == b"my edits"
    assert result.conflicts == ["out"] and not result.pulled and result.next_baseline is None
    assert (conflict / "out").read_bytes() == b"remote output"


def test_preflight_keeps_the_download_that_met_a_local_edit(tmp_path, monkeypatch):
    """Preflight pulls a newer target file; the local copy changes mid-download. The
    local edit stays, the run is refused, and the target's bytes are kept aside."""
    local, root, transport, backup = setup(tmp_path)
    dest = local / "data.txt"
    dest.write_bytes(b"synced")
    first = reconcile(local, root, transport, backup)
    source = Path(root) / "data.txt"
    source.write_bytes(b"newer on the target")
    _edit_during_download(monkeypatch, source, dest, b"edited")
    result = reconcile(local, root, transport, backup, first.local_manifest, first.remote_manifest)
    saved = backup.parent / "remote" / "data.txt"
    assert dest.read_bytes() == b"edited" and not result.pulled
    assert [c.path for c in result.conflicts] == ["data.txt"]
    assert str(saved) in result.conflicts[0].reason
    assert saved.read_bytes() == b"newer on the target"


# --- batched pullback over the production SSH backend ----------------------------------
#
# A run that writes thousands of small outputs must not pay one SSH round trip (or two)
# per file. These drive the real POSIX backend with a local shell in place of SSH and
# count every invocation.


def _pipe_transport(calls: list[str]):  # noqa: ANN202
    import sys

    from remrun.transport import SSHPosixTransport

    device = Device.from_mapping("macbox", {
        "kind": "ssh-posix", "os": "posix", "shell": "sh", "remote_python": sys.executable,
    })
    transport = SSHPosixTransport(device)
    transport._address = "example.com"

    def local_shell(_address, connect_timeout=None):  # noqa: ANN001
        calls.append("ssh")
        return ["/bin/sh", "-c"]

    transport._ssh_base = local_shell
    return transport


def _outputs_run(tmp_path: Path, count: int):  # noqa: ANN202
    """A run whose command wrote ``count`` small outputs plus a change to ``out/keep.txt``."""
    local, remote = tmp_path / "local", tmp_path / "remote"
    for root in (local, remote):
        (root / "out").mkdir(parents=True)
        (root / "out" / "keep.txt").write_text("before")
    pre_local, pre_remote = manifest(local), manifest(remote)
    (remote / "out" / "keep.txt").write_text("command result")
    for i in range(count):
        path = remote / "out" / f"part-{i:04d}.csv"
        path.write_bytes(bytes([i % 251]) * 2048)
        path.chmod(0o751 if i % 2 else 0o640)
        os.utime(path, ns=(1_700_000_000_123_456_789 + i, 1_700_000_000_123_456_789 + i))
    calls: list[str] = []

    def pullback(transport=None):  # noqa: ANN001, ANN202
        return postrun_pullback(
            transport=transport or _pipe_transport(calls), local_root=local,
            remote_root=str(remote), excludes=["node_modules/**"], hash_below_bytes=1_000_000,
            pre_remote_manifest=pre_remote, pre_local_manifest=pre_local,
            backup_root=tmp_path / "backup", conflict_remote_root=tmp_path / "conflict",
        )
    return local, remote, calls, pullback


def test_pullback_of_many_small_outputs_costs_one_call_per_batch(tmp_path: Path):
    """N small outputs cost the post-run manifest plus one call per 64-file archive,
    and every file arrives with the target's bytes, mode and exact mtime."""
    import math

    count = 200
    local, remote, calls, pullback = _outputs_run(tmp_path, count)
    post = pullback()

    assert len(post.pulled) == count + 1 and not post.conflicts and post.next_baseline
    assert len(calls) <= math.ceil((count + 1) / 64) + 1
    for source in (remote / "out").iterdir():
        target = local / "out" / source.name
        assert target.read_bytes() == source.read_bytes()
        assert target.stat().st_mtime_ns == source.stat().st_mtime_ns
        assert target.stat().st_mode & 0o777 == source.stat().st_mode & 0o777


def test_batched_pullback_keeps_a_local_edit_made_during_the_transfer(tmp_path, monkeypatch):
    """The user edits an output while its archive is in flight: the edit stays, the
    target's version is saved outside the project, and the rest of the batch lands."""
    local, remote, calls, pullback = _outputs_run(tmp_path, 3)
    _during_transfer(monkeypatch, lambda: (local / "out" / "keep.txt").write_text("my edit"))
    post = pullback()

    assert post.conflicts == ["out/keep.txt"] and post.next_baseline is None
    assert (local / "out" / "keep.txt").read_text() == "my edit"
    assert (tmp_path / "conflict" / "out" / "keep.txt").read_text() == "command result"
    assert sorted(post.pulled) == [f"out/part-{i:04d}.csv" for i in range(3)]


def test_batched_member_that_disagrees_with_the_manifest_is_refused(tmp_path: Path):
    """The target file changes after the post-run manifest (same size, new bytes). The
    archive carries the new bytes; they are refused, never installed."""
    local, remote, calls, pullback = _outputs_run(tmp_path, 3)
    transport = _pipe_transport(calls)
    listed = transport.manifest

    def then_rewrite(*args, **kwargs):  # noqa: ANN002, ANN003
        result = listed(*args, **kwargs)
        (remote / "out" / "part-0001.csv").write_bytes(b"\xff" * 2048)
        return result

    transport.manifest = then_rewrite
    with pytest.raises(TransportError, match="part-0001.csv: the target's file changed after"):
        pullback(transport)
    assert not (local / "out" / "part-0001.csv").exists()
    assert not list((local / "out").glob(".remrun-tmp-*"))


def test_pullback_rechecks_checkout_after_wait_for_write_lock(tmp_path, monkeypatch):
    from contextlib import contextmanager

    local, remote, transport, backup = setup(tmp_path)
    pre = reconcile(local, remote, transport, backup)
    (Path(remote) / "result.txt").write_text("remote result")

    @contextmanager
    def removed_while_waiting(*args):
        local.rename(local.with_name("archived"))
        yield

    monkeypatch.setattr(reconcile_module, "_local_writes", removed_while_waiting)
    with pytest.raises(TransportError, match="is missing"):
        postrun_pullback(
            transport=transport, local_root=local, remote_root=remote, excludes=[],
            hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert not local.exists()


def test_pullback_never_writes_into_a_replacement_checkout(tmp_path):
    # The checkout the run launched from is moved away and another directory takes
    # its path: outputs belong to the original, so nothing may land in the newcomer.
    local, remote, transport, backup = setup(tmp_path)
    pre = reconcile(local, remote, transport, backup)
    launched = directory_identity(local)
    (Path(remote) / "out").mkdir()
    (Path(remote) / "out" / "result.txt").write_text("remote result")
    local.rename(local.with_name("archived"))
    local.mkdir()
    with pytest.raises(TransportError, match="no longer the checkout"):
        postrun_pullback(
            transport=transport, local_root=local, checkout=launched, remote_root=remote,
            excludes=[], hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert list(local.iterdir()) == []


@pytest.mark.parametrize("rel", ["result.txt", "out/deep/result.txt"])
def test_pull_never_recreates_a_checkout_removed_after_its_last_check(tmp_path, monkeypatch, rel):
    # The checkout passes every identity check and is removed just before the
    # transport writes. Recreating its path would deliver the output into a directory
    # that is not the checkout, so the pull fails instead.
    local, remote, transport, backup = setup(tmp_path)
    pre = reconcile(local, remote, transport, backup)
    target = Path(remote) / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("remote result")
    _during_transfer(monkeypatch, lambda: local.rename(local.with_name("archived")))
    with pytest.raises(TransportError):
        postrun_pullback(
            transport=transport, local_root=local, remote_root=remote, excludes=[],
            hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert not local.exists()
    assert not (local.with_name("archived") / rel).exists()


def test_checkout_swapped_while_a_file_transfers_receives_nothing(tmp_path, monkeypatch):
    # The swap lands after every check made before the transfer, while the bytes are
    # still arriving: the identity check at the final rename is what refuses it.
    local, remote, transport, backup = setup(tmp_path)
    pre = reconcile(local, remote, transport, backup)
    launched = directory_identity(local)
    (Path(remote) / "result.txt").write_text("remote result")
    archived = local.with_name("archived")

    def swap() -> None:
        local.rename(archived)
        local.mkdir()

    _during_transfer(monkeypatch, swap)
    with pytest.raises(TransportError, match="no longer the checkout"):
        postrun_pullback(
            transport=transport, local_root=local, checkout=launched, remote_root=remote,
            excludes=[], hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert list(local.iterdir()) == []
    assert not (archived / "result.txt").exists()


def test_pullback_refuses_a_checkout_its_filesystem_cannot_identify(tmp_path, monkeypatch):
    # With inode number 0 every directory on the filesystem looks the same, so a
    # replacement would pass the identity check: nothing is delivered at all.
    local, remote, transport, backup = setup(tmp_path)
    pre = reconcile(local, remote, transport, backup)
    (Path(remote) / "result.txt").write_text("remote result")
    resolved = local.resolve()
    real_stat = Path.stat

    def no_inode(self, *args, **kwargs):
        info = real_stat(self, *args, **kwargs)
        if self != resolved:
            return info
        return os.stat_result((info.st_mode, 0, *tuple(info)[2:]))

    monkeypatch.setattr(Path, "stat", no_inode)
    launched = directory_identity(local)
    with pytest.raises(TransportError, match="reports no inode numbers"):
        postrun_pullback(
            transport=transport, local_root=local, checkout=launched, remote_root=remote,
            excludes=[], hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert not (local / "result.txt").exists()


@pytest.mark.parametrize("reply", [b'{"version": 1}', b"{}", b'{"version": 1, "files": []}',
                                   b'{"version": 2, "files": {}}',
                                   b'{"version": 1, "files": {"out/keep.txt": {"kind": "file"}}}'])
def test_malformed_remote_manifest_never_reads_as_deleted_files(tmp_path: Path, reply: bytes):
    """A target that answers with a partial manifest has not reported every file gone.
    Reading it as empty would mirror deletions of files that still exist there."""
    import subprocess

    local = tmp_path / "local"
    (local / "out").mkdir(parents=True)
    (local / "out" / "keep.txt").write_text("unchanged")
    pre = manifest(local)
    transport = _pipe_transport([])
    transport._runner = lambda request: subprocess.CompletedProcess([], 0, reply, b"")

    with pytest.raises(TransportError, match="remote manifest is malformed"):
        postrun_pullback(
            transport=transport, local_root=local, remote_root="/remote", excludes=[],
            hash_below_bytes=1_000_000, pre_remote_manifest=pre, pre_local_manifest=pre,
            backup_root=tmp_path / "backup", conflict_remote_root=tmp_path / "conflict",
        )
    assert (local / "out" / "keep.txt").read_text() == "unchanged"


def test_malformed_stored_manifest_raises_instead_of_reading_empty(tmp_path: Path):
    from remrun.state import ManifestFormatError, read_manifest

    (tmp_path / "missing.json").unlink(missing_ok=True)
    assert read_manifest(tmp_path / "missing.json") == {}
    (tmp_path / "partial.json").write_text('{"version": 1}')
    with pytest.raises(ManifestFormatError):
        read_manifest(tmp_path / "partial.json")


def test_preflight_push_keeps_a_target_edit_made_after_listing(tmp_path, monkeypatch):
    """Preflight pushes a newer local file; the target copy changes after preflight
    listed it. The target's edit stays and the run is refused, never overwritten."""
    local, root, transport, backup = setup(tmp_path)
    (local / "data.txt").write_text("synced")
    first = reconcile(local, root, transport, backup)
    (local / "data.txt").write_text("local update")
    push = transport.push_files

    def edited_then_pushed(local_root, remote_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003
        (Path(root) / "data.txt").write_text("target edit")
        return push(local_root, remote_root, rel_paths, **kwargs)

    monkeypatch.setattr(transport, "push_files", edited_then_pushed)
    result = reconcile(local, root, transport, backup, first.local_manifest, first.remote_manifest)
    assert (Path(root) / "data.txt").read_text() == "target edit"
    assert [c.path for c in result.conflicts] == ["data.txt"] and not result.pushed
    assert (local / "data.txt").read_text() == "local update"


def test_pullback_plans_from_its_scan_and_keeps_a_later_same_size_edit(tmp_path, monkeypatch):
    """Above the hash cap the post-run scan knows a file by size, mtime and identity.
    An edit made after that scan which restores size and mtime is still a local change:
    the planned identity comes from the scan, not from a later look."""
    local, root, transport, backup = setup(tmp_path)
    dest = local / "out"
    dest.write_bytes(b"original")
    pre = reconcile(local, root, transport, backup)
    (Path(root) / "out").write_bytes(b"remote output!")
    scan = reconcile_module._build_local_manifest
    edited: list[bool] = []

    def scan_then_edit(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        listed = scan(*args, **kwargs)
        if not edited:
            edited.append(True)
            mtime = dest.stat().st_mtime_ns
            dest.write_bytes(b"my edits")
            os.utime(dest, ns=(mtime, mtime))
        return listed

    monkeypatch.setattr(reconcile_module, "_build_local_manifest", scan_then_edit)
    conflict = tmp_path / "conflict"
    result = postrun_pullback(
        transport=transport, local_root=local, remote_root=root, excludes=[],
        hash_below_bytes=1, pre_remote_manifest=pre.remote_manifest,
        pre_local_manifest=build_manifest(local, [], hash_below_bytes=1),
        backup_root=backup, conflict_remote_root=conflict,
    )
    assert dest.read_bytes() == b"my edits"
    assert result.conflicts == ["out"] and result.next_baseline is None
    assert (conflict / "out").read_bytes() == b"remote output!"


@pytest.mark.parametrize("change", ["rewrite", "chmod"])
def test_pullback_refuses_a_target_file_changed_after_its_listing(tmp_path, change):
    """The hash, mtime and mode a pull installs are the post-run listing's. A target
    file rewritten after it (same size, above the hash cap) or given another mode
    (same bytes and mtime) is refused, not delivered as the listed version."""
    local, remote, calls, pullback = _outputs_run(tmp_path, 0)
    target = remote / "out" / "big.bin"
    target.write_bytes(b"A" * 2_000_000)
    target.chmod(0o644)
    transport = _pipe_transport(calls)
    listed = transport.manifest

    def then_change(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        entries = listed(*args, **kwargs)
        assert entries["out/big.bin"].mode == 0o644  # the listing carries the mode
        if change == "rewrite":
            mtime = target.stat().st_mtime_ns
            target.write_bytes(b"B" * 2_000_000)
            os.utime(target, ns=(mtime + 1_000_000_000, mtime + 1_000_000_000))
        else:
            target.chmod(0o755)
        return entries

    transport.manifest = then_change
    with pytest.raises(TransportError, match="changed .*after it was listed"):
        pullback(transport)
    assert not (local / "out" / "big.bin").exists()


def test_pull_never_writes_through_a_parent_swapped_for_a_link_mid_transfer(tmp_path, monkeypatch):
    """The output's directory is replaced by a link while its bytes arrive. The pull
    stays in the directory it opened; nothing lands where the link points."""
    import shutil

    local, root, transport, backup = setup(tmp_path)
    (local / "out" / "sub").mkdir(parents=True)
    (local / "out" / "sub" / "keep.txt").write_text("k")
    pre = reconcile(local, root, transport, backup)
    (Path(root) / "out" / "sub" / "result.txt").write_text("remote result")
    outside = tmp_path / "outside"
    outside.mkdir()
    copy = shutil.copyfileobj
    swapped: list[bool] = []

    def swap_then_copy(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        if not swapped:
            swapped.append(True)
            (local / "out" / "sub").rename(local / "out" / "moved")
            (local / "out" / "sub").symlink_to(outside, target_is_directory=True)
        return copy(*args, **kwargs)

    monkeypatch.setattr(shutil, "copyfileobj", swap_then_copy)
    with pytest.raises(TransportError):
        postrun_pullback(
            transport=transport, local_root=local, remote_root=root, excludes=[],
            hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert swapped and list(outside.iterdir()) == []


def test_partial_pullback_says_exactly_what_landed(tmp_path):
    """The first outputs land, the next fails verification: the failure carries the
    settled outcomes, so the caller can report what was delivered and what was not."""
    from dataclasses import replace

    from remrun.reconcile import PullbackIncomplete

    local, remote, calls, pullback = _outputs_run(tmp_path, 2)
    transport = _pipe_transport(calls)
    listed = transport.manifest

    def then_corrupt(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        entries = listed(*args, **kwargs)
        # The listing promises other bytes than the target sends for this one.
        rel = "out/part-0001.csv"
        entries[rel] = replace(entries[rel], sha256="0" * 64)
        return entries

    transport.manifest = then_corrupt
    with pytest.raises(PullbackIncomplete, match="part-0001.csv: the bytes disagree") as caught:
        pullback(transport)
    partial = caught.value.partial
    assert partial.pulled == ["out/keep.txt", "out/part-0000.csv"]
    assert partial.failed == ["out/part-0001.csv"] and partial.next_baseline is None
    assert not (local / "out" / "part-0001.csv").exists()


def test_pullback_refuses_a_missing_target_root(tmp_path: Path):
    """A target root that vanished lists as empty. That is never every file deleted:
    the pullback stops and the unchanged local files stay."""
    import shutil

    local, root, transport, backup = setup(tmp_path)
    (local / "keep.txt").write_text("unchanged")
    pre = reconcile(local, root, transport, backup)
    shutil.rmtree(root)
    with pytest.raises(TransportError, match="project root .* is missing or not a directory; nothing was deleted"):
        postrun_pullback(
            transport=transport, local_root=local, remote_root=root, excludes=[],
            hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert (local / "keep.txt").read_text() == "unchanged"


@pytest.mark.parametrize("stored", ["null", "{}", "not json", '{"version": 1}'])
def test_stored_manifests_and_baselines_never_read_as_empty(tmp_path: Path, stored: str):
    from remrun.state import ManifestFormatError, baseline_dir, read_baseline, read_manifest

    (tmp_path / "manifest.json").write_text(stored)
    with pytest.raises(ManifestFormatError):
        read_manifest(tmp_path / "manifest.json")
    baseline = baseline_dir("TARGET", "project", tmp_path) / "baseline.json"
    baseline.parent.mkdir(parents=True)
    baseline.write_text(stored)
    with pytest.raises(ManifestFormatError):
        read_baseline("TARGET", "project", tmp_path)
    assert read_manifest(tmp_path / "absent.json") == {}


def _replace_keeping_size_and_mtime(path: Path, data: bytes, how: str) -> None:
    """Swap ``path``'s bytes for ``data`` (same size) and set the mtime back: by writing
    in place, or by renaming a new file over it."""
    mtime = path.stat().st_mtime_ns
    if how == "in place":
        path.write_bytes(data)
        os.utime(path, ns=(mtime, mtime))
    else:
        staged = path.with_name(path.name + ".new")
        staged.write_bytes(data)
        os.utime(staged, ns=(mtime, mtime))
        staged.replace(path)


@pytest.mark.parametrize("how", ["in place", "renamed over"])
def test_pullback_never_delivers_a_large_file_replaced_after_listing(tmp_path, how):
    """Above the hash cap a listed file is known by its identity. A same-size
    replacement that keeps the mtime is another version: refused, never installed as
    the listed one."""
    local, remote, calls, pullback = _outputs_run(tmp_path, 0)
    target = remote / "out" / "big.bin"
    target.write_bytes(b"A" * 2_000_000)
    transport = _pipe_transport(calls)
    listed = transport.manifest

    def then_replace(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        entries = listed(*args, **kwargs)
        assert entries["out/big.bin"].sha256 is None  # above the hash cap
        _replace_keeping_size_and_mtime(target, b"B" * 2_000_000, how)
        return entries

    transport.manifest = then_replace
    with pytest.raises(TransportError, match="changed .*after it was listed"):
        pullback(transport)
    assert not (local / "out" / "big.bin").exists()


@pytest.mark.parametrize("how", ["in place", "renamed over"])
def test_preflight_never_pulls_a_large_file_replaced_after_listing(tmp_path, monkeypatch, how):
    """Preflight pulls a newer target file above the hash cap. Replaced after the
    listing with the same size and mtime, it is refused: every pulled member is bound
    to its listed identity or hash."""
    local, root, transport, backup = setup(tmp_path)
    (local / "big.bin").write_bytes(b"A" * 2_000_000)
    first = reconcile(local, root, transport, backup)
    target = Path(root) / "big.bin"
    target.write_bytes(b"N" * 2_000_000)
    listed = transport.manifest
    calls: list[int] = []

    def then_replace(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        entries = listed(*args, **kwargs)
        if not calls:
            calls.append(1)
            _replace_keeping_size_and_mtime(target, b"X" * 2_000_000, how)
        return entries

    monkeypatch.setattr(transport, "manifest", then_replace)
    with pytest.raises(TransportError, match="changed after it was listed"):
        reconcile(local, root, transport, backup, first.local_manifest, first.remote_manifest)
    assert (local / "big.bin").read_bytes() == b"A" * 2_000_000


def test_making_parents_never_follows_a_link_out_of_the_tree(tmp_path: Path):
    """``out`` became a link before a pull needs ``out/new/``: the new directory must
    not be created where the link points."""
    from remrun.transport import make_local_parents

    root, outside = tmp_path / "root", tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (root / "out").symlink_to(outside, target_is_directory=True)
    with pytest.raises(TransportError, match="crosses a link"):
        make_local_parents(root, "out/new/result.txt")
    assert list(outside.iterdir()) == []
    make_local_parents(root, "kept/new/result.txt")
    assert (root / "kept" / "new").is_dir()


def test_pullback_never_creates_an_output_directory_through_a_link(tmp_path: Path):
    """The local ``out`` is replaced by a link after the run: the pullback of a new
    ``out/new/result.txt`` stops instead of making ``new`` where the link points."""
    local, root, transport, backup = setup(tmp_path)
    (local / "out").mkdir()
    (local / "out" / "keep.txt").write_text("k")
    pre = reconcile(local, root, transport, backup)
    (Path(root) / "out" / "new").mkdir()
    (Path(root) / "out" / "new" / "result.txt").write_text("remote result")
    outside = tmp_path / "outside"
    outside.mkdir()
    (local / "out").rename(tmp_path / "moved-out")
    (local / "out").symlink_to(outside, target_is_directory=True)
    with pytest.raises(TransportError):
        postrun_pullback(
            transport=transport, local_root=local, remote_root=root, excludes=[],
            hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert list(outside.iterdir()) == []


def test_a_skip_is_counted_only_while_the_file_still_holds_the_bytes(tmp_path, monkeypatch):
    """The post-run scan finds the output already delivered, then the file changes
    before the pullback decides. It is not counted as already in place, and its
    baseline does not advance: the change is handled like any other."""
    local, root, transport, backup = setup(tmp_path)
    dest = local / "out.txt"
    dest.write_text("old")
    pre = reconcile(local, root, transport, backup)
    (Path(root) / "out.txt").write_text("new result")
    dest.write_text("new result")  # delivered by another writer during the run
    scan = reconcile_module._build_local_manifest
    edited: list[bool] = []

    def scan_then_edit(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        listed = scan(*args, **kwargs)
        if not edited:
            edited.append(True)
            dest.write_text("my edit")
        return listed

    monkeypatch.setattr(reconcile_module, "_build_local_manifest", scan_then_edit)
    result = postrun_pullback(
        transport=transport, local_root=local, remote_root=root, excludes=[],
        hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
        pre_local_manifest=pre.local_manifest, backup_root=backup,
        conflict_remote_root=tmp_path / "conflicts",
    )
    assert result.skipped_identical == [] and result.conflicts == ["out.txt"]
    assert result.next_baseline is None and dest.read_text() == "my edit"


def test_every_settled_member_is_recorded_when_an_earlier_one_fails_verification(
    tmp_path, monkeypatch,
):
    """A batch installs A and B, then A fails the controller's own verification. B
    landed, so it is reported as pulled beside A's failure."""
    from remrun.reconcile import PullbackIncomplete

    local, remote, calls, pullback = _outputs_run(tmp_path, 2)
    transport = _pipe_transport(calls)
    pull = transport.pull_files

    def then_disturb(remote_root, local_root, rel_paths, **kwargs):  # noqa: ANN001, ANN003, ANN202
        outcomes = pull(remote_root, local_root, rel_paths, **kwargs)
        (local_root / "out" / "keep.txt").write_text("changed under the pull")
        return outcomes

    transport.pull_files = then_disturb
    with pytest.raises(PullbackIncomplete, match="pull verification failed for out/keep.txt") as caught:
        pullback(transport)
    partial = caught.value.partial
    assert partial.failed == ["out/keep.txt"]
    assert partial.pulled == ["out/keep.txt", "out/part-0000.csv", "out/part-0001.csv"]
    assert partial.next_baseline is None


@pytest.mark.parametrize("backend", ["local-sim", "ssh-posix"])
def test_pullback_refuses_a_target_root_replaced_by_a_file(tmp_path, backend):
    """The target's project root became a regular file. Its listing is not an empty
    tree, and no prior file is mirrored as deleted."""
    import shutil

    local, root, transport, backup = setup(tmp_path)
    (local / "keep.txt").write_text("unchanged")
    pre = reconcile(local, root, transport, backup)
    shutil.rmtree(root)
    Path(root).write_text("not a directory")
    if backend == "ssh-posix":
        transport = _pipe_transport([])
    with pytest.raises(TransportError, match="not a directory"):
        postrun_pullback(
            transport=transport, local_root=local, remote_root=root, excludes=[],
            hash_below_bytes=1000, pre_remote_manifest=pre.remote_manifest,
            pre_local_manifest=pre.local_manifest, backup_root=backup,
            conflict_remote_root=tmp_path / "conflicts",
        )
    assert (local / "keep.txt").read_text() == "unchanged"


def test_a_verification_that_raises_still_lists_every_member_that_landed(tmp_path, monkeypatch):
    """Inspecting the first installed member raises. That member fails alone, and every
    member that landed in the batch, it included, is still listed as pulled."""
    from remrun.reconcile import PullbackIncomplete

    local, remote, calls, pullback = _outputs_run(tmp_path, 2)
    transport = _pipe_transport(calls)
    pull, inspect = transport.pull_files, reconcile_module._fresh_local_entry
    pulled: list[bool] = []

    def pulled_then_flag(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        outcomes = pull(*args, **kwargs)
        pulled.append(True)
        return outcomes

    def unreadable_first(path, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if pulled and path.name == "keep.txt":
            raise TransportError(f"cannot hash local file {path}: I/O error")
        return inspect(path, **kwargs)

    transport.pull_files = pulled_then_flag
    monkeypatch.setattr(reconcile_module, "_fresh_local_entry", unreadable_first)
    with pytest.raises(PullbackIncomplete, match="pull verification failed for out/keep.txt") as caught:
        pullback(transport)
    partial = caught.value.partial
    assert partial.pulled == ["out/keep.txt", "out/part-0000.csv", "out/part-0001.csv"]
    assert partial.failed == ["out/keep.txt"]


@pytest.mark.parametrize("change", ["target", "unhashed-target", "link", "origin"])
def test_remote_delete_rechecks_planned_state(tmp_path, change):
    local, root, transport, backup = setup(tmp_path)
    source = local / "report.txt"
    target = Path(root) / source.name
    source.write_bytes(b"before")
    options = dict(transport=transport, local_root=local, remote_root=root, excludes=[],
                   hash_below_bytes=1 if change == "unhashed-target" else 100,
                   backup_root=backup, conflict_remote_root=backup.parent / "remote")
    first = preflight_reconcile(**options, prev_local=None, prev_remote=None)
    source.unlink()

    def edit():
        if change == "link":
            target.unlink()
            target.symlink_to("absent")
        elif change == "origin":
            source.write_bytes(b"edited")
        else:
            _replace_keeping_size_and_mtime(target, b"edited", "renamed over")

    _converge_after_manifest(transport, edit)
    result = preflight_reconcile(**options, prev_local=first.local_manifest,
                                 prev_remote=first.remote_manifest)

    if change == "link":
        assert target.is_symlink()
    else:
        assert target.exists()
        assert target.read_bytes() == (b"before" if change == "origin" else b"edited")
    if change == "unhashed-target":
        assert result.remote_manifest[target.name].sha256 is None
    assert result.deleted_remote == []
    assert [item.path for item in result.conflicts] == [source.name]


@pytest.mark.parametrize("changed_side", ["target", "origin"])
@pytest.mark.parametrize("phase", ["preflight", "pullback"])
def test_local_delete_rechecks_planned_state_after_backup(tmp_path, monkeypatch, phase, changed_side):
    local, root, transport, backup = setup(tmp_path)
    target = local / "report.txt"
    target.write_bytes(b"before")
    first = reconcile(local, root, transport, backup)
    origin = Path(root) / target.name
    origin.unlink()
    copy = reconcile_module._backup_local

    def copy_then_edit(*args):
        copy(*args)
        (target if changed_side == "target" else origin).write_bytes(b"edited")

    monkeypatch.setattr(reconcile_module, "_backup_local", copy_then_edit)
    if phase == "preflight":
        result = reconcile(local, root, transport, backup, first.local_manifest, first.remote_manifest)
    else:
        result = postrun_pullback(
            transport=transport, local_root=local, remote_root=root, excludes=[],
            hash_below_bytes=100, pre_local_manifest=first.local_manifest,
            pre_remote_manifest=first.remote_manifest, backup_root=backup,
            conflict_remote_root=backup.parent / "remote",
        )
    assert target.exists()
    assert target.read_bytes() == (b"edited" if changed_side == "target" else b"before")
    assert result.deleted_local == []
    if phase == "preflight":
        assert [item.path for item in result.conflicts] == [target.name]
    else:
        assert result.conflicts == [target.name] and result.next_baseline is None


@pytest.mark.parametrize("local_edit", [True, False], ids=["local-edit", "remote-output"])
def test_mtime_restored_during_run(tmp_path, local_edit):
    local, root, transport, backup = setup(tmp_path)
    dest = local / "report.txt"
    target = Path(root) / dest.name
    dest.write_bytes(b"before")
    args = dict(transport=transport, local_root=local, remote_root=root, excludes=[],
                hash_below_bytes=1, backup_below_bytes=1, backup_root=backup,
                conflict_remote_root=backup.parent / "remote")
    initial = preflight_reconcile(**args, prev_local=None, prev_remote=None)
    pre = preflight_reconcile(**args, prev_local=initial.local_manifest,
                              prev_remote=initial.remote_manifest)
    assert not pre.has_conflicts
    for listing in (pre.local_manifest, pre.remote_manifest):
        assert listing[dest.name].sha256 is None and listing[dest.name].identity is not None

    if local_edit:
        _replace_keeping_size_and_mtime(dest, b"edited", "renamed over")
        target.write_bytes(b"remote output")
    else:
        _replace_keeping_size_and_mtime(target, b"remote", "renamed over")
    post = postrun_pullback(**args, pre_local_manifest=pre.local_manifest,
                            pre_remote_manifest=pre.remote_manifest)
    if local_edit:
        assert dest.read_bytes() == b"edited"
        assert post.conflicts == [dest.name] and post.next_baseline is None
        assert (args["conflict_remote_root"] / dest.name).read_bytes() == target.read_bytes()
    else:
        assert post.pulled == [dest.name]
        assert dest.read_bytes() == b"remote" and post.next_baseline is not None


@pytest.mark.parametrize("phase", ["preflight-local", "preflight-remote", "pullback"])
def test_legacy_unhashed_baseline_preserves_delete_and_pullback(tmp_path, phase):
    local, root, transport, backup = setup(tmp_path)
    remote = Path(root)
    remote.mkdir(exist_ok=True, parents=True)
    for folder in (local, remote):
        for name in ("deleted", "unchanged", "output"):
            (folder / name).write_bytes(b"before")
    def legacy(folder):
        raw = state_module.manifest_to_json(build_manifest(folder, [], hash_below_bytes=1))
        raw = {"version": 1, "files": {entry.pop("path"): entry for entry in raw["files"]}}
        for entry in raw["files"].values():
            assert entry["sha256"] is None
            for key in ("dev", "ino", "ctime_ns"):
                entry.pop(key)
        return state_module.manifest_from_json(raw)

    left, right = legacy(local), legacy(remote)
    opts = dict(transport=transport, local_root=local, remote_root=root, excludes=[],
                hash_below_bytes=1, backup_root=backup, conflict_remote_root=backup.parent / "remote")
    origin = local if phase == "preflight-remote" else remote
    (origin / "deleted").unlink()
    if phase == "pullback":
        (remote / "output").write_bytes(b"after")
        result = postrun_pullback(**opts, pre_local_manifest=left, pre_remote_manifest=right,
                                  write_scope_paths=["deleted", "output"])
        assert result.conflicts == []
        assert result.pulled == ["output"] and (local / "output").read_bytes() == b"after"
        for baseline in (result.next_baseline.local_manifest, result.next_baseline.remote_manifest):
            assert baseline["unchanged"].identity is not None
    else:
        result = preflight_reconcile(**opts, prev_local=left, prev_remote=right)
        assert result.conflicts == []
        assert result.local_manifest["unchanged"].identity is not None
    assert not (local / "deleted").exists() and not (remote / "deleted").exists()


@pytest.mark.parametrize("phase", ["preflight-local", "preflight-remote", "pullback"])
def test_identityless_new_manifest_preserves_same_size_edit(tmp_path, phase):
    local, root, transport, backup = setup(tmp_path)
    remote = Path(root)
    remote.mkdir(parents=True, exist_ok=True)
    for folder in (local, remote):
        (folder / "report").write_bytes(b"before")

    def stripped(folder):
        raw = state_module.manifest_to_json(build_manifest(folder, [], hash_below_bytes=1))
        assert raw["version"] == 2
        for entry in raw["files"]:
            for key in ("dev", "ino", "ctime_ns"):
                entry.pop(key)
        return state_module.manifest_from_json(raw)

    left, right = stripped(local), stripped(remote)
    origin, dest = (local, remote) if phase == "preflight-remote" else (remote, local)
    (origin / "report").unlink()
    _replace_keeping_size_and_mtime(dest / "report", b"edited", "in place")
    opts = dict(transport=transport, local_root=local, remote_root=root, excludes=[],
                hash_below_bytes=1, backup_root=backup, conflict_remote_root=backup.parent / "remote")
    if phase == "pullback":
        result = postrun_pullback(**opts, pre_local_manifest=left, pre_remote_manifest=right)
        assert result.conflicts == ["report"] and result.next_baseline is None
    else:
        result = preflight_reconcile(**opts, prev_local=left, prev_remote=right)
        assert [item.path for item in result.conflicts] == ["report"]
    assert (dest / "report").read_bytes() == b"edited"


def test_hashed_windows_delete_rechecks_after_origin_authorization(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from remrun.transport import _checkout_helper

    local, remote, transport, _ = setup(tmp_path)
    Path(remote).mkdir()
    target = local / "report"
    target.write_bytes(b"before")
    planned = build_manifest(local, [], hash_below_bytes=100)[target.name]
    paths = _checkout_helper("remote.transfer_paths")
    monkeypatch.setattr(paths, "NT", True)

    # Match Windows' creation-time semantics even on a POSIX test host.
    class WindowsOS:
        def __getattr__(self, name):
            return getattr(os, name)

        def stat(self, *args, **kwargs):
            info = os.stat(*args, **kwargs)
            return SimpleNamespace(st_mode=info.st_mode, st_dev=info.st_dev, st_ino=info.st_ino,
                                   st_size=info.st_size, st_mtime_ns=info.st_mtime_ns,
                                   st_ctime_ns=0)

    monkeypatch.setattr(paths, "os", WindowsOS())
    result = transport.mirror_delete(
        local, remote, target.name, expected=planned, delete_local=True,
        before_unlink=lambda: _replace_keeping_size_and_mtime(target, b"edited", "in place"),
    )
    assert result == "conflict" and target.read_bytes() == b"edited"


def test_hashed_pull_rechecks_after_checkout_authorization(tmp_path):
    from remrun.transport import PullDestination

    local, remote, transport, backup = setup(tmp_path)
    Path(remote).mkdir()
    target = local / "report"
    target.write_bytes(b"before")
    (Path(remote) / target.name).write_bytes(b"remote")
    listed = build_manifest(Path(remote), [], hash_below_bytes=100)[target.name]
    destination = PullDestination(
        expected=build_manifest(local, [], hash_below_bytes=100)[target.name],
        incoming=listed, conflict_copy=backup / target.name,
        before_install=lambda: _replace_keeping_size_and_mtime(target, b"edited", "in place"),
    )
    outcomes = transport.pull_files(remote, local, [target.name], destinations={target.name: destination})
    assert outcomes == {target.name: "conflict"} and target.read_bytes() == b"edited"
    assert destination.conflict_copy.read_bytes() == b"remote"


def _pull_after(t, local, remote_root, tmp_path, pre_local, pre_remote, **kwargs):  # noqa: ANN001, ANN003
    return postrun_pullback(
        transport=t, local_root=local, remote_root=remote_root, hash_below_bytes=1_000_000,
        pre_remote_manifest=pre_remote, pre_local_manifest=pre_local,
        backup_root=tmp_path / "state" / "backup",
        conflict_remote_root=tmp_path / "state" / "remote", **kwargs,
    )


def test_distinct_names_on_a_case_sensitive_controller_are_deleted_as_listed(
    tmp_path: Path, monkeypatch
):
    """Where the controller tells `a.txt` from `A.txt`, they are two files: a command
    that deletes only `a.txt` has its deletion mirrored, never held for `A.txt`."""
    from test_commit_run import _case_sensitive_target_lookups

    local, remote_root, t, _backup = setup(tmp_path)
    (local / "a.txt").write_text("lower", encoding="utf-8")
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    (remote / "A.txt").write_text("upper", encoding="utf-8")
    after = build_manifest(remote, [], hash_below_bytes=1_000_000)
    pre_local = build_manifest(local, [], hash_below_bytes=1_000_000)
    # The target listed both at launch; this filesystem can hold only one of them.
    pre_remote = {**after, "a.txt": pre_local["a.txt"]}
    monkeypatch.setattr(reconcile_module, "case_insensitive", lambda key: False)
    _case_sensitive_target_lookups(monkeypatch)

    post = _pull_after(t, local, remote_root, tmp_path, pre_local, pre_remote,
                       excludes=[], post_remote_manifest=after)
    assert (post.conflicts, post.deleted_local) == ([], ["a.txt"])
    assert not (local / "a.txt").exists()


def test_a_file_renamed_into_a_folder_of_its_own_name_keeps_the_local_file(
    tmp_path: Path, monkeypatch
):
    """A case-sensitive target moved `out/keep.txt` to `OUT/KEEP.txt/inside`, outside the
    output's spelling. The folder `OUT/KEEP.txt` names the same entry as `out/keep.txt`
    on a controller that ignores case, so the deletion is held and the file kept."""
    from test_commit_run import _case_sensitive_target_lookups

    local, remote_root, t, _backup = setup(tmp_path)
    (local / "out").mkdir()
    (local / "out" / "keep.txt").write_text("kept", encoding="utf-8")
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    pre_local = build_manifest(local, [], hash_below_bytes=1_000_000)
    pre_remote = dict(pre_local)
    (remote / "OUT" / "KEEP.txt").mkdir(parents=True)
    (remote / "OUT" / "KEEP.txt" / "inside").write_text("kept", encoding="utf-8")
    after = build_manifest(remote, [], hash_below_bytes=1_000_000)
    monkeypatch.setattr(reconcile_module, "case_insensitive", lambda key: True)
    _case_sensitive_target_lookups(monkeypatch)

    post = _pull_after(t, local, remote_root, tmp_path, pre_local, pre_remote,
                       excludes=[], post_remote_manifest=after,
                       include_paths=["out", "out/"], within=["out", "out/"])
    assert post.conflicts == ["out/keep.txt"] and post.deleted_local == []
    assert (local / "out" / "keep.txt").read_text() == "kept"


def test_an_output_moved_away_before_the_final_scan_is_not_reported_delivered(
    tmp_path: Path, monkeypatch
):
    """A local rename between an output's install and the run's final look leaves
    nothing at the output's path: it is not counted as pulled, and the run is
    unresolved rather than reported delivered."""
    local, remote_root, t, _backup = setup(tmp_path)
    (local / "out").mkdir()
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    pre_local = build_manifest(local, [], hash_below_bytes=1_000_000)
    pre_remote = build_manifest(remote, [], hash_below_bytes=1_000_000)
    (remote / "out").mkdir()
    (remote / "out" / "new.txt").write_text("new", encoding="utf-8")
    after = build_manifest(remote, [], hash_below_bytes=1_000_000)
    real_scan = reconcile_module._build_local_manifest

    def moved_then_scan(*args, **kwargs):  # noqa: ANN002, ANN003
        if (local / "out").exists():
            (local / "out").rename(local / "elsewhere")
        return real_scan(*args, **kwargs)

    monkeypatch.setattr(reconcile_module, "_build_local_manifest", moved_then_scan)
    post = _pull_after(t, local, remote_root, tmp_path, pre_local, pre_remote,
                       excludes=[], post_remote_manifest=after,
                       include_paths=["out", "out/"], within=["out", "out/"])
    assert post.pulled == [] and post.conflicts == ["out/new.txt"]


@pytest.mark.skipif(os.name == "nt", reason="directory symlinks need privileges on Windows")
def test_an_output_whose_folder_became_a_link_is_not_reported_delivered(
    tmp_path: Path, monkeypatch
):
    """A folder moved away and replaced by a link to another folder holding a file of
    the same name: the output path reaches that file only through the link, so the
    output was not delivered there."""
    local, remote_root, t, _backup = setup(tmp_path)
    (local / "out").mkdir()
    remote = Path(remote_root)
    remote.mkdir(parents=True)
    pre_local = build_manifest(local, [], hash_below_bytes=1_000_000)
    pre_remote = build_manifest(remote, [], hash_below_bytes=1_000_000)
    (remote / "out").mkdir()
    (remote / "out" / "new.txt").write_text("new", encoding="utf-8")
    after = build_manifest(remote, [], hash_below_bytes=1_000_000)
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    (unrelated / "new.txt").write_text("other", encoding="utf-8")
    real_scan = reconcile_module._build_local_manifest

    def scan_then_swap(*args, **kwargs):  # noqa: ANN002, ANN003
        found = real_scan(*args, **kwargs)
        if (local / "out" / "new.txt").is_file() and not (local / "out").is_symlink():
            (local / "out").rename(local / "elsewhere")
            (local / "out").symlink_to(unrelated, target_is_directory=True)
        return found

    monkeypatch.setattr(reconcile_module, "_build_local_manifest", scan_then_swap)
    post = _pull_after(t, local, remote_root, tmp_path, pre_local, pre_remote,
                       excludes=[], post_remote_manifest=after,
                       include_paths=["out", "out/"], within=["out", "out/"])
    assert post.pulled == [] and post.conflicts == ["out/new.txt"]
