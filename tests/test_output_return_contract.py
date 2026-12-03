"""Output return delivers a verified result under the names its sealed task contract
declares, through the real LOCAL_SIM transport, and never delivers half of a result."""
from __future__ import annotations

import os
import stat
import subprocess
import sys
import time
import unicodedata
from pathlib import Path
from types import SimpleNamespace

import pytest

from remrun import manifest as manifest_mod
from remrun import transport as transport_mod
from remrun.config import RemrunConfig
from remrun.fleet import executor
from remrun.fleet.prepared import as_fleet_task, prepare_task_job
from remrun.fleet.task_contract import TaskContractError, resolve_task_spec
from remrun.models import Device
from remrun.transport import TransportError


def _config(tmp_path: Path) -> RemrunConfig:
    device = Device.from_mapping("LOCAL_SIM", {
        "kind": "local-sim", "os": "windows" if os.name == "nt" else "posix",
        "address_candidates": ["localhost"],
        "project_root": str(tmp_path / "remote"), "cache_root": str(tmp_path / "cache"),
        "state_root": str(tmp_path / "devstate"), "max_jobs": 2,
    })
    return RemrunConfig(repo_root=tmp_path, defaults={}, devices={"LOCAL_SIM": device},
                        project_roots={}, offload={})


def _worker(tmp_path: Path, suffixes: list[str], companion: str | None) -> Path:
    """Write one output per reservation and suffix, content naming the output, and an
    optional companion bound to the first reservation."""
    worker = tmp_path / "worker.py"
    worker.write_text(
        "import json,os,pathlib\n"
        f"SUFFIXES={suffixes!r}; COMPANION={companion!r}\n"
        "m=json.loads(pathlib.Path(os.environ['REMRUN_BATCH_MANIFEST']).read_text())\n"
        "root=pathlib.Path(m['output_root']); items=[]\n"
        "for i in m['items']:\n"
        "    stems=[r['stem'] for r in i['reservations']]\n"
        "    outs=[s+x for s in stems for x in SUFFIXES]\n"
        "    comp=stems[0]+COMPANION if COMPANION else None\n"
        "    for name in outs+([comp] if comp else []):\n"
        "        (root/name).write_text('bytes of '+name)\n"
        "    items.append({'job_id':i['job_id'],'prepared_id':i['prepared_id'],"
        "'index':i['index'],'outcome':'succeeded','disposition':'none',"
        "'retry_after_s':None,'publication':'produced','work_performed':True,"
        "'outputs':outs,'companion':comp,'message':None,'failure_code':None,"
        "'resource':'none','work_units':None,'elapsed_s':0.01,'details':{}})\n"
        "r={'schema':2,'batch_id':m['batch_id'],'spec_id':m['spec_id'],"
        "'adapter_id':m['adapter_id'],'items':items}\n"
        "pathlib.Path(os.environ['REMRUN_BATCH_METRICS']).write_text(json.dumps(r))\n",
        encoding="utf-8",
    )
    return worker


def _definition(worker: str, output_root: str, **output: object) -> dict:
    return {
        "input": {"mode": "files", "extensions": [".bin"], "split": "never",
                  "file_identity": "sha256"},
        "prepare": {"mode": "none"},
        "routing": {"requirements": [], "requirements_by_option": {}},
        "execution": {"batching": "never", "replay": "at-most-once-v1"},
        "cost": {"measure": "none", "bucket_options": []},
        "output": {"reservation": "content-work-stem-v1", "allow_root_override": False,
                   "allow_return": True, "verification": "none", **output},
        "completion": {"protocol": "item-result-v2", "evidence": "always",
                       "companion": "optional", "allowed_publication": ["produced"],
                       "unstructured_memory": "ignore"},
        "options": {},
        "adapters": {"LOCAL_SIM": {
            "engine": "example", "argv": ["python", worker, "{stage}", "{manifest}"],
            "output_root": output_root, "pool": False, "memory_kind": "cpu",
            "capability_paths": [], "provides": [],
        }},
    }


def _inputs(tmp_path: Path, *relative: str) -> list[str]:
    paths = []
    for rel in relative:
        path = tmp_path / "inputs" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"input {rel}", encoding="utf-8")
        paths.append(str(path))
    return paths


def _deliver(tmp_path: Path, inputs: list[str], return_root: Path, *,
             suffixes: tuple[str, ...] = (".md",), companion: str | None = None,
             before_delivery=None, before_output_return=None, whole: bool = False,  # noqa: ANN001
             **output: object) -> dict:
    output_root = tmp_path / "published"
    output_root.mkdir(exist_ok=True)
    worker = _worker(tmp_path, list(suffixes), companion)
    spec = resolve_task_spec("example-task", _definition(str(worker), str(output_root), **output),
                             devices={"LOCAL_SIM"}, repo_root=tmp_path)
    prepared = prepare_task_job(spec, repo_root=tmp_path, inputs=inputs,
                                return_root=str(return_root))
    if before_delivery is not None:
        before_delivery(prepared)
    result = executor.run_batch("LOCAL_SIM", [as_fleet_task(prepared, spec)], _config(tmp_path),
                                state_root=tmp_path / "state", job_ids=["j1"],
                                prelaunch_gate=lambda: True,
                                before_output_return=before_output_return)
    return result if whole else result["item_results"][0]


def _staging(tmp_path: Path) -> Path:
    return tmp_path / "state" / "fleet" / "return-staging"


def _files(root: Path) -> set[str]:
    """Every file under ``root``, staging directories included, so leftovers show."""
    return {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()} \
        if root.exists() else set()


def _fail_on_fetch(monkeypatch, number: int, error: BaseException) -> None:  # noqa: ANN001
    original = transport_mod.LocalSimTransport.fetch_output
    calls: list[str] = []

    def fetch(self, remote_path, local_path):  # noqa: ANN001, ANN202
        calls.append(remote_path)
        if len(calls) == number:
            raise error
        return original(self, remote_path, local_path)

    monkeypatch.setattr(transport_mod.LocalSimTransport, "fetch_output", fetch)


def test_source_stem_names_are_restored_and_receipts_record_where_each_landed(tmp_path):
    returned = tmp_path / "returned"
    row = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                   return_source_stem=True)
    assert row["delivery"]["status"] == "complete"
    assert _files(returned) == {"alpha.md", "beta.md"}
    receipts = row["delivery"]["receipts"]
    assert [receipt["delivered_path"] for receipt in receipts] == ["alpha.md", "beta.md"]
    # The remote name stays the reservation stem; only the local name changes.
    assert [receipt["path"] for receipt in receipts] == row["outputs"]
    assert (returned / "alpha.md").read_text() == "bytes of " + row["outputs"][0]


def test_same_stem_from_two_directories_refuses_the_whole_return(tmp_path):
    """a/report.bin and b/report.bin both want report.md: nothing may be installed,
    rather than the first file landing and the second clashing."""
    returned = tmp_path / "returned"
    row = _deliver(tmp_path, _inputs(tmp_path, "a/report.bin", "b/report.bin"), returned,
                   return_source_stem=True)
    assert _files(returned) == set()
    assert row["failure_code"] == "output_return_failed"
    assert row["outcome"] == "review"
    assert "collide" in row["message"]


def test_names_that_differ_only_in_unicode_normalization_collide(tmp_path):
    """NFC and NFD spellings of one name are one file on APFS and NTFS-style lookups,
    so the preflight must see them as a collision before anything is installed."""
    returned = tmp_path / "returned"
    nfc, nfd = (unicodedata.normalize(form, "caf\u00e9.bin") for form in ("NFC", "NFD"))
    assert nfc != nfd
    row = _deliver(tmp_path, _inputs(tmp_path, f"a/{nfc}", f"b/{nfd}"), returned,
                   return_source_stem=True)
    assert _files(returned) == set()
    assert row["failure_code"] == "output_return_failed"
    assert "collide" in row["message"]


@pytest.mark.parametrize("error", [TransportError("link dropped"),
                                   RuntimeError("controller died")])
def test_an_interrupted_second_fetch_installs_nothing(tmp_path, monkeypatch, error):
    """The first file is already fetched when the second fails. A transport failure goes
    to review; any other exception stands in for the process dying mid-fetch. Either way
    no file may be visible and no staging may be left behind."""
    returned = tmp_path / "returned"
    _fail_on_fetch(monkeypatch, 2, error)
    inputs = _inputs(tmp_path, "a/alpha.bin", "b/beta.bin")
    if isinstance(error, TransportError):
        row = _deliver(tmp_path, inputs, returned, return_source_stem=True)
        assert row["failure_code"] == "output_return_failed"
        assert row["details"]["output_return"]["receipts"] == []
    else:
        with pytest.raises(RuntimeError, match="controller died"):
            _deliver(tmp_path, inputs, returned, return_source_stem=True)
    assert not returned.exists()
    assert not _staging(tmp_path).exists() or list(_staging(tmp_path).iterdir()) == []


def test_staging_stays_outside_the_return_tree_even_when_cleanup_never_runs(
        tmp_path, monkeypatch):
    """A hard stop skips every cleanup. The return root is often inside a synced project
    tree, so the staged bytes must be stranded in controller state, never there."""
    returned = tmp_path / "returned"
    _fail_on_fetch(monkeypatch, 2, RuntimeError("controller died"))
    monkeypatch.setattr(executor.shutil, "rmtree", lambda *_args, **_kwargs: None)
    with pytest.raises(RuntimeError, match="controller died"):
        _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                 return_source_stem=True)
    assert not returned.exists()
    assert [path.name for path in _staging(tmp_path).glob("*/*")] == ["0000"]


def test_return_reclaims_only_scratch_of_a_proven_dead_writer(tmp_path):
    returned = tmp_path / "returned"
    returned.mkdir()
    unidentified_temp = returned / f".remrun-return-{'a' * 32}.tmp"
    unidentified_stage = _staging(tmp_path) / ("c" * 32)
    unidentified_stage.mkdir(parents=True)
    unidentified_temp.write_bytes(b"scratch")

    # Pause an independent controller while it has both kinds of scratch open.
    code = """
import runpy, sys, time
from pathlib import Path
from remrun.fleet import executor
suite = runpy.run_path(sys.argv[1])
root = Path(sys.argv[2])
copy = executor.shutil.copyfileobj
def pause_copy(source, target, length=0):
    if not Path(str(target.name)).name.startswith(".remrun-return-"):
        return copy(source, target, length)
    (root / "copying").touch()
    time.sleep(120)
executor.shutil.copyfileobj = pause_copy
suite["_deliver"](root, suite["_inputs"](root, "first.bin"), root / "returned")
"""
    with subprocess.Popen([sys.executable, "-c", code, __file__, str(tmp_path)]) as writer:
        try:
            deadline = time.monotonic() + 30
            while not (tmp_path / "copying").exists():
                assert writer.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
            stage, = set(_staging(tmp_path).iterdir()) - {unidentified_stage}
            temp, = set(returned.iterdir()) - {unidentified_temp}
            old = time.time() - 2 * 24 * 3600
            for path in (stage, temp, unidentified_stage, unidentified_temp):
                os.utime(path, (old, old))
            row = _deliver(tmp_path, _inputs(tmp_path, "second.bin"), returned)
            assert row["delivery"]["status"] == "complete"
            assert stage.exists() and temp.exists()
        finally:
            writer.kill()
            writer.wait(timeout=30)
    # Copy the dead writer's name with an unknown or different machine identity.
    # Even though this PID is gone here, neither copy can be attributed to this host.
    host, rest = stage.name.split("-", 1)
    foreign = "a" * 16 if host != "a" * 16 else "b" * 16
    other_stages = [stage.with_name(f"{identity}-{rest}") for identity in ("0", foreign)]
    for path in other_stages:
        path.mkdir()
        os.utime(path, (old, old))
    row = _deliver(tmp_path, _inputs(tmp_path, "third.bin"), returned)
    assert row["delivery"]["status"] == "complete"
    assert not stage.exists() and not temp.exists()
    assert unidentified_stage.exists() and unidentified_temp.exists()
    assert all(path.exists() for path in other_stages)


def test_a_reused_file_deleted_mid_return_is_not_reported_delivered(tmp_path, monkeypatch):
    returned = tmp_path / "returned"
    original = transport_mod.LocalSimTransport.fetch_output

    def seed_equal_copy(prepared: dict) -> None:
        stem = prepared["output"]["reservations"][1]["stem"]
        returned.mkdir()
        (returned / "beta.md").write_text("bytes of " + stem + ".md", encoding="utf-8")

    def fetch_and_delete(self, remote_path, local_path):  # noqa: ANN001, ANN202
        (returned / "beta.md").unlink()
        return original(self, remote_path, local_path)

    monkeypatch.setattr(transport_mod.LocalSimTransport, "fetch_output", fetch_and_delete)
    row = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                   return_source_stem=True, before_delivery=seed_equal_copy)
    assert row["failure_code"] == "output_return_failed"
    assert "beta.md" in row["message"]
    receipts = row["details"]["output_return"]["receipts"]
    assert [receipt["delivered_path"] for receipt in receipts] == ["alpha.md"]
    assert _files(returned) == {"alpha.md"}


def test_a_scratch_copy_that_cannot_be_removed_keeps_its_receipt(tmp_path, monkeypatch):
    """Once a file is linked into place it is delivered; failing to remove the other
    link to it is a cleanup warning, never a missing receipt."""
    returned = tmp_path / "returned"
    original_unlink = Path.unlink

    def unlink(self, missing_ok=False):  # noqa: ANN001, ANN202
        if self.exists() and self.stat().st_nlink > 1:
            raise PermissionError(13, "simulated cleanup failure", str(self))
        return original_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", unlink)
    row = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                   return_source_stem=True)
    assert row["delivery"]["status"] == "complete"
    receipts = row["delivery"]["receipts"]
    assert [receipt["delivered_path"] for receipt in receipts] == ["alpha.md", "beta.md"]
    assert all("simulated cleanup failure" in receipt["cleanup_warning"] for receipt in receipts)
    stranded = {name for name in _files(returned) if name not in {"alpha.md", "beta.md"}}
    assert len(stranded) == 2
    assert all(executor._return_pattern(staging=False).fullmatch(name) for name in stranded)


def test_ownership_lost_after_the_first_install_stops_the_second(tmp_path):
    returned = tmp_path / "returned"
    result = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                      return_source_stem=True, whole=True,
                      before_output_return=lambda: not (returned / "alpha.md").exists())
    assert result["ownership_lost"] is True
    assert _files(returned) == {"alpha.md"}
    assert [(receipt["job_id"], receipt["delivered_path"])
            for receipt in result["output_return_receipts"]] == [("j1", "alpha.md")]


def test_a_destination_that_appears_during_fetch_is_rechecked_before_install(
        tmp_path, monkeypatch):
    """Installation is per-file atomic, not all-or-nothing: a destination written by
    someone else after the preflight keeps its bytes, and the receipts list exactly the
    files that were installed before the clash."""
    returned = tmp_path / "returned"
    original = transport_mod.LocalSimTransport.fetch_output
    calls: list[str] = []

    def fetch_then_edit(self, remote_path, local_path):  # noqa: ANN001, ANN202
        receipt = original(self, remote_path, local_path)
        calls.append(remote_path)
        if len(calls) == 2:
            returned.mkdir(exist_ok=True)
            (returned / "beta.md").write_text("controller edit", encoding="utf-8")
        return receipt

    monkeypatch.setattr(transport_mod.LocalSimTransport, "fetch_output", fetch_then_edit)
    row = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                   return_source_stem=True)
    assert row["failure_code"] == "output_return_failed"
    assert "appeared with different bytes" in row["message"]
    assert (returned / "beta.md").read_text() == "controller edit"
    assert _files(returned) == {"alpha.md", "beta.md"}
    receipts = row["details"]["output_return"]["receipts"]
    assert [receipt["delivered_path"] for receipt in receipts] == ["alpha.md"]


def test_a_different_existing_file_refuses_before_anything_is_installed(tmp_path):
    returned = tmp_path / "returned"
    returned.mkdir()
    (returned / "beta.md").write_text("controller edit", encoding="utf-8")
    row = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                   return_source_stem=True)
    assert _files(returned) == {"beta.md"}
    assert (returned / "beta.md").read_text() == "controller edit"
    assert row["failure_code"] == "output_return_failed"
    assert "beta.md" in row["message"]


def test_an_equal_existing_file_is_proven_equal_and_reused(tmp_path):
    returned = tmp_path / "returned"
    published: list[str] = []

    def seed_equal_copy(prepared: dict) -> None:
        stem = prepared["output"]["reservations"][1]["stem"]
        published.append(stem + ".md")
        returned.mkdir()
        (returned / "beta.md").write_text("bytes of " + stem + ".md", encoding="utf-8")

    row = _deliver(tmp_path, _inputs(tmp_path, "a/alpha.bin", "b/beta.bin"), returned,
                   return_source_stem=True, before_delivery=seed_equal_copy)
    assert row["delivery"]["status"] == "complete"
    routes = {receipt["delivered_path"]: receipt["route"] for receipt in row["delivery"]["receipts"]}
    assert routes == {"alpha.md": "stream", "beta.md": "reused"}
    assert row["outputs"][1] == published[0]


def test_suppressed_companion_stays_private_even_when_no_suffix_filter_matches_it(tmp_path):
    """The companion uses a suffix no exclusion names, so only return_companion=false
    can keep it out of the delivered tree; the .JSON output proves the case-blind filter."""
    returned = tmp_path / "returned"
    row = _deliver(tmp_path, _inputs(tmp_path, "item.bin"), returned,
                   suffixes=(".md", ".JSON"), companion=".proof",
                   return_companion=False, return_exclude_suffixes=[".json"])
    assert row["delivery"]["status"] == "complete"
    stem = row["outputs"][0].removesuffix(".md")
    assert _files(returned) == {stem + ".md"}
    assert row["companion"] == stem + ".proof"  # evidence is kept, only not delivered


def test_companion_is_delivered_by_default(tmp_path):
    returned = tmp_path / "returned"
    row = _deliver(tmp_path, _inputs(tmp_path, "item.bin"), returned, companion=".proof")
    assert row["delivery"]["status"] == "complete"
    assert _files(returned) == {row["outputs"][0], row["companion"]}


def test_a_result_with_nothing_left_to_deliver_is_not_a_delivery_success(tmp_path):
    returned = tmp_path / "returned"
    row = _deliver(tmp_path, _inputs(tmp_path, "item.bin"), returned, suffixes=(".json",),
                   companion=".proof", return_companion=False, return_exclude_suffixes=[".json"])
    assert row["failure_code"] == "output_return_failed"
    assert "delivery" not in row
    assert _files(returned) == set()


def test_a_return_root_canonicalized_through_a_symlinked_ancestor_is_accepted(tmp_path):
    """Like macOS /var -> /private/var: preparation resolves the alias, so delivery sees a
    canonical root and must accept it."""
    real = tmp_path / "real"
    real.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(real, target_is_directory=True)
    row = _deliver(tmp_path, _inputs(tmp_path, "item.bin"), alias / "returned")
    assert row["delivery"]["status"] == "complete"
    assert row["delivery"]["root"] == str((real / "returned").resolve())
    assert _files(real / "returned") == {row["outputs"][0]}


def test_a_link_ancestor_that_appears_after_preparation_is_refused(tmp_path):
    moving = tmp_path / "moving"
    moving.mkdir()
    elsewhere = tmp_path / "elsewhere"

    def swap_in_a_link(_prepared: dict) -> None:
        moving.rename(elsewhere)
        moving.symlink_to(elsewhere, target_is_directory=True)

    row = _deliver(tmp_path, _inputs(tmp_path, "item.bin"), moving / "returned",
                   before_delivery=swap_in_a_link)
    assert row["failure_code"] == "output_return_failed"
    assert "link boundary" in row["message"]
    assert _files(elsewhere) == set()


def test_junctions_are_refused_where_python_lacks_isjunction(tmp_path, monkeypatch):
    """Python 3.11 on Windows has no os.path.isjunction; the reparse tag must still
    mark a junction as a link boundary instead of the check being skipped."""
    return_root = tmp_path / "return-root"
    junction = return_root / "junction"
    junction.mkdir(parents=True)
    real_lstat = os.lstat
    mount_point = getattr(stat, "IO_REPARSE_TAG_MOUNT_POINT", 0xA0000003)  # Windows-only name

    def lstat(path):  # noqa: ANN001, ANN202
        tag = mount_point if Path(path) == junction else 0
        return SimpleNamespace(st_reparse_tag=tag, st_mode=real_lstat(path).st_mode)

    monkeypatch.delattr(os.path, "isjunction", raising=False)
    monkeypatch.setattr(manifest_mod, "os", SimpleNamespace(name="nt", path=os.path, lstat=lstat))
    with pytest.raises(TransportError, match="link or mount"):
        executor._confined_return_path(return_root, ["junction", "result.bin"])
    with pytest.raises(TransportError, match="link boundary"):
        executor._confined_return_path(junction, ["result.bin"])
    assert executor._confined_return_path(return_root, ["plain", "result.bin"]) == (
        return_root.resolve() / "plain" / "result.bin")


def test_return_filters_are_sealed_contract_and_require_allow_return(tmp_path):
    definition = _definition("/workers/example", "/outputs/example")
    before = resolve_task_spec("example-task", definition, devices={"LOCAL_SIM"},
                               repo_root=tmp_path)
    definition["output"].update(return_companion=False, return_exclude_suffixes=[".json"],
                                return_source_stem=True)
    after = resolve_task_spec("example-task", definition, devices={"LOCAL_SIM"},
                              repo_root=tmp_path)
    assert before["spec_id"] != after["spec_id"]
    assert "return_companion" not in before["definition"]["output"]
    definition["output"]["allow_return"] = False
    with pytest.raises(TaskContractError, match="requires allow_return"):
        resolve_task_spec("example-task", definition, devices={"LOCAL_SIM"}, repo_root=tmp_path)
