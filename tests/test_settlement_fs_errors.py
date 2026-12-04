"""Settlement reads that must tell a missing file from one that cannot be read.

Python 3.14's ``Path.exists()`` and ``Path.is_file()`` answer False for any lookup
error. Where settlement asks whether a durable record, the policy file or a target's
job registry exists, such a False would read an unreadable file as absent and release
a run's protection earlier than the configured policy allows. The faults are injected
only at the path under test; a genuinely missing file keeps its documented meaning.
"""


import errno
import io
import json
import os
import tempfile
import unittest
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import remrun._job_observer as observer
import remrun.cli as cli
import remrun.config as config_module
import remrun.state as state


@contextmanager
def metadata_error(path, predicate, *, once=False, error=errno.EIO):
    """Simulate a lookup error and the relevant 3.14 convenience predicate."""
    real_stat, real_predicate = os.stat, getattr(Path, predicate)
    faults = []

    def stat(candidate, *args, **kwargs):
        if isinstance(candidate, (str, bytes, os.PathLike)) and (
            os.fsdecode(candidate) == str(path) and (not once or not faults)
        ):
            faults.append(error)
            raise OSError(error, "injected metadata lookup failure", str(candidate))
        return real_stat(candidate, *args, **kwargs)

    def predicate314(candidate, *args, **kwargs):
        if candidate == path:
            check = os.path.isfile if predicate == "is_file" else os.path.exists
            return check(candidate)
        return real_predicate(candidate, *args, **kwargs)

    with patch.object(os, "stat", stat), patch.object(Path, predicate, predicate314):
        yield faults


class SettlementFilesystemChecks(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="remrun-settlement-check-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.now = datetime.now(timezone.utc).replace(microsecond=0)
        self.target_root = self.root / "target"
        self.config_root = self.root / "configuration"
        (self.config_root / "config").mkdir(parents=True)
        self.defaults = self.config_root / "config" / "defaults.toml"
        self.defaults.write_text("[logging]\nabandon_unresolved_after_days = 7\n")
        (self.config_root / "config" / "devices.toml").write_text(
            '[devices.TARGET]\nkind="ssh-posix"\nos="linux"\n'
            'observe_jobs=false\nproject_root="/work"\n'
            'state_root="/state"\ncache_root="/cache"\n'
        )
        self._patch(patch.dict(os.environ, {"REMRUN_STATE_ROOT": str(self.root / "controller")}))
        self.config = config_module.load_config(self.config_root)
        self.events, self.releases, self.queries = [], [], []
        self.reporter = SimpleNamespace(event=lambda event, **fields: self.events.append((event, fields)))
        ledger = SimpleNamespace(
            status=lambda request_id: {
                "state": "released" if request_id in self.releases else "granted",
                "device": "TARGET", "root_project": "proj",
            }, release=lambda request_id: self.releases.append(request_id),
        )
        self._patch(patch("remrun.admission.AdmissionClient", return_value=ledger))
        self._patch(patch.object(cli, "make_transport", return_value=SimpleNamespace(
            query_observed_jobs=self.query_registry)))
        self.process = observer.ProcessRow(12345, 1, "fixture-generation", 1, 0.1, 4096, 1)
        self._patch(patch.object(observer, "_processes", return_value={12345: self.process}))
        self._patch(patch.object(observer, "_platform_name", return_value="linux"))
        self._patch(patch.object(observer, "_boot_time_ns", return_value=None))

    def _patch(self, patcher):
        value = patcher.start()
        self.addCleanup(patcher.stop)
        return value

    def case(self, age, *, durable=True):
        created = self.now - timedelta(days=age)
        self.run_id = created.strftime("%Y%m%dT%H%M%SZ") + "-TARGET-proj-abcdef"
        self.request_id = "request-" + self.run_id
        self.fence = state.write_unknown_completion_hazard(
            "proj", "TARGET", self.run_id, per_run=True, outputs=["out/"],
            controller="controller", created_at=created.strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        self.rdir = state.run_dir(self.run_id)
        # These minimal records carry every identity/grant field settlement consumes.
        record = {"run_id": self.run_id, "project_id": "proj", "target": "TARGET", "plan": {
            "project": {"project_id": "proj"}, "target": {"name": "TARGET"},
            "transfer_mode": "commit", "outputs": ["out/"],
            "admission": {"request_id": self.request_id, "coordinator": None},
        }}
        state.write_json(self.rdir / "summary.json", {**record, "completion_state": "unknown"})
        if durable:
            state.write_json(self.rdir / "durable.json", {**record, "schema": 1, "controller": "controller"})

    def register_running(self):
        metadata = cli.JobObservation.for_command(
            job_id=self.run_id, project="proj", target="TARGET", phase="command",
            command=["fixture-command"], source_controller="controller",
        ).payload()
        observer._register(self.target_root, metadata, self.process)

    def query_registry(self, **_kwargs):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            observer.main(["query", "--state-root", str(self.target_root), "--sample-interval", "0.05"])
        payload = json.loads(stdout.getvalue())
        self.queries.append(payload)
        return payload

    def settle(self, now=None, config=None):
        return cli._settle_fence(self.fence, per_run=True, reporter=self.reporter,
                                 config=config or self.config, now=now or self.now)

    def assert_kept(self):
        current = state.read_unknown_completion_hazard("proj", run_id=self.run_id)
        summary = state.read_json(self.rdir / "summary.json")
        self.assertEqual((current == self.fence, summary["completion_state"], self.releases),
                         (True, "unknown", []), "protection, summary and grant must all remain")

    def assert_abandoned(self):
        self.assertIsNone(state.read_unknown_completion_hazard("proj", run_id=self.run_id))
        self.assertEqual(state.read_json(self.rdir / "summary.json")["completion_state"], "abandoned")
        self.assertEqual(self.releases, [self.request_id])

    def test_registry_lookup_error_is_unknown_not_empty(self):
        self.case(15)
        self.register_running()
        with metadata_error(observer._db_path(self.target_root), "exists", error=errno.EACCES):
            self.settle()
        self.assert_kept()
        self.assertEqual(self.queries[-1]["status"], "unknown")

    def test_transient_durable_lookup_error_never_selects_non_durable_expiry(self):
        self.case(8)
        self.register_running()
        with metadata_error(self.rdir / "durable.json", "is_file", once=True) as faults:
            try:
                self.settle()
            except OSError as exc:
                self.assertEqual(exc.errno, errno.EIO)  # strict lookup refuses before mutation
        self.assertEqual(faults, [errno.EIO])
        self.assert_kept()
        self.assertEqual(self.queries, [])

    def test_policy_lookup_error_never_substitutes_seven_for_thirty_days(self):
        self.case(8, durable=False)
        self.defaults.write_text("[logging]\nabandon_unresolved_after_days = 30\n")
        with metadata_error(self.defaults, "exists"):
            try:
                config = config_module.load_config(self.config_root)
            except OSError as exc:
                self.assertEqual(exc.errno, errno.EIO)
            else:
                self.assertIn("TARGET", config.devices)
                self.settle(config=config)
                self.assertEqual(config_module.load_retention(config).abandon_unresolved_days, 30)
        self.assert_kept()
        # The open-only repair may read successfully despite a stat error, but an
        # actual open failure must propagate rather than manufacture empty config.
        real_open = Path.open

        def denied(path, *args, **kwargs):
            if path == self.defaults:
                raise OSError(errno.EIO, "injected configuration read failure")
            return real_open(path, *args, **kwargs)

        with patch.object(Path, "open", denied), self.assertRaises(OSError):
            config_module.load_config(self.config_root)
        self.assert_kept()

    def test_readable_empty_registry_settles_at_fourteen_days(self):
        self.case(14)
        observer._writer(self.target_root).close()
        self.settle(now=self.now - timedelta(seconds=1))
        self.assert_kept()
        self.settle()
        self.assertEqual(self.queries[-1]["status"], "ok")
        self.assertEqual(self.queries[-1]["jobs"], [])
        self.assert_abandoned()

    def test_unknown_registry_waits_until_twenty_eight_days(self):
        self.case(27)
        with patch.object(observer, "_readonly", side_effect=OSError(errno.EIO, "registry unavailable")):
            self.settle()
            self.assert_kept()
            self.settle(now=self.now + timedelta(days=1))
        self.assertEqual(self.queries[-1]["status"], "unknown")
        self.assert_abandoned()
        self.assertEqual(state.read_json(self.rdir / "summary.json")["unknown_resolution"]["end"],
                         cli.REGISTRY_UNAVAILABLE_END)

    def test_exact_running_row_keeps_old_run_and_grant(self):
        self.case(365)
        self.register_running()
        self.settle()
        self.assert_kept()
        self.assertEqual(self.queries[-1]["jobs"][0]["state"], "RUNNING")

    def test_genuinely_missing_registry_keeps_documented_absent_behavior(self):
        self.case(14)
        self.assertFalse(observer._db_path(self.target_root).exists())
        self.settle()
        self.assertEqual(self.queries[-1]["status"], "ok")
        self.assertEqual(self.queries[-1]["jobs"], [])
        self.assert_abandoned()

