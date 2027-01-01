"""Controller-local admission ledger: which request may start heavy work on a device next.

Several agents share one fleet. Without a queue, one project can keep refilling a device
while another project's larger job waits forever. This ledger queues requests per device
and grants one only when both the ledger and a fresh probe say it fits.

One SQLite file under the controller state root holds every request. Write transactions
are serialized (``BEGIN IMMEDIATE``) and never span a probe: callers gather
``DeviceFacts`` first, then one transaction records the request and promotes the queue.

Waiting requests on a device are ordered by:

1. class: protected (already bypassed once), then device-bound, then critical, then normal;
2. the root project's last grant on this device, least recently served first;
3. enqueue sequence.

Promotion grants the head while it fits and stops at the first request that does not.
Nothing behind a blocked head is granted, so new small jobs cannot starve it. The one
exception is a *passing* request: it keeps its turn, but while it does not fit, the
requests behind it are still considered. A run that will go to whichever device has room
first waits firmly on one and passing on the rest, so it never holds up several at once.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import signal
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import RemrunConfig, admission_settings
from .job_observation import local_device
from .models import Device
from .presence import at_owner_cap
from .remote.runner import RESOURCE_KEY_RE, filesystem_probe
from .resource_envelope import (
    MIB,
    Metric,
    MissingResourcePolicy,
    ResourceEnvelopeError,
    ResourcePolicy,
    offer_cpu,
    offer_ram,
    parse_device_resource_policy,
)
from .resource_probe import ResourceSnapshot, probe_target_resources, unavailable_snapshot
from .state import ProjectLock, default_state_root, started
from .transport import BaseTransport, TransportError, _atomic_write_local, make_transport

SCHEMA_VERSION = 1
REQUEST_SCHEMA = "remrun.admission-request"
# A waiter replays its acquire this often, or three times per wait TTL if that is shorter.
WAIT_POLL_SECONDS = 10.0
# A coordinator answers one `remrun admit` call, including its own probe, within this.
REMOTE_TIMEOUT_SECONDS = 120.0
GATE_TIMEOUT_SECONDS = 30.0
# Every waiter asks about every device it may use, but one reading a poll is enough for all
# of them: whoever takes it promotes the whole queue. A reading this old is used as it is,
# and one up to the second age while another caller is already taking the next.
PROBE_REUSE_SECONDS = 10.0
PROBE_STALE_SECONDS = 60.0
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
# Set on calls forwarded to the coordinator, which must answer them from its own ledger.
FORWARDED_ENV = "REMRUN_ADMISSION_FORWARDED"
_CLASSES = ("protected", "device_bound", "critical", "normal")
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_MAX_TEXT = 200

_SCHEMA = (
    """CREATE TABLE requests (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        request_id TEXT NOT NULL UNIQUE,
        digest TEXT NOT NULL,
        device TEXT NOT NULL,
        root_project TEXT NOT NULL,
        logical_thread TEXT NOT NULL,
        owner_thread TEXT NOT NULL,
        label TEXT NOT NULL,
        cpu_cores INTEGER NOT NULL,
        ram_mib INTEGER NOT NULL,
        keys_json TEXT NOT NULL,
        device_bound INTEGER NOT NULL,
        critical INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('waiting','granted','released','cancelled')),
        bypassed INTEGER NOT NULL DEFAULT 0,
        created_at REAL NOT NULL,
        heartbeat_at REAL NOT NULL,
        granted_at REAL,
        ended_at REAL,
        end_reason TEXT,
        passing INTEGER NOT NULL DEFAULT 0
    )""",
    "CREATE INDEX requests_device_state ON requests(device, state)",
    # The root project's most recent grant on each device, as a ledger-wide sequence.
    """CREATE TABLE service (
        device TEXT NOT NULL,
        root_project TEXT NOT NULL,
        last_grant_seq INTEGER NOT NULL,
        PRIMARY KEY (device, root_project)
    )""",
)
# The last reading of each device, and when a caller last set out to take a new one.
_READINGS = """CREATE TABLE IF NOT EXISTS readings (
    device TEXT PRIMARY KEY,
    facts_json TEXT,
    probing_since REAL
)"""


class AdmissionError(ValueError):
    """An invalid request, an unknown id, or a transition the request's state forbids."""


class AdmissionConflict(AdmissionError):
    """A request id was reused with different request content."""


class AdmissionUnavailable(AdmissionError):
    """The coordinator that owns the ledger could not be reached or did not answer."""


class AdmissionTimeout(AdmissionError):
    """No grant within the wait; the request was withdrawn."""

    def __init__(self, document: dict[str, Any]) -> None:
        super().__init__(f"admission request {document['request_id']} was not granted in time")
        self.document = document


@dataclass(frozen=True)
class DeviceFacts:
    """One device's capacity, observed before (never inside) a ledger transaction.

    ``budget_*`` is what the device's resource_policy offers at zero load: the ceiling for
    the sum of every grant on the device. ``offer_*`` is the same policy applied to a fresh
    probe. ``None`` is unknown, and unknown capacity is never treated as free.
    """

    device: str
    observed_at: float
    budget_cpu_cores: int | None
    budget_ram_mib: int | None
    offer_cpu_cores: int | None
    offer_ram_mib: int | None
    detail: str = ""
    gate: str = ""  # why the device's start_gate is shut; "" when it is open or absent

    @property
    def known(self) -> bool:
        return None not in (
            self.budget_cpu_cores, self.budget_ram_mib, self.offer_cpu_cores, self.offer_ram_mib,
        )

    def document(self) -> dict[str, Any]:
        return {
            "device": self.device,
            "known": self.known,
            "observed_at": _iso(self.observed_at),
            "budget": {"cpu_cores": self.budget_cpu_cores, "ram_mib": self.budget_ram_mib},
            "offer": {"cpu_cores": self.offer_cpu_cores, "ram_mib": self.offer_ram_mib},
            "detail": self.detail,
            "gate": self.gate,
        }


def facts_from_snapshot(
    device: str, snapshot: ResourceSnapshot, policy: ResourcePolicy, *, observed_at: float,
) -> DeviceFacts:
    """Apply the device policy to one probe, exactly as a workload's launch envelope does.

    The budget is the offer the same functions give at zero load, so the ledger and the
    live check read the reserve and the cap the same way. Only measured values count:
    the static fallback a policy may allow for envelopes is never used here.
    """
    idle = Metric(0, "measured", "admission-zero-load", "hypothetical")
    try:
        offers = (
            offer_cpu(snapshot.effective_cores, idle, policy),
            offer_ram(snapshot.ram_total_bytes, snapshot.ram_total_bytes, policy),
            offer_cpu(snapshot.effective_cores, snapshot.cpu_busy_pct, policy),
            offer_ram(snapshot.ram_total_bytes, snapshot.ram_available_bytes, policy),
        )
    except ResourceEnvelopeError as exc:
        detail = f"probe out of range: {exc}"
        return DeviceFacts(device, observed_at, None, None, None, None, detail)
    reasons = sorted({offer.reason for offer in offers if offer.status == "unavailable"})
    if reasons:
        detail = "; ".join(reasons) + (f" ({snapshot.detail})" if snapshot.detail else "")
        return DeviceFacts(device, observed_at, None, None, None, None, detail)
    budget_cpu, budget_ram, live_cpu, live_ram = (offer.value for offer in offers)
    return DeviceFacts(
        device, observed_at, budget_cpu, budget_ram // MIB, live_cpu, live_ram // MIB,
    )


def probe_device_facts(device: Device, *, clock: Callable[[], float] = time.time) -> DeviceFacts:
    """Probe one device now. A malformed resource_policy raises; a failed probe is unknown."""
    policy = parse_device_resource_policy(device.resource_policy)
    gate = _StartGate.parse(device) if device.start_gate else None
    observed_at = clock()
    shut = ""
    if isinstance(policy, MissingResourcePolicy):
        snapshot = unavailable_snapshot(
            "unavailable", "device resource_policy is missing; live probe was not attempted",
        )
    else:
        # A fixed, bounded probe program rather than caller argv: like `fleet resources`,
        # keep it outside the arbitrary-command memory guard handshake.
        transport = make_transport(replace(device, memory_guard=None))
        snapshot = probe_target_resources(transport, device, timeout_sec=policy.probe_timeout_sec)
        if gate is not None and snapshot.status == "ok":
            shut = gate.problem(transport)
    facts = facts_from_snapshot(device.name, snapshot, policy, observed_at=observed_at)
    return replace(facts, gate=shut)


@dataclass(frozen=True)
class _StartGate:
    """A device's ``start_gate``: a command there whose output carries one number that must
    stay below ``max`` for new work to start, such as a temperature."""

    command: tuple[str, ...]
    pattern: re.Pattern[str]
    max: float

    @classmethod
    def parse(cls, device: Device) -> _StartGate:
        raw, where = device.start_gate, f"device {device.name!r} start_gate"
        if set(raw) != {"command", "pattern", "max"}:
            raise AdmissionError(f"{where} must set exactly command, pattern and max")
        command, limit = raw["command"], raw["max"]
        if not (isinstance(command, list) and command
                and all(isinstance(token, str) and token for token in command)):
            raise AdmissionError(f"{where}.command must be a list of words")
        if isinstance(limit, bool) or not isinstance(limit, (int, float)) \
                or not math.isfinite(limit):
            raise AdmissionError(f"{where}.max must be a finite number")
        try:
            pattern = re.compile(raw["pattern"])
        except (re.error, TypeError) as exc:
            raise AdmissionError(f"{where}.pattern is not a regular expression: {exc}") from exc
        if pattern.groups != 1:
            raise AdmissionError(f"{where}.pattern must have exactly one group, the number")
        return cls(tuple(command), pattern, float(limit))

    def problem(self, transport: BaseTransport) -> str:
        """Why the gate is shut, or "". A reading that cannot be had never opens it."""
        try:
            result = transport.exec_control(
                list(self.command), "~", timeout=GATE_TIMEOUT_SECONDS)
        except (TransportError, OSError) as exc:
            return f"start gate unreadable: {exc}"
        text = _ANSI_RE.sub("", result.stdout or "")
        match = self.pattern.search(text)
        try:
            value = float(match.group(1)) if match and result.exit_code == 0 else math.nan
        except ValueError:
            value = math.nan
        if math.isnan(value):
            return f"start gate unreadable: exit {result.exit_code}, no number in its output"
        return "" if value < self.max else f"start gate shut: {value:g} is not below {self.max:g}"


@dataclass(frozen=True)
class AdmissionRequest:
    """What one caller wants on one device. Its digest covers everything but
    ``request_id`` and ``passing``, which says only how it waits and may change."""

    request_id: str
    device: str
    root_project: str
    owner_thread: str
    logical_thread: str = ""
    label: str = ""
    cpu_cores: int = 0
    ram_mib: int = 0
    keys: tuple[str, ...] = ()
    device_bound: bool = False
    critical: bool = False
    passing: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.request_id, str) or not _REQUEST_ID_RE.fullmatch(self.request_id):
            raise AdmissionError(
                "request id must be 1-128 letters, digits, '.', '_', ':' or '-', "
                "starting with a letter or digit"
            )
        for name in ("device", "root_project", "owner_thread"):
            _text(getattr(self, name), name, required=True)
        _text(self.logical_thread, "logical_thread", required=False)
        _text(self.label, "label", required=False)
        if not self.logical_thread:
            object.__setattr__(self, "logical_thread", self.owner_thread)
        for name in ("cpu_cores", "ram_mib"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise AdmissionError(f"{name} must be a non-negative integer")
        keys = tuple(self.keys)
        for key in keys:
            if not isinstance(key, str) or not RESOURCE_KEY_RE.fullmatch(key):
                raise AdmissionError(f"resource key is invalid: {key!r}")
        if len(set(keys)) != len(keys):
            raise AdmissionError("duplicate resource key")
        object.__setattr__(self, "keys", tuple(sorted(keys)))
        for name in ("device_bound", "critical", "passing"):
            if not isinstance(getattr(self, name), bool):
                raise AdmissionError(f"{name} must be a boolean")

    @property
    def digest(self) -> str:
        content = {
            "device": self.device, "root_project": self.root_project,
            "logical_thread": self.logical_thread, "owner_thread": self.owner_thread,
            "label": self.label, "cpu_cores": self.cpu_cores, "ram_mib": self.ram_mib,
            "keys": list(self.keys), "device_bound": self.device_bound,
            "critical": self.critical,
        }
        packed = json.dumps(content, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(packed).hexdigest()


class AdmissionLedger:
    """The controller's admission ledger. One instance owns one SQLite connection."""

    def __init__(
        self,
        state_root: Path,
        *,
        settle_seconds: float,
        wait_ttl_seconds: float,
        clock: Callable[[], float] = time.time,
    ) -> None:
        # Every symlink on the way, the database file's own included, is resolved before
        # the filesystem check, and SQLite opens exactly the path that was checked.
        self.path = Path(os.path.realpath(
            Path(state_root) / "admission" / f"ledger-v{SCHEMA_VERSION}.sqlite3"
        ))
        self.settle_seconds = settle_seconds
        self.wait_ttl_seconds = wait_ttl_seconds
        self._clock = clock
        self._db = _connect(self.path)

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> AdmissionLedger:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def acquire(self, request: AdmissionRequest, facts: DeviceFacts) -> dict[str, Any]:
        """Record the request, or replay it exactly, then promote its device's queue.

        A replay of a waiting request refreshes its heartbeat and keeps its place.
        """
        if facts.device != request.device:
            raise AdmissionError(
                f"facts are for {facts.device!r}, request is for {request.device!r}"
            )
        with self._immediate() as now:
            row = self._find(request.request_id)
            if row is None:
                self._insert(request, now)
            elif row["digest"] != request.digest:
                raise _conflict(request)
            elif row["state"] == "waiting":
                self._db.execute(
                    "UPDATE requests SET heartbeat_at=?, passing=? WHERE seq=?",
                    (now, int(request.passing), row["seq"]),
                )
            promotion = self._promote(request.device, facts, now)
            document = self._document(self._get(request.request_id))
        return {**document, "replayed": row is not None, "promotion": promotion}

    def reading(self, device: str) -> DeviceFacts | None:
        """A reading of ``device`` recent enough to decide on, or None when the caller is
        to take the next one and ``save_reading`` it.

        A shared reading is as safe as a fresh one: what was granted since shortly before
        it is still subtracted from its offer (``_pending``).
        """
        with self._immediate() as now:
            row = self._db.execute(
                "SELECT facts_json, probing_since FROM readings WHERE device=?", (device,)
            ).fetchone()
            if row is not None and row["facts_json"] is not None:
                facts = DeviceFacts(**json.loads(row["facts_json"]))
                age = now - facts.observed_at
                taking = row["probing_since"]
                if 0 <= age < PROBE_REUSE_SECONDS or (
                    0 <= age < PROBE_STALE_SECONDS
                    and taking is not None and 0 <= now - taking < PROBE_STALE_SECONDS
                ):
                    return facts
            self._db.execute(
                "INSERT INTO readings (device, probing_since) VALUES (?,?) "
                "ON CONFLICT (device) DO UPDATE SET probing_since=excluded.probing_since",
                (device, now),
            )
            return None

    def save_reading(self, facts: DeviceFacts) -> None:
        with self._immediate():
            self._db.execute(
                "UPDATE readings SET facts_json=?, probing_since=NULL WHERE device=?",
                (json.dumps(asdict(facts)), facts.device),
            )

    def withdraw(self, request: AdmissionRequest) -> dict[str, Any]:
        """End the caller's own request, whatever became of its acquire: cancel it if
        waiting, release it if granted (its work never started), and if no acquire has
        landed yet, record it as cancelled so a late one replays as cancelled. Another
        request under the same id is a conflict and is never touched.
        """
        with self._immediate() as now:
            row = self._find(request.request_id)
            if row is None:
                self._insert(request, now, ended="withdrawn")
            elif row["digest"] != request.digest:
                raise _conflict(request)
            elif row["state"] in {"waiting", "granted"}:
                self._db.execute(
                    "UPDATE requests SET state=?, ended_at=?, end_reason='withdrawn' "
                    "WHERE seq=?",
                    ("cancelled" if row["state"] == "waiting" else "released", now, row["seq"]),
                )
            return self._document(self._get(request.request_id))

    def promote(self, device: str, facts: DeviceFacts) -> dict[str, Any]:
        """Grant whatever now fits at the head of one device's queue."""
        with self._immediate() as now:
            return self._promote(device, facts, now)

    def release(self, request_id: str) -> dict[str, Any]:
        """End a grant. Releasing an already released request returns it unchanged."""
        return self._end(request_id, "granted", "released")

    def cancel(self, request_id: str) -> dict[str, Any]:
        """Withdraw a waiting request. Cancelling it again returns it unchanged."""
        return self._end(request_id, "waiting", "cancelled")

    def status(self, request_id: str) -> dict[str, Any]:
        with self._immediate():
            return self._document(self._get(request_id))

    def list_requests(self, device: str | None = None) -> list[dict[str, Any]]:
        """Active requests: per device, grants in grant order, then the queue in order."""
        with self._immediate():
            names = [row["device"] for row in self._db.execute(
                "SELECT DISTINCT device FROM requests WHERE state IN ('waiting','granted') "
                "ORDER BY device"
            )]
            documents = []
            for name in [name for name in names if device is None or name == device]:
                order = self._order(name)
                documents += [self._document(row, order) for row in self._granted(name)]
                documents += [self._document(row, order) for row in order]
            return documents

    @contextmanager
    def _immediate(self) -> Iterator[float]:
        """One serialized write transaction, yielding its clock reading."""
        self._db.execute("BEGIN IMMEDIATE")
        try:
            now = self._clock()
            # A waiting request holds nothing, so dropping a silent one frees no resource
            # and loses only intent. A grant never expires: only its holder, or a sweep that
            # finds the holder gone, ends it.
            self._db.execute(
                "UPDATE requests SET state='cancelled', end_reason='heartbeat_expired', "
                "ended_at=? WHERE state='waiting' AND heartbeat_at < ?",
                (now, now - self.wait_ttl_seconds),
            )
            yield now
            self._db.execute("COMMIT")
        except BaseException:
            try:
                self._db.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def _end(self, request_id: str, from_state: str, to_state: str) -> dict[str, Any]:
        with self._immediate() as now:
            row = self._get(request_id)
            if row["state"] == from_state:
                self._db.execute(
                    "UPDATE requests SET state=?, ended_at=?, end_reason=? WHERE seq=?",
                    (to_state, now, to_state, row["seq"]),
                )
            elif row["state"] != to_state:
                raise AdmissionError(
                    f"request {request_id!r} is {row['state']}; only a {from_state} request "
                    f"can be {to_state}"
                )
            return self._document(self._get(request_id))

    def _insert(self, request: AdmissionRequest, now: float, *, ended: str | None = None) -> None:
        self._db.execute(
            "INSERT INTO requests (request_id,digest,device,root_project,logical_thread,"
            "owner_thread,label,cpu_cores,ram_mib,keys_json,device_bound,critical,state,"
            "created_at,heartbeat_at,ended_at,end_reason,passing) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                request.request_id, request.digest, request.device, request.root_project,
                request.logical_thread, request.owner_thread, request.label,
                request.cpu_cores, request.ram_mib, json.dumps(list(request.keys)),
                int(request.device_bound), int(request.critical),
                "cancelled" if ended else "waiting", now, now, now if ended else None, ended,
                int(request.passing),
            ),
        )

    def _find(self, request_id: str) -> sqlite3.Row | None:
        return self._db.execute(
            "SELECT * FROM requests WHERE request_id=?", (request_id,)
        ).fetchone()

    def _get(self, request_id: str) -> sqlite3.Row:
        row = self._find(request_id)
        if row is None:
            raise AdmissionError(f"unknown admission request {request_id!r}")
        return row

    def _granted(self, device: str) -> list[sqlite3.Row]:
        return self._db.execute(
            "SELECT * FROM requests WHERE device=? AND state='granted' ORDER BY granted_at, seq",
            (device,),
        ).fetchall()

    def _service(self, device: str) -> dict[str, int]:
        return {
            row["root_project"]: row["last_grant_seq"]
            for row in self._db.execute(
                "SELECT root_project, last_grant_seq FROM service WHERE device=?", (device,)
            )
        }

    def _order(self, device: str) -> list[sqlite3.Row]:
        service = self._service(device)
        rows = self._db.execute(
            "SELECT * FROM requests WHERE device=? AND state='waiting'", (device,)
        ).fetchall()
        return sorted(rows, key=lambda row: (_rank(row), *_age(row, service)))

    def _promote(self, device: str, facts: DeviceFacts, now: float) -> dict[str, Any]:
        if facts.device != device:
            raise AdmissionError(f"facts are for {facts.device!r}, not {device!r}")
        if facts.known:
            # A request larger than the whole budget could never be granted, and at the
            # head of the queue it would block the device forever.
            self._db.execute(
                "UPDATE requests SET state='cancelled', end_reason='exceeds_device_budget', "
                "ended_at=? WHERE device=? AND state='waiting' AND (cpu_cores>? OR ram_mib>?)",
                (now, device, facts.budget_cpu_cores, facts.budget_ram_mib),
            )
        granted: list[str] = []
        blocked = None
        waiting = self._order(device)
        while waiting:
            head = waiting.pop(0)
            if facts.gate:
                reason, detail = "start_gate", facts.gate
            elif facts.known:
                reason, detail = self._misfit(head, self._granted(device), facts)
            else:
                reason, detail = "facts_unknown", facts.detail
            if not reason:
                self._grant(head, waiting, device, now)
                granted.append(head["request_id"])
                # A grant changes who was served last, and leaves less room, never more:
                # requests already passed over stay blocked.
                waiting = [row for row in self._order(device)
                           if row["seq"] in {item["seq"] for item in waiting}]
                continue
            blocked = blocked or {"request_id": head["request_id"], "reason": reason,
                                  "detail": detail}
            if not head["passing"]:
                break
        return {"facts": facts.document(), "granted": granted, "blocked": blocked,
                "room": self._room(device, facts)}

    def _room(self, device: str, facts: DeviceFacts) -> dict[str, int] | None:
        """The largest request the device could grant now, so a caller that asked for more
        than it needs can see by how much; None when it can grant nothing it knows of."""
        if facts.gate or not facts.known:
            return None
        held = self._granted(device)
        pending = self._pending(held, facts)

        def left(column: str, budget: int, offer: int) -> int:
            return max(0, min(budget - sum(row[column] for row in held),
                              offer - sum(row[column] for row in pending)))

        return {
            "cpu_cores": left("cpu_cores", facts.budget_cpu_cores, facts.offer_cpu_cores),
            "ram_mib": left("ram_mib", facts.budget_ram_mib, facts.offer_ram_mib),
        }

    def _pending(self, granted: list[sqlite3.Row], facts: DeviceFacts) -> list[sqlite3.Row]:
        """The grants whose load the probe may not show yet."""
        return [row for row in granted
                if row["granted_at"] > facts.observed_at - self.settle_seconds]

    def _misfit(
        self, head: sqlite3.Row, granted: list[sqlite3.Row], facts: DeviceFacts,
    ) -> tuple[str | None, str]:
        held = {key for row in granted for key in json.loads(row["keys_json"])}
        clash = sorted(held.intersection(json.loads(head["keys_json"])))
        if clash:
            return "key_held", ", ".join(clash)
        # The live offer covers only what remains after every grant made since shortly
        # before the probe.
        pending = self._pending(granted, facts)
        checks = (
            ("ledger_cpu", "cores", granted, facts.budget_cpu_cores, "cpu_cores"),
            ("ledger_ram", "MiB", granted, facts.budget_ram_mib, "ram_mib"),
            ("live_cpu", "cores", pending, facts.offer_cpu_cores, "cpu_cores"),
            ("live_ram", "MiB", pending, facts.offer_ram_mib, "ram_mib"),
        )
        for reason, unit, holders, limit, column in checks:
            used = sum(row[column] for row in holders)
            # A dimension the request does not use cannot block it.
            if head[column] and used + head[column] > limit:
                what = "granted" if reason.startswith("ledger") else "pending"
                return reason, f"{used} {what} + {head[column]} requested > {limit} {unit}"
        return None, ""

    def _grant(
        self, head: sqlite3.Row, behind: list[sqlite3.Row], device: str, now: float,
    ) -> None:
        service = self._service(device)
        head_age = _age(head, service)
        for row in behind:
            # Bypassed only when class alone put the head first: an older or less recently
            # served waiter would otherwise have been ahead of it.
            if _rank(row) > _rank(head) and _age(row, service) < head_age:
                self._db.execute(
                    "UPDATE requests SET bypassed=bypassed+1 WHERE seq=?", (row["seq"],)
                )
        self._db.execute(
            "UPDATE requests SET state='granted', granted_at=? WHERE seq=?", (now, head["seq"])
        )
        self._db.execute(
            "INSERT INTO service (device, root_project, last_grant_seq) "
            "SELECT ?, ?, COALESCE(MAX(last_grant_seq), 0) + 1 FROM service "
            "WHERE true ON CONFLICT (device, root_project) "
            "DO UPDATE SET last_grant_seq=excluded.last_grant_seq",
            (device, head["root_project"]),
        )

    def _document(
        self, row: sqlite3.Row, order: list[sqlite3.Row] | None = None,
    ) -> dict[str, Any]:
        position, ahead = None, []
        if row["state"] == "waiting":
            ids = [item["request_id"] for item in (order or self._order(row["device"]))]
            index = ids.index(row["request_id"])
            position, ahead = index + 1, ids[:index]
        return {
            "schema": REQUEST_SCHEMA,
            "version": 1,
            "request_id": row["request_id"],
            "state": row["state"],
            "device": row["device"],
            "root_project": row["root_project"],
            "logical_thread": row["logical_thread"],
            "owner_thread": row["owner_thread"],
            "label": row["label"],
            "cpu_cores": row["cpu_cores"],
            "ram_mib": row["ram_mib"],
            "keys": json.loads(row["keys_json"]),
            "device_bound": bool(row["device_bound"]),
            "critical": bool(row["critical"]),
            "passing": bool(row["passing"]),
            "class": _CLASSES[_rank(row)],
            "bypassed": row["bypassed"],
            "enqueued_seq": row["seq"],
            "created_at": _iso(row["created_at"]),
            "heartbeat_at": _iso(row["heartbeat_at"]),
            "granted_at": _iso(row["granted_at"]),
            "ended_at": _iso(row["ended_at"]),
            "end_reason": row["end_reason"],
            "position": position,
            "ahead": ahead,
        }


class AdmissionClient:
    """This deployment's one admission authority, as seen from this controller.

    With no coordinator, or when this controller is the coordinator, calls use the local
    ledger and probe the device here. Otherwise every call runs ``remrun admit ... --json``
    on the coordinator over its transport. An unreachable coordinator raises
    ``AdmissionUnavailable``; nothing ever falls back to a local ledger.
    """

    def __init__(self, config: RemrunConfig, coordinator: str | None) -> None:
        self.config = config
        self.coordinator = coordinator
        self._settings = admission_settings(config)
        self.wait_ttl_seconds = self._settings["wait_ttl_seconds"]
        self.poll_seconds = min(WAIT_POLL_SECONDS, self.wait_ttl_seconds / 3)
        here = local_device(config)
        here_name = here.name if here is not None else None
        expected = os.environ.get(FORWARDED_ENV)
        if expected is not None and not (expected and expected == coordinator == here_name):
            # A forwarded call is answered only by the coordinator its sender meant: any
            # other ledger would be a second authority, and forwarding again could loop.
            raise AdmissionError(
                f"refusing an admission call forwarded to {expected or 'an unnamed coordinator'}"
                f": this controller is {here_name or 'not a configured device'} and its "
                f"coordinator is {coordinator or 'unset'}"
            )
        self._remote: Device | None = None
        self._transport: BaseTransport | None = None
        if coordinator is not None and here_name != coordinator:
            if coordinator not in config.devices:
                raise AdmissionError(f"admission coordinator {coordinator!r} is not configured")
            self._remote = config.devices[coordinator]

    @classmethod
    def for_config(cls, config: RemrunConfig) -> AdmissionClient:
        return cls(config, admission_settings(config)["coordinator"])

    @property
    def authority(self) -> str:
        """Where the ledger is: the coordinator's name, or this controller's own."""
        return self.coordinator or "this controller"

    def acquire(self, request: AdmissionRequest) -> dict[str, Any]:
        if self._remote is not None:
            return self._call("acquire", _request_argv(request), request.request_id)
        device = self.config.devices.get(request.device)
        if device is None:
            raise AdmissionError(f"unknown device {request.device!r}")
        with self._ledger() as ledger:
            facts = ledger.reading(device.name)
        if facts is None:
            facts = probe_device_facts(at_owner_cap(device, self.config))
            with self._ledger() as ledger:
                ledger.save_reading(facts)
        with self._ledger() as ledger:
            return ledger.acquire(request, facts)

    def withdraw(self, request: AdmissionRequest) -> dict[str, Any]:
        """End this caller's own request, even one whose acquire has not landed yet."""
        if self._remote is not None:
            document = self._call(
                "withdraw", _request_argv(replace(request, passing=False)), request.request_id)
        else:
            with self._ledger() as ledger:
                document = ledger.withdraw(request)
        self.forget(request.request_id)
        return document

    def hold(self, request: AdmissionRequest) -> None:
        """Record that this process holds ``request``, before asking for it, so a sweep on
        this controller can end it should the process die without doing so itself.

        Not for a grant meant to outlive the process that asked (`remrun admit acquire`).
        """
        pid = os.getpid()
        with _holder_book() as book:
            book.execute(
                "INSERT OR REPLACE INTO holders (request_id,coordinator,request_json,pid,start)"
                " VALUES (?,?,?,?,?)",
                (request.request_id, self.coordinator, json.dumps(_saved(request)), pid,
                 started(pid)),
            )

    @staticmethod
    def forget(request_id: str) -> None:
        """Drop this controller's record of holding a request that has been ended."""
        if _holder_book_path().exists():
            with _holder_book() as book:
                book.execute("DELETE FROM holders WHERE request_id=?", (request_id,))

    def save_withdrawal(self, request: AdmissionRequest) -> Path:
        # Bind the original authority and every digest field, including when the
        # acquire is still in flight and there is no ledger row to look up.
        data = json.dumps({"coordinator": self.coordinator, "request": _saved(request)},
                          sort_keys=True).encode("utf-8")
        path = default_state_root() / "admission" / "withdrawals" / (
            hashlib.sha256(data).hexdigest() + ".json")
        try:
            existing = path.read_bytes()
        except FileNotFoundError:
            _atomic_write_local(path, lambda tmp: tmp.write_bytes(data), mode=0o600)
        else:
            if existing != data:
                raise AdmissionError(f"corrupt pending withdrawal at {path}")
        return path

    def retry_withdrawals(self, report: Callable[..., None]) -> None:
        if FORWARDED_ENV in os.environ:
            return  # A forwarded list only queries its destination ledger.
        for path in sorted((default_state_root() / "admission" / "withdrawals").glob("*.json")):
            try:
                data = path.read_bytes()
                if hashlib.sha256(data).hexdigest() != path.stem:
                    raise ValueError("content digest mismatch")
                saved = json.loads(data)
                request = AdmissionRequest(**saved["request"])
                coordinator = saved["coordinator"]
                if coordinator is not None:
                    _text(coordinator, "coordinator", required=True)
                fields = {**_saved(request), "keys": list(request.keys)}
                if saved != {"coordinator": coordinator, "request": fields}:
                    raise ValueError("incomplete or malformed saved request")
            except FileNotFoundError:
                continue  # Another controller process finished this withdrawal.
            except (OSError, ValueError, KeyError, TypeError) as exc:
                report("admission_unresolved", path=str(path), message=str(exc))
                continue
            try:
                client = self if coordinator == self.coordinator else AdmissionClient(
                    self.config, coordinator)
                client.withdraw(request)
            except AdmissionError as exc:
                report("admission_unresolved", request_ids=[request.request_id],
                       authority=coordinator or "this controller", message=str(exc))
                continue
            path.unlink(missing_ok=True)
            report("admission_withdrawn", request_id=request.request_id, authority=client.authority)

    def status(self, request_id: str) -> dict[str, Any]:
        return self._by_id("status", request_id)

    def release(self, request_id: str) -> dict[str, Any]:
        """End a grant. The queue is promoted by the next waiter's poll, not here."""
        document = self._by_id("release", request_id)
        self.forget(request_id)
        return document

    def cancel(self, request_id: str) -> dict[str, Any]:
        return self._by_id("cancel", request_id)

    def list_requests(self, device: str | None = None) -> list[dict[str, Any]]:
        if self._remote is not None:
            document = self._call("list", [f"--device={device}"] if device else [])
            return list(document["requests"])
        with self._ledger() as ledger:
            return ledger.list_requests(device)

    def _by_id(self, action: str, request_id: str) -> dict[str, Any]:
        if self._remote is not None:
            return self._call(action, [request_id], request_id)
        with self._ledger() as ledger:
            return getattr(ledger, action)(request_id)

    def _ledger(self) -> AdmissionLedger:
        return AdmissionLedger(
            default_state_root(),
            settle_seconds=self._settings["settle_seconds"],
            wait_ttl_seconds=self._settings["wait_ttl_seconds"],
        )

    def _call(self, action: str, argv: list[str], request_id: str | None = None) -> dict[str, Any]:
        device = self._remote
        assert device is not None
        if self._transport is None:
            transport = make_transport(replace(device, memory_guard=None))
            try:
                probe = transport.probe()
            except Exception as exc:  # noqa: BLE001 - any failure leaves no authority
                raise AdmissionUnavailable(
                    f"admission coordinator {device.name} is unreachable: {exc}"
                ) from exc
            if not probe.reachable:
                raise AdmissionUnavailable(
                    f"admission coordinator {device.name} is unreachable: {probe.detail}"
                )
            self._transport = transport
        try:
            result = self._transport.exec_control(
                ["remrun", "admit", action, *argv, "--json"], "~",
                env={FORWARDED_ENV: device.name}, timeout=REMOTE_TIMEOUT_SECONDS,
                path_prepend=list(device.path) or None,
            )
        except (TransportError, OSError) as exc:
            raise AdmissionUnavailable(
                f"admission coordinator {device.name} did not answer: {exc}"
            ) from exc
        # `admit` prints its document on 0, an acquire's on 75 (waiting) and on 1 (ended);
        # any other 1 is a refusal it explained on stderr.
        document = _last_json_object(result.stdout)
        printed = result.exit_code == 0 or (action == "acquire" and result.exit_code in (1, 75))
        if printed and document is not None:
            if not _valid_response(action, document, request_id):
                raise AdmissionUnavailable(
                    f"admission coordinator {device.name} answered `{action}` with a "
                    "malformed or mismatched document"
                )
            return document
        error = _last_json_object(result.stderr) or {}
        detail = str(error.get("message") or result.stderr.strip()[-300:]
                     or f"exit {result.exit_code}")
        refusal = {"AdmissionConflict": AdmissionConflict, "AdmissionError": AdmissionError}.get(
            error.get("type"))
        if result.exit_code == 1 and refusal is not None and error.get("message"):
            raise refusal(f"admission coordinator {device.name}: {detail}")
        raise AdmissionUnavailable(
            f"admission coordinator {device.name} could not run `remrun admit` "
            f"(exit {result.exit_code}): {detail}"
        )


@dataclass(frozen=True)
class Holder:
    """A request some process on this controller asked for and has not ended yet."""

    request: AdmissionRequest
    coordinator: str | None
    run_id: str | None
    pid: int
    start: int | None
    checked_at: float  # when a sweep last found its job may still be running
    ending: bool  # a sweep has decided to end it, which nothing reverses

    @property
    def gone(self) -> bool:
        """Whether the holding process has provably exited."""
        return ProjectLock.holder_liveness({"pid": self.pid, "start": self.start})[0] is False

    @property
    def grant(self) -> dict[str, str | None]:
        """The grant as its run records it under ``plan.admission``."""
        return {"request_id": self.request.request_id, "coordinator": self.coordinator}


_HOLDERS = """CREATE TABLE IF NOT EXISTS holders (
    request_id TEXT PRIMARY KEY,
    coordinator TEXT,
    request_json TEXT NOT NULL,
    pid INTEGER NOT NULL,
    start INTEGER,
    run_id TEXT,
    checked_at REAL NOT NULL DEFAULT 0,
    ending INTEGER NOT NULL DEFAULT 0
)"""


def _saved(request: AdmissionRequest) -> dict[str, Any]:
    """The request as a retry record keeps it. How it waited is left out: ending a request
    never needs it, and records written before requests could be passing lack it."""
    fields = asdict(request)
    del fields["passing"]
    return fields


def _holder_book_path() -> Path:
    return default_state_root() / "admission" / "holders.sqlite3"


@contextmanager
def _holder_book() -> Iterator[sqlite3.Connection]:
    """One serialized transaction on this controller's holder records. A process taking
    over a grant and a sweep ending it are each one, so exactly one of them wins."""
    book = _open(_holder_book_path())
    try:
        book.execute("BEGIN IMMEDIATE")
        try:
            book.execute(_HOLDERS)
            yield book
            book.execute("COMMIT")
        except BaseException:
            if book.in_transaction:
                book.execute("ROLLBACK")
            raise
    finally:
        book.close()


def bind_holder(request_id: str, run_id: str) -> None:
    """Name the run a held request now belongs to, before that run can launch anything."""
    with _holder_book() as book:
        book.execute("UPDATE holders SET run_id=? WHERE request_id=?", (run_id, request_id))


def hand_over(request_id: str, pid: int) -> None:
    """Make process ``pid`` the holder: a command started on this machine outlives a remrun
    that is killed, and its cores are in use until it ends itself. Raises when a sweep has
    already decided to end the request: someone else may then be given those cores."""
    with _holder_book() as book:
        taken = book.execute(
            "UPDATE holders SET pid=?, start=? WHERE request_id=? AND ending=0",
            (pid, started(pid), request_id),
        ).rowcount
    if not taken:
        raise AdmissionError(f"admission request {request_id} was ended before its command ran")


def begin_ending(holder: Holder) -> bool:
    """Decide to end the request of a holder found gone, unless another process has taken
    it over since. The decision stands until the request is ended, whoever finishes it."""
    with _holder_book() as book:
        return bool(book.execute(
            "UPDATE holders SET ending=1 WHERE request_id=? AND pid=? AND start IS ?",
            (holder.request.request_id, holder.pid, holder.start),
        ).rowcount)


def note_checked(holder: Holder) -> None:
    """Remember that a dead process's job was just looked for, so that every remrun started
    meanwhile need not ask its target again."""
    with _holder_book() as book:
        book.execute("UPDATE holders SET checked_at=? WHERE request_id=?",
                     (time.time(), holder.request.request_id))


def holders(report: Callable[..., None]) -> list[Holder]:
    """Every held request recorded on this controller. A malformed record is reported and
    left as it is."""
    if not _holder_book_path().exists():
        return []
    with _holder_book() as book:
        rows = book.execute("SELECT * FROM holders ORDER BY request_id").fetchall()
    found = []
    for row in rows:
        try:
            fields = json.loads(row["request_json"])
            request = AdmissionRequest(**{**fields, "keys": tuple(fields["keys"])})
        except (ValueError, KeyError, TypeError) as exc:
            report("admission_unresolved", request_ids=[row["request_id"]],
                   message=f"unreadable holder record: {exc}")
            continue
        found.append(Holder(request, row["coordinator"], row["run_id"], row["pid"], row["start"],
                            row["checked_at"], bool(row["ending"])))
    return found


# What each `remrun admit` action may answer with: anything else is not that action's result.
_ANSWER_STATES = {
    "acquire": {"waiting", "granted", "released", "cancelled"},
    "status": {"waiting", "granted", "released", "cancelled"},
    "release": {"released"},
    "cancel": {"cancelled"},
    "withdraw": {"released", "cancelled"},
}


def _valid_response(action: str, document: dict[str, Any], request_id: str | None) -> bool:
    if action == "list":
        requests = document.get("requests")
        return (document.get("schema") == "remrun.admission-list"
                and document.get("version") == 1 and isinstance(requests, list)
                and all(isinstance(item, dict) and item.get("schema") == REQUEST_SCHEMA
                        for item in requests))
    return (document.get("schema") == REQUEST_SCHEMA and document.get("version") == 1
            and document.get("request_id") == request_id
            and document.get("state") in _ANSWER_STATES[action])


def _request_argv(request: AdmissionRequest) -> list[str]:
    return [
        f"--device={request.device}", f"--project={request.root_project}",
        f"--thread={request.owner_thread}", f"--logical-thread={request.logical_thread}",
        f"--label={request.label}", f"--request-id={request.request_id}",
        f"--cpu={request.cpu_cores}", f"--ram-gib={request.ram_mib / 1024!r}",
        *[f"--key={key}" for key in request.keys],
        *(["--device-bound"] if request.device_bound else []),
        *(["--critical"] if request.critical else []),
        *(["--passing"] if request.passing else []),
    ]


def admit_first(
    client: AdmissionClient,
    requests: list[AdmissionRequest],
    *,
    wait_seconds: float,
    report: Callable[[dict[str, Any]], None],
    unresolved: Callable[[list[str], dict[str, str]], None],
    keep_waiting: bool = False,
    on_grant: Callable[[AdmissionRequest], None] | None = None,
    hold: bool = False,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """Get one of ``requests``, which name different devices in order of preference.

    Each is asked for in order, and the first granted at once is kept. If none is, the run
    waits on all of them: firmly on the first whose device is measured with its gate open
    (else the first), and passing on the rest, so it holds up at most one queue. The firm
    place moves when its device can no longer grant and another can. Every poll replays
    them in order, refreshing their heartbeats, until one is granted or ``wait_seconds``
    pass. A poll the ledger does not answer is made again: the requests keep their places,
    and any grant, until a heartbeat runs out, and only then is the error raised.
    ``report`` sees the firm request each time its place in the queue changes, with
    the other devices it is waiting on under ``also_on`` and what each could grant now
    under ``room``.

    With ``hold``, each request is recorded as this process's (``AdmissionClient.hold``)
    before it is sent, so a sweep ends it should the process be killed. One whose reply
    was lost is withdrawn by its exact identity, and a late acquire then lands cancelled.
    A request id that names someone else's request is never withdrawn. Every other request
    made here is withdrawn, as is every one on an error or interrupt; ``unresolved`` is
    given the ids whose withdrawal could not be confirmed (see ``_withdraw_all``).

    Returns the kept request's last document: granted, or ended. At the deadline it is
    returned still waiting when ``keep_waiting``; otherwise it is withdrawn and
    ``AdmissionTimeout`` is raised.
    """
    if not requests:
        raise AdmissionError("no admission request to make")
    made: list[AdmissionRequest] = []
    documents: dict[str, dict[str, Any]] = {}

    def first_granted(batch: list[AdmissionRequest]) -> AdmissionRequest | None:
        for request in batch:
            if request.request_id not in documents:
                if hold:
                    client.hold(request)
                made.append(request)
            try:
                document = client.acquire(request)
            except AdmissionConflict:
                made[:] = [item for item in made if item.request_id != request.request_id]
                raise
            documents[request.request_id] = document
            if document["state"] == "granted":
                return request
        return None

    def state(request: AdmissionRequest) -> str:
        return documents[request.request_id]["state"]

    def grants(request: AdmissionRequest) -> bool:
        """Whether its device can grant anything now: measured, and its gate open."""
        facts = documents[request.request_id].get("promotion", {}).get("facts", {})
        return bool(facts.get("known")) and not facts.get("gate")

    try:
        several = len(requests) > 1
        answered = clock()  # when the last fully answered round of requests set out
        kept = first_granted(
            [replace(item, passing=True) for item in requests] if several else requests)
        deadline = clock() + wait_seconds
        firm = seen = None
        while kept is None:
            queued = [item for item in made if state(item) == "waiting"]
            if not queued:
                kept = made[0]  # every device ended it, such as one too large for each
                break
            able = [item.request_id for item in queued if grants(item)]
            if firm not in able:
                firm = able[0] if able else (
                    firm if firm in {item.request_id for item in queued}
                    else queued[0].request_id)
            if several:
                queued = [replace(item, passing=item.request_id != firm) for item in queued]
            document = documents[firm]
            remaining = deadline - clock()
            if remaining <= 0:
                if keep_waiting:
                    kept = next(item for item in queued if item.request_id == firm)
                    break
                _withdraw_all(client, made, unresolved)
                made = []
                raise AdmissionTimeout({**document, "room": {
                    item.device: documents[item.request_id].get("promotion", {}).get("room")
                    for item in queued}})
            also_on = [item.device for item in queued if item.request_id != firm]
            place = (document["position"], document["ahead"], also_on,
                     (document.get("promotion", {}).get("blocked") or {}).get("reason"))
            if place != seen:
                report({**document, "also_on": also_on, "room": {
                    item.device: documents[item.request_id].get("promotion", {}).get("room")
                    for item in queued}})
                seen = place
            _sleep(min(client.poll_seconds, remaining))
            asked = clock()
            try:
                kept = first_granted(queued)
                answered = asked
            except (AdmissionUnavailable, sqlite3.OperationalError):
                if clock() - answered >= client.wait_ttl_seconds:
                    raise
        _withdraw_all(client, [item for item in made if item.request_id != kept.request_id],
                      unresolved)
        made = [kept]
        document = documents[kept.request_id]
        if document["state"] == "granted" and on_grant is not None:
            # Hand the grant to its run while interrupt cleanup still owns the request.
            on_grant(kept)
        return document
    except BaseException:
        _withdraw_all(client, made, unresolved, quiet=True)
        raise


def _withdraw_all(
    client: AdmissionClient,
    requests: list[AdmissionRequest],
    unresolved: Callable[[list[str], dict[str, str]], None],
    *,
    quiet: bool = False,
) -> None:
    """Withdraw each request; report the ones that could not be, then raise unless quiet.

    ``unresolved`` also gets, for each of those whose retry record could not be saved,
    why: nothing will retry it.
    """
    if not requests:
        return
    pending = dict.fromkeys(item.request_id for item in requests)
    records: dict[str, Path] = {}
    unsaved: dict[str, str] = {}
    errors: list[Exception] = []

    def withdraw(request: AdmissionRequest) -> None:
        try:
            client.withdraw(request)
            if request.request_id in records:
                records[request.request_id].unlink(missing_ok=True)
            del pending[request.request_id]
        except Exception as exc:  # noqa: BLE001 - attempt every request
            errors.append(exc)

    try:
        # Publish the entire batch before the first interruptible ledger call.
        with _defer_withdrawal_interrupts():
            for request in requests:
                try:
                    records[request.request_id] = client.save_withdrawal(request)
                except Exception as exc:  # noqa: BLE001 - its withdrawal is still sent
                    unsaved[request.request_id] = str(exc)
            for request in requests:
                if request.request_id in unsaved:
                    withdraw(request)  # its only cleanup, so no interrupt cuts it short
        for request in requests:
            if request.request_id in records:
                withdraw(request)
    finally:
        if pending:
            unresolved(list(pending), {item: unsaved[item] for item in pending if item in unsaved})
    if errors and not quiet:
        raise errors[0]


class DeclaredRunInterrupt:
    """Let the first handled signal unwind the run and leave its cleanup in control."""

    def __init__(self) -> None:
        self.interrupted = False

    def __call__(self, _signum, _frame) -> None:
        if not self.interrupted:
            self.interrupted = True
            raise KeyboardInterrupt


@contextmanager
def _defer_withdrawal_interrupts() -> Iterator[None]:
    """Hold interrupts until the block ends, then deliver one however the block ended."""
    interrupted = False

    def defer(_signum, _frame):
        nonlocal interrupted
        interrupted = True

    try:
        with ExitStack() as restore:
            if threading.current_thread() is threading.main_thread():
                for sig in (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGHUP", None)):
                    if sig is None:
                        continue
                    previous = signal.getsignal(sig)
                    if isinstance(previous, DeclaredRunInterrupt) or (
                        sig == signal.SIGINT and previous is signal.default_int_handler
                    ):
                        restore.callback(signal.signal, sig, previous)
                        signal.signal(sig, defer)
            yield
    finally:
        if interrupted:
            raise KeyboardInterrupt


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


def _last_json_object(text: str) -> dict[str, Any] | None:
    for line in reversed((text or "").splitlines()):
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            return value
    return None


def _conflict(request: AdmissionRequest) -> AdmissionConflict:
    return AdmissionConflict(
        f"request id {request.request_id!r} already names a different request"
    )


def _rank(row: sqlite3.Row) -> int:
    if row["bypassed"] >= 1:
        return 0
    if row["device_bound"]:
        return 1
    return 2 if row["critical"] else 3


def _age(row: sqlite3.Row, service: dict[str, int]) -> tuple[int, int]:
    """Order within a class: a never-served root project (0) first, then the oldest request."""
    return service.get(row["root_project"], 0), row["seq"]


def _text(value: object, name: str, *, required: bool) -> None:
    if not isinstance(value, str) or (required and not value.strip()):
        raise AdmissionError(f"{name} must be a non-empty string" if required
                             else f"{name} must be a string")
    if len(value) > _MAX_TEXT or any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise AdmissionError(f"{name} must be at most {_MAX_TEXT} printable characters")


def _iso(timestamp: float | None) -> str | None:
    if timestamp is None:
        return None
    return datetime.fromtimestamp(timestamp, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _open(path: Path) -> sqlite3.Connection:
    """A connection to a database that serializes this machine's processes."""
    probe = filesystem_probe(str(path))
    if not probe["local"]:
        raise AdmissionError(
            f"admission ledger must be on a local filesystem; got {probe['kind']}: {probe['path']}"
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("PRAGMA journal_mode = DELETE").fetchone()
        if not row or str(row[0]).lower() != "delete":
            raise AdmissionError("admission ledger requires SQLite rollback journal mode")
        conn.execute("PRAGMA synchronous = EXTRA")
        conn.execute("PRAGMA busy_timeout = 10000")
    except BaseException:
        conn.close()
        raise
    return conn


def _connect(path: Path) -> sqlite3.Connection:
    conn = _open(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        if version == 0:
            for statement in _SCHEMA:
                conn.execute(statement)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        elif version == SCHEMA_VERSION and "passing" not in {
            row["name"] for row in conn.execute("PRAGMA table_info(requests)")
        }:
            # Added within version 1: older controllers read and write the table unchanged.
            conn.execute("ALTER TABLE requests ADD COLUMN passing INTEGER NOT NULL DEFAULT 0")
        elif version != SCHEMA_VERSION:
            raise AdmissionError(
                f"admission ledger schema {version} is not the supported {SCHEMA_VERSION}"
            )
        conn.execute(_READINGS)
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        conn.close()
        raise
    return conn
