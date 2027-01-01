"""Owner presence windows from the configured routing file."""
from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .config import RemrunConfig, current_os_key, expand_path, scheduler_config
from .models import Device
from .resource_envelope import OWNER_CPU_KEY

SECTION = "owner presence"
OVERRIDES = "owner presence overrides"
DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
_LIST_ITEM = re.compile(r"^(?:[-*+]|\d+[.)])\s")
_BULLET = re.compile(r"^[-*+]\s+(?P<names>[^:]+):(?P<rest>.*)$")
_NAME = re.compile(r"^[A-Za-z0-9_.-]+$")
_WINDOW = re.compile(r"^(?P<day>[A-Za-z]{3})\s+(?P<start>\d{2}:\d{2})-(?P<end>\d{2}:\d{2})$")
_DATE_WINDOW = re.compile(r"^(?P<date>\d{4}-\d{2}-\d{2})\s+(?P<times>.+)$")
_TIME_WINDOW = re.compile(r"^(?P<start>\d{2}:\d{2})-(?P<end>\d{2}:\d{2})$")
# A line opening with a "Key:" label is the Timezone directive when the key, case-folded
# with spaces removed, is "timezone". A key within two edits of it is a mistyped directive
# and makes the policy malformed rather than silently leaving local time in force; any
# other label ("Note:", "Updated:") is prose.
_LABEL = re.compile(r"^(?P<key>[A-Za-z][A-Za-z _-]*?)\s*:(?P<value>.*)$")
_ZONE_KEY = "timezone"
REPAIR_HINT = ("no presence rule applies until the '## Owner presence' section of the routing "
               "file named by [scheduler.routing_file] is repaired; check `remrun fleet presence`")


@dataclass(frozen=True)
class Window:
    day: int
    start: time
    end: time | None  # None = 24:00


def _instant(value: datetime) -> datetime:
    return value.astimezone(timezone.utc) if value.tzinfo is not None else value


def _boundary(day: date, clock: time, zone: ZoneInfo | None, *, end: bool) -> datetime:
    naive = datetime.combine(day, clock)
    if zone is None:
        return naive
    # For folds and gaps, span both interpretations conservatively. Comparing in UTC
    # avoids Python's same-zone fold comparison ignoring the fold bit.
    candidates = [naive.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc)
                  for fold in (0, 1)]
    return (max(candidates) if end else min(candidates)).astimezone(zone)


@dataclass(frozen=True)
class PresencePolicy:
    status: str
    source: str | None = None
    detail: str | None = None
    windows: dict[str, tuple[Window, ...]] = field(default_factory=dict)
    overrides: dict[str, dict[date, tuple[Window, ...]]] = field(default_factory=dict)
    zone: ZoneInfo | None = None
    configured: bool = True  # False only when this controller names no routing file

    def localize(self, now: datetime) -> datetime:
        return now.astimezone(self.zone) if self.zone else now

    def _windows_on(self, device: str, day: date) -> tuple[Window, ...]:
        overrides = self.overrides.get(device, {})
        if day in overrides:
            return overrides[day]
        return tuple(w for w in self.windows.get(device, ()) if w.day == day.weekday())

    def _bounds(self, day: date, window: Window) -> tuple[datetime, datetime]:
        start = _boundary(day, window.start, self.zone, end=False)
        end_day = day + timedelta(days=1) if window.end is None else day
        end = _boundary(end_day, window.end or time.min, self.zone, end=True)
        return start, end

    def window_end(self, device: str, now: datetime) -> datetime | None:
        if self.status != "valid":
            return None
        now = self.localize(now)
        # Neighbouring dates count too: a daylight-saving fold can repeat the midnight
        # that ends yesterday's 24:00 window, and a gap can pull tomorrow's first start
        # back before midnight. Containment is tested against every real bound.
        ends = [end for day in (now.date() + timedelta(days=n) for n in (-1, 0, 1))
                for w in self._windows_on(device, day)
                for start, end in [self._bounds(day, w)]
                if _instant(start) <= _instant(now) < _instant(end)]
        return max(ends, key=_instant) if ends else None

    def next_window_start(self, device: str, now: datetime) -> datetime | None:
        if self.status != "valid":
            return None
        now = self.localize(now)
        overrides = self.overrides.get(device, {})
        # At most one extra week per override is needed to find an unsuppressed
        # weekly occurrence. Include all explicit future additions independently, and
        # the previous date for the same reason as ``window_end``.
        first = now.date() - timedelta(days=1)
        days = {first + timedelta(days=n) for n in range(9 + 7 * len(overrides))}
        days.update(day for day in overrides if day >= first)
        starts = [start for day in days for w in self._windows_on(device, day)
                  for start, _ in [self._bounds(day, w)] if _instant(start) > _instant(now)]
        return min(starts, key=_instant) if starts else None

    def as_dict(self) -> dict[str, object]:
        out: dict[str, object] = {"status": self.status, "source": self.source,
                                  "detail": self.detail}
        if self.configured and self.status != "valid":
            out["hint"] = REPAIR_HINT
        return out


def local_now() -> datetime:
    return datetime.now()


def _edits(a: str, b: str) -> int:
    """Levenshtein distance between ``a`` and ``b``."""
    row = list(range(len(b) + 1))
    for i, char_a in enumerate(a, 1):
        diagonal, row[0] = row[0], i
        for j, char_b in enumerate(b, 1):
            diagonal, row[j] = row[j], min(row[j] + 1, row[j - 1] + 1,
                                           diagonal + (char_a != char_b))
    return row[-1]


def _clock(text: str, *, end: bool) -> time | None:
    hours, minutes = (int(part) for part in text.split(":"))
    if end and hours == 24 and minutes == 0:
        return None
    if hours > 23 or minutes > 59:
        raise ValueError(f"invalid time {text!r}")
    return time(hours, minutes)


def _times(match: re.Match, raw: str) -> tuple[time, time | None]:
    start = _clock(match["start"], end=False)
    end = _clock(match["end"], end=True)
    if end is not None and end <= start:
        raise ValueError(f"window {raw!r} ends before it starts")
    return start, end


def _parse_windows(text: str) -> tuple[Window, ...]:
    windows = []
    for item in text.split(";"):
        match = _WINDOW.match(item.strip())
        if not match:
            raise ValueError(f"window {item.strip()!r} is not 'Day HH:MM-HH:MM'")
        day = match["day"].casefold()
        if day not in DAYS:
            raise ValueError(f"unknown day {match['day']!r}")
        start, end = _times(match, item.strip())
        windows.append(Window(DAYS.index(day), start, end))
    return tuple(windows)


def _parse_override(text: str) -> tuple[date, tuple[Window, ...]]:
    match = _DATE_WINDOW.fullmatch(text)
    if not match:
        raise ValueError("expected 'YYYY-MM-DD HH:MM-HH:MM[; HH:MM-HH:MM]' or 'YYYY-MM-DD none'")
    day = date.fromisoformat(match["date"])
    if day == date.max:
        raise ValueError("override date has no representable end of day")
    if match["times"].casefold() == "none":
        return day, ()
    windows = []
    for item in match["times"].split(";"):
        item = item.strip()
        times = _TIME_WINDOW.fullmatch(item)
        if not times:
            raise ValueError(f"invalid override interval {item!r}")
        start, end = _times(times, item)
        windows.append(Window(day.weekday(), start, end))
    return day, tuple(windows)


def parse_presence(text: str, *, devices: list[str], source: str) -> PresencePolicy:
    known = {name.casefold(): name for name in devices}
    windows: dict[str, list[Window]] = {}
    overrides: dict[str, dict[date, tuple[Window, ...]]] = {}
    section = ""
    found = False
    zone = None
    zone_seen = False
    for number, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if line.startswith("#"):
            section = line.lstrip("#").strip().casefold()
            found = found or section == SECTION
            continue
        if section not in {SECTION, OVERRIDES}:
            continue
        try:
            label = None if _LIST_ITEM.match(line) else _LABEL.match(line)
            key = "".join(label["key"].casefold().split()) if label else ""
            if label and _edits(key, _ZONE_KEY) <= 2:
                if key != _ZONE_KEY or section != SECTION:
                    raise ValueError(f"mistyped or misplaced directive {label['key']!r} "
                                     "(only 'Timezone:' under '## Owner presence')")
                value = label["value"].strip()
                if not value or len(value.split()) != 1 or zone_seen:
                    raise ValueError("invalid or duplicate Timezone directive")
                zone_seen = True
                try:
                    zone = ZoneInfo(value)
                except (ZoneInfoNotFoundError, ValueError) as exc:
                    raise ValueError(f"unknown timezone {value!r}") from exc
                continue
            if not _LIST_ITEM.match(line):
                continue
            match = _BULLET.match(line)
            if not match:
                raise ValueError("expected '- DEVICE[, DEVICE]: Day HH:MM-HH:MM; ...'")
            names = [name.strip() for name in match["names"].split(",")]
            for name in names:
                if not _NAME.match(name) or name.casefold() not in known:
                    raise ValueError(f"unknown device {name!r}")
            canonical = [known[name.casefold()] for name in names]
            if len(set(canonical)) != len(canonical):
                raise ValueError("duplicate device")
            body = match["rest"].split("(", 1)[0].strip()
            if section == SECTION:
                parsed = _parse_windows(body)
                for name in canonical:
                    windows.setdefault(name, []).extend(parsed)
            else:
                day, parsed = _parse_override(body)
                for name in canonical:
                    if day in overrides.get(name, {}):
                        raise ValueError(f"duplicate override for {name} on {day}")
                    overrides.setdefault(name, {})[day] = parsed
        except ValueError as exc:
            return PresencePolicy("malformed", source, f"line {number}: {exc}")
    if not found:
        return PresencePolicy("absent", source, "no '## Owner presence' section")
    return PresencePolicy("valid", source, None,
                          {name: tuple(items) for name, items in windows.items()}, overrides, zone)


def load_presence(config: RemrunConfig) -> PresencePolicy:
    paths = scheduler_config(config).get("routing_file")
    if paths is None:
        return PresencePolicy("unavailable", None, "no [scheduler.routing_file] configured",
                              configured=False)
    if not isinstance(paths, dict) or not all(isinstance(v, str) for v in paths.values()):
        return PresencePolicy("malformed", None,
                              "[scheduler.routing_file] must map OS keys to paths")
    os_key = current_os_key()
    raw = paths.get(os_key) or paths.get("default")
    if not raw:
        blank = [key for key in (os_key, "default") if key in paths]
        if blank:
            return PresencePolicy("unavailable", None,
                                  f"[scheduler.routing_file] {' and '.join(blank)} path is blank")
        return PresencePolicy("unavailable", None,
                              f"no [scheduler.routing_file] entry for {os_key}", configured=False)
    path: Path | None = None
    try:
        path = expand_path(raw)
        text = path.read_text(encoding="utf-8")
    except (OSError, ValueError, RuntimeError) as exc:
        # Every failure to read is unavailable, a path holding NUL (a ValueError) included.
        return PresencePolicy("unavailable", str(path) if path is not None else raw, str(exc))
    return parse_presence(text, devices=list(config.devices), source=str(path))


def has_owner_cap(device: Device) -> bool:
    return isinstance(device.resource_policy, dict) and OWNER_CPU_KEY in device.resource_policy


def at_owner_cap(device: Device, config: RemrunConfig) -> Device:
    """``device`` with its owner CPU cap in force, when it has one and the owner may be there.

    A schedule that cannot be read does not show that the owner is away, so it counts as
    being there: the lower cap still admits work.
    """
    if not has_owner_cap(device):
        return device
    presence = load_presence(config)
    if presence.status == "valid" and presence.window_end(device.name, local_now()) is None:
        return device
    policy = {**device.resource_policy,
              "cpu_max_fraction": device.resource_policy[OWNER_CPU_KEY]}
    return replace(device, resource_policy=policy)
