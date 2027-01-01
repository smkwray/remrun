"""The owner states presence once, in the routing file; remrun must read it exactly."""
from __future__ import annotations

from datetime import datetime

import pytest

from remrun import presence as presence_mod
from remrun.config import RemrunConfig
from remrun.models import Device
from remrun.presence import at_owner_cap, parse_presence
from remrun.resource_envelope import ResourcePolicyError, parse_device_resource_policy

DEVICES = ["macbox", "winbox", "tablet", "linuxbox"]
ROUTING = """# Routing

## Global

- winbox: Mon 00:00-24:00 (not presence: wrong section)

## Owner presence

`remrun --auto` reads this section; prose lines like this one are ignored.

- macbox, WINBOX: Wed 04:30-09:30; Sat 00:00-20:00 (owner note)
- tablet: Sun 00:00-24:00

## some-project

- linuxbox: Tue 00:00-01:00 (project rule, not presence)
"""
WED = datetime(2026, 10, 21, 6, 0)


def parsed(text: str = ROUTING):
    return parse_presence(text, devices=DEVICES, source="ROUTING.md")


def test_only_the_presence_section_counts_and_names_match_configured_devices():
    policy = parsed()
    assert WED.weekday() == 2
    assert policy.status == "valid"
    # Upper-case `WINBOX` is the configured winbox; rules under other headings are not presence.
    assert sorted(policy.windows) == ["macbox", "tablet", "winbox"]
    assert policy.window_end("winbox", WED) == datetime(2026, 10, 21, 9, 30)
    assert policy.window_end("linuxbox", datetime(2026, 10, 20, 0, 30)) is None
    assert policy.window_end("winbox", datetime(2026, 10, 19, 12, 0)) is None


def test_window_end_is_exclusive_and_24_00_runs_to_midnight():
    policy = parsed()
    assert policy.window_end("macbox", datetime(2026, 10, 21, 9, 30)) is None
    assert policy.window_end("macbox", datetime(2026, 10, 21, 4, 30)) is not None
    assert policy.window_end("tablet", datetime(2026, 10, 25, 23, 59)) == datetime(2026, 10, 26, 0, 0)


def test_a_bad_bullet_disables_the_whole_policy_instead_of_half_reading_it():
    for bullet, needle in [
        ("- winbox: Wednesday 04:30-09:30", "not 'Day HH:MM-HH:MM'"),
        ("- winbox: Wed 9:30-10:00", "not 'Day HH:MM-HH:MM'"),
        ("- winbox: Wed 10:00-09:30", "ends before it starts"),
        ("- winbox: Wed 04:30-25:00", "invalid time"),
        ("- winbox: Xyz 04:30-09:30", "unknown day"),
        ("- winbax: Wed 04:30-09:30", "unknown device"),
        ("- winbox Wed 04:30-09:30", "unknown device"),
        ("- winbox on Wednesday mornings", "expected"),
        ("1. winbox: Wed 04:30-09:30", "expected"),
        ("* winbox: Wednesday 04:30-09:30", "not 'Day HH:MM-HH:MM'"),
    ]:
        policy = parsed(ROUTING.replace("- tablet: Sun 00:00-24:00", bullet))
        assert policy.status == "malformed", bullet
        assert needle in policy.detail and policy.detail.startswith("line "), policy.detail
        # Nothing parsed before the bad line survives as a plausible partial schedule.
        assert policy.window_end("macbox", WED) is None


def test_missing_section_is_absent_not_an_empty_valid_schedule():
    policy = parsed("# Routing\n\n## Global\n\n- nothing here\n")
    assert policy.status == "absent"


def test_next_window_start_looks_ahead_across_the_week():
    policy = parsed()
    thursday = datetime(2026, 10, 22, 5, 0)
    assert policy.next_window_start("macbox", thursday) == datetime(2026, 10, 24, 0, 0)
    # Inside Wednesday's window the next start is Saturday's, not the current one.
    assert policy.next_window_start("winbox", WED) == datetime(2026, 10, 24, 0, 0)
    assert policy.next_window_start("linuxbox", thursday) is None


def _fleet_presence(tmp_path, monkeypatch, capsys, routing: str, *argv: str, now=WED):
    import json

    from remrun import presence as presence_mod
    from remrun.cli import main

    root = tmp_path / "remrun"
    (root / "config").mkdir(parents=True)
    (root / "ROUTING.md").write_text(routing, encoding="utf-8")
    path = (root / "ROUTING.md").as_posix()
    (root / "config" / "devices.toml").write_text(
        "[scheduler.routing_file]\n"
        f'default = "{path}"\nmacos = "{path}"\nwindows = "{path}"\n'
        + "".join(f'\n[devices.{name}]\nkind = "local-sim"\nos = "posix"\n'
                  for name in DEVICES),
        encoding="utf-8",
    )
    monkeypatch.setenv("REMRUN_ROOT", str(root))
    monkeypatch.setattr(presence_mod, "local_now", lambda: now)
    code = main(["fleet", "presence", "--json", *argv])
    return code, json.loads(capsys.readouterr().out)


def test_fleet_presence_answers_scripts_from_the_routing_file(tmp_path, monkeypatch, capsys):
    """A loop that waits out owner windows asks remrun instead of keeping its own copy."""
    code, payload = _fleet_presence(tmp_path, monkeypatch, capsys, ROUTING,
                                    "--device", "winbox", "--in", "240")
    assert code == 0
    assert payload["status"] == "valid"
    assert payload["evaluated_at"] == "2026-10-21T10:00"
    assert payload["devices"] == [{"name": "winbox", "window_until": None,
                                   "next_window_start": "2026-10-24T00:00"}]


def test_fleet_presence_fails_loud_on_a_broken_schedule(tmp_path, monkeypatch, capsys):
    broken = ROUTING.replace("- tablet: Sun 00:00-24:00", "- tablet: weekends")
    code, payload = _fleet_presence(tmp_path, monkeypatch, capsys, broken)
    assert code != 0
    assert payload["status"] == "malformed"


def test_every_markdown_bullet_marker_is_a_presence_item():
    """`*` and `+` are ordinary Markdown bullets; skipping them would leave a valid empty schedule."""
    for marker in ("*", "+"):
        policy = parsed(ROUTING.replace("- tablet: Sun 00:00-24:00", f"{marker} tablet: Sun 00:00-24:00"))
        assert policy.status == "valid", marker
        assert policy.window_end("tablet", datetime(2026, 10, 25, 12, 0)) is not None, marker


def test_fleet_presence_rejects_a_numbered_item(tmp_path, monkeypatch, capsys):
    numbered = ROUTING.replace("- tablet: Sun 00:00-24:00", "1. tablet: Sun 00:00-24:00")
    code, payload = _fleet_presence(tmp_path, monkeypatch, capsys, numbered)
    assert code != 0
    assert payload["status"] == "malformed"
    assert all(row["window_until"] is None for row in payload["devices"])


def test_overrides_replace_only_the_specified_device_and_date():
    text = ROUTING + """
## Owner presence overrides

- macbox: 2026-10-21 06:00-07:00; 08:00-10:00
- winbox: 2026-10-21 none
- tablet: 2026-10-20 23:00-24:00
"""
    policy = parsed(text)
    assert policy.status == "valid"
    assert policy.window_end("macbox", datetime(2026, 10, 21, 5, 0)) is None
    assert policy.window_end("macbox", WED) == datetime(2026, 10, 21, 7, 0)
    assert policy.window_end("macbox", datetime(2026, 10, 21, 7, 30)) is None
    assert policy.window_end("winbox", WED) is None
    assert policy.window_end("tablet", datetime(2026, 10, 20, 23, 30)) == datetime(2026, 10, 21)
    assert policy.window_end("tablet", datetime(2026, 10, 21)) is None
    assert policy.window_end("macbox", datetime(2026, 10, 28, 6)) == datetime(2026, 10, 28, 9, 30)


def test_next_start_respects_suppression_and_future_override_only_devices():
    text = ROUTING + """
## Owner presence overrides
- macbox: 2026-10-24 none
- macbox: 2026-10-28 none
- linuxbox: 2026-12-01 09:00-10:00
"""
    policy = parsed(text)
    assert policy.next_window_start("macbox", WED) == datetime(2026, 10, 31)
    assert policy.next_window_start("linuxbox", WED) == datetime(2026, 12, 1, 9)


def test_invalid_and_duplicate_overrides_fail_the_entire_policy():
    for bullet in [
        "- macbox: 2026-02-30 none", "- macbox: 9999-12-31 00:00-24:00",
        "- macbox: 2026-10-21 25:00-26:00",
        "- macbox: 2026-10-21 10:00-09:00", "- macbox: 2026-10-21",
        "- macbox: 2026-10-21 none; 09:00-10:00", "- typo: 2026-10-21 none",
        "- macbox: 2026-10-21 none\n- MACBOX: 2026-10-21 08:00-09:00",
    ]:
        policy = parsed(ROUTING + "\n## Owner presence overrides\n" + bullet + "\n")
        assert policy.status == "malformed", bullet
        assert policy.window_end("macbox", WED) is None


def test_explicit_timezone_handles_dst_fold_and_gap_conservatively():
    from datetime import timezone

    text = """## Owner presence
Timezone: America/New_York
- macbox: Sun 01:30-02:30
## Owner presence overrides
- winbox: 2026-03-08 02:10-02:20
"""
    policy = parsed(text)
    assert policy.status == "valid"
    # Both occurrences of 01:45 at the fall transition are protected.
    for hour in (5, 6):
        now = datetime(2026, 11, 1, hour, 45, tzinfo=timezone.utc)
        assert policy.window_end("macbox", now).astimezone(timezone.utc) == datetime(
            2026, 11, 1, 7, 30, tzinfo=timezone.utc)
    # Nonexistent spring times expand to cover both possible boundary interpretations.
    now = datetime(2026, 3, 8, 7, 0, tzinfo=timezone.utc)
    assert policy.window_end("winbox", now).astimezone(timezone.utc) == datetime(
        2026, 3, 8, 7, 20, tzinfo=timezone.utc)
    assert policy.next_window_start("macbox", datetime(2026, 11, 1, 4, tzinfo=timezone.utc)).astimezone(
        timezone.utc) == datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)


def test_bad_or_duplicate_timezone_fails():
    for directive in ("Timezone: Mars/Olympus", "Timezone:",
                      "Timezone: America/New_York\nTimezone: UTC"):
        policy = parsed(ROUTING.replace("## Owner presence\n", "## Owner presence\n" + directive + "\n"))
        assert policy.status == "malformed"


def test_override_only_device_appears_in_fleet_presence(tmp_path, monkeypatch, capsys):
    text = ROUTING + "\n## Owner presence overrides\n- linuxbox: 2026-10-21 05:00-07:00\n"
    code, payload = _fleet_presence(tmp_path, monkeypatch, capsys, text)
    assert code == 0
    row = next(row for row in payload["devices"] if row["name"] == "linuxbox")
    assert row["window_until"] == "2026-10-21T07:00"


def test_fleet_presence_in_uses_elapsed_minutes_across_dst(tmp_path, monkeypatch, capsys):
    from datetime import timezone

    text = "## Owner presence\nTimezone: America/New_York\n- macbox: Sun 01:30-02:30\n"
    code, payload = _fleet_presence(tmp_path, monkeypatch, capsys, text, "--device", "macbox",
                                    "--in", "60", now=datetime(2026, 11, 1, 5, 15, tzinfo=timezone.utc))
    assert code == 0
    assert payload["evaluated_at"] == "2026-11-01T01:15-05:00"
    assert payload["devices"][0]["window_until"] == "2026-11-01T02:30-05:00"


def test_fleet_presence_fails_when_configured_file_has_no_presence_section(tmp_path, monkeypatch, capsys):
    code, payload = _fleet_presence(tmp_path, monkeypatch, capsys, "# Routing\n\n## Global\n")
    assert code != 0
    assert payload["status"] == "absent"
    assert "## Owner presence" in payload["hint"]


def test_a_24_00_window_keeps_protecting_through_a_fold_that_repeats_midnight():
    """America/Havana fell back from 01:00 to 00:00 on 2010-10-31, so Sunday's first
    hour came twice. A Saturday window to 24:00 ends, conservatively, at the second
    midnight; the first pass through Sunday 00:xx must not drop that protection just
    because the local date already reads Sunday."""
    from datetime import timezone

    text = """## Owner presence
Timezone: America/Havana
- macbox: Sat 22:00-24:00
## Owner presence overrides
- winbox: 2010-10-30 23:00-24:00
"""
    policy = parsed(text)
    assert policy.status == "valid"
    second_midnight = datetime(2010, 10, 31, 5, 0, tzinfo=timezone.utc)
    saturday_night = datetime(2010, 10, 31, 3, 30, tzinfo=timezone.utc)  # Sat 23:30 -04:00
    first_pass = datetime(2010, 10, 31, 4, 30, tzinfo=timezone.utc)      # Sun 00:30 -04:00
    assert policy.localize(first_pass).date().weekday() == 6
    for device in ("macbox", "winbox"):
        for now in (saturday_night, first_pass):
            assert policy.window_end(device, now).astimezone(timezone.utc) == second_midnight
        assert policy.window_end(device, second_midnight) is None
    # Next Saturday 22:00 is after the fold, at -05:00.
    assert policy.next_window_start("macbox", first_pass).astimezone(timezone.utc) == datetime(
        2010, 11, 7, 3, 0, tzinfo=timezone.utc)


def test_a_window_starting_inside_a_midnight_gap_protects_from_its_conservative_start():
    """America/Santiago sprang from 00:00 to 01:00 on Sunday 2022-09-11. A Sunday window
    starting inside that gap conservatively starts before the jump, while the local date
    still reads Saturday, so Sunday's windows must be consulted from Saturday too."""
    from datetime import timezone

    utc = timezone.utc
    text = """## Owner presence
Timezone: America/Santiago
- macbox: Sun 00:30-02:00
## Owner presence overrides
- winbox: 2022-09-11 00:00-01:00
"""
    policy = parsed(text)
    assert policy.status == "valid"
    before_jump = datetime(2022, 9, 11, 3, 45, tzinfo=utc)  # Sat 23:45 -04:00
    assert policy.localize(before_jump).weekday() == 5
    assert policy.window_end("macbox", before_jump).astimezone(utc) == datetime(
        2022, 9, 11, 5, 0, tzinfo=utc)
    assert policy.window_end("winbox", before_jump).astimezone(utc) == datetime(
        2022, 9, 11, 4, 0, tzinfo=utc)
    assert policy.window_end("macbox", datetime(2022, 9, 11, 3, 15, tzinfo=utc)) is None
    assert policy.next_window_start("macbox", datetime(2022, 9, 11, 3, 0, tzinfo=utc)).astimezone(
        utc) == datetime(2022, 9, 11, 3, 30, tzinfo=utc)


def test_the_timezone_directive_tolerates_spacing_and_case():
    for directive in ("Timezone : UTC", "TIMEZONE:UTC", "timezone :   UTC", "Time zone: UTC"):
        policy = parsed(ROUTING.replace("## Owner presence\n", "## Owner presence\n" + directive + "\n"))
        assert policy.status == "valid", directive
        assert str(policy.zone) == "UTC", directive


def test_a_mistyped_directive_is_malformed_but_other_labels_are_prose():
    """A near-miss of Timezone must not read as prose and silently leave the schedule on
    controller-local time, but an ordinary label must not disable protection either."""
    overrides = "\n## Owner presence overrides\n"
    for line, section in [("Timzone: UTC", "## Owner presence\n"),
                          ("Timezon: UTC", "## Owner presence\n"),
                          ("Time-zone: UTC", "## Owner presence\n"),
                          ("Timezone: UTC", overrides.lstrip("\n"))]:
        policy = parsed((ROUTING + overrides).replace(section, section + line + "\n", 1))
        assert policy.status == "malformed", line
        assert "directive" in policy.detail, line
    prose = ("Note: windows are planned availability.\n"
             "Owner: the person at the keyboard.\n"
             "Updated: 2026-12-01\n"
             "Zone: home office\n"
             "At these devices on class Wednesdays the owner may be present.\n"
             "linuxbox is away, outside every window.\n")
    text = (ROUTING + overrides + prose).replace("## Owner presence\n",
                                                 "## Owner presence\n" + prose, 1)
    policy = parsed(text)
    assert policy.status == "valid", policy.detail
    assert policy.windows == parsed().windows


CAPPED = {
    "schema": 1, "mode": "interactive", "probe_timeout_sec": 5, "cpu_reserve_cores": 0,
    "cpu_max_fraction": 0.8, "owner_cpu_max_fraction": 0.5, "ram_reserve_mib": 0,
    "ram_max_fraction": 1.0, "gpu_busy_ceiling_pct": 100, "vram_reserve_mib": 0,
    "vram_max_fraction": 1.0, "allow_static_fallback": False,
}
HOME = """## Owner presence
Timezone: America/New_York
- winbox: Mon 00:00-08:20; Mon 17:40-24:00

## Owner presence overrides
- winbox: 2027-01-18 00:00-24:00
"""


@pytest.mark.parametrize(("when", "routing", "share"), [
    (datetime(2027, 1, 11, 8, 19), HOME, 0.5),
    (datetime(2027, 1, 11, 8, 20), HOME, 0.8),
    (datetime(2027, 1, 11, 17, 39), HOME, 0.8),
    (datetime(2027, 1, 11, 17, 40), HOME, 0.5),
    (datetime(2027, 1, 18, 12, 0), HOME, 0.5),  # a holiday: home on a Monday
    (datetime(2027, 1, 11, 12, 0), HOME.replace("08:20", "8:20"), 0.5),
    (datetime(2027, 1, 11, 12, 0), None, 0.5),
], ids=["before-work", "left", "still-out", "back", "holiday", "malformed", "unreadable"])
def test_the_owner_gets_half_the_cpu_back_unless_the_schedule_shows_them_away(
    tmp_path, monkeypatch, when, routing, share,
):
    """Only a readable schedule that says "away" may hand out the larger share."""
    from zoneinfo import ZoneInfo

    path = tmp_path / "ROUTING.md"
    if routing is not None:
        path.write_text(routing, encoding="utf-8")
    device = Device.from_mapping("winbox", {"resource_policy": CAPPED})
    config = RemrunConfig(
        repo_root=tmp_path, project_roots={}, devices={"winbox": device},
        defaults={"scheduler": {"routing_file": {"default": str(path)}}},
    )
    monkeypatch.setattr(presence_mod, "local_now",
                        lambda: when.replace(tzinfo=ZoneInfo("America/New_York")))
    policy = parse_device_resource_policy(at_owner_cap(device, config).resource_policy)
    assert policy.cpu_max_fraction == share


def test_an_owner_cap_above_the_ordinary_one_is_refused():
    """It would hand out more of the device exactly when its owner is using it."""
    with pytest.raises(ResourcePolicyError, match="must not exceed"):
        parse_device_resource_policy({**CAPPED, "owner_cpu_max_fraction": 0.9})
