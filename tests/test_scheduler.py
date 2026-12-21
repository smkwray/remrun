"""Tests for --auto device selection: ordering and CPU/perf-aware load balancing."""
import pytest

from remrun.models import Device
from remrun.profile import estimate_trips
from remrun.scheduler import SchedulingError, order_devices, pick_by_load, rank_by_speed


def _dev(name, **kw):
    data = {"enabled": True, "kind": "ssh-posix", "os": "macos", **kw}
    return Device.from_mapping(name, data)


def _devices():
    return {
        "MACBOX": _dev("MACBOX", perf_cores=16, eff_cores=4),
        "WINBOX": _dev("WINBOX", os="windows", kind="ssh-powershell", perf_cores=8, eff_cores=12),
        "LOCAL_SIM": _dev("LOCAL_SIM", kind="local-sim", os="posix"),
    }


SCHED = {
    "primary": "MACBOX",
    "fallback": ["WINBOX"],
    "load_balance": True,
    "busy_floor_pct": 40,
    "headroom_margin_cores": 4,
    "eff_core_weight": 0.5,
}


def test_explicit_target_resolves_to_single():
    assert [d.name for d in order_devices(_devices(), "WINBOX")] == ["WINBOX"]


def test_explicit_only_target_resolves_but_stays_out_of_auto():
    devices = {
        "EXPLICIT_ONLY": _dev("EXPLICIT_ONLY", enabled=False, allow_explicit_run=True),
        "WINBOX": _dev("WINBOX"),
    }

    assert [d.name for d in order_devices(devices, "EXPLICIT_ONLY")] == ["EXPLICIT_ONLY"]
    assert [d.name for d in order_devices(
        devices, "auto", scheduler_cfg={"primary": "EXPLICIT_ONLY", "fallback": ["WINBOX"]}
    )] == ["WINBOX"]


def test_enabled_explicit_only_target_resolves_but_stays_out_of_auto():
    devices = {
        "EXPLICIT_ONLY": _dev("EXPLICIT_ONLY", automatic_placement=False),
        "WINBOX": _dev("WINBOX"),
    }

    assert [d.name for d in order_devices(devices, "EXPLICIT_ONLY")] == ["EXPLICIT_ONLY"]
    assert [d.name for d in order_devices(
        devices, "auto", scheduler_cfg={"primary": "EXPLICIT_ONLY", "fallback": ["WINBOX"]}
    )] == ["WINBOX"]


def test_disabled_target_without_explicit_only_opt_in_stays_rejected():
    with pytest.raises(SchedulingError):
        order_devices({"PAUSED": _dev("PAUSED", enabled=False)}, "PAUSED")


def test_explicit_unknown_raises():
    with pytest.raises(SchedulingError):
        order_devices(_devices(), "NOPE")


def test_auto_uses_scheduler_order_and_excludes_local_sim():
    names = [d.name for d in order_devices(_devices(), "auto", scheduler_cfg=SCHED)]
    assert names == ["MACBOX", "WINBOX"]  # LOCAL_SIM is not in primary/fallback


def test_devices_toml_scheduler_order_overrides_defaults(tmp_path):
    # The --auto preference order names real devices, so it belongs in the private
    # devices.toml, not the published defaults.toml. Prove devices.toml wins, and that
    # device-agnostic tuning knobs from defaults.toml still survive the merge.
    from remrun.config import load_config, scheduler_config

    cfgdir = tmp_path / "config"
    cfgdir.mkdir()
    (cfgdir / "defaults.toml").write_text(
        '[scheduler]\nprimary = "FROM_DEFAULTS"\nbusy_floor_pct = 55\n', encoding="utf-8")
    (cfgdir / "devices.toml").write_text(
        '[scheduler]\nprimary = "FROM_DEVICES"\nfallback = ["SECOND"]\n'
        '[devices.FROM_DEVICES]\nkind = "ssh-posix"\nproject_root = "/x"\n'
        '[devices.SECOND]\nkind = "ssh-posix"\nproject_root = "/x"\n', encoding="utf-8")

    s = scheduler_config(load_config(tmp_path))
    assert s["primary"] == "FROM_DEVICES"       # devices.toml wins the order
    assert s["fallback"] == ["SECOND"]
    assert s["busy_floor_pct"] == 55            # defaults.toml keeps the tuning knobs


def test_auto_drops_controller_with_a_different_configured_root(monkeypatch, tmp_path):
    monkeypatch.setattr("socket.gethostname", lambda: "MACBOX.local")
    devices = _devices()
    devices["MACBOX"] = _dev(
        "MACBOX", project_root=str(tmp_path / "different-projects"),
        perf_cores=16, eff_cores=4,
    )

    names = [d.name for d in order_devices(devices, "auto", scheduler_cfg=SCHED)]

    assert names == ["WINBOX"]


def test_auto_drops_controller_even_when_configured_root_looks_matching(monkeypatch, tmp_path):
    # order_devices has neither the detected local project root nor the project ID needed
    # to resolve device.project_root for this project. A matching-looking base therefore
    # cannot prove that loopback SSH would target the same directory.
    monkeypatch.setattr("socket.gethostname", lambda: "MACBOX")
    devices = _devices()
    devices["MACBOX"] = _dev(
        "MACBOX", project_root=str(tmp_path), perf_cores=16, eff_cores=4,
    )

    names = [d.name for d in order_devices(devices, "auto", scheduler_cfg=SCHED)]

    assert names == ["WINBOX"]


def test_auto_matches_and_drops_self_by_address_alias(monkeypatch):
    # A box is often reachable by an alias whose case differs from the configured name.
    devices = _devices()
    devices["MACBOX"] = _dev("MACBOX", perf_cores=16, eff_cores=4,
                             address_candidates=["macbox.local", "macbox"])
    monkeypatch.setattr("socket.gethostname", lambda: "macbox")
    names = [d.name for d in order_devices(devices, "auto", scheduler_cfg=SCHED)]
    assert names == ["WINBOX"]


def test_auto_raises_when_the_controller_is_the_only_candidate(monkeypatch):
    monkeypatch.setattr("socket.gethostname", lambda: "MACBOX")
    only = {"MACBOX": _dev("MACBOX", perf_cores=16, eff_cores=4)}

    with pytest.raises(SchedulingError, match="No safe auto-routing candidates"):
        order_devices(only, "auto", scheduler_cfg={"primary": "MACBOX", "fallback": []})


@pytest.mark.parametrize(
    "loopback",
    [
        "localhost",
        "localhost.localdomain",
        "127.0.0.1",
        "127.42.0.9",
        "::1",
        "0.0.0.0",
        "::",
        "[::]",
    ],
)
def test_auto_excludes_loopback_alias_but_explicit_target_still_allows_it(
    monkeypatch, loopback
):
    monkeypatch.setattr("socket.gethostname", lambda: "actual-host.example")
    devices = {
        "CONTROLLER": _dev("CONTROLLER", address_candidates=[loopback]),
        "REMOTE": _dev("REMOTE", address_candidates=["remote.example"]),
    }
    scheduler = {"primary": "CONTROLLER", "fallback": ["REMOTE"]}

    assert [d.name for d in order_devices(devices, "auto", scheduler_cfg=scheduler)] == [
        "REMOTE"
    ]
    assert [d.name for d in order_devices(devices, "CONTROLLER", scheduler_cfg=scheduler)] == [
        "CONTROLLER"
    ]


@pytest.mark.parametrize(
    "remote_ipv6",
    ["2001:db8::42", "[2001:db8::42]", "fe80::42%en0"],
)
def test_auto_keeps_remote_ipv6_candidates(monkeypatch, remote_ipv6):
    monkeypatch.setattr("socket.gethostname", lambda: "actual-host.example")
    devices = {
        "REMOTE": _dev("REMOTE", address_candidates=[remote_ipv6]),
    }

    assert [d.name for d in order_devices(devices, "auto")] == ["REMOTE"]


def test_explicit_target_may_still_be_the_controller_itself_with_any_root(monkeypatch, tmp_path):
    # Guard, not a regression test: explicit self-targeting was already deliberately allowed.
    # Naming your own box is deliberate, so explicit routing is not subject to the auto gate.
    monkeypatch.setattr("socket.gethostname", lambda: "MACBOX")
    devices = _devices()
    devices["MACBOX"] = _dev("MACBOX", project_root=str(tmp_path / "different-projects"))

    names = [d.name for d in order_devices(devices, "MACBOX", scheduler_cfg=SCHED)]

    assert names == ["MACBOX"]


def test_auto_placement_command_rule_wins():
    pc = {"placement": {"primary": "MACBOX", "fallback": ["WINBOX"],
                        "rules": [{"match_command": r"\.do$", "prefer": "WINBOX"}]}}
    names = [d.name for d in order_devices(
        _devices(), "auto", project_config=pc, command=["stata", "run.do"], scheduler_cfg=SCHED)]
    assert names[0] == "WINBOX"


def test_pick_keeps_primary_when_idle():
    devs = _devices()
    d, reason = pick_by_load([(devs["MACBOX"], 10.0), (devs["WINBOX"], 5.0)], SCHED)
    assert (d.name, reason) == ("MACBOX", "auto")  # below busy_floor -> no reallocation


def test_pick_reallocates_when_primary_busy_and_alt_much_freer():
    devs = _devices()
    # MACBOX 90% -> spare 18*0.1=1.8 ; WINBOX 5% -> spare 14*0.95=13.3 ; diff >> 4
    d, reason = pick_by_load([(devs["MACBOX"], 90.0), (devs["WINBOX"], 5.0)], SCHED)
    assert (d.name, reason) == ("WINBOX", "auto-loadbalance")


def test_pick_keeps_primary_when_margin_not_met():
    devs = _devices()
    # MACBOX 70% -> spare 18*0.3=5.4 ; WINBOX 50% -> spare 14*0.5=7.0 ; diff 1.6 < 4
    d, reason = pick_by_load([(devs["MACBOX"], 70.0), (devs["WINBOX"], 50.0)], SCHED)
    assert (d.name, reason) == ("MACBOX", "auto")


def test_pick_load_balance_off_keeps_primary():
    devs = _devices()
    d, reason = pick_by_load([(devs["MACBOX"], 95.0), (devs["WINBOX"], 1.0)],
                             {**SCHED, "load_balance": False})
    assert (d.name, reason) == ("MACBOX", "auto")


def test_pick_unknown_load_keeps_primary():
    devs = _devices()
    d, reason = pick_by_load([(devs["MACBOX"], None), (devs["WINBOX"], 5.0)], SCHED)
    assert (d.name, reason) == ("MACBOX", "auto")  # primary load unknown -> don't move


def _named(devices):
    return [device.name for device in devices]


def test_a_device_for_declared_runs_only_is_offered_to_no_other_run():
    # Nothing checks an undeclared run's memory against a shared-memory device, so it
    # must not land there; a declared one waits until the device has room for it.
    devices = {"WINBOX": _dev("WINBOX"),
               "SHARED": _dev("SHARED", automatic_placement="declared")}
    order = {"primary": "SHARED", "fallback": ["WINBOX"]}
    assert _named(order_devices(devices, "auto", scheduler_cfg=order)) == ["WINBOX"]
    assert _named(order_devices(devices, "auto", scheduler_cfg=order, declared=True)) == [
        "SHARED", "WINBOX"]


def test_this_controller_takes_private_tree_runs_like_any_other_device(monkeypatch):
    # Kept back as a last resort it sat idle while others queued; its reserve, which
    # admission enforces, is what keeps it usable. Any other transfer mode shares the
    # project tree with the run, so there it stays out.
    monkeypatch.setattr("remrun.scheduler.socket.gethostname", lambda: "macbox.local")
    devices = {"MACBOX": _dev("MACBOX"), "WINBOX": _dev("WINBOX")}

    def order(**flags):
        return order_devices(devices, "auto", scheduler_cfg=SCHED, **flags)

    assert _named(order()) == _named(order(declared=True)) == ["WINBOX"]
    assert _named(order(private_tree=True)) == ["WINBOX"]
    both = order(declared=True, private_tree=True)
    assert _named(both) == ["MACBOX", "WINBOX"]
    devices["MACBOX"] = _dev("MACBOX", automatic_placement=False)
    assert _named(order(declared=True, private_tree=True)) == ["WINBOX"]  # the opt-out
    devices["MACBOX"] = _dev("MACBOX")
    assert _named(rank_by_speed(both, {"MACBOX": 900.0, "WINBOX": 100.0})) == [
        "WINBOX", "MACBOX"]
    assert _named(rank_by_speed(both, {"MACBOX": 100.0, "WINBOX": 900.0})) == [
        "MACBOX", "WINBOX"]


def test_measured_devices_rank_by_time_and_unmeasured_ones_keep_their_place():
    # One run on one device must not put it ahead of a preferred device never tried yet:
    # that one would then only ever run when the first is full, and never be measured.
    devices = [_dev(name) for name in ("NEW-A", "SLOW", "NEW-B", "FAST")]
    assert _named(rank_by_speed(devices, {"SLOW": 900.0, "FAST": 300.0})) == [
        "NEW-A", "FAST", "NEW-B", "SLOW"]
    assert _named(rank_by_speed(devices, {})) == ["NEW-A", "SLOW", "NEW-B", "FAST"]


def test_a_new_command_is_placed_by_how_devices_compared_on_the_projects_others():
    rows = {"FAST": 100.0, "SLOW": 300.0}
    profiles = {"proj": {
        "a": {name: {"trip_s": value} for name, value in rows.items()},
        "b": {name: {"exec_s": value * 10, "trip_s": None} for name, value in rows.items()},
        "local-only": {"LOCAL": {"trip_s": 1.0}},
        "seen-on-slow": {"SLOW": {"trip_s": 60.0}, "LOCAL": {"trip_s": 1.0}},
    }}
    unseen = estimate_trips(profiles, "proj", "never-run")
    assert set(unseen.seconds) == {"FAST", "SLOW"}
    assert unseen.seconds["FAST"] < unseen.seconds["SLOW"]
    assert not unseen.measured  # a comparison only: nothing may present it as seconds
    # Measured somewhere: that time stands, and scales the others into seconds.
    seen = estimate_trips(profiles, "proj", "seen-on-slow")
    assert seen.measured
    assert seen.seconds["SLOW"] == 60.0 and seen.seconds["FAST"] == pytest.approx(20.0)
    assert estimate_trips(profiles, "proj", "a").seconds == pytest.approx(rows)
    assert estimate_trips({}, "proj", "a").seconds == {}


def test_a_declared_run_reaches_devices_the_configured_order_leaves_out():
    # Admission decides whether each has room; one missing from a list is not unusable.
    devices = {"WINBOX": _dev("WINBOX"), "UNLISTED": _dev("UNLISTED"),
               "SHARED": _dev("SHARED", automatic_placement="declared"),
               "OFF": _dev("OFF", automatic_placement=False),
               "SIM": _dev("SIM", kind="local-sim", os="posix")}
    order = {"primary": "WINBOX", "fallback": []}
    assert _named(order_devices(devices, "auto", scheduler_cfg=order)) == ["WINBOX"]
    assert _named(order_devices(devices, "auto", scheduler_cfg=order, declared=True)) == [
        "WINBOX", "UNLISTED", "SHARED"]
