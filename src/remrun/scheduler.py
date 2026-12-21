from __future__ import annotations

import ipaddress
import re
import socket
from typing import Any

from .models import Device


class SchedulingError(RuntimeError):
    pass


def _is_loopback_alias(value: str) -> bool:
    candidate = str(value).strip().casefold().rstrip(".")
    if candidate.startswith("[") and candidate.endswith("]"):
        candidate = candidate[1:-1]
    if candidate in {"localhost", "localhost.localdomain"}:
        return True
    try:
        address = ipaddress.ip_address(candidate.split("%", 1)[0])
        return address.is_loopback or address.is_unspecified
    except ValueError:
        return False


def is_self(device: Device, hostname: str | None = None) -> bool:
    """Is this device the machine we are running on?

    Matched on the device NAME against the controller's short hostname, the same way
    `config._offload_entry` already resolves a per-host `[offload]` entry — config keys
    are device names, and a device's hostname is expected to match its name.
    Address aliases are also checked, since a box is often reachable by a name that
    differs in case from its configured device key. Any loopback/unspecified-local alias
    is necessarily the controller for automatic routing, whatever the controller hostname.
    """
    addresses = device.all_addresses()
    if _is_loopback_alias(device.name) or any(_is_loopback_alias(a) for a in addresses):
        return True

    host = (hostname or socket.gethostname() or "").split(".")[0].casefold()
    if not host:
        return False
    if device.name.casefold() == host:
        return True
    return any(str(a).split(".")[0].casefold() == host for a in addresses)


def _placement_order(project_config: dict[str, Any] | None, command: list[str]) -> list[str]:
    """Static device preference order from optional project [placement] hints.

    Command-match rules win first, then the configured primary, then fallbacks.
    Returns device names in preference order (may be empty when no hints exist).
    """
    placement = (project_config or {}).get("placement", {})
    if not placement:
        return []

    order: list[str] = []
    joined = " ".join(command)
    for rule in placement.get("rules", []):
        pattern = rule.get("match_command")
        prefer = rule.get("prefer")
        if not pattern or not prefer:
            continue
        try:
            if re.search(pattern, joined):
                order.append(prefer)
        except re.error:
            continue

    primary = placement.get("primary")
    if primary:
        order.append(primary)
    order.extend(placement.get("fallback", []))

    # De-duplicate while preserving order.
    seen: set[str] = set()
    deduped: list[str] = []
    for name in order:
        if name not in seen:
            deduped.append(name)
            seen.add(name)
    return deduped


def order_devices(
    devices: dict[str, Device],
    target: str | None,
    *,
    project_config: dict[str, Any] | None = None,
    command: list[str] | None = None,
    scheduler_cfg: dict[str, Any] | None = None,
    declared: bool = False,
    private_tree: bool = False,
) -> list[Device]:
    """Static preference-ordered list of candidate devices.

    Explicit targets resolve to a single-element list when enabled or explicitly
    opted into ordinary runs. For ``auto`` the order is project [placement] hints,
    then the configured ``[scheduler]`` primary and fallback, then any remaining
    enabled non-controller devices as a last resort.
    Reachability and load are evaluated later by the caller, walking this order.

    A ``declared`` run also reaches devices whose ``automatic_placement`` is
    ``"declared"``. When it works in a ``private_tree`` too, this controller joins as the
    last candidate: admission keeps its reserve free, and no project tree is shared.
    """
    if target and target != "auto":
        device = devices.get(target)
        if not device or (
            not device.enabled
            and getattr(device, "allow_explicit_run", False) is not True
        ):
            raise SchedulingError(f"Unknown or disabled target device: {target}")
        return [device]

    # Automatic placement is deliberately narrower than explicit ordinary runs:
    # an explicit-only device must never become an auto candidate.
    enabled = {
        name: d for name, d in devices.items()
        if d.enabled and (d.automatic_placement is True
                          or declared and d.automatic_placement == "declared")
    }

    sched = scheduler_cfg or {}
    order: list[str] = list(_placement_order(project_config, command or []))
    primary = sched.get("primary")
    if primary:
        order.append(primary)
    order.extend(sched.get("fallback", []))
    if declared:
        # Admission decides whether each has room, so none needs to be vouched for here.
        order.extend(name for name, d in enabled.items() if d.kind != "local-sim")
    # Generic fallback if config is empty and no placement matched: preserve the
    # user's device order from devices.toml.
    if not any(name in enabled for name in order):
        order.extend(enabled.keys())

    result: list[Device] = []
    seen: set[str] = set()
    for name in order:
        if name in enabled and name not in seen:
            result.append(enabled[name])
            seen.add(name)
    if not result:
        # Last resort before the controller-safety gate: any enabled device.
        result = list(enabled.values())
    if not result:
        raise SchedulingError("No enabled devices configured")

    # Never auto-route through loopback SSH. Proving that this would be a no-op requires
    # the detected local project root and the project ID used to resolve device.project_root;
    # this scheduler has neither. The two roots come from separate configuration surfaces,
    # so a hostname match alone cannot establish that reconcile would operate on one tree.
    # An explicit target returned above remains allowed because naming it is deliberate.
    # A private tree has no such overlap: the run never touches the shared project tree.
    here = [device for device in result if is_self(device) and device.kind != "local-sim"]
    result = [device for device in result if not is_self(device)]
    if declared and private_tree:
        result += here

    if not result:
        raise SchedulingError("No safe auto-routing candidates configured")
    return result


def rank_by_speed(devices: list[Device], estimates: dict[str, float]) -> list[Device]:
    """``devices`` with the estimated ones sorted fastest first among the places they hold.

    A device with no estimate keeps its own place, so the configured order decides when it
    is first tried and one measured device never hides the rest. This controller, wherever
    it is listed, stays last.
    """
    others = [device for device in devices if not is_self(device)]
    fastest = iter(sorted((device for device in others if device.name in estimates),
                          key=lambda device: estimates[device.name]))
    ranked = [next(fastest) if device.name in estimates else device for device in others]
    return ranked + [device for device in devices if is_self(device)]


def choose_device(
    devices: dict[str, Device],
    target: str | None,
    *,
    project_config: dict[str, Any] | None = None,
    command: list[str] | None = None,
    scheduler_cfg: dict[str, Any] | None = None,
) -> Device:
    """Back-compat: the single most-preferred device (first of ``order_devices``)."""
    return order_devices(
        devices, target, project_config=project_config, command=command,
        scheduler_cfg=scheduler_cfg,
    )[0]


def pick_by_load(
    ranked: list[tuple[Device, float | None]],
    scheduler_cfg: dict[str, Any] | None = None,
) -> tuple[Device, str]:
    """Choose among already-reachable candidates (in preference order).

    ``ranked`` is ``[(device, cpu_busy_pct_or_None), ...]`` for reachable devices,
    most-preferred first. Returns ``(device, balance_reason)`` where reason is
    ``"auto"`` (kept the preferred device) or ``"auto-loadbalance"`` (moved to a
    much-less-congested device). Pure: callers do the probing and final labeling.
    """
    primary, primary_busy = ranked[0]
    sched = scheduler_cfg or {}
    if not sched.get("load_balance", True):
        return primary, "auto"
    floor = float(sched.get("busy_floor_pct", 40))
    margin = float(sched.get("headroom_margin_cores", 4))
    eff_w = float(sched.get("eff_core_weight", 0.5))

    # Don't move off a primary that isn't busy (or whose load is unknown).
    if primary_busy is None or primary_busy < floor:
        return primary, "auto"

    def spare(device: Device, busy: float | None) -> float | None:
        """Free perf-core-equivalents: capacity * idle-fraction.

        Weighs perf vs efficiency cores (capacity) against live CPU usage. With no
        core spec, capacity falls back to 1 so comparison degrades to idle-fraction
        (and the core-count margin won't trigger a move — conservative).
        """
        if busy is None:
            return None
        cap = device.cpu_capacity(eff_w) or 1.0
        return cap * (1.0 - min(max(busy, 0.0), 100.0) / 100.0)

    primary_spare = spare(primary, primary_busy)
    best_device, best_spare = primary, primary_spare
    for device, busy in ranked:
        s = spare(device, busy)
        if s is not None and (best_spare is None or s > best_spare):
            best_device, best_spare = device, s
    if (best_device is not primary and primary_spare is not None
            and best_spare is not None
            and (best_spare - primary_spare) >= margin):
        return best_device, "auto-loadbalance"
    return primary, "auto"
