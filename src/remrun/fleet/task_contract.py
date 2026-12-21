"""Strict declarative fleet-task contracts and content-addressed resolution.

Configured workflow names live only in ``devices.toml``.  Core owns this small,
closed vocabulary of protocol primitives and rejects absence, unknown fields and
incoherent combinations before a job can be prepared.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
from pathlib import Path
from typing import Any, Iterable, Mapping


class TaskContractError(ValueError):
    """A configured task cannot be interpreted without guessing."""


_NAME_RE = re.compile(r"^[a-z][a-z0-9._-]{0,63}$")
_OPTION_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_EXTENSION_RE = re.compile(r"\.[a-z0-9]+")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/-]*$")
_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_RESERVED_OPTIONS = {"argv", "spec_id", "prepared_id", "work_id"}
_PLACEHOLDERS = {"{stage}", "{manifest}", "{output_root}"}
_MAX_MEASURE_TIMEOUT_S = 300.0
_TASK_ROUTES_SCHEMA = "remrun.fleet.task-routes"
_INPUT_MODES = {"none", "text", "files", "text-or-files"}
_ROUTE_STATUSES = {"eligible", "ineligible"}
_ROUTE_REASONS = {
    "configured", "explicit_only", "disabled", "missing_adapter",
    "missing_capabilities", "device_unconfigured", "malformed",
}
_TASK_ROUTES_VERSION = 3


def canonical_json(value: Any) -> str:
    """Canonical JSON used by every durable identity in the fleet protocol."""
    _reject_unrepresentable(value, "document")
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False)


def sha256_id(value: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def verify_id(value: str, field: str = "digest") -> str:
    if not isinstance(value, str) or _DIGEST_RE.fullmatch(value) is None:
        raise TaskContractError(f"{field} must be sha256:<64 lowercase hex>")
    return value


def _reject_unrepresentable(value: Any, field: str) -> None:
    if isinstance(value, str):
        if "\x00" in value:
            raise TaskContractError(f"{field} contains NUL")
        try:
            value.encode("utf-8", errors="strict")
        except UnicodeError as exc:
            raise TaskContractError(f"{field} contains invalid Unicode") from exc
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise TaskContractError(f"{field} must be finite")
    elif isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TaskContractError(f"{field} keys must be strings")
            _reject_unrepresentable(key, f"{field} key")
            _reject_unrepresentable(item, f"{field}.{key}")
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            _reject_unrepresentable(item, f"{field}[{index}]")
    elif value is not None and not isinstance(value, (bool, int)):
        raise TaskContractError(f"{field} has unsupported value type {type(value).__name__}")


def _table(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise TaskContractError(f"{field} must be a table")
    return dict(value)


def _closed(table: Mapping[str, Any], allowed: Iterable[str], field: str) -> None:
    unknown = sorted(set(table) - set(allowed))
    if unknown:
        raise TaskContractError(f"{field} contains unknown field(s): {', '.join(unknown)}")


def _required(table: Mapping[str, Any], names: Iterable[str], field: str) -> None:
    missing = sorted(set(names) - set(table))
    if missing:
        raise TaskContractError(f"{field} missing required field(s): {', '.join(missing)}")


def _enum(value: Any, choices: set[str], field: str) -> str:
    if not isinstance(value, str) or value not in choices:
        raise TaskContractError(f"{field} must be one of {sorted(choices)}")
    return value


def _bool(value: Any, field: str) -> bool:
    if type(value) is not bool:
        raise TaskContractError(f"{field} must be boolean")
    return value


def _number(value: Any, field: str, *, minimum: float | None = None,
            maximum: float | None = None) -> float:
    if type(value) not in (int, float) or not math.isfinite(float(value)):
        raise TaskContractError(f"{field} must be a finite number")
    result = float(value)
    if minimum is not None and result < minimum:
        raise TaskContractError(f"{field} must be >= {minimum}")
    if maximum is not None and result > maximum:
        raise TaskContractError(f"{field} must be <= {maximum}")
    return result


def _token(value: Any, field: str) -> str:
    if not isinstance(value, str) or _TOKEN_RE.fullmatch(value) is None:
        raise TaskContractError(f"{field} must be a non-empty protocol token")
    return value


def _tokens(value: Any, field: str, *, nonempty: bool = False) -> list[str]:
    if not isinstance(value, list):
        raise TaskContractError(f"{field} must be a list")
    out = sorted({_token(item, f"{field} item") for item in value})
    if nonempty and not out:
        raise TaskContractError(f"{field} must not be empty")
    return out


def _argv(value: Any, field: str) -> list[str]:
    if not isinstance(value, list) or not value:
        raise TaskContractError(f"{field} must be a non-empty argv array")
    if any(not isinstance(token, str) or "\x00" in token for token in value):
        raise TaskContractError(f"{field} must contain only strings without NUL")
    if not value[0]:
        raise TaskContractError(f"{field}[0] must name an executable")
    return list(value)


def _extensions(value: Any, field: str) -> list[str]:
    """The accepted-input suffix grammar, shared by task resolution and route projection:
    ``["*"]`` alone, or suffixes of a dot and lowercase ASCII letters and digits."""
    if not isinstance(value, list) or not value:
        raise TaskContractError(f"{field} must be a non-empty list")
    for ext in value:
        if not isinstance(ext, str) or (ext != "*" and _EXTENSION_RE.fullmatch(ext) is None):
            raise TaskContractError(
                f"{field} entries must be '*' or lowercase suffixes: '.' then ASCII "
                "letters a-z and digits only")
    if "*" in value and set(value) != {"*"}:
        raise TaskContractError(f"{field} '*' accepts every file and must stand alone")
    return sorted(set(value))


def _closed_strings(values: Any, field: str) -> None:
    """Closed string values are non-empty strings, in task resolution and route projection."""
    if not isinstance(values, list) or any(not isinstance(v, str) or not v for v in values):
        raise TaskContractError(f"{field} must be non-empty strings")


def _validate_input(raw: Any) -> dict[str, Any]:
    table = _table(raw, "input")
    _closed(table, {"mode", "extensions", "split", "file_identity"}, "input")
    _required(table, {"mode", "split"}, "input")
    mode = _enum(table["mode"], {"none", "text", "files", "text-or-files"}, "input.mode")
    split = _enum(table["split"], {"never", "per-item"}, "input.split")
    file_capable = mode in {"files", "text-or-files"}
    if split == "per-item" and not file_capable:
        raise TaskContractError("input.split=per-item requires file-capable input")
    out: dict[str, Any] = {"mode": mode, "split": split}
    if file_capable:
        _required(table, {"extensions", "file_identity"}, "input")
        out["extensions"] = _extensions(table["extensions"], "input.extensions")
        out["file_identity"] = _enum(
            table["file_identity"], {"metadata", "sha256"}, "input.file_identity")
    elif "extensions" in table or "file_identity" in table:
        raise TaskContractError("input extensions/file_identity are forbidden for non-file input")
    return out


def _validate_prepare(raw: Any) -> dict[str, Any]:
    table = _table(raw, "prepare")
    _closed(table, {"mode"}, "prepare")
    _required(table, {"mode"}, "prepare")
    return {"mode": _enum(table["mode"], {"none"}, "prepare.mode")}


def _validate_routing(raw: Any, options: Mapping[str, Any]) -> dict[str, Any]:
    table = _table(raw, "routing")
    allowed = {"requirements", "requirements_by_option"}
    _closed(table, allowed, "routing")
    _required(table, allowed, "routing")
    fixed = _tokens(table["requirements"], "routing.requirements")
    mappings = _table(table["requirements_by_option"], "routing.requirements_by_option")
    out: dict[str, dict[str, list[str]]] = {}
    for option_name, raw_map in mappings.items():
        option = options.get(option_name)
        if option is None:
            raise TaskContractError(
                f"routing requirements name undeclared option {option_name!r}")
        if option["type"] != "string" or "values" not in option:
            raise TaskContractError(
                f"routing option {option_name!r} must be a string with closed values")
        if not option["required"] and "default" not in option:
            raise TaskContractError(
                f"routing option {option_name!r} must be required or have a default")
        value_map = _table(raw_map, f"routing.requirements_by_option.{option_name}")
        permitted = set(option["values"])
        if set(value_map) != permitted:
            missing = sorted(permitted - set(value_map))
            extra = sorted(set(value_map) - permitted)
            detail = []
            if missing:
                detail.append("missing " + ", ".join(missing))
            if extra:
                detail.append("unknown " + ", ".join(extra))
            raise TaskContractError(
                f"routing option {option_name!r} mapping is not exhaustive: {'; '.join(detail)}")
        out[option_name] = {
            value: _tokens(value_map[value],
                           f"routing.requirements_by_option.{option_name}.{value}")
            for value in sorted(value_map)
        }
    return {"requirements": fixed, "requirements_by_option": out}


def _validate_options(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    table = _table(raw, "options")
    out: dict[str, Any] = {}
    for name, value in table.items():
        if _OPTION_RE.fullmatch(name) is None or name.startswith("_") or name in _RESERVED_OPTIONS:
            raise TaskContractError(f"invalid or reserved option name {name!r}")
        spec = _table(value, f"options.{name}")
        _closed(spec, {"type", "required", "default", "values"}, f"options.{name}")
        _required(spec, {"type", "required"}, f"options.{name}")
        kind = _enum(spec["type"], {"string", "integer", "number", "boolean"},
                     f"options.{name}.type")
        required = _bool(spec["required"], f"options.{name}.required")

        def typed(item: Any, field: str) -> Any:
            valid = ((kind == "string" and isinstance(item, str)) or
                     (kind == "integer" and type(item) is int) or
                     (kind == "number" and type(item) in (int, float) and
                      math.isfinite(float(item))) or
                     (kind == "boolean" and type(item) is bool))
            if not valid:
                raise TaskContractError(f"{field} must match declared type {kind}")
            return item

        row: dict[str, Any] = {"type": kind, "required": required}
        if "default" in spec:
            if required:
                raise TaskContractError(f"options.{name}.default forbidden when required=true")
            row["default"] = typed(spec["default"], f"options.{name}.default")
        if "values" in spec:
            if not isinstance(spec["values"], list) or not spec["values"]:
                raise TaskContractError(f"options.{name}.values must be a non-empty list")
            row["values"] = [typed(item, f"options.{name}.values") for item in spec["values"]]
            if kind == "string":
                _closed_strings(row["values"], f"options.{name}.values")
            if "default" in row and row["default"] not in row["values"]:
                raise TaskContractError(f"options.{name}.default is outside its values")
        out[name] = row
    return out


def _validate_cost(raw: Any, input_spec: Mapping[str, Any],
                   options: Mapping[str, Any]) -> dict[str, Any]:
    table = _table(raw, "cost")
    allowed = {
        "measure", "unit", "divisor", "bucket_options", "verify_relative_tolerance",
        "command",
    }
    _closed(table, allowed, "cost")
    _required(table, {"measure", "bucket_options"}, "cost")
    measure = _enum(table["measure"],
                    {"none", "input-bytes", "text-codepoints", "item-count",
                     "external-scalar-v1"},
                    "cost.measure")
    bucket = table["bucket_options"]
    if not isinstance(bucket, list) or any(not isinstance(name, str) for name in bucket):
        raise TaskContractError("cost.bucket_options must be an option-name list")
    bucket = sorted(set(bucket))
    unknown = sorted(set(bucket) - set(options))
    if unknown:
        raise TaskContractError(f"cost.bucket_options names undeclared option(s): {', '.join(unknown)}")
    mode = input_spec["mode"]
    if mode == "text-or-files" and measure != "none":
        raise TaskContractError(
            "text-or-files requires cost.measure=none; declare separate tasks for exact "
            "text and file cost units"
        )
    if measure == "input-bytes" and mode not in {"files", "text-or-files"}:
        raise TaskContractError("input-bytes requires file-capable input")
    if measure == "text-codepoints" and mode not in {"text", "text-or-files"}:
        raise TaskContractError("text-codepoints requires text-capable input")
    if measure == "item-count" and mode not in {"files", "text-or-files"}:
        raise TaskContractError("item-count requires file-capable input")
    if measure == "external-scalar-v1" and mode != "files":
        raise TaskContractError("external-scalar-v1 requires input.mode=files")
    out: dict[str, Any] = {"measure": measure, "bucket_options": bucket}
    if measure == "none":
        if set(table) & {"unit", "divisor", "verify_relative_tolerance", "command"}:
            raise TaskContractError("cost unit/divisor/verification/command forbidden when measure=none")
    elif measure == "external-scalar-v1":
        _required(table, {"unit", "command"}, "cost")
        if "divisor" in table:
            raise TaskContractError("cost.divisor is forbidden for external-scalar-v1")
        out["unit"] = _token(table["unit"], "cost.unit")
        out["verify_relative_tolerance"] = _number(
            table.get("verify_relative_tolerance", 0.0),
            "cost.verify_relative_tolerance", minimum=0.0, maximum=0.01,
        )
        command = _table(table["command"], "cost.command")
        _closed(command, {"argv", "timeout_s", "identity_paths"}, "cost.command")
        _required(command, {"argv", "timeout_s", "identity_paths"}, "cost.command")
        argv = _argv(command["argv"], "cost.command.argv")
        executable = Path(argv[0]).expanduser()
        if not executable.is_absolute():
            raise TaskContractError("cost.command.argv[0] must be an absolute executable")
        executable = executable.resolve()
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise TaskContractError("cost.command.argv[0] must resolve to an executable file")
        if argv.count("{request}") != 1:
            raise TaskContractError(
                "cost.command.argv requires exactly one whole-token {request} placeholder"
            )
        shell_chars = set("|;&<>`\n\r")
        for token in argv:
            if (token != "{request}" and ("{" in token or "}" in token)):
                raise TaskContractError(
                    "cost.command.argv placeholders must occupy one whole token"
                )
            if any(char in token for char in shell_chars):
                raise TaskContractError("cost.command.argv must not contain shell syntax")
        raw_paths = command["identity_paths"]
        if not isinstance(raw_paths, list) or not raw_paths:
            raise TaskContractError("cost.command.identity_paths must be a non-empty path list")
        identity_paths: list[str] = []
        for index, raw_path in enumerate(raw_paths):
            if not isinstance(raw_path, str) or not raw_path or "\x00" in raw_path:
                raise TaskContractError(
                    f"cost.command.identity_paths[{index}] must be a path string"
                )
            path = Path(raw_path).expanduser()
            if not path.is_absolute() or not path.is_file():
                raise TaskContractError(
                    f"cost.command.identity_paths[{index}] must resolve to an existing file"
                )
            identity_paths.append(str(path.resolve()))
        if len(set(identity_paths)) != len(identity_paths):
            raise TaskContractError("cost.command.identity_paths contains duplicates")
        if str(executable) not in identity_paths:
            raise TaskContractError(
                "cost.command.identity_paths must include the resolved executable"
            )
        out["command"] = {
            "argv": [str(executable), *argv[1:]],
            "timeout_s": _number(
                command["timeout_s"], "cost.command.timeout_s",
                minimum=0.001, maximum=_MAX_MEASURE_TIMEOUT_S,
            ),
            "identity_paths": identity_paths,
        }
    else:
        _required(table, {"unit", "divisor"}, "cost")
        if "command" in table:
            raise TaskContractError("cost.command requires measure=external-scalar-v1")
        out["unit"] = _token(table["unit"], "cost.unit")
        out["divisor"] = _number(table["divisor"], "cost.divisor", minimum=1e-300)
        out["verify_relative_tolerance"] = _number(
            table.get("verify_relative_tolerance", 0.0),
            "cost.verify_relative_tolerance", minimum=0.0, maximum=0.01,
        )
    return out


def _validate_output(raw: Any, input_spec: Mapping[str, Any]) -> dict[str, Any]:
    table = _table(raw, "output")
    allowed = {"reservation", "allow_root_override", "allow_return", "verification",
               "missing_mapping", "no_change", "return_companion", "return_exclude_suffixes",
               "return_source_stem"}
    _closed(table, allowed, "output")
    _required(table, {"reservation", "allow_root_override", "verification"}, "output")
    reservation = _enum(table["reservation"],
                        {"none", "source-stem-v1", "content-work-stem-v1"},
                        "output.reservation")
    verification = _enum(table["verification"], {"none", "mapped-tree-change-v1"},
                         "output.verification")
    out = {"reservation": reservation,
           "allow_root_override": _bool(table["allow_root_override"],
                                        "output.allow_root_override"),
           "verification": verification}
    # Omitted default-false fields stay omitted so an unchanged legacy task keeps
    # its exact content-addressed spec identity across this optional feature addition.
    if "allow_return" in table:
        out["allow_return"] = _bool(table["allow_return"], "output.allow_return")
    if "return_companion" in table:
        out["return_companion"] = _bool(table["return_companion"], "output.return_companion")
    if "return_exclude_suffixes" in table:
        suffixes = table["return_exclude_suffixes"]
        if not isinstance(suffixes, list) or any(
            not isinstance(ext, str) or re.fullmatch(r"\.[a-z0-9]+", ext) is None
            for ext in suffixes
        ) or len(suffixes) != len(set(suffixes)):
            raise TaskContractError("output.return_exclude_suffixes must be unique lowercase suffixes")
        out["return_exclude_suffixes"] = sorted(suffixes)
    if "return_source_stem" in table:
        out["return_source_stem"] = _bool(table["return_source_stem"], "output.return_source_stem")
    if (
        "return_companion" in table
        or "return_exclude_suffixes" in table
        or "return_source_stem" in table
    ) and not out.get("allow_return"):
        raise TaskContractError("output return filtering requires allow_return")
    if reservation != "none" and input_spec["mode"] not in {"files", "text-or-files"}:
        raise TaskContractError("output reservation requires file-capable input")
    if reservation == "content-work-stem-v1" and input_spec.get("file_identity") != "sha256":
        raise TaskContractError("content-work-stem-v1 requires sha256 file identity")
    if verification == "mapped-tree-change-v1":
        _required(table, {"missing_mapping", "no_change"}, "output")
        out["missing_mapping"] = _enum(table["missing_mapping"], {"skip", "final"},
                                               "output.missing_mapping")
        out["no_change"] = _enum(table["no_change"], {"allow", "final"},
                                         "output.no_change")
    elif "missing_mapping" in table or "no_change" in table:
        raise TaskContractError("output mapping policies require mapped verification")
    return out


def _validate_completion(raw: Any, batching: str, output: Mapping[str, Any]) -> dict[str, Any]:
    table = _table(raw, "completion")
    allowed = {"protocol", "evidence", "companion", "allowed_publication",
               "unstructured_memory"}
    _closed(table, allowed, "completion")
    _required(table, allowed, "completion")
    protocol = _enum(table["protocol"], {"exit-code-v1", "item-result-v2"},
                     "completion.protocol")
    evidence = _enum(table["evidence"], {"never", "multi-item", "always"},
                     "completion.evidence")
    companion = _enum(table["companion"], {"forbidden", "optional", "required"},
                      "completion.companion")
    publication = _tokens(table["allowed_publication"],
                          "completion.allowed_publication", nonempty=True)
    if not set(publication) <= {"none", "produced", "reused"}:
        raise TaskContractError("completion.allowed_publication has unknown value")
    memory = _enum(table["unstructured_memory"], {"ignore", "patterns-v1"},
                   "completion.unstructured_memory")
    reservation = output["reservation"]
    if protocol == "exit-code-v1" and not (
        batching == "never" and evidence == "never" and companion == "forbidden" and
        reservation == "none" and publication == ["none"]
    ):
        raise TaskContractError("exit-code-v1 requires the closed raw-result-safe combination")
    if batching == "compatible" and (protocol != "item-result-v2" or
                                      evidence not in {"multi-item", "always"}):
        raise TaskContractError("compatible batching requires item-result-v2 with evidence")
    if reservation == "none" and set(publication) - {"none"}:
        raise TaskContractError("output publication requires a reservation")
    if reservation != "none" and protocol != "item-result-v2":
        raise TaskContractError("output reservation requires item-result-v2")
    if output.get("allow_return", False) and (
        protocol != "item-result-v2" or reservation == "none"
        or not set(publication) & {"produced", "reused"}
    ):
        raise TaskContractError(
            "output return requires item-result-v2 with reserved produced or reused paths"
        )
    if companion == "required" and (reservation == "none" or
                                     not set(publication) & {"produced", "reused"}):
        raise TaskContractError("required companion needs output-bearing publication")
    return {"protocol": protocol, "evidence": evidence, "companion": companion,
            "allowed_publication": publication, "unstructured_memory": memory}


def _validate_adapters(raw: Any, devices: set[str], definition: Mapping[str, Any]) -> dict[str, Any]:
    table = _table(raw, "adapters")
    if not table:
        raise TaskContractError("at least one adapter is required")
    out: dict[str, Any] = {}
    for device, value in table.items():
        if device not in devices:
            raise TaskContractError(f"adapter device {device!r} is not in the device registry")
        spec = _table(value, f"adapters.{device}")
        allowed = {"engine", "argv", "output_root", "pool", "memory_kind",
                   "capability_paths", "provides"}
        _closed(spec, allowed, f"adapters.{device}")
        _required(spec, allowed - {"output_root"}, f"adapters.{device}")
        argv = _argv(spec["argv"], f"adapters.{device}.argv")
        output_root = spec.get("output_root")
        if output_root is not None and (not isinstance(output_root, str) or not output_root or
                                        "\x00" in output_root):
            raise TaskContractError(f"adapters.{device}.output_root must be a target path")
        needs_root = (definition["output"]["reservation"] != "none" or
                      definition["output"]["verification"] != "none" or
                      "{output_root}" in argv)
        if needs_root and output_root is None:
            raise TaskContractError(f"adapters.{device}.output_root is required")
        pool = spec["pool"]
        if pool is not False:
            pool = _token(pool, f"adapters.{device}.pool")
        paths = spec["capability_paths"]
        if not isinstance(paths, list) or any(not isinstance(path, str) or not path or "\x00" in path
                                              for path in paths):
            raise TaskContractError(f"adapters.{device}.capability_paths must be a path list")
        for token in argv:
            if "{" not in token and "}" not in token:
                continue
            valid = token in _PLACEHOLDERS or (
                token.startswith("{opt:") and token.endswith("}") and
                token[5:-1] in definition["options"]
            )
            if not valid:
                raise TaskContractError(
                    f"adapters.{device}.argv placeholder must occupy one whole token and be available")
        out[device] = {
            "engine": _token(spec["engine"], f"adapters.{device}.engine"),
            "argv": argv,
            "output_root": output_root,
            "pool": pool,
            "memory_kind": _enum(spec["memory_kind"], {"none", "cpu", "gpu"},
                                 f"adapters.{device}.memory_kind"),
            "capability_paths": list(paths),
            "provides": _tokens(spec["provides"], f"adapters.{device}.provides"),
        }
    return out


def validate_task_definition(name: str, raw: Any, devices: Iterable[str]) -> dict[str, Any]:
    """Validate and canonicalize one exact ``TaskDefinitionV1`` table."""
    if not isinstance(name, str) or _NAME_RE.fullmatch(name) is None:
        raise TaskContractError(f"invalid task name {name!r}")
    table = _table(raw, f"fleet.tasks.{name}")
    allowed = {"input", "prepare", "routing", "execution", "cost", "output",
               "completion", "options", "adapters"}
    _closed(table, allowed, f"fleet.tasks.{name}")
    _required(table, allowed - {"options"}, f"fleet.tasks.{name}")
    input_spec = _validate_input(table["input"])
    prepare = _validate_prepare(table["prepare"])
    execution = _table(table["execution"], "execution")
    _closed(execution, {"batching", "replay"}, "execution")
    _required(execution, {"batching", "replay"}, "execution")
    batching = _enum(execution["batching"], {"never", "compatible"},
                     "execution.batching")
    replay = _enum(execution["replay"], {"at-most-once-v1", "idempotent-v1"},
                   "execution.replay")
    options = _validate_options(table.get("options"))
    routing = _validate_routing(table["routing"], options)
    cost = _validate_cost(table["cost"], input_spec, options)
    output = _validate_output(table["output"], input_spec)
    completion = _validate_completion(table["completion"], batching, output)
    definition: dict[str, Any] = {
        "schema": 1,
        "input": input_spec,
        "prepare": prepare,
        "routing": routing,
        "execution": {"batching": batching, "replay": replay},
        "cost": cost,
        "output": output,
        "completion": completion,
        "options": options,
    }
    definition["adapters"] = _validate_adapters(table["adapters"], set(devices), definition)
    _reject_unrepresentable(definition, f"fleet.tasks.{name}")
    return definition


def resolve_task_spec(name: str, raw: Any, *, devices: Iterable[str], repo_root: Path) -> dict[str, Any]:
    """Return one immutable, configuration-owned ``ResolvedTaskSpecV1`` blob."""
    definition = validate_task_definition(name, raw, devices)
    adapters: dict[str, Any] = {}
    for device, adapter in definition["adapters"].items():
        adapters[device] = {"adapter_id": sha256_id(adapter), **adapter}
    blob: dict[str, Any] = {"schema": 1, "task_name": name, "definition": definition,
                            "adapters": adapters}
    blob["spec_id"] = sha256_id(blob)
    validate_resolved_task_spec(blob)
    return blob


def validate_resolved_task_spec(spec: Any) -> None:
    """Validate the closed resolved shape, not only its self-consistent hash."""
    if not isinstance(spec, dict) or set(spec) != {
            "schema", "task_name", "definition", "adapters", "spec_id"}:
        raise TaskContractError("resolved task spec has unknown or missing fields")
    if spec["schema"] != 1 or not isinstance(spec["task_name"], str) \
            or _NAME_RE.fullmatch(spec["task_name"]) is None:
        raise TaskContractError("resolved task spec schema or name is invalid")
    verify_id(spec["spec_id"], "resolved spec_id")
    if sha256_id({key: value for key, value in spec.items() if key != "spec_id"}) != spec["spec_id"]:
        raise TaskContractError("resolved spec_id does not match canonical spec bytes")
    definition = spec["definition"]
    if not isinstance(definition, dict) or set(definition) != {
            "schema", "input", "prepare", "routing", "execution", "cost", "output",
            "completion", "options", "adapters"} or definition.get("schema") != 1:
        raise TaskContractError("resolved task definition shape is invalid")
    if definition["prepare"] != {"mode": "none"}:
        raise TaskContractError("resolved task definition must use prepare.mode=none")
    adapters = spec["adapters"]
    if not isinstance(adapters, dict) or set(adapters) != set(definition["adapters"]):
        raise TaskContractError("resolved adapter roster disagrees with the definition")
    for device, adapter in adapters.items():
        if not isinstance(adapter, dict) or "adapter_id" not in adapter:
            raise TaskContractError(f"resolved adapter {device!r} is malformed")
        verify_id(adapter["adapter_id"], f"resolved adapter {device} adapter_id")
        descriptor = {key: value for key, value in adapter.items() if key != "adapter_id"}
        if sha256_id(descriptor) != adapter["adapter_id"] \
                or descriptor != definition["adapters"][device]:
            raise TaskContractError(f"resolved adapter {device!r} identity disagrees")
    _reject_unrepresentable(spec, "resolved task spec")


def resolve_tasks(config: Any) -> dict[str, dict[str, Any]]:
    raw_tasks = getattr(config, "fleet_tasks", None) or {}
    if not isinstance(raw_tasks, dict):
        raise TaskContractError("devices.toml [fleet.tasks] must be a table")
    return {
        name: resolve_task_spec(name, raw, devices=config.devices, repo_root=config.repo_root)
        for name, raw in raw_tasks.items()
    }


def _definition_table(spec: Any) -> dict[str, Any] | None:
    if not isinstance(spec, dict):
        return None
    definition = spec.get("definition")
    return definition if isinstance(definition, dict) else None


def _adapter_provides(spec: Any, device: str) -> frozenset[str] | None:
    """Return adapter provides, or None when the device has no adapter."""
    if not isinstance(spec, dict):
        return None
    adapters = spec.get("adapters")
    if not isinstance(adapters, dict) or device not in adapters:
        return None
    adapter = adapters[device]
    if not isinstance(adapter, dict):
        return None
    provides = adapter.get("provides", [])
    if not isinstance(provides, list) or any(not isinstance(item, str) for item in provides):
        return None
    return frozenset(provides)


def _fixed_requirements(spec: Any) -> frozenset[str] | None:
    definition = _definition_table(spec)
    if definition is None:
        return None
    routing = definition.get("routing")
    if not isinstance(routing, dict):
        return None
    requirements = routing.get("requirements", [])
    if not isinstance(requirements, list) \
            or any(not isinstance(item, str) for item in requirements):
        return None
    return frozenset(requirements)


def _option_value_requirements(spec: Any, option_name: str, value: str) -> frozenset[str]:
    definition = _definition_table(spec)
    if definition is None:
        return frozenset()
    routing = definition.get("routing")
    if not isinstance(routing, dict):
        return frozenset()
    by_option = routing.get("requirements_by_option") or {}
    if not isinstance(by_option, dict):
        return frozenset()
    value_map = by_option.get(option_name) or {}
    if not isinstance(value_map, dict):
        return frozenset()
    needed = value_map.get(value, [])
    if not isinstance(needed, list) or any(not isinstance(item, str) for item in needed):
        return frozenset()
    return frozenset(needed)


def closed_string_option_names(spec: Any) -> list[str]:
    """Option ids that declare a closed string domain, in definition order."""
    definition = _definition_table(spec)
    if definition is None:
        return []
    options = definition.get("options")
    if not isinstance(options, dict):
        return []
    names: list[str] = []
    for name, option in options.items():
        if not isinstance(option, dict):
            continue
        if option.get("type") != "string":
            continue
        values = option.get("values")
        if isinstance(values, list) and values:
            names.append(name)
    return names


def accepted_closed_option_values(spec: Any, device: str) -> dict[str, list[str]]:
    """Project accepted closed-string values for one task/device route.

    ``accepted(D, T, O) = legal_values(T, O)`` filtered by
    ``fixed_requirements(T) ∪ option_requirements(T, O, value) ⊆ adapter_provides``.
    Open text, numeric, and flag options are omitted. Values stay in declaration
    order and are unique. An absent adapter yields an empty list per closed option.
    """
    definition = _definition_table(spec)
    provides = _adapter_provides(spec, device)
    fixed = _fixed_requirements(spec)
    out: dict[str, list[str]] = {}
    if definition is None or fixed is None:
        return out
    options = definition.get("options")
    if not isinstance(options, dict):
        return out
    for name in closed_string_option_names(spec):
        option = options[name]
        legal = option["values"]
        if provides is None:
            out[name] = []
            continue
        accepted: list[str] = []
        seen: set[str] = set()
        for value in legal:
            if not isinstance(value, str) or value in seen:
                continue
            needed = fixed | _option_value_requirements(spec, name, value)
            if needed <= provides:
                accepted.append(value)
                seen.add(value)
        out[name] = accepted
    return out


def _capability_routed_options_supported(spec: Any, device: str) -> bool:
    """False when a capability-routed closed option has no accepted value."""
    definition = _definition_table(spec)
    if definition is None:
        return False
    routing = definition.get("routing")
    if not isinstance(routing, dict):
        return False
    by_option = routing.get("requirements_by_option") or {}
    if not isinstance(by_option, dict) or not by_option:
        return True
    accepted = accepted_closed_option_values(spec, device)
    for name in by_option:
        if name not in accepted:
            continue
        if not accepted[name]:
            return False
    return True


def resolved_route_eligibility(
    spec: Any,
    device: str,
    *,
    device_exists: bool = True,
    device_enabled: bool | None = None,
    device_automatic: bool = True,
    allow_explicit_only: bool = False,
    requires_adapter: bool = True,
) -> tuple[str, str]:
    """Return the closed, static eligibility of one resolved task/device route.

    This is deliberately limited to facts available without a device probe.  The
    planner layers live reachability, qualification, pool, and resource checks on
    top of this predicate.  All execution paths use this same static boundary so a
    disabled or unconfigured route cannot be selected by a caller that bypasses the
    planner.

    Ordering: device validity and enablement, then adapter existence and declared
    capabilities, and only then automatic-placement exclusion (``explicit_only``).
    Explicit pinning may waive Auto exclusion; it may not waive a missing adapter
    or missing capabilities.
    """
    if not isinstance(device, str) or not device:
        return "ineligible", "malformed"
    if not device_exists:
        return "ineligible", "device_unconfigured"
    if type(device_enabled) is not bool:
        return "ineligible", "malformed"
    if type(device_automatic) is not bool or type(allow_explicit_only) is not bool:
        return "ineligible", "malformed"
    if not device_enabled:
        return "ineligible", "disabled"
    if not requires_adapter:
        if not device_automatic and not allow_explicit_only:
            return "ineligible", "explicit_only"
        return "eligible", "configured"
    if not isinstance(spec, dict):
        return "ineligible", "malformed"
    adapters = spec.get("adapters")
    if not isinstance(adapters, dict):
        return "ineligible", "malformed"
    if device not in adapters:
        return "ineligible", "missing_adapter"
    adapter = adapters[device]
    if not isinstance(adapter, dict):
        return "ineligible", "malformed"
    provides = _adapter_provides(spec, device)
    fixed = _fixed_requirements(spec)
    if provides is None or fixed is None:
        return "ineligible", "malformed"
    if not fixed <= provides:
        return "ineligible", "missing_capabilities"
    if not _capability_routed_options_supported(spec, device):
        return "ineligible", "missing_capabilities"
    if not device_automatic and not allow_explicit_only:
        return "ineligible", "explicit_only"
    # Full resolved specs are validated by ``resolve_tasks`` and by the route
    # projection itself.  Hand-built test carriers and legacy internal callers may
    # omit the content-addressed adapter identity.
    return "eligible", "configured"


def validate_task_routes_document(document: Any) -> None:
    """Validate the closed route projection consumed by submitter UIs."""
    if not isinstance(document, dict) or set(document) != {"schema", "version", "routes"}:
        raise TaskContractError("task-routes document has unknown or missing fields")
    if document["schema"] != _TASK_ROUTES_SCHEMA \
            or type(document["version"]) is not int \
            or document["version"] != _TASK_ROUTES_VERSION:
        raise TaskContractError("task-routes document schema or version is invalid")
    routes = document["routes"]
    if not isinstance(routes, list):
        raise TaskContractError("task-routes routes must be a list")
    seen: set[tuple[str, str]] = set()
    previous: tuple[str, str] | None = None
    # Cross-device equality binds task-wide identity, not per-device accepted values.
    contracts: dict[str, tuple[str, str, tuple[str, ...], tuple[str, ...]]] = {}
    for index, entry in enumerate(routes):
        field = f"task-routes.routes[{index}]"
        expected = {
            "task", "spec_id", "device", "input_mode", "accepted_option_ids",
            "accepted_file_extensions", "accepted_option_values", "eligibility",
        }
        if not isinstance(entry, dict) or set(entry) != expected:
            raise TaskContractError(f"{field} has unknown or missing fields")
        task = entry["task"]
        if not isinstance(task, str) or not task or _NAME_RE.fullmatch(task) is None:
            raise TaskContractError(f"{field}.task must be a non-empty task name")
        device = entry["device"]
        if not isinstance(device, str) or _TOKEN_RE.fullmatch(device) is None:
            raise TaskContractError(f"{field}.device must be a non-empty device name")
        key = (task, device)
        if key in seen:
            raise TaskContractError(f"duplicate task/device route {task!r}/{device!r}")
        if previous is not None and key <= previous:
            raise TaskContractError("task-routes routes must be sorted by task and device")
        previous = key
        seen.add(key)
        verify_id(entry["spec_id"], f"{field}.spec_id")
        input_mode = _enum(entry["input_mode"], _INPUT_MODES, f"{field}.input_mode")
        extensions = entry["accepted_file_extensions"]
        if input_mode in {"files", "text-or-files"}:
            if _extensions(extensions, f"{field}.accepted_file_extensions") != extensions:
                raise TaskContractError(f"{field}.accepted_file_extensions must be sorted and unique")
        elif extensions != []:
            raise TaskContractError(f"{field}.accepted_file_extensions disagrees with input mode")
        option_ids = entry["accepted_option_ids"]
        if not isinstance(option_ids, list) \
                or any(not isinstance(option, str) or _OPTION_RE.fullmatch(option) is None
                       for option in option_ids) \
                or option_ids != sorted(set(option_ids)):
            raise TaskContractError(f"{field}.accepted_option_ids must be sorted and unique")
        values_map = entry["accepted_option_values"]
        if not isinstance(values_map, dict):
            raise TaskContractError(f"{field}.accepted_option_values must be a table")
        previous_value_key: str | None = None
        for option_name, values in values_map.items():
            if not isinstance(option_name, str) or _OPTION_RE.fullmatch(option_name) is None:
                raise TaskContractError(
                    f"{field}.accepted_option_values has an invalid option id"
                )
            if previous_value_key is not None and option_name <= previous_value_key:
                raise TaskContractError(
                    f"{field}.accepted_option_values keys must be sorted"
                )
            previous_value_key = option_name
            if option_name not in option_ids:
                raise TaskContractError(
                    f"{field}.accepted_option_values refers to unknown option "
                    f"{option_name!r}"
                )
            _closed_strings(values, f"{field}.accepted_option_values[{option_name!r}]")
            if len(values) != len(set(values)):
                raise TaskContractError(
                    f"{field}.accepted_option_values[{option_name!r}] must be unique"
                )
        eligibility = entry["eligibility"]
        if not isinstance(eligibility, dict) or set(eligibility) != {"status", "reason"}:
            raise TaskContractError(f"{field}.eligibility has unknown or missing fields")
        _enum(eligibility["status"], _ROUTE_STATUSES, f"{field}.eligibility.status")
        _enum(eligibility["reason"], _ROUTE_REASONS, f"{field}.eligibility.reason")
        if (eligibility["status"] == "eligible") != (
            eligibility["reason"] == "configured"
        ):
            raise TaskContractError(f"{field}.eligibility status and reason disagree")
        contract = (entry["spec_id"], input_mode, tuple(option_ids), tuple(extensions))
        previous_contract = contracts.setdefault(task, contract)
        if previous_contract != contract:
            raise TaskContractError(
                f"task-routes task {task!r} has inconsistent route contracts"
            )


def task_routes_document(specs: Any, devices: Any) -> dict[str, Any]:
    """Project resolved task contracts over the configured device roster.

    This document is intentionally static and no-probe: a route marked eligible
    has a valid adapter on an enabled configured device, while live placement may
    still reject it for reachability, qualification, capacity, or queue state.

    Compatibility: version 3 replaced version 1 with no transition. Each route adds
    ``accepted_file_extensions`` and ``accepted_option_values``, and eligibility may
    report ``missing_capabilities``; ``validate_task_routes_document`` accepts only
    version 3, so a consumer pinned to version 1 must be upgraded with remrun.
    """
    if not isinstance(specs, dict):
        raise TaskContractError("resolved tasks must be a table")
    if not isinstance(devices, dict):
        raise TaskContractError("configured devices must be a table")
    routes: list[dict[str, Any]] = []
    for configured_name, spec in specs.items():
        if not isinstance(configured_name, str) or not configured_name:
            raise TaskContractError("resolved task names must be non-empty strings")
        validate_resolved_task_spec(spec)
        task_name = spec["task_name"]
        if task_name != configured_name:
            raise TaskContractError(
                f"resolved task name {task_name!r} disagrees with configured name "
                f"{configured_name!r}"
            )
        input_spec = spec["definition"].get("input")
        if not isinstance(input_spec, dict) or "mode" not in input_spec:
            raise TaskContractError(f"task {task_name!r} is missing its input definition")
        mode = _enum(input_spec["mode"], _INPUT_MODES, f"task {task_name!r} input.mode")
        options = spec["definition"].get("options")
        if not isinstance(options, dict):
            raise TaskContractError(f"task {task_name!r} options are malformed")
        option_ids = sorted(options)
        for device_name, device_config in devices.items():
            if not isinstance(device_name, str) or not device_name:
                raise TaskContractError("configured device names must be non-empty strings")
            enabled = getattr(device_config, "enabled", None)
            status, reason = resolved_route_eligibility(
                spec, device_name,
                device_exists=device_config is not None,
                device_enabled=enabled,
                device_automatic=getattr(device_config, "automatic_placement", True) is True,
            )
            value_map = accepted_closed_option_values(spec, device_name)
            routes.append({
                "task": task_name,
                "spec_id": spec["spec_id"],
                "device": device_name,
                "input_mode": mode,
                "accepted_file_extensions": sorted(input_spec.get("extensions", [])),
                "accepted_option_ids": option_ids,
                "accepted_option_values": {
                    key: value_map[key] for key in sorted(value_map)
                },
                "eligibility": {"status": status, "reason": reason},
            })
    routes.sort(key=lambda route: (route["task"], route["device"]))
    document: dict[str, Any] = {
        "schema": _TASK_ROUTES_SCHEMA,
        "version": _TASK_ROUTES_VERSION,
        "routes": routes,
    }
    validate_task_routes_document(document)
    return document
