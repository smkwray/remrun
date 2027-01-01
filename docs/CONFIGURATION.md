# Configuration

## Global synced config

Global config lives in:

```text
~/remrun/config/
C:\tools\remrun\config\
```

Seed files:

```text
config/defaults.toml
config/devices.example.toml
config/devices.toml       # private, ignored
```

This config is safe to sync as long as it does not contain secrets. Device addresses such as Tailscale IPs are not secrets, but they describe your private network: keep them in the ignored `config/devices.toml`, not in a published repository.

## Example devices

```toml
[devices.macbox]
role = "controller" # explicit opt-in to local snapshot evidence when identity/OS also match
kind = "ssh-posix"
os = "macos"
address_candidates = ["macbox.local", "macbox"]
project_root = "~/projects"
state_root = "~/.local/state/remrun"
tags = ["macos", "arm64", "primary"]
max_jobs = 2

[devices.winbox]
kind = "ssh-powershell"
os = "windows"
# Windows PowerShell 5.1 is rejected because it cannot preserve arbitrary
# native argv. Use PowerShell 7.3 or newer. Direct PowerShell-language commands
# and top-level .cmd/.bat commands are also rejected: use a native application,
# a .ps1 wrapper that accepts positional data, or an explicit pwsh -Command.
shell = "pwsh"
address_candidates = ["winbox.local", "winbox"]
project_root = "C:\\projects"
state_root = "~\\AppData\\Local\\remrun\\state"
tags = ["windows", "x64", "fallback"]
max_jobs = 2
```

`role = "controller"` does not make a device globally local. It permits local snapshot
substitution only on a process whose OS/backend, device key, and every configured address alias
corroborate that exact local host. Ambiguous, unresolved, or contradictory identity falls back to
the configured transport. Every controller-capable device may carry the marker in synced
configuration; omitting the marker also fails closed to the transport path.

`enabled = false` excludes a device from automatic ordinary placement and all fleet routing.
An optional `allow_explicit_run = true` permits only an explicitly named ordinary `plan`/`run`
target; it does not change fleet route eligibility or read-only resource visibility. The field is
closed boolean and defaults to `false`.

`automatic_placement = false` keeps an enabled device out of automatic fleet placement and
auto-route candidacy while still allowing an explicitly forced fleet task that names that exact
device. It defaults to `true`. Unforced reclaim and auto placement must
not treat such a device as an ordinary candidate.

`automatic_placement = "declared"` offers the device to `--auto` only for runs that declare what
they need (`--cpu`, `--ram-gib`, ...). Those wait until the device's `resource_policy` leaves room
for them; an undeclared run, and every automatic fleet task, treats the device as `false`. Use it
for a machine that must not be handed work of unknown size, such as one whose GPU shares its RAM.

`start_gate` keeps new declared work off a device whose own reading says no, such as a
temperature. The command runs on the device each time admission looks at it, and nothing is
granted there unless it exits 0 and prints a number below `max`:

```toml
[devices.winbox.start_gate]
command = ["pwsh", "-NoProfile", "-File", "C:\\tools\\temperature.ps1"]
pattern = "cpu_c\\s*:\\s*([0-9.]+)"   # a regular expression with one group, the number
max = 85
```

`nice` (0-19, POSIX devices) runs the commands remrun starts there at that scheduling
niceness, whether they come from `run` or `observe`, so the person using the machine keeps
priority.

Agents may later add:

```toml
tailscale_ip = "100.x.y.z"
address_candidates = ["100.x.y.z", "macbox.local"]
```

## Device settings

| Key | Default | Meaning |
|---|---|---|
| `kind` | `ssh-posix` | `ssh-posix` (macOS, Linux), `ssh-powershell` (Windows) or `local-sim` (this machine, for trying remrun without SSH) |
| `os` | | `macos`, `windows`, or another value for Linux and other systems |
| `address_candidates` | | SSH hosts or aliases, tried in order; put the one that authenticates first |
| `tailscale_ip` | | An address tried before the candidates |
| `user`, `ssh_opts` | | SSH user name and extra `ssh` options |
| `project_root` | | Where projects live on the device; a project runs at the same relative path under it |
| `state_root`, `cache_root` | | remrun's own folders on the device (locks, durable runs, work trees, fleet staging) |
| `remote_python` | `python3` | Python interpreter on the device; set `python` on Windows if that is its name |
| `shell`, `login_shell` | `bash`, `true` | POSIX commands run through `bash -lc` so `PATH` matches a login; Windows targets need `shell = "pwsh"` |
| `path`, `[devices.<name>.env]` | | Folders prepended to `PATH`, and environment variables, for every command; useful on Windows, which has no login shell |
| `venv_root` | | Base folder for external per-project virtual environments; required by `[run.bootstrap]` |
| `enabled`, `allow_explicit_run`, `automatic_placement` | `true`, `false`, `true` | Placement switches; see above |
| `start_gate` | | A check that must pass before admission grants anything on the device; see above |
| `nice` | `0` | Niceness of the commands remrun runs on a POSIX device; see above |
| `observe_jobs` | `false` | Register runs so `fleet jobs` can see them |
| `max_jobs` | `1` | Most jobs the device takes at once in fleet placement, and the cap on memory-guard leases of runs not granted their RAM by admission |
| `perf_cores`, `eff_cores`, `ram_gb`, `vram_gb`, `tags` | | Hardware hints for placement and display |

In `resource_policy`, `cpu_max_fraction` is the largest share of the device's CPU remrun hands out.
The optional `owner_cpu_max_fraction` replaces it during the device's [owner
presence](SCHEDULING_AND_TELEMETRY.md#owner-presence) windows, and whenever that schedule cannot be
read; it must not be the larger of the two. Declared runs may then still go there. Running work is
never stopped or slowed when a window opens: the lower share applies to what starts next.

```toml
[devices.winbox.resource_policy]   # with the other required keys
cpu_max_fraction = 0.80
owner_cpu_max_fraction = 0.50
```

A `local-sim` device needs absolute `project_root` and `state_root` paths; it runs the
command on this machine against a separate copy of the project under its own
`project_root`. Tables such as `memory_guard`, `resource_policy`, `cancel` and
`actions` are described below and in [USAGE.md](USAGE.md).

## Per-device hard memory guard

A POSIX device can opt into the strict relative memory boundary:

```toml
[devices.macbox]
ram_gb = 64 # scheduler/display metadata; not the protection authority
max_jobs = 2

[devices.macbox.memory_guard]
schema = 3
# Optional: omit for a ceiling derived from physical RAM minus host reserve.
command_limit_fraction = 0.3125
```

When present, the command fraction must be finite, greater than zero, and below
one. Omitting it removes the independent fraction cap; the effective ceiling is
physical RAM minus the host reserve, rounded down to MiB. Unknown keys are
rejected. By default, the host reserve is 25% of physical RAM, bounded
to 4--16 GiB and rounded upward to MiB. An explicit
`host_reserve_fraction` remains available; when present, both fractions must sum
to no more than one. Schema 3 is an intentional compatibility break: prior
schemas are rejected rather than silently reinterpreted. Windows targets are
explicitly rejected while the same schema-3 semantics are
unproved there. Physical RAM is sampled on the target under the
admission-ledger lock. The per-command ceiling is rounded downward to MiB.
`max_jobs` independently caps guarded leases. A run granted the RAM it declared
(`--ram-gib`) takes no slot, because the ledger already bounds what the device's grants use
together, and neither do remrun's own hard-limited git steps. Policy maxima do not reserve
capacity for jobs that did not ask for it. Existing learned and unprofiled
allowances also do not reserve future growth or veto another inferred command.
Each new inferred candidate is sized against measured host availability, the
host reserve, control overhead, and any explicit owner-limit commitments; its
own candidate allowance must fit that transaction before it starts.

For a command without a learned RSS profile, remrun derives an
**unprofiled live-headroom allowance** from all remaining safely backed capacity
above the host reserve. The allowance includes measured control-process overhead,
preserves a one-MiB strict-comparison margin, and is capped at the effective
per-command ceiling. A missing profile therefore never makes the command wait for
an invented profile or receive an artificial concurrency share. The granted allowance is admission sizing and receipt evidence only; it is
neither a later concurrency veto nor an RSS kill ceiling. Runtime
host-reserve enforcement remains active and fail-closed. An allowance-only command may
therefore exceed its admission allowance while the host reserve remains healthy.
With a positive learned profile, remrun first uses the target's learned
process-tree RSS high-water mark plus 25% headroom, rounded upward to MiB, when
that allowance is backed by current live headroom. The target's figure is the
highest peak of the command's completed runs there. A run the memory guard stopped
for memory, or one killed with SIGKILL (exit 137), only raises that figure: its peak
is a lower bound. A target with no completed run of the command uses the largest
figure recorded on any device, which is also what `--auto` placement judges every
candidate on. If the estimate is larger than the
currently backed amount, remrun clips the admission commitment to the exact
live-backed allowance and records the learned estimate and clipping basis; it
does not refuse the command merely because the estimate is large. Learned and
unprofiled allowances do not become runtime RSS limits. Admission and guard
receipts carry `command_limit_enforced=false` and a null
`enforced_command_limit_bytes` for those bases; the host-reserve guard remains
the runtime safety boundary. An explicit owner limit carries `true` and its
exact byte ceiling.

A caller may instead request an explicit positive whole-MiB hard limit with
`remrun run DEVICE --memory-limit-mib N -- <argv...>`. That allowance is recorded as
`explicit_command_limit`, receives no prediction headroom, and remains subject to the same
target-derived per-command ceiling, atomic lease transaction, `max_jobs`, and host reserve.
It is a configured safety boundary, not an observed or predicted RSS value. Git-sync uses
this seam: its fixed repository-root probe is capped at no more than 128 MiB, while guarded
status/pull/push/bootstrap require `[git_sync].remote_memory_limit_mib` or the CLI override
because bundle and worktree operations can scale with repository size.

The generic fleet equivalent is submission-owned rather than definition- or adapter-owned:

```text
remrun fleet plan TASK --device DEVICE --memory-limit-mib N ...
remrun fleet submit TASK --device DEVICE --memory-limit-mib N ...
remrun fleet run TASK --device DEVICE --memory-limit-mib N ...
remrun fleet command plan|submit|run --device DEVICE --memory-limit-mib N -- <argv...>
```

`N` is a positive whole-MiB hard sampled process-tree RSS ceiling with provenance
`submit-explicit`. It is not a demand estimate, duration cost, adapter default, or learned
observation. An absent flag preserves the exact `PreparedJobV1` shape. A present flag emits
`PreparedJobV2` with:

```json
{"limits":{"process_tree_rss_mib":8192,"provenance":"submit-explicit"}}
```

The limit is part of `prepared_id`, so a changed limit is a distinct submission and jobs
with different limits cannot share one worker invocation. It is deliberately outside
`work_id`, `ResolvedTaskSpecV1`, task definitions, and adapter identities. Thus output
reservation identity and semantic work remain stable while the operator changes only the
containment boundary. `cost.status="unestimated"`, `memory_kind`, pool locks, duration
estimation, and learned profiles are unchanged. The target remains authoritative: it
reserves and enforces the exact byte count, or refuses before launch if no guard exists,
the policy ceiling is lower, concurrency is full, or the host reserve cannot be preserved.
It never clips the requested limit or converts it into a prediction. A post-start limit
termination is terminal and is not retried automatically.

For durable fleet work, `jobs.last_result` retains the latest token-free completed-attempt
receipt when an explicit limit was requested. The receipt includes the request and
provenance, target admission basis and byte bounds, and final sampled
metric/peak/cleanup evidence. A synchronous final prelaunch definition-drift result also
reports release of any reserved-only target ledger entry; the durable queue row is
independently revoked to review and does not promise that receipt. The `memory_limit` subreceipt excludes lease tokens, lease IDs, target state paths, argv,
and input names; any separately retained validated worker-result object keeps its existing
ResultEnvelopeV2 semantics.

Recognized nested agent worktrees share the logical repository's profile namespace,
but resource-shaping command details remain distinct. In particular, pytest-xdist
profiles include the explicit worker value (`-n 4`, `-n 10`, and the configured
default are separate). This lets measurements follow a project across worktrees
without letting a low-parallelism run authorize a higher-parallelism one.

Before project reconciliation or user code, `run --auto` asks each ranked
POSIX candidate to atomically create a bounded lease under
`<state_root>/memory-guard/v2`. The ledger is protected with `fcntl.flock`, so
controllers sharing the target state root cannot both admit capacity from the
same snapshot. An unsafe automatic candidate is skipped before its project tree
is touched. An explicit target is never redirected. When no candidate is safe,
`run` returns exit 5 with `phase = "memory_admission"`,
`error = "no safe target capacity"`, and the structured target result; it does
not create a second queue. Expired unclaimed leases are reclaimed. Claimed
leases remain conservative while their recorded helper, root identity, or
process group is alive.

After helper staging and all other prelaunch mutation, the controller renews the
lease while holding the same target-local lock. Every reserved unprofiled lease is
re-sized against current live headroom and may only shrink; learned and explicit
allowances remain exact and refuse instead of being clipped.
The helper then starts only a
closed-gate control process and claims the same lease under that lock. Reserve,
renew, and claim each perform the same conservative capacity transaction before
committing the ledger. The gate cannot release unless the claim owns the same
lease and that transaction still passes. On renewal or claim refusal, the
matching lease is removed atomically; a later controller can then acquire the
reclaimed capacity.

The transaction brackets guarded attribution with three host-availability
samples while the ledger lock is held:

```text
H0 -> P0 -> H1 -> P1 -> H2

available_floor = min(H0.available, H1.available, H2.available)
private_credit_i = sum, over stable PID identities in both P0 and P1,
                   min(private_resident_at_P0, private_resident_at_P1)
required_available = host_reserve
                   + sum(max(0, capacity_i - private_credit_i))
safe iff available_floor > required_available
```

`capacity_i` is the user-command allowance plus a separately reserved control
process budget. The user command is still enforced against its own allowance;
control-process overhead cannot consume or enlarge that limit. The bracket
rejects both growth and shrink races between readings: only private resident
memory continuously attributable to the same process identity across both
guarded snapshots receives credit, and the lowest surrounding host sample is
authoritative.

The credited metric is additive physical attribution, not summed RSS. Linux
uses `Private_Clean + Private_Dirty` from one `/proc/<pid>/smaps_rollup` read per
process. macOS sums `pri_private_pages_resident` from
`PROC_PIDREGIONINFO` region records. Shared mappings receive no credit, and COW
pages receive credit only after the kernel reports them as private. Thus memory
already absent from live availability is credited once without treating shared
or COW RSS as additive. Full uncredited capacity remains reserved for anything
that cannot be measured coherently. The guard does not throttle CPU; jobs whose
transactions pass remain concurrent.

During execution, each helper reactively terminates its own process tree if the
command ceiling or host reserve is reached. At a host-floor breach every guarded
helper that observes the breach kills its own tree. Without a resident
coordinator, selecting one deterministic victim cannot prove that enough memory
will be recovered in time. This fail-safe is intentionally destructive and does
not claim control over direct SSH commands, unrelated local processes, work that
escaped before observation, or execution surviving abrupt helper death.

The launch handshake distinguishes process trees from threads and preserves
exact argv and command exits. `command_started = false` is emitted only before
the gate opens or after an explicit `exec` failure proves argv did not start. If
the gate opened but exec confirmation is interrupted, the private result is
omitted and the existing completion-unknown fail-safe blocks a retry rather than
reporting a false non-start. `--no-telemetry` disables optional metrics only; it
never disables admission or enforcement. A device without `memory_guard` keeps
its prior behavior.

## Fleet views and declarative tasks

Fleet resource tables use compact percentages by default:

```toml
[fleet.resources]
usage_display = "percent"  # or "amounts" for used/total RAM, VRAM, and disk
```

The JSON form always retains exact amounts, percentages, measurement semantics,
and status regardless of the table setting. Resource probing reads bounded operating-
system capacity metadata; it does not enumerate files. macOS primary-disk usage treats
space available for important usage as available, while other platforms report allocated
usage from their primary-volume metadata.

Configured work is defined only under `[fleet.tasks.<name>]` in the private
`config/devices.toml`; start from `config/fleet_tasks.example.toml`. Each definition
declares accepted input, typed options, fixed and option-derived capability requirements,
batching and replay policy, exact cost units (or an honest `none`), output reservation and verification,
completion evidence, and one or more device adapters. Unknown fields and unsafe
combinations are rejected before enqueue. `input.extensions` is either `["*"]` alone or
suffixes made of `.` and lowercase ASCII letters and digits (`.mp4`, not `.tar.gz`), and a
closed string option's `values` must all be non-empty.

File inputs always end in a target-private verified copy. The default route streams one
stable-open controller source in bounded chunks. A shared root is only an optimization:
`fleet storage enroll ROOT` creates or reads its opaque marker, and `fleet storage bind
--device NAME ROOT` verifies that same marker from the target before recording a
controller-local binding. A prepared `StorageRefV1` contains only the marker identity and
relative components. The target rejects escaping links, junctions, and nested mount points,
copies the candidate into the same private boundary, and verifies its frozen digest. Any
missing, stale, placeholder, or otherwise unusable shared candidate falls back to streaming
on the already-selected device; it never makes the device ineligible.

`output.allow_return = true` permits a caller to opt in with `--return-root DIR`. Successful
ResultEnvelopeV2 output and companion paths are streamed back with target/controller SHA-256
agreement before atomic local visibility. Three optional `output` keys, which require
`allow_return` and change the task's sealed identity, shape what returns:
`return_companion = false` keeps the companion out of the returned tree (it stays in the
job's result), `return_exclude_suffixes = [".json"]` skips files by their last suffix,
ignoring case, and `return_source_stem = true` names each file after the source file of the
one reservation it belongs to instead of the reservation stem.

Every destination is checked first: an equal existing file is reused, but if two
destinations would name one file (compared ignoring case and Unicode normalization) or one
holds different bytes, nothing is installed, existing bytes are preserved and the job is held
for review. The remaining files are then fetched and verified into the controller's state
directory, outside the return root; any failure there installs nothing. Only then is each
file copied to a hidden `.remrun-return-<id>.tmp` beside its destination, flushed to disk,
and published by an atomic rename that refuses to replace a destination that appeared
meanwhile; an existing file counted as already delivered is re-checked last. Each file's
publication is atomic, but the sequence is not. If it stops partway on a clash or a lost
queue lease, the files already published stay and the receipts list exactly those. A crash
also leaves them, records no delivery, and can strand one `.remrun-return-<id>.tmp`; the next
return to that directory removes day-old scratch only when it can prove the writer on this
controller has exited. Scratch with an unknown or foreign owner is kept. Each receipt records
the result's `path` and the local `delivered_path` under the return root, plus a
`cleanup_warning` when a published file's scratch name could not be removed. Without `--return-root`, mapped shared-output verification and external
synchronization behave exactly as before.

Every configured task declares `execution.replay = "at-most-once-v1"` or
`"idempotent-v1"`. The latter is truthful only for a target worker with a durable atomic ledger
keyed by the frozen `work_id`; producing the same filename is not deduplication. Stale work whose
launch was authorized is held as `completion_unknown` under at-most-once execution.

Missing timing evidence never weakens capability, pool, concurrency, or memory qualification.
When several devices qualify but none has a usable in-range duration profile, remrun selects one
stable cold-start target, returns a null ETA with `estimate_reason="uncalibrated"`, and learns from
later distinct jobs. It never runs the submitted job on multiple devices as a benchmark.

When built-in input bytes, text codepoints, or item count cannot express the natural work amount,
the optional `external-scalar-v1` cost measure runs a narrow read-only controller-side command
before enqueue:

```toml
[fleet.tasks.zotomatic.cost]
measure = "external-scalar-v1"
unit = "zot-work-v1"
bucket_options = ["quality"]
verify_relative_tolerance = 0.001

[fleet.tasks.zotomatic.cost.command]
argv = ["/opt/zot/bin/measure-work", "{request}"]
timeout_s = 30
identity_paths = ["/opt/zot/bin/measure-work", "/opt/zot/share/work-rules.v1.json"]
```

The executable and every authority file must exist at absolute paths and are content-hashed into
`measure_id`. Exactly one whole-token `{request}` is allowed; there is no shell. Any timeout,
oversized or malformed response, input mutation, authority mutation, or identity mismatch aborts
preparation and enqueues nothing. Successful performed work returns `WorkUnitsV2` with the same
unit, measure ID, and value (within at most 1% configured tolerance).

The configured name is opaque to remrun. Adding a new workflow never requires a source
enum, classifier, extension table, output rule, or cost prior. Controller-side executable
preparation is not part of this version: `[prepare] mode = "none"` is the only accepted
mode. Behavior that varies by a caller choice must be a typed option. Route-relevant
choices use an exhaustive `routing.requirements_by_option` map, and caller `--require`
tokens can only add restrictions.

Adapters use exact argv arrays with `shell=False`. Only whole-token placeholders are
accepted: `{stage}`, `{manifest}`, `{output_root}`, and `{opt:name}` for a declared option.
`{stage}` is the populated input directory; `{manifest}` is the exact batch-manifest path
outside that directory, so a directory-scanning worker never mistakes protocol metadata for input.
Each adapter declares opaque `provides` tokens and target paths whose live qualification is
`present`, `absent`, or `unknown`. Automatic placement requires a positive result; an
explicit target may continue to the worker's immediate preflight when qualification is
unknown.

Compatible multi-item workers return `ResultEnvelopeV2` rows matching the frozen manifest.
Malformed or unattributed post-launch evidence is held for review and is never used for duration
learning. The
intrinsic `fleet command` family remains exact, nonbatchable argv passthrough and does not
use a configured task named `cmd`.

`remrun fleet jobs` reads target-local observation registries across the fleet, each below
its device's configured `state_root`. Querying is always read-only. A row registered before the
target's current boot (by more than a 10-minute clock margin) is counted in
`registry.stale_hidden` and not shown; when the boot time is unreadable nothing is hidden on
that basis. Launch-side registration
remains off unless the target device declares `observe_jobs = true`; declare it only after
the target's native lifecycle gate passes. This switch changes observation only, not queue
placement or memory-guard policy. When this controller's own device declares it, it also
records each in-progress `git-sync` as one operation row with its project, source
controller, peer, and direction. Its CPU, thread, and RAM values are
intentionally unavailable: a Git sync spans local Git, transfer, and peer Git, so partial
metrics would misstate the operation. Concurrent operations from different projects remain
separate rows.

## Deployment-wide excludes

`config/devices.toml` may carry excludes shared by every project of a deployment:

```toml
[transfer]
exclude = [".scratch/**", "*.bak"]
```

They apply to project runs (`run`, `plan`, `bench`), after `defaults.toml`
`global_exclude` and before the project's own `[transfer] exclude`. `exclude` is the only
key this table accepts; any other key, or a value that is not a list of non-empty pattern
strings, is a configuration error, as is a pattern containing `\` (patterns separate
directories with `/` and match case-sensitively on every OS). Named `remrun sync` trees use
only `global_exclude`.

## Project config

Optional project config lives in:

```text
<project>/do/remrun/remrun.toml
```

Example:

```toml
[placement]
primary = "macbox"
fallback = ["winbox"]

[[placement.rules]]
match_command = "stata|\\.do$"
prefer = "winbox"

[transfer]
exclude = [
  "data/raw/**",
  "data/vendor/**",
  "scratch/**",
  "results/cache/**"
]

[resources]
schema = 1
# default_workload = "example.analysis"

[resources.workloads."example.analysis"]
protocol = 1
adapter_id = "example.resource-policy"
adapter_version = 1
work_unit = "case"
require_envelope = false
require_receipt = true
```

Project config must be optional. It is for optimizations and hints only.

Resource adaptation is additionally opt-in: select a schema-1 declaration with
`remrun run --workload example.analysis ...`, or deliberately set
`default_workload`. For a selected run, the resource feature adds only
`REMRUN_RUN_CONTEXT`; remrun does not rewrite argv or worker flags. The versioned
context and project-written receipt live under the selected target's configured
state root, never in the project tree, and each is limited to 64 KiB. Device
headroom policy is explicit per device and is never inferred from remote access
or `role`. Unified-memory devices report shared system RAM, not invented VRAM.

## Config precedence

Configuration sources, from lowest to highest precedence:

```text
built-in defaults
config/defaults.toml
config/devices.toml
project do/remrun/remrun.toml
CLI flags
```

CLI flags win.

## Paths and project IDs

Project ID is the path relative to the configured project root.

Examples:

```text
~/projects/paper1                -> paper1
~/projects/client/foo            -> client/foo
C:\projects\paper1               -> paper1
```

Equivalent remote path is:

```text
<device.project_root>/<project_id>/<relative_cwd>
```

Use POSIX-style project IDs internally. Convert separators only at the device boundary.
