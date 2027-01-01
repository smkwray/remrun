# Scheduling, congestion, telemetry, and learned placement

> **Status (2026-08-03): largely implemented.** `--auto` honors `[scheduler]`
> order + project `[placement]` hints, fails over when a device is unreachable or
> has a candidate-local preflight conflict, and load-balances by CPU utilization weighted by
> per-device perf-core capacity. A fallback candidate may push controller bytes
> outward but is rejected if its preflight would pull or delete locally. Telemetry
> records whole-tree CPU and concurrent process-tree peak RAM on both backends.
> Timing/CPU profiles use an EWMA; memory admission uses the observed RSS high-water
> mark plus its guard margin. Profiles drive RAM-headroom placement and a skip-probe
> shortcut for trivial jobs. `--auto` placement judges every candidate on the largest peak
> the command reached on any device; once the target is fixed, admission uses the peak of
> completed runs on that target, or that largest peak when it has none.
> `bench` is implemented. GPU-memory-aware scheduling and project data-policy
> hints remain incomplete; the design notes below include future extensions.

## Goal

`remrun --auto` should eventually choose the best device for a command using static capabilities, dynamic congestion, project hints, and run history.

Known devices:

```text
macbox = POSIX/macOS runner, primary
winbox = Windows runner, fallback
```

## Initial scheduler

Current behavior:

```text
if an ordinary plan/run names a target: use it when enabled or allow_explicit_run=true
if --auto: probe and rank enabled candidates using placement, reachability, and load
if bench: use enabled targets only, whether named or selected from scheduler order
if a candidate has a candidate-local conflict before running: try the next candidate
for later candidates: refuse any plan that would pull or delete on the controller
```

`allow_explicit_run` is deliberately narrow. It lets an operator address a paused
device for an ordinary `plan` or `run` while keeping that device out of automatic
placement, fleet dispatch and reclamation, and benchmark execution.

An unreachable candidate performs no preflight and therefore does not consume the
first-attempt reconciliation semantics. Global controller-tree conflicts such as
`local-vanished` abort the whole run.

## Owner presence

The owner states once, in a Markdown routing file, when they may be at a device.
devices.toml names the file per controller OS:

```toml
[scheduler.routing_file]
macos = "~/notes/ROUTING.md"
windows = '~\notes\ROUTING.md'
```

Only list items (`-`, `*` or `+`) under its `## Owner presence` heading count, one per device
group. Without a timezone directive, times use the controller's local wall clock as before.
An optional IANA timezone makes the schedule independent of the controller's timezone:

```markdown
## Owner presence
Timezone: America/New_York
- macbox, winbox: Wed 04:30-09:30; Sat 00:00-20:00

## Owner presence overrides
- macbox, winbox: 2026-11-03 08:00-12:00; 18:00-24:00
- macbox: 2026-11-04 none
```

`Timezone:` is the only directive, and only under `## Owner presence`; case and spaces in the
key don't matter, so `Time zone :` works too. A key within two edits of it (`Timzone:`), or a
`Timezone:` line under the overrides heading, makes the policy malformed rather than leaving
the controller's local time in force. Every other line, labels such as `Note:` included, is
prose and is ignored.

An override replaces that device's entire weekly schedule for its stated calendar date;
`none` clears it. A date and device may occur in only one override. An override can have
multiple same-day intervals, with `24:00` marking the end of the day. Past overrides need no
restoration and have no effect. Dates describe planned availability, not observed location.
A timezone needs IANA timezone data available to Python (on Windows, this may require the
`tzdata` package). Missing timezone data is an error, not a fallback. On daylight-saving folds
or gaps, boundaries conservatively span both possible interpretations. With a timezone,
`fleet presence --in` counts elapsed minutes across transitions; without one, it adds
wall-clock minutes.

For a heavy job — predicted to run at least `[scheduler] heavy_job_seconds`, or never
measured — `--auto` takes a device inside one of its windows out of the ranking whenever
another reachable candidate remains. When that changes the pick it reports
`target_reason = "presence-avoided"`; otherwise the ordinary reason stands. If every reachable
candidate is inside a window, the job still runs as `presence-fallback`. A named target is used
as given, with an `owner_presence` warning.

A device whose `resource_policy` sets `owner_cpu_max_fraction` is shared instead: a declared run may
still go there during a window, within that smaller share of its CPU. An undeclared run takes no turn
that could hold it to the share, so it keeps avoiding the device. If the schedule is not `valid`, the
smaller share applies, because nothing shows that the owner is away.

Presence never refuses work. A list item that does not parse (a numbered one included), or
names an unknown device, or a mistyped directive, marks the whole policy `malformed`; a file
without an `## Owner presence` section is `absent`; a file that cannot be read for any reason,
or a blank path for this OS with no default, is `unavailable`. None of them applies any rule: the job is placed as if no
schedule existed, and a heavy job's `owner_presence` event and `plan --probe --json` report the
status, detail and source with a hint to repair the section. A controller with no routing file for
its OS (no `[scheduler.routing_file]`, or no entry for the current OS and no default) has
presence switched off and gets no hint. `fleet presence` exits nonzero for any status but
`valid`; check it after editing the schedule. Older readers ignore the override section:
upgrade and verify all relevant controllers before adding overrides to a shared file. Every run
records its `target_reason` and `label` under `plan` in `summary.json`.

## Static capabilities

Device config can define:

```toml
[devices.macbox]
tags = ["macstudio", "macos", "arm64", "primary", "high-ram", "r", "python"]
max_jobs = 2

[devices.winbox]
tags = ["windows", "x64", "fallback", "stata", "matlab"]
max_jobs = 2
```

Future resource fields:

```toml
[devices.macbox.resources]
cores = 20
memory_gb = 128
speed_class = 1.0

[devices.winbox.resources]
cores = 16
memory_gb = 64
gpu = true
speed_class = 0.8
```

## Dynamic congestion probes

Before scheduling, remrun should optionally probe:

```text
reachability
current remrun queue depth
CPU load
available RAM
disk free
network roundtrip/throughput estimate
recent failures
```

Implementation can use a small remote runner/shim that returns JSON. Python + psutil is a good optional path, but the protocol should allow native PowerShell/POSIX fallbacks.

Example probe response:

```json
{
  "device": "macbox",
  "reachable": true,
  "load_avg_1m": 2.3,
  "cpu_percent": 41.0,
  "memory_available_mb": 74231,
  "disk_free_mb": 812000,
  "remrun_active_jobs": 1,
  "remrun_max_jobs": 2
}
```

## Learned resource usage

Each run should record compact telemetry:

```json
{
  "project_id": "paper1",
  "command_signature": "Rscript do/tmp/bootstrap_test.R --reps <N>",
  "device": "macbox",
  "duration_sec": 1842.2,
  "exit_code": 0,
  "peak_rss_mb_observed": 42117,
  "avg_cpu_pct": 760,
  "files_pushed": 7,
  "files_pulled": 19,
  "bytes_pushed": 1823912,
  "bytes_pulled": 874002331
}
```

This does not need to be perfect. Sampling process-tree memory every 1-5 seconds is good enough for scheduling hints.

## Synced history without sync conflicts

Do not use one synced SQLite DB written by all devices.

Prefer append-only per-device JSONL:

```text
~/.local/state/remrun/history/macbox/2026-06.jsonl
~/.local/state/remrun/history/winbox/2026-06.jsonl
~/.local/state/remrun/history/<submitter-device>/2026-06.jsonl
```

Each device writes only its own file. A later compactor can create aggregate summaries:

```text
~/.local/state/remrun/history/aggregates/project-command-stats.json
```

Active full logs remain local and trimmed.

## Command signatures

Commands often include variable numeric arguments or temp filenames. For learning, compute a normalized signature:

```text
Rscript do/tmp/bootstrap_test.R --reps <NUM>
python do/tmp/profile_model.py --n <NUM>
make estimates
stata-mp -b do <PATH>
```

Use exact command plus normalized signature. Never let the normalized signature replace the exact command in logs.

The profile namespace collapses recognized nested agent-worktree paths back to the
logical repository while run IDs, locks, transfers, and completion fences retain the
exact checkout identity. Common direct, `uv run`, and simple shell-wrapped pytest
launches share one signature, but pytest-xdist worker settings remain distinct: `-n 1`
must not authorize the memory allowance for `-n 10`. Shell programs containing pipes,
redirections, or other control operators remain opaque rather than being guessed.

## Scheduling score

Future `--auto` score:

```text
score =
  static capability match
  + project preference
  + learned speed advantage
  + available memory fit
  - current CPU/load penalty
  - queue penalty
  - transfer-size penalty
  - recent failure penalty
```

## Parallel jobs

Default policy:

```text
one unknown in-place writer per project
```

This is conservative but necessary. Arbitrary commands may write overlapping files.

Opt-in parallelism:

```bash
remrun run --scope spec_a --auto -- Rscript do/spec_a.R
remrun run --scope spec_b --auto -- Rscript do/spec_b.R
```

Project config:

```toml
[parallel.scopes.spec_a]
paths = ["results/spec_a/**", "logs/spec_a/**"]

[parallel.scopes.spec_b]
paths = ["results/spec_b/**", "logs/spec_b/**"]
```

Only allow concurrent writers when a future scope-aware baseline model or external
sandbox makes attribution safe. remrun enforces today's model conservatively:
`--scope <name>` must refer to a configured scope, all project writers serialize,
and pullback fails as a conflict if the command wrote outside the declared scope paths.

## Shared admission (`remrun admit`)

`remrun admit` keeps one queue per device so that agents and projects sharing a fleet take
turns on contended hardware. It decides who may start; `remrun run` waits for that decision
when a run declares the resources it will hold (see "Declared runs" below). The ledger is
one SQLite file in the state root of the controller that owns it
(`admission/ledger-v1.sqlite3`), which must be on a local filesystem.

**One authority.** With `[admission] coordinator` empty (the default) every controller keeps
its own ledger. To share one ledger, name the controller that owns it in `devices.toml`:

```toml
[admission]
coordinator = "macbox"
```

Every other controller then runs each `remrun admit` call, and each admission step of a
declared run, as `remrun admit ... --json` on that device over its configured SSH
transport, with the device's `path` entries prepended so `remrun` is found. If the
coordinator cannot be reached or cannot run `remrun`, the call fails; nothing falls back
to a local ledger. Upgrade the coordinator first: an older one rejects the options a newer
controller sends. Its answer must be the document for the call that was made (the same
request, in a state that action can produce); anything else is treated as no answer.

A forwarded call names the coordinator its sender expects. The receiving controller
answers only if its own `coordinator` setting names that device and its hostname matches
that device name; otherwise it refuses before opening any ledger. Hostname agreement is
not the whole requirement: every controller must reach the coordinator under the same
account with the same state root (`REMRUN_STATE_ROOT`), or each account keeps a ledger of
its own.

```bash
remrun admit acquire --device macbox --project paper1 --thread t1 --cpu 8 --ram-gib 16 \
  --wait 600 --json
remrun admit acquire --device macbox --project vision --thread t2 --key pool/gpu --device-bound
remrun admit status <ID> --json
remrun admit release <ID>     # end a grant once its work has finished
remrun admit cancel <ID>      # withdraw a request that is still waiting
remrun admit withdraw --request-id <ID> <same request flags as acquire>
remrun admit list [--device macbox] [--json]
```

A request names one device, its root project, its owning thread (`--logical-thread` names
the work stream when it differs), and what it will hold: `--cpu` cores, `--ram-gib`, and
any `--key`. Keys are capacity-one, per device, and use the target resource key vocabulary
(for example `pool/gpu`). `--request-id` makes `acquire` idempotent: repeating the same
request returns its current state, and reusing an id for a different request is an error.
Without it remrun picks an id and prints it. `withdraw` ends the caller's own request
whatever its acquire did: it cancels a waiting request, releases a grant whose work never
started, and, if no acquire with that id has landed yet, records the request as cancelled
so a late one lands cancelled. It refuses an id that names a different request.

**Order.** Waiting requests on a device are ordered by class, then by when the root project
last received a grant on that device (never first), then by age. Classes, highest first:
protected, `--device-bound` (the work needs something only this device has), `--critical`,
and everything else. A request passed by a newer one only because of class becomes
protected, so class can pass it at most once.

A **passing** request (`--passing`) keeps its turn but does not hold up the queue: while it
does not fit, the requests behind it are still considered. It suits work that is also waiting on
another device. Repeating the request without the flag makes its place firm.

**Grants.** Promotion grants the head of the queue while it fits and stops at the first
request that does not. Nothing behind a blocked head is granted, however small, unless that
head is passing. A request fits when all of these hold:

- the device's grants plus this request stay within its budget, for CPU and RAM separately.
  The budget is what the device's `resource_policy` offers at zero load: the same reserve
  and cap a workload launch envelope applies;
- no grant on the device holds one of its keys;
- a fresh probe's offer covers it after subtracting grants younger than
  `[admission] settle_seconds`, whose load the probe may not show yet.

Requests waiting on the same device share its latest reading for up to 10 seconds, or up to a
minute while another caller is already taking the next, so many waiters cost no more probes
than one.

The settle window is a headroom heuristic, not accounting for promised work: once a grant
is older than it, the probe is trusted, even if that grant's command has not started or
reached its full load. Only the budget check counts every grant for its whole life.

A resource the request does not ask for never blocks it. A device with no
`resource_policy`, or whose probe fails or lacks a CPU or RAM value, grants nothing. Neither
does one whose [`start_gate`](CONFIGURATION.md) is shut or cannot be read. A
request larger than the device's whole budget is cancelled (`exceeds_device_budget`).

**Lifetimes.** A waiting request stays queued only while it is renewed: repeat the same
`acquire`, or let `--wait` do it. A request not renewed within `[admission]
wait_ttl_seconds` is cancelled (`heartbeat_expired`). A grant never expires. One taken
with `admit acquire` stands until `release`; a declared command's is also ended once its
holder is gone (see "Declared runs"). `admit list` shows since when each is held.

`acquire` exits 0 when granted, 75 while still waiting, and 1 on an error or when its id
has already ended. JSON output gives the state, `position`, and the ids `ahead` in the
queue. After `acquire` it also gives the facts the decision used and why the head of the
queue is blocked: `facts_unknown`, `start_gate`, `key_held`, `ledger_cpu`, `ledger_ram`,
`live_cpu`, or `live_ram`. Interrupting `acquire --wait` withdraws its request. Releasing a grant does
not probe the device; the next waiter's poll (at most every 10 seconds) promotes the queue.

### Declared runs

```bash
remrun run macbox --cpu 8 --ram-gib 16 -- python do/fit.py
remrun run --auto --cpu 2 --key pool/gpu --device-bound --admission-wait 900 -- python train.py
remrun observe --cpu 4 --ram-gib 8 -- python -m pytest -n 4     # work on this machine
```

A run that declares any of `--cpu N`, `--ram-gib G`, `--key K` (repeatable),
`--device-bound` or `--critical` takes a turn from admission before it reconciles,
reserves memory, or starts anything on the target. A run that declares none of them is
unchanged and never validates or uses `[admission]`. The request's root project is the
run's project id, its owning thread is `--thread` (default: `$T3CODE_THREAD_ID`, else this
controller and process), and `--logical-thread` names the work stream when it differs.
`--thread`, `--logical-thread` and `--admission-wait` without a declaration are refused.

- **Explicit target**: the run queues on that device.
- **`--auto`**: the candidates are the reachable devices automatic placement may use,
  including those set to `automatic_placement = "declared"` and any the configured order
  leaves out. They are ordered by how long the job should take on each: this command's
  measured round trip there, or an estimate from how the devices compared on the project's
  other commands. A device with nothing measured keeps its place in the configured order, so
  each gets tried. A `placement` event shows the order and the estimates. The run takes the
  first device that grants at once. If none does, it waits on all of them, takes whichever
  has room first, and cancels its other requests. Its place is firm on the first device that
  is measured with its start gate open, and passing on the rest. Once granted, the run is
  bound to that device and does not fail over, except when that device's disk is too full
  or its copy of the project conflicts with yours: nothing has started there, so the run
  gives its grant back and waits for a turn on the others. A device in an [owner
  presence](#owner-presence) window is a candidate only when no other is reachable, or when
  its policy has an `owner_cpu_max_fraction`. A
  `--transfer commit` run, which works in a private tree, may also run on this controller,
  ranked like any other device. Its `resource_policy` reserve is what keeps it usable; set
  `automatic_placement = false` on its own entry to keep such runs off it.
- **`remrun observe`**: the command takes this machine's own turn, then runs here. Local work
  and work sent here are counted together. An `observe` that gets no turn exits like a run and
  starts nothing.

While it waits the run renews its request and prints one `admission_waiting` event each
time its place changes, with its `position`, the ids `ahead` of it, why the head is
blocked, the other devices it is waiting on (`also_on`), and the largest request each could
grant now (`room`); a run that asked for more than it needs can be relaunched to fit. After `--admission-wait` seconds (default `[admission] run_wait_seconds`) without
a grant it cancels its request, emits `admission_timeout`, and exits 75 without having
started anything. An unreachable coordinator exits 4 (`admission_unavailable`). Once a
run is in the queue, a renewal the coordinator does not answer is tried again at the next
poll; the run gives up only when the coordinator has been silent for `[admission]
wait_ttl_seconds`, when its place in the queue is gone.

Each request is recorded before it is sent, so if an acquire's reply is lost, or the run
stops while waiting, the run withdraws that exact request (see `withdraw` above) before it
exits and launches nothing. Before attempting withdrawal, it saves the exact requests
and coordinator in controller state. If cleanup cannot be confirmed, the run emits
`admission_unresolved` with the request ids. Run `remrun admit list` on that controller
to retry the withdrawals.
Each confirmed withdrawal removes its saved request. An unreadable record is reported
with its path so other requests can still be recovered. A request whose record cannot be
saved is still withdrawn; if that withdrawal is not confirmed either, its
`admission_unresolved` event carries the save error, and `admit list` cannot retry it:
check it with `remrun admit status ID`.

A declared run handles SIGTERM and, where available, SIGHUP when Python delivers the
signal. On Windows, an external `os.kill(pid, SIGTERM)` uses `TerminateProcess` and
bypasses Python cleanup.

The grant is recorded under `plan.admission` in the run's `summary.json` (and a durable
run's record), and is released only when remrun knows the command is not running:

- a run that ends, fails, or is interrupted before its command started releases at exit;
- a `--transfer commit` run releases compute when the command result is confirmed, before
  output delivery. A failed delivery keeps the output lease until delivery or resolution.
- a run whose completion is unknown (a lost connection, an interrupt during the command,
  or a memory guard that cannot confirm the process tree ended)
  keeps its grant until `remrun resolve-unknown RUN --confirmed-ended` records the end
  or remrun abandons the run ([USAGE.md](USAGE.md#when-completion-is-unknown));
- a `--durable` run that detaches (exit 4) keeps its grant until `remrun resume RUN` or
  `remrun cancel RUN` finalizes it.

`resume` and `cancel` release after validating the saved run and confirming that the
command completed or never started. When a live waiter owns finalization, it releases
the grant after the handoff.
An unreadable run record or a run still in preflight keeps its grant.

A process that is killed releases nothing. Each declared run and `observe` therefore records
itself as the holder of its requests, and before this controller next talks to admission
it ends those of holders that have exited: at once when nothing was launched, otherwise once
the target's job registry, read in full, shows the job is not running. A job that is running or
whose own row is unclear, a registry that cannot be read, a job launched in the last two minutes,
environment setup, and a run on a target that does not observe its jobs all keep the grant.
Another job's unclear row does not. If the run's journal folder was deleted, nothing says whether
it was still in environment setup, so its grant returns a little over 24 hours after its fence was
written, once setup must have timed out. Once an `observe` command
has started it is the holder itself, so its grant lasts as long as it does. Only the grant is ended. The run's fence, which
protects its files, follows the slower rule in
[USAGE.md](USAGE.md#when-completion-is-unknown). If a release itself fails, the run reports
`admission_release_failed`; release the grant with `remrun admit release ID` once the run
is known to have ended.

When a run of at least 30 seconds used far more or fewer cores than it declared, or much less
memory, or an undeclared one averaged more than one and a half cores, it ends with a `resource_use` event giving the average,
the memory peak, and the flags to use next time. A run that declares at least twice the
cores its command's highest average so far calls for is told so when it starts, which also
covers devices that report no CPU use. An average hides short peaks, so treat it as a starting point.

## Benchmark mode

`remrun bench` is implemented. It runs the command locally unless `--no-local` is
set, then runs it through the full remrun round trip on each selected target. Those
are real executions and can change project outputs, so benchmark only idempotent or
regenerable commands whose local and remote execution is acceptable.

It records measured profiles and prints an offload recommendation; it does not
change routing policy by itself.

Examples:

```bash
remrun bench macbox,winbox -- python do/tmp/profile_model.py
remrun bench macbox,winbox --no-local -- Rscript do/tmp/model.R
```
