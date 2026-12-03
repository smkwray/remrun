# Optional project config

Projects do not need remrun config to work.

When useful, place config at:

```text
<project>/do/remrun/remrun.toml
```

In a linked Git worktree (allowed with `REMRUN_ALLOW_WORKTREE=1`), a config inside the
worktree wins. Without one, remrun reads the main checkout's file in place; it does not
copy it into the worktree.

## Minimal example

```toml
[transfer]
exclude = [
  "scratch/**",
  "results/cache/**",
  "data/raw/**"
]
```

The same table may replace the push guard's limits from `config/defaults.toml`
(`max_push_files`, a positive integer; `max_push_mb`, a positive number). A run whose
preflight would push more than either refuses before transferring anything (exit 5);
`remrun run --allow-large-push` skips the guard for one run.

```toml
[transfer]
max_push_files = 50000
max_push_mb = 20000
```

## Virtual environments and environment variables

```toml
[run]
use_venv = true

[env]
OMP_NUM_THREADS = "4"      # set for every command in this project
```

With `use_venv = true`, remrun uses a project-local `<project>/.venv` on each device by
default: it puts the environment's `bin/` (`Scripts\` on Windows) first on `PATH` and sets
`VIRTUAL_ENV`. The `.venv` holds platform-specific files, so it stays on each device and is
never transferred. `venv_layout = "external"` uses a folder named after the project
under the device's `venv_root` instead (`venv_name` overrides the name), and a `[run.venv]`
table pins a path per device. A project that declares `[run.bootstrap]` has stricter
rules, below.

## Opt-in target environment bootstrap

Projects may declare an idempotent, target-local environment setup as argv arrays. The
declaration is never inferred from a command or lockfile name. Every step is executed
without a shell, in order, under a target-local lock; `plan` reports
`bootstrap-needed`, `ready`, or `unsupported` and never installs anything.
Bootstrap requires `[run] use_venv = true` and an external target environment. Set
`venv_layout = "external"` and configure each device's absolute (or `~`-relative)
`venv_root`; a per-device `[run.venv]` override is accepted only when it is strictly
confined beneath that root. Local/default layouts, unsafe names, relative paths,
escaping overrides, and an environment inside the project's folder on the target are
rejected before target mutation.

```toml
[run]
use_venv = true
venv_layout = "external"

[run.bootstrap]
schema = 1
lock_inputs = ["pyproject.toml", "uv.lock"]
steps = [
  ["{python}", "-m", "venv", "{venv}"],
  ["{venv_python}", "-m", "pip", "install", "uv==0.11.17"],
  ["{venv_python}", "-m", "uv", "sync", "--active", "--frozen", "--all-extras",
   "--no-install-project"],
]
```

Setup runs before the command, where the run's files are: an ordinary run runs it in
the target's checkout; a `--transfer commit` run runs it in its private copy of the
commit, from that commit's lock inputs. A commit run needs every lock input in `HEAD`
with this checkout's bytes, or passed with `--input`; otherwise it is refused before any
target. A `--transfer none` run never runs setup. `remrun bootstrap TARGET` runs setup
on one target with no command, from `HEAD`'s lock inputs in a private copy, and reports
readiness; it needs a clean `HEAD` like a commit run and leaves nothing behind but the
environment and its receipt. Run it before a batch of commit runs, and before
`--transfer none` runs.

Unless the project pins a path, each setup gets its own folder under `venv_root`: the
project's name plus 12 hex digits that identify the declaration, the lock-input bytes,
the target's Python and its state root, for example `proj1-3f2a9c41d0be`. A folder
whose setup completed is never set up again, because runs may be using it: new lock
inputs make a new folder, and a running command keeps the environment it started with.
A folder named only after the project, from earlier versions of remrun, is still used
for the one setup it holds. Superseded folders are not removed automatically, since
remrun cannot cheaply tell whether a run still uses one; delete them by hand when none
does (`remrun clean` prunes only this controller's state folder). A pinned path,
`venv_name` or a `[run.venv]` entry, is one folder: remrun sets it up once and then
refuses a run whose setup differs instead of rebuilding it; remove the folder to set it
up again. A completed folder that no longer checks out, such as one whose interpreter
is gone, is refused the same way.

A clone of the project under its `.worktrees/`, `.claude/worktrees/` or
`.delegate-worktrees/` folder uses the project's environments, so clones with the same
lock inputs share one setup and need no checkout on the target; a clone with different
lock inputs gets its own folder.

An environment is shared by the project's checkout on the target, its clones and its
commit runs, and a commit run's copy is removed after the run, so the environment must
not depend on the folder setup ran in. Before marking an environment ready, and again
before reusing one, remrun reads (and never runs) its `site-packages`: a `.pth` path
entry or import line, or an editable install's `direct_url.json`, that points into the
project's checkout on the target, a commit run's copy or the folder setup ran in makes
setup fail, or the environment unusable, with the entry named. Install dependencies only
(as `--no-install-project` does above), or install the project non-editable.

`argv = [...]` is the one-step shorthand for `steps = [[...]]`. Supported placeholders
are `{project_root}` (the folder setup runs in), `{python}`, `{venv}`, `{venv_python}`,
and `{state_root}`. Each placeholder written in a step is expanded once; text a value
brings in is never expanded again. The project must opt into `[run] use_venv = true`
before using the virtualenv placeholders. `timeout_seconds` is optional and defaults to
1800 seconds (maximum 86400). Unknown keys or a schema other than `1` are unsupported.
The controller fingerprints the canonical declaration, its rendered target paths (all
but `{project_root}`), and the bytes of every `lock_inputs` path. Those exact paths are
included in the preflight/postrun manifests even when a configured exclude (such as
`*.lock`) would otherwise omit them. Readiness requires the environment directory, its
expected interpreter, and an environment-local marker authenticated to the same
fingerprint and paths, written only after every step succeeded; deleting the folder or
its marker makes the next run set it up again. The setup lock and receipt, under the
target's state root, are keyed by the environment's resolved path, so two spellings of
one folder (through a symlink, say) never set it up at the same time. A failed setup may
be retried. When the controller loses a commit run's setup reply, the run's private copy
is kept and fenced like a command whose completion is unknown, until
`remrun resolve-unknown`, or until remrun abandons it. Bootstrap still accepts arbitrary
argv arrays: Remrun does not sandbox their filesystem writes, so a project should make its
steps idempotent and avoid mutating declared lock inputs.

After upgrading remrun, a target sets up an environment once more where the earlier one
does not match the new rules (for example when a step names `{project_root}`, or an
editable install ties it to the checkout). Run `remrun bootstrap TARGET` to do that ahead
of `--transfer none` runs.

## Placement hints

```toml
[placement]
primary = "macbox"
fallback = ["winbox"]

[[placement.rules]]
match_command = "stata|\\.do$"
prefer = "winbox"

[[placement.rules]]
match_command = "bootstrap|simulation|monte"
prefer = "macbox"
```

## Opt-in resource workloads

```toml
[resources]
schema = 1
# default_workload = "example.analysis"  # optional explicit project-wide opt-in

[resources.workloads."example.analysis"]
protocol = 1
adapter_id = "example.resource-policy"
adapter_version = 1
work_unit = "case"
require_envelope = false
require_receipt = true
```

Select the declaration explicitly with:

```bash
remrun run --workload example.analysis --auto -- python analysis.py
```

## Git-sync memory boundary on guarded targets

```toml
[git_sync]
# Example syntax only: choose the limit for the target and repository.
remote_memory_limit_mib = 2048
```

The project value overrides the global `[git_sync]` value; the CLI
`--remote-memory-limit-mib` overrides both. It is a hard process-tree cap applied to each
remote Git command in status, pull, push, and bootstrap, not a measured RSS profile.
Without a value, guarded targets still permit the fixed repository probe and `--dry-run`
under a built-in cap, but refuse before repository-scaling work or local bootstrap
metadata is created. Unguarded targets do not require the setting.

With neither `--workload` nor `default_workload`, resource adaptation is inert:
there is no extra probe, environment variable, context file, or receipt. When a
workload is selected, remrun probes only the chosen target, writes
`run-context.v1.json` beneath that target's configured
`<state_root>/runs/<run_id>/`, and exports one variable,
`REMRUN_RUN_CONTEXT`, containing its target-native path. Remrun never rewrites
the command or its worker flags. The project reads the context, chooses its own
settings, and atomically writes the requested receipt beside the context. Both
versioned JSON documents are limited to 64 KiB.

The context reports unavailable measurements as `null`, not zero. Unified-memory
GPUs never receive fabricated VRAM totals, free-memory figures, or VRAM budgets;
system available RAM remains the shared memory constraint.

## Write scopes

Write scopes are implemented for commands whose writes are known to stay inside
declared paths. They are never required.

```toml
[parallel.scopes.spec_a]
paths = ["results/spec_a/**", "logs/spec_a/**"]

[parallel.scopes.spec_b]
paths = ["results/spec_b/**", "logs/spec_b/**"]
```

Use them with:

```bash
remrun run --scope spec_a --auto -- Rscript spec_a.R
```

Scoped and unscoped runs currently serialize per project. The scope narrows
post-run validation, not the project baseline: after the remote command finishes,
remrun compares the pre/post remote manifests; if any changed or deleted path is
outside the declared `paths`, the run returns a conflict and saves changed remote
files under the state root instead of pulling them into the project.

Only use scopes when commands are known not to write outside the declared paths.

## Agent notes

Projects may optionally include:

```text
do/remrun/AGENTS.md
```

This is for project-specific examples, not launcher scripts.
