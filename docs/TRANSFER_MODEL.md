# Transfer and reconciliation model

## Default: Mode 1 / safe

Mode 1 (`safe`) is the default. `[transfer] mode` in `config/defaults.toml` sets the
default mode (`safe`, `none` or `commit`); `run --transfer` and `plan --transfer`
override it for one invocation. Any other value is a configuration error.

It reconciles the active run surface conservatively and incrementally:

```text
remote-newer, no conflict -> pull to local, continue
remote-only included      -> pull to local, continue
local-newer               -> push to remote
local-only                -> push to remote
both changed same path    -> abort this candidate before running
unknown remote deletion   -> flag; do not propagate destructively by default
known local deletion      -> delete remote only if manifest proves safe
excluded                  -> ignore
```

This makes `remrun` independent of Syncthing while still friendly to it.

### Automatic candidate shopping

Candidate-local conflict state belongs to one device's project tree and baseline.
With `--auto`, such a conflict rejects that candidate and remrun may try the next
reachable device. Global controller-tree conditions, notably `local-vanished`,
abort the whole run. Explicit targets never fail over.

Candidate shopping cannot use a later device to rewrite the controller's tree:
a fallback plan that would `PULL` or `DELETE_LOCAL` is ineligible. `PUSH` remains
allowed because it sends the controller's bytes outward. The first device that
actually reaches preflight uses the normal reconciliation rules above; an
unreachable device has read or mutated nothing and does not consume that position.

## Mode `none`: run in place

`--transfer none` runs the command in the target's existing checkout and moves no files:

```text
no preflight reconcile -> the command sees the target's bytes as they are
no pullback            -> outputs stay in the target's tree
no baseline            -> the next ordinary run reconciles from the last ordinary baseline
no project lock        -> untransferred runs of one project may run concurrently
```

It assumes the target's tree is current, for example because Syncthing keeps it so.
`--verify PATH` proves that for named files: the target's copy must have the same
SHA-256 as the local copy. Before the command starts, a run refuses with exit 2 and a
conflict record when:

```text
target-checkout-missing -> the checkout or the run's directory is absent on the target
verify-mismatch         -> a --verify file differs on the target
verify-unavailable      -> the target could not hash a --verify file (fail closed)
bootstrap-not-ready     -> a declared [run.bootstrap] is not ready; setup never runs here
target-checkout-behind  -> a [run.bootstrap] lock input differs in the target's checkout;
                           sync the checkout (setup cannot change it)
target-busy-ordinary    -> an ordinary run of the project may still hold its lock there
```

All six are candidate-local, so `--auto` tries the next candidate. Each untransferred
run keeps its own completion fence; it still refuses while an ordinary run of the
project has unknown completion. An ordinary run refuses a target named by any live
untransferred fence of the project (`target-busy-untransferred`, candidate-local), until
the run is settled ([USAGE.md](USAGE.md#when-completion-is-unknown)).

Use it when the target already holds the code and data and you want several long jobs of
one project to run at once, or the project is too large to scan on every run. It works
with `--durable`, `--auto` and `--label`, but not with `--scope` or a resource workload.
The checkout, including the directory you run from, must already exist on the target;
remrun never creates or changes files in it. Outputs stay on the target, where a sync tool
or a later ordinary run picks them up. The verified digests are recorded under `verify` in
the run's `summary.json`. A project that declares `[run.bootstrap]` must already be set up
on the target, so run `remrun bootstrap TARGET` (or one ordinary run) there first.
`--transfer safe` gives one run the ordinary behavior when `[transfer] mode = "none"` is
the default.

## Mode `commit`: a clean HEAD in a private tree

`--transfer commit --output PATH [--input PATH]` runs the committed `HEAD` in
`<state_root>/work/<id>/tree` on the target and returns only the declared outputs:

```text
source        -> HEAD, plus each --input file (SHA-256 recorded); dirty tracked files
                 outside --output/--input refuse the run
seeding       -> a bundle (incremental once the target's cache holds an ancestor) into a
                 bare cache under <state_root>/work/git/, then a local clone and checkout
inputs        -> copied into the tree from the target's input cache under
                 <state_root>/work/inputs/; sent only when the cache lacks the file
the command   -> runs in tree/<relative cwd>; the target's checkout is never read or written
outputs       -> ordinary pullback, limited to the --output paths; a symlink or special
                 file at or under one (target or local) is held: not pulled, its local
                 path untouched, the tree is kept, exit 2
other writes  -> under the project's excludes: scratch, discarded
                 anywhere else, or an output in another spelling (`RESULTS/a.csv` for
                 --output results/): reported, never pulled, the tree is kept, exit 2
cleanup       -> the tree is removed only after exit 0, a clean verified pullback, no
                 unexpected writes and no held outputs; otherwise it is kept, and
                 pruned later
no baseline   -> commit runs never read or advance the ordinary baseline
no project lock -> each run leases its outputs instead
```

A declared output returns whatever project or global exclude matches it. `out` covers
the file `out`, or, if the command makes a folder there, that folder and everything
under it (`out/x.tmp` included); `out/` accepts only the folder. A run never swaps a
file for a folder or the reverse: when the project holds a file where the command made
a folder, or a folder where it made a file, the pullback stops (exit 3) or saves a
conflict (exit 2), leaves the local side as it is, and keeps the tree and the lease.
An output that a global exclude covers (the pattern matches the path itself, a
directory above it, or everything in it: `.git/`, `node_modules/`, `results.tmp/`) is
refused when the run is planned. Paths are compared as prefixes, so `out` and `out/sub`
overlap. A durable run resumes with the outputs it launched with: one launched by a
remrun from before slash-less outputs covered folders still covers only what each
output names.

Only regular files return: a folder output brings back the files in it, and an empty
folder the command makes is not created locally. Under a slash-less output that became
a folder, remrun only adds files: a local file there that the command deleted, or
replaced with different bytes, is kept and reported as a conflict (exit 2), with the
command's copy saved beside the conflict. Write the output as `dir/` to have
replacements and deletions mirrored. A tracked file edited locally under a slash-less
output refuses the run (`source-dirty`), as it did before such outputs covered folders;
under `dir/`, the pullback owns the edit.
For any other commit output (a `dir/` output, or a slash-less output that stayed a
file), a file the command deletes is deleted locally only when its local copy at launch
hashed the same as the commit's copy the command started from. A local edit, or a file above `hash_small_files_below_mb` that
was not hashed, is kept and reported as a conflict (exit 2). So is a file the command
renamed in case or Unicode form only (`keep.txt` to `KEEP.txt`, `out/` to `OUT/`) on
a controller that ignores case (macOS, Windows): it cannot hold both spellings, and
deleting the old one would remove the file. The check sees the files the target lists
after the run and the folders above them, so a rename to an excluded name is not caught.
A deletion whose local copy is already gone removes nothing and is never a conflict.

Refusals before the target is chosen (exit 2, nothing written anywhere):

```text
source-dirty               -> a tracked file differs from HEAD outside --output/--input
output-leased              -> another commit run of the project holds an overlapping --output;
                              for one that has ended and kept its lease, the refusal says how
                              to release it
lock-input-outside-commit  -> a [run.bootstrap] lock input is not in HEAD with this
                              checkout's bytes; commit it or pass it with --input
```

An `--input` that is not a regular file, or has a symlink at or above it in the working
tree or in `HEAD`, is refused the same way: the overlay is written into `HEAD`'s
checkout, where such a link would carry the write out of the private tree. A symlink or
special file at, above or under an `--output`, in the working tree or in `HEAD`, is
refused too: remrun returns only regular files. So is an `--output` spelled unlike the
same path in `HEAD`, an `--input` or another `--output` (`Results/` beside `HEAD`'s
`results/`): a target that ignores case or Unicode form takes them for one path.

Refusals of one candidate (exit 2, nothing written to it; `--auto` tries the next):

```text
disk-unmeasured           -> the target's free space at its state root cannot be measured
disk-floor                -> tree + inputs + bundle would leave less than
                             [transfer] work_min_free_fraction of that disk free
                             (an input the target has not cached counts twice)
git-unavailable           -> git is not on the target's PATH
git-memory-limit-missing  -> a memory-guarded target has no [git_sync]
                             remote_memory_limit_mib for the git steps
```

The output lease is the run's completion fence plus its outputs. It is checked again
and taken under the lock table's guard just before the command starts, and it stands
through the pullback. It stays, with the retained tree, while any output is not cleanly
delivered into the project:

```text
pullback failed      -> exit 3; the outputs are in the retained tree
unsupported output   -> a symlink or special file, held in the retained tree; exit 2
output conflict      -> exit 2; an output edited locally during the run: the run's copy
                        is saved in its conflict directory, and the retained tree holds
                        it too; an output whose name matches another path's ignoring
                        case and Unicode form on a case-insensitive controller: no copy
                        is saved, only the retained tree holds it
```

`remrun resume` releases the lease only by retrying a durable run's failed pullback. A
durable run whose pullback finished with undelivered outputs is complete: `resume`
reports its result and the lease stays. Copy the outputs you need from the saved
conflict copy (each `postrun_conflict` event gives its path) or from the retained tree
(named in the `output_lease_kept` guidance), then release the lease with
`remrun resolve-unknown RUN_ID --confirmed-ended`. A lease nobody releases is abandoned
after `[logging] abandon_unresolved_after_days`, or two to four times that for a durable
run, like any unresolved run ([USAGE.md](USAGE.md#when-completion-is-unknown)); its outputs are not
delivered, and its retained tree is then pruned like any other. Leased paths are compared
ignoring case and Unicode normalization.

Requirements and limits: the target needs `git` on its `PATH`, and the project root must
be the top level of its Git repository. Submodules are refused, and Git LFS content is not
fetched. Commit runs work with `--durable`, `--auto`, `--label`, `resume` and `cancel`, but
not with `--scope`, `--no-pullback`, `--verify` or a resource workload. A clean commit run
updates the learned job costs.

A kept tree records its reason in `summary.json` (`work.state = "retained"`). The next
commit run from this controller to that target removes kept trees older than
`[logging] failed_log_retention_days`, and `resume` or the next commit run retries a
removal that failed. `remrun clean --work` applies the same rules on every target this
controller has seeded, without waiting for another commit run there
([USAGE.md](USAGE.md#status-logs-and-the-state-folder)). Neither removes a tree whose run
still holds its fence or output lease, or one whose controller may still be seeding it, and
remrun only ever removes `<state_root>/work/<id>`. The target checks each removal itself:
`work` and `<id>` must be plain directories (not a symlink, junction or other reparse
point) under the state root, and the owner marker written into the tree when it was made
must match the run's record, so a tree another run made at the same path is refused. A
tree without a marker (made before markers existed, or by a controller running an older
remrun, which also ignores markers) is never removed automatically: it is reported as
`legacy-unmarked` until `remrun clean --work --include-unmarked` removes it. On macOS and
Linux targets the checks and the removal go through directories opened without following
links. Windows has no such calls, so there the checks are made by path and repeated just
before the removal; a process running as the same user with write access to the state root
could still redirect a removal between them.

The Git cache holds one bare repository per project, and a linked worktree is a project of
its own. A commit run marks its own cache as used, then removes up to four that no run has
used for `[logging] git_cache_idle_days`; `remrun clean --work` removes all such caches on
every target it cleans. A
run's tree is a local clone with its own links to the objects or copies of them, so removing
a cache never affects a tree. The next run from that project sends its history again.

A run that would leave a target below `work_min_free_fraction` first drops what earlier runs
left there: this controller's trees kept for more than a day since their run ended, its
cached inputs unused for a day, and every idle Git cache. Trees that are fenced or still
being seeded stay. The disk is then
measured again, and the target is refused only if it is still short.

Each `--input` is kept on the target in an input cache shared by every commit run there:
one file per content, at `<state_root>/work/inputs/<sha256>`. A rerun with the same input,
from any controller, sends nothing; the target copies the cached file into the run's tree.
That copy is a plain file, never a link to the cached one, so a command that changes its
input changes only its own tree. The target hashes the bytes as it copies them: a cached
file whose size or SHA-256 no longer matches its name, or that is a link or not a file at
all, is removed (a link itself, never what it points to) and the input is sent again. A
missing input is streamed into the run's own directory, checked against its SHA-256, and
only then moved into the cache over whatever is there. Each cached file has a lock under
`inputs/.locks/`, held while a run takes the file, publishes it or copies it, and while it is
removed, so two runs sending the same input at once leave one whole, checked file, and a
cleanup never removes a file a run is taking. On Windows another program can hold a cached
file open so that it cannot be replaced; the run then uses its own upload and reports the
file as `input_cache_stuck`. A run waits at most three minutes for another holder of a
cached file's lock; after that it skips the cache for that input, copies its own checked
upload into its tree, and reports `input_cache_bypassed`. The disk check counts an input
twice while the target has not cached it. When a cached input is gone by the time the run reaches it (another
controller's cleanup removed it), the disk is measured again before it is sent, and the
candidate is refused below the floor. Each tree records the cache files it used. The next
commit run from this controller to that target, and `remrun clean --work`, remove a cached
input that no live or kept tree names and that no run has used for
`[logging] failed_log_retention_days`, skipping one a run holds. The target checks the cache
as it checks a tree: `work` and `inputs` must be plain directories under the state root,
and only files named by a SHA-256 are removed. On macOS and Linux targets this goes through
directories opened without following links. On Windows the cache is checked by path again
immediately before each removal, so, as for trees, a process running as the same user with
write access to the state root could still redirect a removal between that check and the
removal.

The command runs in `tree/<your relative directory>` with the target's usual virtual
environment for the project. A declared `[run.bootstrap]` is checked on the target before
anything is written there; when it is not ready, the run sets it up in its private tree
from its own commit's lock inputs, then runs (see
[PROJECT_CONFIG.md](PROJECT_CONFIG.md)). A lock input that git's checkout gives other
bytes (a `.gitattributes` rule) refuses the run on every target (exit 2,
`lock-input-changed-by-checkout`). When the controller loses the setup's reply, the tree
is kept and fenced like a command whose completion is unknown. A run from a clone under the project's
`.worktrees/` folder uses the project's environment and needs no checkout on the target.
Setup refuses an editable install of the project (a `.pth` path or editable
`direct_url.json` pointing into a checkout or a private tree), because that folder is
removed after setup; install the project non-editably or skip it (for `uv sync`,
`--no-install-project`).

Ordinary runs ignore commit fences: a commit run never touches the target's checkout.
On the controller, the run phases that write into a project's local tree (an ordinary
run's preflight and pullback, including a durable run's finalization, and a commit run's
pullback) hold that tree's local-write lock while they re-check each file and write it.
The lock follows the directory's filesystem identity, so every spelling of its path shares
it; on a filesystem that reports no file identity, all project roots on that device share
one lock. Replacing a project directory while a run is writing into it is not covered.
`remrun sync` does not take this lock. When two runs change the
same local file, whichever writes it second sees the first write as a local change: a
pullback keeps the file and saves its own copy as a conflict, and a preflight leaves it,
saves the target's copy in the run's conflict folder and refuses to start the run (exit 2).
Edits by other programs are caught by the same re-check, made just before each write, but
they do not take the lock.

Project files move over SSH as streamed archives: small files up to 64 files and 16 MiB
per call, a larger file in a call of its own. A pulled file must match the target's
post-run listing (size, modification time, mode and SHA-256) before it is written, and it
keeps that time and, from a POSIX target, that mode; a target file changed after the
listing is refused. A pushed file replaces a target file only while that file is still
what the listing showed; otherwise the target's file stays and the path is a conflict.
Listings record each file's device and inode beside its size and modification time, and
on POSIX its ctime, which no program can set back; a file above the hash threshold is
identified by these, so a same-size replacement that keeps the modification time is
still caught. Windows has no such change stamp: there a file is identified by its file
index, size and modification time only. When the listing carries a hash, remrun
rechecks it on Windows immediately before replacing or deleting the destination.
An in-place edit that preserves size and modification time can go undetected on
Windows when the file was listed without a hash.

Changes since launch are checked against each side's own listing. A POSIX permission
change can trigger a comparison above the hash threshold because it changes ctime.
If the content hashes match, the existing file stays in place. Helper uploads, git bundle
uploads and downloads, target action and fleet task files, and the copies `sync` saves in
its conflict folder move as single verified file streams instead of archives, outside the
listing checks above.
Pulled files are written only inside directories that already exist under the project,
reached without following links on POSIX controllers. When a pullback stops part-way,
its summary and `transfer_error` event list in `pullback_settled` exactly which files
landed, were already in place, became conflicts, and which one failed.

## Why remote-newer is pulled by default

If the remote has something the local device lacks, likely explanations are:

1. A previous remrun created it and post-run pull failed or was interrupted.
2. The user/agent worked on the remote and Syncthing has not caught up.
3. Syncthing is paused, failed, or behind.
4. The file is remote-only cache/scratch that should have been excluded.

For included files, the safe default is to pull non-conflicting remote-newer files before running. That catches the local device up before the next remote job.

## Deletions

Deletions are dangerous because a missing local file could mean either:

```text
it was intentionally deleted locally
```

or:

```text
it was created remotely and never arrived locally
```

Default policy:

```text
Do not delete unknown remote-only files during pre-run reconciliation.
Propagate deletions only when remrun has previous manifest evidence.
Back up before applying command-caused deletions locally.
```

Before mirroring a deletion, remrun verifies that the originating path is still absent
and the destination still matches its listed hash or file identity. After any backup
and content check, the destination waits for fresh confirmation from the origin
before unlinking. A path recreated on the origin causes a conflict. A changed or
unverifiable destination stays in place
and remrun reports a conflict.

## Active run surface

Default active surface:

```text
all project files
minus global excludes
minus project-specific excludes
```

Default global excludes are in `config/defaults.toml`.

Do not use `.gitignore` as the default exclude list. Many outputs are gitignored but still important.

The global excludes cover version control, virtual environments, language caches and
conventional build caches such as `dist/` and `target/`. `build/` stays included, because
build commands often put their requested product there. Lockfiles such as `uv.lock`,
`Cargo.lock` and `renv.lock` are included too. `config/devices.toml` may add
deployment-wide `[transfer] exclude` patterns ([CONFIGURATION.md](CONFIGURATION.md)).

## Project-specific excludes

A project can narrow the active surface:

```toml
# <project>/do/remrun/remrun.toml

[transfer]
exclude = [
  "data/raw/**",
  "data/vendor/**",
  "scratch/**",
  "results/cache/**",
  "logs/huge/**"
]
```

These paths are ignored by remrun's active reconciliation. Syncthing or project-specific tooling may still handle them.

A pattern matches a path relative to the project root, with `/` between directories,
and is case-sensitive on every OS, controller and target alike. `*` also matches `/`;
`dir/**` covers a directory and everything in it. A pattern containing `\` is a
configuration error, wherever it is set.

## Push guard

Before transferring anything, preflight refuses a push of more than
`[transfer] max_push_files` files or `max_push_mb` MB (defaults in `config/defaults.toml`:
10,000 files and 4,096 MB). It exits 5 with `phase = "preflight"` and a `push_guard`
record listing the directories with the most files and bytes. Usually the fix is a project
exclude for a scratch or cache tree. For a legitimate first sync of a large project, rerun
with `--allow-large-push`, or raise either key in the project's `[transfer]` table.
`remrun plan --probe` reports the push a target would get (`push` in `--json`) and whether
the run would be refused.

## Manifest comparison

Use a staged comparison:

```text
path + type + size + mtime for fast scan
hash smaller or suspicious files
hash conflicted same-path files before declaring conflict
```

A version-1 baseline or durable launch manifest may contain entries with neither
a hash nor an identity. Remrun compares each such
entry to the same side by type, size and modification time. An edit that preserves
those fields can go undetected until a fresh baseline records the file identity.
Version-2 records require a hash or a file identity to verify a mirrored deletion.

Store manifests outside the project tree. Previous manifests allow safe delete detection and smarter remote-newer classification.

## Conflict handling

Before running:

```text
if both local and remote changed the same included file differently:
  abort the current candidate
  save diagnostic metadata outside project tree
  do not mutate either side
  with --auto, try the next candidate under the fallback rules above
```

After running:

```text
if remote output path changed but local path also changed during run:
  do not overwrite local
  save remote version outside project tree
  report conflict
```
