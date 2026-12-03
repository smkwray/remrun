"""Single-file SSH transfers with local pipes in place of the network."""

import base64
import hashlib
import json
import os
import re
import shlex
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from remrun.models import Device
from remrun.transport import (
    _transfer_program,
    MaterializationIdentityError,
    SSHPosixTransport,
    SSHPowerShellTransport,
    TransportError,
)


@pytest.fixture(params=["ssh-posix", "ssh-powershell"])
def transport(request):
    windows = request.param == "ssh-powershell"
    device = Device.from_mapping("winbox" if windows else "macbox", {
        "kind": request.param, "os": "windows" if windows else "posix",
        "shell": "pwsh" if windows else "sh",
    })
    backend = (SSHPowerShellTransport if windows else SSHPosixTransport)(device)
    backend._address = "example.com"
    return backend


def python_argv(command):
    """Recover the target Python invocation from either SSH shell's quoting."""
    if "-EncodedCommand " in command:
        script = base64.b64decode(command.split("-EncodedCommand ")[1]).decode("utf-16-le")
        assert script.startswith("& ") and script.endswith("; exit $LASTEXITCODE")
        args = [arg.replace("''", "'") for arg in re.findall(r"'((?:[^']|'')*)'", script)]
    else:
        args = shlex.split(command)
    assert args[1:3] == ["-S", "-c"]
    return [sys.executable, *args[1:]]


@pytest.mark.parametrize("fault", [None, "corrupt", "truncate"])
def test_push_file_streams_verified_chunks(transport, monkeypatch, tmp_path, fault):
    chunk = bytes(range(256)) * 4096
    source = tmp_path / "source"
    with source.open("wb") as stream:
        for _ in range(3):
            stream.write(chunk)
        stream.write(b"tail")
    source.chmod(0o751)
    destination = tmp_path / "owner's file, with spaces"
    destination.write_bytes(b"previous")

    read_bytes = Path.read_bytes

    def guard(path):
        assert path != source, "buffered the entire source file"
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", guard)
    popen = subprocess.Popen
    writes = []

    def local_receiver(argv, **kwargs):
        proc = popen(python_argv(argv[-1]), **kwargs)
        write = proc.stdin.write
        program = []

        def write_block(data):
            if not program:
                program.append(data)  # The receiver itself travels ahead of the file.
                return write(data)
            assert 0 < len(data) <= 1024 * 1024
            writes.append(len(data))
            if fault == "corrupt" and len(writes) == 1:
                data = bytes([data[0] ^ 1]) + data[1:]
            if fault == "truncate" and len(writes) > 1:
                return len(data)  # Target sees EOF after one complete block.
            return write(data)

        proc.stdin.write = write_block
        return proc

    monkeypatch.setattr(subprocess, "Popen", local_receiver)
    if fault:
        with pytest.raises(MaterializationIdentityError):
            transport.push_file(source, str(destination))
        assert destination.read_bytes() == b"previous"
    else:
        transport.push_file(source, str(destination))
        with source.open("rb") as src, destination.open("rb") as dst:
            expected = hashlib.file_digest(src, "sha256").digest()
            assert hashlib.file_digest(dst, "sha256").digest() == expected
        assert abs(destination.stat().st_mtime_ns - source.stat().st_mtime_ns) < 1000
        if os.name == "posix" and isinstance(transport, SSHPosixTransport):
            assert destination.stat().st_mode & 0o777 == 0o751
    assert sum(writes) == source.stat().st_size
    assert set(tmp_path.iterdir()) == {source, destination}


@pytest.mark.parametrize("fault", [None, "corrupt", "interrupt"])
def test_pull_file_streams_to_verified_temp(transport, monkeypatch, tmp_path, fault):
    data = bytes(range(256)) * 8193
    source = tmp_path / "source"
    source.write_bytes(data)
    source.chmod(0o751)
    destination = tmp_path / "destination"
    destination.write_bytes(b"previous")

    run = subprocess.run

    def local_target(argv, **kwargs):
        command = argv[-1]
        if kwargs.get("capture_output"):
            assert "ReadAllBytes" not in command and not command.startswith("cat ")
            return run(python_argv(command), **kwargs)

        dst = kwargs["stdout"]
        assert destination.read_bytes() == b"previous"  # the bytes land in a stage first
        if isinstance(transport, SSHPowerShellTransport):
            script = base64.b64decode(command.split("-EncodedCommand ")[1]).decode("utf-16-le")
            assert "OpenStandardOutput" in script and "CopyTo" in script
            assert "ReadAllBytes" not in script
        else:
            assert shlex.split(command) == ["cat", str(source)]
        with source.open("rb") as src:
            while block := src.read(65536):
                dst.write(block)
                if fault == "interrupt":
                    return subprocess.CompletedProcess([], 255, stderr=b"disconnected")
            if fault == "corrupt":
                dst.seek(0)
                dst.write(b"x")
        return subprocess.CompletedProcess([], 0, stderr=b"")

    monkeypatch.setattr(subprocess, "run", local_target)
    if fault:
        with pytest.raises(TransportError, match="disconnected|disagree"):
            transport.pull_file(str(source), destination)
        assert destination.read_bytes() == b"previous"
    else:
        transport.pull_file(str(source), destination)
        assert destination.read_bytes() == data
        assert abs(destination.stat().st_mtime_ns - source.stat().st_mtime_ns) < 1000
        if os.name == "posix" and isinstance(transport, SSHPosixTransport):
            assert destination.stat().st_mode & 0o777 == 0o751
    assert set(tmp_path.iterdir()) == {source, destination}


@pytest.mark.parametrize("scenario", ["transient lock", "held lock", "refused"])
def test_windows_rollback_reports_where_the_original_is(tmp_path, scenario):
    """ReplaceFileW error 1177 leaves the original at the backup name and no file at
    the destination. A transient lock on the backup must not leave it that way, and the
    error must say where the original is: restored, still at the backup, or untouched."""
    from remrun.transport import _MATERIALIZE_INPUT_PROG

    destination = tmp_path / "output.bin"
    destination.write_bytes(b"original")
    locked_attempts = {"transient lock": 2, "held lock": 99, "refused": 0}[scenario]
    # Run the receiver as on Windows with the documented 1177 layout (or a plain
    # refusal); the rollback meets a lock.
    injection = f"""
import ctypes, os, sys, time
from types import SimpleNamespace
real_rename = os.rename
attempts = []
def replace(dest, tmp, backup, flags, *unused):
    if {scenario != "refused"}:
        real_rename(dest, backup)
    print('merge flags', flags, file=sys.stderr)
    return 0
def move(source, target, flags=None):
    attempts.append(flags)
    if len(attempts) <= {locked_attempts}:
        if flags is None:
            raise PermissionError('sharing violation')
        return 0
    if flags not in (None, 0) or os.path.lexists(target):
        raise AssertionError('rollback may not replace a destination')
    real_rename(source, target)
    return 1
ctypes.windll = SimpleNamespace(kernel32=SimpleNamespace(ReplaceFileW=replace, MoveFileExW=move))
ctypes.WinError = lambda: OSError('winerror 1177' if not attempts else 'sharing violation')
os.rename = lambda source, target: move(source, target)
time.sleep = lambda seconds: None
"""
    script = injection + _transfer_program(_MATERIALIZE_INPUT_PROG).replace("NT = os.name == 'nt'", "NT = True")
    proc = subprocess.run([sys.executable, "-c", script, str(destination), "3", "", "1", "420"],
                          input=b"new", capture_output=True)
    error = proc.stderr.decode()
    assert proc.returncode and "1177" in error and "merge flags 0" in error
    if scenario == "held lock":
        backup, = tmp_path.glob("*.bak")
        assert not destination.exists() and backup.read_bytes() == b"original"
        assert f"the original remains at {backup}" in error and "sharing violation" in error
        return
    assert destination.read_bytes() == b"original"
    assert not list(tmp_path.glob("*.bak")) and ".bak" not in error
    assert ("the original was restored" if scenario == "transient lock"
            else "the destination is unchanged") in error


def test_early_pipe_close_preserves_receiver_error(transport, tmp_path, monkeypatch):
    source = tmp_path / "file"
    source.write_bytes(b"x" * (4 * 1024 * 1024))
    popen = subprocess.Popen
    monkeypatch.setattr(subprocess, "Popen", lambda argv, **kw: popen(python_argv(argv[-1]), **kw))
    with pytest.raises(TransportError, match=r"(?s)exit 1.*FileExistsError"):
        transport.push_file(source, str(source / "child"))


def test_reclaim_only_abandoned_receiver(tmp_path):
    import time
    from remrun.transport import _MATERIALIZE_INPUT_PROG

    data = b"x" * 1048576
    argv = [sys.executable, "-c", _transfer_program(_MATERIALIZE_INPUT_PROG), str(tmp_path / "out"),
            str(len(data) * 2), ""]
    def start():
        previous = set(tmp_path.iterdir())
        proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL)
        proc.stdin.write(data)
        proc.stdin.flush()
        for _ in range(200):
            for path in set(tmp_path.iterdir()) - previous:
                if path.stat().st_size == len(data):
                    return proc, path
            time.sleep(.01)
        proc.kill()
        proc.wait()
        pytest.fail("receiver did not stage a chunk")

    live, active = start()
    try:
        dead, abandoned = start()
        dead.kill()
        dead.wait()
        dead.stdin.close()
        fresh_proc, fresh = start()
        fresh_proc.kill()
        fresh_proc.wait()
        fresh_proc.stdin.close()
        backup = Path(str(abandoned) + ".bak")
        backup.write_bytes(b"recovery")
        old = time.time() - 7 * 86400
        for path in (active, abandoned, backup):
            os.utime(path, (old, old))
        subprocess.run(argv, input=data * 2, check=True, stdout=subprocess.DEVNULL)
        assert active.exists() and fresh.exists() and backup.read_bytes() == b"recovery"
        assert not abandoned.exists()
    finally:
        live.kill()
        live.wait()
        live.stdin.close()


_READ_GUARD = """
import builtins, sys, types
class Bounded:
    def __init__(self, stream): self.stream = stream
    def read(self, size=-1):
        if not 0 < size <= 1048576: raise AssertionError('unbounded read')
        return self.stream.read(size)
    def __getattr__(self, name): return getattr(self.stream, name)
    def __enter__(self): return self
    def __exit__(self, *exc): self.stream.close()
sys.stdin = types.SimpleNamespace(buffer=Bounded(sys.stdin.buffer))
real_open = builtins.open
def guarded_open(path, mode='r', *args, **kwargs):
    stream = real_open(path, mode, *args, **kwargs)
    return Bounded(stream) if mode == 'rb' else stream
builtins.open = guarded_open
"""


@pytest.mark.parametrize("operation", ["receive", "metadata", "archive"])
def test_target_reads_are_bounded(tmp_path, operation):
    import io
    import tarfile

    from remrun.transport import (
        _GET_FILE_METADATA_PROG, _MATERIALIZE_INPUT_PROG, _TAR_EXTRACT_PROG, _stdin_header,
    )

    path = tmp_path / "payload"
    data = bytes(range(256)) * 8193
    path.write_bytes(data)
    if operation == "metadata":
        program, args, stdin = _GET_FILE_METADATA_PROG, [str(path)], b""
    elif operation == "receive":
        program, args, stdin = _transfer_program(_MATERIALIZE_INPUT_PROG), [str(path), str(len(data)), ""], data
    else:
        root = tmp_path / "extracted"
        program, args = _transfer_program(_TAR_EXTRACT_PROG), []
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as tf:
            tf.add(path, arcname=path.name)
        item = {"size": len(data), "mtime_ns": 1, "mode": 0o644, "plan": None,
                "sha256": hashlib.sha256(data).hexdigest()}
        stdin = _stdin_header({"root": str(root), "items": {path.name: item}}) + archive.getvalue()
    proc = subprocess.run([sys.executable, "-c", _READ_GUARD + program, *args],
                          input=stdin, capture_output=True)
    assert proc.returncode == 0, proc.stderr.decode()
    if operation == "archive":
        assert (root / path.name).read_bytes() == data


def test_powershell_quotes_smart_apostrophes():
    from remrun.transport import _ps_squote
    for quote in "'‘’‚‛":
        assert _ps_squote(f"owner{quote}s file.bin") == f"'owner{quote}{quote}s file.bin'"


@pytest.mark.parametrize("edit", [b"edited", b"remote"])
def test_ssh_pull_preserves_concurrent_delivery(transport, tmp_path, monkeypatch, edit):
    from remrun.transport import PullConflict

    dest = tmp_path / "dest"
    source = tmp_path / "source"
    dest.write_bytes(b"before")
    source.write_bytes(b"remote")
    original_mtime = dest.stat().st_mtime_ns
    def remote_metadata(address, command, input_bytes):
        return subprocess.run(python_argv(command), input=input_bytes, capture_output=True)

    def download(remote_path, target):
        target.write(Path(remote_path).read_bytes())
        dest.write_bytes(edit)
        os.utime(dest, ns=(original_mtime, original_mtime))

    monkeypatch.setattr(transport, "_remote", remote_metadata)
    monkeypatch.setattr(transport, "_download_to", download)
    if edit == b"remote":
        assert transport.pull_file(str(source), dest) == "skipped"
    else:
        with pytest.raises(PullConflict):
            transport.pull_file(str(source), dest)
    assert dest.read_bytes() == edit and dest.stat().st_mtime_ns == original_mtime


def _local_pipe_posix() -> SSHPosixTransport:
    """The production POSIX backend with a local shell in place of SSH."""
    device = Device.from_mapping("macbox", {
        "kind": "ssh-posix", "os": "posix", "shell": "sh", "remote_python": sys.executable,
    })
    backend = SSHPosixTransport(device)
    backend._address = "example.com"
    backend._ssh_base = lambda _address: ["/bin/sh", "-c"]
    return backend


def test_batch_commands_stay_within_the_windows_command_line(tmp_path):
    """Windows OpenSSH may run a command through cmd.exe (8191 characters). A full
    batch of long nested paths must not lengthen the command: the paths travel on
    stdin, and so does the program."""
    from remrun.transport import _WINDOWS_REMOTE_COMMAND_LINE_LIMIT

    backend = SSHPowerShellTransport(Device.from_mapping("winbox", {
        "kind": "ssh-powershell", "os": "windows", "shell": "pwsh",
    }))
    backend._address = "example.com"
    names = [f"results/{'nested-output-directory/' * 4}run-{i:03d}-{'x' * 48}.csv" for i in range(64)]
    commands, streams = [], []
    command = backend._python_command

    def recorded(*args):
        commands.append(command(*args))
        return commands[-1]

    # A local sink in place of SSH: it swallows the request and answers nothing.
    sink = tmp_path / "stdin"
    backend._ssh_base = lambda _address: ["/bin/sh", "-c", f"cat > '{sink}'", "sh"]
    backend._python_command = recorded
    for name in names:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(b"x")
    with pytest.raises(TransportError):
        backend.push_files(tmp_path, "C:\\remote", names, expected={})
    streams.append(sink.read_bytes())
    (tmp_path / "back").mkdir()
    with pytest.raises(TransportError):
        backend.pull_files("C:\\remote", tmp_path / "back", names, destinations={})
    streams.append(sink.read_bytes())
    assert len(commands) == 2
    for command, stream in zip(commands, streams):
        assert len(command) <= _WINDOWS_REMOTE_COMMAND_LINE_LIMIT
        script = base64.b64decode(command.split("-EncodedCommand ")[1]).decode("utf-16-le")
        assert "nested-output-directory" not in script
        assert names[-1].encode() in stream  # the paths went on stdin instead


def test_batch_push_refuses_a_linked_parent(tmp_path):
    """A link in the target tree must not carry a batched write outside it."""
    local, remote, outside = tmp_path / "local", tmp_path / "remote", tmp_path / "outside"
    (local / "sub").mkdir(parents=True)
    (local / "a.txt").write_text("a")
    (local / "sub" / "b.txt").write_text("b")
    remote.mkdir()
    outside.mkdir()
    (remote / "sub").symlink_to(outside, target_is_directory=True)
    with pytest.raises(TransportError, match="link"):
        _local_pipe_posix().push_files(local, str(remote), ["a.txt", "sub/b.txt"], expected={})
    assert list(outside.iterdir()) == []


def test_batch_pull_refuses_a_linked_parent(tmp_path):
    remote, outside, local = tmp_path / "remote", tmp_path / "outside", tmp_path / "local"
    remote.mkdir()
    outside.mkdir()
    (remote / "a.txt").write_text("a")
    (outside / "secret.txt").write_text("not part of the tree")
    from remrun.manifest import build_manifest
    from remrun.transport import PullDestination

    listed = {**build_manifest(remote, [], hash_below_bytes=1 << 20),
              "sub/secret.txt": build_manifest(outside, [], hash_below_bytes=1 << 20)["secret.txt"]}
    local.mkdir()
    with pytest.raises(TransportError, match="link"):
        _local_pipe_posix().pull_files(
            str(remote), local, ["a.txt", "sub/secret.txt"],
            destinations={rel: PullDestination(None, incoming=entry) for rel, entry in listed.items()},
        )
    assert not (local / "sub").exists()


def test_batch_push_accepts_only_requested_members(tmp_path, monkeypatch):
    import io
    import tarfile

    import remrun.transport as transport_mod

    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    for name in ("a.txt", "b.txt"):
        (local / name).write_text(name)

    from contextlib import contextmanager

    @contextmanager
    def smuggle(root, items):
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode="w") as tf:
            for rel in ["a.txt", "extra.txt", "b.txt"]:
                payload = b"extra" if rel == "extra.txt" else (root / rel).read_bytes()
                info = tarfile.TarInfo(rel)
                info.size = len(payload)
                tf.addfile(info, io.BytesIO(payload))
        data.seek(0)
        yield data

    monkeypatch.setattr(transport_mod, "_tar_source", smuggle)
    with pytest.raises(TransportError, match="unrequested archive member: extra.txt"):
        _local_pipe_posix().push_files(local, str(remote), ["a.txt", "b.txt"], expected={})
    assert not (remote / "extra.txt").exists()


def test_batch_push_keeps_a_target_file_that_changed_after_the_plan(tmp_path):
    from remrun.manifest import build_manifest

    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    for name in ("a.txt", "b.txt", "c.txt"):
        (local / name).write_text(f"local {name}")
    (remote / "a.txt").write_text("planned")
    (remote / "b.txt").write_text("planned")
    plan = build_manifest(remote, [], hash_below_bytes=1 << 30)
    (remote / "a.txt").write_text("edited!")  # Another writer, after the plan.
    (remote / "c.txt").write_text("appeared")

    outcomes = _local_pipe_posix().push_files(
        local, str(remote), ["a.txt", "b.txt", "c.txt"], expected=plan,
    )
    assert outcomes == {"a.txt": "conflict", "b.txt": "pushed", "c.txt": "conflict"}
    assert (remote / "a.txt").read_text() == "edited!"
    assert (remote / "b.txt").read_text() == "local b.txt"
    assert (remote / "c.txt").read_text() == "appeared"
    assert sorted(path.name for path in remote.iterdir()) == ["a.txt", "b.txt", "c.txt"]


def _stage_owner():
    """The target-side ownership helpers, as the receivers run them on this host."""

    namespace: dict = {}
    exec(_transfer_program(""), namespace)
    return namespace


def _stage_name(host, boot, pid, start):
    return f".remrun-stage-{host}-{boot}-{pid}-{start}-{'0' * 32}.tmp"


def test_stage_owner_is_gone_only_when_proved():
    """A stage is reclaimable only when its writer is provably gone: a later boot of
    the same machine, no such pid, or a pid that now names a process started at
    another time. Another or an unidentified machine, or a live writer, keeps it."""
    lib = _stage_owner()
    lib["HOST"], lib["BOOT"] = "a" * 16, "b" * 16
    live = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    try:
        start = lib["started"](live.pid)
        assert start
        mine, other = ("a" * 16, "b" * 16), ("c" * 16, "b" * 16)
        assert not lib["abandoned"](_stage_name(*mine, live.pid, start))
        assert lib["abandoned"](_stage_name(*mine, live.pid, start + 1))  # pid reused
        assert lib["abandoned"](_stage_name(*mine, dead.pid, 0))
        assert lib["abandoned"](_stage_name("a" * 16, "d" * 16, live.pid, start))  # rebooted
        assert not lib["abandoned"](_stage_name(*other, dead.pid, 0))  # same name, other host
        assert not lib["abandoned"](_stage_name("0", "b" * 16, dead.pid, 0))
        assert not lib["abandoned"](_stage_name(*mine, live.pid, 0))  # start unknown
    finally:
        live.kill()
        live.wait()


def test_batch_push_reclaims_abandoned_stages(tmp_path):
    """An interrupted archive receive leaves a stage behind; the next receive into
    that directory removes it once it is a day old and its writer is gone."""
    import time

    lib = _stage_owner()
    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    for name in ("a.txt", "b.txt"):
        (local / name).write_text(name)
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    abandoned = remote / _stage_name(lib["HOST"], lib["BOOT"], dead.pid, 0)
    held = remote / _stage_name(lib["HOST"], lib["BOOT"], os.getpid(), lib["started"](os.getpid()))
    for stage in (abandoned, held):
        stage.write_bytes(b"partial")
        old = time.time() - 2 * 86400
        os.utime(stage, (old, old))

    _local_pipe_posix().push_files(local, str(remote), ["a.txt", "b.txt"], expected={})
    assert sorted(path.name for path in remote.iterdir()) == sorted(["a.txt", "b.txt", held.name])


def test_receivers_reclaim_stages_left_by_earlier_versions():
    """Earlier receivers named stages without a full owner. One naming this host and a
    pid is reclaimed once that pid is gone and never while it lives; any other only
    once last touched before this machine booted."""
    import socket
    import time

    lib = _stage_owner()
    host = hashlib.sha256(socket.gethostname().encode()).hexdigest()[:16]
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    lib["booted"] = lambda: time.time() - 10 * 86400
    before_boot, since_boot = time.time() - 11 * 86400, time.time() - 2 * 86400
    assert lib["abandoned"](f".remrun-input-{host}-{dead.pid}-{'1' * 32}.tmp", since_boot)
    assert not lib["abandoned"](f".remrun-input-{host}-{os.getpid()}-{'2' * 32}.tmp", before_boot)
    for name in (".remrun-input-ab12cd_3.tmp", ".remrun-tar-ab12cd_3.tmp",
                 f".remrun-tar-{'3' * 32}.tmp", f".remrun-input-{'f' * 16}-{dead.pid}-{'4' * 32}.tmp"):
        assert lib["abandoned"](name, before_boot) and not lib["abandoned"](name, since_boot)
    assert not lib["abandoned"](f".remrun-input-{host}-{dead.pid}-{'5' * 32}.tmp.bak", before_boot)


def test_a_live_earlier_receivers_stage_survives_a_new_receive(tmp_path):
    """During a rollout an earlier receiver still writes its stage and has set its
    mtime to the payload's, from before this boot. A new receive in that directory
    must leave it: its writer's pid is alive, and its ctime shows it was just touched."""
    import socket

    from remrun.transport import _MATERIALIZE_INPUT_PROG

    boot = _stage_owner()["booted"]()
    host = hashlib.sha256(socket.gethostname().encode()).hexdigest()[:16]
    live = [f".remrun-input-{host}-{os.getpid()}-{'1' * 32}.tmp", ".remrun-tar-ab12cd_3.tmp"]
    for name in live:
        (tmp_path / name).write_bytes(b"partial")
        os.utime(tmp_path / name, (boot - 3 * 86400, boot - 3 * 86400))
    subprocess.run([sys.executable, "-c", _transfer_program(_MATERIALIZE_INPUT_PROG), str(tmp_path / "out"), "1", ""],
                   input=b"x", check=True, stdout=subprocess.DEVNULL)
    assert {path.name for path in tmp_path.iterdir()} == {"out", *live}


@pytest.mark.parametrize("case", ["short length", "signed length", "truncated", "oversized",
                                  "inflates past the cap", "trailing bytes"])
def test_program_loader_takes_exactly_one_bounded_frame(case):
    """The loader runs a program only from one exact frame: eight digits, a newline and
    that many bytes of one complete zlib stream that inflates within its cap."""
    import zlib

    from remrun.transport import _PROGRAM_REFUSED, _STDIN_PROGRAM, _program_bytes

    assert subprocess.run([sys.executable, "-S", "-c", _STDIN_PROGRAM],
                          input=_program_bytes("print('ran')"), capture_output=True).stdout == b"ran\n"
    body = zlib.compress(b"print('ran')")
    stdin = {
        "short length": b"%d\n" % len(body) + body,
        "signed length": b"+%07d\n" % len(body) + body,
        "truncated": b"%08d\n" % (len(body) + 10) + body,
        "oversized": b"99999999\n" + body,
        "inflates past the cap": (lambda bomb: b"%08d\n" % len(bomb) + bomb)(
            zlib.compress(b"#" * (5 * 1024 * 1024), 9)),
        "trailing bytes": b"%08d\n" % (len(body) + 3) + body + b"xyz",
    }[case]
    proc = subprocess.run([sys.executable, "-S", "-c", _STDIN_PROGRAM], input=stdin,
                          capture_output=True)
    assert proc.returncode == _PROGRAM_REFUSED and proc.stdout == b""


def test_transfer_header_requires_the_exact_frame(tmp_path):
    from remrun.transport import _TAR_CREATE_PROG

    request = json.dumps({"root": str(tmp_path), "paths": []}).encode()
    for stdin in (b"%d\n" % len(request) + request, b"%08d\n" % (len(request) + 1) + request):
        proc = subprocess.run([sys.executable, "-c", _transfer_program(_TAR_CREATE_PROG)], input=stdin,
                              capture_output=True)
        assert proc.returncode and b"transfer frame" in proc.stderr


@pytest.mark.parametrize("direction", ["push", "pull"])
def test_archives_stream_through_bounded_controller_memory(tmp_path, direction):
    """A batch is streamed, never held whole: controller memory stays near the chunk
    size however large the archive is."""
    import tracemalloc

    from remrun.manifest import build_manifest
    from remrun.transport import PullDestination

    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    for name in ("a.bin", "b.bin"):
        (src / name).write_bytes(os.urandom(12 * 1024 * 1024))
    backend = _local_pipe_posix()
    tracemalloc.start()
    try:
        if direction == "push":
            outcomes = backend.push_files(src, str(dst), ["a.bin", "b.bin"], expected={})
        else:
            listed = build_manifest(src, [], hash_below_bytes=1 << 30)
            outcomes = backend.pull_files(str(src), dst, ["a.bin", "b.bin"], destinations={
                rel: PullDestination(None, incoming=entry) for rel, entry in listed.items()
            })
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert set(outcomes.values()) == {"pushed" if direction == "push" else "pulled"}
    assert all((dst / name).read_bytes() == (src / name).read_bytes() for name in ("a.bin", "b.bin"))
    assert peak < 8 * 1024 * 1024


@pytest.mark.parametrize("case", ["small", "large", "identical"])
def test_single_and_large_pushes_keep_a_target_edit_made_after_listing(tmp_path, monkeypatch, case):
    """A push alone in its batch, small or above the batch budget, replaces the target
    file only while it is still what the listing saw, and reports an identical one."""
    import remrun.transport as transport_mod
    from remrun.manifest import build_manifest

    monkeypatch.setattr(transport_mod, "MAX_BATCH_BYTES", 1024)
    size = 4096 if case == "large" else 16
    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    (local / "a.bin").write_bytes(b"L" * size)
    (remote / "a.bin").write_bytes(b"R" * size)
    listed = build_manifest(remote, [], hash_below_bytes=1 << 30)
    after = b"L" * size if case == "identical" else b"E" * size
    (remote / "a.bin").write_bytes(after)  # another writer, after the listing

    outcomes = _local_pipe_posix().push_files(local, str(remote), ["a.bin"], expected=listed)
    assert outcomes == {"a.bin": "skipped" if case == "identical" else "conflict"}
    assert (remote / "a.bin").read_bytes() == after


@pytest.mark.parametrize("how", ["in place", "renamed over"])
def test_push_never_replaces_an_unhashed_target_swapped_after_listing(tmp_path, how):
    """A planned target file above the hash cap is known by its listed identity. One
    replaced after the listing with the same size and mtime is kept: a conflict."""
    from remrun.manifest import build_manifest

    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    (local / "big.bin").write_bytes(b"L" * 4096)
    target = remote / "big.bin"
    target.write_bytes(b"R" * 4096)
    listed = build_manifest(remote, [], hash_below_bytes=1)
    assert listed["big.bin"].sha256 is None and listed["big.bin"].identity
    mtime = target.stat().st_mtime_ns
    if how == "in place":
        target.write_bytes(b"E" * 4096)
    else:
        (remote / "new").write_bytes(b"E" * 4096)
        (remote / "new").replace(target)
    os.utime(target, ns=(mtime, mtime))

    outcomes = _local_pipe_posix().push_files(local, str(remote), ["big.bin"], expected=listed)
    assert outcomes == {"big.bin": "conflict"} and target.read_bytes() == b"E" * 4096


@pytest.mark.parametrize("target", ["unchanged", "edited, mtime restored", "already pushed"])
def test_push_never_overwrites_a_target_its_old_listing_cannot_prove(tmp_path, target):
    """A listing recorded before identities existed names an unhashed target by size
    and mtime only. Hashing the target now cannot prove it is the version listed back
    then (a same-size edit with the mtime restored looks the same), so it is never
    overwritten: a conflict, unless it already holds the pushed bytes."""
    from dataclasses import replace

    from remrun.manifest import build_manifest

    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    (local / "big.bin").write_bytes(b"L" * 4096)
    path = remote / "big.bin"
    path.write_bytes(b"R" * 4096)
    listed = {rel: replace(entry, identity=None)
              for rel, entry in build_manifest(remote, [], hash_below_bytes=1).items()}
    mtime = path.stat().st_mtime_ns
    if target == "edited, mtime restored":
        path.write_bytes(b"E" * 4096)
        os.utime(path, ns=(mtime, mtime))
    elif target == "already pushed":
        path.write_bytes(b"L" * 4096)
    before = path.read_bytes()

    outcomes = _local_pipe_posix().push_files(local, str(remote), ["big.bin"], expected=listed)
    assert outcomes == {"big.bin": "skipped" if target == "already pushed" else "conflict"}
    assert path.read_bytes() == before
@pytest.mark.parametrize("direction", ["push", "pull"])
def test_a_file_from_before_1970_keeps_its_mtime(tmp_path, direction):
    """A pre-epoch modification time is negative and valid: archives carry it exactly
    and the pull's check against the listing accepts it."""
    from remrun.manifest import build_manifest
    from remrun.transport import PullDestination

    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    (src / "old.txt").write_text("from the sixties")
    before_1970 = -86_400 * 365 * 3 * 1_000_000_000 + 123
    os.utime(src / "old.txt", ns=(before_1970, before_1970))
    backend = _local_pipe_posix()
    if direction == "push":
        outcomes = backend.push_files(src, str(dst), ["old.txt"], expected={})
    else:
        listed = build_manifest(src, [], hash_below_bytes=1 << 20)
        outcomes = backend.pull_files(str(src), dst, ["old.txt"], destinations={
            "old.txt": PullDestination(None, incoming=listed["old.txt"]),
        })
    assert set(outcomes.values()) == {"pushed" if direction == "push" else "pulled"}
    assert (dst / "old.txt").stat().st_mtime_ns == before_1970


def _local_pipe_runner(kind: str):
    """Either SSH backend with a local shell for SSH, running the target runner here."""
    windows = kind == "ssh-powershell"
    device = Device.from_mapping("winbox" if windows else "macbox", {
        "kind": kind, "os": "windows" if windows else "posix",
        "shell": "pwsh" if windows else "sh", "remote_python": sys.executable,
    })
    backend = (SSHPowerShellTransport if windows else SSHPosixTransport)(device)
    backend._address = "example.com"
    backend._ssh_base = lambda _address, connect_timeout=None: ["/bin/sh", "-c"]
    return backend


@pytest.mark.parametrize("kind", ["ssh-posix", "ssh-powershell"])
def test_runner_listing_refuses_a_root_that_is_not_a_directory(tmp_path, kind):
    """A project root replaced by a regular file is not an empty tree: listing it fails.
    A missing root and a genuinely empty directory still list as empty."""
    backend = _local_pipe_runner(kind)
    (tmp_path / "root").write_text("not a directory")
    with pytest.raises(TransportError, match="exists but is not a directory"):
        backend.manifest(str(tmp_path / "root"), [], 0)
    (tmp_path / "empty").mkdir()
    assert backend.manifest(str(tmp_path / "empty"), [], 0) == {}
    assert backend.manifest(str(tmp_path / "absent"), [], 0) == {}


def test_directory_probe_says_directory_not_just_exists(tmp_path):
    backend = _local_pipe_posix()
    (tmp_path / "file").write_text("x")
    assert backend.remote_path_exists(str(tmp_path / "file"))
    assert not backend.remote_dir_exists(str(tmp_path / "file"))
    assert backend.remote_dir_exists(str(tmp_path))
    assert not backend.remote_dir_exists(str(tmp_path / "absent"))


@pytest.mark.parametrize(("answer", "present"), [
    ("__REMRUN_EXISTS__", True), ("__REMRUN_NOT_DIRECTORY__", False), ("__REMRUN_ABSENT__", False),
])
def test_powershell_directory_probe_asks_for_a_container(answer, present):
    backend = SSHPowerShellTransport(Device.from_mapping("winbox", {
        "kind": "ssh-powershell", "os": "windows", "shell": "pwsh",
    }))
    backend._address = "example.com"
    scripts = []

    def remote(_address, script, **_kwargs):
        scripts.append(script)
        return subprocess.CompletedProcess([], 0, answer.encode(), b"")

    backend._ps_remote = remote
    assert backend.remote_dir_exists("C:\\\\work\\\\project") is present
    assert "PSIsContainer" in scripts[-1]
    backend.remote_path_exists("C:\\\\work\\\\project")
    assert "PSIsContainer" not in scripts[-1]


@pytest.mark.parametrize("change", ["chmod to the same mode", "same bytes renamed over"])
def test_a_hashed_member_is_not_refused_for_an_unstable_identity(tmp_path, change):
    """Inode and ctime can move for identical bytes. For a member listed with a hash,
    the hash proves the content on arrival, so such a change is not a refusal; an
    unhashed member is still held to its identity."""
    from remrun.manifest import build_manifest
    from remrun.transport import PullDestination

    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    for name in ("hashed.txt", "unhashed.bin"):
        (src / name).write_bytes(b"x" * (10 if name == "hashed.txt" else 4096))
    listed = build_manifest(src, [], hash_below_bytes=100)
    assert listed["hashed.txt"].sha256 and listed["unhashed.bin"].sha256 is None
    for name in ("hashed.txt", "unhashed.bin"):
        path = src / name
        if change == "chmod to the same mode":
            path.chmod(stat.S_IMODE(path.stat().st_mode))
        else:
            mtime = path.stat().st_mtime_ns
            (src / "copy").write_bytes(path.read_bytes())
            os.utime(src / "copy", ns=(mtime, mtime))
            (src / "copy").replace(path)

    def pull(name):
        return _local_pipe_posix().pull_files(str(src), dst, [name], destinations={
            name: PullDestination(None, incoming=listed[name]),
        })

    assert pull("hashed.txt") == {"hashed.txt": "pulled"}
    assert (dst / "hashed.txt").read_bytes() == b"x" * 10
    with pytest.raises(TransportError, match="changed after it was listed"):
        pull("unhashed.bin")


@pytest.mark.parametrize("edit", [b"edited", b"remote"])
def test_retry_rechecks_destination(tmp_path, monkeypatch, edit):
    import remrun.transport as transport_mod
    from remrun.manifest import build_manifest
    from remrun.transport import PullDestination

    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    dest = local / "report.txt"
    dest.write_bytes(b"before")
    (remote / dest.name).write_bytes(b"remote")
    saved = tmp_path / "conflict" / dest.name
    binding = PullDestination(build_manifest(local, [], hash_below_bytes=100)[dest.name], saved,
                              incoming=build_manifest(remote, [], hash_below_bytes=100)[dest.name])
    replace = os.replace
    attempts = []

    def fail_first(src, dst, **kwargs):
        if Path(dst).name == dest.name and not attempts:
            attempts.append(dst)
            raise PermissionError("sharing violation")
        return replace(src, dst, **kwargs)

    monkeypatch.setattr(os, "replace", fail_first)
    monkeypatch.setattr(transport_mod, "_is_retryable_windows_replace_error",
                        lambda exc: isinstance(exc, PermissionError))
    monkeypatch.setattr(transport_mod.time, "sleep", lambda delay: dest.write_bytes(edit))
    result = _local_pipe_posix().pull_files(str(remote), local, [dest.name],
                                            destinations={dest.name: binding})
    assert attempts and result[dest.name] == ("skipped" if edit == b"remote" else "conflict")
    assert dest.read_bytes() == edit
    if edit == b"edited":
        assert saved.read_bytes() == b"remote"
    else:
        assert not saved.exists()


def test_add_retry_rechecks_destination_parent(tmp_path, monkeypatch):
    """A locked rename must recheck a parent that became a link during backoff."""
    import remrun.transport as transport_mod
    from remrun.manifest import build_manifest
    from remrun.transport import PullDestination, TransferIncomplete

    local, remote = tmp_path / "local", tmp_path / "remote"
    (local / "sub").mkdir(parents=True)
    (remote / "sub").mkdir(parents=True)
    rel = "sub/new.txt"
    (remote / rel).write_bytes(b"remote")
    listed = build_manifest(remote, [], hash_below_bytes=100)
    moved = tmp_path / "moved"
    original_rename = os.rename

    def share_violation(src, dst):
        if not moved.exists():
            raise PermissionError("sharing violation")
        return original_rename(src, dst)

    def link_parent(delay):
        original_rename(local / "sub", moved)
        (local / "sub").symlink_to(moved, target_is_directory=True)

    # Exercise Windows by-name publication through the regular archive pull.
    monkeypatch.setattr(transport_mod._LocalDir, "__enter__", lambda d: d)
    monkeypatch.setattr(os, "rename", share_violation)
    monkeypatch.setattr(transport_mod, "_is_retryable_windows_replace_error",
                        lambda exc: isinstance(exc, PermissionError))
    monkeypatch.setattr(transport_mod.time, "sleep", link_parent)
    with pytest.raises(TransferIncomplete, match="crosses a link"):
        _local_pipe_posix().pull_files(str(remote), local, [rel], destinations={
            rel: PullDestination(None, incoming=listed[rel]),
        })
    assert moved.is_dir() and not (moved / "new.txt").exists()


def test_hashed_push_rechecks_before_replacement(tmp_path, monkeypatch):
    import remrun.transport as transport
    from remrun.manifest import build_manifest

    local, remote = tmp_path / "local", tmp_path / "remote"
    local.mkdir()
    remote.mkdir()
    (local / "report").write_bytes(b"incoming")
    target = remote / "report"
    target.write_bytes(b"before")
    expected = build_manifest(remote, [], hash_below_bytes=100)
    # Inject the concurrent write immediately after the receiver's first content check.
    edit = """
original_state = planned_state
def planned_state(*args):
    result = original_state(*args)
    if result == 'matched':
        path = os.path.join(root, 'report')
        mtime = os.stat(path).st_mtime_ns
        with open(path, 'wb') as changed:
            changed.write(b'edited')
        os.utime(path, ns=(mtime, mtime))
    return result
"""
    monkeypatch.setattr(transport, "_TAR_EXTRACT_PROG", edit + transport._TAR_EXTRACT_PROG)
    outcomes = _local_pipe_posix().push_files(local, str(remote), ["report"], expected=expected)
    assert outcomes == {"report": "conflict"} and target.read_bytes() == b"edited"
