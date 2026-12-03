"""Single-file SSH transfers with local pipes in place of the network."""

import base64
import hashlib
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from remrun.models import Device
from remrun.transport import (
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
        assert Path(dst.name) != destination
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
        with pytest.raises(TransportError, match="disconnected|digest"):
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
    script = injection + _MATERIALIZE_INPUT_PROG.replace("NT = os.name == 'nt'", "NT = True")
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
    argv = [sys.executable, "-c", _MATERIALIZE_INPUT_PROG, str(tmp_path / "out"),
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
    from remrun.transport import (
        _GET_FILE_METADATA_PROG, _MATERIALIZE_INPUT_PROG, _TAR_EXTRACT_PROG,
        _stdin_header, _tar_bytes_from_local,
    )

    path = tmp_path / "payload"
    data = bytes(range(256)) * 8193
    path.write_bytes(data)
    if operation == "metadata":
        program, args, stdin = _GET_FILE_METADATA_PROG, [str(path)], b""
    elif operation == "receive":
        program, args, stdin = _MATERIALIZE_INPUT_PROG, [str(path), str(len(data)), ""], data
    else:
        root = tmp_path / "extracted"
        program, args = _TAR_EXTRACT_PROG, []
        stdin = (_stdin_header({"root": str(root), "paths": {path.name: None}})
                 + _tar_bytes_from_local(tmp_path, [path.name]))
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

    def download(remote_path, tmp):
        tmp.write_bytes(Path(remote_path).read_bytes())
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


def test_batch_commands_stay_within_the_windows_command_line():
    """Windows OpenSSH may run a command through cmd.exe (8191 characters). A full
    batch of long nested paths must not lengthen the command: the paths travel on
    stdin."""
    import json
    import tempfile

    from remrun.transport import _WINDOWS_REMOTE_COMMAND_LINE_LIMIT

    backend = SSHPowerShellTransport(Device.from_mapping("winbox", {
        "kind": "ssh-powershell", "os": "windows", "shell": "pwsh",
    }))
    backend._address = "example.com"
    names = [f"results/{'nested-output-directory/' * 4}run-{i:03d}-{'x' * 48}.csv" for i in range(64)]
    commands = []

    def remote(argv, input_bytes=None, timeout=None, on_stdout=None):
        commands.append(argv[-1])
        return subprocess.CompletedProcess(argv, 0, json.dumps(dict.fromkeys(names, "pushed")).encode())

    backend._run = remote
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for name in names:
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_bytes(b"x")
        backend.push_files(root, "C:\\remote", names, expected={})
        with pytest.raises(TransportError):  # The stub returns no archive.
            backend.pull_files("C:\\remote", root / "back", names)
    assert len(commands) == 2
    for command in commands:
        assert len(command) <= _WINDOWS_REMOTE_COMMAND_LINE_LIMIT
        script = base64.b64decode(command.split("-EncodedCommand ")[1]).decode("utf-16-le")
        assert "nested-output-directory" not in script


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
    (remote / "sub").symlink_to(outside, target_is_directory=True)
    with pytest.raises(TransportError, match="link"):
        _local_pipe_posix().pull_files(str(remote), local, ["a.txt", "sub/secret.txt"])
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

    def smuggle(root, rel_paths):
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode="w") as tf:
            for rel in ["a.txt", "extra.txt", "b.txt"]:
                payload = b"extra" if rel == "extra.txt" else (root / rel).read_bytes()
                info = tarfile.TarInfo(rel)
                info.size = len(payload)
                tf.addfile(info, io.BytesIO(payload))
        return data.getvalue()

    monkeypatch.setattr(transport_mod, "_tar_bytes_from_local", smuggle)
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
    from remrun.transport import _TRANSFER_LIB

    namespace: dict = {}
    exec(_TRANSFER_LIB, namespace)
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


def test_receivers_reclaim_stages_left_by_earlier_versions(tmp_path):
    """Earlier receivers named stages without a full owner. One that names this host and
    a pid that is gone, or that was last written before this machine booted, is
    reclaimed; a recovery backup and one a live writer may still hold are kept."""
    import socket
    import time

    from remrun.transport import _MATERIALIZE_INPUT_PROG

    lib = _stage_owner()
    host = hashlib.sha256(socket.gethostname().encode()).hexdigest()[:16]
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    boot = lib["booted"]()
    assert boot is not None
    live = f".remrun-input-{host}-{os.getpid()}-{'4' * 32}.tmp"
    stages = {
        f".remrun-input-{host}-{dead.pid}-{'1' * 32}.tmp": time.time() - 2 * 86400,
        f".remrun-input-{host}-{os.getpid()}-{'2' * 32}.tmp": boot - 120,
        ".remrun-input-ab12cd_3.tmp": boot - 120,
        ".remrun-tar-ab12cd_3.tmp": boot - 120,
        f".remrun-tar-{'3' * 32}.tmp": boot - 120,
    }
    backup = f".remrun-input-{host}-{dead.pid}-{'5' * 32}.tmp.bak"
    for name, mtime in [*stages.items(), (backup, 1.0)]:
        (tmp_path / name).write_bytes(b"partial")
        os.utime(tmp_path / name, (mtime, mtime))

    subprocess.run([sys.executable, "-c", _MATERIALIZE_INPUT_PROG, str(tmp_path / "out"), "1", ""],
                   input=b"x", check=True, stdout=subprocess.DEVNULL)
    assert {path.name for path in tmp_path.iterdir()} == {"out", backup}
    # A live writer's stage, written since this boot, is never reclaimed.
    lib["booted"] = lambda: time.time() - 10 * 86400
    assert not lib["abandoned"](live, time.time() - 2 * 86400)
    assert lib["abandoned"](live, time.time() - 11 * 86400)
