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

        def write_block(data):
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
