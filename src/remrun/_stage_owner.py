"""Process ownership shared by controller scratch and standalone transfer programs."""

import hashlib
import os
import struct
import sys

PROTOCOL = 1
NT = os.name == 'nt'


# A stage is owned by host, boot, pid and process start time, all in its name. It is
# reclaimed only when that owner is provably gone: same machine and a later boot, or
# no such pid, or the pid now names a process that started at another time. A stage
# from another or an unidentified machine is never reclaimed here.
def _read(path, size=64):
    try:
        with open(path, 'rb') as f:
            return f.read(size).strip()
    except OSError:
        return b''


def _machine():
    value = _read('/etc/machine-id') or _read('/var/lib/dbus/machine-id')
    try:
        import ctypes
        if not value and sys.platform == 'darwin':
            raw = ctypes.create_string_buffer(16)
            if ctypes.CDLL(None).gethostuuid(raw, (ctypes.c_long * 2)()) == 0:
                value = raw.raw
        if not value and NT:
            import winreg
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r'SOFTWARE\Microsoft\Cryptography',
                                0, winreg.KEY_READ | 0x100) as key:
                value = str(winreg.QueryValueEx(key, 'MachineGuid')[0]).encode()
    except Exception:
        pass
    return value


def _token(value):
    return hashlib.sha256(value).hexdigest()[:16] if value else '0'


def started(pid):
    # Linux counts ticks since boot (paired with the boot id); macOS and Windows
    # report wall-clock creation, which already differs across boots.
    try:
        if sys.platform.startswith('linux'):
            return int(_read('/proc/%d/stat' % pid, 4096).rsplit(b')', 1)[1].split()[19])
        import ctypes
        if sys.platform == 'darwin':
            info = ctypes.create_string_buffer(136)  # struct proc_bsdinfo
            if ctypes.CDLL('/usr/lib/libproc.dylib').proc_pidinfo(pid, 3, ctypes.c_uint64(0), info, 136) != 136:
                return None
            sec, usec = struct.unpack_from('=QQ', info.raw, 120)
            return sec * 1000000 + usec
        if NT:
            kernel = ctypes.windll.kernel32
            kernel.OpenProcess.restype = ctypes.c_void_p
            handle = kernel.OpenProcess(0x1000, False, pid)
            if not handle:
                return None
            try:
                times = [ctypes.c_uint64() for _ in range(4)]
                ok = kernel.GetProcessTimes(ctypes.c_void_p(handle), *map(ctypes.byref, times))
                return times[0].value if ok else None
            finally:
                kernel.CloseHandle(ctypes.c_void_p(handle))
    except Exception:
        return None
    return None


def alive(pid):
    if NT:
        import ctypes
        kernel = ctypes.windll.kernel32
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_ulong]
        handle = kernel.OpenProcess(0x100000, False, pid)  # SYNCHRONIZE
        if not handle:
            return False if kernel.GetLastError() == 87 else None  # 87: no such pid
        try:
            return kernel.WaitForSingleObject(handle, 0) != 0  # 0: terminated
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


def _boot():
    if sys.platform.startswith('linux'):
        return _read('/proc/sys/kernel/random/boot_id')
    import ctypes
    if sys.platform == 'darwin':
        value = ctypes.create_string_buffer(64)
        size = ctypes.c_size_t(len(value))
        if ctypes.CDLL(None).sysctlbyname(b'kern.bootsessionuuid', value, ctypes.byref(size),
                                          None, ctypes.c_size_t(0)) == 0:
            return value.value.lower()
    if NT:
        # SystemBootEnvironmentInformation starts with the boot session GUID.
        value = ctypes.create_string_buffer(32)
        size = ctypes.c_ulong()
        if ctypes.windll.ntdll.NtQuerySystemInformation(
                90, value, len(value), ctypes.byref(size)) == 0 and size.value >= 16:
            return value.raw[:16]
    return b''


HOST = _token(_machine())
try:
    BOOT = _token(_boot())
except (AttributeError, OSError):
    BOOT = '0'
OWNER_PATTERN = r'([0-9a-f]{16}|0)-([0-9a-f]{16}|0)-([1-9][0-9]{0,9})-([0-9]{1,20})'


def owner_id():
    pid = os.getpid()
    return f"{HOST}-{BOOT}-{pid}-{started(pid) or 0}"


def owner_gone(match):
    if not match:
        return False
    host, boot, pid, start = match[1], match[2], int(match[3]), int(match[4])
    if host == '0' or host != HOST or pid > 0x7fffffff:
        return False
    if boot != '0' and BOOT != '0' and boot != BOOT:
        return True
    state = alive(pid)
    if state is not True:
        return state is False
    now = started(pid)
    return start != 0 and now is not None and now != start
