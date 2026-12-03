"""Filesystem checks shared by the controller and the standalone transfer receiver."""
import hashlib
import os
import stat

PROTOCOL = 1
NT = os.name == 'nt'
BINARY = getattr(os, 'O_BINARY', 0)
NOFOLLOW = getattr(os, 'O_NOFOLLOW', 0)


def safe(name):
    name = str(name).replace('\\', '/')
    parts = name.split('/')
    if name.startswith('/') or any(p in ('', '.', '..') or ':' in p for p in parts):
        raise ValueError('unsafe archive path: ' + name)
    return name


def at(d, name):
    return (os.path.join(d, name), None) if NT else (name, d)


def linked(rel):
    return ValueError('archive path crosses a link or junction: ' + rel)


def parent(root, rel, create):
    # Each component is opened without following a link, so none can redirect the walk.
    parts = rel.split('/')[:-1]
    if NT:
        if not os.path.isdir(root):
            raise FileNotFoundError(root)
        d = root
        for part in parts:
            d = os.path.join(d, part)
            if create:
                try:
                    os.mkdir(d)
                except FileExistsError:
                    pass
            info = os.lstat(d)
            if not stat.S_ISDIR(info.st_mode) or info.st_file_attributes & 0x400:
                raise linked(rel)
        return d
    d = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts:
            if create:
                try:
                    os.mkdir(part, 0o777, dir_fd=d)
                except FileExistsError:
                    pass
            try:
                step = os.open(part, os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW, dir_fd=d)
            except OSError:
                if stat.S_ISLNK(os.stat(part, dir_fd=d, follow_symlinks=False).st_mode):
                    raise linked(rel) from None
                raise
            os.close(d)
            d = step
    except BaseException:
        os.close(d)
        raise
    return d


def close(d):
    if not NT:
        os.close(d)


def ident(info):
    # The listing's identity of a version: device, inode (the file index on Windows),
    # size, mtime and, on POSIX only, ctime; Windows has no unforgeable change stamp.
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns] + (
        [] if NT else [info.st_ctime_ns])


def digest(f):
    h = hashlib.sha256()
    for block in iter(lambda: f.read(1048576), b''):
        h.update(block)
    return h.hexdigest()


def planned_state(d, leaf, info, plan, incoming=None, size=None):
    """Compare one regular file to incoming content and the version in the plan."""
    if not stat.S_ISREG(info.st_mode) or getattr(info, 'st_file_attributes', 0) & 0x400:
        return 'conflict'
    dst, dst_dir = at(d, leaf)
    have = None
    if info.st_size == size or (plan and plan[2] and plan[0] == info.st_size):
        flags = os.O_RDONLY | BINARY | NOFOLLOW | getattr(os, 'O_NONBLOCK', 0)
        with os.fdopen(os.open(dst, flags, dir_fd=dst_dir), 'rb') as f:
            opened = os.fstat(f.fileno())
            if not stat.S_ISREG(opened.st_mode) or ident(opened) != ident(info):
                return 'conflict'
            have = digest(f)
    after = os.stat(dst, dir_fd=dst_dir, follow_symlinks=False)
    if ident(after) != ident(info) or info.st_ctime_ns != after.st_ctime_ns:
        return 'conflict'
    if incoming is not None and have == incoming:
        return 'skipped'
    if plan and plan[0] == info.st_size and (
        have == plan[2] if plan[2] else plan[3] is not None and ident(info) == plan[3]
    ):
        return 'matched'
    return 'conflict'


def still_matches(d, leaf, info, plan):
    """Recheck after authorization. Windows ctime cannot distinguish in-place edits."""
    dst, dst_dir = at(d, leaf)
    try:
        now = os.stat(dst, dir_fd=dst_dir, follow_symlinks=False)
    except FileNotFoundError:
        return False
    if ident(now) != ident(info) or now.st_ctime_ns != info.st_ctime_ns:
        return False
    if NT and plan[2]:
        return planned_state(d, leaf, now, plan) == 'matched'
    return True


def planned_delete(root, rel, plan, *, backup=None, origin_absent=None, before_unlink=None):
    """With no plan, only prove absence. Otherwise unlink only the planned version."""
    rel = safe(rel)
    try:
        d = parent(root, rel, False)
    except FileNotFoundError:
        return 'absent' if os.path.isdir(root) else 'conflict'
    except (OSError, ValueError):
        return 'conflict'
    try:
        leaf = rel.rsplit('/', 1)[-1]
        dst, dst_dir = at(d, leaf)
        try:
            info = os.stat(dst, dir_fd=dst_dir, follow_symlinks=False)
        except FileNotFoundError:
            return 'absent'
        if plan is None or planned_state(d, leaf, info, plan) != 'matched':
            return 'conflict'
        if backup is not None:
            backup()
            # The backup may have taken time. Re-read the
            # named version through the same parent before authorizing its unlink.
            info = os.stat(dst, dir_fd=dst_dir, follow_symlinks=False)
            if planned_state(d, leaf, info, plan) != 'matched':
                return 'conflict'
        if origin_absent is None or not origin_absent():
            return 'conflict'
        if NT:
            parent(root, rel, False)
        if before_unlink is not None:
            before_unlink()
        # Another writer can change the verified version during the origin probe.
        if not still_matches(d, leaf, info, plan):
            return 'conflict'
        os.unlink(dst, dir_fd=dst_dir)
        return 'deleted'
    except (OSError, ValueError):
        return 'conflict'
    finally:
        close(d)
