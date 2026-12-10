"""Local endpoint: shared game paths and task-owned staging only."""
import hashlib
import ctypes
import os
import shutil
import stat
from pathlib import Path

from .model import ChangedDuringRead, ScopeError, Stamp
from .paths import EXACT, INTERNAL, ROOTS, identity, relative


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for data in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(data)
    return h.hexdigest()


class LocalStore:
    def __init__(self, root):
        self.root = Path(root).resolve(strict=True)
        if not self.root.is_dir():
            raise ScopeError("Game root must be a directory")

    def path(self, rel, parents=False):
        rel = relative(rel, internal=rel.startswith(INTERNAL + "/"))
        p = self.root / rel
        if not p.resolve().is_relative_to(self.root):
            raise ScopeError("Path escapes game root")
        current = self.root
        for part in p.relative_to(self.root).parts:
            current = current / part
            if current.is_symlink():
                raise ScopeError("Symbolic link in game data")
        if parents:
            p.parent.mkdir(parents=True, exist_ok=True)
        return p

    async def info(self, rel):
        p = self.path(rel)
        try:
            s = p.lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(s.st_mode):
            raise ScopeError("Expected regular file")
        return Stamp(s.st_size, s.st_mtime_ns)

    async def saves_root_identity(self):
        folder = self.path("Saves")
        try:
            fd = os.open(folder, os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            return None
        try:
            os.listdir(fd)
            root, saves = self.root.stat(), os.fstat(fd)
            return ":".join(str(n) for st in (root, saves)
                            for n in (st.st_dev, st.st_ino, getattr(st, "st_birthtime_ns", 0)))
        finally:
            os.close(fd)

    async def entries(self, prefixes=None, checkpoint=None, *, require_complete_saves=False):
        result, names = {}, {}

        def add(p):
            raw = p.relative_to(self.root).as_posix()
            self.path(raw)
            key = identity(raw).casefold()
            if key in names and names[key] != raw:
                raise ScopeError("Ambiguous case or Unicode path identity")
            names[key] = raw
            s = p.lstat()
            if not stat.S_ISREG(s.st_mode):
                raise ScopeError("Unsupported local file type")
            result[raw] = Stamp(s.st_size, s.st_mtime_ns)

        def raise_walk_error(error):
            raise error

        for prefix in (ROOTS + EXACT if prefixes is None else prefixes):
            p = self.path(prefix)
            if not p.exists():
                continue
            if p.is_file():
                if checkpoint is not None:
                    await checkpoint(prefix)
                add(p)
                continue
            onerror = raise_walk_error if require_complete_saves and prefix.split("/")[0] == "Saves" else None
            for directory, dirs, files in os.walk(p, followlinks=False, onerror=onerror):
                dirs[:] = [d for d in dirs if not d.startswith(".")]
                for d in dirs:
                    q = Path(directory) / d
                    if checkpoint is not None:
                        await checkpoint(q.relative_to(self.root).as_posix())
                    self.path(q.relative_to(self.root).as_posix())
                for name in files:
                    if not name.startswith("."):
                        if checkpoint is not None:
                            await checkpoint((Path(directory) / name).relative_to(self.root).as_posix())
                        add(Path(directory) / name)
        return result

    async def read_to(self, rel, local_path, checkpoint=None):
        p = self.path(rel)
        before = await self.info(rel)
        if before is None:
            raise FileNotFoundError(rel)
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            with os.fdopen(fd, "rb") as src, open(local_path, "wb") as dst:
                if checkpoint is None:
                    shutil.copyfileobj(src, dst, 1024 * 1024)
                else:
                    while chunk := src.read(1024 * 1024):
                        dst.write(chunk)
                        await checkpoint(rel)
                dst.flush()
                os.fsync(dst.fileno())
        except BaseException:
            Path(local_path).unlink(missing_ok=True)
            raise
        if await self.info(rel) != before:
            raise ChangedDuringRead(rel)

    async def write_from(self, local_path, rel):
        p = self.path(rel, parents=True)
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with open(local_path, "rb") as src, os.fdopen(fd, "wb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)
            dst.flush()
            os.fsync(dst.fileno())

    async def rename(self, src, dst):
        a, b = self.path(src), self.path(dst, parents=True)
        if b.exists():
            raise FileExistsError(dst)
        # macOS supplies an exclusive rename: a game-created destination in the
        # check/rename gap must not be overwritten. link/unlink is the regular-
        # file fallback on other hosts used by fixtures.
        if os.uname().sysname == "Darwin":
            rename = ctypes.CDLL(None, use_errno=True).renamex_np
            rename.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
            if rename(os.fsencode(a), os.fsencode(b), 4):  # RENAME_EXCL
                error = ctypes.get_errno()
                raise OSError(error, os.strerror(error), str(b))
        else:
            os.link(a, b, follow_symlinks=False)
            a.unlink()
        directory = os.open(b.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    async def remove_internal(self, rel):
        if not rel.startswith(INTERNAL + "/"):
            raise ScopeError("Only task-owned internal files can be removed")
        self.path(rel).unlink(missing_ok=True)

    async def close(self):
        pass
