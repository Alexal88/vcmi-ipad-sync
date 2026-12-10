"""Durable common versions, cache hints and replayable file operations."""
import json
import os
import shutil
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

from .files import digest
from .model import ScopeError
from .paths import INTERNAL, identity, periodic_autosave, relative


def valid_hash(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


@dataclass(frozen=True)
class PairedAutosave:
    digest: str
    roots: tuple[str, str]
    paths: dict[str, str]


class State:
    def __init__(self, root, backup_limit=20 * 1024**3):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.root, 0o700)
        self.backups = self.root / "backups"
        self.staging = self.root / "staging"
        for p in (self.backups, self.staging):
            p.mkdir(exist_ok=True, mode=0o700)
        self.backup_limit = backup_limit
        self.db = sqlite3.connect(self.root / "state.sqlite3")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS common(path TEXT PRIMARY KEY, hash TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS paired_autosaves(
            path TEXT PRIMARY KEY, hash TEXT NOT NULL, mac_root TEXT NOT NULL, ipad_root TEXT NOT NULL,
            mac_path TEXT NOT NULL, ipad_path TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS cache(side TEXT, path TEXT, size INTEGER, mtime INTEGER, hash TEXT, PRIMARY KEY(side,path));
        CREATE TABLE IF NOT EXISTS operations(id TEXT PRIMARY KEY, payload TEXT NOT NULL, state TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS conflicts(path TEXT PRIMARY KEY, pair TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """)

    def common(self, path):
        row = self.db.execute("SELECT hash FROM common WHERE path=?", (path,)).fetchone()
        return row[0] if row else None

    def audit_time(self):
        row = self.db.execute("SELECT value FROM metadata WHERE key='last_audit'").fetchone()
        return float(row[0]) if row else 0.0

    def metadata(self, key):
        row = self.db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def set_metadata(self, key, value):
        self.db.execute("INSERT OR REPLACE INTO metadata VALUES(?,?)", (key, str(value)))
        self.db.commit()

    def campaign_progress(self):
        """Read the monotonic, endpoint-local campaign completion ledger."""
        raw = self.metadata("campaign_completions_v1")
        if raw is None:
            return set()
        try:
            value = json.loads(raw)
        except (TypeError, json.JSONDecodeError) as exc:
            raise ScopeError("Campaign completion ledger is malformed") from exc
        try:
            invalid = (not isinstance(value, list) or any(not isinstance(item, str) or not item
                                                          or len(item.encode("utf-8")) > 1024
                                                          for item in value)
                       or value != sorted(set(value)))
        except UnicodeEncodeError:
            invalid = True
        if invalid:
            raise ScopeError("Campaign completion ledger is invalid")
        return set(value)

    def learn_campaigns(self, flags):
        """Durably union validated completion IDs before endpoint writes."""
        try:
            invalid = (not isinstance(flags, (set, frozenset)) or any(
                not isinstance(item, str) or not item or len(item.encode("utf-8")) > 1024
                for item in flags))
        except UnicodeEncodeError:
            invalid = True
        if invalid:
            raise ScopeError("Campaign completion set is invalid")
        merged = self.campaign_progress() | set(flags)
        current = self.metadata("campaign_completions_v1")
        encoded = json.dumps(sorted(merged), ensure_ascii=True, separators=(",", ":"))
        if current != encoded:
            self.db.execute("INSERT OR REPLACE INTO metadata VALUES('campaign_completions_v1',?)",
                            (encoded,))
            self.db.commit()
        return merged

    def audited(self):
        self.db.execute("INSERT OR REPLACE INTO metadata VALUES('last_audit',?)", (str(time.time()),))
        self.db.commit()

    def remember(self, path, value):
        self.db.execute("INSERT OR REPLACE INTO common VALUES(?,?)", (path, value))

    def paired_autosave(self, key):
        row = self.db.execute(
            "SELECT hash,mac_root,ipad_root,mac_path,ipad_path FROM paired_autosaves WHERE path=?",
            (key,)).fetchone()
        if row is None:
            return None
        value, mac_root, ipad_root, mac_path, ipad_path = row
        if (not periodic_autosave(key) or identity(mac_path) != key or identity(ipad_path) != key
                or not valid_hash(value) or not all(isinstance(r, str) and r for r in (mac_root, ipad_root))):
            raise ScopeError("Invalid paired autosave evidence")
        return PairedAutosave(value, (mac_root, ipad_root), {"mac": mac_path, "ipad": ipad_path})

    def paired_autosave_paths(self):
        return [row[0] for row in self.db.execute("SELECT path FROM paired_autosaves")]

    def pair_autosave(self, key, value, roots, mac_path, ipad_path):
        self.db.execute("INSERT OR REPLACE INTO paired_autosaves VALUES(?,?,?,?,?,?)",
                        (key, value, *roots, mac_path, ipad_path))

    def forget_autosave(self, key):
        pair = self.paired_autosave(key)
        if pair:
            self.db.executemany("DELETE FROM cache WHERE side=? AND path=?",
                                pair.paths.items())
        self.db.execute("DELETE FROM common WHERE path=?", (key,))
        self.db.execute("DELETE FROM paired_autosaves WHERE path=?", (key,))

    def commit_retirement(self, op):
        with self.db:
            self.forget_autosave(op["key"])
            self.operation(op, "committed")

    def cached(self, side, path, stamp):
        row = self.db.execute("SELECT size,mtime,hash FROM cache WHERE side=? AND path=?", (side, path)).fetchone()
        return row[2] if row and row[:2] == stamp.key() else None

    def cache(self, side, path, stamp, value):
        self.db.execute("INSERT OR REPLACE INTO cache VALUES(?,?,?,?,?)", (side, path, stamp.size, stamp.mtime_ns, value))

    def invalidate(self, side):
        self.db.execute("DELETE FROM cache WHERE side=?", (side,))

    def invalidate_paths(self, side, prefixes):
        rows = self.db.execute("SELECT path FROM cache WHERE side=?", (side,)).fetchall()
        for (path,) in rows:
            if any(path == p or path.startswith(p + "/") for p in prefixes):
                self.db.execute("DELETE FROM cache WHERE side=? AND path=?", (side, path))

    def operation(self, op, state="prepared"):
        self.validate_operation(op)
        if state not in ("prepared", "committed", "aborted"):
            raise ScopeError("Invalid operation state")
        self.db.execute("INSERT OR REPLACE INTO operations VALUES(?,?,?)", (op["id"], json.dumps(op, sort_keys=True), state))
        self.db.commit()
        self.event("operation", id=op["id"], path=op["key"], state=state)

    def pending(self):
        operations = []
        for ident, payload in self.db.execute("SELECT id,payload FROM operations WHERE state='prepared'"):
            op = json.loads(payload)
            self.validate_operation(op)
            if op["id"] != ident:
                raise ScopeError("Pending operation row identity mismatch")
            operations.append(op)
        return operations

    def validate_operation(self, op):
        if not isinstance(op, dict):
            raise ScopeError("Invalid pending operation")
        ident = op.get("id")
        if not isinstance(ident, str) or len(ident) != 32 or any(c not in "0123456789abcdef" for c in ident):
            raise ScopeError("Invalid pending operation identity")
        source, target = op.get("source_side"), op.get("target_side")
        if (source, target) not in (("mac", "ipad"), ("ipad", "mac")):
            raise ScopeError("Invalid pending operation endpoints")
        relative(op.get("source_path"))
        relative(op.get("target_path"))
        if op.get("kind") == "autosave-retire":
            if (set(op) != {"id", "kind", "source_side", "target_side", "source_path",
                            "target_path", "key", "old", "retired"}
                    or op["key"] != identity(op["target_path"])
                    or op["key"] != identity(op["source_path"])
                    or not periodic_autosave(op["key"]) or not valid_hash(op["old"])
                    or op["retired"] != INTERNAL + "/retired/" + ident):
                raise ScopeError("Invalid periodic autosave retirement")
            return
        if op["key"] != identity(op["target_path"]) or not valid_hash(op["new"]) or (op["old"] is not None and not valid_hash(op["old"])):
            raise ScopeError("Invalid pending operation payload")
        if op["stage"] != str(self.staging / ident) or op["temp"] != INTERNAL + "/staging/" + ident or op["retired"] != INTERNAL + "/retired/" + ident:
            raise ScopeError("Pending operation leaves task-owned staging")
        if op.get("kind") == "campaign":
            if (op.get("key") != "config/persistentStorage.json"
                    or op.get("source_path") != "config/persistentStorage.json"
                    or op.get("target_path") != "config/persistentStorage.json"
                    or op.get("semantic") != "campaign-completions-v1"
                    or not isinstance(op.get("campaign_flags"), list)
                    or not op["campaign_flags"]
                    or any(not isinstance(item, str) or not item or len(item.encode("utf-8")) > 1024
                           for item in op["campaign_flags"])
                    or op["campaign_flags"] != sorted(set(op["campaign_flags"]))):
                raise ScopeError("Invalid semantic campaign operation")
        elif "kind" in op:
            raise ScopeError("Unknown pending operation type")
        elif "config/persistentStorage.json" in (op.get("source_path"),
                                                  op.get("target_path"), op.get("key")):
            raise ScopeError("Campaign path requires a semantic pending operation")

    def backup(self, source, value):
        dest = self.backups / value
        if dest.exists():
            if digest(dest) != value:
                raise RuntimeError("Backup hash verification failed")
            return
        size = Path(source).stat().st_size
        total = sum(p.stat().st_size for p in self.backups.iterdir() if p.is_file())
        free = shutil.disk_usage(self.root).free
        if total + size > self.backup_limit or free < size + 512 * 1024**2:
            raise RuntimeError("Backup capacity reached; originals have not been replaced")
        tmp = self.backups / (value + ".tmp")
        with open(source, "rb") as src, tmp.open("wb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)
            dst.flush()
            os.fsync(dst.fileno())
        if digest(tmp) != value:
            raise RuntimeError("Backup bytes failed verification")
        os.replace(tmp, dest)
        fd = os.open(self.backups, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def conflict_seen(self, path, pair):
        encoded = json.dumps(pair)
        row = self.db.execute("SELECT pair FROM conflicts WHERE path=?", (path,)).fetchone()
        return bool(row and row[0] == encoded)

    def conflict(self, path, pair):
        self.db.execute("INSERT OR REPLACE INTO conflicts VALUES(?,?)", (path, json.dumps(pair)))
        self.event("conflict", path=path, hashes=pair)

    def event(self, kind, **fields):
        p = self.root / "events.jsonl"
        if p.exists() and p.stat().st_size > 2 * 1024**2:
            old = self.root / "events.previous.jsonl"
            os.replace(p, old)
        with p.open("a") as out:
            out.write(json.dumps({"time": time.time(), "event": kind, **fields}, ensure_ascii=False) + "\n")

    def close(self):
        self.db.commit()
        self.db.close()
