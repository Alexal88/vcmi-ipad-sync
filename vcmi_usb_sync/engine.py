"""Hash-based two-way reconciliation with durable, recoverable file commits."""
import hashlib
import asyncio
import os
import time
import uuid
from pathlib import PurePosixPath

from .campaigns import (CAMPAIGN_PATH, MAX_DOCUMENT_BYTES, add_completion_flags,
                        completion_flags)
from .files import digest
from .model import ChangedDuringRead, ScopeError
from .paths import INTERNAL, identity, matches_excluded, periodic_autosave
from .rotation import AutosaveRotation


class Engine:
    def __init__(self, local, remote, state, quiet=2.0, excluded_prefixes=(), *, autosave_rotation=False):
        self.stores = {"mac": local, "ipad": remote}
        self.state, self.quiet = state, quiet
        self.excluded_prefixes = tuple(excluded_prefixes)
        self.rotation = AutosaveRotation(self.stores, state, self.raw_hash) if autosave_rotation else None
        self.observed = {}
        self.stats = {"copied": 0, "conflicts": 0, "deferred": 0, "recovered": 0}

    def excluded(self, path):
        return matches_excluded(path, self.excluded_prefixes)

    def index(self, entries):
        result, folded = {}, {}
        for raw, stamp in entries.items():
            key = identity(raw)
            fold = key.casefold()
            if fold in folded and folded[fold] != raw:
                raise ScopeError("Ambiguous case or Unicode paths: " + raw)
            folded[fold] = raw
            result[key] = (raw, stamp)
        return result

    async def raw_hash(self, store, rel, checkpoint=None):
        if await store.info(rel) is None:
            return None
        tmp = self.state.staging / ("hash-" + uuid.uuid4().hex)
        try:
            if checkpoint is None:
                await store.read_to(rel, tmp)
            else:
                await store.read_to(rel, tmp, checkpoint=checkpoint)
            return digest(tmp)
        finally:
            tmp.unlink(missing_ok=True)

    async def fingerprint(self, side, raw, stamp, force=False, checkpoint=None):
        cached = None if force else self.state.cached(side, raw, stamp)
        if cached:
            return cached
        value = await self.raw_hash(self.stores[side], raw, checkpoint=checkpoint)
        if value is None or await self.stores[side].info(raw) != stamp:
            raise ChangedDuringRead(raw)
        self.state.cache(side, raw, stamp, value)
        return value

    def stable(self, side, path, stamp):
        key = (side, path)
        now = time.monotonic()
        previous = self.observed.get(key)
        if previous is None or previous[0] != stamp:
            self.observed[key] = (stamp, now)
            return self.quiet == 0
        return now - previous[1] >= self.quiet

    async def reconcile(self, prefixes=None, force=False, authoritative=None, checkpoint=None):
        if authoritative not in (None, "mac"):
            raise ScopeError("Only the fixed Mac-authoritative bootstrap is supported")
        await self.recover()
        rotation = self.rotation if authoritative is None and (prefixes is None or any(
            p == "Saves" or p.startswith("Saves/") for p in prefixes)) else None
        roots = await rotation.roots() if rotation else None
        listings = {}
        for side, store in self.stores.items():
            # Cooperative checkpoints run only between operations. In particular,
            # never yield an unfinished journal commit to another reconciliation.
            options = {"checkpoint": checkpoint} if checkpoint is not None else {}
            if rotation and side == "mac":
                options["require_complete_saves"] = True
            entries = await store.entries(prefixes, **options)
            listings[side] = {
                key: item for key, item in self.index(entries).items()
                if not self.excluded(item[0]) and item[0] != CAMPAIGN_PATH
            }
        # Observe the complete candidate set together so a short quiet period
        # does not require another full polling cycle or one wait per file.
        for side, index in listings.items():
            for key, (_, stamp) in index.items():
                self.stable(side, key, stamp)
        keys = set(listings["mac"]) | set(listings["ipad"])
        if rotation:
            for key in keys:
                if periodic_autosave(key):
                    for side, listing in listings.items():
                        if key not in listing:
                            self.stable(side, key, None)
        combined = {}
        for index in listings.values():
            for key in index:
                folded = key.casefold()
                if folded in combined and combined[folded] != key:
                    raise ScopeError("Cross-device case collision: " + key)
                combined[folded] = key
        if rotation:
            await rotation.clear_missing(listings, prefixes, roots, self.excluded)
        for number, key in enumerate(sorted(keys)):
            if checkpoint is not None:
                await checkpoint(key)
            left, right = listings["mac"].get(key), listings["ipad"].get(key)
            try:
                periodic = rotation and roots is not None and periodic_autosave(key)
                pair = self.state.paired_autosave(key) if periodic else None
                proven = pair and pair.roots == roots
                # Historical common/cache hints alone never create deletion authority.
                fresh = force or bool(periodic and left and right and not proven)
                lh = await self.fingerprint("mac", *left, force=fresh, checkpoint=checkpoint) if left else None
                rh = await self.fingerprint("ipad", *right, force=fresh, checkpoint=checkpoint) if right else None
                common = self.state.common(key)
                # Retained, unchanged copies do not recreate a deleted peer.
                # Use cache hints here; force audits already refreshed the hash.
                if authoritative is None and not proven and common is not None and (
                    (lh is None and rh == common) or (rh is None and lh == common)
                ):
                    continue
                # Before selecting a changed side, refresh BOTH observations.
                # A timestamp-preserving edit on the nominally unchanged peer
                # must become a conflict immediately, not an endless deferral.
                if lh != rh:
                    lh = await self.fingerprint("mac", *left, force=True, checkpoint=checkpoint) if left else None
                    rh = await self.fingerprint("ipad", *right, force=True, checkpoint=checkpoint) if right else None
                common = self.state.common(key)
                if lh == rh:
                    if lh is not None:
                        if periodic and (not proven or pair.digest != lh
                                         or pair.paths != {"mac": left[0], "ipad": right[0]}):
                            if not fresh:
                                lh = await self.fingerprint("mac", *left, force=True, checkpoint=checkpoint)
                                rh = await self.fingerprint("ipad", *right, force=True, checkpoint=checkpoint)
                            if lh != rh:
                                raise ChangedDuringRead(key)
                            self.state.pair_autosave(key, lh, roots, left[0], right[0])
                        self.state.remember(key, lh)
                    continue
                observations = (("mac", left), ("ipad", right))
                if not all(self.stable(s, key, item[1] if item else None)
                           for s, item in observations if item or proven):
                    await asyncio.sleep(self.quiet)
                    unchanged = [await self.stores[s].info(item[0]) == item[1]
                                 for s, item in (("mac", left), ("ipad", right)) if item]
                    if not all(unchanged):
                        self.stats["deferred"] += 1
                        continue
                if lh is None or rh is None:
                    if authoritative == "mac" and lh is None and rh is not None:
                        # Preserve an experimental-only file as its initial baseline;
                        # it must not be copied over the authoritative Mac source.
                        self.state.remember(key, rh)
                        continue
                    if authoritative == "mac" and lh is not None and rh is None:
                        await self.transfer("mac", left[0], key, key, lh, None)
                        continue
                    side, value, item = ("mac", lh, left) if lh else ("ipad", rh, right)
                    # A matching common hash alone cannot authorize a retirement.
                    if common is not None and value == common:
                        if proven and pair.digest == value:
                            missing = "ipad" if side == "mac" else "mac"
                            await rotation.retire(key, pair, missing, side, *item)
                        continue
                    await self.transfer(side, item[0], key, key, value, None)
                elif authoritative == "mac":
                    # Bootstrap replacement still uses the ordinary journal,
                    # fresh destination precondition, backup, and readback path.
                    await self.transfer("mac", left[0], right[0], key, lh, rh)
                elif common == rh:
                    await self.transfer("mac", left[0], right[0], key, lh, rh)
                elif common == lh:
                    await self.transfer("ipad", right[0], left[0], key, rh, lh)
                else:
                    await self.conflict(key, left[0], right[0], lh, rh)
            except (ChangedDuringRead, FileNotFoundError, FileExistsError):
                self.stats["deferred"] += 1
            if number % 50 == 0:
                self.state.db.commit()
        self.state.db.commit()
        return dict(self.stats)

    async def _campaign_snapshot(self, side):
        store = self.stores[side]
        stamp = await store.info(CAMPAIGN_PATH)
        if stamp is None:
            return None
        if stamp.size > MAX_DOCUMENT_BYTES:
            raise ScopeError("Campaign configuration is oversized")
        temporary = self.state.staging / ("campaign-read-" + uuid.uuid4().hex)
        try:
            await store.read_to(CAMPAIGN_PATH, temporary)
            data = temporary.read_bytes()
            if (len(data) > MAX_DOCUMENT_BYTES or len(data) != stamp.size
                    or await store.info(CAMPAIGN_PATH) != stamp):
                raise ChangedDuringRead(CAMPAIGN_PATH)
            flags = set(completion_flags(data))
            return {"data": data, "hash": digest(temporary), "flags": flags, "stamp": stamp}
        finally:
            temporary.unlink(missing_ok=True)

    async def reconcile_campaigns(self):
        """Union true flags only; never route this document through whole-file sync."""
        await self.recover()
        snapshots = {side: await self._campaign_snapshot(side) for side in ("mac", "ipad")}
        if self.quiet > 0 and any(snapshot is not None for snapshot in snapshots.values()):
            # Hold only this bounded exact-file prepass for one quiet interval.
            # It runs before bulk scans and does not depend on Engine lifetime.
            await asyncio.sleep(self.quiet)
            confirmed = {side: await self._campaign_snapshot(side) for side in ("mac", "ipad")}
            if any(
                    (snapshots[side] is None) != (confirmed[side] is None)
                    or (snapshots[side] is not None and (
                        snapshots[side]["stamp"] != confirmed[side]["stamp"]
                        or snapshots[side]["hash"] != confirmed[side]["hash"]))
                    for side in ("mac", "ipad")):
                self.stats["deferred"] += 1
                return
            snapshots = confirmed
        learned = set(self.state.campaign_progress())
        for snapshot in snapshots.values():
            if snapshot is not None:
                learned.update(snapshot["flags"])
        union = self.state.learn_campaigns(learned)
        if not union:
            return
        for side, snapshot in snapshots.items():
            if snapshot is None:
                # Do not invent a missing game configuration file. The durable
                # union repairs it only if that exact file later exists.
                continue
            merged = add_completion_flags(snapshot["data"], union)
            if merged != snapshot["data"]:
                await self.install_campaign_payload(side, merged, snapshot["hash"], union)

    async def install_campaign_payload(self, target_side, payload, old_hash, flags):
        """Install a semantic projection through the ordinary durable file journal."""
        if target_side not in self.stores or old_hash is None:
            raise ScopeError("Campaign updates require an existing exact target file")
        if len(payload) > MAX_DOCUMENT_BYTES:
            raise ScopeError("Merged campaign configuration is oversized")
        actual = completion_flags(payload)
        if not set(flags).issubset(actual):
            raise ScopeError("Campaign payload does not contain its declared completion set")
        target = self.stores[target_side]
        new_hash = hashlib.sha256(payload).hexdigest()
        opid = uuid.uuid4().hex
        stage = self.state.staging / opid
        try:
            with stage.open("wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            if digest(stage) != new_hash:
                raise RuntimeError("Campaign staging bytes failed SHA256 verification")
            self.state.backup(stage, new_hash)
            old = self.state.staging / (opid + "-old")
            try:
                await target.read_to(CAMPAIGN_PATH, old)
                if digest(old) != old_hash:
                    raise ChangedDuringRead(CAMPAIGN_PATH)
                self.state.backup(old, old_hash)
            finally:
                old.unlink(missing_ok=True)
            op = {"id": opid, "kind": "campaign", "semantic": "campaign-completions-v1",
                  "campaign_flags": sorted(set(flags)), "key": CAMPAIGN_PATH,
                  "source_side": "ipad" if target_side == "mac" else "mac",
                  "target_side": target_side, "source_path": CAMPAIGN_PATH,
                  "target_path": CAMPAIGN_PATH, "new": new_hash, "old": old_hash,
                  "stage": str(stage), "temp": INTERNAL + "/staging/" + opid,
                  "retired": INTERNAL + "/retired/" + opid}
            self.state.operation(op)
            await target.write_from(stage, op["temp"])
            if await self.raw_hash(target, op["temp"]) != new_hash:
                raise RuntimeError("Staged campaign bytes failed SHA256 verification")
            if await self.raw_hash(target, CAMPAIGN_PATH) != old_hash:
                raise ChangedDuringRead(CAMPAIGN_PATH)
            await target.rename(CAMPAIGN_PATH, op["retired"])
            if await self.raw_hash(target, op["retired"]) != old_hash:
                if await target.info(CAMPAIGN_PATH) is None:
                    await target.rename(op["retired"], CAMPAIGN_PATH)
                raise ChangedDuringRead(CAMPAIGN_PATH)
            await target.rename(op["temp"], CAMPAIGN_PATH)
            if await self.raw_hash(target, CAMPAIGN_PATH) != new_hash:
                raise RuntimeError("Final campaign file failed SHA256 readback")
            await self.complete(op)
            self.stats["copied"] += 1
        except BaseException:
            if self.state.db.execute("SELECT 1 FROM operations WHERE id=?", (opid,)).fetchone() is None:
                stage.unlink(missing_ok=True)
            raise

    async def conflict(self, key, local, remote, lh, rh):
        if self.state.conflict_seen(key, [lh, rh]):
            return
        for side, raw, value in (("mac", local, lh), ("ipad", remote, rh)):
            p = PurePosixPath(key)
            alias = str(p.with_name(p.stem + ".conflict-" + side + "-" + value[:16] + p.suffix))
            dest = self.stores["ipad" if side == "mac" else "mac"]
            current = await self.raw_hash(dest, alias)
            if current is None:
                await self.transfer(side, raw, alias, identity(alias), value, None)
            elif current != value:
                raise ScopeError("Conflict copy name is already occupied")
        self.state.conflict(key, [lh, rh])
        self.stats["conflicts"] += 1

    async def transfer(self, source_side, source_path, target_path, key, new_hash, old_hash):
        if source_path == CAMPAIGN_PATH or target_path == CAMPAIGN_PATH or key == CAMPAIGN_PATH:
            raise ScopeError("Campaign configuration requires semantic reconciliation")
        if self.excluded(source_path) or self.excluded(target_path):
            raise ScopeError("Transfer path is excluded for this endpoint")
        target_side = "ipad" if source_side == "mac" else "mac"
        source, target = self.stores[source_side], self.stores[target_side]
        opid = uuid.uuid4().hex
        stage = self.state.staging / opid
        try:
            before = await source.info(source_path)
            await source.read_to(source_path, stage)
            if digest(stage) != new_hash or await source.info(source_path) != before:
                raise ChangedDuringRead(source_path)
            # The staged source version is also recoverable if it disappears later.
            self.state.backup(stage, new_hash)
            if old_hash is not None:
                old = self.state.staging / (opid + "-old")
                try:
                    await target.read_to(target_path, old)
                    if digest(old) != old_hash:
                        raise ChangedDuringRead(target_path)
                    self.state.backup(old, old_hash)
                finally:
                    old.unlink(missing_ok=True)
            elif await target.info(target_path) is not None:
                raise ChangedDuringRead(target_path)
        except BaseException:
            stage.unlink(missing_ok=True)
            raise
        op = {"id": opid, "key": key, "source_side": source_side, "target_side": target_side,
              "source_path": source_path, "target_path": target_path, "new": new_hash, "old": old_hash,
              "stage": str(stage), "temp": INTERNAL + "/staging/" + opid,
              "retired": INTERNAL + "/retired/" + opid}
        self.state.operation(op)
        await target.write_from(stage, op["temp"])
        if await self.raw_hash(target, op["temp"]) != new_hash:
            raise RuntimeError("Staged device bytes failed SHA256 verification")
        if await source.info(source_path) != before or await self.raw_hash(target, target_path) != old_hash:
            raise ChangedDuringRead(target_path)
        if old_hash is not None:
            await target.rename(target_path, op["retired"])
            # Rename captures the actual target inode. A concurrent replacement
            # is preserved/restored, never discarded as a stale observed version.
            if await self.raw_hash(target, op["retired"]) != old_hash:
                if await target.info(target_path) is None:
                    await target.rename(op["retired"], target_path)
                raise ChangedDuringRead(target_path)
        await target.rename(op["temp"], target_path)
        if await self.raw_hash(target, target_path) != new_hash:
            raise RuntimeError("Final file failed SHA256 readback")
        await self.complete(op)
        self.stats["copied"] += 1

    async def complete(self, op):
        target = self.stores[op["target_side"]]
        stamp = await target.info(op["target_path"])
        if stamp is None or await self.raw_hash(target, op["target_path"]) != op["new"] or await target.info(op["target_path"]) != stamp:
            raise ChangedDuringRead(op["target_path"])
        if (self.rotation and periodic_autosave(op["key"])
                and identity(op["source_path"]) == op["key"]):
            # A recovered transfer can predate this policy. Verify the actual
            # source as well as the completed target before granting authority.
            roots = await self.rotation.roots()
            source = self.stores[op["source_side"]]
            if roots and await self.raw_hash(source, op["source_path"]) == op["new"]:
                paths = {op["source_side"]: op["source_path"], op["target_side"]: op["target_path"]}
                self.state.pair_autosave(op["key"], op["new"], roots, paths["mac"], paths["ipad"])
        self.state.remember(op["key"], op["new"])
        self.state.cache(op["target_side"], op["target_path"], stamp, op["new"])
        self.state.operation(op, "committed")
        # Retired endpoints remain available for recovery, including late writes
        # through an application-held descriptor. Never purge them automatically.
        (self.state.staging / op["id"]).unlink(missing_ok=True)

    async def recover(self):
        pending = self.state.pending()
        for op in pending:
            if any(self.excluded(op[path]) for path in ("key", "source_path", "target_path")):
                raise ScopeError("Pending operation contains an endpoint-excluded path")
            if op.get("kind") == "autosave-retire":
                if not self.rotation:
                    raise ScopeError("Autosave retirement is disabled on this endpoint")
                self.rotation.validate(op)
            elif op.get("kind") == "campaign":
                stage = self.state.staging / op["id"]
                try:
                    data = stage.read_bytes()
                except OSError as exc:
                    raise ScopeError("Pending campaign operation has no staged payload") from exc
                if (digest(stage) != op["new"] or len(data) > MAX_DOCUMENT_BYTES
                        or not set(op["campaign_flags"]).issubset(completion_flags(data))):
                    raise ScopeError("Pending campaign operation failed semantic validation")
        for op in pending:
            if op.get("kind") == "autosave-retire":
                pair = self.state.paired_autosave(op["key"])
                await self.rotation.settle(op, pair.roots)
                self.stats["recovered"] += 1
                continue
            target = self.stores[op["target_side"]]
            current = await self.raw_hash(target, op["target_path"])
            if current == op["new"]:
                await self.complete(op)
                self.stats["recovered"] += 1
                continue
            if current is None and op["old"] is not None:
                retired = await self.raw_hash(target, op["retired"])
                if retired is not None:
                    await target.rename(op["retired"], op["target_path"])
                else:
                    original = self.state.backups / op["old"]
                    if not original.exists() or digest(original) != op["old"]:
                        raise RuntimeError("Required original backup is unavailable")
                    restore = INTERNAL + "/staging/restore-" + op["id"]
                    if await target.info(restore) is None:
                        await target.write_from(original, restore)
                    if await self.raw_hash(target, restore) != op["old"]:
                        raise RuntimeError("Recovery staging failed verification")
                    await target.rename(restore, op["target_path"])
                self.stats["recovered"] += 1
            self.state.operation(op, "aborted")
            # Source payload remains in content-addressed backups. Only remove
            # this operation's task-owned uncommitted temp, never game files.
            await target.remove_internal(op["temp"])
            (self.state.staging / op["id"]).unlink(missing_ok=True)
