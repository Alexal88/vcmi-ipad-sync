"""Recoverable retirement of paired Control18 periodic autosaves."""
import uuid

from .files import digest
from .model import ChangedDuringRead, ScopeError
from .paths import INTERNAL, periodic_autosave


class AutosaveRotation:
    def __init__(self, stores, state, raw_hash):
        self.stores = stores
        self.state = state
        self.raw_hash = raw_hash

    async def roots(self):
        roots = (await self.stores["mac"].saves_root_identity(), await self.stores["ipad"].saves_root_identity())
        return roots if None not in roots else None

    def validate(self, op):
        pair = self.state.paired_autosave(op["key"])
        if (not pair or pair.digest != op["old"] or pair.paths[op["source_side"]] != op["source_path"]
                or pair.paths[op["target_side"]] != op["target_path"]
                or self.state.common(op["key"]) != op["old"]):
            raise ScopeError("Autosave retirement lacks a matching paired version")
        archive = self.state.backups / op["old"]
        if archive.is_symlink() or not archive.is_file() or digest(archive) != op["old"]:
            raise ScopeError("Autosave retirement lacks its verified original backup")
        return pair.roots

    async def clear_missing(self, listings, prefixes, roots, excluded):
        if roots is None:
            return
        for key in self.state.paired_autosave_paths():
            if (not periodic_autosave(key) or excluded(key)
                    or (prefixes is not None and not any(key == p or key.startswith(p + "/") for p in prefixes))
                    or any(key in listing for listing in listings.values())):
                continue
            pair = self.state.paired_autosave(key)
            if (pair.roots == roots and await self.stores["mac"].info(pair.paths["mac"]) is None
                    and await self.stores["ipad"].info(pair.paths["ipad"]) is None and await self.roots() == roots):
                self.state.forget_autosave(key)

    async def archive(self, store, path, expected=None):
        stage = self.state.staging / ("rotation-" + uuid.uuid4().hex)
        try:
            await store.read_to(path, stage)
            actual = digest(stage)
            if expected is not None and actual != expected:
                raise ChangedDuringRead(path)
            self.state.backup(stage, actual)
            return actual
        finally:
            stage.unlink(missing_ok=True)

    async def retire(self, key, pair, missing, survivor, raw, stamp):
        source, target = self.stores[missing], self.stores[survivor]
        source_path = pair.paths[missing]
        if (raw != pair.paths[survivor]
                or await source.info(source_path) is not None or await target.info(raw) != stamp):
            raise ChangedDuringRead(key)
        await self.archive(target, raw, expected=pair.digest)
        ident = uuid.uuid4().hex
        op = {"kind": "autosave-retire", "id": ident, "key": key,
              "source_side": missing, "source_path": source_path,
              "target_side": survivor, "target_path": raw, "old": pair.digest,
              "retired": INTERNAL + "/retired/" + ident}
        self.state.operation(op)
        if (await self.roots() != pair.roots or await self.raw_hash(target, raw) != pair.digest
                or await target.info(raw) != stamp
                or await source.info(source_path) is not None):
            self.state.operation(op, "aborted")
            raise ChangedDuringRead(key)
        # Only move the game name into this operation's private, unique slot.
        await target.rename(raw, op["retired"])
        await self.settle(op, pair.roots)

    async def publish_late_save(self, op, actual, roots):
        """Reintroduce archived progress through the Mac's exclusive rename."""
        paths = {op["source_side"]: op["source_path"], op["target_side"]: op["target_path"]}
        mac, ipad = self.stores["mac"], self.stores["ipad"]
        if await mac.info(paths["mac"]) is not None or await ipad.info(paths["ipad"]) is not None:
            return False
        stage = INTERNAL + "/staging/rotation-" + op["id"]
        try:
            # Retry only this pending operation's private staging file.
            await mac.remove_internal(stage)
            await mac.write_from(self.state.backups / actual, stage)
            if await self.raw_hash(mac, stage) != actual:
                raise RuntimeError("Late autosave recovery staging failed verification")
            if await self.roots() != roots:
                raise ScopeError("Save roots changed during late autosave recovery")
            if await ipad.info(paths["ipad"]) is not None:
                return False
            try:
                await mac.rename(stage, paths["mac"])
            except FileExistsError:
                return False
            return await self.raw_hash(mac, paths["mac"]) == actual
        finally:
            await mac.remove_internal(stage)

    async def settle(self, op, roots):
        # A lost rename acknowledgement is resolved from the private slot. An
        # uncaptured operation is re-planned from a new ordinary scan.
        if await self.roots() != roots:
            raise ScopeError("The paired save roots for pending retirement are unavailable or changed")
        target = self.stores[op["target_side"]]
        retired = op["retired"]
        if await target.info(retired) is None:
            self.state.operation(op, "aborted")
            return
        actual = await self.archive(target, retired)
        if actual != op["old"]:
            # A game writer changed the inode across the rename. Preserve it
            # even if the visible name has been recreated with unrelated bytes.
            restored = await self.publish_late_save(op, actual, roots)
            self.state.event("autosave_late_write", id=op["id"], path=op["key"],
                             hash=actual, retained=retired, restored=restored)
        # Capturing the old name ended this generation. Any present name on
        # either peer, even with identical bytes, now belongs to a new one.
        self.state.commit_retirement(op)
