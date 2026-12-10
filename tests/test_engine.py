"""Endpoint-level reconciliation and recovery tests for the USB sync engine."""
import asyncio
import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

from vcmi_usb_sync.engine import Engine
from vcmi_usb_sync.files import LocalStore, digest
from vcmi_usb_sync.model import ScopeError
from vcmi_usb_sync.paths import INTERNAL, matches_excluded
from vcmi_usb_sync.state import State


class HookStore(LocalStore):
    """A local endpoint with one-shot hooks that simulate device-side races."""

    def __init__(self, root):
        super().__init__(root)
        self.after_write = None
        self.after_rename = None

    async def write_from(self, local_path, rel):
        await super().write_from(local_path, rel)
        hook, self.after_write = self.after_write, None
        if hook:
            hook(rel)

    async def rename(self, src, dst):
        await super().rename(src, dst)
        if self.after_rename and self.after_rename(src, dst):
            self.after_rename = None


class MutatingReadStore(LocalStore):
    """Changes a source after returning a complete read to expose TOCTOU races."""

    def __init__(self, root, rel):
        super().__init__(root)
        self.rel = rel
        self.mutate = True

    async def read_to(self, rel, local_path):
        await super().read_to(rel, local_path)
        if rel == self.rel and self.mutate:
            self.mutate = False
            p = self.path(rel)
            p.write_bytes(b"source changed during transfer")
            p.touch()


class CountingReadStore(LocalStore):
    """Count payload reads while using the real local file transport."""

    def __init__(self, root):
        super().__init__(root)
        self.body_reads = []

    async def read_to(self, rel, local_path, checkpoint=None):
        self.body_reads.append(rel)
        await super().read_to(rel, local_path, checkpoint=checkpoint)


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="vcmi-engine-test-")
        self.base = Path(self.temp.name)
        self.left_root = self.base / "mac"
        self.right_root = self.base / "ipad"
        self.left_root.mkdir()
        self.right_root.mkdir()
        (self.left_root / "Saves").mkdir()
        (self.right_root / "Saves").mkdir()
        self.state_root = self.base / "state"
        self.state = State(self.state_root)
        self.left = HookStore(self.left_root)
        self.right = HookStore(self.right_root)
        self.engine = Engine(self.left, self.right, self.state, quiet=0)

    def tearDown(self):
        self.state.close()
        self.temp.cleanup()

    def run_sync(self, awaitable):
        return asyncio.run(awaitable)

    def put(self, root, rel, data):
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def read(self, root, rel):
        return (root / rel).read_bytes()

    def test_checkpoints_cover_metadata_and_cached_equal_files_without_writes(self):
        for i in range(4):
            self.put(self.left_root, f"Saves/{i}.sav", b"unchanged")
            self.put(self.right_root, f"Saves/{i}.sav", b"unchanged")
        self.run_sync(self.engine.reconcile(["Saves"]))
        visits = []

        async def checkpoint(path):
            visits.append(path)

        self.run_sync(self.engine.reconcile(["Saves"], checkpoint=checkpoint))
        for i in range(4):
            self.assertGreaterEqual(visits.count(f"Saves/{i}.sav"), 3)
        self.assertEqual(self.engine.stats["copied"], 0)
        self.assertEqual(self.state.pending(), [])

    def test_interrupted_checkpoint_keeps_predecessor_and_recovery_can_resume(self):
        self.put(self.left_root, "Saves/game.sav", b"baseline")
        self.put(self.right_root, "Saves/game.sav", b"baseline")
        self.run_sync(self.engine.reconcile(["Saves"]))
        self.put(self.right_root, "Saves/game.sav", b"fresh iPad progress")

        async def interrupt(_path):
            raise ConnectionError("route retired at safe checkpoint")

        with self.assertRaises(ConnectionError):
            self.run_sync(self.engine.reconcile(["Saves"], checkpoint=interrupt))
        self.assertEqual(self.read(self.left_root, "Saves/game.sav"), b"baseline")
        self.assertEqual(self.read(self.right_root, "Saves/game.sav"), b"fresh iPad progress")
        self.assertEqual(self.state.pending(), [])
        self.run_sync(self.engine.reconcile(["Saves"]))
        self.assertEqual(self.read(self.left_root, "Saves/game.sav"), b"fresh iPad progress")
        self.assertEqual((self.state.backups / hashlib.sha256(b"baseline").hexdigest()).read_bytes(), b"baseline")

    def test_read_checkpoints_never_interleave_a_prepared_file_commit(self):
        self.put(self.left_root, "Data/library.bin", b"old")
        self.put(self.right_root, "Data/library.bin", b"old")
        self.run_sync(self.engine.reconcile(["Data"]))
        self.put(self.left_root, "Data/library.bin", b"fresh" * (300 * 1024))
        visits = []

        async def checkpoint(path):
            self.assertEqual(self.state.pending(), [])
            visits.append(path)

        self.run_sync(self.engine.reconcile(["Data"], force=True, checkpoint=checkpoint))
        self.assertGreater(len(visits), 3)
        self.assertEqual(digest(self.left_root / "Data/library.bin"), digest(self.right_root / "Data/library.bin"))
        self.assertEqual(self.state.pending(), [])

    def test_equal_initial_files_are_a_noop_and_repeated_reconcile_is_idempotent(self):
        self.put(self.left_root, "Saves/game.sav", b"same save")
        self.put(self.right_root, "Saves/game.sav", b"same save")
        self.run_sync(self.engine.reconcile())
        self.assertEqual(self.state.common("Saves/game.sav"), digest(self.left_root / "Saves/game.sav"))
        before = dict(self.engine.stats)
        for _ in range(3):
            self.run_sync(self.engine.reconcile())
        self.assertEqual(self.engine.stats, before)
        self.assertEqual(self.read(self.left_root, "Saves/game.sav"), b"same save")
        self.assertEqual(self.read(self.right_root, "Saves/game.sav"), b"same save")

    def test_new_stable_file_finishes_after_quiet_wait_in_same_pass(self):
        self.put(self.left_root, "Maps/new-map.txt", b"new shared file")
        self.engine.quiet = 0.01
        self.run_sync(self.engine.reconcile(["Maps"]))
        self.assertEqual(self.read(self.right_root, "Maps/new-map.txt"), b"new shared file")
        self.assertEqual(self.engine.stats["deferred"], 0)

    def test_new_and_updated_files_flow_in_both_directions(self):
        self.put(self.left_root, "Saves/mac.sav", b"mac add")
        self.put(self.right_root, "Saves/ipad.sav", b"ipad add")
        self.put(self.left_root, "Saves/mac-update.sav", b"old")
        self.put(self.right_root, "Saves/mac-update.sav", b"old")
        self.put(self.left_root, "Saves/ipad-update.sav", b"old")
        self.put(self.right_root, "Saves/ipad-update.sav", b"old")
        self.run_sync(self.engine.reconcile())

        self.put(self.left_root, "Saves/mac-update.sav", b"mac update")
        self.put(self.right_root, "Saves/ipad-update.sav", b"ipad update")
        self.run_sync(self.engine.reconcile(force=True))
        for rel, expected in (("Saves/mac.sav", b"mac add"), ("Saves/mac-update.sav", b"mac update")):
            self.assertEqual(self.read(self.right_root, rel), expected)
        for rel, expected in (("Saves/ipad.sav", b"ipad add"), ("Saves/ipad-update.sav", b"ipad update")):
            self.assertEqual(self.read(self.left_root, rel), expected)

    def test_initial_differences_and_simultaneous_edits_keep_both_original_versions(self):
        rel = "Saves/conflict.sav"
        self.put(self.left_root, rel, b"mac initial")
        self.put(self.right_root, rel, b"ipad initial")
        self.run_sync(self.engine.reconcile())
        self.assertEqual(self.read(self.left_root, rel), b"mac initial")
        self.assertEqual(self.read(self.right_root, rel), b"ipad initial")
        self.assertEqual(len(list(self.left_root.glob("Saves/*.conflict-ipad-*"))), 1)
        self.assertEqual(len(list(self.right_root.glob("Saves/*.conflict-mac-*"))), 1)

        base_rel = "Saves/shared.sav"
        self.put(self.left_root, base_rel, b"common")
        self.put(self.right_root, base_rel, b"common")
        self.run_sync(self.engine.reconcile())
        self.put(self.left_root, base_rel, b"mac edit")
        self.put(self.right_root, base_rel, b"ipad edit")
        self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.read(self.left_root, base_rel), b"mac edit")
        self.assertEqual(self.read(self.right_root, base_rel), b"ipad edit")
        self.assertEqual(len(list(self.left_root.glob("Saves/shared.conflict-ipad-*"))), 1)
        self.assertEqual(len(list(self.right_root.glob("Saves/shared.conflict-mac-*"))), 1)

    def test_tracked_deletion_does_not_delete_peer_or_restore_unchanged_copy(self):
        rel = "Saves/deleted.sav"
        self.put(self.left_root, rel, b"baseline")
        self.put(self.right_root, rel, b"baseline")
        self.run_sync(self.engine.reconcile())
        (self.left_root / rel).unlink()
        self.run_sync(self.engine.reconcile(force=True))
        self.assertFalse((self.left_root / rel).exists())
        self.assertEqual(self.read(self.right_root, rel), b"baseline")
        self.run_sync(self.engine.reconcile(force=True))
        self.assertFalse((self.left_root / rel).exists())

    def test_unchanged_retained_peer_uses_cached_hash_without_reading_save_body(self):
        left, right = CountingReadStore(self.left_root), CountingReadStore(self.right_root)
        engine = Engine(left, right, self.state, quiet=0)
        for missing, retained in ((self.left_root, self.right_root), (self.right_root, self.left_root)):
            with self.subTest(missing=missing.name):
                rel = f"Saves/retained-{missing.name}.sav"
                self.put(missing, rel, b"baseline")
                self.put(retained, rel, b"baseline")
                self.run_sync(engine.reconcile(["Saves"]))
                (missing / rel).unlink()
                left.body_reads.clear()
                right.body_reads.clear()
                for _ in range(2):
                    self.run_sync(engine.reconcile(["Saves"]))
                self.assertEqual(left.body_reads + right.body_reads, [])
                self.assertFalse((missing / rel).exists())
                self.assertEqual(self.read(retained, rel), b"baseline")
                self.assertEqual(engine.stats["copied"], 0)
                self.assertEqual(self.state.pending(), [])

    def test_changed_retained_peer_is_copied_to_missing_side(self):
        for missing, retained in ((self.left_root, self.right_root), (self.right_root, self.left_root)):
            with self.subTest(missing=missing.name):
                rel = f"Saves/changed-{missing.name}.sav"
                self.put(missing, rel, b"baseline")
                self.put(retained, rel, b"baseline")
                self.run_sync(self.engine.reconcile(["Saves"]))
                (missing / rel).unlink()
                self.put(retained, rel, b"new progress")
                self.run_sync(self.engine.reconcile(["Saves"]))
                self.assertEqual(self.read(missing, rel), b"new progress")
                self.assertEqual(self.read(retained, rel), b"new progress")
                self.assertEqual(self.state.pending(), [])

    def test_audit_detects_timestamp_preserving_edit_of_retained_peer(self):
        left, right = CountingReadStore(self.left_root), CountingReadStore(self.right_root)
        engine = Engine(left, right, self.state, quiet=0)
        for missing, retained in ((self.left_root, self.right_root), (self.right_root, self.left_root)):
            with self.subTest(missing=missing.name):
                rel = f"Saves/audited-{missing.name}.sav"
                self.put(missing, rel, b"baseline")
                path = self.put(retained, rel, b"baseline")
                self.run_sync(engine.reconcile(["Saves"]))
                (missing / rel).unlink()
                stamp = path.stat()
                path.write_bytes(b"modified")
                os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
                self.run_sync(engine.reconcile(["Saves"]))
                self.assertFalse((missing / rel).exists())
                self.run_sync(engine.reconcile(["Saves"], force=True))
                self.assertEqual(self.read(missing, rel), b"modified")
                self.assertEqual(self.read(retained, rel), b"modified")
                self.assertEqual(self.state.pending(), [])

    def test_mod_settings_conflict_keeps_originals_and_both_peer_copies(self):
        rel = "config/modSettings.json"
        self.put(self.left_root, rel, b'{"mac":true}')
        self.put(self.right_root, rel, b'{"ipad":true}')
        self.run_sync(self.engine.reconcile([rel]))
        self.assertEqual(self.read(self.left_root, rel), b'{"mac":true}')
        self.assertEqual(self.read(self.right_root, rel), b'{"ipad":true}')
        left = list((self.left_root / "config").glob("modSettings.conflict-ipad-*.json"))
        right = list((self.right_root / "config").glob("modSettings.conflict-mac-*.json"))
        self.assertEqual([p.read_bytes() for p in left], [b'{"ipad":true}'])
        self.assertEqual([p.read_bytes() for p in right], [b'{"mac":true}'])
        before = dict(self.engine.stats)
        self.run_sync(self.engine.reconcile([rel]))
        self.assertEqual(self.engine.stats, before)

    def test_endpoint_exclusion_hides_exact_subtree_both_directions(self):
        excluded = "Mods/hota/mods/newGraphics/Content/Prebaked2X/V1/atlas.png"
        lookalike = "Mods/hota/mods/newGraphics/Content/Prebaked2X-old/keep.png"
        self.put(self.left_root, excluded, b"mac generated")
        self.put(self.right_root, excluded, b"device generated")
        self.put(self.left_root, lookalike, b"portable mod data")
        scoped = Engine(self.left, self.right, self.state, quiet=0,
                        excluded_prefixes=("Mods/hota/mods/newGraphics/Content/Prebaked2X",))
        self.run_sync(scoped.reconcile(force=True))
        self.assertEqual(self.read(self.left_root, excluded), b"mac generated")
        self.assertEqual(self.read(self.right_root, excluded), b"device generated")
        self.assertEqual(self.read(self.right_root, lookalike), b"portable mod data")
        self.assertIsNone(self.state.common(excluded))
        self.assertTrue(matches_excluded(
            "Mods/HOTA/mods/newgraphics/content/prebaked2x/V1/atlas.png",
            ("Mods/hota/mods/newGraphics/Content/Prebaked2X",)))
        self.assertTrue(matches_excluded("Mods/cafe\u0301/generated.png", ("Mods/café",)))

    def test_mac_authoritative_bootstrap_replaces_stale_target_with_recovery(self):
        rel = "Saves/current-from-syncthing.sav"
        target_only = "Mods/experimental-only.zip"
        self.put(self.left_root, rel, b"current Mac save")
        self.put(self.right_root, rel, b"stale experimental save")
        self.put(self.right_root, target_only, b"target-only original")
        self.run_sync(self.engine.reconcile(force=True, authoritative="mac"))
        self.assertEqual(self.read(self.left_root, rel), b"current Mac save")
        self.assertEqual(self.read(self.right_root, rel), b"current Mac save")
        self.assertFalse((self.left_root / target_only).exists())
        self.assertEqual(self.read(self.right_root, target_only), b"target-only original")
        self.assertTrue((self.state.backups / hashlib.sha256(b"stale experimental save").hexdigest()).is_file())
        self.assertEqual(self.state.common(rel), hashlib.sha256(b"current Mac save").hexdigest())
        self.assertEqual(self.state.common(target_only), hashlib.sha256(b"target-only original").hexdigest())

    def test_recovery_rejects_excluded_acknowledgement_before_endpoint_access(self):
        rel = "Mods/hota/mods/newGraphics/Content/Prebaked2X/V1/atlas.png"
        opid = "a" * 32
        operation = {
            "id": opid, "key": rel, "source_side": "mac", "target_side": "ipad",
            "source_path": rel, "target_path": rel,
            "new": hashlib.sha256(b"already committed").hexdigest(),
            "old": hashlib.sha256(b"previous version").hexdigest(),
            "stage": str(self.state.staging / opid),
            "temp": INTERNAL + "/staging/" + opid,
            "retired": INTERNAL + "/retired/" + opid,
        }
        self.state.operation(operation)
        local_info = AsyncMock(wraps=self.left.info)
        remote_info = AsyncMock(wraps=self.right.info)
        remote_read = AsyncMock(wraps=self.right.read_to)
        remote_write = AsyncMock(wraps=self.right.write_from)
        remote_rename = AsyncMock(wraps=self.right.rename)
        self.left.info = local_info
        self.right.info = remote_info
        self.right.read_to = remote_read
        self.right.write_from = remote_write
        self.right.rename = remote_rename
        scoped = Engine(self.left, self.right, self.state, quiet=0,
                        excluded_prefixes=("Mods/hota/mods/newGraphics/Content/Prebaked2X",))
        with self.assertRaises(ScopeError):
            self.run_sync(scoped.recover())
        local_info.assert_not_awaited()
        remote_info.assert_not_awaited()
        remote_read.assert_not_awaited()
        remote_write.assert_not_awaited()
        remote_rename.assert_not_awaited()

    def test_source_mutation_during_read_is_deferred_and_keeps_destination(self):
        rel = "Saves/racing.sav"
        self.put(self.left_root, rel, b"old")
        self.put(self.right_root, rel, b"old")
        self.run_sync(self.engine.reconcile())
        self.put(self.left_root, rel, b"new stable candidate")
        self.engine.stores["mac"] = MutatingReadStore(self.left_root, rel)
        self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.read(self.right_root, rel), b"old")
        self.assertGreater(self.engine.stats["deferred"], 0)

    def test_destination_changed_after_staging_is_preserved(self):
        rel = "Saves/destination-race.sav"
        self.put(self.left_root, rel, b"old")
        self.put(self.right_root, rel, b"old")
        self.run_sync(self.engine.reconcile())
        self.put(self.left_root, rel, b"mac update")

        def change_visible_target(staged_rel):
            if staged_rel.startswith(INTERNAL + "/staging/"):
                self.put(self.right_root, rel, b"concurrent ipad save")

        self.right.after_write = change_visible_target
        self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.read(self.right_root, rel), b"concurrent ipad save")
        self.assertGreater(self.engine.stats["deferred"], 0)

    def test_restart_recovers_interruption_before_commit_without_losing_original(self):
        rel = "Saves/interrupted-before.sav"
        self.put(self.left_root, rel, b"old")
        self.put(self.right_root, rel, b"old")
        self.run_sync(self.engine.reconcile())
        self.put(self.left_root, rel, b"new")

        def fail_after_staged_write(path):
            if path.startswith(INTERNAL + "/staging/"):
                raise OSError("simulated disconnect before visible rename")

        self.right.after_write = fail_after_staged_write
        with self.assertRaises(OSError):
            self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.read(self.right_root, rel), b"old")
        self.assertEqual(len(self.state.pending()), 1)

        self.state.close()
        self.state = State(self.state_root)
        self.engine = Engine(self.left, self.right, self.state, quiet=0)
        self.run_sync(self.engine.reconcile(force=True))
        # Recovery discards the incomplete staged copy, then the same scan
        # safely retries from the still-present source version.
        self.assertEqual(self.read(self.right_root, rel), b"new")
        self.assertEqual(self.state.pending(), [])
        self.assertEqual(self.state.common(rel), digest(self.right_root / rel))

    def test_lost_ack_after_final_rename_is_recovered_from_destination_hash(self):
        rel = "Saves/interrupted-after.sav"
        self.put(self.left_root, rel, b"old")
        self.put(self.right_root, rel, b"old")
        self.run_sync(self.engine.reconcile())
        self.put(self.left_root, rel, b"new")

        def lose_ack(src, dst):
            if dst == rel:
                raise OSError("simulated lost acknowledgement after rename")
            return False

        self.right.after_rename = lose_ack
        with self.assertRaises(OSError):
            self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.read(self.right_root, rel), b"new")
        self.assertEqual(len(self.state.pending()), 1)

        self.state.close()
        self.state = State(self.state_root)
        self.engine = Engine(self.left, self.right, self.state, quiet=0)
        self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.state.pending(), [])
        self.assertEqual(self.state.common(rel), digest(self.right_root / rel))

    def test_replacement_keeps_verified_backup_bytes_and_capacity_failure_keeps_originals(self):
        rel = "Saves/backup.sav"
        self.put(self.left_root, rel, b"old target")
        self.put(self.right_root, rel, b"old target")
        self.run_sync(self.engine.reconcile())
        self.put(self.left_root, rel, b"new target")
        self.run_sync(self.engine.reconcile(force=True))
        old_hash = __import__("hashlib").sha256(b"old target").hexdigest()
        self.assertEqual((self.state.backups / old_hash).read_bytes(), b"old target")

        # Capacity refusal is exercised on a new update. It must happen before
        # any visible replacement, leaving both endpoint originals readable.
        self.put(self.left_root, rel, b"third version")
        self.state.backup_limit = 1
        with self.assertRaisesRegex(RuntimeError, "Backup capacity"):
            self.run_sync(self.engine.reconcile(force=True))
        self.assertEqual(self.read(self.left_root, rel), b"third version")
        self.assertEqual(self.read(self.right_root, rel), b"new target")
        self.assertEqual(list(self.state.staging.iterdir()), [])

    def test_corrupt_recovery_record_is_rejected_before_endpoint_access(self):
        import json
        self.state.db.execute("INSERT INTO operations VALUES(?,?,?)", ("bad", json.dumps({"id": "../../escape"}), "prepared"))
        self.state.db.commit()
        with self.assertRaises(ScopeError):
            self.run_sync(self.engine.recover())
        self.assertFalse((self.base / "escape").exists())

    def test_timestamp_preserving_peer_edit_becomes_conflict_before_replacement(self):
        import os
        rel = "Saves/preserved.sav"
        self.put(self.left_root, rel, b"baseline")
        self.put(self.right_root, rel, b"baseline")
        self.run_sync(self.engine.reconcile())
        old = (self.right_root / rel).stat()
        self.put(self.right_root, rel, b"ipad-new")
        os.utime(self.right_root / rel, ns=(old.st_atime_ns, old.st_mtime_ns))
        self.put(self.left_root, rel, b"mac-new!")
        self.run_sync(self.engine.reconcile())
        self.assertEqual(self.read(self.left_root, rel), b"mac-new!")
        self.assertEqual(self.read(self.right_root, rel), b"ipad-new")
        self.assertEqual(self.engine.stats["conflicts"], 1)

    def test_exclusive_rename_preserves_a_racing_destination(self):
        self.put(self.left_root, "Saves/new.sav", b"source")
        self.put(self.left_root, "Saves/existing.sav", b"new game write")
        with self.assertRaises(FileExistsError):
            self.run_sync(self.left.rename("Saves/new.sav", "Saves/existing.sav"))
        self.assertEqual(self.read(self.left_root, "Saves/existing.sav"), b"new game write")
        self.assertEqual(self.read(self.left_root, "Saves/new.sav"), b"source")

    def test_path_scope_links_and_case_or_unicode_collisions_are_rejected(self):
        for rel in ("Saves/../secret", "Saves\\escape", "Saves/.hidden"):
            with self.subTest(path=rel), self.assertRaises(ScopeError):
                self.run_sync(self.left.info(rel))
        (self.left_root / "Saves" / "link.sav").symlink_to(self.left_root / "Saves")
        with self.assertRaises(ScopeError):
            self.run_sync(self.left.entries(["Saves"]))
        (self.left_root / "Saves" / "link.sav").unlink()

        # Model a remote endpoint listing both names. A case-insensitive or
        # normalizing host filesystem cannot represent these pairs directly.
        class ListedCollisionStore(LocalStore):
            def __init__(self, root, pair):
                super().__init__(root)
                self.pair = pair

            async def entries(self, prefixes=None):
                return {self.pair[0]: object(), self.pair[1]: object()}

        for pair in (("Saves/Slot.sav", "Saves/slot.sav"),
                     ("Saves/caf\N{LATIN SMALL LETTER E WITH ACUTE}.sav",
                      "Saves/cafe\N{COMBINING ACUTE ACCENT}.sav")):
            collision_store = ListedCollisionStore(self.left_root, pair)
            with self.subTest(paths=pair), self.assertRaises(ScopeError):
                self.run_sync(Engine(collision_store, self.right, self.state, quiet=0).reconcile())


if __name__ == "__main__":
    unittest.main()
