"""Control18 periodic autosave rotation, using disposable endpoint roots."""
import asyncio
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from test_engine import HookStore
from vcmi_usb_sync.engine import Engine
from vcmi_usb_sync.model import ScopeError
from vcmi_usb_sync.paths import INTERNAL
from vcmi_usb_sync.state import State


class RotationTests(unittest.TestCase):
    path = "Saves/Game/Autosave-111.vsgm1"
    old = b"old save"
    sha = hashlib.sha256(old).hexdigest()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.stores = {}
        for side in ("mac", "ipad"):
            (root / side / "Saves").mkdir(parents=True)
            self.stores[side] = HookStore(root / side)
        self.state = State(root / "state")
        self.addCleanup(lambda: self.state.close())
        self.engine = self.engine_for()

    def engine_for(self, **options):
        return Engine(*self.stores.values(), self.state, quiet=0, autosave_rotation=True, **options)

    def run_pass(self, **kwargs):
        asyncio.run(self.engine.reconcile(["Saves"], **kwargs))

    def file(self, side, name=None):
        return self.stores[side].path(name or self.path, parents=True)

    def seed(self, both=True):
        self.file("mac").write_bytes(self.old)
        if both:
            self.file("ipad").write_bytes(self.old)
        self.run_pass()

    def test_paired_removal_from_either_side_and_same_bytes_next_generation(self):
        for side, other, name in (("mac", "ipad", self.path),
                                  ("ipad", "mac", "Saves/Autosave/session/2.vsgm1")):
            with self.subTest(side=side):
                self.path = name
                self.seed(both=side == "mac")
                self.file(side).unlink()
                self.run_pass()
                self.assertFalse(self.file(other).exists())
                self.assertEqual((self.state.backups / self.sha).read_bytes(), self.old)
                self.assertIsNone(self.state.common(name))
                self.file(other).write_bytes(self.old)
                self.run_pass()
                self.assertEqual(self.file(side).read_bytes(), self.old)

    def test_both_missing_ends_generation_only_in_scanned_scope(self):
        self.seed()
        self.file("mac").unlink()
        self.file("ipad").unlink()
        asyncio.run(self.engine.reconcile(["Mods"]))
        self.assertEqual(self.state.common(self.path), self.sha)
        self.run_pass()
        self.file("ipad").write_bytes(self.old)
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), self.old)

    def test_changed_retained_peer_with_identical_metadata_wins(self):
        self.seed()
        self.file("mac").unlink()
        target = self.file("ipad")
        stamp = target.stat()
        target.write_bytes(b"new save")
        os.utime(target, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), b"new save")

    def test_bootstrap_or_stale_equal_hash_caches_do_not_authorize_rotation(self):
        self.file("ipad").write_bytes(self.old)
        self.run_pass(authoritative="mac")
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.assertFalse(self.file("mac").exists())
        local = self.file("mac")
        local.write_bytes(b"new save")
        stamp = asyncio.run(self.stores["mac"].info(self.path))
        self.state.cache("mac", self.path, stamp, self.sha)
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), b"new save")

    def test_default_engine_manual_mod_exclusions_and_non_periodic_are_retained(self):
        self.engine = self.engine_for(excluded_prefixes=["Saves/Excluded"])
        for name in ("Mods/Foo/Autosave-3.vsgm1", "Saves/BeforeVisitSave-1.vsgm1",
                     "Saves/Autosave/session/note.vsgm1", "Saves/Excluded/Autosave-3.vsgm1",
                     "Saves/Autosave/session/nested/3.vsgm1", "Saves/Game/Manual.vsgm1"):
            self.file("mac", name).write_bytes(self.old)
            self.file("ipad", name).write_bytes(self.old)
            asyncio.run(self.engine.reconcile())
            self.file("mac", name).unlink()
            asyncio.run(self.engine.reconcile())
            self.assertEqual(self.file("ipad", name).read_bytes(), self.old)
        self.seed()
        self.engine = Engine(*self.stores.values(), self.state, quiet=0)
        self.file("mac").unlink()
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)

    def interrupt(self):
        self.seed()
        self.file("mac").unlink()

        def lose_ack(src, dst):
            if src == self.path:
                raise ConnectionError("lost rename acknowledgement")

        self.stores["ipad"].after_rename = lose_ack
        with self.assertRaises(ConnectionError):
            self.run_pass()
        self.stores["ipad"].after_rename = None
        self.state.close()
        self.state = State(self.state.root)
        self.engine = self.engine_for()
        op, = self.state.pending()
        return op

    def test_lost_ack_restart_commits_from_retired_hash_without_visible_files(self):
        op = self.interrupt()
        self.run_pass()
        self.assertEqual(self.state.pending(), [])
        self.assertIsNone(self.state.common(self.path))
        self.assertFalse(self.file("ipad").exists())
        self.assertEqual(self.file("ipad", op["retired"]).read_bytes(), self.old)

    def test_recreated_target_after_rename_is_a_new_addition_even_with_same_hash(self):
        self.interrupt()
        self.file("ipad").write_bytes(self.old)
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), self.old)
        self.assertEqual(self.state.pending(), [])

    def test_recreated_source_after_rename_propagates_again_even_with_same_hash(self):
        self.interrupt()
        self.file("mac").write_bytes(self.old)
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)

    def test_late_retired_inode_write_is_recovered_and_archived_original_remains(self):
        op = self.interrupt()
        self.file("ipad", op["retired"]).write_bytes(b"late edit")
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), b"late edit")
        self.assertEqual(self.file("ipad").read_bytes(), b"late edit")
        self.assertEqual((self.state.backups / self.sha).read_bytes(), self.old)

    def test_late_retired_write_preserved_beside_racing_visible_target(self):
        op = self.interrupt()
        self.file("ipad", op["retired"]).write_bytes(b"late edit")
        self.file("ipad").write_bytes(b"new game save")
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), b"new game save")
        self.assertEqual(self.file("ipad", op["retired"]).read_bytes(), b"late edit")

    def test_bad_journal_path_proof_exclusions_and_disabled_mode_rejected_before_io(self):
        op = self.interrupt()
        for store in self.stores.values():
            store.info = AsyncMock(side_effect=AssertionError("unexpected endpoint access"))
        for changes in (dict(key="Mods/X", source_path="Mods/X", target_path="Mods/X"),
                        dict(key="Saves/manual.vsgm1", target_path="Saves/manual.vsgm1"),
                        dict(source_path="Saves/Game/Autosave-112.vsgm1"),
                        dict(retired=INTERNAL + "/retired/other"), dict(old="f" * 64)):
            with self.subTest(changes=changes):
                self.state.db.execute("UPDATE operations SET payload=? WHERE id=?",
                                      (json.dumps(dict(op, **changes)), op["id"]))
                with self.assertRaises(ScopeError):
                    asyncio.run(self.engine.recover())
        self.state.operation(op)
        for engine in (self.engine_for(excluded_prefixes=["Saves/Game"]),
                       Engine(*self.stores.values(), self.state)):
            with self.assertRaises(ScopeError):
                asyncio.run(engine.recover())

    def test_absent_or_replaced_whole_saves_root_does_not_retire_peer(self):
        self.seed()
        folder = self.stores["mac"].root / "Saves"
        folder.rename(folder.with_name("previous"))
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.assertEqual(self.state.common(self.path), self.sha)
        folder.mkdir()
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.assertEqual(self.state.common(self.path), self.sha)

    def test_failed_root_listing_or_scan_never_retires_or_forgets(self):
        self.seed()
        self.file("mac").unlink()
        self.stores["ipad"].entries = AsyncMock(side_effect=ConnectionError("lost listing"))
        with self.assertRaises(ConnectionError):
            self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.assertEqual(self.state.common(self.path), self.sha)

    def test_source_recreation_just_before_journaled_move_preserves_both(self):
        self.seed()
        self.file("mac").unlink()
        write_operation = self.state.operation

        def reappear(op, state="prepared"):
            write_operation(op, state)
            if state == "prepared":
                self.file("mac").write_bytes(b"new generation")

        self.state.operation = reappear
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.state.operation = write_operation
        self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), b"new generation")

    def test_ack_lost_before_move_keeps_changed_target_and_source_absence(self):
        self.seed()
        self.file("mac").unlink()
        rename = self.stores["ipad"].rename
        self.stores["ipad"].rename = AsyncMock(side_effect=ConnectionError("disconnected"))
        with self.assertRaises(ConnectionError):
            self.run_pass()
        self.file("ipad").write_bytes(b"new save")
        self.stores["ipad"].rename = rename
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), b"new save")

    def test_corrupt_archive_blocks_replay_before_endpoint_access(self):
        self.interrupt()
        (self.state.backups / self.sha).write_bytes(b"corruption")
        for store in self.stores.values():
            store.info = AsyncMock(side_effect=AssertionError("unexpected endpoint access"))
        with self.assertRaises((RuntimeError, ScopeError)):
            asyncio.run(self.engine.recover())

    def test_partial_walk_error_is_not_a_successful_rotation_scan(self):
        self.seed()
        self.file("mac").unlink()
        (self.stores["mac"].root / "Saves" / "unreadable").mkdir()
        scandir = os.scandir

        def fail_one(path):
            if isinstance(path, (str, Path)) and Path(path).name == "unreadable":
                raise PermissionError("unreadable game directory")
            return scandir(path)

        with patch("os.scandir", side_effect=fail_one), self.assertRaises(PermissionError):
            self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.assertEqual(self.state.common(self.path), self.sha)

    def test_bad_pair_raw_path_cannot_probe_another_visible_file(self):
        self.seed()
        self.file("mac").unlink()
        self.state.db.execute("UPDATE paired_autosaves SET mac_path='Saves/private.vsgm1'")
        with self.assertRaises(ScopeError):
            self.run_pass()
        self.assertEqual(self.file("ipad").read_bytes(), self.old)
        self.assertEqual(self.state.pending(), [])

    def test_new_mac_name_wins_race_with_late_writer_recovery(self):
        op = self.interrupt()
        self.file("ipad", op["retired"]).write_bytes(b"late edit")

        def create_while_staging(rel):
            self.file("mac").write_bytes(b"new game save")

        self.stores["mac"].after_write = create_while_staging
        self.run_pass()
        self.assertEqual(self.file("mac").read_bytes(), b"new game save")
        self.assertEqual(self.file("ipad").read_bytes(), b"new game save")
        self.assertEqual(self.file("ipad", op["retired"]).read_bytes(), b"late edit")
        archived = self.state.backups / hashlib.sha256(b"late edit").hexdigest()
        self.assertEqual(archived.read_bytes(), b"late edit")

    def test_failed_state_commit_keeps_paired_proof_for_replay(self):
        self.interrupt()
        write_operation = self.state.operation

        def fail_commit(op, state="prepared"):
            if state == "committed":
                raise OSError("transient commit failure")
            write_operation(op, state)

        with patch.object(self.state, "operation", side_effect=fail_commit), self.assertRaises(OSError):
            self.run_pass()
        self.assertEqual(self.state.common(self.path), self.sha)
        self.assertIsNotNone(self.state.paired_autosave(self.path))
        self.run_pass()
        self.assertIsNone(self.state.common(self.path))
        self.assertFalse(self.file("ipad").exists())

    def test_ipad_without_hardlinks_recovers_late_writer_via_exclusive_mac_publish(self):
        from pymobiledevice3.exceptions import AfcException
        from pymobiledevice3.services.afc import AfcError
        from test_transport import FakeAfc
        from vcmi_usb_sync.transport import RemoteStore

        file = "/Documents/" + self.path
        afc = FakeAfc()
        afc.dirs.add("/Documents/Saves/Game")
        afc.files = {file: self.old}

        async def listdir(folder):
            return [Path(name).name for name in sorted(afc.dirs | afc.files.keys())
                    if str(Path(name).parent) == folder]

        async def mkdir(folder):
            afc.dirs.add(folder)

        async def rename(src, dst):
            self.assertNotIn(dst, afc.files)
            afc.files[dst] = afc.files.pop(src)
            if src == file:
                afc.files[dst] = b"late iPad bytes"

        async def fopen(name, mode):
            afc.handle_path = name
            afc.read_pos = 0
            if mode == "w":
                afc.files[name] = b""
            return 1

        async def fwrite(handle, chunk, **unused):
            afc.files[afc.handle_path] += chunk

        afc.listdir, afc.makedirs, afc.rename = listdir, mkdir, rename
        afc.fopen, afc.fwrite = fopen, fwrite
        afc.link = AsyncMock(side_effect=AfcException("unsupported", AfcError.OP_NOT_SUPPORTED))
        from types import SimpleNamespace
        lock = SimpleNamespace(service=SimpleNamespace(mux_device=SimpleNamespace(connection_type="USB")))
        self.stores["ipad"] = RemoteStore(lock, afc, "1.8")
        self.engine = self.engine_for()
        self.file("mac").write_bytes(self.old)
        self.run_pass()
        self.file("mac").unlink()
        self.run_pass()
        self.run_pass()
        afc.link.assert_not_awaited()
        self.assertEqual(self.file("mac").read_bytes(), b"late iPad bytes")
        self.assertEqual(afc.files[file], b"late iPad bytes")
        archived = self.state.backups / hashlib.sha256(b"late iPad bytes").hexdigest()
        self.assertEqual(archived.read_bytes(), b"late iPad bytes")
        self.assertEqual(len([p for p in afc.files if "/retired/" in p]), 1)
