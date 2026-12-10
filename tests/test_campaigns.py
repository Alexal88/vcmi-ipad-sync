"""Campaign completion merge keeps the narrow file contract and journal safety."""
import asyncio
import tempfile
import unittest
from pathlib import Path

from vcmi_usb_sync.campaigns import CAMPAIGN_PATH, add_completion_flags, completion_flags
from vcmi_usb_sync.engine import Engine
from vcmi_usb_sync.files import LocalStore
from vcmi_usb_sync.model import ChangedDuringRead, ScopeError
from vcmi_usb_sync.state import State


class HookStore(LocalStore):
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
        hook = self.after_rename
        if hook and hook(src, dst):
            self.after_rename = None


class CampaignTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="vcmi-campaign-test-")
        self.base = Path(self.temp.name)
        self.mac_root, self.ipad_root = self.base / "mac", self.base / "ipad"
        self.mac_root.mkdir()
        self.ipad_root.mkdir()
        self.state_root = self.base / "state"
        self.state = State(self.state_root)
        self.mac, self.ipad = HookStore(self.mac_root), HookStore(self.ipad_root)
        self.engine = Engine(self.mac, self.ipad, self.state, quiet=0)

    def tearDown(self):
        self.state.close()
        self.temp.cleanup()

    def run_sync(self, awaitable):
        return asyncio.run(awaitable)

    def put(self, root, data):
        path = root / CAMPAIGN_PATH
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def test_disjoint_completions_merge_both_ways_and_preserve_other_jsonc_bytes(self):
        mac = (b'{\n  // Mac-only setting and score must remain byte-identical.\n'
               b'  "settings": {"music": false},\n'
               b'  "completedCampaigns": {"mac-a": true, "ipad-b": false},\n'
               b'  "highscores": {"best": 3100}\n}\n')
        ipad = (b'{\n  /* iPad-only setting and score must remain byte-identical. */\n'
                b'  "settings": { "difficulty": "hard" },\n'
                b'  "completedCampaigns": {"mac-a": false, "ipad-b": true},\n'
                b'  "highscores": {"best": 4200}\n}\n')
        self.put(self.mac_root, mac)
        self.put(self.ipad_root, ipad)

        self.run_sync(self.engine.reconcile_campaigns())

        mac_after = (self.mac_root / CAMPAIGN_PATH).read_bytes()
        ipad_after = (self.ipad_root / CAMPAIGN_PATH).read_bytes()
        expected = {"mac-a": True, "ipad-b": True}
        self.assertEqual(completion_flags(mac_after), expected)
        self.assertEqual(completion_flags(ipad_after), expected)
        for payload, settings, highscore in (
                (mac_after, b'"settings": {"music": false}', b'"best": 3100'),
                (ipad_after, b'"settings": { "difficulty": "hard" }', b'"best": 4200')):
            self.assertIn(settings, payload)
            self.assertIn(highscore, payload)
            self.assertIn(b"must remain byte-identical", payload)
        self.assertEqual(self.state.campaign_progress(), set(expected))
        self.assertEqual(self.state.db.execute(
            "SELECT count(*) FROM operations WHERE state='prepared'").fetchone()[0], 0)

    def test_missing_peer_file_stays_absent_and_restart_retains_learned_progress(self):
        original = b'{"settings":{"x":1},"completedCampaigns":{"map-1":true}}'
        self.put(self.mac_root, original)
        self.run_sync(self.engine.reconcile_campaigns())
        self.assertFalse((self.ipad_root / CAMPAIGN_PATH).exists())
        self.assertEqual(self.state.campaign_progress(), {"map-1"})

        self.state.close()
        self.state = State(self.state_root)
        self.engine = Engine(self.mac, self.ipad, self.state, quiet=0)
        later = self.put(self.ipad_root,
                         b'{\n "settings":{"device":"ipad"},\n "completedCampaigns":{}\n}')
        self.run_sync(self.engine.reconcile_campaigns())
        self.assertEqual(completion_flags(later.read_bytes()), {"map-1": True})
        self.assertIn(b'"device":"ipad"', later.read_bytes())

    def test_fresh_engine_merges_initial_and_later_completion_with_one_quiet_window(self):
        mac = self.put(self.mac_root, b'{"completedCampaigns":{"first":true}}')
        self.put(self.ipad_root, b'{"completedCampaigns":{}}')
        engine = Engine(self.mac, self.ipad, self.state, quiet=0.001)
        self.run_sync(engine.reconcile_campaigns())
        self.assertEqual(self.state.campaign_progress(), {"first"})
        self.assertEqual(completion_flags((self.ipad_root / CAMPAIGN_PATH).read_bytes()),
                         {"first": True})

        mac.write_bytes(b'{"settings":{"new":1},"completedCampaigns":{"first":true,"second":true}}')
        engine = Engine(self.mac, self.ipad, self.state, quiet=0.001)
        self.run_sync(engine.reconcile_campaigns())
        self.assertEqual(completion_flags((self.ipad_root / CAMPAIGN_PATH).read_bytes()),
                         {"first": True, "second": True})
        self.assertIn(b'"settings":{"new":1}', mac.read_bytes())

    def test_writer_change_during_quiet_interval_defers_then_fresh_pass_converges(self):
        mac = self.put(self.mac_root, b'{"completedCampaigns":{"before":true}}')
        ipad = self.put(self.ipad_root, b'{"completedCampaigns":{}}')
        engine = Engine(self.mac, self.ipad, self.state, quiet=0.001)
        snapshot = engine._campaign_snapshot
        changed = False

        async def snapshot_then_mutate(side):
            nonlocal changed
            result = await snapshot(side)
            if side == "mac" and not changed:
                changed = True
                mac.write_bytes(b'{"settings":{"new":1},"completedCampaigns":{"during":true}}')
            return result

        engine._campaign_snapshot = snapshot_then_mutate
        self.run_sync(engine.reconcile_campaigns())
        self.assertEqual(self.state.campaign_progress(), set())
        self.assertEqual(completion_flags(ipad.read_bytes()), {})

        engine = Engine(self.mac, self.ipad, self.state, quiet=0.001)
        self.run_sync(engine.reconcile_campaigns())
        self.assertEqual(completion_flags(ipad.read_bytes()), {"during": True})
        self.assertIn(b'"settings":{"new":1}', mac.read_bytes())

    def test_prepared_campaign_operation_recovers_after_final_rename(self):
        old = b'{"completedCampaigns":{"from-mac":true}}'
        self.put(self.mac_root, old)
        self.put(self.ipad_root, b'{"completedCampaigns":{}}')

        original_complete = self.engine.complete

        async def interrupt_before_ack(op):
            raise RuntimeError("simulated lost completion acknowledgement")

        self.engine.complete = interrupt_before_ack
        with self.assertRaises(RuntimeError):
            self.run_sync(self.engine.reconcile_campaigns())
        self.engine.complete = original_complete
        self.assertEqual(self.state.db.execute(
            "SELECT count(*) FROM operations WHERE state='prepared'").fetchone()[0], 1)

        self.run_sync(self.engine.reconcile_campaigns())
        self.assertEqual(completion_flags((self.ipad_root / CAMPAIGN_PATH).read_bytes()),
                         {"from-mac": True})
        self.assertEqual(self.state.db.execute(
            "SELECT count(*) FROM operations WHERE state='prepared'").fetchone()[0], 0)

    def test_late_target_edit_is_preserved_then_reparsed_before_retry(self):
        self.put(self.mac_root, b'{"completedCampaigns":{"from-mac":true}}')
        target = self.put(self.ipad_root, b'{"settings":{"old":1},"completedCampaigns":{}}')

        def late_edit(rel):
            if rel == ".vcmi-usb-sync/staging/" + self.state.pending()[0]["id"]:
                target.write_bytes(b'{"settings":{"late":2},"completedCampaigns":{}}')

        self.ipad.after_write = late_edit
        with self.assertRaises(ChangedDuringRead):
            self.run_sync(self.engine.reconcile_campaigns())
        late = target.read_bytes()
        self.assertIn(b'"late":2', late)
        self.run_sync(self.engine.recover())
        self.assertIn(b'"late":2', target.read_bytes())
        self.run_sync(self.engine.reconcile_campaigns())
        self.assertIn(b'"late":2', target.read_bytes())
        self.assertEqual(completion_flags(target.read_bytes()), {"from-mac": True})

    def test_invalid_jsonc_duplicate_keys_values_and_oversize_fail_closed(self):
        malformed = (
            b'{',
            b'{"completedCampaigns":{"x":true,"x":true}}',
            b'{"completedCampaigns":{"x":1}}',
            b'{"completedCampaigns":[]}',
            b'{"completedCampaigns":{"x":true},"completedCampaigns":{"y":true}}',
            b'{/* never closed',
            b'{' + b' ' * (4 * 1024 * 1024) + b'}',
            b'{"nested":' + b'[' * 130 + b'0' + b']' * 130 + b'}',
        )
        for payload in malformed:
            with self.subTest(payload=payload[:48]):
                self.put(self.mac_root, b'{"completedCampaigns":{"valid":true}}')
                self.put(self.ipad_root, payload)
                before_mac = (self.mac_root / CAMPAIGN_PATH).read_bytes()
                before_ipad = (self.ipad_root / CAMPAIGN_PATH).read_bytes()
                with self.assertRaises(ScopeError):
                    self.run_sync(self.engine.reconcile_campaigns())
                self.assertEqual((self.mac_root / CAMPAIGN_PATH).read_bytes(), before_mac)
                self.assertEqual((self.ipad_root / CAMPAIGN_PATH).read_bytes(), before_ipad)
                self.assertEqual(self.state.metadata("campaign_completions_v1"), None)

    def test_generic_reconcile_never_replaces_campaign_config(self):
        left = b'{"settings":{"mac":true},"completedCampaigns":{"a":true}}'
        right = b'{"settings":{"ipad":true},"completedCampaigns":{"b":true}}'
        self.put(self.mac_root, left)
        self.put(self.ipad_root, right)
        self.run_sync(self.engine.reconcile([CAMPAIGN_PATH]))
        self.assertEqual((self.mac_root / CAMPAIGN_PATH).read_bytes(), left)
        self.assertEqual((self.ipad_root / CAMPAIGN_PATH).read_bytes(), right)

    def test_generic_transfer_and_pending_journal_cannot_target_campaign_path(self):
        with self.assertRaises(ScopeError):
            self.run_sync(self.engine.transfer("mac", CAMPAIGN_PATH, CAMPAIGN_PATH,
                                               CAMPAIGN_PATH, "a" * 64, "b" * 64))
        op = {"id": "c" * 32, "key": CAMPAIGN_PATH, "source_side": "mac",
              "target_side": "ipad", "source_path": CAMPAIGN_PATH,
              "target_path": CAMPAIGN_PATH, "new": "a" * 64, "old": "b" * 64,
              "stage": str(self.state.staging / ("c" * 32)),
              "temp": ".vcmi-usb-sync/staging/" + "c" * 32,
              "retired": ".vcmi-usb-sync/retired/" + "c" * 32}
        with self.assertRaises(ScopeError):
            self.state.validate_operation(op)

    def test_jsonc_patch_preserves_false_and_trailing_comma_syntax(self):
        original = (b'{\n  "keep": 1,\n  "completedCampaigns": {"done": false,},\n}\n')
        result = add_completion_flags(original, {"done", "new"})
        self.assertEqual(completion_flags(result), {"done": True, "new": True})
        self.assertIn(b'"keep": 1', result)
        self.assertIn(b'"completedCampaigns": {"done": true, "new": true,}', result)


if __name__ == "__main__":
    unittest.main()
