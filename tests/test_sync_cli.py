import asyncio
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from vcmi_usb_sync.config import TEST_MARKER, TEST_MARKER_TEXT
from vcmi_usb_sync.config import Config
from vcmi_usb_sync.files import LocalStore
from vcmi_usb_sync.sync import _run
from vcmi_usb_sync.model import ScopeError
from vcmi_usb_sync.state import State
from vcmi_usb_sync.config import load_config, prepare_state
from vcmi_usb_sync.sync import main


class SyncCliTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        base = Path(self.temporary.name)
        profile = base / "profile"
        profile.mkdir()
        (profile / TEST_MARKER).write_text(TEST_MARKER_TEXT, encoding="utf-8")
        self.config = base / "local-config.json"
        self.config.write_text(json.dumps({
            "device_udid": "a" * 40,
            "app_bundle_id": "org.example.vcmi.test",
            "device_product_type": "iPad-test",
            "expected_app_version": "1.2.3-test",
            "mac_data_root": str(profile),
            "state_root": str(base / "private-state"),
            "transport": "automatic",
        }), encoding="utf-8")

    def tearDown(self):
        self.temporary.cleanup()

    def test_check_is_local_and_does_not_create_state_or_connect(self):
        output = io.StringIO()
        with patch("vcmi_usb_sync.sync.RemoteStore.connect") as connect, contextlib.redirect_stdout(output):
            result = main(["check", "--config", str(self.config)])
        self.assertEqual(result, 0)
        self.assertIn("valid", output.getvalue())
        connect.assert_not_called()
        self.assertFalse((Path(self.temporary.name) / "private-state").exists())

    def test_run_requires_manual_confirmation_before_network_access(self):
        error = io.StringIO()
        with patch("vcmi_usb_sync.sync.RemoteStore.connect") as connect, contextlib.redirect_stderr(error):
            result = main(["run", "--config", str(self.config)])
        self.assertEqual(result, 2)
        self.assertIn("--confirm-test-profile", error.getvalue())
        connect.assert_not_called()

    def test_missing_config_fails_before_network_access(self):
        error = io.StringIO()
        with patch("vcmi_usb_sync.sync.RemoteStore.connect") as connect, contextlib.redirect_stderr(error):
            result = main(["check", "--config", str(Path(self.temporary.name) / "missing.json")])
        self.assertEqual(result, 2)
        connect.assert_not_called()

    def test_recovery_rejects_pending_library_write_before_touching_game_files(self):
        config = load_config(self.config)
        root = prepare_state(config)
        journal = State(root)
        ident = "b" * 32
        rel = "Maps/out-of-scope.vmap"
        op = dict(id=ident, key=rel, source_side="mac", target_side="ipad",
                  source_path=rel, target_path=rel, new="a" * 64, old=None,
                  stage=str(journal.staging / ident), temp=".vcmi-usb-sync/staging/" + ident,
                  retired=".vcmi-usb-sync/retired/" + ident)
        journal.operation(op)
        journal.close()
        remote_dir = Path(self.temporary.name) / "ipad"
        remote_dir.mkdir()

        class TestRemote(LocalStore):
            app_version = config.expected_app_version

            async def close(self):
                pass

            async def info(self, rel):
                self.touched = True
                return await super().info(rel)

        remote = TestRemote(remote_dir)
        remote.touched = False

        async def connect(**kwargs):
            return remote

        with self.assertRaises(ScopeError):
            asyncio.run(_run(config, remote_factory=connect))
        self.assertFalse(remote.touched)
        journal = State(root)
        self.assertEqual(journal.pending(), [op])
        journal.close()

    def test_one_pass_creates_and_updates_files_in_both_directions(self):
        base = Path(self.temporary.name)
        mac_root = base / "profile"
        ipad_root = base / "ipad-test-app"
        for root in (mac_root, ipad_root):
            (root / "Saves").mkdir(parents=True)
            (root / "Maps").mkdir(parents=True)
        (mac_root / "Saves" / "shared.vsgm1").write_bytes(b"initial common save")
        (ipad_root / "Saves" / "shared.vsgm1").write_bytes(b"initial common save")
        config = Config(
            "a" * 40, "org.example.vcmi.test", "iPad-test", "1.2.3-test",
            mac_root, base / "private-state", "automatic",
        )

        class FakeIPadStore(LocalStore):
            app_version = "1.2.3-test"
            connection_type = "USB"

            async def close(self):
                pass

        async def connect(**kwargs):
            return FakeIPadStore(ipad_root)

        def run_one_pass():
            return asyncio.run(_run(config, remote_factory=connect))

        run_one_pass()
        (mac_root / "Maps" / "private-map").write_bytes(b"local only")
        (ipad_root / "Maps" / "private-map-2").write_bytes(b"iPad only")
        (mac_root / "Saves" / "mac-created.vsgm1").write_bytes(b"created on Mac")
        (ipad_root / "Saves" / "ipad-created.vsgm1").write_bytes(b"created on iPad")
        run_one_pass()
        self.assertFalse((ipad_root / "Maps" / "private-map").exists())
        self.assertFalse((mac_root / "Maps" / "private-map-2").exists())
        self.assertEqual((ipad_root / "Saves" / "mac-created.vsgm1").read_bytes(), b"created on Mac")
        self.assertEqual((mac_root / "Saves" / "ipad-created.vsgm1").read_bytes(), b"created on iPad")

        (mac_root / "Saves" / "shared.vsgm1").write_bytes(b"updated by Mac, version two")
        run_one_pass()
        self.assertEqual((ipad_root / "Saves" / "shared.vsgm1").read_bytes(), b"updated by Mac, version two")

        (ipad_root / "Saves" / "shared.vsgm1").write_bytes(b"updated by iPad, version three")
        run_one_pass()
        self.assertEqual((mac_root / "Saves" / "shared.vsgm1").read_bytes(), b"updated by iPad, version three")


if __name__ == "__main__":
    unittest.main()
