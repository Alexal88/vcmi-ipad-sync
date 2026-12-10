import json
import tempfile
import unittest
from pathlib import Path

from vcmi_usb_sync.config import STATE_MARKER, TEST_MARKER, TEST_MARKER_TEXT, load_config, prepare_state
from vcmi_usb_sync.model import ScopeError


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        base = Path(self.temporary.name)
        self.profile = base / "disposable-profile"
        self.profile.mkdir()
        (self.profile / TEST_MARKER).write_text(TEST_MARKER_TEXT, encoding="utf-8")
        self.state = base / "private-state"
        self.config_path = base / "local-config.json"
        self.values = {
            "device_udid": "a" * 40,
            "app_bundle_id": "org.example.vcmi.test",
            "device_product_type": "iPad-test",
            "expected_app_version": "1.2.3-test",
            "mac_data_root": str(self.profile),
            "state_root": str(self.state),
            "transport": "automatic",
        }

    def tearDown(self):
        self.temporary.cleanup()

    def write_config(self, **updates):
        values = {**self.values, **updates}
        self.config_path.write_text(json.dumps(values), encoding="utf-8")
        return load_config(self.config_path)

    def test_requires_exact_explicit_fields_and_marked_disposable_profile(self):
        del self.values["device_udid"]
        self.config_path.write_text(json.dumps(self.values), encoding="utf-8")
        with self.assertRaises(ScopeError):
            load_config(self.config_path)
        self.values["device_udid"] = "a" * 40
        (self.profile / TEST_MARKER).unlink()
        self.config_path.write_text(json.dumps(self.values), encoding="utf-8")
        with self.assertRaises(ScopeError):
            load_config(self.config_path)

    def test_rejects_live_profile_unmarked_paths_and_overlapping_state(self):
        with tempfile.TemporaryDirectory() as live:
            self.config_path.write_text(json.dumps({**self.values, "mac_data_root": live}), encoding="utf-8")
            with self.assertRaises(ScopeError):
                load_config(self.config_path)
        self.config_path.write_text(json.dumps({**self.values, "state_root": str(self.profile / "state")}), encoding="utf-8")
        with self.assertRaises(ScopeError):
            load_config(self.config_path)

    def test_rejects_unknown_transport_and_invalid_device_identity(self):
        for updates in ({"transport": "WiFi"}, {"device_udid": "unknown"},
                        {"app_bundle_id": "org.example.unrelated.test"}):
            with self.subTest(updates=updates):
                self.config_path.write_text(json.dumps({**self.values, **updates}), encoding="utf-8")
                with self.assertRaises(ScopeError):
                    load_config(self.config_path)

    def test_custom_vcmi_build_has_no_required_test_suffix(self):
        self.assertEqual(self.write_config(app_bundle_id="org.example.vcmiclient").app_bundle_id,
                         "org.example.vcmiclient")

    def test_state_directory_is_private_and_bound_to_one_profile_and_device(self):
        config = self.write_config()
        root = prepare_state(config)
        marker = root / STATE_MARKER
        self.assertEqual(root.stat().st_mode & 0o777, 0o700)
        self.assertEqual(marker.stat().st_mode & 0o777, 0o600)
        self.assertEqual(prepare_state(config), root)
        changed = self.write_config(device_udid="b" * 40)
        with self.assertRaises(ScopeError):
            prepare_state(changed)

    def test_state_path_refuses_unowned_existing_directory(self):
        self.state.mkdir()
        (self.state / "important.txt").write_text("leave alone")
        config = self.write_config()
        with self.assertRaises(ScopeError):
            prepare_state(config)
        self.assertTrue((self.state / "important.txt").exists())


if __name__ == "__main__":
    unittest.main()
