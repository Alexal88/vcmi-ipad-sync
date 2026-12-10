"""Strict local configuration for the manual, test-profile sync command."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

from .model import ScopeError

TEST_MARKER = ".vcmi-sync-test-profile"
TEST_MARKER_TEXT = "Disposable VCMI sync test profile; contains no live saves.\n"
STATE_MARKER = ".vcmi-ipad-sync-state.json"
REQUIRED_KEYS = frozenset({
    "device_udid", "app_bundle_id", "device_product_type", "expected_app_version",
    "mac_data_root", "state_root", "transport",
})


@dataclass(frozen=True)
class Config:
    device_udid: str
    app_bundle_id: str
    device_product_type: str
    expected_app_version: str
    mac_data_root: Path
    state_root: Path
    transport: str


def load_config(path: Path) -> Config:
    """Load a complete config; never discover identity or data paths implicitly."""
    if path.is_symlink() or not path.is_file():
        raise ScopeError("Configuration must be an existing regular local file")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise ScopeError("Configuration is unreadable or invalid JSON") from None
    if not isinstance(value, dict) or set(value) != REQUIRED_KEYS:
        raise ScopeError("Configuration must contain exactly the documented fields")

    udid = value["device_udid"]
    if (not isinstance(udid, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", udid)):
        raise ScopeError("A full device identifier must be supplied in the local configuration")
    udid = udid.replace("-", "").lower()
    bundle = value["app_bundle_id"]
    product = value["device_product_type"]
    version = value["expected_app_version"]
    if not isinstance(bundle, str) or not re.fullmatch(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+", bundle):
        raise ScopeError("An app bundle identifier must be supplied in the local configuration")
    if not any(part.lower().startswith("vcmi") for part in bundle.split(".")):
        raise ScopeError("Select a VCMI app with a bundle identifier component beginning with vcmi")
    if not isinstance(product, str) or not product.startswith("iPad") or len(product) > 80:
        raise ScopeError("A device product type must be supplied in the local configuration")
    if not isinstance(version, str) or not version.strip() or version.startswith("REPLACE_") or len(version) > 80:
        raise ScopeError("The expected VCMI version must be supplied in the local configuration")

    for key in ("mac_data_root", "state_root"):
        raw = value[key]
        if not isinstance(raw, str) or not raw or not Path(raw).expanduser().is_absolute():
            raise ScopeError(f"{key} must be an explicit absolute local path")
    raw_root = Path(value["mac_data_root"]).expanduser()
    if raw_root.is_symlink():
        raise ScopeError("The configured Mac data path cannot be a symbolic link")
    root = raw_root.resolve(strict=True)
    if not root.is_dir():
        raise ScopeError("The configured Mac data path must be a real directory")
    marker = root / TEST_MARKER
    if marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="utf-8") != TEST_MARKER_TEXT:
        raise ScopeError("The Mac data path is not marked as a disposable test profile")

    raw_state_root = Path(value["state_root"]).expanduser()
    if raw_state_root.is_symlink():
        raise ScopeError("The private state path cannot be a symbolic link")
    state_root = raw_state_root.resolve(strict=False)
    if state_root == root or root in state_root.parents or state_root in root.parents:
        raise ScopeError("The private state directory must be separate from the test data directory")
    if state_root.exists() and (state_root.is_symlink() or not state_root.is_dir()):
        raise ScopeError("The private state path must be a real directory")
    transport = value["transport"]
    if transport not in ("automatic", "USB", "Network"):
        raise ScopeError("transport must be automatic, USB, or Network")
    return Config(udid, bundle, product, version, root, state_root, transport)


def prepare_state(config: Config) -> Path:
    """Create or validate a private, identity-bound state directory."""
    root = config.state_root
    identity = {
        "scope": "Saves-v1",
        "device_udid": config.device_udid,
        "app_bundle_id": config.app_bundle_id,
        "mac_data_root": str(config.mac_data_root),
    }
    marker = root / STATE_MARKER
    if root.exists():
        if marker.is_symlink() or not marker.is_file():
            raise ScopeError("Existing state directory is not owned by this sync tool")
        try:
            existing = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            raise ScopeError("Existing state ownership marker is invalid") from None
        if existing != identity:
            raise ScopeError("Existing state belongs to a different configured device or profile")
    else:
        root.mkdir(mode=0o700, parents=True)
        os.chmod(root, 0o700)
        fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(identity, stream, sort_keys=True)
            stream.write("\n")
    return root
