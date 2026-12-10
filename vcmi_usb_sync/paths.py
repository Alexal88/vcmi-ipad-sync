from pathlib import PurePosixPath
import re
import unicodedata
from .model import ScopeError

ROOTS = ("Saves", "Maps", "Mods", "Data", "Mp3")
EXACT = ("config/modSettings.json", "config/persistentStorage.json")
INTERNAL = ".vcmi-usb-sync"
CONFIG_CONFLICT = re.compile(r"config/modSettings\.conflict-(?:mac|ipad)-[0-9a-f]{16}\.json")

def relative(value, internal=False):
    if not isinstance(value, str) or not value or "\x00" in value or "\\" in value:
        raise ScopeError("Invalid path")
    parts = value.split("/")
    if any(x in ("", ".", "..") for x in parts):
        raise ScopeError("Unsafe path components")
    if internal and parts[0] == INTERNAL:
        if len(parts) < 2 or any(x.startswith(".") for x in parts[1:]):
            raise ScopeError("Invalid internal path")
    elif any(x.startswith(".") for x in parts) or not (
        parts[0] in ROOTS or value in EXACT or CONFIG_CONFLICT.fullmatch(value)
    ):
        raise ScopeError("Path outside shared game data")
    return value

def identity(value):
    return unicodedata.normalize("NFC", relative(value))


def matches_excluded(value, prefixes):
    """Match endpoint exclusions by normalized, case-insensitive path identity."""
    key = identity(value).casefold()
    for prefix in prefixes:
        excluded = identity(prefix).casefold()
        if key == excluded or key.startswith(excluded + "/"):
            return True
    return False


def periodic_autosave(value):
    """Accept only periodic VCMI save layouts within the shared path contract."""
    parts = identity(value).split("/")
    if parts[0] != "Saves":
        return False
    return (re.fullmatch(r"Autosave-[0-9]+\.vsgm1", parts[-1], re.ASCII | re.I) is not None
            or (len(parts) == 4 and parts[1] == "Autosave"
                and re.fullmatch(r"[0-9]+\.vsgm1", parts[-1], re.ASCII | re.I) is not None))
