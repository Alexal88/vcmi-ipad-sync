"""One-pass sync command. It never installs services or runs in the background."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import sys
from pathlib import Path

from .config import Config, load_config, prepare_state
from .engine import Engine
from .files import LocalStore
from .model import ScopeError
from .state import State
from .transport import RemoteStore


class SavesState(State):
    """Enforce the command's scope both when preparing and replaying journal entries."""

    def validate_operation(self, op):
        super().validate_operation(op)
        if "kind" in op or not all(op[k].startswith("Saves/") for k in ("key", "source_path", "target_path")):
            raise ScopeError("This journal operation is outside the Saves-only scope")


def _arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("check", help="validate local config and test-profile marker only")
    check.add_argument("--config", required=True, type=Path)
    run = sub.add_parser("run", help="perform one explicit sync pass")
    run.add_argument("--config", required=True, type=Path)
    run.add_argument("--confirm-test-profile", action="store_true",
                     help="confirm this manual run uses the marked disposable profile")
    return parser.parse_args(argv)


def _read_config(path: Path) -> Config:
    try:
        return load_config(path.expanduser())
    except (OSError, ScopeError) as exc:
        if isinstance(exc, ScopeError):
            raise
        raise ScopeError("Local configuration could not be read") from None


async def _run(config: Config, remote_factory=RemoteStore.connect) -> dict[str, int]:
    remote = await remote_factory(
        udid=config.device_udid,
        bundle_id=config.app_bundle_id,
        product_type=config.device_product_type,
        connection_type=None if config.transport == "automatic" else config.transport,
    )
    state = None
    lock_file = None
    try:
        if remote.app_version != config.expected_app_version:
            raise ScopeError("The connected VCMI app version does not match local configuration")
        state_root = prepare_state(config)
        lock_file = (state_root / ".run.lock").open("a")
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ScopeError("A sync run already owns this state directory") from None
        state = SavesState(state_root)
        engine = Engine(LocalStore(config.mac_data_root), remote, state, quiet=2.0)
        # A manual pass forces fresh content hashes so a same-size, same-time
        # edit cannot be hidden by persistent metadata cache hints.
        await engine.reconcile(prefixes=["Saves"], force=True)
        return dict(engine.stats)
    finally:
        if state is not None:
            state.close()
        if lock_file is not None:
            lock_file.close()
        await remote.close()


def main(argv=None) -> int:
    args = _arguments(argv)
    try:
        config = _read_config(args.config)
        if args.command == "check":
            print("Local config and disposable-profile marker are valid.")
            return 0
        if not args.confirm_test_profile:
            raise ScopeError("A run requires --confirm-test-profile")
        stats = asyncio.run(_run(config))
        print("One sync pass finished: " + ", ".join(f"{key}={value}" for key, value in sorted(stats.items())))
        return 3 if stats["conflicts"] or stats["deferred"] else 0
    except ScopeError as exc:
        print(f"Stopped safely: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        # Do not echo device identifiers, filesystem paths, remote messages or
        # file names to the terminal; the class is enough for the next diagnosis.
        print(f"Sync failed: {type(exc).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
