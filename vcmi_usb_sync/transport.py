"""Paired USB/Network HouseArrest transport for an explicitly configured app."""

from __future__ import annotations

import asyncio
import os
import stat as statmod
import threading
import time
import unicodedata
from pathlib import Path
from typing import Awaitable, Callable

from pymobiledevice3.exceptions import (
    AfcException,
    BadDevError,
    ConnectionTerminatedError,
    ConnectionFailedError,
    DeviceNotFoundError,
    InvalidConnectionError,
)
from pymobiledevice3.lockdown import create_using_usbmux
from pymobiledevice3.services.afc import AfcError
from pymobiledevice3.services.house_arrest import HouseArrestService
from pymobiledevice3.services.installation_proxy import InstallationProxyService
from pymobiledevice3.usbmux import create_mux, list_devices

from .model import ChangedDuringRead, ScopeError, Stamp
from .paired_network import secure_network
from .paths import EXACT, INTERNAL, ROOTS, matches_excluded, relative
DOCUMENTS = "/Documents"
CHUNK = 1024 * 1024
TRANSPORTS = ("USB", "Network")
AFC_REQUEST_TIMEOUT = 15.0
AFC_CLOSE_TIMEOUT = 5.0


def canonical_transports(devices, udid: str) -> tuple[str, ...]:
    """Return supported routes for the explicitly configured target."""
    present = {
        transport
        for device in devices
        if device.matches_udid(udid)
        for transport in TRANSPORTS
        if device.connection_type == transport
    }
    return tuple(transport for transport in TRANSPORTS if transport in present)


def preferred_transport(available: tuple[str, ...] | None) -> str | None:
    """Choose USB first, then Network; None means discovery is unknown/empty."""
    if available is None:
        return None
    return next((transport for transport in TRANSPORTS if transport in available), None)


def _ns(value) -> int:
    return int(round(value.timestamp() * 1_000_000_000))


def _is_missing(exc: BaseException) -> bool:
    # AFC status is the authority. Do not translate generic transport/read errors
    # into absence; doing so could turn a transient disconnect into data loss.
    return isinstance(exc, AfcException) and getattr(exc, "status", None) == AfcError.OBJECT_NOT_FOUND


class RemoteStore:
    _pending_cleanup_tasks = set()

    def __init__(self, lockdown, afc, app_version: str, excluded_prefixes=()):
        self.lock = lockdown
        self.afc = afc
        self.app_version = app_version
        self.excluded_prefixes = tuple(excluded_prefixes)
        self.connection_type = lockdown.service.mux_device.connection_type
        self._closed = False
        self._close_task = None
        self.last_io_success_monotonic = None

    async def _request(self, method: str, *args, **kwargs):
        if self._closed:
            raise ConnectionTerminatedError()
        try:
            result = await asyncio.wait_for(
                getattr(self.afc, method)(*args, **kwargs), timeout=AFC_REQUEST_TIMEOUT
            )
        except asyncio.CancelledError:
            await self._invalidate()
            raise
        except AfcException:
            # AFC status errors describe the requested operation, not a dead
            # session (for example, a confirmed missing path).
            raise
        except (asyncio.TimeoutError, ConnectionTerminatedError, ConnectionFailedError,
                InvalidConnectionError, BadDevError, OSError, EOFError):
            await self._invalidate()
            raise
        self.last_io_success_monotonic = time.monotonic()
        return result

    @classmethod
    def _track_cleanup(cls, task):
        cls._pending_cleanup_tasks.add(task)

        def settled(completed):
            cls._pending_cleanup_tasks.discard(completed)
            try:
                completed.exception()
            except BaseException:
                pass

        task.add_done_callback(settled)

    @classmethod
    async def _bounded_close(cls, owners):
        # Start both closes before waiting; a stalled HouseArrest close cannot
        # delay Lockdown close. This also serves partial connect cleanup, before
        # a RemoteStore exists.
        tasks = []
        for owner in owners:
            closer = getattr(owner, "close", None)
            if closer is not None:
                tasks.append(asyncio.create_task(cls._invoke_close(closer)))
        if not tasks:
            return
        done, pending = await asyncio.wait(tasks, timeout=AFC_CLOSE_TIMEOUT)
        for task in done:
            try:
                task.result()
            except BaseException:
                pass
        for task in pending:
            task.cancel()
            cls._track_cleanup(task)

    @staticmethod
    async def _invoke_close(closer):
        await closer()

    async def _close_resources(self):
        await self._bounded_close((self.afc, self.lock))

    async def _invalidate(self):
        self._closed = True
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_resources())
            self._track_cleanup(self._close_task)
        await asyncio.shield(self._close_task)

    @classmethod
    async def connect(
        cls, *, udid: str, bundle_id: str, product_type: str,
        connection_type: str | None = None, excluded_prefixes=(),
    ) -> "RemoteStore":
        if (not isinstance(udid, str) or len(udid.replace("-", "")) != 40
                or any(c not in "0123456789abcdefABCDEF" for c in udid.replace("-", ""))
                or not isinstance(bundle_id, str) or not bundle_id
                or not isinstance(product_type, str) or not product_type):
            raise ScopeError("Device and app identity must be supplied explicitly")
        udid = udid.replace("-", "").lower()
        if connection_type not in (None, *TRANSPORTS):
            raise ScopeError("Connection type must be USB, Network, or automatic")
        available = canonical_transports(await list_devices(), udid)
        if connection_type is not None:
            candidates = (connection_type,) if connection_type in available else ()
        else:
            candidates = tuple(transport for transport in TRANSPORTS if transport in available)
        if not candidates:
            raise DeviceNotFoundError(udid)

        lock = None
        attempted: set[str] = set()
        while candidates:
            transport = candidates[0]
            attempted.add(transport)
            try:
                lock = await create_using_usbmux(serial=udid, connection_type=transport, autopair=False)
                break
            except (DeviceNotFoundError, ConnectionFailedError, BadDevError):
                if connection_type is not None:
                    raise
                # Only retry a route-discovery/connection race, and only when
                # another route is now present for this exact device.
                current = canonical_transports(await list_devices(), udid)
                fallback = next((item for item in current if item not in attempted), None)
                if fallback is None:
                    raise
                candidates = (fallback,)
        afc = None
        try:
            if lock.service.mux_device.connection_type != transport:
                raise ScopeError("Established route did not match the selected transport")
            if lock.udid.replace("-", "").lower() != udid or lock.product_type != product_type:
                raise ScopeError("Connected device identity or product type did not match")
            if transport == "Network":
                secure_network(lock)
            async with InstallationProxyService(lock) as install:
                apps = await install.get_apps(bundle_identifiers=[bundle_id])
            app = apps.get(bundle_id)
            if not app:
                raise ScopeError("VCMI app is not installed on the target device")
            app_version = app.get("CFBundleShortVersionString") or app.get("CFBundleVersion")
            if not isinstance(app_version, str) or not app_version:
                raise ScopeError("VCMI app version is unavailable")
            afc = await HouseArrestService.create(lock, bundle_id, documents_only=True)
            return cls(lock, afc, app_version, excluded_prefixes)
        except BaseException:
            await cls._bounded_close((afc, lock))
            raise

    def _path(self, rel: str, *, internal: bool = False) -> tuple[str, str]:
        value = relative(rel, internal=internal)
        if value != rel:
            raise ScopeError("Path must use normalized Unicode spelling")
        if not internal and matches_excluded(value, self.excluded_prefixes):
            raise ScopeError("Path is excluded for this app endpoint")
        return value, DOCUMENTS + "/" + value

    async def _stat(self, path: str):
        try:
            return await self._request("stat", path)
        except BaseException as exc:
            if _is_missing(exc):
                return None
            raise

    async def _checked_path(self, rel: str, *, internal: bool = False, create_parents: bool = False) -> str:
        value, full = self._path(rel, internal=internal)
        parts = value.split("/")
        parent_parts = parts[:-1]
        current = DOCUMENTS
        for part in parent_parts:
            current += "/" + part
            info = await self._stat(current)
            if info is None:
                if not create_parents:
                    raise FileNotFoundError(current)
                await self._request("makedirs", current)
                info = await self._stat(current)
                if info is None:
                    raise FileNotFoundError(current)
            if info.get("st_ifmt") == "S_IFLNK":
                raise ScopeError("Symbolic links are outside the transport contract")
            if info.get("st_ifmt") != "S_IFDIR":
                raise ScopeError("A path component is not a directory")
            names = await self._request("listdir", "/".join(current.split("/")[:-1]) or "/")
            self._check_collisions(names)
        return full

    @staticmethod
    def _check_collisions(names: list[str]) -> None:
        seen: dict[str, str] = {}
        for name in names:
            if name in (".", "..") or name.startswith("."):
                continue
            key = unicodedata.normalize("NFC", name).casefold()
            if key in seen and seen[key] != name:
                raise ScopeError("Case-folded or Unicode-colliding names are unsupported")
            seen[key] = name

    def _stamp(self, info: dict) -> Stamp:
        if info.get("st_ifmt") == "S_IFLNK":
            raise ScopeError("Symbolic links are outside the transport contract")
        return Stamp(int(info["st_size"]), _ns(info["st_mtime"]))

    async def info(self, rel: str) -> Stamp | None:
        try:
            full = await self._checked_path(rel, internal=rel.startswith(INTERNAL + "/"))
        except FileNotFoundError:
            return None
        info = await self._stat(full)
        if info is None:
            return None
        if info.get("st_ifmt") != "S_IFREG":
            raise ScopeError("Expected a regular file")
        return self._stamp(info)

    async def saves_root_identity(self) -> str | None:
        """Confirm this connected container has a readable, present Saves directory."""
        folder = DOCUMENTS + "/Saves"
        tokens = []
        for path in (DOCUMENTS, folder):
            info = await self._stat(path)
            if info is None:
                return None
            if info.get("st_ifmt") != "S_IFDIR":
                raise ScopeError("Expected a directory at the paired save root")
            birth = info.get("st_birthtime")
            tokens.extend((str(info.get("st_ino", "")), str(_ns(birth)) if birth else ""))
        self._check_collisions(await self._request("listdir", folder))
        return ":".join(tokens)

    async def entries(
        self, prefixes: list[str] | None = None,
        checkpoint: Callable[[str], Awaitable[None]] | None = None,
    ) -> dict[str, Stamp]:
        selected = list(ROOTS + EXACT) if prefixes is None else prefixes
        result: dict[str, Stamp] = {}
        for item in selected:
            if matches_excluded(item, self.excluded_prefixes):
                continue
            value, _ = self._path(item)
            try:
                full = await self._checked_path(value)
            except FileNotFoundError:
                continue
            info = await self._stat(full)
            if info is None:
                continue
            if info.get("st_ifmt") == "S_IFLNK":
                raise ScopeError("Symbolic links are outside the transport contract")
            if info.get("st_ifmt") == "S_IFREG":
                result[value] = self._stamp(info)
                continue
            if info.get("st_ifmt") != "S_IFDIR":
                raise ScopeError("Expected a file or directory")
            await self._walk(value, full, result, checkpoint)
        return result

    async def _walk(
        self, rel_dir: str, full_dir: str, result: dict[str, Stamp],
        checkpoint: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        names = await self._request("listdir", full_dir)
        self._check_collisions(names)
        for name in names:
            if name.startswith("."):
                continue
            child_rel = rel_dir + "/" + name
            if matches_excluded(child_rel, self.excluded_prefixes):
                continue
            _, child = self._path(child_rel)
            if checkpoint is not None:
                try:
                    await checkpoint(child_rel)
                except asyncio.CancelledError:
                    await self._invalidate()
                    raise
            info = await self._stat(child)
            if info is None:
                continue
            kind = info.get("st_ifmt")
            if kind == "S_IFLNK":
                raise ScopeError("Symbolic links are outside the transport contract")
            if kind == "S_IFDIR":
                await self._walk(child_rel, child, result, checkpoint)
            elif kind == "S_IFREG":
                result[child_rel] = self._stamp(info)
            else:
                raise ScopeError("Unsupported device file type")

    async def read_to(
        self, rel: str, local_path: str | os.PathLike,
        checkpoint: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        full = await self._checked_path(rel, internal=rel.startswith(INTERNAL + "/"))
        before_info = await self._stat(full)
        if before_info is None:
            raise FileNotFoundError(rel)
        if before_info.get("st_ifmt") != "S_IFREG":
            raise ScopeError("Expected a regular file")
        before = self._stamp(before_info)
        handle = await self._request("fopen", full, "r")
        failed = False
        try:
            with open(local_path, "wb") as out:
                remaining = before.size
                while remaining:
                    data = await self._request("fread", handle, min(CHUNK, remaining))
                    if not data:
                        raise ChangedDuringRead(rel)
                    out.write(data)
                    remaining -= len(data)
                    if remaining and checkpoint is not None:
                        await checkpoint(rel)
        except asyncio.CancelledError:
            failed = True
            await self._invalidate()
            raise
        except BaseException:
            failed = True
            raise
        finally:
            if not self._closed:
                try:
                    await self._request("fclose", handle)
                except BaseException:
                    if not failed:
                        raise
        after_info = await self._stat(full)
        if after_info is None or after_info.get("st_ifmt") != "S_IFREG" or self._stamp(after_info) != before:
            raise ChangedDuringRead(rel)

    async def write_from(self, local_path: str | os.PathLike, rel: str) -> None:
        internal = rel.startswith(INTERNAL + "/")
        full = await self._checked_path(rel, internal=internal, create_parents=True)
        local = Path(local_path)
        local_info = local.lstat()
        if not statmod.S_ISREG(local_info.st_mode):
            raise ScopeError("Local source must be a regular file")
        handle = await self._request("fopen", full, "w")
        failed = False
        try:
            with local.open("rb") as src:
                while chunk := src.read(CHUNK):
                    await self._request("fwrite", handle, chunk, chunk_size=CHUNK)
        except BaseException:
            failed = True
            raise
        finally:
            if not self._closed:
                try:
                    await self._request("fclose", handle)
                except BaseException:
                    if not failed:
                        raise
        if local.stat().st_size != local_info.st_size or local.stat().st_mtime_ns != local_info.st_mtime_ns:
            raise ChangedDuringRead(str(local))

    async def rename(self, src: str, dst: str) -> None:
        src_internal = src.startswith(INTERNAL + "/")
        dst_internal = dst.startswith(INTERNAL + "/")
        source = await self._checked_path(src, internal=src_internal)
        target = await self._checked_path(dst, internal=dst_internal, create_parents=True)
        if await self._stat(source) is None:
            raise FileNotFoundError(src)
        if await self._stat(target) is not None:
            raise FileExistsError(dst)
        await self._request("rename", source, target)

    async def remove_internal(self, rel: str) -> None:
        if not rel.startswith(INTERNAL + "/"):
            raise ScopeError("Removal is restricted to internal staging paths")
        try:
            full = await self._checked_path(rel, internal=True)
        except FileNotFoundError:
            return
        if not rel.startswith(INTERNAL + "/") or await self._stat(full) is None:
            return
        await self._request("rm_single", full)

    async def close(self) -> None:
        if self._closed:
            if self._close_task is not None:
                await asyncio.shield(self._close_task)
            return
        await self._invalidate()


def monitor_connections(
    udid: str, callback: Callable[[tuple[str, ...] | None], None], stop_event: threading.Event
) -> None:
    """Report exact-target route availability; None means discovery is unknown."""
    async def run() -> None:
        available: tuple[str, ...] | None = None
        reported = False

        def report(value: tuple[str, ...] | None) -> None:
            nonlocal available, reported
            if not reported or value != available:
                available = value
                reported = True
                callback(value)

        while not stop_event.is_set():
            mux = None
            try:
                initial = await list_devices()
                report(canonical_transports(initial, udid))
                mux = await create_mux()
                await mux.listen()
                while not stop_event.is_set():
                    try:
                        await asyncio.wait_for(mux.receive_device_state_update(), timeout=0.5)
                    except asyncio.TimeoutError:
                        continue
                    report(canonical_transports(mux.devices, udid))
            except Exception:
                report(None)
                if not stop_event.is_set():
                    await asyncio.sleep(0.5)
            finally:
                if mux is not None:
                    try:
                        await mux.close()
                    except Exception:
                        pass
    asyncio.run(run())
