import asyncio
import tempfile
import ssl
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pymobiledevice3.exceptions import AfcException, NotPairedError, DeviceNotFoundError
from pymobiledevice3.services.afc import AfcError

from vcmi_usb_sync.model import ChangedDuringRead, ScopeError, Stamp
from vcmi_usb_sync.transport import (
    CHUNK, RemoteStore, canonical_transports,
    monitor_connections, preferred_transport,
)


TEST_UDID = "a" * 40
TEST_BUNDLE_ID = "com.example.vcmi.test"
TEST_PRODUCT_TYPE = "iPad-test"


class FakeAfc:
    def __init__(self):
        self.dirs = {"/Documents", "/Documents/Saves", "/Documents/.vcmi-usb-sync"}
        self.files = {"/Documents/Saves/one.sav": b"a" * (CHUNK + 17)}
        self.read_pos = 0
        self.read_requests = []
        self.writes = []
        self.stat_calls = {}
        self.mutate_after_read = False

    async def stat(self, path):
        self.stat_calls[path] = self.stat_calls.get(path, 0) + 1
        if path in self.dirs:
            return {"st_ifmt": "S_IFDIR", "st_size": 0, "st_mtime": datetime.fromtimestamp(10, timezone.utc)}
        if path in self.files:
            stamp = 10 if not self.mutate_after_read or self.read_pos == 0 else 11
            return {
                "st_ifmt": "S_IFREG",
                "st_size": len(self.files[path]),
                "st_mtime": datetime.fromtimestamp(stamp, timezone.utc),
            }
        raise AfcException("missing", AfcError.OBJECT_NOT_FOUND)

    async def listdir(self, path):
        if path == "/Documents":
            return ["Saves", ".vcmi-usb-sync"]
        if path == "/Documents/Saves":
            return ["one.sav"]
        return []

    async def fopen(self, path, mode="r"):
        self.read_pos = 0
        self.handle_path = path
        return 1

    async def fread(self, handle, size):
        self.read_requests.append(size)
        data = self.files[self.handle_path][self.read_pos : self.read_pos + size]
        self.read_pos += len(data)
        return data

    async def fclose(self, handle):
        pass

    async def close(self):
        self.closed = True


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.afc = FakeAfc()
        mux_device = type("MuxDevice", (), {"connection_type": "USB"})()
        lockdown = type("Lock", (), {"service": type("Service", (), {"mux_device": mux_device})()})()
        self.store = RemoteStore(lockdown, self.afc, "1.2.3")

    def run_async(self, coro):
        return asyncio.run(coro)

    def test_info_and_listing_use_relative_allowlist_and_skip_hidden(self):
        entries = self.run_async(self.store.entries(["Saves"]))
        self.assertEqual(set(entries), {"Saves/one.sav"})
        self.assertEqual(entries["Saves/one.sav"].size, CHUNK + 17)
        self.assertEqual(self.run_async(self.store.info("Saves/absent.sav")), None)

    def test_entries_awaits_optional_checkpoint_before_each_visible_child(self):
        async def scenario():
            seen = []

            async def checkpoint(path):
                await asyncio.sleep(0)
                seen.append(path)

            entries = await self.store.entries(["Saves"], checkpoint=checkpoint)
            self.assertEqual(set(entries), {"Saves/one.sav"})
            self.assertEqual(seen, ["Saves/one.sav"])

        self.run_async(scenario())

    def test_cancelling_entries_checkpoint_invalidates_session(self):
        async def scenario():
            lock_calls = []
            self.afc.closed = False

            async def record_lock_close():
                lock_calls.append(True)

            self.store.lock.close = record_lock_close
            entered = asyncio.Event()

            async def checkpoint(_path):
                entered.set()
                await asyncio.Event().wait()

            task = asyncio.create_task(self.store.entries(["Saves"], checkpoint=checkpoint))
            await entered.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(self.store._closed)
            self.assertTrue(self.afc.closed)
            self.assertEqual(lock_calls, [True])

        self.run_async(scenario())

    def test_paths_outside_allowlist_and_internal_removal_are_rejected(self):
        with self.assertRaises(ScopeError):
            self.run_async(self.store.info("Saves/../secret"))
        with self.assertRaises(ScopeError):
            self.run_async(self.store.remove_internal("Saves/one.sav"))

    def test_symlinks_and_casefold_collisions_are_rejected(self):
        self.afc.dirs.add("/Documents/Saves/link")
        async def linked(_path):
            return {"st_ifmt": "S_IFLNK", "st_size": 0, "st_mtime": datetime.fromtimestamp(10, timezone.utc)}
        self.afc.stat = linked
        with self.assertRaises(ScopeError):
            self.run_async(self.store.entries(["Saves/link"]))

        self.afc.stat = FakeAfc().stat
        async def colliding(path):
            if path == "/Documents/Saves":
                return {"st_ifmt": "S_IFDIR", "st_size": 0, "st_mtime": datetime.fromtimestamp(10, timezone.utc)}
            return await original_stat(path)
        original_stat = FakeAfc().stat
        self.afc.listdir = AsyncMock(side_effect=lambda path: ["A.sav", "a.sav"] if path == "/Documents/Saves" else ["Saves"])
        with self.assertRaises(ScopeError):
            self.run_async(self.store.entries(["Saves"]))

    def test_config_allowlist_is_exact_plus_mod_settings_conflict_aliases(self):
        self.assertIsNone(self.run_async(self.store.info("config/modSettings.json")))
        self.assertIsNone(self.run_async(self.store.info("config/persistentStorage.json")))
        for side in ("mac", "ipad"):
            name = f"config/modSettings.conflict-{side}-0123456789abcdef.json"
            self.assertIsNone(self.run_async(self.store.info(name)))
        for name in (
            "config/settings.json",
            "config/settings.conflict-mac-0123456789abcdef.json",
            "config/modSettings.conflict-other-0123456789abcdef.json",
            "config/modSettings.conflict-mac-0123456789abcdeg.json",
            "config/modSettings.conflict-mac-0123456789abcdef.json.bak",
            "config/modSettings.conflict-mac-0123456789abcdef/secret.json",
        ):
            with self.subTest(name=name), self.assertRaises(ScopeError):
                self.run_async(self.store.info(name))

    def test_info_does_not_treat_read_or_transport_errors_as_missing(self):
        async def broken(_path):
            raise AfcException("read failed", AfcError.READ_ERROR)

        self.afc.stat = broken
        with self.assertRaises(AfcException):
            self.run_async(self.store.info("Saves/one.sav"))

    def test_read_streams_at_most_one_mib_and_checks_stable_stamp(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "save"
            self.run_async(self.store.read_to("Saves/one.sav", target))
            self.assertEqual(target.read_bytes(), self.afc.files["/Documents/Saves/one.sav"])
        self.assertTrue(self.afc.read_requests)
        self.assertLessEqual(max(self.afc.read_requests), CHUNK)

    def test_read_checkpoint_runs_between_chunks_and_preserves_bytes(self):
        async def scenario(target):
            checkpoints = []

            async def checkpoint(path):
                checkpoints.append(path)
                await asyncio.sleep(0)

            await self.store.read_to("Saves/one.sav", target, checkpoint=checkpoint)
            self.assertEqual(checkpoints, ["Saves/one.sav"])

        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "save"
            self.run_async(scenario(target))
            self.assertEqual(target.read_bytes(), self.afc.files["/Documents/Saves/one.sav"])
        self.assertEqual(len(self.afc.read_requests), 2)

    def test_cancelling_read_checkpoint_invalidates_session_without_fclose(self):
        async def scenario(target):
            entered = asyncio.Event()
            lock_calls = []
            fclose_calls = []

            async def checkpoint(_path):
                entered.set()
                await asyncio.Event().wait()

            async def record_lock_close():
                lock_calls.append(True)

            async def record_fclose(_handle):
                fclose_calls.append(True)

            self.store.lock.close = record_lock_close
            self.afc.fclose = record_fclose
            task = asyncio.create_task(
                self.store.read_to("Saves/one.sav", target, checkpoint=checkpoint)
            )
            await entered.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(self.store._closed)
            self.assertTrue(self.afc.closed)
            self.assertEqual(lock_calls, [True])
            self.assertEqual(fclose_calls, [])

        with tempfile.TemporaryDirectory() as directory:
            self.run_async(scenario(Path(directory) / "save"))

    def test_read_detects_remote_mutation(self):
        self.afc.mutate_after_read = True
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ChangedDuringRead):
                self.run_async(self.store.read_to("Saves/one.sav", Path(directory) / "save"))

    def test_stalled_fread_times_out_and_bounds_stalled_fclose(self):
        async def scenario():
            self.afc.closed = False
            close_calls = []
            lock_calls = []
            handle_close_calls = []

            async def stalled_read(_handle, _size):
                await asyncio.Event().wait()

            async def stalled_afc_close():
                close_calls.append(True)
                await asyncio.Event().wait()

            async def stalled_handle_close(_handle):
                handle_close_calls.append(True)
                await asyncio.Event().wait()

            async def stalled_lock_close():
                lock_calls.append(True)
                await asyncio.Event().wait()

            self.afc.fread = stalled_read
            self.afc.fclose = stalled_handle_close
            self.afc.close = stalled_afc_close
            self.store.lock.close = stalled_lock_close
            with patch("vcmi_usb_sync.transport.AFC_REQUEST_TIMEOUT", 0.01), \
                 patch("vcmi_usb_sync.transport.AFC_CLOSE_TIMEOUT", 0.01), \
                 tempfile.TemporaryDirectory() as directory:
                with self.assertRaises(asyncio.TimeoutError):
                    await self.store.read_to("Saves/one.sav", Path(directory) / "save")
            self.assertTrue(self.store._closed)
            self.assertEqual(close_calls, [True])
            self.assertEqual(lock_calls, [True])
            self.assertEqual(handle_close_calls, [])

        self.run_async(scenario())

    def test_afc_close_error_does_not_skip_lockdown_close(self):
        async def scenario():
            lock_calls = []

            async def failed_afc_close():
                raise RuntimeError("close failed")

            async def record_lock_close():
                lock_calls.append(True)

            self.afc.close = failed_afc_close
            self.store.lock.close = record_lock_close
            await self.store.close()
            self.assertTrue(self.store._closed)
            self.assertEqual(lock_calls, [True])

        self.run_async(scenario())

    def test_ambiguous_rename_timeout_invalidates_session_without_replay(self):
        async def scenario():
            close_calls = []
            lock_calls = []
            rename_calls = []

            async def ambiguous_rename(*_args):
                rename_calls.append(True)
                await asyncio.Event().wait()

            async def record_afc_close():
                close_calls.append(True)

            async def record_lock_close():
                lock_calls.append(True)

            self.afc.rename = ambiguous_rename
            self.afc.close = record_afc_close
            self.store.lock.close = record_lock_close
            with patch("vcmi_usb_sync.transport.AFC_REQUEST_TIMEOUT", 0.01):
                with self.assertRaises(asyncio.TimeoutError):
                    await self.store.rename("Saves/one.sav", "Saves/renamed.sav")
            self.assertTrue(self.store._closed)
            self.assertEqual(rename_calls, [True])
            self.assertEqual(close_calls, [True])
            self.assertEqual(lock_calls, [True])

        self.run_async(scenario())

    def test_external_cancellation_invalidates_session_without_waiting_for_fclose(self):
        async def scenario():
            close_calls = []
            lock_calls = []
            read_started = asyncio.Event()

            async def stalled_read(_handle, _size):
                read_started.set()
                await asyncio.Event().wait()

            async def record_afc_close():
                close_calls.append(True)

            async def record_lock_close():
                lock_calls.append(True)

            self.afc.fread = stalled_read
            self.afc.close = record_afc_close
            self.store.lock.close = record_lock_close
            with patch("vcmi_usb_sync.transport.AFC_REQUEST_TIMEOUT", 1.0), \
                 patch("vcmi_usb_sync.transport.AFC_CLOSE_TIMEOUT", 0.05), \
                 tempfile.TemporaryDirectory() as directory:
                task = asyncio.create_task(self.store.read_to("Saves/one.sav", Path(directory) / "save"))
                await read_started.wait()
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertTrue(self.store._closed)
            self.assertEqual(close_calls, [True])
            self.assertEqual(lock_calls, [True])

        self.run_async(scenario())

    def _connection_lock(self, transport="USB", *, udid=TEST_UDID, product_type=TEST_PRODUCT_TYPE):
        mux_device = type("MuxDevice", (), {"connection_type": transport})()
        peer = type("Peer", (), {"getpeercert": lambda self, **kwargs: b"paired-device"})()
        writer = type("Writer", (), {"get_extra_info": lambda self, key: peer})()
        service = type("Service", (), {"mux_device": mux_device, "writer": writer})()
        return type("Lock", (), {
            "paired": True, "pair_record": {"DeviceCertificate": ssl.DER_cert_to_PEM_cert(b"paired-device")},
            "start_lockdown_service": AsyncMock(),
            "udid": udid, "product_type": product_type, "service": service, "close": AsyncMock()
        })()

    def _connect_patches(self, lock, routes, app=None):
        app = app or {TEST_BUNDLE_ID: {"CFBundleShortVersionString": "1.2.3"}}

        class Proxy:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def get_apps(self, **kwargs):
                return app

        afc = type("Afc", (), {"close": AsyncMock()})()
        create = AsyncMock(return_value=lock)
        patches = (
            patch("vcmi_usb_sync.transport.create_using_usbmux", new=create),
            patch("vcmi_usb_sync.transport.list_devices", new=AsyncMock(return_value=routes)),
            patch("vcmi_usb_sync.transport.InstallationProxyService", return_value=Proxy()),
            patch("vcmi_usb_sync.transport.HouseArrestService.create", new=AsyncMock(return_value=afc)),
        )
        return create, patches, afc

    def test_connect_prefers_usb_and_preserves_exact_identity_and_pairing(self):
        lock = self._connection_lock()
        routes = [
            type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                 "connection_type": "Network"})(),
            type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                 "connection_type": "USB"})(),
        ]
        create, patches, afc = self._connect_patches(lock, routes)
        with patches[0], patches[1], patches[2], patches[3]:
            result = self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
        create.assert_awaited_once_with(serial=TEST_UDID, connection_type="USB", autopair=False)
        self.assertEqual(result.app_version, "1.2.3")
        self.assertIs(result.lock, lock)
        self.assertIs(result.afc, afc)
        self.assertEqual(result.connection_type, "USB")

    def test_connect_uses_network_when_it_is_the_only_exact_target_route(self):
        lock = self._connection_lock("Network")
        routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": "Network"})()]
        create, patches, _ = self._connect_patches(lock, routes)
        with patches[0], patches[1], patches[2], patches[3]:
            self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
        create.assert_awaited_once_with(serial=TEST_UDID, connection_type="Network", autopair=False)

    def test_connect_reports_no_exact_target_route_without_attempting_connection(self):
        create = AsyncMock()
        with patch("vcmi_usb_sync.transport.list_devices", new=AsyncMock(return_value=[])), \
             patch("vcmi_usb_sync.transport.create_using_usbmux", new=create):
            with self.assertRaises(DeviceNotFoundError):
                self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
        create.assert_not_awaited()

    def test_connect_rejects_invalid_transport_and_incomplete_identity_before_discovery(self):
        listing = AsyncMock()
        with patch("vcmi_usb_sync.transport.list_devices", new=listing):
            for kwargs in (
                {"udid": TEST_UDID, "bundle_id": TEST_BUNDLE_ID, "product_type": TEST_PRODUCT_TYPE, "connection_type": "WiFi"},
                {"udid": "other", "bundle_id": TEST_BUNDLE_ID, "product_type": TEST_PRODUCT_TYPE},
                {"udid": "", "bundle_id": TEST_BUNDLE_ID, "product_type": TEST_PRODUCT_TYPE},
                {"udid": TEST_UDID, "bundle_id": "", "product_type": TEST_PRODUCT_TYPE},
                {"udid": TEST_UDID, "bundle_id": TEST_BUNDLE_ID, "product_type": ""},
            ):
                with self.subTest(kwargs=kwargs), self.assertRaises(ScopeError):
                    self.run_async(RemoteStore.connect(**kwargs))
        listing.assert_not_awaited()

    def test_explicit_endpoint_identity_and_exclusions_are_not_machine_defaults(self):
        lock = self._connection_lock()
        routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": "USB"})()]
        bundle = "org.example.vcmi.profile"
        create, patches, _ = self._connect_patches(
            lock, routes, app={bundle: {"CFBundleShortVersionString": "1.2.3"}})
        with patches[0], patches[1], patches[2], patches[3] as house_arrest:
            result = self.run_async(RemoteStore.connect(
                udid=TEST_UDID, bundle_id=bundle, product_type=TEST_PRODUCT_TYPE,
                excluded_prefixes=("Mods/generated-cache",)))
        create.assert_awaited_once_with(serial=TEST_UDID, connection_type="USB", autopair=False)
        house_arrest.assert_awaited_once_with(lock, bundle, documents_only=True)
        self.assertEqual(result.excluded_prefixes, ("Mods/generated-cache",))

    def test_configured_transport_exclusions_match_casefolded_paths(self):
        scoped = RemoteStore(self.store.lock, self.afc, "1.2.3", ("Mods/generated-cache",))
        forbidden = "Mods/Generated-Cache/V1/atlas.png"
        with self.assertRaises(ScopeError):
            scoped._path(forbidden)
        allowed = "Mods/generated-cache-old/keep.png"
        self.assertEqual(scoped._path(allowed)[0], allowed)

    def test_connect_does_not_fallback_for_pairing_failure(self):
        lock = self._connection_lock()
        routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": route})()
                  for route in ("USB", "Network")]
        create = AsyncMock(side_effect=NotPairedError("not paired"))
        with patch("vcmi_usb_sync.transport.list_devices", new=AsyncMock(return_value=routes)), \
             patch("vcmi_usb_sync.transport.create_using_usbmux", new=create):
            with self.assertRaises(NotPairedError):
                self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
        create.assert_awaited_once_with(serial=TEST_UDID, connection_type="USB", autopair=False)

    def test_explicit_transport_is_respected_when_both_routes_exist(self):
        lock = self._connection_lock("Network")
        routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": route})()
                  for route in ("USB", "Network")]
        create, patches, _ = self._connect_patches(lock, routes)
        with patches[0], patches[1], patches[2], patches[3]:
            result = self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE, connection_type="Network"))
        create.assert_awaited_once_with(serial=TEST_UDID, connection_type="Network", autopair=False)
        self.assertEqual(result.connection_type, "Network")

    def test_wrong_connected_product_is_closed_and_rejected(self):
        lock = self._connection_lock(product_type="iPhone10,1")
        routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": "USB"})()]
        create, patches, _ = self._connect_patches(lock, routes)
        with patches[0], patches[1], patches[2], patches[3]:
            with self.assertRaises(ScopeError):
                self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
        lock.close.assert_awaited_once()

    def test_wrong_product_preserves_identity_error_when_lock_close_stalls(self):
        async def scenario():
            lock = self._connection_lock(product_type="iPhone10,1")
            routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                          "connection_type": "USB"})()]
            create, patches, _ = self._connect_patches(lock, routes)

            async def stalled_close():
                await asyncio.Event().wait()

            lock.close = AsyncMock(side_effect=stalled_close)
            with patches[0], patches[1], patches[2], patches[3], \
                 patch("vcmi_usb_sync.transport.AFC_CLOSE_TIMEOUT", 0.01):
                with self.assertRaises(ScopeError):
                    await asyncio.wait_for(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE), timeout=0.2)
            lock.close.assert_awaited_once()
            create.assert_awaited_once()

        self.run_async(scenario())

    def test_connect_cancellation_during_installation_proxy_bounds_partial_cleanup(self):
        async def scenario():
            lock = self._connection_lock()
            routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                          "connection_type": "USB"})()]
            create = AsyncMock(return_value=lock)
            started = asyncio.Event()
            lock_close_calls = []

            class HangingProxy:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    pass

                async def get_apps(self, **kwargs):
                    started.set()
                    await asyncio.Event().wait()

            async def record_lock_close():
                lock_close_calls.append(True)

            lock.close = record_lock_close
            with patch("vcmi_usb_sync.transport.create_using_usbmux", new=create), \
                 patch("vcmi_usb_sync.transport.list_devices", new=AsyncMock(return_value=routes)), \
                 patch("vcmi_usb_sync.transport.InstallationProxyService", return_value=HangingProxy()), \
                 patch("vcmi_usb_sync.transport.AFC_CLOSE_TIMEOUT", 0.01):
                task = asyncio.create_task(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
                await started.wait()
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=0.2)
            self.assertEqual(lock_close_calls, [True])

        self.run_async(scenario())

    def test_connect_cancellation_during_house_arrest_bounds_partial_cleanup(self):
        async def scenario():
            lock = self._connection_lock()
            routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                          "connection_type": "USB"})()]
            create = AsyncMock(return_value=lock)
            started = asyncio.Event()
            lock_close_calls = []

            class Proxy:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    pass

                async def get_apps(self, **kwargs):
                    return {TEST_BUNDLE_ID: {"CFBundleShortVersionString": "1.2.3"}}

            async def house_arrest(*_args, **_kwargs):
                started.set()
                await asyncio.Event().wait()

            async def record_lock_close():
                lock_close_calls.append(True)

            lock.close = record_lock_close
            with patch("vcmi_usb_sync.transport.create_using_usbmux", new=create), \
                 patch("vcmi_usb_sync.transport.list_devices", new=AsyncMock(return_value=routes)), \
                 patch("vcmi_usb_sync.transport.InstallationProxyService", return_value=Proxy()), \
                 patch("vcmi_usb_sync.transport.HouseArrestService.create", new=house_arrest), \
                 patch("vcmi_usb_sync.transport.AFC_CLOSE_TIMEOUT", 0.01):
                task = asyncio.create_task(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
                await started.wait()
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=0.2)
            self.assertEqual(lock_close_calls, [True])

        self.run_async(scenario())

    def test_wrong_established_route_is_rejected_before_app_documents_open(self):
        lock = self._connection_lock("USB")
        routes = [type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": "Network"})()]
        _, patches, _ = self._connect_patches(lock, routes)
        with patches[0], patches[1], patches[2], patches[3] as house_arrest:
            with self.assertRaises(ScopeError):
                self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE, connection_type="Network"))
        house_arrest.assert_not_awaited()
        lock.close.assert_awaited_once()

    def test_connect_falls_back_only_after_route_disappears(self):
        usb = type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                  "connection_type": "USB"})()
        network = type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": "Network"})()
        lock = self._connection_lock("Network")
        create = AsyncMock(side_effect=[DeviceNotFoundError(TEST_UDID), lock])
        listing = AsyncMock(side_effect=[[usb], [network]])
        app = {TEST_BUNDLE_ID: {"CFBundleShortVersionString": "1.2.3"}}

        class Proxy:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): pass
            async def get_apps(self, **kwargs): return app

        afc = type("Afc", (), {"close": AsyncMock()})()
        with patch("vcmi_usb_sync.transport.list_devices", new=listing), \
             patch("vcmi_usb_sync.transport.create_using_usbmux", new=create), \
             patch("vcmi_usb_sync.transport.InstallationProxyService", return_value=Proxy()), \
             patch("vcmi_usb_sync.transport.HouseArrestService.create", new=AsyncMock(return_value=afc)):
            result = self.run_async(RemoteStore.connect(udid=TEST_UDID, bundle_id=TEST_BUNDLE_ID, product_type=TEST_PRODUCT_TYPE))
        self.assertEqual(result.connection_type, "Network")
        self.assertEqual([call.kwargs["connection_type"] for call in create.await_args_list], ["USB", "Network"])

    def test_connection_availability_is_canonical_and_preference_is_shared(self):
        usb = type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                  "connection_type": "USB"})()
        network = type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                      "connection_type": "Network"})()
        other = type("Device", (), {"matches_udid": lambda self, udid: False,
                                     "connection_type": "USB"})()
        self.assertEqual(canonical_transports([network, other, usb], TEST_UDID), ("USB", "Network"))
        self.assertEqual(preferred_transport(("Network", "USB")), "USB")
        self.assertEqual(preferred_transport(("Network",)), "Network")
        self.assertIsNone(preferred_transport(None))
        self.assertIsNone(preferred_transport(()))

    def test_monitor_reports_tuple_and_unknown_on_discovery_error(self):
        device = type("Device", (), {"matches_udid": lambda self, udid: udid == TEST_UDID,
                                     "connection_type": "Network"})()

        class Mux:
            devices = [device]
            async def listen(self): pass
            async def receive_device_state_update(self): stop.set()
            async def close(self): pass

        stop = __import__("threading").Event()
        seen = []
        async def listing(): return [device]
        async def mux_factory(): return Mux()
        with patch("vcmi_usb_sync.transport.list_devices", new=listing), \
             patch("vcmi_usb_sync.transport.create_mux", new=mux_factory):
            monitor_connections(TEST_UDID, seen.append, stop)
        self.assertEqual(seen, [("Network",)])

    def test_monitor_emits_unknown_when_initial_discovery_fails(self):
        stop = __import__("threading").Event()
        seen = []
        async def listing():
            stop.set()
            raise OSError("usbmux unavailable")
        with patch("vcmi_usb_sync.transport.list_devices", new=listing):
            monitor_connections(TEST_UDID, seen.append, stop)
        self.assertEqual(seen, [None])


if __name__ == "__main__":
    unittest.main()
