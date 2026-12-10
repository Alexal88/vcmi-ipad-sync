import asyncio
import ssl
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from vcmi_usb_sync.model import ScopeError
from vcmi_usb_sync.paired_network import secure_network


def channel(certificate=b"paired-device"):
    peer = SimpleNamespace(getpeercert=lambda **kwargs: certificate)
    writer = SimpleNamespace(get_extra_info=lambda key: peer) if certificate is not None else None
    return SimpleNamespace(writer=writer, close=AsyncMock())


class PairedNetworkTests(unittest.TestCase):
    def lock(self):
        self.app_channel = channel()
        return SimpleNamespace(
            paired=True, pair_record={"DeviceCertificate": ssl.DER_cert_to_PEM_cert(b"paired-device")},
            service=channel(), start_lockdown_service=AsyncMock(return_value=self.app_channel),
        )

    def test_valid_lock_and_app_channels_are_accepted(self):
        lock = self.lock()
        secure_network(lock)
        result = asyncio.run(lock.start_lockdown_service("com.apple.mobile.house_arrest"))
        self.assertIs(result, self.app_channel)
        self.app_channel.close.assert_not_awaited()

    def test_missing_pairing_and_bad_pair_cert_fail_before_application_service(self):
        for change in ({"paired": False}, {"pair_record": {}}, {"pair_record": None},
                       {"pair_record": {"DeviceCertificate": b"bad"}}):
            lock = self.lock()
            for key, value in change.items():
                setattr(lock, key, value)
            with self.subTest(change=change), self.assertRaises(ScopeError):
                secure_network(lock)
            lock.start_lockdown_service.assert_not_awaited()

    def test_missing_tls_or_wrong_lock_peer_fails_before_application_service(self):
        for cert in (None, b"wrong-device", b""):
            lock = self.lock()
            lock.service = channel(cert)
            with self.subTest(cert=cert), self.assertRaises(ScopeError):
                secure_network(lock)
            lock.start_lockdown_service.assert_not_awaited()

    def test_missing_tls_or_wrong_application_peer_closes_without_returning(self):
        for cert in (None, b"wrong-device", b""):
            lock = self.lock()
            rejected = channel(cert)
            lock.start_lockdown_service.return_value = rejected
            secure_network(lock)
            with self.subTest(cert=cert), self.assertRaises(ScopeError):
                asyncio.run(lock.start_lockdown_service("com.apple.mobile.installation_proxy"))
            rejected.close.assert_awaited_once()

    def test_unexpected_service_or_escrow_is_rejected_before_start(self):
        lock = self.lock()
        start = lock.start_lockdown_service
        secure_network(lock)
        for name, escrow in (("other", False), ("com.apple.mobile.house_arrest", True)):
            with self.subTest(name=name, escrow=escrow), self.assertRaises(ScopeError):
                asyncio.run(lock.start_lockdown_service(name, include_escrow_bag=escrow))
        start.assert_not_awaited()

    def test_implicit_sdk_reconnect_requires_whole_session_revalidation(self):
        lock = self.lock()
        secure_network(lock)
        with self.assertRaises(ConnectionError):
            asyncio.run(lock.areestablish_connection())


if __name__ == "__main__":
    unittest.main()
