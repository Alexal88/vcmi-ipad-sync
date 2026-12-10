"""Pin Network application channels to the existing Apple pairing certificate.

The SDK establishes Lockdown before returning its client, but does not verify
the TLS peer certificate. No application service/data is opened until this
adapter verifies that peer and guards every subsequent application channel.
Only this client instance is changed; USB and the installed SDK are untouched.
"""

import hmac
import ssl

from .model import ScopeError

SERVICES = frozenset({"com.apple.mobile.installation_proxy", "com.apple.mobile.house_arrest"})


def secure_network(lock):
    if not lock.paired:
        raise ScopeError("Network device has no validated existing pairing")
    try:
        pem = lock.pair_record["DeviceCertificate"]
        if isinstance(pem, bytes):
            pem = pem.decode("ascii")
        certificate = ssl.PEM_cert_to_DER_cert(pem)
        if not certificate:
            raise ValueError()
    except (KeyError, TypeError, ValueError, UnicodeError):
        raise ScopeError("Existing pairing device certificate is unavailable") from None

    def verify(service):
        peer = service.writer.get_extra_info("ssl_object") if service.writer else None
        actual = peer.getpeercert(binary_form=True) if peer else None
        if not actual or not hmac.compare_digest(actual, certificate):
            raise ScopeError("Network TLS peer did not match the existing pairing")

    verify(lock.service)
    start = lock.start_lockdown_service

    async def start_verified(name, include_escrow_bag=False):
        if name not in SERVICES or include_escrow_bag:
            raise ScopeError("Network application service is outside the sync contract")
        service = await start(name, include_escrow_bag=False)
        try:
            verify(service)
        except BaseException:
            await service.close()
            raise
        return service

    async def require_new_session():
        # The outer service owns recovery and rechecks the whole new session.
        raise ConnectionError("Network session requires a fresh verified connection")

    lock.start_lockdown_service = start_verified
    lock.areestablish_connection = require_new_session
