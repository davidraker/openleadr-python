"""
TLS behaviour of the VTN: prebuilt SSL contexts, client-certificate requirement, fingerprint
matching, and the three XML signature verification modes ('none', 'optional', 'required').
Certificates are generated on the fly with `cryptography`.
"""
import asyncio
import datetime
import ipaddress
import socket
import ssl

import aiohttp
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import NameOID

from openleadr import OpenADRClient, OpenADRServer, utils
from openleadr.messaging import create_message, parse_message
from openleadr.utils import certificate_fingerprint, certificate_domain, normalize_signature_mode


# ---------------------------------------------------------------------------- certificate helpers

def _name(cn):
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])


def _make_key(ecc=False):
    if ecc:
        return ec.generate_private_key(ec.SECP256R1())
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _sign(builder, issuer_key):
    return builder.sign(issuer_key, hashes.SHA256())


def make_ca(cn="Test CA", ecc=False):
    key = _make_key(ecc)
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = _sign(x509.CertificateBuilder().subject_name(_name(cn)).issuer_name(_name(cn))
                 .public_key(key.public_key()).serial_number(x509.random_serial_number())
                 .not_valid_before(now - datetime.timedelta(days=1)).not_valid_after(now + datetime.timedelta(days=30))
                 .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True), key)
    return key, cert


def make_leaf(ca_key, ca_cert, cn, ecc=False, server=False, sans=None):
    key = _make_key(ecc)
    now = datetime.datetime.now(datetime.timezone.utc)
    builder = (x509.CertificateBuilder().subject_name(_name(cn)).issuer_name(ca_cert.subject)
               .public_key(key.public_key()).serial_number(x509.random_serial_number())
               .not_valid_before(now - datetime.timedelta(days=1)).not_valid_after(now + datetime.timedelta(days=30))
               .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True))
    usage = x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH if server
                                   else x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH])
    builder = builder.add_extension(usage, critical=False)
    if sans:
        entries = []
        for san in sans:
            try:
                entries.append(x509.IPAddress(ipaddress.ip_address(san)))
            except ValueError:
                entries.append(x509.DNSName(san))
        builder = builder.add_extension(x509.SubjectAlternativeName(entries), critical=False)
    return key, _sign(builder, ca_key)


def write_pem(path, obj):
    if isinstance(obj, x509.Certificate):
        path.write_bytes(obj.public_bytes(serialization.Encoding.PEM))
    else:
        path.write_bytes(obj.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                           serialization.NoEncryption()))
    return str(path)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    d = tmp_path_factory.mktemp("pki")
    ca_key, ca_cert = make_ca()
    vtn_key, vtn_cert = make_leaf(ca_key, ca_cert, "vtn", server=True, sans=["localhost", "127.0.0.1"])
    ven_key, ven_cert = make_leaf(ca_key, ca_cert, "ven-1")
    other_key, other_cert = make_leaf(ca_key, ca_cert, "ven-2")
    rogue_ca_key, rogue_ca_cert = make_ca("Rogue CA")
    rogue_key, rogue_cert = make_leaf(rogue_ca_key, rogue_ca_cert, "rogue")
    files = {
        "ca": write_pem(d / "ca.crt", ca_cert),
        "vtn_cert": write_pem(d / "vtn.crt", vtn_cert), "vtn_key": write_pem(d / "vtn.key", vtn_key),
        "ven_cert": write_pem(d / "ven.crt", ven_cert), "ven_key": write_pem(d / "ven.key", ven_key),
        "other_cert": write_pem(d / "other.crt", other_cert), "other_key": write_pem(d / "other.key", other_key),
        "rogue_cert": write_pem(d / "rogue.crt", rogue_cert), "rogue_key": write_pem(d / "rogue.key", rogue_key),
    }
    files["ven_fingerprint"] = certificate_fingerprint(open(files["ven_cert"]).read())
    files["other_fingerprint"] = certificate_fingerprint(open(files["other_cert"]).read())
    return files


def server_context(pki):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(pki["vtn_cert"], pki["vtn_key"])
    ctx.load_verify_locations(pki["ca"])
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


def client_context(pki, cert="ven"):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_verify_locations(pki["ca"])
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_REQUIRED
    if cert:
        ctx.load_cert_chain(pki[f"{cert}_cert"], pki[f"{cert}_key"])
    return ctx


class Registry:
    """Minimal VEN registry for ven_lookup."""
    def __init__(self):
        self.vens = {}

    async def on_create_party_registration(self, payload):
        ven_id = f"ven-{len(self.vens) + 1}"
        self.vens[ven_id] = {"ven_id": ven_id, "ven_name": payload["ven_name"],
                             "fingerprint": payload.get("fingerprint"), "registration_id": "reg-1"}
        return ven_id, "reg-1"

    def ven_lookup(self, ven_id):
        return self.vens.get(ven_id)


async def start_server(pki, **kwargs):
    registry = Registry()
    port = free_port()
    server = OpenADRServer(vtn_id="vtn", http_host="127.0.0.1", http_port=port, ssl_context=server_context(pki),
                           ven_lookup=registry.ven_lookup, show_fingerprint=False, **kwargs)
    server.add_handler("on_create_party_registration", registry.on_create_party_registration)
    await server.run_async()
    return server, registry, f"https://127.0.0.1:{port}/OpenADR2/Simple/2.0b"


async def post(url, service, ctx, message):
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ctx),
                                     headers={"content-type": "application/xml"}) as session:
        async with session.post(f"{url}/{service}", data=message) as resp:
            return resp.status, await resp.read()


async def register(url, pki, cert="ven", sign=False):
    kwargs = {}
    if sign:
        kwargs = signing_material(pki, cert)
    msg = create_message("oadrCreatePartyRegistration", request_id="r1", ven_name="myven", profile_name="2.0b",
                         transport_name="simpleHttp", http_pull_model=True, xml_signature=sign, report_only=False,
                         **kwargs)
    status, body = await post(url, "EiRegisterParty", client_context(pki, cert), msg)
    assert status == 200
    mtype, payload = parse_message(body)
    assert mtype == "oadrCreatedPartyRegistration"
    return payload["ven_id"]


def signing_material(pki, cert):
    """create_message signs with PEM *contents*, as OpenADRServer / OpenADRClient read them."""
    return dict(cert=open(pki[f"{cert}_cert"], "rb").read(), key=open(pki[f"{cert}_key"], "rb").read())


def poll_message(ven_id, pki=None, cert=None):
    kwargs = signing_material(pki, cert) if cert else {}
    return create_message("oadrPoll", ven_id=ven_id, **kwargs)


# ---------------------------------------------------------------------------- tests

def test_normalize_signature_mode():
    assert normalize_signature_mode(True) == "required"
    assert normalize_signature_mode(False) == "none"
    assert normalize_signature_mode(None) == "none"
    assert normalize_signature_mode("Optional") == "optional"
    with pytest.raises(ValueError):
        normalize_signature_mode("sometimes")


def test_certificate_domain_reports_sans(pki):
    assert certificate_domain(pki["vtn_cert"]) == "localhost, 127.0.0.1"
    assert certificate_domain(pki["ven_cert"]) == "ven-1"      # no SAN: falls back to the CN


@pytest.mark.asyncio
async def test_handshake_rejected_without_client_certificate(pki):
    # With TLS 1.3 the server's certificate_required alert arrives after the client's Finished,
    # so aiohttp reports it as a disconnect rather than a connector error. Either way no HTTP
    # response is ever produced.
    tls_failure = (aiohttp.ClientConnectorError, aiohttp.ServerDisconnectedError, aiohttp.ClientOSError)
    server, registry, url = await start_server(pki, verify_message_signatures="none")
    try:
        with pytest.raises(tls_failure):
            await post(url, "EiRegisterParty", client_context(pki, cert=None), poll_message("x"))
        with pytest.raises(tls_failure):
            await post(url, "EiRegisterParty", client_context(pki, cert="rogue"), poll_message("x"))
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_registration_records_fingerprint_and_unsigned_poll_is_accepted_in_none_mode(pki):
    server, registry, url = await start_server(pki, verify_message_signatures="none")
    try:
        ven_id = await register(url, pki)
        assert registry.vens[ven_id]["fingerprint"] == pki["ven_fingerprint"]
        status, body = await post(url, "OadrPoll", client_context(pki), poll_message(ven_id))
        assert status == 200
        assert parse_message(body)[0] == "oadrResponse"
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_unsigned_poll_under_required_mode_is_a_463_not_a_500(pki):
    server, registry, url = await start_server(pki)       # default: 'required'
    try:
        ven_id = await register(url, pki)
        status, body = await post(url, "OadrPoll", client_context(pki), poll_message(ven_id))
        assert status == 200
        mtype, payload = parse_message(body)
        assert mtype == "oadrResponse"
        assert payload["response"]["response_code"] == 463
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_optional_mode_accepts_unsigned_and_verifies_signed(pki):
    server, registry, url = await start_server(pki, verify_message_signatures="optional")
    try:
        ven_id = await register(url, pki)
        status, body = await post(url, "OadrPoll", client_context(pki), poll_message(ven_id))
        assert parse_message(body)[0] == "oadrResponse"
        assert parse_message(body)[1]["response"]["response_code"] == 200
        # Signed with the registered certificate: accepted
        status, body = await post(url, "OadrPoll", client_context(pki), poll_message(ven_id, pki, "ven"))
        assert parse_message(body)[1]["response"]["response_code"] == 200, parse_message(body)[1]["response"]
        # Signed with another certificate than the TLS one: rejected
        status, body = await post(url, "OadrPoll", client_context(pki), poll_message(ven_id, pki, "other"))
        assert parse_message(body)[1]["response"]["response_code"] == 463
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_fingerprint_mismatch_is_463(pki):
    server, registry, url = await start_server(pki, verify_message_signatures="none")
    try:
        ven_id = await register(url, pki, cert="ven")
        # Another CA-trusted certificate claims the same venID
        status, body = await post(url, "OadrPoll", client_context(pki, "other"), poll_message(ven_id))
        assert status == 200
        mtype, payload = parse_message(body)
        assert payload["response"]["response_code"] == 463
        assert "does not match" in payload["response"]["response_description"]
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_verify_fingerprints_false_accepts_any_trusted_certificate(pki):
    server, registry, url = await start_server(pki, verify_message_signatures="none", verify_fingerprints=False)
    try:
        ven_id = await register(url, pki, cert="ven")
        status, body = await post(url, "OadrPoll", client_context(pki, "other"), poll_message(ven_id))
        assert parse_message(body)[1]["response"]["response_code"] == 200
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_client_with_ca_file_only_verifies_server(pki):
    """OpenADRClient with ca_file but no client certificate verifies the server certificate."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(pki["vtn_cert"], pki["vtn_key"])       # server-only TLS
    port = free_port()
    registry = Registry()
    server = OpenADRServer(vtn_id="vtn", http_host="127.0.0.1", http_port=port, ssl_context=ctx,
                           ven_lookup=registry.ven_lookup, show_fingerprint=False, verify_message_signatures="none")
    server.add_handler("on_create_party_registration", registry.on_create_party_registration)
    await server.run_async()
    try:
        client = OpenADRClient(ven_name="myven", vtn_url=f"https://localhost:{port}/OpenADR2/Simple/2.0b",
                               ca_file=pki["ca"], show_fingerprint=False)
        await client.create_party_registration()
        assert client.ven_id in registry.vens
        await client.client_session.close()
        # A client that does not trust the CA fails
        client2 = OpenADRClient(ven_name="myven2", vtn_url=f"https://localhost:{port}/OpenADR2/Simple/2.0b",
                                ca_file=pki["rogue_cert"], show_fingerprint=False)
        await client2.create_party_registration()
        assert client2.ven_id is None
        await client2.client_session.close()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_client_ssl_context_override(pki):
    server, registry, url = await start_server(pki, verify_message_signatures="none")
    try:
        ctx = client_context(pki)
        ctx.maximum_version = ssl.TLSVersion.TLSv1_2
        client = OpenADRClient(ven_name="myven", vtn_url=url.replace("127.0.0.1", "127.0.0.1"), ssl_context=ctx,
                               show_fingerprint=False)
        await client.create_party_registration()
        assert client.ven_id in registry.vens
        assert registry.vens[client.ven_id]["fingerprint"] == pki["ven_fingerprint"]
        await client.client_session.close()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_wrong_content_type_is_a_400(pki):
    server, registry, url = await start_server(pki, verify_message_signatures="none")
    try:
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=client_context(pki))) as session:
            async with session.post(f"{url}/OadrPoll", data=b"") as resp:
                assert resp.status == 400
                assert "application/xml" in await resp.text()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_server_only_tls_serves_polls_when_fingerprints_are_not_verified(pki):
    """A VTN that does not request client certificates (verify_fingerprints=False) must answer polls."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(pki["vtn_cert"], pki["vtn_key"])
    port = free_port()
    registry = Registry()
    server = OpenADRServer(vtn_id="vtn", http_host="127.0.0.1", http_port=port, ssl_context=ctx,
                           ven_lookup=registry.ven_lookup, show_fingerprint=False, verify_message_signatures="none",
                           verify_fingerprints=False)
    server.add_handler("on_create_party_registration", registry.on_create_party_registration)
    await server.run_async()
    try:
        url = f"https://127.0.0.1:{port}/OpenADR2/Simple/2.0b"
        ven_id = await register(url, pki, cert=None)
        status, body = await post(url, "OadrPoll", client_context(pki, cert=None), poll_message(ven_id))
        assert status == 200 and parse_message(body)[1]["response"]["response_code"] == 200
    finally:
        await server.stop()
