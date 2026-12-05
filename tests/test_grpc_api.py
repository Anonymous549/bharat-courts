"""Offline tests for the optional, mTLS-protected gRPC API."""

from __future__ import annotations

import importlib
import inspect
import ipaddress
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import grpc
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from google.protobuf import json_format

from bharat_courts.grpc_api.client import secure_channel
from bharat_courts.grpc_api.limits import MAX_RESPONSE_BYTES
from bharat_courts.grpc_api.proto import bharat_courts_pb2 as pb2
from bharat_courts.grpc_api.proto import bharat_courts_pb2_grpc as pb2_grpc
from bharat_courts.grpc_api.server import (
    CLIENTS,
    ENDPOINTS,
    BharatCourtsService,
    create_server,
    server_credentials,
)


class _AbortError(Exception):
    def __init__(self, code: grpc.StatusCode, details: str):
        self.code = code
        self.details = details


class _Context:
    async def abort(self, code: grpc.StatusCode, details: str):
        raise _AbortError(code, details)


def _parameters_for(name: str, required: frozenset[str]) -> dict:
    params = {}
    for key in required:
        if key == "court_code":
            params[key] = "delhi"
        elif key == "year":
            params[key] = 2020 if name in {"ArchiveCount", "ArchivePrefetchSciYear"} else "2020"
        elif key == "cnr":
            params[key] = "DLHC010230802020"
        elif key == "pdf_url":
            params[key] = f"https://{ENDPOINTS[name].pdf_host}/record.pdf"
        elif key == "judgment":
            params[key] = {
                "title": "Synthetic judgment",
                "court_name": "Supreme Court of India",
                "pdf_url": f"https://{ENDPOINTS[name].pdf_host}/record.pdf",
            }
        elif key == "judgments":
            params[key] = [
                {
                    "title": "Synthetic judgment",
                    "court_name": "Supreme Court of India",
                    "pdf_url": "https://judgments.ecourts.gov.in/record.pdf",
                }
            ]
        else:
            params[key] = "synthetic"
    if name in {"HcCaseStatusByAdvocate", "HcAdvocateSearch"}:
        params["advocate_name"] = "Synthetic Advocate"
    return params


@pytest.mark.asyncio
async def test_every_proto_rpc_is_registered_and_invokes_its_sdk_method(monkeypatch):
    descriptor_names = {
        method.name for method in pb2.DESCRIPTOR.services_by_name["BharatCourts"].methods
    }
    assert descriptor_names == set(ENDPOINTS)

    calls = []

    class FakeClient:
        def __init__(self, key: str):
            self.key = key

        def __getattr__(self, method: str):
            endpoint_name = next(
                name
                for name, endpoint in ENDPOINTS.items()
                if endpoint.client == self.key and endpoint.method == method
            )
            endpoint = ENDPOINTS[endpoint_name]

            async def unary(**params):
                calls.append((endpoint_name, method, params))
                if endpoint_name == "CalcuttaSearchOrders":
                    return {"case_number": "synthetic"}, []
                if endpoint_name == "JudgmentDownloadPdfs":
                    from bharat_courts.models import JudgmentResult

                    return [
                        JudgmentResult(
                            title="Synthetic judgment",
                            court_name="Supreme Court of India",
                            pdf_url="https://judgments.ecourts.gov.in/record.pdf",
                            pdf_bytes=b"%PDF-synthetic",
                        )
                    ]
                if endpoint.response == "pdf" and endpoint.pdf_model_result:
                    return SimpleNamespace(pdf_bytes=b"%PDF-synthetic")
                if endpoint.response == "pdf":
                    return b"%PDF-synthetic"
                return {"ok": True}

            async def stream(**params):
                calls.append((endpoint_name, method, params))
                yield {"ok": True}

            return (
                unary
                if endpoint.response == "pdf_batch"
                else stream
                if endpoint.streaming
                else unary
            )

    clients = {key: FakeClient(key) for key in {ep.client for ep in ENDPOINTS.values()}}
    service = BharatCourtsService()

    async def fake_get_client(key: str):
        return clients[key]

    monkeypatch.setattr(service, "_get_client", fake_get_client)
    for name, endpoint in ENDPOINTS.items():
        request = pb2.JsonRequest()
        request.parameters.update(_parameters_for(name, endpoint.required))
        rpc = getattr(service, name)
        if endpoint.streaming:
            responses = [item async for item in rpc(request, _Context())]
            assert len(responses) == 1, name
            if endpoint.response == "pdf_batch":
                assert responses[0].content == b"%PDF-synthetic"
                assert responses[0].downloaded
                assert json_format.MessageToDict(responses[0].judgment)["title"] == (
                    "Synthetic judgment"
                )
            else:
                assert json_format.MessageToDict(responses[0].result) == {"ok": True}
        else:
            response = await rpc(request, _Context())
            if endpoint.response == "pdf":
                assert response.content == b"%PDF-synthetic", name
            elif name == "CalcuttaSearchOrders":
                assert json_format.MessageToDict(response.result) == {
                    "case_info": {"case_number": "synthetic"},
                    "orders": [],
                }
            else:
                assert json_format.MessageToDict(response.result) == {"ok": True}, name
    assert len(calls) == len(ENDPOINTS)
    for name, endpoint in ENDPOINTS.items():
        called_name, method, _ = next(call for call in calls if call[0] == name)
        assert called_name == name
        assert method == endpoint.method


def test_every_implemented_public_async_sdk_method_has_an_rpc():
    actual = set()
    for key, (module_name, class_name) in CLIENTS.items():
        client_class = getattr(importlib.import_module(module_name), class_name)
        actual.update(
            (key, name)
            for name, method in inspect.getmembers(client_class)
            if not name.startswith("_")
            and name not in {"close", "aclose"}
            and (inspect.iscoroutinefunction(method) or inspect.isasyncgenfunction(method))
        )

    intentionally_unimplemented = {
        ("sci", "search_by_party"),
        ("sci", "search_by_year"),
    }
    mapped = {(endpoint.client, endpoint.method) for endpoint in ENDPOINTS.values()}
    assert actual == mapped | intentionally_unimplemented


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "parameters", "message"),
    [
        ("HcCaseStatus", {}, "missing required"),
        ("DistrictListStates", {"unexpected": "value"}, "unsupported parameter"),
        ("HcDownloadOrderPdf", {"pdf_url": "http://hcservices.ecourts.gov.in/x"}, "HTTPS"),
        ("ArchiveSearch", {"year": "2024-2020"}, "year must be"),
        (
            "ArchiveIterJudgments",
            {"batch_size": 1001},
            "batch_size cannot exceed",
        ),
        (
            "ArchiveIterJudgments",
            {"max_results": 1001},
            "max_results cannot exceed",
        ),
        (
            "JudgmentSearch",
            {"search_text": "synthetic", "search_opt": "UNRESTRICTED"},
            "search_opt must be",
        ),
        (
            "JudgmentDownloadPdfs",
            {"judgments": []},
            "judgments must be a non-empty list",
        ),
    ],
)
async def test_invalid_requests_fail_with_invalid_argument(name, parameters, message):
    service = BharatCourtsService()
    request = pb2.JsonRequest()
    request.parameters.update(parameters)
    with pytest.raises(_AbortError) as error:
        rpc = getattr(service, name)
        if ENDPOINTS[name].streaming:
            async for _ in rpc(request, _Context()):
                pass
        else:
            await rpc(request, _Context())
    assert error.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert message in error.value.details


@pytest.mark.asyncio
async def test_sdk_failures_are_sanitized_and_reported(monkeypatch):
    service = BharatCourtsService()

    class FailingClient:
        async def list_states(self):
            raise RuntimeError("sensitive provider response")

    async def fake_get_client(_key: str):
        return FailingClient()

    monkeypatch.setattr(service, "_get_client", fake_get_client)
    with pytest.raises(_AbortError) as error:
        await service.DistrictListStates(pb2.JsonRequest(), _Context())
    assert error.value.code == grpc.StatusCode.UNAVAILABLE
    assert "sensitive provider response" not in error.value.details


@pytest.mark.asyncio
async def test_pdf_payloads_are_capped(monkeypatch):
    service = BharatCourtsService()
    oversize = b"x" * (MAX_RESPONSE_BYTES + 1)

    class OversizePdfClient:
        async def download_order_pdf(self, pdf_url: str):
            return oversize

    async def fake_get_client(_key: str):
        return OversizePdfClient()

    monkeypatch.setattr(service, "_get_client", fake_get_client)
    request = pb2.JsonRequest()
    request.parameters.update({"pdf_url": "https://hcservices.ecourts.gov.in/record.pdf"})
    with pytest.raises(_AbortError) as error:
        await service.HcDownloadOrderPdf(request, _Context())
    assert error.value.code == grpc.StatusCode.UNAVAILABLE
    assert "Court data provider request failed" == error.value.details


def _pem_private_key(key: ec.EllipticCurvePrivateKey) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    )


def _signed_certificate(subject, public_key, issuer, issuer_key, *, ca, usages=()):
    now = datetime.now(timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
    )
    if usages:
        builder = builder.add_extension(x509.ExtendedKeyUsage(usages), critical=False)
    return builder.sign(issuer_key, hashes.SHA256())


def _test_certificates():
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Test CA")])
    ca_cert = _signed_certificate(
        ca_name,
        ca_key.public_key(),
        ca_name,
        ca_key,
        ca=True,
        usages=(ExtendedKeyUsageOID.CLIENT_AUTH, ExtendedKeyUsageOID.SERVER_AUTH),
    )

    def leaf(common_name: str, usage):
        key = ec.generate_private_key(ec.SECP256R1())
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
        cert = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(ca_name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(datetime.now(timezone.utc) - timedelta(minutes=1))
            .not_valid_after(datetime.now(timezone.utc) + timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.ExtendedKeyUsage([usage]), critical=False)
        )
        if usage == ExtendedKeyUsageOID.SERVER_AUTH:
            cert = cert.add_extension(
                x509.SubjectAlternativeName(
                    [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
                ),
                critical=False,
            )
        return key, cert.sign(ca_key, hashes.SHA256())

    server_key, server_cert = leaf("localhost", ExtendedKeyUsageOID.SERVER_AUTH)
    client_key, client_cert = leaf("grpc-client", ExtendedKeyUsageOID.CLIENT_AUTH)
    return (
        ca_cert.public_bytes(serialization.Encoding.PEM),
        server_cert.public_bytes(serialization.Encoding.PEM),
        _pem_private_key(server_key),
        client_cert.public_bytes(serialization.Encoding.PEM),
        _pem_private_key(client_key),
    )


@pytest.mark.asyncio
async def test_mtls_rejects_anonymous_client_and_accepts_ca_signed_client(monkeypatch, tmp_path):
    ca, server_cert, server_key, client_cert, client_key = _test_certificates()
    ca_path = tmp_path / "ca.pem"
    server_cert_path = tmp_path / "server.pem"
    server_key_path = tmp_path / "server.key"
    ca_path.write_bytes(ca)
    server_cert_path.write_bytes(server_cert)
    server_key_path.write_bytes(server_key)
    server, service = create_server()
    port = server.add_secure_port(
        "127.0.0.1:0",
        server_credentials(server_cert_path, server_key_path, ca_path),
    )
    assert port != 0

    async def fake_get_client(_key: str):
        class FakeClient:
            async def list_states(self):
                return {"synthetic": "state"}

        return FakeClient()

    monkeypatch.setattr(service, "_get_client", fake_get_client)
    await server.start()
    target = f"127.0.0.1:{port}"
    try:
        anonymous_channel = grpc.aio.secure_channel(
            target, grpc.ssl_channel_credentials(root_certificates=ca)
        )
        try:
            with pytest.raises(grpc.aio.AioRpcError):
                await pb2_grpc.BharatCourtsStub(anonymous_channel).DistrictListStates(
                    pb2.JsonRequest(), timeout=5
                )
        finally:
            await anonymous_channel.close()

        channel = secure_channel(
            target,
            root_certificate=ca,
            client_certificate=client_cert,
            client_key=client_key,
        )
        try:
            response = await pb2_grpc.BharatCourtsStub(channel).DistrictListStates(
                pb2.JsonRequest(), timeout=5
            )
            assert json_format.MessageToDict(response.result) == {"synthetic": "state"}
        finally:
            await channel.close()
    finally:
        await server.stop(0)
        await service.close()
