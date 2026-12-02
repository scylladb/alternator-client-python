# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Native facade wire qualification and explicit discovery failure behavior."""

from __future__ import annotations

import asyncio
import gzip
import json
import ssl
import subprocess
import threading
import zlib
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import _alternator_rust as native
import pytest
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from alternator import (
    TLS,
    Auth,
    CompressionAlgorithm,
    Config,
    HeaderOptimizationConfig,
    KeyRouteAffinityConfig,
    KeyRouteAffinityMode,
    NodeListPollingConfig,
    RequestCompressionConfig,
    ResponseCompression,
    ResponseCompressionConfig,
    RetryConfig,
    TimeoutConfig,
)
from alternator._experimental import rust
from alternator._experimental.rust import async_client as async_rust
from alternator.core.routing_scope import ClusterScope, DatacenterScope, RackScope
from tests.fake_server import (
    CapturedRequest,
    FakeAlternatorResponse,
    FakeAlternatorServer,
)

KEY = {"pk": {"S": "wire-key"}}


async def invoke(instance: Any, asynchronous: bool, method: str, **kwargs: Any) -> Any:  # noqa: ANN401 -- SDK-shaped facade
    if asynchronous:
        return await getattr(instance, method)(**kwargs)
    return await asyncio.to_thread(getattr(instance, method), **kwargs)


async def close(instance: Any, asynchronous: bool) -> None:  # noqa: ANN401 -- SDK-shaped facade
    if asynchronous:
        await instance.close()
    else:
        await asyncio.to_thread(instance.close)
    assert instance.closed
    assert instance._native_client._live_drivers() == 0


def peer_config(server: FakeAlternatorServer) -> Config:
    return Config(
        ["127.0.0.1"],
        urlsplit(server.url()).port or 0,
        retries=RetryConfig(max_attempts=2),
        timeouts=TimeoutConfig(connect_seconds=1, read_seconds=2, discovery_seconds=1),
        node_list_polling=NodeListPollingConfig(
            active_interval_ms=60000, idle_interval_ms=60000
        ),
    )


def assert_signature(request: CapturedRequest, url: str) -> None:
    """Verify the signature independently using botocore over the raw wire body."""
    authorization = request.header("Authorization")
    assert authorization is not None
    fields = dict(
        part.split("=", 1) for part in authorization.split(" ", 1)[1].split(", ")
    )
    headers = {
        name: request.header(name) for name in fields["SignedHeaders"].split(";")
    }
    assert headers["x-amz-security-token"] == "test-session"
    assert fields["Credential"].startswith("TESTACCESS/")
    aws_request = AWSRequest(method="POST", url=url, data=request.body, headers=headers)
    aws_request.context["timestamp"] = request.header("X-Amz-Date")
    signer = SigV4Auth(
        Credentials("TESTACCESS", "test-secret", "test-session"),
        "dynamodb",
        "us-east-1",
    )
    string = signer.string_to_sign(aws_request, signer.canonical_request(aws_request))
    assert signer.signature(string, aws_request) == fields["Signature"]


@pytest.fixture
def leaf(tmp_path: Path) -> tuple[Path, Path]:
    """An actual endpoint leaf, deliberately not the old CA:TRUE fixture."""
    cert, key = tmp_path / "leaf.pem", tmp_path / "leaf.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-addext",
            "keyUsage=critical,digitalSignature,keyEncipherment",
            "-addext",
            "extendedKeyUsage=serverAuth,clientAuth",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        timeout=15,
    )
    return cert, key


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("optimized", [False, True], ids=["headers", "optimized"])
@pytest.mark.parametrize("encoding", ["gzip", "deflate"])
async def test_verified_tls_auth_compression_and_persistent_connections(
    asynchronous: bool, optimized: bool, encoding: str, leaf: tuple[Path, Path]
) -> None:
    cert, key = leaf
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    # Also exercise the supported native client certificate/key mapping.
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cafile=str(cert))
    server = FakeAlternatorServer()
    await asyncio.to_thread(server.start, ssl_context=context)
    entered, release = threading.Event(), threading.Event()
    server.script_get(
        "/localnodes",
        [FakeAlternatorResponse.json(["127.0.0.1"], entered=entered, release=release)],
    )
    item = KEY | {"payload": {"S": "a" * 10000}, "blob": {"B": "AP8="}}
    body = json.dumps({"Item": item}).encode()
    compressed = gzip.compress(body) if encoding == "gzip" else zlib.compress(body)
    server.script(
        "GetItem",
        [],
        fallback=FakeAlternatorResponse(
            200,
            compressed,
            {
                "Content-Type": "application/x-amz-json-1.0",
                "Content-Encoding": encoding,
                "x-amzn-RequestId": "tls-wire",
            },
        ),
    )
    server.set_operation("PutItem", {})
    server.set_operation(
        "DescribeTable", {"Table": {"TableName": "table", "TableStatus": "ACTIVE"}}
    )
    config = replace(
        peer_config(server),
        scheme="https",
        timeouts=TimeoutConfig(connect_seconds=1, read_seconds=2, discovery_seconds=15),
        tls=TLS(
            custom_ca_cert_paths=(cert,),
            trust_system_ca_certs=False,
            client_cert_path=cert,
            client_key_path=key,
        ),
        request_compression=RequestCompressionConfig(
            algorithm=CompressionAlgorithm.GZIP, min_size_bytes=100
        ),
        response_compression=ResponseCompressionConfig(
            encodings=(ResponseCompression.GZIP, ResponseCompression.DEFLATE)
        ),
        header_optimization=HeaderOptimizationConfig(enabled=optimized),
        user_agent="native-wire-test",
    )
    auth = Auth(
        access_key_id="TESTACCESS",
        secret_access_key="test-secret",
        session_token="test-session",
    )
    instance = None
    try:
        instance = (
            await async_rust.create_client(config, auth=auth)
            if asynchronous
            else await asyncio.to_thread(rust.create_client, config, auth=auth)
        )
        assert await asyncio.to_thread(entered.wait, 3)
        # Hold discovery separately so its pool lease cannot race data reuse.
        # The native engine and lazy SDK admin must both use the frozen cert bytes.
        cert.write_text("changed after factory")
        key.write_text("changed after factory")
        for _ in range(3):
            result = await invoke(
                instance, asynchronous, "get_item", TableName="table", Key=KEY
            )
            assert result["Item"] == KEY | {
                "payload": {"S": "a" * 10000},
                "blob": {"B": b"\x00\xff"},
            }
            assert result["ResponseMetadata"]["RequestId"] == "tls-wire"
        request_item = KEY | {"payload": {"S": "b" * 10000}}
        await invoke(
            instance, asynchronous, "put_item", TableName="table", Item=request_item
        )
        gets = server.captured_requests(operation="GetItem")
        assert len({request.connection_id for request in gets}) == 1
        assert all(
            request.header("Accept-Encoding") == "gzip, deflate" for request in gets
        )
        assert all(request.header("Content-Encoding") is None for request in gets)
        put = server.captured_requests(operation="PutItem")[0]
        assert put.header("Content-Encoding") == "gzip"
        assert json.loads(gzip.decompress(put.body))["Item"] == request_item
        for request in [*gets, put]:
            assert_signature(request, server.url() + "/")
            assert request.header("User-Agent") == "native-wire-test"
            assert (request.header("amz-sdk-request") is None) is optimized
        assert instance._delegate is None
        release.set()
        assert (
            await invoke(instance, asynchronous, "describe_table", TableName="table")
        )["Table"]["TableStatus"] == "ACTIVE"
        assert not server.captured_requests(operation="Scan")
    finally:
        release.set()
        if instance is not None:
            await close(instance, asynchronous)
        await asyncio.to_thread(server.stop)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "fallback", [False, True], ids=["exhausted", "explicit-fallback"]
)
@pytest.mark.parametrize("denied", [False, True], ids=["empty", "denied"])
async def test_scoped_discovery_permissions_and_seed_exhaustion(
    asynchronous: bool, fallback: bool, denied: bool
) -> None:
    """A denied scope never causes a topology-table Scan or Python fallback."""
    server = FakeAlternatorServer()
    await asyncio.to_thread(server.start)
    path = "/localnodes?dc=dc+one&rack=r%2F1"
    server.set_json(
        path,
        {"message": "discovery forbidden"} if denied else [],
        status=403 if denied else 200,
    )
    server.set_localnodes(["127.0.0.1"])
    server.set_operation("GetItem", {"Item": KEY})
    server.set_operation("PutItem", {})
    server.set_operation(
        "DescribeTable",
        {"__type": "AccessDeniedException", "message": "schema denied"},
        status=400,
    )
    config = replace(
        peer_config(server),
        routing_scope=RackScope(
            "dc one", "r/1", fallback=ClusterScope() if fallback else None
        ),
        key_affinity=KeyRouteAffinityConfig(mode=KeyRouteAffinityMode.ANY_WRITE),
    )
    instance = None
    try:
        instance = (
            await async_rust.create_client(config)
            if asynchronous
            else await asyncio.to_thread(rust.create_client, config)
        )
        await asyncio.to_thread(server.wait_for_requests, 1, path=path)
        assert (
            await invoke(instance, asynchronous, "get_item", TableName="table", Key=KEY)
        )["Item"] == KEY
        if fallback and not denied:
            await asyncio.to_thread(server.wait_for_requests, 1, path="/localnodes")
        else:
            assert not server.captured_requests(path="/localnodes")
        # Permission to read topology tables/schema is unnecessary for this read.
        assert not server.captured_requests(operation="DescribeTable")
        assert await invoke(
            instance, asynchronous, "put_item", TableName="table", Item=KEY
        )
        await asyncio.to_thread(server.wait_for_requests, 1, operation="DescribeTable")
        assert len(server.captured_requests(operation="PutItem")) == 1
        assert not server.captured_requests(operation="Scan")
        assert instance._delegate is None
    finally:
        if instance is not None:
            await close(instance, asynchronous)
        await asyncio.to_thread(server.stop)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_repeated_facade_owners_preserve_runtime_and_peer_client(
    asynchronous: bool,
) -> None:
    server = FakeAlternatorServer()
    await asyncio.to_thread(server.start)
    server.set_localnodes(["127.0.0.1"])
    server.set_operation("GetItem", {"Item": KEY})
    survivor = None
    try:
        config = peer_config(server)
        survivor = (
            await async_rust.create_client(config)
            if asynchronous
            else await asyncio.to_thread(rust.create_client, config)
        )
        runtime = native._runtime_id()
        for _ in range(5):
            instance = (
                await async_rust.create_client(config)
                if asynchronous
                else await asyncio.to_thread(rust.create_client, config)
            )
            try:
                assert (
                    await invoke(
                        instance, asynchronous, "get_item", TableName="table", Key=KEY
                    )
                )["Item"] == KEY
            finally:
                await close(instance, asynchronous)
            assert native._runtime_id() == runtime
            assert (
                await invoke(
                    survivor, asynchronous, "get_item", TableName="table", Key=KEY
                )
            )["Item"] == KEY
    finally:
        if survivor is not None:
            await close(survivor, asynchronous)
        await asyncio.to_thread(server.stop)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_denied_refresh_retains_previous_snapshot(asynchronous: bool) -> None:
    """A previously discovered address survives 403; seeds are a distinct address."""
    server = FakeAlternatorServer()
    await asyncio.to_thread(server.start, host="0.0.0.0")
    path = "/localnodes?dc=dc1"
    server.script_get(
        path,
        [FakeAlternatorResponse.json(["127.0.0.2"])],
        fallback=FakeAlternatorResponse.json({"message": "forbidden"}, status=403),
    )
    server.set_operation("GetItem", {"Item": KEY})
    config = replace(
        peer_config(server),
        routing_scope=DatacenterScope("dc1", fallback=ClusterScope()),
        node_list_polling=NodeListPollingConfig(
            active_interval_ms=20, idle_interval_ms=20
        ),
    )
    instance = None
    try:
        instance = (
            await async_rust.create_client(config)
            if asynchronous
            else await asyncio.to_thread(rust.create_client, config)
        )
        await asyncio.to_thread(server.wait_for_requests, 3, path=path)
        assert (
            await invoke(instance, asynchronous, "get_item", TableName="table", Key=KEY)
        )["Item"] == KEY
        request = server.captured_requests(operation="GetItem")[-1]
        assert request.header("Host") == f"127.0.0.2:{config.port}"
        assert not server.captured_requests(path="/localnodes")
        assert not server.captured_requests(operation="Scan")
        assert instance._delegate is None
    finally:
        if instance is not None:
            await close(instance, asynchronous)
        await asyncio.to_thread(server.stop)
