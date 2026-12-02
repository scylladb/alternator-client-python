# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Real-service fixtures shared by Python/native integration tests."""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from botocore.client import BaseClient
from botocore.endpoint import Endpoint
from botocore.serialize import JSONSerializer
from botocore.validate import ParamValidator

from alternator import (
    TLS,
    Auth,
    Config,
    NodeListPollingConfig,
    RetryConfig,
    TimeoutConfig,
)
from tests.contract.backends import BackendClient, BackendFactory
from tests.integration import SCYLLA_HOST, SCYLLA_HTTPS_PORT, SCYLLA_PORT


def service_config(*, dynamodb: bool = False, https: bool = False) -> Config:
    """Use real endpoints; neither target silently becomes a scripted service."""
    if dynamodb:
        return Config(
            seed_hosts=[os.environ.get("DYNAMODB_LOCAL_HOST", "localhost")],
            port=int(os.environ.get("DYNAMODB_LOCAL_PORT", "8000")),
            retries=RetryConfig(max_attempts=2),
            timeouts=TimeoutConfig(
                connect_seconds=2, read_seconds=5, discovery_seconds=1
            ),
            node_list_polling=NodeListPollingConfig(
                active_interval_ms=60000, idle_interval_ms=60000
            ),
        )
    ca = Path(__file__).resolve().parents[1] / "scylla" / "db.crt"
    if https and not ca.is_file():
        pytest.fail(
            "Scylla CA fixture missing; run make scylla-start before HTTPS tests"
        )
    return Config(
        seed_hosts=[SCYLLA_HOST],
        port=SCYLLA_HTTPS_PORT if https else SCYLLA_PORT,
        scheme="https" if https else "http",
        tls=TLS.with_custom_ca(ca) if https else TLS(),
        retries=RetryConfig(max_attempts=2),
        timeouts=TimeoutConfig(connect_seconds=2, read_seconds=5, discovery_seconds=1),
    )


def local_auth() -> Auth:
    """DynamoDB Local requires a credential identity, not an AWS account."""
    return Auth(access_key_id="LOCALTESTKEY", secret_access_key="local-test-secret")


@asynccontextmanager
async def service_table(
    factory: BackendFactory, config: Config, *, auth: Auth | None = None
) -> AsyncIterator[tuple[BackendClient, str]]:
    """Create and clean one composite-key table through the selected facade."""
    verify = (
        str(config.tls.custom_ca_cert_paths[0])
        if config.scheme == "https" and factory.name.startswith("python-")
        else None
    )
    async with factory.client(config, auth=auth, verify=verify) as client:
        table = f"native_parity_{uuid.uuid4().hex}"
        await client.call(
            "create_table",
            TableName=table,
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        try:
            deadline = time.monotonic() + 20
            while True:
                status = await client.call("describe_table", TableName=table)
                if status["Table"]["TableStatus"] == "ACTIVE":
                    break
                assert time.monotonic() < deadline, (
                    "table activation exceeded 20 seconds"
                )
                await asyncio.sleep(0.05)
            yield client, table
        finally:
            await client.call("delete_table", TableName=table)
    if factory.name.startswith("rust-"):
        assert client.raw.closed
        assert client.raw._native_client._live_drivers() == 0


def guard_python_data(monkeypatch: pytest.MonkeyPatch, factory: BackendFactory) -> None:
    """Fail at validation, serialization and both synchronous/async transports."""
    if not factory.name.startswith("rust-"):
        return

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("native data entered a Python SDK request path")

    monkeypatch.setattr(ParamValidator, "validate", forbidden)
    monkeypatch.setattr(JSONSerializer, "serialize_to_request", forbidden)
    monkeypatch.setattr(BaseClient, "_make_api_call", forbidden)
    monkeypatch.setattr(Endpoint, "make_request", forbidden)
    from aiobotocore.client import AioBaseClient
    from aiobotocore.endpoint import AioEndpoint

    monkeypatch.setattr(AioBaseClient, "_make_api_call", forbidden)
    monkeypatch.setattr(AioEndpoint, "make_request", forbidden)
