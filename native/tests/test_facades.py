# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Installed-wheel execution through the private Python client facades."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from copy import deepcopy
from typing import Any
from urllib.parse import urlsplit

import _alternator_rust as native
import pytest
from botocore.client import BaseClient
from botocore.exceptions import ClientError, ParamValidationError
from botocore.serialize import JSONSerializer
from botocore.validate import ParamValidator

from alternator import Config, NodeListPollingConfig, RetryConfig, TimeoutConfig
from alternator._experimental import rust
from alternator._experimental.rust import async_client as async_rust
from tests.contract.cases import KEY, OperationCase, operation_cases, wire
from tests.fake_server import FakeAlternatorResponse, FakeAlternatorServer


@asynccontextmanager
async def peer(asynchronous: bool) -> AsyncIterator[tuple[FakeAlternatorServer, Any]]:
    server = FakeAlternatorServer()
    await asyncio.to_thread(server.start)
    instance = None
    try:
        server.set_localnodes(["127.0.0.1"])
        config = Config(
            ["127.0.0.1"],
            urlsplit(server.url()).port or 0,
            retries=RetryConfig(max_attempts=2),
            node_list_polling=NodeListPollingConfig(
                active_interval_ms=60000, idle_interval_ms=60000
            ),
            timeouts=TimeoutConfig(
                connect_seconds=1, read_seconds=3, discovery_seconds=1
            ),
        )
        instance = (
            await async_rust.create_client(config)
            if asynchronous
            else await asyncio.to_thread(rust.create_client, config)
        )
        yield server, instance
    finally:
        try:
            if instance is not None:
                if asynchronous:
                    await instance.close()
                else:
                    await asyncio.to_thread(instance.close)
                assert instance._native_client._live_drivers() == 0
        finally:
            await asyncio.to_thread(server.stop)


async def call(instance: Any, asynchronous: bool, method: str, **kwargs: Any) -> Any:  # noqa: ANN401 -- either SDK-style facade
    function = getattr(instance, method)
    if asynchronous:
        return await function(**kwargs)
    return await asyncio.to_thread(function, **kwargs)


def guard_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            "native data used Python SDK validation/serialization/transport"
        )

    monkeypatch.setattr(ParamValidator, "validate", fail)
    monkeypatch.setattr(JSONSerializer, "serialize_to_request", fail)
    monkeypatch.setattr(BaseClient, "_make_api_call", fail)
    from aiobotocore.client import AioBaseClient

    monkeypatch.setattr(AioBaseClient, "_make_api_call", fail)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("case", operation_cases(), ids=lambda case: case.id)
async def test_facade_data_paths_bypass_python_sdk(
    asynchronous: bool, case: OperationCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with peer(asynchronous) as (server, instance):
        server.set_operation(case.operation, wire(case.response))
        expected_request = deepcopy(case.request)
        guard_sdk(monkeypatch)
        response = await call(instance, asynchronous, case.method, **case.request)
        response.pop("ResponseMetadata")
        assert response == case.response
        assert case.request == expected_request
        assert instance._delegate is None
        requests = server.captured_requests(operation=case.operation)
        assert len(requests) == 1
        assert requests[0].document == wire(case.request)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("method", ["query", "scan"])
async def test_native_paginators_keep_page_tokens_and_never_create_admin(
    asynchronous: bool, method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with peer(asynchronous) as (server, instance):
        operation = method.title()
        server.script(
            operation,
            [
                FakeAlternatorResponse.json(
                    {
                        "Items": [KEY],
                        "Count": 1,
                        "ScannedCount": 1,
                        "LastEvaluatedKey": KEY,
                    }
                ),
                FakeAlternatorResponse.json(
                    {
                        "Items": [{"pk": {"S": "next"}, "blob": {"B": "AP8="}}],
                        "Count": 1,
                        "ScannedCount": 1,
                    }
                ),
            ],
        )
        paginator = instance.get_paginator(method)
        assert instance.can_paginate(method)
        assert instance._delegate is None
        guard_sdk(monkeypatch)
        kwargs: dict[str, Any] = {
            "TableName": "table",
            "PaginationConfig": {"PageSize": 1},
        }
        if method == "query":
            kwargs |= {
                "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": {":v": {"S": "key"}},
            }
        if asynchronous:
            pages = [page async for page in paginator.paginate(**kwargs)]
        else:
            pages = await asyncio.to_thread(lambda: list(paginator.paginate(**kwargs)))
        assert len(pages) == 2
        assert pages[1]["Items"][0]["blob"] == {"B": b"\x00\xff"}
        assert instance._delegate is None
        requests = server.captured_requests(operation=operation)
        assert "ExclusiveStartKey" not in requests[0].document
        assert requests[1].document["ExclusiveStartKey"] == KEY
        assert all(request.document["Limit"] == 1 for request in requests)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_mixed_admin_native_waiter_workflow_owns_one_lazy_delegate(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with peer(asynchronous) as (server, instance):
        server.set_operation(
            "CreateTable",
            {"TableDescription": {"TableName": "table", "TableStatus": "ACTIVE"}},
        )
        server.set_operation(
            "DescribeTable", {"Table": {"TableName": "table", "TableStatus": "ACTIVE"}}
        )
        server.set_operation(
            "DeleteTable",
            {"TableDescription": {"TableName": "table", "TableStatus": "DELETING"}},
        )
        server.set_operation("PutItem", {})
        server.set_operation("GetItem", {"Item": KEY})
        waiter = instance.get_waiter("table_exists")
        assert instance._delegate is None
        await call(
            instance,
            asynchronous,
            "create_table",
            TableName="table",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        delegate = instance._delegate
        assert delegate is not None
        with monkeypatch.context() as guarded:
            guard_sdk(guarded)
            await call(instance, asynchronous, "put_item", TableName="table", Item=KEY)
            response = await call(
                instance, asynchronous, "get_item", TableName="table", Key=KEY
            )
            assert response["Item"] == KEY
        if asynchronous:
            await waiter.wait(
                TableName="table", WaiterConfig={"Delay": 0, "MaxAttempts": 1}
            )
        else:
            await asyncio.to_thread(
                waiter.wait,
                TableName="table",
                WaiterConfig={"Delay": 0, "MaxAttempts": 1},
            )
        await call(instance, asynchronous, "delete_table", TableName="table")
        assert instance._delegate is delegate
        assert len(server.captured_requests(operation="DescribeTable")) == 1
        assert not server.captured_requests(operation="Scan")
    assert instance.closed
    from alternator._constants import MANAGER_ATTR

    assert getattr(delegate, MANAGER_ATTR) is None


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_native_error_adaptation_and_no_fallback(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with peer(asynchronous) as (server, instance):
        server.set_operation(
            "PutItem",
            {
                "__type": "ConditionalCheckFailedException",
                "Message": "condition failed",
                "Item": {**KEY, "blob": {"B": "AP8="}},
            },
            status=400,
        )
        server.set_operation("GetItem", {"Item": KEY})
        expected_exception = instance.exceptions.ConditionalCheckFailedException
        assert instance._delegate is None
        guard_sdk(monkeypatch)
        with pytest.raises(expected_exception) as caught:
            await call(
                instance,
                asynchronous,
                "put_item",
                TableName="table",
                Item=KEY,
                ConditionExpression="attribute_not_exists(pk)",
            )
        assert isinstance(caught.value, ClientError)
        assert caught.value.operation_name == "PutItem"
        assert caught.value.response["Item"]["blob"] == {"B": b"\x00\xff"}
        assert caught.value.body
        with pytest.raises(ParamValidationError):
            await call(
                instance,
                asynchronous,
                "get_item",
                TableName="table",
                Key=KEY,
                Unknown=True,
            )
        assert (
            await call(instance, asynchronous, "get_item", TableName="table", Key=KEY)
        )["Item"] == KEY
        assert instance._delegate is None
        assert len(server.captured_requests(operation="PutItem")) == 1
        assert len(server.captured_requests(operation="GetItem")) == 1


async def test_async_facade_close_cancels_real_admin_and_native_requests() -> None:
    async with peer(True) as (server, instance):
        entered_admin, entered_native = threading.Event(), threading.Event()
        release = threading.Event()
        server.script(
            "ListTables",
            [
                FakeAlternatorResponse.json(
                    {"TableNames": []}, entered=entered_admin, release=release
                )
            ],
        )
        server.script(
            "GetItem",
            [
                FakeAlternatorResponse.json(
                    {"Item": KEY}, entered=entered_native, release=release
                )
            ],
        )
        admin = asyncio.create_task(instance.list_tables())
        data = asyncio.create_task(instance.get_item(TableName="table", Key=KEY))
        try:
            assert await asyncio.to_thread(entered_admin.wait, 3)
            assert await asyncio.to_thread(entered_native.wait, 3)
            await asyncio.wait_for(
                asyncio.gather(instance.close(), instance.close()), 3
            )
            with pytest.raises(asyncio.CancelledError):
                await admin
            with pytest.raises(RuntimeError, match="closed"):
                await data
            with pytest.raises(RuntimeError, match="closed"):
                await instance.list_tables()
            assert instance._admin_tasks == set()
        finally:
            release.set()
            await asyncio.gather(admin, data, return_exceptions=True)


def test_explicit_facade_import_does_not_initialize_tokio() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import _alternator_rust as n; import alternator._experimental.rust; import alternator._experimental.rust.async_client; assert not n._runtime_initialized()",
        ],
        check=True,
        timeout=15,
    )
    assert native.INTERFACE_VERSION == 1


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_failed_python_facade_initialization_closes_native_handle(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from alternator._experimental.rust import _facade

    server = FakeAlternatorServer()
    await asyncio.to_thread(server.start)
    handles: list[object] = []
    failure = RuntimeError("facade initialization failed")
    create_sync = native.create_client
    create_async = native.create_client_async

    def tracked_sync(config: object) -> object:
        result = create_sync(config)
        handles.append(result)
        return result

    async def tracked_async(config: object) -> object:
        result = await create_async(config)
        handles.append(result)
        return result

    def fail(*args: object) -> None:
        raise failure

    monkeypatch.setattr(native, "create_client", tracked_sync)
    monkeypatch.setattr(native, "create_client_async", tracked_async)
    monkeypatch.setattr(async_rust if asynchronous else _facade, "NativeClient", fail)
    server.set_localnodes(["127.0.0.1"])
    config = Config(["127.0.0.1"], urlsplit(server.url()).port or 0)
    try:
        with pytest.raises(RuntimeError) as caught:
            if asynchronous:
                await async_rust.create_client(config)
            else:
                await asyncio.to_thread(rust.create_client, config)
        assert caught.value is failure
        assert len(handles) == 1
        assert handles[0].closed  # type: ignore[attr-defined] -- opaque native handle
        assert handles[0]._live_drivers() == 0  # type: ignore[attr-defined] -- opaque native handle
    finally:
        for handle in handles:
            handle.close()  # type: ignore[attr-defined] -- opaque native handle
        await asyncio.to_thread(server.stop)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_admin_errors_use_cached_facade_exception_classes(
    asynchronous: bool,
) -> None:
    async with peer(asynchronous) as (server, instance):
        exception = instance.exceptions.ResourceNotFoundException
        assert instance._delegate is None
        server.set_operation(
            "DescribeTable",
            {"__type": "ResourceNotFoundException", "message": "missing table"},
            status=400,
        )
        with pytest.raises(exception) as caught:
            await call(instance, asynchronous, "describe_table", TableName="missing")
        assert instance.exceptions.ResourceNotFoundException is exception
        assert caught.value.operation_name == "DescribeTable"
        assert caught.value.response["Error"]["Message"] == "missing table"
        assert caught.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
