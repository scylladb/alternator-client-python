# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Installed-wheel execution contracts, before the public facade is implemented."""

from __future__ import annotations

import asyncio
import inspect
import subprocess
import sys
import threading
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from copy import deepcopy
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

import _alternator_rust as native
import pytest
from botocore.exceptions import ClientError, ParamValidationError

from alternator import (
    Config,
    KeyRouteAffinityConfig,
    KeyRouteAffinityMode,
    RetryConfig,
    TimeoutConfig,
)
from alternator._experimental.rust._config import PreparedConfig, prepare_config
from alternator._experimental.rust._errors import adapt_error
from tests.contract.backends import BackendFactory
from tests.contract.cases import (
    ERROR_CASES,
    ITEM,
    KEY,
    TABLE,
    OperationCase,
    operation_cases,
    wire,
)
from tests.fake_server import FakeAlternatorResponse, FakeAlternatorServer

CASES = operation_cases()
BATCH_CASES = [
    case
    for case in CASES
    if case.operation
    in {"BatchGetItem", "BatchWriteItem", "TransactGetItems", "TransactWriteItems"}
    and case.name == "modern"
]


class NativeClient(Protocol):
    def execute(self, operation: str, parameters: dict[str, Any]) -> dict[str, Any]: ...
    def execute_async(
        self, operation: str, parameters: dict[str, Any]
    ) -> asyncio.Future[dict[str, Any]]: ...
    def close(self) -> None: ...
    def close_async(self) -> asyncio.Future[None]: ...
    def _live_drivers(self) -> int: ...


class Entrypoint:
    """Test-only adapter; production facades remain a separate issue."""

    def __init__(self, client: NativeClient, asynchronous: bool) -> None:
        self.client = client
        self.asynchronous = asynchronous

    async def call(self, operation: str, parameters: dict[str, Any]) -> dict[str, Any]:
        if self.asynchronous:
            return await self.client.execute_async(operation, parameters)
        return await asyncio.to_thread(self.client.execute, operation, parameters)


@asynccontextmanager
async def peer(
    asynchronous: bool,
    *,
    attempts: int = 1,
    timeout: float = 3,
    nodes: tuple[str, ...] = ("127.0.0.1",),
    key_affinity: KeyRouteAffinityConfig | None = None,
) -> AsyncIterator[tuple[FakeAlternatorServer, Entrypoint]]:
    server = FakeAlternatorServer()
    # A wildcard listener lets one peer record routing among loopback addresses.
    server.start(host="0.0.0.0" if len(nodes) > 1 else "127.0.0.1")
    server.set_localnodes(list(nodes))
    config = Config(
        list(nodes),
        urlsplit(server.url()).port or 0,
        key_affinity=key_affinity or KeyRouteAffinityConfig(),
        retries=RetryConfig(max_attempts=attempts),
        timeouts=TimeoutConfig(
            connect_seconds=1, read_seconds=timeout, discovery_seconds=1
        ),
    )
    prepared = prepare_config(config)
    client = None
    try:
        client = (
            await native.create_client_async(prepared.native_config())
            if asynchronous
            else await asyncio.to_thread(native.create_client, prepared.native_config())
        )
        yield server, Entrypoint(client, asynchronous)
    finally:
        try:
            if client is not None:
                if asynchronous:
                    await client.close_async()
                else:
                    await asyncio.to_thread(client.close)
                assert client._live_drivers() == 0
        finally:
            try:
                prepared.close()
            finally:
                await asyncio.to_thread(server.stop)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("failure", ["close", "drivers", "prepared"])
async def test_peer_cleanup_after_teardown_failure(
    asynchronous: bool, failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    close = native.NativeClient.close
    close_async = native.NativeClient.close_async
    prepared_close = PreparedConfig.close
    server_stop = FakeAlternatorServer.stop
    cleanup_failure = RuntimeError(f"injected {failure} failure")
    body_failure = ValueError("original test failure")
    closed_configs: list[PreparedConfig] = []

    def failing_close(client: NativeClient) -> None:
        close(client)
        raise cleanup_failure

    async def failing_close_async(client: NativeClient) -> None:
        await close_async(client)
        raise cleanup_failure

    def live_drivers(_client: NativeClient) -> int:
        return 1

    def release_config(prepared: PreparedConfig) -> None:
        prepared_close(prepared)
        closed_configs.append(prepared)
        if failure == "prepared":
            raise cleanup_failure

    monkeypatch.setattr(PreparedConfig, "close", release_config)
    if failure == "close":
        monkeypatch.setattr(
            native.NativeClient,
            "close_async" if asynchronous else "close",
            failing_close_async if asynchronous else failing_close,
        )
    elif failure == "drivers":
        monkeypatch.setattr(native.NativeClient, "_live_drivers", live_drivers)
    server = None
    try:
        expected = AssertionError if failure == "drivers" else RuntimeError
        with pytest.raises(expected) as caught:
            async with peer(asynchronous) as (server, _entry):
                raise body_failure
        if failure != "drivers":
            assert caught.value is cleanup_failure
        assert caught.value.__context__ is body_failure
        assert len(closed_configs) == 1
        assert server is not None
        with pytest.raises(RuntimeError, match="not started"):
            server.url()
    finally:
        # Bound the regression probe even if peer cleanup breaks again.
        if server is not None:
            await asyncio.to_thread(server_stop, server)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
async def test_operation_contract(
    asynchronous: bool, case: OperationCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with peer(asynchronous) as (server, entry):
        # Fail if any Python SDK validation, serialization or transport is used.
        def forbidden(*args: object, **kwargs: object) -> None:
            raise AssertionError("Python SDK executed during native data call")

        for target in (
            "botocore.validate.ParamValidator.validate",
            "botocore.serialize.JSONSerializer.serialize_to_request",
            "botocore.endpoint.Endpoint.make_request",
            "botocore.httpsession.URLLib3Session.send",
            "aiobotocore.endpoint.AioEndpoint.make_request",
            "aiobotocore.httpsession.AIOHTTPSession.send",
        ):
            monkeypatch.setattr(target, forbidden)
        request, response = deepcopy(case.request), deepcopy(case.response)
        server.set_operation(case.operation, wire(response))
        result = await entry.call(case.operation, request)
        metadata = result.pop("ResponseMetadata")
        assert result == response
        assert request == case.request
        assert metadata["HTTPStatusCode"] == 200
        assert metadata["RequestId"] == "contract-request"
        assert metadata["RetryAttempts"] == 0
        captured = server.captured_requests(operation=case.operation)
        assert len(captured) == 1
        assert captured[0].document == wire(request)
        # Every invocation must own its returned Python containers.
        result.clear()
        metadata["HTTPHeaders"].clear()
        again = await entry.call(case.operation, request)
        metadata_again = again.pop("ResponseMetadata")
        assert metadata_again["HTTPHeaders"]
        assert again == response


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize(
    "body",
    [{}, {"Items": []}, {"Count": 0}, {"ScannedCount": 0, "LastEvaluatedKey": {}}],
)
async def test_scalar_presence(
    asynchronous: bool, operation: str, body: dict[str, Any]
) -> None:
    async with peer(asynchronous) as (server, entry):
        server.set_operation(operation, body)
        response = await entry.call(operation, {"TableName": TABLE})
        response.pop("ResponseMetadata")
        assert response == body


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "code,status,extra",
    ERROR_CASES,
    ids=lambda value: str(value) if isinstance(value, str) else None,
)
async def test_errors(
    asynchronous: bool, code: str, status: int, extra: dict[str, Any]
) -> None:
    async with peer(asynchronous) as (server, entry):
        operation = (
            "TransactWriteItems"
            if code == "TransactionCanceledException"
            else "PutItem"
        )
        request = (
            {"TransactItems": [{"Put": {"TableName": TABLE, "Item": KEY}}]}
            if operation == "TransactWriteItems"
            else {"TableName": TABLE, "Item": KEY}
        )
        server.set_operation(operation, {"__type": code, **wire(extra)}, status=status)
        with pytest.raises(native.ServiceError) as caught:
            await entry.call(operation, request)
        error = caught.value
        assert error.operation_name == operation
        assert error.response["Error"]["Code"] == code
        assert error.response["ResponseMetadata"]["RetryAttempts"] == 0
        if code == "ConditionalCheckFailedException":
            assert error.response["Item"] == ITEM
        if code == "TransactionCanceledException":
            assert error.response["CancellationReasons"] == extra["CancellationReasons"]
        assert isinstance(adapt_error(error, native), ClientError)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("success", [False, True])
async def test_retries_use_final_attempt(asynchronous: bool, success: bool) -> None:
    async with peer(asynchronous, attempts=2, timeout=10) as (server, entry):
        server.script(
            "GetItem",
            [
                FakeAlternatorResponse.json(
                    {"__type": "InternalServerError", "message": "retry"},
                    status=500,
                    headers={"x-amzn-requestid": "first"},
                ),
                FakeAlternatorResponse.json(
                    {"Item": wire(ITEM)}
                    if success
                    else {"__type": "ResourceNotFoundException", "message": "final"},
                    status=200 if success else 400,
                    headers={"x-amzn-requestid": "last"},
                ),
            ],
        )
        if success:
            response = await entry.call("GetItem", {"TableName": TABLE, "Key": KEY})
            assert response["Item"] == ITEM
        else:
            with pytest.raises(native.ServiceError) as caught:
                await entry.call("GetItem", {"TableName": TABLE, "Key": KEY})
            response = caught.value.response
            assert response["Error"]["Code"] == "ResourceNotFoundException"
        assert response["ResponseMetadata"]["RetryAttempts"] == 1
        assert response["ResponseMetadata"]["RequestId"] == "last"
        assert len(server.captured_requests(operation="GetItem")) == 2


def without_date(response: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize only the peer's nondeterministic HTTP Date for comparison."""
    result = deepcopy(dict(response))
    result["ResponseMetadata"]["HTTPHeaders"].pop("date", None)
    return result


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("attempts", [1, 2])
@pytest.mark.parametrize(
    "case",
    [case for case in BATCH_CASES if case.operation.startswith("Batch")],
    ids=lambda case: case.id,
)
async def test_partial_batches_match_python(
    asynchronous: bool, attempts: int, case: OperationCase
) -> None:
    """Return per-table partial results without retrying unprocessed entries."""
    async with peer(asynchronous, attempts=attempts) as (server, entry):
        request, body = deepcopy(case.request), deepcopy(case.response)
        other = f"{TABLE}-other"
        other_key = {"pk": {"S": "other-key"}}
        if case.operation == "BatchGetItem":
            request["RequestItems"][other] = {
                "Keys": [other_key],
                "AttributesToGet": ["pk"],
            }
            body["Responses"][other] = []
            body["UnprocessedKeys"][other] = request["RequestItems"][other]
        else:
            request["RequestItems"][other] = [{"DeleteRequest": {"Key": other_key}}]
            body["UnprocessedItems"][other] = request["RequestItems"][other]
            body["ItemCollectionMetrics"][other] = [
                {"ItemCollectionKey": other_key, "SizeEstimateRangeGB": [0.0, 1.0]}
            ]
        body["ConsumedCapacity"].append({"TableName": other, "CapacityUnits": 0.5})
        server.set_operation(case.operation, wire(body))
        actual = await entry.call(case.operation, request)
        assert len(server.captured_requests(operation=case.operation)) == 1
        config = Config(
            ["127.0.0.1"],
            urlsplit(server.url()).port or 0,
            retries=RetryConfig(max_attempts=attempts),
        )
        factory = BackendFactory("python-async" if asynchronous else "python-sync")
        async with factory.client(config) as client:
            expected = await client.call(case.method, **request)
        actual, expected = without_date(actual), without_date(expected)
        # Botocore's MaxAttemptsChecker annotates reaching its attempt limit,
        # even for HTTP 200. This SDK-specific flag is not native metadata.
        assert "MaxAttemptsReached" not in actual["ResponseMetadata"]
        if attempts == 1:
            assert expected["ResponseMetadata"].pop("MaxAttemptsReached") is True
        else:
            assert "MaxAttemptsReached" not in expected["ResponseMetadata"]
        assert actual == expected
        assert {k: v for k, v in actual.items() if k != "ResponseMetadata"} == body
        captured = server.captured_requests(operation=case.operation)
        assert len(captured) == 2
        assert all(item.document == wire(request) for item in captured)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "case",
    [case for case in BATCH_CASES if case.operation.startswith("Transact")],
    ids=lambda case: case.id,
)
async def test_transaction_cancellation_matches_python(
    asynchronous: bool, case: OperationCase
) -> None:
    """Keep ordered binary cancellation reasons and unknown nested error data."""
    async with peer(asynchronous) as (server, entry):
        reasons = [
            {"Code": "ConditionalCheckFailed", "Message": "condition", "Item": ITEM},
            {"Code": "None"},
        ]
        future = {"nested": [None, True, {"number": 123456789012345678901234567890}]}
        body = {
            "__type": "TransactionCanceledException",
            "Message": "cancelled",
            "CancellationReasons": reasons,
            "future": future,
        }
        server.set_operation(case.operation, wire(body), status=400)
        with pytest.raises(native.ServiceError) as caught:
            await entry.call(case.operation, deepcopy(case.request))
        assert caught.value.response["CancellationReasons"] == reasons
        assert caught.value.response["future"] == future
        assert caught.value.operation_name == case.operation
        error = adapt_error(caught.value, native)
        assert isinstance(error, ClientError)
        config = Config(
            ["127.0.0.1"],
            urlsplit(server.url()).port or 0,
            retries=RetryConfig(max_attempts=1),
        )
        factory = BackendFactory("python-async" if asynchronous else "python-sync")
        async with factory.client(config) as client:
            with pytest.raises(ClientError) as python_error:
                await client.call(case.method, **deepcopy(case.request))
        expected = python_error.value
        assert (
            type(error).__name__
            == type(expected).__name__
            == "TransactionCanceledException"
        )
        assert error.operation_name == expected.operation_name
        assert error.response["Error"] == expected.response["Error"]
        assert (
            error.response["CancellationReasons"]
            == expected.response["CancellationReasons"]
        )
        actual_metadata = without_date(error.response)["ResponseMetadata"]
        expected_metadata = without_date(expected.response)["ResponseMetadata"]
        for field in ("HTTPStatusCode", "HTTPHeaders", "RequestId", "RetryAttempts"):
            assert actual_metadata[field] == expected_metadata[field]
        assert len(server.captured_requests(operation=case.operation)) == 2


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("case", BATCH_CASES, ids=lambda case: case.id)
@pytest.mark.parametrize("success", [False, True])
async def test_batch_transaction_retries_are_sdk_owned(
    asynchronous: bool, case: OperationCase, success: bool
) -> None:
    """A retryable failure consumes exactly the configured complete SDK attempts."""
    async with peer(asynchronous, attempts=2, timeout=10) as (server, entry):
        failure = {"__type": "InternalServerError", "message": "retryable"}
        responses = [
            FakeAlternatorResponse.json(
                failure, status=500, headers={"x-amzn-requestid": "first"}
            ),
            FakeAlternatorResponse.json(
                wire(case.response) if success else failure,
                status=200 if success else 500,
                headers={"x-amzn-requestid": "last"},
            ),
        ]
        server.script(
            case.operation,
            responses,
            # An extra wrapper retry would consume this and hide exhaustion.
            fallback=FakeAlternatorResponse.json(wire(case.response)),
        )
        if success:
            response = await entry.call(case.operation, deepcopy(case.request))
            assert {k: v for k, v in response.items() if k != "ResponseMetadata"} == (
                case.response
            )
        else:
            with pytest.raises(native.ServiceError) as caught:
                await entry.call(case.operation, deepcopy(case.request))
            response = caught.value.response
            assert response["Error"]["Code"] == "InternalServerError"
            assert caught.value.operation_name == case.operation
        assert response["ResponseMetadata"]["RetryAttempts"] == 1
        assert response["ResponseMetadata"]["RequestId"] == "last"
        captured = server.captured_requests(operation=case.operation)
        assert len(captured) == 2
        assert all(item.document == wire(case.request) for item in captured)
        server.script(
            case.operation,
            responses,
            fallback=FakeAlternatorResponse.json(wire(case.response)),
        )
        config = Config(
            ["127.0.0.1"],
            urlsplit(server.url()).port or 0,
            retries=RetryConfig(max_attempts=2),
            timeouts=TimeoutConfig(read_seconds=10),
        )
        factory = BackendFactory("python-async" if asynchronous else "python-sync")
        async with factory.client(config) as client:
            if success:
                expected = await client.call(case.method, **deepcopy(case.request))
                assert {
                    k: v for k, v in expected.items() if k != "ResponseMetadata"
                } == case.response
            else:
                with pytest.raises(ClientError) as python_error:
                    await client.call(case.method, **deepcopy(case.request))
                expected = dict(python_error.value.response)
                assert expected["Error"] == response["Error"]
        actual_metadata = without_date(response)["ResponseMetadata"]
        expected_metadata = without_date(expected)["ResponseMetadata"]
        for field in ("HTTPStatusCode", "HTTPHeaders", "RequestId", "RetryAttempts"):
            assert actual_metadata[field] == expected_metadata[field]
        assert "MaxAttemptsReached" not in actual_metadata
        assert expected_metadata["MaxAttemptsReached"] is True
        captured = server.captured_requests(operation=case.operation)
        assert len(captured) == 4
        assert all(item.document == wire(case.request) for item in captured)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("tied", [False, True], ids=["majority", "tie"])
async def test_batch_affinity_uses_item_votes_and_keeps_retry_nodes(
    asynchronous: bool, tied: bool
) -> None:
    """Vote using observed native item routing without duplicating its PRNG."""
    nodes = ("127.0.0.1", "127.0.0.2", "127.0.0.3")
    affinity = KeyRouteAffinityConfig(
        mode=KeyRouteAffinityMode.ANY_WRITE, table_pk_attributes={TABLE: "pk"}
    )
    async with peer(
        asynchronous, attempts=3, timeout=10, nodes=nodes, key_affinity=affinity
    ) as (server, entry):
        server.set_operation("PutItem", {})
        keys: dict[str, list[str]] = {node: [] for node in nodes}
        for index in range(100):
            key = f"affinity-{index}"
            request = {"TableName": TABLE, "Item": {"pk": {"S": key}}}
            for _ in range(2):
                await entry.call("PutItem", request)
            captured = server.captured_requests(operation="PutItem")[-2:]
            hosts = [
                urlsplit(f"http://{item.header('host')}").hostname for item in captured
            ]
            assert hosts[0] == hosts[1], "same native key must retain its coordinator"
            assert hosts[0] is not None
            keys[hosts[0]].append(key)
            if all(len(values) >= 2 for values in keys.values()):
                break
        assert all(len(values) >= 2 for values in keys.values())
        # Distinct keys give a valid mixed put/delete batch with a known majority.
        writes = [
            {"PutRequest": {"Item": {"pk": {"S": keys[nodes[2]][0]}}}},
            {"DeleteRequest": {"Key": {"pk": {"S": keys[nodes[0]][0]}}}},
        ]
        if not tied:
            writes.append({"DeleteRequest": {"Key": {"pk": {"S": keys[nodes[2]][1]}}}})
        request = {
            "RequestItems": {
                TABLE: writes,
                # Missing metadata must not remove usable votes from another table.
                "unknown": [{"PutRequest": {"Item": KEY}}],
            }
        }
        expected = [nodes[0], nodes[2]] if tied else [nodes[2], nodes[0]]
        server.script(
            "BatchWriteItem",
            [
                FakeAlternatorResponse.json(
                    {"__type": "InternalServerError"}, status=500
                ),
                FakeAlternatorResponse.json(
                    {"__type": "InternalServerError"}, status=500
                ),
                FakeAlternatorResponse.json({"UnprocessedItems": {}}),
            ],
        )
        result = await entry.call("BatchWriteItem", request)
        assert result["UnprocessedItems"] == {}
        assert result["ResponseMetadata"]["RetryAttempts"] == 2
        captured = server.captured_requests(operation="BatchWriteItem")
        actual = [
            urlsplit(f"http://{item.header('host')}").hostname for item in captured
        ]
        assert actual[: len(expected)] == expected
        assert set(actual) == set(nodes)
        assert len(actual) == 3
        assert all(item.document == wire(request) for item in captured)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_transaction_generated_token_survives_sdk_retry(
    asynchronous: bool,
) -> None:
    """Leave absent tokens to the SDK and reuse its generated token on retry."""
    async with peer(asynchronous, attempts=2, timeout=10) as (server, entry):
        request = {"TransactItems": [{"Put": {"TableName": TABLE, "Item": KEY}}]}
        original = deepcopy(request)
        server.script(
            "TransactWriteItems",
            [
                FakeAlternatorResponse.json(
                    {"__type": "InternalServerError"}, status=500
                ),
                FakeAlternatorResponse.json({}),
            ],
        )
        response = await entry.call("TransactWriteItems", request)
        assert response["ResponseMetadata"]["RetryAttempts"] == 1
        captured = server.captured_requests(operation="TransactWriteItems")
        assert len(captured) == 2
        token = captured[0].document["ClientRequestToken"]
        assert isinstance(token, str) and token
        assert all(
            item.document == {**wire(request), "ClientRequestToken": token}
            for item in captured
        )
        assert request == original


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_validation_unsupported_and_closed(asynchronous: bool) -> None:
    async with peer(asynchronous) as (server, entry):
        with pytest.raises(native.ValidationError) as caught:
            await entry.call("GetItem", {"TableName": TABLE})
        assert isinstance(adapt_error(caught.value, native), ParamValidationError)
        for case in BATCH_CASES:
            with pytest.raises(native.ValidationError):
                await entry.call(case.operation, {})
            assert not server.captured_requests(operation=case.operation)
        for operation in ["ExecuteStatement", "Unknown"]:
            with pytest.raises(NotImplementedError):
                await entry.call(operation, {})
        assert not server.captured_requests(operation="GetItem")
        await asyncio.to_thread(entry.client.close)
        with pytest.raises(RuntimeError, match="closed"):
            await entry.call("GetItem", {"TableName": TABLE, "Key": KEY})


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_close_cancels_held_operation(asynchronous: bool, tmp_path: Path) -> None:
    # Bound native close, peer teardown and asyncio's executor shutdown together.
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "".join(
                [
                    "import alternator, _alternator_rust, asyncio, runpy, sys; ",
                    "sys.path.insert(0, sys.argv[2]); ",
                    "asyncio.run(runpy.run_path(sys.argv[1])",
                    "['_close_cancels_held_operation'](sys.argv[3] == 'True'))",
                ]
            ),
            str(Path(__file__).resolve()),
            str(Path(inspect.getfile(FakeAlternatorServer)).resolve().parents[1]),
            str(asynchronous),
        ],
        cwd=tmp_path,
        check=True,
        timeout=20,
    )


async def _close_cancels_held_operation(asynchronous: bool) -> None:
    entered, release = threading.Event(), threading.Event()
    async with peer(asynchronous, timeout=10) as (server, entry):
        server.script(
            "GetItem",
            [FakeAlternatorResponse.json({}, entered=entered, release=release)],
        )
        task = asyncio.create_task(
            entry.call("GetItem", {"TableName": TABLE, "Key": KEY})
        )
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            await asyncio.wait_for(
                asyncio.gather(
                    *(asyncio.to_thread(entry.client.close) for _ in range(3))
                ),
                3,
            )
            with pytest.raises(RuntimeError, match="closed"):
                await asyncio.wait_for(task, 3)
            assert entry.client._live_drivers() == 0
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)


async def test_async_cancellation_and_owned_request() -> None:
    entered, release, disconnected = (threading.Event() for _ in range(3))
    async with peer(True, timeout=10) as (server, entry):
        server.script(
            "PutItem",
            [
                FakeAlternatorResponse.json(
                    {},
                    entered=entered,
                    release=release,
                    client_disconnected=disconnected,
                )
            ],
        )
        value = bytearray(b"original")
        request = {"TableName": TABLE, "Item": {"pk": {"B": value}}}
        future = entry.client.execute_async("PutItem", request)
        value[:] = b"modified"
        request.clear()
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert server.captured_requests(operation="PutItem")[0].document == {
                "TableName": TABLE,
                "Item": {"pk": {"B": "b3JpZ2luYWw="}},
            }
            future.cancel()
            with pytest.raises(asyncio.CancelledError):
                await future
            assert await asyncio.to_thread(disconnected.wait, 3), (
                "cancelled native PutItem kept its held connection open"
            )
            server.set_operation("GetItem", {})
            assert (await entry.call("GetItem", {"TableName": TABLE, "Key": KEY}))[
                "ResponseMetadata"
            ]["RetryAttempts"] == 0
        finally:
            release.set()


@pytest.mark.parametrize("operation", ["BatchWriteItem", "TransactWriteItems"])
async def test_async_nested_batch_request_is_owned_and_cancellable(
    operation: str,
) -> None:
    entered, release, disconnected = (threading.Event() for _ in range(3))
    async with peer(True, timeout=10) as (server, entry):
        server.script(
            operation,
            [
                FakeAlternatorResponse.json(
                    {},
                    entered=entered,
                    release=release,
                    client_disconnected=disconnected,
                )
            ],
        )
        value = bytearray(b"original")
        item = {"pk": {"B": value}}
        request = (
            {"RequestItems": {TABLE: [{"PutRequest": {"Item": item}}]}}
            if operation == "BatchWriteItem"
            else {
                "TransactItems": [{"Put": {"TableName": TABLE, "Item": item}}],
                "ClientRequestToken": "owned-token",
            }
        )
        expected = deepcopy(wire(request))
        future = entry.client.execute_async(operation, request)
        value[:] = b"modified"
        request.clear()
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert server.captured_requests(operation=operation)[0].document == expected
            future.cancel()
            with pytest.raises(asyncio.CancelledError):
                await future
            assert await asyncio.to_thread(disconnected.wait, 3)
            server.set_operation("GetItem", {})
            await entry.call("GetItem", {"TableName": TABLE, "Key": KEY})
        finally:
            release.set()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_timeout_endpoint(asynchronous: bool) -> None:
    entered, release = threading.Event(), threading.Event()
    async with peer(asynchronous, timeout=0.2) as (server, entry):
        server.script(
            "GetItem",
            [FakeAlternatorResponse.json({}, entered=entered, release=release)],
        )
        try:
            with pytest.raises(native.TransportError) as caught:
                await entry.call("GetItem", {"TableName": TABLE, "Key": KEY})
            assert caught.value.category == "read_timeout"
            assert caught.value.endpoint_url == server.url()
        finally:
            release.set()


async def test_loop_ownership() -> None:
    async with peer(True) as (_, entry):

        def other_loop() -> None:
            async def run() -> None:
                with pytest.raises(RuntimeError, match="different event loop"):
                    entry.client.execute_async(
                        "GetItem", {"TableName": TABLE, "Key": KEY}
                    )
                with pytest.raises(RuntimeError, match="different event loop"):
                    entry.client.execute("GetItem", {"TableName": TABLE, "Key": KEY})

            asyncio.run(run())

        await asyncio.to_thread(other_loop)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_final_disconnect_does_not_reuse_previous_response(
    asynchronous: bool,
) -> None:
    async with peer(asynchronous, attempts=2, timeout=10) as (server, entry):
        server.script(
            "GetItem",
            [
                FakeAlternatorResponse.json(
                    {"__type": "InternalServerError"},
                    status=500,
                    headers={"x-amzn-requestid": "stale"},
                ),
                FakeAlternatorResponse(200, b"", {}, disconnect=True),
            ],
        )
        with pytest.raises(native.TransportError) as caught:
            await entry.call("GetItem", {"TableName": TABLE, "Key": KEY})
        assert caught.value.category == "connection_closed"
        assert caught.value.endpoint_url == server.url()
        assert not hasattr(caught.value, "response")
        assert len(server.captured_requests(operation="GetItem")) == 2


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_concurrent_operation_metadata_isolation(asynchronous: bool) -> None:
    async with peer(asynchronous) as (server, entry):
        for index in range(4):
            server.set_operation(
                "GetItem",
                {"Item": {"pk": {"S": str(index)}}},
                table=f"table-{index}",
                headers={"x-amzn-requestid": f"request-{index}"},
            )
        responses = await asyncio.gather(
            *(
                entry.call("GetItem", {"TableName": f"table-{index}", "Key": KEY})
                for index in range(4)
            )
        )
        for index, response in enumerate(responses):
            assert response["Item"] == {"pk": {"S": str(index)}}
            assert response["ResponseMetadata"]["RequestId"] == f"request-{index}"
            assert response["ResponseMetadata"]["RetryAttempts"] == 0
