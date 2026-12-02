# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The supported data APIs on real three-node Scylla, through every factory."""

from __future__ import annotations

import asyncio

import pytest
from botocore.exceptions import ClientError

from tests.contract.backends import BackendFactory
from tests.integration import SKIP_INTEGRATION
from tests.integration.backend_helpers import (
    guard_python_data,
    service_config,
    service_table,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(SKIP_INTEGRATION, reason="Integration tests disabled"),
]


@pytest.mark.parametrize("https", [False, True], ids=["http", "verified-https"])
async def test_eight_data_methods_and_conditional_errors(
    backend_factory: BackendFactory, https: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preserve nested/binary values and service expressions over real HTTP/TLS."""
    async with service_table(backend_factory, service_config(https=https)) as (
        client,
        table,
    ):
        item = {
            "pk": {"S": "group"},
            "sk": {"S": "001"},
            "nested": {
                "M": {
                    "values": {
                        "L": [
                            {"B": b"\x00\xff"},
                            {"N": "123.5"},
                            {"BOOL": False},
                            {"NULL": True},
                            {"M": {}},
                            {"L": []},
                        ]
                    }
                }
            },
            "blob": {"B": b""},
            "strings": {"SS": ["member"]},
            "numbers": {"NS": ["7"]},
            "blobs": {"BS": [b"\x00\xff"]},
        }
        key = {name: item[name] for name in ("pk", "sk")}
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            put = await client.call(
                "put_item", TableName=table, Item=item, ReturnValues="ALL_OLD"
            )
            assert "Attributes" not in put
            response = await client.call(
                "get_item", TableName=table, Key=key, ConsistentRead=True
            )
            assert response["Item"] == item
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
            assert response["ResponseMetadata"]["RetryAttempts"] == 0
            updated = await client.call(
                "update_item",
                TableName=table,
                Key=key,
                UpdateExpression="SET counter = :n",
                ExpressionAttributeValues={":n": {"N": "2"}},
                ReturnValues="ALL_NEW",
            )
            assert updated["Attributes"] == item | {"counter": {"N": "2"}}
            with pytest.raises(
                client.raw.exceptions.ConditionalCheckFailedException
            ) as failure:
                await client.call(
                    "put_item",
                    TableName=table,
                    Item=item,
                    ConditionExpression="attribute_not_exists(pk)",
                )
            assert failure.value.operation_name == "PutItem"
            assert failure.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
            deleted = await client.call(
                "delete_item", TableName=table, Key=key, ReturnValues="ALL_OLD"
            )
            assert deleted["Attributes"] == updated["Attributes"]
            assert "Item" not in await client.call(
                "get_item", TableName=table, Key=key, ConsistentRead=True
            )
            items = [item, item | {"sk": {"S": "002"}}]
            written = await client.call(
                "batch_write_item",
                RequestItems={
                    table: [{"PutRequest": {"Item": value}} for value in items]
                },
            )
            assert written.get("UnprocessedItems", {}) == {}
            keys = [{name: value[name] for name in ("pk", "sk")} for value in items]
            batch = await client.call(
                "batch_get_item",
                RequestItems={table: {"Keys": keys, "ConsistentRead": True}},
            )
            assert (
                sorted(batch["Responses"][table], key=lambda value: value["sk"]["S"])
                == items
            )
            assert batch.get("UnprocessedKeys", {}) == {}
            queried = await client.call(
                "query",
                TableName=table,
                KeyConditionExpression="pk = :pk",
                ExpressionAttributeValues={":pk": {"S": "group"}},
                ConsistentRead=True,
                Limit=1,
            )
            assert queried["Items"] == [item]
            assert queried["LastEvaluatedKey"] == keys[0]
            following = await client.call(
                "query",
                TableName=table,
                KeyConditionExpression="pk = :pk",
                ExpressionAttributeValues={":pk": {"S": "group"}},
                ConsistentRead=True,
                ExclusiveStartKey=queried["LastEvaluatedKey"],
            )
            assert following["Items"] == [items[1]]
            scanned = await client.call("scan", TableName=table, ConsistentRead=True)
            assert sorted(scanned["Items"], key=lambda value: value["sk"]["S"]) == items
            assert scanned["Count"] == 2
            concurrent = await asyncio.gather(
                *[
                    client.call(
                        "get_item", TableName=table, Key=key, ConsistentRead=True
                    )
                    for _ in range(16)
                ]
            )
            assert all(value["Item"] == item for value in concurrent)
            assert len({id(value["ResponseMetadata"]) for value in concurrent}) == 16


@pytest.mark.parametrize("method", ["transact_get_items", "transact_write_items"])
async def test_scylla_transaction_capability_is_explicit(
    backend_factory: BackendFactory, method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scylla 2026.2 rejects these APIs equally; success is tested on DynamoDB Local."""
    async with service_table(backend_factory, service_config()) as (client, table):
        key = {"pk": {"S": "group"}, "sk": {"S": "001"}}
        actions = (
            [{"Get": {"TableName": table, "Key": key}}]
            if method == "transact_get_items"
            else [{"Put": {"TableName": table, "Item": key}}]
        )
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            with pytest.raises(ClientError) as failure:
                await client.call(method, TransactItems=actions)
        assert failure.value.response["Error"]["Code"] == "UnknownOperationException"
        assert failure.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert "Unsupported operation" in failure.value.response["Error"]["Message"]


@pytest.mark.parametrize("encoding", ["gzip", "deflate"])
@pytest.mark.parametrize("optimized", [False, True], ids=["headers", "optimized"])
async def test_real_compressed_payload_with_static_credentials(
    backend_factory: BackendFactory,
    encoding: str,
    optimized: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Compression/header settings operate together on the real service."""
    from dataclasses import replace

    from alternator import (
        CompressionAlgorithm,
        HeaderOptimizationConfig,
        RequestCompressionConfig,
        ResponseCompression,
        ResponseCompressionConfig,
    )
    from tests.integration.backend_helpers import local_auth

    config = replace(
        service_config(),
        request_compression=RequestCompressionConfig(
            algorithm=CompressionAlgorithm.GZIP, min_size_bytes=1024
        ),
        response_compression=ResponseCompressionConfig(
            encodings=(ResponseCompression(encoding),)
        ),
        header_optimization=HeaderOptimizationConfig(enabled=optimized),
        user_agent="native-integration-compression",
    )
    async with service_table(backend_factory, config, auth=local_auth()) as (
        client,
        table,
    ):
        item = {
            "pk": {"S": "compressed"},
            "sk": {"S": "001"},
            "payload": {"S": "compression-payload-" * 8192},
        }
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            await client.call("put_item", TableName=table, Item=item)
            assert (
                await client.call(
                    "get_item",
                    TableName=table,
                    Key={name: item[name] for name in ("pk", "sk")},
                    ConsistentRead=True,
                )
            )["Item"] == item


@pytest.mark.parametrize(
    "scope", ["datacenter", "rack", "dc-fallback", "rack-fallback"]
)
async def test_real_scopes_and_explicit_fallbacks(
    backend_factory: BackendFactory,
    scope: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    from alternator import ClusterScope, DatacenterScope, RackScope

    scopes = {
        "datacenter": DatacenterScope("datacenter1"),
        "rack": RackScope("datacenter1", "rack1"),
        "dc-fallback": DatacenterScope(
            "missing-integration-dc", fallback=ClusterScope()
        ),
        "rack-fallback": RackScope(
            "datacenter1",
            "missing-integration-rack",
            fallback=DatacenterScope("datacenter1"),
        ),
    }
    async with service_table(
        backend_factory, replace(service_config(), routing_scope=scopes[scope])
    ) as (client, table):
        item = {"pk": {"S": "scoped"}, "sk": {"S": "001"}}
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            await client.call("put_item", TableName=table, Item=item)
            assert (
                await client.call(
                    "get_item", TableName=table, Key=item, ConsistentRead=True
                )
            )["Item"] == item
