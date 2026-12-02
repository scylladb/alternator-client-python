# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Real transaction semantics on pinned DynamoDB Local, not scripted responses."""

from __future__ import annotations

import uuid

import pytest

from tests.contract.backends import BackendFactory
from tests.integration import SKIP_INTEGRATION
from tests.integration.backend_helpers import (
    guard_python_data,
    local_auth,
    service_config,
    service_table,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(SKIP_INTEGRATION, reason="Integration tests disabled"),
]


def key(value: str) -> dict[str, dict[str, str]]:
    return {"pk": {"S": "transaction"}, "sk": {"S": value}}


async def test_transaction_actions_and_ordered_missing_responses(
    backend_factory: BackendFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ConditionCheck/Put/Update/Delete commit together, preserving response order."""
    async with service_table(
        backend_factory, service_config(dynamodb=True), auth=local_auth()
    ) as (client, table):
        first = key("a") | {"value": {"N": "10"}, "blob": {"B": b"\x00\xff"}}
        second = key("b") | {"value": {"N": "20"}}
        marker = key("marker")
        third = key("c") | {
            "nested": {
                "M": {
                    "blob": {"B": b"\xff\x00"},
                    "list": {"L": [{"BOOL": False}, {"NULL": True}]},
                }
            }
        }
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            for item in (first, second, marker):
                await client.call("put_item", TableName=table, Item=item)
            result = await client.call(
                "transact_write_items",
                TransactItems=[
                    {
                        "ConditionCheck": {
                            "TableName": table,
                            "Key": marker,
                            "ConditionExpression": "attribute_exists(pk)",
                        }
                    },
                    {"Put": {"TableName": table, "Item": third}},
                    {
                        "Update": {
                            "TableName": table,
                            "Key": key("a"),
                            "UpdateExpression": "SET #v = :n",
                            "ExpressionAttributeNames": {"#v": "value"},
                            "ExpressionAttributeValues": {":n": {"N": "7"}},
                        }
                    },
                    {"Delete": {"TableName": table, "Key": key("b")}},
                ],
                ClientRequestToken=uuid.uuid4().hex,
                ReturnConsumedCapacity="TOTAL",
            )
            assert result["ResponseMetadata"]["HTTPStatusCode"] == 200
            read = await client.call(
                "transact_get_items",
                TransactItems=[
                    {"Get": {"TableName": table, "Key": key(value)}}
                    for value in ("c", "b", "a")
                ],
                ReturnConsumedCapacity="TOTAL",
            )
            assert read["Responses"] == [
                {"Item": third},
                {},
                {"Item": first | {"value": {"N": "7"}}},
            ]
            assert read["ConsumedCapacity"][0]["TableName"] == table


async def test_failed_transaction_is_atomic_and_preserves_binary_failure_item(
    backend_factory: BackendFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A real failed condition returns typed ordered reasons and commits no writes."""
    async with service_table(
        backend_factory, service_config(dynamodb=True), auth=local_auth()
    ) as (client, table):
        original = key("a") | {
            "value": {"N": "10"},
            "blob": {"B": b"\x00\xff"},
            "nested": {"M": {"data": {"B": b"\xfe"}}},
        }
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            await client.call("put_item", TableName=table, Item=original)
            with pytest.raises(
                client.raw.exceptions.TransactionCanceledException
            ) as failure:
                await client.call(
                    "transact_write_items",
                    TransactItems=[
                        {
                            "Update": {
                                "TableName": table,
                                "Key": key("a"),
                                "UpdateExpression": "SET #v = :new",
                                "ConditionExpression": "#v = :expected",
                                "ExpressionAttributeNames": {"#v": "value"},
                                "ExpressionAttributeValues": {
                                    ":new": {"N": "0"},
                                    ":expected": {"N": "999"},
                                },
                                "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
                            }
                        },
                        {"Put": {"TableName": table, "Item": key("not-written")}},
                    ],
                )
            error = failure.value
            assert error.operation_name == "TransactWriteItems"
            assert error.response["ResponseMetadata"]["HTTPStatusCode"] == 400
            reasons = error.response["CancellationReasons"]
            assert [reason["Code"] for reason in reasons] == [
                "ConditionalCheckFailed",
                "None",
            ]
            assert reasons[0]["Item"] == original
            observed = await client.call(
                "transact_get_items",
                TransactItems=[
                    {"Get": {"TableName": table, "Key": key(value)}}
                    for value in ("a", "not-written")
                ],
            )
            assert observed["Responses"] == [{"Item": original}, {}]


async def test_transaction_request_token_prevents_duplicate_writes(
    backend_factory: BackendFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The service enforces token idempotency, including parameter mismatch errors."""
    async with service_table(
        backend_factory, service_config(dynamodb=True), auth=local_auth()
    ) as (client, table):
        token = uuid.uuid4().hex
        with monkeypatch.context() as patch:
            guard_python_data(patch, backend_factory)
            await client.call(
                "put_item", TableName=table, Item=key("counter") | {"count": {"N": "0"}}
            )
            action = {
                "Update": {
                    "TableName": table,
                    "Key": key("counter"),
                    "UpdateExpression": "ADD #c :n",
                    "ExpressionAttributeNames": {"#c": "count"},
                    "ExpressionAttributeValues": {":n": {"N": "1"}},
                }
            }
            for _ in range(2):
                await client.call(
                    "transact_write_items",
                    TransactItems=[action],
                    ClientRequestToken=token,
                )
            current = await client.call(
                "get_item", TableName=table, Key=key("counter"), ConsistentRead=True
            )
            assert current["Item"]["count"] == {"N": "1"}
            changed = {
                "Update": action["Update"]
                | {"ExpressionAttributeValues": {":n": {"N": "2"}}}
            }
            with pytest.raises(
                client.raw.exceptions.IdempotentParameterMismatchException
            ):
                await client.call(
                    "transact_write_items",
                    TransactItems=[changed],
                    ClientRequestToken=token,
                )
            current = await client.call(
                "get_item", TableName=table, Key=key("counter"), ConsistentRead=True
            )
            assert current["Item"]["count"] == {"N": "1"}
