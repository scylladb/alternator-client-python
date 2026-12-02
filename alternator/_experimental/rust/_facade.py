# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Private client machinery; data calls never construct a Python SDK client."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from functools import lru_cache
from threading import Condition, Lock
from types import ModuleType
from typing import Any, Literal, Protocol

from botocore import xform_name
from botocore.exceptions import ClientError, OperationNotPageableError
from botocore.paginate import Paginator
from botocore.session import get_session
from botocore.waiter import NormalizedOperationMethod, Waiter

from alternator._experimental.rust._config import PreparedConfig, prepare_config
from alternator._experimental.rust._errors import (
    adapt_admin_error,
    adapt_error,
    service_exceptions,
)
from alternator._experimental.rust._native import load_extension
from alternator.client import DEFAULT_PORT as DEFAULT_PORT
from alternator.config import Auth, Config
from alternator.exceptions import ConfigurationError

# Explicitly exclude PartiQL, data methods, resources and arbitrary SDK hooks.
ADMIN_METHODS = frozenset(
    [
        "create_table",
        "delete_table",
        "describe_table",
        "list_tables",
        "update_table",
        "describe_limits",
        "describe_endpoints",
        "describe_continuous_backups",
        "update_continuous_backups",
        "describe_time_to_live",
        "update_time_to_live",
        "tag_resource",
        "untag_resource",
        "list_tags_of_resource",
        "create_backup",
        "delete_backup",
        "describe_backup",
        "list_backups",
        "restore_table_from_backup",
        "restore_table_to_point_in_time",
        "describe_export",
        "export_table_to_point_in_time",
        "list_exports",
        "describe_import",
        "import_table",
        "list_imports",
        "describe_kinesis_streaming_destination",
        "enable_kinesis_streaming_destination",
        "disable_kinesis_streaming_destination",
        "update_kinesis_streaming_destination",
        "describe_contributor_insights",
        "list_contributor_insights",
        "update_contributor_insights",
        "create_global_table",
        "describe_global_table",
        "describe_global_table_settings",
        "list_global_tables",
        "update_global_table",
        "update_global_table_settings",
        "describe_table_replica_auto_scaling",
        "update_table_replica_auto_scaling",
        "get_resource_policy",
        "put_resource_policy",
        "delete_resource_policy",
    ]
)
DATA_METHODS = {
    "get_item": "GetItem",
    "put_item": "PutItem",
    "update_item": "UpdateItem",
    "delete_item": "DeleteItem",
    "query": "Query",
    "scan": "Scan",
    "batch_get_item": "BatchGetItem",
    "batch_write_item": "BatchWriteItem",
    "transact_get_items": "TransactGetItems",
    "transact_write_items": "TransactWriteItems",
}
_model_lock = Lock()


@lru_cache(maxsize=1)
def _models() -> Any:  # noqa: ANN401 -- SDK model objects have dynamic members
    session = get_session()
    return (
        session.get_service_model("dynamodb"),
        session.get_component("data_loader").load_service_model(
            "dynamodb", "paginators-1"
        )["pagination"],
        session.get_waiter_model("dynamodb"),
    )


def models() -> Any:  # noqa: ANN401 -- cached SDK models
    """Serialize first model loading without constructing an endpoint/client."""
    with _model_lock:
        return _models()


def context_config(
    seeds: Sequence[str] | Config | None,
    port: int,
    scheme: Literal["http", "https"],
) -> Config:
    """Mirror the ordinary context alias while leaving preflight authoritative."""
    if isinstance(seeds, Config):
        if port != DEFAULT_PORT or scheme != "http":
            raise ConfigurationError(
                "Do not combine a Config object with port or scheme overrides"
            )
        return seeds
    if seeds is None:
        raise ConfigurationError("seeds is required when Config is not provided")
    return Config(seed_hosts=tuple(seeds), port=port, scheme=scheme)


def create_sync_delegate(prepared: PreparedConfig) -> Any:  # noqa: ANN401 -- SDK client
    """Import the existing Python factory only for an admitted admin call."""
    from alternator.client import create_client

    return create_client(
        prepared.delegate_config(), auth=prepared.auth, **prepared.delegate_options()
    )


def close_sync_delegate(delegate: Any) -> None:  # noqa: ANN401 -- SDK client
    from alternator.client import close_client

    close_client(delegate)


class NativeHandle(Protocol):
    """The frozen interface-v1 methods used by either Python facade."""

    def execute(self, operation: str, parameters: dict[str, Any]) -> dict[str, Any]: ...

    def execute_async(
        self, operation: str, parameters: dict[str, Any]
    ) -> Awaitable[dict[str, Any]]: ...

    def close(self) -> None: ...

    def close_async(self) -> Awaitable[None]: ...


class ClientBase:
    """Common model helpers, without SDK identity or event-hook compatibility."""

    def __init__(
        self, native: ModuleType, handle: NativeHandle, prepared: PreparedConfig
    ) -> None:
        self._native_module = native
        self._native_client = handle
        self._prepared = prepared
        self._closing = False

    @property
    def closed(self) -> bool:
        """Whether admission has closed (cleanup may still be draining)."""
        return self._closing

    @property
    def exceptions(self) -> Any:  # noqa: ANN401 -- modeled exception attributes
        return service_exceptions()

    def _check_open(self) -> None:
        if self._closing:
            raise RuntimeError("Alternator native client is closed")

    def __getattr__(self, name: str) -> Callable[..., Any]:
        if name in ADMIN_METHODS:
            return self._admin_method(name)
        if not name.startswith("_") and name in {
            xform_name(operation) for operation in models()[0].operation_names
        }:

            def unsupported(**parameters: Any) -> Any:  # noqa: ANN401 -- SDK kwargs
                raise NotImplementedError(f"Native facade does not support {name}")

            return unsupported
        raise AttributeError(name)

    def _admin_method(self, name: str) -> Callable[..., Any]:
        raise NotImplementedError

    def can_paginate(self, operation_name: str) -> bool:
        self._check_open()
        service, pagination, _ = models()
        operations = {xform_name(name): name for name in service.operation_names}
        operation = operations.get(operation_name)
        return (
            operation_name in DATA_METHODS.keys() | ADMIN_METHODS
            and operation in pagination
        )

    def _paginator(self, operation_name: str, paginator_type: Any) -> Any:  # noqa: ANN401 -- SDK paginator
        self._check_open()
        if not self.can_paginate(operation_name):
            raise OperationNotPageableError(operation_name=operation_name)
        service, pagination, _ = models()
        operation = next(
            name
            for name in service.operation_names
            if xform_name(name) == operation_name
        )
        return paginator_type(
            getattr(self, operation_name),
            pagination[operation],
            service.operation_model(operation),
        )

    @property
    def waiter_names(self) -> list[str]:
        self._check_open()
        return sorted(xform_name(name) for name in models()[2].waiter_names)

    def _waiter(self, waiter_name: str, waiter_type: Any, normalized_type: Any) -> Any:  # noqa: ANN401 -- SDK waiter
        self._check_open()
        waiter_model = models()[2]
        names = {xform_name(name): name for name in waiter_model.waiter_names}
        if waiter_name not in names:
            raise ValueError(f"Waiter does not exist: {waiter_name}")
        config = waiter_model.get_waiter(names[waiter_name])
        method = xform_name(config.operation)
        if method not in ADMIN_METHODS:
            raise NotImplementedError(f"Native facade waiter cannot call {method}")
        return waiter_type(
            names[waiter_name], config, normalized_type(getattr(self, method))
        )


class NativeClient(ClientBase):
    """Synchronous private facade owning native and lazy Python resources."""

    def __init__(
        self, native: ModuleType, handle: NativeHandle, prepared: PreparedConfig
    ) -> None:
        super().__init__(native, handle, prepared)
        self._condition = Condition()
        self._admin_lock = Lock()
        self._delegate: Any = None
        self._cleanup_done = False
        self._cleanup_error: BaseException | None = None

    def _execute(self, operation: str, parameters: dict[str, Any]) -> dict[str, Any]:
        self._check_open()
        try:
            result: dict[str, Any] = self._native_client.execute(operation, parameters)
            return result
        except Exception as error:
            translated = adapt_error(error, self._native_module)
            if translated is error:
                raise
            raise translated from error

    def get_item(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("GetItem", kwargs)

    def put_item(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("PutItem", kwargs)

    def update_item(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("UpdateItem", kwargs)

    def delete_item(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("DeleteItem", kwargs)

    def query(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("Query", kwargs)

    def scan(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("Scan", kwargs)

    def batch_get_item(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("BatchGetItem", kwargs)

    def batch_write_item(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("BatchWriteItem", kwargs)

    def transact_get_items(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("TransactGetItems", kwargs)

    def transact_write_items(self, **kwargs: object) -> dict[str, Any]:
        return self._execute("TransactWriteItems", kwargs)

    def _admin_method(self, name: str) -> Callable[..., Any]:
        def call(**parameters: Any) -> Any:  # noqa: ANN401 -- SDK kwargs/result
            # Serialize cold operations so close cannot release frozen PEMs or
            # close a delegate while its construction/request still uses them.
            with self._admin_lock:
                self._check_open()
                if self._delegate is None:
                    self._delegate = create_sync_delegate(self._prepared)
                self._check_open()
                try:
                    return getattr(self._delegate, name)(**parameters)
                except ClientError as error:
                    translated = adapt_admin_error(error)
                    if translated is error:
                        raise
                    raise translated from error

        return call

    def get_paginator(self, operation_name: str) -> Any:  # noqa: ANN401 -- SDK paginator
        return self._paginator(operation_name, Paginator)

    def get_waiter(self, waiter_name: str) -> Any:  # noqa: ANN401 -- SDK waiter
        return self._waiter(waiter_name, Waiter, NormalizedOperationMethod)

    def close(self) -> None:
        """Close native admission promptly, then drain and release cold resources."""
        with self._condition:
            if self._closing:
                self._condition.wait_for(lambda: self._cleanup_done)
                if self._cleanup_error is not None:
                    raise self._cleanup_error
                return
            self._closing = True
        try:
            try:
                self._native_client.close()
            finally:
                try:
                    with self._admin_lock:
                        if self._delegate is not None:
                            close_sync_delegate(self._delegate)
                finally:
                    self._prepared.close()
        except BaseException as error:
            self._cleanup_error = error
            raise
        finally:
            with self._condition:
                self._cleanup_done = True
                self._condition.notify_all()

    def __enter__(self) -> NativeClient:
        self._check_open()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


def create_client(config: Config, *, auth: Auth | None = None) -> NativeClient:
    """Validate/freeze first, then explicitly load and construct the optional wheel."""
    prepared = prepare_config(config, auth)
    handle = None
    try:
        native = load_extension()
        try:
            handle = native.create_client(prepared.native_config())
        except ValueError as error:
            raise ConfigurationError(str(error)) from error
        return NativeClient(native, handle, prepared)
    except BaseException:
        try:
            if handle is not None:
                handle.close()
        finally:
            prepared.close()
        raise
