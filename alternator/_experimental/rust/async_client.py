# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Explicit private asyncio facade; imports do not load the native extension."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from types import ModuleType
from typing import Any, Literal

from botocore.exceptions import ClientError

from alternator._experimental.rust._config import PreparedConfig, prepare_config
from alternator._experimental.rust._errors import adapt_admin_error, adapt_error
from alternator._experimental.rust._facade import (
    DEFAULT_PORT,
    ClientBase,
    NativeHandle,
    context_config,
)
from alternator._experimental.rust._native import load_extension
from alternator.config import Auth, Config
from alternator.exceptions import ConfigurationError


async def _finish_cleanup(task: asyncio.Future[None]) -> None:
    """Finish one owned cleanup even when its waiter is repeatedly cancelled."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    await task
    if cancelled:
        raise asyncio.CancelledError


async def create_async_delegate(prepared: PreparedConfig) -> Any:  # noqa: ANN401 -- SDK client
    from alternator.async_client import create_async_client

    return await create_async_client(
        prepared.delegate_config(), auth=prepared.auth, **prepared.delegate_options()
    )


async def close_async_delegate(delegate: Any) -> None:  # noqa: ANN401 -- SDK client
    from alternator.async_client import close_async_client

    await close_async_client(delegate)


class NativeClient(ClientBase):
    """Loop-bound async owner, with cancellation-safe idempotent cleanup."""

    def __init__(
        self, native: ModuleType, handle: NativeHandle, prepared: PreparedConfig
    ) -> None:
        super().__init__(native, handle, prepared)
        self._loop = asyncio.get_running_loop()
        self._admin_lock = asyncio.Lock()
        self._admin_tasks: set[asyncio.Task[Any]] = set()
        self._delegate: Any = None
        self._close_task: asyncio.Future[None] | None = None

    def _check_loop(self) -> None:
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is not self._loop:
            raise RuntimeError(
                "Alternator native async client belongs to a different event loop"
            )

    def _check_open(self) -> None:
        self._check_loop()
        super()._check_open()

    async def _execute(
        self, operation: str, parameters: dict[str, Any]
    ) -> dict[str, Any]:
        self._check_open()
        try:
            result: dict[str, Any] = await self._native_client.execute_async(
                operation, parameters
            )
            return result
        except Exception as error:
            translated = adapt_error(error, self._native_module)
            if translated is error:
                raise
            raise translated from error

    async def get_item(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("GetItem", kwargs)

    async def put_item(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("PutItem", kwargs)

    async def update_item(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("UpdateItem", kwargs)

    async def delete_item(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("DeleteItem", kwargs)

    async def query(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("Query", kwargs)

    async def scan(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("Scan", kwargs)

    async def batch_get_item(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("BatchGetItem", kwargs)

    async def batch_write_item(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("BatchWriteItem", kwargs)

    async def transact_get_items(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("TransactGetItems", kwargs)

    async def transact_write_items(self, **kwargs: object) -> dict[str, Any]:
        return await self._execute("TransactWriteItems", kwargs)

    def _admin_method(self, name: str) -> Callable[..., Any]:
        async def invoke(parameters: dict[str, Any]) -> Any:  # noqa: ANN401 -- SDK result
            async with self._admin_lock:
                self._check_open()
                if self._delegate is None:
                    self._delegate = await create_async_delegate(self._prepared)
                self._check_open()
                try:
                    return await getattr(self._delegate, name)(**parameters)
                except ClientError as error:
                    translated = adapt_admin_error(error)
                    if translated is error:
                        raise
                    raise translated from error

        async def call(**parameters: Any) -> Any:  # noqa: ANN401 -- SDK kwargs/result
            self._check_open()
            # Own just this operation, never the caller's application task. Its
            # cancellation may unwind an async context and rejoin close; cleanup
            # must not wait for that application's whole lifetime in return.
            task = self._loop.create_task(invoke(parameters))
            self._admin_tasks.add(task)
            try:
                return await task
            finally:
                self._admin_tasks.discard(task)

        return call

    def get_paginator(self, operation_name: str) -> Any:  # noqa: ANN401 -- SDK paginator
        from aiobotocore.paginate import AioPaginator

        return self._paginator(operation_name, AioPaginator)

    def get_waiter(self, waiter_name: str) -> Any:  # noqa: ANN401 -- SDK waiter
        from aiobotocore.waiter import AIOWaiter, NormalizedOperationMethod

        return self._waiter(waiter_name, AIOWaiter, NormalizedOperationMethod)

    async def _close_resources(self) -> None:
        try:
            try:
                native_close = self._native_client.close_async()
            finally:
                tasks = tuple(self._admin_tasks)
                for task in tasks:
                    task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
            await native_close
        finally:
            try:
                async with self._admin_lock:
                    if self._delegate is not None:
                        await close_async_delegate(self._delegate)
            finally:
                self._prepared.close()

    async def close(self) -> None:
        self._check_loop()
        if self._close_task is None:
            self._closing = True
            self._close_task = self._loop.create_task(self._close_resources())
        await _finish_cleanup(self._close_task)

    async def __aenter__(self) -> NativeClient:
        self._check_open()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


async def create_client(config: Config, *, auth: Auth | None = None) -> NativeClient:
    """Create the explicit native client on the currently running event loop."""
    prepared = prepare_config(config, auth)
    handle = None
    try:
        native = load_extension()
        try:
            handle = await native.create_client_async(prepared.native_config())
        except ValueError as error:
            raise ConfigurationError(str(error)) from error
        return NativeClient(native, handle, prepared)
    except BaseException:
        try:
            if handle is not None:
                await _finish_cleanup(asyncio.ensure_future(handle.close_async()))
        finally:
            prepared.close()
        raise


async def close_client(client: NativeClient) -> None:
    """Drain both components, retaining the creating-loop check."""
    await client.close()


@asynccontextmanager
async def client(
    seeds: Sequence[str] | Config | None = None,
    *,
    port: int = DEFAULT_PORT,
    scheme: Literal["http", "https"] = "http",
    auth: Auth | None = None,
) -> AsyncIterator[NativeClient]:
    instance = await create_client(context_config(seeds, port, scheme), auth=auth)
    try:
        yield instance
    finally:
        await instance.close()
