# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Facade ownership and lazy administration without requiring a native wheel."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest

from alternator import Config
from alternator._experimental import rust
from alternator._experimental.rust import _facade
from alternator._experimental.rust import async_client as async_rust
from alternator._experimental.rust._config import prepare_config
from alternator.exceptions import ConfigurationError


class Handle:
    def __init__(self) -> None:
        self.closes = 0
        self.closed = threading.Event()

    def close(self) -> None:
        self.closes += 1
        self.closed.set()

    async def close_async(self) -> None:
        self.close()
        await asyncio.sleep(0)


class Extension(ModuleType):
    ValidationError = type("ValidationError", (Exception,), {})
    ServiceError = type("ServiceError", (Exception,), {})
    TransportError = type("TransportError", (Exception,), {})

    def __init__(self) -> None:
        super().__init__("facade_test_native")
        self.handles: list[Handle] = []
        self.configs: list[dict[str, object]] = []

    def create_client(self, config: dict[str, object]) -> Handle:
        self.configs.append(config)
        handle = Handle()
        self.handles.append(handle)
        return handle

    async def create_client_async(self, config: dict[str, object]) -> Handle:
        return self.create_client(config)


@pytest.fixture
def extension(monkeypatch: pytest.MonkeyPatch) -> Extension:
    module = Extension()
    monkeypatch.setattr(_facade, "load_extension", lambda: module)
    monkeypatch.setattr(async_rust, "load_extension", lambda: module)
    return module


def test_ordinary_imports_work_with_native_wheel_blocked() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import importlib.abc, sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, *args):
        if fullname.split('.')[0] in ('_alternator_rust', 'aiobotocore', 'aiohttp'):
            raise ModuleNotFoundError(name=fullname)
sys.meta_path.insert(0, Block())
import alternator
import alternator._experimental.rust as rust
import alternator._experimental.rust.async_client
assert '_alternator_rust' not in sys.modules
try:
    rust.create_client(alternator.Config(['127.0.0.1'], 8000))
except ImportError as error:
    assert 'alternator-client-rust-backend==' in str(error)
else:
    raise AssertionError('missing wheel did not fail')
""",
        ],
        check=True,
        timeout=15,
    )


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_unsupported_config_precedes_callbacks_and_extension_loading(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[str] = []

    def user_agent(_base: str) -> str:
        calls.append("callback")
        return "agent"

    config = Config(
        ["127.0.0.1"], 8000, parameter_validation=False, user_agent=user_agent
    )

    def load() -> ModuleType:
        calls.append("extension")
        raise AssertionError("unsupported config loaded native")

    monkeypatch.setattr(_facade, "load_extension", load)
    monkeypatch.setattr(async_rust, "load_extension", load)
    with pytest.raises(ConfigurationError):
        if asynchronous:
            await async_rust.create_client(config)
        else:
            rust.create_client(config)
    assert calls == []


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_factory_closes_frozen_config_after_native_constructor_failure(
    asynchronous: bool, extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    closed: list[object] = []
    prepare = prepare_config

    def prepare_tracking(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 -- fault-injection wrapper
        prepared = prepare(*args, **kwargs)
        monkeypatch.setattr(type(prepared), "close", lambda item: closed.append(item))
        return prepared

    def fail(_config: object) -> None:
        raise ValueError("native configuration rejected")

    async def fail_async(_config: object) -> None:
        fail(_config)

    monkeypatch.setattr(_facade, "prepare_config", prepare_tracking)
    monkeypatch.setattr(async_rust, "prepare_config", prepare_tracking)
    monkeypatch.setattr(extension, "create_client", fail)
    monkeypatch.setattr(extension, "create_client_async", fail_async)
    with pytest.raises(ConfigurationError, match="native configuration rejected"):
        if asynchronous:
            await async_rust.create_client(Config(["127.0.0.1"], 8000))
        else:
            rust.create_client(Config(["127.0.0.1"], 8000))
    assert len(closed) == 1


def test_sync_delegate_shares_frozen_callback_and_config(
    extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    callbacks: list[str] = []
    key_map = {"table": "pk"}

    def user_agent(_base: str) -> str:
        callbacks.append("called")
        return "frozen-agent"

    config = Config(["127.0.0.1"], 8000, user_agent=user_agent)
    config = replace(
        config, key_affinity=replace(config.key_affinity, table_pk_attributes=key_map)
    )
    snapshots: list[Config] = []
    delegate = SimpleNamespace(list_tables=lambda: {"TableNames": []})
    closes: list[object] = []

    def create(prepared: Any) -> object:  # noqa: ANN401 -- prepared snapshot inspection
        snapshots.append(prepared.delegate_config())
        return delegate

    monkeypatch.setattr(_facade, "create_sync_delegate", create)
    monkeypatch.setattr(_facade, "close_sync_delegate", closes.append)
    instance = rust.create_client(config)
    try:
        key_map["table"] = "mutated"
        assert callbacks == ["called"]
        assert snapshots == []
        assert instance.exceptions.ConditionalCheckFailedException
        assert instance.get_paginator("query")
        assert instance.get_waiter("table_exists")
        assert snapshots == []
        assert instance.list_tables() == {"TableNames": []}
        assert instance.list_tables() == {"TableNames": []}
        assert callbacks == ["called"]
        assert (
            extension.configs[0]["user_agent"]
            == snapshots[0].user_agent
            == "frozen-agent"
        )
        assert snapshots[0].key_affinity.table_pk_attributes == {"table": "pk"}
        assert len(snapshots) == 1
    finally:
        instance.close()
    instance.close()
    assert closes == [delegate]
    assert extension.handles[0].closes == 1


def test_sync_close_wins_lazy_creation_without_leaking_delegate(
    extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = threading.Event(), threading.Event()
    methods: list[str] = []
    delegate = SimpleNamespace(list_tables=lambda: methods.append("request"))
    closes: list[str] = []

    def create(_prepared: object) -> object:
        entered.set()
        assert release.wait(5)
        return delegate

    monkeypatch.setattr(_facade, "create_sync_delegate", create)
    monkeypatch.setattr(
        _facade, "close_sync_delegate", lambda _item: closes.append("delegate")
    )
    instance = rust.create_client(Config(["127.0.0.1"], 8000))
    with ThreadPoolExecutor(max_workers=4) as pool:
        request = pool.submit(instance.list_tables)
        try:
            assert entered.wait(3)
            closing = [pool.submit(instance.close) for _ in range(3)]
            assert extension.handles[0].closed.wait(3)
            assert instance.closed
        finally:
            release.set()
        with pytest.raises(RuntimeError, match="closed"):
            request.result(timeout=3)
        for future in closing:
            future.result(timeout=3)
    assert methods == []
    assert closes == ["delegate"]
    assert extension.handles[0].closes == 1


async def test_async_close_cancels_lazy_creation_before_frozen_cleanup(
    extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = asyncio.Event()
    order: list[str] = []

    async def create(_prepared: object) -> object:
        entered.set()
        try:
            return await asyncio.Future[object]()
        finally:
            order.append("construction cleaned")

    monkeypatch.setattr(async_rust, "create_async_delegate", create)
    instance = await async_rust.create_client(Config(["127.0.0.1"], 8000))
    monkeypatch.setattr(
        type(instance._prepared), "close", lambda _item: order.append("prepared closed")
    )
    request = asyncio.create_task(instance.list_tables())
    await asyncio.wait_for(entered.wait(), 3)
    await asyncio.wait_for(asyncio.gather(instance.close(), instance.close()), 3)
    with pytest.raises(asyncio.CancelledError):
        await request
    assert order == ["construction cleaned", "prepared closed"]
    assert extension.handles[0].closes == 1


async def test_cancelled_async_close_waiters_finish_delegate_cleanup(
    extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()
    order: list[str] = []
    delegate = SimpleNamespace(list_tables=lambda: None)

    async def create(_prepared: object) -> object:
        return delegate

    async def close(_delegate: object) -> None:
        order.append("delegate start")
        entered.set()
        await release.wait()
        order.append("delegate done")

    monkeypatch.setattr(async_rust, "create_async_delegate", create)
    monkeypatch.setattr(async_rust, "close_async_delegate", close)
    instance = await async_rust.create_client(Config(["127.0.0.1"], 8000))
    instance._delegate = delegate
    monkeypatch.setattr(
        type(instance._prepared), "close", lambda _item: order.append("prepared closed")
    )
    first = asyncio.create_task(instance.close())
    await asyncio.wait_for(entered.wait(), 3)
    first.cancel()
    await asyncio.sleep(0)
    first.cancel()
    second = asyncio.create_task(instance.close())
    assert not first.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(first, 3)
    await asyncio.wait_for(second, 3)
    assert order == ["delegate start", "delegate done", "prepared closed"]
    assert extension.handles[0].closes == 1


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_unsupported_data_never_creates_delegate(
    asynchronous: bool, extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(_prepared: object) -> None:
        raise AssertionError("unsupported operation used admin client")

    monkeypatch.setattr(_facade, "create_sync_delegate", fail)
    monkeypatch.setattr(async_rust, "create_async_delegate", fail)
    instance: Any = (
        await async_rust.create_client(Config(["127.0.0.1"], 8000))
        if asynchronous
        else rust.create_client(Config(["127.0.0.1"], 8000))
    )
    try:
        with pytest.raises(NotImplementedError):
            instance.execute_statement(Statement="SELECT * FROM table")
        with pytest.raises(AttributeError):
            _ = instance.meta
    finally:
        if asynchronous:
            await instance.close()
        else:
            instance.close()


def test_async_facade_rejects_other_loop_even_after_close(extension: Extension) -> None:
    async def create() -> async_rust.NativeClient:
        return await async_rust.create_client(Config(["127.0.0.1"], 8000))

    instance = asyncio.run(create())

    async def use() -> None:
        with pytest.raises(RuntimeError, match="different event loop"):
            await instance.close()
        with pytest.raises(RuntimeError, match="different event loop"):
            await instance.get_item(TableName="table", Key={"pk": {"S": "a"}})
        with pytest.raises(RuntimeError, match="different event loop"):
            instance.get_paginator("query")

    asyncio.run(use())
    # The raw native escape hatch remains available after creator-loop shutdown.
    instance._native_client.close()
    instance._prepared.close()


def test_context_alias_uses_public_defaults_and_rejects_conflicting_config(
    extension: Extension,
) -> None:
    with rust.client(["127.0.0.1"]) as instance:
        assert extension.configs[0]["port"] == 8000
    assert instance.closed
    with (
        pytest.raises(ConfigurationError, match="combine"),
        rust.client(Config(["127.0.0.1"], 8000), port=8123),
    ):
        raise AssertionError("accepted conflicting overrides")


async def test_async_callback_snapshot_and_admin_retry_after_failed_creation(
    extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    callbacks: list[str] = []
    attempts: list[Config] = []
    closes: list[object] = []

    def customize(_default: str) -> str:
        callbacks.append("callback")
        return "frozen-async-agent"

    async def list_tables() -> dict[str, object]:
        return {"TableNames": []}

    delegate = SimpleNamespace(list_tables=list_tables)

    async def create(prepared: Any) -> object:  # noqa: ANN401 -- inspect prepared snapshot
        attempts.append(prepared.delegate_config())
        if len(attempts) == 1:
            raise RuntimeError("first admin construction failed")
        return delegate

    async def close(item: object) -> None:
        closes.append(item)

    monkeypatch.setattr(async_rust, "create_async_delegate", create)
    monkeypatch.setattr(async_rust, "close_async_delegate", close)
    instance = await async_rust.create_client(
        Config(["127.0.0.1"], 8000, user_agent=customize)
    )
    try:
        with pytest.raises(RuntimeError, match="first admin"):
            await instance.list_tables()
        assert await instance.list_tables() == {"TableNames": []}
        assert await instance.list_tables() == {"TableNames": []}
        assert callbacks == ["callback"]
        assert len(attempts) == 2
        assert all(config.user_agent == "frozen-async-agent" for config in attempts)
        assert extension.configs[0]["user_agent"] == "frozen-async-agent"
    finally:
        await instance.close()
    assert closes == [delegate]


def test_sync_close_releases_delegate_and_prepared_config_after_native_failure(
    extension: Extension, monkeypatch: pytest.MonkeyPatch
) -> None:
    order: list[str] = []
    instance = rust.create_client(Config(["127.0.0.1"], 8000))
    instance._delegate = object()
    failure = RuntimeError("injected native close failure")

    def fail() -> None:
        order.append("native")
        raise failure

    monkeypatch.setattr(extension.handles[0], "close", fail)
    monkeypatch.setattr(
        _facade, "close_sync_delegate", lambda _delegate: order.append("delegate")
    )
    monkeypatch.setattr(
        type(instance._prepared), "close", lambda _prepared: order.append("prepared")
    )
    with pytest.raises(RuntimeError) as caught:
        instance.close()
    assert caught.value is failure
    with pytest.raises(RuntimeError) as repeated:
        instance.close()
    assert repeated.value is failure
    assert order == ["native", "delegate", "prepared"]
    assert instance.closed


def test_async_context_close_does_not_gather_application_task() -> None:
    """Bound the entire child because cyclic close joins suppress cancellation."""
    from pathlib import Path

    subprocess.run(
        [
            sys.executable,
            "-c",
            "import runpy,sys; runpy.run_path(sys.argv[1])['_async_context_close_regression']()",
            str(Path(__file__).resolve()),
        ],
        check=True,
        timeout=10,
    )


def _async_context_close_regression() -> None:
    async def run() -> None:
        entered = asyncio.Event()
        order: list[str] = []
        handle = Handle()
        prepared = prepare_config(Config(["127.0.0.1"], 8000))
        instance = async_rust.NativeClient(
            Extension(), cast(_facade.NativeHandle, handle), prepared
        )

        async def list_tables() -> None:
            entered.set()
            await asyncio.Future[None]()

        delegate = SimpleNamespace(list_tables=list_tables)

        async def create(_prepared: object) -> object:
            return delegate

        async def close(_delegate: object) -> None:
            order.append("delegate")

        original_close = type(prepared).close

        def close_prepared(item: Any) -> None:  # noqa: ANN401 -- subprocess-only cleanup tracker
            order.append("prepared")
            original_close(item)

        patch = pytest.MonkeyPatch()
        patch.setattr(async_rust, "create_async_delegate", create)
        patch.setattr(async_rust, "close_async_delegate", close)
        patch.setattr(type(prepared), "close", close_prepared)

        async def use() -> None:
            async with instance:
                await instance.list_tables()

        worker = asyncio.create_task(use())
        await asyncio.wait_for(entered.wait(), 2)
        await asyncio.wait_for(instance.close(), 2)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(worker, 2)
        assert order == ["delegate", "prepared"]
        assert handle.closes == 1
        assert instance._admin_tasks == set()

    asyncio.run(run())


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "system_roots", [False, True], ids=["custom-only", "system-custom"]
)
async def test_lazy_delegate_uses_frozen_trust_bundle(
    asynchronous: bool,
    system_roots: bool,
    extension: Extension,
    tmp_path: Any,  # noqa: ANN401 -- pytest path fixture
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import ssl
    from pathlib import Path

    from alternator import TLS

    ca = tmp_path / "custom.pem"
    original = b"custom-certificate\n"
    ca.write_bytes(original)
    callbacks: list[str] = []
    bundles: list[Path] = []
    system = SimpleNamespace(get_ca_certs=lambda **_kwargs: [b"system-der"])
    monkeypatch.setattr(ssl, "create_default_context", lambda: system)
    monkeypatch.setattr(ssl, "DER_cert_to_PEM_cert", lambda _der: "system-root\n")

    def customize(_base: str) -> str:
        callbacks.append("callback")
        return "frozen-agent"

    def inspect_options(options: dict[str, Any]) -> None:
        bundle = Path(options["verify"])
        bundles.append(bundle)
        expected = (b"system-root\n" if system_roots else b"") + original
        assert bundle.read_bytes() == expected
        assert bundle.stat().st_mode & 0o777 == 0o600

    # Patch the real legacy factories, so the private delegate forwarding itself
    # is covered without giving legacy Python Config new TLS behavior.
    def create_sync(config: Config, **options: Any) -> object:  # noqa: ANN401 -- SDK factory options
        inspect_options(options)
        assert config.user_agent == "frozen-agent"
        return SimpleNamespace(list_tables=lambda: {"TableNames": []})

    async def create_async(config: Config, **options: Any) -> object:  # noqa: ANN401 -- SDK factory options
        inspect_options(options)
        assert config.user_agent == "frozen-agent"

        async def list_tables() -> dict[str, object]:
            return {"TableNames": []}

        return SimpleNamespace(list_tables=list_tables)

    import importlib

    monkeypatch.setattr(
        importlib.import_module("alternator.client"), "create_client", create_sync
    )
    monkeypatch.setattr(
        importlib.import_module("alternator.async_client"),
        "create_async_client",
        create_async,
    )
    monkeypatch.setattr(_facade, "close_sync_delegate", lambda _delegate: None)

    async def close_async(_delegate: object) -> None:
        pass

    monkeypatch.setattr(async_rust, "close_async_delegate", close_async)
    config = Config(
        ["127.0.0.1"],
        8000,
        scheme="https",
        user_agent=customize,
        tls=TLS(custom_ca_cert_paths=(ca,), trust_system_ca_certs=system_roots),
    )
    instance: Any = (
        await async_rust.create_client(config)
        if asynchronous
        else rust.create_client(config)
    )
    bundle = Path(instance._prepared.delegate_options()["verify"])
    ca.write_bytes(b"changed-after-construction")
    try:
        assert instance._delegate is None
        for _ in range(2):
            response = (
                await instance.list_tables() if asynchronous else instance.list_tables()
            )
            assert response == {"TableNames": []}
        assert callbacks == ["callback"]
        assert bundles == [bundle]
        assert extension.configs[0]["ca_pem"] == [original]
    finally:
        if asynchronous:
            await instance.close()
        else:
            instance.close()
    assert not bundle.exists()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_failed_native_creation_removes_actual_frozen_tls_bundle(
    asynchronous: bool,
    extension: Extension,
    tmp_path: Any,  # noqa: ANN401 -- pytest path fixture
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pathlib import Path

    from alternator import TLS

    ca = tmp_path / "custom.pem"
    ca.write_bytes(b"frozen-certificate")
    bundles: list[Path] = []
    callbacks: list[str] = []

    def tracking(config: Config, auth: Any = None) -> Any:  # noqa: ANN401 -- snapshot tracker
        prepared = prepare_config(config, auth)
        bundles.append(Path(prepared.delegate_options()["verify"]))
        assert bundles[-1].exists()
        return prepared

    def customize(_base: str) -> str:
        callbacks.append("callback")
        return "agent"

    def fail(_config: object) -> None:
        raise ValueError("injected TLS constructor failure")

    async def fail_async(_config: object) -> None:
        fail(_config)

    monkeypatch.setattr(_facade, "prepare_config", tracking)
    monkeypatch.setattr(async_rust, "prepare_config", tracking)
    monkeypatch.setattr(extension, "create_client", fail)
    monkeypatch.setattr(extension, "create_client_async", fail_async)
    config = Config(
        ["127.0.0.1"],
        8000,
        scheme="https",
        tls=TLS.with_custom_ca(ca),
        user_agent=customize,
    )
    with pytest.raises(ConfigurationError, match="injected TLS"):
        if asynchronous:
            await async_rust.create_client(config)
        else:
            rust.create_client(config)
    assert callbacks == ["callback"]
    assert len(bundles) == 1 and not bundles[0].exists()
