# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Explicit factory selection for existing synchronous integration cases."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

import pytest

from alternator import Config


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--integration-sync-backend",
        action="append",
        choices=("python", "rust"),
        default=[],
        help="Factories for existing sync integration cases; default: Python only",
    )


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    if "client_factory" in metafunc.fixturenames:
        names = metafunc.config.getoption("integration_sync_backend") or ["python"]
        metafunc.parametrize("factory_name", names, ids=names)


@pytest.fixture
def client_factory(
    factory_name: str,
) -> Callable[[Config], AbstractContextManager[Any]]:
    """A selected absent Rust wheel fails instead of skipping or falling back."""
    module = importlib.import_module(
        "alternator._experimental.rust" if factory_name == "rust" else "alternator"
    )
    return module.client
