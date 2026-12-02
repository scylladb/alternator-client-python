# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Explicit experimental native clients; ordinary imports never load Rust."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Literal

from alternator._experimental.rust._facade import (
    DEFAULT_PORT,
    NativeClient,
    context_config,
    create_client,
)
from alternator.config import Auth, Config

__all__ = ["client", "close_client", "create_client"]


def close_client(client: NativeClient) -> None:
    """Idempotently close native work, any Python delegate and frozen files."""
    client.close()


@contextmanager
def client(
    seeds: Sequence[str] | Config | None = None,
    *,
    port: int = DEFAULT_PORT,
    scheme: Literal["http", "https"] = "http",
    auth: Auth | None = None,
) -> Iterator[NativeClient]:
    instance = create_client(context_config(seeds, port, scheme), auth=auth)
    try:
        yield instance
    finally:
        instance.close()
