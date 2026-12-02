# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Warmed Python/native measurements. Run from an installed-wheel environment.

No speed threshold is applied. Each backend/mode/size/concurrency group runs in a
fresh process, with client setup and data preparation outside measured intervals.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import hashlib
import importlib
import importlib.metadata
import json
import os
import platform
import resource
import subprocess
import sys
import time
import uuid
from functools import lru_cache
from pathlib import Path
from typing import Any

# ruff: noqa: ANN401, B023 -- dynamic SDK values; loop closures complete before advancing

OPERATIONS = (
    "get_item",
    "put_item",
    "query",
    "scan",
    "batch_get_item",
    "batch_write_item",
)
KEY_COUNT = 256
SIZES = (1, 16, 256)
CONCURRENCIES = (1, 16, 64)


@lru_cache(maxsize=3)
def payload(size: int) -> bytes:
    return b"x" * (size * 1024)


def item(size: int, index: int = 0) -> dict[str, Any]:
    """The binary value is exactly size KiB, excluding key/attribute overhead."""
    return {"pk": {"S": f"key{index}"}, "value": {"B": payload(size)}}


def request(operation: str, table: str, size: int, index: int = 0) -> dict[str, Any]:
    index %= KEY_COUNT
    key = {"pk": {"S": f"key{index}"}}
    if operation == "get_item":
        return {"TableName": table, "Key": key, "ConsistentRead": True}
    if operation == "put_item":
        return {"TableName": table, "Item": item(size, index)}
    if operation == "query":
        return {
            "TableName": table,
            "KeyConditionExpression": "pk = :pk",
            "ExpressionAttributeValues": {":pk": {"S": f"key{index}"}},
            "ConsistentRead": True,
            "Limit": 1,
        }
    if operation == "scan":
        return {"TableName": table, "ConsistentRead": True, "Limit": 1}
    if operation == "batch_get_item":
        return {
            "RequestItems": {
                table: {
                    "Keys": [
                        {"pk": {"S": f"key{(index * 2 + i) % KEY_COUNT}"}}
                        for i in range(2)
                    ],
                    "ConsistentRead": True,
                }
            }
        }
    if operation == "batch_write_item":
        return {
            "RequestItems": {
                table: [
                    {"PutRequest": {"Item": item(size, (index * 2 + i) % KEY_COUNT)}}
                    for i in range(2)
                ]
            }
        }
    raise ValueError(operation)


def validate_response(
    operation: str, response: dict[str, Any], size: int, table: str
) -> None:
    if response["ResponseMetadata"]["HTTPStatusCode"] != 200:
        raise ValueError("Non-success response")
    if response.get("UnprocessedItems") or response.get("UnprocessedKeys"):
        raise ValueError(
            "Unprocessed batch work; refusing a misleading throughput sample"
        )
    if operation == "get_item":
        values = [response["Item"]]
    elif operation in ("query", "scan"):
        values = response["Items"]
        if len(values) != 1:
            raise ValueError("Expected one result per query/scan page")
    elif operation == "batch_get_item":
        values = response["Responses"][table]
        if len(values) != 2:
            raise ValueError("Incomplete batch response")
    else:
        values = []
    if any(value["value"]["B"] != payload(size) for value in values):
        raise ValueError("Payload mismatch")


def percentile(samples: list[float], fraction: float) -> float:
    """Linearly interpolated sample percentile, seconds to milliseconds."""
    values = sorted(samples)
    position = (len(values) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    return 1000 * (values[lower] + (values[upper] - values[lower]) * (position - lower))


def memory() -> dict[str, int]:
    # This runner is intentionally Linux-only; do not mix ru_maxrss units across OSes.
    rss = next(
        line.split()[1]
        for line in Path("/proc/self/status").read_text().splitlines()
        if line.startswith("VmRSS:")
    )
    return {
        "rss_bytes": int(rss) * 1024,
        "process_lifetime_peak_rss_bytes": resource.getrusage(
            resource.RUSAGE_SELF
        ).ru_maxrss
        * 1024,
    }


def config(args: argparse.Namespace) -> Any:
    from alternator import Config, NodeListPollingConfig, RetryConfig, TimeoutConfig

    return Config(
        seed_hosts=args.host.split(","),
        port=args.port,
        retries=RetryConfig(max_attempts=1),
        timeouts=TimeoutConfig(connect_seconds=5, read_seconds=30),
        node_list_polling=NodeListPollingConfig(
            active_interval_ms=60000, idle_interval_ms=60000
        ),
    )


def auth() -> Any:
    from alternator import Auth

    return Auth.disabled()


def measure(
    samples: list[float], elapsed: float, cpu: float, before: dict[str, int]
) -> dict[str, Any]:
    return {
        "requests": len(samples),
        "wall_seconds": elapsed,
        "throughput_requests_per_second": len(samples) / elapsed,
        "latency_ms": {
            "p50": percentile(samples, 0.50),
            "p95": percentile(samples, 0.95),
            "p99": percentile(samples, 0.99),
        },
        "process_cpu_seconds": cpu,
        "process_cpu_percent": 100 * cpu / elapsed,
        "memory_before": before,
        "memory_after": memory(),
    }


def sync_group(args: argparse.Namespace) -> list[dict[str, Any]]:
    if args.backend == "rust":
        from alternator._experimental.rust import close_client, create_client
    else:
        from alternator import close_client, create_client
    client = create_client(config(args), auth=auth())
    rows = []
    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=args.concurrency
        ) as pool:
            for operation in OPERATIONS:
                method = getattr(client, operation)

                def invoke(index: int) -> float:
                    kwargs = request(operation, args.table, args.size, index)
                    start = time.perf_counter()
                    response = method(**kwargs)
                    end = time.perf_counter()
                    validate_response(operation, response, args.size, args.table)
                    return end - start

                list(pool.map(invoke, range(max(args.warmup, args.concurrency))))
                before = memory()
                cpu = time.process_time()
                start = time.perf_counter()
                samples = list(pool.map(invoke, range(args.requests)))
                elapsed = time.perf_counter() - start
                rows.append(
                    {
                        "operation": operation,
                        **measure(samples, elapsed, time.process_time() - cpu, before),
                    }
                )
    finally:
        close_client(client)
    return rows


async def async_group(args: argparse.Namespace) -> list[dict[str, Any]]:
    if args.backend == "rust":
        from alternator._experimental.rust.async_client import (
            close_client,
            create_client,
        )
    else:
        from alternator.async_client import (
            close_async_client as close_client,
        )
        from alternator.async_client import (
            create_async_client as create_client,
        )
    client = await create_client(config(args), auth=auth())
    rows = []
    try:
        for operation in OPERATIONS:
            method = getattr(client, operation)

            async def run(count: int) -> list[float]:
                semaphore = asyncio.Semaphore(args.concurrency)

                async def invoke(index: int) -> float:
                    async with semaphore:
                        kwargs = request(operation, args.table, args.size, index)
                        start = time.perf_counter()
                        response = await method(**kwargs)
                        end = time.perf_counter()
                        validate_response(operation, response, args.size, args.table)
                        return end - start

                return await asyncio.gather(*(invoke(index) for index in range(count)))

            await run(max(args.warmup, args.concurrency))
            before = memory()
            cpu = time.process_time()
            start = time.perf_counter()
            samples = await run(args.requests)
            elapsed = time.perf_counter() - start
            rows.append(
                {
                    "operation": operation,
                    **measure(samples, elapsed, time.process_time() - cpu, before),
                }
            )
    finally:
        await close_client(client)
    return rows


def conversions(args: argparse.Namespace) -> list[dict[str, Any]]:
    import _alternator_rust
    from botocore.serialize import create_serializer
    from botocore.session import get_session
    from botocore.validate import validate_parameters

    model = get_session().get_service_model("dynamodb")
    operation = model.operation_model("PutItem")
    serializer = create_serializer(model.metadata["protocol"], include_validation=False)
    rows = []
    for size in SIZES:
        value = request("put_item", "benchmark", size)
        functions = {
            "native_input_and_output_conversion": lambda: (
                _alternator_rust._benchmark_conversion("PutItem", value)
            ),
            "python_parameter_validation": lambda: validate_parameters(
                value, operation.input_shape
            ),
            "python_request_serialization": lambda: serializer.serialize_to_request(
                value, operation
            ),
        }
        for phase, function in functions.items():
            for _ in range(args.warmup):
                function()
            before = memory()
            samples = []
            cpu = time.process_time()
            start = time.perf_counter()
            for _ in range(args.conversion_requests):
                tick = time.perf_counter()
                function()
                samples.append(time.perf_counter() - tick)
            elapsed = time.perf_counter() - start
            rows.append(
                {
                    "phase": phase,
                    "payload_kib": size,
                    **measure(samples, elapsed, time.process_time() - cpu, before),
                }
            )
    return rows


def environment() -> dict[str, Any]:
    import _alternator_rust

    import alternator

    distributions = (
        "alternator-client",
        "alternator-client-rust-backend",
        "boto3",
        "botocore",
        "aiobotocore",
        "aiohttp",
    )
    native = (
        importlib.import_module("_alternator_rust._alternator_rust")
        if hasattr(_alternator_rust, "__path__")
        else _alternator_rust
    )
    extension = Path(native.__file__)
    return {
        "python": sys.version,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "server_version": os.environ.get("SCYLLA_VERSION", "not recorded"),
        "load_average": os.getloadavg(),
        "versions": {name: importlib.metadata.version(name) for name in distributions},
        "base_import": alternator.__file__,
        "native_import": str(extension),
        "native_extension_sha256": hashlib.sha256(extension.read_bytes()).hexdigest(),
        "cpuinfo": Path("/proc/cpuinfo").read_text(),
        "cgroup_cpu_max": Path("/sys/fs/cgroup/cpu.max").read_text()
        if Path("/sys/fs/cgroup/cpu.max").exists()
        else None,
    }


def run(args: argparse.Namespace) -> None:
    from alternator import close_client, create_client

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    result: dict[str, Any] = {
        "schema": 1,
        "source_commit": args.commit,
        "run_id": args.run_id,
        "environment": environment(),
        "configuration": {
            "hosts": args.host.split(","),
            "port": args.port,
            "scheme": "http",
            "auth": "disabled",
            "region": "us-east-1",
            "max_attempts": 1,
            "compression": "defaults-off",
            "header_optimization": False,
            "affinity": "NONE",
            "polling_ms": 60000,
            "connect_timeout_seconds": 5,
            "read_timeout_seconds": 30,
            "requests_per_cell": args.requests,
            "warmup_minimum": args.warmup,
            "batch_items_per_request": 2,
            "dataset_keys": KEY_COUNT,
            "key_distribution": "request index modulo 256; batches use (2*index, 2*index+1) modulo 256",
            "query_scan_limit": 1,
        },
        "notes": [
            "Payload size is binary value bytes, excluding key and attribute overhead.",
            "Latency measures each SDK call, excluding queue wait and response assertions; throughput/CPU include response assertions and scheduling.",
            "Process CPU includes all Python/native threads; RSS is current resident memory, peak RSS is cumulative over the six-operation worker process.",
            "Conversion phases have different boundaries: native owned Input roundtrip; Python validation and request serialization separately. No conversion speed ratio is inferred.",
            "One run on a shared CI/host is descriptive, not a performance regression threshold. Repeat on quiet dedicated hardware for conclusions.",
        ],
        "conversion": conversions(args),
        "end_to_end": [],
    }
    (output / "results.json").write_text(json.dumps(result, indent=2) + "\n")
    tables = []
    admin = create_client(config(args), auth=auth())
    try:
        for size in SIZES:
            table = f"native_bench_{uuid.uuid4().hex}_{size}"
            admin.create_table(
                TableName=table,
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
            tables.append(table)
            admin.get_waiter("table_exists").wait(
                TableName=table, WaiterConfig={"Delay": 1, "MaxAttempts": 60}
            )
            for index in range(KEY_COUNT):
                admin.put_item(TableName=table, Item=item(size, index))
            for concurrency in CONCURRENCIES:
                # Alternate backend order, avoiding one backend always running first.
                backends = (
                    ("python", "rust")
                    if (size + concurrency) % 2 == 0
                    else ("rust", "python")
                )
                for mode in ("sync", "async"):
                    for backend in backends:
                        command = [
                            sys.executable,
                            "-I",
                            str(Path(__file__).resolve()),
                            "worker",
                            "--host",
                            args.host,
                            "--port",
                            str(args.port),
                            "--table",
                            table,
                            "--size",
                            str(size),
                            "--concurrency",
                            str(concurrency),
                            "--backend",
                            backend,
                            "--mode",
                            mode,
                            "--requests",
                            str(args.requests),
                            "--warmup",
                            str(args.warmup),
                        ]
                        worker = subprocess.run(
                            command,
                            check=False,
                            capture_output=True,
                            text=True,
                            timeout=600,
                        )
                        log_name = f"worker-{backend}-{mode}-{size}-{concurrency}.log"
                        (output / log_name).write_text(worker.stdout + worker.stderr)
                        worker.check_returncode()
                        rows = json.loads(worker.stdout)
                        result["end_to_end"].extend(
                            {
                                "backend": backend,
                                "mode": mode,
                                "payload_kib": size,
                                "concurrency": concurrency,
                                **row,
                            }
                            for row in rows
                        )
                        (output / "results.json").write_text(
                            json.dumps(result, indent=2) + "\n"
                        )
                        print(
                            f"Completed {backend}/{mode}/{size}KiB/c={concurrency}",
                            flush=True,
                        )
    finally:
        try:
            for table in tables:
                admin.delete_table(TableName=table)
        finally:
            close_client(admin)
    validate_grid(result)
    result["complete"] = True
    (output / "results.json").write_text(json.dumps(result, indent=2) + "\n")
    lines = [
        "# Python / Rust benchmark measurements",
        "",
        "One warmed run; ratios describe this environment and are not thresholds.",
        "",
        "| Mode | KiB | Concurrency | Operation | Python req/s | Rust req/s | Rust / Python |",
        "| --- | ---: | ---: | --- | ---: | ---: | ---: |",
    ]
    indexed = {
        (r["backend"], r["mode"], r["payload_kib"], r["concurrency"], r["operation"]): r
        for r in result["end_to_end"]
    }
    for mode in ("sync", "async"):
        for size in SIZES:
            for concurrency in CONCURRENCIES:
                for operation in OPERATIONS:
                    python = indexed[("python", mode, size, concurrency, operation)][
                        "throughput_requests_per_second"
                    ]
                    rust = indexed[("rust", mode, size, concurrency, operation)][
                        "throughput_requests_per_second"
                    ]
                    lines.append(
                        f"| {mode} | {size} | {concurrency} | {operation} | {python:.2f} | {rust:.2f} | {rust / python:.3f} |"
                    )
    (output / "summary.md").write_text("\n".join(lines) + "\n")


def validate_grid(result: dict[str, Any]) -> None:
    expected = {
        (backend, mode, size, concurrency, operation)
        for backend in ("python", "rust")
        for mode in ("sync", "async")
        for size in SIZES
        for concurrency in CONCURRENCIES
        for operation in OPERATIONS
    }
    rows = result["end_to_end"]
    actual = {
        (r["backend"], r["mode"], r["payload_kib"], r["concurrency"], r["operation"])
        for r in rows
    }
    if actual != expected or len(rows) != len(expected):
        raise ValueError("Incomplete or duplicate benchmark grid")
    if any(r["requests"] != result["configuration"]["requests_per_cell"] for r in rows):
        raise ValueError("Different request counts across comparisons")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run", "worker"))
    parser.add_argument("--host", default=os.environ.get("SCYLLA_HOST", "localhost"))
    parser.add_argument(
        "--port", type=int, default=int(os.environ.get("SCYLLA_PORT", "9998"))
    )
    parser.add_argument("--requests", type=int, default=128)
    parser.add_argument("--warmup", type=int, default=16)
    parser.add_argument("--conversion-requests", type=int, default=1000)
    parser.add_argument("--output", type=Path, default=Path("native-benchmark"))
    parser.add_argument("--commit", default="local")
    parser.add_argument("--run-id", default="local")
    parser.add_argument("--table")
    parser.add_argument("--size", type=int, choices=SIZES)
    parser.add_argument("--concurrency", type=int, choices=CONCURRENCIES)
    parser.add_argument("--backend", choices=("python", "rust"))
    parser.add_argument("--mode", choices=("sync", "async"))
    args = parser.parse_args()
    if args.requests < 128 or args.warmup < 1 or args.conversion_requests < 128:
        parser.error("Use at least 128 measured requests and a positive warmup")
    if sys.platform != "linux":
        parser.error("The process memory measurements require Linux /proc")
    if args.command == "worker":
        if any(
            getattr(args, name) is None
            for name in ("table", "size", "concurrency", "backend", "mode")
        ):
            parser.error("worker requires table, size, concurrency, backend and mode")
        print(
            json.dumps(
                sync_group(args)
                if args.mode == "sync"
                else asyncio.run(async_group(args))
            )
        )
    else:
        run(args)


if __name__ == "__main__":
    main()
