# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Guard benchmark validity, including partial batches and matched comparisons."""

from __future__ import annotations

import unittest

from benchmark import (
    CONCURRENCIES,
    OPERATIONS,
    SIZES,
    item,
    percentile,
    request,
    validate_grid,
    validate_response,
)


class BenchmarkValidityTests(unittest.TestCase):
    def test_payload_and_batch_limits(self) -> None:
        for size in SIZES:
            self.assertEqual(len(item(size)["value"]["B"]), size * 1024)
            batch = request("batch_write_item", "table", size)["RequestItems"]["table"]
            self.assertEqual(len(batch), 2)
            self.assertLess(
                sum(len(value["PutRequest"]["Item"]["value"]["B"]) for value in batch),
                16 * 1024 * 1024,
            )

    def test_concurrent_requests_use_distinct_partition_keys(self) -> None:
        singles = [
            request("put_item", "table", 1, index)["Item"]["pk"]["S"]
            for index in range(64)
        ]
        self.assertEqual(len(set(singles)), 64)
        batches = [
            entry["PutRequest"]["Item"]["pk"]["S"]
            for index in range(64)
            for entry in request("batch_write_item", "table", 1, index)["RequestItems"][
                "table"
            ]
        ]
        self.assertEqual(len(set(batches)), 128)

    def test_reject_partial_or_incorrect_results(self) -> None:
        metadata = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        for operation, field in (
            ("batch_get_item", "UnprocessedKeys"),
            ("batch_write_item", "UnprocessedItems"),
        ):
            with self.assertRaisesRegex(ValueError, "Unprocessed"):
                validate_response(
                    operation, {**metadata, field: {"table": [1]}}, 1, "table"
                )
        with self.assertRaisesRegex(ValueError, "Payload"):
            validate_response("get_item", {**metadata, "Item": item(16)}, 1, "table")

    def test_percentile_interpolation(self) -> None:
        self.assertAlmostEqual(percentile([0.004, 0.001, 0.002, 0.003], 0.50), 2.5)
        self.assertAlmostEqual(percentile([0.001, 0.002], 0.99), 1.99)

    def test_grid_requires_unique_complete_matched_samples(self) -> None:
        rows = [
            {
                "backend": backend,
                "mode": mode,
                "payload_kib": size,
                "concurrency": concurrency,
                "operation": operation,
                "requests": 128,
            }
            for backend in ("python", "rust")
            for mode in ("sync", "async")
            for size in SIZES
            for concurrency in CONCURRENCIES
            for operation in OPERATIONS
        ]
        report = {"end_to_end": rows, "configuration": {"requests_per_cell": 128}}
        validate_grid(report)
        rows[-1]["requests"] = 64
        with self.assertRaisesRegex(ValueError, "request counts"):
            validate_grid(report)
        rows[-1]["requests"] = 128
        rows[-1] = rows[0]
        with self.assertRaisesRegex(ValueError, "grid"):
            validate_grid(report)


if __name__ == "__main__":
    unittest.main()
