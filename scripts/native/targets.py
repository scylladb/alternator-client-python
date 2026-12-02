#!/usr/bin/env python3
# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Retain running real-service image identity and reported version for CI."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

SCYLLA = "scylladb/scylla:2026.2.0@sha256:c69e29868793b1c3fdf1402c23df97df616702938fc60048ea20790e4a183145"
DYNAMODB = "amazon/dynamodb-local:3.3.2@sha256:6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86"


def target(container: str, expected: str, command: list[str]) -> dict[str, str]:
    info = json.loads(
        subprocess.check_output(["docker", "inspect", container], text=True)
    )[0]
    images = json.loads(
        subprocess.check_output(
            ["docker", "image", "inspect", info["Image"]], text=True
        )
    )[0]
    digest = expected.split("@", 1)[1]
    if not info["State"]["Running"] or not any(
        value.endswith("@" + digest) for value in images["RepoDigests"]
    ):
        raise ValueError("Integration target does not use the expected pinned image")
    version = subprocess.check_output(
        ["docker", "exec", container, *command], text=True
    ).strip()
    return {"image": expected, "image_id": info["Image"], "version": version}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scylla", default="scylla-node1")
    parser.add_argument("--dynamodb")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    dynamodb = (
        args.dynamodb
        or subprocess.check_output(
            ["docker", "compose", "ps", "-q", "dynamodb-local"], text=True
        ).strip()
    )
    result = {
        "scylla": target(args.scylla, SCYLLA, ["scylla", "--version"]),
        "dynamodb_local": target(
            dynamodb, DYNAMODB, ["java", "-jar", "DynamoDBLocal.jar", "-version"]
        ),
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
