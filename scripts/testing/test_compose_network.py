# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check the real rendered startup configuration before allocating containers."""

from __future__ import annotations

import ipaddress
import json
import subprocess
from pathlib import Path


def test_all_cluster_services_have_distinct_reserved_addresses() -> None:
    root = Path(__file__).resolve().parents[2]
    configuration = json.loads(
        subprocess.check_output(
            ["docker", "compose", "config", "--format", "json"],
            cwd=root,
            text=True,
            timeout=30,
        )
    )
    network = "alb_python_network"
    subnet = ipaddress.ip_network(
        configuration["networks"][network]["ipam"]["config"][0]["subnet"]
    )
    addresses = {}
    for name, service in configuration["services"].items():
        if network not in service["networks"]:
            continue
        endpoint = service["networks"][network] or {}
        # Dynamic allocation can claim an unstarted Scylla endpoint's address.
        assert "ipv4_address" in endpoint, f"{name} must reserve its cluster address"
        address = ipaddress.ip_address(endpoint["ipv4_address"])
        assert address in subnet
        assert address not in (subnet.network_address, subnet.broadcast_address)
        assert address not in addresses, (
            f"{name} shares {address} with {addresses.get(address)}"
        )
        addresses[address] = name
    assert set(addresses.values()) == {
        "scylla-node1",
        "scylla-node2",
        "scylla-node3",
        "dynamodb-local",
    }


if __name__ == "__main__":
    test_all_cluster_services_have_distinct_reserved_addresses()
