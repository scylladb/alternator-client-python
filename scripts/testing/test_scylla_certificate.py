# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Exercise old local/cache fixture rotation and stable valid-leaf reuse."""

from __future__ import annotations

import subprocess
from pathlib import Path

from scripts.testing.scylla_certificate import ensure, valid


def test_rotates_ca_fixture_and_reuses_valid_leaf(tmp_path: Path) -> None:
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-keyout",
            str(tmp_path / "db.key"),
            "-out",
            str(tmp_path / "db.crt"),
            "-subj",
            "/CN=localhost",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
        ],
        check=True,
        capture_output=True,
        timeout=15,
    )
    old = (tmp_path / "db.crt").read_bytes()
    assert not valid(tmp_path)
    ensure(tmp_path)
    leaf = (tmp_path / "db.crt").read_bytes()
    assert leaf != old and valid(tmp_path)
    ensure(tmp_path)
    assert (tmp_path / "db.crt").read_bytes() == leaf
    # A cached certificate with the wrong private key must also rotate.
    (tmp_path / "db.key").write_text("not a private key")
    assert not valid(tmp_path)
    ensure(tmp_path)
    assert (tmp_path / "db.crt").read_bytes() != leaf and valid(tmp_path)
