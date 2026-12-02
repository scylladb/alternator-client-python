# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Ensure the ignored local Scylla TLS fixture is a valid server leaf pair."""

from __future__ import annotations

import argparse
import subprocess
from pathlib import Path

SAN = "IP:172.43.0.2,IP:172.43.0.3,IP:172.43.0.4,DNS:localhost"


def openssl(*args: str) -> bytes:
    """Run OpenSSL without hiding failed generation or validation commands."""
    return subprocess.check_output(["openssl", *args], stderr=subprocess.DEVNULL)


def valid(directory: Path) -> bool:
    """Reject stale CA-as-server fixtures, expiry, wrong names and mismatched keys."""
    cert, key = directory / "db.crt", directory / "db.key"
    try:
        text = openssl("x509", "-in", str(cert), "-noout", "-text").decode()
        openssl("x509", "-in", str(cert), "-noout", "-checkend", "86400")
        public = openssl("x509", "-in", str(cert), "-noout", "-pubkey")
        key_public = openssl("pkey", "-in", str(key), "-pubout")
    except (OSError, subprocess.CalledProcessError):
        return False
    return (
        "CA:FALSE" in text
        and "TLS Web Server Authentication" in text
        and all(
            value in text
            for value in ("172.43.0.2", "172.43.0.3", "172.43.0.4", "DNS:localhost")
        )
        and public == key_public
    )


def ensure(directory: Path) -> None:
    """Regenerate obsolete local/cache fixtures and preserve already valid pairs."""
    directory.mkdir(parents=True, exist_ok=True)
    if not valid(directory):
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:4096",
                "-keyout",
                str(directory / "db.key"),
                "-out",
                str(directory / "db.crt"),
                "-days",
                "365",
                "-nodes",
                "-subj",
                "/CN=localhost",
                "-addext",
                f"subjectAltName={SAN}",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-addext",
                "keyUsage=critical,digitalSignature,keyEncipherment",
                "-addext",
                "extendedKeyUsage=serverAuth",
            ],
            check=True,
        )
        if not valid(directory):
            raise RuntimeError("generated Scylla TLS fixture failed leaf validation")
    # Scylla's container user must read the bind-mounted test key.
    for name in ("db.crt", "db.key"):
        (directory / name).chmod(0o644)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    ensure(parser.parse_args().directory)
