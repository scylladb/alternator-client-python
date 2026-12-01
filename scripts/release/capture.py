# Copyright ScyllaDB, Inc. SPDX-License-Identifier: Apache-2.0
"""Capture workflow commands with the same bounded redaction as signing tools."""

import os
import sys

import guard
import signing


if __name__ == "__main__":
    try:
        if len(sys.argv) < 3:
            raise signing.SigningError("Expected log stage and command")
        sys.exit(guard.execute(sys.argv[2:], dict(os.environ), dict(os.environ)))
    except (signing.SigningError, OSError, ValueError):
        sys.exit("Release log capture failed; values withheld.")
