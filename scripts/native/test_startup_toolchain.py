# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Regression for caller-CWD selecting a different rustup compiler."""

from __future__ import annotations

import argparse
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    "startup_context",
    Path(__file__).resolve().parents[2] / "native/tests/startup_context.py",
)
startup = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(startup)


class ToolchainTests(unittest.TestCase):
    def test_root_and_native_callers_query_pin_from_native_directory(self) -> None:
        native = Path(__file__).resolve().parents[2] / "native"
        for caller in (native.parent, native):
            with self.subTest(caller=caller), tempfile.TemporaryDirectory() as output:
                previous = Path.cwd()
                try:
                    os.chdir(caller)
                    # Stop before any source/build work. A wrong cwd previously
                    # asked rustup for the host default1.98.1 from repo root.
                    with (
                        patch.object(
                            startup.subprocess,
                            "check_output",
                            return_value="rustc 1.98.1 (wrong)\nrelease: 1.98.1\n",
                        ) as compiler,
                        self.assertRaisesRegex(ValueError, "actual Rust compiler"),
                    ):
                        startup.build(
                            argparse.Namespace(native=native, output=Path(output))
                        )
                    self.assertEqual(compiler.call_args.kwargs["cwd"], native)
                    self.assertFalse(list(Path(output).iterdir()))
                finally:
                    os.chdir(previous)

    def test_cargo_compiler_override_cannot_bypass_actual_pin_guard(self) -> None:
        native = Path(__file__).resolve().parents[2] / "native"
        for variable in (
            "RUSTC",
            "RUSTC_WRAPPER",
            "RUSTC_WORKSPACE_WRAPPER",
            "CARGO_BUILD_RUSTC",
            "CARGO_BUILD_RUSTC_WRAPPER",
            "CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER",
        ):
            with (
                tempfile.TemporaryDirectory() as output,
                patch.dict(os.environ, {variable: "/wrong/rustc"}),
                self.assertRaisesRegex(ValueError, "compiler overrides"),
            ):
                startup.build(argparse.Namespace(native=native, output=Path(output)))

    def test_actual_output_and_pin_must_agree(self) -> None:
        native = Path(__file__).resolve().parents[2] / "native"
        startup.pinned_compiler(native, "rustc 1.94.1 (pin)\nrelease: 1.94.1\n")
        for compiler in (
            "rustc 1.98.1 (wrong)\nrelease: 1.98.1\n",
            "rustc 1.94.1 (contradiction)\nrelease: 1.98.1\n",
            "",
        ):
            with (
                self.subTest(compiler=compiler),
                self.assertRaisesRegex(ValueError, "actual Rust compiler"),
            ):
                startup.pinned_compiler(native, compiler)


if __name__ == "__main__":
    unittest.main()
