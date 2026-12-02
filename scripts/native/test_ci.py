# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Fail-closed matrix/evidence checks; synthetic wheels never masquerade as builds."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import unittest
import venv
import zipfile
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree

import ci
from targets import DYNAMODB, SCYLLA
from test_provenance import provenance_fixture, source_fixture

COMMIT = "a" * 40
RUN_ID = "12345"
VERSION = "2.0.1"
NEEDS = {"core": {"result": "success"}, "wheel": {"result": "success"}}


def core_evidence(directory: Path, source: Path) -> None:
    provenance = source / "native/vendor/tokio-provenance.json"
    provenance.parent.mkdir(parents=True, exist_ok=True)
    provenance.write_bytes(b'{"synthetic_vendor_source": true}\n')
    artifact = directory / "core.whl"
    artifact.write_bytes(b"synthetic core test artifact")
    if not (source / "native/Cargo.toml").exists():
        source_fixture(source)
    (source / "native/build.rs").write_text("// synthetic build fixture")
    context_path = directory / "startup-context.json"
    context_path.write_bytes(
        ci.canonical(
            {
                "schema": 1,
                "kind": "normal-linux-wheel-startup",
                "rustc": "rustc 1.94.1 (fixture)\nrelease: 1.94.1\n",
                "wheel_sha256": ci.digest(artifact),
                "source_files": {
                    name: ci.digest(source / "native" / name)
                    for name in (
                        "Cargo.toml",
                        "Cargo.lock",
                        "build.rs",
                        "pyproject.toml",
                    )
                },
            }
        )
    )
    reports = {}
    root = ElementTree.Element("testsuites")
    for suite, (_, count) in ci.CORE_SUITES.items():
        report = ElementTree.SubElement(root, "testsuite", tests=str(count))
        if suite == "startup":
            names = sorted(ci.STARTUP_CASES)
        elif suite == "vendor":
            names = sorted(ci.VENDOR_CASES)
        else:
            names = sorted(ci.INTERFACE_CASES)
        for name in names:
            ElementTree.SubElement(
                report,
                "testcase",
                name=name,
                classname=Path(ci.CORE_SUITES[suite][0]).stem,
            )
    path = directory / "native.xml"
    ElementTree.ElementTree(root).write(path)
    reports = {suite: ci.pytest_report(path, suite) for suite in ci.CORE_SUITES}
    receipt = {
        "schema": 1,
        "stage": "internal-native",
        "commit": COMMIT,
        "run_id": RUN_ID,
        "wheel": {"filename": artifact.name, "sha256": ci.digest(artifact)},
        "vendor": {"verified_files": 581, "one_tokio": True},
        "vendor_provenance_sha256": ci.digest(provenance),
        "tests": reports,
        "native_tests": ci.pytest_report(path),
        "startup_context_sha256": ci.digest(context_path),
    }
    (directory / "core.json").write_bytes(ci.canonical(receipt))


def wheel(
    directory: Path, python: str, platform: str, *, abi: str | None = None
) -> Path:
    interpreter = f"cp{python.replace('.', '')}"
    tags = {
        "macos_x86_64": "macosx_11_0_x86_64",
        "macos_arm64": "macosx_11_0_arm64",
    }
    tag = f"{interpreter}-{abi or interpreter}-{tags.get(platform, platform)}"
    path = directory / f"alternator_client_rust_backend-{VERSION}-{tag}.whl"
    prefix = f"alternator_client_rust_backend-{VERSION}.dist-info/"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            prefix + "METADATA", f"Name: {ci.BACKEND}\nVersion: {VERSION}\n"
        )
        archive.writestr(prefix + "WHEEL", f"Root-Is-Purelib: false\nTag: {tag}\n")
        archive.writestr(
            "_alternator_rust.pyd"
            if platform == "win_amd64"
            else "_alternator_rust.so",
            b"fixture",
        )
    return path


def integration_evidence(path: Path, build: dict, base_hash: str) -> None:
    root = ElementTree.Element("testsuites")
    suite = ElementTree.SubElement(root, "testsuite")
    for module, count in ci.INTEGRATION_MODULES.items():
        for index in range(count):
            backend = ("python-sync", "python-async", "rust-sync", "rust-async")[
                index % 4
            ]
            ElementTree.SubElement(
                suite,
                "testcase",
                classname=f"tests.integration.{module}.TestCases",
                name=f"test_{index}[{backend}]",
            )
    report = path / "integration.xml"
    ElementTree.ElementTree(root).write(report)
    targets = {
        "scylla": {
            "image": SCYLLA,
            "image_id": "sha256:" + "a" * 64,
            "version": "2026.2.0-fixture",
        },
        "dynamodb_local": {
            "image": DYNAMODB,
            "image_id": "sha256:" + "b" * 64,
            "version": "3.3.2",
        },
    }
    (path / "targets.json").write_bytes(ci.canonical(targets))
    (path / "integration.json").write_bytes(
        ci.canonical(
            {
                "schema": 1,
                "stage": "internal-native",
                "build": build,
                "base_sha256": base_hash,
                "tests": ci.integration_report(report),
                "targets": targets,
            }
        )
    )


def cell(directory: Path, python: str, platform: str, source: Path) -> Path:
    path = directory / f"custom-cell-{python}-{platform}"
    path.mkdir()
    artifact = wheel(path, python, platform)
    build = {
        "filename": artifact.name,
        "sha256": ci.digest(artifact),
        "commit": COMMIT,
        "run_id": RUN_ID,
    }
    install = {
        "schema": 1,
        "stage": "internal-native",
        "slot": f"cp{python.replace('.', '')}/{platform}",
        **build,
        "version": VERSION,
        "base_sha256": hashlib.sha256(b"base fixture").hexdigest(),
        **dict.fromkeys(ci.CHECKS, True),
    }
    (path / "build.json").write_bytes(ci.canonical(build))
    (path / "install.json").write_bytes(ci.canonical(install))
    (path / "provenance.json").write_bytes(
        ci.canonical(provenance_fixture(source, install, build))
    )
    (path / "SHA256SUMS").write_text(f"{ci.digest(artifact)}  {artifact.name}\n")
    if python == "3.11" and platform == "manylinux_2_28_x86_64":
        integration_evidence(path, build, install["base_sha256"])
    return path


class EvidenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        core = tempfile.TemporaryDirectory()
        self.addCleanup(core.cleanup)
        self.core = Path(core.name)
        source = tempfile.TemporaryDirectory()
        self.addCleanup(source.cleanup)
        self.source = Path(source.name)
        core_evidence(self.core, self.source)
        source_fixture(self.source)
        self.base = self.source / "base"
        self.base.mkdir()
        (self.base / "base.whl").write_bytes(b"base fixture")
        ci.seal_build(self.base, COMMIT, RUN_ID)
        self.cells = [
            cell(self.directory, python, platform, self.source)
            for python in ci.PYTHONS
            for platform in ci.PLATFORMS
        ]

    def aggregate(self) -> dict:
        return ci.aggregate(
            self.directory, COMMIT, RUN_ID, NEEDS, self.core, self.source, self.base
        )

    def edit(self, file: str, **changes: object) -> None:
        path = self.cells[0] / file
        value = json.loads(path.read_bytes())
        value.update(changes)
        path.write_bytes(ci.canonical(value))

    def test_exact_twenty_cell_cartesian_product(self) -> None:
        self.assertEqual(len(ci.SLOTS), 20)
        result = self.aggregate()
        self.assertEqual(len(result["builds"]), 20)
        self.assertEqual({item["slot"] for item in result["installs"]}, ci.SLOTS)
        self.assertTrue(result["complete"])
        self.assertFalse(result["release_qualified"])
        self.assertTrue(
            all(
                item["native_request"] is True
                and "extras" not in item
                and item["cleanup"] is True
                for item in result["installs"]
            )
        )

    def test_each_missing_cell_fails(self) -> None:
        for path in self.cells:
            hidden = path.rename(path.with_name("hidden"))
            try:
                # Simulate a successful download containing the other 19 only.
                with tempfile.TemporaryDirectory() as holding:
                    moved = hidden.rename(Path(holding) / "cell")
                    try:
                        with self.assertRaisesRegex(ValueError, "Missing cells"):
                            self.aggregate()
                    finally:
                        moved.rename(path)
            finally:
                if hidden.exists():
                    hidden.rename(path)

    def test_non_success_job_conclusions_fail_even_with_complete_files(self) -> None:
        for conclusion in ("failure", "cancelled", "skipped", "timed_out", ""):
            for job in NEEDS:
                with self.subTest(job=job, conclusion=conclusion):
                    needs = {**NEEDS, job: {"result": conclusion}}
                    with self.assertRaisesRegex(ValueError, "conclude successfully"):
                        ci.aggregate(
                            self.directory,
                            COMMIT,
                            RUN_ID,
                            needs,
                            self.core,
                            self.source,
                            self.base,
                        )

    def test_missing_job_fails(self) -> None:
        with self.assertRaisesRegex(ValueError, "conclude successfully"):
            ci.aggregate(
                self.directory,
                COMMIT,
                RUN_ID,
                {"core": NEEDS["core"]},
                self.core,
                self.source,
                self.base,
            )

    def test_wrong_head_or_run_fails(self) -> None:
        for commit, run in (("c" * 40, RUN_ID), (COMMIT, "different-run")):
            with self.assertRaisesRegex(ValueError, "source/run"):
                ci.aggregate(
                    self.directory,
                    commit,
                    run,
                    NEEDS,
                    self.core,
                    self.source,
                    self.base,
                )

    def test_incomplete_smoke_fails(self) -> None:
        for check in ci.CHECKS:
            self.edit("install.json", **{check: False})
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                self.aggregate()
            self.edit("install.json", **{check: True})

    def test_duplicate_cell_fails(self) -> None:
        import shutil

        shutil.copytree(self.cells[0], self.directory / "duplicate")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.aggregate()

    def test_changed_wheel_fails(self) -> None:
        artifact = next(self.cells[0].glob("*.whl"))
        with artifact.open("ab") as stream:
            stream.write(b"changed original artifact")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.aggregate()

    def test_changed_retained_base_wheel_fails_even_when_receipts_agree(self) -> None:
        (self.base / "base.whl").write_bytes(b"substituted base wheel")
        with self.assertRaisesRegex(
            ValueError, "different base|binding|digest mismatch"
        ):
            self.aggregate()

    def test_inconsistent_base_wheel_fails(self) -> None:
        self.edit("install.json", base_sha256="c" * 64)
        self.edit("provenance.json", base_sha256="c" * 64)
        with self.assertRaisesRegex(
            ValueError, "different base|binding|digest mismatch"
        ):
            self.aggregate()

    def test_review_reproduction_cannot_complete(self) -> None:
        self.edit(
            "provenance.json",
            schema=999,
            target="aarch64-apple-darwin",
            version="0.0.0",
            base_sha256="c" * 64,
            cargo_lock_sha256="d" * 64,
            native_pyproject_sha256="e" * 64,
            installed_environment={},
        )
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.aggregate()

    def test_cells_must_agree_on_workflow_identity(self) -> None:
        path = self.cells[0] / "provenance.json"
        original = path.read_bytes()
        value = json.loads(original)
        value["workflow_ref"] += "-different"
        path.write_bytes(ci.canonical(value))
        with self.assertRaises(ValueError):
            self.aggregate()

    def test_mismatched_provenance_fails(self) -> None:
        self.edit("provenance.json", build={})
        with self.assertRaisesRegex(ValueError, "provenance digest"):
            self.aggregate()

    def test_interface_only_or_failed_native_request_is_rejected(self) -> None:
        self.edit("install.json", stage="interface")
        with self.assertRaisesRegex(ValueError, "wrong-stage"):
            self.aggregate()

    def test_integration_cannot_be_missing_skipped_or_wrong_digest(self) -> None:
        path = next(cell for cell in self.cells if (cell / "integration.json").exists())
        receipt_path = path / "integration.json"
        original = receipt_path.read_bytes()
        receipt = json.loads(original)
        receipt["build"]["sha256"] = "0" * 64
        receipt_path.write_bytes(ci.canonical(receipt))
        with self.assertRaisesRegex(ValueError, "binding"):
            self.aggregate()
        receipt_path.write_bytes(original)
        report = path / "integration.xml"
        tree = ElementTree.parse(report)
        ElementTree.SubElement(next(tree.getroot().iter("testcase")), "skipped")
        tree.write(report)
        with self.assertRaisesRegex(ValueError, "Skipped"):
            self.aggregate()
        report.unlink()
        with self.assertRaises(FileNotFoundError):
            self.aggregate()

    def test_integration_requires_all_modules_and_four_backends(self) -> None:
        path = (
            next(cell for cell in self.cells if (cell / "integration.json").exists())
            / "integration.xml"
        )
        original = path.read_bytes()
        for module in ci.INTEGRATION_MODULES:
            tree = ElementTree.fromstring(original)
            for parent in tree.iter("testsuite"):
                for case in list(parent):
                    if module in case.attrib["classname"].split("."):
                        parent.remove(case)
            ElementTree.ElementTree(tree).write(path)
            with self.assertRaisesRegex(ValueError, "profile"):
                ci.integration_report(path)
        path.write_bytes(original.replace(b"rust-async", b"omitted-async"))
        with self.assertRaisesRegex(ValueError, "backend"):
            ci.integration_report(path)


class RecordTests(unittest.TestCase):
    def test_receipts_bind_unchanged_tested_wheels_and_keep_diagnostic_metadata(
        self,
    ) -> None:
        self.record()

    def test_replacing_either_wheel_during_tests_cannot_receive_a_receipt(self) -> None:
        for changed in ("native", "base"):
            with self.subTest(changed=changed):
                self.record(changed)

    def record(self, changed: str | None = None) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source_fixture(root)
            wheels = root / "wheels"
            wheels.mkdir()
            artifact = wheel(wheels, "3.10", "manylinux_2_28_x86_64")
            base = root / "base"
            base.mkdir()
            base_wheel = base / "base.whl"
            base_wheel.write_bytes(b"base fixture")
            info = root / "info"
            info.mkdir()
            (info / "rustc.txt").write_text("test compiler")
            (info / "maturin.txt").write_text("maturin 1.15.0")
            metadata = b'{"diagnostic": "retained without a graph contract"}'
            (info / "cargo-metadata.json").write_bytes(metadata)
            output = root / "output"
            args = argparse.Namespace(
                root=root,
                commit=COMMIT,
                run_id=RUN_ID,
                wheels=wheels,
                base=base,
                python="3.10",
                platform="manylinux_2_28_x86_64",
                target="x86_64-unknown-linux-gnu",
                build_info=info,
                output=output,
            )
            ci.seal_build(wheels, COMMIT, RUN_ID)
            ci.seal_build(base, COMMIT, RUN_ID)
            expected = ci.digest(artifact), ci.digest(base_wheel)

            def smoke(*args: object) -> dict:
                if changed:
                    path = artifact if changed == "native" else base_wheel
                    with path.open("ab") as stream:
                        stream.write(b"substituted during test execution")
                return {"checks": dict.fromkeys(ci.CHECKS, True), "environment": {}}

            with (
                patch.object(ci, "check_source"),
                patch.object(ci, "smoke", side_effect=smoke),
            ):
                if changed:
                    with self.assertRaisesRegex(ValueError, "changed during"):
                        ci.record(args)
                    self.assertFalse((output / "build.json").exists())
                else:
                    ci.record(args)
                    build = json.loads((output / "build.json").read_bytes())
                    install = json.loads((output / "install.json").read_bytes())
                    self.assertEqual(
                        (build["sha256"], install["base_sha256"]), expected
                    )
                    self.assertEqual(
                        (output / "cargo-metadata.json").read_bytes(), metadata
                    )
                    provenance = json.loads((output / "provenance.json").read_bytes())
                    self.assertEqual(provenance["schema"], 2)
                    self.assertNotIn("cargo_metadata", provenance)


class WheelAndIsolationTests(unittest.TestCase):
    def test_abi3_free_threaded_and_wrong_architecture_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for abi in ("abi3", "cp314t", "cp310"):
                artifact = wheel(root, "3.14", "win_amd64", abi=abi)
                with self.assertRaisesRegex(ValueError, "tags/name"):
                    ci.inspect_wheel(artifact, "3.14", "win_amd64", VERSION)
            artifact = wheel(root, "3.14", "macos_arm64")
            with self.assertRaisesRegex(ValueError, "tags/name"):
                ci.inspect_wheel(artifact, "3.14", "macos_x86_64", VERSION)

    def test_metadata_tags_must_match_filename(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            artifact = wheel(Path(directory), "3.10", "win_amd64")
            with zipfile.ZipFile(artifact) as original:
                entries = {name: original.read(name) for name in original.namelist()}
            key = next(name for name in entries if name.endswith("/WHEEL"))
            entries[key] = entries[key].replace(b"cp310-cp310", b"cp310-abi3")
            with zipfile.ZipFile(artifact, "w") as modified:
                for name, data in entries.items():
                    modified.writestr(name, data)
            with self.assertRaisesRegex(ValueError, "filename/metadata"):
                ci.inspect_wheel(artifact, "3.10", "win_amd64", VERSION)

    def test_isolated_child_cannot_find_inherited_rust_or_import_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            venv.EnvBuilder().create(root / "env")
            executable = (
                root
                / "env"
                / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
            )
            with patch.dict(
                os.environ,
                {
                    "PATH": "/fake/rust/bin",
                    "PYTHONPATH": "/injected",
                    "RUSTUP_HOME": "/rust",
                    "CARGO_HOME": "/cargo",
                },
            ):
                env = ci.isolated_environment(executable)
            result = subprocess.run(
                [
                    str(executable),
                    "-I",
                    "-c",
                    "import shutil,sys; assert shutil.which('rustc') is None; assert shutil.which('cargo') is None; assert '/injected' not in sys.path; assert sys.prefix != sys.base_prefix",
                ],
                env=env,
                cwd=root,
                check=True,
                capture_output=True,
            )
            self.assertEqual(result.returncode, 0)
            self.assertNotIn("PYTHONPATH", env)
            self.assertNotIn("RUSTUP_HOME", env)
            self.assertNotIn("CARGO_HOME", env)

    def test_source_requires_full_sha_and_exact_commit(self) -> None:
        with patch.object(ci, "git", return_value=COMMIT):
            for invalid in ("main", COMMIT[:12], "b" * 40):
                with self.assertRaisesRegex(ValueError, "exact requested"):
                    ci.check_source(Path.cwd(), invalid)
        with (
            patch.object(ci, "git", side_effect=[COMMIT, " M native/Cargo.toml"]),
            self.assertRaisesRegex(ValueError, "Tracked source changes"),
        ):
            ci.check_source(Path.cwd(), COMMIT)

    def test_prepared_bundle_requires_exact_advertised_head(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ci.git(root, "init", "--initial-branch=main")
            ci.git(root, "config", "user.name", "Test")
            ci.git(root, "config", "user.email", "test@example.invalid")
            (root / "source").write_text("baseline")
            ci.git(root, "add", "source")
            ci.git(root, "commit", "-m", "Baseline")
            baseline = ci.git(root, "rev-parse", "HEAD")
            (root / "source").write_text("prepared")
            ci.git(root, "commit", "-am", "Prepared")
            prepared = ci.git(root, "rev-parse", "HEAD")
            bundle = root / "release-source.bundle"
            ci.git(root, "bundle", "create", str(bundle), f"{baseline}..HEAD", "HEAD")
            ci.git(root, "checkout", "--detach", baseline)
            with self.assertRaisesRegex(ValueError, "bundle HEAD differs"):
                ci.restore_bundle(root, bundle, baseline)
            self.assertEqual(ci.git(root, "rev-parse", "HEAD"), baseline)
            ci.restore_bundle(root, bundle, prepared)
            self.assertEqual(ci.git(root, "rev-parse", "HEAD"), prepared)
            self.assertEqual((root / "source").read_text(), "prepared")


if __name__ == "__main__":
    unittest.main()
