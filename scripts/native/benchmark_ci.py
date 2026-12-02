# Copyright ScyllaDB, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Run benchmarks on the sealed Linux wheel, outside checkout without Rust."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import tempfile
import venv
import zipfile
from pathlib import Path

from ci import (
    canonical,
    check_source,
    digest,
    isolated_environment,
    prepare_core_environment,
    read_build_pins,
    require,
    validate_targets,
    verify_build,
)


def validate_extension_digest(wheel: Path, measured: str) -> None:
    with zipfile.ZipFile(wheel) as archive:
        members = [name for name in archive.namelist() if name.endswith(".so")]
        require(len(members) == 1, "Expected one Linux extension in benchmark wheel")
        require(
            hashlib.sha256(archive.read(members[0])).hexdigest() == measured,
            "Benchmark imported extension differs from sealed wheel",
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[2]
    )
    parser.add_argument("--wheels", type=Path, required=True)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--targets", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    check_source(root, args.commit)
    targets = json.loads(args.targets.read_bytes())
    validate_targets(targets)
    build = verify_build(args.wheels, args.commit, args.run_id)
    base_build = verify_build(args.base, args.commit, args.run_id)
    wheel = (args.wheels / build["filename"]).resolve()
    base = (args.base / base_build["filename"]).resolve()
    with tempfile.TemporaryDirectory(prefix="alternator-benchmark-") as directory:
        workspace = Path(directory).resolve()
        require(
            not workspace.is_relative_to(root), "Benchmark must run outside checkout"
        )
        environment = workspace / "env"
        venv.EnvBuilder(with_pip=True).create(environment)
        executable = environment / "bin/python"
        prepare_core_environment(
            root, executable, wheel, base, read_build_pins(root)["version"], workspace
        )
        script = workspace / "benchmark.py"
        shutil.copyfile(root / "scripts/native/benchmark.py", script)
        env = isolated_environment(executable)
        subprocess.run(
            [
                str(executable),
                "-I",
                "-c",
                "import shutil; assert shutil.which('cargo') is None; assert shutil.which('rustc') is None",
            ],
            cwd=workspace,
            env=env,
            check=True,
        )
        results = output / "benchmark-work"
        subprocess.run(
            [
                str(executable),
                "-I",
                str(script),
                "run",
                "--output",
                str(results),
                "--commit",
                args.commit,
                "--run-id",
                args.run_id,
            ],
            cwd=workspace,
            env=env,
            check=True,
            timeout=1800,
        )
        report = json.loads((results / "results.json").read_bytes())
        require(report.get("complete") is True, "Incomplete benchmark report")
        validate_extension_digest(
            wheel, report["environment"]["native_extension_sha256"]
        )
        require(
            Path(report["environment"]["native_import"]).is_relative_to(environment),
            "Benchmark imported extension outside fresh environment",
        )
        report["targets"] = targets
        report["build"] = build
        report["base_sha256"] = digest(base)
        (output / "benchmark-results.json").write_bytes(canonical(report))
        shutil.copyfile(results / "summary.md", output / "benchmark-summary.md")
    verify_build(args.wheels, args.commit, args.run_id)
    verify_build(args.base, args.commit, args.run_id)
    check_source(root, args.commit)


if __name__ == "__main__":
    main()
