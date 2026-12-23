#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]


class ReproducibleBuildError(RuntimeError):
    pass


def _source_date_epoch() -> str:
    result = subprocess.run(
        ["git", "show", "-s", "--format=%ct", "HEAD"],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    epoch = result.stdout.strip()
    if not epoch.isdecimal():
        raise ReproducibleBuildError("git returned an invalid source date epoch")
    return epoch


def _artifact_digests(directory: Path) -> dict[str, str]:
    artifacts = sorted(path for path in directory.iterdir() if path.is_file())
    if not artifacts:
        raise ReproducibleBuildError(f"build produced no artifacts in {directory}")
    return {
        artifact.name: hashlib.sha256(artifact.read_bytes()).hexdigest()
        for artifact in artifacts
    }


def _build_once(
    output: Path, *, source_date_epoch: str, repo_root: Path | None = None
) -> dict[str, str]:
    environment = os.environ.copy()
    environment["SOURCE_DATE_EPOCH"] = source_date_epoch
    subprocess.run(
        [
            sys.executable,
            "-m",
            "build",
            "--no-isolation",
            "--outdir",
            str(output),
        ],
        cwd=repo_root or REPO_ROOT,
        env=environment,
        check=True,
    )
    return _artifact_digests(output)


def build_reproducible_distribution(
    output: Path,
    *,
    source_date_epoch: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, str]:
    """Build twice and require identical artifacts.

    An explicit epoch is used as given, so the result does not depend on the commit being
    built; HEAD's commit time is only the fallback for callers that pass none.
    """
    if source_date_epoch is None:
        source_date_epoch = _source_date_epoch()
    extra = {"repo_root": repo_root} if repo_root is not None else {}
    with tempfile.TemporaryDirectory(prefix="forward-netbox-build-a-") as first_dir:
        with tempfile.TemporaryDirectory(
            prefix="forward-netbox-build-b-"
        ) as second_dir:
            first = Path(first_dir)
            second = Path(second_dir)
            first_digests = _build_once(
                first, source_date_epoch=source_date_epoch, **extra
            )
            second_digests = _build_once(
                second, source_date_epoch=source_date_epoch, **extra
            )
            if first_digests != second_digests:
                raise ReproducibleBuildError(
                    "independent release builds produced different SHA-256 digests"
                )
            shutil.rmtree(output, ignore_errors=True)
            output.mkdir(parents=True)
            for artifact in sorted(first.iterdir()):
                if artifact.is_file():
                    shutil.copy2(artifact, output / artifact.name)
    return first_digests


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Build the release twice and require byte-identical artifacts."
    )
    parser.add_argument("--output", type=Path, default=REPO_ROOT / "dist")
    parser.add_argument(
        "--epoch",
        required=True,
        help="the SOURCE_DATE_EPOCH to build with; the environment and the commit time "
        "are never consulted",
    )
    args = parser.parse_args()
    if not args.epoch.isdecimal():
        parser.error("--epoch must be a decimal number of seconds")
    digests = build_reproducible_distribution(
        args.output.resolve(), source_date_epoch=args.epoch
    )
    print(json.dumps({"artifacts": digests}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
