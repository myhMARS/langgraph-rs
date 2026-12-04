"""Fail when the crate version and the Python package version drift apart.

The wheel's version comes from `pyproject.toml` while the crate's comes from `Cargo.toml`; a release
tag is cut from the crate. If the two disagree, `pip install` reports one version and the published
tag another. This check keeps them identical, and checks the tag when one is being cut.

    python python/check_versions.py
    python python/check_versions.py --tag v0.1.0
"""

from __future__ import annotations

import argparse
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def read_version(path: str, pattern: str) -> str:
    text = open(os.path.join(ROOT, path), encoding="utf-8").read()
    match = re.search(pattern, text, re.M)
    if match is None:
        raise SystemExit(f"{path}: no version found")
    return match.group(1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="also check this release tag against the versions")
    args = parser.parse_args(argv)

    crate = read_version("Cargo.toml", r'^version = "([^"]+)"')
    package = read_version("pyproject.toml", r'^version = "([^"]+)"')

    problems: list[str] = []
    if crate != package:
        problems.append(f"Cargo.toml is {crate} but pyproject.toml is {package}")
    if args.tag is not None:
        tag = args.tag[1:] if args.tag.startswith("v") else args.tag
        if tag != crate:
            problems.append(f"tag {args.tag} does not match the crate version {crate}")

    for problem in problems:
        print(f"FAIL {problem}")
    if problems:
        return 1

    print(f"versions match: {crate}")
    return 0


if __name__ == "__main__":
    sys.exit(main())