"""Fail when a public module gains an unannotated function.

Static hints are only useful when a reader (and an editor) can see the parameter names and return
types. This runs mypy's `--disallow-untyped-defs` over the package and reports every definition that
lost its annotations, so a new helper cannot quietly appear untyped.

    python python/check_types.py          # report and exit non-zero when something is untyped
    python python/check_types.py --list   # print the offending definitions first

mypy is a development dependency; the check only runs where it is installed (the `python bindings`
CI job installs it).
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
PACKAGE = os.path.join(ROOT, "python", "langgraph_rs")

PATTERN = re.compile(r"^(?P<path>[^:]+):(?P<line>\d+): error: (?P<message>.*)\[no-untyped-def\]")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="print each untyped definition")
    args = parser.parse_args(argv)

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            PACKAGE,
            "--disallow-untyped-defs",
            "--no-error-summary",
            "--ignore-missing-imports",
            "--explicit-package-bases",
        ],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    if result.returncode not in (0, 1):  # 1 means "found problems", anything else is mypy failing
        print(result.stdout)
        print(result.stderr)
        return 2
    if "No module named mypy" in (result.stderr or "") or "No module named mypy" in (result.stdout or ""):
        print("mypy is not installed: pip install mypy (or `uv sync` in .playground)")
        return 2

    findings = [PATTERN.match(line) for line in result.stdout.splitlines()]
    findings = [match for match in findings if match]
    if not findings:
        print("type hints ok: no unannotated definitions")
        return 0

    for match in findings:
        path = os.path.relpath(match.group("path"), ROOT).replace("\\", "/")
        if args.list:
            number = int(match.group("line"))
            source = open(os.path.join(ROOT, match.group("path")), encoding="utf-8").read().splitlines()
            text = source[number - 1].strip() if number <= len(source) else ""
            print(f"  {path}:{number}: {text}")
        else:
            print(f"  {path}:{match.group('line')}: {match.group('message')}")
    print(f"untyped definitions: {len(findings)}")
    return 1


if __name__ == "__main__":
    sys.exit(main())