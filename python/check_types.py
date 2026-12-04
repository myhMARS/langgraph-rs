"""Fail when the package regresses on type hints.

Two checks run over `python/langgraph_rs`:

* `--disallow-untyped-defs` — every definition carries parameter and return annotations;
* the default check — no type errors remain at all (bad annotations are as harmful as missing ones).

    python python/check_types.py          # report and exit non-zero on either failure
    python python/check_types.py --list   # print each offending definition first

mypy is a development dependency; the check explains itself when it is missing (the `python bindings`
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
ERROR_LINE = re.compile(r"^(?P<path>[^:]+):(?P<line>\d+): error: (?P<message>.*)$")

BASE_ARGS = ["--no-error-summary", "--ignore-missing-imports", "--explicit-package-bases"]


def run_mypy(*extra: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "mypy", PACKAGE, *extra, *BASE_ARGS],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )


def check(result: subprocess.CompletedProcess[str]) -> int:
    """Return 2 when mypy itself failed, 0 otherwise."""
    if "No module named mypy" in (result.stderr or "") + (result.stdout or ""):
        print("mypy is not installed: pip install mypy (or `uv sync` in .playground)")
        return 2
    if result.returncode not in (0, 1):  # 1 means "found problems"
        print(result.stdout)
        print(result.stderr)
        return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="print each untyped definition")
    args = parser.parse_args(argv)

    untyped_run = run_mypy("--disallow-untyped-defs")
    failure = check(untyped_run)
    if failure:
        return failure

    findings = [match for match in (PATTERN.match(line) for line in untyped_run.stdout.splitlines()) if match]
    for match in findings:
        path = os.path.relpath(match.group("path"), ROOT).replace("\\", "/")
        number = int(match.group("line"))
        if args.list:
            source = open(os.path.join(ROOT, match.group("path")), encoding="utf-8").read().splitlines()
            text = source[number - 1].strip() if number <= len(source) else ""
            print(f"  {path}:{number}: {text}")
        else:
            print(f"  {path}:{number}: {match.group('message')}")
    if findings:
        print(f"untyped definitions: {len(findings)}")
        return 1

    typed_run = run_mypy()
    failure = check(typed_run)
    if failure:
        return failure

    errors = [match for match in (ERROR_LINE.match(line) for line in typed_run.stdout.splitlines()) if match]
    for match in errors:
        path = os.path.relpath(match.group("path"), ROOT).replace("\\", "/")
        print(f"  {path}:{match.group('line')}: {match.group('message')}")
    if errors:
        print(f"type errors: {len(errors)}")
        return 1

    print("type hints ok: every definition is annotated and mypy reports no errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())