"""Run the independent audit suite.

Usage (from the repository root):

    PYTHONPATH=target/python:python python -m audit.run
    PYTHONPATH=target/python:python python -m audit.run --filter dataclass --verbose
"""
from __future__ import annotations

import argparse
import sys

from audit import harness
import audit.known_cases  # noqa: F401 - registers the documented differences


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--filter", default=None, help="run cases whose name/group contains this text")
    parser.add_argument("--module", action="append", default=None, help="import only these case modules (e.g. audit.cases_graph)")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--list", action="store_true", help="list case names and exit")
    args = parser.parse_args(argv)
    if args.list:
        harness.run(modules=args.module, filter_text=args.filter, verbose=False)
        return 0
    return harness.run(modules=args.module, filter_text=args.filter, verbose=args.verbose)


if __name__ == "__main__":
    sys.exit(main())