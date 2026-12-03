"""Run the LangGraph / langgraph_rs pairs on the comparison page and diff their output.

`docs/comparison/index.md` (and its Chinese twin) show every feature twice: once written against
`langgraph`, once against `langgraph_rs`, with the import lines as the only difference. This script
executes both halves of every pair and requires byte-identical stdout, so the "they behave the same"
claim on that page is a test result rather than an assertion.

Usage::

    python python/check_docs_parity.py            # check the comparison pages
    python python/check_docs_parity.py --list     # list the pairs

The LangGraph half runs in a clean interpreter (no `target/python` on `PYTHONPATH`); the
`langgraph_rs` half runs with `PYTHONPATH=target/python`.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGES = [ROOT / "docs" / "comparison" / "index.md", ROOT / "docs" / "comparison" / "index.zh.md"]

FENCE = re.compile(r"^```(\w[\w-]*)?(.*)$")
TITLE = re.compile(r'title="([^"]+)"')


@dataclass
class Block:
    line: int
    title: str
    code: str


@dataclass
class Pair:
    page: Path
    section: str
    left: Block
    right: Block
    index: int = field(default=0)

    @property
    def label(self) -> str:
        return f"{self.page.relative_to(ROOT).as_posix()}#{self.section}"


def blocks_of(path: Path) -> tuple[list[Block], list[tuple[int, str]]]:
    """Return the titled python blocks and the (line, heading) markers around them."""
    blocks: list[Block] = []
    headings: list[tuple[int, str]] = []
    lines = path.read_text(encoding="utf-8").splitlines()
    inside = False
    lang = ""
    title = ""
    start = 0
    body: list[str] = []
    for number, line in enumerate(lines, start=1):
        stripped = line.strip()
        if stripped.startswith("#"):
            headings.append((number, stripped.lstrip("#").strip()))
        match = FENCE.match(stripped)
        if match and not inside:
            inside = True
            lang = (match.group(1) or "").lower()
            found = TITLE.search(match.group(2) or "")
            title = found.group(1) if found else ""
            start = number + 1
            body = []
            continue
        if inside and stripped == "```":
            inside = False
            if lang == "python" and title:
                blocks.append(Block(line=start, title=title, code="\n".join(body)))
            continue
        if inside:
            body.append(line)
    return blocks, headings


def section_at(headings: list[tuple[int, str]], line: int) -> str:
    current = "top"
    for number, text in headings:
        if number > line:
            break
        if text:
            current = text
    return current


def pairs_of(path: Path) -> list[Pair]:
    blocks, headings = blocks_of(path)
    out: list[Pair] = []
    pending: Block | None = None
    for block in blocks:
        if block.title.lower() == "langgraph":
            pending = block
        elif block.title.lower() == "langgraph_rs" and pending is not None:
            out.append(
                Pair(
                    page=path,
                    section=section_at(headings, pending.line),
                    left=pending,
                    right=block,
                    index=len(out),
                )
            )
            pending = None
    return out


def run(code: str, env: dict[str, str], timeout: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        env=env,
        cwd=str(ROOT),
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()

    packages = ROOT / "target" / "python"
    if not args.list and not packages.exists():
        print(
            "error: target/python is missing; build the package first:\n"
            '  cargo build --release --features "python python-async sqlite redis postgres msgpack"\n'
            "  python python/build_package.py --release",
            file=sys.stderr,
        )
        return 2

    lg_env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    rs_env = dict(lg_env, PYTHONPATH=str(packages), PYTHONUTF8="1")

    all_pairs: list[Pair] = []
    for page in PAGES:
        if page.exists():
            all_pairs.extend(pairs_of(page))

    if args.list:
        for pair in all_pairs:
            print(f"{pair.label}  (left L{pair.left.line}, right L{pair.right.line})")
        print(f"\n{len(all_pairs)} pairs")
        return 0

    failures = 0
    for pair in all_pairs:
        try:
            left = run(pair.left.code, lg_env, args.timeout)
        except subprocess.TimeoutExpired:
            print(f"FAIL {pair.label}: LangGraph half timed out")
            failures += 1
            continue
        if left.returncode != 0:
            detail = (left.stderr or left.stdout).strip().splitlines()[-4:]
            print(f"FAIL {pair.label}: LangGraph half failed\n      " + "\n      ".join(detail))
            failures += 1
            continue
        try:
            right = run(pair.right.code, rs_env, args.timeout)
        except subprocess.TimeoutExpired:
            print(f"FAIL {pair.label}: langgraph_rs half timed out")
            failures += 1
            continue
        if right.returncode != 0:
            detail = (right.stderr or right.stdout).strip().splitlines()[-4:]
            print(f"FAIL {pair.label}: langgraph_rs half failed\n      " + "\n      ".join(detail))
            failures += 1
            continue
        if left.stdout != right.stdout:
            print(
                f"FAIL {pair.label}: output differs\n"
                f"      LangGraph:   {left.stdout.strip()!r}\n"
                f"      langgraph_rs:{right.stdout.strip()!r}"
            )
            failures += 1
            continue
        print(f"ok   {pair.label}: {left.stdout.strip().splitlines()[0] if left.stdout.strip() else '(no output)'}")

    total = len(all_pairs)
    print(f"\n{total - failures}/{total} pairs identical")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())