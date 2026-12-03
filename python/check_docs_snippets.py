"""Run every Python snippet in the documentation and fail if one does not work.

The docs are only as good as the code they show, so this script extracts each fenced
``python`` block from ``docs/**/*.md``, runs it in a fresh interpreter with
``PYTHONPATH`` pointing at the assembled package, and reports the blocks that fail.

Usage::

    python python/check_docs_snippets.py            # check everything
    python python/check_docs_snippets.py --list     # just list the blocks
    python python/check_docs_snippets.py docs/guides/routing.md

A block that cannot run on its own (a fragment that continues an earlier block, or one that
needs a database) opts out with a first-line comment::

    ```python
    # docs: fragment -- continues the previous block
    ```

Blocks are executed with a timeout; the exit code is non-zero if any block fails.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import os
import re
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"

FENCE = re.compile(r"^```([\w-]*)(.*)$")
OPT_OUT = re.compile(r"^#\s*docs:\s*(fragment|skip|needs-db)\b", re.IGNORECASE)
FENCE_OPT = re.compile(r"docs[-=](fragment|skip|needs-db)", re.IGNORECASE)


@dataclass
class Block:
    path: Path
    line: int
    code: str
    index: int
    fence_opted_out: bool = False

    @property
    def label(self) -> str:
        path = self.path if self.path.is_absolute() else ROOT / self.path
        try:
            shown = path.resolve().relative_to(ROOT)
        except ValueError:
            shown = Path(self.path.name)
        return f"{shown.as_posix()}:{self.line}"


def blocks_of(path: Path) -> list[Block]:
    """Extract the python blocks of one markdown file."""
    out: list[Block] = []
    lines = path.read_text(encoding="utf-8").splitlines()
    inside = False
    lang = ""
    fence_opts = ""
    start = 0
    body: list[str] = []
    for number, line in enumerate(lines, start=1):
        match = FENCE.match(line.strip())
        if match and not inside:
            inside = True
            lang = (match.group(1) or "").lower()
            fence_opts = (match.group(2) or "").lower()
            start = number + 1
            body = []
            continue
        if inside and FENCE.match(line.strip()) and not match.group(1):
            inside = False
            if lang == "python" and body:
                block = Block(
                    path=path,
                    line=start,
                    code=textwrap.dedent("\n".join(body)).strip("\n"),
                    index=len(out),
                )
                # The fence info string can carry the opt-out; it never reaches the rendered page.
                if FENCE_OPT.search(fence_opts):
                    block.fence_opted_out = True
                out.append(block)
            continue
        if inside:
            body.append(line)
    return out


def opted_out(block: Block) -> bool:
    if block.fence_opted_out:
        return True
    for line in block.code.splitlines():
        if not line.strip():
            continue
        return bool(OPT_OUT.match(line.strip()))
    return False


def run_one(block: Block, python: str, env: dict[str, str], timeout: float) -> tuple[Block, str | None]:
    try:
        result = subprocess.run(
            [python, "-c", block.code],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
            cwd=str(ROOT),
            encoding="utf-8",
            errors="replace",
        )
    except subprocess.TimeoutExpired:
        return block, f"timed out after {timeout:.0f}s"
    if result.returncode == 0:
        return block, None
    tail = (result.stderr or result.stdout).strip().splitlines()
    detail = "\n".join(tail[-6:]) if tail else f"exit code {result.returncode}"
    return block, detail


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", help="markdown files to check (default: docs/**)")
    parser.add_argument("--list", action="store_true", help="list blocks without running them")
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--jobs", type=int, default=min(8, (os.cpu_count() or 4)))
    args = parser.parse_args()

    if args.paths:
        given = [Path(p) for p in args.paths]
        expanded: list[Path] = []
        for path in given:
            expanded.extend(sorted(path.rglob("*.md")) if path.is_dir() else [path])
        targets = expanded
    else:
        # The audit log is an append-only historical record: its snippets quote code from the
        # round in which they were written, so they are not kept runnable.
        targets = [p for p in sorted(DOCS.rglob("*.md")) if p.name != "compatibility-audit.md"]
    blocks: list[Block] = []
    skipped: list[Block] = []
    for path in targets:
        for block in blocks_of(path):
            (skipped if opted_out(block) else blocks).append(block)

    if args.list:
        for block in blocks:
            print(f"{block.label}  ({len(block.code.splitlines())} lines)")
        for block in skipped:
            print(f"{block.label}  (skipped)")
        print(f"\n{len(blocks)} runnable, {len(skipped)} skipped")
        return 0

    env = dict(os.environ)
    pythonpath = ROOT / "target" / "python"
    if not pythonpath.exists():
        print(
            "error: target/python is missing; build the package first:\n"
            "  cargo build --release --features \"python python-async sqlite redis postgres msgpack\"\n"
            "  python python/build_package.py --release",
            file=sys.stderr,
        )
        return 2
    env["PYTHONPATH"] = str(pythonpath)
    env.setdefault("PYTHONUTF8", "1")

    failures: list[tuple[Block, str]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = [pool.submit(run_one, b, sys.executable, env, args.timeout) for b in blocks]
        for future in concurrent.futures.as_completed(futures):
            block, error = future.result()
            if error:
                failures.append((block, error))

    for block, error in sorted(failures, key=lambda item: item[0].label):
        print(f"FAIL {block.label}\n{'':>6}{error.replace(chr(10), chr(10) + '      ')}\n")

    total = len(blocks)
    print(f"{total - len(failures)}/{total} snippets ran" + (f", {len(skipped)} skipped" if skipped else ""))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())