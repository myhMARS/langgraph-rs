"""Point the Chinese pages at the translated diagram assets.

Every diagram spec renders twice: `<name>.svg` for the English pages and `<name>.zh.svg` for the
Chinese ones. This rewrites the `--8<--` include inside every `.zh.md` page to the translated
variant, and reports an include whose translated asset does not exist yet.

    python tools/docs/use_translated_diagrams.py           # rewrite
    python tools/docs/use_translated_diagrams.py --check   # report drift, exit non-zero
"""

from __future__ import annotations

import argparse
import glob
import io
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
DOCS = os.path.join(ROOT, "docs")
DIAGRAMS = os.path.join(DOCS, "snippets", "diagrams")

INCLUDE = re.compile(r'(--8<--\s+"snippets/diagrams/)(?P<name>[^"]+?)(?P<zh>\.zh)?\.svg"')


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)

    stale: list[str] = []
    missing: list[str] = []
    changed = 0
    pages = sorted(glob.glob(os.path.join(DOCS, "**", "*.zh.md"), recursive=True))
    for path in pages:
        text = io.open(path, encoding="utf-8").read()

        def swap(match: re.Match) -> str:
            name = match.group("name")
            target = os.path.join(DIAGRAMS, f"{name}.zh.svg")
            if not os.path.exists(target):
                missing.append(f"{os.path.relpath(path, ROOT)}: {name}.zh.svg does not exist")
                return match.group(0)
            return f'{match.group(1)}{name}.zh.svg"'

        updated = INCLUDE.sub(swap, text)
        if updated == text:
            continue
        if args.check:
            stale.append(os.path.relpath(path, ROOT))
            continue
        io.open(path, "w", encoding="utf-8", newline="\n").write(updated)
        changed += 1

    for problem in missing:
        print(f"error: {problem}", file=sys.stderr)
    if args.check and stale:
        for page in stale:
            print(f"error: {page} still includes the English diagram", file=sys.stderr)
        return 1
    if missing:
        return 1
    print(f"chinese diagram includes: {changed} pages updated, {len(pages)} checked")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))