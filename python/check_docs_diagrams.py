"""Render every Mermaid diagram in the docs, so a broken one cannot reach the site.

MkDocs does not validate Mermaid syntax: it emits the block and the browser renders it, so a typo
shows up as an error box on the published page. This walks `docs/**/*.md`, extracts each
` ```mermaid ` block, and renders it with `mermaid-cli` in a temporary directory.

    python python/check_docs_diagrams.py            # render every diagram
    python python/check_docs_diagrams.py --list     # print where each one lives

`mermaid-cli` is invoked through `npx`; the first run downloads it.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DOCS = os.path.join(ROOT, "docs")

# `npx` is a shell script on POSIX and `npx.cmd` on Windows.
NPX = "npx.cmd" if os.name == "nt" else "npx"

FENCE = re.compile(r"^```mermaid\s*$\n(?P<body>.*?)^```\s*$", re.M | re.S)


def diagrams() -> list[tuple[str, int, str]]:
    found: list[tuple[str, int, str]] = []
    for directory, _, files in os.walk(DOCS):
        for name in sorted(files):
            if not name.endswith(".md"):
                continue
            path = os.path.join(directory, name)
            text = open(path, encoding="utf-8").read()
            for match in FENCE.finditer(text):
                line = text[: match.start()].count("\n") + 1
                found.append((os.path.relpath(path, ROOT), line, match.group("body")))
    return found


def render(body: str, workdir: str, index: int) -> tuple[bool, str]:
    source = os.path.join(workdir, f"diagram-{index}.mmd")
    output = os.path.join(workdir, f"diagram-{index}.svg")
    with open(source, "w", encoding="utf-8") as handle:
        handle.write(body)
    result = subprocess.run(
        [NPX, "-y", "@mermaid-js/mermaid-cli", "-i", source, "-o", output, "-q"],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    if result.returncode != 0 or not os.path.exists(output):
        detail = (result.stderr or result.stdout or "").strip().splitlines()
        return False, detail[-1] if detail else "render failed"
    return True, ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="print each diagram's location")
    args = parser.parse_args(argv)

    found = diagrams()
    if not found:
        print("no diagrams yet")
        return 0

    failures = 0
    with tempfile.TemporaryDirectory() as workdir:
        for index, (path, line, body) in enumerate(found):
            if args.list:
                print(f"  {path}:{line}")
            ok, detail = render(body, workdir, index)
            if not ok:
                failures += 1
                print(f"FAIL {path}:{line}: {detail}")

    print(f"{len(found) - failures}/{len(found)} diagrams rendered")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())