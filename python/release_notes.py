"""Extract one release's notes from `CHANGELOG.md`.

The release workflow builds the GitHub Release body with this, so the notes live in the repository
next to the code instead of in the workflow file.
"""

from __future__ import annotations

import io
import re
import sys

CHANGELOG = "CHANGELOG.md"


def section_for(tag: str) -> str:
    """Return the changelog section for `tag`, without the heading line."""
    version = tag[1:] if tag.startswith("v") else tag
    text = io.open(CHANGELOG, encoding="utf-8").read()
    pattern = re.compile(
        r"^## \[?" + re.escape(version) + r"\]?[^\n]*\n(.*?)(?=^## |\Z)",
        re.MULTILINE | re.DOTALL,
    )
    match = pattern.search(text)
    if not match:
        raise SystemExit(f"FAIL {CHANGELOG} has no section for {version}")
    body = match.group(1).strip()
    if not body:
        raise SystemExit(f"FAIL the section for {version} is empty")
    return body + "\n"


def main(argv: list[str]) -> int:
    tag = ""
    out = ""
    for index, argument in enumerate(argv):
        if argument == "--tag" and index + 1 < len(argv):
            tag = argv[index + 1]
        if argument == "--out" and index + 1 < len(argv):
            out = argv[index + 1]
    if not tag:
        print("usage: release_notes.py --tag v0.1.0 [--out notes.md]")
        return 2
    body = section_for(tag)
    if out:
        io.open(out, "w", encoding="utf-8", newline="\n").write(body)
        print(f"wrote {out} ({len(body)} characters)")
    else:
        sys.stdout.write(body)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))