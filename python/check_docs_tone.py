"""Check the documentation voice: formal, third-person, no filler.

The site follows the register of LangGraph's own documentation: declarative sentences, imperative
instructions, no contractions, no rhetorical questions, and no conversational filler. This script
reports every informal marker with its location so pages can be rewritten rather than patched.
"""

from __future__ import annotations

import glob
import io
import os
import re
import sys

CONTRACTIONS = re.compile(
    r"\b(don't|doesn't|didn't|isn't|aren't|wasn't|weren't|can't|couldn't|won't|wouldn't|"
    r"shouldn't|hasn't|haven't|hadn't|it's|that's|there's|here's|what's|who's|you're|you'll|"
    r"you've|you'd|we're|we'll|we've|we'd|they're|they'll|they've|i'm|i'll|i've|let's)\b",
    re.IGNORECASE,
)
# `us` is also the ASCII spelling of microseconds in benchmark tables, so it is not counted.
FIRST_PERSON = re.compile(r"\b(we|our|ours)\b", re.IGNORECASE)
SECOND_PERSON = re.compile(r"\b(you|your|yours|yourself)\b", re.IGNORECASE)
FILLER = re.compile(
    r"\b(just|really|simply|basically|actually|pretty much|quite|of course|obviously|"
    r"essentially|literally|a bit|kind of|sort of|the good news|worth knowing|"
    r"nice|nicely|tricky|handy)\b",
    re.IGNORECASE,
)
QUESTION = re.compile(r"[A-Za-z][^.\n!]{12,}\?\s*$")
EXCLAIM = re.compile(r"!")

EXCLUDED = {"compatibility-audit.md"}

# Headings may be questions only in the FAQ (handled by the structure checker instead).


def prose_lines(path: str):
    inside = False
    for number, line in enumerate(io.open(path, encoding="utf-8").read().split("\n"), start=1):
        stripped = line.strip()
        if stripped.startswith("```"):
            inside = not inside
            continue
        if inside or not stripped:
            continue
        if stripped.startswith("|"):
            continue
        # FAQ entries are questions by design; headings elsewhere are checked separately.
        if stripped.startswith("#"):
            continue
        # Admonition markers (`!!! note`, `??? tip`) are not prose.
        if stripped.startswith(("!!!", "???")):
            continue
        # HTML comments are markup — generated blocks mark their bounds this way.
        if stripped.startswith("<!--"):
            continue
        line = re.sub(r"`[^`]*`", "", stripped)
        # Link labels are page titles ("Visualize your graph"), not prose.
        line = re.sub(r"\[[^\]]*\]\([^)]*\)", "", line)
        yield number, line


def check(path: str) -> list[str]:
    problems = []
    for number, line in prose_lines(path):
        for label, pattern in (
            ("contraction", CONTRACTIONS),
            ("first person", FIRST_PERSON),
            ("second person", SECOND_PERSON),
            ("filler", FILLER),
            ("rhetorical question", QUESTION),
            ("exclamation", EXCLAIM),
        ):
            for match in pattern.finditer(line):
                problems.append(f"{path}:{number}: {label}: {match.group(0)!r}")
    return problems


def main(argv: list[str]) -> int:
    paths = argv[1:] or sorted(
        path
        for path in glob.glob("docs/**/*.md", recursive=True)
        if not path.endswith(".zh.md") and os.path.basename(path) not in EXCLUDED
    )
    problems = []
    for path in paths:
        problems.extend(check(path))
    for problem in problems:
        print(problem)
    print(f"\n{len(problems)} informal markers in {len(paths)} files")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))