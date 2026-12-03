"""Check the voice of the Chinese pages.

The Chinese pages follow the same register as the English ones: declarative prose, no second-person
address, no conversational particles, no hedges. This script reports every marker with its location.
"""

from __future__ import annotations

import glob
import io
import os
import re
import sys

MARKERS = [
    ("second person", re.compile("你|您")),
    # `一下` is also part of `下一步`, which is a heading and is stripped before matching.
    ("colloquial particle", re.compile("一下|吧[，。]|呢[，。？]|嘛|啦|呗")),
    ("hedge", re.compile("其实|基本上|实际上|当然|显然|说实话|反正|大概|差不多")),
    ("filler verb", re.compile("搞定|弄好|搞一|看一下|试一试|试试看|之类的|什么的|等等")),
    ("causal filler", re.compile("所以说|也就是说吧|的话就")),
]

EXCLUDED = {"compatibility-audit.md"}
FOOTER_HEADINGS = {"## 下一步", "## Next steps"}


def prose_lines(path: str):
    inside = False
    for number, line in enumerate(io.open(path, encoding="utf-8").read().split("\n"), start=1):
        stripped = line.strip()
        if stripped.startswith("```"):
            inside = not inside
            continue
        if inside or not stripped:
            continue
        if stripped.startswith(("|", "#", "!!!", "???")):
            continue
        text = re.sub(r"`[^`]*`", "", stripped)
        text = re.sub(r"\[[^\]]*\]\([^)]*\)", "", text)
        text = text.replace("下一步", "")
        yield number, text


def check(path: str) -> list[str]:
    problems = []
    for number, line in prose_lines(path):
        for label, pattern in MARKERS:
            for match in pattern.finditer(line):
                problems.append(f"{path}:{number}: {label}: {match.group(0)!r}")
    return problems


def main(argv: list[str]) -> int:
    paths = argv[1:] or sorted(
        path
        for path in glob.glob("docs/**/*.md", recursive=True)
        if path.endswith(".zh.md") and os.path.basename(path) not in EXCLUDED
    )
    problems = []
    for path in paths:
        problems.extend(check(path))
    for problem in problems:
        print(problem)
    print(f"\n{len(problems)} colloquial markers in {len(paths)} files")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))