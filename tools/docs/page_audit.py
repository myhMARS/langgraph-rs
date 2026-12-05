"""Report the shape of every documentation page: length, figures, tables, sections.

The rewrite is meant to make every page carry a definition, a picture of the mechanism, prose
that walks through the code, the decisions as tables, and the traps. This prints a table so a
reviewer can see at a glance which pages are still thin, which have no figure, and which have
not grown. It does not fail the build; it is a working tool.

    python tools/docs/page_audit.py                  # every English page
    python tools/docs/page_audit.py docs/guides      # one subtree
    python tools/docs/page_audit.py --sort figures   # sort by figure count
    python tools/docs/page_audit.py --csv            # machine-readable
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DOCS = os.path.join(ROOT, "docs")

FENCE = re.compile(r"^```", re.M)
WORDS = re.compile(r"[A-Za-z][A-Za-z'-]+")
CJK = re.compile(r"[\u4e00-\u9fff]")
INCLUDE = re.compile(r'--8<--\s+"snippets/diagrams/[^"]+\.svg"')
TABLE_ROW = re.compile(r"^\|")
HEADING = re.compile(r"^(#{2,3})\s+(.+)$", re.M)
MUST_HAVE = {"Common pitfalls", "Next steps"}
# Meta pages: the landing page closes with its verification section, a contributor guide with its
# house rules. A pitfalls table would be artificial on both.
EXEMPT = {"index.md", "index.zh.md", "contributing/index.md", "contributing/index.zh.md",
          "comparison/index.md", "comparison/index.zh.md"}


def prose(text: str) -> str:
    """The text outside fenced code blocks."""
    out = []
    inside = False
    for line in text.split("\n"):
        if line.strip().startswith("```"):
            inside = not inside
            continue
        if not inside:
            out.append(line)
    return "\n".join(out)


def audit(path: str) -> dict[str, object]:
    text = io.open(path, encoding="utf-8").read()
    body = prose(text)
    rows = sum(1 for line in body.split("\n") if TABLE_ROW.match(line.strip()))
    headings = [title.strip() for _, title in HEADING.findall(body)]
    page = os.path.relpath(path, DOCS).replace("\\", "/")
    required = {"Next steps"} if page in EXEMPT else MUST_HAVE
    return {
        "page": page,
        "lines": len(text.split("\n")),
        "words": len(WORDS.findall(body)),
        "cjk": len(CJK.findall(body)),
        "figures": len(INCLUDE.findall(text)),
        "tables": rows,
        "sections": len(headings),
        "mermaid": len(re.findall(r"^```mermaid", text, re.M)),
        "missing": ",".join(sorted(must for must in required if must not in headings)),
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", help="subtrees or files (default: the whole docs tree)")
    parser.add_argument("--sort", default="figures", help="figures, words, lines, tables or page")
    parser.add_argument("--csv", action="store_true")
    parser.add_argument("--zh", action="store_true", help="include the Chinese pages")
    args = parser.parse_args(argv)

    roots = args.paths or [DOCS]
    files: list[str] = []
    for root in roots:
        target = root if os.path.isabs(root) else os.path.join(ROOT, root)
        if os.path.isfile(target):
            files.append(target)
            continue
        for directory, _, names in os.walk(target):
            for name in sorted(names):
                if not name.endswith(".md"):
                    continue
                if name == "compatibility-audit.md":
                    continue
                if name.endswith(".zh.md") and not args.zh:
                    continue
                files.append(os.path.join(directory, name))

    records = [audit(path) for path in sorted(files)]
    key = args.sort
    if key in {"figures", "words", "lines", "tables", "sections", "cjk", "mermaid"}:
        records.sort(key=lambda row: (row[key], row["page"]))
    else:
        records.sort(key=lambda row: row["page"])

    if args.csv:
        writer = csv.DictWriter(sys.stdout, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
        return 0

    header = f"{'page':58} {'lines':>5} {'words':>6} {'figs':>4} {'tables':>6} {'sects':>5} {'mmd':>3}  missing"
    print(header)
    print("-" * len(header))
    for row in records:
        print(
            f"{row['page']:58} {row['lines']:>5} {row['words']:>6} {row['figures']:>4} "
            f"{row['tables']:>6} {row['sections']:>5} {row['mermaid']:>3}  {row['missing']}"
        )
    pages = len(records)
    figures = sum(row["figures"] for row in records)
    mermaid = sum(row["mermaid"] for row in records)
    thin = [row["page"] for row in records if row["figures"] == 0]
    print()
    print(f"{pages} pages, {figures} figures, {mermaid} mermaid blocks, {len(thin)} pages without a figure")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))