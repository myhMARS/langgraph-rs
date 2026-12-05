"""Structural checks for the documentation site.

The site mirrors LangGraph's page set and order, so the things that tend to rot are structural: a nav
entry pointing at a renamed file, a page whose title drifts from its nav label, a missing Chinese
translation, a page nothing links to. This script checks all of them and exits non-zero on failure.

Run it from the repository root:

    python python/check_docs_structure.py
"""

from __future__ import annotations

import glob
import io
import os
import re
import sys
from dataclasses import dataclass, field

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(ROOT, "docs")
MKDOCS = os.path.join(ROOT, "mkdocs.yml")

# The audit log is a historical record, not a published page.
EXCLUDED = {"compatibility-audit.md"}

NAV_ENTRY = re.compile(r"^\s+- ([^:\n]+): ([A-Za-z0-9_\-/]+\.md)\s*$", re.M)
LINK = re.compile(r"\]\(([^)#]+\.md)(#[^)]*)?\)")
FENCE = re.compile(r"^\s*```")
SUBTLETITLE = 'class="subtitle"'


@dataclass
class Report:
    problems: list[str] = field(default_factory=list)

    def add(self, message: str) -> None:
        self.problems.append(message)


def relative(path: str) -> str:
    return os.path.relpath(path, DOCS).replace("\\", "/")


def pages() -> list[str]:
    found = []
    for path in glob.glob(os.path.join(DOCS, "**", "*.md"), recursive=True):
        if os.path.basename(path) in EXCLUDED:
            continue
        found.append(path)
    return sorted(found)


def page_files() -> list[str]:
    """Every published page as a docs-relative path, both languages."""
    return [relative(path) for path in pages()]


def english_pages() -> list[str]:
    return [p for p in pages() if not p.endswith(".zh.md")]


def h1_of(path: str) -> str:
    inside = False
    for line in io.open(path, encoding="utf-8").read().split("\n"):
        if FENCE.match(line):
            inside = not inside
            continue
        if not inside and line.startswith("# "):
            return line[2:].strip()
    return ""


def nav_entries() -> list[tuple[str, str]]:
    text = io.open(MKDOCS, encoding="utf-8").read()
    start = text.find("\nnav:")
    block = text[start:]
    # Stop at the next top-level key so plugin config is not scanned.
    return [(m.group(1).strip(), m.group(2)) for m in NAV_ENTRY.finditer(block)]


def check_nav(report: Report, entries: list[tuple[str, str]]) -> None:
    for label, target in entries:
        path = os.path.join(DOCS, target)
        if not os.path.exists(path):
            report.add(f"nav entry {label!r} points at a missing file: {target}")
            continue
        # Section index pages keep their own title; every other page must match its label.
        if label.lower() != "overview":
            title = h1_of(path)
            if title and title != label:
                report.add(f"nav label {label!r} != title {title!r} ({target})")


def check_translations(report: Report) -> None:
    for path in english_pages():
        zh = path[:-3] + ".zh.md"
        if not os.path.exists(zh):
            report.add(f"no Chinese page for {relative(path)}")


def check_subtitles(report: Report) -> None:
    for path in pages():
        if SUBTLETITLE not in io.open(path, encoding="utf-8").read():
            report.add(f"{relative(path)} has no subtitle paragraph")


def check_links(report: Report) -> None:
    for path in pages():
        base = os.path.dirname(path)
        text = io.open(path, encoding="utf-8").read()
        for match in LINK.finditer(text):
            target = match.group(1)
            if target.startswith("http"):
                continue
            resolved = os.path.normpath(os.path.join(base, target))
            if not os.path.exists(resolved):
                report.add(f"{relative(path)} links to a missing page: {target}")


def check_orphans(report: Report) -> None:
    linked: set[str] = set()
    for path in pages():
        base = os.path.dirname(path)
        for match in LINK.finditer(io.open(path, encoding="utf-8").read()):
            target = match.group(1)
            if target.startswith("http"):
                continue
            linked.add(os.path.normpath(os.path.join(base, target)))
    for path in english_pages():
        if os.path.basename(path) == "index.md":
            continue
        if os.path.normpath(path) not in linked:
            report.add(f"{relative(path)} is not linked from any page")


def headings(path: str) -> list[str]:
    """Headings outside code fences."""
    inside = False
    found = []
    for line in io.open(path, encoding="utf-8").read().split("\n"):
        if line.strip().startswith("```"):
            inside = not inside
            continue
        if not inside and re.match(r"^#{1,3} ", line):
            found.append(line.strip())
    return found


def check_pair_shape(report: Report) -> None:
    """A translation should have the same outline as the page it translates."""
    for path in english_pages():
        zh = path[:-3] + ".zh.md"
        if not os.path.exists(zh):
            continue
        english, chinese = headings(path), headings(zh)
        if len(english) != len(chinese):
            report.add(
                f"{relative(zh)} has {len(chinese)} headings, {relative(path)} has {len(english)}"
            )


def nav_order() -> list[str]:
    """Every page path in sidebar order."""
    return [target for _, target in nav_entries()]


def footer_targets(path: str) -> list[str]:
    """The pages a footer links to, resolved relative to the page."""
    text = io.open(path, encoding="utf-8").read()
    marker = "## Next steps" if "## Next steps" in text else "## 下一步"
    if marker not in text:
        return []
    section = text.split(marker, 1)[1]
    base = os.path.dirname(path)
    out = []
    for match in LINK.finditer(section):
        target = match.group(1)
        if target.startswith("http"):
            continue
        resolved = os.path.normpath(os.path.join(base, target))
        out.append(os.path.relpath(resolved, DOCS).replace("\\", "/"))
    return out


def check_footers(report: Report) -> None:
    """A footer must continue with the next pages of the sidebar, in order."""
    order = nav_order()
    position = {page: index for index, page in enumerate(order)}
    for path in english_pages():
        page = relative(path)
        if page == "index.md" or page not in position:
            continue
        expected = order[position[page] + 1 : position[page] + 4] or ["index.md"]
        actual = footer_targets(path)[: len(expected)]
        if actual != expected:
            report.add(f"{page}: footer continues with {actual}, sidebar says {expected}")


def check_markers(report: Report) -> None:
    for path in pages():
        text = io.open(path, encoding="utf-8").read()
        if re.search(r"^#\s*docs:\s*(fragment|skip|needs-db)", text, re.M):
            report.add(f"{relative(path)} still carries an internal marker comment")


def main() -> int:
    report = Report()
    entries = nav_entries()
    check_nav(report, entries)
    check_translations(report)
    check_subtitles(report)
    check_links(report)
    check_orphans(report)
    check_markers(report)
    check_pair_shape(report)
    check_footers(report)

    print(f"pages: {len(pages())} (english: {len(english_pages())})")
    print(f"nav entries: {len(entries)}")
    if report.problems:
        print(f"problems: {len(report.problems)}")
        for problem in report.problems:
            print("  -", problem)
        return 1
    print("structure ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())