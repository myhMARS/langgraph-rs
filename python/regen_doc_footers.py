"""Regenerate every page footer so it continues with the next entries in the sidebar.

`mkdocs.yml` owns the page order; a footer that recommends different pages than the sidebar is what
readers notice first. This script rewrites each "Next steps" / "下一步" section from the nav itself:
the next three entries, their sidebar labels, and the target page's own subtitle as the description.

Run it after changing the nav:

    python python/regen_doc_footers.py
"""

from __future__ import annotations

import io
import os
import re
import sys

NAV_ENTRY = re.compile(r"^(\s*)- ([^:\n]+): ([A-Za-z0-9_\-/]+\.md)\s*$")
SECTION = re.compile(r"^  - ([^:\n]+):\s*$")
TRANSLATION = re.compile(r"^ {12}([^:\n]+): (.+)$")
SUBTITLE = re.compile(r'<p class="subtitle">(.*?)</p>')

FOOTER_EN = "## Next steps"
FOOTER_ZH = "## 下一步"

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MKDOCS = os.path.join(ROOT, "mkdocs.yml")
DOCS = os.path.join(ROOT, "docs")

TEXT = io.open(MKDOCS, encoding="utf-8").read()


def nav_entries() -> list[tuple[str, str]]:
    block = TEXT[TEXT.find("\nnav:"):]
    return [
        (match.group(2).strip(), match.group(3))
        for match in (NAV_ENTRY.match(line) for line in block.split("\n"))
        if match
    ]


def section_labels() -> dict[str, str]:
    """Map a group's index page to the group label ("Persistence", not "Overview")."""
    block = TEXT[TEXT.find("\nnav:"):]
    labels: dict[str, str] = {}
    pending: str | None = None
    for line in block.split("\n"):
        section = SECTION.match(line)
        if section:
            pending = section.group(1).strip()
            continue
        entry = NAV_ENTRY.match(line)
        if entry and pending:
            path = entry.group(3)
            if path.endswith("index.md") and entry.group(2).strip().lower() == "overview":
                labels[path] = pending
            pending = None
    return labels


def translations() -> dict[str, str]:
    block = TEXT[TEXT.find("nav_translations:"):]
    out: dict[str, str] = {}
    for line in block.split("\n"):
        match = TRANSLATION.match(line)
        if match:
            out[match.group(1).strip()] = match.group(2).strip()
    return out


ENTRIES = nav_entries()
ORDER = [path for _, path in ENTRIES]
LABELS = {path: label for label, path in ENTRIES}
SECTIONS = section_labels()
ZH = translations()


def subtitle_of(page: str, zh: bool) -> str:
    path = os.path.join(DOCS, page[:-3] + (".zh.md" if zh else ".md"))
    if not os.path.exists(path):
        return ""
    match = SUBTITLE.search(io.open(path, encoding="utf-8").read())
    return match.group(1).strip().rstrip("。.") if match else ""


def footer(page: str, zh: bool) -> str:
    heading = FOOTER_ZH if zh else FOOTER_EN
    position = ORDER.index(page)
    targets = ORDER[position + 1 : position + 4] or ["index.md"]
    lines = [heading, ""]
    for target in targets:
        base_label = SECTIONS.get(target, LABELS[target])
        label = ZH.get(base_label, base_label) if zh else base_label
        description = subtitle_of(target, zh)
        link = os.path.relpath(os.path.join(DOCS, target), os.path.dirname(os.path.join(DOCS, page)))
        suffix = f" — {description}" if description else ""
        lines.append(f"- [{label}]({link.replace(chr(92), '/')}){suffix}")
    return "\n".join(lines) + "\n"


def rewrite(page: str) -> bool:
    changed = False
    for zh in (False, True):
        path = os.path.join(DOCS, page[:-3] + (".zh.md" if zh else ".md"))
        if not os.path.exists(path):
            continue
        text = io.open(path, encoding="utf-8").read()
        cuts = [index for index in (text.find(FOOTER_EN), text.find(FOOTER_ZH)) if index >= 0]
        head = text[: min(cuts)] if cuts else text
        new = head.rstrip("\n") + "\n\n" + footer(page, zh)
        if new != text:
            io.open(path, "w", encoding="utf-8", newline="\n").write(new)
            changed = True
    return changed


def main() -> int:
    changed = 0
    for _, page in ENTRIES:
        if page == "index.md":
            continue
        if rewrite(page):
            changed += 1
    print(f"footers rewritten: {changed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())