"""Regenerate the per-page "Next steps" footers from the sidebar order.

Every page on the site ends with three links that continue the sidebar: `mkdocs.yml`
says which pages follow, and `python/check_docs_structure.py` fails if a footer
disagrees. Reordering the navigation therefore means rewriting every footer. This
script does that mechanically and keeps the hand-written descriptions that already
exist, so a reorder does not flatten the prose.

    python tools/docs/sync_footers.py            # rewrite the footers that are out of date
    python tools/docs/sync_footers.py --check    # report drift, exit non-zero

Descriptions are collected from every footer on the site, so a description written
for one page's footer follows that page wherever it moves. A page with no stored
description falls back to its subtitle line, and is reported so it can be polished.
"""

from __future__ import annotations

import argparse
import io
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DOCS = os.path.join(ROOT, "docs")
MKDOCS = os.path.join(ROOT, "mkdocs.yml")

EN_MARKER = "## Next steps"
ZH_MARKER = "## 下一步"
# Both spellings name the footer: an English page may be translated into a Chinese one whose
# heading is 下一步, and a Chinese page may still carry an English footer from an earlier pass.
FOOTER_MARKERS = (EN_MARKER, ZH_MARKER)
# The JSON itself is the source of truth for nav order: one script reads both files.
sys.path.insert(0, os.path.join(ROOT, "python"))
from check_docs_structure import nav_entries, page_files, relative  # noqa: E402

BULLET = re.compile(r"^\s*-\s+\[(?P<label>[^\]]+)\]\((?P<target>[^)]+)\)\s*[—–-]\s*(?P<desc>.+)$")
LINKS_ONLY = re.compile(r"^\s*-\s+\[(?P<label>[^\]]+)\]\((?P<target>[^)]+)\)\s*$")
FENCE = re.compile(r"^\s*```")


def sections(text: str) -> list[tuple[str, int, int]]:
    """(heading, start, end) for every H2, excluding fences."""
    inside = False
    marks: list[tuple[str, int]] = []
    offset = 0
    for line in text.split("\n"):
        if FENCE.match(line):
            inside = not inside
        elif not inside and line.startswith("## "):
            marks.append((line[3:].strip(), offset))
        offset += len(line) + 1
    return [
        (name, start, marks[i + 1][1] if i + 1 < len(marks) else len(text))
        for i, (name, start) in enumerate(marks)
    ]


def footer_block(text: str) -> tuple[str, str, str] | None:
    """(marker, before, section) for the footer section, if the page has one."""
    # A page saved without a trailing newline would otherwise keep its old footer forever.
    if not text.endswith("\n"):
        text += "\n"
    for marker in FOOTER_MARKERS:
        position = text.find("\n" + marker)
        if position < 0:
            if text.startswith(marker):
                return marker, "", text
            continue
        return marker, text[: position + 1], text[position + 1 :]
    return None


def bullet_entries(section: str) -> list[tuple[str, str]]:
    """(target path relative to docs, description) for the footer bullets."""
    found = []
    for line in section.split("\n"):
        match = BULLET.match(line) or LINKS_ONLY.match(line)
        if not match:
            continue
        target = match.group("target")
        if target.startswith("http"):
            continue
        description = (match.groupdict().get("desc") or "").strip()
        found.append((target, description))
    return found


def resolve(page: str, target: str) -> str:
    """A footer link as a docs-relative page path."""
    base = os.path.dirname(os.path.join(DOCS, page))
    return os.path.relpath(os.path.normpath(os.path.join(base, target)), DOCS).replace("\\", "/")


def link_from(page: str, target: str) -> str:
    """A relative link from `page` to the docs-relative `target`."""
    base = os.path.dirname(os.path.join(DOCS, page))
    return os.path.relpath(os.path.join(DOCS, target), base).replace("\\", "/")


def subtitle_of(page: str) -> str:
    text = io.open(os.path.join(DOCS, page), encoding="utf-8").read()
    match = re.search(r'<p class="subtitle">(.*?)</p>', text, re.S)
    if not match:
        return ""
    summary = re.sub(r"<[^>]+>", "", match.group(1)).strip()
    return summary.rstrip(".")


def labels() -> dict[str, str]:
    """docs-relative page path -> English sidebar label."""
    return {target: label for label, target in nav_entries()}


def zh_labels_from_config() -> dict[str, str]:
    """docs-relative page path -> Chinese sidebar label, from the i18n plugin config."""
    text = io.open(MKDOCS, encoding="utf-8").read()
    start = text.find("nav_translations:")
    if start < 0:
        return {}
    lines = text[start:].split("\n")[1:]
    translations: dict[str, str] = {}
    for line in lines:
        if not line.startswith("            "):
            break
        body = line.strip()
        if not body or ":" not in body:
            continue
        english, chinese = body.split(":", 1)
        translations[english.strip()] = chinese.strip()
    return {
        target: translations.get(label, label)
        for label, target in nav_entries()
    }


def descriptions(pages: list[str]) -> dict[str, str]:
    """The best description available for each page, gathered from every footer."""
    pool: dict[str, str] = {}
    for page in pages:
        text = io.open(os.path.join(DOCS, page), encoding="utf-8").read()
        block = footer_block(text)
        if not block:
            continue
        for target, description in bullet_entries(block[2]):
            if not description:
                continue
            resolved = resolve(page, target)
            if page.endswith(".zh.md"):
                pool.setdefault(resolved, description)
            else:
                pool[resolved] = description
    return pool


def zh_descriptions(pages: list[str]) -> dict[str, str]:
    pool: dict[str, str] = {}
    for page in pages:
        if not page.endswith(".zh.md"):
            continue
        text = io.open(os.path.join(DOCS, page), encoding="utf-8").read()
        block = footer_block(text)
        if not block:
            continue
        for target, description in bullet_entries(block[2]):
            if description:
                pool.setdefault(resolve(page, target), description)
    return pool


def render(page: str, targets: list[str], labels_for_page: dict[str, str],
           en_desc: dict[str, str], zh_desc: dict[str, str],
           page_subtitles: dict[str, str]) -> str:
    chinese = page.endswith(".zh.md")
    title = "下一步" if chinese else "Next steps"
    lines = [f"## {title}", ""]
    for target in targets:
        label = labels_for_page.get(target) or page_subtitles.get(target) or target
        description = (zh_desc if chinese else en_desc).get(target)
        if not description:
            description = page_subtitles.get(target, "")
        link = link_from(page, target)
        lines.append(f"- [{label}]({link}) — {description}".rstrip())
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)

    order = [target for _, target in nav_entries()]
    all_pages_ = page_files()
    english = [page for page in all_pages_ if not page.endswith(".zh.md")]
    chinese = [page for page in all_pages_ if page.endswith(".zh.md")]

    en_desc = descriptions(english)
    zh_desc = zh_descriptions(chinese)
    en_labels = {target: label for label, target in nav_entries()}
    zh_labels = zh_labels_from_config()
    page_subtitles = {page: subtitle_of(page) for page in english}
    # Chinese footers follow the English page's structure, so read the subtitle of the pair.
    zh_subtitles = {
        page: page_subtitles.get(page[: -len(".zh.md")] + ".md", "")
        for page in chinese
    }

    missing = sorted(page for page in english if page not in en_desc)
    stale: list[str] = []
    written = 0
    for page in all_pages_:
        if not page.endswith(".md"):
            continue
        # The landing page closes with "Verification", not a chain into the sidebar.
        if page in {"index.md", "index.zh.md"}:
            continue
        if page.endswith(".zh.md"):
            english_page = page[: -len(".zh.md")] + ".md"
        else:
            english_page = page
        if english_page not in order:
            continue
        position = order.index(english_page)
        next_targets = order[position + 1 : position + 4] or ["index.md"]
        path = os.path.join(DOCS, page)
        text = io.open(path, encoding="utf-8").read()
        block = footer_block(text)
        body = block[1] if block else text
        labels_for_page = zh_labels if page.endswith(".zh.md") else en_labels
        subtitles = zh_subtitles if page.endswith(".zh.md") else page_subtitles
        fresh = render(page, next_targets, labels_for_page, en_desc, zh_desc, subtitles)
        updated = body.rstrip("\n") + "\n\n" + fresh
        if updated == text:
            continue
        if args.check:
            stale.append(page)
            continue
        io.open(path, "w", encoding="utf-8", newline="\n").write(updated)
        written += 1

    if args.check and stale:
        for page in stale:
            print(f"error: {page} footer is out of date with the sidebar", file=sys.stderr)
        return 1
    print(f"footers: {written} rewritten, {len(all_pages_)} pages")
    if missing:
        print(f"note: {len(missing)} pages had no stored description and use their subtitle:")
        for page in missing:
            print(f"  - {page}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))