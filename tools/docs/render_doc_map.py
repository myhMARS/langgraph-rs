"""Regenerate the landing page's documentation map from the sidebar.

The home page used to carry a hand-maintained markdown table of every page; it drifted
from the navigation on the first reorder. This script derives the map from `mkdocs.yml`
instead, grouped exactly like the sidebar, so the two cannot disagree.

    python tools/docs/render_doc_map.py           # rewrite the map in index.md / index.zh.md
    python tools/docs/render_doc_map.py --check   # report drift, exit non-zero

The generated block is fenced by `<!-- docs-map:start -->` / `<!-- docs-map:end -->`, so
prose around it stays hand-written.
"""

from __future__ import annotations

import argparse
import io
import os
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DOCS = os.path.join(ROOT, "docs")
sys.path.insert(0, os.path.join(ROOT, "python"))
sys.path.insert(0, os.path.join(ROOT, "tools", "docs"))

from check_docs_structure import relative, english_pages, h1_of  # noqa: E402
from sync_footers import descriptions, zh_descriptions, zh_labels_from_config, subtitle_of  # noqa: E402

BLOCK_START = "<!-- docs-map:start -->"
BLOCK_END = "<!-- docs-map:end -->"


class _ConfigLoader(yaml.SafeLoader):
    """SafeLoader that tolerates MkDocs' `!!python/name:` markdown plugins."""


def _unknown_tag(loader: yaml.SafeLoader, suffix: str, node: yaml.Node):
    return suffix


_ConfigLoader.add_multi_constructor("tag:yaml.org,2002:python/name:", _unknown_tag)


def nav_groups() -> list[tuple[str, list[tuple[str, list[str]]]]]:
    """(group, [(subgroup or "", [page, ...])]) in sidebar order."""
    config = yaml.load(io.open(os.path.join(ROOT, "mkdocs.yml"), encoding="utf-8").read(), Loader=_ConfigLoader)

    def walk(entries: list) -> tuple[list[str], list[tuple[str, list[str]]]]:
        pages: list[str] = []
        groups: list[tuple[str, list[str]]] = []
        for entry in entries:
            for label, value in entry.items():
                if isinstance(value, str):
                    if value.endswith(".md"):
                        pages.append(value)
                    continue
                nested_pages, nested_groups = walk(value)
                if nested_pages:
                    groups.append((label, nested_pages))
                groups.extend(nested_groups)
        return pages, groups

    tree: list[tuple[str, list[tuple[str, list[str]]]]] = []
    for item in config["nav"]:
        for label, value in item.items():
            if isinstance(value, str):
                if value.endswith(".md"):
                    tree.append((label, [("", [value])]))
                continue
            pages, groups = walk(value)
            entries: list[tuple[str, list[str]]] = []
            if pages:
                entries.append(("", pages))
            entries.extend(groups)
            tree.append((label, entries))
    return tree


def link_from(page: str, target: str) -> str:
    base = os.path.dirname(os.path.join(DOCS, page))
    return os.path.relpath(os.path.join(DOCS, target), base).replace("\\", "/")


def render(tree, labels: dict[str, str], desc: dict[str, str], subtitles: dict[str, str]) -> str:
    lines = [BLOCK_START, ""]
    for group, entries in tree:
        # The landing page is its own group and is already the page you are reading.
        visible = [target for _, pages in entries for target in pages if target not in {"index.md", "index.zh.md"}]
        if not visible:
            continue
        lines.append(f"### {labels.get(group, group)}")
        lines.append("")
        for sub, pages in entries:
            if sub:
                lines.append(f"*{labels.get(sub, sub)}*")
                lines.append("")
            for target in pages:
                if target in {"index.md", "index.zh.md"}:
                    continue
                label = labels.get(target, target)
                text = desc.get(target) or subtitles.get(target, "") or ""
                lines.append(f"- **[{label}]({link_from('index.md', target)})** — {text}")
            lines.append("")
    lines.append(BLOCK_END)
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)

    tree = nav_groups()
    english = sorted(relative(path) for path in english_pages() if not path.endswith(".zh.md"))
    en_desc = descriptions(english)
    zh_desc = zh_descriptions([page[: -len(".md")] + ".zh.md" for page in english])
    subtitles = {page: subtitle_of(page) for page in english}
    en_labels: dict[str, str] = {}
    for group, entries in tree:
        en_labels.setdefault(group, group)
        for sub, pages in entries:
            if sub:
                en_labels.setdefault(sub, sub)
            for target in pages:
                en_labels.setdefault(target, h1_of(os.path.join(DOCS, target)) or target)
    zh_labels = zh_labels_from_config()

    stale: list[str] = []
    for page, labels, desc in (
        ("index.md", en_labels, en_desc),
        ("index.zh.md", zh_labels, zh_desc),
    ):
        path = os.path.join(DOCS, page)
        text = io.open(path, encoding="utf-8").read()
        if BLOCK_START not in text or BLOCK_END not in text:
            stale.append(f"{page} has no {BLOCK_START} … {BLOCK_END} block")
            continue
        before, rest = text.split(BLOCK_START, 1)
        _, after = rest.split(BLOCK_END, 1)
        # Compose deterministically: heading, blank line, the whole fenced block, blank line, tail.
        block = render(tree, labels, desc, subtitles).rstrip("\n")
        tail = after.strip("\n")
        updated = before.rstrip("\n") + "\n\n" + block + "\n"
        if tail:
            updated += "\n" + tail + "\n"
        if updated == text:
            continue
        if args.check:
            stale.append(f"{page} documentation map is out of date")
            continue
        io.open(path, "w", encoding="utf-8", newline="\n").write(updated)
        print(f"wrote docs/{page}")

    if args.check:
        for problem in stale:
            print(f"error: {problem}", file=sys.stderr)
        return 1 if stale else 0
    print(f"documentation map: {len(stale)} problems")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))


