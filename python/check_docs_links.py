"""Check the documentation's links: every relative target exists, every anchor resolves.

`mkdocs build --strict` fails on a link to a *page that is not in the nav*, but it happily publishes a
link to a file that does not exist and an anchor that names no heading. This walks `docs/**/*.md` and
checks both, using the same slugify rules MkDocs applies to headings.

    python python/check_docs_links.py
    python python/check_docs_links.py --list     # print every link that was checked
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import unicodedata
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DOCS = os.path.join(ROOT, "docs")

FENCE = re.compile(r"^```.*?^```", re.M | re.S)
INLINE_CODE = re.compile(r"`[^`\n]*`")
LINK = re.compile(r"(?<!\!)\[(?P<label>[^\]]*)\]\((?P<target>[^)\s]+)(?:\s+\"[^\"]*\")?\)")
HEADING = re.compile(r"^(?P<hashes>#{1,6})\s+(?P<title>.+?)\s*#*\s*$", re.M)

try:
    from markdown.extensions.toc import slugify
except ModuleNotFoundError:  # pragma: no cover - markdown ships with MkDocs

    def slugify(value: str, separator: str, unicode: bool = False) -> str:  # type: ignore[misc]
        r"""Mirror `markdown.extensions.toc.slugify` when MkDocs' dependency is not installed.

        Without `unicode=True` the value is reduced to ASCII first, so a heading written in Chinese
        slugs to an empty anchor unless it declares `{#id}`. A fallback that keeps `\w` matching
        CJK would accept links MkDocs cannot resolve, so the CI (which installs no docs
        requirements) and a local checkout would disagree about the same page.
        """
        if not unicode:
            value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
        value = re.sub(r"[^\w\s-]", "", value).strip().lower()
        return re.sub(rf"[{re.escape(separator)}\s]+", separator, value)


def strip_code(text: str) -> str:
    """Ignore fenced blocks and inline code: a link inside code is not a link."""
    text = FENCE.sub("", text)
    return INLINE_CODE.sub("", text)


def anchors(path: str) -> set[str]:
    text = strip_code(open(path, encoding="utf-8").read())
    found: set[str] = set()
    for match in HEADING.finditer(text):
        title = match.group("title")
        # MkDocs renders the heading text, then slugs it; inline code and emphasis are stripped.
        cleaned = re.sub(r"[`*_]", "", title)
        found.add(slugify(cleaned, "-"))
    return found


def resolve(source: str, target: str) -> tuple[str, str]:
    """Return (path, fragment) for a relative target, or ('', '') for an external one."""
    parts = urllib.parse.urlsplit(target)
    if parts.scheme or parts.netloc or target.startswith(("mailto:", "tel:", "#!")):
        return "", ""
    fragment = parts.fragment
    path = urllib.parse.unquote(parts.path)
    if not path:  # a same-page anchor
        return source, fragment
    candidate = os.path.normpath(os.path.join(os.path.dirname(source), path))
    if os.path.isdir(candidate):
        candidate = os.path.join(candidate, "index.md")
    return candidate, fragment


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="print every checked link")
    args = parser.parse_args(argv)

    pages = sorted(
        os.path.join(directory, name)
        for directory, _, files in os.walk(DOCS)
        for name in files
        if name.endswith(".md")
    )
    failing: list[str] = []
    checked = 0
    cache: dict[str, set[str]] = {}

    for page in pages:
        text = strip_code(open(page, encoding="utf-8").read())
        for match in LINK.finditer(text):
            target = match.group("target")
            path, fragment = resolve(page, target)
            if not path:
                continue
            checked += 1
            relative_page = os.path.relpath(page, ROOT)
            if not os.path.exists(path):
                failing.append(f"{relative_page}: missing file for {target}")
                continue
            if args.list:
                print(f"  {relative_page}: {target}")
            if fragment and path.endswith(".md"):
                if path not in cache:
                    cache[path] = anchors(path)
                if fragment not in cache[path]:
                    target_page = os.path.relpath(path, DOCS)
                    failing.append(f"{relative_page}: no heading for anchor #{fragment} in {target_page}")

    for line in failing:
        print(f"FAIL {line}")
    print(f"{checked} relative links checked, {len(failing)} broken")
    return 1 if failing else 0


if __name__ == "__main__":
    sys.exit(main())