"""Validate the documentation's diagrams.

The site draws its diagrams with `tools/diagrams/build_svg.py`: a JSON spec becomes an
inline SVG that the pages include with `pymdownx.snippets`. Each spec renders twice — the
base `<name>.svg` for the English pages, `<name>.zh.svg` for the Chinese ones, with the text
looked up in `tools/diagrams/i18n/zh.json`. Nothing in that chain is checked by MkDocs, so a
typo in a spec name, a spec edited without rebuilding, a Chinese page still pointing at the
English asset, or a deleted snippet would publish as a blank space or a raw `--8<--` line.

This checks the whole chain:

1. every spec builds and renders both variants to the SVGs on disk (`build --check`);
2. every `--8<-- "snippets/diagrams/*.svg"` reference points at a file that exists;
3. a Chinese page includes the `.zh.svg` variant and an English page the base one;
4. every base SVG has a Chinese twin, and the twin really contains Chinese text;
5. every included diagram sits inside a `<figure class="dg">` with a `<figcaption>`;
6. a diagram that no page includes is reported (it is either dead or forgotten);
7. no shape or label escapes the canvas, and every class has a rule in the stylesheet;
8. no page still carries a Mermaid block, because the site loads no Mermaid runtime.

    python python/check_docs_diagrams.py
    python python/check_docs_diagrams.py --list    # print every reference
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DOCS = os.path.join(ROOT, "docs")
DIAGRAMS = os.path.join(DOCS, "snippets", "diagrams")
BUILDER = os.path.join(ROOT, "tools", "diagrams", "build_svg.py")

INCLUDE = re.compile(r'--8<--\s+"(?P<path>snippets/diagrams/[^"]+\.svg)"')
FIGURE = re.compile(r"<figure class=\"dg\">(?P<body>.*?)</figure>", re.S)
MERMAID = re.compile(r"^```mermaid\s*$", re.M)

VIEWBOX = re.compile(r'viewBox="0 0 (?P<w>\d+) (?P<h>\d+)"')
RECT = re.compile(r'<rect[^>]*x="(?P<x>[-\d.]+)"[^>]*y="(?P<y>[-\d.]+)"[^>]*width="(?P<w>[-\d.]+)"[^>]*height="(?P<h>[-\d.]+)"')
CIRCLE = re.compile(r'<circle[^>]*cx="(?P<x>[-\d.]+)"[^>]*cy="(?P<y>[-\d.]+)"[^>]*r="(?P<r>[-\d.]+)"')
TEXT = re.compile(r'<text[^>]*x="(?P<x>[-\d.]+)"[^>]*y="(?P<y>[-\d.]+)"')
CLASS_ATTR = re.compile(r'class="(?P<names>[^"]+)"')
CSS_SELECTOR = re.compile(r"\.([A-Za-z][A-Za-z0-9_-]*)")
CJK = re.compile(r"[\u4e00-\u9fff]")
STYLESHEET = os.path.join(DOCS, "stylesheets", "extra.css")


def pages() -> list[str]:
    found = []
    for directory, _, files in os.walk(DOCS):
        for name in sorted(files):
            if name.endswith(".md"):
                found.append(os.path.join(directory, name))
    return found


def check_builder() -> list[str]:
    """Specs and rendered SVGs agree."""
    result = subprocess.run(
        [sys.executable, BUILDER, "--check"],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    if result.returncode == 0:
        return []
    return [line.strip() for line in (result.stderr or result.stdout).splitlines() if line.strip()]


def known_classes() -> set[str]:
    """Class names the diagram stylesheet defines."""
    if not os.path.exists(STYLESHEET):
        return set()
    return set(CSS_SELECTOR.findall(open(STYLESHEET, encoding="utf-8").read()))


def check_classes(path: str, defined: set[str]) -> list[str]:
    """A class with no rule in the stylesheet renders with SVG defaults — black."""
    problems: list[str] = []
    name = os.path.basename(path)
    text = open(path, encoding="utf-8").read()
    for attribute in CLASS_ATTR.finditer(text):
        for token in attribute.group("names").split():
            if token.startswith("dg-") and token not in defined:
                problems.append(f"{name}: class {token} has no rule in extra.css")
    return problems


def check_bounds(path: str) -> list[str]:
    """Every shape and label inside the canvas, with a small bleed for strokes."""
    problems: list[str] = []
    text = open(path, encoding="utf-8").read()
    match = VIEWBOX.search(text)
    if not match:
        return [f"{os.path.basename(path)}: no viewBox"]
    width, height = int(match.group("w")), int(match.group("h"))
    bleed = 6  # arrow heads and card shadows sit a few pixels outside their geometry
    name = os.path.basename(path)
    for rect in RECT.finditer(text):
        right = float(rect.group("x")) + float(rect.group("w"))
        bottom = float(rect.group("y")) + float(rect.group("h"))
        if float(rect.group("x")) < -bleed or float(rect.group("y")) < -bleed:
            problems.append(f"{name}: a rect starts outside the canvas at {rect.group('x')},{rect.group('y')}")
        if right > width + bleed or bottom > height + bleed:
            problems.append(f"{name}: a rect ends outside the canvas at {round(right)},{round(bottom)}")
    for circle in CIRCLE.finditer(text):
        radius = float(circle.group("r"))
        if float(circle.group("x")) - radius < -bleed or float(circle.group("y")) - radius < -bleed:
            problems.append(f"{name}: a circle starts outside the canvas")
        if float(circle.group("x")) + radius > width + bleed or float(circle.group("y")) + radius > height + bleed:
            problems.append(f"{name}: a circle ends outside the canvas")
    for label in TEXT.finditer(text):
        if float(label.group("y")) > height + bleed:
            problems.append(f"{name}: a label sits below the canvas at y={label.group('y')}")
        if float(label.group("x")) > width + bleed:
            problems.append(f"{name}: a label sits right of the canvas at x={label.group('x')}")
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="print every diagram reference")
    args = parser.parse_args(argv)

    problems = check_builder()
    used: dict[str, int] = {}
    figures = 0

    for path in pages():
        relative = os.path.relpath(path, ROOT).replace("\\", "/")
        chinese = relative.endswith(".zh.md")
        text = open(path, encoding="utf-8").read()
        if MERMAID.search(text):
            problems.append(f"{relative}: still carries a ```mermaid block")
        references = list(INCLUDE.finditer(text))
        for match in references:
            target = os.path.join(DOCS, match.group("path"))
            name = os.path.basename(match.group("path"))
            used[name] = used.get(name, 0) + 1
            if not os.path.exists(target):
                problems.append(f"{relative}: includes a missing diagram {match.group('path')}")
            # A Chinese page draws the translated asset, an English page the base one.
            translated = ".zh.svg" in name
            if chinese and not translated:
                problems.append(
                    f"{relative}: a Chinese page must include the {name[:-4]}.zh.svg variant"
                )
            if not chinese and translated:
                problems.append(
                    f"{relative}: an English page must not include the translated {name}"
                )
            if args.list:
                print(f"  {relative} -> {name}")

        # Every included diagram should be inside a captioned figure.
        for figure in FIGURE.finditer(text):
            figures += 1
            body = figure.group("body")
            if "--8<--" not in body:
                problems.append(f"{relative}: a <figure class=\"dg\"> includes no diagram")
            if "<figcaption>" not in body:
                problems.append(f"{relative}: a diagram figure has no <figcaption>")
        for match in references:
            start = match.start()
            opening = text.rfind("<figure", 0, start)
            closing = text.rfind("</figure>", 0, start)
            if opening < 0 or opening < closing:
                problems.append(
                    f"{relative}: diagram {os.path.basename(match.group('path'))} "
                    "is not wrapped in <figure class=\"dg\">"
                )

    if os.path.isdir(DIAGRAMS):
        defined = known_classes()
        names = sorted(os.listdir(DIAGRAMS))
        translated_names = {name for name in names if name.endswith(".zh.svg")}
        for name in names:
            if not name.endswith(".svg"):
                continue
            path = os.path.join(DIAGRAMS, name)
            problems.extend(check_bounds(path))
            problems.extend(check_classes(path, defined))
            if name not in used:
                problems.append(f"docs/snippets/diagrams/{name} is not included by any page")
            if not name.endswith(".zh.svg"):
                twin = f"{name[:-4]}.zh.svg"
                if twin not in translated_names:
                    problems.append(f"docs/snippets/diagrams/{name} has no Chinese twin ({twin})")
            else:
                base = name[: -len(".zh.svg")] + ".svg"
                if base not in names:
                    problems.append(f"docs/snippets/diagrams/{name} has no English original ({base})")
                if not CJK.search(open(path, encoding="utf-8").read()):
                    problems.append(f"docs/snippets/diagrams/{name} carries no Chinese text")

    print(f"diagrams: {figures} figures, {len(used)} used")
    for problem in problems:
        print(f"  - {problem}")
    if problems:
        print(f"problems: {len(problems)}")
        return 1
    print("structure ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())