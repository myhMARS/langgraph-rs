"""Build the inline-SVG diagrams used across the documentation site.

Why a generator instead of hand-written SVG: the site has one design language
(rounded cards, four accent families, hairline connectors) and it has to stay
consistent across fifty pages and two languages. Drawing every diagram by hand
drifts immediately. This module turns a small, declarative spec — the same shape
as the JSON files under `tools/diagrams/specs/` — into an SVG that only uses the
`.dg-*` classes from `docs/stylesheets/extra.css`, so the result follows the
light and dark palette automatically and needs no per-diagram styling.

Usage:

    python tools/diagrams/build_svg.py                # every spec -> docs/snippets/diagrams
    python tools/diagrams/build_svg.py --check        # fail if an output is stale
    python tools/diagrams/build_svg.py --view specs/graph-api.json   # print the SVG

The spec format is documented in `tools/diagrams/README.md`.
"""

from __future__ import annotations

import argparse
import json
import math
import pathlib
import re
import sys
import unicodedata
from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

ROOT = pathlib.Path(__file__).resolve().parents[2]
SPECS = pathlib.Path(__file__).resolve().parent / "specs"
OUT = ROOT / "docs" / "snippets" / "diagrams"

# --- typography -------------------------------------------------------------
# The CSS sets title 14px / sub 11.5px / label 10px / chip 10px. The widths below
# are the average advance per character at those sizes for the Inter-like stack,
# measured generously so wrapped text never overflows its card.
TITLE_SIZE = 14
SUB_SIZE = 11.5
LABEL_SIZE = 10
CHIP_SIZE = 10
MONO_SIZE = 11.5

TONES = {"neutral", "brand", "teal", "amber", "rose", "violet"}

# Layout problems worth reporting: text that had to be cut to fit its card, and cards whose
# content runs past the bottom edge. Collected while rendering and printed by `main`.
WARNINGS: list[str] = []


def measure(text: str, size: float, weight: str = "regular") -> float:
    """Rough advance width of `text` at `size` px."""
    factor = {"regular": 0.50, "medium": 0.52, "bold": 0.56}[weight]
    total = 0.0
    for char in text:
        if unicodedata.east_asian_width(char) in {"W", "F"}:
            total += size  # CJK glyphs are square
        elif char in " .,:;|!()[]{}/-":
            total += size * 0.33
        elif char.isupper():
            total += size * 0.62
        else:
            total += size * factor
    return total


def wrap(text: str, size: float, width: float, weight: str = "regular") -> list[str]:
    """Greedy word wrap that respects explicit `\\n` breaks.

    Chinese has no spaces between words, so a "word" there is the whole paragraph. When a single
    token is wider than the line, it is split between characters rather than let it overflow.
    """
    lines: list[str] = []
    for paragraph in str(text).split("\n"):
        words = paragraph.split(" ")
        current = ""
        for word in words:
            candidate = f"{current} {word}".strip()
            if current and measure(candidate, size, weight) > width:
                lines.append(current)
                current = word
            else:
                current = candidate
            while measure(current, size, weight) > width:
                # Break the over-wide token at the last character that still fits.
                cut = len(current)
                while cut > 1 and measure(current[:cut], size, weight) > width:
                    cut -= 1
                lines.append(current[:cut])
                current = current[cut:]
        lines.append(current)
    return [line for line in lines if line != ""] or [""]


def esc(text: Any) -> str:
    return (
        str(text)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def num(value: float) -> str:
    """Trim trailing zeros so the SVG stays readable."""
    if abs(value - round(value)) < 0.01:
        return str(int(round(value)))
    return f"{value:.2f}".rstrip("0").rstrip(".")


def tone(cls: str, tone_name: str | None, prefix: str = "dg-card") -> str:
    """`dg-card` + tone suffix, e.g. `dg-card dg-card-brand`."""
    if not tone_name or tone_name == "neutral":
        return cls
    if tone_name not in TONES:
        raise ValueError(f"unknown tone {tone_name!r}")
    return f"{cls} {cls}-{tone_name}"


# --- geometry ---------------------------------------------------------------


@dataclass
class Box:
    x: float
    y: float
    w: float
    h: float

    @property
    def right(self) -> float:
        return self.x + self.w

    @property
    def bottom(self) -> float:
        return self.y + self.h

    @property
    def cx(self) -> float:
        return self.x + self.w / 2

    @property
    def cy(self) -> float:
        return self.y + self.h / 2

    def anchor(self, side: str, offset: float = 0.0) -> tuple[float, float]:
        """A point on the box edge; `offset` slides along that edge."""
        if side == "left":
            return self.x, self.cy + offset
        if side == "right":
            return self.right, self.cy + offset
        if side == "top":
            return self.cx + offset, self.y
        if side == "bottom":
            return self.cx + offset, self.bottom
        if side == "center":
            return self.cx, self.cy
        raise ValueError(f"unknown side {side!r}")


# --- elements ---------------------------------------------------------------


@dataclass
class Card:
    x: float
    y: float
    w: float
    h: float
    title: str = ""
    sub: str = ""
    tone: str = "neutral"
    mono: bool = False
    dashed: bool = False
    accent: bool = True
    align: str = "left"
    lines: list[tuple[str, str]] = field(default_factory=list)

    def render(self) -> str:
        box = Box(self.x, self.y, self.w, self.h)
        classes = tone("dg-card", self.tone)
        if self.dashed:
            classes += " dg-card-dashed"
        parts = [
            f'<rect class="{classes}" x="{num(self.x)}" y="{num(self.y)}" '
            f'width="{num(self.w)}" height="{num(self.h)}" rx="10"/>'
        ]
        if self.accent and self.tone != "neutral":
            parts.append(
                f'<rect class="dg-rule-{self.tone}" x="{num(self.x + 12)}" '
                f'y="{num(self.y)}" width="42" height="3" rx="1.5"/>'
            )
        pad = 14
        inner = self.w - pad * 2
        anchor = "start"
        tx = self.x + pad
        if self.align == "center":
            anchor, tx = "middle", box.cx
        elif self.align == "right":
            anchor, tx = "end", box.right - pad

        body: list[str] = []
        if self.title:
            cls = "dg-mono" if self.mono else "dg-title"
            size = MONO_SIZE if self.mono else TITLE_SIZE
            rows = wrap(self.title, size, inner, "bold")
            if len(rows) > 2:
                WARNINGS.append(
                    f"title needs {len(rows)} lines in {self.w}x{self.h}: {self.title!r}"
                )
            rows = rows[:2]
            first = self.y + (24 if not self.sub else 22)
            for index, row in enumerate(rows):
                body.append(
                    f'<text class="{cls}" x="{num(tx)}" y="{num(first + index * 15)}" '
                    f'text-anchor="{anchor}">{esc(row)}</text>'
                )
            last_title = first + (len(rows) - 1) * 15
        else:
            last_title = self.y + 10
        if self.sub:
            rows = wrap(self.sub, SUB_SIZE, inner)
            start = (last_title + 17) if self.title else (self.y + 25)
            capacity = int((self.y + self.h - start) // 14) + 1
            if len(rows) > capacity:
                WARNINGS.append(
                    f"subtitle needs {len(rows)} lines but {capacity} fit in {self.w}x{self.h}: "
                    f"{self.sub!r}"
                )
            for index, row in enumerate(rows):
                body.append(
                    f'<text class="dg-sub" x="{num(tx)}" y="{num(start + index * 14)}" '
                    f'text-anchor="{anchor}">{esc(row)}</text>'
                )
        y = last_title
        for name, value in self.lines:
            body.append(
                f'<text class="dg-mono" x="{num(tx)}" y="{num(y + 20)}" '
                f'text-anchor="{anchor}">{esc(name)}</text>'
            )
            if value:
                body.append(
                    f'<text class="dg-sub" x="{num(tx + measure(name, MONO_SIZE) + 12)}" '
                    f'y="{num(y + 20)}">{esc(value)}</text>'
                )
            y += 18
        return "\n  ".join(parts + body)


@dataclass
class Pill:
    x: float
    y: float
    text: str
    tone: str = "neutral"
    h: float = 22
    pad: float = 12

    @property
    def w(self) -> float:
        return round(measure(self.text, CHIP_SIZE, "bold") + self.pad * 2)

    @property
    def box(self) -> Box:
        return Box(self.x, self.y, self.w, self.h)

    def render(self) -> str:
        fill = f"dg-pill-{self.tone}" if self.tone != "neutral" else "dg-pill-neutral"
        text = f"dg-chip-{self.tone}" if self.tone != "neutral" else "dg-chip-neutral"
        return (
            f'<rect class="{fill}" x="{num(self.x)}" y="{num(self.y)}" '
            f'width="{num(self.w)}" height="{num(self.h)}" rx="{num(self.h / 2)}"/>\n  '
            f'<text class="dg-chip {text}" x="{num(self.box.cx)}" '
            f'y="{num(self.box.cy + 3.5)}" text-anchor="middle">{esc(self.text)}</text>'
        )


@dataclass
class Label:
    x: float
    y: float
    text: str
    anchor: str = "start"
    kind: str = "label"  # label | sub | title | mono

    def render(self) -> str:
        cls = {"label": "dg-label", "sub": "dg-sub", "title": "dg-title", "mono": "dg-mono"}[self.kind]
        return (
            f'<text class="{cls}" x="{num(self.x)}" y="{num(self.y)}" '
            f'text-anchor="{self.anchor}">{esc(self.text)}</text>'
        )


@dataclass
class Lane:
    x: float
    y: float
    w: float
    h: float
    label: str = ""

    def render(self) -> str:
        parts = [
            f'<rect class="dg-lane" x="{num(self.x)}" y="{num(self.y)}" '
            f'width="{num(self.w)}" height="{num(self.h)}" rx="12"/>'
        ]
        if self.label:
            parts.append(
                f'<text class="dg-label" x="{num(self.x + 16)}" '
                f'y="{num(self.y + 22)}">{esc(self.label)}</text>'
            )
        return "\n  ".join(parts)


@dataclass
class Badge:
    x: float
    y: float
    text: str
    r: float = 11

    def render(self) -> str:
        return (
            f'<circle class="dg-step" cx="{num(self.x)}" cy="{num(self.y)}" r="{num(self.r)}"/>\n  '
            f'<text class="dg-step-text" x="{num(self.x)}" y="{num(self.y + 0.5)}">{esc(self.text)}</text>'
        )


def rounded_path(points: Sequence[tuple[float, float]], radius: float = 12) -> str:
    """A polyline through `points` with rounded corners."""
    if len(points) < 2:
        raise ValueError("a path needs at least two points")
    d = [f"M{num(points[0][0])} {num(points[0][1])}"]
    for index in range(1, len(points) - 1):
        prev, here, nxt = points[index - 1], points[index], points[index + 1]
        # unit vectors in and out of the corner
        in_len = math.dist(prev, here) or 1.0
        out_len = math.dist(here, nxt) or 1.0
        r = min(radius, in_len / 2, out_len / 2)
        before = (
            here[0] + (prev[0] - here[0]) / in_len * r,
            here[1] + (prev[1] - here[1]) / in_len * r,
        )
        after = (
            here[0] + (nxt[0] - here[0]) / out_len * r,
            here[1] + (nxt[1] - here[1]) / out_len * r,
        )
        d.append(f"L{num(before[0])} {num(before[1])}")
        d.append(
            f"Q{num(here[0])} {num(here[1])} {num(after[0])} {num(after[1])}"
        )
    d.append(f"L{num(points[-1][0])} {num(points[-1][1])}")
    return " ".join(d)


@dataclass
class Arrow:
    points: list[tuple[float, float]]
    tone: str = "neutral"
    dashed: bool = False
    radius: float = 12
    label: str = ""
    label_at: float = 0.5  # 0..1 along the polyline

    def marker_id(self) -> str:
        return f"dg-head-{self.tone}-{'d' if self.dashed else 's'}"

    def render(self) -> str:
        classes = "dg-link"
        if self.tone != "neutral":
            classes += f" dg-link-{self.tone}"
        if self.dashed:
            classes += " dg-link-dashed"
        d = rounded_path(self.points, self.radius)
        parts = [f'<path class="{classes}" d="{d}" marker-end="url(#{self.marker_id()})"/>']
        if self.label:
            x, y = self.point_at(self.label_at)
            parts.append(
                f'<text class="dg-sub" x="{num(x)}" y="{num(y - 6)}" '
                f'text-anchor="middle">{esc(self.label)}</text>'
            )
        return "\n  ".join(parts)

    def point_at(self, fraction: float) -> tuple[float, float]:
        lengths = [
            math.dist(self.points[i], self.points[i + 1])
            for i in range(len(self.points) - 1)
        ]
        target = sum(lengths) * min(max(fraction, 0.0), 1.0)
        walked = 0.0
        for index, length in enumerate(lengths):
            if walked + length >= target:
                ratio = (target - walked) / (length or 1.0)
                (x1, y1), (x2, y2) = self.points[index], self.points[index + 1]
                return x1 + (x2 - x1) * ratio, y1 + (y2 - y1) * ratio
            walked += length
        return self.points[-1]


# --- diagram ----------------------------------------------------------------


@dataclass
class Diagram:
    width: int = 960
    height: int = 420
    title: str = ""
    elements: list[Any] = field(default_factory=list)

    def label(self, x: float, y: float, text: str, anchor: str = "start", kind: str = "label") -> "Diagram":
        self.elements.append(Label(x, y, text, anchor, kind))
        return self

    def card(self, x: float, y: float, w: float, h: float, title: str = "", sub: str = "",
             tone: str = "neutral", mono: bool = False, dashed: bool = False,
             accent: bool = True, align: str = "left", lines: Iterable[tuple[str, str]] | None = None) -> "Diagram":
        self.elements.append(
            Card(x, y, w, h, title, sub, tone, mono, dashed, accent, align,
                 list(lines or []))
        )
        return self

    def pill(self, x: float, y: float, text: str, tone: str = "neutral") -> "Diagram":
        self.elements.append(Pill(x, y, text, tone))
        return self

    def lane(self, x: float, y: float, w: float, h: float, label: str = "") -> "Diagram":
        self.elements.append(Lane(x, y, w, h, label))
        return self

    def badge(self, x: float, y: float, text: str) -> "Diagram":
        self.elements.append(Badge(x, y, text))
        return self

    def arrow(self, points: Iterable[tuple[float, float]], tone: str = "neutral",
              dashed: bool = False, label: str = "", label_at: float = 0.5,
              radius: float = 12) -> "Diagram":
        self.elements.append(Arrow(list(points), tone, dashed, radius, label, label_at))
        return self

    # Common routes ---------------------------------------------------------

    def link(self, src: Box, dst: Box, src_side: str = "right", dst_side: str = "left",
             tone: str = "neutral", dashed: bool = False, label: str = "",
             via: Iterable[tuple[float, float]] = (), curve: bool = False) -> "Diagram":
        """Connect two boxes, routed through any explicit `via` points."""
        start = src.anchor(src_side)
        end = dst.anchor(dst_side)
        points = [start, *via, end]
        if curve and len(points) == 2:
            (x1, y1), (x2, y2) = points
            dx = (x2 - x1) / 2
            return self.arrow_curve((x1, y1), (dx, 0), (dx, 0), (x2, y2), tone, dashed, label)
        return self.arrow(points, tone, dashed, label)

    def arrow_curve(self, start: tuple[float, float], c1: tuple[float, float],
                    c2: tuple[float, float], end: tuple[float, float],
                    tone: str = "neutral", dashed: bool = False, label: str = "") -> "Diagram":
        self.elements.append(Curve(start, c1, c2, end, tone, dashed, label))
        return self

    def render(self) -> str:
        markers: dict[str, str] = {}
        body: list[str] = []
        for element in self.elements:
            body.append(element.render())
            if isinstance(element, (Arrow, Curve)):
                marker_id = element.marker_id()
                if marker_id not in markers:
                    head = "dg-arrow" + (
                        f" dg-arrow-{element.tone}" if element.tone != "neutral" else ""
                    )
                    markers[marker_id] = (
                        f'<marker id="{marker_id}" viewBox="0 0 10 10" refX="8.5" refY="5" '
                        f'markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
                        f'<path class="{head}" d="M0,1 L9,5 L0,9 Z"/></marker>'
                    )

        defs = ""
        if markers:
            defs = "\n  <defs>\n    " + "\n    ".join(markers.values()) + "\n  </defs>"
        title = f"\n  <title>{esc(self.title)}</title>" if self.title else ""
        return (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {self.width} {self.height}" '
            f'role="img" preserveAspectRatio="xMidYMid meet">{title}{defs}\n  '
            + "\n  ".join(body)
            + "\n</svg>\n"
        )


@dataclass
class Curve:
    start: tuple[float, float]
    c1: tuple[float, float]
    c2: tuple[float, float]
    end: tuple[float, float]
    tone: str = "neutral"
    dashed: bool = False
    label: str = ""

    def marker_id(self) -> str:
        return f"dg-head-{self.tone}-{'d' if self.dashed else 's'}"

    def render(self) -> str:
        classes = "dg-link"
        if self.tone != "neutral":
            classes += f" dg-link-{self.tone}"
        if self.dashed:
            classes += " dg-link-dashed"
        (x1, y1), (dx1, dy1), (dx2, dy2), (x2, y2) = self.start, self.c1, self.c2, self.end
        d = (
            f"M{num(x1)} {num(y1)} "
            f"C{num(x1 + dx1)} {num(y1 + dy1)} {num(x2 + dx2)} {num(y2 + dy2)} "
            f"{num(x2)} {num(y2)}"
        )
        parts = [f'<path class="{classes}" d="{d}" marker-end="url(#{self.marker_id()})"/>']
        if self.label:
            mx = (x1 + x2) / 2
            my = (y1 + y2) / 2
            parts.append(
                f'<text class="dg-sub" x="{num(mx)}" y="{num(my - 8)}" '
                f'text-anchor="middle">{esc(self.label)}</text>'
            )
        return "\n  ".join(parts)


# --- spec loading -----------------------------------------------------------
# The spec is JSON so a diagram can be reviewed in a diff and written by anyone.
# Element order inside `elements` is the paint order.


# --- translation ------------------------------------------------------------
# A diagram is drawn once per language. Every text string in a spec is looked up in the
# locale dictionary (`i18n/<locale>.json`); a string that is missing there is a coverage
# error rather than a silent English fallback, except for the identifiers the dictionary
# maps to themselves (`StateGraph`, `compile()`, `START`, …).
#
# A spec may also carry a `"zh": {...}` block to override a shared translation where the
# meaning differs in context.

I18N = pathlib.Path(__file__).resolve().parent / "i18n"
LOCALES = ("zh",)


def _identity(text: str) -> str:
    return text


def load_dictionary(locale: str) -> dict[str, str]:
    path = I18N / f"{locale}.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def translator(locale: str, overrides: dict[str, str] | None = None):
    """A lookup that prefers the spec's own override, then the shared dictionary."""
    dictionary = load_dictionary(locale)

    def tr(text: str) -> str:
        if not text:
            return text
        if overrides and text in overrides:
            return overrides[text]
        return dictionary.get(text, text)

    return tr


def translatable_strings(spec: dict[str, Any]) -> list[str]:
    """Every user-visible string in a spec, in document order."""
    found: list[str] = []
    if spec.get("title"):
        found.append(spec["title"])
    for el in spec.get("elements", []):
        for key in ("title", "sub", "text", "label"):
            if el.get(key):
                found.append(str(el[key]))
        for name, value in el.get("lines", []) or []:
            found.extend([str(name), str(value)])
    return found


def build(spec: dict[str, Any], tr=_identity) -> Diagram:
    diagram = Diagram(
        width=int(spec.get("width", 960)),
        height=int(spec.get("height", 420)),
        title=tr(spec.get("title", "")),
    )
    for el in spec.get("elements", []):
        kind = el["type"]
        if kind == "card":
            diagram.card(
                el["x"], el["y"], el["w"], el["h"],
                title=tr(el.get("title", "")),
                sub=tr(el.get("sub", "")),
                tone=el.get("tone", "neutral"),
                mono=el.get("mono", False),
                dashed=el.get("dashed", False),
                accent=el.get("accent", True),
                align=el.get("align", "left"),
                lines=[(tr(name), tr(value)) for name, value in (el.get("lines") or [])] or None,
            )
        elif kind == "lane":
            diagram.lane(el["x"], el["y"], el["w"], el["h"], tr(el.get("label", "")))
        elif kind == "label":
            diagram.label(el["x"], el["y"], tr(el["text"]), el.get("anchor", "start"), el.get("kind", "label"))
        elif kind == "pill":
            diagram.pill(el["x"], el["y"], tr(el["text"]), el.get("tone", "neutral"))
        elif kind == "badge":
            diagram.badge(el["x"], el["y"], str(el["text"]))
        elif kind == "arrow":
            diagram.arrow(
                [tuple(point) for point in el["points"]],
                tone=el.get("tone", "neutral"),
                dashed=el.get("dashed", False),
                label=tr(el.get("label", "")),
                label_at=el.get("label_at", 0.5),
                radius=el.get("radius", 12),
            )
        elif kind == "curve":
            diagram.arrow_curve(
                tuple(el["start"]), tuple(el["c1"]), tuple(el["c2"]), tuple(el["end"]),
                tone=el.get("tone", "neutral"),
                dashed=el.get("dashed", False),
                label=tr(el.get("label", "")),
            )
        else:
            raise ValueError(f"unknown element type {kind!r}")
    return diagram


def render_pair(spec: dict[str, Any]) -> dict[str, str]:
    """`{filename: svg}` for the default locale plus one file per translated locale."""
    files = {"default": build(spec).render()}
    for locale in LOCALES:
        overrides = spec.get(locale) or {}
        if not (I18N / f"{locale}.json").exists() and not overrides:
            continue
        files[locale] = build(spec, translator(locale, overrides)).render()
    return files


def check_coverage(specs: list[pathlib.Path]) -> list[str]:
    """Report spec strings that have no entry in a locale dictionary."""
    problems: list[str] = []
    for locale in LOCALES:
        dictionary = load_dictionary(locale)
        if not dictionary:
            problems.append(f"i18n/{locale}.json is missing")
            continue
        missing: set[str] = set()
        for path in specs:
            spec = json.loads(path.read_text(encoding="utf-8"))
            overrides = spec.get(locale) or {}
            for text in translatable_strings(spec):
                if text not in dictionary and text not in overrides:
                    missing.add(text)
        for text in sorted(missing):
            problems.append(f"no {locale} translation for {text!r}")
    return problems


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify the outputs are current")
    parser.add_argument("--check-i18n", action="store_true",
                        help="verify every diagram string has a translation")
    parser.add_argument("--no-prune", action="store_true",
                        help="leave SVGs whose spec has not been written yet (parallel authors)")
    parser.add_argument("--view", type=pathlib.Path, help="print the SVG for one spec")
    args = parser.parse_args(argv)

    if args.view:
        sys.stdout.write(build(json.loads(args.view.read_text(encoding="utf-8"))).render())
        return 0

    specs = sorted(SPECS.glob("*.json"))
    if args.check_i18n:
        problems = check_coverage(specs)
        for problem in problems:
            print(f"error: {problem}", file=sys.stderr)
        if problems:
            print(f"{len(problems)} untranslated diagram strings", file=sys.stderr)
            return 1
        print(f"diagram text: {len(specs)} specs fully translated")
        return 0

    OUT.mkdir(parents=True, exist_ok=True)
    known = {f"{path.stem}.svg" for path in SPECS.glob("*.json")}
    for locale in LOCALES:
        known |= {f"{path.stem}.{locale}.svg" for path in SPECS.glob("*.json")}
    stale: list[str] = []
    written = 0
    for spec_path in specs:
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        for suffix, rendered in render_pair(spec).items():
            name = f"{spec_path.stem}.svg" if suffix == "default" else f"{spec_path.stem}.{suffix}.svg"
            target = OUT / name
            if target.exists() and target.read_text(encoding="utf-8") == rendered:
                continue
            if args.check:
                stale.append(f"{spec_path.name} is stale ({target.name})")
                continue
            target.write_text(rendered, encoding="utf-8", newline="\n")
            written += 1
            print(f"wrote {target.relative_to(ROOT)}")

    # A removed spec should not leave an orphan SVG behind. Parallel authors can turn this
    # off while a page references an SVG whose spec has not been written yet.
    for svg in OUT.glob("*.svg"):
        if svg.name not in known:
            stale.append(f"{svg.name} has no spec")
            if not args.check and not args.no_prune:
                svg.unlink()
                print(f"removed orphan {svg.relative_to(ROOT)}")

    if args.check and stale:
        for problem in stale:
            print(f"error: {problem}", file=sys.stderr)
        return 1
    for warning in WARNINGS:
        print(f"warning: {warning}", file=sys.stderr)
    if args.check:
        print(f"diagrams: {len(specs)} specs, {len(known)} assets, all current")
    else:
        print(f"diagrams: {len(specs)} specs, {len(known)} assets, {written} written")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))