# Diagram toolkit

Every diagram on the documentation site is an inline SVG generated from a JSON spec in
[`specs/`](specs/), drawn with the `.dg-*` classes in `docs/stylesheets/extra.css`. One asset serves
both the English and the Chinese page, and it follows the light and dark palette without a second
file.

```text
tools/diagrams/build_svg.py        spec -> SVG renderer (the only code)
tools/diagrams/specs/*.json        one file per diagram, reviewed in diffs
tools/diagrams/i18n/zh.json        every diagram string, English -> 简体中文
docs/snippets/diagrams/*.svg       generated output for the English pages
docs/snippets/diagrams/*.zh.svg    generated output for the Chinese pages
```

## Two languages, one spec

Each spec renders **twice**: `<name>.svg` for the English page and `<name>.zh.svg` for its Chinese
counterpart. The geometry is written once; only the text differs, and it is looked up in
`i18n/zh.json`:

```json
{
  "one write per step, latest wins": "每步一次写入，最后一次胜出",
  "merge writes": "合并写入"
}
```

Rules:

- **Every string in a spec must have an entry.** `build_svg.py --check-i18n` fails otherwise, so a
  new label cannot silently publish in English on the Chinese site. Identifiers are mapped to
  themselves (`"StateGraph": "StateGraph"`, `"START": "START"`).
- **A spec may override a shared translation** with its own `"zh": {...}` block, for a word that
  means something different in that diagram.
- **Chinese text wraps by character.** A token wider than its card is broken between characters
  rather than overflowing; the build warns if the text needs more lines than the card has room for.
- The Chinese page includes the translated variant, the English page the base one, and
  `check_docs_diagrams.py` enforces the pairing.

`python tools/diagrams/merge_i18n.py` assembles a dictionary from translated parts, and
`python tools/docs/use_translated_diagrams.py` points every Chinese page at the translated asset.

## Why generated SVG

- **It renders.** The site loaded no Mermaid runtime, so the `/```mermaid` blocks that used to be
  the diagrams published as raw code.
- **It is consistent.** Cards, tones, connectors and type sizes come from one stylesheet, so fifty
  pages share one visual language.
- **It follows the theme.** No colour is baked into a spec; every fill and stroke reads a
  `--dg-*` custom property that changes with `[data-md-color-scheme]`.
- **It is localisable.** The SVG carries only language-neutral labels (`start`, `compile()`,
  `checkpoint`), and the caption lives in the page, translated like any other prose.
- **It is diffable.** A spec is a few dozen numbers and words; a review can see a card move.

## Everyday commands

```powershell
python tools/diagrams/build_svg.py            # regenerate every SVG from its spec
python tools/diagrams/build_svg.py --check    # fail if an SVG is stale (CI runs this)
python tools/diagrams/build_svg.py --view tools/diagrams/specs/graph-build-pipeline.json
python python/check_docs_diagrams.py          # specs, snippet references, figures, captions
```

`--no-prune` keeps SVGs whose spec is not written yet; use it only while several authors work in
parallel.

## Including a diagram

The English page includes the base asset, the Chinese page the `.zh.svg` variant; the caption is
ordinary prose and is translated like any other paragraph.

```markdown
<figure class="dg">
--8<-- "snippets/diagrams/graph-build-pipeline.svg"
<figcaption><strong>Figure 1.</strong> One sentence naming what the picture shows.</figcaption>
</figure>
```

```markdown
<figure class="dg">
--8<-- "snippets/diagrams/graph-build-pipeline.zh.svg"
<figcaption><strong>图 1。</strong>用一句话说明这张图画了什么。</figcaption>
</figure>
```

Rules checked by `python/check_docs_diagrams.py`:

- the snippet path exists and matches a generated SVG;
- a Chinese page includes the `.zh.svg` variant, an English page the base one;
- every base SVG has a Chinese twin that really contains Chinese text;
- the include sits inside `<figure class="dg">` and has a `<figcaption>`;
- every generated SVG is included somewhere (no dead assets);
- no shape or label escapes the canvas, and every class used has a rule in the stylesheet;
- no page keeps a `/```mermaid` block.

## Spec reference

| Key | Meaning |
|---|---|
| `width`, `height` | Canvas in px. Use 960 wide; height is whatever the content needs. |
| `title` | Accessible description of the whole figure (`<title>`). |
| `elements[]` | Paint order: later elements sit on top. |

### `card`

| Field | Default | Meaning |
|---|---|---|
| `x`, `y`, `w`, `h` | — | Geometry. `rx` is fixed at 10. |
| `title` | `""` | Card heading, wrapped to the card width. |
| `sub` | `""` | Secondary text; `\n` starts a new line. |
| `tone` | `neutral` | `neutral`, `brand` (indigo), `teal` (nodes), `amber` (routing), `rose` (failure), `violet` (persistence). |
| `mono` | `false` | Render the title in the code face — use for identifiers. |
| `dashed` | `false` | Dotted border for sentinels (`START`, `END`) and paused states. |
| `accent` | `true` | Coloured bar along the top edge; off for neutral cards. |
| `align` | `left` | `left`, `center`, `right`. |
| `lines` | `[]` | Extra `name, value` rows in the code face. |

### Other elements

| Type | Fields |
|---|---|
| `label` | `x`, `y`, `text`, `kind` (`label`/`sub`/`title`/`mono`), `anchor` (`start`/`middle`/`end`) |
| `pill` | `x`, `y`, `text`, `tone` — a rounded tag, auto-sized |
| `lane` | `x`, `y`, `w`, `h`, `label` — a dashed panel behind a group of cards |
| `badge` | `x`, `y`, `text` — a numbered step circle |
| `arrow` | `points` (a polyline), `tone`, `dashed`, `label`, `label_at` (0–1) |
| `curve` | `start`, `c1`, `c2`, `end` — a cubic Bézier, for hand-tuned flows |

Arrows are polylines with rounded corners; give three or more points for an elbow route.

## Layout rules that keep diagrams legible

- Canvas 960 wide, 20 px side margins, content inside `20 … 940`.
- One title line plus one subtitle line needs 62–78 px of card height; three text lines need about
  100 px; leave at least 12 px below the last line.
- 24–40 px between cards in a row, 24–40 px between rows.
- Nine cards is the practical maximum; split the diagram instead of shrinking the type.
- Use one tone per meaning within a diagram, and the same tone for the same meaning across pages.

Two specs worth copying from: `specs/graph-build-pipeline.json` (columns, a fan-in, a closing lane)
and `specs/super-step-runtime.json` (a lane with parallel cards, converging arrows, a side branch).

## Adding a diagram: the whole loop

1. Write `specs/<name>.json`.
2. Add a `zh` entry to `i18n/zh.json` for every string in the spec — `build_svg.py --check-i18n`
   lists what is missing.
3. Run `python tools/diagrams/build_svg.py`; it writes `<name>.svg` and `<name>.zh.svg`.
4. Include `<name>.svg` in the English page and `<name>.zh.svg` in the Chinese one, each with its
   own caption.
5. Run `python python/check_docs_diagrams.py`, `python tools/diagrams/build_svg.py --check-i18n`
   and `python -m mkdocs build --strict -q`.
6. Look at the page once in light and once in dark mode.