# Diagram toolkit

Every diagram on the documentation site is an inline SVG generated from a JSON spec in
[`specs/`](specs/), drawn with the `.dg-*` classes in `docs/stylesheets/extra.css`. One asset serves
both the English and the Chinese page, and it follows the light and dark palette without a second
file.

```text
tools/diagrams/build_svg.py        spec -> SVG renderer (the only code)
tools/diagrams/specs/*.json        one file per diagram, reviewed in diffs
docs/snippets/diagrams/*.svg       generated output, included by the pages
```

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

```markdown
<figure class="dg">
--8<-- "snippets/diagrams/graph-build-pipeline.svg"
<figcaption><strong>Figure 1.</strong> One sentence naming what the picture shows.</figcaption>
</figure>
```

Rules checked by `python/check_docs_diagrams.py`:

- the snippet path exists and matches a generated SVG;
- the include sits inside `<figure class="dg">` and has a `<figcaption>`;
- every generated SVG is included somewhere (no dead assets);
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
2. Run `python tools/diagrams/build_svg.py`.
3. Include the SVG in the English page and its Chinese twin, with a translated caption.
4. Run `python python/check_docs_diagrams.py` and `python -m mkdocs build --strict -q`.
5. Look at the page once in light and once in dark mode.