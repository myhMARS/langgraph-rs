# Documentation enrichment brief

This file is the shared standard for the work that rewrites the `langgraph-rs` documentation
site (in `docs/`). Read it fully before touching a page. It captures what the site is for, the
shape every page should have, the diagram toolkit, and the checks that must pass.

---

## 1. Goal

The site currently describes *what exists* in short, abstract prose. The rewrite makes every page
feel like the official LangGraph documentation: a definition first, a picture of the mechanism,
prose and code that go step by step, the decisions as tables, the traps called out, and a clean
hand-off to the next page.

Concretely every page must end up with:

- **A richer body** — roughly 1.8–2.5× its current length, with no filler. More explanation of
  *why*, *when*, and *what goes wrong*; not more restatement.
- **At least one diagram** (most pages two or three) drawn with the SVG toolkit below, replacing
  the unrendered Mermaid blocks. Every existing ```` ```mermaid ```` block must be gone.
- **The same page in Chinese and English**, same headings, same structure, natural (not literal)
  Chinese prose.
- **Working code** — every Python snippet runs; every Rust snippet is copied from, or checked
  against, a compiled example in `examples/`.

The audience is a Python developer who knows LangGraph and wants the same thing in Rust, plus a
Rust developer using the crate directly. Say when something is Python-only, Rust-only, or shared.

---

## 2. Page recipe

Use this skeleton. Adapt section names to the page; keep the order and the spirit.

```markdown
# <Title>                      ⟵ must equal the sidebar label exactly

<p class="subtitle">One line, ends with a full stop, says what the page is for.</p>

Two or three sentences that define the topic and say when to use it. No heading above this.

## <The core idea>             ⟵ definition first, one sentence, then the diagram
<figure class="dg">
--8<-- "snippets/diagrams/<name>.svg"
<figcaption><strong>Figure 1.</strong> What the picture shows, in one sentence.</figcaption>
</figure>
Then read the diagram aloud in 2–4 sentences: what each part is, what moves, what stays.

## <How it works>              ⟵ the mechanics, numbered steps or a table
## <Code>                      ⟵ complete, runnable snippets that build up
## <Decision table>            ⟵ "which one do I use?" with a *choose when* column
## Common pitfalls             ⟵ 4–6 one-line traps, as a table or bullets
## Next steps                  ⟵ EXACTLY the last three sidebar pages, in order
```

Add sections **above** `## Next steps` only. That section must stay the last one on the page; the
three links in it must stay exactly as they are (they follow the sidebar order, and a checker
verifies it). If the page already has a "related pages" table, keep it as a normal section above
the footer.

Rules that the repository's checks enforce (do not fight them):

| Rule | Why |
|---|---|
| H1 equals the sidebar label (`mkdocs.yml`), except `index.md` pages titled `Overview` | `check_docs_structure.py` |
| English and Chinese pages have the **same number of headings**, in the same order | `check_pair_shape` |
| Every page has a `<p class="subtitle">…</p>` | `check_subtitles` |
| The **last section** is `## Next steps` (Chinese: `## 下一步`) with the next three sidebar pages, in order | `check_footers` |
| Every `[link](…md)` target exists; every page is linked from somewhere | `check_links`, `check_orphans` |
| No `<!-- docs: fragment|skip|needs-db -->` markers | `check_markers` |

Do **not** edit `mkdocs.yml`, `docs/index.md`, `docs/index.zh.md`, `docs/stylesheets/extra.css`,
or `tools/docs/sync_footers.py`. If a footer needs to change, say so in your final report.

### Editorial voice

The repository runs two tone checkers over the prose on every build
(`python/check_docs_tone.py`, `python/check_docs_tone_zh.py`). They scan every line that is not a
heading, a table row, an admonition marker, or inside a code fence — **including HTML such as
`<figcaption>`**. Run them before reporting:

```powershell
python python/check_docs_tone.py
python python/check_docs_tone_zh.py
```

They reject, in prose:

| Marker | Examples to avoid | Write instead |
|---|---|---|
| Contractions | don't, it's, you'll | do not, it is, you will (or drop the pronoun) |
| First person | we, our | the engine, this repository, the page |
| Second person | you, your (English); 你, 您 (Chinese) | the reader, imperative, or a passive |
| Filler | just, really, simply, basically, actually, obviously, quite | (delete) |
| Rhetorical questions | a sentence ending in `?` | a declarative sentence |
| Exclamation marks | `!` anywhere in prose | (delete) |
| Chinese colloquialisms | 一下, 吧, 呢, 嘛, 啦, 其实, 基本上, 当然, 显然, 大概 | (delete or rephrase) |

Headings, tables and code are exempt, so a heading may be a question and a cell may be informal —
but the prose around them may not.

Then, for readability:

- Definition first. Every `##` opens with one plain sentence that defines the noun before any
  code or list.
- Motivation goes in the page lead and the first sentence of a section — never a `## Why` section.
- Present tense, active voice. "The engine merges the writes", not "writes are merged".
- Short paragraphs (2–4 sentences), tables for decisions, numbered lists for sequences.
- Callouts sparingly, at most one or two per page, immediately after the thing they qualify:
  `!!! note "…"`, `!!! warning "…"`, `!!! tip "…"`.
- **Every claim must be true of this codebase.** Verify against the source in `src/`,
  `examples/`, `docs/compatibility.md`, and the existing page text. Never invent an API, option,
  default, or error message. If you cannot verify it, leave it out.

### Code blocks

- Python snippets run under `python/check_docs_snippets.py` **each on their own**, so every
  snippet must import what it uses (`import langgraph_rs as lg`, and so on).
- Show the smallest complete program that demonstrates the point; then a second snippet for the
  edge case. Number the steps when a page builds one program top to bottom.
- Rust snippets: prefer verbatim excerpts of `examples/*/native_demo.rs` or `examples/*/docs_snippet.rs`,
  and add a one-line comment naming the example they come from. Rust blocks are not executed by
  the checker, so accuracy is on you — read the source.

---

## 3. Diagram toolkit

Mermaid is **not** rendered by this site (there is no Mermaid runtime), so every diagram is an
inline SVG generated from a small JSON spec. The result inherits the site's light/dark palette
automatically, uses the same card language on every page, and is text-searchable.

### Authoring a diagram

1. Add `tools/diagrams/specs/<name>.json` (see the format below).
2. Run `python tools/diagrams/build_svg.py` — it writes `docs/snippets/diagrams/<name>.svg`.
3. Reference it from the page:

```markdown
<figure class="dg">
--8<-- "snippets/diagrams/<name>.svg"
<figcaption><strong>Figure 1.</strong> One sentence naming what the picture shows.</figcaption>
</figure>
```

`<figcaption>` is localisable — translate it in the Chinese page. The SVG itself carries only
language-neutral technical labels (`start`, `compile()`, `checkpoint`, node names), so one asset
serves both languages. Number the figures per page: `Figure 1.`, `Figure 2.`, … and `图 1。` in Chinese.

### Spec format

```json
{
  "width": 960,
  "height": 420,
  "title": "Accessible description of the whole diagram",
  "elements": [
    {"type": "label", "x": 20, "y": 22, "text": "one super-step"},
    {"type": "lane",  "x": 236, "y": 36, "w": 456, "h": 204, "label": "runs together"},
    {"type": "card",  "x": 20, "y": 44, "w": 176, "h": 78,
     "title": "Scheduler", "sub": "take the tasks queued for this step", "tone": "brand"},
    {"type": "pill",  "x": 38, "y": 408, "text": "one result", "tone": "neutral"},
    {"type": "badge", "x": 40, "y": 40, "text": "1"},
    {"type": "arrow", "points": [[196, 78], [234, 78]], "tone": "brand"},
    {"type": "curve", "start": [0,0], "c1": [50,0], "c2": [-50,0], "end": [100,100]}
  ]
}
```

- `card` — rounded card with a title and a subtitle. `sub` accepts `\n` for extra lines; text wraps
  automatically. `mono: true` renders the title in the code face (use it for identifiers such as
  `StateGraph` or `compile()`). `dashed: true` marks a sentinel or a paused state.
  `accent: false` drops the coloured top bar. `align: "center"` centres the text.
- `tone` — `neutral` (default, grey), `brand` (indigo; state and core machinery), `teal` (nodes and
  actions), `amber` (routing and decisions), `rose` (failure and interrupts), `violet`
  (persistence and checkpoints). Keep one meaning per tone within a diagram.
- `arrow` — a polyline through `points` with rounded corners and an arrowhead. Two points give a
  straight line; more give an elbow route. `dashed: true` for an optional or deferred path,
  `label` for a short word on the line.
- `label` — free text, `kind` one of `label` (upper-case section label), `sub` (secondary line),
  `title`, `mono`. `anchor` accepts `middle` or `end` for centred or right-aligned text.
- `lane` — a dashed rounded panel behind a group of cards, with an optional label.
- `pill` — a small rounded tag, useful for a legend row.
- `badge` — a numbered circle for step sequences.

### Layout that looks right

- Canvas width **960**, height a multiple of the content — most diagrams land between 260 and 480.
- Outer margin **20px** on the left and right; content lives inside `20 … 940`.
- Row height for a card with one title line and one subtitle line: **62–78px**. Three text lines:
  **~100px**. Four: **~120px**. Never let text touch the card's bottom edge: leave ≥ 12px.
- Horizontal gap between cards in a row: **24–40px**; vertical gap between rows: **24–40px**.
- Arrows leave the right edge of a card and enter the left edge of the next one; add an elbow
  (`[x1,y1], [mid,y1], [mid,y2], [x2,y2]`) when the two cards are not on the same row.
- Keep the whole diagram under about **nine cards**. If a diagram needs more, split it into two.

### Two complete examples to copy from

- `tools/diagrams/specs/graph-build-pipeline.json` — columns with a fan-in and a final lane.
- `tools/diagrams/specs/super-step-runtime.json` — a lane containing parallel cards, converging
  arrows, and a side branch.

Look at the pages already converted (`docs/guides/graph-api/index.md` and its Chinese twin) for
how prose, figures, tables, callouts and footers fit together.

---

## 4. Two reference dossiers in this working tree

- `.playground/RUST_API_RECON.md` — a line-cited inventory of the public Rust API: signatures,
  feature flags, error variants, and "no Rust equivalent" notes. Use it instead of guessing, and
  cite the source again yourself before writing a Rust snippet.
- `.playground/LANGGRAPH_DOCS_RESEARCH.md` — how the official LangGraph docs are organised and
  written (sidebar tree, per-page headings, recurring patterns, visual rules). Match their
  definition-first opening and their habit of ending a section with a forward link.

Where the two disagree with anything you remember about LangGraph, the dossier and the source win.

---

## 5. Checks to run before you report

From the repository root:

```powershell
python python/check_docs_structure.py                 # headings, links, footers, parity
python python/check_docs_snippets.py <your pages>     # every Python snippet runs
python python/check_docs_tone.py                      # English voice
python python/check_docs_tone_zh.py                   # Chinese voice
python tools/diagrams/build_svg.py --check            # SVG outputs match their specs
python -m mkdocs build --strict -q                    # the site still builds
```

`check_docs_structure.py` must print `structure ok`. Fix what it reports — the usual causes are a
heading added to one language and not the other, a link to a page that does not exist, or a changed
footer.

`check_docs_snippets.py` takes explicit paths; pass every page you touched. It runs each block
standalone, in a temporary directory, with a timeout — so blocks must be self-contained.

The strict build must exit 0 with no warnings.

---

## 6. Report format

Answer with, per page: the file pair, the headings you added, the diagram specs you created, and
anything you could not verify. Then list any footer or nav problems you spotted but did not fix.
Keep it under 400 words.