"""Run every documentation gate in one command.

The same checks run in CI, spread across separate steps. This runs them in the order that
surfaces the most useful failure first, and stops at the first non-zero exit unless
`--keep-going` is passed.

    python tools/docs/verify.py              # every gate
    python tools/docs/verify.py --fast       # skip the MkDocs build and the snippet run
    python tools/docs/verify.py --keep-going # run everything, report all failures

Gates:

    structure   python/check_docs_structure.py     nav, titles, subtitles, parity, footers
    links       python/check_docs_links.py         relative links and heading anchors
    tone        python/check_docs_tone.py          English voice
    tone-zh     python/check_docs_tone_zh.py       Chinese voice
    i18n        tools/diagrams/build_svg.py --check-i18n   every diagram string translated
    diagrams    python/check_docs_diagrams.py      specs, SVG pairs, figures, captions
    snippets    python/check_docs_snippets.py      every Python block runs
    build       mkdocs build --strict
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PY = sys.executable

GATES: list[tuple[str, list[str], bool]] = [
    ("structure", [PY, "python/check_docs_structure.py"], False),
    ("links", [PY, "python/check_docs_links.py"], False),
    ("tone", [PY, "python/check_docs_tone.py"], False),
    ("tone-zh", [PY, "python/check_docs_tone_zh.py"], False),
    ("i18n", [PY, "tools/diagrams/build_svg.py", "--check-i18n"], False),
    ("diagrams", [PY, "python/check_docs_diagrams.py"], False),
    ("snippets", [PY, "python/check_docs_snippets.py"], True),
    ("build", [PY, "-m", "mkdocs", "build", "--strict", "-q"], True),
]


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fast", action="store_true", help="skip snippets and the site build")
    parser.add_argument("--keep-going", action="store_true", help="run every gate")
    args = parser.parse_args(argv)

    failures: list[tuple[str, int]] = []
    for name, command, slow in GATES:
        if args.fast and slow:
            print(f"-- {name} (skipped)")
            continue
        environment = dict(os.environ, NO_MKDOCS_2_WARNING="1")
        result = subprocess.run(command, cwd=ROOT, env=environment)
        status = "ok" if result.returncode == 0 else f"FAILED ({result.returncode})"
        print(f"-- {name}: {status}")
        if result.returncode != 0:
            failures.append((name, result.returncode))
            if not args.keep_going:
                break

    if failures:
        print()
        for name, code in failures:
            print(f"{name} failed with exit code {code}")
        return 1
    print()
    print("documentation ok")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))