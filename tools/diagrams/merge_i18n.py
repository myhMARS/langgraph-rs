"""Merge the translated parts into the diagram dictionary.

    python tools/diagrams/merge_i18n.py                     # from .playground/i18n_parts/part*.json
    python tools/diagrams/merge_i18n.py --check             # report what the merged file would change

The parts are produced by translators working in parallel; this puts them together with the
identity entries for identifiers, verifies that the result covers every string in every spec,
and writes `tools/diagrams/i18n/zh.json` sorted by key.
"""

from __future__ import annotations

import argparse
import glob
import io
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)

from build_svg import check_coverage, load_dictionary, SPECS  # noqa: E402

PARTS = os.path.join(ROOT, ".playground", "i18n_parts")
TARGET = os.path.join(HERE, "i18n", "zh.json")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)

    merged: dict[str, str] = {}
    duplicates: list[str] = []
    parts = sorted(glob.glob(os.path.join(PARTS, "*.json")))
    if not parts:
        print(f"error: no translation parts under {os.path.relpath(PARTS, ROOT)}", file=sys.stderr)
        print("The merged dictionary is the artefact that ships; the parts are working files.",
              file=sys.stderr)
        return 1
    for path in parts:
        part = json.loads(io.open(path, encoding="utf-8").read())
        for key, value in part.items():
            if key in merged and merged[key] != value:
                duplicates.append(key)
            merged[key] = value

    if duplicates:
        print(f"error: {len(duplicates)} keys translated differently in two parts:", file=sys.stderr)
        for key in duplicates[:5]:
            print(f"  {key!r}", file=sys.stderr)

    empty = sorted(key for key, value in merged.items() if not str(value).strip())
    if empty:
        print(f"error: {len(empty)} keys have no translation, for example {empty[0]!r}", file=sys.stderr)
        return 1

    text = json.dumps(dict(sorted(merged.items())), ensure_ascii=False, indent=1) + "\n"
    current = io.open(TARGET, encoding="utf-8").read() if os.path.exists(TARGET) else ""
    if args.check:
        if text != current:
            print("error: tools/diagrams/i18n/zh.json is out of date with the parts", file=sys.stderr)
            return 1
        print(f"i18n: {len(merged)} strings current")
        return 0

    os.makedirs(os.path.dirname(TARGET), exist_ok=True)
    io.open(TARGET, "w", encoding="utf-8", newline="\n").write(text)
    print(f"wrote tools/diagrams/i18n/zh.json ({len(merged)} strings)")

    # Coverage against the specs: a spec string missing here would silently stay English.
    problems = check_coverage(sorted(SPECS.glob("*.json")))
    for problem in problems:
        print(f"warning: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))