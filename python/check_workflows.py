"""Validate the GitHub workflow files.

GitHub silently refuses a workflow whose YAML repeats a key: the file keeps running (or rather,
fails in zero seconds with no jobs) and the pipeline is dead until someone notices. This check parses
each workflow the way GitHub does, so a duplicate `with:`, `env:` or job key fails here instead.
"""

from __future__ import annotations

import glob
import io
import sys

import yaml

def _no_duplicates(loader: yaml.SafeLoader, node: yaml.MappingNode, deep: bool = False) -> dict:
    mapping: dict = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ValueError(f"duplicate key {key!r} on line {key_node.start_mark.line + 1}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


class _Loader(yaml.SafeLoader):
    """Safe loader that rejects duplicate keys, matching GitHub's parser."""


_Loader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _no_duplicates)

REQUIRED_ACTIONS = {"uses", "run", "name"}


def check(path: str) -> list[str]:
    problems: list[str] = []
    raw = io.open(path, encoding="utf-8").read()
    try:
        data = yaml.load(raw, Loader=_Loader)
    except yaml.YAMLError as error:
        return [f"{path}: invalid YAML: {error}"]
    except ValueError as error:
        return [f"{path}: {error}"]

    if not isinstance(data, dict):
        return [f"{path}: the document is not a mapping"]
    if "on" not in data and True not in data:
        problems.append(f"{path}: no `on:` trigger")
    jobs = data.get("jobs")
    if not isinstance(jobs, dict) or not jobs:
        return problems + [f"{path}: no `jobs:`"]
    for name, job in jobs.items():
        if not isinstance(job, dict):
            problems.append(f"{path}: job {name!r} is not a mapping")
            continue
        if "runs-on" not in job:
            problems.append(f"{path}: job {name!r} has no `runs-on`")
        steps = job.get("steps")
        if not isinstance(steps, list) or not steps:
            problems.append(f"{path}: job {name!r} has no steps")
            continue
        for index, step in enumerate(steps):
            if not isinstance(step, dict):
                problems.append(f"{path}: job {name!r} step {index} is not a mapping")
                continue
            if not REQUIRED_ACTIONS & set(step):
                problems.append(f"{path}: job {name!r} step {index} has no uses/run/name")
    return problems


def main() -> int:
    paths = sorted(glob.glob(".github/workflows/*.yml") + glob.glob(".github/workflows/*.yaml"))
    if not paths:
        print("FAIL no workflow files found")
        return 1
    problems: list[str] = []
    for path in paths:
        problems.extend(check(path))
    for problem in problems:
        print(f"FAIL {problem}")
    if problems:
        return 1
    print(f"workflows ok: {len(paths)} files")
    return 0


if __name__ == "__main__":
    sys.exit(main())