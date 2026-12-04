"""Check that every chapter LangGraph publishes has a page here, or a recorded reason it does not.

The list is pinned from `docs.langchain.com/_llms/agent-runtime/build/python.txt` (LangGraph 1.2.25).
A page that LangGraph publishes must map to one of ours; anything intentionally absent needs an entry
in `UNMAPPED` with the reason, so the gap stays a decision rather than an oversight.
"""

from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(ROOT, "docs")

# LangGraph page label -> this repository's page. Order follows LangGraph's own sidebar.
MAPPED: dict[str, str] = {
    "LangGraph overview": "index.md",
    "Quickstart": "getting-started/quickstart.md",
    "Persistence": "guides/persistence/index.md",
    "Checkpointers": "guides/persistence/checkpointers.md",
    "Stores": "guides/persistence/stores.md",
    "Fault tolerance": "guides/fault-tolerance.md",
    "Streaming": "guides/streaming.md",
    "Event streaming": "guides/event-streaming.md",
    "Interrupts": "guides/interrupts.md",
    "Use time-travel": "guides/time-travel.md",
    "Memory": "guides/memory.md",
    "Subgraphs": "guides/subgraphs.md",
    "Workflows and agents": "guides/workflows-and-agents.md",
    "Thinking in the Graph API": "guides/thinking-in-graph-api.md",
    "Build checklist for the Graph API": "guides/graph-api/checklist.md",
    "Graph API overview": "guides/graph-api/index.md",
    "Define and update state": "guides/graph-api/state.md",
    "Build sequences, branches, and loops": "guides/graph-api/control-flow.md",
    "Use Send and Command": "guides/graph-api/send-command.md",
    "Configure nodes": "guides/graph-api/nodes.md",
    "Visualize your graph": "guides/graph-api/visualize.md",
    "Run a local server": "guides/local-server.md",
    "Application structure": "guides/application-structure.md",
    "Test": "guides/testing.md",
    "Backward compatibility": "guides/backward-compatibility.md",
    "LangSmith Studio": "guides/studio.md",
    "Agent Chat UI": "guides/studio.md",
    "Deployment": "guides/deployment.md",
    "LangSmith Observability": "guides/observability.md",
    "Functional API overview": "guides/functional-api.md",
    "LangGraph runtime": "architecture.md",
    "Graph execution": "guides/frontend.md",
    "Custom stream channels": "guides/custom-stream-channels.md",
}

# Pages that stay absent, with the reason. A page may only disappear from coverage deliberately.
UNMAPPED: dict[str, str] = {
    "Build a custom RAG agent with LangGraph": "an example needing a model and a vector store; the runnable stand-ins live in docs/examples/",
    "Build a custom SQL agent": "an example needing a database; connecting to one is out of scope for the docs build",
    "Case studies": "narrative about LangGraph users, not about this library",
}

# Chapters this repository adds on top of LangGraph's list.
EXTRA = [
    "guides/async.md",
    "guides/cooperative-stop.md",
    "guides/memory.md",
    "examples/index.md",
    "comparison/index.md",
    "compatibility.md",
    "performance-report.md",
    "performance-audit.md",
    "contributing/index.md",
    "faq.md",
    "license.md",
]


def main() -> int:
    problems = []
    for label, page in MAPPED.items():
        path = os.path.join(DOCS, page)
        if not os.path.exists(path):
            problems.append(f"{label!r} maps to a missing page: {page}")
        translation = path[:-3] + ".zh.md"
        if not os.path.exists(translation):
            problems.append(f"{label!r} maps to a page without a Chinese translation: {page}")

    overlap = set(MAPPED) & set(UNMAPPED)
    if overlap:
        problems.append(f"pages both mapped and unmapped: {sorted(overlap)}")

    print(f"LangGraph chapters pinned: {len(MAPPED) + len(UNMAPPED)}")
    print(f"mapped: {len(MAPPED)}")
    print(f"intentionally absent: {len(UNMAPPED)}")
    for label, reason in UNMAPPED.items():
        print(f"  - {label}: {reason}")
    print(f"extra chapters here: {len(EXTRA)}")

    for problem in problems:
        print("  !", problem)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())