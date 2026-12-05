# Examples

<p class="subtitle">Twelve complete programs, grouped by what they teach.</p>

Every page in this section is a program rather than a description: it states the problem, draws the
graph, shows the complete source, prints the output the program produces, and explains why that
output follows from the engine's rules. The twelve pages follow the sidebar's three groups — Graph
basics, Durable runs, Agents — and each group assumes the one before it.

## How the set is organised

The three groups answer three different questions: how a run is shaped, how a run survives a process
boundary, and how a loop becomes an agent.

<figure class="dg">
--8<-- "snippets/diagrams/ex-learning-path.svg"
<figcaption><strong>Figure 1.</strong> The twelve pages in three groups: Graph basics starts from nothing, Durable runs assumes a graph that already runs once, and Agents assumes a loop with a tool and a stop condition.</figcaption>
</figure>

The left column builds the vocabulary — channels, reducers, routers, fan-out — and every later page
reuses it. The middle column adds the machinery that keeps a run: a checkpointer, a store, an
interrupt, a stream, a second executor and a stop control. The right column puts a tool inside the
loop and lets the model decide when to call it.

| Group | Pages | What it adds | Assumes |
|---|---|---|---|
| Graph basics | 4 | Channels, reducers, conditional edges, `Send` fan-out | Nothing but the installed package |
| Durable runs | 6 | Checkpoints, history, store, interrupts, streaming, async, cooperative stop | A graph that runs once and returns a state |
| Agents | 2 | A `ToolNode` inside a loop and a model that chooses the next step | A loop, a tool and a stop condition |

## The shape of every page

The pages are short for the same reason they are comparable: each one answers the same six questions
in the same order.

| Section | Question it answers |
|---|---|
| The problem | What does the program do, in one sentence |
| The graph | Which nodes run, in what order, and what moves between them |
| The program | The complete source, with no elided imports |
| The output | What the program prints, exactly |
| Why it works | Which engine rule produces that output |
| Common pitfalls | The four to six mistakes that break this shape |

A Rust block follows the Python program on every page whose example directory holds a
`native_demo.rs`, and the block is quoted from that file.

## Running an example

Most pages map onto one directory under `examples/`, and every directory holds a LangGraph reference
implementation, a Python-binding implementation and, where one exists, a native Rust program. The two
agent pages share `examples/tools` as their reference for `ToolNode`, and each builds one tool of its
own on top of it.

| Page | Directory | Run the native version |
|---|---|---|
| [Minimal state graph](minimal-state-graph.md) | `examples/quickstart` | `cargo run --release --example quickstart_native` |
| [Channels and reducers](channels-and-reducers.md) | `examples/state_reducers` | `cargo run --release --example state_reducers_native` |
| [Conditional routing](conditional-routing.md) | `examples/routing` | `cargo run --release --example routing_native` |
| [Parallelism and Send](parallelism-and-send.md) | `examples/subgraph` | `cargo run --release --example subgraph_native` |
| [Checkpoints and time travel](checkpoints-and-time-travel.md) | `examples/checkpointing` | `cargo run --release --example checkpointing_native` |
| [Memory and stores](memory-store.md) | `examples/store` | `cargo run --release --example store_native` |
| [Pause for human input](interrupts.md) | `examples/interrupt` | `cargo run --release --example interrupt_native` |
| [Stream a run](streaming.md) | `examples/streaming` | `cargo run --release --example streaming_native` |
| [Async nodes](async-nodes.md) | `examples/async` | `cargo run --release --example async_native` |
| [Build a retrieval agent](agentic-rag.md) | `examples/tools` | `cargo run --release --example tools_native` |
| [Build a query agent](sql-agent.md) | `examples/tools` | `cargo run --release --example tools_native` |

The Python snippets on the pages run against the assembled package, which is what the documentation
checker executes:

```powershell
python python/build_package.py --release        # assembles target/python/langgraph_rs
$env:PYTHONPATH = "$PWD\target\python"
python -c "import langgraph_rs; print(langgraph_rs.__doc__.splitlines()[0])"
```

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| `python/` on `PYTHONPATH` | The source tree shadows the assembled package, and the import fails with a message about the compiled extension | Put `target/python` on the path and keep `python/` off it |
| A debug build of the extension | The same program is several times slower, and the phase speedups in the report collapse | Build with `--release` before assembling the package |
| A checkpointer without a thread | The run fails with a message naming `thread_id`, `checkpoint_ns` and `checkpoint_id` | Pass `thread_id` in the config for every invoke |
| Treating a mapping literal as LangGraph API | `StateGraph({"value": "last_value"})` is an extension of this package; LangGraph expects a `TypedDict` or `dict` | Use the `TypedDict` form when the same program must run on both engines |

## Next steps

- [Minimal state graph](minimal-state-graph.md) — The smallest complete graph: START, one node, END
- [Channels and reducers](channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
- [Conditional routing](conditional-routing.md) — A router that sends the run round a loop
