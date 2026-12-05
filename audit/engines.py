"""Engine adapters: expose both libraries under one attribute surface.

Each audit case is written once and executed against both engines through this adapter, so
the scenario code itself cannot drift between the two sides. When an API is spelled
differently, the adapter is the only place that knows.
"""
from __future__ import annotations

from types import SimpleNamespace

import langgraph
import langgraph_rs
from langgraph.channels import (
    AnyValue as LgAnyValue,
    BinaryOperatorAggregate as LgBinaryOperatorAggregate,
    DeltaChannel as LgDeltaChannel,
    EphemeralValue as LgEphemeralValue,
    LastValue as LgLastValue,
    NamedBarrierValue as LgNamedBarrierValue,
    NamedBarrierValueAfterFinish as LgNamedBarrierValueAfterFinish,
    Topic as LgTopic,
    UntrackedValue as LgUntrackedValue,
)
from langgraph.checkpoint.memory import InMemorySaver as LgInMemorySaver
from langgraph.checkpoint.sqlite import SqliteSaver as LgSqliteSaver
from langgraph.config import (
    get_config as lg_get_config,
    get_store as lg_get_store,
    get_stream_writer as lg_get_stream_writer,
)
from langgraph.func import entrypoint as lg_entrypoint, task as lg_task
from langgraph.graph import END as LG_END
from langgraph.graph import START as LG_START
from langgraph.graph import MessageGraph as LgMessageGraph
from langgraph.graph import StateGraph as LgStateGraph
from langgraph.graph.message import add_messages as lg_add_messages
from langgraph.graph import MessagesState as LgMessagesState
from langgraph.managed import IsLastStep as LgIsLastStep
from langgraph.managed import RemainingSteps as LgRemainingSteps
from langgraph.prebuilt import (
    InjectedState as LgInjectedState,
    InjectedStore as LgInjectedStore,
    ToolNode as LgToolNode,
    ToolRuntime as LgToolRuntime,
    ValidationNode as LgValidationNode,
    create_react_agent as lg_create_react_agent,
    tools_condition as lg_tools_condition,
)
from langgraph.store.memory import InMemoryStore as LgInMemoryStore
from langgraph.store.base import (
    BaseStore as LgBaseStore,
    GetOp as LgGetOp,
    ListNamespacesOp as LgListNamespacesOp,
    MatchCondition as LgMatchCondition,
    PutOp as LgPutOp,
    SearchOp as LgSearchOp,
)
from langgraph.types import (
    CachePolicy as LgCachePolicy,
    Command as LgCommand,
    Interrupt as LgInterrupt,
    RetryPolicy as LgRetryPolicy,
    Send as LgSend,
    TimeoutPolicy as LgTimeoutPolicy,
    interrupt as lg_interrupt,
)

from langgraph_rs.store.base import (
    BaseStore as RsBaseStore,
    GetOp as RsGetOp,
    ListNamespacesOp as RsListNamespacesOp,
    MatchCondition as RsMatchCondition,
    PutOp as RsPutOp,
    SearchOp as RsSearchOp,
)

from langgraph_rs.managed import IsLastStep as RsIsLastStep, RemainingSteps as RsRemainingSteps
from langgraph_rs.channels import (
    AnyValue as RsAnyValue,
    BinaryOperatorAggregate as RsBinaryOperatorAggregate,
    DeltaChannel as RsDeltaChannel,
    EphemeralValue as RsEphemeralValue,
    LastValue as RsLastValue,
    NamedBarrierValue as RsNamedBarrierValue,
    NamedBarrierValueAfterFinish as RsNamedBarrierValueAfterFinish,
    Topic as RsTopic,
    UntrackedValue as RsUntrackedValue,
)

LG = SimpleNamespace(
    name="langgraph",
    StateGraph=LgStateGraph,
    MessageGraph=LgMessageGraph,
    MessagesState=LgMessagesState,
    START=LG_START,
    END=LG_END,
    InMemorySaver=LgInMemorySaver,
    SqliteSaver=LgSqliteSaver,
    InMemoryStore=LgInMemoryStore,
    interrupt=lg_interrupt,
    Command=LgCommand,
    Send=LgSend,
    Interrupt=LgInterrupt,
    RetryPolicy=LgRetryPolicy,
    TimeoutPolicy=LgTimeoutPolicy,
    CachePolicy=LgCachePolicy,
    add_messages=lg_add_messages,
    entrypoint=lg_entrypoint,
    task=lg_task,
    ToolNode=LgToolNode,
    ToolRuntime=LgToolRuntime,
    BaseStore=LgBaseStore,
    ValidationNode=LgValidationNode,
    create_react_agent=lg_create_react_agent,
    tools_condition=lg_tools_condition,
    InjectedState=LgInjectedState,
    InjectedStore=LgInjectedStore,
    get_store=lg_get_store,
    get_config=lg_get_config,
    get_stream_writer=lg_get_stream_writer,
    RemainingSteps=LgRemainingSteps,
    IsLastStep=LgIsLastStep,
    LastValue=LgLastValue,
    Topic=LgTopic,
    BinaryOperatorAggregate=LgBinaryOperatorAggregate,
    EphemeralValue=LgEphemeralValue,
    UntrackedValue=LgUntrackedValue,
    AnyValue=LgAnyValue,
    NamedBarrierValue=LgNamedBarrierValue,
    NamedBarrierValueAfterFinish=LgNamedBarrierValueAfterFinish,
    DeltaChannel=LgDeltaChannel,
    PutOp=LgPutOp,
    GetOp=LgGetOp,
    SearchOp=LgSearchOp,
    ListNamespacesOp=LgListNamespacesOp,
    MatchCondition=LgMatchCondition,
)

RS = SimpleNamespace(
    name="langgraph_rs",
    StateGraph=langgraph_rs.StateGraph,
    MessageGraph=langgraph_rs.MessageGraph,
    MessagesState=langgraph_rs.MessagesState,
    START=langgraph_rs.START,
    END=langgraph_rs.END,
    InMemorySaver=langgraph_rs.InMemorySaver,
    SqliteSaver=langgraph_rs.SqliteSaver,
    InMemoryStore=langgraph_rs.InMemoryStore,
    interrupt=langgraph_rs.interrupt,
    Command=langgraph_rs.Command,
    Send=langgraph_rs.Send,
    Interrupt=langgraph_rs.Interrupt,
    RetryPolicy=langgraph_rs.RetryPolicy,
    TimeoutPolicy=langgraph_rs.TimeoutPolicy,
    CachePolicy=langgraph_rs.CachePolicy,
    add_messages=langgraph_rs.add_messages,
    entrypoint=langgraph_rs.entrypoint,
    task=langgraph_rs.task,
    ToolNode=langgraph_rs.ToolNode,
        ToolRuntime=langgraph_rs.ToolRuntime,
        BaseStore=RsBaseStore,
    ValidationNode=langgraph_rs.ValidationNode,
    create_react_agent=langgraph_rs.create_react_agent,
    tools_condition=langgraph_rs.tools_condition,
    InjectedState=langgraph_rs.InjectedState,
    InjectedStore=langgraph_rs.InjectedStore,
    get_store=langgraph_rs.get_store,
    get_config=langgraph_rs.get_config,
    get_stream_writer=langgraph_rs.get_stream_writer,
    RemainingSteps=RsRemainingSteps,
    IsLastStep=RsIsLastStep,
    LastValue=RsLastValue,
    Topic=RsTopic,
    BinaryOperatorAggregate=RsBinaryOperatorAggregate,
    EphemeralValue=RsEphemeralValue,
    UntrackedValue=RsUntrackedValue,
    AnyValue=RsAnyValue,
    NamedBarrierValue=RsNamedBarrierValue,
    NamedBarrierValueAfterFinish=RsNamedBarrierValueAfterFinish,
    DeltaChannel=RsDeltaChannel,
    PutOp=RsPutOp,
    GetOp=RsGetOp,
    SearchOp=RsSearchOp,
    ListNamespacesOp=RsListNamespacesOp,
    MatchCondition=RsMatchCondition,
)

ENGINES = (LG, RS)