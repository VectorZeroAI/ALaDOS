from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum, auto
from typing import (
    Any,
    Literal,
    Protocol,
    TypedDict,
    TypeVar,
)

from nats.aio.client import Client
from pydantic import JsonValue

from ..types import Addr, ReferenceTo, SysCall, SyscallsQueue
from ..utils.conn_factory import Conn, conn_factory
from ..utils.uqueue import Uqueue
from .exceptions import ContextLimitExceededError, ParadoxDetected
from .lua_subsystem.types import LuaBlock, LuaTable

JsonSerializable = JsonValue


def __getattr__(name):
    if name == "SlaveScope":
        return get_slave_scope()

    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


TLiteral = TypeVar("TLiteral", bound=Literal)


def get_slave_scope() -> type[TLiteral]:
    with conn_factory() as conn:
        fetch = conn.execute(
            """
        SELECT n.name, vo.description, s.addr
        FROM scopes s
            LEFT JOIN names n ON s.addr = n.addr
            JOIN vector_ops vo ON s.addr = vo.addr
            """
        )


class FunctionLike[P: Sequence, D: dict, R](Protocol):
    __name__: str
    __doc__: str | None

    def __call__(self, *args: P, **kwargs: D) -> R: ...


@dataclass(slots=True)
class Api:
    """An api endpoint representation"""

    url: str
    key: str
    model: str
    lock: threading.Lock = field(default_factory=threading.Lock)
    rate_limited_until: float = 0.0
    consecutive_ratelimits: int = 0
    claude: bool = False
    max_tokens: int = 8000


@dataclass(slots=True)
class Instr:
    """An atomic instruction json representation"""

    result_addr: Addr
    instruction: str
    master_addr: Addr
    context: str
    slave_addr: Addr
    scope: Addr


ToolCallsBlock = list[SysCall]


@dataclass(slots=True)
class ExecToolMetaData:
    """Typed dict for the metadata transfer to the executed tools."""

    master_addr: int
    conn: Conn
    slave_addr: int
    context_limit: int
    occ_last_change: datetime
    syscalls_queue: SyscallsQueue
    nats: Client
    changed_tools_names: list[str] = field(default_factory=list[str])
    changed_tools_addrs: list[ReferenceTo] = field(default_factory=list[ReferenceTo])
    embedder_queue: Uqueue[ReferenceTo] = field(default_factory=Uqueue[ReferenceTo])


CachedTool = Callable[[dict[str, Any], ExecToolMetaData], str]


class Cs(Enum):
    GET_SLAVE = auto()
    CONTEXT_GEN = auto()
    API_CALLS = auto()
    EXECUTE = auto()
    CONTEXT_SHORTENING = auto()
    PARADOX = auto()
    ERROR = auto()
    FINISH = auto()


@dataclass(slots=True)
class GetSlaveState:
    tag: Literal[Cs.GET_SLAVE] = Cs.GET_SLAVE


@dataclass(slots=True)
class ContextGetState:
    slave_addr: ReferenceTo
    finish: bool
    tag: Literal[Cs.CONTEXT_GEN] = Cs.CONTEXT_GEN


@dataclass(slots=True)
class ApiCallsState:
    str_instr: str
    instr: Instr
    occ_timestamp: datetime
    finish: bool
    scope: LuaTable
    tag: Literal[Cs.API_CALLS] = Cs.API_CALLS


@dataclass(slots=True)
class ExecuteState:
    action: LuaBlock
    scope: LuaTable
    instr: Instr
    occ_timestamp: datetime
    finish: bool
    error_count: int = 0
    tag: Literal[Cs.EXECUTE] = Cs.EXECUTE


@dataclass(slots=True)
class ContextShortState:
    slave_addr: ReferenceTo
    error: ContextLimitExceededError
    instr: Instr
    finish: bool
    tag: Literal[Cs.CONTEXT_SHORTENING] = Cs.CONTEXT_SHORTENING


@dataclass(slots=True)
class ParadoxState:
    paradox_e: ParadoxDetected
    instr: Instr
    time: datetime
    finish: bool
    tag: Literal[Cs.PARADOX] = Cs.PARADOX


@dataclass(slots=True)
class ErrorState:
    slave_addr: ReferenceTo
    tag: Literal[Cs.ERROR] = Cs.ERROR


@dataclass(slots=True)
class FinishState:
    results: list[str]
    metadata_c: ExecToolMetaData
    instr: Instr
    tag: Literal[Cs.FINISH] = Cs.FINISH


State = (
    GetSlaveState
    | ContextGetState
    | ApiCallsState
    | ExecuteState
    | ContextShortState
    | ParadoxState
    | ErrorState
    | FinishState
)


class SysCallsJsonDbFormat(TypedDict):
    syscall: str
    args: JsonValue


type SyscallsJsonDbBulkFormat = list[SysCallsJsonDbFormat]
