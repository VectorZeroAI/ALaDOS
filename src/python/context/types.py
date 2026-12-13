from collections.abc import Sequence
from dataclasses import dataclass

from ..types import Addr, ReferenceTo, ValidTables

type SlaveAddr = Addr
type MasterAddr = Addr
type ScopeAddr = Addr


@dataclass(slots=True)
class SlaveObj:
    """The slave python or pydantic object"""

    addr: SlaveAddr
    instruction: str
    master: MasterAddr
    result_name: str | None
    scope: ScopeAddr


@dataclass(slots=True)
class Anchor:
    ref_addr: ReferenceTo
    ref_table: ValidTables


@dataclass(slots=True)
class WindowData:
    master_addr: MasterAddr
    window_position: Anchor
    window_size_r: int
    window_size_l: int


@dataclass(slots=True)
class LoadsData:
    items_addrs: list[ReferenceTo]


@dataclass(slots=True)
class KnowledgeItem:
    addr: ReferenceTo
    name: str | None
    content: str


@dataclass(slots=True)
class Executable:
    addr: ReferenceTo
    name: str | None
    header: str
    body: str
    args: Sequence[str]


@dataclass(slots=True)
class Scope:
    """The scope load object to load from DB"""

    tools: Sequence[Executable]
    description: str


@dataclass(slots=True)
class LogsItem:
    addr: ReferenceTo
    name: str | None
    created_at: int
    action: str
    created_by: int


@dataclass(slots=True)
class MasterAsItem:
    addr: ReferenceTo
    name: str | None
    instruction: str
    result_addr: ReferenceTo
    result_name: str | None
    # NOTE : may later be expanded to include all of context and loads that a master goal has as well.


@dataclass(slots=True)
class SlaveAsItem:
    addr: ReferenceTo
    name: str | None
    master_addr: ReferenceTo
    instruction: str
    result_addr: ReferenceTo
    result_name: str | None


@dataclass(slots=True)
class ResultItem:
    addr: ReferenceTo
    name: str | None
    content_str: str
    ready: bool
