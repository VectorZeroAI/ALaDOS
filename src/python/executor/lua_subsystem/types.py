from collections.abc import Callable
from dataclasses import dataclass

LuaFunction = Callable
LuaTable = object


@dataclass(slots=True, frozen=True)
class ToolFetch:
    name: str
    body: str
    header: str


LuaBlock = str
