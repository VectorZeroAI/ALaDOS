import inspect
from collections import OrderedDict
from collections.abc import Callable, Sequence
from functools import partial
from tempfile import (
    NamedTemporaryFile,
)
from threading import RLock
from typing import Any, TypeVar
from uuid import uuid4
from warnings import deprecated

from ..types import ReferenceTo, SysCall
from ..utils.conn_factory import Conn, conn_factory
from .types import CachedTool, FunctionLike

Scope = dict[str, Callable[..., Any]]

SYSCALL_REGISTRY: dict[str, Scope | Callable[..., Any]] = {}
HEADERS_REGISTRY: dict[str, str] = {}

TOOL_USAGE_INSTRUCTION = """
To apply changes to the system and act like an agent you have to use tools.
To use tools you output lua blocks in this format:
```lua
-- Your actions that will be executed
```
The LAST block you write will be executed, and only the last.
"""

ALL = uuid4()

# HEADERS_REGISTRY["all"] = TOOL_USAGE_INSTRUCTION
# TODO : Figure out how to inject tool usage instruction.
# Propably move it to just be imported from here in context and then make context get it


def _make_args_prefix(name: str, param: inspect.Parameter) -> str:
    type = param.annotation
    if type is inspect.Parameter.empty:
        type = "any"
    elif isinstance(param.annotation, str):
        type = param.annotation
    else:
        type = getattr(param.annotation, "__name__", str(param.annotation))
    optional = "?" if param.default is not inspect.Parameter.empty else ""

    return f"---@param {name}{optional} {type}"


def _construct_header(func: FunctionLike, scope: str, name: str | None = None) -> str:
    """
    construct header for a python function into the scope
    """
    signature = inspect.signature(func)
    args_string = "\n".join(
        [_make_args_prefix(a, b) for a, b in signature.parameters.items()]
    )

    return f"""
    {"--[[\n" + func.__doc__ + "\n--]]" if func.__doc__ is not None else ""}
    {args_string}
    ---@return {
        signature.return_annotation
        if signature.return_annotation is not inspect.Parameter.empty
        else ""
    }
    function {scope}.{name or func.__name__}({
        ", ".join(signature.parameters.keys())
    }) end
    """


P = TypeVar("P", bound=Sequence)
D = TypeVar("D", bound=dict)
R = TypeVar("R")


def register_tool(name: str | None = None, scopes: list[str] | None = None):
    """
    Scopes is a list of string name for the scope
    Scopes do not support the nested variance like the lua tables, by nature, do.

    The semantics of "ALL" scopes are unsupported due to there not being a well defined set of scopes.
    """
    if scopes is None:
        scopes = ["general"]

    def decorator(func: FunctionLike[P, D, R]) -> FunctionLike[P, D, R]:
        for i in scopes:
            header = _construct_header(func, i, name)
            HEADERS_REGISTRY[i] = "\n\n".join([HEADERS_REGISTRY[i], header])

            if i == ALL:
                SYSCALL_REGISTRY[name or func.__name__] = func
                continue

            scope = SYSCALL_REGISTRY[i]
            # HACK: Workaround for ty failing to narrow on check on index.

            if isinstance(scope, dict):
                scope[name or func.__name__] = func

            # BUG : No tool names match because of header resolving hardcoded
            # VS Executor resolving the DB name
            # NOTE: Not applicable for the lua system
            # NOTE: 2 : is it really ? Like I dont fucking know anymore you know?

        return func

    return decorator


@deprecated("this is deprecated in favour of lua execution system")
class ToolsManager:
    """
    Singleton class of ToolManager,
    handling the retrieval, caching and serving of tools.

    Is a singleton because I think its cleaner then creating it once and importing value every time.
    """

    _instance = None
    _inited = False
    cache: OrderedDict[ReferenceTo, CachedTool]
    lock: RLock
    names_lock: RLock
    conn: Conn

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls.cache = OrderedDict[ReferenceTo, CachedTool]()
            cls.lock = RLock()
            cls.names_lock = RLock()
            cls.conn = conn_factory()
            cls._inited = True

        return cls._instance

    def __init__(self, limit: int = 100):
        self.limit = limit

    def __getitem__(self, id: str | ReferenceTo, /) -> CachedTool:
        """
        The actually main function of the entire thing.

        This function resolves the name, and uses a LRU names cache.
        It also resolves the function itself and uses LRU functions cache.

        It also handles the coersion of something like "95134" into an addr.
        """
        addr = self.conn.resolve_to_addr(id)

        if addr in self.cache:
            with self.lock:
                self.cache.move_to_end(addr, last=False)
                return self.cache[addr]

        func: CachedTool = self.prepare_function(addr)

        if len(self.cache) > self.limit - 1:
            with self.lock:
                self.cache.popitem()

        with self.lock:
            self.cache[addr] = func
            self.cache.move_to_end(addr, last=False)
            return func

    def invalidate(self, addr: ReferenceTo, /):
        """Removes tool from cache. For tool changes."""
        if addr in self.cache:
            with self.lock:
                self.cache.pop(addr)

    def prepare_function(self, addr: ReferenceTo) -> CachedTool:
        """
        This function loads a function from DB,
        and then builds the function in such a way that only arguments are left to fill in,
        basically readying it for instant usage.
        """
        conn = self.conn

        body = conn.execute_fetchval(
            """
        SELECT body FROM executables WHERE addr = %s;
                     """,
            (addr,),
        )

        tmp_file = NamedTemporaryFile("w+", suffix=".py")
        tmp_file.write(body)
        tmp_file.flush()

        return partial(_execute_tool, tmp_file, addr)


def tools_changed(
    syscall: SysCall, result: str, conn: Conn
) -> tuple[str | None, ReferenceTo | None]:
    """
    Checks what tools were created or edited via this tool call and returns the address and name of them.
    """
    changed_addr = None
    changed_name = None

    if syscall.called_id == "tool_create":
        changed_name = syscall.args.get("name")

        if not isinstance(changed_name, str):
            changed_name = str(changed_name)

        changed_addr = int(result)

    if syscall.called_id == "tool_edit":
        id = str(syscall.args.get("id"))
        try:
            changed_addr = int(id)  # pyright: ignore # NOTE : Cause we just TRY.
        except ValueError:
            changed_addr = conn.resolve_to_addr(id)
        changed_name = id

    return (changed_name, changed_addr)


def check_invalid_syscall(
    syscall: SysCall,
    changed_tools_names: list[str],
    changed_tools_addrs: list[int],
    conn: Conn,
) -> None:
    """
    Does all the invalid syscall checking and raises NotImplementedError if tool is accessed that was just changed.
    """

    if syscall.called_id != "tool_execute":
        return
    id = str(syscall.args["id"])
    addr = conn.resolve_to_addr(id)
    if isinstance(id, str):
        name = id
    else:
        name = None
        ## NOTE : This doesnt actually get names, so theoretically, shit can still go sideways with tools cache.
        ## This should be documented and explained in the ALaDOS tools Language specification.
    if (name in changed_tools_names) or (addr in changed_tools_addrs):
        raise NotImplementedError(
            "Usage of tools edited in the same slave is not allowed ! It must be outsourced to a different Slave !"
        )


# register all the tools
# THIS IS REQUIRED ! DONT REMOVE THIS!!!
from . import builtins as __owuergnsorjgnborn  # noqa # pyright: ignore
