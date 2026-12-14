import inspect
import re
from collections import OrderedDict
from collections.abc import Callable, Sequence
from functools import partial
from tempfile import (
    NamedTemporaryFile,
)
from threading import RLock
from typing import Any, TypeVar
from warnings import deprecated

from ..types import ReferenceTo, SysCall
from ..utils.conn_factory import Conn, conn_factory
from .types import CachedTool, FunctionLike

type Scope = dict[str, Callable[..., Any] | "Scope"]

SYSCALL_REGISTRY: Scope = {}
HEADERS_REGISTRY: dict[str, str] = {}

TOOL_USAGE_INSTRUCTION = """
To apply changes to the system and act like an agent you have to use tools.
To use tools you output lua blocks in this format:
```lua
-- Your actions that will be executed
```
The LAST block you write will be executed, and only the last.
"""

HEADERS_REGISTRY = TOOL_USAGE_INSTRUCTION

# Pattern matches:
# - optional comma and whitespace before (if not first param)
# - the parameter itself: _master_addr: <type>
# - optional default value like = ...
# - optional trailing comma if it was the last param
pattern = r"(?:,\s*)?_meta\s*:\s*[^,=)]+(?:\s*=\s*[^,)]+)?(?:,\s*)?"


def remove_master_addr_param(signature_str: str) -> str:
    tmp = re.sub(pattern, "", signature_str).strip()
    return tmp


def _construct_header(func: FunctionLike, name: str | None = None) -> str:
    signature = inspect.signature(func)
    signature_str = name or func.__name__
    signature_str = signature_str + str(signature)
    signature_str = remove_master_addr_param(signature_str)
    signature_str = "\n".join(
        (signature_str, (func.__doc__ or "No description provided"))
    )
    return signature_str


P = TypeVar("P", bound=Sequence)
D = TypeVar("D", bound=dict)
R = TypeVar("R")

class ToolPlacementPath:
    """ The class that gets t """
    def __init__(self, path_string: str)

def register_tool(name: str | None = None, scopes: list[str] | None = None):
    if scopes is None:
        scopes = ["general"]

    def decorator(func: FunctionLike[P, D, R]) -> FunctionLike[P, D, R]:
        header = _construct_header(func, name)

        # if "general" in scopes:
        #     if SYSCALL_REGISTRY.get("general") is None:
        #         SYSCALL_REGISTRY["general"] = {}
        #     if isinstance(SYSCALL_REGISTRY["general"], dict):
        #         SYSCALL_REGISTRY["general"][name or func.__name__] = func
        #         scopes.remove("general")
        ### NOTE: Dont really need cause general will be the same scope now, since like,
        ### I want it to be that way, so it shall be that way.

        for i in scopes:
            HEADERS_REGISTRY[i] = "\n\n".join([HEADERS_REGISTRY[i], header])
            if not isinstance(SYSCALL_REGISTRY[i], dict):
                raise TypeError("That key is already held by a function")
            SYSCALL_REGISTRY[i][name or func.__name__] = func
            # BUG : No tool names match because of header resolving hardcoded
            # VS Executor resolving the DB name
            # NOTE: Not applicable for the lua system

        return func

    return decorator


def execute_syscall(call: SysCall) -> str:
    """Executes a syscall from syscalls table"""
    return SYSCALL_REGISTRY[call.called_id](**call.args)


@deprecated("this is deprecated in favour of lua execution system")
def execute_tool(call: SysCall) -> str:
    """Execute function from DB"""
    return ToolsManager()[call.called_id](call.args)


@deprecated("this is deprecated in favour of lua execution system")
class ToolsManager:
    """
    Singleton class of ToolManager,
    handling the retrieval, caching and serving of tools.

    Is a singleton because I think its cleaner then creating it once and importing value every time.
    """

    _instance = None
    _inited = False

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
