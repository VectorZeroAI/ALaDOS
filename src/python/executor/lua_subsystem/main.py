"""
The lua integration main module
"""

from pathlib import Path

from lupa import LuaRuntime  # TODO: Figure out how to type it

from ...types import Addr
from ...utils.conn_factory import Conn
from ..execute_tool import HEADERS_REGISTRY, SYSCALL_REGISTRY
from . import fetch
from .types import LuaBlock, LuaTable

lua = LuaRuntime(unpack_returned_tuples=True)

LUA_SCOPES_MODULE = Path(__file__) / ".." / "lua" / "scopes.lua"
LUA_EXECUTION_MODULE = Path(__file__) / ".." / "lua" / "execution.lua"
LUA_WRAPPER_MODULE = Path(__file__) / ".." / "lua" / "wrapper.lua"

lua_scopes_module = lua.eval(
    LUA_SCOPES_MODULE.read_text(), name="luaside main", mode="t"
)
lua_execution_module = lua.eval(
    LUA_EXECUTION_MODULE.read_text(), name="luaside main", mode="t"
)
lua_wrapper_module = lua.eval(
    LUA_WRAPPER_MODULE.read_text(), name="luaside main", mode="t"
)


def setup() -> None:
    """
    Call the luas setups.

    Syscalls doc lives in the syscall.scope_doc variable visible to every agent.
    The actual standart library of scopes / tools lives inside the DB, as a shadow of the lua syscalls.

    The llm_querry thingy registration to luaside shall be done by each core separately.
    """
    lua_scopes_module.setup(SYSCALL_REGISTRY, HEADERS_REGISTRY["all"])  # ty: ignore[missing-attribute]
    ## FIXME: Actual enforce the different builtin scopes
    ## Progress: Partially done. Split syscalls registry apart to do its actualy correctly.
    ## Headers registry is still not correctly representative of how the scoping works now


def load_scope(scope_addr: Addr, conn: Conn) -> LuaTable:
    """Load scope from lua and return the Scope table object"""
    tool_addrs = fetch.tool_addrs(scope_addr, conn)
    tools_fetch = fetch.tools(tool_addrs, conn)
    doc = fetch.scope_doc(scope_addr, conn)

    scope = lua_scopes_module.new(doc)  # ty: ignore[missing-attribute]
    # HACK: Didnt type, figure out how to type
    for i in tools_fetch:
        scope.register_tool(i.name, i.body, i.header)


class ScopesStore:
    """
    Scopes singleton object responsible for loading scopes, storing scopes, and retrieving scopes.

    Does lazy loading of scopes
    And reload of tools inside scopes on change

    Does hot realoading of scopes

    Chaning a tool and expecting its changes to apply in the same turn is still not supported.

    TODO: Repurpose logic from ToolManager in ..execute_tool.py
    """

    # NOTE: This is pushed for LATER, for now we can just load scope per cycle


def execute_lua_block(block: LuaBlock, scope: LuaTable) -> str:
    """Execute lua block and get its return, make it string and return."""
    result = lua_execution_module.execute_lua_block(block, scope)  # ty: ignore[missing-attribute]

    print(
        f"Lua debug preparation, return of the lua_execution module is, {result} of type {type(result)}"
    )
    return str(result)


if __name__ == "__main__":
    # Basic execution
    result = lua.eval("1 + 2")
    print(f"1 + 2 = {result}")

    # Check the Lua version string — it usually includes "LuaJIT" if that's the bundled runtime
    version = lua.eval("_VERSION")
    print(f"Lua runtime: {version}")

    # Check if the jit module exists (it only exists in LuaJIT)
    has_jit = lua.eval("type(jit) == 'table'")
    print(f"Has 'jit' module (LuaJIT): {has_jit}")

    # Check setfenv availability (Lua 5.1 / LuaJIT only)
    has_setfenv = lua.eval("type(setfenv) == 'function'")
    print(f"Has 'setfenv' (5.1/LuaJIT): {has_setfenv}")
