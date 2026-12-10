"""
The lua integration main module
"""

from pathlib import Path

from lupa import LuaRuntime  # TODO: Figure out how to type it

from ...types import Addr
from ...utils.conn_factory import Conn
from . import fetch
from .types import LuaFunction, LuaTable, ToolFetch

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
    """
    lua_wrapper_module.setup(call_llm_return_lua)  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
    lua_scopes_module.setup(syscalls_list, syscalls_doc)  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
    # FIXME: get the actual values insdead of placeholders


def load_scope(scope_id: Addr, conn: Conn) -> LuaTable:
    tool_addrs = fetch.tool_addrs(scope_id, conn)
    tools_fetch = fetch.tools(tool_addrs, conn)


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
