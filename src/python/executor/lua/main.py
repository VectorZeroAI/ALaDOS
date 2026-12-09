"""
The lua integration main module
"""

from lupa import LuaFunction, LuaRuntime, LuaTable  # TODO: Figure out how to type it

from ...types import Addr
from ...utils.conn_factory import Conn
from . import fetch
from .types import ToolFetch

lua = LuaRuntime(unpack_returned_tuples=True)


def load_scope(scope_id: Addr, conn: Conn) -> LuaTable:
    scope: LuaTable = lua.eval("{}")

    tool_addrs = fetch.tool_addrs(scope_id, conn)
    tools_db_obj = fetch.tools(tool_addrs, conn)
    for i in tools_db_obj:
        register_tool(i, scope)


def register_tool(tool: ToolFetch, scope: LuaTable) -> LuaFunction:
    """Load lua tool"""
    raw_func = lua.eval(f"function ({', '.join(tool.args)}) \n {tool.body} end")
    # wrapped_func = lua.eval(f"")
    raise NotImplementedError("tool wrapping for error handling not yet implemented!")
    scope[tool.name] = wrapped_func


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
