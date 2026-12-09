"""
The lua integration main module
"""

from lupa import LuaFunction, LuaRuntime, LuaTable  # TODO: Figure out how to type it

from ...types import Addr
from ...utils.conn_factory import Conn
from . import fetch

lua = LuaRuntime(unpack_returned_tuples=True)


def load_scope(scope_id: Addr, conn: Conn) -> LuaTable:
    scope: LuaTable = lua.eval("{}")

    tool_addrs = fetch.tool_addrs(scope_id, conn)
    tools_db_obj = [fetch.tool(i, conn) for i in tool_addrs]
    for i in tools_db_obj:
        scope[i.name] = lua.eval(
            i.body,
        )


def load_tool(tool_id: Addr, conn: Conn) -> LuaFunction:
    """Load lua tool"""
    tool = fetch.tool(tool_id, conn)
    return lua.execute(tool.body, name=tool.name)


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
