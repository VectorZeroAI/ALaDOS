"""
The lua integration main module
"""

from dataclasses import dataclass

from lupa import LuaFunction, LuaRuntime, LuaTable  # TODO: Figure out how to type it

from ...types import Addr
from ...utils.conn_factory import Conn

lua = LuaRuntime(unpack_returned_tuples=True)


def load_scope(scope_id: Addr, conn: Conn) -> LuaTable:
    scope: LuaTable = lua.execute("return {}")

    tool_addrs = fetch_tool_addrs(scope_id, conn)
    tools_db_obj = [fetch_tool(i, conn) for i in tool_addrs]
    for i in tools_db_obj:
        scope[i.name]


def fetch_tool_addrs(scope_id: Addr, conn: Conn) -> list[Addr]:
    """Fetch the tool addrs"""

    fetch = conn.execute(
        """
        SELECT tool_addr
        FROM scopes_tools 
        WHERE scope_addr = %s
        """,
        [scope_id],
    ).fetchall()
    if len(fetch) == 0:
        raise RuntimeError(f"Scope {scope_id} does not exist.")

    return [i[0] for i in fetch]


@dataclass(slots=True, frozen=True)
class ToolFetch:
    name: str
    body: str


def load_tool(tool_id: Addr, conn: Conn) -> LuaFunction:
    """Load lua tool"""
    tool = fetch_tool(tool_id, conn)
    return lua.execute(tool.body, name=tool.name)


def fetch_tool(tool_id: Addr, conn: Conn) -> ToolFetch:
    fetch = conn.execute(
        """
        SELECT name, body
        FROM executables
            JOIN names ON names.addr = executables.addr
        WHERE addr = %s
        """,
        [tool_id],
    ).fetchone()
    if fetch is None:
        raise RuntimeError(
            f"Tool {tool_id} does not Exist or lua main load tool is broken."
        )
    name, body = fetch
    return ToolFetch(name, body)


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
