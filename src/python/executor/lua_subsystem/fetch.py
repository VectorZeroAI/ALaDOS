from ...types import Addr
from ...utils.conn_factory import Conn
from .types import ToolFetch


def tool_addrs(scope_addr: Addr, conn: Conn) -> list[Addr]:
    """Fetch the tool addrs"""

    fetch = conn.execute(
        """
        SELECT tool_addr
        FROM scopes_tools 
        WHERE scope_addr = %s
        """,
        [scope_addr],
    ).fetchall()

    if len(fetch) == 0:
        raise RuntimeError(f"Scope {scope_addr} does not exist.")

    return [i[0] for i in fetch]


def tools(tool_addrs: list[Addr], conn: Conn) -> list[ToolFetch]:
    fetch = conn.execute(
        """
        SELECT name, body, header
        FROM executables
            JOIN names ON names.addr = executables.addr
        WHERE addr = ANY(%s)
        """,
        [tool_addrs],
    ).fetchall()

    if len(fetch) == 0:
        raise RuntimeError(
            f"Tool {tool_addrs} does not Exist or lua main load tool is broken."
        )

    result = [ToolFetch(i[0], i[1], i[2]) for i in fetch]

    return result


def scope_doc(scope_addr: Addr, conn: Conn) -> str:
    doc_string = conn.execute_fetchval(
        """
        SELECT doc FROM scopes WHERE addr = %s
        """,
        [scope_addr],
    )

    return doc_string
