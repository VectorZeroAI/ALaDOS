"""
DB fetchers file.
This is a new convention I made up for DB interactions to be typed correctly.

Here are a bunch of DB getters/setters functions.

Function readability maxxing.
"""

from ..context.types import Executable, Scope
from ..types import Addr
from ..utils.conn_factory import Conn


def get_tools_headers(scope_addr: Addr, conn: Conn) -> Scope:
    fetch = conn.execute(
        """
        SELECT (SELECT tool_addr FORM scopes_tools WHERE scope_addr = %s), v.description
        FROM vector_opts v
        WHERE v.addr = %s
        """,
        [scope_addr, scope_addr],
    ).fetchone()

    tool_addrs = fetch[0]

    tools_fetch = conn.execute(
        """
        SELECT e.header, e.args, n.name
        FROM executables e
            LEFT JOIN names n ON n.addr = e.addr
        WHERE e.addr = ANY(%s)
        """,
        [tool_addrs],
    ).fetchall()

    tools: list[Executable] = []

    for i in tools_fetch:
        Executable()
