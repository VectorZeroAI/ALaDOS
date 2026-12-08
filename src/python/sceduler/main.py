#!/usr/bin/env python3

"""
The sceduler subsystem.

Has the function setup(), which first reconstructs the state in memory from the DB, and then spawns the thread.

Consists of 1 thread, that listens on the "new_result_inserted" postgres chanell,
Tracks which tasks are already being executed, and executes all the other tasks.
"""

import threading

from pydantic import TypeAdapter
from traceback import format_exception

from ..context.main import resolve_context
from ..context.types import SlaveObj
from ..executor.queue import executor_queue
from ..executor.types import Instr
from ..utils.conn_factory import Conn, conn_factory
from ..utils.logger import log_json

instr_json_validator = TypeAdapter(Instr)


def slave_addr_to_instr(slave_addr: int, conn: Conn) -> Instr:
    """resolves a slave addr to an instruction object, including context resolution."""

    context_prefetch = conn.execute(
        """
    SELECT s.instruction,
        s.master_addr,
        n.name,
        s.result_addr,
        s.scope
    FROM slaves s
        LEFT JOIN names n ON n.addr = s.result_addr
    WHERE s.addr = %s;
                                    """,
        (slave_addr,),
    ).fetchone()

    assert context_prefetch is not None

    context = resolve_context(
        SlaveObj(
            slave_addr,
            context_prefetch[0],
            context_prefetch[1],
            context_prefetch[2],
            context_prefetch[4],
        ),
        conn,
    )

    instruction = Instr(
        result_addr=context_prefetch[3],
        instruction=context_prefetch[0],
        master_addr=context_prefetch[1],
        context=context,
        slave_addr=slave_addr,
        scope=context_prefetch[4],
    )

    return instruction


def new_slave_listener_thread():
    """The sceduler thread that listens to Postgres telling it what slaves are unblocked, and sceduling them for execution."""
    conn = conn_factory()
    try:
        conn.execute("LISTEN slaves_ready")
        print("sceduler_listener_thread_ready")
        for n in conn.notifies():
            try:
                if n.channel != "slaves_ready":
                    print(f"notification {n} arrived, but chanell wasnt slaves_ready")
                    continue
                executor_queue.put(int(n.payload))
                print(f"Put {int(n.payload)} into the executor queue")
            except Exception as e:
                print(f"sceduler new_slave_listener_thread errored: {e}")
                continue
    finally:
        try:
            conn.close()
        except Exception:
            pass

    log_json(
        {
            "type": "scheduler",
            "subtype": "thread",
            "status": "fatal",
            "msg": "Scheduler thread exited for some reason!",
            "backtrace": f"{format_exception(Exception('Backtrace'))}",
        }
    )
    print("SCHEUDLER THREAD BROKE!!!")


def setup() -> None:
    threading.Thread(target=new_slave_listener_thread, daemon=True).start()

    conn = conn_factory()

    unblocked_slave_addrs = conn.execute("""
    SELECT s.addr FROM slaves s
        INNER JOIN results own ON s.result_addr = own.addr
        INNER JOIN masters m ON m.addr = s.master_addr
        LEFT JOIN master_req mr ON mr.master_addr = m.addr
        LEFT JOIN results m_r ON m_r.addr = mr.req_addr
    WHERE NOT EXISTS (
        SELECT 1
        FROM slave_req sr
            INNER JOIN results r ON sr.req_addr = r.addr
        WHERE sr.slave_addr = s.addr
            AND r.ready IS FALSE
            AND r.status NOT LIKE '%error%'
        )
        AND own.ready = FALSE
        AND (m_r.ready IS NULL OR m_r.ready = TRUE)
                                         """).fetchall()

    for addr in unblocked_slave_addrs:
        executor_queue.put(addr[0])

    print("startup of the sceduler finished.")
