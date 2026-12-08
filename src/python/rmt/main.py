#!/usr/bin/env python3

import re
from copy import copy
from dataclasses import asdict
from typing import Sequence, get_args
from traceback import format_exception

from psycopg.types.json import Jsonb

from ..utils.logger import log_json
from ..executor.types import SlaveScope, SlaveScope_
from ..types import ReferenceTo
from ..utils.conn_factory import Conn
from ..utils.sr_edit import SearchAndReplaceBlock, _sr_block_parser
from .dsl import parse, serialise


def serialize(addr: ReferenceTo, conn: Conn) -> str:
    """Serialises a workflow into an structured text representation for the llm."""
    return serialise(addr, conn)


def create_from_serial(
    expression: str, conn: Conn, name: str | None = None
) -> ReferenceTo:
    """Creates a workflow from a serial expression of one. Basically DSL for workflows."""

    parsed = parse(expression)

    jsonb_parsed = Jsonb([asdict(p) for p in parsed])

    return conn.execute_fetchval(
        "SELECT save_rmt(p_parsed_rmt := %s, p_name := %s)", (jsonb_parsed, name)
    )


def create_from_master(
    master_addr: ReferenceTo, conn: Conn, name: str | None = None
) -> ReferenceTo:
    """
    Creates a workflow from a master goal.
    Fully automatically, except it doesnt place variables anywhere.
    """

    SLAVE_INSTR = 0
    SLAVE_ADDR = 1
    SLAVE_SCOPE = 2
    SLAVE_RES_ADDR = 3
    SLAVE_DEPS = 4

    rmt_addr = conn.execute_fetchval("""
    INSERT INTO reusable_master_templates DEFAULT VALUES RETURNING addr;
                            """)

    slaves = conn.execute(
        """
    SELECT instruction, addr, scope, result_addr FROM slaves WHERE master_addr = %s;
                          """,
        (master_addr,),
    ).fetchall()

    slave_addrs = [s[SLAVE_ADDR] for s in slaves]

    slaves = [[i for i in s] for s in slaves]
    # NOTE:  This shenanigan transforms List[TupleRow] type into List[List] type.

    """
    Now we also have to remove the planner slaves as they would only hinder the rmt.
    Notice to future me: Expand this section with any sysinternal slaves that were added. 
    """

    names = conn.execute(
        """
    SELECT name, addr FROM names WHERE addr = ANY(%s)
                         """,
        (slave_addrs,),
    ).fetchall()

    for n in names:
        if n[0].startswith("planner_"):
            for i in reversed(
                range(len(slaves))
            ):  # Its fine cause I reverse the order, and now I can do this.
                if slaves[i][SLAVE_ADDR] == n[1]:
                    slaves.pop(i)

    slave_addrs = [
        s[SLAVE_ADDR] for s in slaves
    ]  # Redefine slave addrs for deps to not include already cut out slaves.

    deps_addrs = [s[SLAVE_RES_ADDR] for s in slaves]

    deps = conn.execute(
        """
    SELECT slave_addr, req_addr FROM slave_req WHERE slave_addr = ANY(%s) AND req_addr = ANY(%s)
                        """,
        (slave_addrs, deps_addrs),
    ).fetchall()

    deps = [[i for i in dep] for dep in deps]
    # NOTE:  This shenanigan transforms List[TupleRow] type into List[List] type.

    for s in slaves:
        s.append([])

    for s in slaves:
        new_addr = conn.execute_fetchval("SELECT new_addr();")
        for d in deps:
            if d[0] == s[SLAVE_ADDR]:
                d[0] = new_addr

            if d[1] == s[SLAVE_RES_ADDR]:
                d[1] = new_addr

        s[SLAVE_ADDR] = new_addr

    """
    So we moved the addresses into the new ones,
    now we have to go populate the deps field in the slaves list,
    and then we can just write back to the DB.
    """

    for s in slaves:
        for d in deps:
            if d[0] == s[SLAVE_ADDR]:
                s[SLAVE_DEPS].append(d[1])

    """
    Now writeback to DB
    """

    for s in slaves:
        conn.execute(
            """
    INSERT INTO rmt_slaves(template_addr, deps, addr, instruction, scope)
    VALUES(%s, %s, %s, %s, %s)
                     """,
            (rmt_addr, s[SLAVE_DEPS], s[SLAVE_ADDR], s[SLAVE_INSTR], s[SLAVE_SCOPE]),
        )

    if name is not None:
        conn.execute(
            """
        INSERT INTO names(name, addr) VALUES(%s, %s)
                     """,
            (name, rmt_addr),
        )

    return rmt_addr


def create_from_range(
    start_node_id: str | int,
    conn: Conn,
    end_node_id: str | int,
    name: str | None = None,
) -> ReferenceTo:
    """Creates a workflow from a range of slaves. They must be connected to eachother directly via the DAG, else ValueError is raised."""

    start_node_id = conn.resolve_to_addr(start_node_id)
    end_node_id = conn.resolve_to_addr(end_node_id)

    forwards_nodes = conn.execute_fetchval(
        "SELECT recursive_walk_forwards_slaves_dag(%s);", (start_node_id,)
    )
    backwards_nodes = conn.execute_fetchval(
        "SELECT recursive_walk_backwards_slaves_dag(%s);", (end_node_id,)
    )
    #    print(f"forwards_nodes: {forwards_nodes}")
    #    print(f"backwards nodes: {backwards_nodes}")

    forwards_nodes = [r for r in forwards_nodes]
    backwards_nodes = [r for r in backwards_nodes]

    #    print(f"forwards_nodes as list: {forwards_nodes}")
    #    print(f"backwards nodes as list: {backwards_nodes}")

    forwards_nodes = set(forwards_nodes)
    backwards_nodes = set(backwards_nodes)

    intersection: set[int] = (
        forwards_nodes & backwards_nodes
    )  # NOTE : This weird sign here is doing the intersection detection work.
    #    print("intersection addresses:", intersection )
    #    print("intersection as list: ", [ a for a in intersection])

    if len(intersection) < 2:
        raise ValueError("Items do not intersect!")

    """
    Okay, so we have the steps now,
    so what we do is we copy slaves from slaves and slave_req into rmt_slaves,
    as well as init the rmt template in its respective table.
    """

    INSTRUCTION = 0
    SCOPE = 1
    ADDR = 2

    slaves = conn.execute(
        """
    SELECT instruction, scope, addr FROM slaves WHERE addr = ANY(%s::BIGINT[])
        """,
        ([a for a in intersection],),
    ).fetchall()

    deps = conn.execute(
        """
    SELECT s.addr, sr.slave_addr
    FROM slave_req sr
        JOIN slaves s ON sr.req_addr = s.result_addr
    WHERE sr.slave_addr = ANY(%s::BIGINT[])
                        """,
        ([a for a in intersection],),
    ).fetchall()

    slaves_deps = {}

    #    print(f"Deps fetch : {deps}")

    for s in slaves:
        #        print(f"initing slaves_deps[{s[ADDR]}]")
        slaves_deps[s[ADDR]] = []

    for d in deps:
        #        print(f"sorting {d[0]} to {d[1]}")
        slaves_deps[d[1]].append(d[0])

    slaves = [[i for i in s] for s in slaves]

    rmt_addr = conn.execute_fetchval("""
    INSERT INTO reusable_master_templates DEFAULT VALUES RETURNING addr;
                 """)

    #    print(f"slaves: {slaves}")
    for s in slaves:
        new_addr = conn.execute_fetchval("SELECT new_addr();")
        #        print(f"new_addr: {new_addr}", f"slave: {s}")
        #        print(f"slaves_deps.values : {slaves_deps.values()}, slave_deps.items : {slaves_deps.items()}")
        for k, sd in slaves_deps.items():
            #            print(f"sd: {sd}, k: {k}")
            for indx, d in enumerate(sd):
                #                print(f"indx, d: {indx}, {d}")
                if d == s[ADDR]:
                    #                    print(f"replacing {d}, wich is {s[ADDR]} with {new_addr}")
                    slaves_deps[k][indx] = new_addr

        #        print(f"reasigning deps from {s[ADDR]} to {new_addr}")
        slaves_deps[new_addr] = slaves_deps.get(s[ADDR])
        s[ADDR] = new_addr

    conn.executemany(
        """
    INSERT INTO rmt_slaves(template_addr, deps, instruction, scope, addr) VALUES(%s, %s, %s, %s, %s)
        """,
        [
            (rmt_addr, slaves_deps.get(s[2], []), s[INSTRUCTION], s[SCOPE], s[ADDR])
            for s in slaves
        ],
        False,
    )

    if name:
        conn.execute(
            """
        INSERT INTO names(name, addr) VALUES(%s, %s);
                     """,
            (name, rmt_addr),
        )

    return rmt_addr


def delete_node(node_id: ReferenceTo, conn: Conn, concatenate: bool = True) -> None:
    """
    Deletes a node from an rmt, via the addr or name.

    concatenate: If true, it will concatenate the 2 resulting DAGs,
    so that the execution line doesnt get broken, if false,
    wont do anything and just errase the node and all edges to it with it.

    example:
        delete node 2
        rmt:
            (1) -> (2) -> (3)
        result with concatenate = True:
            (1) -> (3)
        result with concatenate = False:
            (1)
            (2)

    """

    with conn.transaction():
        required_by = conn.execute(
            """
        SELECT addr FROM rmt_slaves WHERE %s = ANY(deps);
                                  """,
            (node_id,),
        ).fetchall()

        required_by = [r[0] for r in required_by]

        if concatenate:
            requirements = conn.execute_fetchval(
                """
            SELECT deps FROM rmt_slaves WHERE addr = %s;
                                        """,
                (node_id,),
            )
            if requirements is None:
                requirements = []

            conn.execute(
                """
                UPDATE rmt_slaves
                    SET deps = array_cat(
                        COALESCE(deps, ARRAY[]::BIGINT[]),
                        (
                            SELECT array_agg(DISTINCT requirement)
                            FROM unnest(%s) AS required_by, unnest(%s) AS requirement
                            WHERE required_by = rmt_slaves.addr
                                AND requirement <> ALL(COALESCE(deps, ARRAY[]::BIGINT[]))
                        )
                    )
                WHERE addr = ANY(%s)
                         """,
                (required_by, requirements, required_by),
            )

        conn.execute(
            """
        DELETE FROM addrs WHERE addr = %s
                     """,
            (node_id,),
        )

        conn.execute(
            """
            UPDATE rmt_slaves
                SET deps = array_remove(deps, %s)
            WHERE addr = ANY(%s)
                     """,
            (node_id, required_by),
        )


def insert_node(
    rmt_id: ReferenceTo,
    instruction: str,
    conn: Conn,
    name: str | None = None,
    scope: SlaveScope_ = "general",
    depends_on: Sequence[ReferenceTo | str] = [],
    required_by: Sequence[ReferenceTo | str] = [],
) -> ReferenceTo:
    """Inserts a node into the rmt DAG."""

    depends_on = conn.resolve_to_addrs(depends_on)
    required_by = conn.resolve_to_addrs(required_by)

    with conn.transaction():
        addr = conn.execute_fetchval(
            """
        INSERT INTO rmt_slaves(template_addr, instruction, scope, deps)
        VALUES(%s, %s, %s, %s)
        RETURNING addr
                     """,
            (rmt_id, instruction, scope, depends_on),
        )
        conn.execute(
            """
        UPDATE rmt_slaves
            SET deps = array_append(deps, %s)
        WHERE addr = ANY(%s)
                         """,
            (addr, required_by),
        )
        if name:
            conn.execute(
                """
            INSERT INTO names(name, addr) VALUES(%s, %s);
                         """,
                (name, addr),
            )

    return addr


def activate_as_master(
    rmt_addr: ReferenceTo,
    conn: Conn,
    depends_on: Sequence[int | str] = [],
    required_by: Sequence[int | str] = [],
    inputs: dict[str, str] = {},
) -> ReferenceTo:
    """
    Activates the workflow as a dedicated master. Encapsulated insdead of inlined.

    DETAILS:
        depends_on are backwards facing edges into the DAG
        required_by are the forward facing edges, e.g. they have to be inverse applied.
        inputs are for later when insertable variables come into place.

    Returns activated masters addr.
    """

    depends_on = list(depends_on)

    depends_on = conn.resolve_to_addrs(depends_on)

    with conn.transaction():
        master_addr = conn.execute_fetchval("""
        SELECT new_addr();
                                            """)

        conn.execute(
            """
        INSERT INTO names(name, addr) VALUES('_rmt_activation'||nextval('global_rmt_activation_serial'), %s)
                     """,
            (master_addr,),
        )

        conn.execute(
            """
        SELECT new_master(p_instruction := 'NONE'::TEXT, req_addrs := %s::BIGINT[], p_addr := %s::BIGINT); 
                     """,
            (depends_on, master_addr),
        )

    master_result_addr = conn.execute_fetchval(
        """
        SELECT result_addr FROM masters WHERE addr = %s;
                                      """,
        (master_addr,),
    )

    required_by = conn.resolve_to_addrs(required_by)

    if len(required_by) > 0:
        conn.executemany(
            """
        INSERT INTO slave_req(slave_addr, req_addr) VALUES (%s, %s)
                        """,
            [(i, master_result_addr) for i in required_by],
            returning=False,
        )

    rmt_template = conn.execute(
        """
    SELECT addr,
        instruction,
        scope,
        deps
    FROM rmt_slaves
    WHERE template_addr = %s
    """,
        [
            rmt_addr,
        ],
    ).fetchall()

    """
    And now its time to translate the deps. So, I need to update the entire thing.
    I will do it naively, cause the thing is,
        if performance of this thing will be bad enough to care,
        I will rewrite into plpgsql, and get some speed there.
    As long as this is not the case, I will just continue with the O(n * n) approach.
    """

    rmt_template = [
        {"addr": t[0], "instruction": t[1], "scope": t[2], "deps": t[3]}
        for t in rmt_template
    ]

    for i in rmt_template:
        old_addr = copy(i["addr"])

        i["addr"] = conn.execute_fetchval("SELECT new_addr()")
        i["result_addr"] = conn.execute_fetchval("SELECT new_addr()")

        conn.execute(
            "INSERT INTO results(addr) VALUES(%s)",
            [
                i["result_addr"],
            ],
        )

        for j in rmt_template:
            if j["deps"] is None:
                continue
            for indx, k in enumerate(j["deps"]):
                if k == old_addr:
                    j["deps"][indx] = i["result_addr"]

    """
    In this part here we replace all the placeholders in format of ${{key}} 
    with their value under the key in p_inputs. 
    """

    all_keys = set()
    key_regex_pattern = r"\$\{\{([a-zA-Z0-9_]+)\}\}"

    for i in rmt_template:
        all_keys.update(re.findall(key_regex_pattern, i["instruction"]))

    missing_keys = [key for key in all_keys if key not in inputs]
    redundant_keys = [key for key in inputs if key not in all_keys]

    if missing_keys and redundant_keys:
        raise ValueError(
            f"Keys {missing_keys} are missing from inputs. Additionally, the following redundant keys were found: {redundant_keys}"
        )

    if missing_keys:
        raise ValueError(f"Keys {missing_keys} are missing from inputs.")

    if redundant_keys:
        log_json(
            {
                "type": "rmt",
                "subtype": "activate_as_master function",
                "status": "warning",
                "msg": f"redundant keys found: {redundant_keys}.",
                "backtrace": f"{format_exception(Exception())}",
            }
        )

    def replace_match(match):
        key = match.group(1)
        return str(inputs[key])

    for i in rmt_template:
        i["instruction"] = re.sub(key_regex_pattern, replace_match, i["instruction"])

    for i in rmt_template:
        conn.execute(
            """SELECT new_slave(
            p_master_addr := %s,
            p_instruction := %s,
            p_requires := %s,
            p_result_addr := %s,
            p_slave_scope := %s
        )""",
            [master_addr, i["instruction"], i["deps"], i["result_addr"], i["scope"]],
        )
    return master_addr


def edit_instruction(
    node_id: ReferenceTo, sr_block: SearchAndReplaceBlock, conn: Conn
) -> None:

    instruction = conn.execute_fetchval(
        "SELECT instruction FROM rmt_slaves WHERE addr = %s", (node_id,)
    )

    search, replace = _sr_block_parser(sr_block)

    assert isinstance(instruction, str)

    instruction = instruction.replace(search, replace)

    conn.execute(
        """
    UPDATE rmt_slaves
        SET instruction = %s
    WHERE addr = %s
        """,
        (instruction, node_id),
    )


def change_scope(
    rmt_slave_addr: ReferenceTo, new_scope: SlaveScope, conn: Conn
) -> None:

    if new_scope not in get_args(SlaveScope):
        raise ValueError(
            f"given new scope {new_scope} not in allowed scopes {get_args(SlaveScope)}"
        )

    conn.execute(
        """
    UPDATE rmt_slaves
        SET scope = %s
    WHERE addr = %s;
                 """,
        (new_scope, rmt_slave_addr),
    )
