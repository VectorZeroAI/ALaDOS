"""
The main executor file.
Contains the core function, as well the cores startup logic.
Is the single most complex file in the entire system,
and thus target for refactors to manage that complexity.
"""

import asyncio
import threading
import tomllib
import traceback
from collections.abc import Callable, Sequence
from datetime import datetime

from ..context.item_loaders_registry import load_item
from ..executor.exceptions import ContextLimitExceededError, ParadoxDetected
from ..executor.execute_tool import HEADERS_REGISTRY, execute_tool
from ..interrupts.main import interruptable
from ..optimiser.traces import core as trace_hooks
from ..queue import global_interrupt_queue
from ..sceduler.main import slave_addr_to_instr
from ..utils.config_dir_resolver import config_dir_resolver
from ..utils.config_handlers import load_apis_from_text
from ..utils.conn_factory import Conn, conn_factory
from ..utils.connect_nats import connect_nats
from ..utils.llm_to_json import llm_to_json
from ..utils.logger import log_json
from ..utils.uqueue import Uqueue
from . import embedder
from .api_calls_handler import api_calls_block
from .cronjobs import main as cronjob_handler
from .helpers import (
    construct_final_write,
    fix_llm_response,
    prepare_context_shortening_prompt,
)
from .queue import (
    embedder_queue,
    executor_queue,
    interrupt_queue,
    syscalls_queue_dict_per_slave,
)
from .types import (
    Api,
    ApiCallsState,
    ContextGetState,
    ContextShortState,
    ErrorState,
    ExecToolMetaData,
    ExecuteState,
    FinishState,
    GetSlaveState,
    Instr,
    ParadoxState,
    State,
)

config_dir = config_dir_resolver()
config_file = config_dir / "executor.toml"  # TODO : use config loader
config = tomllib.loads(config_file.read_text())


@interruptable(interrupt_queue, global_interrupt_queue)
def core(
    checkpoint: Callable[[], None], queue: Uqueue[int], apis: Sequence[Api]
) -> None:
    """
    The executor core, handles the execution of tasks.
    Interruptable to handle more prioritised tasks then the task currently being handled.

    !!! IMPORTANT !!!
    ALL STATES THAT ARE DEVIATING FROM STANDART PATH MUST LEAD BACK TO STANDART PATH AT SOME POINT.
    THAT MEANS ADDING THE ContextGen STATE.
    !!! IMPORTANT !!!

    Architecture of states:
        1. GET_SLAVE
        2. CONTEXT_GEN
        3. PREPARE (API calls and getting of tool calls)
        4. EXECUTE (only executes tool calls)
        5. PARADOX
        6. ERROR
        7. CONTEXT_SHORTENING
        8. FINISH (Write the result)

    Transitions (simplified):
        1 -> 2 -> 3 -> 4 -> 8
        3 -> 7 -> 4 -> 3
        4 -> 5 -> 4
        1 -> 6
        2 -> 6
        3 -> 6
        4 -> 6
        5 -> 6
        7 -> 6
        8 -> 6

    Supports nested recovery paths.

    Further documentation of the states inlined as docstrings in the match statement.
    """

    def call_llm(str_instr: str, instr: Instr) -> tuple[str, State | None]:
        while True:
            try:
                checkpoint()
                llm_output = api_calls_block(apis, checkpoint, str_instr)
                if llm_output is not None:
                    return (llm_output, None)
                else:
                    continue
            except ContextLimitExceededError as e:
                print("CONTEXT LIMIT EXCEEDED ERROR")
                log_json(
                    {
                        "type": "core",
                        "status": "error",
                        "message": str(e),
                        "state": str(state.tag),
                    }
                )
                trace_hooks.execution_aborted(str(e), metadata_c)
                return ("", ContextShortState(instr.slave_addr, e, instr, False))

            except Exception as e:  # noqa: BLE001
                print(f"FATAL ERROR {e}, TRACEBACK: {traceback.format_exception(e)}")
                log_json(
                    {
                        "type": "core",
                        "status": "fatal",
                        "message": str(e),
                        "state": str(state.tag),
                        "traceback": str(traceback.format_exception(e)),
                    }
                )
                trace_hooks.execution_aborted(str(e), metadata_c)
                return ("", ErrorState(instr.slave_addr))

    conn: Conn = conn_factory()

    state_queue = Uqueue[State]()

    def set_next_state(state: State) -> None:
        state_queue.prepend(state)

    def add_state(state: State) -> None:
        state_queue.put(state)

    def set_error_state(state: ErrorState) -> None:
        state_queue.clear()
        state_queue.put(state)

    add_state(GetSlaveState())

    while True:
        state: State = state_queue.get()

        match state:
            case GetSlaveState():
                """ This is just the state of awaiting next task. """
                checkpoint()
                slave_addr = queue.get()
                checkpoint()
                set_next_state(ContextGetState(slave_addr, finish=True))

            case ContextGetState():
                """
                This state gets the context using the slave_addr_to_instr method from the context stack. 

                Sets the occ_timestamp AND the finish flag and passes them on.
                The core idea is that if the API calls state or Execution state were called on a different
                path from the normal execution path, the finish would be false,
                and thus anouther path for that very same slave can be achieved.
                """
                curr = state
                try:
                    checkpoint()
                    with conn.transaction():
                        instr = slave_addr_to_instr(curr.slave_addr, conn)
                except Exception as e:  # noqa: BLE001
                    log_json(
                        {
                            "type": "core",
                            "status": "fatal",
                            "message": str(e),
                            "state": str(state),
                        }
                    )

                    checkpoint()
                    set_error_state(ErrorState(curr.slave_addr))
                    continue

                str_instr = " ".join(
                    [
                        f"CONTEXT: {instr.context} CONTEXT END",
                        f"INSTRUCTION: {instr.instruction} INSTRUCTION END",
                    ]
                )

                checkpoint()
                set_next_state(
                    ApiCallsState(str_instr, instr, datetime.now(), finish=curr.finish)
                )

            case ApiCallsState():
                """
                This is the API calls state, that just calls API and creates the tool calls block.
                Passes occ_timestamp through. 
                Passes the finish flag through.
                """
                curr = state
                checkpoint()
                try:
                    llm_output, next_state = call_llm(curr.str_instr, curr.instr)
                    if next_state:
                        set_next_state(next_state)
                        continue
                    print(f"LLM OUTPUT: {llm_output}")

                except Exception as e:  # noqa: BLE001
                    log_json(
                        {
                            "type": "core",
                            "status": "fatal",
                            "message": str(e),
                            "state": str(state.tag),
                        }
                    )
                    set_error_state(ErrorState(curr.instr.slave_addr))
                    continue

                checkpoint()
                try:
                    tool_calls = llm_to_json(llm_output)
                except ValueError as e:
                    log_json(
                        {
                            "type": "core",
                            "status": "error",
                            "message": str(e),
                            "state": str(state.tag),
                        }
                    )
                    checkpoint()
                    tool_calls = fix_llm_response(curr.instr, llm_output)
                    checkpoint()

                set_next_state(
                    ExecuteState(
                        tool_calls, curr.instr, curr.occ_timestamp, finish=curr.finish
                    )
                )

            case ExecuteState():
                """
                This is the execution state, it executes the tool calls block,
                and has a big retry mashine.
                occ_timestamp gets passed through from the GetContextState.
                """
                curr = state

                checkpoint()
                metadata_c = ExecToolMetaData(
                    curr.instr.master_addr,
                    conn,
                    curr.instr.slave_addr,
                    config.get("context_limit", 40000),
                    syscalls_queue=syscalls_queue_dict_per_slave[curr.instr.slave_addr],
                    nats=asyncio.run(connect_nats()),
                    occ_last_change=curr.occ_timestamp,
                )

                results = []

                original_tool_calls_amount = len(curr.tool_calls)

                checkpoint()
                with conn.transaction():
                    trace_hooks.new_execution(metadata_c.slave_addr)

                    checkpoint()
                    for i, call in enumerate(
                        curr.tool_calls
                    ):  # TODO : Factor all loops out into states of the state mashine!!!
                        checkpoint()
                        try:
                            with conn.transaction():
                                trace_hooks.tool_executing(metadata_c.slave_addr, call)
                                checkpoint()
                                results.append(execute_tool(call, metadata_c))

                            ## TODO : Think about maybe restructuring this into a more batch styled execution.
                            ## Although error handling may become problematic. Think about it.

                        except ParadoxDetected as e:
                            paradox_e: ParadoxDetected = e
                            set_next_state(
                                ParadoxState(
                                    paradox_e, curr.instr, datetime.now(), curr.finish
                                )
                            )
                            checkpoint()
                            trace_hooks.execution_aborted(
                                str(paradox_e), metadata_c.slave_addr
                            )
                            break

                        except Exception as e:  # noqa: BLE001
                            trace_hooks.tool_errored(str(e), metadata_c.slave_addr)
                            log_json(
                                {
                                    "type": "core",
                                    "subtype": "tool",
                                    "status": "error",
                                    "message": str(e),
                                    "state": str(state.tag),
                                    "action": "attempting recovery",
                                }
                            )
                            curr.error_count += 1

                            checkpoint()
                            if curr.error_count > original_tool_calls_amount:
                                log_json(
                                    {
                                        "type": "core",
                                        "subtype": "tool",
                                        "status": "fatal",
                                        "message": "Recursive tool call errors detected!",
                                        "state": str(state.tag),
                                    }
                                )
                                set_error_state(ErrorState(curr.instr.slave_addr))
                                trace_hooks.execution_aborted(
                                    "RECURSIVE TOOL CALL ERRORS DETECTED.", metadata_c
                                )
                                break

                            checkpoint()
                            prompt = f"""The following tool call failed for the following reason: {call}, {e}
                            Your task is to figure out what went wrong there, and create a working tool call.
                            Here is what it attempted to do "{curr.instr.instruction}".
                            The following is the tool call format instructions and all the valid tools:
                                      """ + "\n".join(
                                HEADERS_REGISTRY["general"]
                            )  # BUG : Extremely high bug potential when migrating from hardcoded scopes!!!

                            n_llm_out, n_state = call_llm(prompt, curr.instr)
                            checkpoint()
                            if n_state:
                                set_next_state(n_state)
                                break
                            try:
                                n_tool_calls = llm_to_json(n_llm_out)
                            except ValueError:
                                log_json(
                                    {
                                        "type": "core",
                                        "status": "error",
                                        "message": str(e),
                                        "state": str(state.tag),
                                    }
                                )
                                n_tool_calls = fix_llm_response(curr.instr, n_llm_out)
                            for j, ntc in enumerate(n_tool_calls, 1):
                                checkpoint()
                                curr.tool_calls.insert(i + j, ntc)

                        ## NOTE : This inserts the new tool calls in,
                        ## wich is way better then repeating all the mashienery of execution.

                    else:
                        ## NOTE : This only happens if the for-loop wasnt broken out,
                        ## Wich means that all the routes that go to entirely different states actually
                        ## work without this one finishing prepaturely.
                        if curr.finish:
                            set_next_state(FinishState(results, metadata_c, curr.instr))

            case FinishState():
                """
                The core finish state manages the explanation of the function results itself,
                it doesnt require the function results to themself explain themself,
                so basically that entire logic line will have to be refactored,
                whereever its seen.
                """
                curr = state

                result_str = construct_final_write(
                    curr.results, conn, curr.metadata_c.slave_addr
                )

                checkpoint()

                conn.execute(  # pyright: ignore[reportUnusedCallResult]
                    """
                SELECT new_result(%s, %s);
                             """,
                    (result_str, curr.instr.result_addr),
                )

                items = curr.metadata_c.embedder_queue.get_all()
                for i in items:
                    embedder_queue.put(i)

                set_next_state(GetSlaveState())

            case ContextShortState():
                curr = state
                checkpoint()
                set_next_state(
                    ApiCallsState(
                        prepare_context_shortening_prompt(curr.error, conn, curr.instr),
                        curr.instr,
                        occ_timestamp=datetime.now(),
                        finish=False,
                    )
                )
                add_state(ContextGetState(curr.instr.slave_addr, curr.finish))
                """
                This means that first it will execute the entire chain of the context shortening tool calls and API calls,
                and then it will execute the normal path again from ContextGetState.
                """

            case ParadoxState():
                ## TODO : When reusable master templates are implemented
                ## Turn this into a reusable master template
                ## With all the required logic for a robust paradox resolver.

                curr = state

                items = curr.paradox_e.items
                addrs_items = conn.resolve_to_addrs(items)
                checkpoint()

                addrs_types = conn.execute(
                    """
                SELECT addr, type FROM addrs_tables WHERE addr = ANY(%s);
                             """,
                    (addrs_items,),
                ).fetchall()

                checkpoint()
                prompt = f"""
                Your task is to resolve the following paradox in the following items.
                Your task is to resolve the following paradox in the following items.
                Your task is to resolve the following paradox in the following items.
                ITEMS: {[load_item(a[0], a[1], conn) for a in addrs_types]} ITEMS END.
                PARADOX: {curr.paradox_e.paradox} PARADOX END.
                AVAILABLE TOOLS: {HEADERS_REGISTRY["context"]} AVAILABLE TOOLS END.
                    """
                checkpoint()

                set_next_state(ApiCallsState(prompt, curr.instr, curr.time, False))
                checkpoint()
                add_state(ContextGetState(curr.instr.slave_addr, curr.finish))

            case ErrorState():
                curr = state
                checkpoint()
                with conn.transaction():
                    conn.execute(  # pyright: ignore[reportUnusedCallResult]
                        """
                    UPDATE results
                        SET status = 'error'
                    FROM slaves s
                    WHERE s.addr = %s
                        AND results.addr = s.result_addr;
                                 """,
                        (curr.slave_addr,),
                    )
                checkpoint()
                set_next_state(GetSlaveState())


def core_thread(queue: Uqueue[int], apis: Sequence[Api]) -> None:
    try:
        core(
            queue, apis
        )  # This is valid, because checkpoint is part of the interruptable decorator, and is injected at decoration time.
    except Exception as e:
        print(f"CORE THREAD ERRORED OUT: {e}")
        raise RuntimeError(f"CORE THREAD FAILED: {e}") from e


def startup() -> None:
    """The startup function that starts up the whole executor system"""

    apis = load_apis_from_text(config_file.read_text())

    for _ in range(config["cores_number"]):
        threading.Thread(
            target=core_thread, args=(executor_queue, apis), daemon=True
        ).start()

    embedder.setup()
    cronjob_handler.setup()


"""

config structure is the following: 
    executor.toml,
    sceduler.toml,
    db.toml,
    permissions.toml
    main.toml
    IO.toml
    etc.


An example of an expected executor.toml is:

´´´
cores_number = 12
[[apis]]
url = "http://example.com/v1/completions/example"
key = "example-api-key"
model = "IAMSTUPIDMODELEXAMPLE"
[[apis]]
url = "lazy me"
key = "lazy me"
model = sonnet
claude = true
´´´

"""
