"""
Module for LLM interop for lua
"""

import traceback
from collections.abc import Callable, Sequence
from functools import partial

from ...optimiser.traces import core as trace_hooks
from ...utils.llm_to_luastring import llm_to_luastring
from ...utils.logger import log_json
from ..api_calls_handler import api_calls_block
from ..exceptions import ContextLimitExceededError
from ..types import Api, ContextShortState, ErrorState, ExecToolMetaData, Instr, State
from .types import LuaBlock

type LlmCallFunctionPre = Callable[
    [ExecToolMetaData, State, str, Instr], tuple[str, State | None]
]
type LlmCallFunction = Callable[[State, str, Instr], tuple[str, State | None]]


def llm_call_factory_pre(
    checkpoint: Callable[[], None], apis: Sequence[Api]
) -> LlmCallFunctionPre:
    """Part 1 of the llm call function factory. Basically called in each core"""
    return partial(__call_llm, checkpoint, apis)


def llm_call_factory(
    pre_llm_func: LlmCallFunctionPre, metadata_c: ExecToolMetaData
) -> LlmCallFunction:
    """
    Factory closure thingy that partials in the call llm into something
    that doesnt require half the state of the fucking core.

    Intended to be called at each core cycle anew because metadata_c
    """
    return partial(pre_llm_func, metadata_c)


def llm_call_returning_lua_factory(llm_call: LlmCallFunction) -> LlmCallFunction:
    """Factory closure thingy that returns a function that gets the LLMs last LUA block out"""

    def composed_func(
        state: State, prompt: str, instr: Instr
    ) -> tuple[LuaBlock, State | None]:
        result = llm_call(state, prompt, instr)

        if not result:
            return ("", result)

        return (llm_to_luastring(result[0]), None)

    return composed_func


def llm_call_for_luaside(apis: Sequence[Api], prompt: str) -> LuaBlock:
    """
    The llm call for the lua side to be embedded.
    Does not handle the out of context error as well as any other error,
    just passes them through.

    You must partial apis in before exporting to luaside
    """
    llm_output = api_calls_block(apis, lambda: None, prompt)
    if llm_output is None:
        log_json(
            {
                "type": "luaside",
                "status": "fatal",
                "message": "api_calls_block returned none",
                "traceback": "inapplicable or I am to stupid to know how to",
            }
        )
        raise RuntimeError("NO API WORKED")

    lua = llm_to_luastring(llm_output)
    return lua


def __call_llm(
    checkpoint: Callable[[], None],
    apis: Sequence[Api],
    metadata_c: ExecToolMetaData,
    state: State,
    str_instr: str,
    instr: Instr,
) -> tuple[str, State | None]:
    while True:
        try:
            checkpoint()
            llm_output = api_calls_block(apis, checkpoint, str_instr)
            if llm_output is not None:
                return (llm_output, None)
            else:
                continue
        except ContextLimitExceededError as e:
            log_json(
                {
                    "type": "core",
                    "status": "error",
                    "message": str(e),
                    "state": str(state.tag),
                }
            )

            trace_hooks.execution_aborted(str(e), metadata_c.slave_addr)
            return ("", ContextShortState(instr.slave_addr, e, instr, False))
            ## TODO : Untangle this bullshit, like why does it need the entire state of the fucking core?
            ## Like I understand how the thing is half the cores functionality in truth but like WTF

        except Exception as e:  # noqa: BLE001
            log_json(
                {
                    "type": "core",
                    "status": "fatal",
                    "message": str(e),
                    "state": str(state.tag),
                    "traceback": str(traceback.format_exception(e)),
                }
            )
            trace_hooks.execution_aborted(str(e), metadata_c.slave_addr)
            return ("", ErrorState(instr.slave_addr))
