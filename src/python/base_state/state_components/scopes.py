"""
Here is defined the base library of scopes for the ALaDOS system
"""

from ...base_state.registry import register
from ..types import Scope

register(Scope("general"))
register(
    Scope(
        "context",
        "Your task should be to manage context. Thus you should not attempt to do anything else, and error if your task is anything unrelated to context.",
    )
)
register(Scope(""))
