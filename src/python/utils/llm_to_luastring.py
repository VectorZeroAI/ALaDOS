import regex as re

from ..executor.lua_subsystem.types import LuaBlock

pattern = r"```[ \t]*\r?\n(.*?)```"
regex = re.compile(pattern, re.DOTALL)


def llm_to_luastring(string: str) -> LuaBlock:
    """Get last lua block out with regex"""
    matches = regex.findall(string)
    if not matches:
        raise ValueError("No lua block found")
    return matches[-1].rstrip("\n")
