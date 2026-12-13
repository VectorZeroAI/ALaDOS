# Lua tools functionality

Lua integration lib = `Lupa`

## Core changes

```python
lua = get_LuaRuntime(scope: str)
result = lua.execute(agent_response_with_lua_parsed_out)
```

## Convention

You return result. Result can be anything.

## Scope

A scope is just a list of tools that it defines, so we can lazily load and JIT the tools.

Basically we build a higher order utility to lazy + memorize the values.
Then I just register the function that loads the globals.
Then I just JIT tools on first use. -- later, doesn't matter now


## Error recovery

Top level restart on error works the same as in the json version.
Inside recovery done via wrapper lua function with a bindings to python llm re prompting infrastructure

## Work with DSL

Lua allows pretty good [[]] DSL integrations, as well as the serialisation of data still is way better of in DSL then in JSON.
