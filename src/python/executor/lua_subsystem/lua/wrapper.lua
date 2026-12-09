--[[
This is the wrapper lua function used for error hadnling.
This assumes a global LlmGetLua(string) -> lua_code_string
This assumes a global DOC string that contains the documentation for the scope
--]]

---@param err string
---@param f_name string
---@param args any[]
---@return string
local function construct_prompt(err, f_name, args)
    return string.format([[
        You encountered an error and have intercepted it in the call to the tool "%s".
        Error: "%s" ; Args: "%s"
        Enviroment Documentation: """%s""".
        Your task is to output a statement that would get the propable intended output,
        or output lua `error()` call with detailed description of the error,
        for the outer interceptor agent.
        Your outputs is interpreted via lua running the last capture like that: ```lua\n(.*)```.
        You must output a block of lua, the last block is interpreted.
        On found error, repeat the block with a correction, only last block of lua is interpred.
        ]],
        f_name, tostring(args), err, DOC
    )
end

---@param err any
---@param args any[]
---@param f_name string
local function try_agentic_recover(err, args, f_name, env)
    local err_str = tostring(err)
    local prompt = construct_prompt(err, f_name, args)

    local recovery_code = LlmGetLua(prompt)
    load(recovery_code, "recovery_code", "t", env)
end


try_agentic_recover()

---@param f function
---@param f_name function
---@diagnostic disable-next-line: unused-function
function AladosToolWrap(f, f_name, env)
    ---@param args ...any
    return function (args)
        xpcall(
            f,
            
        )
    end
end
