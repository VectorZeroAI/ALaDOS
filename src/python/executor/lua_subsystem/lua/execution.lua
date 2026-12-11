local wrapper = require("wrapper")

local M = {}

---@param lua_block string
---@param scope table
---@param llm_call function
---@return any
M.execute_lua_block = function (lua_block, scope, llm_call)
    local block, err = load(lua_block, "=agents actions", "t", scope)
    if err ~= nil or block == nil then
        error("Agents actions block failed loading with '"..err.."'")
    end

    wrapper.setup(llm_call)

    local f = wrapper.alados_tool_wrap(block, "=agents actions", scope)
    -- FIXME: Infinite recursion
    return f()
end

return M
