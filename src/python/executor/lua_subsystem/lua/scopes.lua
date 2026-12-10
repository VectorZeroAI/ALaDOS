local alados_wrapper = require("wrapper").alados_tool_wrap

M = {}

M.scopes = {}

M.base_scope = {
    -- Language primitives
    assert = assert,
    error = error,
    ipairs = ipairs,
    pairs = pairs,
    next = next,
    pcall = pcall,
    xpcall = xpcall,
    select = select,
    tonumber = tonumber,
    tostring = tostring,
    type = type,

    -- Metatables
    getmetatable = getmetatable,
    setmetatable = setmetatable,
    rawequal = rawequal,
    rawget = rawget,
    rawset = rawset,
    rawlen = rawlen,

    -- Iteration
    coroutine = {
        create = coroutine.create,
        resume = coroutine.resume,
        running = coroutine.running,
        status = coroutine.status,
        wrap = coroutine.wrap,
        yield = coroutine.yield,
    },

    -- Functional utilities
    math = math,
    string = string,
    table = table
}

---@param scope table
---@return function
local function register_tool_generator(scope)
    ---@param name string
    ---@param body string
    ---@return nil
    return function (name, body)
        local tool_f, err = load(body, name.." -- chunkload", "t", scope)
        if err ~= nil or tool_f == nil then
            error(err)
        end
        scope[name] = alados_wrapper(tool_f, name, scope)
    end
end

---@param name string
---@return nil
M.register_scope = function (name)
    local scope = {}
    M.scopes[name] = scope
    scope.register_tool = register_tool_generator(scope)
    setmetatable(scope, {__index=M.base_scope})
end

return M
