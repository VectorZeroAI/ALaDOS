alados_wrapper = require()

M = {}

M.scopes = {}

---@param scope string
---@return function
local function register_tool_generator(scope)
    ---@param name string
    ---@param body string
    ---@return nil
    return function (name, body)
        local tool_f, err = load(body, name.." -- chunkload", "t", M.scopes[scope])
        if err ~= nil and tool_f ~= nil then
            error(err)
        end
        M.scopes[scope][name] = tool_f
    end
end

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

---@param name string
---@return nil
M.register_scope = function (name)
    M.scopes[name] = {}
    M.scopes[name].register_tool = register_tool_generator(name)
    setmetatable(M.scopes[name], {__index=M.base_scope})

end

return M
