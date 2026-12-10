local alados_tool_wrap = require("wrapper").alados_tool_wrap

local base_scope = {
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

Scope = {}

---@param syscalls table<string, function>
function Scope:setup (syscalls)
    for name, func in pairs(syscalls) do
        base_scope[name] = func
    end
end

local scope_metatable = { __index = base_scope }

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
        scope[name] = alados_tool_wrap(tool_f, name, scope)
    end
end

---@return table
function Scope:new ()
    local scope = {}
    setmetatable(scope, {__index=scope_metatable})

    scope.register_tool = register_tool_generator(scope)

    return scope
end

return Scope
