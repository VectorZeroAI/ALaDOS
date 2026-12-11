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
    table = table,

    scope_doc = "FALLBACK DOC VISIBLE. REPORT ERROR TO USER IF YOU SEE THIS; THIS MEANS SOMETHING WENT TERRIBLY WRONG!!!",
}

Scope = {}

---@class scope 
---@field [string] function|scope


---@param syscalls scope
---@param syscalls_doc string
function Scope:setup (syscalls, syscalls_doc)
    for name, func in pairs(syscalls) do
        base_scope[name] = func
    end

    base_scope.scope_doc = syscalls_doc
end


---@param scope table
---@return function
local function register_tool_generator(scope)

    ---@param name string
    ---@param body string
    ---@param header string
    ---@return nil
    return function (name, body, header)
        local tool_f, err = load(body, name.." -- chunkload", "t", scope)
        if err ~= nil or tool_f == nil then
            error(err)
        end
        scope[name] = alados_tool_wrap(tool_f, name, scope)
        scope.scope_doc = scope.scope_doc.."\n\n"..header
    end
end

---@param top_doc string
---@return table
function Scope:new (top_doc)
    local scope = {}
    setmetatable(scope, {__index=base_scope, __metatable="locked"})
    -- FIX: stdlib is mutable
    -- FIX: tripple check sandbox quality

    scope.register_tool = register_tool_generator(scope)
    scope.scope_doc = scope.scope_doc.."\n\n"..top_doc

    return scope
end

return Scope
