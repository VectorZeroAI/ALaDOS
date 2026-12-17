local M = {}

---@param f function
---@param f_name string
---@param env table
---@param iteration number
---@return function
M.alados_tool_wrap = function(f, f_name, env, iteration)
	---@param args any[]
	return function(args)
		local success, result = xpcall(f, M.error_handler, args)
		if not success then
			return M.try_agentic_recover(result, args, f_name, env, iteration)
		end
		return result
	end
end

---@param llm_get_lua_function function
---@return nil
M.setup = function(llm_get_lua_function)
	M.llm_get_lua = llm_get_lua_function
end

---@param err string
M.error_handler = function(err)
	local traceback = debug.traceback()
	return string.format(
		[[
        Traceback: "%s", Error: "%s"
    ]],
		traceback,
		err
	)
end

---@param err string
---@param f_name string
---@param args any[]
---@param scope table
---@return string
M.construct_prompt = function(err, f_name, args, scope)
	return string.format(
		[[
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
		f_name,
		tostring(args),
		err,
		scope.scope_doc
	)
end

---@param original_err any
---@param args any[]
---@param f_name string
---@param scope table
---@param iteration number
---@return any
M.try_agentic_recover = function(original_err, args, f_name, scope, iteration)
	local original_err_str = tostring(original_err)
	if iteration >= 3 then -- TODO: Make this configurable Maybe even with a handler function
		error("Agentic recovery failed because attempts budget exceeded. Last error: " .. original_err_str)
	end

	local prompt = M.construct_prompt(original_err, f_name, args, scope)

	local recovery_code = M.llm_get_lua(prompt)
	local recovery_f, err = load(recovery_code, "recovery_code", "t", scope)
	if err ~= nil or recovery_f == nil then
		error("recovery code loading failed with " .. err .. " original error = '" .. original_err_str .. "'")
	end

	return M.alados_tool_wrap(recovery_f, f_name, scope, iteration)(args)
end

return M
