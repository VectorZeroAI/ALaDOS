local M = {}

---@param err string
local function error_handler(err)
	local traceback = debug.traceback()
	return string.format(
		[[
        Traceback: "%s", Error: "%s"
        ]],
		traceback,
		err
	)
end

---@param f function
---@param f_name string
---@param env table
---@param iteration number
---@param cumulative_error string
---@return function
M.alados_tool_wrap = function(f, f_name, env, iteration, cumulative_error)
	-- TODO: Try merge these 2 functions and see how that goes. Maybe it works out better

	---@param args any[]
	return function(args)
		local success, result = xpcall(f, error_handler, args)
		if not success then
			return M.try_agentic_recover(result, args, f_name, env, iteration, cumulative_error .. result)
		end
		return result
	end
end

---@param llm_get_lua_function function
---@return nil
M.setup = function(llm_get_lua_function)
	M.llm_get_lua = llm_get_lua_function
end

---@param error_str string
---@return string
local function cumulative_error_gen_string(error_str)
	if error_str == "" then
		return ""
	else
		return string.format(
			[[
            Previously encountered errors, accumulated: %s
            ]],
			error_str
		)
	end
end

---@param err string
---@param f_name string
---@param args any[]
---@param scope table
---@param cumulative_error string
---@return string
local function construct_prompt(err, f_name, args, scope, cumulative_error)
	return string.format(
		[[
        You encountered an error and have intercepted it in the call to the tool "%s".
        Error: "%s" ; Args: "%s"
        Enviroment Documentation: """%s""". %s
        Your task is to output a statement that would get the propable intended output,
        or output lua `error()` call with detailed description of the error,
        for the outer interceptor agent.
        Your outputs is interpreted via lua running the last capture like that: ```lua\n(.*?)```.
        You must output a block of lua, the last block is interpreted.
        On found error, repeat the block with a correction, only last block of lua is interpred.
        ]],
		f_name,
		tostring(args),
		err,
		scope.scope_doc,
		cumulative_error_gen_string(cumulative_error)
	)
end

---@param original_err any
---@param args any[]
---@param f_name string
---@param scope table
---@param iteration number
---@param cumulative_error string
---@return any
M.try_agentic_recover = function(original_err, args, f_name, scope, iteration, cumulative_error)
	local original_err_str = tostring(original_err)
	if iteration >= 3 then -- TODO: Make this configurable Maybe even with a handler function
		error("Agentic recovery failed because attempts budget exceeded. Last error: " .. original_err_str)
	end

	local prompt = construct_prompt(original_err, f_name, args, scope, cumulative_error)

	local recovery_code = M.llm_get_lua(prompt)
	local recovery_f, err = load(recovery_code, "recovery_code", "t", scope)
	if err ~= nil or recovery_f == nil then
		error("recovery code loading failed with " .. err .. " original error = '" .. original_err_str .. "'")
	end

	return M.alados_tool_wrap(recovery_f, f_name, scope, iteration, cumulative_error .. original_err_str)(args)
end

return M
