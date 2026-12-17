-- Fixed script bodies are prefixed by transaction.rs. Every argument
-- below is data. Arbitrary EVAL, dynamic command names and multi-key raw
-- commands are refused by the Rust encoder.
local k, a = 1, 2
if ARGV[1] == '1' then
    local lease, active, meta, dedup = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
    local id, token, lane = ARGV[2], ARGV[3], ARGV[4]
    if not redis.call('GET', lease) then return 0 end
    if redis.call('HGET', meta, 'lease_token') ~= token
        or redis.call('HEXISTS', active, id) ~= 1
        or redis.call('SISMEMBER', dedup, id) ~= 1
        or (lane ~= '' and redis.call('HGET', meta, 'lane_id') ~= lane) then
        return redis.error_reply('missing queue completion owner')
    end
    k, a = 5, 5
elseif ARGV[1] == 'pending' then
    if redis.call('GET', KEYS[1]) ~= ARGV[2] then return {'owner',''} end
    k, a = 4, 4 + tonumber(ARGV[3])
    local seen = {}
    for i=4,a-1 do
        local id = ARGV[i]
        if seen[id] then error('duplicate pending member') end
        seen[id] = true
        if not redis.call('ZSCORE', KEYS[2], id) then return {'missing',id} end
        if redis.call('HEXISTS', KEYS[3], id) == 1 then return {'reserved',id} end
    end
    for i=k,#KEYS do
        if KEYS[i] == KEYS[1] or KEYS[i] == KEYS[2] or KEYS[i] == KEYS[3] then
            error('effect overlaps pending guard')
        end
    end
end

local types, counters, changed = {}, {}, {}
local function expect(key, kind)
    if kind == '*' then return end
    if counters[key] then error('overlapping queue counter') end
    local current = types[key] or redis.call('TYPE', key).ok
    if current ~= 'none' and current ~= kind then error('unexpected queue key type') end
    types[key] = kind
end

-- Redis parses strict decimal integers. Restrict integer hooks to the exact
-- range of the Lua number representation so the subsequent increment fits.
local function integer(s)
    if not s or #s > 16 or (s ~= '0' and not s:match('^%-?[1-9]%d*$'))
        or math.abs(tonumber(s)) > 9007199254740991 then error('invalid queue integer') end
end
local function score(s)
    if s ~= '' and (not s:match('^%d+%.?%d*$') or #s > 24) then error('invalid queue score') end
end

-- Raw commands have one key and fixed arity. Verify the complete command
-- before executing anything, including when the same key was absent twice.
local raw = {
    HSET={'hash',2}, HDEL={'hash',1}, LPUSH={'list',1}, RPUSH={'list',1},
    LTRIM={'list',2}, SADD={'set',1}, SREM={'set',1}, DEL={'*',0}, SET={'string',1},
    EXPIRE={'*',1}, INCR={'string',0}, INCRBY={'string',1}, HINCRBY={'hash',2}
}
local fixed = {
    push={'set','zset','list','hash','hash','set'},
    release={'string','string'}, finish={'hash','*'},
    drain={'zset','string','hash','hash','set','list','list','hash'}
}
local function validate(name, keys, args)
    local op, key = raw[name], keys[1]
    if op then
        if #keys ~= 1 or #args ~= op[2] then error('invalid queue command shape') end
        changed[key] = true
        local prior = types[key]
        expect(key,op[1])
        if name == 'EXPIRE' then
            integer(args[1])
            if tonumber(args[1]) <= 0 then error('nonpositive retention') end
        end
        if name == 'LTRIM' then integer(args[1]); integer(args[2]) end
        if name == 'INCR' or name == 'INCRBY' or name == 'HINCRBY' then
            if prior then error('overlapping queue counter') end
            counters[key] = true
            if name == 'HINCRBY' then integer(redis.call('HGET',key,args[1]) or '0')
            else integer(redis.call('GET',key) or '0') end
            if name ~= 'INCR' then integer(args[#args]) end
        end
        return
    end
    local shape = fixed[name]
    if name == 'retry' then
        if (#args ~= 6 and #args ~= 7) or (#keys ~= 5 and #keys ~= 6) then error('invalid retry') end
        shape = {'string','hash','hash','list',args[5] == '' and 'list' or 'zset'}
        if #keys == 6 then shape[6] = 'zset' end
        integer(args[4]); score(args[5])
    elseif name == 'push' and #args == 5 then score(args[4])
    elseif name == 'finish' and #args == 4 then integer(args[2])
    elseif name == 'release' and #args == 2 then
    elseif name == 'drain' and #args == 3 then
    else error('invalid queue transition') end
    if #keys ~= #shape then error('invalid queue targets') end
    for i,kind in ipairs(shape) do
        -- A preceding raw hook cannot change a later script's guard
        -- between preflight and commit, even with a compatible key type.
        if changed[keys[i]] then error('hook overlaps a guarded queue input') end
        expect(keys[i],kind)
    end
    args.check_only = true
    local result = scripts[name](keys,args)
    args.check_only = nil
    if type(result) == 'table' and result.err then error(result.err) end
end

local operations = {}
while a <= #ARGV do
    local name, n, m = ARGV[a], tonumber(ARGV[a+1]), tonumber(ARGV[a+2])
    a = a + 3
    local keys, args = {}, {}
    for i=1,n do keys[i] = KEYS[k]; k=k+1 end
    for i=1,m do args[i] = ARGV[a]; a=a+1 end
    validate(name, keys, args)
    operations[#operations+1] = {name, keys, args}
end

if ARGV[1] == 'pending' then
    -- Avoid unpack's stack limit for large batches.
    for i=4,3+tonumber(ARGV[3]) do redis.call('ZREM', KEYS[2], ARGV[i]) end
end
for _,op in ipairs(operations) do
    local name, keys, args = unpack(op)
    if raw[name] then
        redis.call(name,keys[1],unpack(args))
    else
        local result = scripts[name](keys,args)
        if type(result) == 'table' and result.err then return result end
    end
end
if ARGV[1] == 'pending' then return {'ok',''} end
return 1
