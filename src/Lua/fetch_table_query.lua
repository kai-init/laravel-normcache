-- Fetch ordered membership and optionally claim its build lease.
-- Reply tuple: [kind, version, generation, payload, owner, token, rows?, epoch?, disabled?]
--
-- KEYS[1] = version key
-- KEYS[2] = generation key
-- KEYS[3] = table key prefix
-- KEYS[4..5] = optional global epoch and disabled keys
-- ARGV[1] = query namespace
-- ARGV[2] = query hash
-- ARGV[3] = optional claimant token
-- ARGV[4] = optional lease TTL
-- ARGV[5] = inline membership byte limit, or zero to skip row reads

local epoch, disabled
if KEYS[4] then
    epoch = redis.call('GET', KEYS[4]) or '0'
    disabled = redis.call('EXISTS', KEYS[5])
    if disabled == 1 then
        return {'miss', false, false, false, 0, false, false, epoch, disabled}
    end
end

local version = redis.call('GET', KEYS[1]) or '0'
local query_key = KEYS[3] .. ':q:' .. ARGV[1] .. ':' .. ARGV[2]
local generation = redis.call('GET', KEYS[2]) or '0'
local function reply(kind, payload, owner, token, rows)
    if epoch then
        return {kind, version, generation, payload, owner, token, rows or false, epoch, disabled}
    end
    return {kind, version, generation, payload, owner, token, rows}
end
local current = redis.call('HGET', query_key, 'v') == version
local membership = current and redis.call('HGET', query_key, 'm')

if membership and membership ~= '' then
    local inline_limit = tonumber(ARGV[5])
    if inline_limit > 0 and #membership > inline_limit then
        local overlay = redis.call('HGET', query_key, 'r')
        if overlay then
            return reply('overlay', membership, 0, false, {overlay})
        end
    elseif inline_limit > 0 then
        local valid, decoded = pcall(cjson.decode, membership)
        if valid and type(decoded) == 'table' and type(decoded.ids) == 'string' then
            local keys = {}
            local row_prefix = KEYS[3] .. ':r:g' .. generation .. ':'
            if decoded.ids ~= '' then
                for token in string.gmatch(decoded.ids .. ',', '(.-),') do
                    keys[#keys + 1] = row_prefix .. token
                end
            end
            local rows = #keys == 0 and {} or redis.call('MGET', unpack(keys))
            return reply('membership', membership, 0, false, rows)
        end
    end
    return reply('membership', membership, 0, false)
end

local claim_token = ARGV[3]
local lease_ttl = tonumber(ARGV[4])
if claim_token and claim_token ~= '' and lease_ttl and lease_ttl > 0 then
    local build_key = KEYS[3] .. ':build:q:v' .. version .. ':' .. ARGV[1] .. ':' .. ARGV[2]
    local claimed = redis.call('SET', build_key, claim_token, 'NX', 'EX', lease_ttl)
    local token = claimed and claim_token or (redis.call('GET', build_key) or '')
    local owner = (claimed or token == claim_token) and 1 or 0
    if owner == 0 then
        redis.call('SET', build_key .. ':wait', token, 'EX', lease_ttl)
    end
    return reply('miss', false, owner, token)
end

return reply('miss', false, 0, false)
