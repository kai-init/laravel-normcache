-- Resolve one table's generation and return the canonical row it currently points at.
--
-- KEYS[1] = generation key
-- KEYS[2] = table key prefix
-- KEYS[3..4] = optional global epoch and disabled keys
-- ARGV[1] = primary-key token
-- ARGV[2] = optional claimant token
-- ARGV[3] = optional lease TTL

local epoch, disabled
if KEYS[3] then
    epoch = redis.call('GET', KEYS[3]) or '0'
    disabled = redis.call('EXISTS', KEYS[4])
    if disabled == 1 then
        return {false, false, false, 0, false, epoch, disabled}
    end
end

local generation = redis.call('GET', KEYS[1]) or '0'
local function reply(row, version, owner, token)
    if epoch then
        return {generation, row, version or false, owner or 0, token or false, epoch, disabled}
    end
    return {generation, row, version, owner, token}
end

local row = redis.call('GET', KEYS[2] .. ':r:g' .. generation .. ':' .. ARGV[1])

if row then
    return reply(row)
end

local version = redis.call('GET', KEYS[2] .. ':ver') or '0'
local claim_token = ARGV[2]
local lease_ttl = tonumber(ARGV[3])
if claim_token and claim_token ~= '' and lease_ttl and lease_ttl > 0 then
    local build_key = KEYS[2] .. ':build:r:g' .. generation .. ':' .. ARGV[1]
    local claimed = redis.call('SET', build_key, claim_token, 'NX', 'EX', lease_ttl)
    local token = claimed and claim_token or (redis.call('GET', build_key) or '')
    local owner = (claimed or token == claim_token) and 1 or 0
    if owner == 0 then
        redis.call('SET', build_key .. ':wait', token, 'EX', lease_ttl)
    end
    return reply(false, version, owner, token)
end

return reply(false, version)
