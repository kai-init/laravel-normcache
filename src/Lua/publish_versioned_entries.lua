-- KEYS holds the lease, wake list, validation keys, row keys, and optional membership key.
-- ARGV[7..] holds the expected versions, row payloads, membership and overlay. The first validation pair is the table version.
local versions = tonumber(ARGV[1])
local row_ttl = tonumber(ARGV[2])
local token = ARGV[3]
local wake_count = tonumber(ARGV[4])
local wake_ttl = tonumber(ARGV[5])
local membership_ttl = tonumber(ARGV[6])

if token == '' or redis.call('GET', KEYS[1]) ~= token then
    return 0
end

local function release()
    redis.call('DEL', KEYS[1])
    local waiting = KEYS[1] .. ':wait'
    if redis.call('GET', waiting) ~= token then
        return
    end
    redis.call('DEL', waiting)
    local wake_tokens = {}
    for i = 1, wake_count do
        wake_tokens[i] = '1'
    end
    redis.call('LPUSH', KEYS[2], unpack(wake_tokens))
    redis.call('EXPIRE', KEYS[2], wake_ttl)
end

for i = 1, versions do
    local current = redis.call('GET', KEYS[2 + i]) or '0'
    if current ~= ARGV[6 + i] then
        release()
        return 0
    end
end

local last_row = membership_ttl > 0 and #KEYS - 1 or #KEYS
for i = 3 + versions, last_row do
    redis.call('SETEX', KEYS[i], row_ttl, ARGV[4 + i])
end

if membership_ttl > 0 then
    redis.call('HSET', KEYS[#KEYS], 'v', ARGV[7], 'm', ARGV[4 + #KEYS])
    if ARGV[#ARGV] ~= '' then
        redis.call('HSET', KEYS[#KEYS], 'r', ARGV[#ARGV])
    else
        redis.call('HDEL', KEYS[#KEYS], 'r')
    end
    redis.call('EXPIRE', KEYS[#KEYS], membership_ttl)
end

release()
return 1
