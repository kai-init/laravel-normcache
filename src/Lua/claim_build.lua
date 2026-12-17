-- KEYS[2..] are optional repair rows and validation counters.
local claimed = redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2], 'NX')
local owner = claimed and ARGV[1] or redis.call('GET', KEYS[1])

if owner ~= ARGV[1] then
    redis.call('SET', KEYS[1] .. ':wait', owner, 'EX', ARGV[2])
    return {0, owner}
end

if #KEYS > 1 then
    return {1, owner, redis.call('MGET', unpack(KEYS, 2))}
end

return {1, owner}
