-- Token bucket for one API key, applied atomically.
--
-- KEYS[1]  bucket hash: "tokens" (float), "s" and "us" (time of last update)
-- ARGV[1]  refill rate, tokens per second (> 0)
-- ARGV[2]  burst, the bucket capacity (>= 1)
-- ARGV[3]  cost of this request in tokens
--
-- Time comes from the server (TIME), so every API worker shares one clock.
-- Returns {allowed (0|1), tokens left, seconds until a retry can pass,
-- seconds until the bucket is full}; the last three as strings, because Redis
-- truncates Lua numbers to integers.

local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local clock = redis.call('TIME')
local now_s = tonumber(clock[1])
local now_us = tonumber(clock[2])

local state = redis.call('HMGET', KEYS[1], 'tokens', 's', 'us')
local tokens = tonumber(state[1])
local last_s = tonumber(state[2])
local last_us = tonumber(state[3])
if tokens == nil or last_s == nil or last_us == nil then
  tokens = burst
  last_s = now_s
  last_us = now_us
end

local elapsed = math.max(0, (now_s - last_s) + (now_us - last_us) / 1000000)
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end

local until_full = (burst - tokens) / rate
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 's', clock[1], 'us', clock[2])
redis.call('PEXPIRE', KEYS[1], math.ceil(until_full * 1000) + 1000)

return {allowed, tostring(tokens), tostring(retry_after), tostring(until_full)}
