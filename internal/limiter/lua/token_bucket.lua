local bucket_key = KEYS[1] .. ":tb"
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local cost = tonumber(ARGV[5])

local t = redis.call("TIME")
local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

local capacity = burst
if capacity < limit then
  capacity = limit
end
local refill_per_ms = limit / window_ms

local state = redis.call("HMGET", bucket_key, "tokens", "updated_at")
local tokens = tonumber(state[1])
local updated_at = tonumber(state[2])

if tokens == nil then
  tokens = capacity
  updated_at = now_ms
end

local delta = now_ms - updated_at
if delta < 0 then
  delta = 0
end

tokens = math.min(capacity, tokens + (delta * refill_per_ms))
local allowed = tokens >= cost

local retry_after = 0
if allowed then
  tokens = tokens - cost
else
  retry_after = math.ceil((cost - tokens) / refill_per_ms)
end

redis.call("HMSET", bucket_key, "tokens", tokens, "updated_at", now_ms)
redis.call("PEXPIRE", bucket_key, window_ms * 2)

local remaining = math.floor(tokens)
if remaining < 0 then
  remaining = 0
end

return {allowed and 1 or 0, remaining, limit, retry_after, window_ms, now_ms}
