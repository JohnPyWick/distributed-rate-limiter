local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])

local t = redis.call("TIME")
local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

local current = redis.call("INCR", key)
if current == 1 then
  redis.call("PEXPIRE", key, window_ms)
end

local ttl = redis.call("PTTL", key)
local allowed = current <= limit
local remaining = limit - current
if remaining < 0 then
  remaining = 0
end

local retry_after = 0
if not allowed then
  retry_after = ttl
end

return {allowed and 1 or 0, remaining, limit, retry_after, ttl, now_ms}
