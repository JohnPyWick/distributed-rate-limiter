local base_key = KEYS[1]
local log_key = base_key .. ":log"
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local request_id = ARGV[6]

local t = redis.call("TIME")
local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
local floor_ms = now_ms - window_ms

redis.call("ZREMRANGEBYSCORE", log_key, 0, floor_ms)
local current = redis.call("ZCARD", log_key)

local allowed = current < limit
if allowed then
  redis.call("ZADD", log_key, now_ms, tostring(now_ms) .. ":" .. request_id)
  redis.call("PEXPIRE", log_key, window_ms * 2)
  current = current + 1
end

local remaining = limit - current
if remaining < 0 then
  remaining = 0
end

local retry_after = 0
local reset_after = redis.call("PTTL", log_key)
if not allowed then
  local oldest = redis.call("ZRANGE", log_key, 0, 0, "WITHSCORES")
  if oldest[2] ~= nil then
    retry_after = (tonumber(oldest[2]) + window_ms) - now_ms
    if retry_after < 0 then
      retry_after = 0
    end
  end
end

return {allowed and 1 or 0, remaining, limit, retry_after, reset_after, now_ms}
