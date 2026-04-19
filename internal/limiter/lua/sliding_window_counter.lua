local base_key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])

local t = redis.call("TIME")
local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
local bucket = math.floor(now_ms / window_ms)
local bucket_start = bucket * window_ms
local prev_bucket_start = bucket_start - window_ms
local elapsed = now_ms - bucket_start
local ratio = elapsed / window_ms

local current_key = base_key .. ":swc:" .. tostring(bucket_start)
local prev_key = base_key .. ":swc:" .. tostring(prev_bucket_start)

local current = tonumber(redis.call("GET", current_key) or "0")
local previous = tonumber(redis.call("GET", prev_key) or "0")
local estimated = current + (previous * (1 - ratio))
local allowed = estimated < limit

if allowed then
  current = redis.call("INCR", current_key)
  redis.call("PEXPIRE", current_key, window_ms * 3)
  estimated = current + (previous * (1 - ratio))
end

local remaining = math.floor(limit - estimated)
if remaining < 0 then
  remaining = 0
end

local retry_after = 0
if not allowed then
  retry_after = window_ms - elapsed
end

return {allowed and 1 or 0, remaining, limit, retry_after, window_ms - elapsed, now_ms}
