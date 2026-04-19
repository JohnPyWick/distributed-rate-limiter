local key = KEYS[1] .. ":gcra"
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local cost = tonumber(ARGV[5])

local t = redis.call("TIME")
local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

local emission_interval = window_ms / limit
local tat = tonumber(redis.call("GET", key) or "0")
local burst_offset = burst * emission_interval
local allow_at = tat - burst_offset

local allowed = now_ms >= allow_at
local retry_after = 0
if not allowed then
  retry_after = math.ceil(allow_at - now_ms)
else
  local base = tat
  if now_ms > base then
    base = now_ms
  end
  tat = base + (cost * emission_interval)
  redis.call("SET", key, tat, "PX", math.ceil(window_ms + burst_offset))
end

local debt = tat - now_ms
if debt < 0 then
  debt = 0
end
local remaining = math.floor((burst_offset - debt) / emission_interval)
if remaining < 0 then
  remaining = 0
end

return {allowed and 1 or 0, remaining, limit, retry_after, math.ceil(debt), now_ms}
