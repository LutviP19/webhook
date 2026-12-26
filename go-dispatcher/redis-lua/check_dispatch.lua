-- KEYS[1] = wh:<env>:v1:cb:{<endpoint_id>}:state   (Hash: status, open_until, ...)
-- KEYS[2] = wh:<env>:v1:rl:{<endpoint_id>}:sec     (String counter)
-- ARGV[1] = now_ms                              (timestamp epoch ms)
-- ARGV[2] = limit_rps                           (batas request per window)
-- ARGV[3] = window_sec                          (durasi window dalam detik)

local cb_key = KEYS[1]
local rl_key = KEYS[2]

local now_ms     = tonumber(ARGV[1])
local limit_rps  = tonumber(ARGV[2])
local window_sec = tonumber(ARGV[3])

if not now_ms or not limit_rps or not window_sec or limit_rps <= 0 or window_sec <= 0 then
    return redis.error_reply('invalid arguments for check_dispatch')
end

-- 1) Cek Circuit Breaker
local cb_status  = redis.call('HGET', cb_key, 'status')
local open_until = tonumber(redis.call('HGET', cb_key, 'open_until') or '0')

if cb_status == 'open' and now_ms < open_until then
    return {0, 'circuit_open', open_until - now_ms}
end

-- Cooldown selesai: transisi otomatis ke half_open
if cb_status == 'open' and now_ms >= open_until then
    redis.call('HSET', cb_key, 'status', 'half_open')
end

-- 2) Fixed-window rate limiter per endpoint
local current = redis.call('INCR', rl_key)
if current == 1 then
    redis.call('EXPIRE', rl_key, window_sec)
end

if current > limit_rps then
    local ttl_ms = redis.call('PTTL', rl_key)
    if ttl_ms < 0 then
        ttl_ms = window_sec * 1000
    end
    return {0, 'rate_limited', ttl_ms}
end

return {1, 'allowed', limit_rps - current}
