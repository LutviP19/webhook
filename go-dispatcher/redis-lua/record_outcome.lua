-- KEYS[1] = wh:<env>:v1:cb:{<endpoint_id>}:state
-- ARGV[1] = is_success            ('1' untuk sukses, '0' untuk gagal)
-- ARGV[2] = now_ms                (timestamp epoch ms)
-- ARGV[3] = failure_threshold       (jumlah gagal beruntun untuk buka CB)
-- ARGV[4] = cooldown_ms             (durasi open state dalam ms)
-- ARGV[5] = ttl_sec                 (TTL hash state dalam detik)

local cb_key = KEYS[1]
local is_success = (ARGV[1] == '1')
local now_ms = tonumber(ARGV[2])
local failure_threshold = tonumber(ARGV[3])
local cooldown_ms = tonumber(ARGV[4])
local ttl_sec = tonumber(ARGV[5])

if not now_ms or not failure_threshold or not cooldown_ms or not ttl_sec or ttl_sec <= 0 then
    return redis.error_reply('invalid arguments for record_outcome')
end

if failure_threshold < 1 then
  failure_threshold = 1
end
if cooldown_ms < 0 then
  cooldown_ms = 0
end
if ttl_sec < 1 then
  ttl_sec = 3600
end

if is_success then
    redis.call('HSET', cb_key,
        'status', 'closed',
        'failures', '0',
        'open_until', '0',
        'last_ok_ms', tostring(now_ms)
    )
    redis.call('EXPIRE', cb_key, ttl_sec)
    return {'closed', 0, 0}
end

local status = redis.call('HGET', cb_key, 'status') or 'closed'
local failures = tonumber(redis.call('HGET', cb_key, 'failures') or '0') + 1

if status == 'half_open' or failures >= failure_threshold then
    local open_until = now_ms + cooldown_ms
    redis.call('HSET', cb_key,
        'status', 'open',
        'failures', tostring(failures),
        'open_until', tostring(open_until),
        'last_fail_ms', tostring(now_ms)
    )
    redis.call('EXPIRE', cb_key, ttl_sec)
    return {'open', failures, cooldown_ms}
end

redis.call('HSET', cb_key,
    'status', 'closed',
    'failures', tostring(failures),
    'last_fail_ms', tostring(now_ms)
)
redis.call('EXPIRE', cb_key, ttl_sec)
return {'closed', failures, 0}
