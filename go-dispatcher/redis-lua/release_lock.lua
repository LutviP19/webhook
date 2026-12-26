-- KEYS[1] = wh:<env>:v1:lock:delivery:<delivery_id>
-- ARGV[1] = owner_token

if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
