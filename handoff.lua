local source, watches, outbox = KEYS[1], KEYS[2], KEYS[3]
local operation, channel, relay_group = ARGV[1], ARGV[2], ARGV[3]

local function notify(after_id, wake_id)
    if redis.call('EXISTS', outbox) == 0 then
        redis.call('XGROUP', 'CREATE', outbox, relay_group, '0-0', 'MKSTREAM')
    end
    local outbox_id = redis.call('XADD', outbox, '*',
        'stream', source, 'after_id', after_id, 'wake_id', wake_id)
    redis.call('HDEL', watches, source)
    redis.call('PUBLISH', channel, outbox)
    return outbox_id
end

if operation == 'register' then
    local after_id = ARGV[4]
    local unread = redis.call('XRANGE', source, '(' .. after_id, '+', 'COUNT', 1)
    if #unread > 0 then
        return { 'queued', notify(after_id, unread[1][1]) }
    end

    redis.call('HSET', watches, source, after_id)
    return { 'armed' }
end

if operation == 'append' then
    local after_id = redis.call('HGET', watches, source)
    local entry_id = redis.call('XADD', source, '*', unpack(ARGV, 4))
    if after_id then
        return { entry_id, notify(after_id, entry_id) }
    end

    return { entry_id }
end

return redis.error_reply('unknown handoff operation')
