import asyncio
from binascii import crc_hqx
from itertools import batched, count
from pathlib import Path

from redis.asyncio import Redis
from redis.asyncio.cluster import RedisCluster
from redis.exceptions import ClusterDownError, ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError


START = "0-0"
SLOT_COUNT = 16_384
OUTBOX_GROUP = "relay"
NOTIFICATION_GROUP = "wakeups"
NOTIFICATIONS = "stream:pending"
SIGNAL_CHANNEL = "spike:wakeup-outbox"
IDLE_MS = 200
CLAIM_IDLE_MS = 5_000
SWEEP_INTERVAL = 2
SWEEP_BATCH_SIZE = 512
TRANSIENT_ERRORS = (ClusterDownError, RedisConnectionError, RedisTimeoutError)
HANDOFF = Path(__file__).with_name("handoff.lua").read_text(encoding="utf-8")
ACK_AND_DELETE = """
local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acked == 1 then
    redis.call('XDEL', KEYS[1], ARGV[2])
end
return acked
"""


def build_outbox_keys():
    tags = {}
    for candidate in count():
        tag = str(candidate)
        slot = crc_hqx(tag.encode("ascii"), 0) % SLOT_COUNT
        tags.setdefault(slot, tag)
        if len(tags) == SLOT_COUNT:
            break
    return tuple(f"spike:outbox:{{{tags[slot]}}}" for slot in range(SLOT_COUNT))


def watch_key(outbox):
    return outbox.replace(":outbox:", ":watches:", 1)


async def handoff(redis, outboxes, source, operation, *args):
    outbox = outboxes[redis.keyslot(source)]
    return await redis.eval(
        HANDOFF, 3, source, watch_key(outbox), outbox,
        operation, SIGNAL_CHANNEL, OUTBOX_GROUP, *args,
    )


async def append(redis, outboxes, source, value):
    return await handoff(redis, outboxes, source, "append", "value", value)


async def read_until_idle(redis, source, after_id=START):
    values = []
    while True:
        reply = await redis.xread({source: after_id}, count=100, block=IDLE_MS)
        if not reply:
            print(f"direct reader timed out on {source} at {after_id}")
            return after_id, values

        for entry_id, fields in reply[0][1]:
            after_id = entry_id
            values.append(fields["value"])
            print(f"direct reader handled {source} {entry_id} {fields['value']}")


async def forward(redis, outbox, entries, via):
    for outbox_id, fields in entries:
        await redis.xadd(NOTIFICATIONS, {
            **fields, "delivery_id": f"{outbox}/{outbox_id}", "forwarded_by": via,
        })
        await redis.eval(ACK_AND_DELETE, 1, outbox, OUTBOX_GROUP, outbox_id)
        print(f"relay forwarded {fields['stream']} from {outbox} via {via}")


async def forward_new(redis, outbox, consumer, via):
    while True:
        batches = await redis.xreadgroup(OUTBOX_GROUP, consumer, {outbox: ">"}, count=100)
        if not batches:
            return
        await forward(redis, outbox, batches[0][1], via)


async def relay_signals(redis, outboxes, subscribed):
    known_outboxes = set(outboxes)
    async with Redis(host="redis-0", decode_responses=True) as connection:
        while True:
            try:
                async with connection.pubsub() as pubsub:
                    await pubsub.subscribe(SIGNAL_CHANNEL)
                    async for message in pubsub.listen():
                        if message["type"] == "subscribe":
                            subscribed.set()
                        elif message["type"] == "message" and message["data"] in known_outboxes:
                            await forward_new(redis, message["data"], "live-relay", "pubsub")
            except TRANSIENT_ERRORS as error:
                print(f"Pub/Sub relay reconnecting after {error}")
                await asyncio.sleep(0.5)


async def recover_outbox(redis, outbox):
    cursor = START
    while True:
        cursor, entries, _ = await redis.xautoclaim(
            outbox, OUTBOX_GROUP, "recovery", CLAIM_IDLE_MS, cursor, count=100,
        )
        await forward(redis, outbox, entries, "xlen")
        if cursor == START:
            break

    await forward_new(redis, outbox, "recovery", "xlen")


async def sweep_once(redis, outboxes):
    found = 0
    for batch in batched(outboxes, SWEEP_BATCH_SIZE):
        async with redis.pipeline(transaction=False) as pipe:
            for outbox in batch:
                pipe.xlen(outbox)
            lengths = await pipe.execute()

        for outbox, length in zip(batch, lengths, strict=True):
            if length:
                found += 1
                await recover_outbox(redis, outbox)

    print(f"XLEN sweep checked {len(outboxes):,} known keys and found {found} nonempty")


async def sweep_outboxes(redis, outboxes, swept):
    while True:
        try:
            await sweep_once(redis, outboxes)
            swept.set()
        except TRANSIENT_ERRORS as error:
            print(f"XLEN sweep will retry after {error}")
        await asyncio.sleep(SWEEP_INTERVAL)


async def listen_for_notifications(redis, received):
    while True:
        batches = await redis.xreadgroup(
            NOTIFICATION_GROUP, "listener", {NOTIFICATIONS: ">"}, count=100, block=0,
        )
        for _, notifications in batches:
            for notification_id, fields in notifications:
                source = fields["stream"]
                wake_id = fields["wake_id"]
                entries = await redis.xrange(source, f"({fields['after_id']}", wake_id)
                assert entries and entries[-1][0] == wake_id, (source, wake_id)
                print(f"notification listener woke {source} at {wake_id} via {NOTIFICATIONS}")
                await redis.xack(NOTIFICATIONS, NOTIFICATION_GROUP, notification_id)
                values = [entry["value"] for _, entry in entries]
                await received.put((source, wake_id, values, fields["forwarded_by"]))


async def prepare_missed_signals(redis, outboxes, audit, audit_seed, billing):
    # The subscriber is offline. One signal races registration, and the other
    # leaves an entry owned by a relay that died after it received the entry.
    (audit_wake,) = await append(redis, outboxes, audit, "audit in the handoff gap")
    status, _ = await handoff(redis, outboxes, audit, "register", audit_seed)
    assert status == "queued"

    assert await handoff(redis, outboxes, billing, "register", START) == ["armed"]
    billing_wake, outbox_id = await append(redis, outboxes, billing, "abandoned relay entry")
    outbox = outboxes[redis.keyslot(billing)]
    delivered = await redis.xreadgroup(OUTBOX_GROUP, "offline-relay", {outbox: ">"})
    assert delivered[0][1][0][0] == outbox_id
    await redis.xclaim(outbox, OUTBOX_GROUP, "offline-relay", 0, [outbox_id],
                       idle=CLAIM_IDLE_MS + 1000)

    assert await redis.xlen(NOTIFICATIONS) == 0
    print("two wake-ups enqueued while the subscriber was offline")
    return audit_wake, billing_wake


async def demonstrate(redis, outboxes, sources):
    orders, audit, billing, quiet = sources
    (order_seed,) = await append(redis, outboxes, orders, "order while active")
    (audit_seed,) = await append(redis, outboxes, audit, "audit while active")
    direct = await asyncio.gather(*(read_until_idle(redis, source) for source in sources))
    assert direct == [
        (order_seed, ["order while active"]), (audit_seed, ["audit while active"]),
        (START, []), (START, []),
    ]

    audit_wake, billing_wake = await prepare_missed_signals(
        redis, outboxes, audit, audit_seed, billing,
    )
    assert await handoff(redis, outboxes, orders, "register", order_seed) == ["armed"]
    assert await handoff(redis, outboxes, quiet, "register", START) == ["armed"]

    received = asyncio.Queue()
    subscribed = asyncio.Event()
    swept = asyncio.Event()
    async with asyncio.TaskGroup() as tasks:
        running = [
            tasks.create_task(listen_for_notifications(redis, received)),
            tasks.create_task(relay_signals(redis, outboxes, subscribed)),
        ]
        try:
            await asyncio.wait_for(subscribed.wait(), 5)
            order_wake, _ = await append(redis, outboxes, orders, "first order after timeout")
            (order_next,) = await append(redis, outboxes, orders, "second order after timeout")
            assert await asyncio.wait_for(received.get(), 5) == (
                orders, order_wake, ["first order after timeout"], "pubsub",
            )

            # Start reconciliation after proving that Pub/Sub alone delivered the first wake-up.
            running.append(tasks.create_task(sweep_outboxes(redis, outboxes, swept)))
            recovered = set()
            for _ in range(2):
                source, entry_id, values, via = await asyncio.wait_for(received.get(), 10)
                (value,) = values
                recovered.add((source, entry_id, value, via))
            assert recovered == {
                (audit, audit_wake, "audit in the handoff gap", "xlen"),
                (billing, billing_wake, "abandoned relay entry", "xlen"),
            }
            await asyncio.wait_for(swept.wait(), 10)

            cursor, values = await read_until_idle(redis, orders, order_wake)
            assert (cursor, values) == (order_next, ["second order after timeout"])
            assert await handoff(redis, outboxes, orders, "register", cursor) == ["armed"]
            order_again, _ = await append(redis, outboxes, orders, "order after re-arming")
            source, entry_id, values, _ = await asyncio.wait_for(received.get(), 5)
            assert (source, entry_id, values) == (orders, order_again, ["order after re-arming"])

            quiet_outbox = outboxes[redis.keyslot(quiet)]
            assert await redis.hget(watch_key(quiet_outbox), quiet) == START
            assert await redis.xlen(NOTIFICATIONS) == 4
            assert (await redis.xpending(NOTIFICATIONS, NOTIFICATION_GROUP))["pending"] == 0
            used_outboxes = [outboxes[redis.keyslot(source)] for source in sources]
            async with asyncio.timeout(5):
                while any(await asyncio.gather(*(redis.xlen(key) for key in used_outboxes))):
                    await asyncio.sleep(0.01)
        finally:
            for task in running:
                task.cancel()


async def main():
    sources = ("orders:42", "audit:72", "billing:84", "quiet:19")
    outboxes = build_outbox_keys()
    async with RedisCluster(host="redis-0", port=6379, decode_responses=True) as redis:
        slots = {source: redis.keyslot(source) for source in sources}
        assert len(set(slots.values())) == len(sources)
        assert all(redis.keyslot(outboxes[slot]) == slot for slot in slots.values())
        assert len({redis.get_node_from_key(key).name
                    for key in (sources[0], sources[1], NOTIFICATIONS)}) == 3
        for key in (*sources, NOTIFICATIONS):
            print(f"{key} is in slot {redis.keyslot(key)} on {redis.get_node_from_key(key).name}")

        await redis.xgroup_create(NOTIFICATIONS, NOTIFICATION_GROUP, id=START, mkstream=True)
        try:
            await demonstrate(redis, outboxes, sources)
        finally:
            used_outboxes = [outboxes[slot] for slot in slots.values()]
            async with redis.pipeline(transaction=False) as pipe:
                for key in (*sources, NOTIFICATIONS, *used_outboxes, *map(watch_key, used_outboxes)):
                    pipe.delete(key)
                await pipe.execute()

    print("PASS: independent keys, one shared stream, Pub/Sub wake-ups, and XLEN recovery")


if __name__ == "__main__":
    asyncio.run(main())
