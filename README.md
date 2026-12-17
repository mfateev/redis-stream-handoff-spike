# Redis Streams idle handoff with a shared notification stream

The spike demonstrates how to stop reading an idle stream and wake its reader on the next append. Source streams use independently hashed keys such as `orders:42` and `audit:72`. One notification listener blocks on a shared stream called `stream:pending`. In the demo, those three keys land on three different Redis Cluster primaries.

## Redis concepts used in this spike

### Keys, hash slots, and shards

A Redis key is the name of a stored value. `orders:42` is one key, and the colon is part of its name. Redis Cluster turns each key name into a number from 0 to 16,383 called a **hash slot**. Each **shard** owns a subset of those slots, with one primary Redis server handling writes and optional replicas holding copies. Adding a shard lets Redis move slots and their keys to another primary. A cluster-aware client routes each key's commands to the primary that currently owns its slot. [Redis Cluster key distribution](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#key-distribution-model)

By default, Redis hashes the whole key name. You can choose to hash the part inside braces, called a **hash tag**. For example, `{orders}:42` and `{orders}:pending` land in the same slot because they share the tag `orders`. The two keys still store separate values. [Redis Cluster hash tags](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)

### What Lua can update together

Lua lets a client send a short script for Redis to execute on the server. Other commands on that server cannot interleave with the script, so it can check whether a watch exists and write a wake-up in one execution. Redis Cluster requires the keys declared for one script call to share a hash slot. Two distinct slots can happen to share a primary, and Redis can later move either slot independently. A script on the source's primary cannot write to a queue on a remote primary. [Redis Lua scripting](https://redis.io/docs/latest/develop/programmability/eval-intro/) · [Redis Lua key restrictions](https://redis.io/docs/latest/develop/programmability/lua-api/#script-flags)

### Redis Streams and notification channels

A **Redis Stream** is a log stored under a key. `XADD` appends an entry and can assign its ID. `XREAD` returns entries after a supplied ID and can wait for new ones. A **consumer group** uses `XREADGROUP` to distribute entries among its readers and keeps track of deliveries until a reader acknowledges them with `XACK`. A reader can catch up from stored entries after a disconnect, as long as those entries are still retained. [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/) · [Redis consumer groups](https://redis.io/docs/latest/commands/xreadgroup/)

A **Pub/Sub channel** is a name that publishers and subscribers use to exchange live messages. `PUBLISH` sends a message to all clients subscribed to that channel at that moment. Regular Pub/Sub forwards messages across Cluster nodes, so a relay can subscribe once and receive signals sent by Lua on different primaries. Messages sent during a subscriber's disconnect are lost to that subscriber. [Redis PUBLISH](https://redis.io/docs/latest/commands/publish/) · [Redis Pub/Sub delivery](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics)

## Run the spike

From this directory, run the demo with Docker Compose.

```sh
docker compose run --build --rm spike
```

The demo prints the slot and primary for each source and the shared stream. It ends with `PASS` after the following checks.

- Direct reads go idle and subsequent registrations produce one wake-up each. The woken stream can resume direct reads and register again.
- The relay forwards a live Pub/Sub signal to `stream:pending`.
- A wake-up created by an append in the timeout-to-registration gap reaches that same stream even though the subscriber was offline when Lua published the signal.
- The recovery sweep also reclaims and forwards a wake-up delivered to a relay that stopped before forwarding.
- The sweep checks all 16,384 known outbox names, the forwarded entries leave their outboxes, and a quiet source stays armed.

Remove the demo containers, network, and volumes when finished.

```sh
docker compose down --volumes
```

## How the handoff works

1. The direct reader uses `XREAD BLOCK` with the last processed source ID. When it times out, it passes that ID to Lua. The script stores a watch if the stream is caught up. The watch hash is a map from source key to last processed ID. If an append arrived between the timeout and registration, Lua finds the unread entry and creates the wake-up immediately.
2. When a producer appends through Lua, the script checks for an armed watch. If one exists, it writes a wake-up to the source slot’s outbox and clears the watch. The script publishes the outbox key on the shared `spike:wakeup-outbox` Pub/Sub channel.
3. The relay subscribes to that channel. It reads the indicated outbox, writes each wake-up to `stream:pending`, then acknowledges and deletes the outbox entry together with Lua. The notification listener reads from `stream:pending` and uses the wake-up cursor to hand the source back to direct reads.

The source keys keep their ordinary names. The application computes the slot of each source key and picks a watch hash and outbox whose hash tags map to that same slot. This lets the Lua handoff run locally even when the shared notification stream lives on another primary. [Redis Cluster hash tags](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)

## Options considered

### 1. Keep reading each source stream directly

The reader supplies its last processed ID to `XREAD BLOCK` on `orders:42`. Redis returns any newer entries or waits until an append arrives. The source stream itself wakes the reader. This gives active streams a short path from append to processing and lets a reader resume from its saved ID. [XREAD](https://redis.io/docs/latest/commands/xread/)

Each outstanding blocking read occupies a client connection while it waits. When many independently sharded streams go quiet, keeping a read open for each stream ties up connections on streams with little activity. The spike uses direct reads during activity and hands idle streams off after a timeout.

### 2. Write an explicit mark to one shared stream

A producer can explicitly mark `orders:42` as ready by appending a small record to `stream:pending` that names the source. The notification listener reads one queue and uses the source key in the record to decide what to resume. This works directly when marking is an independent application action. [XADD](https://redis.io/docs/latest/commands/xadd/)

To generate that mark on the first append after a timeout, the producer can call Lua on the source to append and check the watch. Lua returns whether a wake-up is due. The producer then issues a second `XADD` to `stream:pending`. If the producer stops after Lua returns and before the second write, the event can be present in the source stream with no wake-up in the shared queue.

### 3. Append and write to one global queue inside Lua

Give the source stream, watch hash, and shared queue the same hash tag, for example `{wake}:orders:42`, `{wake}:watches`, and `{wake}:pending`. Lua can then append the event, check the watch, and enqueue the wake-up on the same primary. This removes the producer's gap between appending and publishing and lets the listener wait on one key. [Redis Cluster hash tags](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)

Extending this scheme to every source stream puts all source data and notification writes in one slot. Even in a cluster with many primaries, that one primary handles the whole workload for those keys.

### 4. Give each group of streams its own notification queue

The first version of the spike assigned a tag to each group. For example, `{p0}:orders` and `{p0}:pending` shared one slot, and `{p3}:audit` and `{p3}:pending` shared another. Each group could use Lua to append the event and write its own notification. One listener process watched both queues with concurrent blocking reads. [Redis Cluster key distribution](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#key-distribution-model)

The application has to arrange source keys around the queue slots. Independently named source keys can hash to many slots, including multiple slots on the same primary. A queue per shard therefore cannot participate in the same Lua call for every key on that shard. This option also gives the listener multiple queue keys to watch.

### 5. Use keyspace notifications or Pub/Sub without an outbox

Redis can be configured to emit **keyspace notifications** when commands change keys. Enabling stream append events lets an application observe existing `XADD` calls even if producer code stays as it is. The listener receives events for unwatched streams too and needs to filter them. These events are local to the Redis node, so cluster-wide coverage requires subscriptions across the relevant nodes. [Redis keyspace notifications](https://redis.io/docs/latest/manual/keyspace-notifications/)

With an explicit `PUBLISH` in Lua, the script can check for a watch and send only the requested wake-ups on one regular Pub/Sub channel. That channel works across primaries. Either form of Pub/Sub delivers live broadcasts. If the subscriber is disconnected when a signal is sent, it has no stored entry to read after reconnecting. [Redis PUBLISH](https://redis.io/docs/latest/commands/publish/) · [Redis Pub/Sub delivery](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics)

### 6. Record wake-ups in outboxes and relay them to one shared stream

An **outbox** is a Redis Stream that holds wake-ups awaiting forwarding. The spike picks an outbox for the source's existing hash slot and records the wake-up there in the same Lua execution as the source append. `PUBLISH` tells the relay where to look. A separate client task copies the record to `stream:pending` and clears the outbox entry after the copy succeeds. The notification listener sees one queue, and each source keeps its own hash placement.

The relay adds a write and a forwarding step. All forwarded notifications still go through the primary that owns `stream:pending`, so that primary's load depends on the notification rate. A missed signal waits for a recovery sweep. If a relay stops after writing the shared stream and before clearing the outbox, a retry can send the same wake-up again. The shared record carries a stable `delivery_id` made from the outbox key and entry ID so the consumer can identify retries.

## Recovering missed Pub/Sub signals

The relay derives one candidate outbox key for each of Redis Cluster’s 16,384 slots. Only the slots that produce wake-ups get an outbox in Redis. The relay pipelines `XLEN` against those candidate names in batches of 512. An empty or absent outbox returns zero. For a nonempty outbox, the relay uses `XAUTOCLAIM` for abandoned deliveries and `XREADGROUP` for unread entries. This sweep uses direct probes with no keyspace traversal. [XLEN](https://redis.io/docs/latest/commands/xlen/) · [Redis pipelining](https://redis.io/docs/latest/develop/using-commands/pipelining/) · [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)

Using polling alone would delay every wake-up until the next probe. Discovering outboxes with `SCAN` would make recovery work grow with the keyspace. Predictable names bound each sweep to the slot count, and the interval trades recovery latency for probe traffic. Acknowledging and deleting forwarded entries together keeps `XLEN` useful as a check for outstanding work. The spike uses `XACK` and `XDEL` in one Lua call on Redis 7.4. Redis 8.2 and later provide `XACKDEL`. [XACKDEL](https://redis.io/docs/latest/commands/xackdel/)

The spike runs the direct readers, Pub/Sub relay, recovery loop, and notification listener as separate tasks in one Python process. It starts the first sweep after proving the live path, then repeats sweeps every two seconds after each pass. The demo uses Redis 7.4 with three primaries and no replicas. It exercises missed signals and abandoned relay deliveries. Client-side application checkpoints are in memory.

Recovery covers outbox entries still present in Redis. With asynchronous replication, a Redis primary failover can lose a recent write before a replica receives it. [Redis Cluster write safety](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#write-safety)
