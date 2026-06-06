# @ws-asyncapi/backplane-redis

[![npm](https://img.shields.io/npm/v/@ws-asyncapi/backplane-redis?logo=npm&style=flat&labelColor=000&color=3b82f6)](https://www.npmjs.org/package/@ws-asyncapi/backplane-redis)
[![npm downloads](https://img.shields.io/npm/dw/@ws-asyncapi/backplane-redis?logo=npm&style=flat&labelColor=000&color=3b82f6)](https://www.npmjs.org/package/@ws-asyncapi/backplane-redis)

Redis backplane for **ws-asyncapi** — horizontal scaling across many server
instances, the [`@socket.io/redis-adapter`](https://socket.io/docs/v4/redis-adapter/)
equivalent.

A single ws-asyncapi server keeps rooms, presence, and history in memory. The
**backplane** is the one seam that fans messages across nodes and stores that
shared state. Give every instance a `RedisBackplane` pointed at the same Redis and
rooms, presence, history, broadcasts, and admin ops become cluster-wide — run
identical servers behind a load balancer.

Built on [ioredis](https://github.com/redis/ioredis).

## Installation

```bash
npm install @ws-asyncapi/backplane-redis ws-asyncapi
# peer: ioredis
```

## Usage

```ts
import { createNodeWsServer } from "@ws-asyncapi/adapter-node";
import { RedisBackplane } from "@ws-asyncapi/backplane-redis";

const backplane = new RedisBackplane({
  url: "redis://localhost:6379", // or pass ioredis options via `redisOptions`
  recovery: true,                // enable connection-state-recovery
  historyTTL: 3_600_000,         // sliding TTL (ms) for per-room history keys
});

createNodeWsServer([chat], { port: 3000, backplane });
// Elysia: wsAsyncAPIAdapter([chat], { backplane })
```

The same backplane powers the [external emitter](https://www.npmjs.org/package/@ws-asyncapi/emitter)
(emit to clients from a non-server process) and the
[test harness](https://www.npmjs.org/package/@ws-asyncapi/testing) (simulate cluster
nodes).

## How it works

- **Fan-out** — a single Redis Pub/Sub channel delivers every published frame to all
  nodes; each node delivers locally to its subscribers and skips the origin.
- **Presence** — a self-cleaning Redis HASH per room (entries drop on disconnect).
- **History** — a capped LIST per room with a sliding `historyTTL`, so inactive
  rooms' backlogs expire instead of leaking keys.
- **Recovery** (opt-in) — mints a globally-monotonic offset per event (one `INCR`)
  and keeps a bounded replay log + per-session room snapshots, so a reconnecting
  client replays the room events it missed.

## Options

`new RedisBackplane(options)`:

| Option | Default | Purpose |
| --- | --- | --- |
| `url` | — | Redis connection URL, e.g. `redis://localhost:6379` |
| `redisOptions` | — | ioredis options (use instead of `url`) |
| `prefix` | `"wsaa"` | Prefix for all backplane keys/channels |
| `recovery` | off | Connection-state-recovery: `{ bufferSize?, sessionTTL? }` (defaults `10_000` events / `120_000` ms) |
| `historyTTL` | `3_600_000` | Sliding TTL (ms) for a room's `.history` buffer |

Without `recovery`, reconnection degrades gracefully to "reconnect, no backfill".

## License

MIT
