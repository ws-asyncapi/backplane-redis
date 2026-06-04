import { Redis, type RedisOptions } from "ioredis";
import type { Backplane, BackplaneMessage, SessionState } from "ws-asyncapi";

export interface RedisBackplaneOptions {
    /** redis connection url, e.g. "redis://localhost:6379" */
    url?: string;
    /** or pass ioredis options directly */
    redisOptions?: RedisOptions;
    /** key prefix for all backplane keys/channels (default: "wsaa") */
    prefix?: string;
    /**
     * Enable connection-state-recovery (cluster-wide). Adds one `INCR` per
     * published event (to mint a globally-monotonic offset) and keeps a bounded
     * replay log + per-session room snapshots in Redis. Off by default.
     */
    recovery?: {
        /** max events retained in the replay log (default: 10_000) */
        bufferSize?: number;
        /** how long a disconnected session is recoverable, ms (default: 120_000) */
        sessionTTL?: number;
    };
}

interface Envelope {
    /** topic */
    t: string;
    /** origin node id */
    o: string;
    /** binary payload? */
    b: boolean;
    /** payload (utf-8 string, or base64 when binary) */
    p: string;
    /** socket ids to skip on delivery (exclusion) */
    e?: string[];
}

/**
 * Redis Pub/Sub backplane. Fans every published frame to all nodes via a single
 * Redis channel (each node delivers locally to its subscribers, including the
 * origin via its own subscriber connection), and tracks room membership in
 * Redis Sets so presence/`roomMembers` is cluster-wide.
 *
 * Note: membership Sets can leak if a node crashes without `removeSocket`; run
 * with a reaper or per-node keys in production. Recovery replay (Streams) is a
 * separate backplane.
 */
export class RedisBackplane implements Backplane {
    readonly nodeId = crypto.randomUUID();

    #pub: Redis;
    #sub: Redis;
    #prefix: string;
    #channel: string;
    #handler?: (message: BackplaneMessage) => void;

    // recovery (only wired up when `options.recovery` is set)
    #bufferSize = 0;
    #sessionTTL = 0;

    constructor(options: RedisBackplaneOptions = {}) {
        const make = () =>
            options.url
                ? new Redis(options.url, options.redisOptions ?? {})
                : new Redis(options.redisOptions ?? {});
        this.#pub = make();
        this.#sub = make();
        this.#prefix = options.prefix ?? "wsaa";
        this.#channel = `${this.#prefix}:msg`;

        if (options.recovery) {
            this.#bufferSize = options.recovery.bufferSize ?? 10_000;
            this.#sessionTTL = options.recovery.sessionTTL ?? 120_000;
            // Define the optional capability methods only when recovery is on,
            // so the adapter's `if (backplane.assignOffset)` feature-detect
            // correctly reports recovery as unavailable otherwise.
            this.assignOffset = () => this.#pub.incr(this.#seqKey());
            this.replaySince = (offset, topics) =>
                this.#replaySince(offset, topics);
            this.saveSession = (sessionId, state) =>
                this.#saveSession(sessionId, state);
            this.loadSession = (sessionId) => this.#loadSession(sessionId);
            this.dropSession = async (sessionId) => {
                await this.#pub.del(this.#sessKey(sessionId));
            };
        }
    }

    // assigned in the constructor when recovery is enabled
    assignOffset?: () => Promise<number>;
    replaySince?: (
        offset: number | string,
        topics: string[],
    ) => Promise<BackplaneMessage[]>;
    saveSession?: (sessionId: string, state: SessionState) => Promise<void>;
    loadSession?: (sessionId: string) => Promise<SessionState | null>;
    dropSession?: (sessionId: string) => Promise<void>;

    onMessage(handler: (message: BackplaneMessage) => void): void {
        this.#handler = handler;
        // subscribe with the binary-safe (Buffer) message variant
        void this.#sub.subscribe(this.#channel);
        this.#sub.on("messageBuffer", (_channel, raw: Buffer) => {
            if (!this.#handler) return;
            let env: Envelope;
            try {
                env = JSON.parse(raw.toString("utf8")) as Envelope;
            } catch {
                return;
            }
            const payload: string | Uint8Array = env.b
                ? new Uint8Array(Buffer.from(env.p, "base64"))
                : env.p;
            this.#handler({
                topic: env.t,
                payload,
                origin: env.o,
                except: env.e,
            });
        });
    }

    async publish(
        topic: string,
        payload: string | Uint8Array,
        offset?: number | string,
        except?: string[],
    ): Promise<void> {
        const binary = typeof payload !== "string";
        const env: Envelope = {
            t: topic,
            o: this.nodeId,
            b: binary,
            p: binary
                ? Buffer.from(payload as Uint8Array).toString("base64")
                : (payload as string),
            e: except,
        };
        const serialized = JSON.stringify(env);
        // fan out live to every node…
        await this.#pub.publish(this.#channel, serialized);
        // …and append to the bounded replay log for recovery (if enabled)
        if (this.#bufferSize > 0 && offset !== undefined) {
            const logEnv = JSON.stringify({ ...env, x: offset });
            await this.#pub
                .multi()
                .zadd(this.#logKey(), Number(offset), logEnv)
                .zremrangebyrank(this.#logKey(), 0, -this.#bufferSize - 1)
                .exec();
        }
    }

    async #replaySince(
        offset: number | string,
        topics: string[],
    ): Promise<BackplaneMessage[]> {
        const wanted = new Set(topics);
        const raws = await this.#pub.zrangebyscore(
            this.#logKey(),
            `(${Number(offset)}`,
            "+inf",
        );
        const out: BackplaneMessage[] = [];
        for (const raw of raws) {
            let env: Envelope & { x?: number | string };
            try {
                env = JSON.parse(raw);
            } catch {
                continue;
            }
            if (!wanted.has(env.t)) continue;
            const payload: string | Uint8Array = env.b
                ? new Uint8Array(Buffer.from(env.p, "base64"))
                : env.p;
            out.push({ topic: env.t, payload, origin: env.o, offset: env.x });
        }
        return out;
    }

    async #saveSession(sessionId: string, state: SessionState): Promise<void> {
        await this.#pub.set(
            this.#sessKey(sessionId),
            JSON.stringify(state),
            "PX",
            this.#sessionTTL,
        );
    }

    async #loadSession(sessionId: string): Promise<SessionState | null> {
        const raw = await this.#pub.get(this.#sessKey(sessionId));
        if (!raw) return null;
        try {
            return JSON.parse(raw) as SessionState;
        } catch {
            return null;
        }
    }

    async addToRoom(topic: string, socketId: string): Promise<void> {
        await this.#pub
            .multi()
            .sadd(this.#roomKey(topic), socketId)
            .sadd(this.#sockKey(socketId), topic)
            .exec();
    }

    async removeFromRoom(topic: string, socketId: string): Promise<void> {
        await this.#pub
            .multi()
            .srem(this.#roomKey(topic), socketId)
            .srem(this.#sockKey(socketId), topic)
            .exec();
    }

    async removeSocket(socketId: string): Promise<void> {
        const topics = await this.#pub.smembers(this.#sockKey(socketId));
        const pipeline = this.#pub.multi();
        for (const topic of topics)
            pipeline.srem(this.#roomKey(topic), socketId);
        pipeline.del(this.#sockKey(socketId));
        await pipeline.exec();
    }

    async roomMembers(topic: string): Promise<string[]> {
        return this.#pub.smembers(this.#roomKey(topic));
    }

    async rooms(socketId: string): Promise<string[]> {
        return this.#pub.smembers(this.#sockKey(socketId));
    }

    async close(): Promise<void> {
        this.#pub.disconnect();
        this.#sub.disconnect();
    }

    #roomKey(topic: string) {
        return `${this.#prefix}:room:${topic}`;
    }
    #sockKey(socketId: string) {
        return `${this.#prefix}:sock:${socketId}`;
    }
    #seqKey() {
        return `${this.#prefix}:seq`;
    }
    #logKey() {
        return `${this.#prefix}:log`;
    }
    #sessKey(sessionId: string) {
        return `${this.#prefix}:sess:${sessionId}`;
    }
}
