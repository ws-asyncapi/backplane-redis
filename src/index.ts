import { Redis, type RedisOptions } from "ioredis";
import type { Backplane, BackplaneMessage } from "ws-asyncapi";

export interface RedisBackplaneOptions {
    /** redis connection url, e.g. "redis://localhost:6379" */
    url?: string;
    /** or pass ioredis options directly */
    redisOptions?: RedisOptions;
    /** key prefix for all backplane keys/channels (default: "wsaa") */
    prefix?: string;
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

    constructor(options: RedisBackplaneOptions = {}) {
        const make = () =>
            options.url
                ? new Redis(options.url, options.redisOptions ?? {})
                : new Redis(options.redisOptions ?? {});
        this.#pub = make();
        this.#sub = make();
        this.#prefix = options.prefix ?? "wsaa";
        this.#channel = `${this.#prefix}:msg`;
    }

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
            this.#handler({ topic: env.t, payload, origin: env.o });
        });
    }

    async publish(topic: string, payload: string | Uint8Array): Promise<void> {
        const binary = typeof payload !== "string";
        const env: Envelope = {
            t: topic,
            o: this.nodeId,
            b: binary,
            p: binary
                ? Buffer.from(payload as Uint8Array).toString("base64")
                : (payload as string),
        };
        await this.#pub.publish(this.#channel, JSON.stringify(env));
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
}
