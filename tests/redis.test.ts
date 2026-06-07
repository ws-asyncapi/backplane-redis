import { beforeEach, describe, expect, it } from "bun:test";
import { Redis } from "ioredis";
import type { BackplaneMessage } from "ws-asyncapi";
import { RedisBackplane } from "../src/index.ts";

// Integration tests for the Redis backplane internals (the cross-node fan-out,
// presence HASH, history LIST + TTL, and the recovery offset/replay/session
// machinery). Needs a reachable Redis (REDIS_URL, default localhost:6379);
// CI provides one. Skips cleanly otherwise.
const REDIS_URL = process.env.REDIS_URL ?? "redis://localhost:6379";
const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function reachable(): Promise<boolean> {
	const r = new Redis(REDIS_URL, {
		lazyConnect: true,
		maxRetriesPerRequest: 1,
		retryStrategy: () => null,
	});
	try {
		await r.connect();
		await r.quit();
		return true;
	} catch {
		r.disconnect();
		return false;
	}
}

const ok = await reachable();
const text = new TextDecoder();
const decode = (p: string | Uint8Array) =>
	typeof p === "string" ? p : text.decode(p);

if (!ok) {
	describe(`backplane-redis (skipped — no Redis at ${REDIS_URL})`, () => {
		it.skip("requires a reachable Redis", () => {});
	});
} else {
	const admin = new Redis(REDIS_URL, { lazyConnect: true });
	beforeEach(async () => {
		if (admin.status !== "ready") await admin.connect().catch(() => {});
		await admin.flushdb();
	});

	const make = (prefix = "wsaa", recovery = false) =>
		new RedisBackplane({
			url: REDIS_URL,
			prefix,
			recovery: recovery ? {} : undefined,
		});

	describe("fan-out across nodes", () => {
		it("delivers a publish from one instance to another", async () => {
			const a = make();
			const b = make();
			const got = new Promise<BackplaneMessage>((resolve) => {
				b.onMessage((m) => resolve(m));
			});
			await delay(200); // let b's SUBSCRIBE land
			await a.publish("room:1", "hello");
			const m = await got;
			expect(m.topic).toBe("room:1");
			expect(decode(m.payload)).toBe("hello");
			expect(m.origin).toBe(a.nodeId);
			await a.close();
			await b.close();
		});

		it("carries the exclusion list through the envelope", async () => {
			const a = make();
			const b = make();
			const got = new Promise<BackplaneMessage>((resolve) => {
				b.onMessage((m) => resolve(m));
			});
			await delay(200);
			await a.publish("room:1", "x", undefined, ["sock-9"]);
			expect((await got).except).toEqual(["sock-9"]);
			await a.close();
			await b.close();
		});

		it("a different prefix is isolated", async () => {
			const a = make("alpha");
			const b = make("beta");
			let delivered = false;
			b.onMessage(() => {
				delivered = true;
			});
			await delay(200);
			await a.publish("room:1", "x");
			await delay(150);
			expect(delivered).toBe(false);
			await a.close();
			await b.close();
		});
	});

	describe("rooms", () => {
		it("tracks membership both ways and clears on removeSocket", async () => {
			const bp = make();
			await bp.addToRoom("room:1", "s1");
			await bp.addToRoom("room:1", "s2");
			await bp.addToRoom("room:2", "s1");
			expect((await bp.roomMembers("room:1")).sort()).toEqual(["s1", "s2"]);
			expect((await bp.rooms("s1")).sort()).toEqual(["room:1", "room:2"]);
			await bp.removeSocket("s1");
			expect(await bp.roomMembers("room:1")).toEqual(["s2"]);
			expect(await bp.rooms("s1")).toEqual([]);
			await bp.close();
		});
	});

	describe("presence", () => {
		it("set / get / clear via the room HASH", async () => {
			const bp = make();
			await bp.setPresence("proom", "s1", { name: "Alice" });
			await bp.setPresence("proom", "s2", { name: "Bob" });
			expect(await bp.getPresence("proom")).toEqual({
				s1: { name: "Alice" },
				s2: { name: "Bob" },
			});
			await bp.clearPresence("proom", "s1");
			expect(await bp.getPresence("proom")).toEqual({ s2: { name: "Bob" } });
			await bp.close();
		});
	});

	describe("history", () => {
		it("retains only configured events, capped, with a TTL", async () => {
			const bp = make();
			bp.configureHistory({ message: 2 });
			await bp.appendHistory("room:1", "message", { n: 1 });
			await bp.appendHistory("room:1", "message", { n: 2 });
			await bp.appendHistory("room:1", "message", { n: 3 });
			// not-configured events are dropped
			await bp.appendHistory("room:1", "other", { n: 99 });

			const entries = (await bp.getHistory("room:1")) as Array<{
				event: string;
				data: { n: number };
			}>;
			// capped to keep=2 → last two
			expect(entries.map((e) => e.data.n)).toEqual([2, 3]);
			expect(entries.every((e) => e.event === "message")).toBe(true);

			// a sliding TTL is set on the key
			const ttl = await admin.pttl(`wsaa:hist:room:1`);
			expect(ttl).toBeGreaterThan(0);
			await bp.close();
		});

		it("limit returns the most recent N", async () => {
			const bp = make();
			bp.configureHistory({ message: 50 });
			for (let i = 0; i < 5; i++)
				await bp.appendHistory("room:1", "message", { n: i });
			const last2 = (await bp.getHistory("room:1", 2)) as Array<{
				data: { n: number };
			}>;
			expect(last2.map((e) => e.data.n)).toEqual([3, 4]);
			await bp.close();
		});
	});

	describe("recovery", () => {
		it("assignOffset is monotonic and cluster-wide", async () => {
			const a = make("rec", true);
			const b = make("rec", true);
			const o1 = await a.assignOffset?.();
			const o2 = await b.assignOffset?.();
			const o3 = await a.assignOffset?.();
			expect(Number(o2)).toBeGreaterThan(Number(o1));
			expect(Number(o3)).toBeGreaterThan(Number(o2));
			await a.close();
			await b.close();
		});

		it("replaySince returns buffered events after an offset, by topic", async () => {
			const bp = make("rec", true);
			await delay(100);
			const o1 = (await bp.assignOffset?.()) as number;
			await bp.publish("room:1", "first", o1);
			const o2 = (await bp.assignOffset?.()) as number;
			await bp.publish("room:1", "second", o2);
			const o3 = (await bp.assignOffset?.()) as number;
			await bp.publish("room:2", "other-room", o3);

			const replay = (await bp.replaySince?.(o1, ["room:1"])) ?? [];
			const payloads = replay.map((m) => decode(m.payload));
			// strictly greater than o1, only room:1
			expect(payloads).toContain("second");
			expect(payloads).not.toContain("first");
			expect(payloads).not.toContain("other-room");
			await bp.close();
		});

		it("saveSession / loadSession round-trip; missing → null", async () => {
			const bp = make("rec", true);
			await bp.saveSession?.("sess-1", { rooms: ["room:1", "room:2"] });
			expect(await bp.loadSession?.("sess-1")).toEqual({
				rooms: ["room:1", "room:2"],
			});
			expect(await bp.loadSession?.("nope")).toBeNull();
			await bp.close();
		});

		it("recovery methods are absent when recovery is disabled", () => {
			const bp = make("norec", false);
			expect(bp.assignOffset).toBeUndefined();
			expect(bp.replaySince).toBeUndefined();
			expect(bp.saveSession).toBeUndefined();
		});
	});
}
