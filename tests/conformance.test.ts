import { beforeEach, describe, expect, it } from "bun:test";
import { createClient } from "@ws-asyncapi/client";
import {
	type ConformanceDriver,
	runConformance,
} from "@ws-asyncapi/testing/conformance";
import { LocalBackplane } from "ws-asyncapi";
import { createNodeWsServer } from "@ws-asyncapi/adapter-node";
import { Redis } from "ioredis";
import { RedisBackplane } from "../src/index.ts";

// The shared protocol conformance contract over a REAL ws server + real client,
// backed by a REAL Redis backplane — so the cross-node fan-out and
// connection-state-recovery scenarios actually exercise Redis pub/sub + the
// replay log. Needs a reachable Redis (REDIS_URL, default localhost:6379);
// CI provides one as a service. Skips cleanly when none is reachable.
const REDIS_URL = process.env.REDIS_URL ?? "redis://localhost:6379";
const PREFIX = "wsaa-conformance";

async function redisReachable(): Promise<boolean> {
	const probe = new Redis(REDIS_URL, {
		lazyConnect: true,
		maxRetriesPerRequest: 1,
		retryStrategy: () => null,
	});
	try {
		await probe.connect();
		await probe.flushdb();
		await probe.quit();
		return true;
	} catch {
		probe.disconnect();
		return false;
	}
}

const reachable = await redisReachable();

if (!reachable) {
	describe("conformance [redis] (skipped — no Redis at " + REDIS_URL + ")", () => {
		it.skip("requires a reachable Redis", () => {});
	});
} else {
	// Isolate every scenario: a shared prefix is required so cross-node nodes
	// talk, but state must not leak between tests (stale presence/history would
	// wedge roster assertions). Flush before each test.
	const flusher = new Redis(REDIS_URL, { lazyConnect: true });
	beforeEach(async () => {
		if (flusher.status !== "ready") await flusher.connect().catch(() => {});
		await flusher.flushdb();
	});

	const nodeRedisDriver: ConformanceDriver = {
		name: "node",
		capabilities: { crossNode: true, recovery: true },
		async setup(channels, { codec, backplane, plugins }) {
			const bp = backplane ?? new LocalBackplane();
			const srv = createNodeWsServer(channels, {
				port: 0,
				codec,
				backplane: bp,
				plugins,
			});
			const port = await new Promise<number>((resolve) =>
				srv.wss.on("listening", () => {
					const addr = srv.wss.address();
					resolve(typeof addr === "object" && addr ? addr.port : 0);
				}),
			);
			const path = channels[0].address.replace(/:[^/]+/g, "1");
			return {
				connect: (opts) =>
					createClient<never>(
						`ws://localhost:${port}`,
						(opts?.path ?? path) as never,
						{ codec, query: opts?.query as never },
					),
				backplane: bp,
				close: () => srv.close(),
			};
		},
	};

	runConformance(
		nodeRedisDriver,
		{ describe, it, expect },
		{
			backplanes: [
				{
					name: "redis",
					create: () =>
						new RedisBackplane({
							url: REDIS_URL,
							prefix: PREFIX,
							recovery: {},
						}),
					crossNode: true,
					recovery: true,
				},
			],
		},
	);
}
