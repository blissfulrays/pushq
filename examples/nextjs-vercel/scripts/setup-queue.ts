// Creates the queue, or updates it to point at APP_URL.
//
//   npm run setup-queue
//
// Reads .env.local like `next dev` does. Run it again whenever APP_URL or the
// signing secret changes; an upsert replaces the queue's whole configuration.
import nextEnv from "@next/env";

nextEnv.loadEnvConfig(process.cwd());

const { pq, QUEUE, queueConfig } = await import("../lib/pushq");

const queue = await pq.upsertQueue(QUEUE, queueConfig());
console.log(`queue "${queue.name}" delivers to ${queue.target?.baseUrl}`);
