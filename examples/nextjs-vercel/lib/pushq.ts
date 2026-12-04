import { Pushq, type QueueConfig } from "pushq";

// The hosted pushq API, authenticated with your API key.
export const pq = new Pushq({ apiKey: process.env.PUSHQ_API_KEY });

export const QUEUE = "welcome-emails";

// Where pushq delivers tasks: this app's own public URL. On Vercel, fall back
// to the production domain so a fresh deploy works without extra setup.
export function appUrl(): string {
  const url =
    process.env.APP_URL ||
    (process.env.VERCEL_PROJECT_PRODUCTION_URL && `https://${process.env.VERCEL_PROJECT_PRODUCTION_URL}`);
  if (!url) throw new Error("Set APP_URL to this app's public URL");
  return url.replace(/\/+$/, "");
}

export function signingSecret(): string {
  const secret = process.env.PUSHQ_SIGNING_SECRET;
  if (!secret) throw new Error("Set PUSHQ_SIGNING_SECRET");
  return secret;
}

// The queue's full configuration: where to deliver, how fast, how to retry,
// and the secret every delivery is signed with.
export function queueConfig(): QueueConfig {
  return {
    target: { baseUrl: appUrl(), signingSecret: signingSecret() },
    // Stay under your email provider's rate limit, however many signups arrive at once.
    rateLimits: { maxDispatchesPerSecond: 5, maxConcurrentDispatches: 5 },
    // Retry a failing handler with backoff for up to a day.
    retry: { maxAttempts: 20, maxRetryDurationSeconds: 86_400, minBackoffSeconds: 5 },
  };
}
