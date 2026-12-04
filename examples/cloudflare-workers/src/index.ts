// Background jobs on Cloudflare Workers with no workers of your own: one Worker
// both enqueues tasks with pushq and receives them.
//
//   GET  /                     a signup form
//   POST /signup               enqueues a "send welcome email" task, returns at once
//   POST /hooks/send-welcome   pushq delivers the task here, signed and retried
import { Pushq, verifySignature, WebhookVerificationError } from "pushq";

export interface Env {
  PUSHQ_API_KEY: string;
  PUSHQ_SIGNING_SECRET: string;
  APP_URL?: string;
}

const QUEUE = "workers-welcome-emails";

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/") return html(FORM);
    if (req.method === "POST" && url.pathname === "/signup") return signUp(req, env);
    if (req.method === "POST" && url.pathname === "/hooks/send-welcome") return sendWelcome(req, env);
    return new Response("not found", { status: 404 });
  },
} satisfies ExportedHandler<Env>;

// Enqueue: hand the slow, failure-prone work to pushq and respond right away.
async function signUp(req: Request, env: Env): Promise<Response> {
  const form = await req.formData();
  const email = String(form.get("email") ?? "").trim();
  if (!email.includes("@")) return html(page("Enter an email address."), 400);

  const pq = new Pushq({ apiKey: env.PUSHQ_API_KEY });
  await ensureQueue(pq, env, (env.APP_URL || new URL(req.url).origin).replace(/\/+$/, ""));

  const task = await pq.createTask(QUEUE, {
    path: "/hooks/send-welcome",
    jsonBody: { email },
    // delaySeconds: 3600,          // deliver later instead of now
    // taskId: `welcome-${userId}`, // dedupe: a second create with this ID is rejected (409)
  });

  return html(page(`Queued task ${task.id}. Watch the Worker's logs for the welcome email.`));
}

// Upsert the queue once per isolate, so it always matches this Worker's URL
// and signing secret. An upsert replaces the queue's whole configuration.
let queueReady: Promise<unknown> | undefined;
function ensureQueue(pq: Pushq, env: Env, baseUrl: string): Promise<unknown> {
  queueReady ??= pq
    .upsertQueue(QUEUE, {
      target: { baseUrl, signingSecret: env.PUSHQ_SIGNING_SECRET },
      // Stay under your email provider's rate limit, however many signups arrive at once.
      rateLimits: { maxDispatchesPerSecond: 5, maxConcurrentDispatches: 5 },
      // Retry a failing handler with backoff for up to a day.
      retry: { maxAttempts: 20, maxRetryDurationSeconds: 86_400, minBackoffSeconds: 5 },
    })
    .catch((err) => {
      queueReady = undefined; // try again on the next request
      throw err;
    });
  return queueReady;
}

// Receive: verify the delivery, do the work, return 2xx. Any other status (or
// a timeout) is retried with backoff.
async function sendWelcome(req: Request, env: Env): Promise<Response> {
  // Signatures cover the exact bytes, so read the raw body before parsing it.
  const body = await req.text();

  let webhookId: string;
  try {
    // "workers-welcome-emails/<task id>", stable across retries.
    webhookId = await verifySignature({ secret: env.PUSHQ_SIGNING_SECRET, headers: req.headers, payload: body });
  } catch (err) {
    if (err instanceof WebhookVerificationError) return new Response("invalid signature", { status: 401 });
    throw err;
  }

  const { email } = JSON.parse(body) as { email: string };
  const attempt = req.headers.get("x-pushq-attempt");

  // Do the work. Delivery is at-least-once, so pass webhookId to your provider
  // as an idempotency key (e.g. Resend's or Postmark's) to avoid double sends.
  console.log(`sending welcome email to ${email} (attempt ${attempt}, id ${webhookId})`);

  return new Response(null, { status: 204 });
}

function html(body: string, status = 200): Response {
  return new Response(body, { status, headers: { "content-type": "text/html; charset=utf-8" } });
}

function page(message: string): string {
  return FORM.replace("<!--message-->", `<p>${escapeHtml(message)}</p>`);
}

function escapeHtml(s: string): string {
  return s.replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
}

const FORM = `<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>pushq + Cloudflare Workers</title>
<body style="font-family: system-ui, sans-serif; max-width: 560px; margin: 64px auto; padding: 0 16px">
  <h1>Background jobs with no workers</h1>
  <p>Sign up and the welcome email is queued with pushq, which POSTs it back to
     <code>/hooks/send-welcome</code> with retries and a signature.</p>
  <form method="post" action="/signup" style="display: flex; gap: 8px">
    <input name="email" type="email" placeholder="you@example.com" required style="flex: 1; padding: 8px">
    <button type="submit" style="padding: 8px 16px">Sign up</button>
  </form>
  <!--message-->
</body>
</html>`;
