# pushq + Cloudflare Workers

Background jobs on serverless, with no workers. A single Worker enqueues a "send welcome email" task with [pushq](https://pushqueue.dev) and receives it: pushq POSTs the task back to the same Worker, signed, rate limited and retried until it succeeds. No Queues consumer, no Durable Object, no cron.

[![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https://github.com/blissfulrays/pushq/tree/main/examples/cloudflare-workers)

## What it shows

Everything is in [`src/index.ts`](src/index.ts):

| Route | What it does |
| --- | --- |
| `GET /` | A signup form. |
| `POST /signup` | Enqueues the task with `pq.createTask` and responds right away. On the first request in each isolate it upserts the queue, so the queue's `target.baseUrl` and signing secret always match the deployed Worker. |
| `POST /hooks/send-welcome` | Receiver: checks the delivery with `verifySignature` against the raw body, does the work (a `console.log` standing in for your email provider) and returns 204. |

The flow:

```
browser ──► POST /signup ──► pq.createTask("workers-welcome-emails", …)   returns in ms
                                    │
                      pushq (rate limit, retries, signature)
                                    │
                                    ▼
       POST <worker URL>/hooks/send-welcome ──► verifySignature ──► send the email ──► 204
```

Any non-2xx response or timeout is retried with backoff, so a flaky email provider doesn't lose the email.

## Configuration

| Name | Kind | Value |
| --- | --- | --- |
| `PUSHQ_API_KEY` | secret | An API key from the [pushq console](https://console.pushqueue.dev/) (**Settings → API keys**). |
| `PUSHQ_SIGNING_SECRET` | secret | Any Standard Webhooks secret; pushq signs each delivery with it and the Worker verifies it. Generate one with `echo "whsec_$(openssl rand -base64 32)"`. |
| `APP_URL` | var in `wrangler.jsonc` | Optional. The Worker's public URL, where pushq delivers tasks. Empty means the URL the signup request came in on, e.g. `https://pushq-cloudflare-workers.<you>.workers.dev`. Set it if you use a custom domain or call `/signup` from somewhere else. |

## Deploy to Cloudflare

1. Click **Deploy to Cloudflare** above. It copies this example into a new repository and deploys it; enter `PUSHQ_API_KEY` and `PUSHQ_SIGNING_SECRET` when asked (they're listed in [`.dev.vars.example`](.dev.vars.example)), or add them afterwards under the Worker's **Settings → Variables and Secrets**.
2. Open the Worker's `workers.dev` URL, enter an email and press **Sign up**.
3. Watch the Worker's logs (**Observability**, or `npx wrangler tail`) for `sending welcome email to …`, and the task's attempts in the [pushq console](https://console.pushqueue.dev/).

Or deploy from your machine:

```bash
npm install
npx wrangler secret put PUSHQ_API_KEY
npx wrangler secret put PUSHQ_SIGNING_SECRET
npm run deploy
```

## Run locally

pushq delivers over the internet, so expose `wrangler dev` with a tunnel and open the app through the tunnel URL (the queue's base URL comes from the request):

```bash
npm install
cp .dev.vars.example .dev.vars        # fill in both values
npm run dev                           # http://localhost:8787
cloudflared tunnel --url http://localhost:8787   # or ngrok http 8787
```

Open the tunnel URL and sign up; the welcome email shows up in the `npm run dev` output.

## Make it yours

- **Deliver later:** pass `delaySeconds` (up to a year) or `scheduleTime` to `createTask`, e.g. a "how's it going?" email three days after signup. Workers have no long-running timers; pushq holds the task until it's due.
- **Deduplicate:** pass a `taskId` such as `welcome-${userId}`; a second create with the same ID is rejected with 409, so retrying the enqueue is safe.
- **Idempotent handler:** delivery is at-least-once. The id `verifySignature` returns (`workers-welcome-emails/<task id>`) is the same on every retry; pass it to your email provider as an idempotency key, or record it in KV or D1.
- **More job types:** add a route per job and enqueue with its `path`. Use one queue per downstream API to give each its own rate limit.

Docs: [quickstart](https://pushqueue.dev/docs/getting-started/quickstart/) · [delivery and signatures](https://pushqueue.dev/docs/concepts/delivery/) · [retries](https://pushqueue.dev/docs/concepts/retries/) · [idempotent handlers](https://pushqueue.dev/docs/patterns/idempotent-handlers/)
