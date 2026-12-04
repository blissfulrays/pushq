# pushq + Next.js on Vercel

Background jobs on serverless, with no workers. A signup form enqueues a "send welcome email" task with [pushq](https://pushqueue.dev); pushq POSTs it back to an API route in the same app, signed, rate limited and retried until it succeeds. There's no queue to poll and nothing to run besides your Next.js app.

[![Deploy with Vercel](https://vercel.com/button)](https://vercel.com/new/clone?repository-url=https://github.com/blissfulrays/pushq/tree/main/examples/nextjs-vercel&env=PUSHQ_API_KEY,PUSHQ_SIGNING_SECRET,APP_URL)

## What it shows

| File | What it does |
| --- | --- |
| [`app/actions.ts`](app/actions.ts) | Server action: enqueues the task with `pq.createTask` and returns right away. The first call creates the queue too. |
| [`app/api/hooks/send-welcome/route.ts`](app/api/hooks/send-welcome/route.ts) | Receiver: checks the delivery with `verifySignature` against the raw body, does the work (a `console.log` standing in for your email provider) and returns 204. |
| [`lib/pushq.ts`](lib/pushq.ts) | The client and the queue's configuration: `target.baseUrl` is this app's public URL, plus a signing secret, a rate limit and a retry policy. |
| [`scripts/setup-queue.ts`](scripts/setup-queue.ts) | `npm run setup-queue`: upserts the queue, for when `APP_URL` or the secret changes. |

The flow:

```
browser ──► signUp() server action ──► pq.createTask("welcome-emails", …)   returns in ms
                                              │
                                pushq (rate limit, retries, signature)
                                              │
                                              ▼
            POST $APP_URL/api/hooks/send-welcome ──► verifySignature ──► send the email ──► 204
```

Any non-2xx response or timeout is retried with backoff, so a flaky email provider or a cold start doesn't lose the email.

## Environment variables

| Variable | Value |
| --- | --- |
| `PUSHQ_API_KEY` | An API key from the [pushq console](https://console.pushqueue.dev/) (**Settings → API keys**). |
| `PUSHQ_SIGNING_SECRET` | Any Standard Webhooks secret; pushq signs each delivery with it and the route verifies it. Generate one with `echo "whsec_$(openssl rand -base64 32)"`. |
| `APP_URL` | This app's public URL, e.g. `https://my-app.vercel.app`. pushq delivers to `$APP_URL/api/hooks/send-welcome`. On Vercel, if it's empty, the production domain (`VERCEL_PROJECT_PRODUCTION_URL`) is used. |

## Deploy to Vercel

1. Click **Deploy with Vercel** above and fill in the three variables. For `APP_URL`, enter the production domain Vercel gives the project, `https://<project-name>.vercel.app`. You can change it later under **Settings → Environment Variables**; redeploy and run `npm run setup-queue` after.
2. Open the deployed app, enter an email and press **Sign up**.
3. Watch the function logs in the Vercel dashboard for `sending welcome email to …`, and the task's attempts in the [pushq console](https://console.pushqueue.dev/).

pushq must be able to reach the receiver route. Vercel's default deployment protection covers preview deployments only, so production works as is; to receive tasks on a protected deployment, add a [protection bypass](https://vercel.com/docs/deployment-protection/methods-to-bypass-deployment-protection) header to the queue's `target.headers`.

## Run locally

pushq delivers over the internet, so expose your dev server with a tunnel and use its URL as `APP_URL`:

```bash
npm install
cp .env.example .env.local          # fill in PUSHQ_API_KEY and PUSHQ_SIGNING_SECRET
npm run dev
cloudflared tunnel --url http://localhost:3000   # or ngrok http 3000
# set APP_URL in .env.local to the tunnel URL, then:
npm run setup-queue
```

Open http://localhost:3000 and sign up; the welcome email shows up in the `npm run dev` output.

## Make it yours

- **Deliver later:** pass `delaySeconds` (up to a year) or `scheduleTime` to `createTask`, e.g. a "how's it going?" email three days after signup.
- **Deduplicate:** pass a `taskId` such as `welcome-${userId}`; a second create with the same ID is rejected with 409, so retrying the enqueue is safe.
- **Idempotent handler:** delivery is at-least-once. The id `verifySignature` returns (`welcome-emails/<task id>`) is the same on every retry; pass it to your email provider as an idempotency key.
- **More job types:** add a route under `app/api/hooks/` per job and enqueue with its `path`. Use one queue per downstream API to give each its own rate limit.
- **Change the queue:** edit `queueConfig()` in `lib/pushq.ts` and run `npm run setup-queue`. `createQueue` only applies when the queue doesn't exist yet.

Docs: [quickstart](https://pushqueue.dev/docs/getting-started/quickstart/) · [delivery and signatures](https://pushqueue.dev/docs/concepts/delivery/) · [retries](https://pushqueue.dev/docs/concepts/retries/) · [idempotent handlers](https://pushqueue.dev/docs/patterns/idempotent-handlers/)
