import { verifySignature, WebhookVerificationError } from "pushq";
import { signingSecret } from "@/lib/pushq";

// pushq delivers each task here as a signed POST. Return 2xx to mark it done;
// any other status (or a timeout) is retried with backoff.
export async function POST(req: Request) {
  // Signatures cover the exact bytes, so read the raw body before parsing it.
  const body = await req.text();

  let webhookId: string;
  try {
    // "welcome-emails/<task id>", stable across retries.
    webhookId = await verifySignature({ secret: signingSecret(), headers: req.headers, payload: body });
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
