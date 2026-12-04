"use server";

import { pq, QUEUE, queueConfig } from "@/lib/pushq";

export type SignupState = { message: string } | null;

// Runs on signup. Instead of sending the email inside this request (slow, and
// lost if it fails), hand it to pushq and return right away. pushq POSTs the
// task to /api/hooks/send-welcome, retrying until the handler returns 2xx.
export async function signUp(_prev: SignupState, form: FormData): Promise<SignupState> {
  const email = String(form.get("email") ?? "").trim();
  if (!email.includes("@")) return { message: "Enter an email address." };

  const task = await pq.createTask(QUEUE, {
    path: "/api/hooks/send-welcome",
    jsonBody: { email },
    // delaySeconds: 3600,          // deliver later instead of now
    // taskId: `welcome-${userId}`, // dedupe: a second create with this ID is rejected (409)
    createQueue: queueConfig(), // create the queue on first use; run `npm run setup-queue` to change it
  });

  return { message: `Queued task ${task.id}. Watch your logs for the welcome email.` };
}
