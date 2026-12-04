"use client";

import { useActionState } from "react";
import { signUp } from "./actions";

export default function Home() {
  const [state, action, pending] = useActionState(signUp, null);

  return (
    <main>
      <h1>Background jobs with no workers</h1>
      <p>
        Sign up and the welcome email is queued with pushq, which POSTs it back to{" "}
        <code>/api/hooks/send-welcome</code> with retries and a signature.
      </p>
      <form action={action} style={{ display: "flex", gap: 8 }}>
        <input name="email" type="email" placeholder="you@example.com" required style={{ flex: 1, padding: 8 }} />
        <button type="submit" disabled={pending} style={{ padding: "8px 16px" }}>
          {pending ? "Queuing…" : "Sign up"}
        </button>
      </form>
      {state && <p>{state.message}</p>}
    </main>
  );
}
