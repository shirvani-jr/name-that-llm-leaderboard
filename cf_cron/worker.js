/**
 * Cloudflare Worker Cron Dispatcher for Name That LLM Historical Leaderboard.
 *
 * Runs on Cloudflare's free tier (`* /4 * * * *` -> 360 runs/day, <1ms CPU/run)
 * and triggers GitHub Actions `workflow_dispatch` on `poll.yml` with zero cron lag.
 *
 * Required Worker secret:
 *   wrangler secret put GH_DISPATCH_TOKEN
 *   (Fine-grained GitHub PAT with Actions: Read and write on this repo)
 */

const REPO = "shirvani-jr/name-that-llm-leaderboard";
const WORKFLOW = "poll.yml";

async function dispatchPoll(env) {
  if (!env.GH_DISPATCH_TOKEN) {
    throw new Error("Missing GH_DISPATCH_TOKEN secret");
  }
  const url = `https://api.github.com/repos/${REPO}/actions/workflows/${WORKFLOW}/dispatches`;
  const resp = await fetch(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${env.GH_DISPATCH_TOKEN}`,
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
      "User-Agent": "name-that-llm-cf-cron",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      ref: "main",
      inputs: { ticks: env.POLL_TICKS || "4" },
    }),
  });

  if (!resp.ok) {
    const body = await resp.text();
    throw new Error(`GitHub dispatch failed (${resp.status}): ${body.slice(0, 300)}`);
  }
  return { ok: true, status: resp.status, dispatched_at: new Date().toISOString() };
}

export default {
  async scheduled(_controller, env, ctx) {
    ctx.waitUntil(
      dispatchPoll(env)
        .then((res) => console.log("Dispatched poll:", JSON.stringify(res)))
        .catch((err) => console.error("Dispatch error:", err.message))
    );
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/trigger" && request.method === "POST") {
      // Optional manual trigger protected by the same token
      const auth = request.headers.get("authorization") || "";
      if (!env.GH_DISPATCH_TOKEN || auth !== `Bearer ${env.GH_DISPATCH_TOKEN}`) {
        return new Response("Unauthorized", { status: 401 });
      }
      const res = await dispatchPoll(env);
      return Response.json(res);
    }
    return Response.json({
      service: "name-that-llm-cf-cron",
      repo: REPO,
      workflow: WORKFLOW,
      schedule: "*/4 * * * *",
      status: "ok",
    });
  },
};
