// Optional edge layer.
//   /*           -> this Worker's static assets (free, no invocation)
//   /api*        -> no-script route, straight to the origin tunnel
//   /fallback/*  -> this script: last snapshot from KV, only used when the origin is down
export interface Env {
  ASSETS: Fetcher;
  SNAPSHOTS: KVNamespace;
  INGEST_TOKEN?: string;
}

const SNAPSHOT_KEY = "snap:bundle";
const MAX_SNAPSHOT_BYTES = 10 * 1024 * 1024;

type Bundle = Record<string, unknown> & { generated_at?: string };

function json(data: unknown, status = 200, extra: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": status === 200 ? "public, max-age=60" : "no-store",
      ...extra,
    },
  });
}

async function saveSnapshot(request: Request, env: Env): Promise<Response> {
  if (!env.INGEST_TOKEN || request.headers.get("Authorization") !== `Bearer ${env.INGEST_TOKEN}`) {
    return json({ ok: false, error: "Unauthorized" }, 401);
  }
  const body = await request.text();
  if (!body || body.length > MAX_SNAPSHOT_BYTES) return json({ ok: false, error: "Invalid size" }, 400);
  let at = "";
  try {
    at = String((JSON.parse(body) as Bundle).generated_at || "");
  } catch {
    return json({ ok: false, error: "Invalid JSON" }, 400);
  }
  if (!at) return json({ ok: false, error: "Missing generated_at" }, 400);
  await env.SNAPSHOTS.put(SNAPSHOT_KEY, body);
  return json({ ok: true, bytes: body.length }, 200, { "Cache-Control": "no-store" });
}

async function readSnapshot(url: URL, env: Env): Promise<Response> {
  const b = await env.SNAPSHOTS.get<Bundle>(SNAPSHOT_KEY, "json");
  if (!b) return json({ error: "No snapshot saved" }, 503);
  const q = url.searchParams;
  if (url.pathname === "/fallback/torrents") {
    // Only the default first page is saved; never pass it off as search results.
    const isDefault =
      !q.get("q") && !q.get("group") && !q.get("exclude_embargo") &&
      (q.get("filter") || "all") === "all" && (q.get("sort") || "size_desc") === "size_desc" && (q.get("page") || "1") === "1";
    if (!isDefault) return json({ error: "Search is unavailable while the scanner is offline" }, 404);
  }
  const set = url.searchParams.get("exclude_embargo") === "1" ? "pub" : "all";
  const keys: Record<string, string> = {
    "/fallback/overview": `overview_${set}`,
    "/fallback/groups": `groups_${set}`,
    "/fallback/history": `history_all_${set}`,
    "/fallback/torrents": "torrents_default",
  };
  const data = b[keys[url.pathname] ?? ""];
  if (!data) return json({ error: "Not in snapshot" }, 404);
  return json(data, 200, { "X-Snapshot-At": b.generated_at || "" });
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/fallback/snapshot" && request.method === "POST") return saveSnapshot(request, env);
    if (url.pathname.startsWith("/fallback/") && request.method === "GET") return readSnapshot(url, env);
    return new Response("Not Found", { status: 404, headers: { "Cache-Control": "public, max-age=86400" } });
  },
};
