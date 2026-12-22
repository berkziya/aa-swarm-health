import { hexToPercentEncoded, parseScrapeBencode } from "./bencode";

export interface Env {
  DB: D1Database;
  ASSETS: Fetcher;
  INGEST_TOKEN?: string;
  CANONICAL_HOST?: string;
  LEGACY_HOST?: string;
}

const TRACKER_SCRAPE_URL = "http://tracker.opentrackr.org:1337/scrape";
// OpenTrackr (opentracker) silently drops hashes beyond 64 per HTTP /scrape URL.
const PRIORITY_SLOTS = 16; // Stalest 0-1 seeder torrents per batch
const GENERAL_SLOTS = 44;  // Stalest overall torrents per batch (total = 60 <= 64)

const CORS_HEADERS: Record<string, string> = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type",
};

function json(data: unknown, status = 200, cacheSec = 60): Response {
  const headers: Record<string, string> = {
    "Content-Type": "application/json; charset=utf-8",
    ...CORS_HEADERS,
  };
  if (cacheSec > 0 && status === 200) {
    headers["Cache-Control"] = `public, max-age=${cacheSec}`;
  }
  return new Response(JSON.stringify(data), { status, headers });
}

type TargetRow = {
  btih: string;
  live_seeders: number | null;
  live_completed: number | null;
  min_seeders: number | null;
  max_seeders: number | null;
};

async function runPoliteScrapeBatch(env: Env): Promise<{ scraped: number; error?: string }> {
  const now = new Date().toISOString();

  // 16 priority slots (0-1 seeders, public first) + 44 general round-robin slots (total 60 <= OpenTrackr 64-hash cap)
  const [prioRes, genRes] = await Promise.all([
    env.DB.prepare(
      `SELECT btih, live_seeders, live_completed, min_seeders, max_seeders
       FROM torrents
       WHERE COALESCE(live_seeders, 0) <= 1
       ORDER BY embargo ASC, COALESCE(live_scraped_at, '') ASC, data_size DESC
       LIMIT ?`
    )
      .bind(PRIORITY_SLOTS)
      .all<TargetRow>(),
    env.DB.prepare(
      `SELECT btih, live_seeders, live_completed, min_seeders, max_seeders
       FROM torrents
       ORDER BY COALESCE(live_scraped_at, '') ASC, data_size DESC
       LIMIT ?`
    )
      .bind(GENERAL_SLOTS + PRIORITY_SLOTS)
      .all<TargetRow>(),
  ]);

  const seen = new Set<string>();
  const results: TargetRow[] = [];
  for (const r of [...(prioRes.results ?? []), ...(genRes.results ?? [])]) {
    if (seen.has(r.btih)) continue;
    seen.add(r.btih);
    results.push(r);
    if (results.length >= PRIORITY_SLOTS + GENERAL_SLOTS) break;
  }

  if (results.length === 0) return { scraped: 0 };

  const qs = results.map((r) => `info_hash=${hexToPercentEncoded(r.btih)}`).join("&");
  const url = `${TRACKER_SCRAPE_URL}?${qs}`;

  let buf: Uint8Array;
  try {
    const resp = await fetch(url, {
      headers: { "User-Agent": "aa-health-monitor/1.2 (polite-1m-batch)" },
      signal: AbortSignal.timeout(10000),
    });
    if (!resp.ok) {
      const err = `HTTP ${resp.status}`;
      await recordMeta(env, now, "error", err);
      return { scraped: 0, error: err };
    }
    buf = new Uint8Array(await resp.arrayBuffer());
  } catch (e) {
    const err = e instanceof Error ? e.message : String(e);
    await recordMeta(env, now, "error", err);
    return { scraped: 0, error: err };
  }

  const parsed = parseScrapeBencode(buf);
  if (parsed.size === 0) {
    await recordMeta(env, now, "error", "empty scrape response");
    return { scraped: 0, error: "empty scrape response" };
  }

  // Confirmation guard: if any previously healthy torrent (>=5S) vanished from the batch,
  // re-check just those hashes in a small follow-up request before accepting 0/0.
  const suspects = results.filter((r) => !parsed.has(r.btih) && (r.live_seeders ?? 0) >= 5);
  if (suspects.length > 0 && suspects.length <= 15) {
    try {
      const sqs = suspects.map((r) => `info_hash=${hexToPercentEncoded(r.btih)}`).join("&");
      const sresp = await fetch(`${TRACKER_SCRAPE_URL}?${sqs}`, {
        headers: { "User-Agent": "aa-health-monitor/1.2 (polite-1m-confirm)" },
        signal: AbortSignal.timeout(8000),
      });
      if (sresp.ok) {
        const confirmed = parseScrapeBencode(new Uint8Array(await sresp.arrayBuffer()));
        for (const [k, v] of confirmed.entries()) parsed.set(k, v);
      }
    } catch {
      // If confirmation fails, continue with primary parse
    }
  }

  const stmts: D1PreparedStatement[] = [];

  for (const row of results) {
    const entry = parsed.get(row.btih) ?? { seeders: 0, leechers: 0, completed: 0 };
    const prevCompleted = row.live_completed ?? 0;
    const completedIncreased = entry.completed > prevCompleted;
    const newMin = row.min_seeders === null ? entry.seeders : Math.min(row.min_seeders, entry.seeders);
    const newMax = row.max_seeders === null ? entry.seeders : Math.max(row.max_seeders, entry.seeders);

    stmts.push(
      env.DB.prepare(
        `UPDATE torrents SET
           live_seeders = ?,
           live_leechers = ?,
           live_completed = ?,
           live_scraped_at = ?,
           last_seen_complete_at = CASE WHEN ? > 0 THEN ? ELSE last_seen_complete_at END,
           last_completed_increase_at = CASE WHEN ? = 1 THEN ? ELSE last_completed_increase_at END,
           min_seeders = ?,
           max_seeders = ?
         WHERE btih = ?`
      ).bind(
        entry.seeders,
        entry.leechers,
        entry.completed,
        now,
        entry.seeders,
        now,
        completedIncreased ? 1 : 0,
        now,
        newMin,
        newMax,
        row.btih
      )
    );
  }

  stmts.push(
    env.DB.prepare(
      `INSERT INTO meta (key, value) VALUES ('last_cron_at', ?), ('last_cron_status', 'ok'), ('last_cron_error', '')
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`
    ).bind(now)
  );

  // Record a 15-minute snapshot into hourly_health (at :00, :15, :30, :45) with both full & non-embargoed counts
  const minute = new Date(now).getUTCMinutes();
  if (minute % 15 === 0) {
    const mm = String(minute).padStart(2, "0");
    const bucket = `${now.slice(0, 14)}${mm}:00Z`;
    stmts.push(
      env.DB.prepare(
        `INSERT OR REPLACE INTO hourly_health (
           ts, healthy_count, healthy_bytes, fragile_count, fragile_bytes,
           dead_count, dead_bytes, newly_dead_count, total_seeders, total_leechers,
           scanned_count, dead_scanned, dead_books_ok, dead_complete_count,
           pub_healthy_count, pub_healthy_bytes, pub_fragile_count, pub_fragile_bytes,
           pub_dead_count, pub_dead_bytes, pub_total_seeders, pub_total_leechers
         )
         SELECT
           ?,
           SUM(CASE WHEN live_seeders >= 3 THEN 1 ELSE 0 END),
           SUM(CASE WHEN live_seeders >= 3 THEN data_size ELSE 0 END),
           SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
           SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
           SUM(CASE WHEN live_seeders = 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN live_seeders = 0 THEN data_size ELSE 0 END),
           0,
           SUM(COALESCE(live_seeders, 0)),
           SUM(COALESCE(live_leechers, 0)),
           SUM(CASE WHEN micro_checked_at IS NOT NULL AND peers_sampled > 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN micro_checked_at IS NOT NULL AND peers_sampled > 0 AND live_seeders = 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN micro_checked_at IS NOT NULL AND peers_sampled > 0 AND live_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN books_ge1 ELSE 0 END),
           SUM(CASE WHEN micro_checked_at IS NOT NULL AND peers_sampled > 0 AND live_seeders = 0 AND pieces_ge1_pct = 100 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders >= 3 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders >= 3 THEN data_size ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders = 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders = 0 THEN data_size ELSE 0 END),
           SUM(CASE WHEN embargo = 0 THEN COALESCE(live_seeders, 0) ELSE 0 END),
           SUM(CASE WHEN embargo = 0 THEN COALESCE(live_leechers, 0) ELSE 0 END)
         FROM torrents WHERE live_scraped_at IS NOT NULL`
      ).bind(bucket)
    );
  }
  // Update today's single daily_health summary row once per hour (at :00)
  if (minute === 0) {
    const day = now.slice(0, 10);
    stmts.push(
      env.DB.prepare(
        `INSERT OR REPLACE INTO daily_health (
           day, healthy_count, healthy_bytes, fragile_count, fragile_bytes,
           dead_count, dead_bytes, newly_dead_count, total_seeders, total_leechers, updated_at,
           pub_healthy_count, pub_healthy_bytes, pub_fragile_count, pub_fragile_bytes,
           pub_dead_count, pub_dead_bytes, pub_total_seeders, pub_total_leechers
         )
         SELECT
           ?,
           SUM(CASE WHEN live_seeders >= 3 THEN 1 ELSE 0 END),
           SUM(CASE WHEN live_seeders >= 3 THEN data_size ELSE 0 END),
           SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
           SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
           SUM(CASE WHEN live_seeders = 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN live_seeders = 0 THEN data_size ELSE 0 END),
           0,
           SUM(COALESCE(live_seeders, 0)),
           SUM(COALESCE(live_leechers, 0)),
           ?,
           SUM(CASE WHEN embargo = 0 AND live_seeders >= 3 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders >= 3 THEN data_size ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders = 0 THEN 1 ELSE 0 END),
           SUM(CASE WHEN embargo = 0 AND live_seeders = 0 THEN data_size ELSE 0 END),
           SUM(CASE WHEN embargo = 0 THEN COALESCE(live_seeders, 0) ELSE 0 END),
           SUM(CASE WHEN embargo = 0 THEN COALESCE(live_leechers, 0) ELSE 0 END)
         FROM torrents WHERE live_scraped_at IS NOT NULL`
      ).bind(day, now)
    );
  }

  await env.DB.batch(stmts);
  // Refresh precomputed meta caches every 2 minutes (matching 120s edge cache TTL)
  if (minute % 2 === 0) {
    await refreshPrecomputedCaches(env);
  }
  return { scraped: results.length };
}

function projectHistory(rows: unknown[], excludeEmbargo: boolean): Record<string, unknown>[] {
  const out: Record<string, unknown>[] = [];
  for (const raw of rows as Record<string, unknown>[]) {
    if (excludeEmbargo) {
      if (raw.pub_healthy_bytes == null) continue;
      out.push({
        ...(raw.day ? { day: raw.day } : { ts: raw.ts }),
        healthy_count: raw.pub_healthy_count,
        healthy_bytes: raw.pub_healthy_bytes,
        fragile_count: raw.pub_fragile_count,
        fragile_bytes: raw.pub_fragile_bytes,
        dead_count: raw.pub_dead_count,
        dead_bytes: raw.pub_dead_bytes,
        total_seeders: raw.pub_total_seeders,
        total_leechers: raw.pub_total_leechers,
      });
    } else {
      out.push(raw);
    }
  }
  return out;
}

async function computeOverviewData(env: Env, excludeEmbargo: boolean) {
  const embClause = excludeEmbargo ? "embargo = 0" : "1=1";
  const [row, bucketsRes, monolithsRes, microRow, dailyRes, hourlyRes, metaRes] = await Promise.all([
    env.DB.prepare(
      `SELECT
         COUNT(*) AS total_active,
         SUM(data_size) AS total_bytes,
         SUM(num_files) AS total_files,
         SUM(CASE WHEN live_scraped_at IS NOT NULL THEN 1 ELSE 0 END) AS scraped_count,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders >= 3 THEN 1 ELSE 0 END) AS healthy_count,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders >= 3 THEN data_size ELSE 0 END) AS healthy_bytes,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders >= 3 THEN num_files ELSE 0 END) AS healthy_files,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END) AS fragile_count,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END) AS fragile_bytes,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders BETWEEN 1 AND 2 THEN num_files ELSE 0 END) AS fragile_files,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders = 0 THEN 1 ELSE 0 END) AS dead_count,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders = 0 THEN data_size ELSE 0 END) AS dead_bytes,
         SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders = 0 THEN num_files ELSE 0 END) AS dead_files,
         SUM(CASE WHEN live_scraped_at IS NOT NULL THEN COALESCE(live_seeders, 0) ELSE 0 END) AS total_seeders,
         SUM(CASE WHEN live_scraped_at IS NOT NULL THEN COALESCE(live_leechers, 0) ELSE 0 END) AS total_leechers,
         SUM(CASE WHEN num_files <= 1 THEN 1 ELSE 0 END) AS monolith_count,
         SUM(CASE WHEN num_files <= 1 THEN data_size ELSE 0 END) AS monolith_bytes,
         MAX(live_scraped_at) AS last_live_scrape
       FROM torrents
       WHERE ${embClause}`
    ).first(),
    env.DB.prepare(
      `SELECT
         CASE
           WHEN live_seeders = 0 THEN '0'
           WHEN live_seeders = 1 THEN '1'
           WHEN live_seeders = 2 THEN '2'
           WHEN live_seeders BETWEEN 3 AND 5 THEN '3-5'
           WHEN live_seeders BETWEEN 6 AND 10 THEN '6-10'
           ELSE '11+'
         END AS bucket,
         COUNT(*) AS count,
         SUM(data_size) AS bytes,
         SUM(num_files) AS files
       FROM torrents
       WHERE ${embClause} AND live_scraped_at IS NOT NULL
       GROUP BY bucket`
    ).all(),
    env.DB.prepare(
      `SELECT btih, display_name, group_name, data_size, num_files, live_seeders, live_leechers
       FROM torrents
       WHERE ${embClause} AND num_files <= 1 AND data_size >= 268435456000 AND live_scraped_at IS NOT NULL AND live_seeders <= 5
       ORDER BY live_seeders ASC, data_size DESC
       LIMIT 10`
    ).all(),
    env.DB.prepare(
      `SELECT
         COUNT(*) AS scanned_count,
         SUM(data_size) AS scanned_bytes,
         SUM(peers_sampled) AS total_peers_sampled,
         SUM(CASE WHEN live_seeders = 0 THEN 1 ELSE 0 END) AS dead_scanned,
         SUM(CASE WHEN live_seeders = 0 THEN data_size ELSE 0 END) AS dead_scanned_bytes,
         SUM(CASE WHEN live_seeders = 0 AND (peers_sampled >= 3 OR pieces_ge1_pct = 100) THEN 1 ELSE 0 END) AS dead_confident,
         SUM(CASE WHEN live_seeders = 0 AND pieces_ge1_pct = 100 THEN 1 ELSE 0 END) AS dead_complete_count,
         SUM(CASE WHEN live_seeders = 0 AND pieces_ge1_pct BETWEEN 1 AND 99 THEN 1 ELSE 0 END) AS dead_partial_count,
         SUM(CASE WHEN live_seeders = 0 AND peers_sampled >= 3 AND pieces_ge1_pct = 0 THEN 1 ELSE 0 END) AS dead_zero_count,
         SUM(CASE WHEN live_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN books_ge1 ELSE 0 END) AS dead_books_ok,
         SUM(CASE WHEN live_seeders = 0 AND num_files > 1 AND books_broken IS NOT NULL AND peers_sampled >= 3 THEN books_broken ELSE 0 END) AS dead_books_broken,
         SUM(CASE WHEN live_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN books_ge1 + COALESCE(books_broken, 0) ELSE 0 END) AS dead_books_inspected,
         SUM(CASE WHEN live_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN 1 ELSE 0 END) AS dead_books_mapped,
         SUM(CASE WHEN live_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL AND peers_sampled >= 3 THEN 1 ELSE 0 END) AS dead_books_mapped_conf,
         ROUND(
           SUM(CASE WHEN live_seeders = 0 THEN CAST(data_size AS REAL) * COALESCE(pieces_ge1_pct, 0) ELSE 0 END)
           / NULLIF(SUM(CASE WHEN live_seeders = 0 THEN data_size ELSE 0 END), 0),
           1
         ) AS dead_weighted_ge1_pct,
         SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END) AS fragile_scanned,
         SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 AND peers_sampled >= 3 THEN 1 ELSE 0 END) AS fragile_ge3_count,
         ROUND(
           SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 AND peers_sampled >= 3 THEN CAST(data_size AS REAL) * COALESCE(pieces_ge3_pct, 0) ELSE 0 END)
           / NULLIF(SUM(CASE WHEN live_seeders BETWEEN 1 AND 2 AND peers_sampled >= 3 THEN data_size ELSE 0 END), 0),
           1
         ) AS fragile_ge3_pct,
         SUM(CASE WHEN books_ge1 IS NOT NULL THEN 1 ELSE 0 END) AS books_mapped_torrents,
         MAX(micro_checked_at) AS last_micro_at
       FROM torrents
       WHERE ${embClause} AND micro_checked_at IS NOT NULL AND peers_sampled > 0`
    ).first(),
    env.DB.prepare(`SELECT * FROM daily_health ORDER BY day ASC LIMIT 365`).all().catch(() => ({ results: [] })),
    env.DB.prepare(`SELECT * FROM hourly_health ORDER BY ts DESC LIMIT 96`).all().catch(() => ({ results: [] })),
    env.DB.prepare(`SELECT key, value FROM meta WHERE key IN ('last_cron_at', 'last_cron_status', 'last_cron_error')`).all<{ key: string; value: string }>(),
  ]);

  const meta: Record<string, string> = {};
  for (const m of metaRes.results ?? []) meta[m.key] = m.value;
  return {
    ...row,
    buckets: bucketsRes.results ?? [],
    monoliths: monolithsRes.results ?? [],
    micro: microRow ?? {},
    daily_health: projectHistory(dailyRes.results ?? [], excludeEmbargo),
    recent_history: projectHistory([...(hourlyRes.results ?? [])].reverse(), excludeEmbargo),
    meta,
  };
}

async function computeGroupsData(env: Env, excludeEmbargo: boolean) {
  const embClause = excludeEmbargo ? "embargo = 0" : "1=1";
  const { results } = await env.DB.prepare(
    `SELECT
       group_name,
       top_level_group,
       COUNT(*) AS count,
       SUM(num_files) AS total_files,
       SUM(data_size) AS total_bytes,
       SUM(CASE WHEN live_scraped_at IS NOT NULL THEN 1 ELSE 0 END) AS scraped_count,
       ROUND(AVG(CASE WHEN live_scraped_at IS NOT NULL THEN live_seeders END), 2) AS live_avg_seeders,
       SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders = 0 THEN 1 ELSE 0 END) AS live_zero,
       SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders = 0 THEN num_files ELSE 0 END) AS live_zero_files,
       SUM(CASE WHEN live_scraped_at IS NOT NULL AND live_seeders = 0 THEN data_size ELSE 0 END) AS live_zero_bytes,
       SUM(CASE WHEN last_completed_increase_at IS NOT NULL THEN 1 ELSE 0 END) AS completed_up
     FROM torrents
     WHERE ${embClause}
     GROUP BY group_name, top_level_group
     ORDER BY total_bytes DESC`
  ).all();
  return { groups: results ?? [] };
}

async function refreshPrecomputedCaches(env: Env) {
  const [ovAll, grpAll] = await Promise.all([
    computeOverviewData(env, false),
    computeGroupsData(env, false),
  ]);
  await env.DB.prepare(
    `INSERT INTO meta (key, value) VALUES ('cache_overview_all', ?), ('cache_groups_all', ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`
  )
    .bind(JSON.stringify(ovAll), JSON.stringify(grpAll))
    .run();
}

async function recordMeta(env: Env, now: string, status: string, err: string) {
  await env.DB.prepare(
    `INSERT INTO meta (key, value) VALUES ('last_cron_at', ?), ('last_cron_status', ?), ('last_cron_error', ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`
  )
    .bind(now, status, err)
    .run();
}

async function handleOverview(env: Env, excludeEmbargo: boolean): Promise<Response> {
  if (!excludeEmbargo) {
    const cachedRow = await env.DB.prepare(`SELECT value FROM meta WHERE key = 'cache_overview_all'`)
      .first<{ value: string }>();
    if (cachedRow?.value) {
      return new Response(cachedRow.value, {
        status: 200,
        headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "public, max-age=120", ...CORS_HEADERS },
      });
    }
  }
  return json(await computeOverviewData(env, excludeEmbargo), 200, 120);
}

async function handleGroups(env: Env, excludeEmbargo: boolean): Promise<Response> {
  if (!excludeEmbargo) {
    const cachedRow = await env.DB.prepare(`SELECT value FROM meta WHERE key = 'cache_groups_all'`)
      .first<{ value: string }>();
    if (cachedRow?.value) {
      return new Response(cachedRow.value, {
        status: 200,
        headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "public, max-age=120", ...CORS_HEADERS },
      });
    }
  }
  return json(await computeGroupsData(env, excludeEmbargo), 200, 120);
}

async function handleTorrents(env: Env, url: URL): Promise<Response> {
  const q = (url.searchParams.get("q") || "").trim().slice(0, 128);
  const group = (url.searchParams.get("group") || "").trim();
  const flt = (url.searchParams.get("filter") || "all").trim();
  const sort = (url.searchParams.get("sort") || "size_desc").trim();
  const page = Math.max(1, parseInt(url.searchParams.get("page") || "1", 10) || 1);
  const limit = Math.min(100, Math.max(10, parseInt(url.searchParams.get("limit") || "50", 10) || 50));
  const offset = (page - 1) * limit;

  const excludeEmbargo = url.searchParams.get("exclude_embargo") === "1";
  const clauses: string[] = excludeEmbargo ? ["embargo = 0"] : ["1=1"];
  const params: unknown[] = [];

  if (q) {
    const needle = q.toLowerCase();
    clauses.push("(instr(lower(display_name), ?) > 0 OR instr(lower(btih), ?) > 0 OR instr(lower(group_name), ?) > 0)");
    params.push(needle, needle, needle);
  }
  if (group) {
    clauses.push("group_name = ?");
    params.push(group);
  }
  if (flt === "zero_live") {
    clauses.push("live_scraped_at IS NOT NULL AND live_seeders = 0");
  } else if (flt === "low_live") {
    clauses.push("live_scraped_at IS NOT NULL AND live_seeders BETWEEN 1 AND 2");
  } else if (flt === "completed_up") {
    clauses.push("last_completed_increase_at IS NOT NULL");
  } else if (flt === "micro_scanned") {
    clauses.push("micro_checked_at IS NOT NULL AND peers_sampled > 0");
  } else if (flt === "dead_surviving") {
    clauses.push("live_seeders = 0 AND micro_checked_at IS NOT NULL AND pieces_ge1_pct > 0");
  } else if (flt === "missing_pieces") {
    clauses.push("live_seeders = 0 AND micro_checked_at IS NOT NULL AND peers_sampled >= 3 AND pieces_ge1_pct < 100");
  } else if (flt === "scraped") {
    clauses.push("live_scraped_at IS NOT NULL");
  }

  const orderMap: Record<string, string> = {
    size_desc: "data_size DESC",
    live_seed_asc: "COALESCE(live_seeders, 999999) ASC, data_size DESC",
    live_seed_desc: "COALESCE(live_seeders, -1) DESC, data_size DESC",
    last_complete_asc: "COALESCE(last_seen_complete_at, '') ASC, data_size DESC",
  };
  const orderBy = orderMap[sort] || "data_size DESC";
  const whereSql = clauses.join(" AND ");

  const isUnfilteredAll = !q && !group && flt === "all" && !excludeEmbargo;
  let totalCount: number | null = null;
  if (isUnfilteredAll) {
    const cachedCount = await env.DB.prepare(
      `SELECT CAST(json_extract(value, '$.total_active') AS INTEGER) AS c FROM meta WHERE key = 'cache_overview_all'`
    ).first<{ c: number | null }>();
    if (cachedCount?.c != null) totalCount = cachedCount.c;
  }
  if (totalCount === null) {
    const countRow = await env.DB.prepare(`SELECT COUNT(*) AS c FROM torrents WHERE ${whereSql}`)
      .bind(...params)
      .first<{ c: number }>();
    totalCount = countRow?.c ?? 0;
  }

  const { results } = await env.DB.prepare(
    `SELECT btih, display_name, group_name, data_size, num_files, embargo,
            live_seeders, live_leechers, live_completed, live_scraped_at,
            last_seen_complete_at, last_completed_increase_at, min_seeders, max_seeders,
            dht_peers, dht_seeders_est, bitfield_max_pct, bitfield_union_pct,
            pieces_ge3_pct, pieces_ge1_pct, min_piece_copies, peers_sampled, micro_checked_at,
            books_ge3, books_ge1, books_broken,
            dht_checked_at
     FROM torrents
     WHERE ${whereSql}
     ORDER BY ${orderBy}
     LIMIT ? OFFSET ?`
  )
    .bind(...params, limit, offset)
    .all();

  return json({ total: totalCount, page, limit, items: results ?? [] }, 200, 180);
}

async function handleHistory(env: Env, url: URL): Promise<Response> {
  const range = (url.searchParams.get("range") || "24h").toLowerCase();
  const format = (url.searchParams.get("format") || "json").toLowerCase();
  const excludeEmbargo = url.searchParams.get("exclude_embargo") === "1";

  const sendPayload = (payload: unknown, filename: string) => {
    const body = JSON.stringify(payload);
    if (format === "gz" || format === "json.gz") {
      const gz = new Blob([body]).stream().pipeThrough(new CompressionStream("gzip"));
      return new Response(gz, {
        status: 200,
        headers: {
          "Content-Type": "application/gzip",
          "Content-Disposition": `attachment; filename="${filename}"`,
          "Cache-Control": "public, max-age=300",
          ...CORS_HEADERS,
        },
      });
    }
    return new Response(body, {
      status: 200,
      headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "public, max-age=300", ...CORS_HEADERS },
    });
  };

  const suffix = excludeEmbargo ? "-public" : "";
  if (range === "all") {
    const [daily, hourly] = await Promise.all([
      env.DB.prepare(`SELECT * FROM daily_health ORDER BY day ASC`).all().catch(() => ({ results: [] })),
      env.DB.prepare(`SELECT * FROM hourly_health ORDER BY ts ASC`).all().catch(() => ({ results: [] })),
    ]);
    return sendPayload(
      {
        range: "all",
        exclude_embargo: excludeEmbargo,
        generated_at: new Date().toISOString(),
        daily: projectHistory(daily.results ?? [], excludeEmbargo),
        snapshots_15m: projectHistory(hourly.results ?? [], excludeEmbargo),
      },
      `aa-health-history-all${suffix}.json.gz`
    );
  }

  const limit = range === "7d" ? 672 : range === "30d" ? 2880 : 96;
  const res = await env.DB.prepare(`SELECT * FROM hourly_health ORDER BY ts DESC LIMIT ?`).bind(limit).all().catch(() => ({ results: [] }));
  const points = projectHistory([...(res.results ?? [])].reverse(), excludeEmbargo);
  return sendPayload(
    { range, exclude_embargo: excludeEmbargo, generated_at: new Date().toISOString(), count: points.length, points },
    `aa-health-history-${range}${suffix}.json.gz`
  );
}

function handleRescueRemoved(): Response {
  return json(
    { error: "Endpoint removed. This service is strictly read-only swarm telemetry and does not distribute magnet links or torrent packs." },
    410,
    3600
  );
}

async function handleSingleTorrent(env: Env, btihRaw: string): Promise<Response> {
  const btih = btihRaw.trim().toLowerCase();
  if (!/^[0-9a-f]{40}$/.test(btih)) {
    return json({ error: "Invalid 40-char hex BTIH" }, 400, 0);
  }
  const row = await env.DB.prepare(
    `SELECT btih, display_name, group_name, top_level_group, data_size, num_files, embargo,
            live_seeders, live_leechers, live_completed, live_scraped_at,
            last_seen_complete_at, last_completed_increase_at, min_seeders, max_seeders,
            dht_peers, dht_seeders_est, bitfield_max_pct, bitfield_union_pct,
            pieces_ge3_pct, pieces_ge1_pct, min_piece_copies, peers_sampled, micro_checked_at,
            books_ge3, books_ge1, books_broken, dht_checked_at
     FROM torrents
     WHERE btih = ?`
  )
    .bind(btih)
    .first();
  if (!row) {
    return json({ error: "Torrent not found" }, 404, 60);
  }
  return json(row, 200, 120);
}

function handleApiIndex(baseUrl: string): Response {
  return json(
    {
      name: "Anna's Archive Swarm Health Public Telemetry API",
      base_url: baseUrl,
      cors: "Access-Control-Allow-Origin: *",
      notes: "Strictly read-only network telemetry API (edge-cached 2–3 min). Does not host, store, or distribute files, .torrent payloads, or magnet links. Includes all 25,386 active torrents (including embargoed) by default; pass ?exclude_embargo=1 to hide embargoed torrents.",
      endpoints: [
        {
          method: "GET",
          path: "/api/overview",
          cache_sec: 120,
          params: ["exclude_embargo=1 (optional)"],
          description: "Archive-wide survival totals, seeder buckets, monoliths, dead-swarm micro-health summary, and daily history.",
        },
        {
          method: "GET",
          path: "/api/groups",
          cache_sec: 120,
          params: ["exclude_embargo=1 (optional)"],
          description: "Per-collection stats (torrent count, bytes, live avg seeders, 0-seeder size & file counts).",
        },
        {
          method: "GET",
          path: "/api/torrents",
          cache_sec: 180,
          params: [
            "q (search name/btih/group)",
            "group (collection name)",
            "filter (all | zero_live | low_live | completed_up | dead_surviving | missing_pieces | micro_scanned)",
            "sort (size_desc | live_seed_asc | live_seed_desc | last_complete_asc)",
            "page (default 1)",
            "limit (10–100, default 50)",
            "exclude_embargo=1 (optional)",
          ],
          description: "Paginated torrent list with live tracker stats and piece/book micro-health.",
        },
        {
          method: "GET",
          path: "/api/torrent/{btih}",
          cache_sec: 120,
          params: ["btih (40-char lowercase hex infohash)"],
          description: "Live tracker, DHT, and book-level availability telemetry for a single infohash.",
        },
        {
          method: "GET",
          path: "/api/history",
          cache_sec: 300,
          params: [
            "range (24h | 7d | 30d | all, default 24h)",
            "format (json | json.gz, default json)",
            "exclude_embargo=1 (optional)",
          ],
          description: "15-minute macro & micro-health snapshots (and daily archive history when range=all). Supports downloadable .json.gz.",
        },
      ],
    },
    200,
    3600
  );
}

async function handleIngestDht(request: Request, env: Env): Promise<Response> {
  if (!env.INGEST_TOKEN) {
    return json({ ok: false, error: "INGEST_TOKEN not configured" }, 503, 0);
  }
  const auth = request.headers.get("Authorization") || "";
  if (auth !== `Bearer ${env.INGEST_TOKEN}`) {
    return json({ ok: false, error: "Unauthorized" }, 401, 0);
  }
  let body: {
    items?: Array<{
      btih: string;
      dht_peers?: number | null;
      dht_seeders_est?: number | null;
      bitfield_max_pct?: number | null;
      bitfield_union_pct?: number | null;
      pieces_ge3_pct?: number | null;
      pieces_ge1_pct?: number | null;
      min_piece_copies?: number | null;
      peers_sampled?: number | null;
      books_ge3?: number | null;
      books_ge1?: number | null;
      books_broken?: number | null;
    }>;
  };
  try {
    body = await request.json();
  } catch {
    return json({ ok: false, error: "Invalid JSON" }, 400, 0);
  }
  const items = Array.isArray(body.items) ? body.items.slice(0, 500) : [];
  if (items.length === 0) {
    return json({ ok: true, updated: 0 }, 200, 0);
  }
  const nowDate = new Date();
  const now = nowDate.toISOString();
  const staleCutoff = new Date(nowDate.getTime() - 12 * 3600 * 1000).toISOString();
  const stmts: D1PreparedStatement[] = [];
  for (const it of items) {
    const btih = String(it.btih || "").trim().toLowerCase();
    const peers = it.dht_peers == null ? null : Math.max(0, Math.floor(Number(it.dht_peers) || 0));
    const seedEst = it.dht_seeders_est == null ? null : Math.max(0, Math.floor(Number(it.dht_seeders_est) || 0));
    const bfMax = it.bitfield_max_pct == null ? null : Math.min(100, Math.max(0, Math.floor(Number(it.bitfield_max_pct) || 0)));
    const bfUnion = it.bitfield_union_pct == null ? null : Math.min(100, Math.max(0, Math.floor(Number(it.bitfield_union_pct) || 0)));
    const ge3 = it.pieces_ge3_pct == null ? null : Math.min(100, Math.max(0, Math.floor(Number(it.pieces_ge3_pct) || 0)));
    const ge1 = it.pieces_ge1_pct == null ? null : Math.min(100, Math.max(0, Math.floor(Number(it.pieces_ge1_pct) || 0)));
    const minC = it.min_piece_copies == null ? null : Math.max(0, Math.floor(Number(it.min_piece_copies) || 0));
    const sampled = it.peers_sampled == null ? null : Math.max(0, Math.floor(Number(it.peers_sampled) || 0));
    const bGe3 = it.books_ge3 == null ? null : Math.max(0, Math.floor(Number(it.books_ge3) || 0));
    const bGe1 = it.books_ge1 == null ? null : Math.max(0, Math.floor(Number(it.books_ge1) || 0));
    const bBroken = it.books_broken == null ? null : Math.max(0, Math.floor(Number(it.books_broken) || 0));
    if (btih.length !== 40) continue;
    const isComplete = bfMax === 100 || (minC !== null && minC >= 1 && ge1 === 100) ? 1 : 0;
    const hasMicro = sampled !== null && sampled > 0 ? 1 : 0;
    const canReplaceMicro = `(? = 1 AND (peers_sampled IS NULL OR ? >= peers_sampled OR COALESCE(micro_checked_at, '') < ? OR ? = 1))`;
    stmts.push(
      env.DB.prepare(
        `UPDATE torrents
         SET dht_peers = COALESCE(?, dht_peers),
             dht_seeders_est = COALESCE(?, dht_seeders_est),
             bitfield_max_pct = CASE WHEN ${canReplaceMicro} THEN COALESCE(?, bitfield_max_pct) ELSE bitfield_max_pct END,
             bitfield_union_pct = CASE WHEN ${canReplaceMicro} THEN COALESCE(?, bitfield_union_pct) ELSE bitfield_union_pct END,
             pieces_ge3_pct = CASE WHEN ${canReplaceMicro} THEN COALESCE(?, pieces_ge3_pct) ELSE pieces_ge3_pct END,
             pieces_ge1_pct = CASE WHEN ${canReplaceMicro} THEN COALESCE(?, pieces_ge1_pct) ELSE pieces_ge1_pct END,
             min_piece_copies = CASE WHEN ${canReplaceMicro} THEN COALESCE(?, min_piece_copies) ELSE min_piece_copies END,
             peers_sampled = CASE WHEN ${canReplaceMicro} THEN ? ELSE peers_sampled END,
             books_ge3 = CASE WHEN ${canReplaceMicro} THEN ? ELSE books_ge3 END,
             books_ge1 = CASE WHEN ${canReplaceMicro} THEN ? ELSE books_ge1 END,
             books_broken = CASE WHEN ${canReplaceMicro} THEN ? ELSE books_broken END,
             micro_checked_at = CASE WHEN ${canReplaceMicro} THEN ? ELSE micro_checked_at END,
             dht_checked_at = CASE WHEN ? IS NOT NULL THEN ? ELSE dht_checked_at END,
             last_seen_complete_at = CASE WHEN ? = 1 THEN ? ELSE last_seen_complete_at END
         WHERE btih = ?`
      ).bind(
        peers, seedEst,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, bfMax,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, bfUnion,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, ge3,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, ge1,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, minC,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, sampled,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, bGe3,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, bGe1,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, bBroken,
        hasMicro, sampled ?? 0, staleCutoff, isComplete, now,
        peers, now,
        isComplete, now,
        btih
      )
    );
  }
  try {
    if (stmts.length > 0) await env.DB.batch(stmts);
    return json({ ok: true, updated: stmts.length, checked_at: now }, 200, 0);
  } catch (e) {
    return json({ ok: false, error: e instanceof Error ? e.message : String(e) }, 500, 0);
  }
}

async function handleScannerQueue(request: Request, env: Env): Promise<Response> {
  if (!env.INGEST_TOKEN) {
    return json({ ok: false, error: "INGEST_TOKEN not configured" }, 503, 0);
  }
  const auth = request.headers.get("Authorization") || "";
  if (auth !== `Bearer ${env.INGEST_TOKEN}`) {
    return json({ ok: false, error: "Unauthorized" }, 401, 0);
  }
  const [lowRes, auditRes] = await env.DB.batch([
    env.DB.prepare(
      `SELECT btih, embargo, COALESCE(live_seeders, 0) AS s
       FROM torrents
       WHERE live_scraped_at IS NOT NULL AND COALESCE(live_seeders, 0) <= 2
       ORDER BY embargo ASC, COALESCE(live_seeders, 0) ASC, data_size DESC`
    ),
    env.DB.prepare(
      `SELECT btih
       FROM torrents
       WHERE live_scraped_at IS NOT NULL AND COALESCE(live_seeders, 0) >= 3
       ORDER BY COALESCE(micro_checked_at, '') ASC, data_size DESC
       LIMIT 2500`
    ),
  ]);
  const results = (lowRes.results ?? []) as { btih: string; embargo: number; s: number }[];
  const audit_healthy = ((auditRes.results ?? []) as { btih: string }[]).map((r) => r.btih.toLowerCase());

  const dead_pub: string[] = [];
  const frag_pub: string[] = [];
  const dead_emb: string[] = [];
  const frag_emb: string[] = [];
  for (const r of results) {
    const h = r.btih.toLowerCase();
    if (r.embargo === 0) {
      if (r.s === 0) dead_pub.push(h);
      else frag_pub.push(h);
    } else {
      if (r.s === 0) dead_emb.push(h);
      else frag_emb.push(h);
    }
  }
  return json(
    { ok: true, generated_at: new Date().toISOString(), dead_pub, frag_pub, dead_emb, frag_emb, audit_healthy },
    200,
    0
  );
}

async function cached(
  request: Request,
  ctx: ExecutionContext,
  ttlSec: number,
  compute: () => Promise<Response>
): Promise<Response> {
  const cache = caches.default;
  const cacheKey = new Request(request.url, { method: "GET" });
  const hit = await cache.match(cacheKey);
  if (hit) return hit;
  const resp = await compute();
  if (resp.status === 200) {
    const toCache = new Response(resp.body, resp);
    toCache.headers.set("Cache-Control", `public, max-age=${ttlSec}`);
    ctx.waitUntil(cache.put(cacheKey, toCache.clone()));
    return toCache;
  }
  return resp;
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const p = url.pathname;
    // Optional: 301-redirect a configured legacy domain to canonical host (keep /api/* working on both)
    if (env.LEGACY_HOST && env.CANONICAL_HOST && url.hostname === env.LEGACY_HOST && !p.startsWith("/api")) {
      const target = new URL(url.toString());
      target.hostname = env.CANONICAL_HOST;
      return Response.redirect(target.toString(), 301);
    }
    // Fast-404 common bot/scanner probes without touching D1 or Assets
    if (p.startsWith("/.env") || p.endsWith(".php") || p.endsWith(".sql") || p.endsWith(".zip") || p.startsWith("/wp-")) {
      return new Response("Not Found", { status: 404, headers: { "Cache-Control": "public, max-age=86400" } });
    }
    if (request.method === "OPTIONS" && p.startsWith("/api")) {
      return new Response(null, { status: 204, headers: { ...CORS_HEADERS, "Access-Control-Max-Age": "86400" } });
    }
    const excludeEmbargo = url.searchParams.get("exclude_embargo") === "1";
    if (p === "/api" || p === "/api/" || p === "/api/docs") {
      const baseUrl = env.CANONICAL_HOST ? `https://${env.CANONICAL_HOST}` : url.origin;
      return cached(request, ctx, 3600, async () => handleApiIndex(baseUrl));
    }
    if (p === "/api/overview") {
      return cached(request, ctx, 120, () => handleOverview(env, excludeEmbargo));
    }
    if (p === "/api/groups") {
      return cached(request, ctx, 120, () => handleGroups(env, excludeEmbargo));
    }
    if (p === "/api/torrents") {
      return cached(request, ctx, 180, () => handleTorrents(env, url));
    }
    if (p.startsWith("/api/torrent/")) {
      const btih = p.slice("/api/torrent/".length);
      return cached(request, ctx, 120, () => handleSingleTorrent(env, btih));
    }
    if (p === "/api/history") {
      return cached(request, ctx, 300, () => handleHistory(env, url));
    }
    if (p === "/api/rescue") return handleRescueRemoved();
    if (p === "/api/scanner-queue" && request.method === "GET") {
      return handleScannerQueue(request, env);
    }
    if (p === "/api/ingest-dht" && request.method === "POST") {
      return handleIngestDht(request, env);
    }
    return env.ASSETS.fetch(request);
  },

  async scheduled(_controller: ScheduledController, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(
      runPoliteScrapeBatch(env).then((res) => {
        console.log(JSON.stringify({ event: "cron_scrape", ...res }));
      })
    );
  },
};
