#!/usr/bin/env python3
"""
Generate Cloudflare D1 seed SQL from your own Anna's Archive-compatible torrents.json catalog.
- Filters out obsolete entries by default.
- Strips magnet links (stores only BTIH infohash + metadata + baseline seeder counts).
- Also seeds the baseline day row in daily_health (full + non-embargoed totals).

Usage:
    python3 scripts/import_catalog.py path/to/torrents.json --out seed.sql
    wrangler d1 execute aa-torrent-health --remote --file=seed.sql
"""

import argparse
import gzip
import json
from pathlib import Path


def sql_str(s: str) -> str:
    return "'" + (s or "").replace("'", "''") + "'"


def main() -> None:
    ap = argparse.ArgumentParser(description="Convert a torrents.json catalog into D1 seed SQL.")
    ap.add_argument("catalog", type=Path, help="Path to torrents.json (array of torrent metadata objects)")
    ap.add_argument("--out", type=Path, default=Path("seed.sql"), help="Output SQL path (gitignored)")
    ap.add_argument("--include-obsolete", action="store_true", help="Include entries marked obsolete=true")
    args = ap.parse_args()

    if args.catalog.suffix == ".gz":
        with gzip.open(args.catalog, "rt", encoding="utf-8") as gz:
            raw = json.load(gz)
    else:
        raw = json.loads(args.catalog.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise SystemExit("Expected a JSON array of torrent objects.")

    rows = []
    seen = set()
    for item in raw:
        if not args.include_obsolete and item.get("obsolete"):
            continue
        btih = str(item.get("btih") or "").strip().lower()
        if len(btih) != 40 or btih in seen:
            continue
        seen.add(btih)
        rows.append(item)

    with args.out.open("w", encoding="utf-8") as f:
        for r in rows:
            btih = str(r["btih"]).strip().lower()
            name = str(r.get("display_name") or btih)
            top = str(r.get("top_level_group_name") or r.get("top_level_group") or "unknown")
            grp = str(r.get("group_name") or "unknown")
            size = int(r.get("data_size") or 0)
            nfiles = int(r.get("num_files") or 0)
            aa_seed = 1 if r.get("aa_currently_seeding") else 0
            emb = 1 if r.get("embargo") else 0
            bs = int(r.get("seeders") or 0)
            bl = int(r.get("leechers") or 0)
            bc = int(r.get("completed") or 0)
            bat = str(r.get("stats_scraped_at") or "")
            f.write(
                "INSERT OR REPLACE INTO torrents "
                "(btih, display_name, top_level_group, group_name, data_size, num_files, aa_seeding, embargo, "
                "baseline_seeders, baseline_leechers, baseline_completed, baseline_scraped_at) VALUES ("
                f"{sql_str(btih)}, {sql_str(name)}, {sql_str(top)}, {sql_str(grp)}, "
                f"{size}, {nfiles}, {aa_seed}, {emb}, {bs}, {bl}, {bc}, {sql_str(bat)});\n"
            )

        # Seed initial baseline daily_health snapshot if baseline_scraped_at is present
        baseline_day = next((str(r.get("stats_scraped_at") or "")[:10] for r in rows if r.get("stats_scraped_at")), None)
        if baseline_day and len(baseline_day) == 10:
            f.write(
                f"""
INSERT OR REPLACE INTO daily_health (
  day, healthy_count, healthy_bytes, fragile_count, fragile_bytes,
  dead_count, dead_bytes, newly_dead_count, total_seeders, total_leechers, updated_at,
  pub_healthy_count, pub_healthy_bytes, pub_fragile_count, pub_fragile_bytes,
  pub_dead_count, pub_dead_bytes, pub_total_seeders, pub_total_leechers
)
SELECT
  '{baseline_day}',
  SUM(CASE WHEN baseline_seeders >= 3 THEN 1 ELSE 0 END),
  SUM(CASE WHEN baseline_seeders >= 3 THEN data_size ELSE 0 END),
  SUM(CASE WHEN baseline_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
  SUM(CASE WHEN baseline_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
  SUM(CASE WHEN baseline_seeders = 0 THEN 1 ELSE 0 END),
  SUM(CASE WHEN baseline_seeders = 0 THEN data_size ELSE 0 END),
  0,
  SUM(COALESCE(baseline_seeders, 0)),
  SUM(COALESCE(baseline_leechers, 0)),
  MAX(baseline_scraped_at),
  SUM(CASE WHEN embargo = 0 AND baseline_seeders >= 3 THEN 1 ELSE 0 END),
  SUM(CASE WHEN embargo = 0 AND baseline_seeders >= 3 THEN data_size ELSE 0 END),
  SUM(CASE WHEN embargo = 0 AND baseline_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
  SUM(CASE WHEN embargo = 0 AND baseline_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
  SUM(CASE WHEN embargo = 0 AND baseline_seeders = 0 THEN 1 ELSE 0 END),
  SUM(CASE WHEN embargo = 0 AND baseline_seeders = 0 THEN data_size ELSE 0 END),
  SUM(CASE WHEN embargo = 0 THEN COALESCE(baseline_seeders, 0) ELSE 0 END),
  SUM(CASE WHEN embargo = 0 THEN COALESCE(baseline_leechers, 0) ELSE 0 END)
FROM torrents;
"""
            )

    print(f"Wrote {len(rows):,} active infohash rows to {args.out} (magnet links excluded).")


if __name__ == "__main__":
    main()
