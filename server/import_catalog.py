#!/usr/bin/env python3
"""
Load a torrents.json catalog (JSON array, optionally .gz) into the server's SQLite database.
Keeps infohashes and basic metadata only: no magnet links, no tracker counts.
Safe to re-run: metadata is updated, collected measurements are kept.

Usage: python3 server/import_catalog.py path/to/torrents.json [--db server/health.db]
"""

import argparse
import gzip
import json
import re
import sqlite3
from pathlib import Path

HERE = Path(__file__).resolve().parent
BTIH_RE = re.compile(r"^[0-9a-f]{40}$")


def main() -> None:
    ap = argparse.ArgumentParser(description="Load a torrents.json catalog into SQLite.")
    ap.add_argument("catalog", type=Path)
    ap.add_argument("--db", type=Path, default=HERE / "health.db")
    ap.add_argument("--include-obsolete", action="store_true", help="Include entries marked obsolete")
    args = ap.parse_args()

    opener = gzip.open if args.catalog.suffix == ".gz" else open
    with opener(args.catalog, "rt", encoding="utf-8") as f:
        raw = json.load(f)
    if not isinstance(raw, list):
        raise SystemExit("Expected a JSON array of torrent objects.")

    rows = {}
    for r in raw:
        btih = str(r.get("btih") or "").strip().lower()
        if not BTIH_RE.match(btih) or (r.get("obsolete") and not args.include_obsolete):
            continue
        rows[btih] = (
            btih,
            str(r.get("display_name") or btih),
            str(r.get("top_level_group_name") or r.get("top_level_group") or "unknown"),
            str(r.get("group_name") or "unknown"),
            int(r.get("data_size") or 0),
            int(r.get("num_files") or 0),
            1 if r.get("embargo") else 0,
        )

    conn = sqlite3.connect(args.db)
    conn.executescript((HERE / "schema.sql").read_text(encoding="utf-8"))
    with conn:
        conn.executemany(
            """INSERT INTO torrents (btih, display_name, top_level_group, group_name, data_size, num_files, embargo)
               VALUES (?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(btih) DO UPDATE SET
                 display_name = excluded.display_name, top_level_group = excluded.top_level_group,
                 group_name = excluded.group_name, data_size = excluded.data_size,
                 num_files = excluded.num_files, embargo = excluded.embargo""",
            list(rows.values()),
        )
    conn.close()
    print(f"Loaded {len(rows):,} torrents into {args.db}")


if __name__ == "__main__":
    main()
