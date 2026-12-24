#!/usr/bin/env python3
"""
HTTP API, dashboard server and polite OpenTrackr scraper. Read-only telemetry.

Python standard library only, SQLite in WAL mode. Settings come from AA_* environment variables.
"""

from __future__ import annotations

import gzip
import json
import os
import re
import signal
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("AA_DB_PATH") or BASE_DIR / "health.db")
PUBLIC_DIR = Path(os.environ.get("AA_PUBLIC_DIR") or BASE_DIR.parent / "public")
SCHEMA_PATH = BASE_DIR / "schema.sql"
TOKEN_PATH = Path(os.environ.get("AA_TOKEN_PATH") or BASE_DIR.parent / ".ingest_token")

LISTEN_HOST = os.environ.get("AA_LISTEN_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("AA_LISTEN_PORT", "8080"))
CANONICAL_HOST = os.environ.get("AA_CANONICAL_HOST", "localhost")
LEGACY_HOST = os.environ.get("AA_LEGACY_HOST", "")  # Optional: 301 an old domain to the canonical one

# Optional: the edge Worker that keeps a copy for outages (https://<host>/fallback/snapshot)
SNAPSHOT_PUSH_URL = os.environ.get("AA_SNAPSHOT_URL", "")

TRACKER_SCRAPE_URL = "http://tracker.opentrackr.org:1337/scrape"
PRIORITY_SLOTS = 16
GENERAL_SLOTS = 44
MICRO_FRESH_HOURS = 48  # Older peer scans are left out of the overview totals
# Ignore peer scans older than this, e.g. after fixing a scanner bug
MICRO_VALID_FROM = os.environ.get("AA_SCANS_VALID_FROM", "")
COUNTED_SEEDERS = """counted_seeders INTEGER GENERATED ALWAYS AS
    (CASE WHEN live_seeders IS NULL THEN NULL WHEN proven_at IS NULL THEN 0 ELSE live_seeders END) VIRTUAL"""
SWEEP_DONE_SHARE = 0.98
EMPTY_MIN_READS = 4  # A 0-seeder torrent read this often since yesterday, always empty, needs fewer visits
EMPTY_TURNS = 4      # Those take turns: one in this many per scanner cycle, longest unvisited first  # Torrents change tier mid-sweep, so 100% may never line up
MICRO_HISTORY_FIELDS = ("scanned_count", "dead_scanned", "dead_books_ok", "dead_complete_count")

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
}

BTIH_RE = re.compile(r"^[0-9a-f]{40}$")
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8", 300),
    "/index.html": ("index.html", "text/html; charset=utf-8", 300),
    "/llms.txt": ("llms.txt", "text/plain; charset=utf-8", 3600),
    "/robots.txt": ("robots.txt", "text/plain; charset=utf-8", 3600),
    "/sitemap.xml": ("sitemap.xml", "application/xml; charset=utf-8", 3600),
    "/fonts/geist.woff2": ("fonts/geist.woff2", "font/woff2", 2592000),
    "/fonts/OFL.txt": ("fonts/OFL.txt", "text/plain; charset=utf-8", 2592000),
}

DB_WRITE_LOCK = threading.Lock()
_STOP_EVENT = threading.Event()
_INGEST_TOKEN = ""


def load_ingest_token() -> str:
    env_tok = os.environ.get("INGEST_TOKEN", "").strip()
    if env_tok:
        return env_tok
    if TOKEN_PATH.exists():
        return TOKEN_PATH.read_text(encoding="utf-8").strip()
    return ""


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=30000;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def iso_hours_ago(hours: float) -> str:
    dt = datetime.now(timezone.utc) - timedelta(hours=hours)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def micro_cutoff(hours: float) -> str:
    return max(iso_hours_ago(hours), MICRO_VALID_FROM)


# --- Dated scan records: best reading per torrent per day, one summary per finished 0-seeder sweep ---

def add_evidence_columns(conn: sqlite3.Connection) -> None:
    """A listed seeder counts once there is evidence: a finished download on the tracker, or a full copy in a scan.
    proven_at keeps the first evidence, because the tracker's own count goes back to 0 when a torrent drops off it."""
    if any(r["name"] == "counted_seeders" for r in conn.execute("PRAGMA table_xinfo(torrents)")):
        return
    now = utc_now_iso()
    conn.execute("ALTER TABLE torrents ADD COLUMN proven_at TEXT")
    conn.execute(f"ALTER TABLE torrents ADD COLUMN {COUNTED_SEEDERS}")
    conn.execute(
        """UPDATE torrents SET proven_at = ?
           WHERE live_completed > 0 OR last_completed_increase_at IS NOT NULL
              OR (micro_checked_at >= ? AND peers_sampled > 0 AND pieces_ge1_pct = 100)
              OR btih IN (SELECT btih FROM scan_day WHERE day > ? AND ge1 = 100)""",
        (now, MICRO_VALID_FROM, MICRO_VALID_FROM[:10]),
    )
    conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('counting_since', ?)", (now,))
    conn.commit()


def counting_since(conn: sqlite3.Connection) -> Optional[str]:
    """When unproven seeders stopped counting. Earlier history counted every listed seeder."""
    row = conn.execute("SELECT value FROM meta WHERE key = 'counting_since'").fetchone()
    return row["value"] if row else None


def ensure_scan_tables(conn: sqlite3.Connection) -> None:
    with DB_WRITE_LOCK:
        conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
        add_evidence_columns(conn)
        started = conn.execute("SELECT value FROM meta WHERE key = 'sweep_started_at'").fetchone()
        if started and started["value"] >= MICRO_VALID_FROM:
            return
        if started:
            # The cutoff moved forward: restart the sweep. Earlier "nothing found" readings become unknown.
            conn.execute("DELETE FROM sweep_now")
            conn.execute(
                """UPDATE scan_day SET reads = 0, sampled = NULL, max_pct = NULL, ge1 = NULL, ge3 = NULL,
                          min_copies = NULL, files_ok = NULL, files_missing = NULL
                   WHERE day <= ? AND ge1 = 0""",
                (MICRO_VALID_FROM[:10],),
            )
            conn.execute("UPDATE meta SET value = ? WHERE key = 'sweep_started_at'", (MICRO_VALID_FROM,))
            conn.commit()
            return
        # First run: carry over the valid scans already stored on each torrent
        v = MICRO_VALID_FROM
        conn.execute(
            """INSERT OR IGNORE INTO scan_day
               SELECT substr(micro_checked_at, 1, 10), btih, live_seeders, live_leechers, 1, 1, peers_sampled,
                      bitfield_max_pct, pieces_ge1_pct, pieces_ge3_pct, min_piece_copies, books_ge1, books_broken
               FROM torrents WHERE micro_checked_at >= ? AND peers_sampled > 0 AND pieces_ge1_pct IS NOT NULL""",
            (v,),
        )
        conn.execute(
            """INSERT OR IGNORE INTO sweep_now
               SELECT btih, CASE WHEN micro_checked_at >= ? AND peers_sampled > 0 THEN pieces_ge1_pct END
               FROM torrents WHERE dht_checked_at >= ?""",
            (v, v),
        )
        conn.execute("INSERT INTO meta (key, value) VALUES ('sweep_started_at', ?)", (v or utc_now_iso(),))
        conn.commit()


def log_scan(conn: sqlite3.Connection, day: str, btih: str, seeders: Any, leechers: Any, vals: Tuple[Any, ...]) -> None:
    """vals = (sampled, max_pct, ge1, ge3, min_copies, files_ok, files_missing)"""
    ok = bool(vals[0]) and vals[2] is not None
    if not ok:
        vals = (None,) * 7
    better = "excluded.reads = 1 AND (scan_day.ge1 IS NULL OR excluded.ge1 > scan_day.ge1 OR (excluded.ge1 = scan_day.ge1 AND excluded.sampled > scan_day.sampled))"
    cols = ("sampled", "max_pct", "ge1", "ge3", "min_copies", "files_ok", "files_missing", "seeders", "leechers")
    sets = ", ".join(f"{c} = CASE WHEN {better} THEN excluded.{c} ELSE scan_day.{c} END" for c in cols)
    conn.execute(
        f"""INSERT INTO scan_day (day, btih, seeders, leechers, tries, reads,
                                  sampled, max_pct, ge1, ge3, min_copies, files_ok, files_missing)
            VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(day, btih) DO UPDATE SET tries = tries + 1, reads = reads + excluded.reads, {sets}""",
        (day, btih, seeders, leechers, 1 if ok else 0, *vals),
    )
    conn.execute(
        """INSERT INTO sweep_now (btih, ge1) VALUES (?, ?)
           ON CONFLICT(btih) DO UPDATE SET ge1 = COALESCE(MAX(ge1, excluded.ge1), ge1, excluded.ge1)""",
        (btih, vals[2]),
    )


def resting_empty(conn: sqlite3.Connection) -> Set[str]:
    """Empty 0-seeder torrents to leave out of the next scanner cycle. A listed seeder or any piece seen ends it."""
    empty = [
        r["btih"]
        for r in conn.execute(
            """SELECT t.btih FROM torrents t JOIN scan_day s ON s.btih = t.btih AND s.day >= ?
               WHERE t.live_seeders = 0
               GROUP BY t.btih HAVING SUM(s.reads) >= ? AND COALESCE(MAX(s.ge1), 0) = 0
               ORDER BY COALESCE(t.dht_checked_at, ''), t.btih""",
            (iso_hours_ago(24)[:10], EMPTY_MIN_READS),
        )
    ]
    return set(empty[-(-len(empty) // EMPTY_TURNS):])


def sweep_stats(conn: sqlite3.Connection, exclude_embargo: bool) -> sqlite3.Row:
    emb_clause = "embargo = 0" if exclude_embargo else "1=1"
    return conn.execute(
        f"""SELECT COUNT(*) AS torrents, COUNT(s.btih) AS tried, COUNT(s.ge1) AS measured,
                   COALESCE(SUM(s.ge1 = 0), 0) AS nothing_seen,
                   ROUND(SUM(CASE WHEN s.ge1 IS NOT NULL THEN CAST(t.data_size AS REAL) * s.ge1 END)
                         / NULLIF(SUM(CASE WHEN s.ge1 IS NOT NULL THEN t.data_size END), 0), 2) AS seen_pct
            FROM torrents t LEFT JOIN sweep_now s ON s.btih = t.btih
            WHERE {emb_clause} AND t.live_scraped_at IS NOT NULL AND t.counted_seeders = 0"""
    ).fetchone()


def finish_sweep_if_done(conn: sqlite3.Connection) -> bool:
    with DB_WRITE_LOCK:
        a = sweep_stats(conn, False)
        if not a["torrents"] or a["tried"] < SWEEP_DONE_SHARE * a["torrents"]:
            return False
        p = sweep_stats(conn, True)
        now = utc_now_iso()
        keys = ("torrents", "measured", "nothing_seen", "seen_pct")
        conn.execute(
            """INSERT INTO scan_sweeps VALUES (?, (SELECT value FROM meta WHERE key = 'sweep_started_at'),
                                               ?, ?, ?, ?, ?, ?, ?, ?)""",
            (now, *[a[k] for k in keys], *[p[k] for k in keys]),
        )
        conn.execute("DELETE FROM sweep_now")
        conn.execute("UPDATE meta SET value = ? WHERE key = 'sweep_started_at'", (now,))
        conn.commit()
    return True


def load_sweeps(conn: sqlite3.Connection, exclude_embargo: bool) -> List[Dict[str, Any]]:
    pre = "pub_" if exclude_embargo else ""
    return [
        dict(r)
        for r in conn.execute(
            f"""SELECT finished_at, started_at, {pre}torrents AS torrents, {pre}measured AS measured,
                       {pre}nothing_seen AS nothing_seen, {pre}seen_pct AS seen_pct
                FROM scan_sweeps WHERE started_at >= ? ORDER BY finished_at""",
            (MICRO_VALID_FROM,),
        ).fetchall()
    ]


def compute_scan_data(conn: sqlite3.Connection, exclude_embargo: bool) -> Dict[str, Any]:
    emb_clause = "embargo = 0" if exclude_embargo else "1=1"
    cut = micro_cutoff(MICRO_FRESH_HOURS)
    d = dict(
        conn.execute(
            f"""SELECT SUM(tried) AS tried, SUM(ok) AS measured,
                       SUM(CASE WHEN ok THEN peers_sampled END) AS peers_reached,
                       SUM(CASE WHEN ok THEN live_seeders + live_leechers END) AS peers_listed,
                       SUM(ok AND counted_seeders = 0) AS dead_measured,
                       SUM(ok AND counted_seeders = 0 AND pieces_ge1_pct = 0) AS dead_nothing_seen,
                       ROUND(SUM(CASE WHEN ok AND counted_seeders = 0 THEN CAST(data_size AS REAL) * pieces_ge1_pct END)
                             / NULLIF(SUM(CASE WHEN ok AND counted_seeders = 0 THEN data_size END), 0), 2) AS dead_seen_pct,
                       SUM(ok AND live_seeders BETWEEN 1 AND 2) AS fragile_measured,
                       SUM(ok AND live_seeders BETWEEN 1 AND 2 AND bitfield_max_pct = 100) AS fragile_confirmed,
                       SUM(ok AND live_seeders >= 3) AS healthy_measured,
                       SUM(ok AND live_seeders >= 3 AND bitfield_max_pct = 100) AS healthy_confirmed
                FROM (SELECT *, COALESCE(dht_checked_at >= ?, 0) AS tried,
                             COALESCE(micro_checked_at >= ? AND peers_sampled > 0 AND pieces_ge1_pct IS NOT NULL, 0) AS ok
                      FROM torrents WHERE {emb_clause} AND live_scraped_at IS NOT NULL)""",
            (cut, cut),
        ).fetchone()
    )
    now = sweep_stats(conn, exclude_embargo)
    started = conn.execute("SELECT value FROM meta WHERE key = 'sweep_started_at'").fetchone()
    d.update(
        {
            "window_hours": MICRO_FRESH_HOURS,
            "valid_from": MICRO_VALID_FROM,
            "sweep": {"started_at": started["value"] if started else None, "tried": now["tried"], "torrents": now["torrents"]},
            "sweeps_finished": conn.execute("SELECT COUNT(*) FROM scan_sweeps WHERE started_at >= ?", (MICRO_VALID_FROM,)).fetchone()[0],
        }
    )
    return d


# --- Minimal bencode decoder for tracker /scrape responses ---

def _bdecode_next(buf: bytes, idx: int) -> Tuple[Any, int]:
    ch = buf[idx : idx + 1]
    if ch == b"i":
        end = buf.index(b"e", idx + 1)
        return int(buf[idx + 1 : end]), end + 1
    if ch == b"l":
        idx += 1
        out: List[Any] = []
        while buf[idx : idx + 1] != b"e":
            val, idx = _bdecode_next(buf, idx)
            out.append(val)
        return out, idx + 1
    if ch == b"d":
        idx += 1
        out_d: Dict[bytes, Any] = {}
        while buf[idx : idx + 1] != b"e":
            k, idx = _bdecode_next(buf, idx)
            v, idx = _bdecode_next(buf, idx)
            if isinstance(k, (bytes, bytearray)):
                out_d[bytes(k)] = v
        return out_d, idx + 1
    colon = buf.index(b":", idx)
    length = int(buf[idx:colon])
    start = colon + 1
    end = start + length
    return buf[start:end], end


def parse_scrape_bencode(buf: bytes) -> Dict[str, Dict[str, int]]:
    out: Dict[str, Dict[str, int]] = {}
    if not buf or buf[:1] != b"d":
        return out
    try:
        top, _ = _bdecode_next(buf, 0)
        if not isinstance(top, dict):
            return out
        files = top.get(b"files")
        if not isinstance(files, dict):
            return out
        for raw_hash, info in files.items():
            if not isinstance(raw_hash, (bytes, bytearray)) or len(raw_hash) != 20:
                continue
            if not isinstance(info, dict):
                continue
            btih = bytes(raw_hash).hex()
            out[btih] = {
                "seeders": max(0, int(info.get(b"complete", 0) or 0)),
                "leechers": max(0, int(info.get(b"incomplete", 0) or 0)),
                "completed": max(0, int(info.get(b"downloaded", 0) or 0)),
            }
    except Exception:
        return {}
    return out


def hex_to_percent_encoded(btih_hex: str) -> str:
    raw = bytes.fromhex(btih_hex)
    return "".join(f"%{b:02X}" for b in raw)


# --- History & aggregation helpers ---

def project_history(rows: List[sqlite3.Row], exclude_embargo: bool) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for raw in rows:
        d = dict(raw)
        if exclude_embargo:
            if d.get("pub_healthy_bytes") is None:
                continue
            entry: Dict[str, Any] = {}
            if d.get("day"):
                entry["day"] = d["day"]
            else:
                entry["ts"] = d.get("ts")
            entry.update(
                {
                    "healthy_count": d.get("pub_healthy_count"),
                    "healthy_bytes": d.get("pub_healthy_bytes"),
                    "fragile_count": d.get("pub_fragile_count"),
                    "fragile_bytes": d.get("pub_fragile_bytes"),
                    "dead_count": d.get("pub_dead_count"),
                    "dead_bytes": d.get("pub_dead_bytes"),
                    "total_seeders": d.get("pub_total_seeders"),
                    "total_leechers": d.get("pub_total_leechers"),
                }
            )
            out.append(entry)
        else:
            if d.get("ts") and d["ts"] < MICRO_VALID_FROM:
                for k in MICRO_HISTORY_FIELDS:
                    d[k] = None
            out.append(d)
    return out


def compute_overview_data(conn: sqlite3.Connection, exclude_embargo: bool) -> Dict[str, Any]:
    emb_clause = "embargo = 0" if exclude_embargo else "1=1"
    row = conn.execute(
        f"""SELECT
              COUNT(*) AS total_active,
              SUM(data_size) AS total_bytes,
              SUM(num_files) AS total_files,
              SUM(CASE WHEN live_scraped_at IS NOT NULL THEN 1 ELSE 0 END) AS scraped_count,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders >= 3 THEN 1 ELSE 0 END) AS healthy_count,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders >= 3 THEN data_size ELSE 0 END) AS healthy_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders >= 3 THEN num_files ELSE 0 END) AS healthy_files,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END) AS fragile_count,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END) AS fragile_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders BETWEEN 1 AND 2 THEN num_files ELSE 0 END) AS fragile_files,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 THEN 1 ELSE 0 END) AS dead_count,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 THEN data_size ELSE 0 END) AS dead_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 THEN num_files ELSE 0 END) AS dead_files,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 AND embargo = 1 THEN data_size ELSE 0 END) AS embargo_dead_bytes,
              SUM(CASE WHEN live_seeders > 0 AND counted_seeders = 0 THEN 1 ELSE 0 END) AS unproven_count,
              SUM(CASE WHEN live_seeders > 0 AND counted_seeders = 0 THEN data_size ELSE 0 END) AS unproven_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL THEN COALESCE(live_seeders, 0) ELSE 0 END) AS total_seeders,
              SUM(CASE WHEN live_scraped_at IS NOT NULL THEN COALESCE(live_leechers, 0) ELSE 0 END) AS total_leechers,
              SUM(CASE WHEN num_files <= 1 THEN 1 ELSE 0 END) AS monolith_count,
              SUM(CASE WHEN num_files <= 1 THEN data_size ELSE 0 END) AS monolith_bytes,
              MAX(live_scraped_at) AS last_live_scrape
            FROM torrents
            WHERE {emb_clause}"""
    ).fetchone()

    buckets = [
        dict(r)
        for r in conn.execute(
            f"""SELECT
                  CASE
                    WHEN counted_seeders = 0 THEN '0'
                    WHEN counted_seeders = 1 THEN '1'
                    WHEN counted_seeders = 2 THEN '2'
                    WHEN counted_seeders BETWEEN 3 AND 5 THEN '3-5'
                    WHEN counted_seeders BETWEEN 6 AND 10 THEN '6-10'
                    ELSE '11+'
                  END AS bucket,
                  COUNT(*) AS count,
                  SUM(data_size) AS bytes,
                  SUM(num_files) AS files
                FROM torrents
                WHERE {emb_clause} AND live_scraped_at IS NOT NULL
                GROUP BY bucket"""
        ).fetchall()
    ]

    monoliths = [
        dict(r)
        for r in conn.execute(
            f"""SELECT btih, display_name, group_name, data_size, num_files, live_seeders, live_leechers
                FROM torrents
                WHERE {emb_clause} AND num_files <= 1 AND data_size >= 268435456000
                  AND live_scraped_at IS NOT NULL AND counted_seeders <= 5
                ORDER BY counted_seeders ASC, data_size DESC
                LIMIT 10"""
        ).fetchall()
    ]

    micro_row = conn.execute(
        f"""SELECT
              COUNT(*) AS scanned_count,
              SUM(data_size) AS scanned_bytes,
              SUM(peers_sampled) AS total_peers_sampled,
              SUM(CASE WHEN counted_seeders = 0 THEN 1 ELSE 0 END) AS dead_scanned,
              SUM(CASE WHEN counted_seeders = 0 THEN data_size ELSE 0 END) AS dead_scanned_bytes,
              SUM(CASE WHEN counted_seeders = 0 AND (peers_sampled >= 3 OR pieces_ge1_pct = 100) THEN 1 ELSE 0 END) AS dead_confident,
              SUM(CASE WHEN counted_seeders = 0 AND pieces_ge1_pct = 100 THEN 1 ELSE 0 END) AS dead_complete_count,
              SUM(CASE WHEN counted_seeders = 0 AND pieces_ge1_pct BETWEEN 1 AND 99 THEN 1 ELSE 0 END) AS dead_partial_count,
              SUM(CASE WHEN counted_seeders = 0 AND peers_sampled >= 3 AND pieces_ge1_pct = 0 THEN 1 ELSE 0 END) AS dead_zero_count,
              SUM(CASE WHEN counted_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN books_ge1 ELSE 0 END) AS dead_books_ok,
              SUM(CASE WHEN counted_seeders = 0 AND num_files > 1 AND books_broken IS NOT NULL AND peers_sampled >= 3 THEN books_broken ELSE 0 END) AS dead_books_broken,
              SUM(CASE WHEN counted_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN books_ge1 + COALESCE(books_broken, 0) ELSE 0 END) AS dead_books_inspected,
              SUM(CASE WHEN counted_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN 1 ELSE 0 END) AS dead_books_mapped,
              SUM(CASE WHEN counted_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL AND peers_sampled >= 3 THEN 1 ELSE 0 END) AS dead_books_mapped_conf,
              ROUND(
                SUM(CASE WHEN counted_seeders = 0 THEN CAST(data_size AS REAL) * COALESCE(pieces_ge1_pct, 0) ELSE 0 END)
                / NULLIF(SUM(CASE WHEN counted_seeders = 0 THEN data_size ELSE 0 END), 0),
                1
              ) AS dead_weighted_ge1_pct,
              SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END) AS fragile_scanned,
              SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 AND peers_sampled >= 3 THEN 1 ELSE 0 END) AS fragile_ge3_count,
              ROUND(
                SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 AND peers_sampled >= 3 THEN CAST(data_size AS REAL) * COALESCE(pieces_ge3_pct, 0) ELSE 0 END)
                / NULLIF(SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 AND peers_sampled >= 3 THEN data_size ELSE 0 END), 0),
                1
              ) AS fragile_ge3_pct,
              SUM(CASE WHEN books_ge1 IS NOT NULL THEN 1 ELSE 0 END) AS books_mapped_torrents,
              MAX(micro_checked_at) AS last_micro_at
            FROM torrents
            WHERE {emb_clause} AND micro_checked_at >= ? AND peers_sampled > 0""",
        (micro_cutoff(MICRO_FRESH_HOURS),),
    ).fetchone()

    try:
        daily_rows = conn.execute("SELECT * FROM daily_health ORDER BY day ASC LIMIT 365").fetchall()
    except sqlite3.Error:
        daily_rows = []
    try:
        hourly_rows = conn.execute("SELECT * FROM hourly_health ORDER BY ts DESC LIMIT 96").fetchall()
    except sqlite3.Error:
        hourly_rows = []
    meta_rows = conn.execute(
        "SELECT key, value FROM meta WHERE key IN ('last_cron_at', 'last_cron_status', 'last_cron_error')"
    ).fetchall()
    meta = {r["key"]: r["value"] for r in meta_rows}

    res = dict(row) if row else {}
    res.update(
        {
            "buckets": buckets,
            "monoliths": monoliths,
            "micro": dict(micro_row) if micro_row else {},
            "scan": compute_scan_data(conn, exclude_embargo),
            "daily_health": project_history(daily_rows, exclude_embargo),
            "recent_history": project_history(list(reversed(hourly_rows)), exclude_embargo),
            "meta": meta,
        }
    )
    return res


def compute_groups_data(conn: sqlite3.Connection, exclude_embargo: bool) -> Dict[str, Any]:
    emb_clause = "embargo = 0" if exclude_embargo else "1=1"
    rows = conn.execute(
        f"""SELECT
              group_name,
              top_level_group,
              COUNT(*) AS count,
              SUM(num_files) AS total_files,
              SUM(data_size) AS total_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL THEN 1 ELSE 0 END) AS scraped_count,
              ROUND(AVG(CASE WHEN live_scraped_at IS NOT NULL THEN live_seeders END), 2) AS live_avg_seeders,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 THEN 1 ELSE 0 END) AS live_zero,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 THEN num_files ELSE 0 END) AS live_zero_files,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders = 0 THEN data_size ELSE 0 END) AS live_zero_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders >= 3 THEN 1 ELSE 0 END) AS healthy_count,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END) AS fragile_count,
              SUM(CASE WHEN counted_seeders = 0 AND micro_checked_at >= :cut AND peers_sampled > 0
                            AND pieces_ge1_pct > 0 THEN 1 ELSE 0 END) AS dead_seen_count,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders >= 3 THEN data_size ELSE 0 END) AS healthy_bytes,
              SUM(CASE WHEN live_scraped_at IS NOT NULL AND counted_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END) AS fragile_bytes,
              SUM(CASE WHEN counted_seeders = 0 AND micro_checked_at >= :cut AND peers_sampled > 0 THEN 1 ELSE 0 END) AS dead_measured,
              ROUND(SUM(CASE WHEN counted_seeders = 0 AND micro_checked_at >= :cut AND peers_sampled > 0
                             THEN CAST(data_size AS REAL) * COALESCE(pieces_ge1_pct, 0) END)
                    / NULLIF(SUM(CASE WHEN counted_seeders = 0 AND micro_checked_at >= :cut AND peers_sampled > 0
                                      THEN data_size END), 0), 2) AS dead_seen_pct,
              SUM(CASE WHEN last_completed_increase_at IS NOT NULL THEN 1 ELSE 0 END) AS completed_up
            FROM torrents
            WHERE {emb_clause}
            GROUP BY group_name, top_level_group
            ORDER BY total_bytes DESC""",
        {"cut": micro_cutoff(MICRO_FRESH_HOURS)},
    ).fetchall()
    return {"groups": [dict(r) for r in rows]}


def refresh_precomputed_caches(conn: sqlite3.Connection) -> None:
    ov_all = compute_overview_data(conn, False)
    grp_all = compute_groups_data(conn, False)
    with DB_WRITE_LOCK:
        conn.execute(
            """INSERT INTO meta (key, value) VALUES ('cache_overview_all', ?), ('cache_groups_all', ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
            (json.dumps(ov_all), json.dumps(grp_all)),
        )
        conn.commit()


def record_meta(conn: sqlite3.Connection, now: str, status: str, err: str) -> None:
    with DB_WRITE_LOCK:
        conn.execute(
            """INSERT INTO meta (key, value) VALUES ('last_cron_at', ?), ('last_cron_status', ?), ('last_cron_error', ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
            (now, status, err),
        )
        conn.commit()


# --- Polite 1/min OpenTrackr scraper loop ---

def run_polite_scrape_batch(conn: sqlite3.Connection) -> Dict[str, Any]:
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    prio_rows = conn.execute(
        """SELECT btih, live_seeders, live_completed, min_seeders, max_seeders
           FROM torrents
           WHERE COALESCE(live_seeders, 0) <= 1
           ORDER BY embargo ASC, COALESCE(live_scraped_at, '') ASC, data_size DESC
           LIMIT ?""",
        (PRIORITY_SLOTS,),
    ).fetchall()
    gen_rows = conn.execute(
        """SELECT btih, live_seeders, live_completed, min_seeders, max_seeders
           FROM torrents
           ORDER BY COALESCE(live_scraped_at, '') ASC, data_size DESC
           LIMIT ?""",
        (GENERAL_SLOTS + PRIORITY_SLOTS,),
    ).fetchall()

    seen = set()
    targets: List[sqlite3.Row] = []
    for r in list(prio_rows) + list(gen_rows):
        h = r["btih"]
        if h in seen:
            continue
        seen.add(h)
        targets.append(r)
        if len(targets) >= PRIORITY_SLOTS + GENERAL_SLOTS:
            break

    if not targets:
        return {"scraped": 0}

    qs = "&".join(f"info_hash={hex_to_percent_encoded(r['btih'])}" for r in targets)
    url = f"{TRACKER_SCRAPE_URL}?{qs}"
    try:
        req = urllib.request.Request(
            url, headers={"User-Agent": "aa-health-monitor/1.2 (polite-1m-batch)"}
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                err = f"HTTP {resp.status}"
                record_meta(conn, now, "error", err)
                return {"scraped": 0, "error": err}
            buf = resp.read()
    except Exception as e:
        err = str(e)
        record_meta(conn, now, "error", err)
        return {"scraped": 0, "error": err}

    parsed = parse_scrape_bencode(buf)
    if not parsed:
        record_meta(conn, now, "error", "empty scrape response")
        return {"scraped": 0, "error": "empty scrape response"}

    # Confirmation guard for vanished previously-healthy (>=5S) torrents
    suspects = [r for r in targets if r["btih"] not in parsed and (r["live_seeders"] or 0) >= 5]
    if 0 < len(suspects) <= 15:
        try:
            sqs = "&".join(f"info_hash={hex_to_percent_encoded(r['btih'])}" for r in suspects)
            sreq = urllib.request.Request(
                f"{TRACKER_SCRAPE_URL}?{sqs}",
                headers={"User-Agent": "aa-health-monitor/1.2 (polite-1m-confirm)"},
            )
            with urllib.request.urlopen(sreq, timeout=8) as sresp:
                if sresp.status == 200:
                    confirmed = parse_scrape_bencode(sresp.read())
                    parsed.update(confirmed)
        except Exception:
            pass

    minute = now_dt.minute
    with DB_WRITE_LOCK:
        for row in targets:
            btih = row["btih"]
            entry = parsed.get(btih) or {"seeders": 0, "leechers": 0, "completed": 0}
            prev_completed = row["live_completed"] or 0
            completed_inc = 1 if entry["completed"] > prev_completed else 0
            new_min = entry["seeders"] if row["min_seeders"] is None else min(row["min_seeders"], entry["seeders"])
            new_max = entry["seeders"] if row["max_seeders"] is None else max(row["max_seeders"], entry["seeders"])
            conn.execute(
                """UPDATE torrents SET
                     live_seeders = ?,
                     live_leechers = ?,
                     live_completed = ?,
                     live_scraped_at = ?,
                     last_seen_complete_at = CASE WHEN ? > 0 THEN ? ELSE last_seen_complete_at END,
                     last_completed_increase_at = CASE WHEN ? = 1 THEN ? ELSE last_completed_increase_at END,
                     proven_at = CASE WHEN ? > 0 THEN COALESCE(proven_at, ?) ELSE proven_at END,
                     min_seeders = ?,
                     max_seeders = ?
                   WHERE btih = ?""",
                (
                    entry["seeders"],
                    entry["leechers"],
                    entry["completed"],
                    now,
                    entry["seeders"],
                    now,
                    completed_inc,
                    now,
                    entry["completed"],
                    now,
                    new_min,
                    new_max,
                    btih,
                ),
            )

        conn.execute(
            """INSERT INTO meta (key, value) VALUES ('last_cron_at', ?), ('last_cron_status', 'ok'), ('last_cron_error', '')
               ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
            (now,),
        )

        bucket = f"{now[:14]}{minute - minute % 15:02d}:00Z"
        new_bucket = conn.execute("SELECT 1 FROM hourly_health WHERE ts = ?", (bucket,)).fetchone() is None
        if new_bucket:
            conn.execute(
                """INSERT OR REPLACE INTO hourly_health (
                     ts, healthy_count, healthy_bytes, fragile_count, fragile_bytes,
                     dead_count, dead_bytes, newly_dead_count, total_seeders, total_leechers,
                     scanned_count, dead_scanned, dead_books_ok, dead_complete_count,
                     pub_healthy_count, pub_healthy_bytes, pub_fragile_count, pub_fragile_bytes,
                     pub_dead_count, pub_dead_bytes, pub_total_seeders, pub_total_leechers
                   )
                   SELECT
                     ?,
                     SUM(CASE WHEN counted_seeders >= 3 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN counted_seeders >= 3 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN counted_seeders = 0 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN counted_seeders = 0 THEN data_size ELSE 0 END),
                     0,
                     SUM(COALESCE(live_seeders, 0)),
                     SUM(COALESCE(live_leechers, 0)),
                     SUM(CASE WHEN micro_checked_at >= ? AND peers_sampled > 0 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN micro_checked_at >= ? AND peers_sampled > 0 AND counted_seeders = 0 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN micro_checked_at >= ? AND peers_sampled > 0 AND counted_seeders = 0 AND num_files > 1 AND books_ge1 IS NOT NULL THEN books_ge1 ELSE 0 END),
                     SUM(CASE WHEN micro_checked_at >= ? AND peers_sampled > 0 AND counted_seeders = 0 AND pieces_ge1_pct = 100 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders >= 3 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders >= 3 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders = 0 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders = 0 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 THEN COALESCE(live_seeders, 0) ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 THEN COALESCE(live_leechers, 0) ELSE 0 END)
                   FROM torrents WHERE live_scraped_at IS NOT NULL""",
                (bucket, *[micro_cutoff(MICRO_FRESH_HOURS)] * 4),
            )

        if new_bucket:
            day = now[:10]
            conn.execute(
                """INSERT OR REPLACE INTO daily_health (
                     day, healthy_count, healthy_bytes, fragile_count, fragile_bytes,
                     dead_count, dead_bytes, newly_dead_count, total_seeders, total_leechers, updated_at,
                     pub_healthy_count, pub_healthy_bytes, pub_fragile_count, pub_fragile_bytes,
                     pub_dead_count, pub_dead_bytes, pub_total_seeders, pub_total_leechers
                   )
                   SELECT
                     ?,
                     SUM(CASE WHEN counted_seeders >= 3 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN counted_seeders >= 3 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN counted_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN counted_seeders = 0 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN counted_seeders = 0 THEN data_size ELSE 0 END),
                     0,
                     SUM(COALESCE(live_seeders, 0)),
                     SUM(COALESCE(live_leechers, 0)),
                     ?,
                     SUM(CASE WHEN embargo = 0 AND counted_seeders >= 3 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders >= 3 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders BETWEEN 1 AND 2 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders BETWEEN 1 AND 2 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders = 0 THEN 1 ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 AND counted_seeders = 0 THEN data_size ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 THEN COALESCE(live_seeders, 0) ELSE 0 END),
                     SUM(CASE WHEN embargo = 0 THEN COALESCE(live_leechers, 0) ELSE 0 END)
                   FROM torrents WHERE live_scraped_at IS NOT NULL""",
                (day, now),
            )
        conn.commit()

    if minute % 2 == 0:
        finish_sweep_if_done(conn)
        refresh_precomputed_caches(conn)

    return {"scraped": len(targets), "parsed": len(parsed)}


def push_kv_snapshot(conn: sqlite3.Connection) -> Dict[str, Any]:
    if not SNAPSHOT_PUSH_URL:
        return {"skipped": True}
    if not _INGEST_TOKEN:
        return {"ok": False, "error": "no token"}
    ov_all = compute_overview_data(conn, False)
    ov_pub = compute_overview_data(conn, True)
    grp_all = compute_groups_data(conn, False)
    grp_pub = compute_groups_data(conn, True)

    try:
        daily = conn.execute("SELECT * FROM daily_health ORDER BY day ASC").fetchall()
    except sqlite3.Error:
        daily = []
    try:
        hourly = conn.execute("SELECT * FROM hourly_health ORDER BY ts ASC").fetchall()
    except sqlite3.Error:
        hourly = []

    h_24 = project_history(hourly[-96:], False)
    h_7d = project_history(hourly[-672:], False)
    now_iso = utc_now_iso()

    t_rows = conn.execute(
        """SELECT btih, display_name, group_name, data_size, num_files, embargo,
                  live_seeders, live_leechers, live_completed, live_scraped_at,
                  last_seen_complete_at, last_completed_increase_at, proven_at, min_seeders, max_seeders,
                  dht_peers, dht_seeders_est, bitfield_max_pct, bitfield_union_pct,
                  pieces_ge3_pct, pieces_ge1_pct, min_piece_copies, peers_sampled, micro_checked_at,
                  books_ge3, books_ge1, books_broken, dht_checked_at
           FROM torrents
           ORDER BY data_size DESC
           LIMIT 50"""
    ).fetchall()

    bundle = {
        "generated_at": now_iso,
        "overview_all": ov_all,
        "overview_pub": ov_pub,
        "groups_all": grp_all,
        "groups_pub": grp_pub,
        "history_24h_all": {"range": "24h", "exclude_embargo": False, "generated_at": now_iso, "count": len(h_24), "points": h_24},
        "history_7d_all": {"range": "7d", "exclude_embargo": False, "generated_at": now_iso, "count": len(h_7d), "points": h_7d},
        "history_all_all": {
            "range": "all",
            "exclude_embargo": False,
            "generated_at": now_iso,
            "daily": project_history(daily, False),
            "snapshots_15m": project_history(hourly, False),
            "counting_since": counting_since(conn),
            "sweeps": load_sweeps(conn, False),
        },
        "history_all_pub": {
            "range": "all",
            "exclude_embargo": True,
            "generated_at": now_iso,
            "daily": project_history(daily, True),
            "snapshots_15m": project_history(hourly, True),
            "counting_since": counting_since(conn),
            "sweeps": load_sweeps(conn, True),
        },
        "torrents_default": {"total": ov_all.get("total_active", 0), "page": 1, "limit": 50, "items": [dict(r) for r in t_rows]},
    }
    payload = json.dumps(bundle, separators=(",", ":")).encode("utf-8")
    req = urllib.request.Request(
        SNAPSHOT_PUSH_URL,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {_INGEST_TOKEN}",
            "Content-Type": "application/json",
            "User-Agent": "aa-swarm-origin/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def scraper_loop() -> None:
    conn = get_conn()
    try:
        ensure_scan_tables(conn)
        refresh_precomputed_caches(conn)
    except Exception as exc:
        print(f"[{utc_now_iso()}] Initial cache refresh error: {exc}", flush=True)

    first_snap = True
    # Align to start of next minute after an immediate first pass
    while not _STOP_EVENT.is_set():
        t0 = time.monotonic()
        try:
            res = run_polite_scrape_batch(conn)
            print(f"[{utc_now_iso()}] cron_scrape {json.dumps(res)}", flush=True)
        except Exception as exc:
            print(f"[{utc_now_iso()}] cron_scrape exception: {exc}", flush=True)
        if first_snap or datetime.now(timezone.utc).minute % 10 == 0:
            first_snap = False
            try:
                sres = push_kv_snapshot(conn)
                print(f"[{utc_now_iso()}] snapshot_push {json.dumps(sres)}", flush=True)
            except Exception as exc:
                print(f"[{utc_now_iso()}] snapshot_push error: {exc}", flush=True)
        elapsed = time.monotonic() - t0
        now_sec = datetime.now(timezone.utc).second
        wait_sec = max(5.0, 60.0 - now_sec) if elapsed < 30.0 else max(5.0, 60.0 - elapsed)
        _STOP_EVENT.wait(wait_sec)
    conn.close()


# --- API Index Payload ---

API_INDEX_JSON = json.dumps(
    {
        "name": "Anna's Archive Swarm Health Public Telemetry API",
        "base_url": f"https://{CANONICAL_HOST}",
        "cors": "Access-Control-Allow-Origin: *",
        "notes": "Strictly read-only network telemetry API (edge-cached 2–3 min). Does not host, store, or distribute files, .torrent payloads, or magnet links. Includes embargoed torrents by default; pass ?exclude_embargo=1 to hide embargoed torrents.",
        "endpoints": [
            {
                "method": "GET",
                "path": "/api/overview",
                "cache_sec": 120,
                "params": ["exclude_embargo=1 (optional)"],
                "description": "Archive-wide survival totals (a listed seeder counts once there is evidence of a full copy; the rest are unproven_*), seeder buckets, monoliths, 0-seeder scan results, tracker-vs-scan checks, and daily history.",
            },
            {
                "method": "GET",
                "path": "/api/groups",
                "cache_sec": 120,
                "params": ["exclude_embargo=1 (optional)"],
                "description": "Per-collection stats (torrent count, bytes, torrents by number of full copies, live avg seeders, 0-seeder size & file counts).",
            },
            {
                "method": "GET",
                "path": "/api/torrents",
                "cache_sec": 180,
                "params": [
                    "q (search name/btih/group)",
                    "group (collection name)",
                    "filter (all | zero_live | low_live | completed_up | unproven | dead_surviving | missing_pieces | micro_scanned)",
                    "sort (size_desc | live_seed_asc | live_seed_desc | last_complete_asc)",
                    "page (default 1)",
                    "limit (10–100, default 50)",
                    "exclude_embargo=1 (optional)",
                ],
                "description": "Paginated torrent list with live tracker stats and piece/book micro-health.",
            },
            {
                "method": "GET",
                "path": "/api/torrent/{btih}",
                "cache_sec": 120,
                "params": ["btih (40-char lowercase hex infohash)"],
                "description": "Live tracker, DHT, and book-level availability telemetry for a single infohash.",
            },
            {
                "method": "GET",
                "path": "/api/history",
                "cache_sec": 300,
                "params": [
                    "range (24h | 7d | 30d | all, default 24h)",
                    "format (json | json.gz, default json)",
                    "exclude_embargo=1 (optional)",
                ],
                "description": "15-minute macro & micro-health snapshots (range=all adds daily history and one result per finished 0-seeder sweep). Supports downloadable .json.gz.",
            },
        ],
    }
).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        # Suppress noisy per-request logs
        return

    def _send_bytes(
        self,
        body: bytes,
        status: int = 200,
        content_type: str = "application/json; charset=utf-8",
        cache_sec: Optional[int] = None,
        extra_headers: Optional[Dict[str, str]] = None,
        cors: bool = True,
        head_only: bool = False,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if cors:
            for k, v in CORS_HEADERS.items():
                self.send_header(k, v)
        if cache_sec is not None:
            if cache_sec > 0 and status == 200:
                self.send_header("Cache-Control", f"public, max-age={cache_sec}")
            elif cache_sec == 0:
                self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        if not head_only and body:
            self.wfile.write(body)

    def _send_json(self, data: Any, status: int = 200, cache_sec: Optional[int] = 60, head_only: bool = False) -> None:
        body = json.dumps(data).encode("utf-8")
        self._send_bytes(body, status=status, cache_sec=cache_sec, head_only=head_only)

    def _check_auth(self) -> bool:
        if not _INGEST_TOKEN:
            self._send_json({"ok": False, "error": "INGEST_TOKEN not configured"}, 503, 0)
            return False
        auth = self.headers.get("Authorization", "")
        if auth != f"Bearer {_INGEST_TOKEN}":
            self._send_json({"ok": False, "error": "Unauthorized"}, 401, 0)
            return False
        return True

    def do_OPTIONS(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path.startswith("/api"):
            self.send_response(204)
            for k, v in CORS_HEADERS.items():
                self.send_header(k, v)
            self.send_header("Access-Control-Max-Age", "86400")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self._send_bytes(b"Not Found", status=404, content_type="text/plain; charset=utf-8", cors=False)

    def do_HEAD(self) -> None:
        self._handle_get(head_only=True)

    def do_GET(self) -> None:
        self._handle_get(head_only=False)

    def _handle_get(self, head_only: bool) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        p = parsed.path
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)

        def param(name: str, default: str = "") -> str:
            vals = qs.get(name)
            return vals[0] if vals else default

        # Redirect legacy host web traffic to canonical host (keep /api/* working on both)
        host = (self.headers.get("Host") or "").split(":")[0].strip().lower()
        if LEGACY_HOST and host == LEGACY_HOST and not p.startswith("/api"):
            loc = f"https://{CANONICAL_HOST}{parsed.path}" + (f"?{parsed.query}" if parsed.query else "")
            self.send_response(301)
            self.send_header("Location", loc)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        # Fast-404 common bot probes
        if p.startswith("/.env") or p.endswith(".php") or p.endswith(".sql") or p.endswith(".zip") or p.startswith("/wp-"):
            self._send_bytes(
                b"Not Found",
                status=404,
                content_type="text/plain; charset=utf-8",
                extra_headers={"Cache-Control": "public, max-age=86400"},
                cors=False,
                head_only=head_only,
            )
            return

        exclude_embargo = param("exclude_embargo") == "1"

        if p in ("/api", "/api/", "/api/docs"):
            self._send_bytes(API_INDEX_JSON, status=200, cache_sec=3600, head_only=head_only)
            return

        if p == "/api/rescue":
            self._send_json(
                {
                    "error": "Endpoint removed. This service is strictly read-only swarm telemetry and does not distribute magnet links or torrent packs."
                },
                status=410,
                cache_sec=3600,
                head_only=head_only,
            )
            return

        if p == "/api/scanner-queue":
            if not self._check_auth():
                return
            conn = get_conn()
            try:
                low_rows = conn.execute(
                    """SELECT btih, embargo, COALESCE(live_seeders, 0) AS s
                       FROM torrents
                       WHERE live_scraped_at IS NOT NULL AND COALESCE(live_seeders, 0) <= 2
                       ORDER BY embargo ASC, COALESCE(live_seeders, 0) ASC, data_size DESC"""
                ).fetchall()
                audit_rows = conn.execute(
                    """SELECT btih
                       FROM torrents
                       WHERE live_scraped_at IS NOT NULL AND COALESCE(live_seeders, 0) >= 3
                       ORDER BY COALESCE(dht_checked_at, '') ASC, data_size DESC
                       LIMIT 6000"""
                ).fetchall()
                resting = resting_empty(conn)
            finally:
                conn.close()
            dead_pub: List[str] = []
            frag_pub: List[str] = []
            dead_emb: List[str] = []
            frag_emb: List[str] = []
            for r in low_rows:
                if r["btih"] in resting:
                    continue
                h = str(r["btih"]).lower()
                if r["embargo"] == 0:
                    (dead_pub if r["s"] == 0 else frag_pub).append(h)
                else:
                    (dead_emb if r["s"] == 0 else frag_emb).append(h)
            audit_healthy = [str(r["btih"]).lower() for r in audit_rows]
            self._send_json(
                {
                    "ok": True,
                    "generated_at": utc_now_iso(),
                    "dead_pub": dead_pub,
                    "frag_pub": frag_pub,
                    "dead_emb": dead_emb,
                    "frag_emb": frag_emb,
                    "audit_healthy": audit_healthy,
                    "resting": len(resting),
                },
                status=200,
                cache_sec=0,
                head_only=head_only,
            )
            return

        if p == "/api/overview":
            conn = get_conn()
            try:
                if not exclude_embargo:
                    row = conn.execute("SELECT value FROM meta WHERE key = 'cache_overview_all'").fetchone()
                    if row and row["value"]:
                        self._send_bytes(row["value"].encode("utf-8"), status=200, cache_sec=120, head_only=head_only)
                        return
                data = compute_overview_data(conn, exclude_embargo)
            finally:
                conn.close()
            self._send_json(data, status=200, cache_sec=120, head_only=head_only)
            return

        if p == "/api/groups":
            conn = get_conn()
            try:
                if not exclude_embargo:
                    row = conn.execute("SELECT value FROM meta WHERE key = 'cache_groups_all'").fetchone()
                    if row and row["value"]:
                        self._send_bytes(row["value"].encode("utf-8"), status=200, cache_sec=120, head_only=head_only)
                        return
                data = compute_groups_data(conn, exclude_embargo)
            finally:
                conn.close()
            self._send_json(data, status=200, cache_sec=120, head_only=head_only)
            return

        if p == "/api/torrents":
            q = param("q").strip()[:128]
            group = param("group").strip()
            flt = param("filter", "all").strip()
            sort = param("sort", "size_desc").strip()
            try:
                page = max(1, int(param("page", "1") or "1"))
            except ValueError:
                page = 1
            try:
                limit = min(100, max(10, int(param("limit", "50") or "50")))
            except ValueError:
                limit = 50
            offset = (page - 1) * limit

            clauses = ["embargo = 0"] if exclude_embargo else ["1=1"]
            params: List[Any] = []
            if q:
                needle = q.lower()
                clauses.append("(instr(lower(display_name), ?) > 0 OR instr(lower(btih), ?) > 0 OR instr(lower(group_name), ?) > 0)")
                params.extend([needle, needle, needle])
            if group:
                clauses.append("group_name = ?")
                params.append(group)
            if flt == "zero_live":
                clauses.append("live_scraped_at IS NOT NULL AND counted_seeders = 0")
            elif flt == "low_live":
                clauses.append("live_scraped_at IS NOT NULL AND counted_seeders BETWEEN 1 AND 2")
            elif flt == "completed_up":
                clauses.append("last_completed_increase_at IS NOT NULL")
            elif flt == "unproven":
                clauses.append("live_seeders > 0 AND counted_seeders = 0")
            elif flt == "micro_scanned":
                clauses.append("micro_checked_at >= ? AND peers_sampled > 0")
                params.append(MICRO_VALID_FROM)
            elif flt == "dead_surviving":
                clauses.append("counted_seeders = 0 AND micro_checked_at >= ? AND pieces_ge1_pct > 0")
                params.append(MICRO_VALID_FROM)
            elif flt == "missing_pieces":
                clauses.append("counted_seeders = 0 AND micro_checked_at >= ? AND peers_sampled >= 3 AND pieces_ge1_pct < 100")
                params.append(MICRO_VALID_FROM)
            elif flt == "scraped":
                clauses.append("live_scraped_at IS NOT NULL")

            order_map = {
                "size_desc": "data_size DESC",
                "live_seed_asc": "COALESCE(live_seeders, 999999) ASC, data_size DESC",
                "live_seed_desc": "COALESCE(live_seeders, -1) DESC, data_size DESC",
                "last_complete_asc": "COALESCE(last_seen_complete_at, '') ASC, data_size DESC",
            }
            order_by = order_map.get(sort, "data_size DESC")
            where_sql = " AND ".join(clauses)
            is_unfiltered_all = not q and not group and flt == "all" and not exclude_embargo

            conn = get_conn()
            try:
                total_count: Optional[int] = None
                if is_unfiltered_all:
                    crow = conn.execute(
                        "SELECT CAST(json_extract(value, '$.total_active') AS INTEGER) AS c FROM meta WHERE key = 'cache_overview_all'"
                    ).fetchone()
                    if crow and crow["c"] is not None:
                        total_count = int(crow["c"])
                if total_count is None:
                    crow = conn.execute(f"SELECT COUNT(*) AS c FROM torrents WHERE {where_sql}", params).fetchone()
                    total_count = int(crow["c"]) if crow else 0
                rows = conn.execute(
                    f"""SELECT btih, display_name, group_name, data_size, num_files, embargo,
                               live_seeders, live_leechers, live_completed, live_scraped_at,
                               last_seen_complete_at, last_completed_increase_at, proven_at, min_seeders, max_seeders,
                               dht_peers, dht_seeders_est, bitfield_max_pct, bitfield_union_pct,
                               pieces_ge3_pct, pieces_ge1_pct, min_piece_copies, peers_sampled, micro_checked_at,
                               books_ge3, books_ge1, books_broken, dht_checked_at
                        FROM torrents
                        WHERE {where_sql}
                        ORDER BY {order_by}
                        LIMIT ? OFFSET ?""",
                    [*params, limit, offset],
                ).fetchall()
            finally:
                conn.close()
            self._send_json(
                {"total": total_count, "page": page, "limit": limit, "items": [dict(r) for r in rows]},
                status=200,
                cache_sec=180,
                head_only=head_only,
            )
            return

        if p.startswith("/api/torrent/"):
            btih = p[len("/api/torrent/") :].strip().lower()
            if not BTIH_RE.match(btih):
                self._send_json({"error": "Invalid 40-char hex BTIH"}, status=400, cache_sec=0, head_only=head_only)
                return
            conn = get_conn()
            try:
                row = conn.execute(
                    """SELECT btih, display_name, group_name, top_level_group, data_size, num_files, embargo,
                              live_seeders, live_leechers, live_completed, live_scraped_at,
                              last_seen_complete_at, last_completed_increase_at, proven_at, min_seeders, max_seeders,
                              dht_peers, dht_seeders_est, bitfield_max_pct, bitfield_union_pct,
                              pieces_ge3_pct, pieces_ge1_pct, min_piece_copies, peers_sampled, micro_checked_at,
                              books_ge3, books_ge1, books_broken, dht_checked_at
                       FROM torrents WHERE btih = ?""",
                    (btih,),
                ).fetchone()
            finally:
                conn.close()
            if not row:
                self._send_json({"error": "Torrent not found"}, status=404, cache_sec=60, head_only=head_only)
                return
            self._send_json(dict(row), status=200, cache_sec=120, head_only=head_only)
            return

        if p == "/api/history":
            rng = param("range", "24h").lower()
            fmt = param("format", "json").lower()
            suffix = "-public" if exclude_embargo else ""
            conn = get_conn()
            try:
                if rng == "all":
                    try:
                        daily = conn.execute("SELECT * FROM daily_health ORDER BY day ASC").fetchall()
                    except sqlite3.Error:
                        daily = []
                    try:
                        hourly = conn.execute("SELECT * FROM hourly_health ORDER BY ts ASC").fetchall()
                    except sqlite3.Error:
                        hourly = []
                    payload = {
                        "range": "all",
                        "exclude_embargo": exclude_embargo,
                        "generated_at": utc_now_iso(),
                        "daily": project_history(daily, exclude_embargo),
                        "snapshots_15m": project_history(hourly, exclude_embargo),
                        "counting_since": counting_since(conn),
                        "sweeps": load_sweeps(conn, exclude_embargo),
                    }
                    filename = f"aa-health-history-all{suffix}.json.gz"
                else:
                    lim = 672 if rng == "7d" else (2880 if rng == "30d" else 96)
                    try:
                        rows = conn.execute("SELECT * FROM hourly_health ORDER BY ts DESC LIMIT ?", (lim,)).fetchall()
                    except sqlite3.Error:
                        rows = []
                    pts = project_history(list(reversed(rows)), exclude_embargo)
                    payload = {
                        "range": rng,
                        "exclude_embargo": exclude_embargo,
                        "generated_at": utc_now_iso(),
                        "count": len(pts),
                        "points": pts,
                    }
                    filename = f"aa-health-history-{rng}{suffix}.json.gz"
            finally:
                conn.close()

            raw = json.dumps(payload).encode("utf-8")
            if fmt in ("gz", "json.gz"):
                gz = gzip.compress(raw, compresslevel=6)
                self._send_bytes(
                    gz,
                    status=200,
                    content_type="application/gzip",
                    cache_sec=300,
                    extra_headers={"Content-Disposition": f'attachment; filename="{filename}"'},
                    head_only=head_only,
                )
            else:
                self._send_bytes(raw, status=200, cache_sec=300, head_only=head_only)
            return

        # Static files
        if p in STATIC_FILES:
            fname, ctype, ttl = STATIC_FILES[p]
            fpath = PUBLIC_DIR / fname
            if fpath.is_file():
                self._send_bytes(fpath.read_bytes(), status=200, content_type=ctype, cache_sec=ttl, cors=False, head_only=head_only)
                return

        self._send_bytes(b"Not Found", status=404, content_type="text/plain; charset=utf-8", cors=False, head_only=head_only)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path != "/api/ingest-dht":
            self._send_bytes(b"Not Found", status=404, content_type="text/plain; charset=utf-8", cors=False)
            return
        if not self._check_auth():
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length <= 0 or length > 2 * 1024 * 1024:
            self._send_json({"ok": False, "error": "Invalid Content-Length"}, 400, 0)
            return
        try:
            body = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            self._send_json({"ok": False, "error": "Invalid JSON"}, 400, 0)
            return

        items = body.get("items")
        if not isinstance(items, list):
            items = []
        items = items[:500]
        if not items:
            self._send_json({"ok": True, "updated": 0}, 200, 0)
            return

        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        stale_cutoff = micro_cutoff(12)

        map_cutoff = micro_cutoff(MICRO_FRESH_HOURS)

        def _opt_int(val: Any, min_v: int = 0, max_v: Optional[int] = None) -> Optional[int]:
            if val is None:
                return None
            try:
                n = int(val)
            except (TypeError, ValueError):
                n = 0
            n = max(min_v, n)
            if max_v is not None:
                n = min(max_v, n)
            return n

        can_replace = "(? = 1)"
        updated = 0
        conn = get_conn()
        try:
            with DB_WRITE_LOCK:
                for it in items:
                    if not isinstance(it, dict):
                        continue
                    btih = str(it.get("btih") or "").strip().lower()
                    if len(btih) != 40:
                        continue
                    peers = _opt_int(it.get("dht_peers"), 0)
                    seed_est = _opt_int(it.get("dht_seeders_est"), 0)
                    bf_max = _opt_int(it.get("bitfield_max_pct"), 0, 100)
                    bf_union = _opt_int(it.get("bitfield_union_pct"), 0, 100)
                    ge3 = _opt_int(it.get("pieces_ge3_pct"), 0, 100)
                    ge1 = _opt_int(it.get("pieces_ge1_pct"), 0, 100)
                    min_c = _opt_int(it.get("min_piece_copies"), 0)
                    sampled = _opt_int(it.get("peers_sampled"), 0)
                    b_ge3 = _opt_int(it.get("books_ge3"), 0)
                    b_ge1 = _opt_int(it.get("books_ge1"), 0)
                    b_broken = _opt_int(it.get("books_broken"), 0)

                    is_complete = 1 if (bf_max == 100 or (min_c is not None and min_c >= 1 and ge1 == 100)) else 0
                    has_micro = 1 if (sampled is not None and sampled > 0) else 0
                    s_val = sampled or 0

                    # Keep the better recent scan: more peers wins for 12h, a file map for 48h
                    old = conn.execute(
                        "SELECT peers_sampled, micro_checked_at, books_ge1, live_seeders, live_leechers FROM torrents WHERE btih = ?", (btih,)
                    ).fetchone()
                    if old is None:
                        continue
                    old_at = old["micro_checked_at"] or ""
                    better = s_val >= (old["peers_sampled"] or 0) or old_at < stale_cutoff or is_complete
                    keeps_map = b_ge1 is not None or old["books_ge1"] is None or old_at < map_cutoff
                    replace = 1 if has_micro and better and keeps_map else 0

                    conn.execute(
                        f"""UPDATE torrents
                            SET dht_peers = COALESCE(?, dht_peers),
                                dht_seeders_est = COALESCE(?, dht_seeders_est),
                                bitfield_max_pct = CASE WHEN {can_replace} THEN COALESCE(?, bitfield_max_pct) ELSE bitfield_max_pct END,
                                bitfield_union_pct = CASE WHEN {can_replace} THEN COALESCE(?, bitfield_union_pct) ELSE bitfield_union_pct END,
                                pieces_ge3_pct = CASE WHEN {can_replace} THEN COALESCE(?, pieces_ge3_pct) ELSE pieces_ge3_pct END,
                                pieces_ge1_pct = CASE WHEN {can_replace} THEN COALESCE(?, pieces_ge1_pct) ELSE pieces_ge1_pct END,
                                min_piece_copies = CASE WHEN {can_replace} THEN COALESCE(?, min_piece_copies) ELSE min_piece_copies END,
                                peers_sampled = CASE WHEN {can_replace} THEN ? ELSE peers_sampled END,
                                books_ge3 = CASE WHEN {can_replace} THEN ? ELSE books_ge3 END,
                                books_ge1 = CASE WHEN {can_replace} THEN ? ELSE books_ge1 END,
                                books_broken = CASE WHEN {can_replace} THEN ? ELSE books_broken END,
                                micro_checked_at = CASE WHEN {can_replace} THEN ? ELSE micro_checked_at END,
                                dht_checked_at = CASE WHEN ? IS NOT NULL THEN ? ELSE dht_checked_at END,
                                last_seen_complete_at = CASE WHEN ? = 1 THEN ? ELSE last_seen_complete_at END,
                                proven_at = CASE WHEN ? = 1 THEN COALESCE(proven_at, ?) ELSE proven_at END
                            WHERE btih = ?""",
                        (
                            peers, seed_est,
                            replace, bf_max,
                            replace, bf_union,
                            replace, ge3,
                            replace, ge1,
                            replace, min_c,
                            replace, sampled,
                            replace, b_ge3,
                            replace, b_ge1,
                            replace, b_broken,
                            replace, now,
                            peers, now,
                            is_complete, now,
                            is_complete if has_micro else 0, now,
                            btih,
                        ),
                    )
                    log_scan(
                        conn, now[:10], btih, old["live_seeders"], old["live_leechers"],
                        (sampled, bf_max, ge1, ge3, min_c, b_ge1, b_broken),
                    )
                    updated += 1
                conn.commit()
        except Exception as exc:
            self._send_json({"ok": False, "error": str(exc)}, 500, 0)
            return
        finally:
            conn.close()

        self._send_json({"ok": True, "updated": updated, "checked_at": now}, 200, 0)


def main() -> None:
    global _INGEST_TOKEN
    _INGEST_TOKEN = load_ingest_token()
    if not _INGEST_TOKEN:
        print(f"[{utc_now_iso()}] WARNING: INGEST_TOKEN missing at {TOKEN_PATH}", flush=True)

    conn = get_conn()
    ensure_scan_tables(conn)
    conn.close()

    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    server.daemon_threads = True

    def _shutdown(_sig: int, _frame: Any) -> None:
        _STOP_EVENT.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    t = threading.Thread(target=scraper_loop, name="opentrackr-scraper", daemon=True)
    t.start()

    print(
        f"[{utc_now_iso()}] aa-swarm server listening on http://{LISTEN_HOST}:{LISTEN_PORT} (db={DB_PATH})",
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
