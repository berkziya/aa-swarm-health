-- SQLite schema for aa-swarm-health. server.py applies it at startup.
-- Strictly read-only swarm telemetry: stores infohashes (BTIH) and availability metrics only.

CREATE TABLE IF NOT EXISTS torrents (
    btih TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    top_level_group TEXT NOT NULL,
    group_name TEXT NOT NULL,
    data_size INTEGER NOT NULL DEFAULT 0,
    num_files INTEGER NOT NULL DEFAULT 0,
    embargo INTEGER NOT NULL DEFAULT 0,

    -- Live tracker scrape telemetry (OpenTrackr batched HTTP scrape)
    live_seeders INTEGER,
    live_leechers INTEGER,
    live_completed INTEGER,
    live_scraped_at TEXT,
    last_seen_complete_at TEXT,
    last_completed_increase_at TEXT,
    min_seeders INTEGER,
    max_seeders INTEGER,

    -- Passive zero-disk DHT/PEX bitfield & file-level micro-health telemetry
    dht_peers INTEGER,
    dht_seeders_est INTEGER,
    dht_checked_at TEXT,
    bitfield_max_pct INTEGER,
    bitfield_union_pct INTEGER,
    pieces_ge3_pct INTEGER,
    pieces_ge1_pct INTEGER,
    min_piece_copies INTEGER,
    peers_sampled INTEGER,
    micro_checked_at TEXT,
    books_ge3 INTEGER,
    books_ge1 INTEGER,
    books_broken INTEGER
);

CREATE INDEX IF NOT EXISTS idx_torrents_stale ON torrents(live_scraped_at ASC);
CREATE INDEX IF NOT EXISTS idx_torrents_group ON torrents(group_name);
CREATE INDEX IF NOT EXISTS idx_torrents_live_seeders ON torrents(live_seeders);
CREATE INDEX IF NOT EXISTS idx_torrents_size ON torrents(data_size DESC);
CREATE INDEX IF NOT EXISTS idx_torrents_embargo_seeders ON torrents(embargo, live_seeders);
CREATE INDEX IF NOT EXISTS idx_torrents_micro ON torrents(micro_checked_at);

CREATE TABLE IF NOT EXISTS daily_health (
    day TEXT PRIMARY KEY,
    healthy_count INTEGER NOT NULL,
    healthy_bytes INTEGER NOT NULL,
    fragile_count INTEGER NOT NULL,
    fragile_bytes INTEGER NOT NULL,
    dead_count INTEGER NOT NULL,
    dead_bytes INTEGER NOT NULL,
    newly_dead_count INTEGER NOT NULL,
    total_seeders INTEGER NOT NULL,
    total_leechers INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    pub_healthy_count INTEGER,
    pub_healthy_bytes INTEGER,
    pub_fragile_count INTEGER,
    pub_fragile_bytes INTEGER,
    pub_dead_count INTEGER,
    pub_dead_bytes INTEGER,
    pub_total_seeders INTEGER,
    pub_total_leechers INTEGER
);

CREATE TABLE IF NOT EXISTS hourly_health (
    ts TEXT PRIMARY KEY,
    healthy_count INTEGER NOT NULL,
    healthy_bytes INTEGER NOT NULL,
    fragile_count INTEGER NOT NULL,
    fragile_bytes INTEGER NOT NULL,
    dead_count INTEGER NOT NULL,
    dead_bytes INTEGER NOT NULL,
    newly_dead_count INTEGER NOT NULL,
    total_seeders INTEGER NOT NULL,
    total_leechers INTEGER NOT NULL,
    scanned_count INTEGER NOT NULL DEFAULT 0,
    dead_scanned INTEGER NOT NULL DEFAULT 0,
    dead_books_ok INTEGER NOT NULL DEFAULT 0,
    dead_complete_count INTEGER NOT NULL DEFAULT 0,
    pub_healthy_count INTEGER,
    pub_healthy_bytes INTEGER,
    pub_fragile_count INTEGER,
    pub_fragile_bytes INTEGER,
    pub_dead_count INTEGER,
    pub_dead_bytes INTEGER,
    pub_total_seeders INTEGER,
    pub_total_leechers INTEGER
);

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- Best peer reading per torrent per day
CREATE TABLE IF NOT EXISTS scan_day (
    day TEXT NOT NULL, btih TEXT NOT NULL, seeders INTEGER, leechers INTEGER,
    tries INTEGER NOT NULL, reads INTEGER NOT NULL, sampled INTEGER, max_pct INTEGER,
    ge1 INTEGER, ge3 INTEGER, min_copies INTEGER, files_ok INTEGER, files_missing INTEGER,
    PRIMARY KEY (day, btih)
) WITHOUT ROWID;

-- Progress of the current 0-seeder sweep, then one summary row per finished sweep
CREATE TABLE IF NOT EXISTS sweep_now (btih TEXT PRIMARY KEY, ge1 INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS scan_sweeps (
    finished_at TEXT PRIMARY KEY, started_at TEXT NOT NULL,
    torrents INTEGER, measured INTEGER, nothing_seen INTEGER, seen_pct REAL,
    pub_torrents INTEGER, pub_measured INTEGER, pub_nothing_seen INTEGER, pub_seen_pct REAL
);
