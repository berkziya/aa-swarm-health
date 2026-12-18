# aa-swarm-health

Read-only BitTorrent swarm availability monitor built on Cloudflare Workers, D1, and an optional zero-disk `libtorrent` observer.

- **Live:** [aa.berk.tr](https://aa.berk.tr) · [API](https://aa.berk.tr/api) · [llms.txt](https://aa.berk.tr/llms.txt)
- **Mirrors:** [GitHub](https://github.com/berkziya/aa-swarm-health) · [GitWorkshop (ngit)](https://gitworkshop.dev/npub15k3xt4wg0xwufd9wcc77u786mel558843kea2hzjghg2vtkk6j6swxuefk/relay.ngit.dev/aa-swarm-health)
- **Read-only:** No files, `.torrent` payloads, magnet links, or catalogs are hosted or included.

## Components

- **Worker (`src/index.ts`):** Runs 1 batched 60-hash HTTP `/scrape` per minute against OpenTrackr (~7h full sweep), records 15-minute & daily D1 snapshots, and serves the edge-cached CORS API + static dashboard (`public/`).
- **Observer (`scanner/lt_scanner.py`):** Optional zero-disk `libtorrent` daemon (`upload_mode=True`, piece priority `0`, `/tmp` save path). Uses DHT + PEX only (no tracker announces) to read peer bitfields and BEP 9 file layouts. Files on 0-seeder swarms are only marked missing when `≥3` peers are sampled.

## API

| Endpoint | Cache | Notes |
|---|---:|---|
| `GET /api` | 1h | Endpoint index |
| `GET /api/overview` | 2m | Archive totals, live seeders/leechers, seeder buckets, monoliths, 0S micro-health, 24h snapshots |
| `GET /api/groups` | 2m | Per-collection summary (`?exclude_embargo=1`) |
| `GET /api/history` | 5m | 15m & daily snapshots (`?range=24h\|7d\|30d\|all`, `?format=json\|json.gz`, `?exclude_embargo=1`) |
| `GET /api/torrents` | 3m | Paginated explorer (`q`, `group`, `filter`, `sort`, `page`, `limit=10..100`, `exclude_embargo=1`) |
| `GET /api/torrent/{btih}` | 2m | Single infohash telemetry |

## Setup

Supply a JSON catalog array (`[{ btih, display_name, group_name, data_size, num_files, ... }]`).

```bash
pnpm install
cp wrangler.example.jsonc wrangler.jsonc
pnpm exec wrangler d1 create aa-torrent-health   # paste database_id into wrangler.jsonc
pnpm run db:init:remote
python3 scripts/import_catalog.py catalog.json --out seed.sql
pnpm exec wrangler d1 execute aa-torrent-health --remote --file=seed.sql
pnpm run deploy
```

### Optional observer

```bash
openssl rand -hex 24 > .ingest_token && chmod 600 .ingest_token
cat .ingest_token | pnpm exec wrangler secret put INGEST_TOKEN

sudo apt install python3-libtorrent
WORKER_URL="https://your-worker.example.com" INGEST_TOKEN="$(cat .ingest_token)" python3 scanner/lt_scanner.py
```

A `systemd` unit template is in `scanner/aa-dht-daemon.service.example`.

## License

[MIT](LICENSE)
