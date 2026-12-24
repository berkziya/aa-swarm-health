# aa-swarm-health

Read-only availability monitor for Anna's Archive torrents: how much still has a full copy online, and what survives where none does.

- **Live:** [aa.berk.tr](https://aa.berk.tr) · [API](https://aa.berk.tr/api) · [llms.txt](https://aa.berk.tr/llms.txt)
- **Read-only:** no files, `.torrent` payloads, magnet links or catalogs are hosted or included.

## How it works

| Part | Job |
|---|---|
| `server/` | API, dashboard and tracker scraper. Python standard library and SQLite. |
| `scanner/` | Optional `libtorrent` observer. Asks peers which pieces they hold; never downloads or uploads file contents. |
| `public/` | The dashboard. |
| `edge/` | Optional Cloudflare Worker: serves the page, and the last saved data if the server is down. |

Two measurements, kept separate:

- **Tracker counts:** one request a minute to OpenTrackr, 60 torrents each. They cover every torrent but are only claims, so a listed seeder counts once there is evidence: a finished download on the tracker, or a full copy seen in a scan. The rest is reported as `unproven_*`. History before `counting_since` counted every listed seeder.
- **Peer scans:** pieces actually seen, through DHT and PEX only. These are minimums, since a scan never reaches every peer.

A peer that doesn't even have a torrent's description can't hold any of it, so a swarm where nobody has it is recorded as empty.

Torrents with no listed seeder that keep turning up empty are visited about every 6 hours, everything else with at most 2 seeders about every 90 minutes.

The scanner rates nodes by behaviour: monitoring bots (in many swarms, never holding anything) aren't counted as peers, and nodes claiming full copies of many swarms with no listed seeder aren't counted as copies. Ratings live in memory for 24 hours; addresses are never logged or sent.

The server keeps 15-minute and daily totals, the best scan per torrent per day, and one summary per full sweep of the torrents with no full copy.

## Setup

Needs Python 3.10+ and your own catalog: a JSON array of `{ btih, display_name, group_name, data_size, num_files, embargo }`.

```bash
python3 server/import_catalog.py torrents.json
(umask 077 && openssl rand -hex 24 > .ingest_token)
python3 server/server.py    # http://127.0.0.1:8080
```

Then the scanner, on the same machine:

```bash
sudo apt install python3-libtorrent
python3 scanner/lt_scanner.py
```

`systemd` templates are in `deploy/`. Run only one server per catalog, to stay within one tracker request a minute.

| Variable | Default | |
|---|---|---|
| `AA_LISTEN_HOST`, `AA_LISTEN_PORT` | `127.0.0.1`, `8080` | Put a reverse proxy or tunnel in front |
| `AA_CANONICAL_HOST` | `localhost` | Public host name |
| `AA_DB_PATH`, `AA_TOKEN_PATH` | `server/health.db`, `.ingest_token` | |
| `AA_DATA_DIR` | `scanner/` | Where the scanner keeps its databases and descriptions |
| `AA_INFO_DIR` | `descriptions/` in the data folder | Saved torrent descriptions, so each is fetched from peers once (about 750 KB per torrent) |
| `AA_SCANS_VALID_FROM` | | Ignore scans before this UTC time |
| `AA_PLUGIN` | | Local Python file with `on_results(items)`, called with each batch of scans |
| `AA_SNAPSHOT_URL` | | `https://<host>/fallback/snapshot`, if you use `edge/` |

### Optional edge layer

```bash
cd edge && pnpm install
pnpm exec wrangler kv namespace create SNAPSHOTS    # put the id, your name and route in wrangler.jsonc
pnpm exec wrangler secret put INGEST_TOKEN < ../.ingest_token
pnpm run deploy
```

## Deployment

`main` is what runs on [aa.berk.tr](https://aa.berk.tr).

- **Server and scanner:** `deploy/update.sh` runs on a timer, pulls `main`, restarts only what changed, and goes back to the previous commit if the new one fails.
- **Page and edge Worker:** GitHub Actions publishes them to Cloudflare (`.github/workflows/publish.yml`, needs a `CLOUDFLARE_API_TOKEN` secret).

Settings and secrets stay on the machine, in `systemd` units and `.ingest_token`.

## API

| Endpoint | Cache | Notes |
|---|---:|---|
| `GET /api/overview` | 2m | Totals, scan results, tracker-vs-scan checks |
| `GET /api/groups` | 2m | Per collection |
| `GET /api/history` | 5m | `range=24h\|7d\|30d\|all`, `format=json\|json.gz` |
| `GET /api/torrents` | 3m | `q`, `group`, `filter`, `sort`, `page`, `limit=10..100` |
| `GET /api/torrent/{btih}` | 2m | One torrent |

Add `exclude_embargo=1` to leave out embargoed torrents.

## License

[MIT](LICENSE)
