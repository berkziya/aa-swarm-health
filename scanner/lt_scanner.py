#!/usr/bin/env python3
"""
Read-only libtorrent micro-health observer.
- Uses uTP, MSE/PE, IPv6, UPnP/NAT-PMP, BEP 55 holepunching, DHT, PEX, and BEP 9 ut_metadata.
- Never downloads or uploads payloads (upload_mode + piece priority 0 + /tmp save path).
- Saves torrent descriptions locally, so each is fetched once; never passes saved ones on.
- Pure DHT + PEX (no tracker or DHT announces) with configurable connection caps.
- Paces its own DHT get_peers lookups: libtorrent's automatic announces start only
  ~1 lookup per 4s, so most torrents would time out before being looked up.
"""

import hashlib
import importlib.util
import json
import os
import random
import re
import signal
import sqlite3
import time
import urllib.request
import warnings
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import libtorrent as lt

warnings.filterwarnings("ignore", category=DeprecationWarning)

WORKER_URL = os.environ.get("WORKER_URL", "http://127.0.0.1:8080").rstrip("/")
BASE_DIR = Path(__file__).resolve().parent
TOKEN_PATH = Path(os.environ.get("AA_TOKEN_PATH") or BASE_DIR.parent / ".ingest_token")
DATA_DIR = Path(os.environ.get("AA_DATA_DIR") or BASE_DIR)  # Databases, descriptions and DHT state
META_CACHE_DB = DATA_DIR / "metadata_cache.db"
LOCAL_CATALOG_DB = DATA_DIR / "torrents.db"
# Torrent descriptions (file list and checksums), fetched once per torrent and never passed on
INFO_DIR = Path(os.environ.get("AA_INFO_DIR") or DATA_DIR / "descriptions")
DUMMY_SAVE_DIR = Path("/tmp/aa-lt-null")
DHT_STATE_FILE = DATA_DIR / ".dht_state"
# Optional local Python file with on_results(items), called with each batch after it is saved
PLUGIN_PATH = os.environ.get("AA_PLUGIN", "")

LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "51415"))
CONCURRENT_TORRENTS = int(os.environ.get("CONCURRENT_TORRENTS", "16"))
MAX_GLOBAL_CONNECTIONS = int(os.environ.get("MAX_GLOBAL_CONNECTIONS", "64"))
MAX_CONN_PER_TORRENT = int(os.environ.get("MAX_CONN_PER_TORRENT", "12"))
CONNECTION_SPEED = int(os.environ.get("CONNECTION_SPEED", "10"))
BATCH_PUSH_SIZE = int(os.environ.get("BATCH_PUSH_SIZE", "60"))
LOOKUPS_PER_SEC = float(os.environ.get("LOOKUPS_PER_SEC", "5"))  # Also paces torrent admission
LOOKUP_RETRY_AFTER = 9.0  # Second lookup if nothing connected yet
MAX_FED_PEERS = 100  # Peers handed to libtorrent per torrent
SAMPLE_INTERVAL = 1.5
UPLOAD_RATE_LIMIT = int(os.environ.get("UPLOAD_RATE_LIMIT", str(256 * 1024)))
CYCLE_PAUSE_SEC = int(os.environ.get("CYCLE_PAUSE_SEC", "60"))
CYCLE_MIN_SEC = int(os.environ.get("CYCLE_MIN_SEC", "5400"))  # A shorter cycle rests instead of starting the next early
ENABLE_UPNP = os.environ.get("ENABLE_UPNP", "1") == "1"
DHT_UPLOAD_RATE_LIMIT = int(os.environ.get("DHT_UPLOAD_RATE_LIMIT", str(64 * 1024)))

# Dwell budgets (seconds): (max_dwell, empty_skip_after)
TIER_BUDGETS = {
    "dead": (55.0, 28.0),     # 0-seeder: give DHT + PEX + holepunching time
    "fragile": (35.0, 20.0),  # 1-2 seeder: early-exit once >=3 seeders + metadata
    "audit": (22.0, 12.0),    # 3+ seeder audit slice
}
MIN_DWELL_EARLY_EXIT = 6.0
INFO_DELAY_SEC = 12.0
DHT_HEALTHY_NODES = 200  # Only a DHT that has been this big can count as lost
DHT_LOST_SHARE = 0.2
DHT_LOST_SEC = 30.0
# Claims to hold 100% of every torrent it is asked about; not counted and then blocked
FAKE_SEED_CLIENTS = ("Transmission 2.2.1",)

# Monitoring bots: they sit in many swarms and never hold anything; not counted and then blocked
BOT_CLIENTS = ("dht-spy", "DS 1.0", "example.com/foo")
# Behaviour ratings, for nodes whose client name gives nothing away
BOT_MIN_TORRENTS = 5       # Readable in this many swarms without ever holding a piece
SUSPECT_MIN_TORRENTS = 5   # Claims full copies of this many swarms where the tracker lists no seeder
RATING_TTL_SEC = 24 * 3600

running = True


def _handle_signal(_sig, _frame):
    global running
    running = False


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


def init_meta_cache() -> None:
    conn = sqlite3.connect(META_CACHE_DB, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS torrent_layout (
            btih TEXT PRIMARY KEY,
            piece_length INTEGER NOT NULL,
            file_lengths_z BLOB NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()


def get_cached_layout(btih: str) -> Optional[Tuple[int, List[int]]]:
    conn = sqlite3.connect(META_CACHE_DB, timeout=30.0)
    row = conn.execute(
        "SELECT piece_length, file_lengths_z FROM torrent_layout WHERE btih = ?", (btih,)
    ).fetchone()
    conn.close()
    if not row:
        return None
    return int(row[0]), json.loads(zlib.decompress(row[1]).decode("utf-8"))


def save_cached_layout(btih: str, piece_length: int, file_lengths: List[int]) -> None:
    blob = zlib.compress(json.dumps(file_lengths, separators=(",", ":")).encode("utf-8"), level=6)
    conn = sqlite3.connect(META_CACHE_DB, timeout=30.0)
    conn.execute(
        "INSERT OR REPLACE INTO torrent_layout (btih, piece_length, file_lengths_z) VALUES (?, ?, ?)",
        (btih, piece_length, blob),
    )
    conn.commit()
    conn.close()


def info_path(btih: str) -> Path:
    return INFO_DIR / btih[:2] / btih


def load_info(btih: str) -> Optional[bytes]:
    path = info_path(btih)
    try:
        raw = path.read_bytes()
    except OSError:
        return None
    if hashlib.sha1(raw).hexdigest() == btih:
        return raw
    path.unlink(missing_ok=True)  # Damaged: fetch it again
    return None


def save_info(btih: str, ti: Any) -> None:
    path = info_path(btih)
    try:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(ti.info_section())
        tmp.replace(path)
    except OSError as exc:
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Could not save description: {exc}", flush=True)


def extract_layout_from_ti(ti: Any) -> Optional[Tuple[int, List[int]]]:
    try:
        piece_len = int(ti.piece_length())
        if piece_len <= 0:
            return None
        fs = ti.files()
        n_files = fs.num_files()
        pad_flag = getattr(lt.file_storage, "flag_pad_file", 0)
        file_lengths: List[int] = []
        for i in range(n_files):
            ln = int(fs.file_size(i))
            path = str(fs.file_path(i))
            flags = int(fs.file_flags(i)) if pad_flag else 0
            is_pad = bool(flags & pad_flag) or "/.pad/" in path or path.startswith(".pad/") or "_____padding_file_" in path
            file_lengths.append(-ln if is_pad else ln)
        return piece_len, file_lengths
    except Exception:
        return None


def compute_book_health(piece_length: int, file_lengths: List[int], counts: List[int]) -> Tuple[int, int, int]:
    """Maps per-piece copy counts across exact file byte-ranges -> (books_ge3, books_ge1, books_broken)."""
    n_pieces = len(counts)
    ge3 = ge1 = broken = offset = 0
    for flen in file_lengths:
        if flen < 0:
            offset += -flen
            continue
        if flen == 0:
            continue
        if n_pieces == 0:
            broken += 1
            offset += flen
            continue
        p_start = offset // piece_length
        p_end = (offset + flen - 1) // piece_length
        offset += flen
        if p_start >= n_pieces:
            broken += 1
            continue
        min_c = min(counts[p_start : min(p_end, n_pieces - 1) + 1])
        if min_c >= 3:
            ge3 += 1
            ge1 += 1
        elif min_c >= 1:
            ge1 += 1
        else:
            broken += 1
    return ge3, ge1, broken


def create_session(fetch: bool = False) -> lt.session:
    """The main session can't send or request torrent descriptions (no ut_metadata extension).
    The fetch session can; it only handles torrents whose description isn't saved yet."""
    DUMMY_SAVE_DIR.mkdir(parents=True, exist_ok=True)
    port = LISTEN_PORT + (1 if fetch else 0)
    settings = {
        "user_agent": "aa-micro-scanner/5.0",
        "listen_interfaces": f"0.0.0.0:{port},[::]:{port}",
        "enable_dht": not fetch,  # The main session looks peers up for both
        "dht_upload_rate_limit": DHT_UPLOAD_RATE_LIMIT,
        "enable_lsd": False,
        "enable_upnp": ENABLE_UPNP,
        "enable_natpmp": ENABLE_UPNP,
        "enable_outgoing_utp": True,
        "enable_incoming_utp": True,
        "enable_outgoing_tcp": True,
        "enable_incoming_tcp": True,
        "out_enc_policy": lt.enc_policy.enabled,
        "in_enc_policy": lt.enc_policy.enabled,
        "allowed_enc_level": lt.enc_level.both,
        "prefer_rc4": False,
        "connections_limit": MAX_GLOBAL_CONNECTIONS,
        "connection_speed": CONNECTION_SPEED,
        # Default True hangs up on seeds as soon as metadata arrives (we want no pieces),
        # so they would vanish from piece_availability() before being counted.
        "close_redundant_connections": False,
        "allow_multiple_connections_per_ip": False,
        "dht_bootstrap_nodes": (
            "router.bittorrent.com:6881,"
            "dht.transmissionbt.com:6881,"
            "router.utorrent.com:6881,"
            "dht.libtorrent.org:25401"
        ),
        "active_downloads": -1,
        "active_seeds": -1,
        "active_limit": CONCURRENT_TORRENTS + 4,
        "download_rate_limit": 0,
        "upload_rate_limit": UPLOAD_RATE_LIMIT,  # Protocol messages only: there is never any payload to upload
        "rate_limit_ip_overhead": False,
        "alert_mask": lt.alert.category_t.error_notification | lt.alert.category_t.dht_operation_notification,
        "alert_queue_size": 10000,
    }
    if fetch:
        settings["alert_mask"] = lt.alert.category_t.error_notification | lt.alert.category_t.peer_log_notification
        return lt.session(settings, lt.session_flags_t.add_default_plugins)
    ses = lt.session(settings, 0)
    ses.add_extension("ut_pex")
    if DHT_STATE_FILE.exists():
        try:
            raw = DHT_STATE_FILE.read_bytes()
            ses.load_state(lt.bdecode(raw))
        except Exception:
            pass
    return ses


class DhtWatch:
    """Spots a DHT that collapsed mid-run (e.g. after the host's network restarts). libtorrent doesn't
    recover from that by itself, and scans then reach almost nobody."""

    def __init__(self) -> None:
        self.peak = 0
        self.low_since: Optional[float] = None

    def lost(self, nodes: int, now: float) -> bool:
        self.peak = max(self.peak, nodes)
        if self.peak < DHT_HEALTHY_NODES or nodes >= self.peak * DHT_LOST_SHARE:
            self.low_since = None
            return False
        if self.low_since is None:
            self.low_since = now
        return now - self.low_since >= DHT_LOST_SEC


def save_dht_state(ses: lt.session) -> None:
    try:
        state = ses.save_state(lt.save_state_flags_t.save_dht_state)
        DHT_STATE_FILE.write_bytes(lt.bencode(state))
    except Exception:
        pass


@dataclass
class Node:
    client: str = ""
    seen_at: float = 0.0
    held: bool = False
    empty_in: Set[str] = field(default_factory=set)
    full_in: Set[str] = field(default_factory=set)
    full_unlisted: Set[str] = field(default_factory=set)  # full_in, where the tracker lists 0 seeders


class NodeBook:
    """Rates nodes by behaviour across swarms. Addresses stay in memory and are never logged or sent."""

    def __init__(self) -> None:
        self.nodes: Dict[str, Node] = {}

    def note(self, ip: str, client: str, btih: str, tier: str, progress: Optional[float], full: bool) -> str:
        """progress is None while the node's pieces can't be read. Returns "ok", "bot" or "suspect"."""
        n = self.nodes.get(ip)
        if n is None:
            n = self.nodes[ip] = Node()
        n.client = client or n.client
        n.seen_at = time.monotonic()
        if full:
            n.held = True
            n.full_in.add(btih)
            if tier == "dead":
                n.full_unlisted.add(btih)
        elif progress:
            n.held = True
        elif progress is not None:
            n.empty_in.add(btih)
        return self.rate(n)

    @staticmethod
    def rate(n: Node) -> str:
        if n.client.startswith(BOT_CLIENTS):
            return "bot"
        # A real seeder that announces itself has most of its torrents listed as seeded
        if len(n.full_unlisted) >= SUSPECT_MIN_TORRENTS and 2 * len(n.full_unlisted) >= len(n.full_in):
            return "suspect"
        if not n.held and len(n.empty_in) >= BOT_MIN_TORRENTS:
            return "bot"
        return "ok"

    def expire(self) -> None:
        cut = time.monotonic() - RATING_TTL_SEC
        self.nodes = {ip: n for ip, n in self.nodes.items() if n.seen_at >= cut}

    def summary(self) -> str:
        rated = [(self.rate(n), n) for n in self.nodes.values()]
        bots = [n for r, n in rated if r == "bot"]
        suspects = sorted((n for r, n in rated if r == "suspect"), key=lambda n: -len(n.full_unlisted))
        named = sum(n.client.startswith(BOT_CLIENTS) for n in bots)
        top = ", ".join(f"{n.client[:24]!r} {len(n.full_unlisted)}/{len(n.full_in)}" for n in suspects[:5])
        return (
            f"nodes={len(rated)} bots={len(bots)} ({named} by name) suspects={len(suspects)}"
            + (f" [client unlisted/claimed: {top}]" if top else "")
        )


NODES = NodeBook()


@dataclass
class ActiveScan:
    btih: str
    tier: str
    handle: Any
    added_at: float
    ses: Any = None
    fetching: bool = False
    info: Optional[bytes] = None      # Saved description, handed to libtorrent after connecting
    connected_at: Optional[float] = None
    layout: Optional[Tuple[int, List[int]]] = None
    metadata_saved: bool = False
    best_peers: int = 0
    best_dht_peers: int = 0
    best_full_seeders: int = 0
    best_bf_max: Optional[int] = None
    best_ge3_pct: Optional[int] = None
    best_ge1_pct: Optional[int] = None
    best_min_copies: Optional[int] = None
    best_counts: Optional[List[int]] = None
    seen_peer_ips: Set[str] = field(default_factory=set)
    utp_peers: int = 0
    enc_peers: int = 0
    lookups: int = 1
    fed_peers: Set[Any] = field(default_factory=set)
    bots: Set[str] = field(default_factory=set)
    suspects: Set[str] = field(default_factory=set)
    empty_ips: Set[str] = field(default_factory=set)    # Said they don't have the description, so hold nothing
    reached_empty: Set[str] = field(default_factory=set)  # Those of them that count as people, not bots
    described: bool = False                             # Someone has the description, we just didn't get it


def note_descriptions(fetch_ses: lt.session, active: Dict[str, ActiveScan]) -> None:
    """Peers state the description's size when they connect. One that can share descriptions but states no size
    doesn't have it, and without it can't hold any of the data. libtorrent only shows this in its peer log."""
    for a in fetch_ses.pop_alerts():
        if not isinstance(a, lt.peer_log_alert):
            continue
        msg = a.message()
        if "<== EXTENDED_HANDSHAKE" not in msg or "ut_metadata" not in msg or not a.handle.is_valid():
            continue
        scan = active.get(str(a.handle.info_hash()).lower())
        if scan is None:
            continue
        size = re.search(r"'metadata_size': *(\d+)", msg)
        if size and int(size.group(1)) > 0:
            scan.described = True
        else:
            scan.empty_ips.add(a.ip[0])


def block_ip(sessions: Tuple[Any, ...], ip: str) -> None:
    for ses in sessions:
        flt = ses.get_ip_filter()
        flt.add_rule(ip, ip, 1)
        ses.set_ip_filter(flt)


def sample_active(sessions: Tuple[Any, ...], scan: ActiveScan) -> Tuple[int, int]:
    """Updates scan's best observed snapshot; returns (current_list_peers, current_connected)."""
    h = scan.handle
    if not h.is_valid():
        return 0, 0
    s = h.status()
    scan.best_dht_peers = max(scan.best_dht_peers, int(s.list_peers or 0), int(s.num_peers or 0))

    if s.has_metadata and not scan.metadata_saved:
        ti = h.torrent_file()
        # Immediately zero all piece priorities + enforce upload_mode so zero bytes download
        try:
            h.set_flags(lt.torrent_flags.upload_mode)
            h.prioritize_pieces([0] * ti.num_pieces())
        except Exception:
            pass
        if scan.layout is None:
            got = extract_layout_from_ti(ti)
            if got is not None:
                scan.layout = got
                save_cached_layout(scan.btih, got[0], got[1])
        if scan.fetching:
            save_info(scan.btih, ti)
        scan.metadata_saved = True

    peers = h.get_peer_info()
    connected = []
    utp_cnt = 0
    enc_cnt = 0
    full_seeders = 0
    block_ips: List[str] = []
    fake_full = 0
    bf_max: Optional[int] = None
    for p in peers:
        flags = p.flags
        if (flags & p.connecting) or (flags & p.handshake):
            continue
        is_full = bool(flags & p.seed) or p.progress >= 1.0
        ip = p.ip[0]
        client = p.client.decode("utf-8", "replace")
        if client.startswith(FAKE_SEED_CLIENTS):
            if is_full:
                fake_full += 1
                block_ips.append(ip)
            continue
        readable = float(p.progress) if s.has_metadata else 0.0 if ip in scan.empty_ips and not is_full else None
        rating = NODES.note(ip, client, scan.btih, scan.tier, readable, is_full)
        if rating == "bot":
            scan.bots.add(ip)
            if client.startswith(BOT_CLIENTS):
                block_ips.append(ip)
            continue
        if rating == "suspect" and is_full:
            scan.suspects.add(ip)
            fake_full += 1
            continue
        connected.append(p)
        scan.seen_peer_ips.add(f"{p.ip[0]}:{p.ip[1]}")
        if hasattr(p, "utp_socket") and (flags & p.utp_socket):
            utp_cnt += 1
        if (hasattr(p, "rc4_encrypted") and (flags & p.rc4_encrypted)) or (
            hasattr(p, "plaintext_encrypted") and (flags & p.plaintext_encrypted)
        ):
            enc_cnt += 1
        if is_full:
            full_seeders += 1
            pct = 100
        elif not s.has_metadata and ip in scan.empty_ips:
            scan.reached_empty.add(ip)
            continue
        elif not s.has_metadata:
            continue  # Bitfield can't be read yet: unknown, not 0%
        else:
            pct = min(99, max(0, int(round(float(p.progress) * 100.0))))
        bf_max = pct if bf_max is None else max(bf_max, pct)

    n_conn = len(connected)
    # With the description from the start we would connect as "upload only", and seeds hang up on that
    if scan.info is not None and n_conn > 0:
        now = time.monotonic()
        if scan.connected_at is None:
            scan.connected_at = now
        if now - scan.connected_at >= INFO_DELAY_SEC or now - scan.added_at >= TIER_BUDGETS[scan.tier][0] - INFO_DELAY_SEC:
            h.set_metadata(scan.info)
            scan.info = None
    scan.utp_peers = max(scan.utp_peers, utp_cnt)
    scan.enc_peers = max(scan.enc_peers, enc_cnt)
    scan.best_full_seeders = max(scan.best_full_seeders, full_seeders)
    if bf_max is not None:
        scan.best_bf_max = bf_max if scan.best_bf_max is None else max(scan.best_bf_max, bf_max)

    if n_conn >= scan.best_peers and n_conn > 0:
        avail = h.piece_availability() if s.has_metadata else []
        if avail and len(avail) > 0:
            if fake_full:
                avail = [max(0, c - fake_full) for c in avail]
            n_p = len(avail)
            ge3 = sum(1 for c in avail if c >= 3)
            ge1 = sum(1 for c in avail if c >= 1)
            scan.best_peers = n_conn
            scan.best_ge3_pct = 100 if ge3 == n_p else min(99, int(round(ge3 * 100.0 / n_p)))
            scan.best_ge1_pct = 100 if ge1 == n_p else min(99, int(round(ge1 * 100.0 / n_p)))
            scan.best_min_copies = min(avail)
            scan.best_counts = list(avail)
        elif scan.best_counts is None and full_seeders > 0:
            scan.best_peers = n_conn
            scan.best_ge1_pct = 100
            scan.best_ge3_pct = 100 if full_seeders >= 3 else 0
            scan.best_min_copies = full_seeders

    for ip in block_ips:
        block_ip(sessions, ip)

    return int(s.list_peers or 0), n_conn


def finalize_scan(scan: ActiveScan) -> Dict[str, Any]:
    # Peers seen holding everything are a floor for every piece, even if they left early
    floor = scan.best_full_seeders
    if floor > 0:
        scan.best_peers = max(scan.best_peers, floor)
        if scan.best_counts is not None:
            scan.best_counts = [max(c, floor) for c in scan.best_counts]
            ge3 = sum(1 for c in scan.best_counts if c >= 3)
            n_p = len(scan.best_counts)
            scan.best_ge3_pct = 100 if ge3 == n_p else min(99, int(round(ge3 * 100.0 / n_p)))
            scan.best_min_copies = min(scan.best_counts)
        else:
            scan.best_ge3_pct = 100 if floor >= 3 else 0
            scan.best_min_copies = floor
        scan.best_ge1_pct = 100
    elif scan.best_ge1_pct is None and scan.reached_empty and not scan.described and not scan.metadata_saved:
        # Nobody reached even has the description: measured, and nothing is there
        scan.best_peers = len(scan.reached_empty)
        scan.best_bf_max = scan.best_ge1_pct = scan.best_ge3_pct = scan.best_min_copies = 0

    books_ge3 = books_ge1 = books_broken = None
    if scan.layout is not None and scan.best_peers > 0:
        if scan.best_counts is not None:
            books_ge3, books_ge1, books_broken = compute_book_health(
                scan.layout[0], scan.layout[1], scan.best_counts
            )
        elif scan.best_ge1_pct == 100:
            n_books = sum(1 for x in scan.layout[1] if x > 0)
            books_ge1 = n_books
            books_ge3 = n_books if (scan.best_ge3_pct == 100) else 0
            books_broken = 0

    copies = None
    if scan.best_counts and scan.best_peers > 0:
        copies = [0, 0, 0, 0]
        for c in scan.best_counts:
            copies[max(0, min(c, 3))] += 1

    dht_peers = max(scan.best_dht_peers, len(scan.seen_peer_ips))
    return {
        "copies": copies,  # Pieces with 0, 1, 2 and 3+ copies seen
        "scanned_ms": int(time.time() * 1000),
        "btih": scan.btih,
        "tier": scan.tier,
        "utp": scan.utp_peers,
        "enc": scan.enc_peers,
        "fetched": int(scan.fetching and scan.metadata_saved),
        "bots": len(scan.bots),
        "suspects": len(scan.suspects),
        "dht_peers": dht_peers,
        "bitfield_max_pct": scan.best_bf_max,
        "bitfield_union_pct": scan.best_ge1_pct if scan.best_ge1_pct is not None else scan.best_bf_max,
        "pieces_ge3_pct": scan.best_ge3_pct,
        "pieces_ge1_pct": scan.best_ge1_pct,
        "min_piece_copies": scan.best_min_copies,
        "peers_sampled": scan.best_peers,
        "books_ge3": books_ge3,
        "books_ge1": books_ge1,
        "books_broken": books_broken,
    }


def fetch_priority_queue(token: str) -> List[Tuple[str, str]]:
    seen: Set[str] = set()
    seen_healthy_api = False
    queue: List[Tuple[str, str]] = []
    try:
        req = urllib.request.Request(
            f"{WORKER_URL}/api/scanner-queue",
            headers={
                "Authorization": f"Bearer {token}",
                "User-Agent": "aa-micro-scanner/5.0",
            },
        )
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read())

        dead_pub = list(data.get("dead_pub") or [])
        frag_pub = list(data.get("frag_pub") or [])
        dead_emb = list(data.get("dead_emb") or [])
        frag_emb = list(data.get("frag_emb") or [])
        audit_healthy = list(data.get("audit_healthy") or [])

        # All 0-seeder swarms, embargoed or not
        for h in dead_pub + dead_emb:
            hl = h.lower()
            if hl not in seen:
                seen.add(hl)
                queue.append((hl, "dead"))

        # All fragile (1-2 seeder) swarms
        for h in frag_pub + frag_emb:
            hl = h.lower()
            if hl not in seen:
                seen.add(hl)
                queue.append((hl, "fragile"))

        # Least recently attempted healthy (>=3S) swarms
        if audit_healthy:
            seen_healthy_api = True
            for h in audit_healthy:
                hl = h.lower()
                if hl not in seen:
                    seen.add(hl)
                    queue.append((hl, "audit"))

        # Mix tiers so every swarm gets the same freshness, even if a cycle is cut short
        random.shuffle(queue)
    except Exception as exc:
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] API queue fetch failed ({exc}), using local DB fallback", flush=True)
        if LOCAL_CATALOG_DB.exists():
            conn = sqlite3.connect(LOCAL_CATALOG_DB)
            for (h,) in conn.execute("SELECT btih FROM torrents WHERE obsolete = 0 AND COALESCE(live_seeders,0) = 0").fetchall():
                hl = h.lower()
                if hl not in seen:
                    seen.add(hl)
                    queue.append((hl, "dead"))
            for (h,) in conn.execute("SELECT btih FROM torrents WHERE obsolete = 0 AND live_seeders BETWEEN 1 AND 2").fetchall():
                hl = h.lower()
                if hl not in seen:
                    seen.add(hl)
                    queue.append((hl, "fragile"))
            conn.close()

    if LOCAL_CATALOG_DB.exists() and not seen_healthy_api:
        try:
            conn = sqlite3.connect(LOCAL_CATALOG_DB)
            rows = conn.execute("SELECT btih FROM torrents WHERE obsolete = 0 AND live_seeders >= 3").fetchall()
            conn.close()
            healthy = [r[0].lower() for r in rows if r[0].lower() not in seen]
            random.shuffle(healthy)
            for h in healthy[:150]:
                queue.append((h, "audit"))
        except Exception:
            pass
    return queue


# Used in logs and by the plugin, not sent to the server
LOCAL_FIELDS = ("tier", "utp", "enc", "fetched", "bots", "suspects", "copies", "scanned_ms")
_plugin: Any = None


def load_plugin() -> None:
    global _plugin
    if not PLUGIN_PATH:
        return
    try:
        spec = importlib.util.spec_from_file_location("aa_plugin", PLUGIN_PATH)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.on_results  # Fail here rather than on the first batch
        _plugin = mod
    except Exception as exc:
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Plugin not loaded: {exc}", flush=True)


def push_batch(token: str, batch: List[Dict[str, Any]], dht_nodes: int) -> None:
    if not batch:
        return
    payload_items = [{k: v for k, v in x.items() if k not in LOCAL_FIELDS} for x in batch]
    req = urllib.request.Request(
        f"{WORKER_URL}/api/ingest-dht",
        data=json.dumps({"items": payload_items}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "aa-micro-scanner/5.0",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as r:
        res = json.loads(r.read())
        sampled = sum(1 for x in batch if (x.get("peers_sampled") or 0) > 0)
        tot_peers = sum(x.get("peers_sampled") or 0 for x in batch)
        tot_dht = sum(x.get("dht_peers") or 0 for x in batch)
        tot_utp = sum(x.get("utp") or 0 for x in batch)
        tot_enc = sum(x.get("enc") or 0 for x in batch)
        conf3 = sum(1 for x in batch if (x.get("peers_sampled") or 0) >= 3)
        mapped = sum(1 for x in batch if x.get("books_ge1") is not None)
        tiers = {t: sum(1 for x in batch if x.get("tier") == t) for t in ("dead", "fragile", "audit")}
        t_str = "/".join(f"{k[0].upper()}:{v}" for k, v in tiers.items() if v)
        bots = sum(x.get("bots") or 0 for x in batch)
        only_bots = sum(1 for x in batch if x.get("bots") and not x.get("peers_sampled"))
        print(
            f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Pushed {res.get('updated')} [{t_str}] "
            f"sampled={sampled}/{len(batch)} (peers={tot_peers}, >=3p={conf3}, utp={tot_utp}, enc={tot_enc}, "
            f"dht_p={tot_dht}, mapped={mapped}, fetched={sum(x.get('fetched') or 0 for x in batch)}, bots={bots}, only_bots={only_bots}, dht_nodes={dht_nodes})",
            flush=True,
        )
    if _plugin:
        try:
            _plugin.on_results(batch)
        except Exception as exc:
            print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Plugin error: {exc}", flush=True)


def start_scan(ses: lt.session, fetch_ses: lt.session, btih: str, tier: str) -> ActiveScan:
    # Pure DHT + PEX (NO tracker URL — zero load on OpenTrackr)
    info = load_info(btih)
    if info is None:
        ses = fetch_ses
    params = lt.parse_magnet_uri(f"magnet:?xt=urn:btih:{btih}")
    params.save_path = str(DUMMY_SAVE_DIR)
    params.flags = (
        lt.torrent_flags.upload_mode
        | lt.torrent_flags.update_subscribe
        | lt.torrent_flags.disable_dht  # no announces; see dht_lookup()
    )
    params.flags &= ~lt.torrent_flags.auto_managed
    params.flags &= ~lt.torrent_flags.paused
    h = ses.add_torrent(params)
    h.set_max_connections(MAX_CONN_PER_TORRENT)
    h.set_upload_limit(8 * 1024)
    return ActiveScan(
        btih=btih,
        tier=tier,
        handle=h,
        added_at=time.monotonic(),
        ses=ses,
        fetching=info is None,
        info=info,
        layout=get_cached_layout(btih),
    )


def dht_lookup(ses: lt.session, btih: str) -> None:
    ses.dht_get_peers(lt.sha1_hash(bytes.fromhex(btih)))


def pump_dht_replies(ses: lt.session, active: Dict[str, ActiveScan]) -> None:
    """Feeds get_peers replies to their torrents (and drains the alert queue)."""
    for a in ses.pop_alerts():
        if not isinstance(a, lt.dht_get_peers_reply_alert):
            continue
        scan = active.get(str(a.info_hash).lower())
        if scan is None:
            continue
        for ep in a.peers():
            if len(scan.fed_peers) >= MAX_FED_PEERS:
                break
            if ep in scan.fed_peers:
                continue
            scan.fed_peers.add(ep)
            try:
                scan.handle.connect_peer(ep)
            except Exception:
                pass


def main():
    init_meta_cache()
    load_plugin()
    token = os.environ.get("INGEST_TOKEN", "").strip() or (
        TOKEN_PATH.read_text(encoding="utf-8").strip() if TOKEN_PATH.exists() else ""
    )
    if not token:
        raise SystemExit("Set INGEST_TOKEN env var or create .ingest_token in the repo root.")
    ses = create_session()
    fetch_ses = create_session(fetch=True)
    print(
        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Starting libtorrent Micro-Health Scanner v5.0 "
        f"(lt={lt.__version__}, slots={CONCURRENT_TORRENTS}, max_conn={MAX_GLOBAL_CONNECTIONS}, "
        f"uTP+MSE+IPv6+UPnP, port={LISTEN_PORT}, payload-free)",
        flush=True,
    )

    # Give DHT a few seconds to bootstrap on initial start
    for _ in range(10):
        if not running or ses.status().dht_nodes >= 20:
            break
        time.sleep(1)

    last_state_save = time.monotonic()
    watch = DhtWatch()
    while running:
        started, next_at = time.monotonic(), 0.0
        try:
            queue = fetch_priority_queue(token)
            n_dead = sum(1 for _, t in queue if t == "dead")
            n_frag = sum(1 for _, t in queue if t == "fragile")
            n_aud = sum(1 for _, t in queue if t == "audit")
            print(
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Cycle start: {len(queue)} torrents "
                f"(dead={n_dead}, fragile={n_frag}, audit={n_aud}, dht_nodes={ses.status().dht_nodes})",
                flush=True,
            )

            NODES.expire()
            q_idx = 0
            active: Dict[str, ActiveScan] = {}
            batch: List[Dict[str, Any]] = []
            tokens, last_tick, last_sample = 0.0, time.monotonic(), 0.0

            while running and (q_idx < len(queue) or active):
                pump_dht_replies(ses, active)
                note_descriptions(fetch_ses, active)

                now = time.monotonic()
                tokens = min(LOOKUPS_PER_SEC * 2, tokens + (now - last_tick) * LOOKUPS_PER_SEC)
                last_tick = now

                # Retry lookups for swarms with no connection yet
                for btih, scan in active.items():
                    if tokens < 1:
                        break
                    if scan.lookups == 1 and scan.best_peers == 0 and now - scan.added_at >= LOOKUP_RETRY_AFTER:
                        dht_lookup(ses, btih)
                        scan.lookups = 2
                        tokens -= 1

                # Fill open slots
                while running and tokens >= 1 and len(active) < CONCURRENT_TORRENTS and q_idx < len(queue):
                    btih, tier = queue[q_idx]
                    q_idx += 1
                    try:
                        active[btih] = start_scan(ses, fetch_ses, btih, tier)
                        dht_lookup(ses, btih)
                        tokens -= 1
                    except Exception:
                        pass

                if now - last_sample < SAMPLE_INTERVAL:
                    time.sleep(0.25)
                    continue
                last_sample = now
                if watch.lost(ses.status().dht_nodes, now):
                    # Unsent readings are dropped, and the shrunken DHT state isn't saved
                    raise SystemExit("DHT lost, exiting so the service manager starts a fresh scanner")
                done_keys: List[str] = []
                for btih, scan in active.items():
                    list_p, conn_p = sample_active((ses, fetch_ses), scan)
                    age = now - scan.added_at
                    max_dwell, empty_skip = TIER_BUDGETS[scan.tier]
                    early_safe = (
                        age >= MIN_DWELL_EARLY_EXIT
                        and scan.layout is not None
                        and scan.best_full_seeders >= 3
                    )
                    empty_early = age >= empty_skip and list_p == 0 and conn_p == 0 and scan.best_peers == 0
                    if early_safe or empty_early or age >= max_dwell:
                        done_keys.append(btih)

                for btih in done_keys:
                    scan = active.pop(btih)
                    batch.append(finalize_scan(scan))
                    try:
                        scan.ses.remove_torrent(scan.handle, lt.session.delete_files)
                    except Exception:
                        pass

                if len(batch) >= BATCH_PUSH_SIZE:
                    try:
                        push_batch(token, batch, ses.status().dht_nodes)
                    except Exception as exc:
                        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Push error: {exc}", flush=True)
                    batch = []

                if now - last_state_save > 600:
                    save_dht_state(ses)
                    last_state_save = now
                    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Ratings: {NODES.summary()}", flush=True)

                time.sleep(0.25)

            if batch:
                try:
                    push_batch(token, batch, ses.status().dht_nodes)
                except Exception as exc:
                    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Push error: {exc}", flush=True)
            save_dht_state(ses)
            if queue:
                next_at = started + CYCLE_MIN_SEC
                rest = max(CYCLE_PAUSE_SEC, next_at - time.monotonic())
                print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Cycle done, resting {rest / 60:.0f} min", flush=True)
        except Exception as exc:
            print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Error: {exc}", flush=True)

        next_at = max(next_at, time.monotonic() + CYCLE_PAUSE_SEC)
        while running and time.monotonic() < next_at:
            time.sleep(1)

    save_dht_state(ses)


if __name__ == "__main__":
    main()
