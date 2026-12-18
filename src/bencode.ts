export interface ScrapeEntry {
  seeders: number;
  completed: number;
  leechers: number;
}

/**
 * Minimal binary-safe bencode decoder for BitTorrent HTTP /scrape responses.
 * Returns a map of lowercase 40-char hex btih -> { seeders, completed, leechers }.
 */
export function parseScrapeBencode(buf: Uint8Array): Map<string, ScrapeEntry> {
  let pos = 0;

  function readBytes(): Uint8Array {
    let colon = pos;
    while (colon < buf.length && buf[colon] !== 0x3a) colon++; // ':'
    const lenStr = new TextDecoder().decode(buf.subarray(pos, colon));
    const len = parseInt(lenStr, 10);
    const start = colon + 1;
    pos = start + len;
    return buf.subarray(start, pos);
  }

  function readInt(): number {
    pos++; // skip 'i'
    let end = pos;
    while (end < buf.length && buf[end] !== 0x65) end++; // 'e'
    const numStr = new TextDecoder().decode(buf.subarray(pos, end));
    pos = end + 1;
    return parseInt(numStr, 10);
  }

  function decodeAny(): unknown {
    const ch = buf[pos];
    if (ch === 0x69) return readInt(); // 'i'
    if (ch === 0x6c) {
      // 'l'
      pos++;
      const arr: unknown[] = [];
      while (pos < buf.length && buf[pos] !== 0x65) arr.push(decodeAny());
      pos++;
      return arr;
    }
    if (ch === 0x64) {
      // 'd'
      pos++;
      const map = new Map<string, unknown>();
      while (pos < buf.length && buf[pos] !== 0x65) {
        const keyBytes = readBytes();
        const key =
          keyBytes.length === 20
            ? Array.from(keyBytes, (b) => b.toString(16).padStart(2, "0")).join("")
            : new TextDecoder().decode(keyBytes);
        map.set(key, decodeAny());
      }
      pos++;
      return map;
    }
    return readBytes();
  }

  const root = decodeAny();
  const out = new Map<string, ScrapeEntry>();
  if (!(root instanceof Map)) return out;
  const files = root.get("files");
  if (!(files instanceof Map)) return out;

  for (const [btih, val] of files.entries()) {
    if (btih.length === 40 && val instanceof Map) {
      const complete = Number(val.get("complete") ?? 0);
      const downloaded = Number(val.get("downloaded") ?? 0);
      const incomplete = Number(val.get("incomplete") ?? 0);
      out.set(btih.toLowerCase(), {
        seeders: complete,
        completed: downloaded,
        leechers: incomplete,
      });
    }
  }
  return out;
}

export function hexToPercentEncoded(hex: string): string {
  let out = "";
  for (let i = 0; i < hex.length; i += 2) {
    out += "%" + hex.slice(i, i + 2).toLowerCase();
  }
  return out;
}
