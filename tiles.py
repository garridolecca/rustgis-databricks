"""Vector tiles from Databricks rows: a Mapbox Vector Tile (MVT 2.1) pyramid in an MBTiles file, standard library only.

The laketiler idea (Mapbase) on the desktop: the warehouse answers one query, then the tiles are cut here (Web
Mercator, clipped to each tile with a small buffer, snapped to the 4096 grid, which also thins the geometry at low
zoom; points are thinned to one per grid cell with a count). RustGIS draws the MBTiles natively via map.addTiles,
at every zoom, with no web address involved.
"""
import gzip
import json
import math
import os
import sqlite3
import struct

EXTENT = 4096
BUFFER = 64                     # tile units drawn beyond the edge, so strokes don't break at tile seams
POINT_GRID = 16                 # below the top zoom, one point per 16x16 tile units (a 4x4 px cell at 1024 px tiles)
TILE_BUDGET = 1_500_000         # bytes of features (and their value tables) per tile before gzip, ~250 KB gzipped.
                                # RustGIS skipped ~850 KB gzipped tiles and drew 260 KB ones. Filled with the largest
                                # features first, so the shape of the data survives at low zoom.
LIGHT_DISTINCT = 64             # below the top zooms, only attributes with at most this many values are kept


# ---------------------------------------------------------------------------- WKB → lon/lat parts
def parse_wkb(b):
    """[(kind, parts)] where kind is 1 point, 2 line, 3 polygon, and parts are lists of (x, y) coordinate lists:
    point → [[pt]], line → [[pts]], polygon → [[ring], [hole]…]. ISO or EWKB, 2D/Z/M (Z and M dropped)."""
    out = []

    def geom(i):
        bo = "<" if b[i] == 1 else ">"
        t, = struct.unpack_from(bo + "I", b, i + 1)
        i += 5
        if t & 0x20000000:
            i += 4
        z, m = bool(t & 0x80000000), bool(t & 0x40000000)
        t &= 0x0FFFFFFF
        z, m, base = z or t // 1000 in (1, 3), m or t // 1000 in (2, 3), t % 1000
        dims = 2 + z + m

        def pts(i, n):
            res = []
            for _ in range(n):
                x, y = struct.unpack_from(bo + "dd", b, i)
                if math.isfinite(x) and math.isfinite(y):
                    res.append((x, y))
                i += 8 * dims
            return res, i
        if base == 1:
            p, i = pts(i, 1)
            if p:
                out.append((1, [p]))
            return i
        if base == 2:
            n, = struct.unpack_from(bo + "I", b, i)
            p, i = pts(i + 4, n)
            if len(p) >= 2:
                out.append((2, [p]))
            return i
        if base == 3:
            rings, = struct.unpack_from(bo + "I", b, i)
            i += 4
            rs = []
            for _ in range(rings):
                n, = struct.unpack_from(bo + "I", b, i)
                p, i = pts(i + 4, n)
                if len(p) >= 4:
                    rs.append(p)
            if rs:
                out.append((3, rs))
            return i
        if base in (4, 5, 6, 7):
            parts, = struct.unpack_from(bo + "I", b, i)
            i += 4
            for _ in range(parts):
                i = geom(i)
            return i
        raise ValueError(f"WKB type {t}")
    geom(0)
    return out


def merc(lon, lat):
    """lon/lat → Web Mercator world fraction (0..1, y down)."""
    lat = max(min(lat, 85.05112878), -85.05112878)
    x = (lon + 180.0) / 360.0
    s = math.sin(math.radians(lat))
    y = 0.5 - math.log((1 + s) / (1 - s)) / (4 * math.pi)
    return x, y


def zoom_to_fit(bounds, tiles_across=1):
    """The zoom at which the bounds span about `tiles_across` tiles."""
    w, s, e, n = bounds
    (x0, y0), (x1, y1) = merc(w, n), merc(e, s)
    span = max(x1 - x0, y1 - y0, 1e-9)
    return max(0, min(22, int(math.floor(math.log2(tiles_across / span)))))


# ---------------------------------------------------------------------------- clipping (tile units)
def clip_polygon(ring, lo, hi):
    """Sutherland–Hodgman against the square [lo, hi]²."""
    def clip(pts, inside, cross):
        res = []
        if not pts:
            return res
        prev = pts[-1]
        for cur in pts:
            if inside(cur):
                if not inside(prev):
                    res.append(cross(prev, cur))
                res.append(cur)
            elif inside(prev):
                res.append(cross(prev, cur))
            prev = cur
        return res

    def at_x(xv):
        return lambda a, b: (xv, a[1] + (b[1] - a[1]) * (xv - a[0]) / (b[0] - a[0]))

    def at_y(yv):
        return lambda a, b: (a[0] + (b[0] - a[0]) * (yv - a[1]) / (b[1] - a[1]), yv)
    pts = ring[:-1] if ring and ring[0] == ring[-1] else list(ring)
    pts = clip(pts, lambda p: p[0] >= lo, at_x(lo))
    pts = clip(pts, lambda p: p[0] <= hi, at_x(hi))
    pts = clip(pts, lambda p: p[1] >= lo, at_y(lo))
    pts = clip(pts, lambda p: p[1] <= hi, at_y(hi))
    return pts


def clip_line(line, lo, hi):
    """Liang–Barsky per segment, stitched back into runs inside [lo, hi]²."""
    runs, cur = [], []
    for (x0, y0), (x1, y1) in zip(line, line[1:]):
        dx, dy = x1 - x0, y1 - y0
        t0, t1, ok = 0.0, 1.0, True
        for p, qv in ((-dx, x0 - lo), (dx, hi - x0), (-dy, y0 - lo), (dy, hi - y0)):
            if p == 0:
                if qv < 0:
                    ok = False
                    break
            else:
                r = qv / p
                if p < 0:
                    t0 = max(t0, r)
                else:
                    t1 = min(t1, r)
                if t0 > t1:
                    ok = False
                    break
        if not ok:
            if cur:
                runs.append(cur)
                cur = []
            continue
        a = (x0 + t0 * dx, y0 + t0 * dy)
        b = (x0 + t1 * dx, y0 + t1 * dy)
        if not cur:
            cur = [a]
        elif cur[-1] != a:
            runs.append(cur)
            cur = [a]
        cur.append(b)
        if t1 < 1.0:
            runs.append(cur)
            cur = []
    if cur:
        runs.append(cur)
    return runs


# ---------------------------------------------------------------------------- MVT encoding
def _varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _key(field, wire):
    return _varint((field << 3) | wire)


def _bytes(field, data):
    return _key(field, 2) + _varint(len(data)) + data


def _packed(field, ints):
    return _bytes(field, b"".join(_varint(i) for i in ints))


def _zz(n):
    return (n << 1) ^ (n >> 63)


def _cmd(c, count):
    return (c & 7) | (count << 3)


def _dedupe(pts):
    out = []
    for p in pts:
        if not out or out[-1] != p:
            out.append(p)
    return out


def _area2(ring):
    return sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(ring, ring[1:] + ring[:1]))


def encode_geometry(kind, parts):
    """MVT geometry commands for integer tile-unit parts; None when nothing is left to draw."""
    cmds, cx, cy = [], 0, 0

    def move(points, close=False):
        nonlocal cx, cy
        x, y = points[0]
        cmds.extend((_cmd(1, 1), _zz(x - cx), _zz(y - cy)))
        cx, cy = x, y
        rest = points[1:]
        if rest:
            cmds.append(_cmd(2, len(rest)))
            for x, y in rest:
                cmds.extend((_zz(x - cx), _zz(y - cy)))
                cx, cy = x, y
        if close:
            cmds.append(_cmd(7, 1))
    if kind == 1:
        pts = [p[0] for p in parts]
        cmds.append(_cmd(1, len(pts)))
        for x, y in pts:
            cmds.extend((_zz(x - cx), _zz(y - cy)))
            cx, cy = x, y
    elif kind == 2:
        for line in parts:
            move(line)
    else:
        for poly in parts:                         # [[outer], [hole]…], each ring without the closing point
            for k, ring in enumerate(poly):
                a = _area2(ring)
                if (k == 0) == (a < 0):            # MVT: outer rings positive area (y down), holes negative
                    ring = ring[::-1]
                move(ring, close=True)
    return cmds or None


class _Layer:
    def __init__(self, name):
        self.name, self.keys, self.values, self.features = name, {}, {}, []
        self.size, self.sized = 0, set()          # bytes so far (features + value and key tables)

    def tag(self, k, v):
        ki = self.keys.setdefault(k, len(self.keys))
        if isinstance(v, bool):
            enc = _key(7, 0) + _varint(int(v))
        elif isinstance(v, int) and -(1 << 63) <= v < (1 << 63):
            enc = _key(6, 0) + _varint(_zz(v))
        elif isinstance(v, (int, float)):
            enc = _key(3, 1) + struct.pack("<d", float(v))
        else:
            enc = _bytes(1, str(v)[:500].encode("utf-8"))
        if enc not in self.values:
            self.values[enc] = len(self.values)
            self.size += len(enc) + 2
        if k not in self.sized:
            self.sized.add(k)
            self.size += len(k) + 2
        return ki, self.values[enc]

    def add(self, kind, geometry, props):
        tags = []
        for k, v in props.items():
            if v is None or (isinstance(v, float) and not math.isfinite(v)):
                continue
            tags.extend(self.tag(k, v))
        f = _packed(2, tags) if tags else b""
        f += _key(3, 0) + _varint(kind) + _packed(4, geometry)
        self.features.append(f)
        self.size += len(f) + 3
        return self.size

    def encode(self):
        body = _key(15, 0) + _varint(2) + _bytes(1, self.name.encode("utf-8"))
        body += b"".join(_bytes(2, f) for f in self.features)
        body += b"".join(_bytes(3, k.encode("utf-8")) for k in sorted(self.keys, key=self.keys.get))
        body += b"".join(_bytes(4, v) for v in sorted(self.values, key=self.values.get))
        body += _key(5, 0) + _varint(EXTENT)
        return _bytes(3, body)


# ---------------------------------------------------------------------------- the pyramid
def prepare(features):
    """WKB features → [(kind, parts in world fractions, bbox, props)] (done once for every zoom)."""
    out = []
    for f in features:
        try:
            geoms = parse_wkb(f["wkb"])
        except Exception:
            continue
        for kind, parts in geoms:
            wp = [[merc(x, y) for x, y in p] for p in parts]
            xs = [x for p in wp for x, _ in p]
            ys = [y for p in wp for _, y in p]
            out.append((kind, wp, (min(xs), min(ys), max(xs), max(ys)), f["properties"]))
    return out


def light_keys(prepared):
    """Attributes cheap enough for overview tiles: low-cardinality ones (road_class, a status), not ids, names or
    measurements that differ on every feature (each distinct value costs bytes in every tile)."""
    seen, heavy = {}, set()
    for _, _, _, props in prepared:
        for k, v in props.items():
            if k in heavy or v is None:
                continue
            vals = seen.setdefault(k, set())
            vals.add(v)
            if len(vals) > LIGHT_DISTINCT:
                heavy.add(k)
    return set(seen) - heavy


def tiles_for_zoom(prepared, z, layer, top, keep=None):
    """{(x, y): encoded tile} for one zoom. `keep`: the attribute names to write (None: all)."""
    n = 1 << z
    scale = n * EXTENT
    lo, hi = -BUFFER, EXTENT + BUFFER
    per_tile = {}
    for kind, wp, (x0, y0, x1, y1), props in prepared:
        bx = BUFFER / EXTENT
        tx0, ty0 = max(int(math.floor(x0 * n - bx)), 0), max(int(math.floor(y0 * n - bx)), 0)
        tx1, ty1 = min(int(math.floor(x1 * n + bx)), n - 1), min(int(math.floor(y1 * n + bx)), n - 1)
        if kind != 1 and (x1 - x0) * scale < 1 and (y1 - y0) * scale < 1:
            continue                                   # smaller than a tile unit here: nothing to draw
        for tx in range(tx0, tx1 + 1):
            for ty in range(ty0, ty1 + 1):
                ox, oy = tx * EXTENT, ty * EXTENT
                local = [[(x * scale - ox, y * scale - oy) for x, y in p] for p in wp]
                inside = all(lo <= x <= hi and lo <= y <= hi for p in local for x, y in p)
                if kind == 1:
                    parts = [[(round(x), round(y))] for p in local for x, y in p if lo <= x <= hi and lo <= y <= hi]
                elif kind == 2:
                    runs = local if inside else [r for p in local for r in clip_line(p, lo, hi)]
                    parts = [d for d in (_dedupe([(round(x), round(y)) for x, y in r]) for r in runs) if len(d) >= 2]
                else:
                    rings = []
                    for k, ring in enumerate(local):
                        r = ring if inside else clip_polygon(ring, lo, hi)
                        r = _dedupe([(round(x), round(y)) for x, y in r])
                        if len(r) > 1 and r[0] == r[-1]:
                            r = r[:-1]
                        if len(r) >= 3 and _area2(r) != 0:
                            rings.append(r)
                        elif k == 0:
                            break                       # no outer ring left: no polygon
                    parts = [rings] if rings and len(local[0]) else []
                if parts:
                    if keep is not None:
                        props = {k: v for k, v in props.items() if k in keep}
                    per_tile.setdefault((tx, ty), []).append((kind, parts, props, (x1 - x0) + (y1 - y0)))
    out = {}
    for key, feats in per_tile.items():
        L = _Layer(layer)
        if not top:                                     # thin points below the top zoom: one per grid cell, with a count
            cells, rest = {}, []
            for kind, parts, props, size in feats:
                if kind != 1:
                    rest.append((kind, parts, props, size))
                    continue
                for p in parts:
                    c = (p[0][0] // POINT_GRID, p[0][1] // POINT_GRID)
                    if c in cells:
                        cells[c][2]["point_count"] += 1
                    else:
                        cells[c] = (1, [p], {**props, "point_count": 1}, 0.0)
            feats = rest + list(cells.values())
        feats.sort(key=lambda f: -f[3])                    # the largest lines and polygons first (points: 0, last)
        for kind, parts, props, _ in feats:
            g = encode_geometry(kind, parts)
            if g and L.add(kind, g, props) >= TILE_BUDGET:
                break
        if L.features:
            out[key] = gzip.compress(L.encode(), compresslevel=6)
    return out


MAX_TILES_PER_ZOOM = 60_000


def tiles_spanned(prepared, z):
    """About how many tiles the features touch at zoom z (each feature's own box, so sparse data counts little)."""
    n, seen = 1 << z, set()
    for _, _, (x0, y0, x1, y1), _ in prepared:
        for tx in range(int(x0 * n), min(int(x1 * n), n - 1) + 1):
            for ty in range(int(y0 * n), min(int(y1 * n), n - 1) + 1):
                seen.add((tx, ty))
                if len(seen) > MAX_TILES_PER_ZOOM:
                    return len(seen)
    return len(seen)


def write_mbtiles(path, features, layer, minzoom=None, maxzoom=None, name=None, progress=None):
    """Cut `features` ({"wkb", "properties"}) into an MBTiles pyramid. Returns a summary dict."""
    prepared = prepare(features)
    if not prepared:
        raise ValueError("No geometry to tile.")
    xs0 = min(p[2][0] for p in prepared)
    ys0 = min(p[2][1] for p in prepared)
    xs1 = max(p[2][2] for p in prepared)
    ys1 = max(p[2][3] for p in prepared)
    west, east = xs0 * 360 - 180, xs1 * 360 - 180
    north = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * ys0))))
    south = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * ys1))))
    bounds = [west, south, east, north]
    fit = zoom_to_fit(bounds)
    minzoom = max(0, fit - 1) if minzoom is None else max(0, min(22, int(minzoom)))
    maxzoom = min(16, fit + 7) if maxzoom is None else max(0, min(22, int(maxzoom)))
    maxzoom = max(maxzoom, minzoom)
    while maxzoom > minzoom and tiles_spanned(prepared, maxzoom) > MAX_TILES_PER_ZOOM:
        maxzoom -= 1                              # keep the pyramid (and the time it takes) bounded
    tmp = path + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    con = sqlite3.connect(tmp)
    con.execute("CREATE TABLE metadata (name TEXT, value TEXT)")
    con.execute("CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB)")
    total, nbytes = 0, 0
    light = light_keys(prepared)
    for z in range(minzoom, maxzoom + 1):
        if progress:
            progress(z, minzoom, maxzoom)
        tiles = tiles_for_zoom(prepared, z, layer, top=(z == maxzoom), keep=None if z >= maxzoom - 1 else light)
        con.executemany("INSERT INTO tiles VALUES (?, ?, ?, ?)",
                        [(z, x, (1 << z) - 1 - y, sqlite3.Binary(d)) for (x, y), d in tiles.items()])
        total += len(tiles)
        nbytes += sum(len(d) for d in tiles.values())
    con.execute("CREATE UNIQUE INDEX tile_index ON tiles (zoom_level, tile_column, tile_row)")
    fields = {}
    for _, _, _, props in prepared[:1000]:
        for k, v in props.items():
            fields.setdefault(k, "Number" if isinstance(v, (int, float)) and not isinstance(v, bool) else
                              "Boolean" if isinstance(v, bool) else "String")
    fields.setdefault("point_count", "Number")
    meta = {"name": name or layer, "format": "pbf", "type": "overlay", "version": "1",
            "minzoom": str(minzoom), "maxzoom": str(maxzoom), "bounds": ",".join(f"{v:.6f}" for v in bounds),
            "center": f"{(west + east) / 2:.6f},{(south + north) / 2:.6f},{min(maxzoom, fit + 1)}",
            "description": "Vector tiles cut from Databricks by the databricks-sql RustGIS plugin",
            "json": json.dumps({"vector_layers": [{"id": layer, "fields": fields, "minzoom": minzoom, "maxzoom": maxzoom}]})}
    con.executemany("INSERT INTO metadata VALUES (?, ?)", list(meta.items()))
    con.commit()
    con.close()
    os.replace(tmp, path)
    return {"path": path, "tiles": total, "bytes": nbytes, "minzoom": minzoom, "maxzoom": maxzoom, "bounds": bounds,
            "features": len(prepared)}
