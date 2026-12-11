"""Databricks SQL connector for RustGIS (session process plugin, ABI 1).

RustGIS starts this program once and keeps it running ("session": true). It talks over stdin/stdout, one JSON
object per line (RustGIS docs/plugins.md, "Session plugins"):

  in : {"session": {...}} first, then {"command": request, "id": n}, {"event": "view" | "layers" | ...},
       and replies to our host requests {"ok": value, "id": "c7"} / {"error": "text", "id": "c7"}
  out: {"ok": value, "id": n} answers, {"call": {"op", "params"}, "id": "c7"} host requests, {"progress": "…"}

Three things live here:
  * Tables / SQL: load Unity Catalog tables or any SELECT as layers (fixed parameters, a view or a drawn box).
  * Dynamic layers: a layer whose rows follow the map. After each pan/zoom (debounced) the view box goes into the
    query as ST_INTERSECTS(geom, box); results are rewritten to a local GeoJSON that RustGIS reloads in place,
    so styling is kept. Panning inside what's already loaded doesn't re-query.
  * Genie: a Genie space per selected table (created once, cached). Plain-English questions become SQL that
    Genie runs; the plugin maps the result (geometry, WKT, lon/lat or H3 cells), styles it, and shows Genie's
    answer, its SQL and follow-up ideas.

Sign-in goes through the Databricks SDK and a Databricks CLI profile; the plugin never stores a token.
"""
import collections
import decimal
import itertools
import json
import math
import os
import queue
import re
import sys
import tempfile
import threading
import time
import uuid

VERSION = "0.6.0"
PLUGIN_ID = "databricks-sql"
MAX_ROWS = 200_000
DEFAULT_LIMIT = 10_000     # per view for dynamic layers: a screenful, fast to fetch
PAD = 0.25                 # dynamic layers fetch 25% beyond the view, so small pans don't re-query
DEBOUNCE_S = 0.25          # re-query this long after the map stops moving
RT_PAD, RT_DEBOUNCE_S = 0.10, 0.10   # Lakehouse Real-Time answers a view in ~0.1 s: follow the map closely, fetch less
SLOW_VIEW_S = 0.8          # refreshes slower than this (median) on another warehouse type: suggest a Real-Time one
def _cache_dir():
    """A folder that outlives a restart (the system temp folder is purged), so saved projects find their layers."""
    if sys.platform == "darwin":
        base = os.path.expanduser("~/Library/Caches")
    elif os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or tempfile.gettempdir()
    else:
        base = os.environ.get("XDG_CACHE_HOME") or os.path.expanduser("~/.cache")
    return os.path.join(base, "rustgis-databricks")


CACHE_DIR = _cache_dir()
LAYERS_DIR = os.path.join(CACHE_DIR, "layers")
REGISTRY = os.path.join(CACHE_DIR, "registry.json")    # layer name -> its Databricks source (kept out of settings: 64 KiB cap)
TREE_FILE = os.path.join(CACHE_DIR, "catalog-cache.json")

# ---------------------------------------------------------------------------- session transport
_inbox = queue.Queue()
_pending = []              # commands / events that arrived while we waited for a host reply
_lock = threading.Lock()
_seq = [0]


_EOF = object()             # stdin closed: RustGIS is stopping us


def _reader():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        if isinstance(msg, dict):
            _inbox.put(msg)
    _inbox.put(_EOF)


def send(obj):
    with _lock:
        sys.stdout.write(json.dumps(obj, allow_nan=False) + "\n")
        sys.stdout.flush()


def call(op, params=None, timeout=120):
    _seq[0] += 1
    cid = f"c{_seq[0]}"
    send({"call": {"op": op, "params": params or {}}, "id": cid})
    end = time.time() + timeout
    while True:
        left = end - time.time()
        try:                                     # a reply already queued counts, even past the deadline
            msg = _inbox.get(timeout=left) if left > 0 else _inbox.get_nowait()
        except queue.Empty:
            raise TimeoutError(f"RustGIS didn't answer {op} in {timeout} s")
        if msg is _EOF:
            raise SystemExit(0)
        if msg.get("id") == cid and ("ok" in msg or "error" in msg) and "command" not in msg:
            if "error" in msg:
                raise RuntimeError(msg["error"])
            return msg.get("ok")
        if "command" in msg and op == "plugin.panel" and (msg["command"] or {}).get("id") == "panel-state":
            run_command(msg)         # plugin.panel {refresh} runs our state command: answer it now, or both sides wait
            continue
        _pending.append(msg)


def progress(text):
    send({"progress": text})


_last_note = {"text": None, "at": 0.0}
_warned = set()


def warn_once(key, text):
    """An error note shown once per layer and error, not on every pan."""
    if key not in _warned:
        _warned.add(key)
        notify(text, error=True)


def notify(text, error=False):
    """A status-bar note (never a dialog). The same note within 30 s is dropped, so nothing nags."""
    if text == _last_note["text"] and time.time() - _last_note["at"] < 30:
        return
    _last_note.update(text=text, at=time.time())
    try:
        call("host.notify", {"text": text, "error": error})
    except Exception:
        pass


BIG_KEYS = ("tree", "catalogs", "warehouses", "trees")        # can pass RustGIS's 64 KiB settings cap on a big metastore: kept in a file


def _read_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _write_json(path, value):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(value, f)
    os.replace(tmp, path)


def settings():
    try:
        s = call("host.settings") or {}
    except Exception:
        s = {}
    big = _read_json(TREE_FILE, {})
    for k in BIG_KEYS:
        if k in big:
            s[k] = big[k]
    return s


def save_settings(values):
    big = {k: values.pop(k) for k in list(values) if k in BIG_KEYS}
    if big:
        try:
            _write_json(TREE_FILE, {**_read_json(TREE_FILE, {}), **big})
            values.update({k: None for k in big})       # written: drop older copies kept in the settings
        except Exception as e:
            log(f"Couldn't write the catalog cache: {e}")
    try:
        call("host.setSettings", {"values": values})
    except Exception:
        pass


# ---------------------------------------------------------------------------- Databricks
_cfg_cache = {}


CLI_DIRS = ["/opt/homebrew/bin", "/usr/local/bin", "~/.local/bin", "~/bin", "/usr/bin", "/snap/bin",
            "~/AppData/Local/Microsoft/WinGet/Links", "~/AppData/Local/Programs/databricks", "C:/Program Files/Databricks CLI"]


def find_databricks_cli():
    """Make the Databricks CLI findable. Apps started from the Dock, Finder or Start menu get a short PATH without
    Homebrew's or the user's folders, and OAuth profiles (auth_type databricks-cli) sign in by running the CLI."""
    import shutil
    if shutil.which("databricks"):
        return shutil.which("databricks")
    for d in CLI_DIRS:
        d = os.path.expanduser(d)
        for exe in ("databricks", "databricks.exe"):
            if os.path.isfile(os.path.join(d, exe)):
                os.environ["PATH"] = d + os.pathsep + os.environ.get("PATH", "")
                return os.path.join(d, exe)
    return None


def sdk_config(profile):
    from databricks.sdk.core import Config
    if profile not in _cfg_cache:
        cli = find_databricks_cli()
        try:
            _cfg_cache[profile] = Config(profile=profile)
        except Exception as e:
            msg = str(e).split(" Config:")[0].split(". Config:")[0][:200]
            raise RuntimeError(
                f"Couldn't sign in with the profile '{profile}'. In a terminal, run: databricks auth login --profile {profile}"
                + ("" if cli else " (the Databricks CLI wasn't found either: install it from "
                                  "https://docs.databricks.com/dev-tools/cli/install.html)")
                + f". Details: {msg}") from None
    return _cfg_cache[profile]


CONN = {}                  # profile, warehouse_id: set on the main thread, read by the worker
_tls = threading.local()


def connect(profile, warehouse_id):
    """A new connection (Connect's test). Long-lived ones come from get_conn()."""
    from databricks import sql
    cfg = sdk_config(profile)
    host = cfg.host.replace("https://", "").rstrip("/")
    conn = sql.connect(server_hostname=host, http_path=f"/sql/1.0/warehouses/{warehouse_id}",
                       credentials_provider=lambda: cfg.authenticate, _user_agent_entry=f"rustgis-databricks-plugin/{VERSION}")
    return conn, host


def cli_profiles():
    """Workspace profiles in ~/.databrickscfg (or DATABRICKS_CONFIG_FILE): [(name, host)]. Account profiles are left out."""
    import configparser
    path = os.environ.get("DATABRICKS_CONFIG_FILE") or os.path.expanduser("~/.databrickscfg")
    cp = configparser.ConfigParser(default_section="__no_default__", interpolation=None, strict=False)
    try:
        cp.read(path)
    except Exception:
        return []
    out = []
    for sec in cp.sections():
        host = (cp[sec].get("host") or "").strip()
        if sec != "__settings__" and host and "accounts." not in host:
            out.append((sec, host.replace("https://", "").rstrip("/")))
    return out


def list_warehouses(profile):
    """The profile's SQL warehouses, running ones first: [{id, name, state, label}]."""
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient(config=sdk_config(profile))
    out = []
    for wh in w.warehouses.list():
        state = getattr(wh.state, "value", str(wh.state or "UNKNOWN"))
        wtype = getattr(wh.warehouse_type, "value", wh.warehouse_type) or ""
        kind = ("Real-Time" if str(wtype).upper() == "REALTIME"      # Lakehouse//RT: low-latency reads, via the kernel
                else "Serverless" if wh.enable_serverless_compute else str(wtype).title() or "Classic")
        out.append({"id": wh.id, "name": wh.name, "state": state, "type": str(wtype).upper(),
                    "label": f"{wh.name} · {kind} {wh.cluster_size or ''}".strip() + f" · {state.lower()}"})
    out.sort(key=lambda x: (x["state"] != "RUNNING", x["name"].lower()))
    return out[:1000]


def warm_up_warehouse(profile, wh_id, limit_s=170):
    """Start a stopped warehouse and wait until it runs, telling the user how it's going."""
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient(config=sdk_config(profile))
    t0 = time.time()
    try:
        wh = w.warehouses.get(wh_id)
    except Exception:
        return None                              # can't read it (permissions): let the connection try anyway
    state = getattr(wh.state, "value", "")
    if state == "RUNNING":
        return wh.name
    if state in ("STOPPED", "STOPPING", "DELETED", ""):
        try:
            w.warehouses.start(wh_id)
        except Exception:
            pass
    while time.time() - t0 < limit_s:
        progress(f"Warehouse {wh.name} is starting… {time.time() - t0:.0f} s")
        time.sleep(2)
        wh = w.warehouses.get(wh_id)
        if getattr(wh.state, "value", "") == "RUNNING":
            return wh.name
    raise RuntimeError(f"Warehouse {wh.name} is still starting after {limit_s} s. Try Connect again in a minute.")


def get_conn(reset=False):
    """This thread's warm connection to the current warehouse (opening a session costs ~1 s; reuse it)."""
    key = (CONN.get("profile"), CONN.get("warehouse_id"))
    if not all(key):
        raise RuntimeError("Not connected yet: in the Databricks panel, enter a CLI profile and a warehouse ID, then Connect.")
    c = getattr(_tls, "conn", None)
    if c is not None and getattr(_tls, "key", None) == key and not reset:
        return c, _tls.host
    if c is not None:
        try:
            c.close()
        except Exception:
            pass
        _tls.conn = None
    _tls.conn, _tls.host = connect(*key)
    _tls.key = key
    return _tls.conn, _tls.host


def close_thread_conn():
    """Close this thread's warehouse session (a short-lived thread, like a Genie job, opens its own)."""
    c = getattr(_tls, "conn", None)
    if c is not None:
        try:
            c.close()
        except Exception:
            pass
        _tls.conn = None


class _Pooled:
    """Looks like a connection, but close() keeps the warm session open."""
    def __init__(self, c):
        self._c = c

    def cursor(self):
        return self._c.cursor()

    def close(self):
        pass


def current():
    if not CONN.get("profile"):
        s = settings()
        if not s.get("profile") or not s.get("warehouse_id"):
            raise RuntimeError("Not connected yet: in the Databricks panel, enter a CLI profile and a warehouse ID, then Connect.")
        CONN.update(profile=s["profile"], warehouse_id=s["warehouse_id"], rt=bool(s.get("rt")))
    c, host = get_conn()
    return _Pooled(c), host


def workspace(s=None):
    from databricks.sdk import WorkspaceClient
    s = s or settings()
    return WorkspaceClient(config=sdk_config(s["profile"]))


def q(ident):
    return f"`{ident.replace('`', '``')}`"


def quote_table(name):
    parts = [p.strip("` ") for p in name.split(".")]
    if len(parts) != 3 or not all(parts):
        raise RuntimeError(f"Choose a table: a three-part name, catalog.schema.table (got '{name}').")
    return ".".join(q(p) for p in parts)


def is_geo(dtype):
    return str(dtype).upper().startswith(("GEOMETRY", "GEOGRAPHY"))


def is_num(dtype):
    return str(dtype).upper().split("(")[0] in ("INT", "BIGINT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "LONG")


def map_extent():
    return (call("map.extent") or {}).get("extent")


def view_pad():
    return RT_PAD if CONN.get("rt") else PAD


def debounce_s():
    return RT_DEBOUNCE_S if CONN.get("rt") else DEBOUNCE_S


def pad(b, f=None):
    f = view_pad() if f is None else f
    w, s, e, n = b
    dx, dy = (e - w) * f, (n - s) * f
    return [max(w - dx, -180.0), max(s - dy, -89.9), min(e + dx, 180.0), min(n + dy, 89.9)]


def inside(inner, outer):
    return outer and inner[0] >= outer[0] and inner[1] >= outer[1] and inner[2] <= outer[2] and inner[3] <= outer[3]


def log(text):
    """A line in RustGIS's plugin log (never shown as a dialog). SQL is logged without parameter values."""
    try:
        send({"log": text[:2000]})
    except Exception:
        pass


def execute(cur, sql_text, params=None):
    """Every warehouse query goes through here: values travel as named parameters (:name), never in the text."""
    log("SQL: " + re.sub(r"\s+", " ", sql_text)[:1500] + (f"  params: {sorted(params)}" if params else ""))
    cur.execute(sql_text, params or None)


def sql_skeleton(text, comment=" "):
    """The SQL with every string literal ('…' and "…", with \\ escapes), backtick identifier and comment blanked,
    so checks for ';', keywords and functions see only code. Raises on an unterminated quote or comment."""
    out, i, n = [], 0, len(text or "")
    t = text or ""
    while i < n:
        c = t[i]
        if c in "'\"`":
            j = i + 1
            while j < n:
                if t[j] == "\\" and c != "`":
                    j += 2
                    continue
                if t[j] == c:
                    if j + 1 < n and t[j + 1] == c:     # doubled quote inside
                        j += 2
                        continue
                    break
                j += 1
            if j >= n:
                raise RuntimeError("The SQL has an unterminated quote.")
            out.append(" '' " if c != "`" else " _ident_ ")
            i = j + 1
        elif t.startswith("--", i):
            j = t.find("\n", i)
            out.append(comment)
            i = n if j < 0 else j
        elif t.startswith("/*", i):
            j = t.find("*/", i + 2)
            if j < 0:
                raise RuntimeError("The SQL has an unterminated comment.")
            out.append(comment)
            i = j + 2
        else:
            out.append(c)
            i += 1
    return "".join(out)


def clean_sql(text):
    """A user's or Genie's query, ready to wrap as a sub-select: trimmed, trailing semicolons dropped. Only one
    SELECT (or WITH … SELECT) statement is accepted."""
    text = (text or "").strip()
    while text.endswith(";"):
        text = text[:-1].rstrip()
    body = re.sub(r"^(\s*(--[^\n]*\n|/\*.*?\*/))*", "", text, flags=re.S).lstrip()
    if not re.match(r"(?is)^(select|with)\b", body):
        raise RuntimeError("Only a SELECT (or WITH … SELECT) query can be a layer.")
    bare = sql_skeleton(text)                    # strings, identifiers and comments out, quote-aware
    if ";" in bare:
        raise RuntimeError("Only one SQL statement can be a layer: remove the extra ';'.")
    if CONN.get("rt"):
        bad = rt_unsupported(bare)
        if bad:
            raise RuntimeError(f"Lakehouse Real-Time warehouses don't support {', '.join(bad)}. Pick a Serverless or Pro "
                               "warehouse in the list and Connect, or rewrite the query (for a distance filter, "
                               "ST_DWITHIN or ST_DISTANCESPHERE work everywhere).")
    return text


RT_UNSUPPORTED = ("st_buffer", "st_concavehull", "st_simplify", "st_envelope_agg", "st_union_agg",
                  "h3_tessellateaswkb", "h3_try_tessellateaswkb", "h3_getpentagoncellids")


def rt_unsupported(sql_text):
    """Functions in this (string- and comment-free) SQL that Lakehouse Real-Time warehouses don't run."""
    found = {m.group(1).lower() for m in re.finditer(r"\b([A-Za-z_][\w]*)\s*\(", sql_text or "")}
    return [f.upper() for f in RT_UNSUPPORTED if f in found]


def describe(cur, source_sql):
    execute(cur, f"DESCRIBE QUERY SELECT * FROM {source_sql} AS src")  # nosec B608 - identifiers only, backtick-quoted by q(); values are bound as parameters
    return [(r[0], str(r[1])) for r in cur.fetchall() if r[0] and not r[0].startswith("#")]


class NoGeometry(RuntimeError):
    pass


def geo_expr(cols, geom_col):
    """Pick the geometry column and the expression that gives it in WGS 84."""
    geos = [c for c, t in cols if is_geo(t)]
    if geom_col:
        if geom_col not in geos:
            raise RuntimeError(f"'{geom_col}' is not a GEOMETRY / GEOGRAPHY column here (found: {', '.join(geos) or 'none'}).")
    elif geos:
        geom_col = geos[0]
    else:
        raise NoGeometry("No GEOMETRY or GEOGRAPHY column. Build one in SQL, e.g. ST_POINT(lon, lat) AS geom.")
    dtype = dict(cols)[geom_col].upper()
    g = q(geom_col)
    m = re.search(r"\((\d+)\)", dtype)
    srid = int(m.group(1)) if m else 0
    if dtype.startswith("GEOGRAPHY") or srid == 4326:
        e = g
    elif srid == 0:
        e = f"ST_SETSRID({g}, 4326)"          # SRID 0: treat as lon/lat, so ST_INTERSECTS with a 4326 box is allowed
    else:
        e = f"ST_TRANSFORM({g}, 4326)"
    flt = f"ST_GEOMFROMWKB(ST_ASWKB({g}), 4326)" if dtype.startswith("GEOGRAPHY") else e
    return geom_col, e, flt


SCHEMA = {}                # (source, geom) -> cached plan: columns, geometry expressions, point fast path


def plan(cur, source_sql, geom_col):
    key = (source_sql, geom_col)
    if key in SCHEMA:
        return SCHEMA[key]
    cols = describe(cur, source_sql)
    gcol, e, flt = geo_expr(cols, geom_col)
    names = {c.lower(): c for c, t in cols if is_num(t)}
    lon = next((names[k] for k in ("lon", "lng", "longitude") if k in names), None)
    lat = next((names[k] for k in ("lat", "latitude") if k in names), None)
    fast = None
    if lon and lat:                       # point table with numeric lon/lat: plain range filters let Delta skip files
        try:
            execute(cur, f"SELECT ST_GEOMETRYTYPE({q(gcol)}) FROM {source_sql} AS src WHERE {q(gcol)} IS NOT NULL LIMIT 1")  # nosec B608 - identifiers only, backtick-quoted by q(); values are bound as parameters
            r = cur.fetchone()
            if r and str(r[0]).upper().endswith("POINT"):
                fast = (lon, lat)
        except Exception:
            return (cols, gcol, e, flt, None)    # don't cache a failed probe
    SCHEMA[key] = (cols, gcol, e, flt, fast)
    return SCHEMA[key]


STALE = ("session is closed", "invalid session", "session not found", "connection", "token expired", "expired token",
         "unauthenticated", "401")


def run_query(source_sql, geom_col, build, holder=None, plan_needed=True):
    """Plan the source, build the SQL with build(plan) and run it on this thread's warm connection.
    build returns (sql, params). Returns (names, rows, host, plan). holder (a dict) gets the running cursor, so another thread can cancel it.
    A stale session or token reconnects once."""
    for attempt in (0, 1):
        conn, host = get_conn()
        cur = conn.cursor()
        if holder is not None:
            holder["cursor"] = cur
        try:
            pl = plan(cur, source_sql, geom_col) if plan_needed else None
            execute(cur, *build(pl))
            try:
                tbl = cur.fetchall_arrow()
                names = tbl.column_names
                data = tbl.to_pydict()
                rows = list(zip(*[data[n] for n in names])) if names else []
            except Exception:
                rows = cur.fetchall()
                names = [d[0] for d in cur.description]
            return names, rows, host, pl
        except Exception as ex:
            if attempt == 0 and any(k in str(ex).lower() for k in STALE):
                get_conn(reset=True)
                continue
            raise
        finally:
            try:
                cur.close()
            except Exception:
                pass


def box_filter(pl, bbox):
    """WHERE clause and parameters for a lon/lat box: plain ranges on lon/lat columns when the table has them (Delta
    skips files), else ST_INTERSECTS with the box as WKT. The box's numbers are bound as parameters."""
    if not bbox:
        return "", {}
    _, _, _, flt, fast = pl
    w, s_, ea, n = (float(v) for v in bbox)
    if fast:
        lo, la = (q(c) for c in fast)
        return (f" WHERE {lo} BETWEEN :box_w AND :box_e AND {la} BETWEEN :box_s AND :box_n",
                {"box_w": w, "box_e": ea, "box_s": s_, "box_n": n})
    return (f" WHERE ST_INTERSECTS({flt}, ST_GEOMFROMTEXT(:box_wkt, 4326))",
            {"box_wkt": f"POLYGON(({w} {s_}, {ea} {s_}, {ea} {n}, {w} {n}, {w} {s_}))"})


def to_features(names, rows, wkb):
    gi = names.index("__geojson")
    feats = []
    for r in rows:
        if r[gi] is None:
            continue
        props = {}
        for n, val in zip(names, r):
            if n == "__geojson":
                continue
            if isinstance(val, decimal.Decimal):
                val = float(val)
            elif hasattr(val, "isoformat"):
                val = val.isoformat()          # dates and timestamps as ISO 8601, as GeoPackage DATE / DATETIME expect
            elif val is not None and not isinstance(val, (str, int, float, bool)):
                val = str(val)
            if isinstance(val, float) and not math.isfinite(val):
                val = None                     # NaN / Infinity aren't JSON
            props[n] = val
        if wkb:
            feats.append({"wkb": bytes(r[gi]), "properties": props})
        else:
            feats.append({"type": "Feature", "geometry": json.loads(r[gi]), "properties": props})
    return {"type": "FeatureCollection", "features": feats}


def fetch(source_sql, geom_col, limit, bbox=None, wkb=False, holder=None, columns=None):
    """Rows (optionally inside a lon/lat box). Returns (FeatureCollection, truncated, host, cols);
    with wkb=True features carry WKB in "wkb". `columns`: only these non-geometry columns (a slim refresh)."""
    def build(pl):
        cols, gcol, e, _, _ = pl
        others = ", ".join(q(c) for c, t in cols if c != gcol and not is_geo(t) and (columns is None or c in columns))
        sel = (others + ", " if others else "") + (f"ST_ASWKB({e}) AS __geojson" if wkb else f"ST_ASGEOJSON({e}) AS __geojson")
        where, params = box_filter(pl, bbox)
        return f"SELECT {sel} FROM {source_sql} AS src{where} LIMIT {int(limit)}", params  # nosec B608 - identifiers only, backtick-quoted by q(); values are bound as parameters
    names, rows, host, pl = run_query(source_sql, geom_col, build, holder)
    return to_features(names, rows, wkb), len(rows) >= int(limit), host, pl[0]


# H3 average hexagon edge (km) by resolution; a cell is about sqrt(3) edges wide
H3_EDGE_KM = [1107.71, 418.68, 158.24, 59.81, 22.61, 8.54, 3.23, 1.22, 0.461, 0.174, 0.0659, 0.0249]
H3_ACROSS = 70             # cells across the padded box: ~45 across the view, a few thousand cells in all
H3_MAX_CELLS = 20_000


def h3_res(box, across=H3_ACROSS):
    w, s, e, n = box
    km = max((e - w) * 111.32 * max(math.cos(math.radians((s + n) / 2)), 0.05), (n - s) * 111.32, 1e-6)
    want = km / across                            # by the longer side, so a tall, narrow view doesn't get tiny cells
    return min(range(len(H3_EDGE_KM)), key=lambda r: abs(math.log(1.732 * H3_EDGE_KM[r] / want)))


def fetch_h3(source_sql, geom_col, bbox, res, holder=None):
    """Rows inside the box counted per H3 cell (by each feature's centroid). Returns (FeatureCollection of hexagons
    as WKB, total rows counted)."""
    def build(pl):
        _, _, _, flt, fast = pl
        xy = ", ".join(q(c) for c in fast) if fast else f"ST_X(ST_CENTROID({flt})), ST_Y(ST_CENTROID({flt}))"
        where, params = box_filter(pl, bbox)
        return (f"SELECT h3_cell, n AS `count`, h3_boundaryaswkb(h3_cell) AS __geojson FROM ("  # nosec B608 - see execute()
                f"SELECT h3_longlatash3({xy}, :h3_res) AS h3_cell, count(*) AS n FROM {source_sql} AS src"
                f"{where} GROUP BY 1) WHERE h3_cell IS NOT NULL LIMIT {H3_MAX_CELLS}", {**params, "h3_res": int(res)})
    names, rows, _, _ = run_query(source_sql, geom_col, build, holder)
    fc = to_features(names, rows, wkb=True)
    for f in fc["features"]:
        f["properties"]["h3_cell"] = format(int(f["properties"]["h3_cell"]), "x")   # the usual hex form; BIGINT overflows some readers
    return fc, sum(int(f["properties"]["count"] or 0) for f in fc["features"]), len(rows) >= H3_MAX_CELLS


def load(source_sql, geom_col, name, limit, bbox=None, label=None, zoom=True, time_want=None):
    """Load once: the rows (optionally inside a box) as a layer read from a GeoPackage in the cache, registered with
    its Databricks source, so it can be refreshed in place (styling kept) and found again when the project reopens.
    A source without geometry comes in as a standalone table. Returns (report, cols, name)."""
    t0 = time.time()
    progress("Querying Databricks…")
    try:
        fc, trunc, host, cols = fetch(source_sql, geom_col, limit, bbox, wkb=True)
    except NoGeometry:
        return add_table(source_sql, name, limit, t0)
    return place(name, source_sql, geom_col, fc, cols, trunc, limit, bbox, label, zoom, host, t0, time_want=time_want)


def place(name, source_sql, geom_col, fc, cols, trunc, limit, bbox=None, label=None, zoom=True, host=None, t0=None,
          time_want=None):
    """Main thread: write fetched rows to a registered GeoPackage, add it, style it by its measure, zoom to it.
    With a time column the layer is loaded into memory (RustGIS binds the time slider only to features it holds)."""
    t0 = t0 or time.time()
    tcol = time_column(cols, time_want)
    name = unique_name(name, source_sql, "fixed")
    path = reuse_path(name, source_sql, "fixed", label or name)
    types = gpkg_types(cols)
    b = fc_bounds(fc)
    spec = {"kind": "fixed", "source": source_sql, "geom": geom_col, "limit": limit, "bbox": bbox, "path": path,
            "types": types, "label": label or name, "host": host or (settings().get("host")), "profile": CONN.get("profile"),
            "warehouse_id": CONN.get("warehouse_id"), "time": tcol, "memory": bool(tcol)}
    _write(path, fc, types_hint=types, bounds=b, meta=spec)
    call("layer.addData", {"path": path, "name": name, "stream": not tcol})
    spec["measure"] = measure = style_by_measure(name, cols, fc)
    register(name, spec)
    note = bind_time(name, tcol)
    if zoom:
        zoom_to(name, b)
    return (f"Added '{name}': {len(fc['features']):,} features in {time.time() - t0:.1f} s"
            + (" (row limit reached)." if trunc else ".") + (f" Styled by {measure}." if measure else "") + note), cols, name


def fetch_rows(source_sql, limit):
    """Plain rows of a source without geometry (any thread)."""
    names, rows, _, _ = run_query(source_sql, None, lambda pl: (f"SELECT * FROM {source_sql} AS src LIMIT {int(limit)}", {}),  # nosec B608
                                  plan_needed=False)
    return names, rows


def add_table(source_sql, name, limit, t0=None, rows=None):
    """A result without geometry (a summary, a ranking) as a standalone table: rows to a CSV RustGIS adds as a table."""
    import csv
    t0 = t0 or time.time()
    names, rows = rows or fetch_rows(source_sql, limit)
    os.makedirs(LAYERS_DIR, exist_ok=True)
    path = os.path.join(LAYERS_DIR, re.sub(r"[^\w\-]+", "_", name)[:60] + f"-{uuid.uuid4().hex[:6]}.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(names)
        for r in rows:
            w.writerow([float(v) if isinstance(v, decimal.Decimal) else v for v in r])
    r = call("layer.addData", {"path": path, "name": name}) or {}
    if "table" in r:
        return (f"Added the table '{name}': {len(rows):,} rows in {time.time() - t0:.1f} s (no geometry to map; "
                "open it from the Tables list)."), [], name
    zoom_to(name)                                # RustGIS found WKT or lon/lat in the rows: it's a layer
    return f"Added '{name}': {len(rows):,} features in {time.time() - t0:.1f} s (from the rows' WKT or lon/lat).", [], name


# ---------------------------------------------------------------------------- dynamic layers
LIVE = {}                  # layer name -> {source, geom, limit, path, bbox, truncated}


WGS84_WKT = ('GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],'
             'UNIT["degree",0.0174532925199433],AUTHORITY["EPSG","4326"]]')


def _gpkg_type(v):
    return "INTEGER" if isinstance(v, bool) or isinstance(v, int) else "REAL" if isinstance(v, float) else "TEXT"


RESERVED = {"fid", "geom"}


def wkb_bounds(b):
    """[west, south, east, north] of a WKB geometry (ISO or EWKB, 2D/Z/M), or None."""
    import struct
    out = [math.inf, math.inf, -math.inf, -math.inf]

    def geom(i):
        bo = "<" if b[i] == 1 else ">"
        t, = struct.unpack_from(bo + "I", b, i + 1)
        i += 5
        if t & 0x20000000:                         # EWKB SRID
            i += 4
        z, m = bool(t & 0x80000000), bool(t & 0x40000000)
        t &= 0x0FFFFFFF
        z, m, base = z or t // 1000 in (1, 3), m or t // 1000 in (2, 3), t % 1000
        dims = 2 + z + m

        def pts(i, n):
            for _ in range(n):
                x, y = struct.unpack_from(bo + "dd", b, i)
                if math.isfinite(x) and math.isfinite(y):
                    out[0], out[1], out[2], out[3] = min(out[0], x), min(out[1], y), max(out[2], x), max(out[3], y)
                i += 8 * dims
            return i
        if base == 1:
            return pts(i, 1)
        if base == 2:
            n, = struct.unpack_from(bo + "I", b, i)
            return pts(i + 4, n)
        if base == 3:
            rings, = struct.unpack_from(bo + "I", b, i)
            i += 4
            for _ in range(rings):
                n, = struct.unpack_from(bo + "I", b, i)
                i = pts(i + 4, n)
            return i
        if base in (4, 5, 6, 7):
            parts, = struct.unpack_from(bo + "I", b, i)
            i += 4
            for _ in range(parts):
                i = geom(i)
            return i
        raise ValueError(f"WKB type {t}")
    try:
        geom(0)
    except Exception:
        return None
    return out if out[0] <= out[2] else None


def fc_bounds(fc):
    acc = None
    for f in fc["features"]:
        bb = wkb_bounds(f["wkb"]) if "wkb" in f else None
        if bb:
            acc = bb if acc is None else [min(acc[0], bb[0]), min(acc[1], bb[1]), max(acc[2], bb[2]), max(acc[3], bb[3])]
    return acc


# ---------------------------------------------------------------------------- layer registry
def new_layer_path(label):
    os.makedirs(LAYERS_DIR, exist_ok=True)
    return os.path.join(LAYERS_DIR, re.sub(r"[^\w\-]+", "_", label)[:80] + f"-{uuid.uuid4().hex[:6]}.gpkg")


def registry():
    return _read_json(REGISTRY, {})


def unregister(name):
    reg = registry()
    if reg.pop(name, None) is not None:
        try:
            _write_json(REGISTRY, reg)
        except Exception:
            pass


def register(name, spec):
    """Remember a layer's Databricks source by its name (and inside its GeoPackage), so it can be refreshed and
    re-attached when a saved project opens. Entries whose file is gone are dropped."""
    reg = {k: v for k, v in registry().items() if os.path.exists(v.get("path") or "")}
    reg[name] = {**spec, "at": time.time()}
    if len(reg) > 300:
        reg = dict(sorted(reg.items(), key=lambda kv: kv[1].get("at", 0))[-300:])
    try:
        _write_json(REGISTRY, reg)
    except Exception as e:
        log(f"Couldn't save the layer registry: {e}")


def same_source(entry, source, kind):
    """A registry entry for exactly this query on this warehouse, whose file is still there."""
    return (bool(entry) and source is not None and entry.get("source") == source and entry.get("kind") == kind
            and entry.get("profile") == CONN.get("profile") and entry.get("warehouse_id") == CONN.get("warehouse_id")
            and os.path.exists(entry.get("path") or ""))


def unique_name(base, source=None, kind=None):
    """A free layer name in the open map ('Name 2', 'Name 3'… on a clash), chosen here so the registry stays in step
    with RustGIS. Names are per project: a saved project's layers are adopted again from its own file when it opens
    (adopt_project_layers), so another project using the same name can't take its source away."""
    try:
        have = {l.get("name") for l in call("host.layers") or []}
        have |= {t.get("name") for t in (call("info.project") or {}).get("tileLayers") or [] if isinstance(t, dict)}
    except Exception:
        have = set()
    if base not in have:
        return base
    n = 2
    while f"{base} {n}" in have:
        n += 1
    return f"{base} {n}"


def reuse_path(name, source, kind, label):
    """The registered file of this same source under this name (so every project showing it stays in step), or a new one."""
    e = registry().get(name)
    return e["path"] if same_source(e, source, kind) else new_layer_path(label)


def dq(name):
    """A SQLite identifier: double-quoted, inner quotes doubled."""
    return '"' + str(name).replace('"', '""') + '"'


def _write(path, fc, table="features", types_hint=None, bounds=None, meta=None):
    """Write (or rewrite in place) a one-layer GeoPackage, so RustGIS reads it as a linked source it can reload.
    Stdlib sqlite3 only: GeoPackage geometry = 8-byte GP header (little-endian, no envelope, SRID 4326) + WKB."""
    import sqlite3
    import struct
    feats = fc["features"]
    for f in feats:                             # 'fid' and 'geom' are the GeoPackage's own columns
        for r in RESERVED & set(f["properties"]):
            f["properties"][f"{r}_"] = f["properties"].pop(r)
    hint = types_hint or {}
    keys = list(hint)                           # the source's columns first, so even an empty layer has its fields
    for f in feats:
        for k in f["properties"]:
            if k not in keys:
                keys.append(k)
    types = {k: hint.get(k) or next((_gpkg_type(f["properties"][k]) for f in feats if f["properties"].get(k) is not None), "TEXT")
             for k in keys}
    new = not os.path.exists(path)
    con = sqlite3.connect(path, timeout=10)
    try:
        cur = con.cursor()
        if new:
            cur.execute("PRAGMA application_id = 1196444487")      # 'GPKG'
            cur.execute("PRAGMA user_version = 10300")
            cur.executescript("""
              CREATE TABLE gpkg_spatial_ref_sys (srs_name TEXT NOT NULL, srs_id INTEGER PRIMARY KEY, organization TEXT NOT NULL,
                organization_coordsys_id INTEGER NOT NULL, definition TEXT NOT NULL, description TEXT);
              CREATE TABLE gpkg_contents (table_name TEXT NOT NULL PRIMARY KEY, data_type TEXT NOT NULL, identifier TEXT UNIQUE,
                description TEXT DEFAULT '', last_change DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                min_x DOUBLE, min_y DOUBLE, max_x DOUBLE, max_y DOUBLE, srs_id INTEGER);
              CREATE TABLE gpkg_geometry_columns (table_name TEXT NOT NULL, column_name TEXT NOT NULL, geometry_type_name TEXT NOT NULL,
                srs_id INTEGER NOT NULL, z TINYINT NOT NULL, m TINYINT NOT NULL, PRIMARY KEY (table_name, column_name));""")
            cur.executemany("INSERT INTO gpkg_spatial_ref_sys VALUES (?,?,?,?,?,?)", [
                ("Undefined cartesian SRS", -1, "NONE", -1, "undefined", None),
                ("Undefined geographic SRS", 0, "NONE", 0, "undefined", None),
                ("WGS 84 geodetic", 4326, "EPSG", 4326, WGS84_WKT, "longitude/latitude coordinates in decimal degrees")])
            cols_sql = "".join(f", {dq(k)} {types[k]}" for k in keys)
            cur.execute(f'CREATE TABLE "{table}" (fid INTEGER PRIMARY KEY AUTOINCREMENT, geom BLOB{cols_sql})')
            cur.execute("INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id) VALUES (?, 'features', ?, 4326)", (table, table))
            cur.execute("INSERT INTO gpkg_geometry_columns VALUES (?, 'geom', 'GEOMETRY', 4326, 0, 0)", (table,))
        else:
            have = {r[1] for r in cur.execute(f'PRAGMA table_info("{table}")')}
            for k in keys:
                if k not in have:
                    cur.execute(f'ALTER TABLE "{table}" ADD COLUMN {dq(k)} {types[k]}')  # nosec B608 - local file, quoted names
        head = b"GP" + bytes([0, 0x01]) + struct.pack("<i", 4326)
        # sqlite3 opens the transaction itself; commit() below makes the rewrite atomic
        cur.execute(f'DELETE FROM "{table}"')  # nosec B608 - our own table name
        names = ", ".join(['geom'] + [dq(k) for k in keys])   # keys are already free of reserved names
        marks = ", ".join(["?"] * (len(keys) + 1))
        cur.executemany(f'INSERT INTO "{table}" ({names}) VALUES ({marks})',  # nosec B608 - quoted names, bound values
                        [[head + f["wkb"]] + [f["properties"].get(k) for k in keys] for f in feats])
        cur.execute("UPDATE gpkg_contents SET last_change = strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE table_name = ?", (table,))
        if bounds:
            cur.execute("UPDATE gpkg_contents SET min_x = ?, min_y = ?, max_x = ?, max_y = ? WHERE table_name = ?", (*bounds, table))
        if meta is not None:                    # the layer's Databricks source travels with the file (no credentials)
            cur.execute("CREATE TABLE IF NOT EXISTS rustgis_databricks (key TEXT PRIMARY KEY, value TEXT)")
            cur.execute("INSERT OR REPLACE INTO rustgis_databricks VALUES ('source', ?)",
                        (json.dumps({k: v for k, v in meta.items() if k not in ("path", "dens_path")}),))
        con.commit()
    finally:
        con.close()


class LiveWorker:
    """Runs dynamic-layer queries off the main thread. Latest view wins: a new job for a layer cancels the
    running stale one, and results older than the layer's newest job are dropped.
    A job asks for points; over the row limit (and with H3 on) it counts the view per H3 cell instead. A layer
    shown as H3 cells asks for cells, and goes back to points once the view holds no more rows than the limit."""
    def __init__(self):
        self.jobs = {}                # layer -> newest pending job
        self.cv = threading.Condition()
        self.running = None           # (layer, seq, holder)
        self.results = queue.Queue()
        threading.Thread(target=self._loop, daemon=True).start()

    def submit(self, name, job):
        stale = None
        with self.cv:
            self.jobs[name] = job
            r = self.running
            if r and r[0] == name and r[1] < job["seq"]:
                stale = r[2].get("cursor")
            self.cv.notify()
        if stale is not None:
            try:
                stale.cancel()                  # stop the stale query (outside the lock); the new view is what matters
            except Exception:
                pass

    def _loop(self):
        while True:
            with self.cv:
                while not self.jobs:
                    self.cv.wait()
                name, job = self.jobs.popitem()
                holder = {}
                self.running = (name, job["seq"], holder)
            t0 = time.time()
            out = {"name": name, "seq": job["seq"], "box": job["box"], "res": job["res"], "err": None}
            try:
                out.update(view_query(job, holder))
            except Exception as e:
                out["err"] = e
            out["secs"] = time.time() - t0
            self.results.put(out)
            with self.cv:
                self.running = None


KEY_COL = re.compile(r"(^|_)(id|key|uuid|pk|fid|objectid|code)$", re.I)
LABEL_COL = re.compile(r"(^|_)(name|label|title)$", re.I)


def slim_columns(cols, geom):
    """While panning, a dynamic layer needs only its geometry, a key (to fetch the full row on click), a label and
    the measure it's styled by. None (= every column) when no key column is found, or the table is narrow anyway."""
    plain = [(c, t) for c, t in cols if c != geom and not is_geo(t)]
    if len(plain) <= 4:
        return None
    key = next((c for c, _ in plain if KEY_COL.search(c)), None)
    if not key:
        return None
    label = next((c for c, t in plain if LABEL_COL.search(c) and not is_num(t)), None)
    measure = pick_measure(plain)
    return [c for c in dict.fromkeys([key, label, measure]) if c]


def view_query(job, holder=None):
    """Points for the box, or H3 cells when there are more rows than the limit. Returns {kind, fc, truncated, count}."""
    src, geom, limit, box, res = job["source"], job["geom"], job["limit"], job["box"], job["res"]
    if job["kind"] == "h3" and job["h3"]:
        fc, total, capped = fetch_h3(src, geom, box, res, holder)
        if total > limit:
            return {"kind": "h3", "fc": fc, "truncated": False, "count": total, "capped": capped}
    fc, trunc, _, _ = fetch(src, geom, limit, box, wkb=True, holder=holder, columns=job.get("cols"))
    if trunc and job["h3"]:
        fc, total, capped = fetch_h3(src, geom, box, res, holder)
        return {"kind": "h3", "fc": fc, "truncated": False, "count": total, "capped": capped}
    return {"kind": "points", "fc": fc, "truncated": trunc, "count": len(fc["features"])}


WORKER = None
_SEQ = itertools.count(1)   # global, so a re-added layer never accepts an old layer's in-flight result
EMPTY = {"type": "FeatureCollection", "features": []}
DENSITY_TYPES = {"h3_cell": "TEXT", "count": "INTEGER"}


def worker():
    global WORKER
    if WORKER is None:
        WORKER = LiveWorker()
    return WORKER


def gpkg_types(cols):
    out = {}
    for c, t in cols:
        if is_geo(t):
            continue
        u = str(t).upper()
        k = f"{c}_" if c in RESERVED else c
        base = u.split("(")[0].strip()
        out[k] = ("INTEGER" if base in ("INT", "BIGINT", "SMALLINT", "TINYINT", "LONG", "BOOLEAN")
                  else "REAL" if is_num(t) else "DATE" if base == "DATE"
                  else "DATETIME" if base.startswith("TIMESTAMP") else "TEXT")   # GeoPackage date types: the time slider reads them
    return out


def _reload(name):
    call("layer.reloadData", {"layer": name})


NICE = [n * 10 ** e for e in range(0, 8) for n in (1, 2, 5)]


def density_breaks(fc, k=6):
    """Class bounds of the cells' counts on round numbers (1, 2, 5, 10, 20, 50…), so the legend reads at a glance and a
    colour means the same count wherever you pan at this cell size (styled once per resolution). A layer read in place
    has no features loaded yet when it is styled, so RustGIS can't class it itself: manual bounds it can."""
    vals = sorted(int(f["properties"].get("count") or 0) for f in fc["features"])
    if not vals:
        return [1]
    top = vals[min(len(vals) - 1, int(len(vals) * 0.95))]
    ladder = [n for n in NICE if vals[0] <= n < max(top, 2)] or [max(top, 1)]
    if len(ladder) > k - 1:                          # spread over the range, keeping the first and last
        step = (len(ladder) - 1) / (k - 2)
        ladder = sorted({ladder[round(i * step)] for i in range(k - 1)})
    return ladder


def style_density(L, fc, res):
    try:
        L["dens_breaks"] = breaks = density_breaks(fc)
        call("layer.symbology", {"layer": L["dens"], "type": "graduated", "field": "count", "method": "manual",
                                 "breaks": breaks, "ramp": "Viridis"})
        L["dens_res"] = res
    except Exception:
        pass


def show_density(L, fc, res):
    """Write the H3 cells to the layer's density companion: added the first time, reloaded after. It is restyled
    when the cell size changes (counts per cell scale with it), not on every pan, so colours stay put."""
    _write(L["dens_path"], fc, types_hint=DENSITY_TYPES)
    if not L["dens_added"]:
        call("layer.addData", {"path": L["dens_path"], "name": L["dens"], "stream": True})
        L["dens_added"] = True
        try:
            call("layer.transparency", {"layer": L["dens"], "value": 20})
        except Exception:
            pass
    else:
        try:
            _reload(L["dens"])
        except Exception:                          # the user just removed it: add it again
            L["dens_added"] = False
            return show_density(L, fc, res)
    if L.get("dens_res") != res:
        style_density(L, fc, res)
    L["dens_n"] = len(fc["features"])


def draw_view(name, L, r):
    """Put a view result on the map: points in the layer, or H3 cells in its density companion (the other emptied)."""
    if r["kind"] == "h3":
        show_density(L, r["fc"], r["res"])
        if L["pts_n"]:
            _write(L["path"], EMPTY, types_hint=L["types"])
            _reload(name)
            L["pts_n"] = 0
    else:
        _write(L["path"], r["fc"], types_hint=L["types"])
        _reload(name)
        L["pts_n"] = len(r["fc"]["features"])
        if L["dens_n"]:
            _write(L["dens_path"], EMPTY, types_hint=DENSITY_TYPES)
            try:
                _reload(L["dens"])
            except Exception:
                pass
            L["dens_n"] = 0


def view_note(name, L):
    if L["kind"] == "h3":
        b = L.get("dens_breaks") or []
        legend = (" Colours, rows per cell: " + ", ".join(f"up to {v:,}" for v in b) + ", more (dark purple → yellow)."
                  if b else "")
        return (f"{name}: {L['count']:,} rows in view, over the {L['limit']:,}-row limit, so it shows {L['dens_n']:,} "
                f"density cells (H3 resolution {L['res']}); zoom in for the points.{legend}")
    return f"{name}: {L['count']:,} in view" + (f" (first {L['limit']:,}; zoom in for all)" if L["truncated"] else "")


def table_extent(source_sql, geom_col):
    """[west, south, east, north] of a whole table, for zooming to data that isn't in view."""
    def build(pl):
        _, _, _, flt, fast = pl
        if fast:
            lo, la = (q(c) for c in fast)
            return f"SELECT min({lo}), min({la}), max({lo}), max({la}) FROM {source_sql} AS src", {}  # nosec B608
        return (f"SELECT min(ST_XMIN({flt})), min(ST_YMIN({flt})), max(ST_XMAX({flt})), max(ST_YMAX({flt})) "  # nosec B608
                f"FROM {source_sql} AS src", {})
    _, rows, _, _ = run_query(source_sql, geom_col, build)
    r = rows[0] if rows else None
    if not r or any(v is None for v in r):
        return None
    return [float(v) for v in r]


def start_live(table, geom, limit, h3=True, name=None, source=None, label=None, slim_ok=True, time_want=None):
    """A dynamic layer: its points (and an H3 density companion) follow the map. With nothing in view, the map zooms
    to the table's data first, so the first view shows something."""
    source = source or quote_table(table)
    label = label or table
    base = name or (table.split(".")[-1] + " (dynamic)")
    for n, L in list(LIVE.items()):
        if L["source"] == source and n == base:  # the same table again: replace its layers, follow it afresh
            stop_live([n])
            for old in (n, L.get("dens")):
                if old:
                    try:
                        call("layer.remove", {"layer": old})
                    except Exception:
                        pass
                    unregister(old)
    name = unique_name(base, source, "dynamic")
    ext = map_extent()
    if not ext:
        raise RuntimeError("Couldn't read the map's extent.")
    t0 = time.time()
    progress("Querying the view…")
    all_cols = (SCHEMA.get((source, geom)) or (None,))[0] or fetch(source, geom, 1, None, wkb=True)[3]
    slim = slim_columns(all_cols, geom) if slim_ok else None
    tcol = time_column(all_cols, time_want)
    if slim and tcol and tcol not in slim:
        slim.append(tcol)                    # the time slider needs it in every refresh
    job = {"seq": next(_SEQ), "source": source, "geom": geom, "limit": limit, "box": pad(ext), "h3": h3, "kind": "points",
           "res": h3_res(pad(ext)), "cols": slim}
    r = view_query(job)
    if not r["count"]:
        bounds = table_extent(source, geom)
        if bounds:
            progress("Nothing in view: zooming to the data…")
            zoom_to(name, bounds)
            ext = map_extent() or ext
            job.update(box=pad(ext), res=h3_res(pad(ext)))
            r = view_query(job)
    cols = [(c, t) for c, t in all_cols if slim is None or c in slim or c == geom or is_geo(t)]
    path = reuse_path(name, source, "dynamic", label)
    L = {"source": source, "geom": geom, "limit": limit, "path": path, "types": gpkg_types(cols), "h3": h3, "slim": slim,
         "time": tcol,
         "dens": unique_name(name.replace(" (dynamic)", "") + " (density)"), "dens_path": path[:-5] + "-h3.gpkg",
         "dens_added": False, "pts_n": 0, "dens_n": 0, "seq": job["seq"], "applied": job["seq"], "label": label}
    spec = {"kind": "dynamic", "source": source, "geom": geom, "limit": limit, "h3": h3, "path": path,
            "dens": L["dens"], "dens_path": L["dens_path"], "types": L["types"], "label": label, "slim": slim,
            "profile": CONN.get("profile"), "warehouse_id": CONN.get("warehouse_id")}
    _write(path, r["fc"] if r["kind"] == "points" else EMPTY, types_hint=L["types"], meta=spec)
    call("layer.addData", {"path": path, "name": name, "stream": True})      # linked (read in place), so it can be reloaded
    L["pts_n"] = len(r["fc"]["features"]) if r["kind"] == "points" else 0
    if r["kind"] == "h3":
        show_density(L, r["fc"], job["res"])
    L.update(bbox=job["box"], truncated=r["truncated"], kind=r["kind"], res=job["res"], count=r["count"], secs=time.time() - t0)
    LIVE[name] = L
    register(name, spec)
    worker()                                 # start the worker; its warm connection opens on its first refresh
    return name, L


def schedule_refresh(force=False, only=None):
    """Queue a query for each dynamic layer whose loaded area doesn't cover the view (or is truncated, or is shown as
    H3 cells of another size than this zoom wants)."""
    if not LIVE:
        return 0
    ext = map_extent()
    if not ext:
        return 0
    n = 0
    box = pad(ext)
    res = h3_res(box)
    for name, L in LIVE.items():
        if only is not None and name not in only:
            continue
        if (not force and inside(ext, L["bbox"]) and not L["truncated"]
                and (L["kind"] != "h3" or res == L["res"])):
            continue                                   # what's loaded already covers the view: nothing to fetch
        if not force and from_cache(name, L, ext, res):
            continue                                   # an area seen a moment ago: drawn again without a query
        L["seq"] = next(_SEQ)
        worker().submit(name, {"seq": L["seq"], "source": L["source"], "geom": L["geom"], "limit": L["limit"], "box": box,
                               "h3": L["h3"], "kind": L["kind"], "res": res, "cols": L.get("slim")})
        n += 1
    return n


AREA_CACHE_N, AREA_CACHE_S = 8, 300      # per dynamic layer: the last 8 views, for 5 minutes
AREA_CACHE_ROWS = 60_000                 # and no more than this many rows in all (memory)


def remember_area(L, r):
    if r["kind"] == "points" and r["truncated"]:
        return                                   # a partial view can't stand in for a later one
    c = L.setdefault("cache", [])
    c.insert(0, {"box": r["box"], "kind": r["kind"], "res": r["res"], "fc": r["fc"], "count": r["count"],
                 "capped": r.get("capped"), "at": time.time()})
    del c[AREA_CACHE_N:]
    total = 0
    for k, e in enumerate(c):
        total += len(e["fc"]["features"])
        if total > AREA_CACHE_ROWS:
            del c[max(k, 1):]
            break


def from_cache(name, L, ext, res):
    """Draw a dynamic layer from an area it loaded recently when that area holds the whole view (points), or the
    view at the same H3 resolution (density). True when it did."""
    now = time.time()
    L["cache"] = [e for e in L.get("cache") or [] if now - e["at"] < AREA_CACHE_S]
    for e in L["cache"]:
        if not inside(ext, e["box"]) or (e["kind"] == "h3" and (e["res"] != res or not L.get("h3"))):
            continue                                 # (density turned off, e.g. its layer removed: no cached cells)
        if e["kind"] == "points" and e["count"] > L["limit"]:
            continue
        r = {"kind": e["kind"], "fc": e["fc"], "truncated": False, "count": e["count"], "res": e["res"], "box": e["box"]}
        draw_view(name, L, r)
        L["seq"] = L["applied"] = next(_SEQ)     # anything still in flight for this layer is now stale
        L.update(bbox=e["box"], truncated=False, kind=e["kind"], res=e["res"], count=e["count"], secs=0.0)
        L["cache_hits"] = L.get("cache_hits", 0) + 1
        return True
    return False


def apply_results():
    """Draw finished queries (main thread). Stale ones are dropped."""
    done = []
    while WORKER is not None:
        try:
            r = WORKER.results.get_nowait()
        except queue.Empty:
            break
        name = r["name"]
        L = LIVE.get(name)
        if not L or r["seq"] < L["seq"]:
            continue                                   # a newer view is on its way
        if r["err"] is not None:
            L["applied"] = r["seq"]
            if "cancel" not in str(r["err"]).lower():
                warn_once((name, str(r["err"])[:80]), f"{name}: couldn't refresh ({str(r['err']).splitlines()[0][:160]})")
            continue
        was = (L["kind"], L["truncated"])
        try:
            draw_view(name, L, r)
        except Exception as e:
            LIVE.pop(name, None)
            done.append(f"{name}: stopped ({e})")
            notify(f"{name}: stopped following the map ({str(e).splitlines()[0][:160]})", error=True)
            continue
        L.update(bbox=r["box"], truncated=r["truncated"], kind=r["kind"], res=r["res"], count=r["count"], secs=r["secs"],
                 applied=r["seq"])
        remember_area(L, r)
        if r.get("capped"):
            warn_once(("h3cells", name), f"{name}: H3 density capped at {H3_MAX_CELLS:,} cells; zoom in for the rest.")
        if r["kind"] == "h3" and was[0] != "h3":
            notify(f"{name}: more than {L['limit']:,} rows here, so it shows H3 density. Zoom in to see the points.")
        elif r["truncated"] and not was[1]:
            notify(f"{name}: showing the first {L['limit']:,} rows here. Zoom in to see everything.")
        done.append(view_note(name, L) + f", {r['secs']:.1f} s")
        TIMES.append(r["secs"])
        suggest_real_time()
    return done


TIMES = collections.deque(maxlen=12)       # recent dynamic-refresh times on this warehouse


def suggest_real_time():
    """Once per session: refreshes are slow here and the workspace has a Lakehouse Real-Time warehouse, so say so."""
    if CONN.get("rt") or len(TIMES) < 6 or ("rt-tip",) in _warned:
        return
    med = sorted(TIMES)[len(TIMES) // 2]
    if med < SLOW_VIEW_S:
        return
    rts = [w for w in (settings().get("warehouses") or {}).get("list") or [] if w.get("type") == "REALTIME"]
    _warned.add(("rt-tip",))
    if rts:
        notify(f"Map refreshes take {med:.1f} s here. '{rts[0]['name']}' is a Lakehouse Real-Time warehouse, built for "
               "this: pick it in the warehouse list and Connect (about 0.1 s per view in our tests).")


def refresh_live(force=False, wait=20, only=None):
    """Refresh now and wait for the result (the 'Refresh now' button and scripts)."""
    if not schedule_refresh(force, only):
        return []
    end, done = time.time() + wait, []
    while time.time() < end and any(L["applied"] < L["seq"] for L in LIVE.values()):
        time.sleep(0.05)
        done += apply_results()
    return done


def stop_live(names=None):
    for n in list(names or LIVE):
        LIVE.pop(n, None)


def forget_removed(names):
    """The user removed layers: a dynamic layer removed stops; its density layer removed turns H3 off for it."""
    for n in [n for n in LIVE if n not in names]:
        LIVE.pop(n, None)
    for n, L in LIVE.items():
        if L["dens_added"] and L["dens"] not in names:
            L.update(dens_added=False, dens_n=0, dens_res=None, h3=False)
            if L["kind"] == "h3":
                L.update(kind="points", truncated=True, bbox=None)     # refresh as points now


def ensure_conn(spec=None):
    """Make sure queries have a profile and warehouse: the current connection, else the saved one, else the layer's."""
    if CONN.get("profile") and CONN.get("warehouse_id"):
        return True
    s = settings()
    if s.get("profile") and s.get("warehouse_id"):
        CONN.update(profile=s["profile"], warehouse_id=s["warehouse_id"])
        return True
    if spec and spec.get("profile") in [n for n, _ in cli_profiles()] and spec.get("warehouse_id"):
        CONN.update(profile=spec["profile"], warehouse_id=spec["warehouse_id"])
        return True
    return False


REATTACH = {"done": False}


QUOTED_TABLE = r"`(?:[^`]|``)+`\.`(?:[^`]|``)+`\.`(?:[^`]|``)+`"


def trusted_source(src):
    """True for the two source forms the plugin itself writes for a table: `c`.`s`.`t`, or that table with a filter
    that passes the filter check. Anything else (free SQL) from another computer's file isn't run unasked."""
    src = str(src or "")
    if re.fullmatch(QUOTED_TABLE, src):
        return True
    m = re.fullmatch(r"\(SELECT \* FROM (" + QUOTED_TABLE + r") WHERE (.+)\n\)", src, re.S)  # nosec B608 - a regex that recognises SQL, not a query
    if not m:
        return False
    try:
        _filter({"filter": m.group(2)}, {})
        return True
    except Exception:
        return False


def gpkg_source(path):
    """The Databricks source the plugin wrote inside one of its GeoPackages, or None."""
    import sqlite3
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            row = con.execute("SELECT value FROM rustgis_databricks WHERE key = 'source'").fetchone()
        finally:
            con.close()
        return json.loads(row[0]) if row else None
    except Exception:
        return None


def adopt_project_layers():
    """Register the Databricks layers of the open project from the project file itself: each layer's GeoPackage
    carries its source. So a project made on another computer (a colleague's packaged project) reconnects too, and
    a name always points at this project's own file. Returns the adopted names."""
    try:
        proj = (call("info.project") or {}).get("path")
    except Exception:
        return []
    if not proj or not os.path.isfile(proj):
        return []
    doc = _read_json(proj, {})
    reg, adopted = registry(), []
    base = os.path.dirname(os.path.abspath(proj))
    for mp in doc.get("maps") or []:
        for lyr in mp.get("layers") or []:
            name, src = lyr.get("name"), ((lyr.get("dataset") or {}).get("source") or "")
            if not name or not str(src).lower().endswith(".gpkg"):
                continue
            path = os.path.realpath(src if os.path.isabs(src) else os.path.join(base, src))
            if not os.path.isfile(path) or (reg.get(name) or {}).get("path") == path:
                continue
            ours = path.startswith(os.path.realpath(LAYERS_DIR) + os.sep)        # written on this computer by this plugin
            if not ours and not path.startswith(os.path.realpath(base) + os.sep):
                continue                                 # only files inside the project's own folder
            spec = gpkg_source(path)
            if not spec or spec.get("kind") not in ("dynamic", "fixed"):
                continue
            if not ours and not trusted_source(spec.get("source")):
                REATTACH.setdefault("skipped", {})[name] = ("its source is free SQL from another computer: open it with "
                                                            "'Open shared sources' and allow_sql to run it")
                continue
            spec["path"] = path
            if spec.get("kind") == "dynamic":
                spec["dens_path"] = path[:-5] + "-h3.gpkg"
            register(name, spec)
            adopted.append(name)
    if adopted:
        log(f"Adopted Databricks layers from the project file: {', '.join(adopted)}")
    return adopted


def reattach():
    """Pick up our dynamic layers in the open project (a saved project reopened, or the session started on one), so
    they follow the map again. Returns their names."""
    REATTACH["done"] = True
    try:
        adopt_project_layers()
    except Exception as e:
        log(f"Couldn't read the project's layers: {e}")
    reg = registry()
    if not reg:
        return []
    try:
        layers = {l.get("name"): l for l in call("host.layers") or []}
    except Exception:
        return []
    found = []
    for name, spec in reg.items():
        l = layers.get(name)
        why = ("not in this map" if not l else "not dynamic" if spec.get("kind") != "dynamic" else "already following" if name in LIVE else
               "file missing" if not os.path.exists(spec.get("path") or "") else "no connection" if not ensure_conn(spec) else None)
        if why:
            if why not in ("not in this map", "not dynamic", "already following"):
                REATTACH.setdefault("skipped", {})[name] = why
            continue
        dens_on = spec.get("dens") in layers
        LIVE[name] = {"source": spec["source"], "geom": spec.get("geom"), "limit": spec.get("limit", DEFAULT_LIMIT),
                      "path": spec["path"], "types": spec.get("types") or {}, "h3": spec.get("h3", True),
                      "dens": spec.get("dens") or name + " (density)", "dens_path": spec.get("dens_path") or spec["path"][:-5] + "-h3.gpkg",
                      "dens_added": dens_on, "dens_res": None, "pts_n": 1, "dens_n": 1 if dens_on else 0, "seq": 0, "applied": 0,
                      "bbox": None, "truncated": True, "kind": "points", "res": None, "count": 0, "secs": 0.0,
                      "label": spec.get("label"), "slim": spec.get("slim")}
        found.append(name)
    if found:
        worker()
        schedule_refresh(force=True)
        log(f"Re-attached dynamic layers: {', '.join(found)}")
    return found


def refresh_layer(name, spec):
    """Re-run a Load-once layer's query and rewrite its GeoPackage in place (styling and labels are kept)."""
    fc, trunc, _, cols = fetch(spec["source"], spec.get("geom"), spec.get("limit", DEFAULT_LIMIT), spec.get("bbox"), wkb=True)
    _write(spec["path"], fc, types_hint=spec.get("types"), bounds=fc_bounds(fc), meta=spec)
    if spec.get("memory"):                       # held in memory (time slider): add it again, bind it again
        call("layer.remove", {"layer": name})
        call("layer.addData", {"path": spec["path"], "name": name, "stream": False})
        bind_time(name, spec.get("time"))
    else:
        _reload(name)
    if spec.get("measure"):
        style_by_measure(name, [(spec["measure"], "DOUBLE")], fc)
    return len(fc["features"]), trunc


FEATURE = {"text": None}


def show_selected():
    """Main thread, on a selection event: the full Databricks rows of the features selected in slim dynamic layers
    (they carry only a key, a label and a measure), shown in the panel's 'Selected feature'."""
    parts = []
    for name, L in list(LIVE.items()):
        if not L.get("slim"):
            continue
        key = L["slim"][0]
        try:
            fc = call("host.features", {"layer": name, "selected": True, "limit": 5}) or {}
        except Exception:
            continue
        keys = [f.get("properties", {}).get(key) for f in fc.get("features") or []]
        keys = [k for k in keys if k is not None][:5]
        if not keys:
            continue
        conn, _ = current()
        cur = conn.cursor()
        marks = ", ".join(f":k{i}" for i in range(len(keys)))
        cols, _, _, _, _ = plan(cur, L["source"], L["geom"])
        sel = ", ".join(q(c) for c, t in cols if not is_geo(t))
        execute(cur, f"SELECT {sel} FROM {L['source']} AS src WHERE {q(key)} IN ({marks}) LIMIT 5",  # nosec B608 - identifiers quoted by q(); values bound
                {f"k{i}": k for i, k in enumerate(keys)})
        names = [d[0] for d in cur.description]
        for row in cur.fetchall():
            vals = [f"{n}: {float(v) if isinstance(v, decimal.Decimal) else v}" for n, v in zip(names, row) if v is not None]
            parts.append(f"{name}\n  " + "\n  ".join(vals[:40]))
    if parts:
        FEATURE["text"] = "\n\n".join(parts)[:4000]
        push_panel()


def live_text():
    if not LIVE:
        return "No dynamic layers. Choose a table, then Add to map: it refreshes as you pan and zoom."
    return "\n".join(view_note(n, L) for n, L in LIVE.items())


# ---------------------------------------------------------------------------- Genie
RULES_VERSION = "r3"          # bump when GENIE_RULES change, so cached spaces are recreated with the new instructions
GENIE_RULES = [
    "This Genie space answers questions for a GIS user in RustGIS, who sees every result on a map.\n",
    "ALWAYS return something the map can draw: keep the table's GEOMETRY column (or ST_ASWKT(geometry) AS wkt), "
    "or lon and lat for points, or an H3 cell id column named h3_cell.\n",
    "When the answer would return more than about 5,000 rows, aggregate: group points into H3 cells with "
    "h3_longlatash3(ST_X(geom), ST_Y(geom), 8) AS h3_cell and count or sum per cell, so the map shows a density surface.\n",
    "Keep a readable label column and the key numeric measure (name it clearly: customers, revenue_usd, avg_value).\n",
    "GROUP BY can't take a GEOMETRY column: aggregate first, then build geometry in an outer query.\n",
    "Coordinates are longitude/latitude degrees (SRID 4326, or 0 meaning lon/lat). For distances in metres use "
    "ST_DISTANCESPHERE(a, b) (e.g. ST_DISTANCESPHERE(s.geometry, c.geometry) <= 3000); never compare ST_DISTANCE on degrees with metres. "
    "Areas in m²: ST_AREA on ST_TRANSFORM(geom, 3857) is approximate; prefer counts per H3 cell.\n",
    "Avoid ST_BUFFER, ST_SIMPLIFY, ST_CONCAVEHULL, ST_UNION_AGG and ST_ENVELOPE_AGG (some warehouses can't run them): "
    "for 'within N metres' use ST_DWITHIN or ST_DISTANCESPHERE(a, b) <= N instead of a buffer.\n",
    "In your text answer, give a two-sentence insight and then two short, concrete recommendations.\n",
]


def genie_access(s):
    """True when this account can use Genie (the feature is on and the API answers)."""
    try:
        list(workspace(s).genie.list_spaces(page_size=1).spaces or [])
        return True, ""
    except Exception as e:
        return False, str(e).splitlines()[0][:160]


def _gid():
    return uuid.uuid4().hex


def sibling_tables(table, s, n=9):
    """Other spatial tables in the same schema (from the panel's tree), so Genie can join them."""
    sch = table.split(".")[1]
    for b in s.get("tree") or []:
        if b["id"] == f"schema:{sch}":
            return [c["id"] for c in b["children"] if c["id"] != table and not c["id"].split(".")[-1].startswith("__")][:n]
    return []


def ensure_space(table, s, related=True):
    """The Genie space for a table (created once). Returns (space_id, created, spaces): the caller saves spaces,
    so this can run off the main thread."""
    spaces = dict(s.get("genie_spaces") or {})
    key = table + ("+schema" if related else "") + "+" + RULES_VERSION
    if spaces.get(key):
        return spaces[key], False, spaces
    w = workspace(s)
    short = table.split(".")[-1]
    serialized = {
        "version": 2,
        "config": {"sample_questions": [
            {"id": _gid(), "question": [f"Map {short} and summarise what stands out"]},
            {"id": _gid(), "question": [f"Where are the densest areas of {short}? Aggregate to H3 cells"]},
        ]},
        "data_sources": {"tables": [{"identifier": t} for t in sorted([table] + (sibling_tables(table, s) if related else []))]},
        "instructions": {"text_instructions": [{"id": _gid(), "content": GENIE_RULES + [
            f"The user selected {table}: it is the main table; use the others only to join or enrich it.\n"]}]},
    }
    sp = w.genie.create_space(warehouse_id=s["warehouse_id"], serialized_space=json.dumps(serialized),
                              title=f"RustGIS · {short}", description=f"Created by the RustGIS Databricks plugin for {table}.")
    spaces[key] = sp.space_id
    return sp.space_id, True, spaces


GENIE_STEPS = {"SUBMITTED": "Sent to Genie", "FETCHING_METADATA": "Reading the tables' metadata",
               "FILTERING_CONTEXT": "Choosing the tables and columns", "ASKING_AI": "Writing the SQL",
               "PENDING_WAREHOUSE": "Waiting for the warehouse", "EXECUTING_QUERY": "Running the query"}
GENIE_END = ("COMPLETED", "FAILED", "CANCELLED", "QUERY_RESULT_EXPIRED")


class Cancelled(Exception):
    pass


class GenieJob:
    """One question to Genie, run off the main thread so the panel stays usable (and Cancel can be clicked).
    It never calls RustGIS: settings come in, and what to save and draw goes out for the main thread."""
    def __init__(self, question, table, space, related, s, limit, scope="table"):
        self.question, self.table, self.space, self.related, self.s, self.limit = question, table, space, related, s, limit
        self.scope = scope
        self.t0 = time.time()
        self.steps = [(0.0, "Starting")]
        self.cancel = threading.Event()
        self.done = False
        self.applied = False
        self.pushed = None
        self.saves = {}
        self.out = None
        self.error = None
        threading.Thread(target=self._run, daemon=True).start()

    @property
    def step(self):
        return self.steps[-1][1]

    def set_step(self, text):
        """A new step is listed once; going back to one (Genie writes SQL, runs it, writes more) moves it to the end."""
        if text == self.step:
            return
        seen = [i for i, (_, label) in enumerate(self.steps) if label == text]
        if seen:
            self.steps.pop(seen[0])
        self.steps.append((time.time() - self.t0, text))

    def progress_text(self):
        lines = [f"{getattr(self, 'title', 'Genie')} · {self.question[:200]}", ""]
        steps = list(self.steps)                  # the job's thread appends meanwhile
        for i, (t, label) in enumerate(steps):
            nxt = steps[i + 1][0] if i + 1 < len(steps) else time.time() - self.t0
            lines.append(("✓ " if i + 1 < len(steps) else "… ") + f"{label} ({nxt - t:.0f} s)")
        lines += ["", "Cancel stops it; you can keep working on the map meanwhile."]
        return "\n".join(lines)

    def _run(self):
        try:
            self.out = self._ask_one() if self.scope == "workspace" else self._ask()
            self._map(self.out)
        except Exception as e:
            self.error = e
        finally:
            close_thread_conn()                   # each job is its own thread, with its own warehouse session
            self.done = True

    def _check(self):
        if self.cancel.is_set():
            raise Cancelled()

    def _ask(self):
        s, table = self.s, self.table
        space, created = (self.space or "").strip(), False
        if not space:
            self.set_step(f"Creating a Genie space for {table.split('.')[-1]}")
            try:
                space, created, spaces = ensure_space(table, s, self.related)
            except Exception as e:
                raise RuntimeError(f"Couldn't create a Genie space for {table} ({e}). Your account may not have Genie, or "
                                   "can't create spaces here: paste an existing Genie space ID instead.")
            if created:
                self.saves["genie_spaces"] = spaces
        self._check()
        w = workspace(s)
        content = (f"{self.question}\n\n(Table: {table}. Return a mappable result. In your answer, start with a two-sentence "
                   "insight, then give two short, concrete recommendations.)" if table else self.question)
        self.set_step("Sent to Genie")
        conv, conv_id, msg_id = s.get("genie_conv") or {}, None, None
        if conv.get("space") == space and conv.get("id"):
            try:
                msg_id = w.genie.create_message(space, conv["id"], content).message_id
                conv_id = conv["id"]
            except Exception:
                pass                              # the conversation expired, was deleted or is busy: start fresh
        if not msg_id:
            wt = w.genie.start_conversation(space, content)
            conv_id, msg_id = wt.conversation_id, wt.message_id
            self.saves["genie_conv"] = {"space": space, "id": conv_id}
        end = time.time() + 300
        while True:
            if self.cancel.is_set():
                try:
                    w.genie.genie_cancel_response(space, conv_id, msg_id)
                except Exception:
                    pass
                self.saves["genie_conv"] = None   # a cancelled message can leave the conversation busy
                raise Cancelled()
            m = w.genie.get_message(space, conv_id, msg_id)
            st = getattr(m.status, "value", str(m.status))
            if st in GENIE_END:
                break
            self.set_step(GENIE_STEPS.get(st, st.replace("_", " ").capitalize()))
            if time.time() > end:
                raise TimeoutError("Genie took more than 5 minutes. Ask again, or a simpler question.")
            self.cancel.wait(1.0)
        if st == "CANCELLED":
            raise Cancelled()
        text, sql, follow = [], None, []
        for a in m.attachments or []:
            if a.text and a.text.content:
                text.append(a.text.content)
            if a.query and a.query.query:
                sql = a.query.query
            if a.suggested_questions and a.suggested_questions.questions:
                follow += list(a.suggested_questions.questions)
        if m.error:
            text.append(f"Genie error: {getattr(m.error, 'error', None) or m.error}")
        host = (s.get("host") or "").strip("/")
        return {"space": space, "created": created, "text": "\n\n".join(text).strip(), "sql": sql, "follow": follow[:8],
                "link": f"https://{host}/genie/rooms/{space}/chats/{conv_id}" if host else None}

    def _ask_one(self):
        """Genie One: a question across the whole workspace (no table or space to pick), over its MCP server."""
        g1 = GenieOne(self.s["profile"])
        self.set_step("Connecting to Genie One")
        g1.open()
        self._check()
        conv = (self.s.get("genie1_conv") or {}).get("id")
        self.set_step("Sent to Genie One")
        ask = g1.tool("genie_ask", {"question": self.question, **({"conversation_id": conv} if conv else {})})
        conv_id, resp_id = ask.get("conversation_id"), ask.get("response_id")
        if not (conv_id and resp_id):
            raise RuntimeError(f"Genie One didn't start an answer: {str(ask)[:200]}")
        self.saves["genie1_conv"] = {"id": conv_id}
        end, started = time.time() + 600, time.time()
        while True:
            if self.cancel.is_set():
                try:
                    g1.tool("genie_cancel_response", {"conversation_id": conv_id})
                except Exception as e:
                    log(f"Genie One cancel failed: {e}")
                raise Cancelled()
            try:
                poll = g1.tool("genie_poll_response", {"conversation_id": conv_id, "response_id": resp_id})
            except RuntimeError as e:
                if "not found" in str(e).lower() and time.time() - started < 60:   # a follow-up registers in ~10 s
                    self.cancel.wait(2.0)
                    continue
                raise
            status = (poll.get("status") or "").lower()
            steps = poll.get("progress_steps") or []
            if steps:
                self.set_step(step_text(steps[-1]))
            if status == "completed":
                break
            if status != "in_progress":
                raise RuntimeError(f"Genie One: {poll.get('error') or poll.get('final_answer') or status}")
            if time.time() > end:
                raise TimeoutError("Genie One took more than 10 minutes.")
            self.cancel.wait(2.0)
        text = re.sub(r"<!--.*?-->", "", poll.get("final_answer") or "", flags=re.S).strip()
        items = poll.get("query_items") or []
        with_sql = [i for i in items if i.get("sql")]
        out = {"space": None, "created": False, "text": text, "sql": with_sql[-1]["sql"] if with_sql else None, "follow": [],
               "link": poll.get("deep_link") or None}
        if not out["sql"]:                        # rows only: Genie One's query results, or the table in its answer
            for it in reversed(items):
                self._check()
                try:
                    r = g1.tool("genie_get_query_result", {"conversation_id": conv_id, "response_id": resp_id, "item_id": it["item_id"]})
                except Exception as e:
                    log(f"Genie One result {it.get('item_id')}: {e}")
                    continue
                if r.get("rows"):
                    out["rows"] = ([c.get("name", f"col_{i}") for i, c in enumerate(r.get("columns") or [])], r["rows"])
                    break
            out["rows"] = out.get("rows") or markdown_table(text)
        return out

    def _map(self, out):
        """Fetch what Genie's query returned: a layer when it can be mapped, else rows for a table (any thread)."""
        out.update(fc=None, cols=None, trunc=False, src=None, gcol=None, rows=out.get("rows"))
        if not out.get("sql"):
            return
        self._check()
        self.set_step("Mapping the result")
        try:
            src, gcol, cols = mappable(out["sql"])
            self._check()
            if src:
                out["fc"], out["trunc"], _, out["cols"] = fetch(src, gcol, self.limit, wkb=True)
                out["src"], out["gcol"] = src, gcol
            else:
                out["rows"] = fetch_rows(f"({clean_sql(out['sql'])}\n)", self.limit)
        except Cancelled:
            raise
        except Exception as e:
            out["map_error"] = str(e).splitlines()[0][:300]   # keep Genie's answer and SQL anyway
        self._check()


GENIE_ONE_PATH = "/ai-gateway/mcp-services/system.ai.genie_one_mcp"


class GenieOne:
    """A small MCP client (JSON-RPC over streamable HTTP) for Genie One on Unity Gateway. Signs each request with the
    Databricks SDK (the CLI profile), so tokens refresh themselves and the plugin never holds one."""
    def __init__(self, profile, timeout=120):
        self.cfg = sdk_config(profile)
        self.url = self.cfg.host.rstrip("/") + GENIE_ONE_PATH
        if not self.url.startswith("https://"):
            raise RuntimeError("Genie One needs an https:// workspace URL.")
        self.timeout, self.session, self.n = timeout, None, 0

    def _post(self, payload):
        import urllib.error
        import urllib.request
        headers = {**self.cfg.authenticate(), "Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18",
                   "User-Agent": f"rustgis-databricks-plugin/{VERSION}"}
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        req = urllib.request.Request(self.url, json.dumps(payload).encode(), headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:  # nosec B310 - https only (checked above)
                self.session = r.headers.get("Mcp-Session-Id") or self.session
                ctype, raw = r.headers.get("Content-Type") or "", r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise RuntimeError("Genie One isn't available on this workspace.")
            if e.code in (401, 403):
                raise RuntimeError(f"Genie One refused the request ({e.code}): your account may not have Genie One.")
            raise RuntimeError(f"Genie One: HTTP {e.code}")
        if "id" not in payload:
            return None
        if "event-stream" in ctype:
            for line in raw.splitlines():
                if line.startswith("data:"):
                    msg = json.loads(line[5:].strip())
                    if msg.get("id") == payload["id"]:
                        return msg
            raise RuntimeError("Genie One sent no answer.")
        return json.loads(raw)

    def _request(self, method, params=None):
        for attempt in range(4):                    # busy workspaces rate-limit: back off and try again
            self.n += 1
            try:
                msg = self._post({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params or {}})
            except RuntimeError as e:
                if "429" in str(e) and attempt < 3:
                    time.sleep(5 * (attempt + 1))
                    continue
                raise
            err = msg.get("error")
            if err and "REQUEST_LIMIT_EXCEEDED" in str(err) and attempt < 3:
                time.sleep(5 * (attempt + 1))
                continue
            if err:
                raise RuntimeError(f"Genie One: {err.get('message', err)}")
            return msg.get("result") or {}

    def open(self):
        self._request("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                     "clientInfo": {"name": "rustgis-databricks", "version": VERSION}})
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def tool(self, name, args):
        res = self._request("tools/call", {"name": name, "arguments": args})
        text = " ".join(c.get("text", "") for c in res.get("content") or [] if c.get("type") == "text")
        if res.get("isError"):
            raise RuntimeError(f"Genie One {name}: {text[:300]}")
        if res.get("structuredContent") is not None:
            return res["structuredContent"]
        try:
            return json.loads(text)
        except ValueError:
            return {"text": text}


def markdown_table(text):
    """The first markdown table in an answer as (columns, rows), or None."""
    lines = [l.strip() for l in (text or "").splitlines()]
    for i in range(len(lines) - 1):
        if lines[i].startswith("|") and re.fullmatch(r"\|?\s*:?-{2,}.*", lines[i + 1]):
            cells = lambda l: [c.strip() for c in l.strip("|").split("|")]
            cols, rows = cells(lines[i]), []
            for l in lines[i + 2:]:
                if not l.startswith("|"):
                    break
                r = cells(l)
                rows.append((r + [""] * len(cols))[:len(cols)])
            return (cols, rows) if rows else None
    return None


def step_text(step):
    """One short line for a Genie One progress step."""
    if isinstance(step, dict):
        step = next((step[k] for k in ("summary", "title", "text", "description", "label", "name") if step.get(k)), step)
    t = re.sub(r"<!--.*?-->", " ", str(step), flags=re.S).split("|")[0]
    t = re.sub(r"\s+", " ", re.sub(r"[*`#]", "", t)).strip()
    return t[:90] + ("…" if len(t) > 90 else "")


def genie_one_access(profile):
    try:
        GenieOne(profile, timeout=20).open()
        return True
    except Exception as e:
        log(f"Genie One not available: {e}")
        return False


GENIE = {"job": None, "text": None, "follow": None, "orphans": []}     # the running/last job, and what the panel shows


def mappable(sql_text):
    """Wrap Genie's SQL so it has a GEOMETRY column: native geometry, WKT text, lon/lat, or an H3 cell.
    Uses this thread's warm connection (call it from any thread)."""
    src = f"({clean_sql(sql_text)}\n)"                   # newline: a trailing -- comment can't swallow the ')' 
    conn, _ = get_conn()
    cur = conn.cursor()
    try:
        cols = describe(cur, src)
    finally:
        cur.close()
    names = {c.lower(): c for c, _ in cols}
    if any(is_geo(t) for _, t in cols):
        return src, None, cols
    for key in ("wkt", "geom_wkt", "geometry_wkt", "wkt_geom", "geom", "geometry", "shape"):
        if key in names and str(dict(cols)[names[key]]).upper().startswith("STRING"):
            return f"(SELECT *, ST_SETSRID(ST_GEOMFROMWKT({q(names[key])}), 4326) AS __geom FROM {src})", "__geom", cols  # nosec B608 - quoted names; src is checked by clean_sql
    lon = next((names[k] for k in ("lon", "lng", "longitude") if k in names), None)      # not x/y: often projected metres
    lat = next((names[k] for k in ("lat", "latitude") if k in names), None)
    if lon and lat:
        return (f"(SELECT *, ST_SETSRID(ST_POINT(CAST({q(lon)} AS DOUBLE), CAST({q(lat)} AS DOUBLE)), 4326) AS __geom FROM {src})",  # nosec B608
                "__geom", cols)
    h3 = next((c for c, t in cols if re.fullmatch(r"(h3_?(cell|index|id)?|h3_\w*cell\w*|cell|hex|hex_id)", c.lower()) and
               (str(t).upper().split("(")[0] in ("BIGINT", "LONG") or str(t).upper().startswith("STRING"))), None)
    if h3:
        return f"(SELECT *, ST_SETSRID(ST_GEOMFROMWKT(h3_boundaryaswkt({q(h3)})), 4326) AS __geom FROM {src})", "__geom", cols  # nosec B608 - quoted names; src is checked by clean_sql
    return None, None, cols


def zoom_to(name, bounds=None):
    """Put a layer on top and zoom the map to it. A layer read in place has nothing loaded yet, so RustGIS can't zoom
    to it itself: we zoom to the extent of what we wrote."""
    try:
        call("layer.move", {"layer": name, "to": 0})
    except Exception:
        pass
    if not bounds:
        try:
            call("layer.zoomTo", {"layer": name})      # a layer held in memory (a CSV) RustGIS can zoom to itself
        except Exception:
            pass
        return
    if bounds:
        w, s_, e, n = bounds
        dx, dy = max((e - w) * 0.08, 0.002), max((n - s_) * 0.08, 0.002)
        try:
            call("map.zoomToExtent", {"extent": [max(w - dx, -180), max(s_ - dy, -85), min(e + dx, 180), min(n + dy, 85)]})
        except Exception:
            pass


SKIP_MEASURE = re.compile(r"(^|_)(id|lat|lon|lng|latitude|longitude|x|y|h3|cell|year|month)($|_)", re.I)


def pick_measure(cols):
    return next((c for c, t in cols if is_num(t) and not SKIP_MEASURE.search(c)), None)


def quantile_breaks(values, k=5):
    vals = sorted(v for v in values if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v))
    if not vals:
        return []
    return sorted({vals[min(len(vals) - 1, len(vals) * i // k)] for i in range(1, k)}) or [vals[-1]]


def style_by_measure(name, cols, fc):
    """Graduated by the main numeric measure, with quantile bounds we compute (RustGIS can't class a layer read in
    place before it has drawn)."""
    measure = pick_measure(cols)
    if not measure:
        return None
    key = f"{measure}_" if measure in RESERVED else measure
    breaks = quantile_breaks([f["properties"].get(key) for f in fc["features"]])
    if not breaks:
        return None
    try:
        call("layer.symbology", {"layer": name, "type": "graduated", "field": key, "method": "manual", "breaks": breaks,
                                 "ramp": "Viridis"})
        return measure
    except Exception:
        return None


# ---------------------------------------------------------------------------- Explain this Map
MODEL_CANDIDATES = ["databricks-claude-sonnet-4-6", "databricks-claude-opus-4-6", "databricks-claude-sonnet-4-5",
                    "databricks-claude-opus-4-5", "databricks-claude-haiku-4-5", "databricks-gpt-5-2", "databricks-gpt-5-1",
                    "databricks-gpt-5", "databricks-gpt-5-mini", "databricks-gemini-3-pro", "databricks-gemini-2-5-pro",
                    "databricks-gemini-2-5-flash", "databricks-llama-4-maverick"]
DEFAULT_MODEL = "system.ai.claude-sonnet-4-6"
PROMPTS = {
    "Explain this map": "Explain what this map shows and what stands out, in plain language for a decision maker.",
    "Patterns and outliers": "Describe the spatial patterns, clusters and outliers you see, and what might explain them.",
    "Title, caption and alt text": "Write a short title, a one-sentence caption and alt text for this map.",
    "Next analysis steps": "Suggest three concrete next analysis steps, with the Databricks SQL or spatial operation for each.",
    "Report summary": "Write a short report summary of this map: context, three findings, and one recommendation.",
}
SYSTEM = ("You are a senior GIS analyst. You see a map exported from RustGIS and a description of its layers and "
          "styling. Ground every statement in what is visible and in the layer and field names given; say when something "
          "can't be told from the map. Be concise: short paragraphs or bullets, no preamble.")


CHAT_MODEL = re.compile(r"(claude-(opus|sonnet|haiku)|gpt-[5-9]|gemini-\d|llama-4)")
NOT_CHAT = re.compile(r"(codex|nano|image|banana|embed|lite|-oss-)")
FAMILY = ("claude-sonnet", "claude-opus", "claude-haiku", "gpt", "gemini", "llama")


def _model_rank(n):
    fam = next((i for i, f in enumerate(FAMILY) if f in n), len(FAMILY))
    ver = [int(x) for x in re.findall(r"\d+", n)][:3]
    return (fam, tuple(-v for v in ver + [0] * (3 - len(ver))))      # 5-5 before 5, 4-6 before 4


def list_models(profile):
    """Image-capable chat models. Unity Gateway serves them as Unity Catalog models (system.ai.<name>); without it,
    fall back to the Foundation Model serving endpoints that are ready (the list API hides them: ask by name)."""
    w = workspace({"profile": profile})
    try:
        names = {m.name.removeprefix("databricks-") for m in w.registered_models.list(catalog_name="system", schema_name="ai")}
        chat = sorted((n for n in names if CHAT_MODEL.search(n) and not NOT_CHAT.search(n)), key=_model_rank)
        if chat:
            return [f"system.ai.{n}" for n in chat][:40]
    except Exception as e:
        log(f"Unity Catalog models not listed: {e}")
    ready = []
    for n in MODEL_CANDIDATES:
        try:
            if getattr(w.serving_endpoints.get(n).state.ready, "value", "") == "READY":
                ready.append(n)
        except Exception:
            pass
    return ready


def chat(profile, model, messages, max_tokens=1500):
    """One chat completion with images allowed: Unity Gateway for system.ai.* models, else the serving endpoint."""
    w = workspace({"profile": profile})
    body = {"messages": messages, "max_tokens": max_tokens}
    if model.startswith("system.ai."):
        r = w.api_client.do("POST", "/ai-gateway/mlflow/v1/chat/completions", body={**body, "model": model})
    else:
        r = w.api_client.do("POST", f"/serving-endpoints/{model}/invocations", body=body)
    c = ((r.get("choices") or [{}])[0].get("message") or {}).get("content")
    if isinstance(c, list):                    # Gemini answers in parts
        c = "".join(x.get("text", "") for x in c if isinstance(x, dict) and x.get("type", "text") == "text")
    return (c or "").strip()


def map_context():
    """Main thread: what the model should know beside the picture: the view, and each visible layer and its styling."""
    lines = []
    try:
        ext = map_extent()
        if ext:
            lines.append("View (lon/lat): west %.4f, south %.4f, east %.4f, north %.4f" % tuple(ext))
        v = call("host.view") or {}
        if v.get("scale"):
            lines.append(f"Scale about 1:{int(v['scale']):,}")
    except Exception:
        pass
    reg = registry()
    try:
        for l in (call("host.layers") or [])[:25]:
            if not l.get("visible"):
                continue
            n = l.get("name")
            fields = ", ".join(f["name"] for f in (l.get("fields") or [])[:15])
            src = reg.get(n, {})
            extra = (f"; from Databricks {src.get('label')}" if src else "")
            if n in LIVE:
                extra += f"; {view_note(n, LIVE[n])}"
            if src.get("measure"):
                extra += f"; coloured by {src['measure']} (Viridis: purple low, yellow high)"
            if n.endswith("(density)"):
                extra += "; H3 hexagons coloured by row count (Viridis: purple few, yellow many)"
            kind = "raster" if l.get("raster") else (l.get("geometry") or "?")
            lines.append(f"- Layer '{n}' ({kind}, "
                         f"{l.get('features') or '?'} features; fields: {fields}){extra}")
    except Exception:
        pass
    return "\n".join(lines)


class ExplainJob(GenieJob):
    """Explain this Map: the exported map and its context go to a model on Foundation Model APIs (no API key: the
    CLI profile signs in). Runs off the main thread; shares the Genie job's steps, Cancel and panel updates."""
    def __init__(self, png, context, model, prompt, profile):
        self.png, self.context, self.model, self.prompt, self.profile = png, context, model, prompt, profile
        self.question, self.table, self.scope, self.title = prompt[:120], "", "explain", "Explain this Map"
        self.t0, self.steps = time.time(), [(0.0, "Starting"), (0.0, "Captured the map")]
        self.cancel, self.done, self.applied, self.pushed = threading.Event(), False, False, None
        self.saves, self.out, self.error = {}, None, None
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        import base64
        try:
            with open(self.png, "rb") as f:
                b64 = base64.b64encode(f.read()).decode()
            self.set_step(f"Asking {self.model}")
            text = chat(self.profile, self.model, [
                {"role": "system", "content": SYSTEM},
                {"role": "user", "content": [{"type": "text", "text": f"{self.prompt}\n\nAbout the map:\n{self.context}"},
                                             {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{b64}"}}]}])
            self._check()
            self.out = {"text": text or "The model returned no text."}
        except Exception as e:
            self.error = e
        finally:
            self.done = True


EXPLAIN = {"job": None, "text": None}


def finish_explain(job):
    job.applied = True
    if isinstance(job.error, Cancelled):
        EXPLAIN["text"] = "Cancelled."
    elif job.error is not None:
        EXPLAIN["text"] = f"Couldn't explain the map: {str(job.error).splitlines()[0][:600]}"
    else:
        EXPLAIN["text"] = job.out["text"] + f"\n\n({job.model}, {time.time() - job.t0:.0f} s)"
    return EXPLAIN["text"][:200]


# ---------------------------------------------------------------------------- panel helpers
PANEL_ITEMS = ["section", "status", "change-connection", "profile", "warehouse", "connect", "result", "catalog", "tables",
               "selected", "more", "sqlmode", "opts", "sqlform", "add", "feature", "askform", "ask", "genie-cancel",
               "genie-answer", "followups", "genie-follow", "save-genie-view"]
ALL_ITEMS = PANEL_ITEMS
LEGACY_ITEMS = {"explain-answer": "genie-answer", "explain-cancel": "genie-cancel"}
EDIT = {"conn": False}       # the user asked to pick another workspace or warehouse
ASK = {"last": "genie"}      # what the Ask tab shows: Genie's answer or the map explanation
ABOUT = {"The selected table": "table", "All my data": "workspace", "This map": "map"}
NO_GENIE = ("Genie isn't available for this account or workspace. You can still ask about the map. Ask your "
            "Databricks admin to enable Genie (AI/BI) for questions about your data.")


def tab_of(section):
    return "ask" if section in ("ask", "genie", "explain") else "map"


def connected(s):
    return bool((s or {}).get("host") and s.get("profile") and s.get("warehouse_id")) and not EDIT["conn"]


def explain_running():
    j = EXPLAIN["job"]
    return j is not None and not j.done


def visibility(section, mode=None, s=None, pv=None):
    """Only what the current step needs. Not connected: the connection controls. Connected: the tab's controls, with
    options, SQL, cancel, follow-ups and the selected feature appearing only when they apply."""
    s, pv = s or {}, pv or {}
    show = {"status", "result"}
    if not connected(s):
        show |= {"profile", "warehouse", "connect"}
    else:
        show |= {"section", "change-connection"}
        if tab_of(section) == "map":
            sql = bool(pv.get("sqlmode"))
            show |= {"more", "sqlmode", "add"} | ({"sqlform"} if sql else {"catalog", "tables", "selected"})
            if pv.get("more"):
                show.add("opts")
            if FEATURE["text"] and not sql:
                show.add("feature")
        else:
            show |= {"askform", "ask", "genie-answer"}
            if genie_running() or explain_running():
                show.add("genie-cancel")
            if ASK["last"] == "genie" and GENIE["follow"]:
                show |= {"followups", "genie-follow"}
            j = GENIE["job"]
            if ASK["last"] == "genie" and j is not None and j.done and j.error is None and (j.out or {}).get("sql"):
                show.add("save-genie-view")
    vis = {i: {"visible": i in show} for i in PANEL_ITEMS}
    vis["add"]["label"] = "Run SQL and add to map" if pv.get("sqlmode") else "Add to map"
    return vis


def clean_panel(out):
    """Keep a command's panel answer to the items this panel has (older code paths still name a few retired ones)."""
    panel = out.get("panel") if isinstance(out, dict) else None
    if not isinstance(panel, dict) or not isinstance(panel.get("items"), dict):
        return out
    items = {}
    for k, v in panel["items"].items():
        k = LEGACY_ITEMS.get(k, k)
        if k in PANEL_ITEMS:
            items[k] = {**items.get(k, {}), **(v or {})}
    panel["items"] = items
    return out


def merge(*dicts):
    """Merge panel item updates key by key (so visibility doesn't wipe an item's text, fields or nodes)."""
    out = {}
    for d in dicts:
        for k, v in (d or {}).items():
            out[k] = {**out.get(k, {}), **v}
    return out


def form_fields(s):
    about = (["The selected table"] if s.get("genie_ok") else []) + (["All my data"] if s.get("genie1_ok") else []) + ["This map"]
    return {
        "opts": [{"id": "filter", "kind": "text", "label": "Only rows where (optional)", "default": "",
                  "help": "A SQL condition, run in Databricks, e.g. road_class = 'primary' AND speed_kph > 50."},
                 {"id": "time", "kind": "text", "label": "Date column for the time slider (optional)", "default": "",
                  "help": "A DATE or TIMESTAMP column, or 'auto' for the first one."},
                 {"id": "name", "kind": "text", "label": "Layer name (optional)", "default": "",
                  "help": "Leave empty to name the layer after the table."},
                 {"id": "limit", "kind": "number", "integer": True, "label": "Most rows at a time", "default": s.get("limit", DEFAULT_LIMIT),
                  "help": "A live layer loads at most this many rows for the view (more: density cells); zoom in for detail."},
                 {"id": "geometry", "kind": "text", "label": "Map column (optional)", "default": "",
                  "help": "Leave empty to use the table's first GEOMETRY / GEOGRAPHY column."}],
        "sqlform": [{"id": "sql", "kind": "text", "label": "SELECT", "default": "",
                     "help": "A SELECT with a GEOMETRY / GEOGRAPHY column (or WKT, or lon and lat), e.g. "
                             "SELECT name, ST_POINT(lon, lat) AS geom FROM …"},
                    {"id": "name", "kind": "text", "label": "Layer name", "default": "Databricks SQL"}],
        "askform": [{"id": "question", "kind": "text", "label": "Question", "default": "",
                     "help": "In plain words, e.g. 'Which stores have the most loyal customers?' or 'What stands out?'"},
                    {"id": "about", "kind": "select", "label": "About", "required": True, "choices": about,
                     "default": about[0],
                     "help": "The selected table (Genie), all your data (Genie One finds the tables), or what the map shows."}],
    }


def status_text(s):
    if connected(s):
        lst = (s.get("warehouses") or {}).get("list") or []
        w = next((x for x in lst if x.get("id") == s.get("warehouse_id")), {})
        kind = " (Real-Time)" if w.get("type") == "REALTIME" else ""
        return f"● Connected · {s.get('profile')} · {w.get('name') or s.get('warehouse_id')}{kind}\n{s.get('user', '')}"
    if s.get("host"):
        return "Pick a workspace and a SQL warehouse, then Connect."
    return ("Welcome! Pick your Databricks workspace (a profile of the Databricks CLI) and a SQL warehouse, then Connect. "
            "It's quick, and next time the plugin remembers them.")


def tree_nodes(rows):
    by_schema = {}
    for cat, sch, tbl, col, typ in rows:
        by_schema.setdefault(sch, {}).setdefault(f"{cat}.{sch}.{tbl}", []).append(col)
    return [{"id": f"schema:{sch}", "label": sch, "count": len(tables),
             "children": [{"id": full, "label": full.split(".")[-1] + "  ·  " + ", ".join(cols)} for full, cols in sorted(tables.items())]}
            for sch, tables in sorted(by_schema.items())]


QUIET = [True]             # set per command: panel clicks (no params) get no pop-up report, just the panel text


def answer(report, items=None, values=None):
    panel = {"items": merge({"result": {"text": report}}, items or {})}
    if values:
        panel["values"] = values
    out = {"panel": panel}
    if not QUIET[0]:
        out["report"] = report      # scripts / rustgis-cli / agents still get a one-line result
    return out


def pick(params, panel, key, form=None, field=None):
    if key in params and params[key] not in (None, ""):
        return params[key]
    if form:
        return (panel.get(form) or {}).get(field or key)
    return panel.get(key)


def list_spatial(cat, sch="", quiet=False):
    if not re.fullmatch(r"[\w\-]+", cat) or (sch and not re.fullmatch(r"[\w\-]+", sch)):
        raise RuntimeError("Catalog and schema names: letters, digits, _ and - only.")
    if not quiet:
        progress(f"Listing spatial tables in {cat}…")
    conn, _ = current()
    try:
        cur = conn.cursor()
        execute(cur, f"""SELECT table_catalog, table_schema, table_name, column_name, data_type
                        FROM {q(cat)}.information_schema.columns
                        WHERE (upper(data_type) LIKE 'GEOMETRY%' OR upper(data_type) LIKE 'GEOGRAPHY%')
                          AND table_schema <> 'information_schema'
                          {"AND table_schema = :s" if sch else ""}
                        ORDER BY 2, 3 LIMIT 2000""", {"s": sch} if sch else None)  # nosec B608 - catalog checked and quoted
        rows = cur.fetchall()
    finally:
        conn.close()
    return tree_nodes(rows)


def tree_key(host, cat):
    return f"{host}|{cat}"


def cached_tree(s, cat):
    """The last spatial-table tree seen for this workspace and catalog (shown at once; refreshed in the background)."""
    return ((s.get("trees") or {}).get(tree_key(s.get("host"), cat)) or {}).get("nodes")


def remember_tree(s, cat, nodes):
    trees = dict(s.get("trees") or {})
    trees[tree_key(s.get("host"), cat)] = {"nodes": nodes, "at": time.time()}
    if len(trees) > 40:                        # keep the 40 most recent catalogs
        trees = dict(sorted(trees.items(), key=lambda kv: kv[1].get("at", 0))[-40:])
    return trees


META = {"job": None, "note": None}


class MetaJob:
    """Background: the catalog list and a catalog's spatial tables. On a big metastore these are the slow part of
    Connect (SHOW CATALOGS ~6 s, the information_schema scan ~20 s), so the panel shows the cached tree meanwhile.
    The thread never calls RustGIS: the main loop applies the result (meta_tick)."""
    def __init__(self, catalog, want_catalogs=True):
        self.key = (CONN.get("profile"), CONN.get("warehouse_id"))
        self.catalog, self.want_catalogs = catalog, want_catalogs
        self.catalogs = self.nodes = self.error = None
        self.done = self.applied = False
        self.t0 = time.time()
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        try:
            if self.want_catalogs:
                c, _ = get_conn()
                cur = c.cursor()
                cur.execute("SHOW CATALOGS")
                self.catalogs = sorted(r[0] for r in cur.fetchall()
                                       if r[0] not in ("system", "__databricks_internal", "samples"))[:1000]
            if self.catalog:
                try:
                    self.nodes = list_spatial(self.catalog, quiet=True)
                except Exception:
                    close_thread_conn()          # one retry on a fresh session (Real-Time, in Beta, sometimes drops one)
                    self.nodes = list_spatial(self.catalog, quiet=True)
        except Exception as e:
            self.error = e
        finally:
            close_thread_conn()
            self.done = True


def start_meta(catalog, want_catalogs=True):
    """Main thread only: resolves the connection here (settings() is a host call), so the job's thread never has to."""
    if not CONN.get("profile") or not CONN.get("warehouse_id"):
        s = settings()
        if not s.get("profile") or not s.get("warehouse_id"):
            return None
        CONN.update(profile=s["profile"], warehouse_id=s["warehouse_id"], rt=bool(s.get("rt")))
    key = (CONN.get("profile"), CONN.get("warehouse_id"), catalog)
    if time.time() - META.setdefault("failed", {}).get(key, 0) < 60:
        return None                              # it just failed: don't retry on every panel redraw
    j = META["job"]
    if j is not None and not j.done and j.catalog == catalog and j.want_catalogs >= want_catalogs \
            and j.key == (CONN.get("profile"), CONN.get("warehouse_id")):
        return j                               # the same refresh is already running
    META["job"] = MetaJob(catalog, want_catalogs)
    return META["job"]


def meta_running(catalog=None):
    j = META["job"]
    return j is not None and not j.done and (catalog is None or j.catalog == catalog)


def meta_tick():
    """Main loop: save a finished background listing and redraw the panel."""
    j = META["job"]
    if j is None or j.applied or not j.done:
        return
    j.applied = True
    if j.key != (CONN.get("profile"), CONN.get("warehouse_id")):
        return                                  # connected elsewhere since: stale
    if j.error is not None:
        note = (f"Couldn't list the tables of {j.catalog or 'the workspace'} just now (the warehouse said: "
                f"{str(j.error).splitlines()[0][:160]}). Choose the catalog again to retry.")
        META.setdefault("failed", {})[j.key + (j.catalog,)] = time.time()
        if note != META.get("note"):             # the same error again: no new redraw (that would start another job)
            META["note"] = note
            notify(note, error=True)
            push_panel()
        return
    s = settings()
    upd = {}
    if j.catalogs is not None:
        upd["catalogs"] = j.catalogs
    if j.nodes is not None and (s.get("catalog") in (None, j.catalog)):
        upd.update(tree=j.nodes, trees=remember_tree(s, j.catalog, j.nodes), catalog=j.catalog)
    if upd:
        save_settings(upd)
    META["note"] = (browse_report(j.catalog, j.nodes) if j.nodes is not None else "") + f" (refreshed in {time.time() - j.t0:.0f} s)"
    push_panel()


def browse_report(cat, nodes, sch=""):
    if not nodes:
        return f"No GEOMETRY / GEOGRAPHY columns in {cat}{'.' + sch if sch else ''}. Choose another catalog."
    return f"{sum(len(b['children']) for b in nodes)} spatial table(s) in {len(nodes)} schema(s) of {cat}. Pick one in the tree."


# ---------------------------------------------------------------------------- commands
def profile_options():
    return [{"id": n, "label": f"{n} · {h}"[:190]} for n, h in cli_profiles()]


def default_profile(s, opts):
    ids = [o["id"] for o in opts]
    if s.get("profile") in ids:
        return s["profile"]
    try:
        import configparser
        cp = configparser.ConfigParser(interpolation=None, strict=False)
        cp.read(os.environ.get("DATABRICKS_CONFIG_FILE") or os.path.expanduser("~/.databrickscfg"))
        dp = cp.get("__settings__", "default_profile", fallback=None)
        if dp in ids:
            return dp
    except Exception:
        pass
    return "DEFAULT" if "DEFAULT" in ids else (ids[0] if ids else None)


def warehouses_for(profile, s, refresh=False):
    """The profile's warehouses, cached in the settings (listing needs the network)."""
    cache = s.get("warehouses") or {}
    if not refresh and cache.get("profile") == profile and cache.get("list"):
        return cache["list"]
    lst = list_warehouses(profile)
    save_settings({"warehouses": {"profile": profile, "list": lst}})
    return lst


def warehouse_options(lst):
    return [{"id": w["id"], "label": w["label"][:190]} for w in lst]


def default_warehouse(s, lst):
    ids = [w["id"] for w in lst]
    if s.get("warehouse_id") in ids:
        return s["warehouse_id"]
    return ids[0] if ids else None           # running ones come first


def warehouse_note(lst, wid):
    w = next((x for x in lst if x["id"] == wid), None)
    if not w:
        return ""
    if w["state"] == "RUNNING":
        return f"Warehouse {w['name']} is running."
    if w["state"] in ("STARTING",):
        return f"Warehouse {w['name']} is starting; Connect waits for it."
    return f"Warehouse {w['name']} is {w['state'].lower()}: Connect starts it (serverless: seconds; classic: a few minutes)."


def genie_items():
    """What the Ask tab shows: the running question's steps, or the last answer (Genie's or the map explanation)."""
    items = {}
    if ASK["last"] == "explain":
        j = EXPLAIN["job"]
        text = j.progress_text() if j is not None and not j.applied else EXPLAIN["text"]
    else:
        j = GENIE["job"]
        text = j.progress_text() if j is not None and not j.applied else GENIE["text"]
    items["genie-answer"] = {"text": (text or "Ask a question above.")[:3990]}
    if GENIE["follow"] is not None:
        items["followups"] = {"options": [{"id": f"f{i}", "label": fq[:190]} for i, fq in enumerate(GENIE["follow"])]}
    return items


def explain_items():
    return genie_items() if ASK["last"] == "explain" else {}


def cmd_panel_state(p, pv):
    s = settings()
    f = form_fields(s)
    section = pv.get("section") or "map"
    popts = profile_options()
    prof = pv.get("profile") if pv.get("profile") in [o["id"] for o in popts] else default_profile(s, popts)
    items = merge(visibility(section, None, s, pv),
                  {"status": {"text": status_text(s)}, "profile": {"options": popts}, "opts": {"fields": f["opts"]},
                   "sqlform": {"fields": f["sqlform"]}, "askform": {"fields": f["askform"]},
                   "catalog": {"options": [{"id": c, "label": c} for c in s.get("catalogs") or []]}},
                  genie_items())
    if FEATURE["text"]:
        items["feature"] = {**items.get("feature", {}), "text": FEATURE["text"]}
    values = {}
    if prof:
        values["profile"] = prof
        try:
            lst = warehouses_for(prof, s)
            items["warehouse"] = {**items.get("warehouse", {}), "options": warehouse_options(lst)}
            wid = pv.get("warehouse") if pv.get("warehouse") in [w["id"] for w in lst] else default_warehouse(s, lst)
            if wid:
                values["warehouse"] = wid
        except Exception as e:
            items["warehouse"] = {**items.get("warehouse", {}), "options": []}
            items["result"] = {**items.get("result", {}), "text": f"Couldn't list the warehouses of {prof}: {str(e).splitlines()[0][:200]}. "
                                       f"Sign in with: databricks auth login --profile {prof}"}
    tree = s.get("tree") or (cached_tree(s, s["catalog"]) if s.get("catalog") else None)
    if s.get("catalog") and tree is None and s.get("host") and CONN.get("profile"):
        start_meta(s["catalog"], want_catalogs=False)      # never block the panel on the ~20 s scan
    if meta_running():
        j = META["job"]
        items["selected"] = {**items.get("selected", {}), "text": ("Pick a table above." if tree
                                      else f"Looking for tables with a map column in {j.catalog}… {time.time() - j.t0:.0f} s "
                                           "(only the first time)")}
    elif META.get("note"):
        items["result"] = {**items.get("result", {}), "text": META["note"]}
    if tree is not None:
        items["tables"] = {**items.get("tables", {}), "nodes": tree}
    if s.get("catalog"):
        values["catalog"] = s["catalog"]
    if connected(s):
        values["section"] = tab_of(section)
    out = {"panel": {"items": items}}
    if values:
        out["panel"]["values"] = values
    return out


def cmd_pick_profile(p, pv):
    prof = (p.get("profile") or pv.get("profile") or "").strip()
    if not prof:
        return {"panel": {"items": {"warehouse": {"options": []}}}}
    s = settings()
    progress(f"Listing the warehouses of {prof}…")
    try:
        lst = warehouses_for(prof, s, refresh=True)
    except Exception as e:
        return answer(f"Couldn't list the warehouses of {prof}: {str(e).splitlines()[0][:200]}. "
                      f"Sign in with: databricks auth login --profile {prof}", {"warehouse": {"options": []}})
    wid = default_warehouse(s, lst)
    out = answer(f"{len(lst)} warehouse(s) in {prof}. " + warehouse_note(lst, wid) if lst else
                 f"No SQL warehouses you can use in {prof}.", {"warehouse": {"options": warehouse_options(lst)}},
                 {"warehouse": wid} if wid else None)
    out["warehouses"] = [{"id": w["id"], "name": w["name"], "state": w["state"]} for w in lst]
    return out


def cmd_pick_warehouse(p, pv):
    s = settings()
    wid = p.get("warehouse") or pv.get("warehouse")
    lst = (s.get("warehouses") or {}).get("list") or []
    return answer(warehouse_note(lst, wid) or "Connect to use this warehouse.")


def cmd_section(p, pv):
    section = tab_of(p.get("section") or pv.get("section") or "map")
    s = settings()
    items = merge(visibility(section, None, s, pv), genie_items())
    if section == "ask":
        items = merge(items, {"askform": {"fields": form_fields(s)["askform"]}})   # merge: keep its visibility
    return {"panel": {"items": items}}


def cmd_mode(p, pv):
    return cmd_panel_state(p, pv)            # retired tab row (0.5): kept so old scripts don't fail


def cmd_change_connection(p, pv):
    EDIT["conn"] = True
    out = cmd_panel_state(p, pv)
    out["panel"]["items"]["result"] = {"text": "Pick a workspace and a SQL warehouse, then Connect."}
    return out


def cmd_connect(p, pv):
    """Sign in, check Genie and list the warehouses in parallel, then show the cached catalog tree at once. The slow
    listing (catalogs + the spatial-table scan, ~25 s on a big metastore) runs in the background unless "wait": true."""
    from concurrent.futures import ThreadPoolExecutor
    conn_form = pv.get("conn") or {}         # 0.4 panels and scripts
    profile = (p.get("profile") or pv.get("profile") or conn_form.get("profile") or "").strip()
    wh = (p.get("warehouse_id") or p.get("warehouse") or pv.get("warehouse") or conn_form.get("warehouse_id") or "").strip()
    if not profile or not wh:
        raise RuntimeError("Choose a CLI profile and a SQL warehouse.")
    wait = bool(p.get("wait"))
    t0 = time.time()
    try:
        warm_up_warehouse(profile, wh)
    except RuntimeError:
        raise
    except Exception:
        pass                                  # can't read the warehouse: the SQL connection says what's wrong
    progress("Signing in…")
    with ThreadPoolExecutor(max_workers=3) as ex:   # none of these call RustGIS, so they can run beside the sign-in
        f_genie = ex.submit(genie_access, {"profile": profile})
        f_g1 = ex.submit(genie_one_access, profile)
        f_wh = ex.submit(list_warehouses, profile)
        conn, host = connect(profile, wh)
        try:
            cur = conn.cursor()
            cur.execute("SELECT current_user(), current_catalog()")
            user, cat = cur.fetchone()
        finally:
            conn.close()
        progress("Checking Genie…")
        g_ok, g_why = f_genie.result()
        g1_ok = g_ok and f_g1.result()
        try:
            whs = f_wh.result()
        except Exception:
            whs = None
    rt = is_real_time(whs, wh)
    EDIT["conn"] = False
    CONN.update(profile=profile, warehouse_id=wh, rt=rt)
    SCHEMA.clear()
    TIMES.clear()
    old = settings()
    same_ws = old.get("host") == host
    catalogs = (old.get("catalogs") or []) if same_ws else []
    default_cat = old.get("catalog") if same_ws and old.get("catalog") in catalogs else cat
    s = {"profile": profile, "warehouse_id": wh, "host": host, "user": user, "genie_ok": g_ok, "genie1_ok": g1_ok,
         "trees": old.get("trees") if same_ws else None}
    nodes = cached_tree(s, default_cat) if default_cat else None
    if wait or not catalogs:
        if wait:
            progress("Reading the catalogs…")
            c2, _ = connect(profile, wh)
            try:
                cur = c2.cursor()
                cur.execute("SHOW CATALOGS")
                catalogs = sorted(r[0] for r in cur.fetchall() if r[0] not in ("system", "__databricks_internal", "samples"))[:1000]
            finally:
                c2.close()
            if default_cat not in catalogs:
                default_cat = cat if cat in catalogs else (catalogs[0] if catalogs else None)
        catalogs = catalogs or ([default_cat] if default_cat else [])
    if wait and default_cat:
        progress(f"Finding spatial tables in {default_cat}…")
        nodes = list_spatial(default_cat, quiet=True)
    upd = {"profile": profile, "warehouse_id": wh, "host": host, "user": user, "catalogs": catalogs, "catalog": default_cat,
           "tree": nodes, "genie_ok": g_ok, "genie1_ok": g1_ok, "rt": rt}
    if whs is not None:
        upd["warehouses"] = {"profile": profile, "list": whs}
    if wait and nodes is not None:
        upd["trees"] = remember_tree(s, default_cat, nodes)
    save_settings(upd)
    META["note"] = None
    if not wait:
        start_meta(default_cat, want_catalogs=True)
    secs = time.time() - t0
    if nodes is not None:
        tables = browse_report(default_cat, nodes)
        if not wait:
            tables = tables.replace(" Pick one", " (from your last visit; refreshing in the background). Pick one")
    elif default_cat:
        tables = f"Finding the spatial tables in {default_cat} in the background (the first time takes a while; next time it's instant)."
    else:
        tables = ""
    report = (f"Connected as {user} in {secs:.0f} s"
              + (" to a Lakehouse Real-Time warehouse" if rt else "") + ". "
              + (f"{len(catalogs)} catalogs. " if wait or len(catalogs) > 1 else "") + tables
              + ((" Genie: available" + (", with Genie One." if g1_ok else " (Genie One isn't).")) if g_ok
                 else " Genie: not available for this account (Genie options are greyed out)."))
    values = {"profile": profile, "warehouse": wh}
    if default_cat:
        values["catalog"] = default_cat
    items = {"status": {"text": status_text(s)}, "catalog": {"options": [{"id": c, "label": c} for c in catalogs]},
             "tables": {"nodes": nodes or []},
             "selected": {"text": "Choose a table in the tree." if nodes else f"Finding spatial tables in {default_cat}…"},
             "profile": {"options": profile_options()}}
    if whs is not None:
        items["warehouse"] = {"options": warehouse_options(whs)}
    s.update(warehouses={"profile": profile, "list": whs or []}, warehouse_id=wh, profile=profile)
    items = merge(visibility(pv.get("section") or "map", None, s, pv), items,
                  {"status": {"text": status_text(s)}, "askform": {"fields": form_fields(s)["askform"]}})
    values["section"] = tab_of(pv.get("section") or "map")
    return answer(report, items, values)


def is_real_time(whs, wid):
    return any(w.get("id") == wid and w.get("type") == "REALTIME" for w in whs or [])


def cmd_browse(p, pv):
    cat = (pick(p, pv, "catalog") or "").strip()
    sch = (p.get("schema") or "").strip()
    if not cat:
        raise RuntimeError("Choose a catalog.")
    st = settings()
    cached = None if sch else cached_tree(st, cat)
    if QUIET[0] and not sch:                 # a panel click: the cached tree now, the fresh one in the background
        save_settings({"catalog": cat, "tree": cached})
        start_meta(cat, want_catalogs=False)
        if cached is not None:
            return answer(browse_report(cat, cached) + " Refreshing in the background…",
                          {"tables": {"nodes": cached}, "selected": {"text": "Choose a table in the tree."}}, {"catalog": cat})
        return answer(f"Finding the spatial tables in {cat}… (the first time takes a while; next time it's instant)",
                      {"tables": {"nodes": []}, "selected": {"text": f"Finding spatial tables in {cat}…"}}, {"catalog": cat})
    nodes = list_spatial(cat, sch)
    save_settings({"catalog": cat, **({} if sch else {"tree": nodes, "trees": remember_tree(st, cat, nodes)})})
    out = answer(browse_report(cat, nodes, sch), {"tables": {"nodes": nodes}, "selected": {"text": "Choose a table in the tree."}},
                 {"catalog": cat})
    out["tables"] = [c["id"] for b in nodes for c in b["children"]]
    return out


def cmd_select_table(p, pv):
    t = p.get("table") or pv.get("tables") or ""
    if t.startswith("schema:") or t.count(".") != 2:
        return {"panel": {"items": {"selected": {"text": "Choose a table (not a schema) in the tree."}}}}
    s = settings()
    cols = next((c["label"].split("  ·  ", 1)[-1] for b in (s.get("tree") or []) for c in b.get("children") or [] if c.get("id") == t), "")
    return {"panel": {"items": {"selected": {"text": t.split(".")[-1] + (f"  ·  map column {cols}" if cols else "")
                                                     + f"\n{t}"}}}}


def _limit(p, pv):
    return max(1, min(int(pick(p, pv, "limit", "opts") or DEFAULT_LIMIT), MAX_ROWS))


def _table(p, pv):
    t = (p.get("table") or pv.get("tables") or "").strip()
    if not t or t.startswith("schema:"):
        raise RuntimeError("Choose a table in the panel's tree (or pass table).")
    return t


def _name(p, pv):
    return (pick(p, pv, "name", "opts") or "").strip()[:120] or None


def _geom(p, pv):
    return (pick(p, pv, "geometry", "opts") or "").strip() or None


def _h3(p, pv):
    v = p["h3"] if "h3" in p else (pv.get("opts") or {}).get("h3", True)
    return v is not False


def _filter(p, pv):
    """A WHERE condition for the table, run in the warehouse. One condition only: no statements, comments or queries."""
    f = (pick(p, pv, "filter", "opts") or "").strip()
    if not f:
        return None
    bare = sql_skeleton(f, comment=";")          # quote-aware; a comment counts as a second statement
    if ";" in bare or re.search(r"\b(select|insert|update|delete|merge|drop|create|alter|grant|call|union|from|with|"
                                r"into|values|table|exec|execute)\b", bare, re.I):
        raise RuntimeError("The filter is one SQL condition (e.g. road_class = 'primary'); use the SQL tab for queries.")
    if CONN.get("rt") and rt_unsupported(bare):
        raise RuntimeError(f"Lakehouse Real-Time warehouses don't support {', '.join(rt_unsupported(bare))}.")
    return f


def source_for(t, flt):
    return f"(SELECT * FROM {quote_table(t)} WHERE {flt}\n)" if flt else quote_table(t)  # nosec B608 - table quoted; the condition is the user's own, checked by _filter


def _time(p, pv):
    return (pick(p, pv, "time", "opts") or "").strip() or None


def time_column(cols, want):
    """The DATE / TIMESTAMP column to bind to the time slider: the one asked for, or the first ('auto')."""
    if not want:
        return None
    dates = [c for c, t in cols if re.match(r"(?i)(date|timestamp)", t or "")]
    if want.lower() == "auto":
        return dates[0] if dates else None
    match = next((c for c, _ in cols if c.lower() == want.lower()), None)
    if not match:
        raise RuntimeError(f"No column '{want}'. Date and time columns here: {', '.join(dates) or 'none'}.")
    return match


PENDING_TIME = {}          # dynamic layer -> {col, until, next}: bound once RustGIS has drawn some of its features


def bind_time(name, col, retry=False):
    """Put a layer on RustGIS's time slider by its date column. Returns a note for the report. A layer read in place
    can't be bound before it has drawn: with retry, the main loop tries again for a minute (time_tick)."""
    if not col:
        return ""
    try:
        call("time.bind", {"layer": name, "field": col})
        return f" On the time slider by {col}."
    except Exception as e:
        if retry:
            PENDING_TIME[name] = {"col": col, "until": time.time() + 60, "next": time.time() + 1}
            return f" It goes on the time slider by {col} once it has drawn."
        return f" (Couldn't bind the time slider to {col}: {str(e).splitlines()[0][:120]})"


def time_tick():
    for name, j in list(PENDING_TIME.items()):
        if time.time() < j["next"]:
            continue
        if time.time() > j["until"] or name not in LIVE:
            PENDING_TIME.pop(name, None)
            continue
        j["next"] = time.time() + 1
        try:
            call("time.bind", {"layer": name, "field": j["col"]}, timeout=10)
            PENDING_TIME.pop(name, None)
            notify(f"{name}: on the time slider by {j['col']}.")
        except SystemExit:
            raise
        except Exception:
            pass


SMALL_TABLE = 5_000         # "Add to map": up to this many rows, a full copy (complete, styled, simplest)
TILE_MAX = 1_000_000        # big lines / polygons up to this many: vector tiles; beyond, a live layer


def choose_mode(src, geom):
    """How "Add to map" brings a table in: (mode, rows, kind) with mode "fixed" (a full copy), "dynamic" (a live layer
    that loads only the view) or "tiles" (vector tiles). Two quick queries: the row count and one geometry's type."""
    conn, _ = current()
    cur = conn.cursor()
    cols, gcol, expr, _, point_fast = plan(cur, src, geom)
    execute(cur, f"SELECT count(*) FROM {src} AS src")  # nosec B608 - src is a quoted table or the checked filter form
    rows = int(cur.fetchone()[0] or 0)
    kind = "points" if point_fast else None
    if kind is None:
        try:
            execute(cur, f"SELECT ST_GEOMETRYTYPE({expr}) FROM {src} AS src WHERE {expr} IS NOT NULL LIMIT 1")  # nosec B608
            r = cur.fetchone()
            t = str(r[0] if r else "").upper()
            kind = "points" if "POINT" in t else "lines" if "LINE" in t else "polygons" if t else "points"
        except Exception:
            kind = "points"
    if rows <= SMALL_TABLE:
        return "fixed", rows, kind
    if kind == "points" or rows > TILE_MAX:
        return "dynamic", rows, kind
    return "tiles", rows, kind


def cmd_add_table(p, pv):
    t = _table(p, pv)
    flt, want_time = _filter(p, pv), _time(p, pv)
    src = source_for(t, flt)
    mode = p.get("mode") or pv.get("mode") or "dynamic"
    if mode == "auto":
        progress("Looking at the table…")
        mode, rows, kind = choose_mode(src, _geom(p, pv))
        if mode == "tiles":
            name = unique_name((_name(p, pv) or t.split(".")[-1])[:120])
            report, info = build_tiles(src, _geom(p, pv), name, TILE_LIMIT, t)
            out = answer(f"Added '{name}': all {info['features']:,} {kind} as vector tiles, so it stays fast at every zoom "
                         f"(query {report.split('(query ')[-1].split(' s,')[0]} s).")
            out.update(layer=name, mode="tiles", rows=rows)
            return out
        if mode == "fixed":
            name = _name(p, pv) or t.split(".")[-1]
            report, _, name = load(src, _geom(p, pv), name, max(rows, 1), None, label=t, zoom=True, time_want=want_time)
            out = answer(f"Added all {rows:,} rows of {t.split('.')[-1]}. " + report.split(":", 1)[-1].strip().split(". ", 1)[-1])
            out.update(layer=name, mode="fixed", rows=rows)
            return out
        h3 = _h3(p, pv)
        name, L = start_live(t, _geom(p, pv), _limit(p, pv), h3, name=_name(p, pv) or t.split(".")[-1], source=src,
                             time_want=want_time)
        shown = (f"{L['count']:,} in view" if L["kind"] != "h3" else
                 f"more than {L['limit']:,} rows in view, so it shows density cells; zoom in for the points")
        out = answer(f"Added '{name}' as a live layer ({rows:,} rows in all): it loads only what's in view and updates "
                     f"as you move the map. Now: {shown}." + bind_time(name, L.get("time"), retry=True))
        out.update(layer=name, mode="dynamic", rows=rows, kind=L["kind"], count=L["count"])
        return out
    if mode == "dynamic" or p.get("dynamic"):
        h3 = _h3(p, pv)
        save_settings({"h3": h3})
        name, L = start_live(t, _geom(p, pv), _limit(p, pv), h3, name=_name(p, pv), source=src, time_want=want_time)
        msg = (f"Dynamic layer '{name}' ({L['secs']:.1f} s)" + (f", filtered by {flt}" if flt else "") + ". "
               + view_note(name, L) + ". It refreshes as you pan and zoom." + bind_time(name, L.get("time"), retry=True))
        out = answer(msg)
        out["layer"], out["kind"], out["count"] = name, L["kind"], L["count"]
        if L["kind"] == "h3":
            out["density"], out["cells"], out["resolution"] = L["dens"], L["dens_n"], L["res"]
        return out
    in_view = p["in_view"] if "in_view" in p else bool((pv.get("opts") or {}).get("in_view") or pv.get("in-view"))
    bbox = map_extent() if in_view else None
    name = t.split(".")[-1] + (" (view)" if in_view else "")
    report, _, _ = load(src, _geom(p, pv), _name(p, pv) or name, _limit(p, pv), bbox, label=t, zoom=not in_view,
                        time_want=want_time)
    return answer(report)


def cmd_add_in_box(p, pv):
    t = _table(p, pv)
    bbox = p.get("bbox") or (pv.get("area") or {}).get("bbox")
    if not bbox or len(bbox) != 4:
        raise RuntimeError("Draw a box on the map with 'Add table inside a box…' (or pass bbox).")
    want_time = _time(p, pv)
    report, _, _ = load(source_for(t, _filter(p, pv)), _geom(p, pv), _name(p, pv) or (t.split(".")[-1] + " (box)"),
                        _limit(p, pv), bbox, label=t, zoom=False, time_want=want_time)
    return answer(report)


def cmd_refresh_live(p, pv):
    if not LIVE:
        return answer("No dynamic layers to refresh.")
    done = refresh_live(force=True)
    out = answer("\n".join(done) or "Dynamic layers are up to date.")
    out["layers"] = [{"layer": n, "kind": L["kind"], "count": L["count"], "cells": L["dens_n"], "resolution": L["res"]}
                     for n, L in LIVE.items()]
    return out


def cmd_refresh_layers(p, pv):
    """Refresh Databricks layers from the warehouse: the layers chosen in the Layers list, else every one in the map."""
    if not REATTACH["done"]:
        reattach()
    layers = call("host.layers") or []
    reg = registry()
    ours = [l["name"] for l in layers if l.get("name") in reg]
    want = p.get("layers") or [n for n in ours if any(l["name"] == n and l.get("selected") for l in layers)] or ours
    if not want:
        return answer("No Databricks layers in this map to refresh.")
    t0, lines = time.time(), []
    if not ensure_conn(reg.get(want[0])):
        raise RuntimeError("Not connected yet: choose a profile and a warehouse, then Connect.")
    dyn = [n for n in want if n in LIVE]
    for n in want:
        spec = reg.get(n)
        if not spec or n in LIVE or spec.get("kind") == "dynamic":
            continue
        if spec.get("kind") == "tiles":
            lines.append(f"{n}: vector tiles (add them again to re-cut them)")
            continue
        if spec.get("kind") == "lakebase":           # never overwrite unsaved edits from a warehouse query
            lines.append(f"{n}: a Lakebase layer (use 'Save Edits to Lakebase'; it reloads after saving)")
            continue
        progress(f"Refreshing {n}…")
        try:
            count, trunc = refresh_layer(n, spec)
            lines.append(f"{n}: {count:,} features" + (" (row limit reached)" if trunc else ""))
        except Exception as e:
            lines.append(f"{n}: couldn't refresh ({str(e).splitlines()[0][:160]})")
    if dyn:
        lines += refresh_live(force=True, only=set(dyn))
    out = answer("\n".join(lines) + f"\n({time.time() - t0:.1f} s)")
    out["refreshed"], out["following"] = want, list(LIVE)
    if REATTACH.get("skipped"):
        out["not_followed"] = REATTACH["skipped"]
    return out


def cmd_stop_live(p, pv):
    n = len(LIVE)
    stop_live()
    return answer(f"Stopped {n} dynamic layer(s). They stay on the map as they are.",
                  {})


def cmd_sql_layer(p, pv):
    sql_text = clean_sql(pick(p, pv, "sql", "sqlform"))
    name = pick(p, pv, "name", "sqlform") or "Databricks SQL"
    report, _, _ = load(f"({sql_text}\n)", (p.get("geometry") or "").strip() or None, name, _limit(p, pv), label=name)
    return answer(report)


TILE_LIMIT = 1_000_000      # rows fetched once to cut a vector-tile pyramid


def build_tiles(source_sql, geom_col, name, limit, label, minzoom=None, maxzoom=None, path=None):
    """Main thread: one query, then an MBTiles pyramid cut locally (tiles.py), added with map.addTiles."""
    import tiles
    t0 = time.time()
    progress("Querying Databricks for the tiles…")
    fc, trunc, host, cols = fetch(source_sql, geom_col, limit, None, wkb=True)
    if not fc["features"]:
        raise RuntimeError("The query returned no geometry to tile.")
    t1 = time.time()
    layer = re.sub(r"[^\w]+", "_", name).strip("_")[:60] or "databricks"
    path = path or os.path.join(LAYERS_DIR, re.sub(r"[^\w\-]+", "_", label)[:60] + f"-{uuid.uuid4().hex[:6]}.mbtiles")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    info = tiles.write_mbtiles(path, fc["features"], layer, minzoom, maxzoom, name=name,
                               progress=lambda z, a, b: progress(f"Cutting vector tiles: zoom {z} ({a}–{b})…"))
    call("map.addTiles", {"url": path, "kind": "mbtiles", "name": name, "overlay": True, "top": True,
                          "bounds": info["bounds"], "minZoom": info["minzoom"]})
    register(name, {"kind": "tiles", "source": source_sql, "geom": geom_col, "limit": limit, "path": path, "label": label,
                    "minzoom": info["minzoom"], "maxzoom": info["maxzoom"], "host": host or settings().get("host"),
                    "profile": CONN.get("profile"), "warehouse_id": CONN.get("warehouse_id")})
    zoom_to(name, info["bounds"])
    mb = os.path.getsize(path) / 1e6
    return (f"Added '{name}' as vector tiles: {info['features']:,} features"
            + (" (row limit reached)" if trunc else "")
            + f", {info['tiles']:,} tiles at zooms {info['minzoom']}–{info['maxzoom']}, {mb:.1f} MB "
            f"(query {t1 - t0:.1f} s, tiling {time.time() - t1:.1f} s). Drawn by RustGIS at every zoom, no re-query."), info


def cmd_add_tiles(p, pv):
    sql_text = p.get("sql") or (pv.get("sqlform") or {}).get("sql") if (p.get("sql") or pv.get("section") == "sql") else None
    if sql_text:
        source, label = f"({clean_sql(sql_text)}\n)", (pick(p, pv, "name", "sqlform") or "Databricks SQL")
    else:
        t = _table(p, pv)
        source, label = source_for(t, _filter(p, pv)), t
    base = (_name(p, pv) if not sql_text else None) or (label.split(".")[-1] if not sql_text else label) + " (tiles)"
    name = unique_name(base[:120])
    limit = int(p.get("limit") or TILE_LIMIT)
    report, info = build_tiles(source, _geom(p, pv), name, min(limit, 5_000_000), label, p.get("minzoom"), p.get("maxzoom"))
    out = answer(report)
    out.update(layer=name, tiles=info["tiles"], features=info["features"], minzoom=info["minzoom"], maxzoom=info["maxzoom"],
               path=info["path"])
    return out


# ---------------------------------------------------------------------------- Genie commands
def genie_running():
    j = GENIE["job"]
    return bool(j is not None and not j.done)


SCOPES = {"The selected table (Genie Agent)": "table", "The whole workspace (Genie One)": "workspace"}


def genie_scope(p, pv):
    v = p.get("scope") or (pv.get("askform") or {}).get("about") or "table"
    v = ABOUT.get(v, SCOPES.get(v, v))
    return v if v in ("table", "workspace") else "table"


def start_genie(question, table, space_override, pv, s, scope="table"):
    if scope == "workspace":
        if not s.get("genie1_ok"):
            raise RuntimeError("Genie One isn't available for this account or workspace. Ask about the selected table instead.")
    elif not space_override and (not table or table.startswith("schema:")):
        raise RuntimeError("Choose a table in the tree first: Genie answers about the selected table (or paste a Genie space ID).")
    old = GENIE["job"]
    if old is not None and not old.applied:
        old.cancel.set()                          # latest question wins; what it saved (a new space) is still kept
        old.applied = True
        GENIE["orphans"].append(old)
    CONN.setdefault("profile", s["profile"])
    CONN.setdefault("warehouse_id", s["warehouse_id"])
    related = True
    job = GenieJob(question, table, (space_override or "").strip(), related, s, _limit({}, pv), scope)
    GENIE["job"] = job
    return job


def place_genie(job, g):
    """Main thread: Genie's result on the map (a layer), as a table, or a note why not."""
    name = ("Genie One: " if job.scope == "workspace" else "Genie: ") + (job.question[:40] + ("…" if len(job.question) > 40 else ""))
    if g.get("map_error"):
        return f"Couldn't map Genie's result ({g['map_error']}); its answer and SQL are below."
    if g.get("fc") is not None:
        if not g["fc"]["features"]:
            return "Genie's query returned no rows to map."
        return place(name, g["src"], g["gcol"], g["fc"], g["cols"], g["trunc"], job.limit, label=name)[0]
    if g.get("rows"):
        return add_table(None, unique_name(name), job.limit, rows=g["rows"])[0]
    return "" if not g.get("sql") else "Genie's answer has no rows to show; see the answer above."


def finish_genie(job):
    """Main thread: save what the job learned, draw its layer, and set the panel's answer. Returns a one-line summary."""
    job.applied = True
    if job.saves:
        saves = dict(job.saves)
        if "genie_spaces" in saves:
            saves["genie_spaces"] = {**(settings().get("genie_spaces") or {}), **saves["genie_spaces"]}
        save_settings(saves)
    secs = time.time() - job.t0
    if isinstance(job.error, Cancelled):
        GENIE["text"] = f"Cancelled: {job.question[:200]}"
        return "Genie: cancelled."
    if job.error is not None:
        GENIE["text"] = f"Genie couldn't answer: {str(job.error).splitlines()[0][:600]}"
        return GENIE["text"]
    g, parts, note = job.out, [], ""
    if g["created"]:
        parts.append(f"Created Genie space 'RustGIS · {job.table.split('.')[-1]}' for {job.table}.")
    if g["text"]:
        parts.append(g["text"])
    try:
        note = place_genie(job, g)
    except Exception as e:
        note = f"Couldn't add Genie's result to the map ({str(e).splitlines()[0][:200]}); its answer is above."
    parts.append("On the map: " + (note or "nothing (Genie answered without a query)."))
    if g.get("link"):
        parts.append(f"Open in Databricks: {g['link']}")
    if g["sql"]:
        parts.append("SQL Genie ran: " + re.sub(r"\s+", " ", g["sql"])[:600])
    parts.append("Steps: " + " → ".join(label for _, label in job.steps[1:]) + f" ({secs:.0f} s)")
    GENIE["text"] = "\n\n".join(x for x in parts if x)
    GENIE["follow"] = g["follow"]
    save_settings({"genie_follow": g["follow"]})
    if note:
        return note
    reply = re.sub(r"\s+", " ", re.sub(r"[*_`#>]", "", g.get("text") or "")).strip()
    return ("Genie replied without a query, so there's nothing to map: " + (reply[:220] + ("…" if len(reply) > 220 else ""))
            if reply else "Genie answered without a query, so there's nothing to map.")


def push_panel():
    """Ask RustGIS to redraw our panel (it runs panel-state, which shows the Genie job). Off after one failure: hosts
    without panes (rustgis-cli) don't answer between commands: three failures in a row and it stops trying."""
    if PUSH["fails"] >= 3:
        return
    try:
        call("plugin.panel", {"id": PLUGIN_ID, "refresh": True}, timeout=30)
        PUSH["fails"] = 0
    except SystemExit:
        raise
    except Exception:
        PUSH["fails"] += 1


PUSH = {"fails": 0}


def genie_tick():
    """Main loop: show a background Genie job's progress, and its result when it's done."""
    for o in [o for o in GENIE["orphans"] if o.done]:
        GENIE["orphans"].remove(o)
        if o.saves.get("genie_spaces"):            # merge: a newer job may have made spaces too
            save_settings({"genie_spaces": {**o.saves["genie_spaces"], **(settings().get("genie_spaces") or {})}})
    j = GENIE["job"]
    if j is None or j.applied:
        return
    if j.done:
        finish_genie(j)
        push_panel()
    elif j.pushed != j.step or time.time() - (getattr(j, "pushed_at", 0) or 0) > 5:
        j.pushed, j.pushed_at = j.step, time.time()
        push_panel()


def _genie(question, table, space_override, pv, background, scope="table"):
    s = settings()
    if not s.get("profile") or not s.get("warehouse_id"):
        raise RuntimeError("Connect first.")
    job = start_genie(question, table, space_override, pv, s, scope)
    if background:                                # a panel click: answer now; the main loop shows steps and the result
        return {"panel": {"items": merge(genie_items(), {"genie-answer": {"text": job.progress_text()},
                                                         "genie-cancel": {"enabled": True}})}}
    shown = None                                  # a script or rustgis-cli: wait here, telling the steps as progress
    while not job.done:
        if job.step != shown:
            shown = job.step
            progress(f"Genie: {shown}…")
        time.sleep(0.25)
    note = finish_genie(job)
    out = answer(note, genie_items())
    out["genie"] = {"text": GENIE["text"], "sql": (job.out or {}).get("sql"), "steps": [l for _, l in job.steps[1:]],
                    "followups": GENIE["follow"] or []}
    if job.error is not None and not isinstance(job.error, Cancelled):
        raise RuntimeError(GENIE["text"])
    return out


def _require_genie():
    if not settings().get("genie_ok"):
        raise RuntimeError(NO_GENIE)


def cmd_ask_genie(p, pv):
    ASK["last"] = "genie"
    _require_genie()
    question = (pick(p, pv, "question", "askform") or "").strip()
    if not question:
        raise RuntimeError("Type a question for Genie.")
    table = p.get("table") or pv.get("tables") or ""
    return _genie(question, table, p.get("space"), pv, background=QUIET[0] and not p.get("wait"),
                  scope=genie_scope(p, pv))


def cmd_genie_follow(p, pv):
    _require_genie()
    fid = p.get("followup") or pv.get("followups")
    follow = GENIE["follow"] or settings().get("genie_follow") or []
    try:
        question = follow[int(str(fid).lstrip("f"))]
    except (ValueError, IndexError, TypeError):
        raise RuntimeError("Choose a follow-up question.")
    return _genie(question, p.get("table") or pv.get("tables") or "", p.get("space"), pv,
                  background=QUIET[0] and not p.get("wait"), scope=genie_scope(p, pv))


def ensure_models(s):
    """The ready image-capable models, listed once per profile (the Explain tab's dropdown)."""
    if s.get("models") and s.get("models_key") == f"{s.get('profile')}:3":
        return s["models"]
    if not s.get("profile"):
        return []
    progress("Finding image-capable models…")
    models = list_models(s["profile"])
    save_settings({"models": models, "models_key": f"{s['profile']}:3"})
    s.update(models=models, models_key=f"{s['profile']}:3")
    return models


def cmd_explain(p, pv):
    ASK["last"] = "explain"
    s = settings()
    if not s.get("profile"):
        raise RuntimeError("Connect first: Explain this Map uses a model in your Databricks workspace.")
    form = {}
    models = ensure_models(s)
    model = p.get("model") or form.get("model") or (models[0] if models else DEFAULT_MODEL)
    prompt = (p.get("question") or form.get("question") or "").strip() or PROMPTS.get(p.get("prompt") or form.get("prompt") or "",
                                                                                      PROMPTS["Explain this map"])
    old = EXPLAIN["job"]
    if old is not None and not old.applied:
        old.cancel.set()
        old.applied = True
    progress("Capturing the map…")
    os.makedirs(CACHE_DIR, exist_ok=True)
    png = os.path.join(CACHE_DIR, "explain-map.png")
    call("share.exportMap", {"path": png, "width": 1024, "height": 768})
    job = ExplainJob(png, map_context(), model, prompt, s["profile"])
    EXPLAIN["job"] = job
    if QUIET[0] and not p.get("wait"):
        return {"panel": {"items": explain_items()}}
    while not job.done:
        time.sleep(0.25)
    note = finish_explain(job)
    if job.error is not None and not isinstance(job.error, Cancelled):
        raise RuntimeError(EXPLAIN["text"])
    out = answer(note, explain_items())
    out["explanation"], out["model"] = job.out["text"] if job.out else "", model
    return out


def cmd_explain_cancel(p, pv):
    j = EXPLAIN["job"]
    if j is None or j.done:
        return answer("Nothing to cancel.", {"explain-cancel": {"enabled": False}})
    j.cancel.set()
    return answer("Cancelling…", {"explain-cancel": {"enabled": False}})


def explain_tick():
    j = EXPLAIN["job"]
    if j is None or j.applied:
        return
    if j.done:
        finish_explain(j)
        push_panel()
    elif j.pushed != j.step or time.time() - (getattr(j, "pushed_at", 0) or 0) > 5:
        j.pushed, j.pushed_at = j.step, time.time()
        push_panel()


def sql_string(text):
    """A Databricks SQL string literal (for a COMMENT, where parameters can't go)."""
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'") + "'"


def cmd_save_genie_view(p, pv):
    """Save Genie's last query as a Unity Catalog view: governed, shareable, and a layer source like any table."""
    j = GENIE["job"]
    sql_text = (j.out or {}).get("sql") if j is not None and j.done and j.error is None else None
    if not sql_text:
        raise RuntimeError("Ask Genie first: its last answer needs a query to save.")
    if CONN.get("rt"):
        raise RuntimeError("Lakehouse Real-Time warehouses only run queries. Pick a Serverless or Pro warehouse, "
                           "Connect, then save the view.")
    view = (p.get("view") or "").strip()
    if not view:
        if not j.table or j.table.count(".") != 2:
            raise RuntimeError("Give the view a full name: catalog.schema.view_name.")
        slug = re.sub(r"[^a-z0-9]+", "_", j.question.lower()).strip("_")[:40] or "answer"
        view = ".".join(j.table.split(".")[:2] + [f"rustgis_genie_{slug}"])
    if view.count(".") != 2 or not all(re.fullmatch(r"[\w\-]+", x) for x in view.split(".")):
        raise RuntimeError("The view name is catalog.schema.view_name (letters, digits, _ and -).")
    body = clean_sql(sql_text)
    conn, _ = current()
    cur = conn.cursor()
    verb = "CREATE OR REPLACE VIEW" if p.get("replace") else "CREATE VIEW"
    comment = sql_string(f"Saved from RustGIS (databricks-sql plugin). Genie question: {j.question}"[:900])
    execute(cur, f"{verb} {quote_table(view)} COMMENT {comment} AS\n{body}")  # nosec B608 - view name checked and quoted; body is Genie's own SELECT
    save_settings({"tree": None})                # the tree should show the new view on the next browse
    out = answer(f"Saved Genie's answer as the view {view}. It's governed by Unity Catalog like any table: share it, "
                 "or add it to the map from the tree (choose its catalog again to refresh the tree).")
    out["view"] = view
    return out


SHARE_KEYS = ("kind", "source", "geom", "limit", "bbox", "label", "h3", "time", "minzoom", "maxzoom", "host")


def cmd_share_sources(p, pv):
    """Write the Databricks sources of this map's layers to a JSON file a colleague opens with open-shared: each layer
    is re-created from Databricks under their own sign-in, so Unity Catalog decides what they see. No credentials,
    profile names or warehouse ids are written."""
    try:
        names = [l.get("name") for l in call("host.layers") or []]
    except Exception:
        names = []
    try:
        names += [t.get("name") for t in (call("info.project") or {}).get("tileLayers") or [] if isinstance(t, dict)]
    except Exception:
        pass
    reg = registry()
    layers = [{"name": n, **{k: reg[n].get(k) for k in SHARE_KEYS if reg[n].get(k) is not None}}
              for n in dict.fromkeys(names) if n in reg and reg[n].get("kind") in ("dynamic", "fixed", "tiles")]
    if not layers:
        raise RuntimeError("This map has no Databricks layers to share.")
    path = os.path.expanduser((p.get("path") or "").strip()) or os.path.join(
        os.path.expanduser("~/Desktop") if os.path.isdir(os.path.expanduser("~/Desktop")) else CACHE_DIR,
        f"databricks-layers-{time.strftime('%Y%m%d-%H%M')}.json")
    if not path.endswith(".json"):
        path += ".json"
    _write_json(path, {"format": "rustgis-databricks-sources", "version": 1, "plugin": VERSION, "layers": layers})
    out = answer(f"Wrote {len(layers)} layer source(s) to {path}. Send it with the project: a colleague runs "
                 "'Open shared sources' on it, and each layer is re-created from Databricks under their sign-in.")
    out.update(path=path, layers=[l["name"] for l in layers])
    return out


def cmd_open_shared(p, pv):
    """Re-create the layers of a shared-sources file from Databricks, with this user's connection."""
    path = os.path.expanduser((p.get("path") or "").strip())
    doc = _read_json(path, None) if path else None
    if not doc or doc.get("format") != "rustgis-databricks-sources":
        raise RuntimeError("Choose a file written by 'Share Databricks sources'.")
    current()                                    # connected? (a clear error if not)
    here, done, failed = settings().get("host"), [], []
    for e in doc.get("layers") or []:
        name, kind, src = e.get("name") or "Databricks layer", e.get("kind"), e.get("source")
        try:
            if not src or kind not in ("dynamic", "fixed", "tiles"):
                raise RuntimeError("unknown kind")
            if not trusted_source(src) and not p.get("allow_sql"):
                raise RuntimeError("its source is free SQL; read it in the file, then open with \"allow_sql\": true to run it")
            if kind == "dynamic":
                n, _ = start_live(e.get("label") or name, e.get("geom"), int(e.get("limit") or DEFAULT_LIMIT),
                                  e.get("h3", True), name=name, source=src, label=e.get("label"), time_want=e.get("time"))
            elif kind == "fixed":
                _, _, n = load(src, e.get("geom"), name, int(e.get("limit") or DEFAULT_LIMIT), e.get("bbox"),
                               label=e.get("label") or name, zoom=False, time_want=e.get("time"))
            else:
                n = unique_name(name)
                build_tiles(src, e.get("geom"), n, int(e.get("limit") or TILE_LIMIT), e.get("label") or name,
                            e.get("minzoom"), e.get("maxzoom"))
            done.append(n)
        except Exception as ex:
            failed.append(f"{name}: {str(ex).splitlines()[0][:160]}")
    other = any(e.get("host") and here and e["host"] != here for e in doc.get("layers") or [])
    report = (f"Re-created {len(done)} of {len(doc.get('layers') or [])} layer(s) from Databricks."
              + (" They were shared from another workspace; the same tables must exist in yours." if other else "")
              + ("\nCouldn't: " + "; ".join(failed) if failed else ""))
    out = answer(report)
    out.update(layers=done, failed=failed)
    return out


def _lakebase(p):
    """(psycopg connection, details) for the project in params, or the one used last."""
    import lakebase
    from databricks.sdk import WorkspaceClient
    profile = (p.get("profile") or LAKEBASE.get("profile") or CONN.get("profile") or settings().get("profile") or "").strip()
    project = (p.get("project") or LAKEBASE.get("project") or "").strip()
    if not profile:
        raise RuntimeError("Connect to Databricks first (or pass profile).")
    w = WorkspaceClient(config=sdk_config(profile))
    if not project:
        names = [x.name.split("/")[-1] for x in w.postgres.list_projects()][:40]
        raise RuntimeError("Name a Lakebase project: " + (", ".join(names) or "none in this workspace"))
    progress("Signing in to Lakebase…")
    conn, d = lakebase.connect(w, project, p.get("branch") or LAKEBASE.get("branch_arg"), p.get("endpoint"),
                               (p.get("database") or LAKEBASE.get("database") or "databricks_postgres").strip())
    LAKEBASE.update(profile=profile, project=project, branch_arg=p.get("branch") or LAKEBASE.get("branch_arg"),
                    database=d["database"])
    return conn, d


def cmd_lakebase_connect(p, pv):
    """List a Lakebase project's PostGIS tables (signed in with a 1-hour Databricks credential)."""
    import lakebase
    conn, d = _lakebase(p)
    try:
        tables = lakebase.spatial_tables(conn)
    finally:
        conn.close()
    out = answer(f"Lakebase {d['branch'].split('/')[1]} / {d['branch'].split('/')[-1]} / {d['database']} as {d['user']}: "
                 + (f"{len(tables)} PostGIS table(s): " + ", ".join(t["table"] for t in tables[:30]) +
                    ". Add one with lakebase-add to edit it." if tables else "no PostGIS tables."))
    out.update(tables=tables, **d)
    return out


def cmd_lakebase_add(p, pv):
    """A Lakebase PostGIS table as a layer you can edit: rows go to a GeoPackage (and a snapshot of it), and
    lakebase-save writes your edits back by primary key."""
    import lakebase
    import shutil
    table = (p.get("table") or "").strip()
    if not table:
        raise RuntimeError("Name the Lakebase table (schema.table).")
    conn, d = _lakebase(p)
    try:
        info = lakebase.table_info(conn, table, p.get("geometry"))
        where = _filter({"filter": p.get("where")}, {}) if (p.get("where") or "").strip() else None   # same check as filters
        limit = max(1, min(int(p.get("limit") or 50_000), MAX_ROWS))
        feats = lakebase.fetch(conn, info, where, limit)
    finally:
        conn.close()
    name = unique_name((p.get("name") or f"{info['table']} (Lakebase)").strip()[:120])
    path = new_layer_path(f"lakebase_{info['schema']}_{info['table']}")
    types = gpkg_types([(c, "STRING" if t in ("text", "character varying", "uuid", "json", "jsonb") else
                         "DOUBLE" if t in ("double precision", "real", "numeric") else
                         "BIGINT" if t in ("integer", "bigint", "smallint") else "DATE" if t == "date" else
                         "TIMESTAMP" if t.startswith("timestamp") else "BOOLEAN" if t == "boolean" else "STRING")
                        for c, t in info["cols"]])
    fc = {"type": "FeatureCollection", "features": feats}
    spec = {"kind": "lakebase", "source": f"{info['schema']}.{info['table']}", "lakebase": {**info, "cols": info["cols"]},
            "project": LAKEBASE["project"], "branch": d["branch"], "database": d["database"], "endpoint": d["endpoint"],
            "where": where, "limit": limit, "path": path, "snapshot": path[:-5] + ".orig.gpkg", "types": types, "label": name,
            "profile": LAKEBASE["profile"]}
    _write(path, fc, types_hint=types, bounds=fc_bounds(fc), meta=spec)
    shutil.copyfile(path, spec["snapshot"])
    call("layer.addData", {"path": path, "name": name, "stream": True})
    register(name, spec)
    zoom_to(name, fc_bounds(fc))
    out = answer(f"Added '{name}': {len(feats):,} rows from Lakebase {info['schema']}.{info['table']} "
                 + (f"(the first {limit:,} by {info['pk']}; saving only touches those) " if len(feats) >= limit else "")
                 + f"(key {info['pk']}, SRID {info['srid']}). Edit it in RustGIS and save the edits, then run "
                 "'Save Edits to Lakebase' (lakebase-save) to write them back.")
    out.update(layer=name, rows=len(feats))
    return out


def cmd_lakebase_save(p, pv):
    """Write a Lakebase layer's saved edits back: INSERT / UPDATE / DELETE by primary key in one transaction, then
    reload it from Lakebase. With preview, only count the changes."""
    import lakebase
    import shutil
    reg = registry()
    names = [p["layer"]] if p.get("layer") else [n for n, v in reg.items() if v.get("kind") == "lakebase"]
    try:
        on_map = {l.get("name") for l in call("host.layers") or []}
    except Exception:
        on_map = set()
    names = [n for n in names if n in reg and reg[n].get("kind") == "lakebase" and (p.get("layer") or n in on_map)]
    if not names:
        raise RuntimeError("No Lakebase layer to save (add one with lakebase-add).")
    lines, totals = [], []
    for name in names:
        spec = reg[name]
        info = spec["lakebase"]
        ins, upd, dels = lakebase.diff(spec["snapshot"], spec["path"], info["pk"], info["cols"])
        counts = f"{len(ins)} new, {len(upd)} changed, {len(dels)} deleted"
        before = len(lakebase.gpkg_rows(spec["snapshot"], info["pk"], [c for c, _ in info["cols"]]))
        if dels and not p.get("preview") and not p.get("confirm_deletes") and (len(dels) > 50 or len(dels) > 0.2 * before):
            raise RuntimeError(f"{name}: this would delete {len(dels):,} of {before:,} rows in Lakebase. Check with "
                               "'preview', then save again with \"confirm_deletes\": true.")
        if p.get("preview") or not (ins or upd or dels):
            lines.append(f"{name}: {counts}" + (" (preview: nothing written)" if p.get("preview") and (ins or upd or dels) else ""))
            continue
        conn, _ = _lakebase({"project": spec["project"], "branch": spec["branch"], "database": spec["database"],
                             "profile": spec.get("profile")})
        try:
            res = lakebase.apply(conn, info, ins, upd, dels)
            shutil.copyfile(spec["path"], spec["snapshot"])    # committed: never apply these changes twice
            limit = int(spec.get("limit") or 50_000)
            try:
                feats = lakebase.fetch(conn, info, spec.get("where"), limit)     # fresh keys for the new rows
            except Exception as e:
                totals.append(res)
                lines.append(f"{name}: wrote {counts} to Lakebase, but couldn't reload it ({str(e).splitlines()[0][:120]}); "
                             "new rows show without their keys until you add the table again")
                continue
        finally:
            conn.close()
        fc = {"type": "FeatureCollection", "features": feats}
        _write(spec["path"], fc, types_hint=spec.get("types"), bounds=fc_bounds(fc), meta=spec)
        shutil.copyfile(spec["path"], spec["snapshot"])
        _reload(name)
        totals.append(res)
        lines.append(f"{name}: wrote {counts} to Lakebase {spec['source']} and reloaded it ({len(feats):,} rows"
                     + (f", the first {limit:,}" if len(feats) >= limit else "") + ")")
    out = answer(". ".join(lines) + ".")
    out["results"] = totals
    return out


LAKEBASE = {}


def cmd_ask(p, pv):
    """One question box: the selected table (Genie), all my data (Genie One) or this map (Explain)."""
    form = pv.get("askform") or {}
    question = (p.get("question") or form.get("question") or "").strip()
    about = p.get("about") or form.get("about") or "table"
    about = ABOUT.get(about, about)
    s = settings()
    if about == "map":
        ASK["last"] = "explain"
        out = cmd_explain({k: v for k, v in {"question": question or None, "wait": p.get("wait"),
                                              "model": p.get("model")}.items() if v}, pv)
    else:
        if not s.get("genie_ok"):
            raise RuntimeError(NO_GENIE)
        if not question:
            raise RuntimeError("Type a question first.")
        if about == "table" and not (p.get("table") or pv.get("tables") or "").count(".") == 2 and not p.get("space"):
            raise RuntimeError("Pick a table in the Map data tab first, or ask about \"All my data\".")
        ASK["last"] = "genie"
        out = cmd_ask_genie({k: v for k, v in {"question": question, "scope": about, "table": p.get("table"),
                                                "space": p.get("space"), "wait": p.get("wait")}.items() if v}, pv)
    out.setdefault("panel", {}).setdefault("items", {})
    out["panel"]["items"] = merge(out["panel"]["items"], visibility("ask", None, settings(), pv), genie_items())
    return out


def cmd_ask_dialog(p, pv):
    """The ribbon's Ask: a small dialog, answered in it (it waits for the answer)."""
    return cmd_ask({**p, "wait": True}, pv)


def cmd_add(p, pv):
    """The panel's one Add button: the selected table (the plugin picks how), or the SQL form with 'Write SQL'."""
    if p.get("sql") or pv.get("sqlmode"):
        return cmd_sql_layer(p, pv)
    return cmd_add_table({**p, "mode": p.get("mode") or "auto"}, pv)


def cmd_genie_cancel(p, pv):
    if explain_running() and ASK["last"] == "explain":
        return cmd_explain_cancel(p, pv)
    j = GENIE["job"]
    if j is None or j.done:
        return answer("Genie isn't working on anything.", {"genie-cancel": {"enabled": False}})
    j.cancel.set()
    return answer("Cancelling…", {"genie-answer": {"text": j.progress_text() + "\n\nCancelling…"}, "genie-cancel": {"enabled": False}})


def cmd_genie_new(p, pv):
    j = GENIE["job"]
    if j is not None and not j.applied:
        j.cancel.set()
        j.applied = True
        GENIE["orphans"].append(j)
    GENIE["job"] = None
    save_settings({"genie_conv": None, "genie1_conv": None, "genie_follow": []})
    GENIE.update(text="—", follow=[])
    return answer("New Genie conversation: the next question starts fresh.",
                  {"genie-answer": {"text": "—"}, "followups": {"options": []}, "genie-cancel": {"enabled": False}})


COMMANDS = {"connect": cmd_connect, "browse": cmd_browse, "add-table": cmd_add_table, "add-in-box": cmd_add_in_box, "add-tiles": cmd_add_tiles,
            "add": cmd_add, "ask": cmd_ask, "ask-dialog": cmd_ask_dialog, "change-connection": cmd_change_connection,
            "save-genie-view": cmd_save_genie_view, "share-sources": cmd_share_sources, "open-shared": cmd_open_shared,
            "lakebase-connect": cmd_lakebase_connect, "lakebase-add": cmd_lakebase_add, "lakebase-save": cmd_lakebase_save,
            "sql-layer": cmd_sql_layer, "select-table": cmd_select_table, "panel-state": cmd_panel_state,
            "section": cmd_section, "mode": cmd_mode, "refresh-live": cmd_refresh_live, "stop-live": cmd_stop_live,
            "ask-genie": cmd_ask_genie, "genie-follow": cmd_genie_follow, "genie-new": cmd_genie_new,
            "genie-cancel": cmd_genie_cancel, "refresh-layers": cmd_refresh_layers, "explain": cmd_explain,
            "explain-cancel": cmd_explain_cancel, "pick-profile": cmd_pick_profile, "pick-warehouse": cmd_pick_warehouse}


def run_command(msg):
    req = msg["command"]
    quiet = QUIET[0]                              # a nested panel-state (plugin.panel refresh) mustn't change the outer one's
    try:
        fn = COMMANDS.get(req.get("id"))
        pv = (req.get("panel") or {}).get("values") or {}
        if not fn:
            send({"error": f"unknown command '{req.get('id')}'", "id": msg.get("id")})
            return
        QUIET[0] = not (req.get("params") or {})
        if not REATTACH["done"] and req.get("id") not in ("panel-state",):
            try:
                reattach()                              # the session started on a project that has our layers
            except SystemExit:
                raise
            except Exception as e:
                log(f"Re-attach failed: {e}")
        send({"ok": clean_panel(fn(req.get("params") or {}, pv)), "id": msg.get("id")})
    except SystemExit:
        raise
    except Exception as e:
        send({"error": f"{type(e).__name__}: {e}", "id": msg.get("id")})
    finally:
        QUIET[0] = quiet


# ---------------------------------------------------------------------------- main loop
def main():
    threading.Thread(target=_reader, daemon=True).start()
    view_changed_at = None
    while True:
        msg = _pending.pop(0) if _pending else None
        if msg is None:
            try:
                msg = _inbox.get(timeout=0.05)
            except queue.Empty:
                msg = "tick"
            if msg is _EOF:
                return                                  # stdin closed: exit with RustGIS
        if isinstance(msg, dict) and "command" in msg:
            run_command(msg)
        elif isinstance(msg, dict) and msg.get("event") == "view":
            view_changed_at = time.time()
        elif isinstance(msg, dict) and msg.get("event") == "project":
            LIVE.clear()                                # another project: its layers, not the last one's
            try:
                reattach()
            except SystemExit:
                raise
            except Exception as e:
                log(f"Re-attach failed: {e}")
        elif isinstance(msg, dict) and msg.get("event") == "selection" and any(L.get("slim") for L in LIVE.values()):
            try:
                show_selected()
            except SystemExit:
                raise
            except Exception as e:
                log(f"Selected feature: {e}")
        elif isinstance(msg, dict) and msg.get("event") == "layers" and LIVE:
            try:
                forget_removed({l.get("name") for l in call("host.layers") or []})
            except SystemExit:
                raise
            except Exception:
                pass
        try:
            if view_changed_at and LIVE and time.time() - view_changed_at >= debounce_s():
                view_changed_at = None
                schedule_refresh()
            if WORKER is not None:
                apply_results()
        except SystemExit:
            raise
        except Exception as e:
            notify(f"Dynamic refresh failed: {e}", error=True)
        try:
            meta_tick()
            time_tick()
            genie_tick()
            explain_tick()
        except SystemExit:
            raise
        except Exception as e:
            GENIE["job"] and setattr(GENIE["job"], "applied", True)
            notify(f"Genie: {e}", error=True)


if __name__ == "__main__":
    main()
