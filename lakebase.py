"""Lakebase Postgres (PostGIS) for the databricks-sql plugin: read a table into a GeoPackage layer RustGIS can edit,
then write the edits back (INSERT / UPDATE / DELETE by primary key, one transaction).

RustGIS doesn't let plugins open databases, so the plugin does it here, signed in with a 1-hour Databricks OAuth
credential for the Lakebase endpoint (never a stored password).
"""
import json
import sqlite3
import time


def ident(name):
    """A Postgres identifier, double-quoted."""
    return '"' + str(name).replace('"', '""') + '"'


def qualified(table):
    parts = str(table).split(".")
    if len(parts) == 1:
        parts = ["public"] + parts
    if len(parts) != 2:
        raise ValueError("A Lakebase table is schema.table.")
    return parts[0], parts[1]


def endpoint(w, project, branch=None, endpoint_name=None):
    """The read-write endpoint of a project's branch (production by default): (endpoint, branch name)."""
    if endpoint_name:
        return w.postgres.get_endpoint(name=endpoint_name), endpoint_name.split("/endpoints/")[0]
    proj = project if project.startswith("projects/") else f"projects/{project}"
    branches = list(w.postgres.list_branches(parent=proj))
    if not branches:
        raise RuntimeError(f"{proj} has no branches.")
    want = branch if not branch or branch.startswith("projects/") else f"{proj}/branches/{branch}"
    b = (next((x for x in branches if x.name == want), None) if want else
         next((x for x in branches if x.name.endswith("/production")), None) or branches[0])
    if b is None:
        raise RuntimeError(f"No branch {branch} in {proj}: " + ", ".join(x.name.split("/")[-1] for x in branches))
    eps = list(w.postgres.list_endpoints(parent=b.name))

    def kind(e):
        return str(getattr(e.status, "endpoint_type", None) or getattr(getattr(e, "spec", None), "endpoint_type", "") or "")
    rw = next((e for e in eps if "READ_WRITE" in kind(e)), eps[0] if eps else None)
    if rw is None:
        raise RuntimeError(f"{b.name} has no compute endpoint.")
    return w.postgres.get_endpoint(name=rw.name), b.name


def connect(w, project, branch=None, endpoint_name=None, database="databricks_postgres"):
    """(psycopg connection, details) for a Lakebase project, signed in as the Databricks user."""
    import psycopg
    ep, br = endpoint(w, project, branch, endpoint_name)
    host = ep.status.hosts.host
    user = w.current_user.me().user_name
    token = w.postgres.generate_database_credential(endpoint=ep.name).token
    conn = psycopg.connect(host=host, port=5432, dbname=database, user=user, password=token, sslmode="require",
                           connect_timeout=30, application_name="rustgis-databricks-plugin")
    return conn, {"endpoint": ep.name, "branch": br, "host": host, "user": user, "database": database}


def spatial_tables(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT f_table_schema, f_table_name, f_geometry_column, srid, type FROM geometry_columns "
                    "WHERE f_table_schema NOT IN ('pg_catalog', 'information_schema', 'topology', 'tiger') "
                    "ORDER BY 1, 2 LIMIT 500")
        return [{"table": f"{s}.{t}", "geom": g, "srid": srid, "type": typ} for s, t, g, srid, typ in cur.fetchall()]


def table_info(conn, table, geom=None):
    """Columns, primary key, geometry column and SRID of a PostGIS table."""
    schema, name = qualified(table)
    with conn.cursor() as cur:
        cur.execute("SELECT f_geometry_column, srid FROM geometry_columns WHERE f_table_schema = %s AND f_table_name = %s",
                    (schema, name))
        geoms = cur.fetchall()
        if not geoms:
            raise RuntimeError(f"{schema}.{name} has no PostGIS geometry column (or doesn't exist).")
        gcol, srid = next(((g, s) for g, s in geoms if g == geom), geoms[0]) if geom else geoms[0]
        cur.execute("SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
                    "WHERE i.indrelid = %s::regclass AND i.indisprimary", (f"{ident(schema)}.{ident(name)}",))
        pk = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
                    "ORDER BY ordinal_position", (schema, name))
        cols = [(c, t) for c, t in cur.fetchall() if c != gcol]
    if len(pk) != 1:
        raise RuntimeError(f"{schema}.{name} needs a one-column primary key to save edits back "
                           f"({'it has none' if not pk else 'it has ' + ', '.join(pk)}).")
    return {"schema": schema, "table": name, "geom": gcol, "srid": int(srid or 4326) or 4326, "pk": pk[0], "cols": cols}


def fetch(conn, info, where=None, limit=50_000):
    """Rows as {"wkb", "properties"} in lon/lat (EPSG:4326)."""
    sel = ", ".join(ident(c) for c, _ in info["cols"])
    g = ident(info["geom"])
    geom4326 = f"ST_AsBinary(ST_Transform({g}, 4326))" if info["srid"] not in (0, 4326) else f"ST_AsBinary({g})"
    q = (f"SELECT {sel}, {geom4326} FROM {ident(info['schema'])}.{ident(info['table'])} WHERE {g} IS NOT NULL"  # nosec B608 - identifiers quoted; where passed main._filter
         + (f" AND ({where})" if where else "") + f" ORDER BY {ident(info['pk'])} LIMIT {int(limit)}")
    feats = []
    with conn.cursor() as cur:
        cur.execute(q)
        names = [d.name for d in cur.description]
        for row in cur.fetchall():
            props = {}
            for n, v in zip(names[:-1], row[:-1]):
                if hasattr(v, "isoformat"):
                    v = v.isoformat()
                elif v is not None and not isinstance(v, (str, int, float, bool)):
                    v = float(v) if type(v).__name__ == "Decimal" else json.dumps(v) if isinstance(v, (dict, list)) else str(v)
                props[n] = v
            feats.append({"wkb": bytes(row[-1]), "properties": props})
    return feats


# ---------------------------------------------------------------------------- GeoPackage → rows
def gpkg_wkb(blob):
    """The WKB inside a GeoPackage geometry blob (any envelope), or None."""
    if blob is None:
        return None
    b = bytes(blob)
    if b[:2] != b"GP":
        return b                                         # already plain WKB
    flags = b[3]
    env = (flags >> 1) & 0x07
    size = {0: 0, 1: 32, 2: 48, 3: 48, 4: 64}.get(env, 0)
    if flags & 0x10:                                     # empty geometry
        return None
    return b[8 + size:]


RENAMED = {"fid_": "fid", "geom_": "geom"}      # the plugin's GeoPackages rename these (they're the file's own columns)
NOT_WRITABLE = ("bytea", "ARRAY", "USER-DEFINED", "json", "jsonb", "tsvector", "xml")   # shown, never written back


def gpkg_rows(path, pk, colnames=()):
    """{pk value or ('new', fid): (props, wkb)} of a GeoPackage layer the plugin wrote (and the user edited)."""
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        table = con.execute("SELECT table_name FROM gpkg_contents WHERE data_type = 'features' LIMIT 1").fetchone()[0]
        gcol = con.execute("SELECT column_name FROM gpkg_geometry_columns WHERE table_name = ?", (table,)).fetchone()[0]
        cur = con.execute(f'SELECT * FROM "{table}"')  # nosec B608 - the GeoPackage's own table name
        names = [d[0] for d in cur.description]
        out = {}
        for r in cur.fetchall():
            row = dict(zip(names, r))
            fid = row.pop("fid", None)
            wkb = gpkg_wkb(row.pop(gcol, None))
            for gk, orig in RENAMED.items():
                if gk in row and orig in colnames:
                    row[orig] = row.pop(gk)
            key = row.get(pk)
            if key is not None and key in out:
                raise RuntimeError(f"Two features have {pk} = {key}. Give the copy a new (empty) {pk} and save again.")
            out[key if key is not None else ("new", fid)] = (row, wkb)
        return out
    finally:
        con.close()


def _coerce(v, typ):
    """A GeoPackage value as Postgres expects it (SQLite has no booleans: 0/1)."""
    if v is None:
        return None
    if typ == "boolean":
        return bool(v)
    if typ in ("integer", "bigint", "smallint") and isinstance(v, float) and v.is_integer():
        return int(v)
    return v


def diff(orig_path, edited_path, pk, columns):
    """(inserts, updates, deletes): what changed between the snapshot taken at load and the edited layer.
    updates: (key, {column: value}, geometry_changed, wkb or None for a cleared geometry)."""
    names = [c for c, _ in columns]
    types = dict(columns)
    a, b = gpkg_rows(orig_path, pk, names), gpkg_rows(edited_path, pk, names)
    cols = [c for c, t in columns if not any(t.startswith(x) for x in NOT_WRITABLE)]
    inserts, updates, deletes = [], [], []
    for k, (props, wkb) in b.items():
        if isinstance(k, tuple) or k not in a:
            inserts.append(({c: _coerce(props.get(c), types[c]) for c in cols
                             if c in props and not (c == pk and props.get(c) is None)}, wkb))
            continue
        oprops, owkb = a[k]
        changed = {c: _coerce(props.get(c), types[c]) for c in cols if c != pk and c in props and props.get(c) != oprops.get(c)}
        if changed or wkb != owkb:
            updates.append((k, changed, wkb != owkb, wkb))
    deletes = [k for k in a if k not in b and not isinstance(k, tuple)]
    return inserts, updates, deletes


def apply(conn, info, inserts, updates, deletes):
    """Write the changes in one transaction (all or nothing). Geometry goes back in the table's own SRID."""
    t = f"{ident(info['schema'])}.{ident(info['table'])}"
    g, srid, pk = ident(info["geom"]), info["srid"], ident(info["pk"])
    back = (lambda p: f"ST_Transform(ST_SetSRID(ST_GeomFromWKB({p}), 4326), {srid})") if srid not in (0, 4326) else \
        (lambda p: f"ST_SetSRID(ST_GeomFromWKB({p}), {srid or 4326})")
    with conn.transaction():
        with conn.cursor() as cur:
            for k in deletes:
                cur.execute(f"DELETE FROM {t} WHERE {pk} = %s", (k,))  # nosec B608 - identifiers quoted
            for k, changed, geom_changed, wkb in updates:
                sets, vals = [f"{ident(c)} = %s" for c in changed], list(changed.values())
                if geom_changed and wkb is not None:
                    sets.append(f"{g} = {back('%s')}")
                    vals.append(wkb)
                elif geom_changed:
                    sets.append(f"{g} = NULL")              # the geometry was cleared
                if sets:
                    cur.execute(f"UPDATE {t} SET {', '.join(sets)} WHERE {pk} = %s", vals + [k])  # nosec B608
            for props, wkb in inserts:
                names = [ident(c) for c in props] + [g]
                marks = ["%s"] * len(props) + [back("%s")]
                cur.execute(f"INSERT INTO {t} ({', '.join(names)}) VALUES ({', '.join(marks)})",  # nosec B608
                            list(props.values()) + [wkb])
    return {"inserted": len(inserts), "updated": len(updates), "deleted": len(deletes), "at": time.time()}

