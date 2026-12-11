---
name: databricks-map
description: Map data from Databricks (Unity Catalog tables, SQL, Genie answers) in RustGIS with the databricks-sql plugin. Use when the user asks to show, map, query, aggregate (H3), or explain Databricks / Lakehouse / Unity Catalog / Genie data on the map.
---

# Mapping Databricks data with the databricks-sql plugin

The plugin's commands are `plugin:databricks-sql/<command>` with a JSON object of params. Each answer has a
one-line `report`: read it, because it gives the **actual layer name** (it can differ from the one you asked for,
e.g. "Stores 2") and row counts. Use that exact name in any later `layer.*` command.

## 1. Connect (once per session)

- If you don't know the profile or warehouse, run `pick-profile` with `{"profile": "<name>"}` to list a profile's
  warehouses (running first, with their type). Profiles come from the user's `~/.databrickscfg`. Ask the user which
  profile to use if there are several and nothing says which; never guess a production workspace.
- `connect` `{"profile": "...", "warehouse_id": "..."}`. It takes a few seconds; a stopped warehouse is started.
  The spatial-table list loads in the background; pass `"wait": true` only when you need it right away.
- Prefer a warehouse labelled **Real-Time** (Lakehouse//RT) for maps that follow the view: ~0.1 s per refresh.

## 2. Find the data

- `browse` `{"catalog": "...", "schema": "..."}` lists the tables that have a GEOMETRY / GEOGRAPHY column
  (`tables` in the answer holds their full names). Schema is optional but much faster.
- Tables with only lon/lat columns don't show up there; use them with `sql-layer`.

## 3. Put it on the map — pick the right command

| The user wants | Command |
|---|---|
| Put a table on the map (the usual case) | `add` `{"table": "cat.sch.tbl"}`: the plugin picks a full copy (≤ 5,000 rows), a live layer (big point tables) or vector tiles (big lines/polygons), and says which |
| Ask anything | `ask` `{"question": "...", "about": "table"\|"workspace"\|"map", "table"?: "...", "wait": true}` |
| A table that may be big, to explore by panning | `add-table` `{"table": "cat.sch.tbl"}` (dynamic: queries only the view; over the row limit it shows H3 density) |
| A fixed snapshot of a table | `add-table` `{"table": "...", "mode": "fixed"}` |
| Just one area | `add-in-box` `{"table": "...", "bbox": [west, south, east, north]}` |
| Aggregates, joins, filters, buffers, anything custom | `sql-layer` `{"sql": "SELECT ...", "name": "..."}` |
| A question in plain language about one table | `ask-genie` `{"question": "...", "table": "cat.sch.tbl", "wait": true}` |
| A question across the whole workspace | `ask-genie` `{"question": "...", "scope": "workspace", "wait": true}` |
| What the map shows / patterns / outliers | `explain` `{"prompt": "Explain this map", "wait": true}` |
| Re-run every Databricks layer | `refresh-layers` `{}` |
| A big line/polygon table (road network, parcels) at every zoom | `add-tiles` `{"table": "..."}` (one query, vector tiles; no re-query when panning) |
| Only some rows | add `"filter": "road_class = 'primary'"` (one SQL condition) to `add-table` / `add-tiles` |
| Animate over time | add `"time": "auto"` (or a date column) to `add-table`: the layer goes on the time slider |
| Keep a Genie answer | `save-genie-view` `{"view": "catalog.schema.name"}` (a Unity Catalog view; not on Real-Time warehouses) |
| Hand the map to a colleague | `share-sources` `{"path": "..."}`; they run `open-shared` `{"path": "..."}` |
| Edit data | Lakebase (Postgres): `lakebase-connect` `{"project": "..."}` lists tables, `lakebase-add` `{"table": "schema.table"}` adds one, the user edits and saves in RustGIS, then `lakebase-save` `{"preview": true}` to show the changes and `lakebase-save` `{}` to write them. Always preview and get the user's OK before writing. |

The plugin styles each new layer by its main numeric column (quantile breaks) by itself. Don't follow with a
`layer.symbology` quantile/natural-breaks call: these layers are read in place and RustGIS can't class them before
they're drawn. Categorical or single-symbol styling is fine.

## 4. SQL that works (Databricks SQL)

- One `SELECT` (or `WITH … SELECT`) only. The result needs a GEOMETRY column, a WKT column, lon + lat columns, or an
  H3 cell column; without any of them it becomes a table, not a layer.
- `GROUP BY` can't take a GEOMETRY column. Aggregate first, then build the geometry outside:

  ```sql
  SELECT cell, n, st_setsrid(st_geomfromwkt(h3_boundaryaswkt(cell)), 4326) AS geom
  FROM (SELECT h3_longlatash3(lon, lat, 8) AS cell, count(*) AS n FROM cat.sch.points GROUP BY 1)
  ```

  (From a geometry column: `h3_longlatash3(st_x(geom), st_y(geom), 8)`. Resolution 7 ≈ city, 9 ≈ blocks.)
- Coordinates are lon/lat degrees. A column with SRID 0 needs `st_setsrid(geom, 4326)` before comparing it with a
  4326 shape.
- Distances in metres: `st_distancesphere(a, b) <= 3000` or `st_dwithin(...)`; never compare `st_distance` on
  degrees with metres.
- On a **Real-Time** warehouse these don't run: `ST_BUFFER`, `ST_SIMPLIFY`, `ST_CONCAVEHULL`, `ST_UNION_AGG`,
  `ST_ENVELOPE_AGG`, `H3_TESSELLATEASWKB`, `H3_TRY_TESSELLATEASWKB`, `H3_GETPENTAGONCELLIDS`. The plugin refuses such
  SQL there with a clear message; rewrite with `st_distancesphere` / `st_dwithin`, or connect to a Serverless/Pro
  warehouse.
- Never write data: the plugin only runs queries.

## 5. Genie

- Genie may answer in text only (a clarifying question, or a non-spatial answer). The report then says "Genie
  replied without a query…": relay its question to the user, or rephrase asking for locations
  ("…with their location").
- Follow-ups: `genie-follow` `{"followup": "f0", "wait": true}` (f0, f1, f2 = the suggestions listed in the answer).
- Genie One (`"scope": "workspace"`) picks tables itself; its answers are snapshots that `refresh-layers` can't re-run.

## 6. Good habits

- After adding layers, a short summary for the user: layer names, counts, and what the colours mean.
- If a command fails with a sign-in error, tell the user to run `databricks auth login --profile <name>`.
- If a view is "shown as H3 cells", the area has more rows than the limit: suggest zooming in, or raising `limit`.
