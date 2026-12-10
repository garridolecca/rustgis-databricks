# Databricks SQL for RustGIS

**Map your Databricks lakehouse in [RustGIS](https://rustgis.app), with no exports.** This plugin connects the fast,
open-source RustGIS desktop to a **Databricks SQL warehouse**:
- **Browse:** Unity Catalog for spatial tables.
- **Load:** tables with your own parameters, or as **dynamic layers** that re-query only what's in view as you pan and zoom.
- **Query:** turn any `SELECT` into a layer.
- **Ask Genie:** plain-English questions, when your account has [Genie](https://docs.databricks.com/genie/). Genie writes
  and runs the SQL; the plugin maps the result and shows Genie's insight, recommendations and follow-up ideas.
- **Vector tiles (new in 0.6):** big line and polygon tables as an MBTiles pyramid cut from one query, drawn at every zoom.
- **Edit in Lakebase (new in 0.6):** open a Lakebase Postgres (PostGIS) table, edit it in RustGIS, write the edits back.
- **The RustGIS assistant (new in 0.6):** a bundled skill teaches RustGIS's AI Assistant to drive all of this.

`GEOMETRY` / `GEOGRAPHY`, H3 and Databricks spatial SQL all run on the warehouse.

![RustGIS showing 646 H3 cells of customer density and 14 store locations in Los Angeles, queried live from Databricks](docs/rustgis-la-h3.png)
*Los Angeles, queried live from a Databricks SQL warehouse: customers aggregated to H3 resolution-8 cells (one SQL
layer), 14 store points and three road-closure polygons (Unity Catalog tables), styled in RustGIS.*

## Why

GIS teams often copy warehouse data into shapefiles or GeoPackages to look at it. Those copies go stale, lose
governance, and break at scale. With this plugin the data stays in Databricks:

- **One governed copy:** every query runs on your SQL warehouse as your identity, so Unity Catalog grants, row
  filters and column masks decide what you see.
- **Push the work down:** filtering to the current view (`ST_INTERSECTS`), H3 aggregation and spatial joins run on
  the warehouse. RustGIS only draws the result.
- **Open stack end to end:** RustGIS is Apache-2.0, this plugin is Apache-2.0, and Databricks spatial SQL speaks
  GeoJSON, WKT and WKB.

It is the RustGIS counterpart to the
[Databricks DBSQL Connector for QGIS](https://plugins.qgis.org/plugins/databricks_dbsql_connector/).

## What you get

### The Databricks panel

**Plugins → Databricks** opens a pane on the right of the map, with four tabs: **Tables · SQL · Genie · Explain**.

**Tables**

| In the panel | What it does |
|---|---|
| **Connection** | The workspace and user you're signed in as. |
| **CLI profile** and **SQL warehouse** dropdowns + **Connect** | The profiles come from `~/.databrickscfg`. Choosing one lists its warehouses, running ones first, with their state. **Connect** starts a stopped warehouse and shows its progress ("starting… 12 s"), then loads the catalogs you can see. |
| **Catalog** dropdown | Choosing a catalog lists its spatial tables. |
| **Spatial tables** tree (searchable) | Every table with a `GEOMETRY` or `GEOGRAPHY` column, grouped by schema, with its geometry columns. Type to filter. |
| **Follow the map** (default) / **Load once** tabs | How **Add to map** loads the selected table. |
| **Add to map** | *Follow the map:* a **dynamic layer** that refreshes itself as you pan and zoom. *Load once:* the whole table, or **only the current view**. |
| **Options** (row limit per view, H3 density, geometry column) | Applies in both modes. The default limit is 10,000 rows per view. |
| **Add table inside a box…** | *Load once:* drag a box on the map; only the rows inside it are fetched. |
| **Refresh now** / **Refresh layers** / **Stop dynamic layers** | Refresh dynamic layers straight away; re-query the layers chosen in the Layers list (or all Databricks layers) in place, keeping their styling; or stop following (the layers stay). |
| **Last result** | How many features came back, and how long it took. |

**SQL:** type any `SELECT` (or `WITH … SELECT`) and click **Run SQL as a layer**: H3 aggregates, spatial joins, buffers, views. A result without geometry (a summary, a ranking) comes in as a standalone table.

**Saved projects:** Databricks layers are GeoPackages in a cache folder (`~/Library/Caches/rustgis-databricks` on macOS, `~/.cache/…` on Linux, `%LOCALAPPDATA%\…` on Windows), and the plugin remembers each one's Databricks source. Reopen a saved project and its dynamic layers follow the map again; **Refresh layers** brings Load-once layers up to date. Packaging a project (`project.package`) carries the last snapshot of each layer.

**Explain:** see [Explain this Map](#explain-this-map).

**Genie:** see [Ask Genie](#ask-genie).

### Dynamic layers: query only what you see

**Follow the map** is the default: **Add to map** makes a layer whose rows follow the map, with no button to press.
- **Queries:** about 0.25 s after you stop panning or zooming, the plugin re-queries the warehouse with the view's box
  inside the query, up to the row limit. You never pull more than you see.
- **Speed:**
  - The plugin keeps one **warm connection** per session and caches each table's columns, so a refresh is a single query.
  - Queries run on a **background worker**. A new view cancels a stale query, and only the latest view is drawn.
  - **Point tables with lon/lat columns** filter on plain coordinate ranges, which lets Delta skip files.
    Other tables use `ST_INTERSECTS(geom, <view box>)`.
  - Results stream as **Arrow**.
- **Padding:** it fetches 25% beyond the view, so small pans inside what's loaded don't query at all.
- **H3 density over the limit (new in 0.5):** when the view holds more rows than the limit, the layer doesn't show
  an arbitrary first N. The warehouse counts the rows per **H3 cell**, sized to the zoom (about 45 cells across the
  view), and a companion **"\<table\> (density)"** layer shows them in graduated Viridis colours. Zoom in and the cells get
  smaller; once the view holds no more rows than the limit, the points come back and the density layer empties.
  Points use their lon/lat columns; lines and polygons use their centroids. Untick **H3 density** in Options to get
  the first N rows instead, or remove the density layer to turn it off for that layer.
- **Styling:** rows land in a small local GeoPackage that RustGIS reads in place and reloads, so styling and labels
  survive every refresh.

Tested: refreshes take **0.3–0.8 s** on a customer table, from 238 to 1,207 rows (it was 1.6–3.3 s in v0.3).
On a dense road network of 127k line segments, refreshes take 0.7–1.7 s at the 10,000-row cap.

**Faster on Lakehouse//RT:** a [Lakehouse Real-Time](https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time)
warehouse (Beta) is built for exactly this kind of small, selective, repeated read. Pick one in the warehouse dropdown
(it's labelled **Real-Time**) and nothing else changes. On the same LA customer table, the view queries a dynamic
layer sends took **~100 ms at p50 (p90 ~110 ms) on Real-Time, against ~300 ms (p90 ~360 ms) on a serverless Pro
warehouse**, for the lon/lat fast path, `ST_INTERSECTS` and the H3 density query alike.
Lakehouse//RT doesn't support a few spatial functions (`ST_BUFFER`, `ST_SIMPLIFY`, `ST_CONCAVEHULL`,
`ST_UNION_AGG`, `ST_ENVELOPE_AGG` and the H3 tessellation ones). The plugin's own queries use none of them; your
own SQL or Genie's may, and then the warehouse says so.

**Quiet by design:**
- Panel clicks don't pop up dialogs; results appear in the panel's **Last result** line.
- Routine refreshes are silent.
- A status-bar note appears only when a layer switches to H3 density (or starts hitting the row limit), or once per
  layer for a real error.

### Ask Genie

![Genie's answer as a map: customer lifetime value per H3 cell in Los Angeles](docs/rustgis-genie-h3.png)
*"Where are our highest-value loyalty customers concentrated? Aggregate to H3 cells." Genie wrote and ran the SQL; the
plugin mapped 646 H3 cells styled by total lifetime value.*

On the **Genie** tab, ask a question about the selected table in plain English:

1. **Genie learns your table.** On your first question about a table, the plugin creates a Genie space for it,
   *RustGIS · \<table\>*, and reuses it after that. The space includes up to 9 other spatial tables in the same
   schema for joins, unless you turn that off. Its instructions are tuned for maps:
   - always return a geometry (or WKT, lon/lat or an H3 cell);
   - aggregate large results to H3;
   - use `ST_DISTANCESPHERE` for distances in metres;
   - start with an insight and end with two recommendations.
2. **Genie writes, runs and checks the SQL**, then answers. From the panel, this runs **in the background**: the
   map stays usable, and the panel shows each step as it happens (✓ Reading the tables' metadata, ✓ Writing the SQL,
   … Running the query), with a **Cancel** button. Asking another question cancels the one before it.
3. **The plugin maps the result.** It uses native geometry, or builds one from WKT, lon/lat or an H3 cell id. It styles
   the layer by its main numeric measure, puts it on top and **zooms the map to it**.
4. **The panel shows Genie's answer, its SQL and follow-up ideas.** Choose a follow-up to ask it in the same
   conversation; **New conversation** starts fresh.

You can also paste the ID of a curated Genie space you already have.

**Ask about the whole workspace (Genie One).** Set **Ask about** to *The whole workspace (Genie One)* and Genie One finds the data itself, across every Genie space and table you can use, over its MCP server on Unity Gateway. Its steps show as it works, with Cancel. The answer is mapped from its query, its query results, or the table in its answer; rows without geometry become a table. Each answer has an **Open in Databricks** link.

**No Genie? No problem.** When you connect, the plugin checks whether your account can use Genie. If it can't, the
Genie controls are greyed out, with a tooltip and a note saying Genie is needed, and everything else works as usual.

RustGIS keeps the panel's state, and the plugin remembers your connection, catalogs and table tree between sessions.

### New in 0.6

| Feature | What it does |
|---|---|
| **Connect in ~3 s** | Genie checks and the warehouse list run beside the sign-in; the catalog list and the spatial-table scan (~25 s on a big metastore) run in the background, and each catalog's tree is cached, so the next Connect shows it at once. `"wait": true` keeps the old all-at-once behaviour for scripts. |
| **Lakehouse Real-Time** | Real-Time warehouses (Beta) are labelled in the list and used through the connector's kernel. Dynamic layers follow the map more closely there (0.1 s debounce, 10% padding). SQL with a function Real-Time can't run is refused with a clear message, and Genie's spaces are told to avoid those functions. On a slow warehouse, a one-time tip points to a Real-Time one if the workspace has it. |
| **Vector tiles** | **Add as vector tiles** (`add-tiles`) runs one query, then cuts an MVT pyramid into an MBTiles file (Web Mercator, clipped per tile, snapped to the 4096 grid; points thinned with a `point_count`; overview tiles keep only low-cardinality attributes and the largest features within a ~250 KB budget). RustGIS draws it natively at every zoom, with no re-query and no web address. 127,079 road segments: 4.5 s query + 14 s tiling, 1,080 tiles at zooms 9–16. The Mapbase *laketiler* idea, on the desktop. |
| **Slim refresh** | While panning, a dynamic layer fetches only its geometry, key, label and measure columns. Select a feature and its full row comes from Databricks into **Selected feature**. |
| **Areas already loaded** | The last 8 views of each dynamic layer are kept for 5 minutes; panning back draws them without a query. |
| **Filters** | A SQL condition in Options (`filter`), run in the warehouse, for dynamic, snapshot and tile layers. One condition only: statements, comments and sub-queries are refused. |
| **Time slider** | A DATE / TIMESTAMP column in Options (`time`, or `auto`) puts the layer on RustGIS's time slider. Dates are written as GeoPackage `DATE` / `DATETIME`. |
| **Density legend** | H3 density classes are round numbers (1, 2, 5, 10, 20…), and the panel spells out the legend. |
| **Save a Genie answer as a view** | `save-genie-view` saves Genie's last query as a Unity Catalog view (with the question as its comment): governed, shareable, and a layer source like any table. |
| **Projects that travel** | When a saved project opens, its Databricks layers are adopted from the project file itself (each GeoPackage carries its source), so a colleague's copy reconnects and refreshes under their own sign-in. Layer names are now per project. **Share Databricks sources** / **Open shared sources** do the same through a small JSON file (no credentials). |
| **Edit in Lakebase** | `lakebase-connect` lists a Lakebase project's PostGIS tables; `lakebase-add` adds one as an editable layer (and keeps a snapshot); after you edit and save in RustGIS, `lakebase-save` writes INSERT / UPDATE / DELETE by primary key in one transaction and reloads the layer (`"preview": true` only counts). Signs in with a 1-hour Databricks credential. RustGIS doesn't let plugins open databases, so the plugin does it with `psycopg`. |
| **Assistant skill** | `skills/databricks-map/SKILL.md` ships in the package: RustGIS's AI Assistant knows it as `databricks-sql:databricks-map`. |
| **Panel** | Last result sits under the connection line; Cancel buttons say what they cancel and show only while something runs; a follow-up runs from **Ask this follow-up**, not on selection; the tree shows table and geometry column only. |

### Explain this Map

On the **Explain** tab, choose a model and what to ask for (or type your own question) and click **Explain this map**. The plugin exports the map as a picture and sends it, with each visible layer's name, fields and styling, to an image-capable model in your Databricks workspace. It needs no API key, since your CLI profile signs in. It runs in the background with Cancel.

- **Presets:** Explain this map, Patterns and outliers, Title/caption/alt text, Next analysis steps, Report summary.
- **Models:** the chat models Unity Gateway serves as Unity Catalog models (`system.ai.claude-sonnet-4-6`, `system.ai.gpt-5-4`, `system.ai.gemini-3-pro`, …), newest first. On workspaces without Unity Gateway, the ready Foundation Model serving endpoints are used instead.

### Commands

The same actions are commands too, for the ribbon, `rustgis-cli`, the RustGIS Python package and its MCP server (so AI
agents can use them). Explicit parameters win over the panel's values:

| Command | Parameters |
|---|---|
| `plugin:databricks-sql/connect` | `{"profile": "…", "warehouse_id": "…"}` |
| `plugin:databricks-sql/pick-profile`, `pick-warehouse` | `{"profile": "…"}` (lists its warehouses), `{"warehouse": "…"}` |
| `plugin:databricks-sql/browse` | `{"catalog": "…", "schema"?: "…"}` |
| `plugin:databricks-sql/add-table` | `{"table": "catalog.schema.table", "mode"?: "fixed"\|"dynamic", "geometry"?: "…", "limit"?: 10000, "h3"?: true, "in_view"?: false}` |
| `plugin:databricks-sql/refresh-live`, `stop-live` | `{}` |
| `plugin:databricks-sql/refresh-layers` | `{"layers"?: ["layer name"]}` (default: the selected layers, else all Databricks layers) |
| `plugin:databricks-sql/explain`, `explain-cancel` | `{"model"?: "system.ai.claude-sonnet-4-6", "prompt"?: "Patterns and outliers", "question"?: "…", "wait"?: true}`, `{}` |
| `plugin:databricks-sql/ask-genie` | `{"question": "…", "scope"?: "table"\|"workspace", "table"?: "catalog.schema.table", "space"?: "Genie space ID"}`: with parameters it waits and answers `genie.steps`, `sql` and `followups` |
| `plugin:databricks-sql/genie-follow`, `genie-cancel`, `genie-new` | `{"followup": "f0"}`, `{}`, `{}` |
| `plugin:databricks-sql/add-in-box` | `{"table": "…", "bbox": [west, south, east, north]}` |
| `plugin:databricks-sql/sql-layer` | `{"sql": "SELECT …", "name"?: "…", "geometry"?: "…", "limit"?: 50000}` |
| `plugin:databricks-sql/add-tiles` | `{"table"?: "…", "sql"?: "SELECT …", "name"?: "…", "filter"?: "…", "limit"?: 1000000, "minzoom"?: n, "maxzoom"?: n}` |
| `plugin:databricks-sql/save-genie-view` | `{"view"?: "catalog.schema.view_name", "replace"?: false}` |
| `plugin:databricks-sql/share-sources`, `open-shared` | `{"path"?: "file.json"}`, `{"path": "file.json"}` |
| `plugin:databricks-sql/lakebase-connect` | `{"project": "…", "branch"?: "production", "database"?: "databricks_postgres"}` |
| `plugin:databricks-sql/lakebase-add` | `{"table": "schema.table", "project"?: "…", "branch"?: "…", "where"?: "…", "name"?: "…"}` |
| `plugin:databricks-sql/lakebase-save` | `{"layer"?: "…", "preview"?: false}` |

`add-table` also takes `"filter"` (a SQL condition) and `"time"` (a date column, or `"auto"`).

**Geometry handling:**
- Geometry is returned as GeoJSON in WGS 84.
- `GEOMETRY` with a known SRID is reprojected with `ST_TRANSFORM`.
- `GEOMETRY` with SRID 0 is treated as longitude/latitude.
- `GEOGRAPHY` is used as is.
- Other complex types (arrays, structs, timestamps) come through as text attributes.

## Requirements

- **RustGIS:** 0.8.0 or later, desktop or command line. This is a process plugin, so it doesn't run in the web app.
- **Databricks:** a workspace with a SQL warehouse (serverless, pro or Lakehouse Real-Time). You need `CAN USE` on the warehouse, plus
  `USE CATALOG`, `USE SCHEMA` and `SELECT` on the tables.
- **Sign-in:** the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) logged in once, for example
  `databricks auth login --host https://<your-workspace> --profile my-workspace`.

## Install

1. **Download:** get `databricks-sql-<version>.rgplugin` from [Releases](https://github.com/garridolecca/rustgis-databricks/releases).
2. **Install:** in RustGIS, go to **Plugins → Plugin Manager → Settings → Install From File…** (or drop the file on the
   Plugin Manager). On the command line: `rustgis-cli plugins install databricks-sql-0.5.0.rgplugin`.
3. **Environment:** RustGIS builds the plugin's Python environment with uv: Python 3.12, `databricks-sql-connector`
   and `databricks-sdk`. This takes a minute, the first time only.
4. **Connect:** open **Plugins → Databricks**, choose your profile and warehouse, and click **Connect**.

**Behind a PyPI mirror or a firewall?** RustGIS downloads uv from PyPI the first time. Point it at a uv that's
already configured for your mirror instead, then click **Prepare** in the Plugin Manager:
`export RUSTGIS_UV=$HOME/.local/bin/uv`, plus `launchctl setenv RUSTGIS_UV "$HOME/.local/bin/uv"` for the desktop
app on macOS.

## Authentication

The plugin doesn't ask for or store credentials. It uses the [Databricks SDK](https://docs.databricks.com/dev-tools/sdk-python.html)
with the profile you pick, so whatever that profile uses works: OAuth user-to-machine (browser sign-in), OAuth
machine-to-machine (service principal), personal access tokens and Azure sign-in. To switch workspace or identity,
run **Connect** with another profile.

## Security and privacy

- **No credentials are stored by the plugin.** It signs in through the Databricks SDK with the CLI profile you choose, so the token cache is the Databricks CLI's own, not the plugin's. RustGIS's plugin settings keep only the profile name, the warehouse ID, the catalog tree and the Genie space IDs.
- **Everything runs with your permissions.** Tables, queries and Genie use your Unity Catalog grants. SQL layers are limited to a single `SELECT` (or `WITH … SELECT`) statement, but they run what you type, like any SQL editor.
- **Safe SQL.**
  - Map boxes and other values are sent as **query parameters**.
  - Table and column names are **backtick-quoted** (Unity Catalog names can't be parameters).
  - The code passes a `bandit` scan.
- **What's sent where.** The plugin talks only to your Databricks workspace, over HTTPS:
  - the SQL warehouse;
  - the Genie, Genie One (Unity Gateway MCP) and warehouse APIs;
  - for **Explain this Map**, the model you choose, which receives the map picture and the visible layers' names, fields and styling. RustGIS installs its Python packages from your package index.
- **Local files.** Layers are GeoPackages (and tables are CSVs) in the plugin's cache folder (see *Saved projects*). Each records its Databricks source: the table or SQL, and the profile and warehouse names, never a token. The cache also keeps the catalog tree. Delete it any time; saved projects then lose those layers.
- **Logs.** Each query is written to RustGIS's plugin log without its parameter values. Tokens are never logged.

## Command line

```bash
rustgis-cli run \
  --cmd 'plugin:databricks-sql/connect={"profile":"my-workspace","warehouse_id":"<warehouse-id>"}' \
  --cmd 'plugin:databricks-sql/browse={"catalog":"main","schema":"spatial_demo"}' \
  --cmd 'plugin:databricks-sql/add-table={"table":"main.spatial_demo.stores"}' \
  --cmd 'plugin:databricks-sql/sql-layer={"name":"Customers per H3 cell","sql":"SELECT cell, n, st_setsrid(st_geomfromwkt(h3_boundaryaswkt(cell)), 4326) AS geom FROM (SELECT h3_longlatash3(lon, lat, 8) AS cell, count(*) AS n FROM main.spatial_demo.customers GROUP BY 1)"}' \
  --save stores.rgis

rustgis-cli render stores.rgis stores.png --tiles 'https://tile.openstreetmap.org/{z}/{x}/{y}.png'
```

The plugin styles each layer by its main measure itself (here `n`, with quantile breaks). Don't add a
`layer.symbology` quantile step: its layers are stream GeoPackages, and RustGIS can't class those before they're drawn.
Layer names are unique within the open map: a name already on it comes back as "Name 2". Each command's `report`
gives the actual name to use in later steps.

**SQL tips:**
- `GROUP BY` can't take a `GEOMETRY` column. Aggregate first, then build the geometry in an outer query, as above.
- Build points with `ST_POINT(lon, lat)` and polygons with `ST_GEOMFROMWKT(...)`.
- Tag the geometry with `ST_SETSRID(..., 4326)` when the coordinates are longitude/latitude.

## Tested

Tested on Nov 25, 2026 with RustGIS 0.8.0 on macOS (arm64), against a Databricks SQL warehouse:

| Test | Result |
|---|---|
| Connect (and Genie check) | 216 catalogs; Genie available |
| Browse a catalog | 130 spatial tables in 28 schemas |
| Add a point table | 14 features in 3.3 s |
| H3 SQL layer | 646 hexagons |
| Add a polygon table | 3 features |
| **Only the current view**, around a neighbourhood | 197 of 1,207 points |
| **Add table inside a box** | 66 points |
| SQL buffers | 14 features |
| Dynamic layer: neighbourhood, then Westside, then all of LA | 238, then 367, then 1,207 rows; refreshes 0.3–0.8 s |
| Dynamic layer on 127k road segments | 10,000-row cap; refreshes 0.7–1.7 s |
| Genie answer while the map shows another city | layer added, styled, and the map zooms to it |
| Genie: customer value per H3 cell | 646 cells mapped and styled, 24 s (space created) |
| Genie: loyalty customers within 3 km of each store | 14 stores (11–118 customers), joined with `ST_DISTANCESPHERE`, 39 s |
| No-Genie account | Genie controls greyed out, with an explanation |
| **0.5 (Nov 30):** profiles and warehouses | 9 workspace profiles read; 4 warehouses listed for one, with their state |
| **0.5:** H3 density (row limit 300, 1,207 customers) | all of LA: 169 res-7 cells; downtown: 273 res-9 cells; back out: res 7 in 0.2 s; graduated styling |
| **0.5:** Genie steps (script mode) | space created → metadata → tables → SQL → warehouse → mapping; 10 customers mapped and styled |
| **0.5:** Load once + Refresh layers | stores added and styled by `sqft`; refreshed in place in 0.2 s |
| **0.5:** dynamic layer started over Paris | zoomed to LA by itself; 1,207 in view |
| **0.5:** summary SQL (no geometry) | added as a 3-row table |
| **0.5:** saved project reopened | dynamic layer re-attached and followed the map (313 in view); Load-once layer refreshed |
| **0.5:** Genie One, "top 5 neighborhoods by loyalty customers" | answered across the workspace; 5 features mapped from its answer's table |
| **0.5:** Explain this Map (`system.ai.claude-sonnet-4-6` via Unity Gateway) | described the clusters and outliers of the customer layer |

Installing from the packaged `.rgplugin`, in a clean plugins folder, was tested too.

Re-tested on Dec 10, 2026 with **RustGIS 0.10.0** (macOS arm64): every command above passes on a serverless Pro
warehouse and on a **Lakehouse Real-Time** warehouse. That covers connect, browse, dynamic layers with H3 density,
box, SQL layers (GEOMETRY and WKT), tables, Refresh layers, Genie, Genie One, Explain this Map, save, reopen and render.
Real-Time needs the connector's `kernel` extra (0.5.1); without it, Connect fails with an ImportError.

## How it works

- **Plugin model:** a RustGIS [session process plugin](https://github.com/opengeos/RustGIS/blob/main/docs/plugins.md#process-plugins).
  RustGIS keeps `main.py` running and talks to it over standard input and output with JSON lines (ABI 1). Commands, host requests and map `view` events share the one connection.
- **Running a command:** the plugin opens a `databricks-sql-connector` session with the SDK's credentials. It reads the
  source's schema with `DESCRIBE QUERY`, selects the attributes plus `ST_ASGEOJSON(geometry)`, and hands RustGIS a
  GeoJSON FeatureCollection through `host.addLayer`.
- **Settings:** the profile and warehouse are kept with `host.setSettings`.
- **The panel:** declared in `plugin.json`. Its forms, dropdown and tree are filled by the plugin's answers (`panel-state` when it opens, `connect`, `browse`).
- **Files:** `plugin.json` (manifest and panel), `main.py` (the plugin), `tiles.py` (vector tiles), `lakebase.py`
  (Lakebase editing), `skills/` (the assistant skill), `requirements.txt`.

## Limits and roadmap

- Rows per layer are capped at 200,000 (default 10,000 per view). Use **Only the current view**, or aggregate in SQL, for
  bigger tables.
- **Only the current view** estimates the view's extent from the map's centre and scale. For an exact area, use **Add table inside a box**.
- **Genie:** it needs a SQL warehouse your account can use, plus permission to create Genie spaces, or a space ID you paste.
- **Sharing with colleagues:** a saved project's layers reconnect from the project file (0.6). Vector-tile layers aren't adopted that way yet; share them with **Share Databricks sources**.
- **Lakebase editing:** the table needs a one-column primary key; save your edits in RustGIS before **Save Edits to Lakebase**. Lakebase sign-ins last about an hour.
- **Not built, on purpose:**
  - *One layer per geometry type:* RustGIS draws mixed points, lines and polygons in one layer.
  - *Genie's charts:* RustGIS panels have no chart widget.
- **Planned:** density normalised by a column (rates, not counts), and a Lakebase layer that follows the map.

## Contributing

Issues and pull requests are welcome. To develop, add the folder in **Plugin Manager → Settings → Add Plugin Folder…**
(or `rustgis-cli plugins install ./`). Changes to `main.py` take effect on the next command.

## License

Apache-2.0. This is a community project, not an official Databricks or RustGIS product. Databricks, Unity Catalog
and Delta Lake are trademarks of Databricks, Inc.
