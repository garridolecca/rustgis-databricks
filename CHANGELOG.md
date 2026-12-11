# Changelog

What changed in each release of the Databricks SQL plugin for RustGIS, newest first.

## v0.6.0 (unreleased)

### A much simpler UI
- **Its own Databricks ribbon tab:** four buttons (Databricks, Add to Map, Ask, Refresh) and a More menu, instead of 27 buttons on the Plugins tab.
- **A panel that shows only the current step** (23 items, was 32): the connection once, then one line; two tabs, **Map data** and **Ask**.
- **One Add to map** that picks the way itself (whole table / live layer / vector tiles) and says what it did in plain words.
- **One Ask** for Genie, Genie One and Explain this Map, with *About: the selected table / all my data / this map*.
- Options and SQL appear only when asked for (**More options**, **Write SQL instead**).


### Faster
- **Connect in ~3 s** (was 30–46 s): Genie checks and the warehouse list in parallel; the catalog list and spatial-table scan in the background, with a per-catalog cache. `"wait": true` for the old behaviour.
- **Lakehouse Real-Time tuning:** 0.1 s debounce and 10% padding on Real-Time warehouses; a one-time tip when refreshes are slow and the workspace has one.
- **Slim refresh:** dynamic layers fetch only geometry, key, label and measure while panning; the full row comes on selection (**Selected feature**).
- **Areas already loaded:** the last 8 views per dynamic layer, for 5 minutes, are redrawn without a query.

### New
- **Vector tiles** (`add-tiles`): one query, an MVT/MBTiles pyramid cut locally (`tiles.py`, stdlib only), drawn by RustGIS at every zoom.
- **Filters and the time slider:** `filter` (a SQL condition run in the warehouse) and `time` (a DATE/TIMESTAMP column, or `auto`). GeoPackage `DATE`/`DATETIME` types; time layers are held in memory so the slider binds.
- **Save a Genie answer as a Unity Catalog view** (`save-genie-view`).
- **Projects that travel:** layers are adopted from the saved project file (each GeoPackage carries its source), so a colleague's copy reconnects; names are per project. `share-sources` / `open-shared` for a JSON hand-off.
- **Edit in Lakebase** (`lakebase-connect`, `lakebase-add`, `lakebase-save`): PostGIS tables as editable layers; edits written back by primary key in one transaction (`lakebase.py`, `psycopg`).
- **Assistant skill** `databricks-map` for RustGIS's AI Assistant.
- SQL Real-Time can't run is refused up front; Genie rules r3 avoid those functions; text-only Genie replies say what Genie said.

### Panel (from a UX review grounded in Field's *Cartography* and Desbarats' *Practical Charts*)
- Last result under the connection line; Cancel Genie / Cancel explanation, shown only while running; **Ask this follow-up** instead of running on selection; *Refresh now* folded into **Refresh all Databricks layers**; *Only the current view* moved into Options; tree labels without column types; density legend on round-number classes; Genie's answer ordered answer → map → link → SQL → steps.

## v0.5.1 (folded into 0.6.0)

### Lakehouse Real-Time warehouses
- Works with **Lakehouse//RT** (Beta) warehouses. The plugin now installs `databricks-sql-connector[pyarrow,kernel]>=4.9`, which detects a Real-Time warehouse and talks to it through the Statement Execution API instead of Thrift.
- They show up as **Real-Time** in the warehouse dropdown, not "Serverless".
- Dynamic-layer view queries: ~100 ms p50 on Real-Time vs ~300 ms on a serverless Pro warehouse (same table, same queries).
- Tested with RustGIS 0.10.0.

### Docs
- The command-line example no longer ends with a `layer.symbology` quantile step, which fails on stream layers.

## v0.5.0

### H3 density over the row limit
- When a dynamic layer's view holds more rows than the limit, the warehouse counts them per **H3 cell**, sized to the zoom, and a companion **"\<table\> (density)"** layer shows the cells in graduated colours. Zoom in and the points come back.
- Turn it off with **H3 density** in Options, or by removing the density layer.

### Pick a profile and a warehouse
- **CLI profile** and **SQL warehouse** dropdowns replace the text fields. Warehouses are listed with their state, running ones first.
- **Connect** starts a stopped warehouse and shows its progress.

### Genie in the background
- From the panel, Genie runs in the background, so the map stays usable. The panel shows each step as it happens, with a **Cancel** button.
- Asking another question cancels the one before it.

### Layers that last
- **Saved projects reconnect.** Every Databricks layer is a GeoPackage in a cache folder that outlives restarts, with its Databricks source recorded beside it (in the plugin's cache and inside the file; never credentials). Reopen a saved project and its dynamic layers follow the map again.
- **Refresh layers** re-queries the layers chosen in the Layers list (or all of them) in place, keeping their styling and labels.
- **Results without geometry become tables.** A summary query or a Genie ranking comes in as a standalone table instead of an error. Rows with WKT or lon/lat become a layer.
- **Zoom to data.** A dynamic layer that starts where its table has no rows zooms the map to the data first.
- **Layer name** option for Add to map.
- Load once, box and Genie layers are styled with quantile classes the plugin computes, so they're styled even before RustGIS has drawn them.
- The catalog tree and catalog list moved from the plugin's settings to a cache file, so big metastores can't pass RustGIS's 64 KiB settings cap.

### Genie One: ask the whole workspace
- **Ask about: the whole workspace (Genie One).** Genie One finds the data itself (no table or space to pick) over its MCP server on Unity Gateway, with its steps shown and Cancel.
- Its answer is mapped from its query, its query results, or the table in its answer.
- Every Genie answer links to **Open in Databricks**.

### Explain this Map
- A new **Explain** tab. It sends a picture of the map, plus each visible layer's name, fields and styling, to an image-capable model in your workspace. It needs no API key, because your CLI profile signs in.
- Presets: Explain this map, Patterns and outliers, Title/caption/alt text, Next analysis steps, Report summary. You can also ask your own question.
- Models are the Unity Catalog models Unity Gateway serves (`system.ai.*`: Claude, GPT, Gemini, Llama). Workspaces without Unity Gateway use the Foundation Model serving endpoints instead.

### Releases
- Unit tests, and CI that runs pyflakes, bandit, the tests and packaging on every push.
- A release workflow that builds the `.rgplugin` and its registry entry from a tag.

### Safer SQL
- Map boxes and the H3 resolution are sent as **query parameters**, never written into the SQL text.
- Table and column names are backtick-quoted everywhere, and the local GeoPackage's names are quoted too.
- SQL layers and Genie's queries must be **one SELECT (or WITH … SELECT) statement**.
- Each warehouse query is written to RustGIS's plugin log, without parameter values, for troubleshooting.
- The code passes a `bandit` security scan; each place a query is built from names says why it's safe.

## v0.4.0

- Dynamic layers ("Follow the map") are the default.
- Refreshes take 0.3–0.8 s: a warm connection, cached plans, a latest-view-wins worker that cancels stale queries, lon/lat range filters for point tables, and Arrow results.
- Genie results are put on top and zoomed to.
- A quiet UI: no pop-ups for panel clicks, and deduplicated notes.

## v0.3.0

- A session plugin: dynamic layers that follow the map, read in place from a local GeoPackage, so styling is kept.
- **Ask Genie**: a Genie space per table, tuned for maps; answers mapped from geometry, WKT, lon/lat or H3 cells.

## v0.2.0

- The Databricks panel: Tables, SQL and Genie tabs; a catalog dropdown and a searchable tree of spatial tables.

## v0.1.0

- Commands to connect with a Databricks CLI profile, browse spatial tables, add a table (whole, current view or a box) and run SQL as a layer.
