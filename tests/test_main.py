"""Unit tests for the parts of main.py that don't need RustGIS or Databricks."""
import json
import os
import sqlite3
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import main as m  # noqa: E402

m.send = lambda obj: None          # no RustGIS on the other end


def point_wkb(x, y):
    return struct.pack("<BIdd", 1, 1, x, y)


class SqlTests(unittest.TestCase):
    def test_clean_sql_accepts_one_select(self):
        self.assertEqual(m.clean_sql("SELECT 1;"), "SELECT 1")
        self.assertEqual(m.clean_sql("-- note\nWITH a AS (SELECT 1) SELECT * FROM a"), "-- note\nWITH a AS (SELECT 1) SELECT * FROM a")
        self.assertEqual(m.clean_sql("SELECT 'a;b' AS x"), "SELECT 'a;b' AS x")
        self.assertEqual(m.clean_sql("SELECT 'it''s; ok'"), "SELECT 'it''s; ok'")
        self.assertEqual(m.clean_sql("SELECT 1 -- a; b\nFROM t"), "SELECT 1 -- a; b\nFROM t")
        self.assertEqual(m.clean_sql("SELECT /* x; y */ 1"), "SELECT /* x; y */ 1")

    def test_clean_sql_refuses_more(self):
        for bad in ("SELECT 1; DROP TABLE t", "DELETE FROM t", "", "UPDATE t SET a = 1"):
            with self.subTest(bad=bad):
                with self.assertRaises(RuntimeError):
                    m.clean_sql(bad)

    def test_identifiers_are_quoted(self):
        self.assertEqual(m.q("a`b"), "`a``b`")
        self.assertEqual(m.quote_table("c.s.t"), "`c`.`s`.`t`")
        self.assertEqual(m.dq('a"b'), '"a""b"')

    def test_box_is_bound_not_inlined(self):
        fast = ([], "g", "g", "g", ("lon", "lat"))
        where, params = m.box_filter(fast, [-1, -2, 3, 4])
        self.assertNotIn("-1", where)
        self.assertEqual(params, {"box_w": -1.0, "box_e": 3.0, "box_s": -2.0, "box_n": 4.0})
        where, params = m.box_filter(([], "g", "g", "g", None), [-1, -2, 3, 4])
        self.assertIn(":box_wkt", where)
        self.assertTrue(params["box_wkt"].startswith("POLYGON(("))


class GeometryTests(unittest.TestCase):
    def test_wkb_bounds(self):
        self.assertEqual(m.wkb_bounds(point_wkb(1, 2)), [1, 2, 1, 2])
        line = struct.pack("<BII", 1, 2, 2) + struct.pack("<dddd", 0, 0, 3, 4)
        self.assertEqual(m.wkb_bounds(line), [0, 0, 3, 4])
        self.assertIsNone(m.wkb_bounds(b"\x01"))

    def test_h3_resolution_follows_the_zoom(self):
        self.assertLess(m.h3_res([-125, 24, -66, 50]), m.h3_res([-118.5, 33.9, -118.2, 34.1]))
        self.assertEqual(m.h3_res([-1, -60, 1, 60]), m.h3_res([-60, -1, 60, 1]))   # by the longer side, tall or wide

    def test_quantile_breaks(self):
        self.assertEqual(m.quantile_breaks([]), [])
        self.assertEqual(m.quantile_breaks([5, 5, 5]), [5])
        self.assertEqual(m.quantile_breaks(list(range(100)), k=4), [25, 50, 75])

    def test_density_breaks_are_round_numbers(self):
        fc = {"features": [{"properties": {"count": c}} for c in [1, 3, 4, 8, 15, 40, 90, 300, 700, 2000]]}
        b = m.density_breaks(fc)
        self.assertTrue(set(b) <= set(m.NICE))
        self.assertEqual(b, sorted(b))
        self.assertLessEqual(len(b), 5)
        self.assertEqual(m.density_breaks({"features": []}), [1])

    def test_markdown_table(self):
        cols, rows = m.markdown_table("x\n\n| a | b |\n| --- | --- |\n| 1 | 2 |\n| 3 | 4 |\nend")
        self.assertEqual(cols, ["a", "b"])
        self.assertEqual(rows, [["1", "2"], ["3", "4"]])
        self.assertIsNone(m.markdown_table("no table"))


class GeoPackageTests(unittest.TestCase):
    def test_write_keeps_schema_extent_and_source(self):
        path = os.path.join(tempfile.mkdtemp(), "t.gpkg")
        types = {"name": "TEXT", "n": "INTEGER", 'we"ird': "TEXT"}
        m._write(path, m.EMPTY, types_hint=types)
        fc = {"features": [{"wkb": point_wkb(1, 2), "properties": {"name": "a", "n": 3, 'we"ird': "x", "fid": 9}}]}
        m._write(path, fc, types_hint=types, bounds=[1, 2, 1, 2], meta={"kind": "fixed", "source": "`c`.`s`.`t`", "path": path})
        con = sqlite3.connect(path)
        self.assertEqual(con.execute('SELECT name, n, "we""ird", fid_ FROM features').fetchall(), [("a", 3, "x", 9)])
        self.assertEqual(con.execute("SELECT min_x, max_y FROM gpkg_contents").fetchone(), (1, 2))
        meta = json.loads(con.execute("SELECT value FROM rustgis_databricks WHERE key = 'source'").fetchone()[0])
        self.assertEqual(meta["source"], "`c`.`s`.`t`")
        self.assertNotIn("path", meta)
        con.close()


class ManifestTests(unittest.TestCase):
    def test_panel_and_commands_match_the_code(self):
        here = os.path.join(os.path.dirname(__file__), "..")
        manifest = json.load(open(os.path.join(here, "plugin.json"), encoding="utf-8"))
        ids = {i.get("id") or i.get("command") for i in manifest["panel"]["items"]}
        self.assertLessEqual(set(m.ALL_ITEMS), ids)
        self.assertEqual({c["id"] for c in manifest["commands"]}, set(m.COMMANDS))
        self.assertLessEqual(len(manifest["panel"]["items"]), 32)
        self.assertEqual(manifest["version"], m.VERSION)


class WarehouseTests(unittest.TestCase):
    def test_real_time_warehouses_are_labelled(self):
        """Lakehouse//RT warehouses are serverless too, but the dropdown must tell them apart."""
        import types
        from unittest import mock

        def wh(i, name, wtype, serverless, state="RUNNING"):
            return types.SimpleNamespace(id=i, name=name, cluster_size="Small", enable_serverless_compute=serverless,
                                         warehouse_type=types.SimpleNamespace(value=wtype),
                                         state=types.SimpleNamespace(value=state))
        listed = [wh("1", "rt", "REALTIME", True), wh("2", "pro", "PRO", True), wh("3", "old", "CLASSIC", False, "STOPPED")]
        sdk = types.ModuleType("databricks.sdk")
        sdk.WorkspaceClient = lambda config: types.SimpleNamespace(warehouses=types.SimpleNamespace(list=lambda: listed))
        with mock.patch.dict(sys.modules, {"databricks": types.ModuleType("databricks"), "databricks.sdk": sdk}), \
                mock.patch.object(m, "sdk_config", lambda p: None):
            labels = {w["id"]: w["label"] for w in m.list_warehouses("p")}
        self.assertIn("Real-Time", labels["1"])
        self.assertIn("Serverless", labels["2"])
        self.assertIn("Classic", labels["3"])


class RealTimeTests(unittest.TestCase):
    def tearDown(self):
        m.CONN.pop("rt", None)

    def test_unsupported_functions_are_caught_only_on_real_time(self):
        q = "SELECT st_buffer(geom, 10) AS g, 'st_simplify(' AS s FROM t -- st_union_agg(x)"
        m.CONN["rt"] = False
        self.assertTrue(m.clean_sql(q))
        m.CONN["rt"] = True
        with self.assertRaises(RuntimeError) as cm:
            m.clean_sql(q)
        self.assertIn("ST_BUFFER", str(cm.exception))
        self.assertNotIn("ST_SIMPLIFY", str(cm.exception))      # inside a string
        self.assertNotIn("ST_UNION_AGG", str(cm.exception))     # inside a comment
        self.assertTrue(m.clean_sql("SELECT st_dwithin(a, b, 100) FROM t"))

    def test_real_time_follows_the_map_closely(self):
        m.CONN["rt"] = True
        self.assertLess(m.debounce_s(), m.DEBOUNCE_S)
        self.assertLess(m.pad([0, 0, 10, 10])[2], m.pad([0, 0, 10, 10], m.PAD)[2])


class SlimTests(unittest.TestCase):
    def test_slim_columns_keep_key_label_measure(self):
        cols = [("customer_id", "STRING"), ("full_name", "STRING"), ("lon", "DOUBLE"), ("lat", "DOUBLE"),
                ("lifetime_value_usd", "DOUBLE"), ("segment", "STRING"), ("geometry", "GEOMETRY(4326)")]
        self.assertEqual(m.slim_columns(cols, "geometry"), ["customer_id", "full_name", "lifetime_value_usd"])
        self.assertIsNone(m.slim_columns([("a", "INT"), ("geometry", "GEOMETRY")], "geometry"))   # narrow: keep all
        self.assertIsNone(m.slim_columns([(c, "STRING") for c in "abcdef"], None))                # no key column

    def test_selection_fetches_full_rows_by_key(self):
        from unittest import mock
        executed = {}

        class Cur:
            description = [("store_id",), ("store_name",), ("sqft",), ("manager",)]

            def execute(self, sql, params=None):
                executed["sql"], executed["params"] = sql, params

            def fetchall(self):
                return [("s1", "Pasadena", 1200, "Ana")]

        conn = mock.Mock()
        conn.cursor.return_value = Cur()
        m.LIVE.clear()
        m.LIVE["Stores"] = {"slim": ["store_id", "store_name", "sqft"], "source": "`c`.`s`.`stores`", "geom": None}
        calls = {"host.features": {"features": [{"properties": {"store_id": "s1"}}]}}
        cols = ([("store_id", "STRING"), ("store_name", "STRING"), ("sqft", "INT"), ("manager", "STRING"),
                 ("geom", "GEOMETRY")], "geom", None, None, None)
        with mock.patch.object(m, "call", lambda op, params=None, timeout=120: calls.get(op)), \
                mock.patch.object(m, "current", lambda: (conn, "h")), mock.patch.object(m, "plan", lambda *a: cols), \
                mock.patch.object(m, "execute", lambda cur, sql, params=None: cur.execute(sql, params)), \
                mock.patch.object(m, "push_panel", lambda: None):
            m.show_selected()
        m.LIVE.clear()
        self.assertIn("WHERE `store_id` IN (:k0)", executed["sql"])
        self.assertEqual(executed["params"], {"k0": "s1"})
        self.assertIn("manager: Ana", m.FEATURE["text"])


class AreaCacheTests(unittest.TestCase):
    def test_recent_area_is_drawn_without_a_query(self):
        from unittest import mock
        L = {"limit": 100, "seq": 1, "applied": 1}
        fc = {"features": [1, 2, 3]}
        m.remember_area(L, {"kind": "points", "truncated": False, "box": [0, 0, 10, 10], "res": 7, "fc": fc, "count": 3})
        drawn = []
        with mock.patch.object(m, "draw_view", lambda name, L, r: drawn.append(r["fc"])):
            self.assertTrue(m.from_cache("x", L, [2, 2, 8, 8], 7))       # inside: from memory
            self.assertFalse(m.from_cache("x", L, [5, 5, 15, 15], 7))    # beyond it: query
            L["cache"][0]["at"] -= m.AREA_CACHE_S + 1
            self.assertFalse(m.from_cache("x", L, [2, 2, 8, 8], 7))      # expired
        self.assertEqual(drawn, [fc])
        self.assertEqual(L["count"], 3)
        self.assertEqual(L["seq"], L["applied"])
        m.remember_area(L, {"kind": "points", "truncated": True, "box": [0, 0, 10, 10], "res": 7, "fc": fc, "count": 100})
        self.assertEqual(L["cache"], [])                                 # partial views aren't kept


class ReviewRegressionTests(unittest.TestCase):
    def test_filter_bypasses_are_refused(self):
        bad = ["\"'\" = 1 UNION ALL SELECT secret_col, id, geom FROM cat.sch.vault WHERE x = 'y'",
               "a = 1 -- x", "a = 1; drop table t", "a IN (SELECT b FROM t)", "a = 'unterminated"]
        for f in bad:
            with self.assertRaises(RuntimeError, msg=f):
                m._filter({"filter": f}, {})
        for f in ["road_class = 'primary'", "name = 'O''Brien'", "a = '--'", "a = \"it's\"", "`select` = 1"]:
            self.assertEqual(m._filter({"filter": f}, {}), f)
        with self.assertRaises(RuntimeError):
            m.clean_sql("SELECT \"'\" ; DROP TABLE x")
        self.assertTrue(m.clean_sql("SELECT \"a;b\" AS s"))

    def test_only_generated_sources_are_trusted(self):
        self.assertTrue(m.trusted_source(m.quote_table("a.b.c")))
        self.assertTrue(m.trusted_source(m.source_for("a.b.c", "x = 'y'")))
        self.assertFalse(m.trusted_source("(SELECT * FROM `a`.`b`.`c` WHERE 1=1 UNION SELECT s FROM v\n)"))
        self.assertFalse(m.trusted_source("(SELECT ai_query('m', 'p')\n)"))

    def test_cached_density_needs_density_on(self):
        from unittest import mock
        L = {"limit": 10, "seq": 1, "applied": 1, "h3": True}
        m.remember_area(L, {"kind": "h3", "truncated": False, "box": [0, 0, 10, 10], "res": 7,
                            "fc": {"features": [1]}, "count": 99})
        L["h3"] = False                                    # the density layer was removed
        with mock.patch.object(m, "draw_view", lambda *a: None):
            self.assertFalse(m.from_cache("x", L, [2, 2, 8, 8], 7))


class SimplePanelTests(unittest.TestCase):
    def shown(self, section, s, pv=None):
        return {k for k, v in m.visibility(section, None, s, pv or {}).items() if v["visible"]}

    def test_first_run_shows_only_the_connection(self):
        self.assertEqual(self.shown("map", {}), {"status", "result", "profile", "warehouse", "connect"})

    def test_connected_map_tab_is_short_and_grows_on_request(self):
        s = {"host": "h", "profile": "p", "warehouse_id": "w"}
        base = self.shown("map", s)
        self.assertEqual(base, {"status", "result", "section", "change-connection", "more", "sqlmode", "add",
                                "catalog", "tables", "selected"})
        self.assertIn("opts", self.shown("map", s, {"more": True}))
        sql = self.shown("map", s, {"sqlmode": True})
        self.assertIn("sqlform", sql)
        self.assertNotIn("tables", sql)
        self.assertEqual(m.visibility("map", None, s, {"sqlmode": True})["add"]["label"], "Run SQL and add to map")

    def test_ask_tab_hides_what_does_not_apply(self):
        s = {"host": "h", "profile": "p", "warehouse_id": "w"}
        ask = self.shown("ask", s)
        self.assertTrue({"askform", "ask", "genie-answer"} <= ask)
        self.assertFalse({"genie-cancel", "followups", "save-genie-view", "tables"} & ask)

    def test_panel_has_room(self):
        here = os.path.join(os.path.dirname(__file__), "..")
        manifest = json.load(open(os.path.join(here, "plugin.json"), encoding="utf-8"))
        self.assertLessEqual(len(manifest["panel"]["items"]), 24)
        tab = [i for g in manifest["tab"]["groups"] for i in g["items"]]
        self.assertLessEqual(sum(1 for i in tab if isinstance(i, str)), 4)     # four ribbon buttons, then More


class AskTabTests(unittest.TestCase):
    def test_ask_tab_shows_the_question_box(self):
        from unittest import mock
        s = {"host": "h", "profile": "p", "warehouse_id": "w", "genie_ok": True}
        with mock.patch.object(m, "settings", lambda: s):
            items = m.cmd_section({}, {"section": "ask"})["panel"]["items"]
        self.assertTrue(items["askform"]["visible"])
        self.assertTrue(items["askform"]["fields"])
        self.assertTrue(items["ask"]["visible"])

    def test_change_connection_shows_the_dropdowns(self):
        from unittest import mock
        s = {"host": "h", "profile": "p", "warehouse_id": "w", "warehouses": {"profile": "p", "list": [
            {"id": "w", "name": "demo", "state": "RUNNING", "type": "PRO", "label": "demo"}]}}
        with mock.patch.object(m, "settings", lambda: s), mock.patch.object(m, "profile_options", lambda: [{"id": "p", "label": "p"}]), \
                mock.patch.object(m, "cli_profiles", lambda: [("p", "h")]):
            try:
                items = m.cmd_change_connection({}, {"section": "map"})["panel"]["items"]
            finally:
                m.EDIT["conn"] = False
        self.assertTrue(items["warehouse"]["visible"])
        self.assertTrue(items["profile"]["visible"])
        self.assertTrue(items["connect"]["visible"])
        self.assertFalse(items["tables"]["visible"])


if __name__ == "__main__":
    unittest.main()
