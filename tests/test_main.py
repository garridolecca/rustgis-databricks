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


if __name__ == "__main__":
    unittest.main()
