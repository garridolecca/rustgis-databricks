import os
import shutil
import sqlite3
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import lakebase  # noqa: E402
import main as m  # noqa: E402


def pt(x, y):
    return struct.pack("<BIdd", 1, 1, x, y)


class LakebaseDiffTests(unittest.TestCase):
    def test_edits_become_inserts_updates_deletes(self):
        cols = [("site_id", "integer"), ("name", "text")]
        feats = [{"wkb": pt(0, 0), "properties": {"site_id": 1, "name": "a"}},
                 {"wkb": pt(1, 1), "properties": {"site_id": 2, "name": "b"}},
                 {"wkb": pt(2, 2), "properties": {"site_id": 3, "name": "c"}}]
        with tempfile.TemporaryDirectory() as d:
            path, snap = os.path.join(d, "l.gpkg"), os.path.join(d, "l.orig.gpkg")
            m._write(path, {"type": "FeatureCollection", "features": feats}, types_hint={"site_id": "INTEGER", "name": "TEXT"})
            shutil.copyfile(path, snap)
            con = sqlite3.connect(path)
            con.execute("UPDATE features SET name = 'B' WHERE site_id = 2")
            con.execute("UPDATE features SET geom = ? WHERE site_id = 3", (b"GP\x00\x01" + struct.pack("<i", 4326) + pt(9, 9),))
            con.execute("DELETE FROM features WHERE site_id = 1")
            con.execute("INSERT INTO features (geom, site_id, name) VALUES (?, NULL, 'new')",
                        (b"GP\x00\x01" + struct.pack("<i", 4326) + pt(5, 5),))
            con.commit()
            con.close()
            ins, upd, dels = lakebase.diff(snap, path, "site_id", cols)
        self.assertEqual(dels, [1])
        self.assertEqual(len(ins), 1)
        self.assertEqual(ins[0][0], {"name": "new"})                  # no key: Postgres assigns it
        self.assertEqual(ins[0][1], pt(5, 5))
        by = {k: (c, gc, g) for k, c, gc, g in upd}
        self.assertEqual(by[2], ({"name": "B"}, False, pt(1, 1)))   # attribute only
        self.assertEqual(by[3], ({}, True, pt(9, 9)))                 # geometry only

    def _layer(self, d, feats, hint):
        path, snap = os.path.join(d, "l.gpkg"), os.path.join(d, "l.orig.gpkg")
        m._write(path, {"type": "FeatureCollection", "features": feats}, types_hint=hint)
        shutil.copyfile(path, snap)
        return path, snap

    def test_fid_key_booleans_and_cleared_geometry(self):
        cols = [("fid", "integer"), ("open", "boolean"), ("tags", "ARRAY")]
        feats = [{"wkb": pt(0, 0), "properties": {"fid": 10, "open": True, "tags": "[a]"}},
                 {"wkb": pt(1, 1), "properties": {"fid": 11, "open": False, "tags": "[b]"}}]
        with tempfile.TemporaryDirectory() as d:
            path, snap = self._layer(d, feats, {"fid_": "INTEGER", "open": "INTEGER", "tags": "TEXT"})
            self.assertEqual(lakebase.diff(snap, path, "fid", cols), ([], [], []))     # untouched: nothing to write
            con = sqlite3.connect(path)
            con.execute("UPDATE features SET open = 1, tags = '[z]' WHERE fid_ = 11")
            con.execute("UPDATE features SET geom = NULL WHERE fid_ = 10")
            con.commit()
            con.close()
            ins, upd, dels = lakebase.diff(snap, path, "fid", cols)
        by = {k: (c, gc, g) for k, c, gc, g in upd}
        self.assertEqual(by[11], ({"open": True}, False, pt(1, 1)))   # a real bool; the ARRAY column is never written
        self.assertIs(by[11][0]["open"], True)
        self.assertEqual(by[10], ({}, True, None))                    # cleared geometry → NULL
        self.assertEqual((ins, dels), ([], []))

    def test_duplicate_keys_are_refused(self):
        feats = [{"wkb": pt(0, 0), "properties": {"site_id": 1}}]
        with tempfile.TemporaryDirectory() as d:
            path, snap = self._layer(d, feats, {"site_id": "INTEGER"})
            con = sqlite3.connect(path)
            con.execute("INSERT INTO features (geom, site_id) SELECT geom, site_id FROM features")
            con.commit()
            con.close()
            with self.assertRaises(RuntimeError):
                lakebase.diff(snap, path, "site_id", [("site_id", "integer")])

    def test_gpkg_envelope_is_skipped(self):
        env = struct.pack("<4d", 0, 1, 0, 1)
        blob = b"GP\x00" + bytes([0b00000010]) + struct.pack("<i", 4326) + env + pt(0.5, 0.5)
        self.assertEqual(lakebase.gpkg_wkb(blob), pt(0.5, 0.5))


if __name__ == "__main__":
    unittest.main()
