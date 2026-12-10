import gzip
import os
import sqlite3
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import tiles as t  # noqa: E402


def wkb_line(pts):
    return struct.pack("<BII", 1, 2, len(pts)) + b"".join(struct.pack("<dd", x, y) for x, y in pts)


def wkb_point(x, y):
    return struct.pack("<BIdd", 1, 1, x, y)


def wkb_polygon(ring):
    return struct.pack("<BII", 1, 3, 1) + struct.pack("<I", len(ring)) + b"".join(struct.pack("<dd", x, y) for x, y in ring)


def read_varint(b, i):
    n = shift = 0
    while True:
        c = b[i]
        i += 1
        n |= (c & 0x7F) << shift
        shift += 7
        if not c & 0x80:
            return n, i


def fields(b):
    """(field, wire, value) of one protobuf message (varint and length-delimited only)."""
    i, out = 0, []
    while i < len(b):
        k, i = read_varint(b, i)
        f, w = k >> 3, k & 7
        if w == 0:
            v, i = read_varint(b, i)
        elif w == 2:
            n, i = read_varint(b, i)
            v, i = b[i:i + n], i + n
        elif w == 1:
            v, i = b[i:i + 8], i + 8
        else:
            raise ValueError(w)
        out.append((f, w, v))
    return out


def decode_tile(data):
    layers = []
    for f, _, layer in fields(gzip.decompress(data)):
        assert f == 3
        lf = fields(layer)
        name = next(v for f, _, v in lf if f == 1).decode()
        keys = [v.decode() for f, _, v in lf if f == 3]
        feats = []
        for f, _, feat in lf:
            if f == 2:
                ff = {k: v for k, _, v in fields(feat)}
                feats.append(ff)
        layers.append((name, keys, feats, next(v for f, _, v in lf if f == 5)))
    return layers


class TileTests(unittest.TestCase):
    def test_wkb_parts(self):
        self.assertEqual(t.parse_wkb(wkb_point(1, 2)), [(1, [[(1.0, 2.0)]])])
        self.assertEqual(t.parse_wkb(wkb_line([(0, 0), (1, 1)]))[0][0], 2)

    def test_clipping(self):
        self.assertEqual(t.clip_line([(-10, 5), (20, 5)], 0, 10), [[(0.0, 5.0), (10.0, 5.0)]])
        self.assertEqual(t.clip_line([(-10, -10), (-5, -5)], 0, 10), [])
        ring = t.clip_polygon([(-5, -5), (15, -5), (15, 15), (-5, 15), (-5, -5)], 0, 10)
        self.assertEqual(sorted(set(ring)), [(0, 0), (0, 10), (10, 0), (10, 10)])

    def test_geometry_commands(self):
        g = t.encode_geometry(2, [[(1, 1), (3, 1)]])
        self.assertEqual(g, [9, 2, 2, 10, 4, 0])           # MoveTo(1) +1,+1  LineTo(1) +2,0
        outer = t.encode_geometry(3, [[[(0, 0), (0, 10), (10, 10), (10, 0)]]])
        self.assertEqual(outer[-1], 15)                      # ClosePath

    def test_mbtiles_pyramid(self):
        feats = [{"wkb": wkb_line([(-122.45, 37.75), (-122.40, 37.78)]), "properties": {"kind": "road", "id": "a"}},
                 {"wkb": wkb_point(-122.42, 37.77), "properties": {"kind": "stop", "id": "b"}},
                 {"wkb": wkb_polygon([(-122.44, 37.76), (-122.43, 37.76), (-122.43, 37.77), (-122.44, 37.77),
                                      (-122.44, 37.76)]), "properties": {"kind": "park", "id": "c"}}]
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "x.mbtiles")
            info = t.write_mbtiles(path, feats, "lyr", minzoom=10, maxzoom=13)
            self.assertEqual((info["minzoom"], info["maxzoom"], info["features"]), (10, 13, 3))
            con = sqlite3.connect(path)
            meta = dict(con.execute("SELECT name, value FROM metadata"))
            self.assertEqual(meta["format"], "pbf")
            z, x, row, data = con.execute("SELECT * FROM tiles WHERE zoom_level = 13 ORDER BY length(tile_data) DESC").fetchone()
            name, keys, decoded, extent = decode_tile(data)[0]
            self.assertEqual((name, extent), ("lyr", 4096))
            self.assertIn("kind", keys)
            self.assertEqual(sorted(f[3] for f in decoded), [1, 2, 3])   # point, line, polygon types
            # TMS row: the tile holding the data is in the northern half of the world
            self.assertGreater(row, (1 << 13) // 2)
            con.close()

    def test_overview_tiles_keep_light_attributes_only(self):
        feats = [{"wkb": wkb_line([(-122.45 + i * 1e-4, 37.75), (-122.45 + i * 1e-4, 37.76)]),
                  "properties": {"cls": "a" if i % 2 else "b", "uid": f"id{i}", "len": i * 1.5}} for i in range(200)]
        prepared = t.prepare(feats)
        self.assertEqual(t.light_keys(prepared), {"cls"})


if __name__ == "__main__":
    unittest.main()
