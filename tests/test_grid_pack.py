import gzip
import json
import sys
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import grid_pack


class GridPackTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.grid = dict(nx=12, ny=7, lonMin=-180, latMin=-90, dx=30, dy=30)
        self.values = np.arange(84, dtype="<f4").reshape(7, 12)
        self.values[0, 1] = -0.0
        self.values[3, 9] = np.nan
        self.values.tofile(self.root / "raw.f32")
        self.source = dict(path=str(self.root / "raw.f32"), domain="surface", unit="mm", hours=3)
        self.job = dict(model="GFS", cycle="2026122500", lead=3, run="2026-12-25T00:00:00Z",
                        valid="2026-12-25T03:00:00Z", output=str(self.root), reserve=0, protected=[],
                        sources=[dict(domain="surface")], grids={"surface": self.grid},
                        fields={"precipitation": self.source}, final=True)

    def test_domain_merge_and_range_read(self):
        first = grid_pack.pack(dict(self.job, final=False))
        folder = Path(first["folder"])
        self.assertFalse((folder / "index.json").exists())
        temperature = dict(path=self.source["path"], domain="upper", unit="°C")
        second = dict(self.job, previous=first, grids={"upper": self.grid},
                      fields={"temperature_500hPa": temperature}, sources=[dict(domain="upper")])
        result = grid_pack.pack(second)
        index = json.loads((folder / "index.json").read_bytes())
        self.assertEqual(index.pop("revision"), result["revision"])
        raw = json.dumps(index, ensure_ascii=False, separators=(",", ":")).encode()
        self.assertEqual(sha256(raw).hexdigest(), result["revision"])
        self.assertEqual(set(index["grids"]), {"upper", "surface"})
        self.assertIsNone(index["fields"]["temperature_500hPa"]["hours"])
        field = index["fields"]["precipitation"]
        self.assertEqual(field["hours"], 3)
        self.assertEqual(field["blocks"][10][:4], [8, 3, 3, 2])
        with (folder / field["file"]).open("rb") as stream:
            for number, columns, rows in [(10, [8, 9, 10], slice(3, 5)),
                                          (12, [11, 0, 1], slice(0, 1)),
                                          (15, [11, 0, 1], slice(5, 7))]:
                offset, size, digest = field["blocks"][number][4:]
                stream.seek(offset)
                block = stream.read(size)
                self.assertEqual(sha256(block).hexdigest(), digest)
                self.assertEqual(gzip.decompress(block), self.values[rows, columns].tobytes())

    def test_corruption_and_overlap(self):
        field = grid_pack.pack_field(self.root, "rain", self.source, self.grid)
        path = self.root / field["file"]
        field["blocks"][0][0] += 1
        with self.assertRaisesRegex(ValueError, "覆盖"):
            grid_pack.verify_field(path, field, self.values)
        path.write_bytes(path.read_bytes()[:-1])
        with self.assertRaisesRegex(ValueError, "文件校验"):
            grid_pack.verify_field(path, field, self.values)

    def test_first_domain_corrupted_before_merge(self):
        first = grid_pack.pack(dict(self.job, final=False))
        folder = Path(first["folder"])
        (folder / "precipitation.bin").write_bytes(b"broken")
        with self.assertRaisesRegex(ValueError, "合并校验"):
            grid_pack.pack(dict(self.job, previous=first, fields={"other": self.source}))
        self.assertFalse((folder / "index.json").exists())

    def test_misaligned_float32_file(self):
        with Path(self.source["path"]).open("ab") as stream:
            stream.write(b"x")
        with self.assertRaisesRegex(ValueError, "字节数"):
            grid_pack.pack(self.job)

    def test_output_must_stay_outside_map_directories(self):
        for protected in (self.root / "gfs", self.root / "gfs/maps", self.root):
            with self.assertRaisesRegex(ValueError, "目录重叠"):
                grid_pack.pack(dict(self.job, protected=[str(protected)]))
        work = self.root / "work"
        work.mkdir()
        (self.root / "gfs").mkdir()
        (self.root / "gfs/2026122500").symlink_to(work, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "目录重叠"):
            grid_pack.pack(dict(self.job, protected=[str(work)]))
        self.assertFalse(list(work.iterdir()))

    def test_failed_pack_has_no_index(self):
        with patch("grid_pack.gzip.compress", side_effect=OSError("compression failed")):
            with self.assertRaisesRegex(OSError, "compression failed"):
                grid_pack.pack(self.job)
        with self.assertRaisesRegex(OSError, "空间不足"):
            grid_pack.pack(dict(self.job, reserve=10**18))
        self.assertFalse(list(self.root.rglob("index.json")))

    def test_shared_code_when_both_projects_present(self):
        other = ROOT.parent / "weather-map-anl/scripts/grid_pack.py"
        if other.parent.is_dir():
            self.assertEqual(Path(grid_pack.__file__).read_bytes(), other.read_bytes())
