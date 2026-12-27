import json
import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import grid_pack
import grid_publish as grids
import grid_r2


class GridPublication(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.bucket = self.root / "bucket"
        self.now = datetime(2026, 12, 25, tzinfo=timezone.utc)
        self.sources = [{"domain": "d", "etag": "source-v1"}]
        self.fields = {"temperature": "d", "wind": "d"}
        self.catalog = self.bucket / "gfs/available.json"

    def sample(self, lead=0, value=0, model="GFS", run=None):
        run = run or self.now
        source = self.root / f"raw-{value}"
        np.full((7, 12), value, dtype="<f4").tofile(source)
        grid = dict(nx=12, ny=7, lonMin=-180, latMin=-90, dx=30, dy=30)
        cycle = run.strftime("%Y%m%d%H")
        job = dict(model=model, cycle=cycle, lead=lead, run=run.strftime("%Y-%m-%dT%H:00:00Z"),
                   valid=(run+timedelta(hours=lead)).strftime("%Y-%m-%dT%H:00:00Z"),
                   output=str(self.root / "packed"), reserve=0, protected=[],
                   sources=self.sources, grids={"d": grid},
                   fields={k: dict(path=source, domain="d", unit="K") for k in self.fields}, final=True)
        return Path(grid_pack.pack(job)["folder"]), model, cycle + "-aaaaaaaaaaaa", lead

    def publish(self, sample, **kwargs):
        return grids.publish(self.bucket, *sample, self.sources, self.fields,
                             protected=[self.root / "maps"], reserve=0, **kwargs)

    def test_r2_reclaims_only_unused_revisions_after_grace(self):
        sample = self.sample()
        raw = (sample[0] / "index.json").read_bytes()
        entry, fields = grids.check_index(raw, *sample[1:], self.sources, self.fields)
        index = "gfs/" + grids.index_key(entry)
        slot = "gfs/" + grids.location(entry)
        live = {index, *("gfs/" + grids.field_key(entry, f) for f in fields.values())}
        old = slot + "b" * 64 + "/"
        unused = {old + "index.json", old + "wind.bin"}
        pending = old + "temperature.bin"
        recent = slot + "c" * 64 + "/wind.bin"
        keep = live | {pending, recent, index.replace("gfs/", "ifs/"), "gfs/available.json"}
        objects = {k: dict(LastModified=self.now - timedelta(hours=2)) for k in keep | unused}
        objects[recent]["LastModified"] = self.now
        client = Mock()
        client.delete_objects.return_value = {}
        args = (client, objects, "gfs/", [entry], {pending}, self.now.timestamp(), Mock())
        with patch.object(grid_r2, "read", return_value=(None, None)):
            self.assertEqual(grid_r2.reclaim(*args), (0, [slot]))
            client.delete_objects.assert_not_called()
        with patch.object(grid_r2, "read", return_value=(raw, "tag")):
            self.assertEqual(grid_r2.reclaim(*args), (2, []))
        self.assertEqual(set(objects), keep)
        deleted = client.delete_objects.call_args.kwargs["Delete"]["Objects"]
        self.assertEqual({item["Key"] for item in deleted}, unused)

    def test_r2_rechecks_unique_names_only_when_capacity_requires_it(self):
        sample = self.sample()
        raw = (sample[0] / "index.json").read_bytes()
        entry, fields = grids.check_index(raw, *sample[1:], self.sources, self.fields)
        index = "gfs/" + grids.index_key(entry)
        slot = "gfs/" + grids.location(entry)
        orphan = slot + "c"*64 + "/unused.bin"
        files = {"gfs/" + grids.field_key(entry, f): (sample[0] / f["file"]).read_bytes()
                 for f in fields.values()}
        catalog = grids.encode(dict(version=1, model="GFS", entries=[entry], history={}))
        files.update({index: raw, "gfs/available.json": catalog, orphan: b"unused"})
        objects = {k: dict(LastModified=self.now-timedelta(days=365), Size=len(v)) for k, v in files.items()}
        budget = sum(map(len, files.values())) + len(raw) + len(catalog) - len(files[orphan])
        client = Mock()
        client.delete_objects.return_value = {}
        with patch.object(grid_r2, "inventory", return_value=objects), \
                patch.object(grid_r2, "read", side_effect=lambda _, k: (files.get(k), None)) as read, \
                patch.object(grid_r2, "write", return_value="lock"):
            args = (client, *sample, self.sources, self.fields)
            self.assertEqual(grid_r2.publish(*args)["removed"], 0)
            self.assertEqual(sum(c.args[1] == index for c in read.call_args_list), 1)
            files[index] = b"broken"
            with self.assertRaisesRegex(OSError, "容量不足"):
                grid_r2.publish(*args, budget=budget)
            client.delete_objects.assert_not_called()
            files[index] = raw
            result = grid_r2.publish(*args, budget=budget)
            self.assertEqual(result["peakBytes"], budget)
            self.assertEqual(client.delete_objects.call_args.kwargs["Delete"]["Objects"], [{"Key": orphan}])

    def test_r2_shortfall_protects_grace_pending_and_unreadable_slots(self):
        sample = self.sample()
        raw = (sample[0] / "index.json").read_bytes()
        entry, fields = grids.check_index(raw, *sample[1:], self.sources, self.fields)
        slot = "gfs/" + grids.location(entry)
        protected = {"gfs/" + grids.index_key(entry),
                     *("gfs/" + grids.field_key(entry, f) for f in fields.values())}
        pending = slot + "c"*64 + "/pending.bin"
        spare = slot + "d"*64 + "/spare.bin"
        retired = slot.replace("F000", "F003") + "b"*64 + "/old.bin"
        objects = {k: dict(LastModified=self.now-timedelta(hours=2), Size=10)
                   for k in protected | {pending, spare, retired}}
        client = Mock()
        client.delete_objects.return_value = {}
        now = self.now.timestamp()
        entries = [dict(entry, expires=now+60)]
        args = (client, objects, "gfs/", entries, {pending}, now, Mock())
        with patch.object(grid_r2, "read", return_value=(None, None)) as read:
            self.assertEqual(grid_r2.reclaim(*args, shortfall=10), (1, []))
            read.assert_not_called()
            self.assertNotIn(retired, objects)
            self.assertEqual(grid_r2.reclaim(*args, shortfall=10), (0, [slot]))
        with patch.object(grid_r2, "read", return_value=(raw, "tag")):
            self.assertEqual(grid_r2.reclaim(*args, shortfall=10), (1, []))
        self.assertEqual(set(objects), protected | {pending})

    def test_r2_capacity_blocks_before_field_and_catalog_writes(self):
        sample = self.sample()
        with patch.object(grid_r2, "read", return_value=(None, None)), \
                patch.object(grid_r2, "write", return_value="lock") as write, \
                patch.object(grid_r2, "inventory", return_value={"ifs/data": {"Size": grids.BUDGET}}):
            with self.assertRaisesRegex(OSError, "容量不足"):
                grid_r2.publish(Mock(), *sample, self.sources, self.fields)
        self.assertEqual([call.args[1] for call in write.call_args_list], [grid_r2.LEASE] * 2)
        self.assertEqual(write.call_args.args[3], "lock")

    def test_interruption_and_retry_only_missing_fields(self):
        first = self.sample()
        self.publish(first)
        original = self.catalog.read_bytes()
        second = self.sample(value=2)
        written = []

        def interrupted(path, data):
            written.append(path.name)
            if path.name == "index.json":
                raise PermissionError("denied")
            write(path, data)

        write = grids.write_checked
        with patch.object(grids, "write_checked", interrupted), self.assertRaises(PermissionError):
            self.publish(second)
        self.assertEqual(written, ["temperature.bin", "wind.bin", "index.json"])
        self.assertEqual(original, self.catalog.read_bytes())
        self.assertEqual(self.publish(second)["uploaded"], 0)
        self.assertEqual(len(list(self.bucket.rglob("index.json"))), 2)
        self.assertEqual(len(list(self.bucket.rglob("*.bin"))), 4)
        with self.assertRaisesRegex(ValueError, "旧版本"):
            self.publish(first)
        live = next(e for e in json.loads(self.catalog.read_bytes())["entries"] if "expires" not in e)
        field = json.loads((second[0] / "index.json").read_bytes())["fields"]["wind"]
        target = self.catalog.parent / grids.field_key(live, field)
        remote = (None, *second[1:])
        self.assertEqual(self.publish(remote)["uploaded"], 0)
        target.unlink()
        with self.assertRaises(grids.NeedsGridData):
            self.publish(remote)
        self.assertEqual(self.publish(second)["uploaded"], 1)
        target.write_bytes(b"bad")
        self.assertEqual(self.publish(second)["uploaded"], 1)
        self.assertEqual(target.read_bytes(), (second[0] / "wind.bin").read_bytes())
        self.assertEqual(self.publish(second)["uploaded"], 0)

    def test_missing_indexes_do_not_block_each_others_repair(self):
        first, second = self.sample(), self.sample(3)
        self.publish(first)
        self.publish(second)
        for path in self.bucket.rglob("index.json"):
            path.unlink()
        for path in self.bucket.rglob("*.bin"):
            os.utime(path, (0, 0))
        result = self.publish(first)
        self.assertEqual(result["cleanupDeferred"], [f"runs/{second[2]}/F003"])
        self.assertEqual(result["removed"], 0)
        self.assertEqual(self.publish(second)["uploaded"], 0)
        self.assertEqual(len(list(self.bucket.rglob("index.json"))), 2)

    def test_retired_revision_blocked_after_grace(self):
        first, second = self.sample(), self.sample(value=2)
        self.publish(first, now=self.now)
        self.publish(second, now=self.now)
        after = self.now + timedelta(hours=2)
        self.publish(second, now=after)
        before = self.catalog.read_bytes()
        self.assertEqual(len(json.loads(before)["entries"]), 1)
        with self.assertRaisesRegex(ValueError, "旧版本"):
            self.publish(first, now=after)
        self.assertEqual(self.catalog.read_bytes(), before)

    def test_map_version_replaced_only_after_33_leads(self):
        samples = [self.sample(lead) for lead in range(0, 97, 3)]
        old_id = samples[0][2]
        new_id = old_id[:11] + "b" * 12
        for sample in samples:
            self.publish(sample, now=self.now)
        for folder, model, _, lead in samples:
            self.publish((folder, model, new_id, lead), now=self.now)
            if lead == 0:
                self.publish(samples[0], now=self.now)
            entries = json.loads(self.catalog.read_bytes())["entries"]
            self.assertEqual(sum("expires" not in e for e in entries), 33 if lead == 96 else 34+lead//3)
        self.assertEqual({e["runId"] for e in entries if "expires" not in e}, {new_id})
        with self.assertRaisesRegex(ValueError, "旧版本"):
            self.publish(samples[0], now=self.now + timedelta(hours=2))

    def test_bad_sources_corrupt_field_and_overlap_leave_directory_unpublished(self):
        sample = self.sample()
        with self.assertRaisesRegex(ValueError, "重叠"):
            grids.publish(self.bucket, *sample, self.sources, self.fields,
                          protected=[self.bucket / "maps"], reserve=0)
        with self.assertRaisesRegex(ValueError, "原资料"):
            grids.publish(self.bucket, *sample, [{"etag": "other"}], self.fields, protected=[], reserve=0)
        (sample[0] / "wind.bin").write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "损坏"):
            self.publish(sample)
        self.assertFalse(self.catalog.exists())
        self.assertFalse(list(self.bucket.rglob("index.json")))

    def test_concurrent_budget_includes_other_model_and_orphans(self):
        samples = [self.sample(3*i) for i in range(4)]
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(self.publish, samples))
        self.assertEqual({e["lead"] for e in json.loads(self.catalog.read_bytes())["entries"]},
                         {0, 3, 6, 9})
        total = sum(f.stat().st_size for f in self.bucket.rglob("*") if f.is_file())
        with self.assertRaisesRegex(OSError, "容量"):
            self.publish(self.sample(model="IFS"), budget=total + 1)
        orphan = next(self.bucket.rglob("*.bin")).with_name("orphan.bin")
        orphan.write_bytes(b"partial")
        os.utime(orphan, (0, 0))
        unrelated = self.bucket / "gfs/other.bin"
        unrelated.write_bytes(b"keep")
        self.publish(self.sample(model="IFS"))
        self.assertTrue(orphan.exists())
        self.assertEqual(self.publish(samples[0])["removed"], 1)
        self.assertTrue(unrelated.exists())

    def test_anl_window_with_gap_and_forecast_completion(self):
        catalog = self.bucket / "gfs-anl/available.json"
        for step in range(29):
            when = self.now + timedelta(hours=step * 6)
            self.publish(self.sample(model="ANL", run=when), now=when)
        entries = json.loads(catalog.read_bytes())["entries"]
        self.assertEqual(len(entries), 29)
        self.assertEqual(sum("expires" not in e for e in entries), 28)
        with self.assertRaisesRegex(ValueError, "七天"):
            self.publish(self.sample(model="ANL"), now=when)
        later = when + timedelta(hours=12)
        for path in catalog.parent.rglob("*.bin"):
            os.utime(path, (0, 0))
        self.publish(self.sample(model="ANL", run=later), now=later)
        self.assertEqual(len(list(catalog.parent.rglob("*.bin"))), 29 * len(self.fields))
        self.assertEqual(sum("expires" not in e for e in json.loads(catalog.read_bytes())["entries"]), 27)
        first = self.sample()
        self.publish(first)
        for lead in range(0, 97, 3):
            self.publish(self.sample(lead, run=later))
            old = next(e for e in json.loads(self.catalog.read_bytes())["entries"] if e["runId"] == first[2])
            self.assertEqual("expires" in old, lead == 96)
