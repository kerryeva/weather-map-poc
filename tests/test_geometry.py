import json,subprocess,sys,tempfile,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from clean_tiles import clean_feature,decode_rings,clean_lines,exclusive_bands
from shapely.geometry import Point

class GeometryTests(unittest.TestCase):
 def test_orphan_hole_without_its_outer_ring_is_dropped_and_counted(self):
  # 量化后外环可能坍缩成线被丢掉，只剩它带的孔洞；旧行为是抛错，整个时次随之失败。
  hole=[[0,0],[0,10],[10,10],[10,0],[0,0]]
  with self.assertRaises(ValueError):decode_rings([hole])
  fixed,metric=clean_feature({'type':3,'geometry':[[[0,0],[64,0]],hole],'tags':{}})
  self.assertEqual(metric['orphan_holes_removed'],1)
  self.assertEqual(metric['degenerate_rings_removed'],1)
  self.assertEqual(fixed['geometry'],[])

 def test_orphan_after_another_polygon_does_not_become_a_filled_island(self):
  # geojson-vt 量化后的两组环。第二个细长外环压成对角线，孔洞仍有一个单位面积。
  outer=[[0,0],[20,0],[20,20],[0,20],[0,0]]
  hole=[[5,5],[5,15],[15,15],[15,5],[5,5]]
  collapsed=[[30,30],[40,40],[40,40],[30,30],[30,30]]
  orphan=[[32,32],[32,33],[33,33],[33,32],[32,32]]
  fixed,metric=clean_feature({'type':3,'geometry':[outer,hole,collapsed,orphan],'tags':{}})
  self.assertTrue(decode_rings(fixed['geometry']).equals(decode_rings([outer,hole])))
  self.assertEqual(metric['orphan_holes_removed'],1)
  self.assertEqual(metric['degenerate_rings_removed'],1)

 def test_orphan_inside_an_existing_hole_does_not_fill_it(self):
  outer=[[0,0],[20,0],[20,20],[0,20],[0,0]]
  hole=[[5,5],[5,15],[15,15],[15,5],[5,5]]
  collapsed=[[6,6],[14,14],[6,6]]
  orphan=[[8,8],[8,9],[9,9],[9,8],[8,8]]
  fixed,metric=clean_feature({'type':3,'geometry':[outer,hole,collapsed,orphan],'tags':{}})
  self.assertTrue(decode_rings(fixed['geometry']).equals(decode_rings([outer,hole])))
  self.assertEqual(metric['orphan_holes_removed'],1)

 def test_collapsed_hole_does_not_detach_the_next_real_hole(self):
  outer=[[0,0],[20,0],[20,20],[0,20],[0,0]]
  collapsed=[[1,1],[2,2],[1,1]]
  hole=[[5,5],[5,15],[15,15],[15,5],[5,5]]
  fixed,metric=clean_feature({'type':3,'geometry':[outer,collapsed,hole],'tags':{}})
  self.assertEqual(decode_rings(fixed['geometry']).area,300)
  self.assertEqual(metric['orphan_holes_removed'],0)

 def test_real_hole_is_still_subtracted(self):
  shell=[[0,0],[20,0],[20,20],[0,20],[0,0]]
  hole=[[5,5],[5,15],[15,15],[15,5],[5,5]]
  fixed,metric=clean_feature({'type':3,'geometry':[shell,hole],'tags':{}})
  self.assertEqual(metric['orphan_holes_removed'],0)
  self.assertEqual(decode_rings(fixed['geometry']).area,300)

 def test_zero_area_rings_are_counted_and_do_not_remove_real_surface(self):
  outer=[[0,0],[20,0],[20,20],[0,20],[0,0]]
  collapsed=[[5,5],[6,5],[7,5],[5,5]]
  fixed,metric=clean_feature({'type':3,'geometry':[outer,collapsed],'tags':{}})
  self.assertEqual(metric['degenerate_rings_removed'],1)
  self.assertEqual(decode_rings(fixed['geometry']).area,400)

 def test_wholly_collapsed_tile_surface_is_legal_and_recorded(self):
  fixed,metric=clean_feature({'type':3,'geometry':[[[2,3],[2,3],[2,3],[2,3]]],'tags':{}})
  self.assertEqual(metric['degenerate_rings_removed'],1);self.assertEqual(fixed['geometry'],[])

 def test_bands_remain_exclusive_for_translucent_rendering(self):
  a={'type':3,'geometry':[[[0,0],[20,0],[20,20],[0,20],[0,0]]],'tags':{'value':0}}
  b={'type':3,'geometry':[[[10,0],[30,0],[30,20],[10,20],[10,0]]],'tags':{'value':1}}
  fixed,overlap=exclusive_bands([a,b]);self.assertEqual(overlap,200)
  geoms={f['tags']['value']:decode_rings(f['geometry']) for f in fixed};self.assertEqual(geoms[0].intersection(geoms[1]).area,0)
  self.assertFalse(geoms[0].covers(Point(15,10)));self.assertTrue(geoms[1].covers(Point(15,10)))
 def test_quantized_zero_length_line_is_recorded_and_removed(self):
  feature={'type':2,'geometry':[[[20,30],[20,30]],[[1,2],[1,2],[3,4]]],'tags':{}}
  fixed,collapsed=clean_lines(feature);self.assertEqual(collapsed,1);self.assertEqual(fixed['geometry'],[[[1,2],[3,4]]])
 def test_overlapping_shells_preserve_union_instead_of_xor_hole(self):
  rings=[[[0,0],[20,0],[20,20],[0,20],[0,0]],[[10,0],[30,0],[30,20],[10,20],[10,0]]]
  fixed,metric=clean_feature({'type':3,'geometry':rings,'tags':{}});g=decode_rings(fixed['geometry'])
  self.assertTrue(g.is_valid);self.assertTrue(g.covers(Point(15,10)));self.assertEqual(g.area,600);self.assertEqual(metric['invalid_before'],1)
 def test_touching_hole_remains_unfilled(self):
  rings=[[[0,0],[30,0],[30,30],[0,30],[0,0]],[[0,10],[0,20],[10,20],[10,10],[0,10]]]
  for geometry in [rings,[rings[0],[[2,2],[3,3],[2,2]],rings[1]]]:
   fixed,_=clean_feature({'type':3,'geometry':geometry,'tags':{}});g=decode_rings(fixed['geometry'])
   self.assertTrue(g.is_valid);self.assertFalse(g.covers(Point(5,15)));self.assertTrue(g.covers(Point(25,15)))

 def test_clean_tiles_handles_extra_layer_with_empty_main_layer(self):
  script=Path(__file__).resolve().parents[1]/'scripts'/'clean_tiles.py'
  rows=[
   {'z':0,'x':0,'y':0,'features':[],'extra':{'weather_fill':[
    {'type':3,'geometry':[[[0,0],[20,0],[20,20],[0,20],[0,0]]],'tags':{'value':-68}},
    {'type':3,'geometry':[[[10,0],[30,0],[30,20],[10,20],[10,0]]],'tags':{'value':-72}},
   ]}},
   {'z':1,'x':0,'y':0,'features':[{'type':2,'geometry':[[[1,2],[3,4]]],'tags':{'value':-68}}],'extra':{'weather_fill':[
    {'type':3,'geometry':[[[2,3],[2,3],[2,3],[2,3]]],'tags':{'value':-68}},
   ]}},
  ]
  with tempfile.TemporaryDirectory() as tmp:
   src=Path(tmp)/'in.jsonl';dst=Path(tmp)/'out.jsonl'
   src.write_text('\n'.join(json.dumps(r) for r in rows)+'\n')
   subprocess.run([sys.executable,str(script),str(src),str(dst)],check=True)
   out=[json.loads(line) for line in dst.read_text().splitlines()]
   self.assertEqual(len(out),2)
   self.assertEqual(out[0]['features'],[])
   self.assertEqual(len(out[0]['extra']['weather_fill']),2)
   self.assertEqual(out[1]['features'][0]['tags']['value'],-68)
   self.assertNotIn('extra',out[1])

 def test_pack_one_uses_explicit_layers_instead_of_residual_geojson_files(self):
  import gzip, struct
  pack_script=Path(__file__).resolve().parents[1]/'scripts'/'pack_one.py'
  with tempfile.TemporaryDirectory() as tmp:
   folder=Path(tmp)/'work'
   tile_dir=folder/'tiles'/'0'/'0'
   tile_dir.mkdir(parents=True)
   (tile_dir/'0.mvt').write_bytes(gzip.compress(b''))
   # 故意留一个残留的 product-fill.geojson，但显式传入仅含 weather
   (folder/'product-fill.geojson').write_text('{"type":"FeatureCollection","features":[]}')
   out_one=Path(tmp)/'one.pmtiles'
   subprocess.run([sys.executable,str(pack_script),str(folder),str(out_one),'0','IFS','weather'],check=True,capture_output=True)
   out_two=Path(tmp)/'two.pmtiles'
   subprocess.run([sys.executable,str(pack_script),str(folder),str(out_two),'0','IFS','weather,weather_fill'],check=True,capture_output=True)
   def read_meta(path):
    with path.open('rb') as fh:
     h=fh.read(127)
     _, _, meta_off, meta_len = struct.unpack('<4Q', h[8:40])
     fh.seek(meta_off)
     return json.loads(gzip.decompress(fh.read(meta_len)))
   self.assertEqual([l['id'] for l in read_meta(out_one)['vector_layers']],['weather'])
   self.assertEqual([l['id'] for l in read_meta(out_two)['vector_layers']],['weather','weather_fill'])
if __name__=='__main__':unittest.main()
