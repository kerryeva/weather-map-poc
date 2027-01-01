"""按真实目录覆盖全部几何产品；用独立几何库检查生成器输出。"""
import json,subprocess,sys,unittest
from pathlib import Path
from shapely.geometry import shape,Point
from shapely import union_all

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from clean_source import clean_source

class AllProductGeometry(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  script=r"""
import {catalog,STYLES,colorFor} from './src/catalog.mjs';
import {dynamicScale} from './src/dynamic-scales.mjs';
import {lineContours} from './src/lines.mjs';
import {fillBands,coldFillBands} from './src/fill.mjs';
const products=catalog(),cases=[],coldCases=[];
const style=p=>dynamicScale(p.id,p.variant)||STYLES[p.id];
for(const product of products){
 if(product.kind==='wind')continue;
 if(product.kind==='line'){
  const interval=STYLES[product.id].interval,threshold=interval*4;
  const grid={nx:9,ny:9,lonMin:-87,latMin:-14,dx:.25,dy:.25};
  for(const scenario of ['constant','near_threshold','nonzero_short']){
   const values=new Float64Array(81).fill(threshold-interval);
   if(scenario!=='constant'){
    values[40]=threshold+(scenario==='near_threshold'?Number.EPSILON*Math.abs(threshold):1e-9);
    values[60]=threshold+interval;
   }
   cases.push({key:product.key,kind:'line',scenario,geo:lineContours(values,grid,interval)});
  }
  if(STYLES[product.id].coldFill){
   const coldGrid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
   const cf=STYLES[product.id].coldFill;
   for(const value of [-67,...cf.breaks,-85]){
    const values=new Float32Array(40).fill(value);
    coldCases.push({key:product.key,kind:'cold_fill',scenario:'threshold_constant',threshold:value,expectedColor:colorFor?cf.colors[cf.breaks.findLastIndex?.(b=>value<=b)??-1]||null:null,geo:coldFillBands(values,coldGrid,{sigma:0,...cf})});
   }
   const missing=new Float32Array(40).fill(-74);missing[19]=NaN;
   coldCases.push({key:product.key,kind:'cold_fill',scenario:'missing_cell',threshold:-74,expectedColor:cf.colors[1],geo:coldFillBands(missing,coldGrid,{sigma:0,...cf})});
  }
 }else{
  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  const [first,second]=style(product).breaks;
  for(const scenario of ['threshold_constant','isolated_threshold','missing_cell'])for(const threshold of scenario==='missing_cell'?[first]:style(product).breaks){
   // 与实际原生字段/派生场一致使用Float32；-0.1等十进制阈值不能在其中精确表示。
   const values=new Float32Array(40).fill(scenario==='isolated_threshold'?threshold-1:scenario==='missing_cell'?(first+second)/2:threshold);
   if(scenario==='isolated_threshold')values[19]=threshold;
   if(scenario==='missing_cell')values[19]=NaN;
   const sigma=product.id==='cape'?.5:2; // 降水走独立的显示场处理。
   cases.push({key:product.key,kind:'fill',scenario,threshold,representedValue:values[0],expectedColor:colorFor(product.id,values[0],product.variant),geo:fillBands(product.id,values,grid,{sigma,variant:product.variant})});
  }
 }
}
console.log(JSON.stringify({products,cases,coldCases,fillThresholdCases:products.filter(p=>p.kind==='fill').reduce((sum,p)=>sum+2*style(p).breaks.length+1,0)}));
"""
  result=subprocess.run(['node','--input-type=module','-e',script],cwd=ROOT,text=True,capture_output=True,check=True,timeout=30)
  cls.data=json.loads(result.stdout)

 def test_catalog_coverage_has_no_missing_product(self):
  products=self.data['products'];self.assertEqual(len(products),52)
  self.assertEqual(sum(p['kind']=='line' for p in products),16)
  self.assertEqual(sum(p['kind']=='fill' for p in products),27)
  expected={p['key'] for p in products if p['kind']!='wind'}
  self.assertEqual({c['key'] for c in self.data['cases']},expected)
  self.assertEqual(len(self.data['cases']),16*3+self.data['fillThresholdCases'])

 def test_all_line_and_fill_products_pass_source_geometry_validation(self):
  for case in [*self.data['cases'],*self.data['coldCases']]:
   with self.subTest(product=case['key'],kind=case['kind'],scenario=case['scenario'],threshold=case.get('threshold')):
    geo=case['geo'];report=clean_source(geo);self.assertEqual(report['invalid_after'],0)
    geometries=[]
    for feature in geo['features']:
     geometry=shape(feature['geometry']);self.assertTrue(geometry.is_valid)
     if case['kind']=='line':self.assertGreater(geometry.length,0)
     elif not geometry.is_empty:geometries.append(geometry)
    if geometries:
     overlap=sum(g.area for g in geometries)-union_all(geometries).area
     self.assertLessEqual(overlap,1e-7,'源填色分级不能发生面积重叠')

 def test_near_touching_islands_keep_grid_colors_and_shared_zero_boundary(self):
  # F078 缩小反例。右下角的微小负值会让两条边几乎重合，旧代码无法闭环。
  script=r"""
import {fillBands} from './src/fill.mjs';
import {colorFor} from './src/catalog.mjs';
const grid={nx:4,ny:4,lonMin:-180,latMin:-90,dx:90,dy:60};
const cases=[];
for(const [id,variant] of [['vertical','default'],['div','default'],['vort','relative']]){
 for(const values of [
  [0,0,0,0, 1,0,1,0, 0,1e-8,-1e-16,0, 0,0,0,0],
  [0,0,0,0, 1,0,1,0, 0,1e-8,-1e-16,0, 0,0,0,4],
  ...[1,2**-149].map(v=>Array(4).fill([-v,-v,v,v]).flat())
 ]){
  const field=Float32Array.from(values);
  cases.push({id,expected:Array.from(field,v=>colorFor(id,v,variant)),
    geo:fillBands(id,field,grid,{variant})});
 }
}
console.log(JSON.stringify(cases));
"""
  cases=json.loads(subprocess.check_output(['node','--input-type=module','-e',script],cwd=ROOT))
  for case in cases:
   with self.subTest(product=case['id'],expected=case['expected']):
    bands=[(f['properties']['color'],shape(f['geometry'])) for f in case['geo']['features']]
    for _,g in bands:self.assertTrue(g.is_valid)
    combined=union_all([g for _,g in bands])
    self.assertAlmostEqual(sum(g.area for _,g in bands),combined.area)
    for j in (1,2):
     for i in (1,2,3):
      point=Point(-180+i*90,-90+j*60)
      expected=case['expected'][4*j+i]
      self.assertEqual([color for color,g in bands if g.covers(point)],[expected] if expected else [])
    if all(case['expected']):
     # 正负值跨零时必须共享一条边，透明缝即使极窄也不能通过。
     self.assertTrue(all(g.boundary.covers(Point(-45,0)) for _,g in bands))
     self.assertAlmostEqual(combined.area,360*2*85.05112878)

 def test_missing_edges_keep_finite_nodes_in_exactly_one_band(self):
  script=r"""
import {fillBands,coldFillBands} from './src/fill.mjs';
import {colorFor,coldFillColor} from './src/catalog.mjs';
import {smoothField} from './src/smoothing.mjs';
const cases=[];
const grid={nx:10,ny:7,lonMin:-180,latMin:-90,dx:36,dy:30};
// 缺测点夹在临界值之间，曾分别触发世界范围裁剪和色带差集断环。
const cold=new Float32Array(70).fill(-67);
cold[11]=-72;cold[21]=-76;cold[22]=NaN;cold[31]=-72;cold[32]=-81;
cases.push({grid,geo:coldFillBands(cold,grid),expected:Array.from(cold,v=>coldFillColor(v))});
const dew=new Float32Array(70).fill(5);
dew.set([3,2,0],24);dew[33]=4;dew[35]=NaN;dew[37]=2;dew.set([3,NaN,3],44);dew[55]=3;
cases.push({grid,geo:fillBands('dew',dew,grid),expected:Array.from(dew,v=>colorFor('dew',v))});
// 缺测带的两个端点紧邻跨零边界，平滑后也不能让正负区域同时覆盖同一个格点。
const signedGrid={...grid,nx:9,dx:40};
const field=new Float32Array(63).fill(NaN);
for(let y=1;y<=5;y++)for(let x=1;x<=7;x++){
 if(x===4 && y>=2 && y<=4)continue;
 field[y*9+x]=x<4?-1:1;
}
for(const sigma of [0,2]){
 const display=smoothField(field,signedGrid,sigma);
 cases.push({grid:signedGrid,geo:fillBands('vertical',field,signedGrid,{sigma}),
  expected:Array.from(display,v=>colorFor('vertical',v))});
}
console.log(JSON.stringify(cases));
"""
  cases=json.loads(subprocess.check_output(['node','--input-type=module','-e',script],cwd=ROOT))
  for case in cases:
   grid=case['grid']
   bands=[(f['properties']['color'],shape(f['geometry'])) for f in case['geo']['features']]
   for _,g in bands:self.assertTrue(g.is_valid)
   for i,color in enumerate(case['expected']):
    y,x=divmod(i,grid['nx'])
    if not x or y in (0,grid['ny']-1):continue
    point=Point(-180+x*grid['dx'],-90+y*grid['dy'])
    self.assertEqual([c for c,g in bands if g.covers(point)],[color] if color else [],str(point))

 def test_invalid_line_still_stops_instead_of_being_silently_repaired(self):
  data={'type':'FeatureCollection','features':[{'type':'Feature','properties':{'value':-52},'geometry':{'type':'LineString','coordinates':[[-86,-13],[-86,-13]]}}]}
  with self.assertRaisesRegex(ValueError,'非面源几何无效'):clean_source(data)

 def test_constant_thresholds_match_legend_and_missing_cells_stay_unfilled(self):
  for case in [*self.data['cases'],*self.data['coldCases']]:
   if case['kind'] not in ('fill','cold_fill') or case['scenario']=='isolated_threshold':continue
   with self.subTest(product=case['key'],kind=case['kind'],scenario=case['scenario'],threshold=case['threshold']):
    features=case['geo']['features'];combined=union_all([shape(f['geometry']) for f in features])
    if case['scenario']=='missing_cell':
     self.assertFalse(combined.covers(Point(-45,0)),'不能填平原场缺测格点')
    elif case['expectedColor'] is None:self.assertEqual(features,[])
    else:
     self.assertTrue(combined.covers(Point(0,0)))
     self.assertEqual({f['properties']['color'] for f in features},{case['expectedColor']})

 def test_collapsed_source_surface_is_counted(self):
  data={'type':'FeatureCollection','features':[{'type':'Feature','properties':{'value':1},'geometry':{'type':'Polygon','coordinates':[[[0,0],[1,0],[2,0],[0,0]]]}}]}
  report=clean_source(data);self.assertEqual(report['collapsed_to_empty'],1)
  self.assertTrue(shape(data['features'][0]['geometry']).is_empty)

if __name__=='__main__':unittest.main()
