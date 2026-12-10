import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,readFileSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {gunzipSync} from 'node:zlib';
import {VectorTile} from '@mapbox/vector-tile';
import {PbfReader} from 'pbf';
import {catalog,fieldsFor,colorFor,coldFillColor,TEMP_COLD_FILL,GRID} from '../src/catalog.mjs';
import {dynamics,dewpointSpread,omega,derive} from '../src/fields.mjs';
import {fillBands,coldFillBands} from '../src/fill.mjs';
import {lineContours} from '../src/lines.mjs';
import {buildTiles} from '../src/tiles.mjs';

test('临界值插值舍入成同一点时删除零长线，保留非零短线',()=>{
  const grid={nx:9,ny:9,lonMin:-87,latMin:-14,dx:.25,dy:.25};
  for(const delta of [1e-14,1e-12]){
    const values=new Float64Array(81).fill(-56);values[40]=-52+delta;values[60]=-48;
    const result=lineContours(values,grid,4);
    for(const feature of result.features){
      const points=feature.geometry.coordinates;assert.ok(points.length>=2);
      for(let i=1;i<points.length;i++)assert.notDeepEqual(points[i],points[i-1]);
    }
    if(delta===1e-12)assert.ok(result.features.some(f=>f.properties.value===-52),'不能按长度阈值删掉真实短线');
  }
});

test('IFS 52组合和49变量，仅提供相对涡度，300/250hPa仅含温度和流场',()=>{
  const products=catalog();assert.equal(products.length,52);
  assert.equal(new Set(products.map(x=>x.key)).size,52);
  assert.equal(products.filter(x=>x.variant==='absolute').length,0);
  assert.equal(fieldsFor('full').length,49);
  for(const level of [1000,925,850,700,500,200])assert.equal(products.filter(x=>x.level===level).length,7);
  for(const level of [300,250])assert.deepEqual(products.filter(x=>x.level===level).map(x=>x.id),['wind','temp']);
  assert.deepEqual(catalog('500hpa').map(x=>x.key),['IFS-500-height-default']);
  assert.throws(()=>catalog('unknown'));
});
test('严格CAPE门槛与闭合RH、温露差边界',()=>{
  assert.equal(colorFor('cape',500),null);assert.ok(colorFor('cape',500.00001));
  assert.ok(colorFor('rh',100));assert.equal(colorFor('rh',100.00001),null);
  assert.ok(colorFor('dew',4));assert.equal(colorFor('dew',4.00001),null);
});
test('全零CAPE为合法空白，阈值500不生成区域',()=>{
  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  for(const v of [0,500])assert.equal(fillBands('cape',new Float32Array(40).fill(v),grid).features.length,0);
});
test('球面风导数符合固体旋转解析解',()=>{
  const grid={nx:36,ny:19,dx:10,dy:10,latMin:-90};
  const u=Float32Array.from({length:grid.nx*grid.ny},(_,i)=>20*Math.cos((-90+Math.floor(i/grid.nx)*10)*Math.PI/180));
  const v=new Float32Array(u.length),result=dynamics(u,v,grid),at=12*grid.nx;
  const expected=40*Math.sin(Math.PI/6)/6371000*1e5;
  assert.ok(Math.abs(result.relative[at]-expected)<.01);
  assert.equal(result.divergence[at],0);assert.ok(Number.isNaN(result.relative[0]));
  assert.ok(Math.abs(result.absolute[at]-result.relative[at]-2*7.292115e-5*.5*1e5)<1e-5);
});
test('湿度、垂直速度的物理边界',()=>{
  assert.equal(dewpointSpread(20,100),0);assert.equal(dewpointSpread(20,110),0);
  assert.ok(Number.isNaN(dewpointSpread(20,0)));assert.ok(Math.abs(dewpointSpread(20,50)-10.738)<.02);
  assert.ok(omega(1,-10,500)<0);assert.ok(Number.isNaN(omega(1,-273.15,500)));
});
test('风场压缩网格北至南，分量顺序u后v',()=>{
  const u=Float32Array.from({length:GRID.nx*GRID.ny},(_,i)=>Math.floor(i/GRID.nx)),v=new Float32Array(u.length).fill(5);
  const packed=derive({id:'wind'},[u,v]);assert.equal(packed.length,720*361*2);
  assert.equal(packed[0],720);assert.equal(packed[720*360],0);assert.equal(packed[720*361],5);
});
test('全部9个风场共用缺测拦截，不能把缺测伪造成零风',()=>{
  const u=new Float32Array(GRID.nx*GRID.ny).fill(3),v=new Float32Array(u.length).fill(4);
  const products=catalog().filter(p=>p.kind==='wind');assert.equal(products.length,9);
  for(const product of products){
    const packed=derive(product,[u,v]);assert.equal(packed[0],3);assert.equal(packed[720*361],4);
    u[0]=NaN;assert.throws(()=>derive(product,[u,v]),/风场存在缺测/);u[0]=3;
  }
});

test('动力填色的分档、零值和两个严格越界的端点',async()=>{
  const {dynamicScale}=await import('../src/dynamic-scales.mjs');
  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  for(const [id,variant,max,step] of [['div','default',15,3],['vertical','default',24,3],['vort','relative',18,2]]){
    const scale=dynamicScale(id,variant);
    assert.deepEqual(scale.breaks,Array.from({length:2*max/step+1},(_,i)=>i*step-max));
    assert.equal(new Set(scale.colors).size,scale.breaks.length+1);
    for(const [value,expected] of [[-max-1,scale.colors[0]],[-max,scale.colors[1]],[-0.1,scale.colors[max/step]],
      [0,null],[0.1,scale.colors[max/step+1]],[max,scale.colors.at(-2)],[max+1,scale.colors.at(-1)]]){
      const geo=fillBands(id,new Float32Array(40).fill(value),grid,{variant});
      assert.deepEqual(geo.features.map(f=>[f.properties.color,f.properties.scaleVersion]),expected?[[expected,2]]:[]);
    }
  }
  assert.equal(dynamicScale('vort','absolute'),null);
  const temp=new Float32Array([0]),w=new Float32Array([1]);
  assert.equal(derive({id:'vertical',level:500},[w,temp])[0],Math.fround(10*omega(1,0,500)));
});


test('CAPE 五档色标：500 以下不生成，2500 及以上共用端色',()=>{
  assert.equal(colorFor('cape',500),null);
  assert.ok(colorFor('cape',501));
  assert.notEqual(colorFor('cape',999),colorFor('cape',1000));
  assert.notEqual(colorFor('cape',1999),colorFor('cape',2000));
  assert.equal(colorFor('cape',2500),colorFor('cape',4000));
  assert.equal(colorFor('cape',2500),colorFor('cape',10000));
  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  const geo=fillBands('cape',new Float32Array(40).fill(3000),grid);
  assert.ok(geo.features.length);
  assert.ok(geo.features.every(f=>f.properties.capeScaleVersion===3));
});

test('等值线坐标落在真实格点上，不偏半格',()=>{
  // 场值就是纬度本身，所以每条 10° 间隔的等值线应当精确落在 -80…80。
  const grid={nx:1440,ny:721,lonMin:-180,latMin:-90,dx:.25,dy:.25};
  const values=new Float64Array(grid.nx*grid.ny);
  for(let y=0;y<grid.ny;y++)for(let x=0;x<grid.nx;x++)values[y*grid.nx+x]=grid.latMin+y*grid.dy;
  const result=lineContours(values,grid,10);
  const lats=result.features.flatMap(f=>f.geometry.coordinates.map(p=>p[1]));
  assert.ok(lats.length>0);
  for(const lat of lats)assert.ok(Math.abs(lat/10-Math.round(lat/10))<1e-9,'纬度偏了半格：'+lat);
});

test('温露差最小场值落在首档内部时不生成虚假阈值',()=>{
  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  const values=new Float32Array(40).fill(0.5);
  const geo=fillBands('dew',values,grid);
  assert.equal(geo.features.length,1);
  assert.equal(geo.features[0].properties.value,0);
  assert.equal(geo.features[0].properties.color,'#307fb2');
});

test('高空温度低温填色边界与四档渐变区域互斥且缺测不填',()=>{
  assert.equal(coldFillColor(-67.999),null);
  assert.equal(coldFillColor(NaN),null);
  assert.equal(coldFillColor(-68),TEMP_COLD_FILL.colors[0]);
  assert.equal(coldFillColor(-71.999),TEMP_COLD_FILL.colors[0]);
  assert.equal(coldFillColor(-72),TEMP_COLD_FILL.colors[1]);
  assert.equal(coldFillColor(-75.999),TEMP_COLD_FILL.colors[1]);
  assert.equal(coldFillColor(-76),TEMP_COLD_FILL.colors[2]);
  assert.equal(coldFillColor(-79.999),TEMP_COLD_FILL.colors[2]);
  assert.equal(coldFillColor(-80),TEMP_COLD_FILL.colors[3]);
  assert.equal(coldFillColor(-90),TEMP_COLD_FILL.colors[3]);

  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  assert.equal(coldFillBands(new Float32Array(40).fill(-67),grid).features.length,0);
  for(const [temp,expectedColor] of [[-68,TEMP_COLD_FILL.colors[0]],[-72,TEMP_COLD_FILL.colors[1]],[-76,TEMP_COLD_FILL.colors[2]],[-80,TEMP_COLD_FILL.colors[3]],[-85,TEMP_COLD_FILL.colors[3]]]){
    const geo=coldFillBands(new Float32Array(40).fill(temp),grid);
    assert.equal(geo.features.length,1);
    assert.equal(geo.features[0].properties.color,expectedColor);
  }

  // 渐变场包含全部四档及高于 -68℃ 透明区，并夹带缺测
  const gradGrid={nx:12,ny:6,lonMin:-180,latMin:-90,dx:30,dy:30};
  const grad=new Float32Array(gradGrid.nx*gradGrid.ny);
  const rowTemps=[-60,-69,-73,-77,-82,-85];
  for(let y=0;y<gradGrid.ny;y++)for(let x=0;x<gradGrid.nx;x++)grad[y*gradGrid.nx+x]=rowTemps[y];
  grad[5*gradGrid.nx+6]=NaN;
  const geo=coldFillBands(grad,gradGrid);
  assert.deepEqual(geo.features.map(f=>f.properties.color),TEMP_COLD_FILL.colors);
});

test('buildTiles 支持主等值线为空时保留 weather_fill 双图层编码与解码',async()=>{
  const grid={nx:8,ny:5,lonMin:-180,latMin:-90,dx:45,dy:45};
  const values=new Float32Array(40).fill(-75);
  const lines=lineContours(values,grid,4);
  assert.equal(lines.features.length,0);
  const fill=coldFillBands(values,grid);
  assert.equal(fill.features.length,1);
  const folder=mkdtempSync(join(tmpdir(),'cold-tile-'));
  try{
    const res=await buildTiles(lines,folder,{maxzoom:1,extraLayers:{weather_fill:fill}});
    assert.ok(res.tiles>=5);
    assert.deepEqual(res.layers,['weather_fill']);
    const vt=new VectorTile(new PbfReader(gunzipSync(readFileSync(join(folder,'tiles/0/0/0.mvt')))));
    assert.equal(vt.layers.weather,undefined);
    assert.ok(vt.layers.weather_fill?.length>0);
    assert.equal(vt.layers.weather_fill.feature(0).properties.color,TEMP_COLD_FILL.colors[1]);
  }finally{
    rmSync(folder,{recursive:true,force:true});
  }
});
