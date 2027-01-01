import {readFile,writeFile,mkdir,rm} from 'node:fs/promises';
import {createHash} from 'node:crypto';
import {gzipSync,gunzipSync} from 'node:zlib';
import {spawnSync} from 'node:child_process';
import {endianness} from 'node:os';
import {catalog,GRID,STYLES} from '../src/catalog.mjs';
import {derive} from '../src/fields.mjs';
import {RAIN_TRACE_SIGMA} from '../src/rain.mjs';
import {smoothField} from '../src/smoothing.mjs';
import {lineContours} from '../src/lines.mjs';
import {fillBands,coldFillBands} from '../src/fill.mjs';
import {buildTiles} from '../src/tiles.mjs';

const config=JSON.parse(await readFile(process.argv[2],'utf8'));
const {fieldsDir,scratchDir,outputDir,profile,lead,maxzoom,python}=config;
if(endianness()!=='LE'||!Number.isInteger(lead)||lead<0||lead>120||lead%3||!Number.isInteger(maxzoom)||maxzoom<0||maxzoom>5)throw Error('运行参数无效');
await mkdir(scratchDir,{recursive:true});await mkdir(outputDir,{recursive:true});
const loaded=new Map(),derived=new Map(),rows=[];
async function load(name){
  if(!loaded.has(name)){
    const bytes=await readFile(`${fieldsDir}/${name}.f32`);
    if(bytes.length!==GRID.nx*GRID.ny*4)throw Error('原生网格尺寸变化：'+name);
    loaded.set(name,new Float32Array(bytes.buffer,bytes.byteOffset,bytes.length/4));
  }
  return loaded.get(name);
}
function runPython(script,args){
  const result=spawnSync(python,[new URL(script,import.meta.url).pathname,...args],{encoding:'utf8',maxBuffer:1048576});
  if(result.status!==0)throw Error(`${script} 失败：${result.stderr}`);
  return JSON.parse(result.stdout);
}
const products=catalog(profile,config.model??'IFS');
const selected=config.productKey?products.filter(p=>p.key===config.productKey):products;
if(!selected.length)throw Error('产品选择无效');
async function renderProduct(product,context){
  // 起报时刻不存在“前一累计时段”，单独记录，不能伪造零降水。
  if(lead===0&&product.id==='rain'){
    rows.push({key:product.key,status:'not_applicable',reason:'initial_time_has_no_preceding_accumulation'});return;
  }
  const start=performance.now(),cpu=process.cpuUsage(),folder=`${scratchDir}/${product.key}`;
  await mkdir(folder,{recursive:true});
  const data=derive(product,await Promise.all(product.inputs.map(load)),derived);
  const timings={field_read_and_derivation_seconds:(performance.now()-start)/1000};
  let metrics,file;
  if(product.kind==='wind'){
    context.stage='风场压缩';
    const packStart=performance.now();
    file=`${outputDir}/${product.key}.wind.f32.gz`;
    const raw=Buffer.from(data.buffer,data.byteOffset,data.byteLength),packed=gzipSync(raw,{level:9});
    if(!gunzipSync(packed).equals(raw))throw Error('风场压缩校验失败');
    await writeFile(file,packed);
    timings.wind_pack_and_verify_seconds=(performance.now()-packStart)/1000;
    metrics={bytes:packed.length,sha256:createHash('sha256').update(packed).digest('hex'),wind_grid:{nx:720,ny:361,order:'north_to_south',components:['u','v']}};
  }else{
    let finite=0,min=Infinity,max=-Infinity;
    for(const v of data){if(v===Infinity||v===-Infinity)throw Error('产品含无穷值');if(Number.isFinite(v)){finite++;min=Math.min(min,v);max=Math.max(max,v);}}
    context.range={min,max,finite};
    if(!finite)throw Error('产品全场缺测：'+product.key);
    // 降水的 sigma 只描述最低色阶；高色阶格点保留原值。
    const sigma=product.kind==='line'?2:product.id==='rain'?RAIN_TRACE_SIGMA:product.id==='cape'?.5:2;
    context.stage='几何生成';
    const geometryStart=performance.now();let geo,extraFillGeo,smoothingSeconds=0;
    if(product.kind==='line'){
      const smoothStart=performance.now(),smooth=smoothField(data,GRID,sigma);
      smoothingSeconds=(performance.now()-smoothStart)/1000;
      geo=lineContours(smooth,GRID,STYLES[product.id].interval);
      if(STYLES[product.id].coldFill){
        context.stage='低温填色（阈值按取反场）';
        extraFillGeo=coldFillBands(smooth,GRID,{sigma:0,...STYLES[product.id].coldFill});
      }
    }else geo=fillBands(product.id,data,GRID,{sigma,variant:product.variant,onSmoothing:value=>{smoothingSeconds=value;}});
    timings.smoothing_seconds=smoothingSeconds;
    timings.contour_geometry_seconds=(performance.now()-geometryStart)/1000-smoothingSeconds;
    context.stage='源几何校验';
    const sourceStart=performance.now();
    await writeFile(folder+'/product.geojson',JSON.stringify(geo));
    const sourceCheck=runPython('./clean_source.py',[folder+'/product.geojson']);
    if(geo.contour_cleanup)sourceCheck.generated_line_cleanup=geo.contour_cleanup;
    const checked=JSON.parse(await readFile(folder+'/product.geojson','utf8'));
    let extraLayers;
    if(extraFillGeo?.features.length){
      await writeFile(folder+'/product-fill.geojson',JSON.stringify(extraFillGeo));
      sourceCheck.cold_fill=runPython('./clean_source.py',[folder+'/product-fill.geojson']);
      const checkedFill=JSON.parse(await readFile(folder+'/product-fill.geojson','utf8'));
      const nonEmpty=checkedFill.features.filter(f=>f.geometry?.coordinates?.length);
      if(nonEmpty.length){
        checkedFill.features=nonEmpty;
        extraLayers={weather_fill:checkedFill};
      }else await rm(folder+'/product-fill.geojson');
    }
    timings.source_geometry_validation_seconds=(performance.now()-sourceStart)/1000;
    context.stage='瓦片生成和校验';
    const tileStart=performance.now();
    const tiles=await buildTiles(checked,folder,{maxzoom,python,extraLayers});
    timings.tile_generation_and_validation_seconds=(performance.now()-tileStart)/1000;
    file=`${outputDir}/${product.key}.pmtiles`;
    context.stage='PMTiles 打包和校验';
    const packStart=performance.now();
    metrics={...runPython('./pack_one.py',[folder,file,String(maxzoom),config.model??'IFS',tiles.layers.join(',')]),finite,min,max,sigma,source_check:sourceCheck,tiles};
    timings.pmtiles_pack_and_verify_seconds=(performance.now()-packStart)/1000;
  }
  context.stage='清单写入和清理';
  const used=process.cpuUsage(cpu);
  const row={key:product.key,kind:product.kind,file,status:'verified',...metrics,timings,elapsed_seconds:(performance.now()-start)/1000,cpu_seconds:(used.user+used.system)/1e6};
  // Node 的 maxRSS 在各平台均以 KiB 返回。
  row.node_peak_rss_bytes=process.resourceUsage().maxRSS*1024;
  rows.push(row);await writeFile(outputDir+'/products.json',JSON.stringify(rows,null,2)+'\n');
  await rm(folder,{recursive:true});
  console.log(JSON.stringify({product:product.key,bytes:row.bytes,seconds:Math.round(row.elapsed_seconds)}));
}

for(const product of selected){
  const context={stage:'读取和派生气象场'};
  try{
    await renderProduct(product,context);
  }catch(error){
    // 批处理只保留日志尾部。限制为产品上下文、真实错误和关键栈帧，不输出配置或环境。
    const details=[
      `[render] ${config.cycle??'未知起报'} F${String(lead).padStart(3,'0')} ${product.key} ${context.stage}`,
      `输入=${product.inputs.join(',')} ${context.range?JSON.stringify(context.range):''}`,
    ];
    if(error.bandDetail)details.push(error.bandDetail);
    const message=error.message.trim().split(/\r?\n/);
    details.push(message[0],...message.slice(1).slice(-1));
    const frames=error.stack.split('\n').filter(line=>line.startsWith('    at '));
    details.push(...frames.slice(0,6));
    console.error(details.map(line=>line.slice(0,240)).join('\n'));
    process.exitCode=1;
    break;
  }
}
if(!process.exitCode)await writeFile(outputDir+'/products.json',JSON.stringify(rows,null,2)+'\n');
