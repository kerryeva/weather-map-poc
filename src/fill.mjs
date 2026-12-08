import {dynamicScale,dynamicThresholds} from './dynamic-scales.mjs';
import {contours} from 'd3-contour';
import polygonClipping from 'polygon-clipping';
import {STYLES as DEFINITIONS,colorFor as fillColor,TEMP_COLD_FILL,coldFillColor} from './catalog.mjs';
import {smoothField} from './smoothing.mjs';
import {rainDisplayGrid} from './rain.mjs';

// 用相邻双精度数表达闭区间/严格大于，避免固定 epsilon 错分临界值。
function nextAbove(value){const b=new DataView(new ArrayBuffer(8));b.setFloat64(0,value);b.setBigUint64(0,b.getBigUint64(0)+1n);return b.getFloat64(0);}

// 先生成共享阈值区域再求差。此处不各自平滑/简化相邻色带的边界。
export function fillBands(id,values,grid,{sigma=0,onSmoothing,variant}={}){
 const definition=DEFINITIONS[id];if(!definition?.breaks)throw Error('产品不是分级填色');
 const smoothStart=performance.now();
 let field;
 if(id==='rain')({field,grid}=rainDisplayGrid(values,grid));
 else field=smoothField(values,grid,sigma);
 onSmoothing?.((performance.now()-smoothStart)/1000);
 let min=Infinity,max=-Infinity;
 for(const v of field)if(Number.isFinite(v)){min=Math.min(min,v);max=Math.max(max,v);}
 if(min===Infinity)return {type:'FeatureCollection',features:[]};
 const epsilon=1e-5,baseBreaks=[...definition.breaks];
 if(id==='rh'||id==='dew')baseBreaks[baseBreaks.length-1]=nextAbove(baseBreaks.at(-1));
 if(id==='cape')baseBreaks[0]=nextAbove(baseBreaks[0]);
 // 仅当存在下界外开放色阶（如 vort）且场最小值低于首档阈值时才补充 min - epsilon，避免把首档劈成两段。
 const needsLowerFloor=min<baseBreaks[0]&&fillColor(id,min-epsilon,variant)!==null;
 const levels=needsLowerFloor?[min-epsilon,...baseBreaks]:baseBreaks;
 const scale=dynamicScale(id,variant);
 const thresholds=scale?dynamicThresholds(scale,min,max):[...new Set(levels)].filter(v=>v<=max+epsilon).sort((a,b)=>a-b);
 const nx=grid.nx+2,padded=new Float64Array(nx*grid.ny);
 for(let y=0;y<grid.ny;y++){const at=y*nx,from=y*grid.nx;padded[at]=field[from+grid.nx-1];padded.set(field.subarray(from,from+grid.nx),at+1);padded[at+nx-1]=field[from];}
 const cumulative=contours().size([nx,grid.ny]).thresholds(thresholds).smooth(true)(padded);
 const xmin=1.5,xmax=xmin+360/grid.dx,limit=85.05112878;
 const ymin=(-limit-grid.latMin)/grid.dy+.5,ymax=(limit-grid.latMin)/grid.dy+.5;
 const world=[[[xmin,ymin],[xmax,ymin],[xmax,ymax],[xmin,ymax],[xmin,ymin]]];
 const features=[];
 for(let i=0;i<cumulative.length;i++){
  const band=cumulative[i],color=fillColor(id,band.value,variant);if(!color||!band.coordinates.length)continue;
  const next=cumulative[i+1]?.coordinates;
  const region=next?.length?polygonClipping.difference(band.coordinates,next):band.coordinates;
  if(!region.length)continue;const clipped=polygonClipping.intersection(region,world);if(!clipped.length)continue;
  features.push({type:'Feature',properties:{value:band.value,color,...(scale?{scaleVersion:2}:{}),...(id==='cape'?{capeScaleVersion:3}:{})},geometry:{type:'MultiPolygon',coordinates:clipped.map(p=>p.map(r=>r.map(([x,y])=>[Math.max(-180,Math.min(180,grid.lonMin+(x-1.5)*grid.dx)),Math.max(-limit,Math.min(limit,grid.latMin+(y-.5)*grid.dy))])))}});
 }
 return {type:'FeatureCollection',features};
}

// 低温区开放下界填色：对取反场求升序等值面，精确表达 (next, edge] 区间。
export function coldFillBands(values,grid,{breaks=TEMP_COLD_FILL.breaks,colors=TEMP_COLD_FILL.colors,sigma=0,onSmoothing}={}){
 if(!Array.isArray(breaks)||!Array.isArray(colors)||!breaks.length||breaks.length!==colors.length)throw Error('低温填色分档配置无效');
 for(let i=1;i<breaks.length;i++)if(!(breaks[i]<breaks[i-1]))throw Error('低温填色阈值必须严格递减');
 if(values.length!==grid.nx*grid.ny)throw Error('低温填色格点尺寸异常');
 const smoothStart=performance.now();
 const field=sigma>0?smoothField(values,grid,sigma):values;
 if(sigma>0)onSmoothing?.((performance.now()-smoothStart)/1000);
 let minTemp=Infinity;
 for(const v of field)if(Number.isFinite(v)&&v<minTemp)minTemp=v;
 if(!Number.isFinite(minTemp)||minTemp>breaks[0])return {type:'FeatureCollection',features:[]};
 const nx=grid.nx+2,paddedNeg=new Float64Array(nx*grid.ny);
 for(let y=0;y<grid.ny;y++){
  const at=y*nx,from=y*grid.nx;
  paddedNeg[at]=-field[from+grid.nx-1];
  for(let x=0;x<grid.nx;x++)paddedNeg[at+1+x]=-field[from+x];
  paddedNeg[at+nx-1]=-field[from];
 }
 const activeThresholds=breaks.map(b=>-b).filter(t=>t<=-minTemp);
 if(!activeThresholds.length)return {type:'FeatureCollection',features:[]};
 const cumulative=contours().size([nx,grid.ny]).thresholds(activeThresholds).smooth(true)(paddedNeg);
 const xmin=1.5,xmax=xmin+360/grid.dx,limit=85.05112878;
 const ymin=(-limit-grid.latMin)/grid.dy+.5,ymax=(limit-grid.latMin)/grid.dy+.5;
 const world=[[[xmin,ymin],[xmax,ymin],[xmax,ymax],[xmin,ymax],[xmin,ymin]]];
 const features=[];
 for(let i=0;i<cumulative.length;i++){
  const band=cumulative[i],tempEdge=-band.value,color=coldFillColor(tempEdge,{breaks,colors});
  if(!color||!band.coordinates.length)continue;
  const next=cumulative[i+1]?.coordinates;
  const region=next?.length?polygonClipping.difference(band.coordinates,next):band.coordinates;
  if(!region.length)continue;
  const clipped=polygonClipping.intersection(region,world);
  if(!clipped.length)continue;
  features.push({type:'Feature',properties:{value:tempEdge,color},geometry:{type:'MultiPolygon',coordinates:clipped.map(p=>p.map(r=>r.map(([x,y])=>[Math.max(-180,Math.min(180,grid.lonMin+(x-1.5)*grid.dx)),Math.max(-limit,Math.min(limit,grid.latMin+(y-.5)*grid.dy))])))}});
 }
 return {type:'FeatureCollection',features};
}
