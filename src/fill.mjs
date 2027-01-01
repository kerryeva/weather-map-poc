import {dynamicScale,dynamicThresholds,FIRST_POSITIVE} from './dynamic-scales.mjs';
import {contours} from 'd3-contour';
import polygonClipping from 'polygon-clipping';
import {STYLES as DEFINITIONS,colorFor as fillColor,TEMP_COLD_FILL,coldFillColor} from './catalog.mjs';
import {smoothField} from './smoothing.mjs';
import {rainDisplayGrid} from './rain.mjs';

// 用相邻双精度数表达闭区间/严格大于，避免固定 epsilon 错分临界值。
function nextAbove(value){const b=new DataView(new ArrayBuffer(8));b.setFloat64(0,value);b.setBigUint64(0,b.getBigUint64(0)+1n);return b.getFloat64(0);}

// 先由 D3 在格边中点闭环并确定孔洞归属，再按原场线性内插。
// 接近平行时，方向余弦的差异只有夹角的平方量级。给端点留出
// 16 * sqrt(Number.EPSILON) 格，避免共点和选边歧义（0.25° 格距约 6.6 mm）。
const EDGE_MARGIN = 2**-22;

function contourLevels(field,nx,ny,thresholds){
 const layers=contours().size([nx,ny]).thresholds(thresholds).smooth(false)(field);
 for(const layer of layers){
  const level=layer.value===FIRST_POSITIVE ? 0 : layer.value;
  for(const polygon of layer.coordinates)for(const ring of polygon)for(const point of ring){
   const [x,y]=point;
   if(x===0||x===nx||y===0||y===ny)continue;
   // D3 格点中心为半整数，交点只有沿格边的那个坐标是整数。
   const horizontal=Number.isInteger(x);
   const index=Math.floor(y)*nx+Math.floor(x);
   const a=field[index-(horizontal ? 1 : nx)],b=field[index];
   // 缺测视为负无穷，取趋近有效端的极限，仍要防止交点压到有效格点上。
   let fraction;
   if(Number.isNaN(a))fraction=1;
   else if(Number.isNaN(b))fraction=0;
   else fraction=(level-a)/(b-a);
   const axis=horizontal ? 0 : 1;
   point[axis]=point[axis]+Math.max(EDGE_MARGIN,Math.min(1-EDGE_MARGIN,fraction))-.5;
  }
 }
 return layers;
}

function clipBand(band,next,world){
 const outer=band.coordinates,inner=next?.coordinates;
 let stage='色带差集';
 try{
  const region=inner?.length?polygonClipping.difference(outer,inner):outer;
  if(!region.length)return [];
  stage='世界范围裁剪';
  return polygonClipping.intersection(region,world);
 }catch(error){
  // 只在失败时统计几何规模，保留原始异常与调用栈。低温填色使用取反后的阈值。
  const describe=polygons=>{
   let rings=0,points=0;
   for(const polygon of polygons)for(const ring of polygon){rings++;points+=ring.length;}
   return polygons.length+'/'+rings+'/'+points;
  };
  error.bandDetail=stage+' 阈值=['+band.value+', '+(next?.value??'+∞')+') 面/环/点='+describe(outer)+' 减 '+describe(inner??[]);
  throw error;
 }
}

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
 const cumulative=contourLevels(padded,nx,grid.ny,thresholds);
 const xmin=1.5,xmax=xmin+360/grid.dx,limit=85.05112878;
 const ymin=(-limit-grid.latMin)/grid.dy+.5,ymax=(limit-grid.latMin)/grid.dy+.5;
 const world=[[[xmin,ymin],[xmax,ymin],[xmax,ymax],[xmin,ymax],[xmin,ymin]]];
 const features=[];
 for(let i=0;i<cumulative.length;i++){
  const band=cumulative[i],color=fillColor(id,band.value,variant);if(!color||!band.coordinates.length)continue;
  const clipped=clipBand(band,cumulative[i+1],world);
  if(!clipped.length)continue;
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
 const cumulative=contourLevels(paddedNeg,nx,grid.ny,activeThresholds);
 const xmin=1.5,xmax=xmin+360/grid.dx,limit=85.05112878;
 const ymin=(-limit-grid.latMin)/grid.dy+.5,ymax=(limit-grid.latMin)/grid.dy+.5;
 const world=[[[xmin,ymin],[xmax,ymin],[xmax,ymax],[xmin,ymax],[xmin,ymin]]];
 const features=[];
 for(let i=0;i<cumulative.length;i++){
  const band=cumulative[i],tempEdge=-band.value,color=coldFillColor(tempEdge,{breaks,colors});
  if(!color||!band.coordinates.length)continue;
  const clipped=clipBand(band,cumulative[i+1],world);
  if(!clipped.length)continue;
  features.push({type:'Feature',properties:{value:tempEdge,color},geometry:{type:'MultiPolygon',coordinates:clipped.map(p=>p.map(r=>r.map(([x,y])=>[Math.max(-180,Math.min(180,grid.lonMin+(x-1.5)*grid.dx)),Math.max(-limit,Math.min(limit,grid.latMin+(y-.5)*grid.dy))])))}});
 }
 return {type:'FeatureCollection',features};
}
