import assert from 'node:assert/strict';
import test from 'node:test';
import {checkSchedule} from './worker.mjs';

import {readFileSync} from 'node:fs';
const sample=JSON.parse(readFileSync(new URL('../../benchmarks/dual-20261114T00Z.json',import.meta.url)));
function meta(domain,entry){
  const row=typeof entry==='string'?{reference_time:entry}:entry;
  const step=domain==='ncep_gfs013'?1:3;
  return {variables:sample[domain].variables,valid_times:Array.from({length:96/step+1},(_,i)=>
    new Date(Date.parse(row.reference_time)+i*step*3600000).toISOString()),...row};
}
const tick = Date.parse('2026-11-15T11:42:00Z');
const run = {id: 123, head_branch: 'main', event: 'workflow_dispatch', created_at: '2026-11-15T05:40:00Z', conclusion: 'success', status: 'completed'};

// 源站按 6 小时一个起报；tick 所在时段是 06Z。
const newest = '/data_spatial/ecmwf_ifs025/2026/11/15/0600Z/meta.json';

function stub({runs = [], cycles = {}, sourceError = null, dispatch = 204} = {}) {
  const calls = [];
  const request = async (url, opts = {}) => {
    calls.push({url, opts});
    if (url.startsWith('https://openmeteo.s3.amazonaws.com')) {
      if (sourceError) throw new Error(sourceError);
      const path = new URL(url).pathname;
      if (!Object.hasOwn(cycles, path)) return new Response(null, {status: 404});
      const entry = cycles[path];
      return Response.json(meta(path.split('/')[2],entry));
    }
    if (opts.method === 'POST') return new Response(null, {status: dispatch});
    if(url.includes('/jobs?')) return Response.json({jobs:[]});
    return Response.json({workflow_runs: runs});
  };
  const dispatched = () => calls.filter(call => call.opts.method === 'POST');
  return {request, calls, dispatched};
}

test('源站出现新起报且没有任务在跑时补触发', async () => {
  const {request, dispatched} = stub({runs: [run], cycles: {[newest]: '2026-11-15T06:00:00Z'}});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.equal(result.cycle, '2026111506');
  assert.deepEqual(JSON.parse(dispatched()[0].opts.body), {ref: 'main', inputs: {scope: 'auto'}});
});

test('源站还没出这一轮资料时不敲门，避免空转运行', async () => {
  const {request, dispatched} = stub({runs: [{...run, created_at: '2026-11-15T11:00:00Z'}]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'waiting_for_cycle');
  assert.equal(dispatched().length, 0);
});

test('还有排队或运行中的任务时既不探测也不派发', async () => {
  const {request, calls} = stub({runs: [
    {...run, id: 900, event: 'schedule', created_at: '2026-11-15T04:10:00Z', conclusion: null, status: 'in_progress'},
    {...run, id: 901, created_at: '2026-11-15T05:40:00Z', conclusion: null, status: 'queued'}
  ]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'already_running');
  assert.equal(result.run, 900);
  assert.equal(calls.length, 1, '有任务在跑时不应再访问源站');
});

test('三十分钟内已经敲过门就不重复派发', async () => {
  const {request, dispatched} = stub({runs: [
    {...run, created_at: '2026-11-15T11:35:00Z', conclusion: 'success'}
  ], cycles: {[newest]: '2026-11-15T06:00:00Z'}});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'already_triggered');
  assert.equal(dispatched().length, 0);
});

test('源站探测失败时退回按间隔敲门，不把生产卡死', async () => {
  const {request, dispatched} = stub({runs: [run], sourceError: 'network down'});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.match(result.probe, /network or history lookup error/);
  assert.equal(dispatched().length, 1);
});

test('连续九十分钟探测不到新起报也兜底敲门一次，防止源站路径变化导致停摆', async () => {
  const {request, dispatched} = stub({runs: [
    {...run, id: 700, created_at: '2026-11-15T06:30:00Z', conclusion: 'success'}
  ]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.equal(result.cycle, null);
  assert.equal(dispatched().length, 1);
});

test('已失败的同类运行不挡住新一轮补触发', async () => {
  const {request, dispatched} = stub({runs: [
    {...run, id: 500, created_at: '2026-11-15T11:20:00Z', conclusion: 'cancelled'}
  ], cycles: {[newest]: '2026-11-15T06:00:00Z'}});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.equal(dispatched().length, 1);
});

test('目录读取异常不盲目补发，触发失败不报成功', async () => {
  await assert.rejects(checkSchedule(tick, '', () => assert.fail()), /TOKEN/);
  await assert.rejects(checkSchedule(tick, 'test', async () => new Response(null, {status: 403})), /403/);
  await assert.rejects(checkSchedule(tick, 'test', async () => Response.json({message: 'unexpected'})), /目录无效/);
  await assert.rejects(checkSchedule(tick, 'test', stub({runs: [run], cycles: {[newest]: '2026-11-15T06:00:00Z'}, dispatch: 422}).request), /422/);
});

test('触发晚几秒仍从整分钟核对，重定向选项照旧', async () => {
  const {request} = stub({runs: [run], cycles: {[newest]: '2026-11-15T06:00:00Z'}});
  const result = await checkSchedule(tick + 27000, 'test', request);
  assert.equal(result.status, 'dispatched');
});

test('上次运行真失败时，即使源站没有新起报也在三十分钟后重派', async () => {
  const failed = {...run, id: 700, created_at: '2026-11-15T11:05:00Z', conclusion: 'failure'};
  const {request, dispatched} = stub({runs: [failed]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.equal(result.reason, 'retry_after_failure');
  assert.equal(result.run, 700);
  assert.equal(dispatched().length, 1);
});

test('刚失败不满三十分钟时按重试等待，不立刻派发', async () => {
  const failed = {...run, id: 701, created_at: '2026-11-15T11:30:00Z', conclusion: 'failure'};
  const {request, dispatched} = stub({runs: [failed]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'retry_pending');
  assert.equal(dispatched().length, 0);
});

test('三个多小时前的失败不再算当前失败，只按九十分钟兜底节奏敲门', async () => {
  const failed = {...run, id: 702, created_at: '2026-11-15T04:20:00Z', conclusion: 'failure'};
  const {request, dispatched} = stub({runs: [failed]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.equal(result.reason, undefined, '旧失败不该再走失败重试分支');
  assert.equal(dispatched().length, 1);
});

test('被并发顶掉的取消不算失败，不触发重试', async () => {
  const parked = {...run, id: 703, created_at: '2026-11-15T11:20:00Z', conclusion: 'cancelled'};
  const {request, dispatched} = stub({runs: [parked]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'waiting_for_cycle');
  assert.equal(dispatched().length, 0);
});

test('S3 保留上一轮旧起报 meta.json 时不误判为新起报，域根 in-progress.json 可正确识别', async () => {
  const prevCycle = '/data_spatial/ecmwf_ifs025/2026/11/15/0000Z/meta.json';
  const recentOk = {...run, id: 800, created_at: '2026-11-15T11:00:00Z', conclusion: 'success'};
  const idle = stub({
    runs: [recentOk],
    cycles: {[prevCycle]: {reference_time: '2026-11-15T00:00:00Z', last_modified_time: '2026-11-15T07:50:00Z'}}
  });
  const idleResult = await checkSchedule(tick, 'test', idle.request);
  assert.equal(idleResult.status, 'waiting_for_cycle');
  assert.equal(idle.dispatched().length, 0);

  // 域根 in-progress.json 出现最新 06Z 时立即派发
  const inProgressPath = '/data_spatial/ecmwf_ifs025/in-progress.json';
  const active = stub({
    runs: [recentOk],
    cycles: {
      [prevCycle]: {reference_time: '2026-11-15T00:00:00Z', last_modified_time: '2026-11-15T07:50:00Z'},
      [inProgressPath]: {reference_time: '2026-11-15T06:00:00Z', last_modified_time: '2026-11-15T11:30:00Z'}
    }
  });
  const activeResult = await checkSchedule(tick, 'test', active.request);
  assert.equal(activeResult.status, 'dispatched');
  assert.equal(activeResult.cycle, '2026111506');
  assert.equal(active.dispatched().length, 1);
});

test('耗时超过三小时的失败任务按实际结束时间 updated_at 进入失败重试', async () => {
  const longFailed = {
    ...run,
    id: 801,
    created_at: '2026-11-15T04:00:00Z',
    updated_at: '2026-11-15T11:05:00Z',
    conclusion: 'timed_out'
  };
  const {request, dispatched} = stub({runs: [longFailed]});
  const result = await checkSchedule(tick, 'test', request);
  assert.equal(result.status, 'dispatched');
  assert.equal(result.reason, 'retry_after_failure');
  assert.equal(result.run, 801);
  assert.equal(dispatched().length, 1);
});

import {completionCache} from './completion.mjs';
import {windowFor,unverified,models} from './verified.mjs';

const verificationRun = {...run,created_at:'2026-11-15T11:05:00Z'};
const proof = (model,cycle='2026111506',result='success') => ({
  name:'produce ('+model+') / Verify '+model+' '+cycle,conclusion:'success',
  steps:[{name:'All 33 leads verified',conclusion:result}]
});
function githubStub(jobs,{race=false}={}) {
  const calls=[];
  let histories=0;
  const request=async (url,opts)=>{
    calls.push([opts.method||'GET',url]);
    if (url.includes('/jobs?')) return Response.json({jobs});
    if (url.includes('/runs?')) {
      if (++histories>1 && race) return Response.json({workflow_runs:[run,{...run,id:999,status:'queued'}]});
      return Response.json({workflow_runs:[verificationRun]});
    }
    if (opts.method==='POST')return new Response(null,{status:204});
    assert.equal(opts.headers,undefined);
    return Response.json(meta(new URL(url).pathname.split('/')[2],'2026-11-15T06:00:00Z'));
  };
  return {request,calls};
}

test('IFS 和 GFS 仅凭各自完整回读记录暂停，换批自动恢复',async()=>{
  const cache=completionCache('test',null);
  const a=githubStub([proof('IFS'),proof('GFS','2026111506','skipped')]);
  assert.equal((await checkSchedule(tick,'token',a.request,cache)).status,'dispatched');
  assert.ok(!a.calls.some(([,u])=>u.includes('ecmwf_ifs025')));
  assert.ok(a.calls.some(([,u])=>u.includes('ncep_gfs025')));
  const b=githubStub([proof('GFS')]);
  assert.equal((await checkSchedule(tick,'token',b.request,cache)).status,'current');
  for(let t=tick+300000;t<Date.parse('2026-11-15T15:30Z');t+=300000) {
    const r=await checkSchedule(t,'token',()=>assert.fail('等待期不应外查'),cache);
    assert.equal(r.status,'current');
  }
  const c=githubStub([proof('IFS'),proof('GFS')]);
  await checkSchedule(Date.parse('2026-11-15T15:30Z'),'token',c.request,cache);
  assert.ok(c.calls.some(([,u])=>u.includes('/1200Z/meta.json')));
});
test('预报在探测期间遇到 GitHub 定时任务，放弃二次派发',async()=>{
  const f=githubStub([],{race:true});
  assert.equal((await checkSchedule(tick,'token',f.request)).status,'already_running');
  assert.ok(!f.calls.some(([method])=>method==='POST'));
});
test('前一批、其他分支、未完成与空检查不能签发提前退出标记',async()=>{
  const ignore=async runs=>unverified(tick,models,runs,async()=>({jobs:[proof('IFS'),proof('GFS')]}));
  assert.deepEqual(await ignore([{...run,status:'queued'}]),models);
  assert.deepEqual(await ignore([{...run,head_branch:'dev'}]),models);
  assert.deepEqual(await unverified(tick,models,[verificationRun],async()=>({jobs:[proof('GFS','2026111500'),proof('IFS','2026111506','skipped')]})),models);
  assert.deepEqual(await unverified(tick,models,[verificationRun],async()=>({jobs:[]})),models);
  assert.equal(windowFor('IFS',Date.parse('2027-01-01T01:59Z')).cycle,'2026123118');
  assert.equal(windowFor('GFS',Date.parse('2027-01-01T03:30Z')).cycle,'2027010100');
});
test('新实例能读同一缓存，过期或缓存故障会恢复检查',async()=>{
  const data=new Map(), storage={get:async k=>JSON.parse(data.get(k)||'null'),put:async(k,v,opts)=>{
    assert.ok(opts.expirationTtl>=60);
    data.set(k,v);
  }};
  const {key,until}=windowFor('IFS',tick);
  await completionCache('test',storage).save(key,tick,until);
  await completionCache('test',storage).save('no-proof-1',tick,until);
  assert.equal(data.size,1);
  const after=completionCache('test',storage);
  assert.equal(await after.has(key,tick+1000),true);
  assert.equal(await after.has(key,until),false);
  const broken=completionCache('test',{get(){throw Error('gone')},put(){throw Error('gone')}});
  assert.equal(await broken.has(key,tick),false);
  await broken.save(key,tick,until);
  assert.equal(await broken.has(key,tick+1000),true);
});

test('GitHub 定时检查刚结束后源站更新，下一次五分钟唤醒即可派发',async()=>{
  const f=stub({runs:[{...run,event:'schedule',created_at:'2026-11-15T11:37:00Z'}],
    cycles:{[newest]:{reference_time:'2026-11-15T06:00:00Z',last_modified_time:'2026-11-15T11:41:00Z'}}});
  assert.equal((await checkSchedule(tick,'token',f.request)).status,'dispatched');
});
test('空检查只缓存历史查询结果，不能阻止重试和新一轮回读',async()=>{
  const c=completionCache('fake', null), r={...verificationRun,run_attempt:1};
  let checks=0;
  const read=async()=>{checks++;return {jobs:[proof('GFS','2026111506',checks===1?'skipped':'success')]}};
  assert.deepEqual(await unverified(tick,models,[r],read,c),models);
  assert.deepEqual(await unverified(tick+300000,models,[r],read,c),models);
  assert.equal(checks,1);
  assert.deepEqual(await unverified(tick+300000,models,[{...r,run_attempt:2}],read,c),['IFS']);
});

test('12 月 IFS 在 08 UTC 完成仍有效，模式分别在 +3:30 和 +5:30 唤醒',()=>{
  for(const [model,h] of [['GFS',3],['IFS',5]]){
    const boundary=Date.UTC(2026,11,12,6+h,30);
    assert.equal(windowFor(model,boundary-1).cycle,'2026121200');
    assert.equal(windowFor(model,boundary).cycle,'2026121206');
    assert.equal(windowFor(model,boundary-1).until,boundary);
  }
});
test('单模型完成后可在另一模式运行中休眠，完成凭证不被后来的十条空检查挤掉',async()=>{
  for(const status of ['completed','in_progress']){
    const rows=Array.from({length:18},(_,i)=>({...verificationRun,id:i+1,created_at:new Date(tick-(20-i)*60000).toISOString()}));
    rows[0].status=status;
    if(status==='in_progress')rows[0].conclusion=null;
    assert.deepEqual(await unverified(tick,models,rows,async id=>({jobs:id===1?[proof('IFS')]:[]})),['GFS']);
  }
});
test('已运行超过六小时仍不重复派发，长任务刚结束不触发九十分钟兜底',async()=>{
  const r={...run,created_at:new Date(tick-7*3600000).toISOString(),updated_at:new Date(tick-60000).toISOString()};
  const a=stub({runs:[{...r,status:'queued'}]});
  assert.equal((await checkSchedule(tick,'test',a.request)).status,'already_running');
  assert.equal(new URL(a.calls[0].url).searchParams.has('created'),false);
  const b=stub({runs:[{...r,event:'schedule'}]});
  assert.equal((await checkSchedule(tick,'test',b.request)).status,'waiting_for_cycle');
  assert.equal(b.dispatched().length,0);
});

test('旧起报更新、缺中间时效、只有 F048、缺变量或缺 GFS 地面域都不能作为就绪依据',async()=>{
  const g25=newest.replace('ecmwf_ifs025','ncep_gfs025');
  const g13=newest.replace('ecmwf_ifs025','ncep_gfs013');
  const ref='2026-11-15T06:00:00Z', times=meta('ecmwf_ifs025',ref).valid_times;
  const cases=[
    {[newest]:{reference_time:ref,valid_times:times.slice(0,17)}},
    {[newest]:{reference_time:ref,valid_times:times.filter((_,i)=>i!==13)}},
    {[newest]:{reference_time:ref,variables:[]}},
    {[newest]:{reference_time:ref,valid_times:times.map(t=>t.slice(0,-1))}},
    {[g25]:ref}, {[g25]:ref,[g13]:'2026-11-15T00:00:00Z'},
    {[g25]:ref,[g13]:{reference_time:ref,variables:[]}},
    {[g25]:ref,[g13]:{reference_time:ref,valid_times:meta('ncep_gfs013',ref).valid_times.filter((_,i)=>i!==95)}},
    {[newest.replace('0600Z','0000Z')]:{reference_time:'2026-11-15T00:00:00Z',last_modified_time:new Date(tick).toISOString()}}
  ];
  for(const cycles of cases) {
    const f=stub({runs:[verificationRun],cycles});
    assert.equal((await checkSchedule(tick,'test',f.request)).status,'waiting_for_cycle');
    assert.equal(f.dispatched().length,0);
  }
  const f=stub({runs:[verificationRun],cycles:{[g25]:ref,[g13]:ref}});
  assert.equal((await checkSchedule(tick,'test',f.request)).cycle,'2026111506');
});

test('分片失败沿用 R2 的重试截止时间，中途成功空检不能覆盖重试',async()=>{
  const due=tick+600000;
  const failed={...verificationRun,id:9,run_attempt:1,conclusion:'failure',head_sha:'a'};
  const noop={...failed,id:10,event:'schedule',created_at:new Date(tick-60000).toISOString(),conclusion:'success'};
  const f=stub({runs:[noop,failed]});
  const request=async(url,opts)=>url.includes('/9/jobs?') ? Response.json({jobs:[
    proof('GFS'),{name:'produce (IFS) / Publish IFS 2026111506 retry '+due/1000+' shard 1',conclusion:'failure'}
  ]}):f.request(url,opts);
  const c=completionCache('test',null);
  for(const at of [tick,due-60000])assert.equal((await checkSchedule(at,'test',request,c)).status,'retry_pending');
  assert.equal(f.dispatched().length,0);
  assert.equal((await checkSchedule(due,'test',request,c)).reason,'retry_after_failure');
  assert.equal(f.dispatched().length,1);
});

test('另一模式确认后，负缓存继续按模式生效且不会跨时次使用',async()=>{
  const c=completionCache('test',null), r={...verificationRun,run_attempt:1};
  let calls=0;
  const get=async()=>{calls++;return {jobs:[proof('IFS')]}};
  assert.deepEqual(await unverified(tick,models,[r],get,c),['GFS']);
  assert.deepEqual(await unverified(tick,['GFS'],[r],get,c),['GFS']);
  assert.equal(calls,1);
});

test('准备失败的冷却不锁其他模式、新提交或下一起报',async()=>{
  const due=tick+3600000;
  const r={...verificationRun,head_sha:'a',conclusion:'failure'};
  for (const [headSha,cycle,cooling] of [['a','2026111506',true],['b','2026111506',false],['a','2026111500',false]]) {
    const retryAfter=new Map();
    const jobs=[{name:'produce (IFS) / Publish IFS '+cycle+' retry '+due/1000+' preparation',conclusion:'success'}];
    const pending=await unverified(tick,models,[r],async()=>({jobs}),null,{headSha,retryAfter});
    assert.deepEqual(pending,models);
    assert.deepEqual([...retryAfter],cooling?[['IFS',due]]:[]);
  }
});

test('两条入口的回读与重试标记和工作流保持一致',()=>{
  const workflow=readFileSync(new URL('../../.github/workflows/produce-model.yml',import.meta.url),'utf8');
  for(const part of ['Publish {0} {1} retry {2} shard {3}', 'steps.prepare.outputs.retry_after',
    'All 33 leads verified', "needs.publish.result == 'skipped' && needs.prepare.outputs.shards == '[]'",
    "needs.prepare.outputs.cycle != ''", "needs.prepare.result == 'success'",'EXPECTED_CYCLE="$expected"'])
    assert.ok(workflow.includes(part),part);
});

const isoAt = minutes => new Date(tick+minutes*60000).toISOString();
const historyRun = (id, start, end, conclusion='failure') => ({
  ...verificationRun,id,run_attempt:1,created_at:isoAt(start),updated_at:isoAt(end),conclusion
});
const publishJob = (model,after,conclusion='failure',shard=0) => ({
  name:'produce ('+model+') / Publish '+model+' 2026111506 retry '+(tick/1000+after*60)+' shard '+shard,
  conclusion,completed_at:isoAt(-38)
});
function recorded(rows,cycles={}) {
  const f=stub({runs:rows.map(([r])=>r),cycles});
  const request=async(url,opts)=>{
    const id=/\/runs\/(\d+)\/jobs\?/.exec(url)?.[1];
    return id ? Response.json({jobs:rows.find(([r])=>r.id===Number(id))[1]}) : f.request(url,opts);
  };
  const cache=completionCache('test',null);
  return {...f,at:minutes=>checkSchedule(tick+minutes*60000,'test',request,cache)};
}

test('重试开工前再失败，旧的过期时间不能绕过新的 30 分钟冷却',async()=>{
  const f=recorded([
    [historyRun(2,-5,-4),[{name:'produce (GFS) / prepare',conclusion:'failure'}]],
    [historyRun(1,-65,-38),[publishJob('GFS',-5),proof('IFS')]]
  ],{[newest.replace('ecmwf_ifs025','ncep_gfs025')]:'2026-11-15T06:00Z',
     [newest.replace('ecmwf_ifs025','ncep_gfs013')]:'2026-11-15T06:00Z'});
  for (const t of [0,5,25]) assert.equal((await f.at(t)).status,'retry_pending');
  assert.equal(f.dispatched().length,0);
  assert.equal((await f.at(26)).reason,'retry_after_failure');
  assert.equal(f.dispatched().length,1);
});

test('GFS 仍在退避，IFS 的安装失败独立冷却并在目录 404 时重试',async()=>{
  for(const job of ['produce (IFS) / prepare','plan']) {
    const f=recorded([
      [historyRun(2,-5,-4,'timed_out'),[{name:job,conclusion:'timed_out'}]],
      [historyRun(1,-65,-38),[publishJob('GFS',55)]]
    ]);
    assert.equal((await f.at(0)).status,'retry_pending');
    assert.equal(f.dispatched().length,0);
    assert.equal((await f.at(26)).reason,'retry_after_failure');
  }
});

test('仅 GFS 准备失败时，IFS 就绪仍可派发，另一个模式的空检不吞掉到期重试',async()=>{
  const bad=[historyRun(2,-5,-4),[{name:'produce (GFS) / prepare',conclusion:'failure'}]];
  const f=recorded([bad],{[newest]:'2026-11-15T06:00Z'});
  assert.equal((await f.at(0)).status,'dispatched');
  const other=historyRun(3,27,28,'success');
  other.event='schedule';
  const g=recorded([[other,[{name:'produce (IFS) / prepare',conclusion:'success'}]],bad]);
  assert.equal((await g.at(30)).reason,'retry_after_failure');
});

test('全部分片成功但缺时效，Worker 和工作流都保留 R2 期限，完整回读优先',async()=>{
  const shards=Array.from({length:4},(_,i)=>publishJob('GFS',65,'success',i));
  const r=historyRun(1,-55,-38,'success');
  for (const confirmed of [false,true]) {
    const check=proof('GFS','2026111506',confirmed?'success':'skipped');
    for(const jobs of [[check,...shards,proof('IFS')],[...shards,check,proof('IFS')]]){
      const retryAfter=new Map();
      const left=await unverified(tick,models,[r],async()=>({jobs}),null,{retryAfter});
      assert.deepEqual(left,confirmed?[]:['GFS']);
      assert.deepEqual([...retryAfter],confirmed?[]:[['GFS',tick+65*60000]]);
      const f=recorded([[r,jobs]]);
      for (const t of [0,5,64]) assert.equal((await f.at(t)).status,confirmed?'current':'retry_pending');
      if(!confirmed) assert.equal((await f.at(65)).reason,'retry_after_failure');
    }
  }
});

test('跳过分片、普通空检查或仍在运行的成功分片不能单独建立冷却',async()=>{
  for (const [r,jobs] of [
    [historyRun(1,-55,-38,'success'),[publishJob('GFS',55,'skipped')]],
    [historyRun(2,-22,-21,'success'),[{name:'produce (GFS) / prepare',conclusion:'success'}]],
    [{...historyRun(3,-55,-1),status:'in_progress',conclusion:null},[publishJob('GFS',55,'success')]]
  ]) {
    const retryAfter=new Map();
    await unverified(tick,models,[r],async()=>({jobs}),null,{retryAfter});
    assert.equal(retryAfter.size,0);
  }
});

test('无时区的起报时间不能把异常源目录当成正常传输并阻断 90 分钟兜底',async()=>{
  const naive=new Date('2026-11-15T06:00Z');
  const local=new Date(naive.getTime()-naive.getTimezoneOffset()*60000).toISOString().slice(0,-1);
  const f=stub({cycles:{[newest]:local}});
  assert.equal((await checkSchedule(tick,'test',f.request)).status,'dispatched');
  assert.equal(f.dispatched().length,1);
});

test('同一模式已检查过到期重试，重复唤醒不再强制派发',async()=>{
  const r=historyRun(2,-3,-2,'success');
  r.event='schedule';
  const f=recorded([[r,[{name:'produce (GFS) / Prepare GFS',conclusion:'success'}]],
    [historyRun(1,-65,-38),[publishJob('GFS',-5),proof('IFS')]]]);
  for (const t of [0,5]) assert.equal((await f.at(t)).status,'waiting_for_cycle');
  assert.equal(f.dispatched().length,0);
});

test('旧起报失败不得冻结当前起报，长任务按各自失败时间计算冷却',async()=>{
  const r=historyRun(1,-65,-1);
  const shard=publishJob('IFS',-5);
  const old={...shard,name:shard.name.replace('2026111506','2026111500')};
  for(const [job,expected] of [[old,[]],[shard,[['IFS',tick-5*60000]]]]){
    const retryAfter=new Map();
    await unverified(tick,models,[r],async()=>({jobs:[job]}),null,{retryAfter});
    assert.deepEqual([...retryAfter],expected);
  }
});

import {planModels} from './gate.mjs';

function gateGithub(rows) {
  const queried = [];
  const github = async url => {
    queried.push(url);
    const id = /\/runs\/(\d+)\/jobs\?/.exec(url)?.[1];
    if (id) return {jobs: rows.find(([r]) => r.id === Number(id))?.[1] || []};
    return {workflow_runs: rows.map(([r]) => r)};
  };
  return {github, queried};
}

test('gate 跳过已在其他运行中制图的模式，但不阻断另一模式独立启动', async () => {
  const runningGfs = {...verificationRun, id: 759, status: 'in_progress', conclusion: null, created_at: isoAt(-25), updated_at: isoAt(-24)};
  const selfRun = {...verificationRun, id: 760, event: 'schedule', status: 'in_progress', conclusion: null, created_at: isoAt(0), updated_at: isoAt(0)};
  const verifiedIfs = {...verificationRun, id: 758, status: 'completed', conclusion: 'success', created_at: isoAt(-180), updated_at: isoAt(-90)};
  const gfsShards = [
    {name: 'plan', status: 'completed', conclusion: 'success'},
    {name: 'produce (GFS) / Prepare GFS', status: 'completed', conclusion: 'success'},
    {name: 'produce (GFS) / Publish GFS 2026111506 retry 1797139578 shard 0', status: 'in_progress', conclusion: null}
  ];

  // 复现 #759+#760：IFS 已核验、GFS 正在分片制图 -> 返回空列表，且不重复查询当前运行自身。
  const bothDone = gateGithub([
    [selfRun, [{name: 'plan', status: 'in_progress', conclusion: null}]],
    [runningGfs, gfsShards],
    [verifiedIfs, [proof('IFS')]]
  ]);
  const env = {SCOPE: 'auto', GITHUB_EVENT_NAME: 'schedule', GITHUB_RUN_ID: '760', GITHUB_SHA: 'sha1'};
  assert.deepEqual(await planModels(env, bothDone.github, tick), []);
  assert.ok(!bothDone.queried.some(u => u.includes('/runs/760/jobs')));

  // GFS 正在制图但 IFS 尚未完成 -> 只跳过 GFS，仍允许 IFS 启动。
  const ifsPending = gateGithub([
    [selfRun, [{name: 'plan', status: 'in_progress', conclusion: null}]],
    [runningGfs, gfsShards]
  ]);
  assert.deepEqual(await planModels(env, ifsPending.github, tick), ['IFS']);
});

test('gate 不因仅在 plan 阶段或已结束的同模式作业而误跳过，且识别排队占位', async () => {
  const env = {SCOPE: 'auto', GITHUB_EVENT_NAME: 'schedule', GITHUB_RUN_ID: '761', GITHUB_SHA: 'sha1'};

  // 另一个运行仍在 plan 阶段（尚未进入 produce），不能互相跳过。
  const race = gateGithub([
    [{...verificationRun, id: 759, status: 'in_progress', conclusion: null}, [{name: 'plan', status: 'in_progress', conclusion: null}]]
  ]);
  assert.deepEqual(await planModels(env, race.github, tick), ['IFS', 'GFS']);

  // 另一个运行里 GFS 已结束（如失败且冷却已过）而 IFS 仍在跑 -> 只跳过 IFS，不误拦 GFS。
  const mixed = gateGithub([
    [{...verificationRun, id: 759, status: 'in_progress', conclusion: null}, [
      {name: 'produce (GFS) / Prepare GFS', status: 'completed', conclusion: 'failure'},
      {name: 'produce (IFS) / Publish IFS 2026111506 retry 1797139578 shard 1', status: 'in_progress', conclusion: null}
    ]]
  ]);
  assert.deepEqual(await planModels(env, mixed.github, tick), ['GFS']);

  // 另一个运行处于 waiting 状态且已在排队等待 GFS 锁 -> 跳过 GFS，且绝不采信 waiting 运行的核验标记。
  const queued = gateGithub([
    [{...verificationRun, id: 760, status: 'waiting', conclusion: null}, [
      {name: 'produce (GFS) / Prepare GFS', status: 'waiting', conclusion: null},
      proof('IFS')
    ]]
  ]);
  assert.deepEqual(await planModels(env, queued.github, tick), ['IFS']);

  // 手动 full 或 push 事件保持全量检查，不走自动跳过。
  assert.deepEqual(await planModels({...env, SCOPE: 'full'}, () => assert.fail(), tick), ['IFS', 'GFS']);
  assert.deepEqual(await planModels({...env, GITHUB_EVENT_NAME: 'push'}, () => assert.fail(), tick), ['IFS', 'GFS']);
});

test('gate 区分跨起报运行：旧起报延迟时允许新起报排队接力，但保留已有排队占位保护', async () => {
  const env = {SCOPE: 'auto', GITHUB_EVENT_NAME: 'schedule', GITHUB_RUN_ID: '762', GITHUB_SHA: 'sha1'};
  const ifsDone = [{...verificationRun, id: 758, status: 'completed', conclusion: 'success'}, [proof('IFS')]];
  const running = job => [{...verificationRun, id: 759, status: 'in_progress', conclusion: null}, [job]];

  // tick 对应当前应生产 GFS 2026111506：
  // 1) 同起报制图/核验 -> 跳过 GFS
  for (const name of [
    'produce (GFS) / Publish GFS 2026111506 retry 1797139578 shard 0',
    'produce (GFS) / Verify GFS 2026111506'
  ]) {
    const f = gateGithub([running({name, status: 'in_progress', conclusion: null}), ifsDone]);
    assert.deepEqual(await planModels(env, f.github, tick), [], name);
  }

  // 2) 上一轮 00Z 制图/核验跨入 06Z 窗口 -> 允许 06Z 进入并发队列接力
  for (const name of [
    'produce (GFS) / Publish GFS 2026111500 retry 1797139578 shard 0',
    'produce (GFS) / Verify GFS 2026111500'
  ]) {
    const f = gateGithub([running({name, status: 'in_progress', conclusion: null}), ifsDone]);
    assert.deepEqual(await planModels(env, f.github, tick), ['GFS'], name);
  }

  // 3) 无法识别起报时次的手动生产或 Prepare -> 保守跳过
  for (const name of [
    'produce (GFS) / Manual GFS height shard 0',
    'produce (GFS) / Prepare GFS'
  ]) {
    const f = gateGithub([running({name, status: 'in_progress', conclusion: null}), ifsDone]);
    assert.deepEqual(await planModels(env, f.github, tick), [], name);
  }

  // 4) 旧起报 00Z 仍在跑且已有 #760 在排队等锁 -> 后来的 #762 识别 Prepare 占位并跳过，不会顶掉 #760
  const queuedRelay = gateGithub([
    [{...verificationRun, id: 760, status: 'in_progress', conclusion: null}, [
      {name: 'plan', status: 'completed', conclusion: 'success'},
      {name: 'produce (GFS) / Prepare GFS', status: 'waiting', conclusion: null}
    ]],
    running({name: 'produce (GFS) / Publish GFS 2026111500 retry 1797139578 shard 0', status: 'in_progress', conclusion: null}),
    ifsDone
  ]);
  assert.deepEqual(await planModels(env, queuedRelay.github, tick), []);
});
