// Use the completion proof before polling. The workflow rechecks R2 under a per-model lock.
import {workflow,actions,outstanding,unverified,windowFor,ended,models} from './verified.mjs';
import {fieldSources} from '../../src/catalog.mjs';
import {workerCache,failureReason} from './completion.mjs';

const verified = workerCache('weather-map-poc');
const source = 'https://openmeteo.s3.amazonaws.com/data_spatial';

const ACTIVE_STATUSES = new Set(['queued', 'in_progress', 'waiting', 'pending', 'requested']);
const DEAD_CONCLUSIONS = new Set(['cancelled', 'failure', 'timed_out', 'action_required', 'skipped', 'stale']);
const TRIGGER_EVENTS = ['schedule', 'workflow_dispatch', 'push'];
const DISPATCH_GAP_MS = 30 * 60_000;
const STALL_MS = 90 * 60_000;
// Jobs that failed before recording an attempt use the shorter recovery interval.
const RETRY_CONCLUSIONS = new Set(['failure', 'timed_out']);
const RETRY_WINDOW_MS = 3 * 3_600_000;

// Derive both GFS domains and the required variables from the production catalog.
const required = new Map(models.map(model=>{
  const domains=new Map();
  for (const {domain,variable} of fieldSources('full',model)) {
    if (!domains.has(domain)) domains.set(domain,[]);
    domains.get(domain).push(variable);
  }
  return [model,domains];
}));

async function readCycle(domain, start, request) {
  const path = new Date(start).toISOString().slice(0,13).replace(/[-T]/g,'/')+'00Z';
  const root = source+'/'+domain+'/';
  for (const name of [path+'/meta.json','in-progress.json']) {
    const response=await request(root+name,{redirect:'manual',cache:'no-store',signal:AbortSignal.timeout(8000)});
    if (response.status===404) continue;
    if (!response.ok) throw Error('source HTTP '+response.status);
    return response.json();
  }
  return null;
}

// Match the publisher's timezone-aware metadata requirement.
function sourceTime(value) {
  return typeof value==='string' && /(?:Z|[+-]\d{2}:?\d{2})$/.test(value) ? Date.parse(value) : NaN;
}

function complete(meta,start,domain,variables) {
  if (sourceTime(meta.reference_time)!==start || !Array.isArray(meta.valid_times) ||
      !Array.isArray(meta.variables) || !variables.every(v=>meta.variables.includes(v))) return false;
  const valid=new Set(meta.valid_times.map(sourceTime));
  const step = domain === 'ncep_gfs013' ? 1 : 3;
  for (let lead=0;lead<=96;lead+=step) if (!valid.has(start+lead*3600000)) return false;
  return true;
}

async function readiness(now, request, pending) {
  let partial=false;
  for (const model of pending) {
    const {start,cycle}=windowFor(model,now);
    let ready=true;
    for (const [domain,variables] of required.get(model)) {
      const meta=await readCycle(domain,start,request);
      if (meta && sourceTime(meta.reference_time)===start) partial=true;
      if (!meta || !complete(meta,start,domain,variables)) {
        ready=false;
        break;
      }
    }
    if (ready) return {cycle,partial};
  }
  return {cycle:null,partial};
}

export async function checkSchedule(scheduledTime, token, request = fetch, cache = null) {
  if (!token) throw new Error('未配置 GITHUB_ACTIONS_TOKEN');
  const minute = Math.floor(scheduledTime / 60_000) * 60_000;
  let pending = await outstanding(minute,cache);
  if (!pending.length) return {status:'current'};
  const query = new URLSearchParams({branch:'main', per_page:'100'});
  const headers = {
    Accept: 'application/vnd.github+json',
    Authorization: 'Bearer ' + token,
    'User-Agent': 'weather-map-schedule',
    'X-GitHub-Api-Version': '2022-11-28'
  };
  async function history() {
    const response = await request(workflow + '/runs?' + query, {headers, redirect:'manual', cache:'no-store',signal:AbortSignal.timeout(10000)});
    if (!response.ok) throw new Error('读取 GitHub 运行记录失败，HTTP ' + response.status);
    const {workflow_runs: runs} = await response.json();
    if (!Array.isArray(runs)) throw new Error('GitHub 运行目录无效');
    return runs.filter(run => TRIGGER_EVENTS.includes(run.event) && run.head_branch === 'main');
  }
  const mine = await history();
  const active = mine.find(run => ACTIVE_STATUSES.has(run.status));
  if (active) return {status: 'already_running', run: active.id};
  // Check again after slow upstream probes, including the retry path. The model slot
  // still protects the race between this final GET and the dispatch POST.
  async function dispatch() {
    const seen = new Set(mine.map(r=>r.id));
    const other = (await history()).find(r=>!seen.has(r.id) || ACTIVE_STATUSES.has(r.status));
    if (other) return {status:'already_running',run:other.id};
    const result = await request(workflow + '/dispatches', {
      method:'POST', headers:{...headers,'Content-Type':'application/json'},redirect:'manual',
      body:JSON.stringify({ref:'main',inputs:{scope:'auto'}})
    });
    if (!result.ok) throw Error('通知 GitHub 失败，HTTP ' + result.status);
    return null;
  }
  const retryAfter=new Map(), retryRuns=new Map(), checkedAt=new Map();
  const latest=mine.reduce((last,r)=>!last || ended(r)>ended(last) ? r : last,null);
  const newest=latest ? ended(latest) : 0;
  try {
    pending = await unverified(minute,pending,mine,async id=>{
      const response = await request(actions+'/runs/'+id+'/jobs?per_page=100',
        {headers,redirect:'manual',cache:'no-store',signal:AbortSignal.timeout(5000)});
      if (!response.ok) throw Error('GitHub HTTP '+response.status);
      return response.json();
    },cache,{retryAfter,retryRuns,checkedAt,maxQueries:30,headSha:mine[0]?.head_sha});
    if (!pending.length) return {status:'current'};
  } catch (error) {
    console.warn('Job history unavailable. Actions will recheck R2.',failureReason(error));
    // With no job attribution, conservatively back off all outstanding models.
    if (RETRY_CONCLUSIONS.has(latest?.conclusion) && minute-newest<=RETRY_WINDOW_MS) {
      for (const model of pending) {
        if ((retryAfter.get(model)||0)>=newest+DISPATCH_GAP_MS) continue;
        retryAfter.set(model,newest+DISPATCH_GAP_MS);
        retryRuns.set(model,latest.id);
      }
    }
  }

  pending=pending.filter(model=>!(minute<retryAfter.get(model)));
  if (!pending.length) return {status:'retry_pending'};
  // A check of the other model or a plan-only no-op cannot consume this retry.
  const retryDue=pending.find(model=>retryAfter.has(model) &&
    (checkedAt.get(model)||0)<retryAfter.get(model));
  if (retryDue) {
    const blocked=await dispatch();
    return blocked || {status:'dispatched',cycle:null,reason:'retry_after_failure',run:retryRuns.get(retryDue)};
  }
  // A scheduled no-op must not delay a newly arrived cycle.
  const existing=mine.find(r=>r.event!=='schedule' && Date.parse(r.created_at)>=minute-DISPATCH_GAP_MS &&
    !DEAD_CONCLUSIONS.has(r.conclusion));
  if (existing) return {status:'already_triggered',run:existing.id};
  let cycle=null, partial=false, probe='ok';
  try {
    ({cycle,partial}=await readiness(minute,request,pending));
  } catch (error) {
    probe='error: '+(/^source HTTP [0-9]{3}$/.test(error?.message) ? error.message : failureReason(error));
  }
  // A known partial cycle is not a stalled directory. Actions still checks independently.
  if (!cycle && probe==='ok' && (partial || minute-newest<STALL_MS)) {
    return {status:'waiting_for_cycle'};
  }
  const blocked=await dispatch();
  return blocked || {status:'dispatched',cycle,probe};
}

export default {
  async scheduled(event, env) {
    console.log(JSON.stringify(await checkSchedule(Date.now(), env.GITHUB_ACTIONS_TOKEN, fetch, verified(env))));
  }
};
