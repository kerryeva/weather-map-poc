// Estimated arrival windows are only for scheduling. R2 remains authoritative.
const HOUR = 3600000;
const PERIOD = 6 * HOUR;
const WAKE = {IFS: 5.5 * HOUR, GFS: 3.5 * HOUR};
export const models = Object.keys(WAKE);
export const actions = 'https://api.github.com/repos/kerryeva/weather-map-poc/actions';
export const workflow = actions + '/workflows/publish-models.yml';
export const ended = run => Date.parse(run.updated_at) || Date.parse(run.created_at);

export function windowFor(model, at) {
  const start = Math.floor((at - WAKE[model]) / PERIOD) * PERIOD;
  const cycle = new Date(start).toISOString().slice(0,13).replace(/[-T]/g,'');
  return {start, cycle, key:model + '-' + cycle, until:start + PERIOD + WAKE[model]};
}

export async function outstanding(at, cache) {
  const pending = [];
  for (const model of models) {
    if (!await cache?.has(windowFor(model,at).key,at)) pending.push(model);
  }
  return pending;
}

const FAILURE = new Set(['failure','timed_out']);
const ACTIVE = new Set(['queued','in_progress','waiting','pending','requested']);
const HALF_HOUR = HOUR/2;
const PUBLISH = /(?:^| \/ )Publish (IFS|GFS) (\d{10}) retry (\d{10}) (preparation|shard [0-3])$/;
const VERIFY = /(?:^| \/ )Verify (IFS|GFS) (\d{10})$/;
const PREPARE = /(?:^| \/ )(?:Prepare (IFS|GFS)|produce \((IFS|GFS)\) \/ prepare)$/;
const MODEL_JOB = /^(?:produce \((IFS|GFS)\) \/ |(?:Prepare|Publish|Manual|Verify) (IFS|GFS)\b)/;

// An install/checkout failure has no R2 retry marker. Attribute it to the
// producing model. A failed plan before the matrix split affects both.
function infrastructureFailures(run,jobs,windows) {
  const failures=new Map();
  if (!FAILURE.has(run.conclusion)) return failures;
  const failedJobs=jobs.filter(job=>FAILURE.has(job.conclusion));
  // A job listing may not yet have caught up with a just-failed workflow.
  if (!failedJobs.length && !jobs.some(j=>PUBLISH.test(j.name))) {
    for (const model of windows.keys()) failures.set(model,ended(run));
  }
  for (const job of failedJobs) {
    // Shards carry both the exact cycle and their own deadline below.
    if (PUBLISH.test(job.name)) continue;
    const proof=VERIFY.exec(job.name);
    const target=/\b(IFS|GFS)\b/.exec(job.name)?.[1];
    const at=Date.parse(job.completed_at)||ended(run);
    for (const [model,w] of windows) {
      if (target && target!==model) continue;
      if (proof && proof[2]!==w.cycle) continue;
      failures.set(model,Math.max(failures.get(model)||0,at));
    }
  }
  return failures;
}

// A successful run can be a no-op. Only a successful readback step counts.
// A completed verification also counts while the sibling model is running.
export async function unverified(at, pending, runs, getJobs, cache,
    {retryAfter=new Map(), retryRuns=new Map(), checkedAt=new Map(), active=null, maxQueries=100, headSha}={}) {
  const left = new Set(pending);
  const windows = new Map(pending.map(model=>[model,windowFor(model,at)]));
  const candidates = runs.filter(r=>r.head_branch==='main' &&
    ['workflow_dispatch','schedule','push'].includes(r.event) && Number.isSafeInteger(r.id) &&
    (r.status==='in_progress' || (active && ACTIVE.has(r.status)) || (r.status==='completed' &&
       ['success','failure','timed_out','cancelled'].includes(r.conclusion))))
    .sort((a,b)=>ended(b)-ended(a));
  function checked(model,run) {
    checkedAt.set(model,Math.max(checkedAt.get(model)||0,Date.parse(run.created_at)||0));
  }
  function delay(model,run,deadline) {
    if (!Number.isFinite(deadline) || deadline<= (retryAfter.get(model)||0)) return;
    retryAfter.set(model,deadline);
    retryRuns.set(model,run.id);
  }
  let queries=0;
  for (const r of candidates) {
    if (!left.size || queries>=maxQueries) break;
    const misses = new Map();
    for (const model of left) {
      const w=windows.get(model);
      if (r.status==='completed' && ended(r)<w.start) continue;
      const key='no-proof-'+r.id+'-'+r.run_attempt+'-'+w.key;
      if (r.run_attempt && await cache?.has(key,at)) {
        if (await cache.has(key+'-checked',at)) checked(model,r);
        continue;
      }
      misses.set(model,key);
    }
    if (!misses.size) continue;
    queries++;
    const {jobs}=await getJobs(r.id);
    if (!Array.isArray(jobs)) throw Error('Invalid jobs response');
    const live = ACTIVE.has(r.status);
    if (r.status==='in_progress' || r.status==='completed') {
      // Read proofs first so their effect never depends on GitHub's job order.
      for (const job of jobs) {
        const proof=VERIFY.exec(job.name);
        if (!proof || !left.has(proof[1]) || proof[2]!==windows.get(proof[1]).cycle ||
            job.conclusion!=='success' ||
            !job.steps?.some(s=>s.name==='All 33 leads verified' && s.conclusion==='success')) continue;
        const model=proof[1], w=windows.get(model);
        misses.delete(model);
        left.delete(model);
        retryAfter.delete(model);
        retryRuns.delete(model);
        active?.delete(model);
        await cache?.save(w.key,at,w.until);
      }
    }
    if (active && live) {
      // 只统计其他活跃运行里尚未结束的同模式作业；能识别起报时次时仅跳过同起报，避免上一轮延迟拖慢新起报接力。
      for (const job of jobs) {
        const running=MODEL_JOB.exec(job.name);
        if (!running || !ACTIVE.has(job.status) || job.conclusion) continue;
        const model=running[1]||running[2];
        if (!left.has(model)) continue;
        const cycle=(PUBLISH.exec(job.name)||VERIFY.exec(job.name))?.[2];
        if (cycle && cycle!==windows.get(model).cycle) continue;
        active.add(model);
      }
      // 尚未真正启动的 queued/waiting 运行只识别占位，不读取核验或失败冷却记录。
      if (r.status!=='in_progress') continue;
    }
    const sameRevision=!headSha || !r.head_sha || headSha===r.head_sha;
    const failures=infrastructureFailures(r,jobs,windows);
    const prepared=new Set();
    for (const job of jobs) {
      const prep=PREPARE.exec(job.name);
      if (prep && job.conclusion==='success') prepared.add(prep[1]||prep[2]);
      const publish=PUBLISH.exec(job.name);
      if (!publish || !sameRevision || !left.has(publish[1])) continue;
      const [,model,cycle,epoch,phase]=publish, w=windows.get(model);
      if (cycle!==w.cycle) continue;
      const interrupted=phase==='preparation' ? job.conclusion==='success' :
        FAILURE.has(job.conclusion) || job.conclusion==='cancelled';
      // A green shard may have skipped leads. Only a completed run without
      // proof inherits the recorded R2 deadline from a successful shard.
      const unconfirmed=r.status==='completed' && phase!=='preparation' && job.conclusion==='success';
      if (!interrupted && !unconfirmed) continue;
      const deadline=Number(epoch)*1000;
      if (deadline>w.until+2*HOUR) continue;
      const cooldown=interrupted ? (Date.parse(job.completed_at)||ended(r))+HALF_HOUR : 0;
      delay(model,r,Math.max(deadline,cooldown));
      // Keep retry evidence discoverable on subsequent ticks.
      misses.delete(model);
    }
    for (const model of left) {
      if (prepared.has(model)) checked(model,r);
      const failedAt=failures.get(model);
      if (sameRevision && failedAt>=windows.get(model).start && at-failedAt<=3*HOUR) {
        delay(model,r,failedAt+HALF_HOUR);
        misses.delete(model);
      }
    }
    if (r.status==='completed' && r.run_attempt && jobs.length && jobs.length<100) {
      for (const [model,key] of misses) {
        const until=windows.get(model).until;
        if (prepared.has(model)) await cache?.save(key+'-checked',at,until);
        await cache?.save(key,at,until);
      }
    }
  }
  return [...left];
}
