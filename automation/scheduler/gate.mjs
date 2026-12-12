import {appendFileSync} from 'node:fs';
import {failureReason} from './completion.mjs';
import {actions,workflow,models,unverified} from './verified.mjs';

const env = process.env;
async function github(url) {
  const r = await fetch(url,{headers:{Authorization:'Bearer '+env.GH_TOKEN,
    'User-Agent':'weather-map-gate','X-GitHub-Api-Version':'2022-11-28',
    Accept:'application/vnd.github+json'},redirect:'error',signal:AbortSignal.timeout(5000)});
  if (!r.ok) throw Error('GitHub HTTP '+r.status);
  return r.json();
}

let targets = models;
if (env.SCOPE==='auto' && ['schedule','workflow_dispatch'].includes(env.GITHUB_EVENT_NAME)) {
  try {
    const {workflow_runs} = await github(workflow+'/runs?branch=main&per_page=100');
    const at=Date.now(), retryAfter=new Map();
    const pending=await unverified(at,models,workflow_runs,
      id=>github(actions+'/runs/'+id+'/jobs?per_page=100'),null,{retryAfter,headSha:env.GITHUB_SHA});
    targets=pending.filter(model=>!(at<retryAfter.get(model)));
    for(const model of pending) if(!targets.includes(model))
      console.log(model,'retry after',new Date(retryAfter.get(model)).toISOString());
  } catch (error) {
    console.warn('Run history unavailable. Checking R2 under model locks.',failureReason(error));
  }
}
appendFileSync(env.GITHUB_OUTPUT,'models='+JSON.stringify(targets)+'\n');
