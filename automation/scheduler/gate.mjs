import {appendFileSync, existsSync, realpathSync} from 'node:fs';
import {pathToFileURL} from 'node:url';
import {failureReason} from './completion.mjs';
import {actions,workflow,models,unverified} from './verified.mjs';

async function fetchGithub(env, url) {
  const r = await fetch(url,{headers:{Authorization:'Bearer '+env.GH_TOKEN,
    'User-Agent':'weather-map-gate','X-GitHub-Api-Version':'2022-11-28',
    Accept:'application/vnd.github+json'},redirect:'error',signal:AbortSignal.timeout(5000)});
  if (!r.ok) throw Error('GitHub HTTP '+r.status);
  return r.json();
}

export async function planModels(env, github = url => fetchGithub(env, url), at = Date.now()) {
  if (env.SCOPE !== 'auto' || !['schedule', 'workflow_dispatch'].includes(env.GITHUB_EVENT_NAME)) {
    return models;
  }
  try {
    const {workflow_runs} = await github(workflow + '/runs?branch=main&per_page=100');
    const currentRunId = Number(env.GITHUB_RUN_ID);
    const runs = workflow_runs.filter(r => r.id !== currentRunId);
    const retryAfter = new Map(), active = new Set();
    const pending = await unverified(at, models, runs,
      id => github(actions + '/runs/' + id + '/jobs?per_page=100'), null,
      {retryAfter, active, headSha: env.GITHUB_SHA});
    const targets = pending.filter(model => !active.has(model) && !(at < retryAfter.get(model)));
    for (const model of pending) {
      if (active.has(model)) console.log(model, 'already active');
      else if (at < retryAfter.get(model)) console.log(model, 'retry after', new Date(retryAfter.get(model)).toISOString());
    }
    return targets;
  } catch (error) {
    console.warn('Run history unavailable. Checking R2 under model locks.', failureReason(error));
    return models;
  }
}

if (process.argv[1] && existsSync(process.argv[1]) &&
    pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url) {
  const targets = await planModels(process.env);
  appendFileSync(process.env.GITHUB_OUTPUT, 'models=' + JSON.stringify(targets) + '\n');
}
