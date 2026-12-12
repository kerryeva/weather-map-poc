import re
import sys
import tempfile
import unittest
import unittest.mock
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'automation'))
import production as prod
from storage import LocalStore, encoded, PREFIX, Publisher

class AutomaticProduction(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = LocalStore(self.temp.name, 'weather-v1/ifs/full/')
        self.now = datetime(2026,11,15,9,tzinfo=timezone.utc)
        self.run_id = '2026111500-' + 'a'*12
        self.bundle = {'test':'ready'}
        self.prefix = self.store.prefix

    def plan(self, fetch):
        return prod.select_job(self.store, 'IFS', self.now, fetch)

    def test_busy_does_not_touch_sources_or_write(self):
        self.store.put(PREFIX+'writer-lock.json',encoded({'expires':self.now.timestamp()+60}))
        writes=self.store.requests['put']
        self.assertIn('writer active', self.plan(lambda _:self.fail())[0])
        self.assertEqual(self.store.requests['put'], writes)

    def test_ready_wait_and_retry_are_distinct(self):
        seen=[]
        def late(run):
            seen.append(prod.cycle_id(run))
        self.assertIsNone(self.plan(late)[1])
        self.assertEqual(seen,['2026111506','2026111500','2026111418','2026111412'])
        self.assertEqual(self.plan(lambda _:self.bundle)[1],self.bundle)
        self.store.put(self.prefix+'scheduler-attempt.json',encoded({'cycle':'2026111506','retry_after':self.now.timestamp()+60}))
        self.assertIsNone(self.plan(lambda _:self.bundle)[1])

    def test_new_commit_resets_the_backoff(self):
        attempt={'cycle':'2026111506','retry_after':self.now.timestamp()+3600,'hours':3,'processor_commit':'c'*40}
        self.store.put(self.prefix+'scheduler-attempt.json',encoded(attempt))
        with unittest.mock.patch.dict('os.environ',{'GITHUB_SHA':'d'*40}):
            self.assertEqual(self.plan(lambda _:self.bundle)[1],self.bundle)
            self.assertEqual(prod.retry_delay(attempt,'2026111506','d'*40),1)

    def test_same_commit_keeps_doubling_until_the_cap(self):
        self.assertEqual(prod.retry_delay({'cycle':'2026111506','hours':0},'2026111506','d'*40),1)
        self.assertEqual(prod.retry_delay({'cycle':'2026111506','hours':1,'processor_commit':'d'*40},'2026111506','d'*40),2)
        self.assertEqual(prod.retry_delay({'cycle':'2026111506','hours':6,'processor_commit':'d'*40},'2026111506','d'*40),2)
        self.assertEqual(prod.retry_delay({'cycle':'2026111418','hours':6,'processor_commit':'d'*40},'2026111506','d'*40),1)

    def test_backoff_from_another_commit_does_not_block(self):
        self.assertFalse(prod.backoff_applies({'processor_commit':'c'*40},'d'*40))
        self.assertTrue(prod.backoff_applies({},'d'*40))
        self.assertTrue(prod.backoff_applies({'processor_commit':'d'*40},'d'*40))

    def test_larger_queue_retries_interrupted_cycle_once(self):
        attempt = {'cycle':'2026111500', 'retry_after':self.now.timestamp()+3600}
        key = self.prefix+'scheduler-attempt.json'
        self.store.put(self.prefix+'available.json', encoded({'run_id':self.run_id,'complete':False}))
        self.store.put(key, encoded(attempt))
        def plan(limit):
            return prod.select_job(self.store, 'IFS', self.now, lambda _:self.bundle, limit)[1]
        self.assertIsNone(plan(1_000_000))
        self.assertEqual(plan(2_000_000), self.bundle)
        self.store.put(key, encoded({**attempt, 'queue_limit':2_000_000}))
        self.assertIsNone(plan(2_000_000))

    def test_resumes_first_incomplete_even_for_original_18z(self):
        self.store.put(self.prefix+'available.json',encoded({'run_id':'2026111418-'+'b'*12,'complete':False}))
        seen=[]
        self.plan(lambda run:seen.append(prod.cycle_id(run)) or self.bundle)
        self.assertEqual(seen,['2026111418'])

    def test_interrupted_cleanup_repairs_then_same_cycle_is_read_only(self):
        Publisher(self.store)
        times=[{'lead':lead} for lead in prod.LEADS]
        manifest={'run_id':self.run_id,'status':'complete','times':times}
        avail={'run_id':self.run_id,'complete':True,'times':times}
        for key,value in [('runs/'+self.run_id+'/manifest.json',manifest),('available.json',avail),('latest.json',manifest),
                          ('runs/2026111412-bbbbbbbbbbbb/F000/old',{}),('outside-runs.json',{})]:
            self.store.put(self.prefix+key,encoded(value))
        def fetch(run):
            self.assertEqual(prod.cycle_id(run),'2026111506')
            return None
        self.assertIsNone(self.plan(fetch)[1])
        self.assertIsNone(self.store.read_json(self.prefix+'runs/2026111412-bbbbbbbbbbbb/F000/old'))
        self.assertEqual(self.store.read_json(self.prefix+'outside-runs.json'),{})
        writes=self.store.requests['put']
        self.assertIsNone(self.plan(fetch)[1])
        self.assertEqual(writes,self.store.requests['put'])

    def test_resume_keeps_processor_while_new_cycle_uses_current(self):
        current = 'c' * 40
        old = 'b' * 40
        self.store.put(self.prefix+'available.json', encoded({'run_id': self.run_id, 'complete':False}))
        self.store.put(self.prefix+'runs/'+self.run_id+'/progress.json', encoded({'processor_commit': old}))
        self.assertEqual(prod.processor_revision(self.store,'2026111500',current),old)
        self.assertEqual(prod.processor_revision(self.store,'2026111512',current),current)

    def test_legacy_first_run_recovers_with_original_processor(self):
        self.store.put(self.prefix+'available.json', encoded({'run_id':'2026111418-b72254d378ed','complete':False}))
        self.assertEqual(prod.processor_revision(self.store,'2026111418','a'*40),
                         'b6340d697af566e3ffaf96f595c729c88bb698c7')

    def test_four_cycles_in_order_across_midnight(self):
        now = datetime(2026, 11, 16, 0, tzinfo=timezone.utc)
        runs = prod.candidate_runs(now, '2026111418', None)
        self.assertEqual([prod.cycle_id(run) for run in runs],
                         ['2026111500','2026111506','2026111512','2026111518','2026111600'])

    def test_oldest_ready_cycle_and_unfinished_cycle_take_priority(self):
        self.store.put(self.prefix+'latest.json', encoded({'run_id':'2026111418-'+'a'*12}))
        self.assertIn('2026111500', self.plan(lambda _:self.bundle)[0])
        self.assertIn('2026111506', self.plan(lambda run:self.bundle if run.hour==6 else None)[0])
        self.store.put(self.prefix+'available.json', encoded({'run_id':self.run_id,'complete':False}))
        self.assertIn('2026111500', self.plan(lambda _:self.bundle)[0])


    def test_four_day_upgrade_removes_obsolete_objects_once(self):
        Publisher(self.store)
        old = self.prefix+'runs/'+self.run_id+'/F000/old.pmtiles'
        self.store.put(old, b'old')
        self.store.put(self.prefix+'available.json', encoded({'run_id':self.run_id}))
        self.store.put(self.prefix+'scheduler-attempt.json', encoded({'retry_after':9999999999}))
        self.store.put(PREFIX+'budgets/rolling-operations.json', encoded({'preserve':True}))
        prod.upgrade_four_day_policy(self.store)
        self.assertIsNone(self.store.read_json(self.prefix+'available.json'))
        self.assertNotIn(old,self.store.list())
        self.assertEqual(self.store.read_json(PREFIX+'budgets/rolling-operations.json'),{'preserve':True})
        self.store.put(old,b'new')
        prod.upgrade_four_day_policy(self.store)
        self.assertIn(old,self.store.list())

    def test_four_day_upgrade_waits_for_active_writer(self):
        self.store.put(PREFIX+'writer-lock.json',encoded({'expires':datetime.now(timezone.utc).timestamp()+60}))
        before=self.store.requests['put']
        prod.upgrade_four_day_policy(self.store)
        self.assertEqual(before,self.store.requests['put'])

    def test_four_day_upgrade_rejects_unknown_owned_prefix(self):
        self.store.put(self.prefix+'owner.json',encoded({'protocol':'someone-else'}))
        with self.assertRaises(prod.SafetyStop):
            prod.upgrade_four_day_policy(self.store)

    def test_forecast_policy_has_33_times_and_finishes_at_96(self):
        self.assertEqual(len(prod.LEADS),33)
        self.assertEqual(prod.LEADS[-1],96)

    def test_processor_revision_reads_sharded_progress_file(self):
        current = 'c' * 40
        old = 'b' * 40
        self.store.put(self.prefix + 'available.json', encoded({'run_id': self.run_id, 'complete': False}))
        self.store.put(self.prefix + 'runs/' + self.run_id + '/progress-p0.json', encoded({'processor_commit': old}))
        self.assertEqual(prod.processor_revision(self.store, '2026111500', current), old)

    def test_cooling_down_older_cycle_does_not_starve_newer_ready_cycle(self):
        self.store.put(self.prefix + 'latest.json', encoded({'run_id': '2026111418-' + 'a' * 12}))
        self.store.put(self.prefix + 'available.json', encoded({'run_id': self.run_id, 'complete': False}))
        self.store.put(
            self.prefix + 'scheduler-attempt.json',
            encoded({'cycle': '2026111500', 'retry_after': self.now.timestamp() + 3600}),
        )
        message, bundle = self.plan(lambda _: self.bundle)
        self.assertEqual(bundle, self.bundle)
        self.assertIn('2026111506', message)

    def test_workflow_propagates_checked_processor_to_prepare_and_shards(self):
        workflow = (ROOT / '.github/workflows/produce-model.yml').read_text()
        self.assertIn('PROCESSOR: ${{ steps.inspect.outputs.processor }}', workflow)
        self.assertIn('processor: ${{ steps.prepare.outputs.processor }}', workflow)
        self.assertIn('git archive "$processor" | tar -x -C "$stage"', workflow)
        self.assertIn('REVISION: ${{ needs.prepare.outputs.processor }}', workflow)
        self.assertIn('PROCESSOR_COMMIT: ${{ needs.prepare.outputs.processor }}', workflow)
        self.assertIn('git rm -rf --ignore-unmatch scripts src', workflow)
        self.assertIn('git checkout "$REVISION" -- scripts src package.json package-lock.json requirements.txt', workflow)
        self.assertEqual(workflow.count('name: scheduled-metadata-${{ inputs.model }}'), 2)

    def test_model_slot_spans_prepare_shards_and_readback(self):
        caller = (ROOT / '.github/workflows/publish-models.yml').read_text()
        workflow = (ROOT / '.github/workflows/produce-model.yml').read_text()
        self.assertIn('group: forecast-publish-${{ matrix.model }}', caller)
        self.assertIn('cancel-in-progress: false', caller)
        self.assertIn('uses: ./.github/workflows/produce-model.yml', caller)
        self.assertIn('model: ${{ matrix.model }}', caller)
        self.assertIn('  workflow_call:', workflow)
        self.assertNotIn('  schedule:', workflow)
        self.assertIn('group: auto-weather-${{ inputs.model }}-${{ matrix.shard }}', workflow)
        self.assertIn('cancel-in-progress: false', workflow)
        self.assertIn('needs: [prepare, publish]', workflow)
        self.assertIn("if: steps.result.outputs.confirmed == 'true'", workflow)
        prepare_section = workflow.split('\n  prepare:\n', 1)[1].split('\n  publish:\n', 1)[0]
        self.assertLess(prepare_section.index('production.py check'),prepare_section.index('production.py begin'))
        match = re.search(r'^    timeout-minutes:\s*(\d+)\s*$', prepare_section, re.MULTILINE)
        self.assertIsNotNone(match)
        self.assertGreater(int(match.group(1)), 0)
        self.assertLess(int(match.group(1)), 55)

    def test_readback_refuses_partial_or_mismatched_indexes(self):
        times = [{'lead':lead} for lead in prod.LEADS]
        manifest = {'run_id':self.run_id,'status':'complete','times':times}
        available = {'run_id':self.run_id,'complete':True,'times':times}
        keys = {'available.json':available,'latest.json':manifest,'runs/'+self.run_id+'/manifest.json':manifest}
        for key, record in keys.items():
            self.store.put(self.prefix+key, encoded(record))
        def verified():
            return prod.verified_cycle(self.store,self.run_id[:10])
        self.assertTrue(verified())
        self.assertFalse(prod.verified_cycle(self.store,'2026111506'))
        for key, record in keys.items():
            for change in [{'times':times[:-1]}, {'times':times[:-1]+times[:1]},
                           {'run_id':self.run_id[:11]+'b'*12}]:
                self.store.put(self.prefix+key,encoded({**record,**change}))
                self.assertFalse(verified())
            self.store.put(self.prefix+key,encoded(record))

    def test_simultaneous_sources_recheck_after_model_slot(self):
        from threading import Barrier, Lock
        from concurrent.futures import ThreadPoolExecutor
        # Model the two GitHub callers released together, with the actual selector,
        # store, completion receipt and readback inside the model concurrency slot.
        Publisher(self.store)
        at = self.now.replace(hour=5)
        rendezvous, slot = Barrier(2), Lock()
        calls = []
        def produce(source):
            rendezvous.wait(timeout=5)
            with slot:
                _, bundle = prod.select_job(self.store,'IFS',at,lambda _: self.bundle)
                if bundle is None:
                    return 'current'
                calls.append(source)
                times=[{'lead':lead} for lead in prod.LEADS]
                manifest={'run_id':self.run_id,'status':'complete','times':times}
                for key, data in [('available.json',{'run_id':self.run_id,'complete':True,'times':times}),
                                  ('latest.json',manifest),('runs/'+self.run_id+'/manifest.json',manifest),
                                  ('scheduler-complete.json',{'run_id':self.run_id})]:
                    self.store.put(self.prefix+key,encoded(data))
                self.assertTrue(prod.verified_cycle(self.store, self.run_id[:10]))
                return 'published'
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(pool.map(produce,['dispatch','schedule']),['published','current'])
        self.assertEqual(len(calls),1)

    def test_mid_cycle_commit_switch_prepare_and_shard_restore_identical_tree(self):
        import subprocess, tempfile
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / 'repo'
            stage = Path(tmp) / 'stage'
            repo.mkdir()
            stage.mkdir()
            def git(*args):
                return subprocess.run(['git', *args], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()
            git('init')
            git('config', 'user.email', 'test@example.com')
            git('config', 'user.name', 'test')
            (repo / 'scripts').mkdir()
            (repo / 'src').mkdir()
            (repo / 'scripts' / 'batch.py').write_text('# --prepare-only\nprint("v1")\n')
            (repo / 'src' / 'a.mjs').write_text('export const v = 1;\n')
            (repo / 'package.json').write_text('{}\n')
            (repo / 'package-lock.json').write_text('{}\n')
            (repo / 'requirements.txt').write_text('\n')
            git('add', '.')
            git('commit', '-m', 'rev1')
            rev1 = git('rev-parse', 'HEAD')

            # 中途推送新提交：修改旧文件并新增 src/b.mjs
            (repo / 'src' / 'a.mjs').write_text('export const v = 2;\n')
            (repo / 'src' / 'b.mjs').write_text('export const extra = true;\n')
            git('add', '.')
            git('commit', '-m', 'rev2')
            rev2 = git('rev-parse', 'HEAD')

            # 1) prepare 使用 git archive 导出 rev1
            with subprocess.Popen(['git', 'archive', rev1], cwd=repo, stdout=subprocess.PIPE) as archive:
                subprocess.run(['tar', '-x', '-C', str(stage)], stdin=archive.stdout, check=True)
                self.assertEqual(archive.wait(), 0)
            self.assertEqual((stage / 'src' / 'a.mjs').read_text(), 'export const v = 1;\n')
            self.assertFalse((stage / 'src' / 'b.mjs').exists())

            # 2) 分片使用 git rm + git checkout 恢复 rev1（新增的 src/b.mjs 必须被清理）
            git('merge-base', '--is-ancestor', rev1, rev2)
            git('rm', '-rf', '--ignore-unmatch', 'scripts', 'src')
            git('checkout', rev1, '--', 'scripts', 'src', 'package.json', 'package-lock.json', 'requirements.txt')
            self.assertEqual((repo / 'src' / 'a.mjs').read_text(), 'export const v = 1;\n')
            self.assertFalse((repo / 'src' / 'b.mjs').exists())

    def test_unfinished_cycle_cooldown_uses_resumed_processor_commit(self):
        old_commit = 'a' * 40
        new_commit = 'b' * 40
        self.store.put(self.prefix + 'available.json', encoded({'run_id': self.run_id, 'complete': False}))
        self.store.put(
            self.prefix + 'runs/' + self.run_id + '/progress-p0.json',
            encoded({'processor_commit': old_commit}),
        )
        self.store.put(
            self.prefix + 'scheduler-attempt.json',
            encoded({
                'cycle': '2026111500',
                'processor_commit': old_commit,
                'retry_after': self.now.timestamp() + 3600,
                'hours': 1,
            }),
        )
        with unittest.mock.patch.dict('os.environ', {'GITHUB_SHA': new_commit}):
            message, bundle = self.plan(lambda run: self.bundle if prod.cycle_id(run) == '2026111500' else None)
            self.assertIsNone(bundle)
            self.assertEqual(message, 'retry cooling down: 2026111500')

    def run_scheduler_phase(self, phase, expected):
        output = Path(self.temp.name) / 'action-output'
        output.write_text('')
        with (unittest.mock.patch.dict(prod.os.environ, MODEL='IFS', EXPECTED_CYCLE=expected,
                TARGET_BUCKET='fake', TARGET_KEY='fake', TARGET_SECRET='fake', PROCESSOR_COMMIT='a'*40,
                RUNNER_TEMP=self.temp.name, GITHUB_OUTPUT=str(output),
                GITHUB_STEP_SUMMARY=str(output.with_suffix('.md'))),
              unittest.mock.patch.object(prod, 'model_store', return_value=self.store),
              unittest.mock.patch.object(prod, 'upgrade_four_day_policy'),
              unittest.mock.patch.object(prod, 'definition', return_value={}),
              unittest.mock.patch.object(prod, 'select_job', return_value=('no newer complete source', None)),
              unittest.mock.patch.object(sys, 'argv', ['production.py', phase])):
            prod.main()
        return dict(line.split('=',1) for line in output.read_text().splitlines())

    def test_noop_can_recover_a_lost_verification_but_never_a_partial_cycle(self):
        cycle = self.run_id[:10]
        row = dict(run_id=self.run_id, status='complete', times=[dict(lead=h) for h in prod.LEADS])
        self.store.put(self.prefix+'available.json', encoded(dict(row, complete=True)))
        self.store.put(self.prefix+'latest.json', encoded(row))
        self.assertNotIn('cycle', self.run_scheduler_phase('check', cycle))
        self.store.put(self.prefix+'runs/'+self.run_id+'/manifest.json', encoded(row))
        writes = self.store.requests['put']
        self.assertNotIn('cycle', self.run_scheduler_phase('check', '2026111506'))
        check = self.run_scheduler_phase('check', cycle)
        self.assertEqual(check['publish'], 'false')
        self.assertEqual(check['cycle'], cycle)
        self.assertEqual(self.run_scheduler_phase('verify', cycle)['confirmed'], 'true')
        self.store.put(self.prefix+'latest.json', encoded(dict(row, times=row['times'][:-1])))
        self.assertEqual(self.run_scheduler_phase('verify', cycle)['confirmed'], 'false')
        self.assertEqual(self.store.requests['put'], writes+1)

    def test_retry_deadline_output_matches_authoritative_attempt(self):
        (Path(self.temp.name)/'scheduled-metadata.json').write_text(
            '{"ecmwf_ifs025":{"reference_time":"2026-11-15T00:00Z"}}')
        for delay in (1,2):
            out = self.run_scheduler_phase('begin', self.run_id[:10])
            attempt = self.store.read_json(self.prefix+'scheduler-attempt.json')
            self.assertEqual(attempt['hours'], delay)
            self.assertEqual(int(out['retry_after']), attempt['retry_after'])
