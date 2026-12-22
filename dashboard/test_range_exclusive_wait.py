"""A multi-day source inquiry stays on one exclusive machine and one clock."""
import json
import unittest
from unittest.mock import patch

import backfill_rollout
import range_batch as batch
import test_range_batch
import unknown_agent
import unknown_dispatch as d


class ExclusiveWait(unittest.TestCase):
    def setUp(self):
        x=self.x=test_range_batch.DailyRanges()
        self.addCleanup(x.doCleanups)
        x.setUp()
        self.db=x.db
        self.stage=self.enterContext(patch.object(backfill_rollout,'stage',return_value='cd'))
        x.seed(14,'rpa_C','pdd_orders_refresh.shop','pdd_sales_order_detail',
               account_id=None,account_name='店 [pdd_shop]')
        self.original,=x.dispatch()
        self.assertTrue(self.original['h_parallel'])
        self.deadline=x.now+5400
        self.wait(self.original,1)

    def wait(self,req,turn):
        req.update(phase_receipt=dict(session='original',receiver=req['source'],request_id=f'ask{turn}'),
                   source_turn=dict(session_id='original',peer=req['source'],turns=turn))
        with self.db:
            d.task_budget.bind(self.db,1,dict(req=req,session='original',
                execution_watch=dict(ref=req['ref'],session='original',turn=turn,since=self.x.now)),self.x.now)
        self.x.finish(req,status='wait',reason_code='scheduled_task_running',started=False,
            reason='原定时作业仍在运行',scheduled_run_id='source-job',repair_used=False,needs_exclusive=turn==1,
            source_type=req['source'],job_code=req['scope']['job_code'],table=req['scope']['table'],
            account_id=req['scope']['account_id'],window_start=req['range_batch']['start'],
            window_end=req['range_batch']['end'],observation_only=True,activity='review_only')
        self.x.now=self.db.execute('SELECT max(due) FROM gap').fetchone()[0]+1

    def request(self):
        gap=self.db.execute('SELECT * FROM gap WHERE id=1').fetchone()
        last=self.db.execute('SELECT evidence FROM history WHERE gap_id=1 ORDER BY ended DESC LIMIT 1').fetchone()
        req=dict(self.original,previous=json.loads(last[0]),ref='next')
        for key in ('range_batch','h_parallel','source_turn','phase_receipt','task_deadline'):
            req.pop(key,None)
        return req,gap

    def plan(self):
        return batch.plan(self.db,*self.request(),self.x.now,True,d.overlaps_original_delivery)

    def test_two_waits_keep_fourteen_days_one_session_exclusive_and_original_deadline(self):
        for turn in (2,3):
            req,=self.x.dispatch()
            self.assertEqual(len(req.get('range_batch',{}).get('members',{})),14)
            self.assertFalse(req.get('h_parallel'))
            self.assertEqual(unknown_agent.owner_turn(req,'rpa_C')['turns'],turn-1)
            self.assertIn('scheduled_run_id',batch.instruction(req))
            self.wait(req,turn)
        self.assertEqual(self.db.execute('SELECT distinct deadline FROM task_clock').fetchall()[0][0],self.deadline)
        self.assertEqual(self.db.execute('SELECT count(*) FROM task_clock WHERE deadline=?',(self.deadline,)).fetchone()[0],14)
        self.assertEqual(self.x.states(),[('waiting',0)]*14)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_same_session_is_not_permission_to_merge_different_jobs_clocks_or_new_days(self):
        self.assertTrue(self.plan())
        changes=[
            ("UPDATE task_clock SET deadline=deadline+1 WHERE gap_id=2",()),
            ("DELETE FROM task_clock WHERE gap_id=2",()),
            ("UPDATE task_clock SET expired_at=? WHERE gap_id=2",(self.x.now,)),
            ("UPDATE gap SET attempts=3 WHERE id=2",()),
            ("UPDATE gap SET state='recovered' WHERE id=2",()),
            ("UPDATE gap SET state='blocked' WHERE id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.source_turn.turns',2) WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.phase_receipt.session','other') WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.result.ref','new') WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.result.scheduled_run_id','other') WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.result.started',1) WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.result.process_active',1) WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.result.account_name','other') WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.result.scheduled_run_id',NULL) WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.range_limit',1) WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.credential_pause',1) WHERE gap_id=2",()),
            ("UPDATE history SET evidence=json_set(evidence,'$.confirmed_defect',1) WHERE gap_id=2",()),
        ]
        for sql,args in changes:
            with self.subTest(sql=sql):
                self.db.execute('SAVEPOINT changed')
                try:
                    self.db.execute(sql,args)
                    self.assertIsNone(self.plan())
                    self.assertFalse(batch.pending_cohort(self.db,*self.request(),self.x.now))
                finally:
                    self.db.execute('ROLLBACK TO changed')
                    self.db.execute('RELEASE changed')

    def test_disable_or_expire_restores_old_admission(self):
        self.stage.return_value='off'
        self.assertIsNone(self.plan())
        self.stage.return_value='cd'
        self.x.now=self.deadline
        self.assertIsNone(self.plan())

    def test_g_remains_unchanged_until_enabled(self):
        x=self.x=test_range_batch.DailyRanges()
        self.addCleanup(x.doCleanups)
        x.setUp()
        self.db=x.db
        x.seed(3,'rpa_G','jd_trade_summary_daily.app','jd_trade_summary')
        self.original,=x.dispatch()
        self.wait(self.original,1)
        self.assertIsNone(self.plan())
        self.stage.return_value='all'
        req,=x.dispatch()
        self.assertFalse(req.get('h_parallel'))
        self.assertEqual(len(req['range_batch']['members']),3)

    def test_final_scheduled_receipt_still_requires_every_ledger(self):
        req,=self.x.dispatch()
        answer=self.x.reply(req)
        answer.update(started=False,scheduled_recovery=True,original_run_id='source-job',evidence='已核实每一天')
        answer.pop('run_id')
        missing=dict(answer,daily=dict(answer['daily']))
        missing['daily'].pop('2026-10-07')
        self.assertEqual(self.x.finish(req,**missing),'owner_audit')
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.x.finish(req,**answer)
        self.assertEqual(self.x.states(),[('closed',0)]*14)

    def test_short_wait_does_not_hold_a_day_after_a_sibling_has_recovered(self):
        with self.db:
            self.db.execute('UPDATE gap SET due=? WHERE id=3',(self.x.now+10,))
        self.assertIsNone(self.plan())
        self.assertTrue(batch.pending_cohort(self.db,*self.request(),self.x.now))
        self.assertEqual(self.x.dispatch(),[])
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE id=4")
        self.assertFalse(batch.pending_cohort(self.db,*self.request(),self.x.now))
        remaining,=self.x.dispatch()
        self.assertNotIn('range_batch',remaining)
        self.assertFalse(remaining.get('h_parallel'))

    def test_reuse_never_authorizes_a_parallel_slot_or_a_different_receiver(self):
        req,gap=self.request()
        for changes in (dict(h_parallel=True),dict(i_owner=dict(ordinary=0)),dict(phase='repair'),
                        dict(source='rpa_D'),dict(source='rpa_G'),dict(pilot=True),
                        dict(task_deadline=self.deadline+1),dict(_tracking_only=True)):
            with self.subTest(changes=changes):
                self.assertIsNone(batch.plan(self.db,dict(req,**changes),gap,self.x.now,True,d.overlaps_original_delivery))
