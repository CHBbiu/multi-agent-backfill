"""Simulated source replies only. No production dispatch or writes."""
import json
import unittest
from unittest.mock import patch

import backfill_rollout
import test_timeout_queue
import unknown_dispatch as d


class ChangedEvidence(unittest.TestCase):
    def setUp(self):
        self.r=r=test_timeout_queue.Recovery()
        self.addCleanup(r.doCleanups)
        r.setUp()
        self.mode=self.enterContext(patch.object(backfill_rollout,'stage',return_value='cd'))

    def block(self,source='rpa_D',reason='login'):
        r=self.r
        a=(dict(status='failed',started=True,terminal=True,access_failure='login')
           if reason=='login' else dict(status='blocked',started=False,reason_code='historical_snapshot_unavailable'))
        r.seed(source,attempts=2 if reason=='login' else 0,last=dict(a,ref='first'))
        with r.db as db:
            db.execute("insert into history values ('second',1,'execute',?,?)",
                       (json.dumps(dict(result=dict(a,ref='second'))),r.t-1850))
            db.execute("update timeout_queue set original='second',status='waiting',updated=?,detail='原单已结束，阻碍未解除'",(r.t-40,))
        r.delta.update(status='wait',unblocked=False,permission_ok=False)

    def test_unchanged_login_no_remote_agent_even_after_restart(self):
        self.block()
        for elapsed in (0,330,1950):
            self.r.work(elapsed)
        self.r.remote.assert_not_called()
        self.assertEqual(self.r.status(),'waiting')
        self.assertEqual(self.r.db.execute("select attempts from gap").fetchone()[0],2)
        self.assertFalse(self.r.db.execute("select 1 from timeout_probe").fetchone())
        self.assertFalse(self.r.db.execute("select 1 from dispatch").fetchone())

    def test_new_source_success_allows_a_single_probe_not_a_production_launch(self):
        self.block(reason='snapshot')
        self.r.work()
        self.r.remote.assert_not_called()
        d.one.side_effect=lambda conn,sql,params: {'id':76} if 'reported_at>' in sql else None
        self.r.work(305)
        self.r.remote.assert_called_once()
        self.assertEqual(self.r.status(),'waiting')
        self.assertFalse(self.r.db.execute("select 1 from dispatch").fetchone())

    def test_other_job_cannot_move_the_login_watch_past_a_real_recovery(self):
        self.block()
        r=self.r
        r.work()
        with r.db as db:
            d.timeout_queue.update(db,[1],'waiting','同机任务忙',r.t+300,300,dict(busy_ids=['finished']))
            d.timeout_queue.sync(db,r.t+305,d.timeout_queue.work_days(r.t+305))
        from datetime import timedelta
        def changed(conn,sql,params):
            if 'reported_at>' in sql and params[-2] < params[-1]-timedelta(seconds=100):
                return {'id':76}
        d.one.side_effect=changed
        r.work(306)
        r.remote.assert_called_once()
        self.assertEqual(r.status(),'waiting')

    def test_first_observation_is_not_suppressed(self):
        self.block()
        with self.r.db:
            self.r.db.execute("delete from history where id='first'")
        self.r.work()
        self.r.remote.assert_called_once()

    def test_valid_appointment_cannot_be_hidden_by_earlier_login_failures(self):
        self.block()
        with self.r.db as db:
            db.execute("update timeout_queue set detail='已预约下一段安全空档，到点复查原单和资源'")
        self.r.work()
        self.r.remote.assert_called_once()

    def test_pending_download_only_suppresses_an_unchanged_scheduled_export(self):
        import test_range_batch
        seed=test_range_batch.DailyRanges()
        self.addCleanup(seed.doCleanups)
        seed.setUp()
        seed.seed(1,'rpa_C','alimama_reports.shop','alimama_universal_campaign_data',
                  reason='run_id=jobA;Timeout 180000ms while waiting for event "download"')
        for _ in range(2):
            req,=seed.dispatch()
            seed.finish(req,status='wait',started=False,observation_only=True,activity='review_only',
                        scheduled_run_id='jobA',scheduled_export_pending=True,ledger_id=1,source_type='rpa_C',
                        reason='已导出，下载待核实',production_unchanged=True)
            seed.now=seed.db.execute('select due from gap').fetchone()[0]+1
        self.assertFalse(seed.dispatch())
        self.assertEqual(seed.states(),[('waiting',0)])
        seed.rows[1]['reason']='run_id=jobB;Timeout 180000ms while waiting for event "download"'
        seed.now+=301
        self.assertEqual(len(seed.dispatch()),1)

    def test_local_dispatch_stays_unchanged_until_rollout(self):
        self.block('api')
        self.r.work()
        self.r.local.assert_called_once()
        self.mode.return_value='all'
        self.r.work(1810)
        self.r.local.assert_called_once()

    def test_after_two_waits_read_the_existing_schedule_instead_of_dispatching_all_days_again(self):
        import test_range_exclusive_wait as fixture
        seed=fixture.ExclusiveWait()
        self.addCleanup(seed.doCleanups)
        seed.setUp()
        x=seed.x
        req,=x.dispatch()
        seed.wait(req,2)
        for row in x.rows.values():
            row['reason']='run_id=source-job;task_running'
        self.assertEqual(len(x.dispatch()),0)
        self.assertEqual(x.states(),[('waiting',0)]*14)
        for row in x.rows.values():
            row['reason']='run_id=source-job;failed'
        x.now+=310
        req,=x.dispatch()
        self.assertEqual(len(req['range_batch']['members']),14)

    def test_a_partial_checkpoint_cannot_be_reopened_by_rechecking_one_day(self):
        import test_order_checkpoint as fixtures
        unit=fixtures.PartialRange()
        self.addCleanup(unit.doCleanups)
        unit.setUp()
        unit.run_packet()
        unit.clock.return_value=unit.end+1900
        with unit.db as db:
            db.execute("UPDATE gap SET state='recovered' WHERE id>1")
            db.execute("UPDATE timeout_queue SET status='waiting' WHERE gap_id=1")
        with patch.object(d.timeout_queue,'check',return_value=None),patch.object(d,'remote_poll',return_value=None) as send:
            d.timeout_queue.work(db,None,'rpa_C',d)
        send.assert_not_called()
        self.assertEqual(tuple(db.execute("select state,attempts from gap where id=1").fetchone()),('timed_out',1))
        self.assertFalse(db.execute("select 1 from timeout_probe").fetchone())
