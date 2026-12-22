"""Private AgentChecks database plus a simulated production job queue."""
from contextlib import closing
import json
import unittest
from threading import Event
from unittest.mock import Mock, patch

import agent_backfill as queue
import test_manual_deadline as fixture
from agent_check import AgentChecks


class ManualTracking(unittest.TestCase):
    def setUp(self):
        fixture.ManualClock.setUp(self)
        self.job.update(state='AGENT_REVIEW',account_id=11,account_name='shop',state_age=3500,
                        queue_age=7200,recheck_empty=False,
                        native_spec=json.dumps(dict(plan=dict(ledger_id=42),ledger_id=42)))
        self.db=Mock()
        self.sql=self.enterContext(patch.object(queue,'execute'))
        self.save=self.enterContext(patch.object(queue,'update_job'))
        self.evidence=self.enterContext(patch.object(queue,'evidence',return_value=(None,0)))
        self.scope=self.enterContext(patch.object(queue,'checked_scope',side_effect=AssertionError('re-submitted')))
        self.review=self.enterContext(patch.object(self.checks,'review_failure',side_effect=AssertionError('new AI turn')))

    def marker(self):
        self.assertTrue(self.sql.called)
        _,sql,args=self.sql.call_args.args
        self.assertIn("AGENT_TRACKING",sql)
        self.assertIn('active=1',sql)
        self.assertIn('JSON_SET',sql)
        return json.loads(args[1])

    def test_missing_review_receipt_never_launches_new_job_or_claims_success(self):
        queue.dispatch_job(self.db,self.checks,self.job)
        m=self.marker()
        self.assertEqual(m['ref'],self.job['id'])
        self.assertEqual(m['scope']['account_id'],11)
        self.assertFalse(m['no_inflight'])
        self.save.assert_not_called()
        self.client.tool.assert_not_called()

    def test_running_at_deadline_only_stops_original_then_reads_late_receipt(self):
        self.job['state']='AGENT_RUNNING'
        saved=self.checks.execution(self.job,dict(ledger_id=42,ref=self.job['id']))
        self.checks._update(saved['id'],'CHECKING','',session_id='s',request_id='r')
        self.client.tool.return_value={'result':dict(status='running',turns=1,queued=0,session_id='s')}
        start=self.clock.return_value
        queue.dispatch_job(self.db,self.checks,self.job)
        self.clock.return_value+=5400
        self.client.tool.reset_mock()
        queue.dispatch_job(self.db,self.checks,self.job)
        self.assertEqual([c.args[0] for c in self.client.tool.call_args_list],
                         ['read_session','read_session','stop_session'])
        m=self.marker()
        self.assertEqual(m['since'],start)
        self.job.update(state='AGENT_TRACKING',native_spec=json.dumps(dict(plan=dict(ledger_id=42),manual_tracking=m)))
        self.client.tool.return_value={'result':dict(status='idle',turns=1,queued=0,session_id='s',
                                         last_result=dict(result='{"status":"completed","task_id":"one"}'))}
        self.evidence.return_value=(('FILLED','已补齐',27),27)
        queue.dispatch_job(self.db,self.checks,self.job)
        self.assertEqual(self.save.call_args.args[2],'FILLED')
        self.assertTrue(self.save.call_args.kwargs['receipt_verified'])

    def test_legacy_execution_without_clock_inherits_earlier_discovery_after_restart(self):
        check=self.checks.discovery(self.job,dict(ledger_id=42))
        self.client.tool.return_value={'result':dict(status='running',turns=1,queued=0,session_id='original')}
        self.checks.poll(self.checks._update(check['id'],'CHECKING','',session_id='original',request_id='q'))
        self.clock.return_value+=5399
        execution=self.checks.execution(self.job,dict(ledger_id=42,ref=self.job['id']))
        with closing(self.checks._connect()) as conn,conn:
            conn.execute('DELETE FROM manual_clock WHERE id=?',(execution['id'],))
            conn.execute("UPDATE agent_check SET created_at=datetime(?,'unixepoch') WHERE id=?",
                         (self.clock.return_value,execution['id']))
        checks=AgentChecks(self.path)
        old=checks.execution_receipt(self.job['id'])
        self.assertFalse(checks.tracking(old))
        self.clock.return_value+=1
        self.assertTrue(checks.tracking(old))
        self.assertEqual(checks.manual_since(old),self.clock.return_value-5400)

    def test_manual_attention_does_not_resubmit_a_lost_acknowledgment(self):
        run=self.checks.execution(self.job,dict(ledger_id=42,ref=self.job['id']))
        self.checks._update(run['id'],'SUBMIT_UNKNOWN','')
        self.clock.return_value+=86401
        with patch.object(self.checks,'_submit',side_effect=AssertionError('duplicate')):
            queue.dispatch_job(self.db,self.checks,self.job)
        m=self.marker()
        self.assertTrue(m['attention'])
        self.assertFalse(m['no_inflight'])
        self.save.assert_not_called()

    def test_missing_execution_record_after_restart_does_not_start_a_stale_queue_job(self):
        self.job.update(state='AGENT_QUEUED')
        queue.dispatch_job(self.db,self.checks,self.job)
        self.assertFalse(self.marker()['no_inflight'])
        self.client.tool.assert_not_called()

    def test_confirmed_not_submitted_retires_only_original(self):
        run=self.checks.execution(self.job,dict(ledger_id=42,ref=self.job['id']))
        self.checks._update(run['id'],'DONE',json.dumps(dict(status='not_submitted',task_id=self.job['id'])))
        self.clock.return_value+=1900
        queue.dispatch_job(self.db,self.checks,self.job)
        self.assertEqual(self.save.call_args.args[2],'AGENT_BLOCKED')
        self.client.tool.assert_not_called()

    def test_no_success_when_process_active_or_wrong_task(self):
        run=self.checks.execution(self.job,dict(ledger_id=42,ref=self.job['id']))
        self.checks._update(run['id'],'DONE',json.dumps(dict(status='completed',process_active=True)))
        self.evidence.return_value=(('FILLED','已补齐',27),27)
        self.clock.return_value+=1900
        queue.dispatch_job(self.db,self.checks,self.job)
        self.assertFalse(self.marker()['no_inflight'])
        self.save.assert_not_called()

    def test_slow_old_tracker_cannot_delay_next_queue_poll_or_duplicate_reads(self):
        entered,release,done=Event(),Event(),Event()
        stop=Mock(is_set=done.is_set,wait=lambda _:entered.wait(1))
        tracker=dict(self.job,state='AGENT_TRACKING')
        live=dict(self.job,id='new',state='AGENT_QUEUED')
        calls=[]
        def work(db,checks,job):
            if job['id']=='new':
                calls.append(('new',not release.is_set()))
                release.set()
                done.set()
            else:
                calls.append(('old',True))
                entered.set()
                release.wait(.6)
                release.set()
        with patch.object(queue,'dispatch_job',side_effect=work),patch.object(queue,'connect',return_value=Mock()), \
                patch.object(queue,'query',side_effect=[[tracker],[tracker,live]]):
            queue.run_queue(None,None,self.checks,stop)
        self.assertEqual(calls,[('old',True),('new',True)])
