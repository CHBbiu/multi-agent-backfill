"""Independent dashboard checks. Temporary local SQLite and a fake source only."""
import json
import tempfile
import unittest
from contextlib import closing, nullcontext
from pathlib import Path
from unittest.mock import Mock,patch
from uuid import uuid4

import agent_check as agent
import agent_backfill


class Standalone(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path=Path(temp.name)/'agent-checks.sqlite3'
        self.checks=agent.AgentChecks(self.path)
        self.t0=1800000000
        self.clock=self.enterContext(patch('time.time',return_value=self.t0))
        self.client=Mock()
        self.link=self.enterContext(patch.object(agent.AgentChecks,'_job_link',
                      return_value=nullcontext(('rpa_C',self.client))))
        self.submit=self.enterContext(patch.object(agent.AgentChecks,'_submit',side_effect=AssertionError))
        self.live=dict(session_id='s1',turns=1,queued=0,status='running')

    def seed(self,age=0,*,state='CHECKING',session='s1',request='r1',table='sample'):
        key=uuid4().hex
        with closing(self.checks._connect()) as db,db:
            db.execute("""INSERT INTO agent_check(id,source,table_name,period,job_codes,state,
                            receiver,session_id,request_id,created_at)
                      VALUES(?, 'rpa_C',?,'2026-12-03',?,?,'rpa_C',?,?,datetime(?,'unixepoch'))""",
                      (key,table,json.dumps(['job']),state,session,request,self.t0-age))
        return key

    def test_reopens_saved_independent_check_after_browser_closes(self):
        key=self.seed(age=17*86400)
        self.client.tool.return_value=dict(result=dict(self.live,status='idle',last_result=dict(result='已核实')))
        agent.AgentChecks(self.path).watch_standalone()
        self.assertEqual(self.checks.get(key)['state'],'DONE')
        self.assertEqual([c.args[0] for c in self.client.tool.call_args_list],['read_session'])

    def test_no_handle_cannot_trigger_a_second_submission_and_attention_survives_restart(self):
        for state in ('SUBMITTING','SUBMIT_UNKNOWN'):
            key=self.seed(86401,state=state,session=None,request=None,table=state)
            self.checks.poll(self.checks.get(key))
            self.checks.watch_standalone()
            self.assertEqual(self.checks.get(key)['state'],'ATTENTION')
            old=agent.AgentChecks(self.path).create('rpa_C',state,'2026-12-03',['job'])
            self.assertEqual(old['id'],key)
            self.assertEqual(old['state'],'ATTENTION')
            self.checks._update(key,'CHECKING','旧轮询')
            self.assertEqual(self.checks.get(key)['state'],'ATTENTION')
        self.link.assert_not_called()
        self.submit.assert_not_called()

    def test_queue_time_does_not_consume_execution_time(self):
        key=self.seed(age=600)
        self.client.tool.return_value=dict(result=dict(self.live,status='queued',queued=1))
        self.checks.watch_standalone()
        self.assertIn('10分钟',self.checks.get(key)['message'])
        self.clock.return_value+=1200
        self.checks.watch_standalone()
        self.assertTrue(self.checks.get(key)['message'].startswith('仅跟踪原核查'))
        self.clock.return_value+=600
        self.client.tool.return_value=dict(result=self.live)
        self.checks.watch_standalone()
        self.clock.return_value+=5399
        agent.AgentChecks(self.path).watch_standalone()
        self.assertNotIn('stop_session',[c.args[0] for c in self.client.tool.call_args_list])
        self.clock.return_value+=1
        self.client.tool.side_effect=[dict(result=self.live),dict(result=self.live),dict(status='completed')]
        self.checks.watch_standalone()
        self.assertEqual(self.client.tool.call_args.args[0],'stop_session')
        self.assertEqual(self.client.tool.call_args.kwargs['session_id'],'s1')

    def test_mismatched_turn_and_delayed_original_never_stop_user_work(self):
        key=self.seed()
        self.client.tool.return_value=dict(result=self.live)
        self.checks.watch_standalone()
        self.clock.return_value+=5400
        self.client.tool.side_effect=[dict(result=self.live),dict(result=dict(self.live,turns=2))]
        self.checks.watch_standalone()
        self.clock.return_value+=86400
        self.client.tool.side_effect=None
        self.client.tool.return_value=dict(result=dict(self.live,turns=2,status='idle',last_result=dict(result='other')))
        self.checks.watch_standalone()
        self.assertEqual(self.checks.get(key)['state'],'ATTENTION')
        self.assertEqual({c.args[0] for c in self.client.tool.call_args_list},{'read_session'})

    def test_manual_job_is_not_polled_by_the_independent_worker(self):
        job=dict(id='work',source_type='rpa_C',table_name='t',period='2026-12-03',job_code='task')
        for create in (self.checks.discovery,self.checks.execution):
            run=create(job,{'ledger_id':7})
            self.checks._update(run['id'],'CHECKING','',session_id='s1',request_id='r1')
        self.checks.watch_standalone()
        self.link.assert_not_called()

    def test_old_unreadable_work_cannot_monopolize_the_background_worker(self):
        old=self.seed(90000)
        recent=self.seed(600,session='s2',table='another')
        self.client.tool.side_effect=[TimeoutError(),dict(result=dict(self.live,session_id='s2',
                    status='idle',last_result=dict(result='ok')))]
        self.checks.watch_standalone()
        self.checks.watch_standalone()
        self.assertEqual(self.checks.get(old)['state'],'ATTENTION')
        self.assertEqual(self.checks.get(recent)['state'],'DONE')
        self.assertEqual(self.client.tool.call_count,2)

    def test_independent_loop_uses_existing_requests_only_and_exits_on_stop(self):
        key=self.seed(1801,state='SUBMIT_UNKNOWN',session=None)
        self.client.tool.return_value=dict(status='completed',id='r1',result=dict(session_id='s1'))
        stop=Mock()
        stop.is_set.side_effect=[False,True]
        agent_backfill._standalone_loop(self.checks,stop)
        self.assertEqual(self.client.tool.call_args.args[0],'request_status')
        self.assertEqual(self.checks.get(key)['session_id'],'s1')
        self.client.tool.return_value=dict(result=dict(self.live,status='queued',queued=1))
        self.checks.poll(self.checks.get(key))
        self.assertTrue(self.checks.get(key)['message'].startswith('仅跟踪原核查'))
        self.submit.assert_not_called()

    def test_mismatched_admission_cannot_be_attached_to_the_original(self):
        key=self.seed(1801,state='SUBMIT_UNKNOWN',session=None)
        self.client.tool.return_value=dict(status='completed',id='other',result=dict(session_id='other'))
        self.checks.watch_standalone()
        self.assertIsNone(self.checks.get(key)['session_id'])
        self.assertEqual(self.checks.get(key)['request_id'],'r1')
