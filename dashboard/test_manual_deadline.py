import unittest
from pathlib import Path
import tempfile
from unittest.mock import patch,Mock
from contextlib import nullcontext
import agent_check
from agent_check import AgentChecks


class ManualClock(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path=Path(temp.name)/'checks.sqlite3'
        self.checks=AgentChecks(self.path)
        self.job=dict(id='job',source_type='rpa_C',table_name='t',period='2026-12-19',job_code='d')
        self.clock=self.enterContext(patch('time.time',return_value=1800000000))
        self.client=Mock()
        self.enterContext(patch.object(AgentChecks,'_job_link',return_value=nullcontext(('rpa_C',self.client))))

    def test_deadline_survives_check_execution_and_restart(self):
        job=self.checks.discovery(self.job,{'ledger_id':1})
        job=self.checks._update(job['id'],'CHECKING','',session_id='s1',request_id='req1')
        self.client.tool.return_value={'result':dict(session_id='s1',status='running',turns=1,queued=0)}
        self.checks.poll(job)
        self.clock.return_value+=5399
        checks=AgentChecks(self.path)
        run=checks.execution(self.job,{'ledger_id':1})
        run=checks._update(run['id'],'CHECKING','',session_id='s2',request_id='req2')
        self.client.tool.return_value={'result':dict(session_id='s2',status='running',turns=1,queued=0)}
        checks.poll(run)
        self.clock.return_value+=1
        checks.poll(run)
        checks.poll(run)
        stopped=[c for c in self.client.tool.call_args_list if c.args[0]=='stop_session']
        self.assertEqual(len(stopped),1)
        self.assertEqual(stopped[0].kwargs['session_id'],'s2')
        self.assertTrue(checks.tracking(run))

    def test_no_submit_after_wait_limit(self):
        run=self.checks.execution(self.job,{'ledger_id':1})
        self.clock.return_value+=1800
        with patch.object(self.checks,'_submit') as submit:
            self.checks.poll(run)
            submit.assert_not_called()
        self.assertTrue(self.checks.tracking(run))

    def test_expired_mismatched_turn_is_not_stopped(self):
        run=self.checks.execution(self.job,{'ledger_id':1})
        run=self.checks._update(run['id'],'CHECKING','',session_id='other',request_id='r')
        self.client.tool.return_value={'result':dict(session_id='other',status='running',turns=2,queued=0)}
        self.clock.return_value+=6000
        self.checks.poll(run)
        self.assertTrue(self.checks.tracking(run))
        self.assertEqual([c.args[0] for c in self.client.tool.call_args_list],['read_session'])
