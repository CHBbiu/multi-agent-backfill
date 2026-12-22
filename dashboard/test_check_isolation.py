"""A temporary check queue and local test client. No production jobs or remote calls."""
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
import tempfile
from threading import Event
import unittest
from unittest.mock import Mock,patch

from fastapi.testclient import TestClient

import agent_check
import backfill_rollout
import dashboard


class CheckIsolation(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path=Path(temp.name)/'checks.sqlite3'
        self.checks=agent_check.AgentChecks(self.path)
        self.enterContext(patch.object(backfill_rollout,'stage',return_value='cd'))
        self.submit=self.enterContext(patch.object(agent_check.AgentChecks,'_submit',side_effect=lambda job:job))
        self.job=dict(id='a'*32,source_type='rpa_C',table_name='orders',period='2026-12-20',job_code='orders')
        with patch.object(dashboard,'AgentChecks',return_value=self.checks):
            self.client=TestClient(dashboard.create_app(None),base_url='http://127.0.0.1:8765')
        self.addCleanup(self.client.close)

    def test_check_cannot_return_execution_or_discovery_for_same_table_and_ledger(self):
        for source in ('rpa_C','rpa_D'):
            job=dict(self.job,id=source,source_type=source)
            for ledger,make in ((None,self.checks.execution),(55,self.checks.discovery)):
                with self.subTest(source=source,ledger=ledger):
                    task=make(job,{'ledger_id':55})
                    key=(source,job['table_name'],job['period'])
                    self.assertIsNone(self.checks.latest(*key,ledger))
                    scope={'ledger_id':ledger} if ledger else None
                    first=self.checks.create(*key,['orders'],scope)
                    self.assertNotEqual(task['id'],first['id'])
                    second=agent_check.AgentChecks(self.path).create(*key,['orders'],scope)
                    self.assertEqual(first['id'],second['id'])
                    self.assertEqual(first['id'],self.checks.latest(*key,ledger)['id'])
        self.assertEqual(self.submit.call_count,4)

    def test_status_by_saved_production_id_cannot_launch_a_production_job(self):
        job=self.checks.execution(self.job,{'ledger_id':55})
        status=self.client.get('/api/backfill/agent-checks/'+job['id'])
        self.assertEqual(status.status_code,200)
        self.assertEqual(status.json()['id'],job['id'])
        self.submit.assert_not_called()
        self.checks.poll(job)
        self.submit.assert_called_once()
        self.assertTrue(json.loads(self.submit.call_args.args[0]['job_codes'])['execution'])

    def running(self,ledger=1,period='2026-12-19'):
        job=self.checks.create('rpa_D','orders',period,['task'],scope={'ledger_id':ledger})
        return self.checks._update(job['id'],'CHECKING','',session_id='s'+str(ledger),request_id='r'+str(ledger))

    def test_two_pages_and_background_share_one_read_of_the_same_original(self):
        first=self.running()
        entered,release=Event(),Event()
        def read(name,**kw):
            self.assertEqual(name,'read_session')
            self.assertEqual(kw['session_id'],'s1')
            entered.set()
            release.wait(4)
            return dict(result=dict(session_id='s1',status='idle',turns=1,queued=0,
                                    last_result=dict(result='late receipt')))
        remote=Mock()
        remote.tool.side_effect=read
        with patch.object(agent_check.AgentChecks,'_job_link',return_value=nullcontext(('rpa_D',remote))), \
                ThreadPoolExecutor(max_workers=3) as pool:
            work=pool.submit(agent_check.AgentChecks(self.path).watch_standalone)
            try:
                self.assertTrue(entered.wait(2))
                pages=[pool.submit(self.client.get,'/api/backfill/agent-checks/'+first['id']) for _ in range(2)]
                for page in pages:
                    self.assertEqual(page.result(timeout=2).json()['state'],'CHECKING')
            finally:
                release.set()
            work.result(timeout=2)
            self.assertEqual(self.checks.refresh(first)['state'],'DONE')
            self.assertEqual(self.checks.get(first['id'])['raw_receipt'],'late receipt')
        remote.tool.assert_called_once()

    def test_reused_id_with_changed_request_does_not_poll_stale_handle(self):
        old=self.running()
        self.checks._update(old['id'],'CHECKING','',session_id='new',request_id='other')
        with patch.object(agent_check.AgentChecks,'_job_link',side_effect=AssertionError('stale read')):
            self.assertEqual(self.checks.refresh(old)['request_id'],'other')

    def test_request_change_while_formatting_old_answer_cannot_finish_new_check(self):
        old=self.running()
        remote=Mock()
        remote.tool.return_value=dict(result=dict(session_id='s1',status='idle',turns=1,queued=0,
                                                   last_result=dict(result='previous')))
        def change(answer):
            self.checks._update(old['id'],'CHECKING','',session_id='new',request_id='other')
            return answer
        with patch.object(agent_check.AgentChecks,'_job_link',return_value=nullcontext(('rpa_D',remote))), \
                patch.object(agent_check,'limit_report',side_effect=change):
            current=self.checks.refresh(old)
        self.assertEqual(current['request_id'],'other')
        self.assertEqual(current['state'],'CHECKING')
        self.assertIsNone(current['raw_receipt'])

    def test_page_and_watcher_can_still_stop_original_once_at_90_minutes(self):
        entered,release=Event(),Event()
        remote=Mock()
        def read(name,**kw):
            self.assertEqual(kw['session_id'],'s1')
            if name=='stop_session':
                return dict(status='completed')
            if not entered.is_set():
                entered.set()
                release.wait(4)
            return dict(result=dict(session_id='s1',status='running',turns=1,queued=0))
        remote.tool.side_effect=read
        with patch('time.time',return_value=1800000000) as clock, \
                patch.object(agent_check.AgentChecks,'_job_link',return_value=nullcontext(('rpa_D',remote))), \
                ThreadPoolExecutor(max_workers=1) as pool:
            first=self.running()
            self.checks._budget(first,observed=True)
            clock.return_value+=5400
            page=pool.submit(self.checks.refresh,first)
            try:
                self.assertTrue(entered.wait(2))
                agent_check.AgentChecks(self.path).watch_standalone()
            finally:
                release.set()
            page.result(timeout=2)
            self.assertEqual([c.args[0] for c in remote.tool.call_args_list],
                             ['read_session','read_session','stop_session'])
            self.checks.refresh(first)
            self.assertEqual(sum(c.args[0]=='stop_session' for c in remote.tool.call_args_list),1)

    def test_new_handle_and_other_period_are_not_held_by_a_slow_page(self):
        old=self.running()
        next_day=self.running(ledger=1,period='2026-12-20')
        self.assertNotEqual(next_day['id'],old['id'])
        entered,release=Event(),Event()
        remote=Mock()
        def read(name,**kw):
            sid=kw['session_id']
            if sid=='s1' and not entered.is_set():
                entered.set()
                release.wait(4)
            return dict(result=dict(session_id=sid,status='idle',turns=1,queued=0,
                                   last_result=dict(result=sid)))
        remote.tool.side_effect=read
        with patch.object(agent_check.AgentChecks,'_job_link',return_value=nullcontext(('rpa_D',remote))), \
                ThreadPoolExecutor(max_workers=1) as pool:
            first=pool.submit(self.checks.refresh,old)
            try:
                self.assertTrue(entered.wait(2))
                self.assertEqual(self.checks.refresh(next_day)['state'],'DONE')
                changed=self.checks._update(old['id'],'CHECKING','',session_id='s-new',request_id='r-new')
                self.assertEqual(self.checks.refresh(changed)['state'],'DONE')
            finally:
                release.set()
            first.result(timeout=2)
        self.assertEqual(self.checks.get(old['id'])['raw_receipt'],'s-new')

    def test_rollout_off_and_all_use_the_configured_sources(self):
        job=dict(self.job,source_type='rpa_I')
        production=self.checks.execution(job,{'ledger_id':55})
        key=('rpa_I',job['table_name'],job['period'])
        self.assertEqual(self.checks.latest(*key)['id'],production['id'])
        with patch.object(backfill_rollout,'stage',return_value='all'):
            self.assertIsNone(self.checks.latest(*key))
            self.assertEqual(self.checks.refresh(production)['id'],production['id'])
        self.submit.assert_not_called()
