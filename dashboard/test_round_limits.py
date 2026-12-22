"""No real receiver, collector, login, queue or production database needed."""
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

import executor_policy
import unknown_agent as agent
import unknown_dispatch as dispatch
import task_budget
from deploy import deepseek_ai_link as harness
from deploy import i_ai_link as production


class OneRound(unittest.TestCase):
    def test_execution_and_check_share_limit(self):
        for phase in ('execute','check','repair','prepare_repair'):
            self.assertEqual(agent.local_timeout(phase),5400)
            self.assertEqual(dispatch.remote_timeout(phase),5400)
        for phase in ('audit','delivery_audit'):
            self.assertEqual(agent.local_timeout(phase),300)
            self.assertEqual(dispatch.remote_timeout(phase),300)
        self.assertEqual(task_budget.ADMISSION_TRACK,1800)
        self.assertEqual(task_budget.ADMISSION_REVIEW,600)
        self.assertIn('进度回报时间只用于查原单',executor_policy.RULE)

    def test_old_round_not_extended_by_local_start(self):
        with tempfile.TemporaryDirectory() as d:
            folder=Path(d)
            req=dict(ref='a'*32,phase='execute',task_deadline=4234,episode_until=8420)
            with patch.object(agent,'local_request',return_value={}) as local,patch.object(agent.time,'time',return_value=4000):
                agent.run_claimed_local(req,folder,None)
            self.assertEqual(local.call_args.args[-1],4234)

    def test_first_local_claim_does_not_time_out_after_30_minutes(self):
        with tempfile.TemporaryDirectory() as d:
            folder=Path(d)
            req=dict(ref='b'*32,phase='repair')
            with patch.object(agent,'local_request',return_value={}) as local:
                agent.run_claimed_local(req,folder,None)
            self.assertAlmostEqual(local.call_args.args[-1]-(folder/'claimed').stat().st_mtime,5400)

    def test_gateway_both_collectors_share_remaining_time(self):
        with tempfile.TemporaryDirectory() as d:
            tree=SimpleNamespace(run=unittest.mock.Mock(return_value=SimpleNamespace(stdout=b'OK {"status":"completed"}',returncode=0)))
            for script in ('api_pdd_bill.py','api_wechat_funds.py'):
                with patch.object(agent.time,'time',return_value=3000),patch.object(agent,'api_workdir',return_value=Path(d)):
                    agent.gateway_replay(dict(phase='execute',ref='fake'),dict(gateway_master=d,gateway=d),script,'OK ',tree=tree,deadline=7123)
                self.assertEqual(tree.run.call_args.kwargs['timeout'],4123)

    def test_i_publication_cannot_start_a_new_timer(self):
        with patch.object(production,'ProcessTree') as cls,patch.object(production.time,'monotonic',side_effect=[100,4197]):
            cls.return_value.run.return_value.returncode=0
            production.execute_original(dict(business_day='2026-12-20',job_code='dummy',account_id=1),Path('.'),['fake'],None,deadline=4200)
            self.assertEqual([call.kwargs['timeout'] for call in cls.return_value.run.call_args_list],[4100,3])

    def test_h_execution_including_legacy_launcher(self):
        with patch.object(harness.sys,'stdin') as stdin,patch.object(harness,'run_harness',return_value=(1,'')) as run,patch.object(harness,'finish'):
            stdin.read.return_value='local test'
            harness.run_turn('test','test','1800')
            self.assertEqual(run.call_args.kwargs['timeout'],5400)
        with patch.dict(harness.os.environ,DSH_PERMISSION_MODE='danger-full-access'),patch.object(harness.Path,'is_file',return_value=True),patch.object(harness,'run_harness',return_value=(1,'')) as run,patch.object(harness,'finish'):
            harness.run_taobao_native(dict(action='execute',ref='c'*32,ledger=123,protocol='rpa.h-taobao-affiliate.v1'))
            self.assertEqual(run.call_args.kwargs['timeout'],5400)
