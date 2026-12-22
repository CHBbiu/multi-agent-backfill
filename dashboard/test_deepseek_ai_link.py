import os
import json
import subprocess
import sys
import time
import unittest
from unittest.mock import patch

from deploy.deepseek_ai_link import DeepSeekHarness, run_harness, run_taobao_native, taobao_native_request, run_turn
from unknown_agent import instruction


class DeepSeekHarnessDeadline(unittest.TestCase):
    def test_native_session_is_persisted_and_used_for_followups(self):
        backend=object.__new__(DeepSeekHarness)
        backend.binary='dsh'
        backend.profile_patch='profile'
        backend.timeout=1800
        self.assertFalse(backend.preassigns_ids)
        command,_=backend.command(native_id='session-real',first_turn=False)
        self.assertIn('session-real',command)
        self.assertEqual(backend.native_id_from({'type':'bridge-final','harness_session':'session-real'}),'session-real')

    def test_timeout_preserves_partial_session_and_never_truncates_receipt(self):
        failure=subprocess.TimeoutExpired('dsh',1800,output='{"type":"session","sessionId":"session-real"}\n')
        with patch('deploy.deepseek_ai_link.sys.stdin') as stdin,patch('deploy.deepseek_ai_link.run_harness',side_effect=failure),patch('deploy.deepseek_ai_link.finish') as finish:
            stdin.read.return_value='prompt'
            run_turn('dsh','profile')
        self.assertEqual(finish.call_args.args[2],'session-real')
        answer='x'*6000
        output=json.dumps({'type':'session','sessionId':'session-real'})+'\n'+json.dumps({'type':'final','text':answer})
        with patch('deploy.deepseek_ai_link.sys.stdin') as stdin,patch('deploy.deepseek_ai_link.run_harness',return_value=(0,output)) as run,patch('deploy.deepseek_ai_link.finish') as finish:
            stdin.read.return_value='prompt'
            run_turn('dsh','profile')
        self.assertEqual(finish.call_args.args[1],answer)
        self.assertEqual(run.call_args.kwargs['timeout'],5400)

    def test_file_backed_stdin_and_stdout(self):
        code, output = run_harness([sys.executable, "-c", "print(input())"], "probe\n", timeout=5)
        self.assertEqual((code, output.strip()), (0, "probe"))

    @unittest.skipUnless(os.name == "nt", "Windows child handles outlive the launcher")
    def test_deadline_with_inherited_child_handles(self):
        command = (
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(12)']); "
            "time.sleep(20)"
        )
        start = time.monotonic()
        with self.assertRaises(subprocess.TimeoutExpired):
            run_harness([sys.executable, "-c", command], "", timeout=1)
        self.assertLess(time.monotonic() - start, 8)

    def test_native_request_requires_granted_caller_permissions(self):
        request = {"protocol": "rpa.h-taobao-affiliate.v1", "action": "execute",
                   "ledger": 360928, "ref": "a" * 32}
        prompt = DeepSeekHarness.prompt(json.dumps(request), "Read source rules.")
        self.assertEqual(taobao_native_request(prompt), request)
        self.assertIsNone(taobao_native_request(DeepSeekHarness.prompt("Ordinary prompt", "")))
        with patch.dict(os.environ, {"DSH_PERMISSION_MODE": "read-only"}):
            with patch("deploy.deepseek_ai_link.finish", return_value=1) as finish:
                with patch("deploy.deepseek_ai_link.run_harness") as worker:
                    self.assertEqual(run_taobao_native(request), 1)
                    self.assertFalse(finish.call_args.args[0])
                    worker.assert_not_called()

    def test_affiliate_check_runs_native_preview_without_write_flag(self):
        request = {"protocol": "rpa.h-taobao-affiliate.v1", "action": "check",
                   "ledger": 333299, "ref": "b" * 32}
        with (patch.dict(os.environ, {"DSH_PERMISSION_MODE": "danger-full-access"}),
              patch("deploy.deepseek_ai_link.Path.is_file", return_value=True),
              patch("deploy.deepseek_ai_link.run_harness", return_value=(0, '{"status":"ready"}\n')) as worker,
              patch("deploy.deepseek_ai_link.finish", return_value=0) as finish):
            run_taobao_native(request)

        command, prompt = worker.call_args.args
        self.assertEqual(command[2:], ["--ledger", "333299", "--ref", "b" * 32])
        self.assertEqual(prompt, "")
        self.assertTrue(finish.call_args.args[0])

    @patch('unknown_agent.config', return_value={})
    def test_affiliate_check_passes_matched_cases_to_the_read_only_preview(self, _config):
        cases = [{'case_id': 'f' * 32, 'notes': '## 现象\nattribution_incomplete:#\n'}]
        req = dict(source='rpa_H', phase='check', reason='ATTRIBUTION_INCOMPLETE:1/9', ref='a' * 32,
                   scope=dict(ledger_id=13, table='taobao_affiliate_order_detail',
                              job_code='taobao-affiliate-order-daily'), shared_solutions=cases)
        packet = json.loads(instruction(req))
        with (patch.dict(os.environ, {'DSH_PERMISSION_MODE': 'danger-full-access'}),
              patch('deploy.deepseek_ai_link.Path.is_file', return_value=True),
              patch('deploy.deepseek_ai_link.run_harness', return_value=(0, '{"status":"ready"}')) as worker,
              patch('deploy.deepseek_ai_link.finish', return_value=0)):
            run_taobao_native(packet)
        command, stdin = worker.call_args.args
        self.assertNotIn('--execute', command)
        self.assertIn('--shared-cases', command)
        self.assertEqual(json.loads(stdin), cases)
