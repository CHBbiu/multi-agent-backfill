import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import venv
from pathlib import Path
from unittest.mock import patch

import local_process
import unknown_agent as agent


class LocalProcessTest(unittest.TestCase):
    def test_legacy_uncertain_result_and_dead_wrapper_do_not_prove_stop(self):
        ref = 'a' * 32
        request = {'ref': ref, 'phase': 'execute'}
        with tempfile.TemporaryDirectory() as temp, patch.object(agent, 'RUNTIME', Path(temp)):
            folder = Path(temp)/'jobs'/ref
            folder.mkdir(parents=True)
            (folder/'claimed').write_text('4294967294')
            self.assertFalse(agent.local_runner_stopped(ref))
            (folder/'result.json').write_text(json.dumps({'status': 'uncertain'}), encoding='utf-8')
            self.assertFalse(agent.local_runner_stopped(ref))

    def test_legacy_receipt_without_claim_does_not_allow_expiry_to_prove_stop(self):
        ref = 'c' * 32
        request = {'ref': ref, 'phase': 'execute'}
        with tempfile.TemporaryDirectory() as temp, patch.object(agent, 'RUNTIME', Path(temp)):
            folder = Path(temp)/'jobs'/ref
            folder.mkdir(parents=True)
            (folder/'result.json').write_text(json.dumps({'status': 'uncertain'}), encoding='utf-8')
            self.assertEqual(agent.local_poll(request, deadline=0)['status'], 'uncertain')
            self.assertFalse(agent.local_runner_stopped(ref))

    def test_late_wrapper_never_checks_or_starts_the_job(self):
        ref = 'e' * 32
        request = {'ref': ref, 'phase': 'execute'}
        with (tempfile.TemporaryDirectory() as temp, patch.object(agent, 'RUNTIME', Path(temp)),
              patch.object(agent, 'config') as config):
            folder = Path(temp)/'jobs'/ref
            folder.mkdir(parents=True)
            (folder/'request.json').write_text(json.dumps(request), encoding='utf-8')
            agent.local_run(ref, deadline=0)
            config.assert_not_called()
            self.assertTrue(agent.local_runner_stopped(ref))
            self.assertEqual(agent.local_poll(request)['status'], 'uncertain')

    @staticmethod
    def make_late_writer(workdir):
        (workdir/'child.py').write_text(
            'import time\nfrom pathlib import Path\n'
            'Path("ready").touch()\n'
            'for _ in range(400):\n'
            '    if Path("write-now").exists():\n'
            '        Path("late-side-effect").touch()\n'
            '        break\n'
            '    time.sleep(0.01)\n', encoding='utf-8')

    @unittest.skipUnless(os.name == 'nt', 'Windows production runner')
    def test_codex_timeout_stops_child_before_report(self):
        ref = 'b' * 32
        request = {'ref': ref, 'phase': 'execute', 'source': 'api', 'scope': {'table': 'inert'}}
        with tempfile.TemporaryDirectory() as temp, patch.object(agent, 'RUNTIME', Path(temp)):
            root = Path(temp)
            folder = root/'jobs'/ref
            folder.mkdir(parents=True)
            (folder/'request.json').write_text(json.dumps(request), encoding='utf-8')
            cfg = {'api_project': temp, 'codex': sys.executable, 'gateway_master': temp, 'gateway': temp}
            workdir = agent.api_workdir(cfg, 'execute', ref)
            workdir.mkdir(parents=True)
            (workdir/'exec').write_text(
                'import subprocess, sys, time\n'
                'subprocess.Popen([sys.executable, "child.py"], stdin=subprocess.DEVNULL)\n'
                'time.sleep(60)\n', encoding='utf-8')
            self.make_late_writer(workdir)
            with (patch.object(agent, 'config', return_value=cfg),
                  patch.object(agent, 'instruction', return_value='inert test'),
                  patch.object(agent, 'local_timeout', return_value=1),
                  patch('api_mysql.database_facts', return_value={'scope_reserved': True})):
                agent.local_run(ref)
            self.assertTrue((workdir/'ready').exists(), 'the real nested child was never started')
            (workdir/'write-now').touch()
            time.sleep(0.3)
            self.assertFalse((workdir/'late-side-effect').exists())
            self.assertEqual(agent.local_poll(request)['status'], 'uncertain')
            self.assertTrue(agent.local_runner_stopped(ref))

    @unittest.skipUnless(os.name == 'nt', 'Windows production runner')
    def test_gateway_receipt_cannot_finish_before_nested_child_stops(self):
        ref = 'd' * 32
        request = {'ref': ref, 'phase': 'execute', 'source': 'api',
                   'scope': {'table': 'pdd_fund_bill', 'job_code': 'order.financial-bills.daily.v1'}}
        with tempfile.TemporaryDirectory() as temp, patch.object(agent, 'RUNTIME', Path(temp)):
            root = Path(temp)
            folder = root/'jobs'/ref
            folder.mkdir(parents=True)
            (folder/'request.json').write_text(json.dumps(request), encoding='utf-8')
            venv.create(root/'gateway'/'.venv', with_pip=False)
            cfg = {'api_project': temp, 'codex': sys.executable, 'gateway_master': temp,
                   'gateway': str(root/'gateway')}
            workdir = agent.api_workdir(cfg, 'execute', ref)
            workdir.mkdir(parents=True)
            (root/'api_pdd_bill.py').write_text(
                'import json, subprocess, sys\n'
                'request = json.load(sys.stdin)\n'
                'assert request["scope"]["table"] == "pdd_fund_bill"\n'
                'subprocess.Popen([sys.executable, "child.py"], stdin=subprocess.DEVNULL,\n'
                '                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n'
                'print("PDD_RECEIPT "+json.dumps({"status": "completed", "started": True,\n'
                '                                 "terminal": True, "run_id": "inert-test"}))\n', encoding='utf-8')
            self.make_late_writer(workdir)
            with (patch.object(agent, 'ROOT', root), patch.object(agent, 'config', return_value=cfg),
                  patch.object(agent, 'instruction', return_value='inert test'),
                  patch('api_mysql.database_facts', return_value={'scope_reserved': True})):
                agent.local_run(ref, deadline=time.time()+1.5)
            self.assertTrue((workdir/'ready').exists(), 'the real nested child was never started')
            (workdir/'write-now').touch()
            time.sleep(0.3)
            self.assertFalse((workdir/'late-side-effect').exists())
            self.assertEqual(agent.local_poll(request)['status'], 'uncertain')
            self.assertTrue(agent.local_runner_stopped(ref))

    @unittest.skipUnless(os.name == 'nt', 'Windows production runner')
    def test_abrupt_supervisor_exit_terminates_its_job(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_late_writer(root)
            env = dict(os.environ, PYTHONPATH=str(Path(agent.__file__).parent))
            code = ('import sys; from local_process import ProcessTree; '
                    'ProcessTree().run([sys.executable, "child.py"], cwd=".", timeout=45)')
            supervisor = subprocess.Popen([sys.executable, '-c', code], cwd=root, env=env,
                                          creationflags=subprocess.CREATE_NO_WINDOW)
            try:
                deadline = time.monotonic()+5
                while not (root/'ready').exists() and supervisor.poll() is None and time.monotonic()<deadline:
                    time.sleep(0.02)
                self.assertTrue((root/'ready').exists(), 'supervisor never launched the child')
            finally:
                supervisor.kill()
                supervisor.wait(timeout=5)
            (root/'write-now').touch()
            time.sleep(0.3)
            self.assertFalse((root/'late-side-effect').exists())

    @unittest.skipUnless(os.name == 'nt', 'Windows production runner')
    def test_os_rejection_prevents_command_from_running(self):
        tree = local_process.ProcessTree()
        with tempfile.TemporaryDirectory() as temp, patch.object(local_process, '_assign_process', return_value=0):
            command = [sys.executable, '-c', 'from pathlib import Path; Path("ran").touch()']
            with self.assertRaises(OSError):
                tree.run(command, cwd=temp, timeout=1)
            self.assertTrue(tree.stopped)
            self.assertFalse((Path(temp)/'ran').exists())
