import json
import sys
from types import SimpleNamespace
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from tools import agent_quota_watch as uu


DEVICE = dict(deviceId='d123', deviceName='desk', isOnline=True)
NAME = 'bfRead0123456789ab'
ITEM = dict(DEVICE, name=NAME, createdAt='2026-12-22T01:00:00Z', shell='powershell')
OTHER = dict(ITEM, name=NAME + 'x')


def answer(code=0, **data):
    return CompletedProcess([], code, json.dumps(dict(success=not code, data=data)))


def listing(*items):
    return answer(items=items, total=len(items))


class QuotaMapping(unittest.TestCase):
    def test_uses_uu_display_name_but_checks_windows_host(self):
        import hashlib
        from dashboard import uu_fallback
        for agent, (host, executor) in uu.DEVICES.items():
            source = 'rpa_' + agent
            device = dict(DEVICE, deviceName=source)
            with self.subTest(agent=agent), patch.dict(uu_fallback.DEVICE_DIGESTS,
                    {source: hashlib.sha256(DEVICE['deviceId'].encode()).hexdigest()}), \
                    patch.object(uu, 'terminal_json', return_value={'host': host}) as terminal:
                for bad in ([dict(device, deviceName=host)], [device, device],
                            [dict(device, deviceId='unknown')], [dict(device, isOnline=False)]):
                    self.assertIn('error', uu.check_device('uu', host, executor, bad))
                terminal.assert_not_called()
                self.assertEqual(uu.check_device('uu', host, executor, [device]), {'host': host})
                self.assertEqual(terminal.call_args.args[1], device)
                self.assertIn("-ExpectedHost '" + host + "'", terminal.call_args.args[3])


class Cleanup(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.enterContext(patch.object(uu, 'CLOSE_QUEUE', self.path))
        self.enterContext(patch.object(uu, 'sleep'))
        self.run_cli = self.enterContext(patch.object(uu, 'run_command'))

    def commands(self):
        return [call.args[0][4:] for call in self.run_cli.call_args_list]

    def test_kill_success_is_not_enough(self):
        self.run_cli.side_effect = [answer(), listing(ITEM, OTHER), answer(), listing(OTHER)]
        self.assertTrue(uu.close_terminal('uu', DEVICE, NAME))
        self.assertEqual(self.commands(), [['kill', NAME, '--json'], ['ls', '--json']] * 2)
        self.assertFalse(list(self.path.iterdir()))

    def test_lost_kill_response_but_verified_absent(self):
        for err in (TimeoutExpired('kill', 20), answer(105)):
            self.run_cli.side_effect = [err, listing()]
            self.assertTrue(uu.close_terminal('uu', DEVICE, NAME))
            self.assertEqual(self.commands()[-1], ['ls', '--json'])

    def test_bad_list_retries_read_only(self):
        for bad in (answer(105), answer(), answer(items=[], total=1),
                    listing(dict(ITEM, deviceId='another')), listing({}),
                    CompletedProcess([], 0, 'not JSON'), TimeoutExpired('ls', 20)):
            self.run_cli.side_effect = [answer(), bad, listing()]
            self.assertTrue(uu.close_terminal('uu', DEVICE, NAME))
            self.assertEqual(self.commands()[-2:], [['ls', '--json']] * 2)

    def test_still_present_is_queued_and_only_original_retried(self):
        self.run_cli.side_effect = [answer(), listing(ITEM)] * 2
        self.assertFalse(uu.close_terminal('uu', DEVICE, NAME))
        self.assertEqual(len(list(self.path.glob('*.json'))), 1)
        self.run_cli.reset_mock()
        uu.retry_terminal_closes('uu', [dict(DEVICE, deviceId='other')])
        self.run_cli.assert_not_called()
        self.run_cli.side_effect = [listing(ITEM, OTHER), answer(), listing(OTHER)]
        uu.retry_terminal_closes('uu', [DEVICE])
        self.assertEqual(self.commands(), [['ls', '--json'], ['kill', NAME, '--json'], ['ls', '--json']])
        self.assertFalse(list(self.path.iterdir()))

    def test_reused_name_does_not_get_killed(self):
        replacement = dict(ITEM, createdAt='2026-12-22T03:00:00Z')
        self.run_cli.side_effect = [answer(), listing(ITEM), answer(), listing(ITEM)]
        self.assertFalse(uu.close_terminal('uu', DEVICE, NAME))
        self.run_cli.reset_mock()
        self.run_cli.side_effect = [listing(replacement)]
        uu.retry_terminal_closes('uu', [DEVICE])
        self.assertEqual(self.commands(), [['ls', '--json']])

    def test_incomplete_lists_stay_pending_until_next_confirmed_read(self):
        self.run_cli.side_effect = [answer(), answer(105), answer(105), answer(105)]
        self.assertFalse(uu.close_terminal('uu', DEVICE, NAME))
        self.assertEqual(self.commands().count(['kill', NAME, '--json']), 1)
        self.run_cli.reset_mock()
        self.run_cli.side_effect = [listing(OTHER)]
        uu.retry_terminal_closes('uu', [DEVICE])
        self.assertEqual(self.commands(), [['ls', '--json']])
        self.assertFalse(list(self.path.iterdir()))

    def test_sweeper_skips_live_cleanup(self):
        rec = dict(DEVICE, session=NAME, retryAfter=uu.time() + 200)
        (self.path / (NAME+'.json')).write_text(json.dumps(rec))
        uu.retry_terminal_closes('uu', [DEVICE])
        self.run_cli.assert_not_called()

    def test_scheduled_tick_rechecks_even_without_backfill(self):
        self.enterContext(patch.object(sys, 'path', [str(uu.ROOT / 'dashboard'), *sys.path]))
        import uu_fallback as worker
        self.enterContext(patch.object(worker, 'OUT', self.path / 'watch'))
        self.enterContext(patch.object(worker.sqlite3, 'connect', return_value=Mock()))
        self.enterContext(patch.object(worker, 'candidates', return_value=[]))
        self.enterContext(patch.object(uu, 'device_inventory', return_value=[DEVICE]))
        self.enterContext(patch.object(worker.logging, 'basicConfig'))
        rec = dict(DEVICE, session=NAME, createdAt=ITEM['createdAt'], retryAfter=0)
        path = self.path / (NAME + '.json')
        path.write_text(json.dumps(rec))
        self.run_cli.side_effect = [listing(ITEM), answer(), listing()]
        worker.run()
        self.assertFalse(path.exists())
        self.assertEqual(self.commands(), [['ls', '--json'], ['kill', NAME, '--json'], ['ls', '--json']])

    def fake_terminal(self, received):
        process = Mock()
        output = ['PS C:\\Users\\admin>']
        if received:
            output.append('Q0123456789ab:0:e30=:\nQ0123456789ab!1!')
        process.read.side_effect = [*output, EOFError()]
        lib = SimpleNamespace(Backend=Mock(), PtyProcess=Mock())
        lib.PtyProcess.spawn.return_value = process
        self.enterContext(patch.dict(sys.modules, {'winpty': lib}))
        self.enterContext(patch.object(uu, 'uuid4', return_value=SimpleNamespace(hex='0123456789ab')))
        return process

    def test_real_wrapper_does_not_return_success_if_close_unconfirmed(self):
        proc = self.fake_terminal(True)
        self.run_cli.side_effect = [answer(), listing(ITEM)] * 2
        with self.assertRaisesRegex(RuntimeError, 'closure unconfirmed'):
            uu.terminal_json('uu', DEVICE, 'probe', session_prefix='bfRead')
        proc.close.assert_called_once()
        self.assertTrue((self.path / (NAME + '.json')).exists())

    def test_original_execution_with_unknown_result_is_preserved(self):
        proc = self.fake_terminal(False)
        with self.assertRaises(TimeoutError):
            uu.terminal_json('uu', DEVICE, 'execute', keep_pending=True, session_prefix='j-uu-')
        proc.write.assert_called_once()
        self.run_cli.assert_not_called()
        self.assertFalse(list(self.path.iterdir()))

    def test_received_business_receipt_survives_unconfirmed_close(self):
        self.fake_terminal(True)
        self.run_cli.side_effect = [answer(), listing(ITEM)] * 2
        self.assertEqual(uu.terminal_json('uu', DEVICE, 'execute', keep_pending=True, session_prefix='bfRead'), {})
        self.assertTrue((self.path / (NAME + '.json')).exists())

    def test_local_client_error_does_not_skip_remote_verification(self):
        proc = self.fake_terminal(True)
        proc.close.side_effect = OSError()
        self.run_cli.side_effect = [answer(), listing(OTHER)]
        self.assertEqual(uu.terminal_json('uu', DEVICE, 'probe', session_prefix='bfRead'), {})
        self.assertEqual(self.commands(), [['kill', NAME, '--json'], ['ls', '--json']])


if __name__ == '__main__':
    unittest.main()
