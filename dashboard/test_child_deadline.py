import os
import sys
import unittest
from dataclasses import make_dataclass
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

import native_backfill as native
import pdd_backfill as pdd
import worker


class ChildDeadlineTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, BACKFILL_NOT_AFTER=native.child_deadline(1150)))
        self.clock = self.enterContext(patch.object(native.time, 'time', return_value=1000))
        self.enterContext(patch.object(worker, 'time', side_effect=lambda: self.clock()))
        self.enterContext(patch.object(pdd, 'time', side_effect=lambda: self.clock()))

    def test_only_earlier_deadline_is_inherited(self):
        self.assertEqual(native.backfill_end(), 1150)
        os.environ['BACKFILL_NOT_AFTER'] = native.child_deadline(9000)
        self.assertEqual(native.backfill_end(), 6400)
        del os.environ['BACKFILL_NOT_AFTER']
        self.assertEqual(native.backfill_end(), 6400)

    def test_bad_parent_does_not_get_fresh_budget(self):
        for value in ('', 'junk', '2026-12-22T12:00:00'):
            os.environ['BACKFILL_NOT_AFTER'] = value
            with self.assertRaises(native.NativeError):
                native.backfill_end()

    @patch.object(worker, 'execute')
    @patch.object(worker.subprocess, 'Popen')
    def test_recheck_and_launch_share_prior_start(self, popen, execute):
        job = dict(id='a'*32, native={'plan': 1}, started_at=datetime(1970, 1, 1))
        os.environ['BACKFILL_NOT_AFTER'] = native.child_deadline(9000)
        worker._set_running(None, job, 'w')
        self.clock.return_value = 5300
        worker._set_running(None, job, 'w')
        popen.return_value.wait.return_value = 0
        self.assertEqual(worker.run_child(None, 'w', dict(python='py',root='.'), job), (0, False))
        self.assertEqual(popen.call_args.kwargs['env']['BACKFILL_NOT_AFTER'], native.child_deadline(5400))
        self.clock.return_value = 5400
        self.assertEqual(worker.run_child(None, 'w', dict(python='py',root='.'), job), (None, True))
        popen.assert_called_once()

    def test_expired_queue_never_enqueues(self):
        self.clock.return_value = 1150
        service = Mock()
        self.assertEqual(pdd.run_scope(service, pdd.SHOP_CODE, datetime(2025,1,1).date(),
                                       'a' * 32), pdd.REVIEW_EXIT)
        service.enqueue_task.assert_not_called()

    def test_expired_native_does_not_import_production(self):
        self.clock.return_value = 1150
        with self.assertRaises(native.NativeError):
            native.run_native({})

    def test_native_uses_remaining_seconds_without_changing_scheduled_job(self):
        Task = make_dataclass('Task', ['name', 'args', 'retries', 'notify_completion', 'timeout_seconds'])
        original = Task('demo', ('run',), 2, True, 600)
        scheduler = SimpleNamespace(DEFAULT_CONFIG_PATH='schedule', load_tasks=lambda _: [original],
                                    run_task=Mock(return_value=True))
        with patch.dict(sys.modules, {'src.scheduler': scheduler}), patch.object(sys, 'path', sys.path.copy()):
            for seconds in (3500, 71):
                os.environ['BACKFILL_NOT_AFTER'] = native.child_deadline(1000 + seconds)
                self.assertEqual(native.run_native(dict(job_code='demo', args=['--test'])), 0)
                task = scheduler.run_task.call_args.args[0]
                self.assertEqual((task.timeout_seconds, task.retries), (seconds, 0))
        self.assertEqual((original.timeout_seconds, original.retries), (600, 2))
