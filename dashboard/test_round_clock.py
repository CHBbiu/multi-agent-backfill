"""Regression checks for the opt-in backfill clock, with no live collectors."""
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import round_clock as clock
import timeout_queue


class ClockTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ))
        os.environ.pop(clock.ENV, None)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(clock, 'ROOT', self.root))
        self.enterContext(patch.object(clock.time, 'time', return_value=10000))

    def test_start_once(self):
        self.assertEqual(clock.begin({'created_at':1}),15400)
        start = datetime.fromtimestamp(9700, timezone.utc)
        self.assertEqual(clock.begin({'started_at':start.replace(tzinfo=None)}),15100)
        self.assertEqual(clock.begin({'started_at':start, '_backfill_end':13000}),13000)
        self.assertEqual(clock.begin({'native_spec':'{"task_deadline":11000}'}),11000)
        os.environ[clock.ENV] = clock.iso(10500)
        self.assertEqual(clock.begin({'task_deadline':13000}),10500)

    def test_invalid_deadline(self):
        for value in ('2026-12-25T12:15:00','',float('inf')):
            with self.assertRaises(ValueError):
                clock.cutoff(value)

    def test_local_child_and_queue_keep_the_earliest_bound(self):
        import worker
        import unknown_agent as agent
        self.assertIsNone(agent.local_child_env({'phase':'audit'}, 12200))
        child=agent.local_child_env({'phase':'execute'}, 12200)
        self.assertEqual(child[clock.ENV],clock.iso(12200))
        self.assertNotIn(clock.ENV,os.environ)
        self.assertEqual(worker._job_end(dict(_backfill_end=12500,
                        native_spec='{"task_deadline":12000}')),12000)

    @patch.object(subprocess, 'run')
    def test_no_spawn_after_reserve(self, run):
        for remaining in (-1,0,30):
            os.environ[clock.ENV]=clock.iso(10000+remaining)
            with self.assertRaises(subprocess.TimeoutExpired):
                clock.run(['unused'],timeout=600)
        run.assert_not_called()

    @patch.object(subprocess, 'run')
    def test_scheduled_untouched(self, run):
        clock.run(['normal'],timeout=240)
        run.assert_called_once_with(['normal'],timeout=240)
        self.assertFalse((self.root/'progress').exists())

    @patch.object(subprocess, 'run')
    def test_only_child_gets_earlier_deadline(self, run):
        os.environ[clock.ENV]=clock.iso(13000)
        clock.run(['backfill'],timeout=240,env={clock.ENV:clock.iso(12000)})
        self.assertEqual(run.call_args.kwargs['timeout'],1970)
        self.assertEqual(os.environ[clock.ENV],clock.iso(13000))

    def test_stall_then_real_progress(self):
        path=self.root/'result.json'
        path.write_text('{"rows":1}')
        m=clock.Monitor(13000,path=path)
        self.assertEqual(m.sample()['progress'],1)
        m.last-=301
        self.assertEqual(m.sample()['status'],'diagnose')
        self.assertFalse(m.done.is_set())
        path.write_text('{"rows":2}')
        self.assertEqual(m.sample()['status'],'watch')
        self.assertTrue(m.dest.with_suffix('.diagnosis.json').is_file())
        self.assertEqual(m.sample(True)['status'],'ended')

    def test_file_growth(self):
        path=self.root/'result.log'
        m=clock.Monitor(13000,path=path)
        m.last-=301
        self.assertEqual(m.sample()['reason'],'artifact_missing')
        path.write_bytes(b'xyz')
        self.assertEqual(m.sample()['progress'],3)
        m.last-=301
        self.assertEqual(m.sample()['reason'],'counter_unchanged')

    def test_window_covers_work_and_cleanup(self):
        receipt=dict(status='wait',started=False,reason_code='scheduled_resource_conflict',
                     evidence='same profile',next_window=dict(start=clock.iso(10600),
                     end=clock.iso(15000),required_seconds=2100))
        def delay(end):
            return timeout_queue.schedule_delay(receipt,10000,9999,
                                                 dict(task_deadline=15500,episode_until=end))
        self.assertEqual(delay(12700),600)
        self.assertEqual(delay(12699),2699)
        receipt.pop('evidence')
        self.assertEqual(delay(10500),500)
