"""counts-1: this order's real backfill runs must count; a scheduled job's recovery must not."""
import json
import unittest
from unittest.mock import patch

import test_h_direct_repair as fixtures
import unknown_dispatch as d


class ExecutionCounts(unittest.TestCase):
    observe = fixtures.DirectRepair.observe
    setUp = fixtures.DirectRepair.setUp
    gap = fixtures.DirectRepair.gap
    finish = fixtures.DirectRepair.finish
    next_request = fixtures.DirectRepair.next_request

    def test_real_terminal_run_counts_one_attempt(self):
        req = self.next_request()
        self.finish(req, dict(status='failed', started=True, terminal=True, run_id='run-1',
                              repair_used=False, reason='导出超时'))
        self.assertEqual(self.gap()['attempts'], 1)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_scheduled_job_recovery_with_zero_attempts_is_not_counted(self):
        # Order 13998 07:04: the source repaired nothing; the original scheduled job
        # filled 7 rows, and the reply repeated the scheduled job id as run_id.
        req = self.next_request()
        self.finish(req, dict(status='completed', started=True, terminal=True,
                              round_finished=True, rows_count=7, attempts=0, code_changes=0,
                              scheduled_run_id='sched-job-1', run_id='sched-job-1',
                              reason='定时作业已补齐 7 行，本单未再次采集'))
        self.assertEqual(self.gap()['attempts'], 0)
        body = self.db.execute('SELECT body FROM notification').fetchone()[0]
        self.assertIn('回补：0 次', body)
        self.assertIn('已确认 0 次', body)


if __name__ == '__main__':
    unittest.main()
