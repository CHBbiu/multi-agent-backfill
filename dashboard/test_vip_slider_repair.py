"""Isolated dispatch checks, no production or browser access."""
import json
import unittest
from unittest.mock import patch

import h_owner
import test_h_direct_repair as fixtures
import unknown_dispatch as dispatch
from routes import VIP


class VipSlider(unittest.TestCase):
    observe = fixtures.DirectRepair.observe
    gap = fixtures.DirectRepair.gap
    finish = fixtures.DirectRepair.finish
    next_request = fixtures.DirectRepair.next_request

    def setUp(self):
        fixtures.DirectRepair.setUp(self)
        self.row.update(table_name=VIP.table, job_code=VIP.task, reason='verification_required')
        with self.db:
            self.db.execute('UPDATE gap SET tbl=?,identity=?,payload=? WHERE ledger=52',
                            (VIP.table, dispatch.identity(self.row), json.dumps(self.row, default=str)))
        self.enterContext(patch('h_accounts.routing', return_value=None))

    def slider(self, req, **kwargs):
        self.finish(req, dict(status='blocked', started=False, access_failure='captcha',
                              reason='登录页拼图滑块未通过', **kwargs))

    def test_first_slider_promotes_once_after_cooldown(self):
        req = self.next_request()
        self.slider(req)
        self.assertGreaterEqual(self.gap()['due'] - self.clock.return_value, 1800)
        self.assertEqual(self.gap()['attempts'], 1)
        repair = self.next_request()
        self.assertEqual(repair['phase'], 'repair')
        self.assertIn('滑块', h_owner.login_policy(repair))
        self.assertFalse(repair.get('h_parallel'))
        self.slider(repair, repair_used=False, round_finished=True, reason_code='no_code_defect')
        self.assertIsNone(self.next_request())
        self.assertEqual(self.gap()['attempts'], 2)
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0], 1)
        body = self.db.execute('SELECT body FROM notification').fetchone()[0]
        self.assertIn('回补未成功的原因：验证码或滑块未通过', body)

    def test_last_ordinary_failure_allows_repair_but_no_fake_runs(self):
        self.db.execute('UPDATE gap SET attempts=2 WHERE ledger=52')
        self.slider(self.next_request(), round_finished=True)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        repair = self.next_request()
        self.assertEqual(repair['phase'], 'repair')
        self.assertEqual(repair['h_owner']['ordinary'], 0)
        self.slider(repair, repair_used=True, change_id='vip1')
        last = self.next_request()
        self.assertEqual(last['h_owner']['repairs'], 1)
        self.slider(last, repair_used=True, change_id='vip2')
        self.assertIsNone(self.next_request())
        self.assertEqual(self.gap()['attempts'], 3)

    def test_other_captcha_is_unchanged(self):
        self.finish(self.next_request(), dict(status='blocked', started=False, access_failure='captcha',
                                             reason='短信验证码未收到'))
        self.assertEqual(self.next_request()['phase'], 'execute')

    def test_credentials_override_slider(self):
        self.slider(self.next_request(), reason_code='invalid_credentials')
        self.assertIsNone(self.next_request())

    def test_terminal_run_not_double_counted_and_respects_until(self):
        from datetime import datetime, timezone
        until = datetime.fromtimestamp(self.clock.return_value + 2400, timezone.utc)
        req = self.next_request()
        result = dict(status='failed', started=True, access_failure='captcha', terminal=True,
                      run_id='vip-1', reason='slider failed', until=until.isoformat())
        self.finish(req, result)
        self.finish(req, result)
        self.assertGreaterEqual(self.gap()['due'], until.timestamp())
        self.assertEqual(self.gap()['attempts'], 1)
        self.assertEqual(self.next_request()['phase'], 'repair')

    def test_lock_wait_preserves_repair_and_success_closes(self):
        self.slider(self.next_request())
        self.finish(self.next_request(), dict(status='wait', started=False, reason_code='lock_busy'))
        req = self.next_request()
        self.assertEqual(req['phase'], 'repair')
        self.assertEqual(req['h_owner']['repairs'], 2)
        self.finish(req, dict(status='completed', started=True, terminal=True, run_id='vip-run',
                              repair_used=True, change_id='vip-fix', rows_count=1))
        self.assertEqual(self.gap()['state'], 'closed')
