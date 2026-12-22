import json
import unittest

import unknown_dispatch as dispatch
from unknown_watch import open_state


class NoticeTests(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.gap = dict(id=1, source='rpa_K', tbl='orders', period='2026-12-10',
                        state='blocked', attempts=5, detail='Login expired',
                        payload=json.dumps(dict(id=1, job_code='orders', account_id=12,
                                                account_name='测试店铺')))

    def history(self, ref, phase, result, **evidence):
        self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                        (ref, 1, phase, json.dumps(dict(evidence, result=result)),
                         self.db.execute('SELECT count(*) FROM history').fetchone()[0]))

    def message(self):
        return dispatch.build_message(dispatch.notice_history(self.db, [self.gap]))

    def test_counts_code_changes_separately_and_explains_each_failure(self):
        self.history('run', 'execute', dict(status='failed', reason='Login expired'))
        for n in range(2):
            patch = dict(status='prepared', revision=str(n), files=['collector.py'])
            self.history('prep'+str(n), 'prepare_repair', patch, patch=patch)
            self.history('fix'+str(n), 'repair', dict(status='failed', reason='browser attach timeout'), patch=patch)
        body = self.message()
        self.assertIn('回补：5 次', body)
        self.assertIn('代码修改：已确认 2 次', body)
        self.assertIn('回补未成功的原因：采集程序连接网页超时', body)
        self.assertIn('修改后的程序仍未补齐数据：采集程序连接网页超时', body)
        self.assertNotIn('UNKNOWN', body)
        self.assertNotIn('browser attach', body)

    def test_reusing_patch_does_not_count_as_another_code_change(self):
        patch = dict(status='prepared', revision='same', files=['collector.py'])
        self.history('prep', 'prepare_repair', patch, patch=patch)
        self.history('run1', 'repair', dict(status='failed'), patch=patch)
        self.history('run2', 'repair', dict(status='failed'), patch=patch)
        self.assertIn('代码修改：已确认 1 次', self.message())

    def test_preparation_blocked_does_not_claim_two_modifications(self):
        self.gap.update(attempts=0, detail='UnauthorizedAccess read-only mode')
        self.history('prep', 'prepare_repair', dict(status='blocked', reason=self.gap['detail']))
        body = self.message()
        self.assertIn('回补：0 次', body)
        self.assertIn('代码修改：已确认 0 次', body)
        self.assertIn('没有修改文件的权限', body)
        self.assertNotIn('代码修改：已确认 2 次', body)

    def test_prepared_code_is_not_reported_as_failed(self):
        patch = dict(status='prepared', revision='new', files=['collector.py'])
        self.history('prep', 'prepare_repair', patch, patch=patch)
        self.assertIn('代码已修改，是否能补齐数据还未确认', self.message())

    def test_repair_execution_count_is_not_claimed_as_code_changes(self):
        self.history('run', 'repair', dict(status='failed'), repair_attempts=2)
        self.assertIn('代码修改：次数未确认', self.message())

    def test_unknown_history_and_uncertain_execution_are_explicit(self):
        self.gap.update(state='uncertain', detail='unrecognized_error token=private-value')
        body = self.message()
        self.assertIn('代码修改：次数未确认', body)
        self.assertIn('执行结果待确认', body)
        self.assertNotIn('private-value', body)
        self.assertNotIn('失败的原因', body)

    def test_accounts_with_different_counts_are_not_merged(self):
        a = dict(self.gap, attempts=1)
        b = dict(self.gap, attempts=3)
        body = dispatch.build_message([a, b])
        self.assertIn('回补：1 次', body)
        self.assertIn('回补：3 次', body)
        self.assertNotIn('1/3', body)
