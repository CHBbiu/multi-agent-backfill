import json
import sqlite3
import unittest

import shared_fix


SCHEMA = """
CREATE TABLE gap (ledger INTEGER, id INTEGER, source TEXT, tbl TEXT, state TEXT,
                  payload TEXT, observed REAL, due REAL);
CREATE TABLE history (id TEXT, gap_id INTEGER, phase TEXT, evidence TEXT, ended REAL);
"""

PROOF = dict(file='D:/project/collector.py',
             limitation='only reads the legacy tab',
             test='reproduced on a retained sample')


def open_db():
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def row(**over):
    base = dict(id=13998, source_type='rpa_H', job_code='taobao-order-daily',
                table_name='xhs_order_detail', period='2026-12-17', period_type='day',
                account_id=1, account_name='shop-A', state='UNKNOWN', rows_count=0,
                reported_at='2026-12-17 05:51:00.000', reason='collector_defect')
    base.update(over)
    return base


def blocked_result():
    return dict(defect_evidence=PROOF, status='blocked', started=False,
                reason_code='repair_whitelist_blocked')


class SharedFix(unittest.TestCase):
    def setUp(self):
        self.db = open_db()
        self.now = 1797510000.0

    def gap(self, gap_id, payload):
        """Insert one other shop on the same table/job/day; return this gap."""
        self.db.execute('INSERT INTO gap VALUES(?,?,?,?,?,?,?,?)',
                        (payload['id'], gap_id, payload['source_type'], payload['table_name'],
                         'uncertain', json.dumps(payload), self.now - 60, self.now))
        self.db.commit()
        return self.db.execute('SELECT * FROM gap WHERE id=?', (gap_id,)).fetchone()

    def history(self, gap_id, evidence, ended=None):
        self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                        ('h-%d' % gap_id, gap_id, 'repair', json.dumps(evidence),
                         self.now - 30 if ended is None else ended))
        self.db.commit()

    def decision(self, gap, now_delta=0.0):
        req = dict(source='rpa_H', phase='repair',
                   previous=dict(confirmed_defect=True, result=dict(defect_evidence=PROOF)))
        return shared_fix.decision(self.db, gap, req, self.now + now_delta)

    # 1. 另店同表同 job 同日 repair 被白名单阻碍 -> 延后剩余 1800 秒
    def test_blocked_other_shop_defers_remaining_cooldown(self):
        self.gap(11, row(account_name='shop-B'))
        self.history(11, dict(confirmed_defect=True, result=blocked_result()),
                     ended=self.now - 60)
        gap = self.gap(10, row(account_name='shop-A'))
        delay, hint = self.decision(gap)
        self.assertEqual(delay, shared_fix.COOLDOWN - 60)
        self.assertTrue(hint)

    # 2. 超期阻碍 -> 不再合并，也不延后
    def test_expired_blocker_does_not_merge(self):
        self.gap(11, row(account_name='shop-B'))
        self.history(11, dict(confirmed_defect=True, result=blocked_result()),
                     ended=self.now - 7200)
        gap = self.gap(10, row(account_name='shop-A'))
        self.assertEqual(self.decision(gap), (0, ''))

    # 3. 不同 job -> 不合并、不延后
    def test_different_job_does_not_merge(self):
        self.gap(11, row(job_code='other-job', account_name='shop-B'))
        self.history(11, dict(confirmed_defect=True, result=blocked_result()),
                     ended=self.now - 60)
        gap = self.gap(10, row(account_name='shop-A'))
        self.assertEqual(self.decision(gap), (0, ''))

    # 4. 另店已成功修复 -> 只提示核对版本，不延后、不复制次数
    def test_successful_other_shop_only_hints_revision(self):
        self.gap(11, row(account_name='shop-B'))
        self.history(11, dict(confirmed_defect=True, result=dict(
            defect_evidence=PROOF, status='completed', started=True, terminal=True,
            repair_used=True, change_id='a' * 40)), ended=self.now - 60)
        gap = self.gap(10, row(account_name='shop-A'))
        delay, hint = self.decision(gap)
        self.assertEqual(delay, 0)
        self.assertIn('a' * 40, hint)
        self.assertNotIn('attempts', hint)


if __name__ == '__main__':
    unittest.main()
