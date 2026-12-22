import json
import unittest

from task_result_format import outcome
from task_result_notice import open_outbox, record_result


class CheckWaitTests(unittest.TestCase):
    def test_complete_wait_receipt_replaces_uncertain_without_counting_old_run(self):
        db = open_outbox(':memory:')
        self.addCleanup(db.close)
        gap = dict(id=10190, ledger=400563, source='rpa_D',
                   tbl='tiktok_shop_creator_order_detail_daily', period='2026-12-10',
                   attempts=0, payload=json.dumps({'account_name': 'WIS.US', 'account_id': -3}))
        req = dict(ref='check-ref', phase='check', source='rpa_D',
                   scope={'ledger_id': 400563}, previous={})
        record_result(db, gap, req, {'status': 'uncertain'}, [], 2000000000)
        result = dict(ref='check-ref', status='wait', reason='原定时任务正在运行',
                      observed_backfills=dict(status='audited', original_ref='check-ref',
                          ledger_id=400563, quiescent=True, evidence=['旧缺口的日内快照'],
                          runs=[dict(run_id='old-run', phase='repair', status='completed',
                                     ended_at='2026-12-10T19:55:04+08:00')]))
        record_result(db, gap, req, result, [], 2000000010, settled=True)
        event = db.execute('SELECT * FROM event ORDER BY created DESC LIMIT 1').fetchone()
        self.assertEqual(event['kind'], 'waiting')
        self.assertIn('核查已完成，等待后续处理', event['body'])
        self.assertIn('回补：0 次', event['body'])
        self.assertNotIn('还没收到', event['body'])
        saved = db.execute('SELECT evidence FROM observed').fetchall()
        self.assertEqual(len(saved), 1)
        self.assertEqual(json.loads(saved[0]['evidence'])['result']['status'], 'wait')

    def test_execution_wait_is_not_claimed_to_be_check_only(self):
        self.assertEqual(outcome('execute', {'status': 'wait'})[0], 'uncertain')


if __name__ == '__main__':
    unittest.main()
