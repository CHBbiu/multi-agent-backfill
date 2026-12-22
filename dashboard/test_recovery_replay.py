"""Offline replay of a login failure, a review and a scheduled recovery."""
import unittest
from unittest.mock import patch
import test_h_direct_repair
import unknown_dispatch as d


class Replay(unittest.TestCase):
    setUp = test_h_direct_repair.DirectRepair.setUp
    observe = test_h_direct_repair.DirectRepair.observe
    gap = test_h_direct_repair.DirectRepair.gap
    next_request = test_h_direct_repair.DirectRepair.next_request

    def deliver(self, result):
        req = self.next_request()
        flight = self.db.execute("SELECT * FROM dispatch WHERE id=?", (req['ref'],)).fetchone()
        d.complete(self.db, None, flight, self.gap(), req, dict(result, ref=req['ref']), finance=True)

    def test_one_login_one_review_seven_scheduled_rows(self):
        access=dict(status='blocked',started=False,terminal=False,access_failure='login',
                    round_finished=False,production_unchanged=True,attempts=1,code_changes=0,
                    repair_used=False,needs_repair=False)
        self.deliver(dict(access, reason='实际核对时，对应账号的专用会话已失效，访问财务页面会被重定向到官方登录页。'))
        self.assertEqual(self.gap()['attempts'],1)
        self.deliver(dict(access, reason='同一范围复核后仍无新证据，原始登录失效原因未恢复。'
                          '本轮未重复相同查询，也未再次打开浏览器尝试自动登录。未启动回补。'))
        self.assertEqual(self.gap()['attempts'],1)
        with patch.object(d.receipts,'register') as finance:
            self.deliver(dict(status='completed', terminal=True, started=True, round_finished=True,
                              attempts=0, code_changes=0, repair_used=False, rows_count=7, plan=self.plan,
                              reason='核对时该业务键已由当天 07:00 的原生产定时采集补齐，采集批次成功写入 7 行。'
                                     '同一业务键已由原作业补齐，本单未再次执行采集，未修改代码。',
                              run_id='scheduled_7'))
            finance.assert_not_called()
        self.assertEqual(self.gap()['attempts'],1)
        notice, = self.db.execute("SELECT body FROM notification").fetchall()
        self.assertIn('定时',notice[0])
        self.assertIn('7 条',notice[0])
        self.assertIn('登录',notice[0])
        self.assertIn('1 次',notice[0])
        self.assertIn('0 次',notice[0])


class ReceiptKind(unittest.TestCase):
    def test_only_the_current_attempt_counts(self):
        req=dict(source='rpa_H',phase='execute',ref='one',h_owner={'ordinary':2})
        review=dict(phase='execute',ref='one',activity='review_only',started=False,access_failure='login',
                    status='blocked',production_unchanged=True)
        self.assertTrue(d.login_outcome(req,review).get('observation_only'))
        for extra in [dict(started=True),dict(run_id='actual'),dict(activity='access_blocked'),dict(ref='other')]:
            self.assertFalse(d.login_outcome(req,dict(review,**extra)).get('observation_only'))

    def test_scheduled_source_report_cannot_override_an_actual_backfill(self):
        req=dict(source='rpa_H',phase='execute',ref='one',h_owner={'ordinary':2})
        scheduled=dict(ref='one',activity='scheduled_recovery',attempts=0,started=False,
                       status='completed',round_finished=True,run_id='regular')
        self.assertTrue(d.login_outcome(req,scheduled).get('observation_only'))
        for extra in [dict(started=True),dict(backfill_runs=['new']),dict(attempts=1),dict(change_id='fixed')]:
            self.assertFalse(d.login_outcome(req,dict(scheduled,**extra)).get('observation_only'))

    def test_repeated_revision_does_not_disappear_on_zero_change_final(self):
        import test_h_direct_repair
        import h_result
        import json
        c=test_h_direct_repair.DirectRepair()
        c.setUp()
        self.addCleanup(c.doCleanups)
        gap=c.gap()
        with c.db:
            for i in range(2):
                ev=dict(h_owner=True,result=dict(status='failed',started=True,change_id='same-version',repair_used=True))
                c.db.execute("insert into history values(?,?,?,?,?)",(str(i),gap['id'],'repair',json.dumps(ev),c.now+i))
        final=dict(result=dict(round_finished=True,status='completed',code_changes=0))
        self.assertIn('代码修改：已确认 1 次',h_result.message(c.db,gap,final,'closed'))

    def test_verified_scheduled_id_alone_never_consumes_a_targeted_run(self):
        req=dict(source='rpa_I',phase='execute',ref='i',i_owner={'ordinary':2})
        reply=dict(ref='i',status='completed',started=False,round_finished=True,attempts=0,
                   scheduled_run_id='autojob-42',scheduled_recovery=True)
        self.assertTrue(d.login_outcome(req,reply).get('observation_only'))
        for delta in (dict(run_id='different'),dict(started=True),dict(attempts=1)):
            self.assertFalse(d.login_outcome(req,dict(reply,**delta)).get('observation_only'))
