import unittest
from unittest.mock import patch

import test_i_dispatch_slots as fixtures
import unknown_dispatch as d
import unknown_agent as agent
import i_batch_verification as batches


class LoginRounds(unittest.TestCase):
    setUp = fixtures.DualSlotTests.setUp
    add = fixtures.DualSlotTests.add
    def enqueue(self):
        with patch.object(d, 'git_repair_enabled',return_value=True):
            return fixtures.DualSlotTests.enqueue(self)

    def test_scoped_login_rejection_ends_one_job_not_the_round(self):
        self.add(1,'xhs-juguang-account-flow')
        self.add(2,'xhs-pgy-order')
        for row in self.rows.values():
            for phase in ('check','execute'):
                prompt=agent.instruction(d.request(row,phase,'a'*32,{}))
                self.assertIn('仅结束本次作业',prompt)
                self.assertIn('不能自行要求先更新密码',prompt)
                self.assertIn('平台限流',prompt)
                self.assertNotIn('仅核实已授权的登录配置，不反复尝试错误凭据',prompt)

    def test_completed_operator_runs_without_a_saved_plan_go_directly_to_repair(self):
        self.add(1,'xhs-juguang-account-flow')
        self.add(2,'xhs-pgy-order')
        for gid in (1,2):
            with self.db:
                self.db.execute("UPDATE gap SET attempts=3 WHERE id=?",(gid,))
                self.db.execute("INSERT INTO history VALUES(?,?, 'delivery_audit',?,?)",
                                (str(gid),gid,'{"repair_attempts":0}',self.now-301))
            self.enqueue()
            req=self.db.execute("""SELECT phase,json_extract(receipt,'$.req.previous.preflight_repair'),
                                json_extract(receipt,'$.req.previous.repair_attempts') FROM dispatch
                                WHERE gap_id=?""",(gid,)).fetchone()
            self.assertEqual(tuple(req),('repair',1,0))
            with self.db:
                self.db.execute('DELETE FROM dispatch')
                self.db.execute("UPDATE gap SET state='closed' WHERE id=?",(gid,))

    def test_only_production_login_is_an_attempt(self):
        self.add(1, 'xhs-pgy-order')
        for phase in ('check', 'execute', 'repair', 'delivery_audit'):
            req = d.request(self.rows[1], phase, 'a'*32, {})
            prompt = agent.instruction(req)
            self.assertNotIn('回补前必须先准备好登录态', prompt)
            self.assertNotIn('不得直接回报失败', prompt)
            if phase == 'check':
                self.assertIn('不要求预先登录成功', prompt)
            if phase in ('execute', 'repair'):
                self.assertIn('自动登录失败也算一次', prompt)
            if phase == 'delivery_audit':
                self.assertIn('account_value', prompt)

    def test_wait_without_job_and_ambiguous_receipts_are_not_counted(self):
        req = dict(source='rpa_I', phase='execute', ref='r')
        result = dict(status='wait', started=True, terminal=True, run_id='job',
                      reason_code='login.timeout', ref='r')
        for changes in [dict(started=False), dict(terminal=False), dict(run_id=''),
                        dict(ref='different'),dict(reason_code='rate_limit')]:
            self.assertEqual(d.login_outcome(req,dict(result,**changes))['status'],'wait')
        for changes in [dict(source='rpa_H'),dict(phase='check')]:
            self.assertEqual(d.login_outcome(dict(req,**changes),result)['status'],'wait')
        self.assertEqual(d.login_outcome(req,result)['status'],'failed')

    def test_third_terminal_login_failure_starts_repair(self):
        self.add(1, 'xhs-juguang-account-flow')
        with self.db:
            self.db.execute('UPDATE gap SET attempts=2')
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        req = d.request(self.rows[1], 'execute', 'f'*32, dict(plan={'table':gap['tbl']}))
        result = dict(status='failed', started=True, terminal=True, run_id='real-run',
                      reason_code='needs_login', external_blocker=True, reason='登录失败')
        with patch.object(d,'latest',return_value=self.rows[1]), patch.object(d,'release'), patch.object(
                d.time, 'time',return_value=self.now):
            d.complete(self.db,None,{'id':req['ref']},gap,req,result)
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        self.assertEqual((gap['attempts'], gap['state']), (3,'waiting'))
        self.assertGreaterEqual(gap['due'], self.now + d.COOLDOWN)
        self.now = gap['due'] + 1
        self.enqueue()
        self.assertEqual(self.db.execute('SELECT phase FROM dispatch').fetchone()[0], 'repair')

    def test_overdue_recovery_audit_gets_a_turn_even_when_same_family_busy_in_queue(self):
        self.add(1,'xhs-juguang-account-flow')
        self.add(2,'xhs-pgy-order')
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered',due=? WHERE id=2",(self.now-3600,))
            self.db.execute("""INSERT INTO dispatch_delivery(gap_id,ref,source,payload,status,session_id,next_attempt)
                VALUES(2,'original','rpa_I','{}','delivered','s',0)""")
            self.db.execute("INSERT INTO delivery_followup VALUES(2,'ready',0)")
        self.enqueue()
        self.assertEqual(self.db.execute('SELECT phase FROM dispatch').fetchone()[0], 'delivery_audit')

    def test_prior_interruption_is_only_counted_once_on_verified_recovery(self):
        self.add(1,'kuaishou-after-sale')
        row = dict(self.rows[1],state='READY',rows_count=5)
        self.db.execute("""INSERT INTO dispatch_delivery(gap_id,ref,source,payload,status,session_id,next_attempt)
                VALUES(1,'original','rpa_I','{}','delivered','s',0)""")
        self.db.commit()
        req = d.request(row,'delivery_audit','abc',{})
        req.update(delivery={'ref':'original'},baseline_reported='2026-12-13 08:00:00')
        result = dict(status='audited',original_ref='original',ledger_id=1,quiescent=True,
                      evidence='source',full_scope_verified=True,plan={'table':row['table_name']},
                      runs=[dict(run_id='last',phase='execute',status='completed',
                                 ended_at='2026-12-13T09:00:00+08:00')])
        proof = dict(ledger=1,started=True,phase='execute',interrupted=True,evidence='job log')
        for i in range(2):
            gap=self.db.execute('SELECT * FROM gap WHERE id=1').fetchone()
            with patch.object(d,'verify',return_value=True):
                d.complete_delivery_audit(self.db,None,{'id':str(i)},gap,req,result,row,self.now,
                                          interrupted_starts={'prior':proof,'last':proof,'wrong':dict(proof,ledger=2)})
            updated=self.db.execute('SELECT state,attempts FROM gap WHERE id=1').fetchone()
            self.assertEqual(tuple(updated),('closed',2))


class ReceiptCounts(unittest.TestCase):
    def setUp(self):
        self.row = dict(job_code='ud-zhihuitou-account-water',source_type='rpa_I',
                        period='2026-12-12',period_type='day',state='READY',rows_count=3)
        self.plan = dict(database=batches.TARGET_DB, table='ud_zhihuitou_account_daily_water_batch',
                         account_column='login_account',account_value='demo', date_column='stat_date')
        self.header = dict(headers=1, status='success', n=3, batch='id')

    def verify(self, header, n=3, matched=3, proved=True):
        with patch.object(batches,'one',side_effect=[header,dict(n=n,matched=matched)]):
            return batches.check(None,self.row,self.plan,dict(full_scope_verified=proved))

    def test_one_header_three_details(self):
        self.assertTrue(self.verify(self.header))
        self.assertFalse(self.verify(self.header,matched=2))
        self.assertFalse(self.verify(self.header,n=4))
        self.assertFalse(self.verify(self.header,proved=False))
        for changes in [dict(status='failed'),dict(n=2),dict(headers=2),dict(batch='')]:
            self.assertFalse(self.verify(dict(self.header,**changes)))

    def test_realtime_shop_receipt_is_scoped_and_requires_source_evidence(self):
        row = dict(self.row, id=91, job_code='kuaishou-fund-bill-hourly',
                   table_name='kuaishou_fund_bill_realtime',account_name='账号*1234 / 快手演示店')
        plan = dict(self.plan,table=row['table_name'],account_column='shop_name',
                    account_value='演示店',date_column='settlement_time')
        result = dict(status='audited', quiescent=True,ledger_id=91,full_scope_verified=True,
                      runs=[dict(status='completed')],evidence=dict(per_key_receipt='log',source_rows=3))
        with patch.object(batches,'one',side_effect=[dict(n=1),dict(n=3),dict(n=2)]):
            self.assertTrue(batches.check_realtime(None,row,plan,result))
            self.assertFalse(batches.check_realtime(None,row,plan,result))
        for bad in (dict(ledger_id=92),dict(evidence={}),dict(runs=[]),dict(quiescent=False)):
            self.assertFalse(batches.check_realtime(None,row,plan,dict(result,**bad)))
        self.assertFalse(batches.check_realtime(None,row,dict(plan,account_value='演示'),result))
        self.assertIsNone(batches.realtime_scope(dict(row,source_type='rpa_H')))

    def test_empty_still_requires_a_finished_no_data_batch_and_no_details(self):
        self.row.update(job_code='xhs-juguang-account-flow',state='EMPTY',rows_count=0)
        self.plan.update(table='xhs_juguang_collection_log',account_column='account_code',
                         date_column='operate_date_from')
        header = dict(status='no_data',stage='complete',n=0,batch='id',finished_at='end')
        self.assertTrue(self.verify(header,n=0,matched=0))
        self.assertFalse(self.verify(header,n=1,matched=0))
        self.assertFalse(self.verify(dict(header,status='failed'),n=0,matched=0))
        self.assertFalse(self.verify(dict(header,finished_at=None),n=0,matched=0))
