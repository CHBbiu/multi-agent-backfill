"""Exercise real SQLite admission. All business data and receivers are local fixtures."""
import json
import unittest
from unittest.mock import patch

import task_budget
import storage
import test_cg_slots
import test_range_batch
import unknown_dispatch as dispatcher


class TrackingScope(unittest.TestCase):
    setUp = test_cg_slots.CGSlots.setUp
    add = test_cg_slots.CGSlots.add
    enqueue = test_cg_slots.CGSlots.enqueue
    seed = test_range_batch.DailyRanges.seed
    dispatch = test_range_batch.DailyRanges.dispatch

    def test_manual_tracking_blocks_same_job_or_unknown_resources_only(self):
        self.db.create_function("SUBSTRING_INDEX",3,lambda s,_,n:s.split('.')[-1])
        self.db.create_function("JSON_UNQUOTE",1,lambda s:s)
        self.db.create_function("LAST_DAY",1,lambda s:s)
        self.db.execute("""CREATE TABLE jobs(id,source_type,state,job_code,table_name,period,
                         active,native_spec,account_id,account_name)""")
        scope=dict(source_type='rpa_C',job_code='pdd_daily.abc',table_name='pdd_shop_live_daily_data',
                   account_id=1,period='2026-12-12')
        marker=dict(ref='old',scope=scope,no_inflight=False,since=self.now)
        self.db.execute("""INSERT INTO jobs VALUES('old','rpa_C','AGENT_TRACKING',?,?,
                         '2026-12-12',1,?,1,'Shop [a]')""",
                        (scope['job_code'],scope['table_name'],json.dumps(dict(manual_tracking=marker))))
        def select(conn,sql,params):
            return conn.execute(sql.replace('%s','?'),params).fetchall()
        def one(*args):
            return next(iter(select(*args)),None)
        def busy(job,table,account=2,manual=True):
            row=dict(source_type='rpa_C',job_code=job,table_name=table,account_id=account,
                     account_name='Other [b]',period='2026-12-13',period_type='day')
            return storage.overlapping_backfill(self.db,'rpa_C',table,row['period'],
                                                automatic_only=manual,candidate=row)
        with patch.object(storage,'JOB_TABLE','jobs'),patch.object(storage,'one',one),patch.object(storage,'query',select):
            for manual in (False,True):
                self.assertTrue(busy(scope['job_code'],'pdd_shop_video_daily_data',manual=manual))
                self.assertTrue(busy('other',scope['table_name'],manual=manual))
                self.assertTrue(busy('other','other_table',manual=manual))
                self.assertTrue(busy('jd_promotion_daily.a','jd_promotion',1,manual=manual))
                self.assertFalse(busy('jd_promotion_daily.a','jd_promotion',manual=manual))
            marker['no_inflight']=True
            self.db.execute('UPDATE jobs SET native_spec=?',(json.dumps(dict(manual_tracking=marker)),))
            self.assertFalse(busy('other','other_table'))
            self.assertTrue(busy(scope['job_code'],'other_table'))
            self.db.execute("UPDATE jobs SET id='unexpected'")
            self.assertTrue(busy('jd_promotion_daily.a','jd_promotion'))

    def expire(self, req, **result):
        packet = dict(req=req, guard=True, submission_started=True, session="old", request_id="original",
                      execution_watch=dict(session="old", ref=req["ref"], turn=1, since=self.now-5401),
                      result=dict(status="uncertain", ref=req["ref"], **result))
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=? WHERE id=?", (json.dumps(packet), req["ref"]))
        task_budget.migrate(self.db, self.now)

    def test_active_same_shop_different_job_still_conflicts_after_deadline(self):
        self.add(1, "rpa_C", "pdd_daily.abc", "pdd_shop_live_daily_data", "Shop [shop]")
        self.add(2, "rpa_C", "pdd_review.abc", "pdd_shop_review_daily_data", "Shop [shop]")
        old, = self.dispatch()
        self.expire(old, process_active=True, original_ended=True, no_inflight=True)
        self.assertNotIn("rpa_C", self.enqueue())
        self.assertFalse(task_budget.tracking_guards(self.db, self.rows[2]))

    def test_live_process_uses_one_production_lane_but_allows_independent_peer(self):
        self.add(1, "rpa_C", "pdd_daily.abc", "pdd_shop_live_daily_data", "Shop [shop]")
        old, = self.dispatch()
        self.expire(old, process_active=True)
        self.add(2, "rpa_C", "jd_promotion_daily.j", "jd_promotion", "JD [jd]")
        self.add(3, "rpa_C", "alimama_reports.tm", "alimama_universal_campaign_data", "TM [tm]")
        self.assertEqual(len(dispatcher.h_slots.reservations(self.db,"rpa_C")),0)
        self.enqueue()
        self.assertEqual(len(dispatcher.h_slots.reservations(self.db,"rpa_C")),1)
        self.assertTrue(task_budget.tracking_guards(self.db,self.rows[2]))

    def test_confirmed_idle_old_range_protects_members_not_other_days(self):
        self.seed(2)
        old, = self.dispatch()
        self.expire(old, original_ended=True, no_inflight=True)
        self.seed(1, offset=2, period="2026-10-03")
        self.seed(1, offset=3, period="2026-10-04")
        new, = [r for r in self.dispatch() if r['ref']!=old['ref']]
        self.assertEqual(set(new['range_batch']['members']), {"2026-10-03","2026-10-04"})
        self.assertIsNone(task_budget.tracking_guards(self.db, self.rows[2]))
        self.assertEqual(task_budget.tracking_guards(self.db, self.rows[3], new),
                         [(old['ref'],old['scope']['job_code'],old['scope']['table'])])
        self.assertEqual(len(self.dispatch()),2)

    def test_different_verified_accounts_require_exact_production_hold(self):
        self.seed(1)
        old, = self.dispatch()
        self.expire(old, original_ended=True, no_inflight=True)
        self.seed(1, offset=1, account_id=72, account_name="Other")
        new, = [r for r in self.dispatch() if r['ref']!=old['ref']]
        tracking=task_budget.tracking_guards(self.db,self.rows[2],new)
        self.db.create_function("SUBSTRING_INDEX",3,lambda s,_,n:s.split('.')[-1])
        self.db.create_function("JSON_UNQUOTE",1,lambda s:s)
        self.db.create_function("LAST_DAY",1,lambda s:s)
        self.db.execute("""CREATE TABLE jobs(id,source_type,state,job_code,table_name,period,
                         active,native_spec,account_id)""")
        self.db.execute("INSERT INTO jobs VALUES(?,'rpa_K','AUTO_HELD',?,?,'2026-10-01',1,'{}',65)",
                        (old['ref'],old['scope']['job_code'],old['scope']['table']))
        def one(conn,sql,params):
            return conn.execute(sql.replace('%s','?'),params).fetchone()
        def busy(**kwargs):
            return storage.overlapping_backfill(self.db,"rpa_K",new["scope"]["table"],"2026-10-01",
                                                tracking=tracking,**kwargs)
        with patch.object(storage,"JOB_TABLE","jobs"),patch.object(storage,"one",one):
            self.assertFalse(busy())
            self.assertTrue(busy(automatic_only=True))
            self.db.execute("UPDATE jobs SET account_id=72")
            self.assertTrue(busy())
            self.db.execute("UPDATE jobs SET account_id=65,state='RUNNING'")
            self.assertTrue(busy())

class QianniuTracking(unittest.TestCase):
    def test_separate_browsers_keep_the_original_guard(self):
        import tracking_scope as ts
        scope=dict(job_code='qianniu-expense-daily-summary',table='qianniu_expense_daily_summary',
                   account_id=-15,business_day='2026-12-17',ledger_id=9)
        old=dict(source='rpa_I',ref='origin',phase='execute',period_type='day',phase_contract=3,scope=scope)
        result=dict(scope,ref='origin',status='uncertain',activity='backfill',started=True,run_id='id',
                    process_running=False,lock_released=True,repair_used=False,deployed=False)
        pkt=dict(req=old,result=result,session='original',observed_end=1,task_expired=2,guard=True,
                 execution_watch=dict(session='original',ref='origin',turn=1),last_i_audit=dict(read_finished=True,observed_end=2),
                 request_id='request',launch_pending=True,submission_started=True,
                 source_turn=dict(session_id='original',turns=1,peer='rpa-I-project'))
        def check(right,p=pkt):
            peer=dict(machine='tracking:origin',id='origin',source='rpa_I',phase='execute',
                      tbl=scope['table'],scope=scope['table'],receipt=json.dumps(p))
            return ts.guards([(peer,p)],right)
        for job,table in [('xhs-juguang-account-flow','xhs_juguang_account_flow_daily'),
                          ('xhs-juguang-account-flow','xhs_juguang_collection_log'),
                          ('jd-merchant-settlement','jd_merchant_settlement_pending_daily'),
                          ('jd-merchant-settlement','jd_merchant_settlement_settled_daily'),
                          ('kuaishou-freight-insurance','kuaishou_freight_insurance_realtime')]:
            target=dict(scope,ledger_id=10,job_code=job,table=table,account_id=-72)
            right=dict(old,scope=target,ref='new')
            if job=='jd-merchant-settlement':
                from unknown_agent import i_collection_rules
                from i_local_repair import TOOL
                self.assertIn('配套表',i_collection_rules(right))
                update=dict(right,phase='repair',git_repair_required=True,git_repair_tool=TOOL.copy(),
                            i_owner={'repairs':1},previous={'confirmed_defect':True})
                self.assertIsNotNone(check(update))
                self.assertIn('LOCALAPPDATA',i_collection_rules(update))
                self.assertIsNone(check(update|dict(git_repair_tool={'script':'other'})))
                for field in ('previous','git_repair_tool','i_owner','git_repair_required'):
                    self.assertIsNone(check(update|{field:None}))
                for delta in (dict(lock_released=False),dict(process_running=True),dict(pending_write=True)):
                    self.assertIsNone(check(update,dict(pkt,result=result|delta)))
                self.assertIsNone(check(update|dict(pilot=True)))
                self.assertIsNone(check(update|dict(scope=target|dict(table='other'))))
            for _ in range(2):
                self.assertEqual(check(right),[('origin',scope['job_code'],scope['table'])])
            for delta in (dict(account_id=-15),dict(account_id=None),dict(table='other'),dict(job_code='other')):
                self.assertIsNone(check(dict(right,scope=target|delta)))
            for delta in (dict(phase='repair'),dict(phase='check'),dict(range_batch={'x':1}),
                          dict(previous={'inplace_fix':True}),dict(pilot=True),dict(period_type='month')):
                self.assertIsNone(check(right|delta))
            for delta in (dict(guard=False),dict(task_expired=None),dict(observed_end=None),
                          dict(audit={'ref':'new'}),dict(last_i_audit={}),dict(source_turn={}),dict(launch_pending=False),dict(session='other')):
                self.assertIsNone(check(right,pkt|delta))
            for delta in (dict(ref='bad'),dict(process_running=True),dict(lock_released=False),
                          dict(ledger_id=8),dict(deployed=True),dict(pending_write=True),dict(repair_used=True),
                          dict(code_changes=1),dict(evidence={'delayed_retry':True})):
                self.assertIsNone(check(right,dict(pkt,result=result|delta)))
        self.assertIsNone(check(old))
        self.assertFalse(ts.idle(pkt))


class GuardDecisionRelevance(unittest.TestCase):
    def test_unrelated_incomplete_receipt_does_not_block_candidate(self):
        import tracking_scope as ts
        old_scope = dict(job_code='pdd-daily', table='pdd_shop_live_daily_data',
                         account_id=1, business_day='2026-12-26', ledger_id=1)
        old = dict(ref='old', source='rpa_C', phase='execute', period_type='day',
                   phase_contract=3, scope=old_scope)
        peer = dict(id='old', machine='tracking:old', source='rpa_C',
                    phase='execute', tbl=old_scope['table'], scope=old_scope['table'],
                    receipt=json.dumps(dict(req=old)))
        candidate = dict(source='rpa_J', phase='execute', phase_contract=3,
                         scope=dict(job_code='mogujie-account', table='mogujie_account_detail',
                                    account_id=82, business_day='2026-12-26', ledger_id=2))
        decision = ts.guard_decision([(peer, json.loads(peer['receipt']))], candidate)
        self.assertEqual(decision.kind, ts.DIFFERENT)

    def test_ended_same_source_receipt_does_not_block_new_table(self):
        import tracking_scope as ts
        old_scope = dict(job_code='xhs-after-sale', table='xhs_platform_after_sales_order_detail',
                         account_id=1, business_day='2026-12-26', ledger_id=1)
        old = dict(ref='old', source='rpa_I', phase='execute', period_type='day',
                   phase_contract=3, scope=old_scope)
        packet = dict(req=old, guard=True,
                      result={'ref': 'old', 'original_ended': True, 'no_inflight': True})
        peer = dict(id='old', machine='tracking:old', source='rpa_I',
                    phase='execute', tbl=old_scope['table'], scope=old_scope['table'],
                    receipt=json.dumps(packet))
        candidate = dict(source='rpa_I', phase='execute', phase_contract=3,
                         scope=dict(job_code='xhs-merchant-order', table='xhs_merchant_order_detail',
                                    account_id=82, business_day='2026-12-26', ledger_id=2))
        decision = ts.guard_decision([(peer, packet)], candidate)
        self.assertEqual(decision.kind, ts.DIFFERENT)
