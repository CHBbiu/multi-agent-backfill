import copy
import json
import sqlite3
import unittest
import resource_exit as exit_check
import tracking_scope


def order(source, job, table, account, name='A', ledger=12, period='day'):
    return dict(ref=str(ledger),source=source,phase='execute',phase_contract=3,period_type=period,
                scope=dict(table=table,job_code=job,ledger_id=ledger,account_id=account,
                           account_name=name,business_day='2026-12-20' if period=='day' else '2026-11'))


class ExitTests(unittest.TestCase):
    def setUp(self):
        self.old=order('rpa_K','douyin-buyin-service-fee','douyin_jingxuanlianmeng_team_service_fee_order_daily',None,None)
        self.other=order('rpa_K','pupu-profit-monthly','pupu_city_product_daily_stat',None,'朴朴WIS旗舰店',13,'month')
        self.prepare('rpa_K_code')

    def prepare(self,owner):
        self.p=dict(req=self.old,guard=True,submission_started=True,session='initial',request_id='r',
                    receiver=owner,observed_end=10,task_expired=15,audit_needed=True,
                    result=dict(status='uncertain'),execution_watch=dict(ref='12',session='initial',turn=2))
        self.review=dict(receiver=owner,request_id='rr',session='verified',observed_end=14,read_finished=True)
        self.proof=dict(ref='12',session='initial',scope=copy.deepcopy(self.old['scope']),evidence=['exit confirmed'],
                        no_pending_export=True,**dict.fromkeys(exit_check.QUIET,True))

    def allowed(self,req=None):
        peer=dict(id='12',machine='tracking:12',source=self.old['source'],phase=self.old['phase'],
                  scope=self.old['scope']['table'],tbl=self.old['scope']['table'],receipt=json.dumps(self.p))
        return tracking_scope.guards([(peer,self.p)],req or self.other) is not None

    def test_all_shop_exit_keeps_business_failure_and_original_guard(self):
        self.assertFalse(self.allowed())
        self.assertTrue(exit_check.record(self.p,self.proof,self.review))
        self.assertTrue(self.allowed())
        self.assertFalse(self.allowed(self.old))
        self.assertFalse(self.allowed(order('rpa_K','douyin-buyin-alliance-order','douyin_jingxuanlianmeng_alliance_order_detail',13,ledger=19)))
        self.assertFalse(self.allowed(dict(self.other,phase='repair')))
        self.assertFalse(self.allowed(dict(self.other,previous=dict(source_turn=dict(session_id='initial')))))
        self.assertFalse(self.allowed(dict(self.other,scope=dict(self.other['scope'],account_name=None))))
        self.assertEqual(self.p['result'],dict(status='uncertain'))
        self.assertTrue(self.p['guard'])

    def test_require_exact_quiet_session(self):
        for key in exit_check.QUIET:
            self.assertFalse(exit_check.record(self.p,dict(self.proof,**{key:None}),self.review))
        for change in (dict(session='other'),dict(ref='other'),dict(scope={}),dict(evidence=[]),dict(queued=True),
                       dict(pending_export=True),dict(no_pending_export=None),dict(deployment_pending=True)):
            self.assertFalse(exit_check.record(self.p,dict(self.proof,**change),self.review))
        for change in (dict(read_finished=False),dict(session='initial'),dict(observed_end=4),dict(receiver='rpa_H')):
            self.assertFalse(exit_check.record(self.p,self.proof,dict(self.review,**change)))
        self.assertTrue(exit_check.record(self.p,self.proof,self.review))
        for change in (dict(audit={'session':'new'}),dict(session='other'),dict(late_original={'started':True}),
                       dict(result={'status':'uncertain','pending_write':True}),dict(task_expired=None)):
            with self.subTest(change=change):
                tmp=self.p
                self.p=dict(tmp,**change)
                self.assertFalse(self.allowed())
                self.p=tmp
        self.p['execution_watch']['turn']=3
        self.assertFalse(self.allowed())

    def test_exited_repair_cannot_free_its_own_export(self):
        self.old=order('rpa_I','xhs-juguang-account-flow','xhs_juguang_collection_log',-34)
        self.old['phase']='repair'
        self.other=order('rpa_I','tmall-supermarket-payable-bill','tmall_supermarket_payable_bill_detail',-53,'B',13)
        self.prepare('rpa-I-project')
        self.proof.update(no_pending_export=None,repair_writes=False,pending_acceptance=False,local_export_clear=True,
                          independent_jobs=['tmall-supermarket-payable-bill','xhs-pgy-order'])
        for bad in (dict(repair_writes=True),dict(local_export_clear=None),dict(pending_acceptance=True),
                    dict(no_pending_export=False),dict(independent_jobs=[])):
            self.assertFalse(exit_check.record(self.p,dict(self.proof,**bad),self.review))
        self.assertTrue(exit_check.record(self.p,self.proof,self.review))
        self.assertTrue(self.allowed())
        self.assertFalse(self.allowed(order('rpa_I','xhs-pgy-order','xhs_pgy_order_detail',-45,'B',14)))
        self.assertFalse(self.allowed(order('rpa_I','kuaishou-after-sale','kuaishou_after_sale_rpa_detail',-54,'C',16)))
        self.assertFalse(self.allowed(dict(self.other,scope=dict(self.other['scope'],account_id=-34))))
        self.assertFalse(self.allowed(dict(self.other,previous={'confirmed_defect':True})))

    def test_completed_automatic_review_is_bound_to_original(self):
        self.old=order('rpa_H','taobao-affiliate-order-daily','taobao_affiliate_order_detail',23)
        self.other=order('rpa_H','vipshop-marketing-finance','vipshop_marketing_finance_record_detail',25,'B',13)
        self.prepare('rpa_H')
        self.p['audit']=dict(self.review,ref='review')
        ans=dict(ref='review',original_ref='12',status='uncertain',resource_exit=self.proof)
        for change in (dict(ref='wrong'),dict(original_ref='wrong'),dict(status='wait'),dict(queued=True)):
            self.assertFalse(exit_check.from_audit(self.p,dict(ans,**change)))
        self.assertTrue(exit_check.from_audit(self.p,ans))
        self.assertFalse(self.allowed())
        self.p.pop('audit')
        self.assertTrue(self.allowed())
        self.assertFalse(self.allowed(order('rpa_H','ali-ud-account-water','ali_ud_account_daily_water',35,'B',14)))

    def test_store_verification_is_not_collection_and_freight_repair_is_narrow(self):
        import i_local_repair
        self.old=order('rpa_I','xhs-juguang-account-flow','xhs_juguang_collection_log',-34)
        self.old['phase']='repair'
        self.prepare('rpa-I-project')
        self.proof.update(no_pending_export=None,repair_writes=False,pending_acceptance=False,local_export_clear=True,
                          independent_jobs=['kuaishou-freight-insurance'])
        self.assertTrue(exit_check.record(self.p,self.proof,self.review))
        store=order('rpa_I','five_rpa.xhs_orders.hexi','xhs_merchant_order_detail',99,'B',13)
        self.assertFalse(self.allowed(store))
        self.assertTrue(self.allowed(dict(store,phase='verify_recovered')))
        self.assertFalse(self.allowed(dict(store,phase='repair')))
        fix=order('rpa_I','kuaishou-freight-insurance','kuaishou_freight_insurance_realtime',77,'C',16)
        prior=dict(confirmed_defect=True,result=dict(reason_code='aggregate_refresh_unsupported',
                   defect_evidence=dict(file='src/platforms/kuaishou_suite/recovery.py')))
        fix.update(phase='repair',previous=prior,git_repair_required=True,
                   git_repair_tool=i_local_repair.TOOL.copy(),i_owner=dict(repairs=1))
        self.assertTrue(self.allowed(fix))
        for change in (dict(git_repair_tool={}),dict(i_owner=dict(repairs=0)),
                       dict(previous=dict(prior,result=dict(reason_code='another_fault'))),
                       dict(scope=dict(fix['scope'],account_id=84))):
            self.assertFalse(self.allowed(dict(fix,**change)))
        self.p['result']['pending_write']=True
        self.assertFalse(self.allowed(fix))
        self.assertFalse(self.allowed(dict(store,phase='verify_recovered')))

    def test_timeout_cannot_skip_a_paired_sibling(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('create table dispatch(id text,receipt text)')
        db.execute('insert into dispatch values(?,?)',('old',json.dumps({'req':{'paired_batch':{'members':{'child':{}}}}})))
        self.assertTrue(tracking_scope.blocks_gap(db,{'id':29,'tbl':'child'}))
