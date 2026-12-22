import json
import unittest
from unittest.mock import patch

import dispatch_runtime
import resource_exit
import timeout_queue
import unknown_agent
import test_resource_exit as fixtures
from test_resource_exit import order


class CommonExit(unittest.TestCase):
    def test_readiness_and_receipt_contract(self):
        for source in ('api','rpa_A','rpa_C','rpa_D','rpa_E','rpa_G','rpa_H','rpa_I','rpa_J','rpa_K'):
            with self.subTest(source=source), patch.object(unknown_agent,'_instruction',return_value='body'):
                req=order(source,'orders','detail',1)
                text=unknown_agent.instruction(req)
                self.assertIn('当前可用就立即取原锁执行',text)
                self.assertIn('process_running=false',text)
                self.assertIn('定时采集优先',text)
                review=dict(req,phase='audit',original_ref='x',original_session=None if source=='api' else 's')
                self.assertIn('resource_exit',resource_exit.instruction(review))
                check=timeout_queue.prompt(dict(review,timeout_check={ 'targets': [] }))
                self.assertIn('仅按当前实际占用',check)
                self.assertIn('禁止采集',check)
                self.assertNotIn('立即取原锁执行',check)

    def test_accepted_independent_reads_without_splitting_submissions_or_tracking(self):
        for source in ('rpa_C','rpa_D','rpa_G','rpa_H','rpa_I','rpa_K','rpa_E','rpa_J','api'):
            packets=[dict(guard=True,submission_started=True,session='s',request_id='req'),
                     dict(guard=True,submission_started=True,local_started=1)]
            rows=[dict(machine=source,id='one',phase='execute',receipt='{}'),
                  dict(machine=source+'#2',id='two',phase='execute',receipt=json.dumps(packets[source=='api'])),
                  dict(machine='tracking:three',id='three',phase='execute',receipt=json.dumps(packets[0]))]
            with dispatch_runtime.IndependentChecks() as pool:
                dispatch_runtime.schedule_sources(pool,rows,lambda *args:None,False)
                self.assertIn('accepted-'+source+'#2',pool.active)
                self.assertIn(source,pool.active)
                self.assertIn('tracking:three',pool.active)

    def test_proof_requires_distinct_accounts_tables_and_approved_route(self):
        for source,owner in [('rpa_E','rpa_E'),('rpa_J','rpa_J_code'),('rpa_G','rpa_G'),('rpa_C','rpa_C')]:
            f=fixtures.ExitTests()
            f.old=order(source,'pdd_daily.abc','pdd_shop_live_daily_data',1)
            f.other=order(source,'jd_promotion_daily.xyz','jd_promotion',2,'B',13)
            f.prepare(owner)
            route=dict(job_code='jd_promotion_daily.xyz',table='jd_promotion',account_id=2)
            f.proof.update(independent_jobs=[route['job_code']],independent_routes=[route])
            self.assertFalse(resource_exit.record(f.p,f.proof,dict(f.review,receiver='wrong')))
            self.assertTrue(resource_exit.record(f.p,f.proof,f.review))
            self.assertTrue(f.allowed())
            for field,value in [('account_id',1),('table','pdd_shop_live_daily_data'),('job_code','other')]:
                self.assertFalse(f.allowed(dict(f.other,scope=f.other['scope']|{field:value})))
            self.assertFalse(f.allowed(dict(f.other,phase='repair')))
            self.assertFalse(f.allowed(dict(f.other,range_batch={'end':'2026-12-23'})))
            with patch.dict(f.p,result_at=110):
                self.assertFalse(f.allowed())
            with patch.dict(f.p['result'],lock_released=False):
                self.assertFalse(f.allowed())
            with patch.dict(f.proof,no_pending_export=False):
                self.assertFalse(f.allowed())
            with patch.dict(f.proof,independent_jobs=['other']):
                self.assertFalse(f.allowed())
            f.p['result']['pending_write']=True
            self.assertFalse(f.allowed())

    def test_local_proof_needs_both_process_trees_and_exact_origin(self):
        f=fixtures.ExitTests()
        f.old=order('api','orders','order_detail',1)
        f.other=order('api','promotions','promo_detail',2,'B',13)
        f.prepare('api')
        ref,check='a'*32,'b'*32
        f.old['ref']=ref
        f.proof['ref']=ref
        f.p=dict(req=f.old,guard=True,submission_started=True,local_started=1,task_expired=100,
                 result=dict(status='uncertain',ref=ref),audit_needed=True,audit=dict(ref=check))
        f.proof.pop('session')
        f.proof.update(independent_jobs=['promotions'],independent_routes=[
            dict(job_code='promotions',table='promo_detail',account_id=2)])
        answer=dict(status='uncertain',ref=check,original_ref=ref,resource_exit=f.proof)
        peer=dict(id=ref,machine='tracking:'+ref,phase='execute',source='api',tbl='order_detail',
                  scope='order_detail')
        import tracking_scope
        def allowed(target):
            return tracking_scope.guards([(peer,f.p)],target) is not None
        with patch.object(unknown_agent,'local_runner_stopped',return_value=False) as stopped:
            self.assertFalse(resource_exit.from_audit(f.p,answer))
            stopped.return_value=True
            self.assertFalse(resource_exit.from_audit(f.p,dict(answer,ref='12')))
            self.assertTrue(resource_exit.from_audit(f.p,answer))
            f.p.pop('audit')
            self.assertTrue(allowed(f.other))
            self.assertFalse(allowed(dict(f.other,scope=f.other['scope']|{'account_id':3})))
            stopped.side_effect=lambda value:value==ref
            self.assertFalse(allowed(f.other))
