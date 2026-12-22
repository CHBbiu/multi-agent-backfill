"""Offline replay of exited C and D jobs. Keep the business guard until verified recovery."""
import json
from contextlib import nullcontext
from datetime import datetime
from unittest import TestCase
from unittest.mock import patch

import h_dispatch_slots as slots
import recovered_tracking as rt
import tracking_scope
import unknown_dispatch as d
import unknown_watch


def request(source,job,table,account,name,ledger=1):
    row=dict(id=ledger,source_type=source,job_code=job,table_name=table,period='2026-12-17',
             period_type='day',account_id=account,account_name=name)
    return dict(tracking_scope.preview(row),ref='old' if ledger==1 else 'new',task_deadline=12)


def c_order(ledger=1):
    return request('rpa_C','pdd_orders_refresh.'+'a'*20,'pdd_sales_order_detail',
                   None,'原店 [pdd_original]',ledger)


def c_other(ledger=2):
    return request('rpa_C','alimama_reports.'+'b'*20,'alimama_universal_campaign_data',
                   None,'异店 [alimama_other]',ledger)


def d_req(job,ledger=1):
    account,_=slots.D_PATHS[job]
    return request('rpa_D',job,slots.D_GROUPS[job][1][0],int(account[0]),account[1],ledger)


class ExitGuard(TestCase):
    def start(self,req):
        self.now=1800000000
        self.enterContext(patch.object(rt.time,'time',return_value=self.now))
        self.req=req
        self.scope=req['scope']
        self.result=dict(self.scope,source_type=req['source'],ref='old',status='uncertain',
                         started=True,run_id='run',process_running=False,lock_released=True)
        self.proof=dict(self.scope,source_type=req['source'],ref='old',run_id='run',
                        evidence='exact run stopped',**dict.fromkeys(rt.QUIET,True))
        self.proof.update(recovered=False)
        if req['source']=='rpa_C':
            self.proof.update(account_alias='pdd_original',unique_account=True)
        self.packet=dict(req=req,result=self.result,guard=True,audit_needed=True,observed_end=self.now-180,
                         receiver=req['source'],session='session',request_id='request',task_expired=24,
                         execution_watch=dict(session='session',ref='old',turn=1),
                         audit=dict(ref='review',request_id='read',session='other',read_finished=True,
                                    observed_end=self.now))
        self.peer=dict(id='old',gap_id=1,phase='execute',machine='tracking:old',
                       source=req['source'],tbl=self.scope['table'],scope=self.scope['table'])

    def review(self):
        answer=dict(status='uncertain',original_ref='old',ref='review',reservation_recovery=self.proof)
        flight=dict(self.peer,_snapshot=json.dumps(self.packet))
        self.assertFalse(rt.from_audit(None,None,flight,self.packet,answer,d))
        audit=self.packet.pop('audit')
        self.assertIn('resource_exit',audit)
        self.packet['last_i_audit' if self.req['source']=='rpa_C' else 'last_h_audit']=audit

    def allowed(self,target):
        peer=dict(self.peer,receipt=json.dumps(self.packet))
        return tracking_scope.guards([(peer,self.packet)],target) is not None

    def test_c_only_registered_distinct_opaque_aliases(self):
        self.start(c_order())
        audit=dict(self.req,phase='audit',last_receipt=self.result)
        message=rt.audit_instruction(audit)
        for key in ('unique_account=true','account_alias','account_id=null','account_name'):
            self.assertIn(key,message)
        self.assertFalse(self.allowed(c_other()))
        self.review()
        other=c_other()
        self.assertTrue(self.allowed(other))
        self.assertFalse(self.allowed(c_order(2)))
        for change in (dict(account_name='原店 [alimama_other]'),dict(account_name='异店 [unknown]'),
                       dict(account_name='异店'),dict(account_name='异店 [pdd_original]'),
                       dict(job_code='alimama_reports.plain'),dict(account_name='异店 [task]')):
            self.assertFalse(self.allowed(dict(other,scope=other['scope']|change)))
        self.assertFalse(self.allowed(dict(other,phase='repair')))
        self.assertFalse(self.allowed(dict(other,previous={'cg_exclusive':True})))
        for part,fields in (
                (self.proof,dict(account_alias='pdd_another',unique_account=False,account_id=-1,
                                 table='other',no_pending_write=False,source_type='rpa_G')),
                (self.result,dict(account_id='null',account_name='改名 [pdd_original]',job_code='other',
                                  process_running=True,source_type='rpa_G',ledger_id=3))):
            for field,value in fields.items():
                with self.subTest(field=field),patch.dict(part,{field:value}):
                    self.assertFalse(self.allowed(other))
        with patch.dict(self.proof):
            self.proof.pop('account_id')
            self.assertFalse(self.allowed(other))
        self.assertTrue(self.packet['audit_needed'])

    def test_c_archive_requires_exact_ledger_surrogate_and_entire_job_free(self):
        self.check_archive(c_order(),-1)

    def test_c_jd_hold_has_advertiser_but_ledger_keeps_null(self):
        jd=request('rpa_C','jd_financialanalysis.'+'c'*20,'jd_promotion_account_section_daily_data',
                   None,'京东投放账户 [123456789]')
        self.assertEqual(jd['scope']['account_id'],123456789)
        self.check_archive(jd,123456789)

    def check_archive(self,req,reservation_id):
        self.start(req)
        db=unknown_watch.open_state(':memory:')
        self.addCleanup(db.close)
        row=dict(id=1,source_type='rpa_C',job_code=self.scope['job_code'],table_name=self.scope['table'],
                 account_id=None,account_name=self.scope['account_name'],period=self.scope['business_day'],
                 period_type='day',state='UNKNOWN',reason='failed',rows_count=0,
                 reported_at=datetime.fromtimestamp(self.now-50,d.BEIJING).replace(tzinfo=None))
        with db:
            unknown_watch.observe(db,row,self.now-20)
            db.execute("UPDATE gap SET state='recovered'")
            db.execute("INSERT INTO dispatch VALUES('old',1,'tracking:old',?,'execute',?,2)",
                       (self.scope['table'],json.dumps(self.packet)))
        self.proof.update(recovered=True,recovery_run_id='another',availability='EMPTY')
        session=dict(session_id='session',receiver='rpa_C',request_id='request',status='idle',queued=0,
                     review_session='other',turns=1,checked=self.now)
        job=dict(row,id='old',account_id=reservation_id,state='AUTO_HELD',active=1,native_spec='{"period_type":"day"}')
        row.update(state='EMPTY')
        self.enterContext(patch.object(d,'queue_admission',return_value=nullcontext()))
        self.enterContext(patch.object(rt.storage,'transaction',return_value=nullcontext()))
        release=self.enterContext(patch.object(d,'release'))
        read=self.enterContext(patch.object(d,'query',return_value=[row]))
        one=self.enterContext(patch.object(d,'one',return_value=job))
        flight=db.execute('SELECT * FROM dispatch').fetchone()
        def run():
            return rt.settle(db,None,flight,self.proof,session,d)
        with patch.dict(job,account_id=-2):
            self.assertFalse(run())
        with patch.dict(row,account_name='另一店 [pdd_original]'):
            self.assertFalse(run())
        self.assertFalse(run())  # Another reservation with this job code.
        release.assert_not_called()
        one.side_effect=[job,None]
        self.assertTrue(run())
        self.assertIn('account_id IS NULL',read.call_args.args[1])
        self.assertEqual(read.call_args.args[2][-1],self.scope['account_name'])
        expected=('rpa_C','old',self.scope['job_code'])
        self.assertEqual(one.call_args.args[2],expected if reservation_id<0 else (*expected,reservation_id))
        release.assert_called_once_with(None,'old','AUTO_EXPIRED',rt.REASON)

    def test_d_isolated_tiktok_routes_keep_session_and_lock_checks(self):
        self.start(d_req('voyage:tiktok_vn_live_dashboard_traffic_source'))
        us=d_req('voyage:tiktok_us_target_invitation',2)
        self.assertFalse(self.allowed(us))
        self.review()
        self.assertTrue(self.allowed(us))
        self.assertTrue(self.allowed(d_req('voyage:shopee_vn_sales_orders',3)))
        self.assertFalse(self.allowed(d_req('voyage:tiktok_vn_live_dashboard_key_metrics',4)))
        self.assertFalse(self.allowed(d_req('five_rpa:tiktok_creator',5)))  # Shared VN profile.
        for change in (dict(phase='repair'),dict(h_parallel=False),dict(d_collection='vn_background'),
                       dict(previous={'source_turn':{'session_id':'session'}}),
                       dict(scope=us['scope']|dict(ledger_id=1))):
            self.assertFalse(self.allowed(us|change))
        for part,change in ((self.packet,dict(audit={'session':'another'})),(self.result,dict(lock_released=False)),
                            (self.proof,dict(no_inflight=False)),(self.req,dict(d_collection=None))):
            with patch.dict(part,change):
                self.assertFalse(self.allowed(us))
        self.assertTrue(self.packet['audit_needed'])

    def test_d_no_second_desktop(self):
        self.start(d_req('voyage:shopee_vn_sales_orders'))
        self.review()
        self.assertTrue(self.allowed(d_req('voyage:tiktok_us_target_invitation',2)))
        self.assertFalse(self.allowed(d_req('voyage:tiktok_vn_live_gmv_max_campaign',3)))
