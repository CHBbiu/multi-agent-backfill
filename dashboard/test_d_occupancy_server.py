import sqlite3
import json
import unittest
import time
from unittest.mock import patch
import d_occupancy as o

class Occupancy(unittest.TestCase):
    def setUp(self):
        ts=time.time()
        day=o.cd_wire.datetime.fromtimestamp(ts-10,o.cd_wire.ZONE)
        biz=day.date().isoformat()
        stamp=day.isoformat()
        scope=dict(table="amazon_uk_ad_spend_record",ledger_id=550249,account_id=None,account_name="WIS Store",
                   job_code="voyage:amazon_uk_ad_spend",business_day=biz)
        self.req=dict(ref="1"*32,phase='execute',phase_contract=3,source='rpa_D',scope=scope,
             period_type='day',automatic_report_day=biz,cd_direct='cd-fixed-2',cd_issued=ts,h_owner={"ordinary":3},
             cd_targets=[dict(scope,baseline_reported=stamp)],baseline_reported=stamp,d_exclusive=True)
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript("""CREATE TABLE dispatch(id,gap_id,machine,phase,receipt);
           CREATE TABLE gap(id,ledger,source,state);
           CREATE VIEW eligible_gap AS SELECT * FROM gap;
           INSERT INTO gap VALUES(1,550249,'rpa_D','assigned');""")
        self.rec=dict(req=self.req,guard=True,submission_started=True,launch_pending=True,receiver='rpa_D')
        self.db.execute("INSERT INTO dispatch VALUES(?,1,'rpa_D','execute',?)",
                        (self.req['ref'],json.dumps(self.rec)))
        self.p=dict(ref=self.req['ref'],nonce='b'*32,scope_hash=o.fingerprint(self.req),instance=o.INSTANCE)
        self.job=dict(instance=o.INSTANCE,id='1'*32,source_type='rpa_D',job_code=scope['job_code'],account_id=-550249,
                  account_name=scope['account_name'],shop_code='',table_name=scope['table'],period=biz,active=1,
                  state='AUTO_HELD',worker_id=None,started_at=None,native_spec='{"period_type":"day"}',message='已安排执行，等待生产启动证据')
    def test_ledger(self):
        self.assertTrue(o.valid(self.p))
        self.assertEqual(o.d_catalog._scope_hash(self.req),self.p['scope_hash'])
        self.assertEqual(o.dispatched(self.db,self.p,time.time()),self.req)
        for key in self.p:
            self.assertFalse(o.valid(dict(self.p,**{key:"bad"})))
        for key in ('ref','scope_hash'):
            self.assertFalse(o.dispatched(self.db,dict(self.p,**{key:"a"*len(self.p[key])}),time.time()))
        self.db.execute("UPDATE gap SET state='closed'")
        self.assertFalse(o.dispatched(self.db,self.p,time.time()))
    def test_no_repeat(self):
        for rec in (dict(self.rec,guard=False),dict(self.rec,task_expired=1),dict(self.rec,submission_started=False),
                    dict(self.rec,launch_pending=False),dict(self.rec,receiver='rpa_C'),dict(self.rec,audit_needed=True),
                    dict(self.rec,execution_watch={'stop_requested':time.time()}),dict(self.rec,observed_end=True),
                    dict(self.rec,req=dict(self.req,cd_exception="review")),dict(self.rec,cd_handoff=True)):
            self.db.execute("UPDATE dispatch SET receipt=?",(json.dumps(rec),))
            self.assertFalse(o.dispatched(self.db,self.p,time.time()))
    def test_clock_may_arrive_but_not_expire(self):
        self.assertEqual(o.stable(dict(self.req,task_deadline=time.time()+10)),o.stable(self.req))
        self.assertNotEqual(o.stable(dict(self.req,h_owner={'ordinary':1})),o.stable(self.req))
        expired=dict(self.rec,req=dict(self.req,task_deadline=time.time()-1))
        self.db.execute("UPDATE dispatch SET receipt=?",(json.dumps(expired),))
        with self.assertRaises(ValueError):
            o.dispatched(self.db,self.p,time.time())
    def test_actual_reservation(self):
        with patch.object(o.storage,'query',return_value=[self.job]) as call:
            self.assertTrue(o.matches(None,self.req))
            for key in self.job:
                call.return_value=[dict(self.job,**{key:'x' if key!='native_spec' else '{}'})]
                self.assertFalse(o.matches(None,self.req),key)
            for jobs in ([],[self.job,self.job]):
                call.return_value=jobs
                self.assertFalse(o.matches(None,self.req))
    def test_peer(self):
        line=b'PROXY TCP4 100.96.17.33 100.92.193.79 4042 18943\r\n'
        with patch.object(o,'node_verified_at',time.monotonic()):
            self.assertTrue(o.peer(line))
            self.assertFalse(o.peer(line.replace(b'18943',b'9443')))
            self.assertFalse(o.peer(line.replace(b'.33',b'.37')))
        with patch.object(o,'node_verified_at',time.monotonic()-100):
            self.assertFalse(o.peer(line))

if __name__=='__main__':
    unittest.main()
