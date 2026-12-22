"""Offline tests for D's scoped, live reservation check. No database or network."""
import hashlib
import json
import os
import sys
from types import ModuleType
import unittest
from unittest.mock import Mock, patch

import d_catalog as d


class DriverError(Exception):
    def __init__(self, code=1142, invalidated=False):
        self.orig=Exception(code,'fixture')
        self.connection_invalidated=invalidated


class Occupancy(unittest.TestCase):
    def setUp(self):
        # The controller test environment does not need D's production DB drivers.
        sql=ModuleType('sqlalchemy')
        sql.text=str
        sql.exc=ModuleType('sqlalchemy.exc')
        sql.exc.DBAPIError=DriverError
        self.enterContext(patch.dict(sys.modules,{'sqlalchemy':sql,'sqlalchemy.exc':sql.exc}))
        self.enterContext(patch.dict(os.environ,COMPUTERNAME='DESKTOP-EEOIIBE'))
        self.now=self.enterContext(patch.object(d.time,'time',return_value=100))
        self.https=self.enterContext(patch.object(d.http.client,'HTTPSConnection'))
        self.client=self.https.return_value
        self.res=self.client.getresponse.return_value
        self.res.status=200
        self.res.read.side_effect=lambda n:self.reply()[:n]
        self.s=dict(ledger_id=101,job_code='voyage:amazon_uk_ad_spend',table='amazon_uk_ad_spend_record',
                    account_id=-7,account_name='WIS Store',business_day='2026-12-19')
        stamp='2026-12-21 08:09:10'
        self.req=dict(source='rpa_D',ref='a'*32,cd_direct='cd-fixed-2',phase='execute',phase_contract=3,
                      period_type='day',scope=self.s,d_exclusive=True,task_deadline=1000,
                      cd_targets=[dict(self.s,baseline_reported=stamp)],baseline_reported=stamp)
        self.job=dict(id=self.req['ref'],source_type='rpa_D',job_code=self.s['job_code'],state='AUTO_HELD',
                      table_name=self.s['table'],account_id=-7,account_name='WIS Store',shop_code='-7',
                      period='2026-12-19',active=1,worker_id=None,started_at=None,
                      native_spec='{"period_type":"day"}',message='已安排执行，等待生产启动证据')
        self.ledger=dict(id=101,period='2026-12-19',state='UNKNOWN',rows_count=None,reported_at=stamp)
        self.ident=dict(instance='67faaf47983720a5',db_account='fandow_voyager@%')
        self.jobs=DriverError()
        self.conn=Mock()
        self.conn.dialect.name='mysql'
        self.conn.execute.side_effect=self.query

    def query(self,sql,params=None):
        self.assertTrue(sql.startswith('SELECT '))
        output=Mock()
        if 'availability_backfill_job' in sql:
            self.assertEqual(params,dict(ref=self.req['ref'],tbl=self.s['table'],job=self.s['job_code']))
            if isinstance(self.jobs,Exception):
                raise self.jobs
            output.mappings().all.return_value=self.jobs
        elif 'CURRENT_USER()' in sql:
            self.assertIn('LEFT(SHA2(@@server_uuid,256),16)',sql)
            output.mappings().one.return_value=self.ident
        else:
            self.assertIn('data_availability_status',sql)
            if isinstance(self.ledger,Exception):
                raise self.ledger
            output.mappings().all.return_value=[self.ledger]
        return output

    def payload(self):
        return json.loads(self.client.request.call_args.kwargs['body'])

    def reply(self,**changes):
        data=dict(self.payload(),held=True)
        data.update(changes)
        return json.dumps(data).encode()

    def check(self,req=None,before=True):
        return d._ledger(self.conn,self.req if req is None else req,before)

    def test_direct_account_stays_local_even_on_conflicts(self):
        self.jobs=[self.job]
        self.assertEqual(self.check(),[self.ledger])
        for self.jobs in ([],[self.job,self.job],[dict(self.job,state='RELEASED')],[dict(self.job,worker_id=1)]):
            with self.assertRaises(d.Hold):
                self.check()
        self.https.assert_not_called()

    def test_1142_only_and_no_network_on_unconfirmed_identity(self):
        for self.jobs in (DriverError(1045),DriverError(2013),DriverError('1142'),DriverError(1142,True),
                          TimeoutError('1142'),ValueError('1142')):
            with self.assertRaises(d.Hold):
                self.check()
        self.jobs=DriverError()
        self.conn.dialect.name='other'
        with self.assertRaises(d.Hold):
            self.check()
        self.conn.dialect.name='mysql'
        for field in ('instance','db_account'):
            with patch.dict(self.ident,{field:'other'}),self.assertRaises(d.Hold):
                self.check()
        for override in (dict(source='rpa_C'),dict(cd_direct='cd-fixed-1'),dict(phase='audit'),
                         dict(phase_contract=1),dict(cd_exception='review'),dict(previous={'run_id':1}),
                         dict(temu_owner=True),dict(task_deadline=99)):
            with self.assertRaises(d.Hold):
                self.check(dict(self.req,**override))
        self.https.assert_not_called()

    def test_fresh_nonce_on_every_check_and_only_expected_fields(self):
        self.assertEqual(self.check(),[self.ledger])
        self.https.assert_called_once_with('127.0.0.1',18834,timeout=12)
        self.client.set_tunnel.assert_called_once_with('laptop-p1k1lsa6.tail909826.ts.net',9443)
        self.assertEqual(self.client.request.call_args.args,('POST','/d/held'))
        p=self.payload()
        self.assertEqual(set(p),{'ref','nonce','instance','scope_hash'})
        self.assertRegex(p['nonce'],'^[a-f0-9]{32}$')
        self.assertEqual(p['ref'],self.req['ref'])
        self.assertEqual(p['instance'],self.ident['instance'])
        fields=('source','ref','scope','period_type','cd_targets','d_batch','range_batch',
                'shopee_batch','paired_batch','d_collection','d_exclusive','baseline_reported')
        expected={k:self.req.get(k) for k in fields}
        encoded=json.dumps(expected,ensure_ascii=False,separators=(',',':'),sort_keys=True).encode()
        self.assertEqual(p['scope_hash'],hashlib.sha256(encoded).hexdigest())
        # Prior positive response replayed with the next request must not work.
        old=self.reply()
        self.res.read.side_effect=lambda n:old
        with self.assertRaises(d.Hold):
            self.check()
        self.assertNotEqual(p['nonce'],self.payload()['nonce'])
        self.assertEqual(self.client.close.call_count,2)

    def test_reject_bad_status_echo_and_malformed_data(self):
        for status in (301,401,403,500):
            self.res.status=status
            with self.assertRaises(d.Hold):
                self.check()
        self.res.status=200
        for extra in (dict(ref='b'*32),dict(instance='other'),dict(scope_hash='no'),dict(nonce='bad'),
                      dict(held=False),dict(held=1),dict(held='true'),dict(other=True)):
            self.res.read.side_effect=lambda n:self.reply(**extra)
            with self.assertRaises(d.Hold):
                self.check()
        for blob in (b'',b'null',b'{}',b'[]',b'{',b'\xff',b' '*2049):
            self.res.read.side_effect=lambda n:blob
            with self.assertRaises(d.Hold):
                self.check()
        self.res.read.side_effect=lambda n:b'{"held":false,'+self.reply()[1:]
        with self.assertRaises(d.Hold):
            self.check()

    def test_timeout_stops_without_retry(self):
        self.client.getresponse.side_effect=TimeoutError()
        with self.assertRaises(d.Hold):
            self.check()
        self.client.request.assert_called_once()
        self.client.close.assert_called_once()

    def test_fresh_controller_result_never_replaces_ledger(self):
        self.ledger['state']='READY'
        with self.assertRaises(d.Hold):
            self.check()
        with self.assertRaises(ValueError):
            self.check(before=False)
        self.ledger['reported_at']='2026-12-21 09:12:22'
        self.assertEqual(self.check(before=False),[self.ledger])
        self.https.assert_called_once()
        self.ledger=DriverError()
        with self.assertRaises(DriverError):
            self.check(before=False)
        self.https.assert_called_once()

    def test_scope_changes_and_batch_binding(self):
        req=dict(self.req,d_batch={'start':'2026-12-19','members':{'1':101,'2':102}},
                 scope=dict(self.s,account_name='测试店'))
        digest=d._scope_hash(req)
        self.assertEqual(d._scope_hash(dict(reversed(list(req.items())))),digest)
        for change in (dict(d_batch=None),dict(scope=self.s),dict(d_exclusive=False),
                       dict(baseline_reported='later'),dict(cd_targets=[])):
            self.assertNotEqual(d._scope_hash(dict(req,**change)),digest)
