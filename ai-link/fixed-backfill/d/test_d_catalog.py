"""No connection, browser, real scheduler, account or production executable."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import d_catalog as d

NOW = d.datetime.fromisoformat('2026-12-21T14:20:00+08:00').timestamp()
DAY = '2026-12-20'


def request(key='amazon_uk_ad_spend', day=DAY, index=0):
    route = [r for r in d.ROUTES.values() if r['key']==key][index]
    s = dict(job_code=route['job_code'],table=route['table'],account_id=route['account_id'],
             account_name=route['account_name'], business_day=day,ledger_id=501)
    stamp = '2026-12-21 11:00:00'
    return dict(ref='a'*32,phase='execute',source='rpa_D',scope=s,cd_targets=[dict(s,baseline_reported=stamp)],
                baseline_reported=stamp,automatic_report_day=stamp[:10],period_type=route['period'],phase_contract=3,
                task_deadline=NOW+5300,h_owner={'ordinary':1},d_collection=route['channel'],
                d_exclusive=not route['channel'])


def batch(req, day, rolling=False, shopee=False):
    item=dict(req['cd_targets'][0],ledger_id=502,business_day=day)
    req['cd_targets'].append(item)
    spec=dict(start=day,end=req['scope']['business_day'],members={'8':501,'9':502})
    if shopee:
        req.update(shopee_batch=spec,d_collection='shopee_desktop',d_exclusive=False)
    else:
        req['d_batch']=dict(spec,rolling=rolling,route=req['scope']['job_code'])
    return req


class Catalog(unittest.TestCase):
    def setUp(self):
        for p in (patch.object(d.time,'time',return_value=NOW),
                  patch.dict(os.environ,COMPUTERNAME='DESKTOP-EEOIIBE')):
            p.start()
            self.addCleanup(p.stop)

    def test_direct_routes_have_actual_argv(self):
        seen = set()
        for r in d.inventory()['routes']:
            if r['mode']!='direct':
                continue
            key=next(v['key'] for v in d.ROUTES.values() if v['job_code']==r['job_code'])
            idx = int(r['account_name']=='WIS.US' and key.startswith('five_rpa:'))
            req=request(key,{'week':'2026-W51','month':'2026-11'}.get(r['period_type'],
                        '2026-12-19' if idx or key=='tiktok_us_sample_progress' or ':us:' in key else DAY),idx)
            if key.endswith('affiliate'):
                batch(req,'2026-12-18',rolling=True)
            if key in ('shopee_vn_order_settlement','shopee_vn_return_refund'):
                batch(req,'2026-11-21',shopee=True)
            with self.subTest(route=key,idx=idx):
                mode,why,plan=d._plan(req,NOW)
                self.assertEqual(mode,'direct',why)
                cwd,args=d._command(req,plan,NOW+4000)
                self.assertIn(cwd,(d.ROOT,d.RPA,d.AMAZON))
                self.assertIn(str(cwd/'.venv/Scripts/python.exe'),args)
                self.assertNotIn('--live',args)
                self.assertNotIn('--scheduled',args)
                seen.add(key)
        self.assertGreaterEqual(len(seen),30)

    def test_amazon_original_keys_and_report_fields(self):
        source = [(1,dict(source_record_key='r1',amount=55,record_update_at=1))]
        first = SimpleNamespace(source_record_key='r1',amount=55)
        self.assertEqual(d._check_transaction_rows(source,[first]),1)
        for bad in ([],[first,first],[SimpleNamespace(source_record_key='r1',amount=5)],
                    [SimpleNamespace(source_record_key='r2',amount=55)]):
            with self.assertRaises(ValueError):
                d._check_transaction_rows(source,bad)

    def test_amazon_no_wider_scope(self):
        req = request('amazon-transactions:uk:15984052864301:dc9331c4bcdb')
        s = req['scope']
        payload = dict(s,table_name=s['table'],period_type='day',period=s['business_day'],source_type='rpa_D')
        d._check_transaction_payload(s,payload)
        for key in ('table_name','period_type','period','account_name','account_id','job_code','source_type'):
            with self.assertRaises(ValueError):
                d._check_transaction_payload(s,dict(payload,**{key:'different'}))

    def test_scope_cannot_supply_executable_or_flags(self):
        req=request()
        req['entry']='anything.cmd'
        req['command']='--dry-run'
        _,args=d._command(req,d._plan(req,NOW)[2],NOW+60)
        self.assertEqual(args[-4:],['--date',DAY,'--routes','amazon_uk_ad_spend'])
        req['scope']['job_code']+=' --force'
        self.assertEqual(d.inspect_target(req)['mode'],'agent')

    def test_temporal_and_access_restrictions(self):
        for key in ['temu_product_sales_management','five_rpa:xhs_orders']:
            self.assertEqual(d.inspect_target(request(key))['mode'],'agent')
        self.assertEqual(d.inspect_target(request('tiktok_us_target_invitation','2026-12-19'))['mode'],'agent')
        self.assertEqual(d.inspect_target(request('tiktok_us_target_invitation'))['mode'],'direct')
        self.assertEqual(d.inspect_target(request('tiktok_us_sample_progress'))['mode'],'agent')
        self.assertEqual(d.inspect_target(request('fastmoss_vn_creator_weekly','2026-W52'))['mode'],'wait')
        self.assertEqual(d.inspect_target(request('fastmoss_vn_creator_monthly','2026-12'))['mode'],'wait')

    def test_ad_requires_receiver_incremental_module(self):
        req=request('shopee_vn_ad_spend')
        with patch.object(Path,'is_file',return_value=False):
            self.assertEqual(d.inspect_target(req)['mode'],'agent')
            self.assertIn('write_mode_conflict',d.inspect_target(req)['reason'])
        with patch.object(Path,'is_file',return_value=True):
            mode,_,plan=d._plan(req,NOW)
            self.assertEqual(mode,'direct')
            cwd,args=d._command(req,plan,NOW+1200)
            self.assertEqual(cwd,d.ROOT)
            self.assertEqual(args[-2:],['--date',DAY])
            code=args[args.index('-c')+1]
            compile(code,'<isolated ad script>','exec')
            self.assertIn(repr(str(d.HERE/'shopee_ad_backfill.py')),code)
            self.assertNotIn('shopee_open_api.py',code)
            self.assertIn('-I',args)

    def test_channel_integrity(self):
        req=request('tiktok_us_target_invitation')
        req['d_collection']='vn_background'
        self.assertEqual(d.inspect_target(req)['mode'],'agent')
        req=request('tiktok_vn_live_dashboard_5min_trend')
        _,args=d._command(req,d._plan(req,NOW)[2],NOW+60,check=True)
        self.assertIn('scripts.d_live_backfill',args)
        self.assertIn('--check',args)
        self.assertNotIn('--live',args)
        req=request('shopee_vn_affiliate_orders')
        req.update(d_archive_only=True,d_collection='shopee_archive')
        self.assertEqual(d.inspect_target(req)['mode'],'agent')

    def test_rolling_scope_never_trusts_sender_command(self):
        req=batch(request('shopee_vn_return_refund'),'2026-11-21',shopee=True)
        req['shopee_batch']['script']='other.py'
        _,args=d._command(req,d._plan(req,NOW)[2],NOW+60)
        self.assertIn(str(d.ROOT/'shopee_return_rolling_collector.py'),args)
        self.assertNotIn('other.py',args)
        req['cd_targets'][1]['account_id']=4
        self.assertEqual(d.inspect_target(req)['mode'],'agent')

    def test_no_historical_widening(self):
        self.assertEqual(d.inspect_target(request('five_rpa:tiktok_affiliate'))['mode'],'agent')
        req=batch(request('tiktok_vn_finance_transactions'),'2026-12-18')
        self.assertEqual(d.inspect_target(req)['mode'],'agent')
        req['cd_targets'][1]['business_day']='2026-12-19'
        req['d_batch']['start']='2026-12-19'
        self.assertEqual(d.inspect_target(req)['mode'],'direct')
        prior=request()
        prior['cd_targets'][0]['baseline_reported']=prior['baseline_reported']='2026-12-20 06:00:00'
        prior['automatic_report_day']='2026-12-20'
        self.assertEqual(d.inspect_target(prior)['mode'],'direct')
        prior['cd_targets'][0]['baseline_reported']='2026-12-21 15:00:00'
        self.assertEqual(d.inspect_target(prior)['mode'],'agent')

    def test_no_process_without_permission_and_remaining_attempt(self):
        for override in [dict(h_owner={'ordinary':0}),dict(phase='audit'),dict(task_deadline=NOW),
                         dict(task_deadline=NOW+6000),dict(previous=dict(started=True))]:
            with patch.object(d.subprocess,'Popen') as popen:
                a=d.execute(dict(request(),**override))
                self.assertFalse(a['started'])
                popen.assert_not_called()

    def test_reservation_requires_all_fields(self):
        req=request('fastmoss_vn_creator_weekly','2026-W51')
        s=req['scope']
        row=dict(id=req['ref'],source_type=req['source'],job_code=s['job_code'],table_name=s['table'],
                 account_id=-s['ledger_id'],account_name='',shop_code='',period='2026-12-14',state='AUTO_HELD',
                 active=1,worker_id=None,started_at=None,message='已安排执行，等待生产启动证据',
                 native_spec=json.dumps(dict(period_type='week',ledger_period='2026-W51',
                                             rolling_start='2026-12-14',rolling_end=DAY)))
        self.assertTrue(d._reservation(req,[row]))
        self.assertFalse(d._reservation(req,[row,row]))
        for name in row:
            self.assertFalse(d._reservation(req,[dict(row,**{name:'{}'})]))

    def test_desktop_busy_cannot_start(self):
        with patch.object(d,'_busy',side_effect=d.Hold('busy')), patch.object(Path,'is_file',return_value=True), \
             patch.object(d.subprocess,'Popen') as popen:
            a=d.execute(request())
            self.assertEqual(a['status'],'wait')
            popen.assert_not_called()

    def test_only_fresh_event_can_finish(self):
        req=request()
        row=dict(id=501,period=DAY,state='READY',rows_count=2,actual=2,seq=12,success=True,date_column='stat_date')
        plan=d._plan(req,NOW)[2]
        self.assertEqual(d._answer(req,plan,[row],0)['status'],'completed')
        for bad in (dict(row,actual=3),dict(row,state='EMPTY'),dict(row,id=502),dict(row,success=False)):
            with self.assertRaises(ValueError):
                d._answer(req,plan,[bad],0)
        with self.assertRaises(ValueError):
            d._answer(req,plan,[row],1)

    def test_uncertain_never_falls_back_after_start(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(d,'HERE',Path(folder)), \
             patch.object(d,'_busy'), patch.object(d,'_window',return_value=NOW+3000), \
             patch.object(Path,'is_file',return_value=True), patch.object(d,'_read',return_value={'cursor':4}), \
             patch.object(d.subprocess,'CREATE_NEW_PROCESS_GROUP',0,create=True), patch.object(d.subprocess,'Popen') as popen:
            popen.return_value.pid=88
            popen.return_value.wait.side_effect=subprocess.TimeoutExpired('collector',30)
            self.assertEqual(d.execute(request())['status'],'uncertain')
            self.assertEqual(d.execute(request())['status'],'uncertain')
            self.assertEqual(popen.call_count,1)

    def test_pending_journal_and_mixed_receipts_are_not_success(self):
        with tempfile.TemporaryDirectory() as folder,patch.object(d,'ROOT',Path(folder)):
            file=d.ROOT/'var/data_availability/journal.sqlite3'
            file.parent.mkdir(parents=True)
            db=sqlite3.connect(file)
            self.addCleanup(db.close)
            req=request()
            route=d._find(req['scope'])
            ident=json.dumps([route['key'],route['table'],DAY,route['account_id']])
            db.execute('create table events(seq integer primary key,identity text,status text,pid integer)')
            db.execute("insert into events values(1,?,'pending',2)",(ident,))
            db.commit()
            with self.assertRaises(d.Hold):
                d._events(req,route,None)
            db.execute("update events set status='sent'")
            db.execute("alter table events add column created_at text default '2026-12-21T06:20:00+00:00'")
            db.commit()
            self.assertEqual(d._events(req,route,None),1)
            cursor=dict(seq=0,started=NOW,ended=NOW+180)
            self.assertEqual(d._events(req,route,cursor)[DAY]['pid'],2)
            with self.assertRaises(ValueError):
                d._events(req,route,dict(cursor,started=NOW+100))
            db.execute("insert into events(seq,identity,status,pid) values(2,?,'sent',3)",(ident,))
            db.commit()
            with self.assertRaises(ValueError):
                d._events(req,route,cursor)
            db.close()
