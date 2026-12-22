"""Offline catalogue and receipt fixtures; no production imports or collection."""
import copy
from datetime import datetime,timedelta
from types import SimpleNamespace
import time
import unittest
from unittest.mock import patch

import c_catalog as c


def make(task='pdd_promotion',table=None):
    shop='样本'
    alias='store01'
    aid=None
    base=datetime.fromtimestamp(time.time(),c.old.BJ)
    day=base.date()-timedelta(days=1)
    if task in c.JD:
        alias='jd-001'
        aid=10
        suffix=alias+'.'+c.digest(shop,12)+('.快车' if task=='jd_promotion_daily' else '')
    elif task==c.JDF:
        alias='1234567'
        suffix=c.digest(alias)
    elif task==c.WX:
        alias='67858198'
        aid=int(alias)
        suffix=shop
    else:
        suffix=c.digest(shop+'|'+alias)
    name=shop if task==c.WX else f'{shop} [{alias}]'
    tables=[table] if table else c.ROUTES[task]
    if task==c.ORDERS:
        tables=list(tables)*14
    rows=[dict(job_code=task+'.'+suffix,table=t,account_id=aid,account_name=name,
               business_day=str(day-timedelta(days=i if task==c.ORDERS else 0)),
               ledger_id=800+i,baseline_reported=str(base-timedelta(seconds=90))) for i,t in enumerate(tables)]
    lead=rows[0].copy()
    req=dict(source='rpa_C',ref='a'*32,phase='execute',period_type='day',phase_contract=3,
             task_deadline=time.time()+600,i_owner={'ordinary':1},cd_targets=rows,scope=lead,
             baseline_reported=lead.pop('baseline_reported'),reason='task_not_run')
    if task==c.ORDERS:
        req['range_batch']=dict(start=rows[-1]['business_day'],end=str(day))
    elif len(rows)>1:
        req['paired_batch']=dict(members={r['table']:r['ledger_id'] for r in rows})
    return req


def receipt(req):
    task,shop,key,day=c.parse(req)
    schema=c.MARKETING if task==c.WX else c.FIN if task==c.JDF else c.NEW
    rows,counts={},{}
    for t in req['cd_targets']:
        i=t['ledger_id']
        counts[i]={schema:3 if task!=c.WX else 1}
        marker=('task_id=' if task in c.JD else 'run_id=')+'original'
        rows[i]=dict(id=i,source_type='rpa_C',job_code=t['job_code'],table_name=t['table'],
                     account_id=t['account_id'],account_name=t['account_name'],period=t['business_day'],
                     period_type='day',reported_at=str(datetime.now(c.old.BJ)),state='READY',
                     rows_count=counts[i][schema],reason=marker)
    return [req,SimpleNamespace(task=task),counts,rows,'original',time.time()-1]


class Catalogue(unittest.TestCase):
    def test_every_daily_table_with_its_full_scope(self):
        inv=c.inventory()
        self.assertEqual(len(inv['routes']),15)
        self.assertEqual(len(c.ROUTES),10)
        for task in c.ROUTES:
            req=make(task)
            before=copy.deepcopy(req)
            self.assertEqual(c.inspect_target(req)['mode'],'direct',task)
            self.assertEqual(before,req)

    def test_single_report_selector(self):
        for table,report in c.PROMO.items():
            req=make(table=table)
            mode=c.inspect_target(req)
            self.assertEqual(mode['mode'],'direct')
            b=SimpleNamespace(arguments=lambda t,d:['--shop-name','样本'])
            args=c.args_for(b,SimpleNamespace(task='pdd_promotion'),req,'')
            self.assertEqual(args[-2:],['--report',report])

    def test_partial_sets_rejected(self):
        for task in (c.WX,'pdd_daily',c.ORDERS,'pdd_promotion'):
            req=make(task)
            req['cd_targets'].pop()
            self.assertEqual(c.inspect_target(req)['mode'],'agent')

    def test_wrong_task_or_account(self):
        for k,v in (('job_code','pdd_daily.abc'),('account_name','样本 [task]'),
                    ('table','pdd_sales_order_detail'),('account_id',-1)):
            req=make()
            req['scope'][k]=v
            self.assertEqual(c.inspect_target(req)['mode'],'agent')

    def test_jd_trade_needs_positive_proof_that_no_other_board_is_changed(self):
        with patch.object(c.subprocess,'run') as run:
            for line,code,ok in ((b'board',0,False),(b'standalone',1,False),
                                 (b'',0,False),(b'standalone',0,True)):
                run.return_value=SimpleNamespace(returncode=code,stdout=line)
                self.assertEqual(c.standalone_trade('jd-002'),ok)
            self.assertRaises(c.ScopeError,c.standalone_trade,'--arbitrary')

    def test_private_bridge_rejects_unrelated_report_before_sending(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        import json
        req=make(table=next(iter(c.PROMO)))
        t=req['scope']
        event=dict(task_id='pdd_promotion',job=t['job_code'],table='other',
                   period=t['business_day'],state='READY',count=1,run_id='one')
        bridge=SimpleNamespace(local=Mock(),replay_scope=Mock(),flush=Mock())
        bridge.local.execute.return_value=[(json.dumps(event),)]
        target=SimpleNamespace(task='pdd_promotion',job=t['job_code'])
        with patch.object(c,'snapshot',return_value=({800:{c.NEW:1}},{})):
            self.assertRaises(c.ScopeError,c.flush,None,req,target,bridge,'one')
        bridge.flush.assert_not_called()

    def test_no_fallback_after_launch_uncertainty(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import Mock
        req=make(table=next(iter(c.PROMO)))
        proc=Mock()
        proc.wait.side_effect=c.subprocess.TimeoutExpired('cmd',2)
        with tempfile.TemporaryDirectory() as tmp,patch.object(c,'STATE',Path(tmp)), \
             patch.object(c.old,'PYTHON',Path(c.sys.executable)), \
             patch.dict(c.os.environ,COMPUTERNAME=c.old.HOST), \
             patch.object(c.subprocess,'Popen',return_value=proc) as popen:
            self.assertEqual(c.execute(req)['status'],'uncertain')
            self.assertEqual(c.execute(req)['status'],'uncertain')
            popen.assert_called_once()

    def test_jd_disabled(self):
        req=make(c.JDF)
        for s in [req['scope'],*req['cd_targets']]:
            s.update(job_code=c.JDF+'.'+c.digest('383724'),account_name='样本 [383724]')
        self.assertEqual(c.inspect_target(req)['mode'],'agent')

    def test_limited_date_not_claimed(self):
        for task in ('pdd_review','pdd_daily',c.WX):
            req=make(task)
            for s in [req['scope'],*req['cd_targets']]:
                s['business_day']=str(datetime.now(c.old.BJ).date()-timedelta(days=2))
            self.assertEqual(c.inspect_target(req)['mode'],'agent')

    def test_continuations_never_launch(self):
        for data in ({'reason':'Timeout waiting for event "download"'},
                     {'cd_exception':'已在途'},{'previous':{'order_checkpoint':{'pending':2}}}):
            req={**make(c.ALI),**data}
            with patch.object(c.subprocess,'Popen') as popen:
                result=c.execute(req)
            popen.assert_not_called()
            self.assertEqual(result['status'],'needs_agent')
            self.assertTrue(result['confirmed_not_started'])

    def test_day_order_must_be_contiguous(self):
        req=make(c.ORDERS)
        req['cd_targets'][3]['business_day']=req['cd_targets'][4]['business_day']
        self.assertEqual(c.inspect_target(req)['mode'],'agent')

    def test_exact_receipt_for_all_scopes(self):
        for task in c.ROUTES:
            req=make(task)
            answer=c.terminal(*receipt(req))
            self.assertEqual(answer['run_id'],'original')
            self.assertTrue(answer['round_finished'])
            self.assertEqual(answer['ledger_ids'],[t['ledger_id'] for t in req['cd_targets']])
            if task==c.ORDERS:
                self.assertEqual(len(answer['daily']),14)
            if req.get('paired_batch'):
                self.assertEqual(set(answer['table_results']),set(c.ROUTES[task]))

    def test_late_other_job_or_other_count_fails(self):
        for k,v in (('reason','run_id=other'),('rows_count',77),('reported_at','2000-01-01'),
                    ('account_name','unknown'),('period','2001-01-01'),('table_name','other')):
            args=receipt(make('pdd_daily'))
            args[3][801][k]=v
            self.assertRaises(c.ScopeError,c.terminal,*args)

    def test_all_destination_counts_required(self):
        self.assertRaises(c.ScopeError,c.verify_counts,{c.NEW:1,c.ECOM:0},'jd_promotion_daily',1)
        self.assertRaises(c.ScopeError,c.verify_counts,{c.NEW:2,c.ECOM:2},c.ALI,2)

    def test_event_bound_to_original(self):
        req=make(table=next(iter(c.PROMO)))
        item=req['cd_targets'][0]
        task,shop,key,_=c.parse(req)
        target=SimpleNamespace(job=item['job_code'])
        e=dict(count=2,task_id=task,shop=shop,account_key=key,run_id='original',job=target.job,
               table=item['table'],period=item['business_day'],state='READY')
        c.verified_event(target,e,item,'original',{c.NEW:2})
        for bad in (dict(e,run_id='wrong'),dict(e,account_key='other'),dict(e,count=3),dict(e,state='UNKNOWN')):
            self.assertRaises(c.ScopeError,c.verified_event,target,bad,item,'original',{c.NEW:2})
