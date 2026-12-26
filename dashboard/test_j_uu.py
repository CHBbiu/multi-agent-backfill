import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import time
import sqlite3

import unknown_agent
import unknown_dispatch as dispatch
import unknown_watch
import j_uu as fallback
import j_uu_task as task
import j_uu_source as source

REF='1'*32


def ledger(table=source.JD):
    code,aid,name,*_=source.ROUTES[table]
    today=dt.datetime.now(source.BJ).date()
    return dict(source_type='rpa_J',table_name=table,job_code=code,period_type='day',
                id=99,period=str(today-dt.timedelta(days=1)),account_id=aid,account_name=name,
                state='UNKNOWN',reason='generation_timeout',reported_at=str(today)+' 00:00:00')


def setup_case(db,phase='check',table=source.JD):
    row=ledger(table)
    req=unknown_agent.request(row,phase,REF,{})
    req.update(baseline_reported=row['reported_at'],automatic_report_day=row['reported_at'][:10])
    if phase=='execute':
        req['previous']['plan']=source.expected_plan(req['scope'])
    with db:
        db.execute("""INSERT INTO gap(id,ledger,identity,source,tbl,period,payload,observed,due,state)
            VALUES (1,99,?,'rpa_J',?,?,?,?,?,'assigned')""",
            (unknown_watch.identity(row),table,row['period'],json.dumps(row),time.time()-901,time.time()-1))
        db.execute("INSERT INTO dispatch VALUES(?,1,'rpa_J',?,?,?,?)",
                   (REF,table,phase,json.dumps(dict(req=req)),time.time()))
    return row,req


class Fallback(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.out=Path(self.temp.name)
        for ctx in (patch.object(fallback,'OUT',self.out),
                    patch.object(dispatch,'held',return_value=True),patch('solution_memory.lookup',return_value={'status':'miss','cases':[]}),
                    patch.object(dispatch,'overlaps_original_delivery',return_value=False),
                    patch.object(dispatch,'plan_ok',return_value=True)):
            ctx.start()
            self.addCleanup(ctx.stop)
        self.db=unknown_watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.conn=Mock()

    def flight(self):
        return self.db.execute('select * from dispatch').fetchone()

    def receipt(self):
        return json.loads(self.flight()['receipt'])

    def step(self,row,remote):
        with patch.object(dispatch,'latest',return_value=row), patch.object(dispatch,'remote_poll',remote):
            dispatch.run_flight(self.db,self.conn,self.flight(),automatic=True)

    def test_real_check_offline_then_ready_plan(self):
        row,req=setup_case(self.db)
        self.step(row,Mock(side_effect=TimeoutError()))
        receipt=self.receipt()
        self.assertEqual(receipt['j_uu']['action'],'probe')
        self.assertTrue(receipt['j_uu']['never_sent'])
        with patch.object(task,'target',return_value={}), patch.object(task,'transport',return_value={
            'action':'probe','ref':REF,'host':source.HOST,'ledger':'UNKNOWN','link':'absent'}) as transport:
            task.once(self.db)
        self.assertEqual(transport.call_args.args[1]['action'],'probe')
        finish=Mock()
        with patch.object(dispatch,'complete',finish):
            self.step(row,Mock(side_effect=AssertionError))
        plan=finish.call_args.args[5]
        self.assertEqual(plan['status'],'ready')
        self.assertEqual(plan['recovery_source'],'j_uu')
        self.assertEqual(plan['account_value'],row['account_name'])

    def test_healthy_ai_does_not_switch(self):
        row,req=setup_case(self.db)
        def online(req,receipt,save):
            receipt['j_uu']['never_sent']=False
            receipt['session']='x'
            save(receipt)
        self.step(row,online)
        self.assertNotIn('pending',self.receipt()['j_uu'])
        self.assertFalse(self.receipt()['j_uu']['fallback'])

    def test_lost_post_never_converted_to_business_launch(self):
        row,req=setup_case(self.db,'execute')
        req['previous']['plan'].pop('recovery_source')
        self.db.execute("update dispatch set receipt=?",(json.dumps({'req':req}),))
        client=Mock()
        client.tool.side_effect=[{'peers':[dict(peer='rpa_J_code',online=True)]}, TimeoutError()]
        with patch.object(unknown_agent,'StdioLink',return_value=client),patch.object(
                unknown_agent,'remote_target',return_value=('rpa_J_code',{})):
            self.step(row,unknown_agent.remote_poll)
        r=self.receipt()
        self.assertFalse(r['j_uu']['never_sent'])
        self.assertEqual(r['j_uu']['action'],'probe')
        assert client.tool.call_args.args[0]=='start_session'
        for link in ('unknown','absent','running'):
            self.assertIsNone(fallback.interpret(req,r,dict(host=source.HOST,ref=REF,action='probe',link=link)))

    def test_model_stall_reads_original_never_reexecutes(self):
        row,req=setup_case(self.db,'execute')
        u=dict(never_sent=False,since=time.time()-610)
        r=dict(guard=True,session='sid',request_id='a',j_uu=u)
        fallback.poll(req,r,Mock(),lambda:None,Mock(side_effect=AssertionError))
        self.assertEqual(u['action'],'probe')
        info=dict(host=source.HOST,ref=REF,link='running',session='sid',model_timeout=True,action='probe',
                  verified=True,source_report=True,business_trace=True,reported=row['reported_at']+'1')
        self.assertIsNone(fallback.interpret(req,r,info))
        self.assertIsNone(fallback.interpret(req,r,dict(info,session='b',link='ended')))
        self.assertIsNone(fallback.interpret(req,r,dict(info,business_trace=False,link='ended')))
        self.assertEqual(fallback.interpret(req,r,dict(info,link='ended'))['status'],'completed')

    def test_execute_after_fallback_lost_uu_receipt_follow_only(self):
        row,req=setup_case(self.db,'execute')
        self.step(row,Mock(side_effect=AssertionError))
        saved=self.receipt()
        self.assertEqual(saved['j_uu']['action'],'execute')
        self.assertTrue(saved['j_uu']['committed'])
        with patch.object(task,'target',return_value={}),patch.object(task,'transport',side_effect=TimeoutError) as t, \
                patch('storage.connect',return_value=Mock()),patch.object(dispatch,'latest',return_value=row):
            task.once(self.db)
            self.assertEqual(t.call_args.args[1]['action'],'execute')
            packet=task.packet_for(self.db,*task.snapshot(self.db))
            self.assertEqual(packet['action'],'follow')
        self.step(row,Mock(side_effect=AssertionError))
        saved=self.receipt()
        saved['j_uu']['next']=0
        self.db.execute('update dispatch set receipt=?',(json.dumps(saved),))
        self.step(row,Mock(side_effect=AssertionError))
        self.assertEqual(self.receipt()['j_uu']['action'],'follow')
        info=dict(host=source.HOST,ref=REF,action='finished',ok=True,verified=True,source_report=True,count=6)
        with patch.object(task,'target',return_value={}),patch.object(task,'transport',return_value=info):
            task.once(self.db)
        with patch.object(dispatch,'complete') as finish,patch.object(self.conn,'cursor',return_value=Mock(
                __enter__=Mock(return_value=Mock()),__exit__=Mock(return_value=False))):
            self.step(row,Mock(side_effect=AssertionError))
        answer=finish.call_args.args[5]
        self.assertEqual(answer['run_id'],'uu-'+REF)
        self.assertTrue(answer['terminal'] and answer['full_scope_verified'])

    def test_invalid_or_paused_does_not_admit(self):
        row,req=setup_case(self.db,'execute')
        for change in (dict(source='rpa_D'),dict(pilot=True),dict(phase='repair'),dict(period_type='month'),
                       dict(scope=dict(req['scope'],account_id=77)),dict(scope=dict(req['scope'],account_name='wrong'))):
            self.assertFalse(fallback.eligible(dict(req,**change)))
        gap=self.db.execute('select * from gap').fetchone()
        def ok(data,**kwargs):
            return fallback.permit(req,dict(guard=True),gap,data,paused=kwargs.get('paused'),conflict=kwargs.get('conflict'))
        self.assertTrue(ok(row))
        for invalid in [dict(row,state='READY'),dict(row,reason='invalid_credentials'),
                        dict(row,account_id=55),dict(row,reported_at='2020-01-01')]:
            self.assertFalse(ok(invalid))
        self.assertFalse(ok(row,conflict=True))
        self.assertFalse(ok(row,paused=True))
        gap=dict(gap,attempts=3)
        self.assertFalse(ok(row))

    def test_latest_success_retains_real_origin(self):
        row,req=setup_case(self.db)
        u=dict(never_sent=False,committed=False)
        r=dict(j_uu=u,session='original')
        info=dict(host=source.HOST,ref=REF,request_id='first',action='probe',link='ended',
                  session='original',source_report=True,verified=True,ledger='READY',model_timeout=True)
        result=fallback.interpret(req,r,info)
        self.assertFalse(result['started'])
        self.assertEqual(result['route'],'uu')
        self.assertEqual(r['request_id'],'first')
        self.assertIsNone(fallback.interpret(req,r,dict(info,request_id='different')))
        self.assertIsNone(fallback.interpret(req,r,dict(info,link='running')))

    def test_source_guard_requires_exact_single_hold_and_binding(self):
        row,req=setup_case(self.db,'execute')
        p=dict(req['scope'],baseline=row['reported_at'],ref=REF)
        job=dict(row,id=REF,state='AUTO_HELD')
        account=dict(row,browser_port=22360)
        def check(holds,accounts):
            with patch.object(source,'dt',wraps=dt) as clock,patch.object(
                    source,'query',side_effect=[[row],[dict(n=0)],holds,accounts]):
                clock.datetime.now.return_value=dt.datetime.fromisoformat(row['reported_at'])
                return source.inspect_db(Mock(),p)
        self.assertNotIn('block',check([job],[account]))
        for holds in ([],[job,job],[dict(job,id='other')],[dict(job,account_id=82)]):
            self.assertEqual(check(holds,[account])['block'],'guard')
        self.assertEqual(check([job],[account,account])['block'],'binding')

    def test_credential_error_preserved(self):
        row,req=setup_case(self.db,'execute')
        r=dict(j_uu=dict(committed=True))
        result=fallback.interpret(req,r,dict(host=source.HOST,ref=REF,action='finished',ok=False,
                                             reason_code='invalid_credentials'))
        self.assertEqual(result['status'],'failed')
        self.assertTrue(dispatch.executor_policy.credentials(result))
        self.assertTrue(result['started'])

    def test_j_target_uses_verified_alias_and_terminal_check(self):
        import hashlib, uu_fallback
        device=dict(deviceName='rpa_J',deviceId='j-id',isOnline=True)
        with patch.dict(uu_fallback.DEVICE_DIGESTS,{'rpa_J':hashlib.sha256(b'j-id').hexdigest()}), \
                patch.object(task,'device_inventory',return_value=[device]), \
                patch.object(task,'run_command',return_value=Mock(returncode=0,stdout='{"success":true}')) as probe:
            self.assertEqual(task.target(),device)
            self.assertEqual(probe.call_count,1)
            device['deviceId']='wrong'
            with self.assertRaises(RuntimeError):
                task.target()
            self.assertEqual(probe.call_count,1)

    def test_no_production_on_nonmatching_host_and_no_device(self):
        row,req=setup_case(self.db,'execute')
        with patch.dict(source.os.environ,{'COMPUTERNAME':'not-j'}):
            self.assertRaises(ValueError,source.handle,dict(req['scope'],action='execute',ref=REF))
        with patch.object(task,'device_inventory',return_value=[dict(deviceName=source.HOST,isOnline=False)]):
            self.assertRaises(RuntimeError,task.target)

    def test_task_route_and_mogujie(self):
        row,req=setup_case(self.db,'check',source.MG)
        self.assertTrue(fallback.mapping(row,source.expected_plan(req['scope'])))
        self.assertFalse(fallback.mapping(dict(row,account_id=76),source.expected_plan(req['scope'])))
        with patch.object(task,'device_inventory',return_value=[dict(deviceName=source.HOST,isOnline=True)]*2):
            self.assertRaises(RuntimeError,task.target)

    def test_expired_claim_and_source_scope(self):
        row,req=setup_case(self.db,'execute')
        u=dict(committed=True)
        info=dict(host=source.HOST,ref=REF,action='missing')
        self.assertIsNone(fallback.interpret(req,dict(j_uu=u),info))
        self.assertEqual(fallback.interpret(req,dict(j_uu=u),dict(info,expired=True))['status'],'wait')
        self.assertIsNone(fallback.interpret(req,dict(j_uu=u),dict(info,expired=True,host='another')))
        self.assertTrue(source.invalid_login('stage=login reason=invalid_credentials'))

    def test_ledger_existing_or_wrong_business_day(self):
        row,req=setup_case(self.db,'execute')
        p=dict(req['scope'],baseline=row['reported_at'],ref=REF)
        with patch.object(source,'query',side_effect=[[row],[dict(n=5)]]):
            self.assertEqual(source.inspect_db(Mock(),p)['block'],'existing_rows')
        with patch.object(source,'query',side_effect=[[row],[dict(n=0)]]):
            self.assertEqual(source.inspect_db(Mock(),dict(p,business_day='2025-01-02'))['block'],'date')

    def test_worker_claim_once_real_subprocess_stub(self):
        row,req=setup_case(self.db,'execute')
        p=dict(req['scope'],baseline=row['reported_at'],ref=REF,valid_until=time.time()+60)
        folder=self.out/REF
        proc=Mock(returncode=0)
        proc.communicate.return_value=(b'{}',None)
        with patch.object(source,'logs',return_value=(0,'')),patch.object(source,'observed',return_value=True), \
             patch.object(source,'inspect_db',side_effect=[{},dict(ledger='READY',count=1,verified=True,reported=p['baseline']+'1')]), \
             patch.object(source,'relay',return_value=('absent',None)),patch.object(source.subprocess,'Popen',return_value=proc) as start:
            self.assertTrue(source.run_once(p,None,folder)['ok'])
            self.assertRaises(FileExistsError,source.run_once,p,None,folder)
            self.assertEqual(start.call_count,1)
            self.assertEqual(start.call_args.args[0][-5:],['jd-shangzhi-supply-chain','run-one','--account-id','76','--close-browser'])


if __name__=='__main__':
    unittest.main()
