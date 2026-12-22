"""No network, credentials, browser, real collector, or task queue in these tests."""
import copy
import datetime as dt
import hashlib
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
import cd_adapter as c


class Contract(unittest.TestCase):
    def setUp(self):
        self.now=dt.datetime(2026,12,21,11,40,tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp()
        self.enterContext(patch.object(c.time,'time',return_value=self.now))
        self.enterContext(patch.dict(c.os.environ,COMPUTERNAME='DESKTOP-HILFQI0'))
        self.temp=self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(c,'STATE',Path(self.temp)))
        self.run=self.enterContext(patch.object(c.subprocess,'Popen',side_effect=AssertionError('no external launch')))
        self.req=dict(ref='a'*32,phase='execute',phase_contract=3,source='rpa_C',period_type='day',
            i_owner=dict(ordinary=3),previous={},task_deadline=self.now+5300,automatic_report_day='2026-12-21',
            baseline_reported='2026-12-21 07:47:07.369000',reason='run_id='+'b'*32+';failed',
            scope=dict(ledger_id=561506,job_code='alimama_reports.b52d23de936dc9766fbe',account_id=None,
              account_name='可麦旗舰店 [alimama_kemai]',table='alimama_universal_campaign_data',
              business_day='2026-12-20'))

    def promotion(self):
        a=copy.deepcopy(self.req)
        a['scope'].update(ledger_id=12345,job_code='pdd_promotion.'+hashlib.sha256('测试店|1234'.encode()).hexdigest()[:20],
           account_name='测试店 [1234]',table='pdd_product_promotion_daily_data')
        return a

    def test_refuse_nonordinary_or_changed_scope(self):
        a=self.promotion()
        for field,wrong in [('source','rpa_D'),('ref','x'),('phase','repair'),('period_type','month'),
                            ('task_deadline',self.now-1),('task_deadline',self.now+6000),
                            ('automatic_report_day','2026-12-20'),('baseline_reported','2026-12-21 11:50:00'),
                            ('baseline_reported','2026-12-19 22:00:00'),('i_owner',dict(ordinary=0)),
                            ('range_batch',dict(start='2026-12-20')),('paired_batch',dict(members=[1])),
                            ('delivery',dict(ref='b'*32)),('_tracking_only',True),
                            ('previous',dict(confirmed_defect=True)),('previous',dict(order_checkpoint={'pending':12}))]:
            with self.subTest(field=field):
                result=c.execute(dict(a,**{field:wrong}))
                self.assertIs(result.get('started'),False)
        for field,wrong in [('ledger_id',0),('table','pdd_shop_video_daily_data'),('account_id',1),
                            ('business_day','2026-12-22'),('job_code','pdd_promotion.'+'1'*20),
                            ('account_name','测试店 [5678]')]:
            with self.subTest(field=field):
                self.assertIs(c.execute(dict(a,scope=dict(a['scope'],**{field:wrong})))['started'],False)
        self.run.assert_not_called()

    def test_previous_export_never_starts_fresh_export(self):
        a=self.promotion()
        a['previous']={'result':dict(scheduled_export_pending=True)}
        self.assertFalse(c.execute(a)['started'])
        self.run.assert_not_called()

    def test_task_clock_expired_or_wrong_machine(self):
        a=self.promotion()
        with patch.dict(c.os.environ,COMPUTERNAME='DESKTOP-OTHER'):
            self.assertFalse(c.execute(a)['started'])
        self.assertFalse(c.execute(dict(a,task_deadline=self.now))['started'])
        self.run.assert_not_called()

    def test_fixed_single_report_only(self):
        a=self.promotion()
        self.assertEqual(c.parameters(a),['--shop-name','测试店','--stat-date','2026-12-20','--report','promotion'])
        with self.assertRaises(ValueError):
            c.parameters(self.req)
        self.assertFalse(c.execute(self.req)['started'])
        self.run.assert_not_called()

    def test_only_exact_fresh_unknown_and_own_held_job(self):
        a=self.promotion()
        s=a['scope']
        row=dict(id=s['ledger_id'],source_type='rpa_C',job_code=s['job_code'],table_name=s['table'],
                 period_type='day',period=s['business_day'],account_name=s['account_name'],account_id=None,
                 state='UNKNOWN',reported_at=a['baseline_reported'],reason=a['reason'])
        job=dict(id=a['ref'],period=s['business_day'],job_code=s['job_code'],source_type='rpa_C',
                 account_name=s['account_name'],account_id=-s['ledger_id'],table_name=s['table'],state='AUTO_HELD',
                 active=1,native_spec='{"period_type":"day"}')
        self.assertTrue(c.can_start(a,row,job,0))
        for k,v in [('state','READY'),('account_name','另一店'),('reported_at','2026-12-21 07:47:07'),
                    ('period','2026-12-19'),('id',22222),('reason','run_id=other;failed')]:
            self.assertFalse(c.can_start(a,dict(row,**{k:v}),job,0))
        for k,v in [('id','c'*32),('active',0),('state','AUTO_DONE'),('account_id',-11),
                    ('native_spec','{"period_type":"day","paired_tables":["another"]}')]:
            self.assertFalse(c.can_start(a,row,dict(job,**{k:v}),0))
        self.assertFalse(c.can_start(a,row,job,2))

    def test_needs_matching_run_ledger_source_and_count(self):
        a=self.promotion()
        s=a['scope']
        row=dict(id=s['ledger_id'],source_type='rpa_C',job_code=s['job_code'],table_name=s['table'],
                 period_type='day',period=s['business_day'],account_name=s['account_name'],account_id=None,
                 state='READY',reported_at='2026-12-21 11:39:35',reason='run_id='+'d'*32+';completed',
                 rows_count=3)
        event=dict(job=s['job_code'],table=s['table'],period=s['business_day'],state='READY',task_id=c.TASK,
                   run_id='d'*32,shop='测试店',account_key='1234',count=3)
        proof=dict(run_id='d'*32,status='success',exit_code=0,finished_at='2026-12-21T11:39:22+08:00',task_id='pdd_promotion')
        self.assertEqual(c.finish(a,row,3,[event],proof)['status'],'completed')
        for record,count,events,run in ((row,0,[event],proof),(row,3,[],proof),(row,3,[dict(event,period='2026-12-17')],proof),
                  (dict(row,state='UNKNOWN'),3,[event],proof),(row,3,[event],dict(proof,run_id='e'*32)),
                  (dict(row,reported_at=a['baseline_reported']),3,[event],proof),(row,3,[dict(event,count=2)],proof),
                  (row,3,[dict(event,account_key='123')],proof),(row,3,[dict(event,run_id='a'*32)],proof),
                  (row,3,[dict(event,shop='另一家')],proof),(row,3,[event],dict(proof,status='failed')),
                  (row,3,[event],dict(proof,exit_code=1))):
            self.assertEqual(c.finish(a,record,count,events,run)['status'],'uncertain')
        self.assertEqual(c.finish(a,dict(row,state='EMPTY',rows_count=0),0,[dict(event,state='EMPTY',count=0)],proof)['status'],'empty')

    def test_receiver_wire_omits_reason_recheck_from_ledger(self):
        a=self.promotion()
        a.pop('reason')
        self.assertTrue(c.approved_reason(a,'run_id=old;failed'))
        self.assertFalse(c.approved_reason(a,'run_id=old;download timed out'))

    def test_no_cross_table_send_even_if_source_bridge_expands(self):
        from unittest.mock import Mock
        a=self.promotion()
        s=a['scope']
        event=dict(job=s['job_code'],table=s['table'],period=s['business_day'],state='READY',task_id=c.TASK,
                   run_id='d'*32,shop='测试店',account_key='1234',count=3)
        bridge=Mock()
        bridge.replay_scope.side_effect=lambda *args:bridge.flush(*args)
        bridge.local.execute.return_value=[(c.json.dumps(event),),(c.json.dumps(dict(event,table='other')),)]
        flush=bridge.flush
        with self.assertRaises(ValueError):
            c.replay(a,bridge,'d'*32,3)
        flush.assert_not_called()
        bridge.local.execute.return_value=[(c.json.dumps(event),)]
        c.replay(a,bridge,'d'*32,3)
        flush.assert_called_once()

    def test_repeat_or_lost_process_only_observes_original(self):
        a=self.promotion()
        with patch.object(Path,'is_file',return_value=True):
            self.run.side_effect=None
            self.run.return_value.wait.side_effect=c.subprocess.TimeoutExpired('test',1)
            self.assertEqual(c.execute(a)['status'],'uncertain')
            self.assertEqual(c.execute(a)['status'],'uncertain')
            self.assertEqual(self.run.call_count,1)
            self.run.return_value.kill.assert_not_called()
            self.run.return_value.terminate.assert_not_called()
            argv=self.run.call_args.args[0]
            self.assertNotIn(a['scope']['account_name'],argv)
            self.assertEqual(argv[-1],a['ref'])
            self.assertEqual(argv[0],str(c.PYTHON))
        folder=c.STATE/a['ref']
        c.write_result(folder,dict(ref=a['ref'],status='completed'))
        self.assertEqual(c.execute(a)['status'],'completed')
        self.assertEqual(c.execute(dict(a,task_deadline=self.now+5100))['status'],'uncertain')
        self.assertEqual(self.run.call_count,1)

    def test_child_rechecks_before_every_write(self):
        a=self.promotion()
        folder=Path(self.temp)
        with patch.object(c,'snapshot',return_value=({},None,0)),patch.object(c,'collect') as collector:
            self.assertFalse(c.worker(a,folder)['started'])
            collector.assert_not_called()
        with patch.object(c,'snapshot',return_value=({},None,0)),patch.object(c,'can_start',return_value=True), \
             patch.object(c,'busy',return_value=True),patch.object(c,'collect') as collector:
            self.assertFalse(c.worker(a,folder)['started'])
            collector.assert_not_called()

    def test_wire_to_child_executor_lock_and_one_report_no_network(self):
        import importlib.util
        import sqlite3
        import sys
        from types import ModuleType
        from unittest.mock import Mock
        wire=Path(__file__).resolve().parents[3]/'dashboard/cd_direct.py'
        spec=importlib.util.spec_from_file_location('wire',wire)
        cd=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cd)
        a=self.promotion()
        s=a['scope']
        self.assertTrue(cd.prepare(a,{'rpa_C':cd.VERSION},[],self.now))
        rid='d'*32
        row=dict(id=s['ledger_id'],source_type='rpa_C',job_code=s['job_code'],table_name=s['table'],
                 period_type='day',period=s['business_day'],account_name=s['account_name'],account_id=None,
                 state='UNKNOWN',reported_at=a['baseline_reported'],reason=a['reason'])
        job=dict(id=a['ref'],period=s['business_day'],job_code=s['job_code'],source_type='rpa_C',
                 account_name=s['account_name'],account_id=-s['ledger_id'],table_name=s['table'],state='AUTO_HELD',
                 active=1,native_spec='{"period_type":"day"}')
        event=dict(job=s['job_code'],table=s['table'],period=s['business_day'],state='READY',
                   task_id=c.TASK,run_id=rid,shop='测试店',account_key='1234',count=3)
        folder=Path(self.temp)
        modules={'collector_center':ModuleType('collector_center')}
        for name in ('executor','history','availability_bridge','availability_repair','rpa_c_repair_backend'):
            module=ModuleType('collector_center.'+name)
            modules[module.__name__]=module
            setattr(modules['collector_center'],name,module)
        center=modules['collector_center']
        center.executor.logs_dir=center.history.data_dir=center.executor._worker_command=Mock()
        bridge=Mock()
        center.availability_bridge.Bridge=Mock(return_value=bridge)
        bridge._catalogs={c.TASK:[dict(shop_name='测试店',mall_id=1234)]}
        bridge.local.execute.return_value=[(c.json.dumps(event),)]
        bridge.replay_scope.side_effect=lambda *args:bridge.flush(*args)
        center.availability_repair.Target=Mock()
        guard=Mock(return_value=None)
        center.rpa_c_repair_backend.MachineBackend=Mock(return_value=Mock(guard=guard))
        def call(task,args):
            self.assertEqual(task,c.TASK)
            self.assertEqual(center.executor._worker_command(task,args),[str(c.EXE),'worker',c.TASK,
                '--shop-name','测试店','--stat-date','2026-12-20','--report','promotion'])
            db=sqlite3.connect(center.history.data_dir()/'collector.sqlite')
            db.execute('CREATE TABLE task_runs(run_id TEXT,task_id TEXT,status TEXT,exit_code INTEGER,finished_at TEXT)')
            db.execute("INSERT INTO task_runs VALUES (?,?,'success',0,'2026-12-21T11:39:22+08:00')",(rid,task))
            db.commit()
            db.close()
            return dict(status='success',run_id=rid)
        center.executor.execute_task=Mock(side_effect=call)
        final=dict(row,state='READY',reported_at='2026-12-21 11:39:56',rows_count=3,reason='run_id='+rid+';completed')
        fetch=[(row,job,0),(row,job,0),(row,job,3),(final,job,3)]
        with patch.dict(sys.modules,modules),patch.object(c,'busy',return_value=False),patch.object(c,'snapshot',side_effect=fetch):
            payload=cd.message(a)
            answer=cd.process(payload,'rpa_C',folder/'wire',lambda req:c.worker(req,folder))
            self.assertEqual(answer['status'],'completed')
            self.assertEqual(answer['rows_count'],3)
            self.assertEqual(cd.process(payload,'rpa_C',folder/'wire',lambda req:self.fail('duplicate')),answer)
        guard.assert_called_once()
        center.executor.execute_task.assert_called_once()
        bridge.replay_scope.assert_called_once_with(c.TASK,s['job_code'],s['business_day'])
