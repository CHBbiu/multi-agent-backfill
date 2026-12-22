"""Offline contract tests. All production reads and launches are fakes."""
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import subprocess
import cd_adapter as d


class AdapterTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.now=datetime(2026,12,21,11,40,tzinfo=timezone(timedelta(hours=8))).timestamp()
        self.enterContext(patch.object(d.time,'time',return_value=self.now))
        self.enterContext(patch.object(d,'STATE',Path(temp.name)))
        self.enterContext(patch.dict(d.os.environ,COMPUTERNAME='DESKTOP-EEOIIBE'))
        self.enterContext(patch.object(d.subprocess,'Popen',side_effect=AssertionError('real process forbidden')))
        self.probe=self.enterContext(patch.object(d,'inspect_source'))
        self.launch=self.enterContext(patch.object(d,'launch'))
        self.targets=[dict(ledger_id=539955,business_day='2026-12-20',baseline_reported='2026-12-21 11:10:28.937000'),
                      dict(ledger_id=554841,business_day='2026-12-21',baseline_reported='2026-12-21 11:10:36.703000')]
        self.job='five_rpa:tiktok_creator'
        self.table='tiktok_shop_creator_order_detail_daily'
        self.req=dict(ref='a'*32,source='rpa_D',period_type='day',phase='execute',phase_contract=3,h_owner=dict(ordinary=3),
                      d_collection='vn_desktop',automatic_report_day='2026-12-21',task_deadline=self.now+5399,
                      scope=dict(ledger_id=554841,business_day='2026-12-21',table=self.table,
                                 account_id=-2,account_name='WIS.VN',job_code=self.job),
                      baseline_reported=self.targets[1]['baseline_reported'])
        self.batch=dict(self.req,cd_targets=self.targets,d_batch=dict(start='2026-12-20',end='2026-12-21',
                        route=self.job,rolling=True,members={'15554':554841,'15555':539955}))
        self.run='c7337f18-001a-4a66-a217-46e125d7bb30'
        self.proc=Mock(pid=1000,returncode=0)
        self.proc.wait.return_value=0
        self.launch.return_value=self.proc
        self.enterContext(patch.object(d,'conflict',return_value=None))
        self.enterContext(patch.object(d,'busy',return_value=False))
        self.outcome=self.enterContext(patch.object(d,'outcome',return_value=(self.run,True,{'2026-12-20':5,'2026-12-21':5})))
        self.before=[dict(id=t['ledger_id'],period=t['business_day'],reported_at=t['baseline_reported'],
                          state='UNKNOWN',rows_count=None) for t in self.targets]
        self.after=[dict(r,state='READY',rows_count=5,actual=5,reported_at='2026-12-21 11:42:00')
                    for r in self.before]

    def test_only_wis_vn_and_valid_fresh_scope(self):
        for k,v in [('ref','aaa'),('source','rpa_C'),('phase','repair'),('phase_contract',2),
                    ('d_collection','vn_background'),('previous',{'result':{'status':'uncertain'}}),
                    ('task_deadline',self.now),('period_type','week'),('h_owner',dict(ordinary=0)),
                    ('baseline_reported','2026-12-21 12:00:00'),('baseline_reported','2026-12-19 23:00:00'),
                    ('automatic_report_day','2026-12-20'),('delivery',{'ref':'b'*32}),('_tracking_only',True)]:
            with self.subTest(k=k,v=v):
                result=d.execute(dict(self.req,**{k:v}))
                self.assertIs(result.get('started'),False)
        for k,v in [('ledger_id',-1),('business_day','2026-12-22'),('account_name','WIS.US'),
                    ('account_id',-3),('table','order_history'),('job_code','five_rpa:tiktok_affiliate')]:
            with self.subTest(k=k,v=v):
                self.assertIs(d.execute(dict(self.req,scope=dict(self.req['scope'],**{k:v})))['started'],False)
        self.probe.assert_not_called()
        self.launch.assert_not_called()

    def test_mismatched_batch_never_executes(self):
        for edit in ({'cd_targets':self.targets[:1]}, {'cd_targets':[self.targets[0]]*2},
                     {'d_batch':dict(self.batch['d_batch'],rolling=False)},
                     {'d_batch':dict(self.batch['d_batch'],members={'1':554841,'2':100})},
                     {'cd_targets':[self.targets[0],dict(self.targets[1],baseline_reported='2026-12-21 11:00:00')]}):
            result=d.execute(dict(self.batch,**edit))
            self.assertFalse(result['started'])
        self.probe.assert_not_called()
        self.launch.assert_not_called()

    def test_full_wire_contract_and_newly_recovered_primary(self):
        import sys
        with patch.object(sys,'path',[str(Path(__file__).resolve().parents[3]/'dashboard')]+sys.path):
            import cd_direct
        self.probe.return_value=[dict(self.before[0],state='READY'),self.before[1]]
        self.assertTrue(cd_direct.prepare(self.batch,{'rpa_D':cd_direct.VERSION},self.targets,self.now))
        packet=cd_direct.message(self.batch)
        answer=cd_direct.process(packet,'rpa_D',d.STATE/'incoming',d.execute)
        self.assertEqual(answer['status'],'wait')
        self.assertFalse(answer['started'])
        self.assertEqual(cd_direct.process(packet,'rpa_D',d.STATE/'incoming',d.execute),answer)
        self.probe.assert_called_once()
        self.launch.assert_not_called()

    def test_requires_one_unstarted_active_controller_claim_for_this_window(self):
        spec=dict(period_type='day',rolling_start='2026-12-20',rolling_end='2026-12-21')
        job=dict(id=self.batch['ref'],job_code=self.job,table_name=self.table,period='2026-12-21',
                 account_id=-2,account_name='WIS.VN',shop_code='-2',source_type='rpa_D',active=1,
                 state='AUTO_HELD',worker_id=None,started_at=None,native_spec=json.dumps(spec),
                 message='已安排执行，等待生产启动证据')
        self.assertTrue(d.held(self.batch,[job]))
        self.assertFalse(d.held(self.req,[job]))
        self.assertFalse(d.held(self.batch,[job,job]))
        self.assertFalse(d.held(self.batch,[]))
        for k,v in [('id','b'*32),('job_code','other'),('table_name','wrong'),('period','2026-12-20'),
                    ('state','AGENT_TRACKING'),('active',None),('started_at','2026-12-21 11:30:00'),
                    ('message','已安排修复版执行，等待生产启动证据'),
                    ('source_type','rpa_C'),('account_name','WIS.US'),('account_id',-3),('shop_code','-3'),
                    ('native_spec',json.dumps(dict(spec,rolling_start='2026-12-19'))),('worker_id','other')]:
            with self.subTest(k=k):
                self.assertFalse(d.held(self.batch,[dict(job,**{k:v})]))

    def test_single_and_natural_window_use_different_fixed_parameters(self):
        single=d.command(self.req)
        self.assertIn('WIS.VN',single)
        self.assertEqual(single[single.index('--date')+1],'2026-12-21')
        batch=d.command(self.batch)
        self.assertIn('WIS.VN',batch)
        self.assertNotIn('--date',batch)
        self.assertNotIn('--check',batch)

    def test_does_not_launch_stale_or_duplicate_request(self):
        for new in [dict(state='READY'),dict(id=1),dict(reported_at='2026-12-21 11:10:39')]:
            self.probe.return_value=[dict(self.before[0],**new),self.before[1]]
            self.assertIs(d.execute(self.batch)['started'],False)
        self.launch.assert_not_called()

    def test_busy_or_overdue_is_not_a_real_attempt(self):
        self.probe.return_value=self.before
        with patch.object(d,'conflict',return_value='shared profile'):
            self.assertFalse(d.execute(self.batch)['started'])
        with patch.object(d.time,'time',return_value=self.req['task_deadline']):
            self.assertFalse(d.execute(self.batch)['started'])
        self.launch.assert_not_called()

    def test_both_days_verified_under_single_original_run(self):
        self.probe.side_effect=[self.before,self.after]
        result=d.execute(self.batch)
        self.assertEqual(result['status'],'completed')
        self.assertIs(result['task_completed'],True)
        self.assertEqual(result['run_id'],self.run)
        self.assertEqual(result['affected_business_dates'],[t['business_day'] for t in self.targets])
        self.assertEqual(result['rows_count'],10)
        self.assertEqual(result['daily_results'],[dict(ledger_id=t['ledger_id'],business_day=t['business_day'],
                                                    state='READY',rows_count=5) for t in self.targets])
        self.assertEqual(result['window_start'],'2026-09-23')
        self.assertEqual(result['window_end'],'2026-12-21')
        self.assertEqual(result['plan']['date_column'],'time_created')
        d.execute(self.batch)
        self.launch.assert_called_once()

    def test_partial_or_old_result_never_reports_success(self):
        for i,change in enumerate((dict(state='UNKNOWN'),dict(actual=0),dict(id=1),
                                   dict(reported_at='2026-12-21 11:10:28.937000'))):
            self.probe.side_effect=[self.before,[dict(self.after[0],**change),self.after[1]]]
            result=d.execute(dict(self.batch,ref='%032x'%(i+1)))
            self.assertEqual(result['status'],'uncertain')

    def test_overdue_child_is_not_killed_or_launched_twice(self):
        self.probe.return_value=self.before
        self.proc.wait.side_effect=subprocess.TimeoutExpired('test-only',5)
        result=d.execute(self.batch)
        self.assertEqual(result['status'],'uncertain')
        d.execute(self.batch)
        self.launch.assert_called_once()
        self.proc.kill.assert_not_called()
        self.proc.terminate.assert_not_called()
        self.assertTrue(any('1000' in f.read_text() for f in Path(d.STATE).rglob('*') if f.is_file()))

    def test_report_for_wrong_number_of_rows_is_not_success(self):
        self.probe.side_effect=[self.before,self.after]
        self.outcome.return_value=(self.run,True,{'2026-12-20':6,'2026-12-21':5})
        self.assertEqual(d.execute(self.batch)['status'],'uncertain')

    def test_definitive_failure_preserves_true_run_and_budget(self):
        self.proc.wait.return_value=1
        self.probe.side_effect=[self.before,[]]
        self.outcome.return_value=(self.run,False,{})
        answer=d.execute(self.batch)
        self.assertEqual(answer['status'],'failed')
        self.assertEqual(answer['run_id'],self.run)
        self.assertFalse(answer.get('round_finished'))


class Receipts(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.enterContext(patch.object(d,'RPA',self.root))
        self.file=self.root/'deployment'/'logs'/d.TASK/'20261220-223728-768634.log'
        self.file.parent.mkdir(parents=True)
        self.id='c7337f18-001a-4a66-a217-46e125d7bb30'
        self.job=dict(run_id=self.id,shop='WIS.VN',shop_complete=True,rpa_exit_code=0)
        self.row=dict(account_name='WIS.VN',state='READY',period='2026-12-20',rows_count=5)
        self.header=dict(job=d.TASK,shop='WIS.VN',exit_code=0,check_only=False,log=str(self.file),
                         availability_reporting=dict(pending=0,rows=[self.row]))

    def make(self,**items):
        self.file.write_text('log\n'+json.dumps(self.job)+'\n',encoding='utf8')
        (self.root/'launcher.log').write_text('message\n'+json.dumps(dict(self.header,**items),indent=2),encoding='utf8')
        return d.outcome(self.root,d.time.time()-5,[dict(business_day='2026-12-20')],0)

    def test_requires_original_log_and_each_target_report(self):
        self.assertEqual(self.make(),(self.id,True,{'2026-12-20':5}))
        for edits in [dict(shop='WIS.US'),dict(log=str(self.root/'fake.log')),
                      dict(availability_reporting=dict(pending=1,rows=[self.row])),
                      dict(availability_reporting=dict(pending=0,rows=[dict(self.row,period='2026-12-19')]))]:
            with self.assertRaises(ValueError):
                self.make(**edits)
        self.job['shop_complete']=False
        with self.assertRaises(ValueError):
            self.make()

    def test_failure_counts_only_with_same_run_exit_evidence(self):
        self.job.update(shop_complete=False,rpa_exit_code=1)
        self.header.update(exit_code=1,availability_error='data_verification_incomplete',
                           availability_reporting=dict(published=2,pending=0,preserved_failures=0))
        self.file.write_text('noise\n'+json.dumps(self.job)+'\n',encoding='utf8')
        (self.root/'launcher.log').write_text(json.dumps(self.header),encoding='utf8')
        self.assertEqual(d.outcome(self.root,d.time.time()-2,[],1),(self.id,False,{}))
        with self.assertRaises(ValueError):
            d.outcome(self.root,d.time.time()-2,[],0)


class Schedule(unittest.TestCase):
    def setUp(self):
        self.now=datetime(2026,12,21,11,40,tzinfo=timezone(timedelta(hours=8))).timestamp()
        self.enterContext(patch.object(d.time,'time',return_value=self.now))
        self.locked=self.enterContext(patch.object(d,'locked',return_value=False))
        self.schedule=self.enterContext(patch.object(d,'schedule',return_value=dict(active=False,seconds=1000)))
        self.req=dict(task_deadline=self.now+1200)

    def test_uses_the_first_real_conflict_and_checks_locks(self):
        self.assertFalse(d.conflict(self.req))
        self.assertEqual(self.locked.call_count,2)
        for changed in (dict(active=True,seconds=1000),dict(active=False,seconds=20)):
            self.schedule.return_value=changed
            self.assertTrue(d.conflict(self.req))
        self.schedule.return_value=dict(active=False,seconds=1000)
        self.locked.return_value=True
        self.assertTrue(d.conflict(self.req))

    def test_never_starts_near_deadline_or_before_vn_date_switch(self):
        self.assertTrue(d.conflict(dict(task_deadline=self.now+120)))
        midnight=datetime(2026,12,21,23,59,tzinfo=d.VN).timestamp()
        with patch.object(d.time,'time',return_value=midnight):
            self.assertTrue(d.conflict(dict(task_deadline=midnight+1200)))
