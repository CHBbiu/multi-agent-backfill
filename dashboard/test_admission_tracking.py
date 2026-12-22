"""In-memory scheduler, temporary UU files and fake processes. No remote calls."""
import json
import time
import unittest
from unittest.mock import Mock, patch

import j_uu
import j_uu_source as source
import j_uu_task as task
import task_budget as budget
import test_j_uu as cases
import unknown_watch


class Admission(unittest.TestCase):
    def setUp(self):
        self.db = unknown_watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.row, self.req = cases.setup_case(self.db)
        self.now = time.time()

    def flight(self):
        return self.db.execute('SELECT * FROM dispatch').fetchone()

    def seed(self, age, **extra):
        raw = json.dumps(dict(req=self.req, guard=True, **extra))
        with self.db:
            self.db.execute('UPDATE gap SET source=?', (self.req['source'],))
            self.db.execute('UPDATE dispatch SET machine=?,created=?,receipt=?',
                            (self.req['source'],self.now-age,raw))
        return raw

    def test_no_start_for_all_automatic_sources(self):
        for src in ('rpa_A','rpa_C','rpa_D','rpa_E','rpa_G','rpa_H','rpa_I','rpa_J','rpa_K','api'):
            with self.subTest(src=src):
                self.req['source']=src
                raw=self.seed(599,request_id='queued')
                flight=self.flight()
                for delta in (0,1,1200):
                    budget.sweep(self.db,self.now+delta)
                    self.assertEqual(budget.admission_age(self.db,flight,self.now+delta),599+delta)
                    self.assertFalse(budget.tracking_only(self.db,flight))
                budget.migrate(self.db,self.now+1201)
                self.assertTrue(budget.tracking_only(self.db,flight))  # stale scheduler snapshot
                self.assertEqual(self.flight()['receipt'],raw)
                self.assertFalse(self.db.execute('SELECT * FROM task_clock').fetchone())
                self.assertFalse(self.db.execute('SELECT * FROM timeout_queue').fetchone())

    def test_orphan_review_once_at_ten_minutes_no_clock(self):
        self.seed(600)
        with self.assertLogs(level='INFO') as logs:
            budget.sweep(self.db,self.now)
            budget.sweep(self.db,self.now+15)
        self.assertEqual(sum(cases.REF in msg for msg in logs.output),1)

    def test_unsubmitted_desktop_reservation_releases_without_faking_a_start(self):
        self.req['source']='rpa_D'
        self.seed(1800)
        raw=json.dumps(dict(req=self.req))
        self.db.execute('UPDATE dispatch SET receipt=?',(raw,))
        budget.sweep(self.db,self.now)
        self.assertTrue(budget.tracking_only(self.db,self.flight()))
        self.assertEqual(self.flight()['receipt'],raw)
        self.assertFalse(self.db.execute('SELECT 1 FROM task_clock').fetchone())

    def test_late_real_start_does_not_restore_a_seat_or_rebase_after_restart(self):
        self.seed(1900,request_id='queued',session='sid')
        budget.migrate(self.db,self.now)
        packet=json.loads(self.flight()['receipt'])
        packet['execution_watch']=dict(since=self.now+30,turn=1,ref=cases.REF,session='sid')
        self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        self.db.commit()
        budget.migrate(self.db,self.now+60)
        self.assertEqual(budget.admission_age(self.db,self.flight(),self.now+60),0)
        self.assertTrue(budget.tracking_only(self.db,self.flight()))
        self.assertEqual(self.db.execute('SELECT deadline FROM task_clock').fetchone()[0],self.now+30+5400)

    def test_existing_local_or_remote_start_and_pilot_are_exempt(self):
        self.req['pilot']=True
        self.seed(2400)
        budget.migrate(self.db,self.now)
        self.assertFalse(budget.tracking_only(self.db,self.flight()))
        self.req.pop('pilot')
        self.req['source']='api'
        self.seed(2400,local_started=self.now-120)
        budget.migrate(self.db,self.now)
        self.assertFalse(budget.tracking_only(self.db,self.flight()))
        self.assertEqual(budget.admission_age(self.db,self.flight(),self.now),0)


class UuClock(unittest.TestCase):
    def setUp(self):
        self.case=cases.Fallback()
        self.addCleanup(self.case.doCleanups)
        self.case.setUp()
        self.db=self.case.db
        self.row,self.req=cases.setup_case(self.db,'execute')
        self.now=time.time()
        self.u=dict(action='execute',pending='2'*32,committed=True,never_sent=True,
                    queued_at=self.now-5,commit_time=self.now-5,fallback=True)
        self.packet=dict(req=self.req,guard=True,j_uu=self.u)
        self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(self.packet),))
        self.db.commit()

    def test_j_claim_and_finished_retain_actual_process_start(self):
        started=self.now-4
        for info in (dict(host='other',ref=cases.REF,started_at=started),
                     dict(host=source.HOST,ref=cases.REF,started_at=self.now+300),
                     dict(host=source.HOST,ref=cases.REF,started_at='bad')):
            j_uu.interpret(self.req,self.packet,dict(info,action='claimed'))
            self.assertNotIn('confirmed_start',self.u)
        info=dict(host=source.HOST,ref=cases.REF,action='claimed',started_at=started)
        self.assertIsNone(j_uu.interpret(self.req,self.packet,info))
        self.assertEqual(budget.bind(self.db,1,self.packet,self.now),started+5400)
        j_uu.interpret(self.req,self.packet,dict(info,action='finished',started_at=started+1,ok=False))
        self.assertEqual(self.u['confirmed_start'],started)

    def test_no_new_uu_or_ai_execution_after_tracking(self):
        self.packet['j_uu']=dict(fallback=True,never_sent=True)
        fail=Mock(side_effect=AssertionError)
        self.assertIsNone(j_uu.poll(self.req,self.packet,Mock(),fail,fail,tracking_only=True))
        self.assertNotIn('committed',self.packet['j_uu'])
        self.db.execute("UPDATE dispatch SET machine='tracking:'||id")
        row,r=task.snapshot(self.db)
        with patch('storage.connect',side_effect=AssertionError):
            self.assertIsNone(task.packet_for(self.db,row,r))
            (j_uu.OUT/(cases.REF+'.sent')).touch()
            self.assertEqual(task.packet_for(self.db,row,r)['action'],'follow')

    def test_missing_original_uu_response_can_only_be_followed(self):
        self.u.update(queued_at=self.now-601,commit_time=self.now-601)
        self.u.pop('fallback')  # pre-existing committed order without the optional flag
        (j_uu.OUT/(cases.REF+'.sent')).touch()
        fail=Mock(side_effect=AssertionError)
        j_uu.poll(self.req,self.packet,Mock(),fail,fail,tracking_only=True)
        self.assertEqual(self.u['action'],'follow')
        self.assertNotEqual(self.u['pending'],'2'*32)

    def test_observed_start_cannot_be_overridden_by_missing_file(self):
        self.u['confirmed_start']=self.now-1
        for action in ('missing','skipped'):
            info=dict(host=source.HOST,ref=cases.REF,action=action,expired=True)
            self.assertIsNone(j_uu.interpret(self.req,self.packet,info))

    def test_existing_clock_caps_new_uu_start_even_if_receipt_is_stale(self):
        with patch('storage.connect',return_value=Mock()), \
             patch.object(cases.dispatch,'latest',return_value=self.row):
            for remaining in (0,35):
                deadline=self.now+remaining
                self.db.execute("""INSERT OR REPLACE INTO task_clock(gap_id,started,deadline,basis)
                                 VALUES(1,?,?,'running')""",(deadline-5400,deadline))
                job=task.packet_for(self.db,*task.snapshot(self.db))
                if remaining:
                    self.assertEqual(job['valid_until'],deadline)
                else:
                    self.assertIsNone(job)
                    self.assertFalse((j_uu.OUT/(cases.REF+'.sent')).exists())

    def test_late_claim_read_on_tracking_slot_does_not_resubmit(self):
        self.db.execute("UPDATE dispatch SET machine='tracking:'||id")
        (j_uu.OUT/(cases.REF+'.sent')).touch()
        info=dict(host=source.HOST,ref=cases.REF,action='claimed',started_at=self.now-4)
        with patch.object(task,'target',return_value={}),patch.object(task,'transport',return_value=info) as call:
            task.once(self.db)
            self.assertEqual(call.call_args.args[1]['action'],'follow')
        fail=Mock(side_effect=AssertionError)
        self.assertIsNone(j_uu.poll(self.req,self.packet,Mock(),fail,fail,tracking_only=True))
        self.assertEqual(budget.bind(self.db,1,self.packet,self.now),self.now-4+5400)

    def test_source_rechecks_deadline_after_relay_lookup(self):
        p=dict(self.req['scope'],baseline=self.req['baseline_reported'],ref=cases.REF,
               valid_until=self.now+5)
        with patch.object(source,'logs',return_value=(0,'')),patch.object(source,'inspect_db',return_value={}), \
             patch.object(source.time,'time',return_value=self.now) as clock, \
             patch.object(source,'relay') as relay,patch.object(source.subprocess,'Popen',side_effect=AssertionError):
            def delayed(_):
                clock.return_value=self.now+5
                return 'absent',None
            relay.side_effect=delayed
            result=source.run_once(p,None,self.case.out/cases.REF)
            self.assertEqual(result['action'],'skipped')
            self.assertNotIn('started_at',result)

    def test_new_source_reports_start_while_running_and_terminal(self):
        p=dict(self.req['scope'],baseline=self.req['baseline_reported'],ref=cases.REF,
               valid_until=self.now+60,action='follow')
        proc=Mock(returncode=0,pid=123)
        folder=self.case.out/cases.REF
        def read(*args, **kwargs):
            live=source.handle(p)
            self.assertEqual(live['action'],'claimed')
            self.assertEqual(live['started_at'],self.now)
            return (b'',None)
        proc.communicate.side_effect=read
        with patch.object(source,'RUNS',self.case.out),patch.dict(source.os.environ,COMPUTERNAME=source.HOST), \
             patch.object(source,'logs',return_value=(0,'')),patch.object(source,'inspect_db',return_value={}), \
             patch.object(source,'relay',return_value=('absent',None)),patch.object(source.time,'time',return_value=self.now), \
             patch.object(source.subprocess,'Popen',return_value=proc) as start:
            res=source.run_once(p,None,folder)
            self.assertEqual(res['started_at'],self.now)
            self.assertEqual(source.handle(p),res)
            self.assertEqual(start.call_count,1)

    def test_transport_does_not_wait_ninety_minutes_for_result(self):
        with patch.object(task,'terminal_json') as terminal:
            task.transport(Mock(),dict(action='execute',ref=cases.REF))
        self.assertLessEqual(terminal.call_args.kwargs['timeout'],90)
        self.assertTrue(terminal.call_args.kwargs['keep_pending'])

    def test_read_only_probe_requires_full_evidence_on_a_recent_closed_sample(self):
        rows=[dict(id=7,period='2026-12-19',state='READY'),dict(id=8,period='2026-12-18',state='EMPTY')]
        def remote(device,p):
            self.assertEqual((p['action'],p['account_id'],p['table']),('probe',76,source.JD))
            return dict(host=source.HOST,ref=p['ref'],action='probe',verified=True,
                        source_report=p['ledger_id']==8,ledger='EMPTY')
        with patch('storage.connect',return_value=Mock()) as connect,patch('storage.query',return_value=rows), \
             patch.object(task,'transport',side_effect=remote) as call:
            self.assertEqual(task.probe_history({})['sample_ledger_id'],8)
            self.assertTrue(connect.call_args.kwargs['readonly'])
            self.assertEqual(call.call_count,2)
            with patch.object(task,'transport',return_value={'action':'probe','verified':True}):
                self.assertRaises(RuntimeError,task.probe_history,{})

if __name__=='__main__':
    unittest.main()
