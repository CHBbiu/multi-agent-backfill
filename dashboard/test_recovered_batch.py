"""Recovered dates only. Real in-memory outboxes, no relay, credentials or network."""
import json
import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import backfill_rollout
import timeout_queue as queue
import unknown_agent
import unknown_dispatch as dispatch
import unknown_watch as watch


class RecoveredDays(unittest.TestCase):
    def setUp(self):
        self.db=watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.t=datetime(2026,12,21,10,tzinfo=watch.BEIJING).timestamp()
        self.clock=self.enterContext(patch('time.time',return_value=self.t))
        self.enabled=self.enterContext(patch.object(backfill_rollout,'enabled',return_value=True))
        self.rows={}
        self.enterContext(patch.object(dispatch,'latest',side_effect=lambda _,g:self.rows[g['ledger']]))
        self.enterContext(patch.object(dispatch,'one',return_value=None))
        self.enterContext(patch.object(dispatch,'release',side_effect=AssertionError('no unlock')))
        self.enterContext(patch.object(dispatch,'send_outbox',side_effect=AssertionError('no message')))
        self.remote=self.enterContext(patch.object(dispatch,'remote_poll',side_effect=self.answer))
        self.local=self.enterContext(patch.object(dispatch,'local_poll',side_effect=self.answer))
        self.source='rpa_C'
        self.change=lambda answer:None

    def add(self,i,*,run='a'*32,shop='Shop A',original='batch',state='READY',delay=0):
        row=dict(id=100+i,source_type=self.source,job_code='orders',account_id=None,account_name=shop,
                 table_name='pdd_sales_order_detail',period_type='day',period=f'2026-12-{i:02d}',
                 reported_at='2026-12-21 07:00:00',reason='run_id='+run+';completed',
                 state=state,rows_count=10+i if state=='READY' else 0)
        self.rows[100+i]=row
        old=dict(row,state='UNKNOWN',reason='run_id='+run+';task_run',reported_at='2026-12-21 06:00:00')
        history=dict(result=dict(status='wait',started=False),range_ref=original)
        if self.source in ('rpa_C','rpa_I','rpa_G'):
            history['i_owner']=True
        if self.source in ('rpa_D','rpa_H','rpa_K'):
            history['h_owner']=True
        with self.db as db:
            db.execute("""INSERT INTO gap(id,ledger,identity,source,tbl,period,payload,observed,due,state)
                         VALUES (?,?,?,?,?,?,?,?,?,'recovered')""",(i,100+i,watch.identity(row),self.source,
                          row['table_name'],row['period'],json.dumps(old),self.t-9500,self.t))
            db.execute("INSERT INTO history VALUES(?,?,'execute',?,?)",
                       ('old-'+str(i),i,json.dumps(history),self.t-7000))
            db.execute("""INSERT INTO timeout_queue(gap_id,first_start,round_start,until_at,next_check,status,
                         detail,original,updated) VALUES(?,?,?,?,?,'verify','',?,?)""",
                       (i,self.t-8000,self.t-8000,self.t+3600,self.t+delay,original,self.t))

    def work(self):
        self.db.commit()
        finance=SimpleNamespace(sources={'d_root_project_new_brand_db':'test-source'})
        queue.work(self.db,None,self.source,dispatch,finance=finance)

    def answer(self,req,*args,**kwargs):
        c=req['timeout_check']
        self.assertTrue(c['verify_only'])
        self.assertEqual(req['phase'],'audit')
        self.assertIn('禁止采集',unknown_agent.instruction(req))
        reply={k:c[k] for k in ('verification','source','original_ref','job_code','table','account_id','account_name','targets')}
        reply.update(ref=req['ref'],status='completed',quiescent=True,terminal=True,
                     round_finished=True,started=False,scheduled_run_id=c['scheduled_run_id'],
                     evidence='原定时作业正常结束',daily=[],
                     plan=dict(database='d_root_project_new_brand_db',table=c['table'],date_column='deal_time',
                               account_column='shop_name',account_value='Shop A',entry='orders',locking='只读核查'))
        for lid,day in c['targets'].items():
            row=self.rows[int(lid)]
            reply['daily'].append(dict(ledger_id=int(lid),business_day=day,
                status='completed' if row['state']=='READY' else 'empty',full_scope_verified=True,
                rows_count=row['rows_count'],ledger_rows_count=row['rows_count'],reported_at=row['reported_at'],
                evidence='原表和逐日来源回执一致'))
        self.change(reply)
        return reply

    def states(self):
        return dict(self.db.execute('SELECT id,state FROM gap'))

    def test_slot_release_wakes_due_dates_together_but_not_an_appointment(self):
        for i in (3,4,5):
            self.add(i,delay=300)
        queue.update(self.db,[3,4],'verify','同机仍有任务，等待空闲',self.t,300,dict(busy_ids=['finished']))
        self.enabled.return_value=False
        queue.sync(self.db,self.t,queue.work_days(self.t))
        self.assertFalse(queue.candidates(self.db,self.source,self.t))
        self.enabled.return_value=True
        queue.sync(self.db,self.t,queue.work_days(self.t))
        self.work()
        self.assertEqual(self.states(),{3:'closed',4:'closed',5:'recovered'})
        self.remote.assert_called_once()

    def test_incomplete_batch_stays_single_after_waiting_for_a_slot(self):
        self.add(3)
        self.add(4)
        queue.recovered_batch.fallback(self.db,[3])
        queue.update(self.db,[3],'verify','同机仍有任务，等待空闲',self.t,300,dict(busy_ids=['finished']))
        queue.sync(self.db,self.t,queue.work_days(self.t))
        lead=self.db.execute("SELECT json_extract(evidence,'$.recovered_single') FROM timeout_queue WHERE gap_id=3").fetchone()
        self.assertEqual(lead[0],1)
        self.remote.side_effect=None
        self.remote.return_value=None
        self.work()
        self.assertEqual(len(self.remote.call_args.args[0]['timeout_check']['targets']),1)

    def test_nonconsecutive_dates_close_once_keep_individual_counts_and_finance(self):
        self.add(3)
        self.add(8,state='EMPTY')
        self.work()
        self.work()
        self.remote.assert_called_once()
        self.assertEqual(self.states(),{3:'closed',8:'closed'})
        rows=self.db.execute("SELECT gap_id,id,evidence FROM history WHERE phase='delivery_audit'").fetchall()
        self.assertEqual({r[0]:json.loads(r[2])['result']['rows_count'] for r in rows},{3:13,8:0})
        self.assertEqual(len({r[1] for r in rows}),2)
        self.assertEqual(self.db.execute('SELECT sum(attempts) FROM gap').fetchone()[0],0)
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],2)
        dates=[json.loads(r[0])['changes'][0]['businessDates'] for r in self.db.execute('SELECT request FROM receipt_event')]
        self.assertCountEqual(dates,[['2026-12-03'],['2026-12-08']])

    def test_reject_other_shops_batches_changed_runs_future_due_and_notified(self):
        self.add(1); self.add(2)
        self.add(3,shop='Shop B'); self.add(4,original='other'); self.add(5,run='b'*32)
        self.add(6,delay=100); self.add(7); self.add(8); self.add(9)
        self.rows[108]['reason']='run_id='+'c'*32+';completed'
        self.db.execute("UPDATE gap SET notified='already' WHERE id=7")
        self.db.execute("UPDATE timeout_queue SET until_at=? WHERE gap_id=9",(self.t-1,))
        self.work()
        self.assertEqual({k for k,v in self.states().items() if v=='closed'},{1,2})
        self.assertEqual(len(self.remote.call_args.args[0]['timeout_check']['targets']),2)

    def test_partial_and_missing_are_not_lost_or_inferred(self):
        for i in (1,2,3,4): self.add(i)
        def change(a):
            a['daily'][1]['rows_count']=7
            a['daily'][2]['full_scope_verified']=False
            a['daily'].pop()
        self.change=change
        self.work()
        self.assertEqual(self.states(),{1:'closed',2:'recovered',3:'recovered',4:'recovered'})
        self.assertEqual(dict(self.db.execute('SELECT gap_id,status FROM timeout_queue')),
                         {1:'resolved',2:'verify',3:'verify',4:'verify'})
        self.db.execute('UPDATE timeout_queue SET next_check=?',(self.t,))
        self.remote.side_effect=lambda *a:None
        self.work()
        self.assertEqual(len(self.remote.call_args.args[0]['timeout_check']['targets']),1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],1)

    def test_whole_wait_preserves_the_batch_across_cooldown(self):
        for day in (7,13,15,16,17,18):
            self.add(day)
        self.remote.side_effect=lambda *_:dict(status='wait')
        self.work()
        self.clock.return_value=self.t+1799
        self.work()
        self.remote.assert_called_once()
        self.assertEqual(set(self.states().values()),{'recovered'})
        self.assertFalse(self.db.execute("SELECT 1 FROM receipt_event").fetchone())
        self.clock.return_value=self.t+1801
        self.remote.side_effect=self.answer
        self.work()
        self.assertEqual(self.remote.call_count,2)
        self.assertEqual(set(self.states().values()),{'closed'})
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],6)

    def compact_days(self,answer):
        answer['daily']=[[day[k] for k in ('ledger_id','business_day','status','rows_count',
            'ledger_rows_count','reported_at','full_scope_verified','evidence')] for day in answer['daily']]

    def test_six_compact_days_fit_the_bridge_and_keep_independent_evidence(self):
        for i in range(13,19):
            self.add(i,state='EMPTY' if i==13 else 'READY')
        def compact(answer):
            self.compact_days(answer)
            encoded=json.dumps(answer,ensure_ascii=False,separators=(',',':'))
            self.assertLess(len(encoded),1700)
            self.assertEqual(unknown_agent.parse_result(encoded),answer)
        self.change=compact
        self.work()
        self.assertEqual(set(self.states().values()),{'closed'})
        self.assertIn('1700',unknown_agent.instruction(self.remote.call_args.args[0]))
        self.assertIn('已有授权的数据库只读连接',unknown_agent.instruction(self.remote.call_args.args[0]))
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],6)

    def test_short_replies_do_not_bypass_proof_or_accept_truncation(self):
        for i in range(1,5):
            self.add(i)
        def compact(answer):
            self.compact_days(answer)
            answer['daily'][1][4]+=1
            answer['daily'][2][6]=False
            answer['daily'][3][-1]=''
        self.change=compact
        self.work()
        self.assertEqual(self.states(),{1:'closed',2:'recovered',3:'recovered',4:'recovered'})
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],1)

    def test_latest_report_change_blocks_only_that_date(self):
        self.add(1); self.add(2)
        self.change=lambda a:self.rows[101].update(reported_at='2026-12-21 08:00:00')
        self.work()
        self.assertEqual(self.states(),{1:'recovered',2:'closed'})

    def test_wrong_ref_target_run_or_inflight_cannot_close_any_date(self):
        self.add(1); self.add(2)
        for delta in (dict(ref='other'),dict(targets={}),dict(scheduled_run_id='unrelated'),
                      dict(account_name='other'),dict(process_active=True),dict(started=True)):
            with self.subTest(delta=delta):
                self.db.execute("UPDATE timeout_queue SET next_check=?,evidence=NULL",(self.t,))
                self.change=lambda a:a.update(delta)
                self.work()
                self.assertEqual(set(self.states().values()),{'recovered'})
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],0)

    def test_deadline_during_probe_does_not_accept_late_answer(self):
        self.add(1); self.add(2)
        self.change=lambda _:setattr(self.clock,'return_value',self.t+301)
        self.work()
        self.assertEqual(set(self.states().values()),{'recovered'})
        self.assertNotIn('checking',[r[0] for r in self.db.execute('SELECT status FROM timeout_queue')])

    def test_disabling_rollout_preserves_legacy_single_day(self):
        self.enabled.return_value=False
        self.add(1); self.add(2)
        self.remote.side_effect=lambda *a:None
        self.work()
        c=self.remote.call_args.args[0]['timeout_check']
        self.assertEqual(len(c['targets']),1)
        self.assertNotIn('scheduled_run_id',c)

    def test_existing_probe_resumes_after_restart_and_retains_each_original(self):
        self.add(1); self.add(2)
        def start(req,p,save):
            p.update(session='accepted',request_id='old')
            save(p)
        self.remote.side_effect=start
        self.work()
        ref=self.remote.call_args.args[0]['ref']
        self.enabled.return_value=False
        self.remote.side_effect=self.answer
        self.work()
        self.assertEqual(self.remote.call_args.args[0]['ref'],ref)
        self.assertEqual(set(self.states().values()),{'closed'})

    def test_local_checker_reuses_local_poll_and_verified_source_path(self):
        self.source='api'
        self.add(1);self.add(2)
        with patch.object(dispatch,'verify',return_value=True) as verify:
            self.work()
        self.remote.assert_not_called()
        self.local.assert_called_once()
        self.assertEqual(verify.call_count,2)
        self.assertEqual(set(self.states().values()),{'closed'})

    def test_h_owner_partial_verdict_and_cap(self):
        self.source='rpa_D'
        for i in range(1,10):self.add(i)
        self.work()
        self.assertEqual(sum(v=='closed' for v in self.states().values()),6)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],6)
