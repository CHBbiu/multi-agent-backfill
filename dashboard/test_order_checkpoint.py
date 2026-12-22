"""Replay C's stopped range entirely in an isolated controller."""
import json
import unittest
from unittest.mock import patch

import test_range_batch
import unknown_dispatch as d
import timeout_queue as tq
import unknown_agent


class PartialRange(unittest.TestCase):
    def setUp(self):
        x=self.x=test_range_batch.DailyRanges()
        self.addCleanup(x.doCleanups)
        x.setUp()
        self.db=x.db
        x.seed(14,'rpa_C','pdd_orders_refresh.abcdef','pdd_sales_order_detail',
               account_id=None,account_name='店 [pdd_test]')
        self.req,=x.dispatch()
        req=self.req
        self.end=x.now+5400
        self.clock=self.enterContext(patch.object(d.time,'time',return_value=self.end+1))
        self.release=self.enterContext(patch.object(d,'release'))
        self.remote=self.enterContext(patch.object(d,'poll_remote_until',return_value=None))
        self.enterContext(patch.object(d,'connect',side_effect=AssertionError('live connection')))
        self.enterContext(patch.object(d,'one',side_effect=AssertionError('business query')))
        req['task_deadline']=self.end
        self.reply=dict(ref=req['ref'],original_ref=req['ref'],status='failed',started=True,
            terminal=True,availability='UNKNOWN',round_finished=False,reason_code='deadline_reached',
            reason='分页停止',activity='backfill',observation_only=False,run_id='work',original_run_id='scheduled',
            ledger_id=req['scope']['ledger_id'],source_type='rpa_C',job_code=req['scope']['job_code'],
            account_id=None,table='pdd_sales_order_detail',window_start='2026-10-01',window_end='2026-10-14',
            started_at='2026-12-13T09:20:00+08:00',finished_at='2026-12-13T10:40:00+08:00',
            selected_order_count=16304,success_order_count=9600,failed_order_count=0,pending_order_count=6704,
            attempts=1,repair_used=False,needs_repair=False,code_changes=0,
            process_status='ended',lock_status='released',deployment_status='unchanged',
            plan=dict(table='pdd_sales_order_detail',database='d_root_project_new_brand_db',date_column='deal_time'))
        self.packet=dict(req=req,observed_end=self.end-60,receiver='rpa_C',session='s1',request_id='r1',
             source_turn=dict(peer='rpa_C',session_id='s1',turns=3),result=self.reply,guard=True,
             submission_started=True,result_at=self.end-60,audit_needed=True,next_audit=self.end+500)
        with self.db:
            self.db.execute("UPDATE gap SET state='uncertain' WHERE id=1")
            self.db.executemany("INSERT INTO task_clock VALUES (?,?,?,'running',NULL)",
                                [(i,x.now,self.end) for i in range(1,15)])
        d.task_budget.sweep(self.db,self.clock.return_value)

    def run_packet(self):
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(self.packet),))
        d.run_flight(self.db,None,self.db.execute('SELECT * FROM dispatch').fetchone(),automatic=True,finance=True)

    def test_stopped_range_is_not_a_daily_success_or_fourteen_new_requests(self):
        self.run_packet()
        self.assertEqual(self.x.states(),[('timed_out',1)]*14)
        self.release.assert_called_once()
        self.remote.assert_not_called()
        for table in ('dispatch','receipt_event','notification'):
            self.assertFalse(self.db.execute('SELECT 1 FROM '+table).fetchone())
        for gid in range(1,15):
            ref,info,_=tq.history(self.db,gid)
            self.assertEqual(ref,self.req['ref'])
            self.assertEqual(info['order_checkpoint']['pending_order_count'],6704)
            self.assertEqual(info['result']['run_id'],'work')
        self.assertEqual(self.db.execute("SELECT count(*) FROM timeout_queue WHERE original=?",
                                        (self.req['ref'],)).fetchone()[0],14)

    def test_no_release_on_inconsistent_progress_or_unfinished_work(self):
        for field,value in [('source_type','rpa_H'),('ref','other'),('job_code','other'),('account_id','other'),
                ('terminal',False),('pending_order_count',0),('success_order_count',9599),('failed_order_count',1),
                ('lock_status','held'),('process_status','running'),('deployment_pending',True),
                ('pending_write',True),('window_start','2026-10-02'),('table','other'),('finished_at',None)]:
            with self.subTest(field=field),patch.dict(self.reply,{field:value}):
                self.run_packet()
                self.release.assert_not_called()
                self.assertFalse(self.db.execute('SELECT 1 FROM history').fetchone())

    def test_resume_only_the_original_pending_set_after_checkpoint_verification(self):
        self.run_packet()
        self.clock.return_value=self.x.now=self.end+1900
        rows=tq.candidates(self.db,'rpa_C',self.x.now)
        self.assertEqual(len(rows),14)
        probe=tq.packet(rows,self.db,self.x.now)['req']
        check=probe['timeout_check']
        self.assertIn('断点',tq.prompt(probe))
        reply=dict(ref=probe['ref'],original_ref=probe['original_ref'],source=probe['source'],status='ready',
                   targets=check['targets'],original_ended=True,no_inflight=True,unblocked=True,
                   resources_free=True,permission_ok=True,evidence='已查原作业')
        with self.db:
            self.db.execute("UPDATE timeout_queue SET status='checking'")
        self.assertFalse(tq.reopen(self.db,rows,probe,reply,self.x.now))
        reply.update(checkpoint_verified=True,remaining_only=True,order_checkpoint=check['order_checkpoint'])
        wrong=dict(reply,order_checkpoint=dict(reply['order_checkpoint'],pending_order_count=6703))
        self.assertFalse(tq.reopen(self.db,rows,probe,wrong,self.x.now))
        self.assertFalse(tq.reopen(self.db,rows[1:],probe,reply,self.x.now))
        self.assertTrue(tq.reopen(self.db,rows,probe,reply,self.x.now))
        valid=self.db.execute('SELECT evidence FROM timeout_queue WHERE gap_id=5').fetchone()[0]
        with self.db:
            self.db.execute('UPDATE timeout_queue SET evidence=NULL WHERE gap_id=5')
        self.assertFalse(self.x.dispatch())
        with self.db:
            self.db.execute('UPDATE timeout_queue SET evidence=? WHERE gap_id=5',(valid,))
        new,=self.x.dispatch()
        self.assertEqual(len(new['range_batch']['members']),14)
        message=unknown_agent.remote_instruction(new)
        self.assertIn('6704',message)
        self.assertIn('禁止从头',message)
