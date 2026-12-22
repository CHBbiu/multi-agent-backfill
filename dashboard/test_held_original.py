"""Regression scenarios for held reservations. In-memory queue, no external calls."""
import json
import unittest
from unittest.mock import Mock, patch

import test_cg_slots
import test_range_batch
import unknown_agent as agent
import unknown_dispatch as d
import executor_watch
import range_batch


class HeldOrder(unittest.TestCase):
    setUp=test_cg_slots.CGSlots.setUp
    add=test_cg_slots.CGSlots.add
    enqueue=test_cg_slots.CGSlots.enqueue
    c_order=test_cg_slots.CGSlots.c_order

    def setup_order(self):
        self.add(1,'rpa_C','pdd_promotion.test','pdd_product_promotion_daily_data','Shop [a]')
        f,req=self.c_order()
        self.ref=f['id']
        self.packet=json.loads(f['receipt'])
        self.packet.update(guard=True,submission_started=True,session='original',receiver='rpa_C',request_id='rid',
            execution_watch=dict(ref=self.ref,turn=1,session='original',since=self.now-600))
        self.req=req
        self.enterContext(patch.object(d.time,'time',return_value=self.now))
        self.release=self.enterContext(patch.object(d,'release'))
        self.enterContext(patch.object(d,'one',return_value=dict(state='AUTO_HELD',active=1)))
        self.store(self.packet)

    def store(self,data):
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=? WHERE id=?',(json.dumps(data),self.ref))

    def current(self):
        return self.db.execute('SELECT * FROM dispatch WHERE id=?',(self.ref,)).fetchone()

    def test_old_poll_cannot_overwrite_a_newer_verified_receipt(self):
        self.setup_order()
        newer=dict(self.packet,result=dict(ref=self.ref,status='completed',started=True,terminal=True,run_id='real'))
        def slow(*args):
            self.store(newer)
            return dict(ref=self.ref,status='uncertain')
        with patch.object(d,'poll_remote_until',side_effect=slow):
            d.run_flight(self.db,None,self.current(),automatic=True)
        self.assertEqual(json.loads(self.current()['receipt']),newer)
        self.release.assert_not_called()

    def test_changed_receipt_before_poll_prevents_stale_side_effect(self):
        self.setup_order()
        stale=self.current()
        self.store(dict(self.packet,result=dict(status='uncertain'),audit_needed=True))
        with patch.object(d,'poll_remote_until',return_value=None) as poll:
            d.run_flight(self.db,None,stale,automatic=True)
        poll.assert_not_called()

    def audit_case(self):
        self.setup_order()
        audit=dict(session='audit',receiver='rpa_C',request_id='qa',ref='check',
                   deadline=self.now-1,execution_watch=dict(session='audit',turn=1,ref='check',since=self.now-400))
        self.packet.update(result=dict(status='uncertain',reason='来源会话未返回有效终态'),
                           audit_needed=True,audit=audit,next_audit=self.now-5)
        self.ev=dict(original_session='original',turn=1,receiver_status='completed',turn_status='completed',
            session_status='idle',queue_count=0,session_pid=None,completed_commands=11,unfinished_commands=0,
            table=self.req['scope']['table'],business_day=self.req['scope']['business_day'],account_key='a',
            backfill_run_count=0,active_backfill_process=False,database_written=False,deployed=False,
            deployment_pending=False)
        self.answer=dict(ref='check',original_ref=self.ref,status='not_started',started=False,
            production_unchanged=True,repair_used=False,ledger_id=1,source_type='rpa_C',reason='只读核对',evidence=self.ev)
        self.info=dict(session_id='audit',queued=0,status='idle',turns=1,
            last_result=dict(exit_code=0,is_error=True,result='Reconnecting... 1/5 502 Bad Gateway'))
        self.store(self.packet)
        self.enterContext(patch.object(agent,'remote_target',return_value=('rpa_C',{})))
        self.client=Mock()
        self.enterContext(patch.object(agent,'StdioLink',return_value=self.client))

    def poll(self):
        self.info['events']=[dict(role='assistant',text=json.dumps(self.answer))]
        self.client.tool.return_value={'result':self.info}
        d.run_flight(self.db,None,self.current(),automatic=True)
        self.assertTrue(all(c.args[0]=='read_session' and c.kwargs['session_id']=='audit'
                            for c in self.client.tool.call_args_list))

    def test_exact_idle_audit_after_reconnect_releases_only_original(self):
        self.audit_case()
        self.poll()
        self.release.assert_called_once()
        self.assertIsNone(self.current())
        self.assertEqual(self.db.execute('SELECT attempts FROM gap WHERE ledger=1').fetchone()[0],0)
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],0)

    def test_already_finished_reviewer_is_read_once_without_resubmission(self):
        self.audit_case()
        self.packet.update(last_i_audit=dict(self.packet.pop('audit'),receiver_failure='executor_error',
                           read_finished=True),next_audit=self.now+1500,next_receipt_read=self.now+45)
        self.store(self.packet)
        self.poll()
        self.release.assert_called_once()
        self.assertEqual(len(self.client.tool.call_args_list),1)

    def test_other_turn_or_conflicting_production_evidence_never_releases(self):
        self.audit_case()
        for delta in (dict(turn=2),dict(original_session='other'),dict(table='other'),dict(account_key='b'),
                      dict(session_pid=77),dict(unfinished_commands=1),dict(deployment_pending=True),
                      dict(queue_count=1),dict(active_backfill_process=True),dict(database_written=True)):
            self.store(self.packet)
            self.answer['evidence']=dict(self.ev,**delta)
            self.poll()
            self.release.assert_not_called()
            self.assertIsNotNone(self.current())

    def test_audit_cannot_release_an_expired_turn_with_a_live_process(self):
        self.audit_case()
        self.packet['execution_watch']['stop_requested']=self.now-100
        self.ev['active_backfill_process']=True
        self.assertFalse(executor_watch.safe_absence(self.req,self.packet,self.answer))

    def test_idle_unusable_original_is_not_read_forever(self):
        self.audit_case()
        self.packet.pop('audit')
        self.packet['next_audit']=self.now+1200
        self.store(self.packet)
        self.info.update(session_id='original',events=[dict(role='assistant',text='{}')])
        self.client.tool.return_value={'result':self.info}
        for step in (0,70,140,210):
            with patch.object(d.time,'time',return_value=self.now+step):
                d.run_flight(self.db,None,self.current(),automatic=True)
        self.assertEqual(len(self.client.tool.call_args_list),2)
        self.assertTrue(json.loads(self.current()['receipt'])['audit_needed'])
        self.release.assert_not_called()

    def test_unusable_final_does_not_trigger_an_immediate_audit_loop(self):
        self.audit_case()
        self.packet['execution_watch']['stop_requested']=self.now-100
        self.store(self.packet)
        # The owner cannot accept a reply for a different ledger.
        wrong=dict(self.answer,ledger_id=2)
        with patch.object(d,'poll_remote_until',return_value=wrong):
            d.run_flight(self.db,None,self.current(),automatic=True)
        self.release.assert_not_called()
        self.assertGreater(json.loads(self.current()['receipt'])['next_audit'],self.now)


class ScheduledBatch(unittest.TestCase):
    setUp=test_range_batch.DailyRanges.setUp
    seed=test_range_batch.DailyRanges.seed
    dispatch=test_range_batch.DailyRanges.dispatch
    finish=test_range_batch.DailyRanges.finish

    def batch(self):
        self.seed(14,'rpa_C','pdd_orders_refresh.test','pdd_sales_order_detail',account_name='Shop [a]')
        req,=self.dispatch()
        b=req['range_batch']
        counts={day:2 for day in b['members']}
        return req,dict(original_ref=req['ref'],source_type='rpa_C',status='completed',availability='READY',
             terminal=True,started=False,round_finished=True,original_run_id='a'*32,scheduled_recovery=True,
             plan=dict(table='pdd_sales_order_detail'),repair_used=False,code_changes=[],attempts=0,
             ledger_id=req['scope']['ledger_id'],window_start=b['start'],window_end=b['end'],
             rows_count=28,daily_rows_count=counts,failed_order_count=0,pending_order_count=0,skipped_order_count=0,
             affected_business_dates=list(counts),evidence='原作业已结束，逐日核验一致，无在途作业')

    def test_counts_per_day_complete_once_without_finance_or_backfill(self):
        req,result=self.batch()
        with patch.object(d.receipts,'record_owner') as finance:
            self.finish(req,**result)
            finance.assert_not_called()
        self.assertEqual(self.db.execute("SELECT count(*) FROM gap WHERE state='closed' AND attempts=0").fetchone()[0],14)
        self.assertEqual(self.db.execute("SELECT count(*) FROM notification").fetchone()[0],1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM dispatch").fetchone()[0],0)

    def test_no_invention_on_incomplete_or_mismatched_proof(self):
        req,result=self.batch()
        counts=result['daily_rows_count']
        for change in [dict(daily_rows_count={}),dict(availability='UNKNOWN'),dict(rows_count=29),
                       dict(started=True),dict(pending_order_count=1),dict(ledger_id=-1),dict(deployment_pending=True),
                       dict(account_id='other'),dict(original_ref='other'),dict(process_active=True),
                       dict(daily_rows_count={k:0 for k in counts},rows_count=0),dict(run_id='target')]:
            with self.assertRaises(range_batch.Unconfirmed):
                range_batch.daily_results(req,dict(result,**change))

