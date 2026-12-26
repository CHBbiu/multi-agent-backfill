"""No real network, processes, production writes or notifications."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock,patch

import unknown_watch as w
import unknown_agent as agent
import unknown_dispatch as d
import task_budget as clock
import timeout_queue as tq
import test_automatic_dispatch


class Recovery(unittest.TestCase):
    def setUp(self):
        x=self.x=test_automatic_dispatch.AutomaticDispatch()
        self.addCleanup(x.doCleanups)
        x.setUp()
        self.db=x.db
        self.t=x.now
        self.source='rpa_E'
        self.now=self.enterContext(patch.object(d.time,'time',return_value=self.t))
        self.enterContext(patch.object(d,'one',return_value=None))
        self.enterContext(patch.object(d,'latest',side_effect=lambda c,g:self.x.ledger[g['ledger']]))
        self.remote=self.enterContext(patch.object(d,'remote_poll',side_effect=self.answer))
        self.local=self.enterContext(patch.object(d,'local_poll',side_effect=lambda req,**k:self.answer(req,{},None)))
        self.stopped=self.enterContext(patch.object(d,'local_runner_stopped',return_value=True))
        self.enterContext(patch.object(d,'release',side_effect=AssertionError('no unlocking')))
        self.enterContext(patch.object(d,'send_outbox',side_effect=AssertionError('no notices')))
        self.delta={}

    def answer(self,req,packet,save):
        info=req['timeout_check']
        self.assertEqual(req['phase'],'audit')
        self.assertIn('禁止采集',agent.instruction(req))
        ans=dict(status='ready',ref=req['ref'],source=req['source'],targets=info['targets'],
                 original_ref=req['original_ref'],original_ended=True,no_inflight=True,unblocked=True,
                 resources_free=True,permission_ok=True,evidence='原会话结束，作业锁空闲，无排队、导出或写入')
        return {**ans,**self.delta}

    def seed(self,source='rpa_E',start=None,attempts=0,fixes=0,last=None):
        """Default to a pending resource check *within* the first 90 min.

        Explicit start tests exercise true expiry through the normal sweep.
        """
        self.source=source
        row=self.x.row=dict(self.x.row,source_type=source)
        self.x.ledger[row['id']]=row
        with self.db as db:
            db.execute("update gap set source=?,identity=?,payload=?,attempts=?,due=?",
                (source,w.identity(row),json.dumps(row,default=str),attempts,self.t))
            p=dict(result=last or dict(status='wait',started=False),repair_attempts=fixes)
            db.execute("insert into history values ('first',1,'execute',?,?)",(json.dumps(p),self.t-2000))
            if start is None:
                start=self.t-2100
                db.execute("UPDATE gap SET state='timed_out' WHERE id=1")
                db.execute("""INSERT INTO timeout_queue
                    (gap_id,first_start,round_start,until_at,next_check,status,detail,original,updated)
                    VALUES(1,?,?,?,?,'waiting','','first',?)""",
                    (start,start,start+clock.MAX_AGE,self.t,self.t))
            clock._record(db,[1],start,'running')
        clock.sweep(self.db,self.t)

    def work(self,elapsed=0):
        self.now.return_value=self.t+elapsed
        clock.sweep(self.db,self.now.return_value)
        if self.source in tq.source_due(self.db,self.now.return_value):
            tq.work(self.db,None,self.source,d)

    def status(self):
        return self.db.execute('select status from timeout_queue where gap_id=1').fetchone()[0]

    def test_hard_stop_on_all_sources_including_local_after_90min(self):
        for name in ('rpa_C','rpa_D','rpa_E','rpa_G','rpa_H','rpa_I','rpa_J','rpa_K','rpa_Z','api'):
            with self.subTest(name=name):
                with self.db as db:
                    db.execute('delete from timeout_queue')
                    db.execute('delete from history')
                    db.execute("update gap set state='waiting'")
                self.seed(name,self.t-5400)
                self.work(1799)
                self.assertEqual(self.status(),'expired')
                self.assertFalse(self.db.execute('select 1 from dispatch').fetchone())
                self.work(1800)
                self.assertEqual(self.status(),'expired')
                self.assertEqual(self.db.execute('select attempts,state from gap').fetchone()[:],(0,'timed_out'))
                self.assertTrue(clock.due(self.db,1,self.t+1800))
        self.local.assert_not_called()
        self.remote.assert_not_called()

    def test_local_agent_uses_local_claim_proof_and_local_poll(self):
        self.seed('api')
        self.stopped.return_value=False
        self.work()
        self.local.assert_not_called()
        self.stopped.return_value=True
        self.work(310)
        self.local.assert_called_once()
        self.assertEqual(self.status(),'ready')
        self.remote.assert_not_called()

    def test_local_and_remote_pauses_are_not_bypassed(self):
        self.seed('api')
        with self.db:
            self.db.execute("insert into automatic_source_pause values ('api','暂停')")
        self.work()
        self.local.assert_not_called()
        self.remote.assert_not_called()

    def test_active_or_uncertain_result_never_clears(self):
        self.seed(last=dict(status='uncertain',started=True,run_id='x',process_active=True))
        self.work()
        self.remote.assert_not_called()
        self.assertEqual(self.status(),'waiting')

    def test_permission_denied_waits_without_production_or_new_attempt(self):
        self.seed('rpa_D')
        self.delta=dict(permission_ok=False)
        self.work()
        self.work(1799)
        self.remote.assert_called_once()
        self.assertEqual(self.status(),'waiting')
        self.assertEqual(tuple(self.db.execute('select attempts,state from gap').fetchone()),(0,'timed_out'))
        self.assertIn('权限',self.db.execute('select detail from timeout_queue').fetchone()[0])

    def test_zero_start_escalates_visibly_and_rechecks_on_actual_slot_release(self):
        self.seed('rpa_E')
        with self.db as db:
            db.execute("insert into dispatch values('other',22,'rpa_E','other','execute','{}',?)",(self.t,))
        self.work()
        self.remote.assert_not_called()
        with tempfile.TemporaryDirectory() as tmp:
            out=Path(tmp)/'index.html'
            tq.overview(self.db,out,self.t)
            self.assertIn('优先处理，尚无回补记录',out.read_text(encoding='utf8'))
        with self.db as db:
            db.execute("delete from dispatch where id='other'")
        self.work(20)
        self.assertEqual(self.status(),'ready')

    def test_controller_supplies_ledger_and_guard_proof_without_granting_permission(self):
        self.seed('rpa_D')
        self.delta=dict(status='wait',no_inflight=False,permission_ok=False,resources_free=False,
                        reason_code='insufficient_recovery_evidence',evidence='保存报表的时长还无法确认')
        self.work()
        req=self.remote.call_args.args[0]
        self.assertEqual(req['timeout_check']['controller_snapshot']['ledger'],{'51':'UNKNOWN'})
        self.assertTrue(req['timeout_check']['controller_snapshot']['no_conflicting_backfill'])
        self.assertIn('只核实来源端',agent.instruction(req))
        self.assertEqual(self.status(),'waiting')
        self.assertIn('保存报表',self.db.execute('select detail from timeout_queue').fetchone()[0])
        self.assertFalse(self.db.execute("select 1 from dispatch").fetchone())

    def test_short_or_untrusted_window_does_not_accelerate_recheck(self):
        from datetime import datetime
        self.seed()
        stamp=lambda n:datetime.fromtimestamp(self.t+n,w.BEIJING).isoformat()
        self.delta=dict(status='wait',started=False,resources_free=False,reason_code='scheduled_resource_conflict',
            next_window=dict(start=stamp(360),end=stamp(580),required_seconds=600))
        self.work()
        self.work(365)
        self.remote.assert_called_once()
        self.assertFalse(self.db.execute('select 1 from dispatch').fetchone())

    def test_first_run_reservation_precedes_new_work_on_master(self):
        from datetime import datetime
        self.seed('api')
        self.x.observe(dict(self.x.row,id=60,table_name='other',job_code='other'))
        stamp=lambda n:datetime.fromtimestamp(self.t+n,w.BEIJING).isoformat()
        self.delta=dict(status='wait',started=False,resources_free=False,reason_code='scheduled_resource_conflict',
            next_window=dict(start=stamp(400),end=stamp(1800),required_seconds=600))
        self.work()
        self.delta={}
        self.work(400)
        d.enqueue_due(self.db,None,indexed=True)
        self.local.assert_called()
        self.remote.assert_not_called()
        self.assertEqual(tuple(self.db.execute("select machine,gap_id from dispatch").fetchone()),('api',1))

    def test_probe_launch_failure_keeps_reason_without_counting_attempt(self):
        self.seed('rpa_D')
        self.remote.side_effect=lambda *a: dict(status='uncertain',reason='来源接单未确认：failed')
        self.work()
        self.assertEqual(self.status(),'waiting')
        self.assertIn('接单',self.db.execute('select detail from timeout_queue').fetchone()[0])
        self.assertEqual(tuple(self.db.execute('select attempts,state from gap').fetchone()),(0,'timed_out'))

    def test_first_safe_window_is_rechecked_then_dispatched_ahead_of_fresh_work(self):
        from datetime import datetime
        self.seed()
        self.x.observe(dict(self.x.row,id=60,table_name='other',job_code='other'))
        stamp=lambda n:datetime.fromtimestamp(self.t+n,w.BEIJING).isoformat()
        self.delta=dict(status='wait',started=False,resources_free=False,reason_code='scheduled_resource_conflict',
            next_window=dict(start=stamp(420),end=stamp(1600),required_seconds=600))
        self.work()
        self.work(419)
        self.remote.assert_called_once()
        self.assertFalse(self.db.execute('select 1 from dispatch').fetchone())
        self.delta={}
        self.work(420)
        self.assertEqual(self.status(),'ready')
        d.enqueue_due(self.db,None,indexed=True)
        self.assertEqual(self.db.execute('select gap_id from dispatch').fetchone()[0],1)

    def test_probe_read_error_keeps_handle_until_real_answer(self):
        self.seed('rpa_C')
        def lost(req,p,save):
            p.update(session='abc',request_id='old')
            save(p)
            return dict(status='uncertain',reason='无法读取来源机会话终态，按原请求核查')
        self.remote.side_effect=lost
        self.work()
        self.assertEqual(self.status(),'checking')
        self.remote.side_effect=self.answer
        self.work(15)
        self.assertEqual(self.remote.call_args.args[1]['request_id'],'old')
        self.assertEqual(self.status(),'ready')

    def test_mismatched_or_incomplete_proof_rejected(self):
        self.seed()
        for i,override in enumerate([dict(ref='stale'),dict(original_ref='different'),dict(targets={}),
                          dict(source='rpa_K'),dict(original_ended=False),dict(no_inflight=False),
                          dict(resources_free=False),dict(unblocked=False),dict(process_active=True),dict(evidence='')]):
            self.delta=override
            with self.db:
                self.db.execute("UPDATE timeout_queue SET next_check=?",(self.t+i,))
            self.work(i)
            self.assertEqual(self.status(),'waiting')
        self.assertEqual(self.remote.call_count,10)

    def test_finance_probe_can_pass_independent_readonly_audit_but_not_desktop(self):
        self.x.row=dict(self.x.row,job_code='voyage:tiktok_vn_finance_transactions',
             table_name='ttvn_wis_tiktok_finance_transaction_order_detail_record',
             account_id=7495805375576902554,account_name='WIS.VN')
        self.seed('rpa_D')
        other=dict(self.x.row,id=65,job_code='voyage:shopee_vn_sales_orders',
            table_name='shopee_vn_sales_order_record',account_id=1281153270,account_name='VN')
        self.x.observe(other)
        req=agent.request(other,'execute','peer',{})
        req.update(phase_contract=3,h_owner=True,h_parallel=True,d_collection='shopee_desktop')
        with self.db as db:
            db.execute("update gap set tbl=? where id=1",(self.x.row['table_name'],))
            db.execute("insert into dispatch values('peer',2,'rpa_D',?,'execute',?,?)",
                       (other['table_name'],json.dumps(dict(req=req)),self.t))
        self.work()
        self.remote.assert_not_called()
        req.update(phase='delivery_audit',h_owner={'read_only':True})
        req.pop('d_collection')
        with self.db as db:
            db.execute("update dispatch set phase='delivery_audit',receipt=?",(json.dumps(dict(req=req)),))
        self.work(301)
        self.assertEqual(self.status(),'ready')
        d.enqueue_due(self.db,None,indexed=True)
        self.assertEqual(self.db.execute("select phase from dispatch where gap_id=1").fetchone()[0],'execute')

    def test_restart_keeps_first_start_and_attempts_repair_budget(self):
        self.seed('rpa_C',start=self.t-7200,attempts=3,fixes=1)
        self.work()
        clock.migrate(self.db,self.t+20)
        self.assertEqual(self.db.execute('select started from task_clock').fetchone()[0],self.t-7200)
        self.assertEqual(self.db.execute('select attempts from gap').fetchone()[0],3)
        self.assertEqual(tq.history(self.db,1)[1]['repair_attempts'],1)
        r=dict(req=dict(source=self.source,ref='next',automatic_report_day='2026-12-09'),session='abc',
               execution_watch=dict(session='abc',since=self.t+22,turn=1,ref='next'))
        with self.db:
            self.assertEqual(clock.bind(self.db,1,r,self.t+22),self.t-1800)
        clock.sweep(self.db,self.t+22+5400)
        q=self.db.execute('select * from timeout_queue').fetchone()
        self.assertEqual((q['first_start'],q['round_no'],q['until_at']),(self.t-7200,1,self.t-7200+86400))

    def test_upgrade_repairs_missing_and_restarted_clocks_before_admission(self):
        self.seed('rpa_D',start=self.t-7200,attempts=2)
        for status in ('ready','running'):
            with self.subTest(status=status), self.db as db:
                db.execute('DELETE FROM task_clock')
                db.execute("UPDATE gap SET state='waiting'")
                db.execute('UPDATE timeout_queue SET status=?,round_start=?,round_no=2,next_check=?',
                           (status,self.t-90,self.t+180))
                if status=='running':
                    clock._record(db,[1],self.t-90,'running')
                db.commit()
                clock.migrate(db,self.t)
                clock.migrate(db,self.t+1)
                self.assertEqual(db.execute('SELECT started,deadline FROM task_clock').fetchone()[:],
                                 (self.t-7200,self.t-1800))
                self.assertEqual(db.execute('SELECT state,attempts FROM gap').fetchone()[:],('timed_out',2))
                self.assertTrue(clock.due(db,1,self.t))
                self.assertEqual(self.status(),'expired')
                self.assertEqual(tq.candidates(db,self.source,self.t),[])

    def test_abandoned_probe_is_not_submitted_after_expiry(self):
        self.seed('rpa_D')
        end=self.t+3300
        p=tq.packet(tq.candidates(self.db,self.source,self.t),self.db,end-1)
        with self.db as db:
            db.execute("UPDATE timeout_queue SET status='checking'")
            db.execute("INSERT INTO timeout_probe VALUES(?,?,?,?)",
                       (self.source,p['req']['ref'],json.dumps(p),end-1))
        self.work(3300)
        self.remote.assert_not_called()
        self.local.assert_not_called()
        self.assertEqual(self.status(),'expired')
        self.assertIsNone(self.db.execute('SELECT 1 FROM timeout_probe').fetchone())

    def test_verified_wait_before_expiry_does_not_renew_clock(self):
        self.seed('rpa_D')
        self.work()
        self.assertEqual(self.status(),'ready')
        self.assertFalse(clock.due(self.db,1,self.t))
        self.assertEqual(self.db.execute('SELECT started,deadline FROM task_clock').fetchone()[:],
                         (self.t-2100,self.t+3300))
        self.work(3300)
        self.assertTrue(clock.due(self.db,1,self.t+3300))
        self.assertEqual(self.status(),'expired')
        self.remote.assert_called_once()

    def test_next_day_repeat_cannot_rearm_blocked_gap_even_before_sweep(self):
        self.seed('rpa_D',start=self.t-7200,attempts=1)
        with self.db as db:
            db.execute("UPDATE gap SET state='blocked'")
            w.observe_indexed(db,dict(self.x.row,reported_at='2026-12-10 10:00:00'),
                              self.t+86400,indexed_since=self.x.stamp)
        self.assertEqual(self.db.execute("SELECT state,attempts FROM gap").fetchone()[:],('blocked',1))
        self.assertTrue(clock.due(self.db,1,self.t+86400))

    def test_verified_recovery_allows_later_genuine_new_failure(self):
        self.seed('rpa_D',start=self.t-7200)
        with self.db as db:
            for stamp,state in (('2026-12-09 10:15:51','READY'),('2026-12-09 10:15:52','UNKNOWN')):
                w.observe_indexed(db,dict(self.x.row,reported_at=stamp,state=state),
                                  self.t+3,indexed_since=self.x.stamp)
        clock.sweep(self.db,self.t+5)
        self.assertEqual([r[0] for r in self.db.execute('SELECT state FROM gap ORDER BY id')],
                         ['recovered','waiting'])
        self.assertTrue(clock.due(self.db,1,self.t+5))
        self.assertFalse(clock.due(self.db,2,self.t+5))

    def test_daily_cap_includes_first_round_and_new_round_cannot_overrun(self):
        self.seed(start=self.t-86340)
        self.work()
        r=dict(req=dict(source=self.source,ref='again',automatic_report_day='2026-12-09'),
               local_started=self.t+1)
        with self.db:
            self.assertEqual(clock.bind(self.db,1,r,self.t+1),self.t-86340+clock.LIMIT)
        self.work(61)
        self.assertEqual(self.status(),'manual')
        self.assertTrue(clock.due(self.db,1,self.t+61))
        self.assertFalse(self.db.execute('select 1 from notification').fetchone())
        with tempfile.TemporaryDirectory() as tmp:
            out=Path(tmp)/'index.html'
            tq.overview(self.db,out,self.t+61)
            self.assertIn('人工关注 1 条',out.read_text(encoding='utf8'))

    def test_exhausted_attempts_held(self):
        self.seed(attempts=5,fixes=2)
        self.work()
        self.assertEqual(self.status(),'limit')
        self.remote.assert_not_called()

    def test_recovered_before_probe_no_new_order(self):
        self.seed(start=self.t-7200)
        with self.db:
            self.db.execute("update gap set state='recovered'")
        self.work()
        self.assertEqual(self.status(),'verify')
        self.remote.assert_not_called()

    def test_recovered_source_requires_proof_and_uses_existing_outbox_once(self):
        self.seed('rpa_D',start=self.t-7200)
        with self.db:
            self.db.execute("update history set evidence=json_set(evidence,'$.h_owner',1)")
            self.db.execute("update gap set state='recovered'")
        self.x.ledger[51]=dict(self.x.row,state='READY',rows_count=9)
        def proof(req,p,save):
            self.assertIn('只查原作业',agent.instruction(req))
            return dict(ref=req['ref'],status='completed',targets={'51':'2026-12-08'},
                        original_ref='first',source='rpa_D',terminal=True,round_finished=True,
                        full_scope_verified=True,started=False,quiescent=True,scheduled_run_id='scheduled',
                        evidence='来源回执和台账一致',rows_count=9)
        self.remote.side_effect=proof
        with patch.object(d.receipts,'record_owner') as finance:
            clock.sweep(self.db,self.t)
            tq.work(self.db,None,self.source,d,True)
            self.work(1)
            finance.assert_called_once()
        self.assertEqual(self.status(),'resolved')
        self.assertEqual(tuple(self.db.execute('select state,attempts from gap').fetchone()),('closed',0))
        self.assertEqual(self.db.execute('select count(*) from notification').fetchone()[0],1)
        self.remote.assert_called_once()

    def test_active_dispatch_over_90_minutes_retains_protection(self):
        self.seed(start=self.t-7200)
        with self.db:
            self.db.execute("insert into dispatch values('on',1,'rpa_E','detail','execute','{}',?)",(self.t,))
            self.db.execute("update gap set state='uncertain'")
        self.work()
        self.assertEqual(self.status(),'tracking')
        self.remote.assert_not_called()
        self.assertTrue(self.db.execute('select 1 from dispatch').fetchone())
        self.work(86400)
        self.assertEqual(self.status(),'manual')
        self.assertTrue(self.db.execute('select 1 from dispatch').fetchone())

    def test_prior_request_with_missing_receipt_is_followed_once_after_restart(self):
        self.seed()
        def first(req,p,save):
            p.update(session='s',request_id='r')
            save(p)
        self.remote.side_effect=first
        self.work()
        self.assertEqual(self.status(),'checking')
        self.remote.side_effect=self.answer
        clock.migrate(self.db,self.t+12)
        self.work(12)
        self.assertEqual(self.remote.call_args.args[1]['session'],'s')
        self.assertEqual(self.status(),'ready')
        self.assertFalse(self.db.execute('select 1 from timeout_probe').fetchone())

    def test_probe_carries_real_turn_and_only_pins_conflicting_new_work_during_check(self):
        self.seed(last=dict(status='wait',ref='first',started=False,observation_only=True,
            reason_code='insufficient_schedule_window',original_run_id='scheduled'))
        with self.db as db:
            info=json.loads(db.execute('select evidence from history').fetchone()[0])
            info.update(phase_receipt=dict(receiver='rpa_E',session='s',request_id='r',secret='hidden'),
                        source_turn=dict(peer='rpa_E',session_id='s',turns=6))
            db.execute('update history set evidence=?',(json.dumps(info),))
        self.x.observe(dict(self.x.row,id=65,job_code='other',table_name='new'))
        self.x.observe(dict(self.x.row,id=66,source_type='rpa_Z',table_name='independent'))
        self.remote.side_effect=lambda *args:None
        self.work()
        check=self.remote.call_args.args[0]['timeout_check']
        self.assertEqual(check['previous_turn']['turn'],6)
        self.assertEqual(check['previous_turn']['session'],'s')
        self.assertEqual(check['previous_turn']['started'],False)
        self.assertNotIn('hidden',json.dumps(check))
        d.enqueue_due(self.db,None,indexed=True)
        self.assertEqual([r[0] for r in self.db.execute('select machine from dispatch')],['rpa_Z'])
        self.work(305)
        d.enqueue_due(self.db,None,indexed=True)
        self.assertIsNotNone(self.db.execute("select 1 from dispatch where machine='rpa_E'").fetchone())

    def test_dispatch_yesterday_preserves_report_day_and_old_business_date(self):
        self.x.now+=86400
        with self.db:
            self.db.execute("update indexed_cursor set live_at=?",(self.x.now,))
        self.x.cycle()
        req=json.loads(self.db.execute('select receipt from dispatch').fetchone()[0])['req']
        self.assertEqual(req['automatic_report_day'],'2026-12-09')
        self.assertEqual(req['scope']['business_day'],'2026-12-08')

    def test_beijing_calendar_and_future(self):
        for ts,allowed in [('2026-12-07 23:59:59',False),('2026-12-08 00:00:00',True),
                           ('2026-12-07T16:00:00+00:00',True),('2026-12-09 10:00:00',True),
                           ('2026-12-09 23:59:59',False),('2026-12-10 00:00:00',False)]:
            self.assertEqual(w.in_current_intake(dict(reported_at=ts),self.t),allowed)

