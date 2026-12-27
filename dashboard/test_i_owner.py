"""I owns implementation, including final verification. The controller owns dispatch and notification."""
import json
import unittest
from unittest.mock import patch

import test_automatic_dispatch as fixtures
import i_local_repair
import i_owner
import unknown_agent as agent
import unknown_dispatch as d


class IOwner(unittest.TestCase):
    observe = fixtures.AutomaticDispatch.observe

    def setUp(self):
        fixtures.AutomaticDispatch.setUp(self)
        self.row = dict(self.row, id=52, source_type='rpa_I')
        self.observe(self.row)
        self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=51")
        self.db.commit()
        self.enterContext(patch.object(agent,'config',return_value={
            'git_repair_sources':['rpa_I'],'source_execution_receivers':{'rpa_I':'rpa-I-project'}}))
        self.enterContext(patch.object(d,'latest',return_value=self.row))
        self.release = self.enterContext(patch.object(d,'release'))
        self.clock = self.enterContext(patch.object(d.time,'time',return_value=self.now))
        self.enterContext(patch.object(d,'valid_patch',side_effect=AssertionError('approval')))
        self.enterContext(patch.object(i_local_repair,'prepared',side_effect=AssertionError('prepared')))
        self.plan = dict(database='d_root_project_mid_db_test',table='detail',
                         account_column='store',account_value='Shop A',date_column='day')

    def gap(self):
        return self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()

    def flight(self):
        return self.db.execute('SELECT * FROM dispatch WHERE gap_id=?',(self.gap()['id'],)).fetchone()

    def next_order(self):
        self.clock.return_value = max(self.clock.return_value,self.gap()['due']+1)
        d.enqueue_due(self.db,None,indexed=True,automatic=True)
        return json.loads(self.flight()['receipt'])['req'] if self.flight() else None

    def end(self,req,**result):
        return d.complete(self.db,None,self.flight(),self.gap(),req,result)

    def repair(self):
        with self.db:
            self.db.execute("UPDATE gap SET attempts=3 WHERE ledger=52")
        return self.next_order()

    def terminal(self,req,success=False,run='repair-run'):
        return dict(status='completed' if success else 'failed',started=True,terminal=True,
                    repair_used=True,run_id=run,change_id='a'*40,plan=self.plan,full_scope_verified=True,
                    local_update=dict(stage='business_verified' if success else 'rolled_back',
                                      reference=req['ref'],ledger_id=52,revision='a'*40,
                                      run_id=run,tree_quiescent=True))

    def test_repair_order_sent_without_check_patch_or_review(self):
        req=self.repair()
        self.assertEqual(req['phase'],'repair')
        self.assertEqual(req['i_owner'],dict(ordinary=0,repairs=2,repair_paused=False))
        self.assertNotIn('h_owner',req)
        with patch.object(agent,'link_for',return_value=(agent.PEER,{})):
            self.assertEqual(agent.remote_target(req)[0],'rpa-I-project')
        message=agent.remote_instruction(req)
        for word in ['无需主控批准','prepare-b','failure_case','normal_case','idempotency',
                     'deploy --case','finish-external','原锁','仅上线','不上传','暂停','只恢复本次改动']:
            self.assertIn(word,message)
        self.assertNotIn('previous.patch',message)
        with (patch.object(d,'held',return_value=True),patch.object(d,'plan_ok',side_effect=AssertionError),
              patch('solution_memory.lookup',side_effect=AssertionError),
              patch.object(d,'poll_remote_until',return_value=dict(status='wait',started=False)) as send):
            d.run_flight(self.db,None,self.flight(),automatic=True)
        send.assert_called_once()
        self.assertEqual(self.gap()['attempts'],3)
        self.assertEqual(self.next_order()['i_owner']['repairs'],2)

    def source_run(self,run='confirmed',**changes):
        row=dict(kind='backfill',phase='execute',run_id=run,terminal=True,started=True,
                 status='failed',job_code='orders',account_id=12,business_day='2026-12-08',
                 report_day='2026-12-09',ledger_ids=[52],evidence='source log / failed')
        return dict(row,**changes)

    def test_delete_reinsert_still_forbidden_and_verified_conflict_goes_to_exclusive_repair(self):
        req=self.next_order()
        for phase in ('execute','repair'):
            self.assertEqual(req['phase'],phase)
            text=agent.remote_instruction(req)
            self.assertIn('禁止重建、删后重插',text)
            self.assertIn('禁止用 REPLACE INTO',text)
            self.assertNotIn('授权表定向替换',text)
            if phase=='execute':
                self.end(req,status='wait',started=False,production_unchanged=True,
                         reason_code='write_mode_conflict',reason='入口必须先删后插')
                self.assertEqual(self.gap()['attempts'],0)
                self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
                req=self.next_order()
        self.assertEqual(req['i_owner']['repairs'],2)
        self.assertEqual(req['i_owner']['ordinary'],3)

    def test_wait_is_not_a_code_defect_or_a_run(self):
        for code in ('lock_busy','cooldown','queued','waiting_for_export'):
            req=self.next_order()
            self.assertEqual(req['phase'],'execute')
            self.end(req,status='wait',started=False,production_unchanged=True,observation_only=True,
                     reason_code=code,reason='上次先删后插，本次只查记录')
        self.assertEqual(self.next_order()['phase'],'execute')
        self.assertEqual(self.gap()['attempts'],0)

    def test_confirmed_source_runs_count_once_without_replaying_wait(self):
        records=[self.source_run(str(n)) for n in range(3)]
        req=self.next_order()
        self.end(req,status='wait',started=False,backfill_runs=records+records,attempts=99)
        req=self.next_order()
        self.assertEqual(req['phase'],'repair')
        self.assertEqual(set(req['known_runs']),{'0','1','2'})
        self.assertEqual(req['i_owner']['ordinary'],0)
        self.end(req,status='wait',started=False,backfill_runs=records,observation_only=True)
        self.assertEqual(self.gap()['attempts'],3)
        self.assertEqual(self.next_order()['i_owner']['repairs'],2)

    def test_incomplete_or_foreign_history_never_consumes_attempts(self):
        req=self.next_order()
        for mismatch in (dict(account_id=77),dict(business_day='2026-12-07'),dict(ledger_ids=[53]),
                         dict(report_day='2026-12-08'),dict(job_code='other'),dict(terminal=False),
                         dict(started=False),dict(phase='repair'),dict(scheduled=True),dict(kind='scheduled')):
            self.assertEqual(self.end(req,status='wait',started=False,
                             backfill_runs=[self.source_run(**mismatch)]),'owner_audit')
        self.assertEqual(self.gap()['attempts'],0)
        self.assertEqual(self.flight()['id'],req['ref'])

    def test_exhausted_history_without_verdict_no_fake_notice(self):
        records=[self.source_run(str(n)) for n in range(3)]
        records.extend(self.source_run(str(n),phase='repair',change_id=str(n)*40) for n in (3,4))
        self.end(self.next_order(),status='wait',started=False,backfill_runs=records)
        self.assertEqual(self.gap()['state'],'review')
        self.assertEqual(self.gap()['attempts'],5)
        self.assertIsNone(self.next_order())
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_current_run_is_not_its_own_historical_attempt(self):
        self.end(self.next_order(),status='failed',started=True,terminal=True,run_id='A',
                 backfill_runs=[self.source_run('A'),self.source_run('B')],repair_used=False)
        self.assertEqual(self.gap()['attempts'],2)
        req=self.next_order()
        self.assertEqual(req['i_owner']['ordinary'],1)
        self.end(req,status='completed',round_finished=True,started=True,terminal=True,
                 run_id='C',attempts=1,repair_used=False)
        self.assertIn('回补：3 次',self.db.execute('SELECT body FROM notification').fetchone()[0])

    def test_only_named_same_account_sibling_receives_shared_run(self):
        self.end(self.next_order(),status='failed',run_id='same',started=True,terminal=True,
                 repair_used=False,ledger_ids=[52,53,54],business_day='2026-12-08',
                 account_id=12,job_code='orders',evidence='both tables in receipt')
        for i in (53,54,55):
            self.observe(dict(self.row,id=i,table_name='sibling'+str(i),account_id=14 if i==54 else 12))
            gap=self.db.execute('SELECT * FROM gap WHERE ledger=?',(i,)).fetchone()
            items=d.i_runs.shared(self.db,gap)
            self.assertEqual(len(items),int(i==53))
            if i==53:
                for expected in (1,0):
                    current=self.db.execute('SELECT * FROM gap WHERE ledger=?',(i,)).fetchone()
                    self.assertEqual(d.i_runs.reconcile(self.db,current,items,
                        new_terminal_runs=d.new_terminal_runs,used_repairs=d.used_repairs),expected)
        self.assertEqual(self.gap()['attempts'],1)

    def test_three_login_failures_then_two_repairs_and_one_revision(self):
        for i in range(3):
            req=self.next_order()
            self.assertEqual(req['phase'],'execute')
            self.assertEqual(req['i_owner']['ordinary'],3-i)
            self.assertIn('禁止修改代码',agent.remote_instruction(req))
            self.end(req,status='wait',started=True,terminal=True,run_id=str(i),reason_code='login_failed')
            self.assertGreaterEqual(self.gap()['due'],self.clock.return_value+d.COOLDOWN)
        for i in range(2):
            self.assertFalse(self.db.execute('SELECT 1 FROM gap g WHERE '+d.FINAL_FAILURE).fetchone())
            req=self.next_order()
            self.assertEqual(req['phase'],'repair')
            self.assertEqual(req['i_owner']['repairs'],2-i)
            self.end(req,**self.terminal(req,run='fix'+str(i)))
        self.assertEqual(self.gap()['attempts'],5)
        self.assertEqual(d.notice_history(self.db,[self.gap()])[0]['code_changes'],1)
        self.assertTrue(self.db.execute('SELECT 1 FROM gap g WHERE '+d.FINAL_FAILURE).fetchone())
        self.assertIsNone(self.next_order())

    def test_legacy_read_only_matcher_retained_for_non_owner_work(self):
        req=self.repair()
        self.row.update(state='READY',reported_at='2026-12-09 10:30:00',rows_count=3)
        result=self.terminal(req,True)
        schema=[{'schema_name':self.plan['database']}]
        with (patch.object(d,'query',side_effect=[schema,[{},{}],schema,[{},{}]]),
              patch.object(d,'one',side_effect=[{'n':2},{'n':3}]) as read):
            self.assertFalse(d.verify(None,self.row,dict(self.plan,ledger_id=1),result))
            self.assertFalse(d.verify(None,self.row,self.plan,result))
            self.end(req,**result)
        self.assertEqual(read.call_args.args[2][0],'Shop A')
        self.assertEqual(self.gap()['state'],'closed')

    def test_uncertain_rollback_retains_reservation_and_audit_is_readonly(self):
        req=self.repair()
        result=self.terminal(req)
        for bad in [dict(result,status='uncertain'),dict(result,restore_verified=False),
                    dict(result,ref='wrong'),dict(result,terminal=False)]:
            self.assertEqual(self.end(req,**bad),'owner_audit')
        self.assertEqual(self.flight()['id'],req['ref'])
        self.assertEqual(self.gap()['attempts'],3)
        self.release.assert_not_called()
        audit=agent.remote_instruction(dict(req,phase='audit',original_ref=req['ref'],ref='audit'))
        self.assertIn('只读追查',audit)
        self.assertNotIn('deploy --case',audit)
        self.end(req,**result)
        self.assertEqual(self.gap()['attempts'],4)

    def test_duplicate_run_not_charged(self):
        req=self.next_order()
        result=dict(status='failed',started=True,terminal=True,run_id='same',repair_used=False)
        self.end(req,**result)
        req=self.next_order()
        self.assertEqual(self.end(req,**result),'owner_audit')
        self.assertEqual(self.gap()['attempts'],1)

    def test_non_deployed_failed_test_consumes_only_repair_round(self):
        req=self.repair()
        self.end(req,status='blocked',started=False,repair_used=True,change_id='a'*40,production_unchanged=True)
        req=self.next_order()
        self.assertEqual(self.gap()['attempts'],3)
        self.assertEqual(req['i_owner']['repairs'],1)
        self.end(req,**self.terminal(req))
        self.assertIsNone(self.next_order())

    def test_old_flight_stays_on_its_own_contract(self):
        old=agent.request(self.row,'prepare_repair','f'*32,{})
        with self.db:
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',(old['ref'],self.gap()['id'],
                            'rpa_I','detail',old['phase'],json.dumps(dict(req=old)),self.now))
        self.assertEqual(self.next_order(),old)
        self.assertIn('本轮只准备',agent.remote_instruction(old))

    def test_pause_and_busy_stay_in_effect(self):
        self.row['reason']='非达播订单尚未归属'
        self.assertIsNone(self.repair())
        self.assertEqual(self.gap()['state'],'blocked')

    def test_guard_blocks_submission(self):
        self.next_order()
        with patch.object(d,'held',return_value=False),patch.object(d,'poll_remote_until') as send:
            d.run_flight(self.db,None,self.flight(),automatic=True)
        send.assert_not_called()
        self.assertEqual(self.gap()['attempts'],0)
        self.assertEqual(self.gap()['state'],'waiting')

    def test_overlapping_delivery_does_not_reserve_a_repair_slot(self):
        with patch.object(d,'overlaps_original_delivery',return_value=True):
            self.assertIsNone(self.repair())
        self.assertEqual(self.gap()['state'],'waiting')
        self.assertEqual(self.gap()['attempts'],3)
        self.assertGreaterEqual(self.gap()['due'],self.clock.return_value+d.COOLDOWN)
        self.assertEqual(self.next_order()['phase'],'repair')


    def test_qianniu_postcheck_matches_exact_shop_and_day_only(self):
        row=dict(self.row,job_code='qianniu-expense-daily-summary',table_name='qianniu_logistics_daily_summary',
                 account_name='店铺｜千牛 shop_a / shop_name=淘宝A店',state='EMPTY',rows_count=0,reason='platform_no_data')
        plan=dict(database='d_root_project_mid_db_financialanalysis',table=row['table_name'],
                  account_column='shop_name',account_value='淘宝A店',date_column='stat_date',shop_id='shop_a')
        with (patch.object(d,'query',side_effect=lambda c,sql,args: [{'schema_name':plan['database']}]
                    if 'information_schema.tables' in sql else [{},{}]),patch.object(d,'one',return_value={'n':0})):
            self.assertTrue(d.verify(None,row,plan,{}))
            for mismatch in [dict(shop_id='shop_b'),dict(account_value='A店'),dict(account_id=0),
                             dict(business_day='2026-12-09'),dict(date_column='day')]:
                self.assertFalse(d.verify(None,row,dict(plan,**mismatch),{}))
            self.assertFalse(d.plan_ok(None,row,dict(plan,entry='entry',locking='lock')))

    def test_access_block_before_start_counts_once_and_keeps_real_change_count(self):
        for index,kind in enumerate(('captcha','login','rate_limit','login','captcha'),1):
            req=self.next_order()
            self.assertIn('access_failure',agent.remote_instruction(req))
            self.assertEqual(req['phase'],'execute' if index<=3 else 'repair')
            flight=self.flight()
            answer=dict(status='blocked',started=False,access_failure=kind,ref=req['ref'],
                        production_unchanged=True,repair_used=False)
            self.end(req,**answer)
            d.complete(self.db,None,flight,self.gap(),req,answer)
            self.assertEqual(self.gap()['attempts'],index)
            if index<5:
                self.assertGreaterEqual(self.gap()['due'],self.clock.return_value+1800)
                self.assertFalse(self.db.execute('SELECT 1 FROM gap g WHERE '+d.FINAL_FAILURE).fetchone())
        self.assertTrue(self.db.execute('SELECT 1 FROM gap g WHERE '+d.FINAL_FAILURE).fetchone())
        info=d.notice_history(self.db,[self.gap()])[0]
        self.assertEqual(info['code_changes'],0)
        self.assertEqual(info['access_before_start'],5)
        body=d.build_message([info])
        self.assertIn('启动前被平台拦截',body)
        self.assertIn('验证码',body)
        self.assertIsNone(self.next_order())

    def test_access_not_inferred_from_prior_failures_or_agent_errors(self):
        for detail in [dict(reason='上次登录失败，正在等待冷却'),dict(reason_code='queued',reason='验证码'),
                       dict(observation_only=True,reason='登录失效'),dict(reason='限流',failure_kind='quota'),
                       dict(reason='等待锁，前次遇到滑块'),dict(reason='未出现验证码')]:
            self.end(self.next_order(),status='wait',started=False,**detail)
            self.assertEqual(self.gap()['attempts'],0)

    def test_rate_limit_until_and_terminal_validation(self):
        from datetime import datetime
        until=self.clock.return_value+7200
        req=self.next_order()
        self.end(req,status='wait',started=True,terminal=True,run_id='limited',reason_code='rate_limited',
                 until=datetime.fromtimestamp(until,d.BEIJING).isoformat())
        self.assertEqual(self.gap()['attempts'],1)
        self.assertGreaterEqual(self.gap()['due'],until)
        self.end(self.next_order(),status='wait',started=True,reason='captcha',run_id='pending',terminal=False)
        self.assertEqual(self.gap()['attempts'],1)
        self.assertEqual(self.gap()['state'],'uncertain')

    def test_platform_validation_and_auth_failures_before_launch(self):
        self.end(self.next_order(),status='wait',started=False,reason_code='platform_validation_required',
                 reason='仅复核历史记录，等待冷却')
        self.assertEqual(self.gap()['attempts'],0)
        for trigger in ('platform_validation_required','login_session_expired','too_many_requests'):
            req=self.next_order()
            self.end(req,status='blocked',started=False,reason_code=trigger,ref=req['ref'])
        self.assertEqual(self.gap()['attempts'],3)
        self.assertEqual(self.next_order()['phase'],'repair')

    def test_new_verified_i_success_survives_midnight_without_reopening_the_gap(self):
        req=self.next_order()
        self.row.update(state='READY',reported_at='2026-12-09 10:30:00',rows_count=3)
        with patch.object(d,'verify',return_value=True):
            self.end(req,status='completed',started=True,terminal=True,run_id='only-run',
                     repair_used=False,plan=self.plan,full_scope_verified=True)
        self.clock.return_value+=86400
        with (patch.object(d,'verify',return_value=True),patch.object(d,'send_outbox') as send):
            d.notify(self.db,None,{})
            send.assert_called_once()
        self.assertEqual(self.gap()['state'],'closed')
        self.assertIsNone(self.flight())

    def test_access_only_after_early_preflight_uses_ordinary_budget_first(self):
        with self.db:
            self.db.execute("INSERT INTO history VALUES(?,?, 'check',?,?)",('precheck',self.gap()['id'],
                json.dumps(dict(preflight_repair=True,repair_attempts=0)),self.clock.return_value-100))
        req=self.next_order()
        self.assertEqual(req['phase'],'repair')
        self.end(req,status='blocked',access_failure='captcha',started=False,repair_used=False,
                 production_unchanged=True)
        self.assertEqual(self.gap()['attempts'],1)
        nxt=self.next_order()
        # A known broken entry still needs the exclusive repair slot.
        self.assertEqual((nxt['phase'],nxt['i_owner']['ordinary'],nxt['i_owner']['repairs']),('repair',2,2))

    def test_i_final_not_lost_at_midnight_no_duplicate_after_retry(self):
        from unittest.mock import Mock
        for i in range(5):
            self.end(self.next_order(),status='blocked',started=False,access_failure='login',
                     production_unchanged=True,repair_used=False)
        self.clock.return_value+=86400
        with (patch.object(d,'query',return_value=[self.row]),patch.object(d,'message_rows',side_effect=lambda _,g:g),
              patch.object(d.subprocess,'run',side_effect=[Mock(returncode=0,stdout='oops'),
                        Mock(returncode=0,stdout='{"message_id":"om_once"}')]) as send):
            for _ in range(3):
                d.notify(self.db,None,dict(lark_node='node',lark_entry='cli',recipient='test'))
                self.clock.return_value+=61
            self.assertEqual(send.call_count,2)
            self.assertEqual(send.call_args_list[0],send.call_args_list[1])
            self.assertEqual(self.db.execute('SELECT receipt FROM notification').fetchone()[0],'om_once')

    def test_refresh_only_finished_read_only_inquiry(self):
        req=self.next_order()
        packet=dict(req=req,session='original',guard=True,submission_started=True,
                    request_id='r1',observed_end=self.clock.return_value,
                    result=dict(status='uncertain'),audit_needed=True)
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        reads=[]
        def check(probe,receipt,save,deadline):
            self.assertEqual(probe['phase'],'audit')
            self.assertEqual(probe['original_ref'],req['ref'])
            self.assertEqual(probe['original_session'],'original')
            reads.append(probe['ref'])
            receipt['session']='readonly'
            if len(reads)==1:
                return None
            receipt['read_finished']=True
            return dict(ref=probe['ref'],status='wait',original_ref=req['ref'])
        with patch.object(d,'poll_remote_until',side_effect=check):
            for _ in range(3):
                d.run_flight(self.db,None,self.flight(),automatic=True)
                self.clock.return_value+=d.REMOTE_RETRY_INTERVAL+1
        self.assertEqual(reads[0],reads[1])
        self.assertNotEqual(reads[1],reads[2])
        self.assertEqual(self.gap()['attempts'],0)
        self.assertEqual(self.flight()['id'],req['ref'])

    def test_final_goes_straight_to_notification_even_if_database_is_down(self):
        req=self.repair()
        flight=self.flight()
        answer=dict(status='completed',started=True,terminal=True,repair_used=True,
                    run_id='job',rows_count=8,change_id='a'*40,ref=req['ref'])
        for name in ('latest','query','verify','one','message_rows','unresolved','plan_ok'):
            self.enterContext(patch.object(d,name,side_effect=AssertionError(name)))
        with patch.object(d,'release',side_effect=OSError), self.assertRaises(OSError):
            self.end(req,**answer)
        self.assertIn('共 8 条',self.db.execute('SELECT body FROM notification').fetchone()[0])
        with patch.object(d,'send_outbox') as send:
            d.notify(self.db,None,{})
            send.assert_called_once()
        d.complete(self.db,None,flight,self.gap(),req,answer)
        self.assertIsNone(self.flight())
        self.assertEqual(self.gap()['attempts'],4)
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],1)

    def test_empty_keeps_finance_event_separate_from_notice(self):
        req=self.next_order()
        with patch.object(d,'latest',side_effect=AssertionError):
            d.complete(self.db,None,self.flight(),self.gap(),req,dict(status='empty',round_finished=True,
                       plan=self.plan,started=True,run_id='real'),finance=True)
        self.assertIn('确认无数据',self.db.execute('SELECT body FROM notification').fetchone()[0])
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],1)
        self.assertFalse(self.db.execute(d.RECOVERY_PENDING,(*d.intake_arguments(self.now),0)).fetchall())

    def test_queued_original_polled_after_deadline_and_only_one_incident(self):
        req=self.next_order()
        packet=dict(req=req,session='original',submission_started=True,guard=True,
                    queue_since=self.now,remote_deadline=self.now+100)
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        d.check_receiver_stall(self.db,self.now+599)
        self.assertFalse(self.db.execute('SELECT 1 FROM i_receiver_incident').fetchone())
        for elapsed in (600,1850):
            d.check_receiver_stall(self.db,self.now+elapsed)
        self.assertEqual(self.db.execute('SELECT count(*) FROM i_receiver_incident').fetchone()[0],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.clock.return_value+=1900
        with patch.object(d,'remote_poll',return_value=None) as poll:
            d.run_flight(self.db,None,self.flight(),automatic=True)
            d.run_flight(self.db,None,self.flight(),automatic=True)
            poll.assert_called_once()
            self.assertEqual(poll.call_args.args[1]['session'],'original')
        self.assertEqual(self.flight()['id'],req['ref'])
        self.assertEqual(self.gap()['attempts'],0)

    def test_lock_wait_preserves_both_budgets_case_and_incident(self):
        req=self.repair()
        for _ in range(2):
            self.end(req,status='blocked',started=False,production_unchanged=True,
                     repair_used=True,case='c'*32,change_id='a'*40,reason='job_busy_wait_then_retry_same_case')
            req=self.next_order()
            self.assertEqual(req['i_owner']['repairs'],2)
            self.assertIn('c'*32,agent.remote_instruction(req))
        self.assertEqual(self.gap()['attempts'],3)
        d.check_receiver_stall(self.db,self.now+1801)
        d.check_receiver_stall(self.db,self.now+1810)
        self.assertEqual(self.db.execute('SELECT count(*) FROM i_receiver_incident').fetchone()[0],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_tested_revision_survives_busy_and_interrupted_followup(self):
        req=self.repair()
        self.end(req,status='wait',started=False,case='c'*32,change_id='a'*40,
                 reason_code='pending_transaction_requires_review',production_unchanged=True)
        for extra in (dict(observation_only=True,change_id='a'*40),
                      dict(confirmed_not_started=True,case=None,change_id=None)):
            req=self.next_order()
            self.end(req,status='blocked',started=False,production_unchanged=True,
                     repair_used=False,**extra)
        req=self.next_order()
        prompt=agent.remote_instruction(req)
        self.assertIn('c'*32,prompt)
        self.assertIn('a'*40,prompt)
        self.assertEqual(req['i_owner']['repairs'],2)
        self.assertEqual(self.gap()['attempts'],3)
        self.end(req,status='wait',started=False,case='d'*32,reason_code='lock_busy')
        req=self.next_order()
        self.assertEqual(req['previous']['pending_case'],'d'*32)
        self.assertNotIn('pending_revision',req['previous'])
        self.assertNotIn('a'*40,agent.remote_instruction(req))

    def test_unsettled_deployment_cannot_be_released_as_not_started(self):
        req=self.repair()
        for extra in (dict(local_update=dict(stage='deployed')),dict(deployment_pending=True),
                      dict(stage='rollback_pending'),dict(production_unchanged=False)):
            self.assertEqual(self.end(req,status='blocked',started=False,
                                      confirmed_not_started=True,**extra),'owner_audit')
        self.assertEqual(self.flight()['id'],req['ref'])
        self.assertEqual(self.gap()['attempts'],3)
        self.release.assert_not_called()

    def test_deployment_audit_keeps_original_until_source_finishes(self):
        req=self.repair()
        packet=dict(req=req,session='original',guard=True,submission_started=True,
                    request_id='r1',observed_end=self.clock.return_value,
                    result=dict(status='uncertain'),audit_needed=True)
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        refs=[]
        def check(probe,receipt,save,deadline):
            self.assertEqual(probe['phase'],'audit')
            self.assertEqual(probe['original_ref'],req['ref'])
            self.assertEqual(probe['original_session'],'original')
            refs.append(probe['ref'])
            receipt.update(session='readonly',read_finished=True)
            if len(refs)>1:
                self.assertIn('c'*32,agent.remote_instruction(probe))
            if len(refs)==3:
                return dict(self.terminal(req,True),original_ref=req['ref'],case='d'*32)
            if len(refs)==4:
                return dict(self.terminal(req,True),original_ref=req['ref'])
            answer=dict(original_ref=req['ref'],ref=probe['ref'],status='not_started',
                        reason='no active collector',evidence='process log',production_unchanged=True)
            if len(refs)==1:
                answer.update(local_update=dict(stage='deployed',case='c'*32,revision='a'*40))
            return answer
        # Exercise all four deployment inquiries inside the whole-order budget.
        with patch.object(d,'poll_remote_until',side_effect=check),patch.object(d,'REMOTE_RETRY_INTERVAL',600):
            for _ in range(3):
                d.run_flight(self.db,None,self.flight(),automatic=True)
                self.assertEqual(self.flight()['id'],req['ref'])
                self.assertEqual(self.gap()['attempts'],3)
                self.release.assert_not_called()
                self.clock.return_value+=d.REMOTE_RETRY_INTERVAL+1
            d.run_flight(self.db,None,self.flight(),automatic=True)
        self.assertEqual(len(set(refs)),4)
        self.assertEqual(self.gap()['state'],'closed')
        self.assertEqual(self.gap()['attempts'],4)
        self.release.assert_called_once()

    def test_old_stall_never_sent_but_finance_result_still_sent(self):
        with self.db:
            self.db.execute("INSERT INTO notification(id,gaps,body) VALUES('i-fault-old','[]','old')")
            self.db.execute("""INSERT INTO receipt_event(ref,event_id,request,summary,due,created,outcome)
                           VALUES('recovery-job-abc','e1','{}','整轮回补完成',0,0,'收支单已提交生成')""")
        with patch.object(d,'send_outbox') as send:
            d.notify(self.db,None,{})
            send.assert_called_once_with(self.db,{},'recovery-job-abc','整轮回补完成\n收支单已提交生成')

    def test_unknown_round_is_reported_once_with_counts_and_no_master_reads(self):
        req=self.next_order()
        self.assertIn('UNKNOWN',agent.remote_instruction(req))
        flight=self.flight()
        reply=dict(status='UNKNOWN',terminal=True,ref=req['ref'],attempts=2,code_changes=1,
                   rows_count=115,summary='70条仍待原单')
        with patch.object(d,'latest',side_effect=AssertionError('readback')):
            self.end(req,**reply)
            d.complete(self.db,None,flight,self.gap(),req,reply)
        self.assertIsNone(self.flight())
        self.assertEqual(self.gap()['state'],'blocked')
        bodies=self.db.execute('SELECT body FROM notification').fetchall()
        self.assertEqual(len(bodies),1)
        for value in ('UNKNOWN','70条仍待原单','115','2 次','1 次'):
            self.assertIn(value,bodies[0][0])
        self.assertIsNone(self.next_order())

    def test_i_ready_empty_and_unknown_remain_distinct_from_transport(self):
        for raw,expected in [('READY','completed'),('EMPTY','empty'),('UNKNOWN','failed')]:
            reply=d.i_result.normalize(dict(status=raw,round_finished=True))
            self.assertEqual(reply['status'],expected)
            self.assertTrue(d.i_result.terminal(reply))
        for raw in ('uncertain','wait','blocked'):
            reply=d.i_result.normalize(dict(status=raw,availability='UNKNOWN',round_finished=True))
            self.assertFalse(d.i_result.terminal(reply))

    def test_normalize_promotes_one_terminal_nested_backfill_run(self):
        reply = d.i_result.normalize({
            'status': 'empty', 'availability': 'EMPTY', 'started': True,
            'terminal': True, 'round_finished': True,
            'backfill_runs': [{
                'run_id': '20261228T005007_e4e3ac8f',
                'status': 'completed', 'started': True, 'terminal': True,
            }],
        })
        self.assertEqual(reply['run_id'], '20261228T005007_e4e3ac8f')
        self.assertTrue(d.i_result.terminal(reply))

    def test_normalize_promotes_one_terminal_source_detail_run(self):
        reply = d.i_result.normalize({
            'status': 'completed', 'started': True,
            'terminal': True, 'round_finished': True,
            'source_runs_detail': [{
                'run_id': '20261227T231917-a0b59eac',
                'status': 'completed', 'started': True, 'terminal': True,
            }],
        })
        self.assertEqual(reply['run_id'], '20261227T231917-a0b59eac')

    def test_normalize_does_not_guess_between_multiple_nested_runs(self):
        reply = d.i_result.normalize({
            'status': 'empty', 'availability': 'EMPTY', 'started': True,
            'terminal': True, 'round_finished': True,
            'backfill_runs': [
                {'run_id': 'run-a', 'status': 'completed', 'started': True, 'terminal': True},
                {'run_id': 'run-b', 'status': 'completed', 'started': True, 'terminal': True},
            ],
        })
        self.assertNotIn('run_id', reply)
        self.assertTrue(d.i_result.terminal(reply))

    def test_i_terminal_observation_wait_is_final_unknown(self):
        reply=d.i_result.normalize(dict(status='wait',terminal=True,round_finished=True,
                                        started=False,observation_only=True,
                                        production_unchanged=True,
                                        reason_code='deadline_expired'))
        self.assertEqual(reply['status'],'failed')
        self.assertEqual(reply['availability'],'UNKNOWN')
        self.assertTrue(d.i_result.terminal(reply))

    def test_expired_terminal_observation_releases_tracking_slot(self):
        req=self.next_order()
        flight=self.flight()
        receipt=json.loads(flight['receipt'])
        receipt['req']['task_deadline']=self.now-1
        receipt['req']['episode_until']=self.now-1
        receipt.update(task_expired=self.now-1,audit_needed=True,observed_end=self.now-2,
                       result=dict(ref=req['ref'],status='wait',terminal=True,
                                   round_finished=True,started=False,
                                   observation_only=True,production_unchanged=True,
                                   reason_code='deadline_expired'))
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=? WHERE id=?',
                            (json.dumps(receipt,ensure_ascii=False),flight['id']))
        d.run_flight(self.db,None,self.flight(),automatic=True)
        self.assertIsNone(self.flight())
        self.assertEqual(self.gap()['state'],'blocked')

    def test_i_partial_collection_reports_actual_unmatched_count(self):
        req=self.repair()
        self.end(req,status='failed',ledger_state='UNKNOWN',terminal=True,round_finished=True,
                 ledger_reason='attribution_incomplete=70/115',started=True,run_id='finished',
                 repair_used=True,change_id='a'*40,local_update={'stage':'rolled_back'})
        body=self.db.execute('SELECT body FROM notification').fetchone()[0]
        for text in ('UNKNOWN','115 条中有 70 条','代码已回退'):
            self.assertIn(text,body)
        self.assertNotIn('还没说明具体原因',body)

    def test_prior_day_legacy_notice_does_not_suppress_current_round(self):
        with self.db:
            self.db.execute("INSERT INTO notification(id,gaps,body,tried,receipt) VALUES('old','[]','old',?,'ok')",
                            (self.now-86400,))
            self.db.execute("UPDATE gap SET notified='old' WHERE ledger=52")
        req=self.next_order()
        self.end(req,status='READY',round_finished=True,ref=req['ref'],run_id='current',started=True)
        self.assertNotEqual(self.gap()['notified'],'old')
        self.assertIn('READY',self.db.execute("SELECT body FROM notification WHERE id!='old'").fetchone()[0])

    def test_only_single_attempt_failed_no_final_message(self):
        req=self.next_order()
        self.end(req,status='failed',availability='UNKNOWN',terminal=True,round_finished=False,
                 run_id='one',started=True,repair_used=False)
        self.assertEqual(self.gap()['attempts'],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertEqual(self.next_order()['phase'],'execute')

    def test_delivery_wait_releases_inquiry_only(self):
        req=self.next_order()
        req.update(phase='delivery_audit',delivery=dict(ref='original',original_runner_terminal=True))
        self.end(req,status='wait',original_ref='original',ref=req['ref'])
        self.assertIsNone(self.flight())
        self.assertEqual(self.db.execute('SELECT status FROM delivery_followup').fetchone()[0],'ready')
        self.assertEqual(self.gap()['attempts'],0)
        self.release.assert_not_called()
        d.check_receiver_stall(self.db,self.now+1801)
        self.assertEqual(self.db.execute('SELECT count(*) FROM i_receiver_incident').fetchone()[0],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_i_admission_wait_and_clear(self):
        gap=self.gap()
        with self.db:
            d.i_watchdog.admission(self.db,gap['id'],True,self.now)
        d.check_receiver_stall(self.db,self.now+1799)
        self.assertFalse(self.db.execute('SELECT 1 FROM i_receiver_incident').fetchone())
        d.check_receiver_stall(self.db,self.now+1800)
        self.assertEqual(self.db.execute('SELECT count(*) FROM i_receiver_incident').fetchone()[0],1)
        with self.db:
            d.i_watchdog.admission(self.db,gap['id'],False,self.now+1810)
        d.check_receiver_stall(self.db,self.now+1810)
        self.assertFalse(self.db.execute('SELECT 1 FROM i_receiver_incident').fetchone())
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_i_missing_executor_only_when_no_session(self):
        req=self.next_order()
        req.pop('automatic_report_day',None)
        with (patch.object(agent,'remote_target',return_value=('rpa-I-project',{})),
              patch.object(agent,'StdioLink') as client,patch.object(agent,'require_online_peer')):
            client.return_value.tool.return_value=dict(id='r',status='failed',is_error=True,
                result=dict(outcome='executor_error',reason='FileNotFoundError'))
            answer=agent.remote_poll(req,{},lambda r:None)
            self.assertTrue(answer['confirmed_not_started'])
            self.assertEqual(agent.remote_poll(req,{'session':'active'},lambda r:None)['status'],'uncertain')
            self.end(req,**answer)
            self.assertEqual(self.gap()['attempts'],0)
            self.assertIsNone(self.flight())

    def test_unstructured_reply_requests_one_restatement_only(self):
        req=self.next_order()
        receipt={'session':'original'}
        with (patch.object(agent,'remote_target',return_value=('rpa-I-project',{})),
              patch.object(agent,'StdioLink') as client):
            peer=client.return_value
            peer.tool.return_value=dict(result=dict(status='idle',queued=0,turns=1,
                                        last_result=dict(result='格式不完整')))
            self.assertIsNone(agent.remote_poll(req,receipt,lambda r:None))
            self.assertEqual(peer.tool.call_args.args[0],'send_message')
            self.assertIn('禁止重新执行',peer.tool.call_args.kwargs['text'])
            peer.tool.return_value['result']['turns']=2
            self.assertEqual(agent.remote_poll(req,receipt,lambda r:None)['status'],'uncertain')
            self.assertEqual([x.args[0] for x in peer.tool.call_args_list],['read_session','send_message','read_session'])
