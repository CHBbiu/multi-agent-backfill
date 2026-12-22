import json
import unittest
from unittest.mock import Mock, patch

import test_automatic_dispatch as fixtures
import unknown_agent as agent
import unknown_dispatch as dispatch


class DirectRepair(unittest.TestCase):
    observe = fixtures.AutomaticDispatch.observe

    def setUp(self):
        fixtures.AutomaticDispatch.setUp(self)
        self.row = dict(self.row, id=52, source_type='rpa_H')
        self.observe(self.row)
        self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=51")
        self.db.commit()
        self.enterContext(patch.object(agent, 'config', return_value={'git_repair_sources':['rpa_H']}))
        self.enterContext(patch.object(dispatch, 'latest', return_value=self.row))
        self.enterContext(patch.object(dispatch, 'release'))
        self.clock = self.enterContext(patch.object(dispatch.time, 'time', return_value=self.now))
        self.plan = dict(table='detail', database='d_root_project_mid_db_test', account_column='store',
                         account_value='Shop A', date_column='day', entry='run', locking='lock')
        self.proof = dict(file='collector.py', limitation='字段已改名', test='原始样本')

    def gap(self):
        return self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()

    def next_request(self):
        self.clock.return_value = max(self.clock.return_value, self.gap()['due'] + 1)
        dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch WHERE gap_id=?',(self.gap()['id'],)).fetchone()
        return json.loads(flight['receipt'])['req'] if flight else None

    def finish(self,req,result):
        return dispatch.complete(self.db,None,{'id':req['ref']},self.gap(),req,result)

    def start_repair(self):
        self.db.execute('UPDATE gap SET attempts=1 WHERE ledger=52')
        req = agent.request(self.row,'execute','original',{'plan':self.plan})
        self.finish(req,dict(status='failed',started=True,terminal=True,run_id='first',
                             reason_code='collector_defect',defect_evidence=self.proof))
        return self.next_request()

    def test_owner_repairs_and_runs_without_patch_round_trip(self):
        req = self.start_repair()
        self.assertEqual(req['phase'],'repair')
        self.assertNotIn('git_repair_required',req)
        message = agent.remote_instruction(req)
        self.assertIn('无需主控批准',message)
        for phrase in ('git-repair/v1','previous.patch','不得在执行回合编辑文件','其他阶段禁止修改'):
            self.assertNotIn(phrase,message)
        self.assertEqual(self.gap()['attempts'],2)
        self.row.update(state='READY',reported_at='2026-12-09 10:20:00',rows_count=3)
        with patch.object(dispatch,'verify',return_value=True) as verify:
            self.finish(req,dict(status='completed',started=True,terminal=True,run_id='repaired',
                                 full_scope_verified=True,plan=self.plan,change_id='fix1'))
        verify.assert_not_called()
        self.assertEqual((self.gap()['state'],self.gap()['attempts']),('closed',3))

    def test_first_turn_runs_without_proposal_or_controller_approval(self):
        req=self.next_request()
        self.assertEqual(req['phase'],'execute')
        self.assertEqual(req['h_owner'],dict(ordinary=3,repairs=2,repair_paused=False))
        self.assertNotIn('plan',req['previous'])
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        with patch.object(dispatch,'held',return_value=True),patch.object(dispatch,'lookup',side_effect=AssertionError('lookup')),\
                patch.object(dispatch,'plan_ok',side_effect=AssertionError('preapproval')),\
                patch.object(dispatch,'review_failed_case',side_effect=AssertionError('review')),\
                patch.object(dispatch,'poll_remote_until',return_value={'status':'wait','started':False}) as send:
            dispatch.run_flight(self.db,None,flight,automatic=True)
        send.assert_called_once()
        self.assertEqual(self.gap()['attempts'],0)
        self.assertEqual(self.gap()['state'],'waiting')

    def test_minimal_post_run_receipt_validates_actual_count(self):
        req=self.next_request()
        plan={k:v for k,v in self.plan.items() if k not in ('entry','locking')}
        self.row.update(state='READY',reported_at='2026-12-09 10:20:00',rows_count=3)
        answer=dict(status='completed',started=True,terminal=True,run_id='first',
                    repair_used=False,full_scope_verified=True,plan=plan)
        schema=[{'schema_name':plan['database']}]
        with patch.object(dispatch,'query',side_effect=[schema,[{},{}],schema,[{},{}]]),\
                patch.object(dispatch,'one',side_effect=[{'n':2},{'n':3}]) as read:
            self.assertFalse(dispatch.verify(None,self.row,dict(plan,business_day='2026-12-01'),answer))
            self.assertFalse(dispatch.verify(None,self.row,plan,answer))
            self.finish(req,answer)
        self.assertEqual(read.call_args.args[2][0],'Shop A')
        self.assertEqual((self.gap()['state'],self.gap()['attempts']),('closed',1))

    def test_two_repair_runs_one_revision_no_early_failure_notice(self):
        for i in (1,2):
            req=self.next_request()
            self.finish(req,dict(status='failed',started=True,terminal=True,run_id=str(i),
                                 repair_used=True,change_id='same'))
        self.assertEqual(dispatch.notice_history(self.db,[self.gap()])[0]['code_changes'],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM gap g WHERE '+dispatch.FINAL_FAILURE).fetchone())
        self.assertEqual(self.next_request()['h_owner'],dict(ordinary=3,repairs=0,repair_paused=False))

    def test_channel_retries_without_operator_approval(self):
        self.finish(self.next_request(),dict(status='blocked',started=False,failure_kind='channel'))
        self.assertEqual(self.gap()['state'],'waiting')
        self.assertEqual(self.next_request()['h_owner']['ordinary'],3)

    def test_native_attribution_retains_pause_and_scope(self):
        self.row.update(reason='ATTRIBUTION_INCOMPLETE: missing',table_name='taobao_affiliate_order_detail',
                        job_code='taobao-affiliate-order-daily')
        self.db.execute('UPDATE gap SET tbl=?,identity=?,payload=? WHERE ledger=52',
                        (self.row['table_name'],dispatch.identity(self.row),json.dumps(self.row,default=str)))
        self.db.commit()
        req=self.next_request()
        self.assertEqual(req['h_owner']['repairs'],0)
        self.assertEqual(json.loads(agent.remote_instruction(req))['action'],'execute')
        self.assertEqual(req['previous']['plan']['account_value'],'Shop A')

    def test_another_request_cannot_close_this_one(self):
        req=self.next_request()
        self.row.update(state='READY',reported_at='2026-12-09 10:20:00',rows_count=3)
        outcome=self.finish(req,dict(status='completed',started=True,terminal=True,run_id='done',ref='different'))
        self.assertEqual(outcome,'owner_audit')
        self.assertEqual(self.gap()['state'],'uncertain')

    def test_failed_edit_does_not_require_file_approval(self):
        req=self.start_repair()
        outcome=self.finish(req,dict(status='failed',started=True,terminal=True,run_id='repair',
                                     repair_used=True,change_id='a'))
        self.assertIsNone(outcome)
        self.assertEqual(self.gap()['state'],'waiting')
        self.assertEqual(self.next_request()['h_owner']['repairs'],1)

    def test_unresolved_conflict_keeps_reservation(self):
        req=self.start_repair()
        outcome=self.finish(req,dict(status='failed',started=True,terminal=True,run_id='repair',
                                     restore_verified=False))
        self.assertEqual(outcome,'owner_audit')
        self.assertEqual(self.gap()['state'],'uncertain')
        self.assertNotIn('无需主控批准',agent.instruction(dict(req,phase='audit',original_ref=req['ref'])))

    def test_attribution_is_still_paused(self):
        self.row['reason']='非达播订单未归属'
        req=self.start_repair()
        self.assertEqual(req['h_owner'],dict(ordinary=1,repairs=0,repair_paused=True))
        self.finish(req,dict(status='failed',started=True,terminal=True,run_id='third'))
        self.assertIsNone(self.next_request())
        self.assertEqual(self.gap()['state'],'blocked')
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_personal_verification_ends_third_attempt_without_fake_repair(self):
        self.row.update(reason='淘宝 x5sec 滑块',table_name='heat_wave_engine_tcp_estimated_order_detail')
        self.db.execute('UPDATE gap SET tbl=?,identity=?,payload=? WHERE ledger=52',
                        (self.row['table_name'],dispatch.identity(self.row),json.dumps(self.row,default=str)))
        req=self.start_repair()
        self.assertIn('禁止自动解验证码',agent.instruction(req))
        self.finish(req,dict(status='wait',started=False,reason='需要本人验证'))
        self.assertEqual((self.gap()['state'],self.gap()['attempts']),('blocked',3))
        self.assertIsNone(self.next_request())
        self.assertEqual(dispatch.notice_history(self.db,[self.gap()])[0]['code_changes'],0)

    def test_three_platform_failures_one_final_notice_and_no_double_count(self):
        for i,reason in enumerate(('滑块未通过','登录失效','平台限制访问频率'),1):
            req=self.next_request()
            answer=dict(status='wait',started=False,reason=reason)
            self.finish(req,answer)
            self.finish(req,answer)
            self.assertEqual(self.gap()['attempts'],i)
            if i<3:
                self.assertGreaterEqual(self.gap()['due']-self.clock.return_value,1800)
                self.assertFalse(self.db.execute('SELECT 1 FROM gap g WHERE '+dispatch.FINAL_FAILURE).fetchone())
        self.assertIsNone(self.next_request())
        self.clock.return_value+=90
        with (patch.object(dispatch,'query',return_value=[self.row]),
              patch.object(dispatch,'message_rows',side_effect=lambda _,g:g),
              patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"om_final"}')) as send):
            for _ in range(2):
                dispatch.notify(self.db,None,dict(lark_node='node',lark_entry='cli',recipient='test'))
            send.assert_called_once()
            text=self.db.execute('SELECT body FROM notification').fetchone()[0]
            for phrase in ('启动前被平台拦截','访问频率','回补：3 次','代码修改：已确认 0 次'):
                self.assertIn(phrase,text)

    def test_real_run_and_preflight_do_not_double_book(self):
        self.finish(self.next_request(),dict(status='wait',started=True,terminal=True,run_id='abc',
                                              reason_code='login_required'))
        self.assertEqual(self.gap()['attempts'],1)
        self.assertEqual(dispatch.notice_history(self.db,[self.gap()])[0]['access_before_start'],0)
        self.assertEqual(self.next_request()['h_owner']['ordinary'],2)

    def test_outbox_survives_midnight_and_malformed_reply_with_same_key(self):
        for _ in range(3):
            self.finish(self.next_request(),dict(status='blocked',started=False,access_failure='login'))
        self.clock.return_value+=86400
        with (patch.object(dispatch,'query',return_value=[self.row]),
              patch.object(dispatch,'message_rows',side_effect=lambda _,g:g),
              patch.object(dispatch.subprocess,'run',side_effect=[Mock(returncode=0,stdout='truncated'),
                         Mock(returncode=0,stdout='{"message_id":"om_final"}')]) as send):
            for _ in range(3):
                dispatch.notify(self.db,None,dict(lark_node='node',lark_entry='cli',recipient='test'))
                self.clock.return_value+=61
            self.assertEqual(send.call_count,2)
            self.assertEqual(send.call_args_list[0],send.call_args_list[1])
            self.assertEqual(self.db.execute('SELECT receipt FROM notification').fetchone()[0],'om_final')

    def test_just_polling_or_waiting_for_a_lock_never_spends_budget(self):
        for answer in (dict(observation_only=True,reason='仍需本人验证'),
                       dict(reason_code='production_busy',reason='登录失效，原作业忙'),
                       dict(reason='等待锁'),dict(reason='Agent quota rate limit',failure_kind='quota')):
            self.finish(self.next_request(),dict(answer,status='wait',started=False))
            self.assertEqual(self.gap()['attempts'],0)

    def test_verified_schedule_wait_gets_first_window_without_spending_a_run(self):
        from datetime import datetime,timezone
        stamp=lambda n: datetime.fromtimestamp(self.now+n,timezone.utc).isoformat()
        req=self.next_request()
        self.finish(req,dict(status='wait',started=False,observation_only=True,
            reason_code='scheduled_resource_conflict',until=stamp(450),
            next_window=dict(start=stamp(450),end=stamp(1450),required_seconds=600),
            evidence='桌面释放后有1000秒，取锁到释放最多600秒'))
        self.assertEqual(self.gap()['due'],self.now+450)
        self.assertEqual(self.gap()['attempts'],0)
        self.assertIn('next_window',agent.instruction(req))

    def test_no_late_repair_after_exhausted_login_failures(self):
        for _ in range(3):
            self.finish(self.next_request(),dict(status='blocked',started=False,reason_code='login_expired'))
        self.row.update(reported_at='2026-12-10 10:00:00')
        self.clock.return_value+=86400
        self.observe(self.row)
        self.assertIsNone(self.next_request())
        self.assertEqual(self.gap()['attempts'],3)

    def test_finished_inconclusive_inquiry_refreshes_only_read_only_session(self):
        req=self.next_request()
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
            return dict(ref=probe['ref'],status='wait',original_ref=req['ref'])
        with patch.object(dispatch,'poll_remote_until',side_effect=check):
            for _ in range(2):
                dispatch.run_flight(self.db,None,self.db.execute('SELECT * FROM dispatch').fetchone(),automatic=True)
                self.clock.return_value+=dispatch.REMOTE_RETRY_INTERVAL+1
        self.assertEqual(len(set(reads)),2)
        self.assertEqual(self.gap()['attempts'],0)
        self.assertEqual(self.db.execute('SELECT id FROM dispatch').fetchone()[0],req['ref'])

    def test_rollback_keeps_used_rounds(self):
        req=self.start_repair()
        for n in (1,2):
            self.assertTrue(req['h_direct_repair'])
            self.finish(req,dict(status='failed',started=True,terminal=True,run_id='run'+str(n),
                                 inplace_fix=True,modified_files=['collector.py'],backup_root='backup'+str(n),
                                 file_manifest={'collector.py':{'before_sha256':'a'*64,'after_sha256':'b'*64}},
                                 restore_verified=True,restored_sha256={'collector.py':'a'*64}))
            self.assertEqual(self.gap()['attempts'],2+n)
            req=self.next_request()
        self.assertEqual(req['h_owner'],dict(ordinary=1,repairs=0,repair_paused=False))
        self.finish(req,dict(status='failed',started=True,terminal=True,run_id='last'))
        self.assertTrue(self.db.execute('SELECT 1 FROM gap g WHERE '+dispatch.FINAL_FAILURE).fetchone())
        req=self.next_request()
        self.assertIsNone(req)
        self.assertEqual(self.gap()['state'],'blocked')

    def test_completed_execution_never_waits_for_ledger(self):
        req=self.start_repair()
        result=dict(status='completed',started=True,terminal=True,run_id='done',
                    inplace_fix=True,modified_files=['collector.py'])
        self.assertIsNone(dispatch.complete(self.db,None,{'id':req['ref']},self.gap(),req,result,
                                            verify_until=self.clock.return_value+10))
        self.assertEqual(self.gap()['state'],'closed')
        self.assertIsNone(self.next_request())
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch').fetchone()[0],0)
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],1)

    def test_recovery_during_wait_uses_read_only_receipt_once(self):
        req=self.next_request()
        self.finish(req,dict(status='wait',started=False,reason='等待登录'))
        self.row.update(state='READY',reported_at='2026-12-09 10:20:00',rows_count=3)
        self.observe(self.row)
        self.assertEqual(self.gap()['state'],'recovered')
        dispatch.enqueue_h_recovery(self.db,self.now)
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        audit=json.loads(flight['receipt'])['req']
        self.assertEqual(audit['phase'],'delivery_audit')
        self.assertIn('仅只读',agent.instruction(audit))
        self.clock.return_value+=600
        with patch.object(dispatch,'verify',return_value=True):
            self.finish(audit,dict(status='audited',original_ref=req['ref'],ledger_id=52,quiescent=True,
                        evidence='official receipt',plan=self.plan,full_scope_verified=True,
                        runs=[dict(run_id='ext',phase='execute',status='completed',ended_at='2026-12-09T10:20:00+08:00')]))
            self.assertEqual((self.gap()['state'],self.gap()['attempts']),('closed',1))
            dispatch.enqueue_h_recovery(self.db,self.now)
            self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
            with patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"om_test"}')) as send:
                for _ in range(2):
                    dispatch.notify(self.db,None,dict(lark_node='node',lark_entry='cli',recipient='test'))
                send.assert_called_once()
