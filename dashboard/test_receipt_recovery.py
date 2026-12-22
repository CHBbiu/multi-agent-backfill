import json
import unittest
from unittest.mock import Mock, patch

import unknown_agent as agent
import unknown_dispatch as dispatch


class ReceiptRecoveryTests(unittest.TestCase):
    def test_no_credential_evidence_is_not_a_password_failure(self):
        from executor_policy import credentials
        reason='浏览器超时。未发现账号密码不匹配、验证码或限流证据。'
        self.assertFalse(credentials(dict(reason=reason)))
        self.assertTrue(credentials(dict(reason=reason,reason_code='invalid_credentials')))
        self.assertTrue(credentials(dict(reason='未发现下载文件。平台提示账号密码不匹配')))
        self.assertTrue(credentials(dict(reason=reason+'随后提示密码错误')))

    def test_login_timeout_without_a_platform_error_stays_retryable(self):
        from executor_policy import credentials
        reason='原程序已提交账号密码，登录后60秒内未跳转至拼多多商家后台。未发现平台明确提示账号或密码不匹配。'
        def check(text,code='login_timeout'):
            return credentials(dict(status='failed',reason=text,reason_code=code))
        self.assertFalse(check(reason))
        self.assertFalse(check('未见平台提示“账号或密码不匹配”'))
        self.assertTrue(check(reason,'invalid_credentials'))
        self.assertTrue(check(reason+'随后平台提示密码错误。'))
        self.assertTrue(check('未发现登录成功。平台明确提示账号或密码不匹配。'))

    def test_c_nested_exited_browser_must_prove_no_export_or_writer(self):
        scope=dict(table='pdd_product_promotion_daily_data',account_name='shop [1]',business_day='2026-12-16',ledger_id=5)
        req=dict(source='rpa_C',phase='execute',ref='r',scope=scope,i_owner=True,reason='run_id='+'a'*32+';login')
        receipt=dict(receiver='rpa_C',request_id='q',session='s',execution_watch=dict(session='s',ref='r',turn=1))
        proc=dict(status='exited',exit_code=1,business_lock_released=True,remaining_target_process=False)
        proof=dict(table=scope['table'],account=scope['account_name'],business_day=scope['business_day'],
                   source_receipt='UNKNOWN',ledger_state='UNKNOWN')
        result=dict(ref='r',source_type='rpa_C',ledger_id=5,process=proc,evidence=proof,terminal=True,
                    round_finished=False,started=True,status='failed',availability='UNKNOWN',attempts=1,
                    reason_code='browser_timeout',run_id='b'*32,scheduled_run_id='a'*32,repair_used=False,
                    code_changes=0,export_submitted=False,business_rows_written=0,deployed=False)
        def read(**delta):
            info=dict(last_result=dict(is_error=True,exit_code=0,result='Reconnecting...'),status='idle',
                      queued=0,session_id='s',turns=1,events=[dict(role='assistant',text=json.dumps(dict(result,**delta)))])
            return agent.c_ended_failure(req,receipt,info)
        self.assertEqual(read(),result)
        for change in [dict(export_submitted=True),dict(process=dict(proc,remaining_target_process=True)),
                       dict(process=dict(proc,business_lock_released=False)),dict(pending_write=True),
                       dict(evidence=dict(proof,account='other')),dict(evidence=dict(proof,table='other')),
                       dict(scheduled_run_id='c'*32),dict(run_id='a'*32),dict(code_changes=1)]:
            self.assertIsNone(read(**change))

        scope['job_code']='pdd_promotion.abc'
        flat=dict(scope,process=None,process_exited=True,lock_released=True,exit_code=1,
                  reason_code='timeout',rows_count=0,activity='backfill',
                  evidence=dict(ledger_state='UNKNOWN',source_table_rows=0,download_file_found=False,
                                source_receipt='执行js超时'))
        self.assertEqual(read(**flat),dict(result,**flat))
        for change in [dict(process_exited=False),dict(lock_released=False),dict(export_submitted=True),
                       dict(pending_write=True),dict(account_name='other'),dict(job_code='other'),
                       dict(evidence=dict(flat['evidence'],download_file_found=True))]:
            self.assertIsNone(read(**dict(flat,**change)))

    def test_c_pdd_uses_deployed_account_before_opening_login(self):
        req=dict(source='rpa_C',phase='execute',period_type='day',i_owner={'ordinary':2},
                 scope=dict(job_code='pdd_promotion.123',table='pdd_star_shop_promotion_daily_data'))
        for table in ('pdd_product_promotion_daily_data','pdd_star_shop_promotion_daily_data',
                      'pdd_goods_managed_promotion_daily_data'):
            msg=agent.c_owner.instruction(dict(req,scope=dict(req['scope'],table=table)))
            for token in ('D_COLLECTOR_DATA_DIR','D_COLLECTOR_CONFIG_DIR','D_COLLECTOR_PDD_ACCOUNTS',
                          'find_pdd_account','已提交账号密码','禁止记录凭据'):
                self.assertIn(token,msg)
        for delta in (dict(phase='audit'),dict(source='rpa_G'),
                      dict(scope=dict(job_code='other',table='other'))):
            self.assertNotIn('D_COLLECTOR_PDD_ACCOUNTS',agent.c_owner.instruction(dict(req,**delta)))

    def test_only_c_single_product_gets_original_entry(self):
        req=dict(source='rpa_C',phase='execute',period_type='day',i_owner={'ordinary':2},
                 scope=dict(job_code='pdd_promotion.123',table='pdd_product_promotion_daily_data'))
        self.assertIn('collector_center.executor.execute_task',agent.c_owner.instruction(req))
        for change in [dict(phase='audit'),dict(phase='repair'),dict(source='rpa_G'),
                       dict(last_receipt={'scheduled_export_pending':True}),
                       dict(scope=dict(req['scope'],table='pdd_star_shop_promotion_daily_data'))]:
            self.assertNotIn('collector_center.executor.execute_task',agent.c_owner.instruction(dict(req,**change)))

    def test_archived_us_snapshots_are_verified_before_closing_the_date(self):
        import h_owner
        for key in ['target_invitation_detail','sample_progress']:
            req=dict(source='rpa_D',phase='execute',period_type='day',ref='a',h_owner={'ordinary':2},
                     scope=dict(job_code='voyage:tiktok_us_'+key.removesuffix('_detail'),
                                table='ttus_wis_'+key+'_record',account_id=7495333522684546038,
                                account_name='WIS US Store'))
            self.assertIn('最后完整快照',h_owner.instruction(req))
            self.assertNotIn('最后完整快照',h_owner.instruction(dict(req,phase='audit',original_ref='x')))
            req['scope']['account_id']=8
            self.assertNotIn('最后完整快照',h_owner.instruction(req))

    def test_c_finished_review_permits_one_new_original_read(self):
        req=dict(source='rpa_C',phase='execute',ref='orig',i_owner={'ordinary':3})
        review=dict(receiver='rpa_C',session='check',request_id='id2',ref='audit1',
                    read_finished=True,observed_end=20,execution_watch=dict(session='check',ref='audit1'))
        packet=dict(session='src',request_id='id1',receiver='rpa_C',observed_end=10,
                    execution_watch=dict(session='src',ref='orig'),audit_needed=True,
                    result=dict(status='uncertain',reason='来源会话未返回有效终态'),
                    idle_failure=dict(ref='orig',session='src',reads=2))
        with patch.object(dispatch,'remote_poll',return_value=None) as poll:
            for bad in [{},dict(review,read_finished=False),dict(review,ref='other'),dict(review,session='src')]:
                dispatch.recover_original_receipt(req,dict(packet,last_i_audit=bad),Mock())
            poll.assert_not_called()
            packet['last_i_audit']=review
            dispatch.recover_original_receipt(req,packet,Mock())
            packet.pop('next_receipt_read',None)
            dispatch.recover_original_receipt(req,json.loads(json.dumps(packet)),Mock())
            self.assertEqual(poll.call_count,1)
            self.assertTrue(packet['audit_needed'])

    def test_c_unchanged_idle_expired_reads_back_off_without_resubmit(self):
        req=dict(source='rpa_C',phase='execute',ref='orig',task_deadline=100)
        packet=dict(session='src',request_id='request',observed_end=95,
                    idle_failure=dict(ref='orig',session='src',reads=2))
        with patch.object(dispatch.time,'time',return_value=200), patch.object(dispatch,'remote_poll') as read:
            dispatch.poll_remote_until(req,packet,Mock(),100)
            self.assertEqual(packet['next_task_read'],800)
            packet['idle_failure']['ref']='other'
            packet.pop('next_task_read')
            dispatch.poll_remote_until(req,packet,Mock(),100)
            self.assertEqual(packet['next_task_read'],210)
            self.assertEqual(read.call_count,2)

    def test_c_empty_reconnect_needs_export_and_scope(self):
        scope=dict(ledger_id=1,table='daily',business_day='2026-12-16',account_name='店 [123]')
        req=dict(source='rpa_C',phase='execute',ref='r',scope=scope,i_owner={'ordinary':3})
        result=dict(ref='r',account_key='123',account_name='店',business_day=scope['business_day'],
                    ledger_id=1,source_type='rpa_C',status='empty',availability='EMPTY',rows_count=0,
                    started=True,terminal=True,round_finished=True,repair_used=False,run_id='run',
                    process=dict(status='exited',exit_code=0,business_lock_released=True),
                    evidence=dict(ledger_after='EMPTY',source_receipt_sent=True,detail_rows=0,
                                  source_receipt='verified_header_only_platform_export',
                                  header_count=29,export_sha256='a'*64),plan={'table':'daily'},code_changes=0)
        receipt=dict(receiver='rpa_C',session='s',request_id='q',execution_watch=dict(session='s',ref='r',turn=1))
        def check(**delta):
            info=dict(session_id='s',status='idle',turns=1,queued=0,last_result=dict(
                result='Reconnecting... 1/5',is_error=True,exit_code=0),
                events=[dict(role='assistant',text=json.dumps(dict(result,**delta)))])
            return agent.c_success_after_reconnect(req,receipt,info)
        self.assertEqual(check(),result)
        for delta in [dict(evidence={}),dict(evidence=dict(result['evidence'],detail_rows=2)),
                      dict(process={}),dict(account_key='other'),dict(rows_count=1),dict(availability='UNKNOWN')]:
            self.assertIsNone(check(**delta))

    def test_c_official_export_wait_reconnect_requires_same_scope_and_ended_job(self):
        scope=dict(ledger_id=42,table='daily',account_name='店 [a]',business_day='2026-12-15')
        req=dict(source='rpa_C',phase='execute',ref='x',scope=scope,i_owner={'ordinary':3},
                 baseline_reported='2026-12-17 07:47:53.182000',automatic_report_day='2026-12-17')
        ev=dict(table='daily',account_key='a',account_verified=True,business_day='2026-12-15',
                automatic_report_day='2026-12-17',reported_at='2026-12-17T07:47:53.182000+08:00',
                ledger_state='UNKNOWN',source_receipt='UNKNOWN',scheduled_run_status='failed',
                scheduled_run_finished_at='2026-12-17T07:58:33+08:00',backfill_process_found=False,
                new_export_submitted=False)
        answer=dict(ref='x',ledger_id=42,source_type='rpa_C',status='wait',availability='UNKNOWN',
                    started=False,production_unchanged=True,repair_used=False,deployed=False,code_changes=0,
                    rows_written=0,attempts=0,observation_only=True,scheduled_export_pending=True,
                    scheduled_run_id='f'*32,evidence=ev)
        receipt=dict(receiver='rpa_C',session='s',request_id='q',execution_watch=dict(session='s',ref='x',turn=2))
        info=dict(session_id='s',status='idle',turns=2,queued=0,last_result=dict(
            result='Reconnecting... 3/5',is_error=True,exit_code=0),
            events=[dict(role='assistant',text=json.dumps(answer))])
        self.assertEqual(agent.c_lock_wait_after_reconnect(req,receipt,info),answer)
        shop=dict(req,scope=dict(scope,job_code='alimama_reports.x',table='alimama_universal_campaign_data'),
                  reason='run_id='+answer['scheduled_run_id']+';timeout')
        proof=dict(ev,table=shop['scope']['table'],account_name='店',scheduled_status='failed',
                   scheduled_finished_at=ev['scheduled_run_finished_at'],export_generated=True,
                   download_confirmed=False,observed_rows=0,writes=False,deployed=False)
        for k in ('scheduled_run_status','account_verified','scheduled_run_finished_at','backfill_process_found',
                  'new_export_submitted'):
            proof.pop(k)
        resp=dict(answer,activity='review_only',reason_code='scheduled_export_pending',evidence=proof)
        for k in ('deployed','rows_written'):
            resp.pop(k)
        self.assertTrue(agent.c_owner.scheduled_wait_after_reconnect(shop,resp))
        for delta in (dict(account_name='other'),dict(writes=True),dict(download_confirmed=True),
                      dict(deployment_pending=True),dict(active_backfill_process=True)):
            self.assertIsNone(agent.c_owner.scheduled_wait_after_reconnect(shop,dict(resp,evidence=dict(proof,**delta))))
        self.assertIsNone(agent.c_owner.scheduled_wait_after_reconnect(shop,dict(resp,scheduled_run_id='a'*32)))
        self.assertIsNone(agent.c_lock_wait_after_reconnect(req,receipt,dict(info,turns=1)))
        pdd=dict(req,scope=dict(scope,job_code='pdd_promotion.test',table='pdd_product_promotion_daily_data',
                                account_name='店 [123]'))
        proof=dict(business_day=scope['business_day'],account_name='店',mall_id='123',target_table_rows=0,
                   download_directory='d',latest_download_business_day='2026-12-14',scheduled_status='failed',
                   scheduled_finished_at='2026-12-17T07:58:33+08:00',reported_at=ev['reported_at'],
                   ledger_state='UNKNOWN',source_receipt='UNKNOWN')
        self.assertTrue(agent.c_owner.scheduled_wait_after_reconnect(pdd,dict(answer,evidence=proof)))
        for delta in (dict(mall_id='124'),dict(target_table_rows=2),dict(scheduled_status='running'),
                      dict(new_export_submitted=True),dict(latest_download_business_day='2026-12-15')):
            self.assertIsNone(agent.c_owner.scheduled_wait_after_reconnect(pdd,dict(answer,evidence=dict(proof,**delta))))
        for delta in [dict(account_key='b'),dict(new_export_submitted=True),dict(backfill_process_found=True),
                      dict(reported_at='2026-12-17T07:47:53+08:00'),dict(table='other')]:
            self.assertIsNone(agent.c_owner.scheduled_wait_after_reconnect(req,dict(answer,evidence=dict(ev,**delta))))

    def test_finished_scheduled_export_is_not_an_inflight_backfill(self):
        scope=dict(ledger_id=42,business_day='2026-12-16',account_name='shop',table='daily')
        req=dict(source='rpa_C',phase='execute',ref='r',i_owner={'ordinary':3},scope=scope,period_type='day')
        receipt=dict(session='s',receiver='rpa_C',request_id='req',
                     source_turn=dict(peer='rpa_C',session_id='s',turns=1))
        result=dict(scope,ref='r',status='uncertain',source_type='rpa_C',availability='UNKNOWN',
                    scheduled_run_id='a'*32,started=False,observation_only=True,production_unchanged=True,
                    attempts=0,code_changes=0,repair_used=False,evidence=['download timed out'],
                    process_status='原作业已失败结束，本次未启动采集进程',write_status='未写入',deployment_status='未部署')
        decide=agent.c_owner.scheduled_observation
        wait=decide(req,receipt,result)
        self.assertEqual((wait['status'],wait['source_status'],wait['availability']),('wait','uncertain','UNKNOWN'))
        self.assertTrue(wait['scheduled_export_pending'])
        for delta in (dict(run_id='run'),dict(started=True),dict(ledger_id=43),dict(account_name='other'),
                      dict(ref='other'),dict(production_unchanged=None),dict(process_status='running'),
                      dict(deployment_pending=True),dict(submitted=True),dict(evidence=[]),dict(scheduled_run_id=None)):
            self.assertEqual(decide(req,receipt,dict(result,**delta))['status'],'uncertain')
        for delta in (dict(audit_needed=True),dict(audit={'session':'x'}),dict(session='other')):
            self.assertIs(decide(req,dict(receipt,**delta),result),result)
        for delta in (dict(source='rpa_G'),dict(phase='repair'),dict(previous={'result':wait})):
            self.assertIs(decide(dict(req,**delta),receipt,result),result)

    def test_manual_review_takeover_cannot_run_production(self):
        req=dict(source='rpa_C',phase='audit',i_owner={'ordinary':3},original_receiver='rpa_C',
                 original_session='s',original_ref='r',verified_review_for='r',
                 last_receipt=dict(started=False,production_unchanged=True,observation_only=True))
        model=agent.c_owner.review_model(req,'rpa_C')['model']
        self.assertEqual(model,'GLM-5.3-Flash-B')
        self.assertRegex(model,r'^[A-Za-z0-9_.:-]{1,100}$')
        for delta in (dict(phase='execute'),dict(phase='repair'),dict(original_ref='other'),
                      dict(delivery={'ref':'x'}),dict(last_receipt=dict(started=True)),dict(verified_review_for=None)):
            self.assertFalse(agent.c_owner.review_model(dict(req,**delta),'rpa_C'))

    def test_c_final_success_hidden_by_reconnect_needs_same_run_and_table(self):
        req=dict(source='rpa_C',phase='execute',ref='new',i_owner={'ordinary':3},
                 scope=dict(ledger_id=12,table='campaign'))
        receipt=dict(receiver='rpa_C',session='s',request_id='r',
                     execution_watch=dict(session='s',turn=1,ref='new'))
        answer=dict(ref='new',source_type='rpa_C',ledger_id=12,started=True,terminal=True,
                    status='completed',availability='READY',rows_count=87,round_finished=True,
                    run_id='job',repair_used=False,code_changes=[],plan=dict(table='campaign'))
        def check(**delta):
            event=dict(role='assistant',text=json.dumps(dict(answer,**delta)))
            info=dict(session_id='s',turns=1,status='idle',queued=0,events=[event],
                      last_result=dict(exit_code=0,is_error=True,result='Reconnecting...'))
            return agent.c_success_after_reconnect(req,receipt,info)
        self.assertEqual(check(change_id='job'),answer)
        for delta in (dict(ref='old'),dict(ledger_id=13),dict(terminal=False),dict(run_id=''),
                      dict(status='failed'),dict(plan=dict(table='other')),dict(change_id='edit'),
                      dict(rows_count=0),dict(deployment_pending=True),dict(availability='UNKNOWN')):
            self.assertIsNone(check(**delta))

    def test_c_reconnect_does_not_lose_a_guarded_lock_skip(self):
        req=dict(source='rpa_C',phase='execute',ref='new',i_owner={'ordinary':3},
                 scope=dict(ledger_id=12),baseline_reported='2026-12-17 07:39:05.104000')
        receipt=dict(receiver='rpa_C',session='s',request_id='r',
                     execution_watch=dict(session='s',turn=1,ref='new'))
        obs=dict(ledger_id=12,ledger_state='UNKNOWN',reported_at='2026-12-17 07:39:05',code_changes=[])
        skipped=dict(ref='new',status='wait',reason='guard=SKIPPED_RUNNING',started=False,
                     observation_only=True,needs_exclusive=True,terminal=False,round_finished=False,
                     attempts=0,repair_used=False,observation=obs)
        def check(**delta):
            event=dict(role='assistant',text=json.dumps(dict(skipped,**delta)))
            info=dict(session_id='s',turns=1,status='idle',queued=0,events=[event],
                      last_result=dict(exit_code=0,is_error=True,result='Reconnecting...'))
            return agent.c_lock_wait_after_reconnect(req,receipt,info)
        self.assertEqual(check(),skipped)
        for delta in (dict(ref='different'),dict(started=True),dict(run_id='prod'),
                      dict(observation=dict(obs,ledger_id=13)),dict(observation_only=False),
                      dict(observation=dict(obs,reported_at='2026-12-16 07:39:05')),
                      dict(change_id='edit'),dict(access_failure='captcha'),dict(attempts=1)):
            self.assertIsNone(check(**delta))

    def test_c_audit_reconnect_needs_exact_idle_rejected_original(self):
        req=dict(source='rpa_C',phase='audit',ref='check',i_owner={'ordinary':3},
                 original_session='orig',original_ref='job',original_receiver='rpa_C',
                 last_receipt=dict(status='uncertain',failure_kind='capability'))
        receipt=dict(receiver='rpa_C',session='audit',request_id='request',
                     execution_watch=dict(session='audit',turn=1,ref='check'))
        ev=dict(type='original_session',session_id='orig',status='idle',pid=None,
                tool_calls=0,queued=0,no_pending_work=True)
        answer=dict(ref='check',original_ref='job',status='not_started',started=False,
                    production_unchanged=True,reason='首次接口请求失败',evidence=[ev])
        def check(request=req,**delta):
            info=dict(session_id='audit',turns=1,status='idle',queued=0,
                      events=[dict(role='assistant',text=json.dumps(dict(answer,**delta)))],
                      last_result=dict(exit_code=0,is_error=True,result='Reconnecting... 1/5'))
            return agent.c_absence_after_reconnect(request,receipt,info)
        self.assertEqual(check(),answer)
        for delta in (dict(tool_calls=1),dict(queued=1),dict(pid=123),dict(session_id='other'),
                      dict(no_pending_work=None),dict(status='running')):
            self.assertIsNone(check(evidence=[dict(ev,**delta)]))
        for delta in (dict(original_ref='other'),dict(ref='other'),dict(status='uncertain'),
                      dict(production_unchanged=False),dict(run_id='job'),dict(deployment_pending=True)):
            self.assertIsNone(check(**delta))
        for delta in (dict(phase='execute'),dict(source='rpa_G'),dict(expired_turn={'turn':1}),
                      dict(last_receipt=dict(req['last_receipt'],run_id='x'))):
            self.assertIsNone(check(dict(req,**delta)))

    def test_c_audit_poll_never_accelerates_a_new_or_unconfirmed_request(self):
        req=dict(source='rpa_C',i_owner={'ordinary':2})
        audit=dict(session='s',receiver='rpa_C',request_id='a',poll_state='awaiting_evidence',
                   last_poll_at=100)
        packet=dict(next_audit=1900,audit=audit)
        self.assertEqual(dispatch.audit_due_at(req,packet,120),160)
        for delta in (dict(session=None),dict(request_id=None),dict(receiver='rpa_I'),
                      dict(poll_state='unresolved')):
            self.assertEqual(dispatch.audit_due_at(req,dict(packet,audit=dict(audit,**delta)),120),1900)
        self.assertEqual(dispatch.audit_due_at(req,dict(next_audit=1900),120),1900)
        d_req=dict(source='rpa_D',h_owner={'ordinary':3})
        self.assertEqual(dispatch.audit_due_at(d_req,packet,120),1900)
        d_audit=dict(audit,receiver='rpa_D')
        self.assertEqual(dispatch.audit_due_at(d_req,dict(packet,audit=d_audit),120),160)
        self.assertEqual(dispatch.audit_due_at(d_req,dict(packet,audit=dict(d_audit,session=None)),120),1900)

    def test_reconnect_matches_prior_completed_review_only(self):
        req=dict(source='rpa_C',phase='execute',ref='orig',i_owner={'ordinary':3},
                 scope=dict(ledger_id=11,account_name='旗舰店 [101]',business_day='2026-12-17',table='goods'))
        def packet(key):
            return dict(ref=key,receiver='rpa_C',session=key+'-session',request_id=key+'-request',
                        execution_watch=dict(session=key+'-session',turn=1,ref=key),observed_end=5)
        receipt=dict(packet('orig'),last_i_audit=dict(packet('audit'),read_finished=True),audit_needed=True,
                     result=dict(status='uncertain'))
        def turn(key,data):
            return dict(status='idle',queued=0,session_id=key+'-session',turns=1,
                        last_result=dict(is_error=True,exit_code=0,result='Reconnecting... 502'),
                        events=[dict(role='assistant',text=json.dumps(data))])
        common=dict(status='failed',started=True,repair_used=False,terminal=True,round_finished=False,
                    run_id='abc',ledger_id=11,source_type='rpa_C')
        original=turn('orig',dict(common,ref='orig',availability='UNKNOWN',attempts=1,code_changes=0,
                                  rows_count=0,activity='backfill',production_unchanged=True))
        proof=dict(original_session='orig-session',turn=1,session_status='idle',turn_status='completed',
                   session_pid=None,queue_count=0,unfinished_commands=[],table='goods',business_day='2026-12-17',
                   account_key='101',backfill_run_count=1,active_backfill_process=False,database_written=False,
                   ledger_state='UNKNOWN',deployed=False,deployment_pending=False)
        review=dict(common,ref='audit',original_ref='orig',evidence=proof)
        def check(record,answer):
            return agent.c_verified_failure(req,record,original,turn('audit',answer))
        self.assertEqual(check(receipt,review)['run_id'],'abc')
        for delta in [dict(active_backfill_process=True),dict(account_key='10'),dict(turn=2),
                      dict(unfinished_commands=1),dict(queue_count=1),dict(deployment_pending=True),
                      dict(original_session='elsewhere'),dict(database_written=True),dict(ledger_state='READY')]:
            self.assertIsNone(check(receipt,dict(review,evidence=dict(proof,**delta))))
        for delta in [dict(run_id='xyz'),dict(original_ref='other'),dict(ledger_id=12),
                      dict(terminal=False),dict(repair_used=True),dict(pending_write=True)]:
            self.assertIsNone(check(receipt,dict(review,**delta)))
        self.assertIsNone(check(dict(receipt,audit=packet('another')),review))

    def test_c_reconnect_summary_cannot_hide_same_turn_failure(self):
        req=dict(source='rpa_C',phase='execute',ref='ref1',i_owner={'ordinary':3},
                 scope=dict(ledger_id=52,account_name='店',business_day='2026-12-14'))
        receipt=dict(receiver='rpa_C',session='orig',request_id='req1',
                     execution_watch=dict(session='orig',turn=1,ref='ref1'),
                     result=dict(status='uncertain',reason='来源会话未返回有效终态'),audit_needed=True)
        failed=dict(ref='ref1',source_type='rpa_C',ledger_id=52,status='failed',started=True,
                    terminal=True,round_finished=False,repair_used=0,availability='UNKNOWN',
                    process_status='ended',lock_status='released',deployment_status='unchanged',
                    evidence=dict(account_name='店',business_day='2026-12-14'))
        fence=chr(96)*3
        def event(**updates):
            return dict(role='assistant',text=fence+'json\n'+json.dumps(dict(failed,**updates))+'\n'+fence)
        info=dict(session_id='orig',turns=1,status='idle',queued=0,events=[event()],
                  last_result=dict(exit_code=0,is_error=True,result='Reconnecting... 1/5 (stream disconnected)'))
        for delta in (dict(turns=2),dict(status='running'),dict(queued=1),dict(session_id='different'),
                      dict(events=[event(),dict(role='tool')]),dict(events=[event(status='completed')]),
                      dict(events=[event(ref='another')]),dict(events=[event(ledger_id=53)]),
                      dict(events=[event(evidence={})]),dict(events=[event(deployment_pending=True)]),
                      dict(last_result=dict(info['last_result'],exit_code=1))):
            self.assertIsNone(agent.c_ended_failure(req,receipt,dict(info,**delta)))
        client=Mock()
        client.tool.return_value=dict(result=info)
        with patch.object(agent,'remote_target',return_value=('rpa_C',{})),patch.object(agent,'StdioLink',return_value=client):
            self.assertTrue(dispatch.recover_original_receipt(req,receipt,Mock()))
        self.assertEqual(receipt['result'],failed)
        self.assertNotIn('audit_needed',receipt)
        client.tool.assert_called_once_with('read_session',peer='rpa_C',session_id='orig',limit=5)

    def test_compact_receipt_request_is_read_only_and_idempotent(self):
        client = Mock()
        req = {'ref': 'a', 'phase': 'execute'}
        receipt = {'session': 'original-session'}
        for _ in range(2):
            self.assertTrue(agent.request_complete_receipt(client, 'rpa_D', req, receipt, 1, Mock()))
        first, second = client.tool.call_args_list
        self.assertEqual(first.kwargs, second.kwargs)
        self.assertEqual(first.kwargs['session_id'], 'original-session')
        self.assertIn('禁止重新执行', first.kwargs['text'])
        self.assertFalse(agent.request_complete_receipt(client, 'rpa_D', req, receipt, 2, Mock()))
        self.assertEqual(client.tool.call_count, 2)

    def test_truncated_outer_receipt_cannot_accept_nested_status(self):
        result = agent.parse_result('{"ref":"a","status":"failed","nested":{"status":"completed"},"reason":"cut…(+200)')
        self.assertEqual(result['status'], 'uncertain')
        self.assertEqual(result['reason_code'], 'receipt_truncated')

    def test_recovery_reads_original_session_and_requires_matching_ref(self):
        req = {'ref': 'a', 'source': 'rpa_D', 'phase': 'check'}
        receipt = {'session': 'old', 'audit_needed': True,
                   'result': {'status': 'uncertain', 'reason': '未收到结构化执行回执，需核实原会话'}}
        save = Mock()
        with patch.object(dispatch, 'remote_poll', return_value={'ref': 'other', 'status': 'ready'}) as poll:
            self.assertFalse(dispatch.recover_original_receipt(req, receipt, save))
            self.assertEqual(poll.call_args.args[1]['session'], 'old')
            self.assertTrue(receipt['audit_needed'])
        receipt.pop('next_receipt_read')
        full = {'ref': 'a', 'status': 'repair_required', 'defect_evidence': {'file': 'collector'}}
        with patch.object(dispatch, 'remote_poll', return_value=full):
            self.assertTrue(dispatch.recover_original_receipt(req, receipt, save))
        self.assertEqual(receipt['result'], full)
        self.assertNotIn('audit_needed', receipt)

    def test_recovery_keeps_unknown_and_throttles_unavailable_result(self):
        req = {'ref': 'a', 'source': 'rpa_D'}
        receipt = {'session': 'old', 'audit_needed': True,
                   'result': {'status': 'uncertain', 'reason_code': 'receipt_truncated'}}
        with patch.object(dispatch, 'remote_poll', side_effect=TimeoutError) as poll:
            self.assertFalse(dispatch.recover_original_receipt(req, receipt, Mock()))
            self.assertFalse(dispatch.recover_original_receipt(req, receipt, Mock()))
        self.assertEqual(poll.call_count, 1)
        self.assertTrue(receipt['audit_needed'])

    def test_recovery_does_not_resubmit_without_original_session(self):
        with patch.object(dispatch, 'remote_poll') as poll:
            self.assertFalse(dispatch.recover_original_receipt({'source': 'rpa_D'}, {'audit_needed': True}, Mock()))
        poll.assert_not_called()
