import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import unknown_agent as agent
import unknown_dispatch as dispatch
import test_automatic_dispatch as fixtures


class ReceiptSafety(unittest.TestCase):
    def test_k_mutating_phases_use_the_authorized_code_peer(self):
        with patch.object(agent,'link_for',return_value=('rpa_K',{'command':'link'})):
            req=dict(source='rpa_K',phase='prepare_repair',previous={},period_type='day')
            self.assertEqual(agent.remote_target(req)[0],'rpa_K_code')
            self.assertEqual(agent.remote_target(dict(req,phase='check'))[0],'rpa_K')

    def test_legacy_check_timeout_can_hide_a_production_run(self):
        self.assertEqual(agent.remote_failure({'phase':'check'},'timeout')['status'],'uncertain')

    def test_new_checks_explicitly_prohibit_writes(self):
        req=agent.request(dict(id=1,job_code='x',table_name='x',period='2026-12-10',
            account_id=1,account_name='a',source_type='rpa_D',period_type='day'), 'check','r',{})
        prompt=agent.instruction(req)
        self.assertIn('本轮 check 只核查',prompt)
        self.assertNotIn('不必等中央二次指令',prompt)
        self.assertNotIn('可以执行，前提',prompt)
        self.assertNotIn('不能执行时再返回',prompt)

    def test_restoration_requires_every_modified_file(self):
        result=dict(restore_verified=True,modified_files=['a.py','b.py'],
            file_manifest={'a.py':{'before_sha256':'a'*64,'after_sha256':'b'*64}},
            restored_sha256={'a.py':'a'*64})
        self.assertFalse(dispatch.restored_inplace({},result))

    def test_quota_does_not_prove_no_business_run(self):
        result=agent.agent_wait('usage limit; try Dec 15, 2026 10:30 AM UTC',now=datetime(2026,12,11,tzinfo=timezone.utc))
        self.assertIsNot(result.get('confirmed_not_started'),True)

    def test_startup_access_denial_has_a_specific_nonbusiness_failure(self):
        result = agent.local_exit_result('execute', 1,
            'Error: failed to initialize in-process app-server client: 拒绝访问。 (os error 5)')
        self.assertEqual(result['failure_kind'], 'executor_startup')
        self.assertTrue(result['confirmed_not_started'])
        self.assertEqual(result['status'], 'blocked')

    def test_unknown_exit_does_not_prove_not_started(self):
        result = agent.local_exit_result('execute', 1, 'connection dropped after collection')
        self.assertEqual(result['status'], 'uncertain')
        self.assertIsNot(result.get('confirmed_not_started'), True)

    def test_quota_with_explicit_reset_is_a_timed_wait(self):
        result = agent.agent_wait('You have hit your usage limit. Try again at Dec 15, 2026 10:30 AM UTC.',
                                  now=datetime(2026,12,11,tzinfo=timezone.utc))
        self.assertEqual(result['status'], 'wait')
        self.assertEqual(datetime.fromisoformat(result['until']),datetime(2026,12,15,10,30,tzinfo=timezone.utc))

    def test_failed_or_ambiguous_test_evidence_is_not_a_pass(self):
        for value in ('FAIL', 'not passed', 'pending', '', {'command':'x','result':'FAIL'},
                      {'command':'x','result':'PASS','exit_code':1}):
            with self.subTest(value=value):
                self.assertFalse(dispatch.valid_test_receipt(value))
        self.assertTrue(dispatch.valid_test_receipt({'command':'x','result':'PASS','exit_code':0}))


class StateSafety(unittest.TestCase):
    setUp = fixtures.AutomaticDispatch.setUp
    observe = fixtures.AutomaticDispatch.observe

    def finish(self, phase, result, previous=None):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=51').fetchone()
        req = dispatch.request(self.row, phase, 'f'*32, previous or {})
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'release') as release,
              patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':req['ref']}, gap, req, result)
        return self.db.execute('SELECT * FROM gap WHERE ledger=51').fetchone(), release

    def test_rejected_isolated_receipt_returns_to_owner(self):
        result = dict(status='prepared', source_unchanged=True, production_write=False,
                      prepared_only=True, files=[{'path':'collector.py'}], tests={})
        self.db.execute('UPDATE gap SET attempts=2')
        gap,_ = self.finish('prepare_repair', result, dict(plan={'table':'detail'},
                            confirmed_defect=True, repair_attempts=0))
        self.assertEqual((gap['state'],gap['attempts']),('waiting',2))
        with patch.object(dispatch,'latest',return_value=self.row), patch.object(
                dispatch.time,'time',return_value=gap['due']+1):
            dispatch.enqueue_due(self.db,None,indexed=True)
        req=json.loads(self.db.execute('SELECT receipt FROM dispatch').fetchone()[0])['req']
        self.assertEqual(req['phase'],'prepare_repair')
        self.assertNotIn('patch',req['previous'])
        self.assertIn('纠正回执',agent.instruction(req))

    def test_receipt_retry_requires_isolation_and_has_a_limit(self):
        for key,bad in [('production_write',True),('source_unchanged',False),('run_id','live')]:
            result=dict(status='prepared',source_unchanged=True,production_write=False,prepared_only=True)
            result[key]=bad
            self.assertFalse(dispatch.isolated_preparation(result))
        result=dict(status='prepared',source_unchanged=True,production_write=False,prepared_only=True)
        gap,_=self.finish('prepare_repair',result,{'receipt_corrections':dispatch.SAFE_PHASE_RETRIES})
        self.assertEqual((gap['state'],gap['attempts']),('blocked',0))

    def test_heat_wave_legacy_preparation_is_free_but_new_challenge_counts(self):
        self.row.update(id=52,source_type='rpa_H',job_code='heat-wave-engine-tcp-daily',
                        table_name='heat_wave_engine_tcp_estimated_order_detail',
                        reason='COLLECT_FAILED:淘宝风控（x5sec 滑块）')
        self.observe(self.row)
        self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=51")
        self.db.execute('UPDATE gap SET attempts=2 WHERE ledger=52')
        gap=self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
        previous=dict(plan={'table':self.row['table_name']},confirmed_defect=True,repair_attempts=0)
        req=dispatch.request(self.row,'prepare_repair','a'*32,previous)
        result=dict(status='prepared',source_unchanged=True,production_write=False,
                    prepared_only=True,files=[{'path':'slider.py'}],tests={})
        with patch.object(dispatch,'latest',return_value=self.row), patch.object(dispatch,'release'), patch.object(
                dispatch.time,'time',return_value=self.now) as clock:
            dispatch.complete(self.db,None,{'id':req['ref']},gap,req,result)
            gap=self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
            self.assertEqual((gap['state'],gap['attempts']),('waiting',2))
            clock.return_value=gap['due']+1
            dispatch.enqueue_due(self.db,None,indexed=True)
            flight=self.db.execute('SELECT * FROM dispatch WHERE gap_id=?',(gap['id'],)).fetchone()
            self.assertEqual(flight['phase'],'execute')
            check=json.loads(flight['receipt'])['req']
            self.assertIn('禁止自动解验证码',agent.instruction(check))
            dispatch.complete(self.db,None,flight,gap,check,dict(status='blocked',reason='仍需手动过滑块'))
            self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap WHERE ledger=52').fetchone()),('blocked',3))
            self.assertTrue(self.db.execute("SELECT 1 FROM notification WHERE id LIKE 'h-result-%' AND receipt IS NULL").fetchone())
            gap=self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
            clock.return_value=gap['due']+1
            dispatch.enqueue_due(self.db,None,indexed=True)
            self.assertFalse(self.db.execute('SELECT phase FROM dispatch').fetchone())
            self.assertTrue(self.db.execute('SELECT 1 FROM gap g WHERE '+dispatch.FINAL_FAILURE).fetchone())

    def test_environment_can_leave_repair_without_spending_backfill(self):
        result = dict(status='retry_original',confirmed_not_started=True,quiescent=True,
                      modified_files=[],evidence='original run log confirms no child',plan={'table':'detail'},
                      reason='browser recovered; no collector defect')
        gap,_ = self.finish('prepare_repair',result,{'preflight_repair':True,'defect_evidence':{'file':'x'}})
        self.assertEqual((gap['state'],gap['attempts']),('waiting',0))
        evidence = json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertNotIn('preflight_repair', evidence)
        self.assertEqual(evidence['plan'],result['plan'])

    def test_executor_failure_pauses_other_jobs_without_spending_attempts(self):
        self.observe(dict(self.row,id=52,account_id=13))
        self.finish('check',dict(status='blocked',failure_kind='executor_startup',confirmed_not_started=True,reason='startup denied'))
        with patch.object(dispatch,'latest',side_effect=lambda c,g:self.ledger[g['ledger']]),patch.object(dispatch.time,'time',return_value=self.now):
            dispatch.enqueue_due(self.db,None,indexed=True)
        self.assertIsNone(self.db.execute('SELECT * FROM dispatch').fetchone())
        self.assertEqual(self.db.execute('SELECT sum(attempts) FROM gap').fetchone()[0],0)

    def test_invalid_column_gets_field_feedback_without_restarting_repair(self):
        result=dict(status='ready',database='d_root_project_x',table='detail',account_column='shop（说明）',
                    date_column='day',account_value=12,entry='entry',locking='lock')
        gap=self.db.execute('SELECT * FROM gap').fetchone()
        req=dispatch.request(self.row,'check','bad-field',{})
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch,'release'),patch.object(dispatch.time,'time',return_value=self.now):
            dispatch.complete(self.db,None,{'id':req['ref']},gap,req,result)
        evidence=json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertIn('account_column',evidence['plan_errors'])
        self.assertEqual(self.db.execute('SELECT state FROM gap').fetchone()[0],'waiting')

    def test_inplace_failure_without_restore_keeps_reservation(self):
        gap,release = self.finish('repair',dict(status='failed',started=True,terminal=True,run_id='r'),
                                  {'inplace_fix':True,'modified_files':['collector.py'],'backup_root':'C:/backup'})
        self.assertEqual(gap['state'],'uncertain')
        release.assert_not_called()

    def test_invalid_inplace_success_does_not_release_modified_workspace(self):
        gap,release = self.finish('prepare_repair',dict(status='ready',inplace_fix=True,
            modified_files=['collector.py'],tests={},backup_root='C:/backup',plan={'table':'detail'}))
        self.assertEqual(gap['state'],'uncertain')
        release.assert_not_called()

    def test_ready_execution_has_priority_over_new_checks_on_same_machine(self):
        other = dict(self.row,id=52,account_id=13)
        self.observe(other)
        gap = self.db.execute('SELECT id FROM gap WHERE ledger=52').fetchone()[0]
        self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',('ready',gap,'check',json.dumps({'plan':{'table':'detail'}}),self.now))
        self.db.commit()
        with patch.object(dispatch,'latest',side_effect=lambda c,g:self.ledger[g['ledger']]),patch.object(dispatch.time,'time',return_value=self.now):
            dispatch.enqueue_due(self.db,None,indexed=True)
        selected=self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(selected['gap_id'],gap)
        self.assertEqual(selected['phase'],'execute')

    def test_notification_names_pending_work_and_named_business_identity(self):
        row=dict(self.row,account_id=None,account_name='WIS.VN')
        gap=dict(self.db.execute('SELECT * FROM gap').fetchone(),payload=json.dumps(row,default=str),state='uncertain',detail='')
        body=dispatch.build_message([gap])
        self.assertIn('执行结果待确认',body)
        self.assertIn('WIS.VN',body)
        self.assertIn('代码修改：次数未确认',body)
        self.assertNotIn('已识别缺失账户 0',body)

    def test_missing_message_does_not_expand_to_unrelated_waiting_account(self):
        self.observe(dict(self.row,id=52,account_id=13))
        gap=self.db.execute('SELECT * FROM gap WHERE ledger=51').fetchone()
        with patch.object(dispatch,'unresolved',side_effect=lambda c,g,**kw:g),patch.object(dispatch,'message_rows',side_effect=lambda c,g:g):
            rows=dispatch.missing_for_message(self.db,None,[gap],self.now)
        self.assertEqual([r['ledger'] for r in rows],[51])

    def test_verified_recovery_sends_once_and_rechecks_original_data(self):
        gap=self.db.execute('SELECT * FROM gap').fetchone()
        self.db.execute("UPDATE gap SET state='closed',notified='prior-alert' WHERE id=?",(gap['id'],))
        self.db.execute('INSERT INTO notification VALUES(?,?,?,?,?)',('prior-alert',json.dumps([gap['id']]),'old','om_message-id',self.now))
        self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',('closed',gap['id'],'execute',json.dumps({'plan':{'table':'detail'},'result':{'full_scope_verified':True}}),self.now))
        self.db.commit()
        cfg={'lark_node':'node','lark_entry':'cli','recipient':'u'}
        with patch.object(dispatch.time,'time',return_value=self.now),patch.object(dispatch,'latest',return_value=dict(self.row,state='READY')),patch.object(dispatch,'verify',return_value=True) as verified,patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"restored"}')) as send:
            dispatch.notify(self.db,None,cfg)
            dispatch.notify(self.db,None,cfg)
        self.assertEqual(send.call_count,1)
        self.assertTrue(verified.called)
        self.assertIn('已核验恢复',send.call_args.args[0][send.call_args.args[0].index('--text')+1])

    def test_invalid_first_recovery_does_not_starve_next_one(self):
        self.observe(dict(self.row,id=52,account_id=13))
        for gap in self.db.execute('SELECT * FROM gap').fetchall():
            alert='alert-'+str(gap['id'])
            self.db.execute("UPDATE gap SET state='closed',notified=? WHERE id=?",(alert,gap['id']))
            self.db.execute('INSERT INTO notification VALUES(?,?,?,?,?)',(alert,json.dumps([gap['id']]),'old','om_old',self.now))
            ev={} if gap['ledger']==51 else {'plan':{'table':'detail'},'result':{'full_scope_verified':True}}
            self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',(alert,gap['id'],'execute',json.dumps(ev),self.now))
        self.db.commit()
        with patch.object(dispatch.time,'time',return_value=self.now),patch.object(dispatch,'latest',side_effect=lambda c,g:dict(self.ledger[g['ledger']],state='READY')),patch.object(dispatch,'verify',return_value=True),patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"om_restored"}')) as send:
            dispatch.notify(self.db,None,dict(lark_node='n',lark_entry='c',recipient='u'))
        self.assertEqual(send.call_count,1)


class ScopeSafety(unittest.TestCase):
    def test_non_string_table_is_rejected_without_exception(self):
        row=dict(source_type='rpa_D',job_code='x',period_type='day')
        for table in ([],{}):
            self.assertFalse(dispatch.plan_ok(None,row,dict(table=table)))
    def test_vn_single_store_is_an_explicit_mapping(self):
        row=dict(source_type='rpa_D',job_code='voyage:tiktok_vn_orders',period_type='day',period='2026-12-09',
                 table_name='ttvn_wis_shop_order_record',account_id=-2,account_name='WIS.VN')
        plan=dict(database='d_root_project_voyager_db',table=row['table_name'],account_column=None,
                  account_value=-2,date_column='created_time',entry='original',locking='production lock')
        with patch.object(dispatch,'one',return_value={'COLUMN_NAME':'created_time'}):
            self.assertTrue(dispatch.plan_ok(None,row,plan))
            self.assertFalse(dispatch.plan_ok(None,dict(row,account_id=-99),plan))
