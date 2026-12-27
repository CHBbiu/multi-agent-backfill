import json
import sys
import tempfile
import unittest
from contextlib import nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import unknown_agent as agent
import unknown_delivery as delivery
import unknown_dispatch as dispatch
import wis_vn_profile_recovery as wis_vn_profile
from i_production import JUGUANG_AGREEMENT_POLICY
from native_backfill import EXECUTION_RULES
from unknown_delivery import notice
from unknown_watch import BEIJING, observe_indexed, open_state


class AutomaticDispatch(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.reported = datetime(2026, 12, 9, 10)
        self.now = self.reported.replace(tzinfo=BEIJING).timestamp() + 950
        stamp = '2026-12-09 00:00:00'
        with self.db:
            self.db.execute('INSERT INTO indexed_cursor VALUES(1,?,?,?)', (stamp, stamp, self.now))
        self.stamp = stamp
        # Use E for the generic staged contract. C and G have separate owner tests.
        self.row = dict(id=51, source_type='rpa_E', job_code='orders', table_name='detail',
                        period_type='day', period='2026-12-08', account_id=12, account_name='Shop A',
                        state='UNKNOWN', reason='missing', reported_at=self.reported, rows_count=0)
        self.ledger = {}
        self.observe(self.row)

    def observe(self, row):
        self.ledger[row['id']] = row
        with self.db:
            observe_indexed(self.db, row, self.now - 950, indexed_since=self.stamp)

    def old_delivery(self, *, status='delivered', session='original-session', submitted=True):
        ref = 'a' * 32
        gap = self.db.execute('SELECT id FROM gap WHERE ledger=51').fetchone()[0]
        with self.db:
            self.db.execute('''INSERT INTO dispatch_delivery
                (gap_id,ref,source,payload,status,next_attempt,submitted_at,session_id,delivered_at)
                VALUES(?,?,?,?,?,?,?,?,?)''', (gap, ref, self.row['source_type'], json.dumps(notice(self.row, ref)),
                status, self.now - 600, self.now - 600 if submitted else None, session, self.now - 600 if session else None))
        return gap, ref

    def cycle(self):
        conn = Mock()
        conn.cursor.return_value = nullcontext(Mock())
        with tempfile.TemporaryDirectory() as folder, patch.object(dispatch, 'RUNTIME', Path(folder)):
            with (patch.object(sys, 'argv', ['unknown_dispatch.py', '--indexed']),
                  patch.object(dispatch, 'service_lock', return_value=nullcontext()),
                  patch.object(dispatch, 'open_state', return_value=self.db),
                  patch.object(dispatch, 'closing', side_effect=nullcontext),
                  patch.object(dispatch, 'config', return_value={'lark_node':'node', 'lark_entry':'cli', 'recipient':'test-user'}),
                  patch.object(dispatch.logging, 'basicConfig'),
                  patch.object(dispatch, 'connect', return_value=conn),
                  patch.object(dispatch, 'latest', side_effect=lambda _, gap: self.ledger[gap['ledger']]),
                  patch.object(dispatch, 'flush_outbox'),
                  patch('temu_auto_approval.process_approvals'),
                  patch.object(dispatch.time, 'time', return_value=self.now),
                  patch.object(dispatch.time, 'sleep', side_effect=KeyboardInterrupt)):
                with self.assertRaises(KeyboardInterrupt):
                    dispatch.main()

    def test_normal_entry_claims_a_new_gap_instead_of_sending_a_notice(self):
        self.cycle()
        self.assertEqual([r['phase'] for r in self.db.execute('SELECT phase FROM dispatch')], ['check'])

    def test_future_next_probe_does_not_starve_a_newer_gap(self):
        newer = dict(self.row, id=52, table_name='new_detail', job_code='new_orders')
        self.observe(newer)
        with self.db:
            first = self.db.execute('SELECT id FROM gap WHERE ledger=51').fetchone()['id']
            self.db.execute('UPDATE gap SET next_probe=? WHERE id=?', (self.now + 300, first))
        with (patch.object(dispatch.time, 'time', return_value=self.now),
              patch.object(dispatch, 'latest', side_effect=lambda _, gap: self.ledger[gap['ledger']])):
            dispatch.enqueue_due(self.db, None, indexed=True)
        self.assertEqual(self.db.execute('SELECT gap_id FROM dispatch').fetchone()[0],
                         self.db.execute('SELECT id FROM gap WHERE ledger=52').fetchone()[0])

    def test_first_safe_window_gets_priority_over_a_newer_ordinary_check(self):
        self.observe(dict(self.row,id=52,table_name='scheduled',job_code='scheduled'))
        result=dict(status='wait',started=False,reason_code='scheduled_resource_conflict',
                    evidence='原锁即将释放',next_window=dict(start='2026-12-09T10:15:50+08:00',
                        end='2026-12-09T10:35:50+08:00',required_seconds=600))
        with self.db as db:
            db.execute("insert into history values('window',2,'check',?,?)",
                       (json.dumps(dict(result=result)),self.now-400))
            db.execute('update gap set due=? where id=2',(self.now,))
        self.cycle()
        self.assertEqual(self.db.execute('select gap_id from dispatch').fetchone()[0],2)

    def test_today_report_is_processed_even_when_business_date_is_older(self):
        self.row = dict(self.row, period='2026-12-07', reported_at=self.reported + timedelta(seconds=1))
        self.observe(self.row)
        self.assertTrue(dispatch.in_current_intake(self.row, self.now))
        self.cycle()
        self.assertEqual([r['phase'] for r in self.db.execute('SELECT phase FROM dispatch')], ['check'])
        self.assertEqual(self.db.execute('SELECT period FROM gap WHERE state="assigned"').fetchone()[0], '2026-12-07')

    def test_yesterday_report_is_current_even_with_older_business_date(self):
        stale = dict(self.row, reported_at=self.reported-timedelta(days=1))
        self.assertTrue(dispatch.in_current_intake(stale, self.now))
        self.assertFalse(dispatch.in_current_intake(stale, self.now+86400))

    def test_source_pause_preserves_failure_and_only_dispatches_other_sources(self):
        self.observe(dict(self.row, id=52, source_type='api'))
        with self.db:
            self.db.executemany('INSERT INTO automatic_source_pause VALUES (?,?)',
                                [('api', '用户暂停'), ('rpa_A', '用户暂停')])
        self.cycle()
        self.assertEqual([r['machine'] for r in self.db.execute('SELECT machine FROM dispatch')], ['rpa_E'])
        self.assertEqual(self.db.execute('SELECT state FROM gap WHERE ledger=52').fetchone()[0], 'waiting')
        self.assertEqual(self.ledger[52]['state'], 'UNKNOWN')
        self.assertIsNone(self.db.execute("SELECT 1 FROM eligible_gap WHERE source='api'").fetchone())
        with self.db:
            self.db.execute("DELETE FROM automatic_source_pause WHERE source='api'")
        self.assertIsNotNone(self.db.execute("SELECT 1 FROM eligible_gap WHERE source='api'").fetchone())

    def test_indexed_dispatch_reserves_profile_before_individual_d_jobs(self):
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=51")
        for key, (table, (job, account)) in enumerate(wis_vn_profile.TARGETS.items(), 90):
            if key > 91:
                break
            self.observe(dict(self.row, id=key, source_type='rpa_D', table_name=table, job_code=job, account_id=account,
                              account_name='WIS.VN', reason='refresh_failed:TimeoutError'))
        self.cycle()
        flight = self.db.execute('SELECT phase,receipt FROM dispatch').fetchone()
        self.assertEqual(flight['phase'], wis_vn_profile.PHASE)
        self.assertEqual(json.loads(flight['receipt'])['req']['profile_recovery']['ledger_ids'], [90, 91])

    def test_taobao_native_block_is_followed_by_a_real_production_attribution_run(self):
        row = dict(self.row, id=52, source_type='rpa_H', job_code='taobao-affiliate-order-daily',
                   table_name='taobao_affiliate_order_detail', reason='ATTRIBUTION_INCOMPLETE:1/123', rows_count=123)
        self.observe(row)
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
        req = dispatch.request(row, 'check', 'native-preview', {})
        self.assertTrue(agent.uses_taobao_receiver(req))
        result = dict(status='blocked', reason='台账已准确记录仍缺归属的明细',
                      evidence=dict(archived=123,present=123,current=123,later=0,unclassified=1))
        with (patch.object(dispatch, 'latest', side_effect=lambda _,g: self.ledger[g['ledger']]),
              patch.object(dispatch, 'one', return_value={'rows_count': 123, 'pending': 1, 'rights_without_sale': 1,
                                                         'pending_row_key': 'a'*64}) as original,
              patch.object(dispatch, 'release'), patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':req['ref']}, gap, req, result)
            self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap WHERE ledger=52').fetchone()),
                             ('waiting', 0))
            evidence = json.loads(self.db.execute('SELECT evidence FROM history WHERE id=?', (req['ref'],)).fetchone()[0])
            self.assertEqual(evidence['plan']['table'], 'taobao_affiliate_order_detail')
            self.assertEqual(evidence['plan']['account_value'], row['account_name'])
            self.assertEqual(original.call_args.args[-1], (row['account_name'], row['period']))
            dispatch.enqueue_due(self.db, None, indexed=True)
            pending = self.db.execute("SELECT * FROM dispatch WHERE machine='rpa_H'").fetchone()
            self.assertEqual(pending['phase'], 'execute')
            next_req = json.loads(pending['receipt'])['req']
            self.assertTrue(agent.uses_taobao_receiver(next_req))
            self.assertEqual(next_req['previous']['taobao_source_review']['ref'], 'native-preview')
            self.assertEqual(next_req['previous']['taobao_source_review']['database_check'],
                             {'rows_count':123, 'pending':1, 'rights_without_sale':1, 'archived_row_key':'a'*64})
        with patch.object(agent, 'link_for', return_value=('rpa_H_DSH', {'command': 'mock-link'})):
            self.assertEqual(agent.remote_target(req)[0], 'rpa_H_DSH')
            self.assertEqual(agent.remote_target(next_req)[0], 'rpa_H_DSH')
            self.assertEqual(agent.remote_target(dict(next_req, phase='check'))[0], 'rpa_H_DSH')
        client = Mock()
        client.tool.return_value = {'result': {'session_id': 'native-execute'}}
        next_req.pop('automatic_report_day', None)  # The fixture clock is independent of the host clock.
        with (patch.object(agent, 'link_for', return_value=('rpa_H_DSH', {'command': 'mock-link'})),
              patch.object(agent, 'StdioLink', return_value=client), patch.object(agent, 'require_online_peer')):
            agent.remote_poll(next_req, {}, Mock())
        packet = json.loads(client.tool.call_args.kwargs['text'])
        self.assertEqual(packet['action'], 'execute')
        self.assertEqual(packet['ledger'], 52)
        self.assertEqual(packet['ref'], next_req['ref'])
        newer = dict(row, reported_at=row['reported_at'] + timedelta(minutes=3),
                     reason='ATTRIBUTION_INCOMPLETE:1/123')
        with (patch.object(dispatch, 'latest', return_value=newer), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            next_req['baseline_reported'] = str(row['reported_at'])
            gap = self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
            dispatch.complete(self.db, None, pending, gap, next_req,
                              dict(status='failed', started=True, terminal=True, run_id=next_req['ref'],
                                   reported_pending=1, reported_rows=123, reason='已重报，仍有 1 条原单归属未就绪'))
        gap = self.db.execute('SELECT state,attempts,due FROM gap WHERE ledger=52').fetchone()
        self.assertEqual((gap[0], gap[1]), ('waiting', 1))
        self.assertGreaterEqual(gap[2], self.now + dispatch.COOLDOWN)
        # A third normal backfill is the last one; then the gap is reported as blocked.
        with self.db:
            self.db.execute('UPDATE gap SET attempts=2 WHERE ledger=52')
        third_req = dict(next_req, ref='b'*32, baseline_reported=str(newer['reported_at']))
        later = dict(newer, reported_at=newer['reported_at'] + timedelta(minutes=6))
        with (patch.object(dispatch, 'latest', return_value=later), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            gap = self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
            dispatch.complete(self.db, None, {'id': third_req['ref']}, gap, third_req,
                              dict(status='failed', started=True, terminal=True, run_id='b'*32,
                                   reported_pending=1, reported_rows=123, reason='已重报，仍有 1 条原单归属未就绪'))
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap WHERE ledger=52').fetchone()),
                         ('blocked', 3))

    def test_taobao_source_review_requires_native_evidence_matching_latest_ledger(self):
        row = dict(self.row, id=52, source_type='rpa_H', job_code='taobao-affiliate-order-daily',
                   table_name='taobao_affiliate_order_detail', reason='ATTRIBUTION_INCOMPLETE:1/123', rows_count=123)
        self.observe(row)
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
        req = dispatch.request(row, 'check', 'wrong-count', {})
        result = dict(status='blocked', reason='台账已准确记录仍缺归属的明细',
                      evidence=dict(archived=123,present=123,current=123,later=0,unclassified=2))
        with (patch.object(dispatch, 'latest', return_value=row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':req['ref']}, gap, req, result)
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap WHERE ledger=52').fetchone()),('blocked',0))

    def test_taobao_ready_verification_requires_all_original_rows_to_be_classified(self):
        row = dict(self.row, source_type='rpa_H', job_code='taobao-affiliate-order-daily',
                   table_name='taobao_affiliate_order_detail', state='READY', reason='', rows_count=123)
        plan = dict(database=dispatch.TARGET_DB, table=row['table_name'], account_column='shop_name',
                    account_value=row['account_name'], date_column='query_end_date')
        result = {'full_scope_verified': True}
        with (patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch, 'one', side_effect=[{'n':123, 'classified':122}, {'n':123, 'classified':123}]) as select):
            self.assertFalse(dispatch.verify(None, row, plan, result))
            self.assertTrue(dispatch.verify(None, row, plan, result))
        self.assertIn('attribution_status', select.call_args.args[1])

    @patch.object(agent, 'config', return_value={})
    def test_verified_juguang_receiver_repair_preserves_the_three_prior_runs(self, _config):
        row = dict(self.row, id=52, source_type='rpa_I', job_code='xhs-juguang-account-flow',
                   table_name='xhs_juguang_account_flow_daily', account_id=-789005225900105882,
                   account_name='账号 / account_code=wis_bgyxb')
        self.observe(row)
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
        with self.db:
            self.db.execute('UPDATE gap SET attempts=3 WHERE id=?', (gap['id'],))
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone()
        repair_plan = dict(login_agreement_policy=JUGUANG_AGREEMENT_POLICY, account_value='wis_bgyxb',
                           account_column='account_code', protocol=agent.PROTOCOL, table=row['table_name'])
        previous = dict(plan={}, native_login_repair=JUGUANG_AGREEMENT_POLICY, repair_attempts=0)
        req = dispatch.request(row, 'prepare_repair', 'native-preflight', previous)
        client = Mock()
        client.tool.return_value = {'result': {'session_id': 'native-preflight-session'}}
        with (patch.object(agent, 'link_for', return_value=(agent.PEER, {})),
              patch.object(agent, 'StdioLink', return_value=client), patch.object(agent, 'require_online_peer')):
            agent.remote_poll(req, {}, Mock())
            self.assertEqual(client.tool.call_args.kwargs['peer'], agent.PEER)
            self.assertEqual(json.loads(client.tool.call_args.kwargs['text'])['action'], 'check')
        with (patch.object(dispatch, 'latest', return_value=row), patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch, 'release'), patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':req['ref']}, gap, req, dict(repair_plan, status='ready'))
            queued = self.db.execute('SELECT state,attempts FROM gap WHERE ledger=52').fetchone()
            self.assertEqual(tuple(queued), ('waiting', 3))
            dispatch.enqueue_due(self.db, None, indexed=True)
            pending = self.db.execute('SELECT * FROM dispatch WHERE gap_id=?', (gap['id'],)).fetchone()
            self.assertEqual(pending['phase'], 'repair')
            execute_req = json.loads(pending['receipt'])['req']
            execute_req.pop('automatic_report_day', None)
            with (patch.object(agent, 'link_for', return_value=(agent.PEER, {})),
                  patch.object(agent, 'StdioLink', return_value=client), patch.object(agent, 'require_online_peer')):
                agent.remote_poll(execute_req, {}, Mock())
                self.assertEqual(client.tool.call_args.kwargs['peer'], agent.PEER)
                packet = json.loads(client.tool.call_args.kwargs['text'])
                self.assertEqual(packet['action'], 'execute')
                self.assertEqual(packet['policy'], EXECUTION_RULES)
                self.assertEqual(packet['scope']['login_agreement_policy'], JUGUANG_AGREEMENT_POLICY)
            dispatch.complete(self.db, None, pending, self.db.execute('SELECT * FROM gap WHERE ledger=52').fetchone(),
                              execute_req, dict(status='failed', started=True, terminal=True, run_id='real'))
        history = self.db.execute('SELECT evidence FROM history WHERE id=?', (pending['id'],)).fetchone()
        evidence = json.loads(history[0])
        self.assertEqual(evidence['repair_attempts'], 1)
        self.assertNotIn('native_login_repair', evidence)
        self.assertEqual(self.db.execute('SELECT attempts FROM gap WHERE ledger=52').fetchone()[0], 4)

    def test_remote_check_prepares_scope_without_starting_production(self):
        req = dispatch.request(self.row, 'check', 'owner-check', {})
        prompt = agent.instruction(req)
        self.assertIn('由你跟进至本单终态', prompt)
        self.assertIn('排查官方页面和当前授权登录状态', prompt)
        self.assertIn('本轮 check 只核查，禁止生产回补或改代码', prompt)
        self.assertIn('自动登录', prompt)
        self.assertIn('observed_backfills', prompt)
        self.assertIn('run_id', prompt)
        self.assertNotIn('不必等中央二次指令', prompt)
        self.assertNotIn('本轮禁止导入、写库、发布台账或触发生产任务', prompt)

    def test_check_receipt_with_a_real_run_counts_one_backfill(self):
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        req = dispatch.request(self.row, 'check', 'owner-check', {})
        req['baseline_reported'] = str(self.row['reported_at'])
        result = dict(status='failed', started=True, terminal=True, run_id='check-run',
                      reason='采集失败', full_scope_verified=False,
                      database='d_root_project_x', table='detail', account_column='shop_id',
                      account_value=12, date_column='stat_date')
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': req['ref']}, gap, req, result)
        gap = self.db.execute('SELECT state,attempts FROM gap').fetchone()
        self.assertEqual(gap['attempts'], 1)
        self.assertEqual(gap['state'], 'waiting')

    def test_running_session_timeout_extends_the_same_request(self):
        deadline = self.now - dispatch.COOLDOWN - 1
        receipt = {'session': 's-1', 'remote_deadline': deadline, 'source_active': True}
        saved = []
        req = dispatch.request(self.row, 'check', 'owner-check', {})
        out = dispatch.poll_remote_until(req, receipt, saved.append, deadline=deadline)
        self.assertIsNone(out)
        self.assertEqual(receipt['deadline_extensions'], 1)
        self.assertGreater(receipt['remote_deadline'], self.now)
        self.assertTrue(saved)

    def test_usage_limit_is_reported_as_a_failed_agent(self):
        answer = agent.agent_wait(
            "You've hit your usage limit. Visit https://chatgpt.com/settings/usage "
            "or try again at Dec 15th, 2026 10:58 AM.", 1)
        self.assertEqual(answer['status'], 'blocked')
        self.assertEqual(answer['failure_kind'], 'quota')
        self.assertIn('额度用尽', answer['reason'])

    def test_agent_receipt_wrapped_in_a_note_is_still_parsed(self):
        result = agent.parse_result('我先查了台账。\n{"status":"ready","database":"d_root_project_x"}')
        self.assertEqual(result['status'], 'ready')

    def test_codex_memory_crash_waits_instead_of_failing_the_gap(self):
        req = dispatch.request(self.row, 'check', 'oom-check', {})
        client = Mock()
        client.tool.side_effect = [
            {'result': {'session_id': 'oom-session'}},
            {'result': {'status': 'idle', 'last_result': {
                'is_error': True, 'result': 'memory allocation of 393216 bytes failed'}}},
        ]
        with (patch.object(agent, 'link_for', return_value=('rpa_E', {'command': 'mock'})),
              patch.object(agent, 'StdioLink', return_value=client),
              patch.object(agent, 'require_online_peer')):
            receipt = {}
            self.assertIsNone(agent.remote_poll(req, receipt, Mock()))
            answer = agent.remote_poll(req, receipt, Mock())
        self.assertEqual(answer['status'], 'wait')
        self.assertIn('内存不足', answer['reason'])

    def test_prepared_patch_accepts_command_result_tests_and_agent_job_folder(self):
        req = dispatch.request(self.row, 'prepare_repair', 'c'*32, {})
        result = dict(status='prepared', base='a'*40, revision='b'*40,
                      patch_root='D:/' + 'd'*32 + '/patch', files=['collector.py'],
                      tests=dict(failure_case={'command': 'x', 'result': 'passed'},
                                 normal_case={'command': 'y', 'result': 'passed'},
                                 idempotency={'command': 'z', 'result': 'passed'}),
                      reason='fixed', defect_evidence={'file': 'f', 'limitation': 'l', 'test': 't'})
        self.assertTrue(dispatch.valid_patch(req, result))

    def test_tiktok_creator_plan_accepts_numeric_shop_id(self):
        row = dict(self.row, source_type='rpa_D', job_code='five_rpa:tiktok_creator',
                   table_name='tiktok_shop_creator_order_detail_daily', account_id=-2, account_name='WIS.VN')
        plan = dict(database='d_root_project_voyager_db', table='tiktok_shop_creator_order_detail_daily',
                    account_column='shop_id', account_value='7495805375576902554',
                    date_column='order_local_date', business_day=row['period'], entry='e', locking='l')
        with patch.object(dispatch, 'query',
                          return_value=[{'COLUMN_NAME': 'shop_id'}, {'COLUMN_NAME': 'order_local_date'}]):
            self.assertTrue(dispatch.plan_ok(None, row, plan))

    def test_repair_round_that_cannot_start_retries_until_two_rounds(self):
        previous = {'plan': {'table': 'detail'}, 'patch': {'base': 'a'*40}, 'prepared_for': 1}
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        result = dict(status='blocked', reason='页面读不到目标日期，回补入口未启动')
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            req = dispatch.request(self.row, 'repair', 'r1', dict(previous))
            dispatch.complete(self.db, None, {'id': req['ref']}, gap, req, result)
            gap = self.db.execute('SELECT state,attempts FROM gap').fetchone()
            self.assertEqual((gap['state'], gap['attempts']), ('waiting', 0))
            req2 = dispatch.request(self.row, 'repair', 'r2', dict(previous, repair_rounds=1))
            dispatch.complete(self.db, None, {'id': req2['ref']}, self.db.execute('SELECT * FROM gap').fetchone(),
                              req2, result)
        gap = self.db.execute('SELECT state,attempts FROM gap').fetchone()
        self.assertEqual((gap['state'], gap['attempts']), ('blocked', 0))

    def test_login_blocked_check_keeps_retrying_instead_of_ending(self):
        req = dispatch.request(self.row, 'check', 'login-block', {})
        result = dict(status='blocked', reason='登录失败，页面跳到认证入口，保存的登录信息未自动填充')
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': req['ref']}, gap, req, result)
        gap = self.db.execute('SELECT state,attempts FROM gap').fetchone()
        self.assertEqual((gap['state'], gap['attempts']), ('waiting', 0))

    def test_environment_denied_check_retries_instead_of_closing_at_zero(self):
        req = dispatch.request(self.row, 'check', 'sandbox-denied', {})
        result = dict(status='blocked', reason='本机只读数据库连接被沙箱拒绝，审批请求失败')
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': req['ref']}, gap, req, result)
        gap = self.db.execute('SELECT state,attempts FROM gap').fetchone()
        self.assertEqual((gap['state'], gap['attempts']), ('waiting', 0))

    def test_tested_inplace_fix_waits_for_one_scoped_run(self):
        req = dispatch.request(self.row, 'prepare_repair', 'inplace-fix', {'preflight_repair': True})
        result = dict(status='ready', inplace_fix=True, backup_root=r'C:\repair\backup',
                      modified_files=['collector.py'], tests={k:'PASS' for k in ('failure_case','normal_case','idempotency')},
                      file_manifest={'collector.py':{'before_sha256':'a'*64,'after_sha256':'b'*64}},
                      database='d_root_project_x', table=self.row['table_name'],
                      account_column='shop', account_value=self.row['account_name'],
                      date_column='day', entry='collector.py --day', locking='production lock',
                      reason='原地热修通过测试')
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': req['ref']}, gap, req, result)
        gap = self.db.execute('SELECT state FROM gap').fetchone()
        self.assertEqual(gap['state'], 'waiting')
        evidence = json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertTrue(evidence['inplace_fix'])
        self.assertEqual(evidence['modified_files'], ['collector.py'])

    def test_environment_denied_repair_retries_before_closing_at_zero(self):
        req = dispatch.request(self.row, 'prepare_repair', 'baseline-missing', {'preflight_repair': True})
        result = dict(status='blocked', reason_code='maintenance_base_missing_collector',
                      reason='原生产入口只存在于正式工作区的未跟踪文件中，需要维护基线才能准备受限补丁')
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': req['ref']}, gap, req, result)
            self.assertEqual(self.db.execute('SELECT state FROM gap').fetchone()[0], 'waiting')
            gap = self.db.execute('SELECT * FROM gap').fetchone()
            spent = dict(req, previous={'retry_phase_count': dispatch.SAFE_PHASE_RETRIES})
            dispatch.complete(self.db, None, {'id': 'baseline-missing-2'}, gap, spent, result)
            self.assertEqual(self.db.execute('SELECT state FROM gap').fetchone()[0], 'blocked')

    def test_scoped_repair_continues_in_owner_session_and_ignores_prior_turn(self):
        req = dispatch.request(self.row, 'check', 'owner-check', {})
        req['source_turn'] = dict(peer='rpa_E', session_id='owner-session', turns=1)
        result = dict(status='repair_required', reason_code='collector_defect', reason='店铺标签已变更',
                      defect_evidence=dict(file='collector.py:42', limitation='只识别旧标签', test='用当前页面样本复现'))
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'release'), patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':req['ref']}, gap, req, result)
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(flight['phase'], 'prepare_repair')
        request = json.loads(flight['receipt'])['req']
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0], 0)
        request.pop('automatic_report_day')  # The fixture's clock is independent of the host clock.
        client = Mock()
        prior_result = {'status':'completed','result':{'status':'idle','turns':1,'queued':0,
                       'last_result':{'result':json.dumps(result)}}}
        prepared = {'status':'prepared','ref':request['ref']}
        wrong_turn = {'status':'completed','result':{'status':'idle','turns':2,'queued':0,
                      'last_result':{'result':json.dumps(dict(prepared,ref='unrelated'))}}}
        finished = {'status':'completed','result':{'status':'idle','turns':2,'queued':0,
                    'last_result':{'result':json.dumps(prepared)}}}
        client.tool.side_effect = [
            {'status':'completed','id':'relay-followup','result':{'session_id':'owner-session','queued':1}},
            prior_result, wrong_turn, finished,
        ]
        receipt = {}
        with (patch.object(agent, 'remote_target', return_value=('rpa_E', {})),
              patch.object(agent, 'StdioLink', return_value=client), patch.object(agent, 'require_online_peer')):
            self.assertIsNone(agent.remote_poll(request, receipt, Mock()))
            self.assertIsNone(agent.remote_poll(request, receipt, Mock()))
            self.assertEqual(agent.remote_poll(request, receipt, Mock())['status'], 'uncertain')
            self.assertEqual(agent.remote_poll(request, receipt, Mock()), prepared)
        self.assertEqual([call.args[0] for call in client.tool.call_args_list],
                         ['send_message','read_session','read_session','read_session'])
        self.assertEqual(client.tool.call_args_list[0].kwargs['client_id'], request['ref'])
        self.assertEqual(receipt['source_turn'], dict(peer='rpa_E', session_id='owner-session', turns=2))

    def test_automatic_owner_repairs_and_verifies_scope_in_one_session(self):
        messages = []
        authorized = set()
        session = 'e-owner-session'
        plan = dict(database='d_root_project_orders', table='detail', account_column='shop_id',
                    account_value=12, date_column='biz_day', entry='collector --account --day', locking='source lock')
        defect = dict(file='collector.py:42', limitation='英文日期控件变更', test='当前页面样本失败')

        def hold(_conn, _gap, _row, ref, _phase):
            authorized.add(ref)
            return True

        def relay(tool, **args):
            if tool in ('start_session','send_message'):
                req = json.loads(args['text'].rsplit('\n',1)[1])
                self.assertIn(req['ref'], authorized)
                self.assertEqual((req['scope']['account_id'],req['scope']['business_day']), (12,'2026-12-08'))
                messages.append((tool,args.get('session_id'),req))
                return {'status':'completed','id':f'relay-{len(messages)}','result':{'session_id':session}}
            self.assertEqual(tool, 'read_session')
            self.assertEqual(args['session_id'], session)
            req = messages[-1][2]
            if req['phase']=='check':
                result = dict(status='repair_required',reason_code='collector_defect',defect_evidence=defect)
            elif req['phase']=='prepare_repair':
                result = dict(status='prepared',plan=plan,reason='单日隔离样本已通过',base='a'*40,revision='b'*40,
                              patch_root=f"C:/isolated/{req['ref']}/patch",files=['collector.py'],
                              tests=dict(failure_case='passed',normal_case='passed',idempotency='passed'))
            else:
                self.assertEqual(req['phase'], 'repair')
                self.assertEqual(req['previous']['plan'], plan)
                result = dict(status='completed',started=True,terminal=True,run_id='source-job',platform_empty=True)
                self.ledger[51] = dict(self.row,state='EMPTY',rows_count=0,
                                      reported_at=self.reported+timedelta(seconds=940),reason='platform_no_data')
            return {'status':'completed','result':{'status':'idle','turns':len(messages),'queued':0,
                    'last_result':{'result':json.dumps(dict(result,ref=req['ref']))}}}

        def catalog(_conn, sql, params):
            if 'information_schema.tables' in sql:
                return [{'schema_name':'d_root_project_orders'}]
            if 'information_schema.columns' in sql:
                return [{'COLUMN_NAME':name} for name in params[-2:]]
            self.fail('unexpected catalog query')

        client = Mock()
        client.tool.side_effect = relay
        source_clock = Mock(wraps=datetime)
        source_clock.now.side_effect = lambda tz=None: datetime.fromtimestamp(self.now, tz)
        with (patch.object(dispatch, 'held', side_effect=hold), patch.object(dispatch, 'release'),
              patch('solution_memory.lookup', return_value={'status':'miss','cases':[]}),
              patch.object(dispatch, 'query', side_effect=catalog), patch.object(dispatch, 'one', return_value={'n':0}) as count,
              patch.object(agent, 'remote_target', return_value=('rpa_E',{})),
              patch.object(agent, 'StdioLink', return_value=client), patch.object(agent, 'require_online_peer'),
              patch.object(agent, 'datetime', source_clock)):
            for _ in range(10):
                with self.db:
                    self.db.execute('UPDATE indexed_cursor SET live_at=?',(self.now,))
                self.cycle()
        self.assertEqual([(tool,sid,req['phase']) for tool,sid,req in messages],
                         [('start_session',None,'check'),('send_message',session,'prepare_repair'),
                          ('send_message',session,'repair')])
        self.assertEqual(count.call_args.args[2],(12,datetime(2026,12,8).date(),datetime(2026,12,9).date()))
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap').fetchone()),('closed',1))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM dispatch').fetchone()[0],0)

    def test_delivered_or_potentially_submitted_gap_cannot_be_reclaimed(self):
        self.old_delivery()
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.enqueue_due(self.db, None, indexed=True)
            dispatch.enqueue_due(self.db, None, pilot=self.row['id'])
        self.assertIsNone(self.db.execute('SELECT * FROM dispatch').fetchone())

    def test_original_running_session_is_read_without_restarting_it(self):
        self.old_delivery()
        client = Mock()
        client.tool.return_value = {'status': 'completed', 'result': {'status': 'running', 'queued': 0}}
        with (patch.object(delivery, 'remote_target', return_value=('rpa_E', {})),
              patch.object(delivery, 'StdioLink', return_value=client)):
            self.cycle()
        client.tool.assert_called_once_with('read_session', peer='rpa_E', session_id='original-session', limit=1)
        self.assertIsNone(self.db.execute('SELECT * FROM dispatch').fetchone())
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0], 0)

    def test_idle_session_first_gets_a_read_only_audit(self):
        self.old_delivery()
        client = Mock()
        client.tool.return_value = {'status': 'completed', 'result': {
            'status': 'idle', 'queued': 0, 'last_result': {'result': '本次已结束'}}}
        with (patch.object(delivery, 'remote_target', return_value=('rpa_E', {})),
              patch.object(delivery, 'StdioLink', return_value=client)):
            self.cycle()
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(flight['phase'] if flight else None, 'delivery_audit')
        self.assertEqual(json.loads(flight['receipt'])['req']['delivery']['session_id'], 'original-session')

    def test_failed_audit_is_rechecked_before_same_day_backfill(self):
        gap_id, ref = self.old_delivery()
        with self.db:
            self.db.execute("UPDATE gap SET state='uncertain' WHERE id=?", (gap_id,))
            self.db.execute("INSERT INTO delivery_followup VALUES(?, 'blocked', 0)", (gap_id,))
        client = Mock()
        client.tool.return_value = {'status': 'completed', 'result': {
            'status': 'idle', 'queued': 0, 'last_result': {'result': '已结束'}}}
        with (patch.object(delivery, 'remote_target', return_value=('rpa_E', {})),
              patch.object(delivery, 'StdioLink', return_value=client)):
            self.cycle()
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertIsNotNone(flight)
        self.assertEqual(flight['phase'], 'delivery_audit')
        req = json.loads(flight['receipt'])['req']
        gap = self.db.execute('SELECT * FROM gap WHERE id=?', (gap_id,)).fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, flight, gap, req, dict(
                status='audited', original_ref=ref, ledger_id=51, quiescent=True,
                evidence='原会话及生产日志均无调度记录', runs=[]))
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertIsNotNone(flight)
        self.assertEqual(flight['phase'], 'check')

    def test_original_audit_timeout_keeps_reservation_and_schedules_review(self):
        gap_id, ref = self.old_delivery()
        req = dispatch.request(self.row, 'delivery_audit', 'audit-timeout', {})
        req['delivery'] = {'ref': ref, 'session_id': 'original-session'}
        gap = self.db.execute('SELECT * FROM gap WHERE id=?', (gap_id,)).fetchone()
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': 'audit-timeout'}, gap, req, dict(
                status='uncertain', reason='远端会话等待超时'))
        self.assertEqual(tuple(self.db.execute(
            'SELECT state,attempts FROM gap WHERE id=?', (gap_id,)).fetchone()), ('uncertain', 0))
        self.assertTrue(dispatch.overlaps_original_delivery(self.db, gap))
        self.assertGreater(self.db.execute('SELECT poll_after FROM delivery_followup').fetchone()[0], self.now)

    def test_read_only_audit_adopts_actual_finished_runs_and_their_cooldown(self):
        gap_id, ref = self.old_delivery()
        req = dispatch.request(self.row, 'delivery_audit', 'audit-1', {})
        req['delivery'] = {'ref': ref, 'session_id': 'original-session'}
        finished = datetime.fromtimestamp(self.now, BEIJING) - timedelta(seconds=30)
        result = dict(status='audited', original_ref=ref, ledger_id=51, quiescent=True,
                      evidence={'run_log':'调度日志'},
                      runs=[dict(phase='execute', status='failed', run_id='earlier-run', ended_at=finished.isoformat())])
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'release'), patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id': 'audit-1'},
                              self.db.execute('SELECT * FROM gap WHERE id=?', (gap_id,)).fetchone(), req, result)
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts,due FROM gap').fetchone()),
                         ('waiting', 1, self.now + 270))
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':'audit-2'},
                              self.db.execute('SELECT * FROM gap WHERE id=?',(gap_id,)).fetchone(), req, result)
        self.assertEqual(self.db.execute('SELECT attempts FROM gap WHERE id=?',(gap_id,)).fetchone()[0],1)

    def test_preflight_counts_proven_prior_backfill_once_without_launching_a_job(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=51').fetchone()
        req = dispatch.request(self.row, 'check', 'check-1', {})
        ended = datetime.fromtimestamp(self.now - 30, BEIJING).isoformat()
        observed = dict(status='audited', original_ref=req['ref'], ledger_id=51, quiescent=True,
                        evidence='原回补请求号与目标表、账号和日期均匹配',
                        runs=[dict(phase='execute', status='failed', run_id='original-job', ended_at=ended)])
        result = dict(status='blocked', ref=req['ref'], reason='平台拒绝登录', observed_backfills=observed)
        with (patch.object(dispatch, 'latest', return_value=self.row), patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.complete(self.db, None, {'id':'check-1'}, gap, req, result)
        gap = self.db.execute('SELECT state,attempts,due FROM gap').fetchone()
        self.assertEqual((gap['state'], gap['attempts']), ('waiting', 1))
        self.assertGreaterEqual(gap['due'], self.now + 270)

    def test_read_only_audit_does_not_open_new_work_when_monitor_is_stale(self):
        self.old_delivery()
        self.observe(dict(self.row, id=52, source_type='rpa_C', table_name='another_table'))
        with self.db:
            self.db.execute('UPDATE indexed_cursor SET live_at=0')
        client = Mock()
        client.tool.return_value = {'status': 'completed', 'result': {
            'status': 'idle', 'queued': 0, 'last_result': {'result': '已结束'}}}
        with (patch.object(delivery, 'remote_target', return_value=('rpa_E', {})),
              patch.object(delivery, 'StdioLink', return_value=client)):
            self.cycle()
        self.assertEqual([r['phase'] for r in self.db.execute('SELECT phase FROM dispatch')], ['delivery_audit'])

    def test_yesterdays_submission_never_sends_an_alert_today(self):
        with self.db:
            self.db.execute("UPDATE gap SET attempts=2,state='blocked'")
        self.now += 86400
        with (patch.object(dispatch, 'query', return_value=[self.row]),
              patch('dashboard.physical_tables', return_value={'detail':['d_root_project_orders']}),
              patch.object(dispatch.subprocess, 'run') as send,
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.notify(self.db, None, {'lark_node':'node', 'lark_entry':'cli', 'recipient':'test-user'})
        send.assert_not_called()
        self.assertIsNone(self.db.execute('SELECT id FROM notification').fetchone())

    def test_historical_day_reported_today_is_dispatched_without_intermediate_alert(self):
        old = dict(self.row, id=52, period='2026-11-10', source_type='rpa_C', table_name='history_detail')
        self.observe(old)
        self.cycle()
        self.assertEqual({r['machine'] for r in self.db.execute('SELECT machine FROM dispatch')}, {'rpa_E', 'rpa_C'})
        with self.db:
            self.db.execute("UPDATE gap SET state='blocked' WHERE ledger=52")
            gap_id = self.db.execute('SELECT id FROM gap WHERE ledger=52').fetchone()[0]
            self.db.execute('INSERT INTO notification(id,gaps,body) VALUES(?,?,?)',
                            ('old-outbox',json.dumps([gap_id]),'old message'))
        with (patch.object(dispatch, 'query', return_value=[old]),
              patch('dashboard.physical_tables', return_value={'detail':['d_root_project_orders']}),
              patch.object(dispatch.subprocess, 'run') as send,
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.notify(self.db, None, {'lark_node':'node', 'lark_entry':'cli', 'recipient':'test-user'})
        send.assert_not_called()
        self.assertEqual(self.db.execute('SELECT receipt FROM notification').fetchone()[0], 'suppressed_intermediate')

    def test_old_audit_without_a_source_receipt_is_not_resent_on_restart(self):
        old = dict(self.row, id=52, period='2026-11-10', source_type='api')
        self.observe(old)
        self.now += 2*86400
        gap = self.db.execute('SELECT id FROM gap WHERE ledger=52').fetchone()[0]
        req = dispatch.request(old, 'delivery_audit', 'old-audit', {})
        with self.db:
            self.db.execute("UPDATE gap SET state='assigned' WHERE id=?", (gap,))
            receipt = dict(req=req, guard=True, submission_started=True)
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',
                            ('old-audit',gap,'api','detail','delivery_audit',json.dumps(receipt),self.now))
        with patch.object(dispatch, 'local_poll', return_value=None) as poll:
            self.cycle()
        poll.assert_not_called()
        self.assertIsNone(self.db.execute("SELECT id FROM dispatch WHERE id='old-audit'").fetchone())

    def test_notification_counts_only_accounts_in_this_stage(self):
        other = dict(self.row, id=52, account_id=34, account_name='Shop B')
        self.observe(other)
        with self.db:
            self.db.execute("UPDATE gap SET attempts=5,state='blocked',due=? WHERE ledger=51", (self.now-90,))
            gap_id=self.db.execute('SELECT id FROM gap WHERE ledger=51').fetchone()[0]
            self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                            ('final-repair',gap_id,'repair',json.dumps({'repair_attempts':2}),self.now-1))
        with (patch.object(dispatch, 'query', return_value=[self.row, other]),
              patch('dashboard.physical_tables', return_value={'detail':['d_root_project_orders']}),
              patch.object(dispatch.subprocess, 'run', return_value=Mock(returncode=0, stdout='{"message_id":"om_test"}')) as send,
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.notify(self.db, None, {'lark_node':'node', 'lark_entry':'cli', 'recipient':'test-user'})
        message = send.call_args.args[0][send.call_args.args[0].index('--text') + 1]
        for text in ('E 机', 'd_root_project_orders.detail', '2026-12-08', 'Shop A', '回补：5 次'):
            self.assertIn(text, message)
        self.assertNotIn('Shop B', message)
        self.assertEqual(message.count('回补：'), 1)

    def test_unresolved_original_fences_same_table_period_on_another_computer(self):
        self.old_delivery()
        other = dict(self.row, id=52, source_type='rpa_C', table_name='d_root_project_orders.detail')
        self.observe(other)
        gap = self.db.execute('SELECT id FROM gap WHERE ledger=52').fetchone()[0]
        req = dispatch.request(other, 'execute', 'other-request', {'plan':{}})
        with self.db:
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',
                            ('other-request',gap,'rpa_C','detail','execute',json.dumps({'req':req}),self.now))
        with (patch.object(dispatch.time, 'time', return_value=self.now),
              patch.object(dispatch, 'held') as hold, patch.object(dispatch, 'remote_poll') as remote):
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
        hold.assert_not_called()
        remote.assert_not_called()
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap WHERE id=?',(gap,)).fetchone()),
                         ('waiting', 0))

    def test_a_completed_backfill_needs_matching_original_row_count(self):
        row = dict(self.row, id=53, table_name='d_root_project_orders.detail', state='READY', rows_count=12,
                   reported_at=self.reported+timedelta(minutes=16))
        baseline = dict(row, state='UNKNOWN', reported_at=self.reported)
        self.observe(baseline)
        plan = dict(database='d_root_project_orders', table='detail', account_column='shop_id', account_value=12,
                    date_column='biz_day', entry='collector --account --day', locking='production lock')
        req = dispatch.request(row, 'execute', 'finished', {'plan':plan})
        req['baseline_reported'] = str(self.reported)
        result = dict(status='completed', started=True, terminal=True, run_id='finished', full_scope_verified=True)
        with (patch.object(dispatch, 'latest', return_value=row), patch.object(dispatch, 'release'),
              patch('solution_memory.case_payload', return_value=None),
              patch.object(dispatch, 'query', return_value=[{'COLUMN_NAME':'shop_id'}, {'COLUMN_NAME':'biz_day'}]),
              patch.object(dispatch, 'one', return_value={'n':11}) as count):
            gap = self.db.execute('SELECT * FROM gap ORDER BY id DESC LIMIT 1').fetchone()
            dispatch.complete(self.db, None, {'id':'first'}, gap, req, result)
            self.assertEqual(self.db.execute('SELECT state FROM gap WHERE id=?',(gap['id'],)).fetchone()[0], 'review')
            self.assertEqual(count.call_args.args[2], (12,datetime(2026,12,8).date(),datetime(2026,12,9).date()))
            count.return_value = {'n':12}
            dispatch.complete(self.db, None, {'id':'second'}, gap, req, result)
        self.assertEqual(self.db.execute('SELECT state FROM gap WHERE id=?',(gap['id'],)).fetchone()[0], 'closed')

    def test_terminal_receipt_waits_for_matching_database_evidence(self):
        req = dispatch.request(self.row, 'execute', 'original', {'plan': {'table': 'detail'}})
        req['baseline_reported'] = str(self.reported)
        result = dict(status='completed', started=True, terminal=True, run_id='real-run')
        with self.db:
            self.db.execute("UPDATE gap SET state='assigned'")
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)', (
                req['ref'], 1, self.row['source_type'], 'detail', 'execute',
                json.dumps(dict(req=req, result=result, result_at=self.now)), self.now))
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        ready = dict(self.row, state='READY', rows_count=12, reported_at=self.reported+timedelta(minutes=16))
        with (patch.object(dispatch, 'latest', return_value=ready),
              patch.object(dispatch, 'verify', side_effect=[False, True]),
              patch('solution_memory.case_payload', return_value=None),
              patch.object(dispatch, 'release') as release,
              patch.object(dispatch, 'remote_poll') as remote,
              patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.run_flight(self.db, None, flight)
            self.assertEqual(self.db.execute('SELECT state FROM gap').fetchone()[0], 'assigned')
            release.assert_not_called()
            dispatch.run_flight(self.db, None, flight)
            self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap').fetchone()),
                             ('closed', 1))
            release.assert_called_once()
            remote.assert_not_called()

    def test_dedicated_wis_table_verifies_only_its_confirmed_shop_and_day(self):
        row = dict(self.row, source_type='rpa_D', job_code='voyage:tiktok_us_orders', table_name='ttus_wis_shop_order_record',
                   account_id=-3, state='READY', rows_count=3)
        plan = dict(database='d_root_project_voyager_db', table=row['table_name'], account_column=None,
                    account_value=-3, business_day=row['period'], date_column='created_time',
                    entry='repair_tiktok_us_orders', locking='original route and shop locks')
        with patch.object(dispatch, 'one', side_effect=[{'COLUMN_NAME':'created_time'}, {'n':3}]) as query:
            self.assertTrue(dispatch.verify(None, row, plan, {'full_scope_verified':True}))
            self.assertEqual(query.call_args.args[2],
                             (datetime(2026, 12, 8).date(), datetime(2026, 12, 9).date()))
            self.assertFalse(dispatch.plan_ok(None, row, dict(plan, account_value=-4)))
            self.assertFalse(dispatch.plan_ok(None, row, dict(plan, business_day='2026-12-07')))
            self.assertFalse(dispatch.plan_ok(None, dict(row, source_type='rpa_C'), plan))

    def test_bracketed_ledger_alias_matches_the_plain_shop_name(self):
        row = dict(self.row, source_type='rpa_C', job_code='pdd_daily.example',
                   table_name='pdd_shop_live_daily_data', account_id=None,
                   account_name='拼多多墨雪官方旗舰店 [pdd_moxue_official]')
        plan = dict(account_column='shop_name', account_value='拼多多墨雪官方旗舰店')
        self.assertTrue(dispatch.account_matches(None, row, plan, None, None))
        self.assertTrue(dispatch.account_matches(
            None, row, dict(plan, account_value='pdd_moxue_official'), None, None))
        self.assertTrue(dispatch.account_matches(
            None, row, dict(plan, account_value=row['account_name']), None, None))
        self.assertFalse(dispatch.account_matches(
            None, row, dict(plan, account_value='拼多多可麦官方旗舰店'), None, None))
        self.assertEqual(dispatch.account_names(dict(row, account_name=None)), set())

    def test_running_preflight_stays_on_the_same_session_past_initial_deadline(self):
        req = {'phase':'check'}
        receipt = {'session':'existing', 'source_active':True}
        with (patch.object(dispatch.time, 'time', return_value=self.now+1) as clock,
              patch.object(dispatch, 'remote_poll', return_value={'status':'ready'}) as remote):
            self.assertEqual(dispatch.poll_remote_until(req, receipt, Mock(), self.now), {'status':'ready'})
            self.assertEqual(remote.call_args.args[1]['session'], 'existing')
            clock.return_value = self.now + dispatch.COOLDOWN + 1
            self.assertIsNone(dispatch.poll_remote_until(req, receipt, Mock(), self.now))
            self.assertEqual(receipt['deadline_extensions'], 1)
            receipt['deadline_extensions'] = 2  # Both extensions already used.
            clock.return_value = receipt['remote_deadline'] + dispatch.COOLDOWN + 1
            self.assertTrue(dispatch.poll_remote_until(req, receipt, Mock(), receipt['remote_deadline'])['retryable'])
            remote.assert_called_once()

    def test_proven_collector_failure_goes_to_repair_after_first_run(self):
        req = dispatch.request(self.row, 'execute', 'original', {'plan': {'table': 'detail'}})
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        defect = dict(file='collector.py:21', limitation='解析时间格式失败', test='复现输入保留时区后缀')
        result = dict(status='failed', started=True, terminal=True, run_id='real-run',
                      reason_code='collector_defect', defect_evidence=defect)
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'release'),
              patch.object(dispatch.time, 'time', return_value=self.now) as clock):
            dispatch.complete(self.db, None, {'id':'original'}, gap, req, result)
            clock.return_value += dispatch.COOLDOWN
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(flight['phase'], 'prepare_repair')
        self.assertEqual(tuple(self.db.execute('SELECT attempts FROM gap').fetchone()), (1,))

    def test_only_audit_of_the_same_request_can_retry_a_missing_launch(self):
        req = dispatch.request(self.row, 'execute', 'original', {'plan': {'table': 'detail'}})
        receipt = dict(req=req, result={'status':'uncertain'}, audit_needed=True,
                       audit={'ref':'read-only-audit', 'deadline':self.now+300})
        with self.db:
            self.db.execute("UPDATE gap SET state='uncertain'")
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)', (
                req['ref'], 1, self.row['source_type'], 'detail', 'execute', json.dumps(receipt), self.now))
        answer = dict(status='not_started', original_ref='another-request',
                      reason='没有启动', evidence='来源调度记录')
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'poll_remote_until', return_value=answer),
              patch('solution_memory.lookup', return_value={'status':'miss','cases':[]}),
              patch.object(dispatch, 'release') as release,
              patch.object(dispatch.time, 'time', return_value=self.now) as clock):
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
            self.assertEqual(self.db.execute('SELECT state FROM gap').fetchone()[0], 'uncertain')
            release.assert_not_called()
            answer['original_ref'] = req['ref']
            clock.return_value += dispatch.REMOTE_RETRY_INTERVAL
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
            self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap').fetchone()), ('waiting', 0))
            release.assert_called_once()

    def test_normal_entry_observes_all_five_attempts_and_sends_the_final_alert(self):
        def refresh_monitor():
            with self.db:
                self.db.execute('UPDATE indexed_cursor SET live_at=?', (self.now,))

        actual = []
        plan = dict(status='ready', database='d_root_project_orders', table='detail', account_column='shop_id',
                    account_value=12, date_column='biz_day', entry='collector --account --day', locking='production lock')

        def source(req, *_args):
            phase = req['phase']
            if phase == 'check':
                return plan
            if phase == 'prepare_repair':
                return dict(status='prepared', base='a'*40, revision='b'*40, patch_root=f"C:/isolated/{req['ref']}/patch",
                            files=['collector.py'], tests=dict(failure_case='passed', normal_case='passed',
                                                              idempotency='passed'), reason='scoped patch',
                            defect_evidence='parser mismatch confirmed in a retained sample')
            actual.append((phase, self.now))
            return dict(status='failed', started=True, terminal=True, run_id=req['ref'], reason='still missing')

        def query(_conn, sql, params):
            if 'information_schema.tables' in sql:
                return [{'schema_name':'d_root_project_orders'}]
            if 'information_schema.columns' in sql:
                return [{'COLUMN_NAME': name} for name in params[-2:]]
            return [self.ledger[ledger] for ledger in params]

        with (patch.object(dispatch, 'poll_remote_until', side_effect=source),
              patch.object(dispatch, 'held', return_value=True), patch.object(dispatch, 'release'),
              patch('solution_memory.lookup', return_value={'status':'miss','cases':[]}),
              patch.object(dispatch, 'query', side_effect=query),
              patch('dashboard.physical_tables', return_value={'detail':['d_root_project_orders']}),
              patch.object(dispatch.subprocess, 'run', return_value=Mock(returncode=0, stdout='{"message_id":"om_test"}')) as send):
            phases = ('check', 'execute', 'execute', 'execute', 'prepare_repair', 'repair', 'prepare_repair', 'repair')
            for step, phase in enumerate(phases):
                refresh_monitor()
                self.cycle()
                flight = self.db.execute('SELECT phase FROM dispatch').fetchone()
                self.assertEqual(flight['phase'] if flight else None, phase)
                self.cycle()
                send.assert_not_called()
                if phase in {'execute','repair'} and step < len(phases)-1:
                    self.now += 299
                    refresh_monitor()
                    self.cycle()
                    self.assertIsNone(self.db.execute('SELECT phase FROM dispatch').fetchone())
                    self.now += 1
            self.now += 45
            refresh_monitor()
            self.cycle()
            self.cycle()
            send.assert_called_once()

        self.assertEqual([phase for phase, _ in actual], ['execute','execute','execute','repair','repair'])
        self.assertEqual([later[1]-earlier[1] for earlier,later in zip(actual,actual[1:])], [300]*4)
        self.assertEqual(tuple(self.db.execute('SELECT attempts,state FROM gap').fetchone()), (5,'blocked'))
        self.assertEqual(self.db.execute('SELECT receipt FROM notification').fetchone()[0], 'om_test')
