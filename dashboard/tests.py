import json
import sqlite3
import tempfile
from contextlib import closing, contextmanager
import unittest
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient

from agent_backfill import dispatch_job, prepare_job
from agent_check import AgentChecks, link_for
from dashboard import action_for, create_app, expected_rows, inspect_scope, known_accounts, ledger_snapshot, public_agent_check
from deploy import i_ai_link, i_five_rpa, i_xhs_order_sms_patch
from i_production import PROTOCOL as I_PROTOCOL
from native_backfill import NativeError, allowed_scope, checked_scope, proposal_from, source_scope, validate_plan
from pdd_backfill import ACCOUNT_ID as G_ACCOUNT_ID, REVIEW_EXIT, SHOP_CODE as G_SHOP_CODE, run_scope
from routes import ALI_UD, C_JD_ADS, JD_LOGISTICS, JD_UNION, PDD_CASH, XHS, ledger_account_id, route_for
from storage import SOURCE, TABLE, TASK, classify, precheck, verify
import unknown_agent
import unknown_dispatch
from worker import command, repeat_confirmed_empty, run_job, scheduler_lock


class SharedCaseDispatchTests(unittest.TestCase):
    def setUp(self):
        self.cases = {'status': 'hit', 'cases': [{'case_id': 'a' * 32, 'notes': '按业务日核对官方报表。'}]}

    def test_manual_dispatch_sends_case_and_reuses_the_same_context(self):
        client = Mock()
        client.tool.side_effect = [
            {'peers': [{'peer': 'rpa_D', 'online': True}]},
            {'status': 'pending', 'id': 'pending-request'},
        ]

        @contextmanager
        def link(_):
            yield 'rpa_D', client

        with (tempfile.TemporaryDirectory() as directory,
              patch('agent_check.linked', link),
              patch('agent_check.case_context', return_value=self.cases) as lookup):
            checks = AgentChecks(Path(directory) / 'agent-checks.sqlite3')
            request = checks.create('rpa_D', 'target_table', '2026-12-08', ['job'],
                                    {'ledger_id': 123, 'availability_reason': 'collector_failed'})
            self.assertEqual(request['state'], 'SUBMIT_UNKNOWN')
            self.assertIn(self.cases['cases'][0]['notes'], client.tool.call_args.kwargs['text'])
            self.assertEqual(json.loads(request['case_context']), self.cases)
            lookup.assert_called_once_with('target_table', 'collector_failed', request['id'])

    def test_manual_failure_looks_up_cases_again(self):
        with tempfile.TemporaryDirectory() as directory:
            checks = AgentChecks(Path(directory) / 'agent-checks.sqlite3')
            receipt = checks.execution({'id': 'run', 'source_type': 'rpa_D', 'table_name': 'target_table',
                                        'period': '2026-12-08', 'job_code': 'job'}, {})
            with patch('agent_check.review_failed_case', return_value=self.cases) as review:
                checks.review_failure(receipt, 'collector_failed')
                checks.review_failure(receipt, 'collector_failed')
            review.assert_called_once_with('rpa_D', 'target_table', 'collector_failed', receipt['id'], scope={})
            self.assertEqual(json.loads(checks.get(receipt['id'])['case_context'])['failure'], self.cases)


class IProductionTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(id=346905, source_type='rpa_I', job_code='tmall-sold-order',
                        table_name='tmall_sold_order_daily', period='2026-12-06', period_type='day',
                        account_id=-1087482580659205143, account_name='店铺｜kono旗舰店 / shop_code=kono',
                        state='UNKNOWN', reason='COLLECT_FAILED')
        self.plan = dict(database=i_ai_link.DATABASE, table='tmall_sold_order_daily',
                         date_column='payment_date', account_column='shop_code',
                         audit_tables=['tmall_sold_order_daily_sync'], protocol=I_PROTOCOL,
                         job_code=self.row['job_code'], account_id=self.row['account_id'],
                         account_value='kono', single_table=True, account_access_verified=True,
                         execution_ready=True, entry='tmall_orders.main')

    def test_wis_scoped_orders_uses_native_mapping_and_native_reporter(self):
        scope = dict(ledger_id=330590, job_code='five_rpa.xhs_orders.wis', table=i_five_rpa.TABLE,
                     source_type='rpa_I', account_id=98, business_day='2026-12-06')
        reply = dict(job_code=scope['job_code'], account_id=98, brand='WIS')
        with patch.object(i_ai_link, 'read_output', return_value=json.dumps(reply)) as check:
            proposal, root, command = i_ai_link.resolve(scope)
        self.assertEqual(check.call_args.args[0], [*command, '--check'])
        row = dict(id=scope['ledger_id'], source_type='rpa_I', job_code=scope['job_code'],
                   account_id=98, account_name='WIS旗舰店', table_name=scope['table'],
                   period='2026-12-06', period_type='day')
        scope = dict(validate_plan(proposal, row, date(2026, 12, 7)), ref='2' * 32)
        self.assertEqual(scope['account_value'], 'WIS')
        with patch.object(i_ai_link.ProcessTree, 'run', return_value=SimpleNamespace(returncode=0)) as run:
            self.assertEqual(i_ai_link.execute_original(scope, root, command, None), 'completed')
        self.assertEqual(run.call_args.args[0], [*command, '--ref', scope['ref']])
        run.assert_called_once()

    def test_five_rpa_environment_and_result_are_scoped(self):
        config = """$root = $PSScriptRoot
$env:FIVE_RPA_PROJECT_ROOT = "$root\\d_project_rpa"
$env:FIVE_RPA_DB_USER = 'example'
$env:XHS_ORDER_DB_USER = $env:FIVE_RPA_DB_USER
if (-not $env:JFBYM_TOKEN) { $env:JFBYM_TOKEN = 'example-default' }
"""
        env = i_five_rpa.read_runtime_environment(config, Path('runtime'), {'JFBYM_TOKEN': 'process-token'})
        self.assertEqual(env['FIVE_RPA_PROJECT_ROOT'], 'runtime\\d_project_rpa')
        self.assertEqual(env['XHS_ORDER_DB_USER'], 'example')
        self.assertEqual(env['JFBYM_TOKEN'], 'process-token')
        source = '''if (-not $env:JFBYM_TOKEN) { $env:JFBYM_TOKEN = [Environment]::GetEnvironmentVariable('JFBYM_TOKEN','User') }'''
        with patch.object(i_five_rpa, 'user_sms_token', return_value='user-token'):
            self.assertEqual(i_five_rpa.read_runtime_environment(source, Path('.'), {})['JFBYM_TOKEN'], 'user-token')
        wis = dict(shop='WIS', period='2026-12-06', period_type='day', row_count=1)
        other = dict(wis, shop='KONO', row_count=4)
        self.assertEqual(i_five_rpa.exact_outcome([other, wis], 'WIS', '2026-12-06'), wis)
        with self.assertRaises(ValueError):
            i_five_rpa.exact_outcome([other], 'WIS', '2026-12-06')

    def test_original_orders_dry_run_reports_only_selected_shop_and_day(self):
        wis = dict(brand='WIS', date='2026-12-06', status='dry_run', page_orders=3, database_rows=1)
        with tempfile.TemporaryDirectory() as directory:
            stdout = Path(directory) / 'stdout.log'
            results = [dict(wis, brand='KONO'), dict(wis, date='2026-12-05'), wis]
            stdout.write_text('\n'.join(map(json.dumps, results)), encoding='utf-8')
            receipt = i_five_rpa.dry_run_result(stdout, 'WIS', '2026-12-06')
        self.assertEqual(receipt, dict(status='dry_run', platform_rows=3, database_rows=1))
        with patch.object(i_ai_link.subprocess, 'run',
                          return_value=SimpleNamespace(returncode=0, stdout=json.dumps(receipt))) as run:
            command = ['native-python', 'i_five_rpa.py']
            scope = {'ref': '2' * 32}
            self.assertEqual(i_ai_link.dry_run_from_source(scope, '.', command), receipt)
        self.assertEqual(run.call_args.args[0], [*command, '--ref', scope['ref'], '--dry-run'])

    def test_wis_partial_evidence_does_not_mark_existing_rows_complete(self):
        with self.assertRaisesRegex(NativeError, '全天是否完整仍待核实'):
            allowed_scope(self.row, 1, 'review', True, {'native_report_mode': 'five_rpa_scoped'})

    def test_order_sms_uses_visible_browser_controls_and_checks_click_result(self):
        namespace = {}
        exec('class OrderLoginPage:\n    pass\n' + i_xhs_order_sms_patch.FORM_METHODS, namespace)
        page = namespace['OrderLoginPage']()
        page.check_origin = Mock()
        page.login_state = Mock(return_value='need_login')
        field, checkbox, label, send, hidden = [Mock() for _ in range(5)]
        for control in (field, checkbox, label, send, hidden):
            control.states.is_enabled = True
            control.states.is_displayed = control not in (checkbox, hidden)
        field.property.return_value = 'configured'
        checkbox.states.is_checked = False
        label.click.side_effect = lambda **_: setattr(checkbox.states, 'is_checked', True) or True
        send.click.return_value = True
        page.tab = Mock()
        page.tab.actions.key_down.return_value = page.tab.actions
        page.tab.eles.side_effect = [[field], [checkbox], [label], [hidden, send]]
        page.request_code('configured')
        field.input.assert_called_once_with('configured', clear=True)
        page.tab.actions.key_down.assert_called_once_with('TAB')
        page.tab.actions.key_up.assert_called_once_with('TAB')
        label.click.assert_called_once_with(by_js=False, timeout=4)
        send.click.assert_called_once_with(by_js=False, timeout=4)
        hidden.click.assert_not_called()
        checkbox.click.assert_not_called()
        send.click.return_value = False
        page.tab.eles.side_effect = [[field], [checkbox], [send]]
        with self.assertRaisesRegex(RuntimeError, 'send button could not be clicked'):
            page.request_code('configured')

    def test_shop_code_must_match_the_production_ledger_identity(self):
        today = date(2026, 12, 7)
        self.assertEqual(validate_plan(self.plan, self.row, today)['account_value'], 'kono')
        with self.assertRaises(NativeError):
            validate_plan(dict(self.plan, account_value='hexi'), self.row, today)
        with self.assertRaises(NativeError):
            validate_plan(dict(self.plan, audit_tables=['another_business_table']), self.row, today)
        with self.assertRaises(NativeError):
            validate_plan(self.plan, dict(self.row, account_name='店铺｜赫系旗舰店 / shop_code=hexi'), today)

    def test_original_business_table_may_have_its_sync_table(self):
        queries = [
            [{'table_name': 'tmall_sold_order_daily'}, {'table_name': 'tmall_sold_order_daily_sync'}],
            [{'schema_name': i_ai_link.DATABASE}],
            [{'name': 'payment_date', 'type': 'date'}, {'name': 'shop_code', 'type': 'varchar'}],
        ]
        with (patch('native_backfill.ledger_record', return_value=self.row),
              patch('storage.today', return_value=date(2026, 12, 7)),
              patch('storage.query', side_effect=queries),
              patch('native_backfill.original_count', return_value=0)):
            plan, _, rows, _ = checked_scope(None, self.plan, self.row['id'], 'rpa_I')
        self.assertEqual(rows, 0)
        self.assertEqual(plan['audit_tables'], ['tmall_sold_order_daily_sync'])

    def test_live_snapshot_does_not_retry_an_expired_missing_business_day(self):
        queries = [
            [{'table_name': 'tmall_sold_order_daily'}],
            [{'schema_name': i_ai_link.DATABASE}],
            [{'name': 'payment_date', 'type': 'date'}, {'name': 'shop_code', 'type': 'varchar'},
             {'name': 'source_updated_at', 'type': 'datetime'}],
        ]
        with (patch('native_backfill.ledger_record', return_value=self.row),
              patch('storage.today', return_value=date(2026, 12, 7)),
              patch('storage.query', side_effect=queries),
              patch('storage.one', return_value={'snapshot_day': date(2026, 12, 7)}),
              patch('native_backfill.original_count', return_value=0)):
            with self.assertRaisesRegex(NativeError, '需要当天的原始归档'):
                checked_scope(None, dict(self.plan, live_snapshot_time_column='source_updated_at'),
                              self.row['id'], 'rpa_I')

    def test_original_report_can_identify_the_exact_missing_account(self):
        row = dict(self.row, rows_count=0, reason='missing_shops=2:hexi,kono')
        allowed_scope(row, 0, 'review', False)
        for changed in ({'reason': 'missing_shops=1:hexi'}, {'reason': 'missing_shops=2:kono'},
                        {'account_id': -1}, {'rows_count': 2}):
            with self.assertRaises(NativeError):
                allowed_scope(dict(row, **changed), 0, 'review', False)
        with self.assertRaises(NativeError):
            allowed_scope(row, 1, 'review', False)

    def test_an_interrupted_scope_keeps_its_receipt_and_cannot_launch_twice(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        with (tempfile.TemporaryDirectory() as directory,
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'read_task_scope', return_value=self.manual_facts(scope)),
              patch.object(i_ai_link, 'execute_original', side_effect=OSError('interrupted')) as execute):
            with self.assertRaises(OSError):
                i_ai_link.run_claimed(scope, Path(directory), [])
            result = i_ai_link.prior_result(scope, audit=True)
            self.assertEqual(result['status'], 'uncertain')
            self.assertEqual(result['reason_code'], 'original_run_interrupted')
            self.assertEqual(i_ai_link.run_claimed(scope, Path(directory), [])['status'], 'uncertain')
            self.assertEqual(i_ai_link.run_claimed(dict(scope, ref='2' * 32), Path(directory), [])['status'], 'uncertain')
            execute.assert_called_once()

    def manual_facts(self, scope):
        report = '2026-12-07 00:10:00'
        return dict(self.row, ref=scope['ref'], queue_state='AGENT_RUNNING', active=1,
                    queue_ledger_id=self.row['id'], queue_baseline=report, reported_at=report, original_rows=0)

    def test_stopped_collector_with_failed_publication_can_be_audited_without_reexecuting(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        with (tempfile.TemporaryDirectory() as directory,
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'read_task_scope', return_value=self.manual_facts(scope)),
              patch.object(i_ai_link, 'execute_original', return_value='publish_unconfirmed') as execute):
            i_ai_link.run_claimed(scope, Path(directory), [])
            result = i_ai_link.prior_result(scope, audit=True)
            self.assertEqual((result['status'], result['reason_code']), ('failed', 'publication_failed_no_rows'))
            self.assertEqual(result['execution_scope']['ledger_id'], scope['ledger_id'])
            self.assertEqual(i_ai_link.run_claimed(scope, Path(directory), []), result)
        execute.assert_called_once()

    def test_live_source_claim_causes_wait_and_audit_keeps_original_reference(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        with (tempfile.TemporaryDirectory() as directory,
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'read_task_scope', return_value=self.manual_facts(scope)),
              patch.object(i_ai_link, 'execute_original') as execute):
            root = Path(directory)

            def check_while_running(*_):
                other_ref = '2' * 32
                waiting = i_ai_link.run_claimed(dict(scope, ref=other_ref), root, [])
                self.assertEqual((waiting['status'], waiting['task_id']), ('wait', other_ref))
                auditing = i_ai_link.prior_result(scope, audit=True)
                self.assertEqual(auditing, dict(status='uncertain', task_id=scope['ref'],
                                                reason_code='original_run_active'))
                return 'completed'

            execute.side_effect = check_while_running
            self.assertEqual(i_ai_link.run_claimed(scope, root, [])['status'], 'completed')
        execute.assert_called_once()

    def test_receiver_death_before_launch_is_auditable_and_releases_the_scope(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        next_scope = dict(scope, ref='2' * 32)
        with (tempfile.TemporaryDirectory() as directory,
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'read_task_scope', side_effect=[KeyboardInterrupt(), self.manual_facts(next_scope)]),
              patch.object(i_ai_link, 'execute_original', return_value='completed') as execute):
            root = Path(directory)
            with self.assertRaises(KeyboardInterrupt):
                i_ai_link.run_claimed(scope, root, [])
            result = i_ai_link.prior_result(scope, audit=True)
            self.assertEqual(result, dict(status='not_started', task_id=scope['ref'],
                                          reason_code='receiver_stopped_before_launch'))
            self.assertEqual(i_ai_link.run_claimed(next_scope, root, [])['status'], 'completed')
        execute.assert_called_once()

    def test_same_reference_returns_terminal_receipt_before_consulting_live_route(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        packet = dict(protocol=I_PROTOCOL, action='execute', scope=scope)
        with (tempfile.TemporaryDirectory() as directory,
              patch.dict(i_ai_link.os.environ, COMPUTERNAME=i_ai_link.HOST),
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'resolve', return_value=(self.plan, Path(directory), [])) as resolve,
              patch.object(i_ai_link, 'read_task_scope', return_value=self.manual_facts(scope)),
              patch.object(i_ai_link, 'execute_original', return_value='completed') as execute,
              patch.object(i_ai_link, 'reply') as reply,
              patch.object(i_ai_link.sys.stdin, 'read', side_effect=lambda _: json.dumps(packet))):
            i_ai_link.run_turn()
            first = reply.call_args.args[0]
            self.assertEqual(first['status'], 'completed')
            resolve.side_effect = i_ai_link.Unavailable('production_busy')
            i_ai_link.run_turn()
            self.assertEqual(reply.call_args.args[0], first)
            packet['action'] = 'audit'
            i_ai_link.run_turn()
            self.assertEqual(reply.call_args.args[0], first)
        resolve.assert_called_once()
        execute.assert_called_once()

    def test_busy_production_yields_a_timezone_aware_retry_after(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32, dispatch_mode='automatic')
        packet = dict(protocol=I_PROTOCOL, action='execute', scope=scope)
        with (tempfile.TemporaryDirectory() as directory,
              patch.dict(i_ai_link.os.environ, COMPUTERNAME=i_ai_link.HOST),
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'resolve', side_effect=i_ai_link.Unavailable('production_busy')),
              patch.object(i_ai_link, 'execute_original') as execute,
              patch.object(i_ai_link, 'reply') as reply,
              patch.object(i_ai_link.sys.stdin, 'read', side_effect=lambda _: json.dumps(packet))):
            i_ai_link.run_turn()
            result = reply.call_args.args[0]
            packet['action'] = 'check'
            i_ai_link.run_turn()
            self.assertEqual(reply.call_args.args[0]['status'], 'wait')
            scope.pop('dispatch_mode')
            i_ai_link.run_turn()
            self.assertEqual(reply.call_args.args[0], dict(status='not_submitted', reason_code='production_busy'))
        execute.assert_not_called()
        self.assertEqual(result['status'], 'wait')
        self.assertEqual(result['reason_code'], 'production_busy')
        self.assertGreater(datetime.fromisoformat(result['until']), datetime.now(i_ai_link.BEIJING))

    def test_automatic_write_rechecks_live_reservation_ledger_and_original_rows(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I', dispatch_mode='automatic',
                     business_day='2026-12-06', ref='1' * 32, baseline_reported='2026-12-07 00:10:00')
        live = dict(self.row, ref=scope['ref'], queue_state='AUTO_HELD', active=1,
                    reported_at=scope['baseline_reported'], original_rows=0)
        cases = [({}, 'completed'), ({'original_rows': 3, 'rows_count': 3}, 'completed'),
                 ({'active': None}, 'not_submitted'),
                 ({'queue_state': 'AGENT_RUNNING'}, 'not_submitted'), ({'id': 99}, 'not_submitted'),
                 ({'account_id': 99}, 'not_submitted'), ({'state': 'READY'}, 'not_submitted'),
                 ({'reported_at': '2026-12-07 00:11:00'}, 'not_submitted'),
                 ({'original_rows': 1}, 'not_submitted'), ({'original_rows': 4, 'rows_count': 3}, 'not_submitted')]
        for delta, expected in cases:
            with (self.subTest(delta=delta), tempfile.TemporaryDirectory() as directory,
                  patch.dict(i_ai_link.os.environ, COMPUTERNAME=i_ai_link.HOST),
                  patch.object(i_ai_link, 'HERE', Path(directory)),
                  patch.object(i_ai_link, 'resolve', return_value=(self.plan, Path(directory), [])),
                  patch.object(i_ai_link, 'read_task_scope', return_value=dict(live, **delta)),
                  patch.object(i_ai_link, 'execute_original', return_value='completed') as execute,
                  patch.object(i_ai_link, 'reply') as reply,
                  patch.object(i_ai_link.sys.stdin, 'read', return_value=json.dumps({
                      'protocol': I_PROTOCOL, 'action': 'execute', 'scope': scope}))):
                i_ai_link.run_turn()
                self.assertEqual(reply.call_args.args[0]['status'], expected)
                if 'reported_at' in delta:
                    self.assertEqual(reply.call_args.args[0]['reason_code'], 'ledger_changed')
                if delta.get('original_rows') != delta.get('rows_count') and 'original_rows' in delta:
                    self.assertEqual(reply.call_args.args[0]['reason_code'], 'business_data_changed')
                self.assertEqual(execute.call_count, int(expected == 'completed'))

    def test_confirmed_manual_empty_recheck_uses_its_active_queue_and_can_be_audited(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        live = dict(self.manual_facts(scope), queue_state='AGENT_QUEUED', state='EMPTY',
                    reason='verified_zero', recheck_empty=1)
        for reserved_ledger, expected in ((self.row['id'], 'completed'), (99, 'not_submitted')):
            with (self.subTest(reserved_ledger=reserved_ledger), tempfile.TemporaryDirectory() as directory,
                  patch.object(i_ai_link, 'HERE', Path(directory)),
                  patch.object(i_ai_link, 'read_task_scope', return_value=dict(live, queue_ledger_id=reserved_ledger)),
                  patch.object(i_ai_link, 'execute_original', return_value='completed') as execute):
                result = i_ai_link.run_claimed(scope, Path(directory), [])
                self.assertEqual(result['status'], expected)
                audited = i_ai_link.prior_result(scope, audit=True)
                if expected == 'not_submitted':
                    self.assertEqual(audited, dict(status='not_started', task_id=scope['ref'],
                                                   reason_code='reservation_changed'))
                self.assertEqual(execute.call_count, int(expected == 'completed'))

    def test_source_runs_original_cli_and_original_reporter_with_the_same_scope(self):
        root = Path('tmall')
        scope = dict(self.row, business_day='2026-12-06')
        command = [str(root / 'python.exe'), str(root / 'main.py'), 'run', '--shop', 'kono', '--date', '2026-12-06']
        with patch.object(i_ai_link.ProcessTree, 'run', return_value=SimpleNamespace(returncode=0)) as run:
            self.assertEqual(i_ai_link.execute_original(scope, root, command, None), 'completed')
        collector, reporter = [call.args[0] for call in run.call_args_list]
        self.assertEqual(collector, command)
        self.assertEqual(reporter[4:9], ['src.availability', '--job', 'tmall-sold-order', '--mode', 'run'])
        self.assertEqual(reporter[-4:], ['--date', '2026-12-06', '--account-id', str(self.row['account_id'])])

    def test_i_upgrade_preserves_legacy_receipts_without_inventing_scope_evidence(self):
        scope = dict(self.plan, ledger_id=self.row['id'], source_type='rpa_I',
                     business_day='2026-12-06', ref='1' * 32)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            receipts = root/'receipts'
            receipts.mkdir()
            with closing(sqlite3.connect(receipts/'runs.sqlite3')) as conn, conn:
                conn.execute('''CREATE TABLE run
                    (ref TEXT PRIMARY KEY, job TEXT, day TEXT, account INTEGER, status TEXT NOT NULL)''')
                conn.execute('INSERT INTO run VALUES (?,?,?,?,?)',
                             (scope['ref'], scope['job_code'], scope['business_day'], scope['account_id'], 'completed'))
            with (patch.object(i_ai_link, 'HERE', root),
                  patch.object(i_ai_link, 'execute_original') as execute):
                result = i_ai_link.run_claimed(scope, root, [])
            execute.assert_not_called()
            self.assertEqual(result, {'status': 'completed', 'task_id': scope['ref']})

    def test_automatic_i_run_uses_scoped_source_receipt_and_matching_database_evidence(self):
        ref = 'a' * 32
        qualified_row = dict(self.row, table_name=f"{self.plan['database']}.{self.plan['table']}")
        baseline = '2026-12-07 00:10:00'
        req = dict(unknown_agent.request(qualified_row, 'execute', ref, {'plan': self.plan}), baseline_reported=baseline)
        client = Mock()
        with (patch.object(unknown_agent, 'remote_target', return_value=(unknown_agent.PEER, {})),
              patch.object(unknown_agent, 'StdioLink', return_value=client),
              patch.object(unknown_agent, 'require_online_peer')):
            client.tool.return_value = {'result': {'session_id': 'i-session'}}
            unknown_agent.remote_poll(req, {}, Mock())
            packet = client.tool.call_args.kwargs['text']
        with (tempfile.TemporaryDirectory() as directory,
              patch.dict(i_ai_link.os.environ, COMPUTERNAME=i_ai_link.HOST),
              patch.object(i_ai_link, 'HERE', Path(directory)),
              patch.object(i_ai_link, 'resolve', return_value=(self.plan, Path(directory), [])),
              patch.object(i_ai_link, 'read_task_scope', return_value=dict(
                  qualified_row, ref=ref, queue_state='AUTO_HELD', active=1, reported_at=baseline, original_rows=0)),
              patch.object(i_ai_link, 'execute_original', return_value='completed') as execute,
              patch.object(i_ai_link, 'reply') as reply,
              patch.object(i_ai_link.sys.stdin, 'read', return_value=packet)):
            i_ai_link.run_turn()
            i_ai_link.run_turn()
            source_result = reply.call_args.args[0]
            changed = dict(json.loads(packet)['scope'], date_column='other_day')
            self.assertEqual(i_ai_link.run_claimed(changed, Path(directory), [])['status'], 'not_submitted')
        execute.assert_called_once()
        final = {'result': json.dumps(source_result)}
        client.tool.return_value = {'result': {'status': 'completed', 'last_result': final}}
        with (patch.object(unknown_agent, 'remote_target', return_value=(unknown_agent.PEER, {})),
              patch.object(unknown_agent, 'StdioLink', return_value=client)):
            result = unknown_agent.remote_poll(req, {'session': 'i-session'}, Mock())
            mismatched = unknown_agent.remote_poll(dict(req, ref='b' * 32), {'session': 'i-session'}, Mock())
            final['result'] = json.dumps({'status': 'completed', 'task_id': ref})
            legacy = unknown_agent.remote_poll(req, {'session': 'i-session'}, Mock())
        ready = dict(qualified_row, state='READY', reason='', rows_count=9)
        plan = dict(self.plan, locking='original production lock')
        with (patch.object(unknown_dispatch, 'query', return_value=[{}, {}]),
              patch.object(unknown_dispatch, 'one', return_value={'n': 9}) as original):
            self.assertTrue(unknown_dispatch.verify(None, ready, plan, result))
            self.assertTrue(unknown_dispatch.verify(None, ready, {'plan':plan}, result))
            self.assertFalse(unknown_dispatch.verify(None, ready, plan, mismatched))
            self.assertFalse(unknown_dispatch.verify(None, ready, plan, legacy))
            original.return_value = {'n': 8}
            self.assertFalse(unknown_dispatch.verify(None, ready, plan, result))

    def test_agent_resolves_a_different_original_program_from_machine_registry(self):
        scope = dict(ledger_id=12, job_code='kuaishou-after-sale', table='kuaishou_after_sale_rpa_detail',
                     account_id=-71858853117757050, account_name='店铺｜快手 / shop_code=88', business_day='2026-12-06')
        table = dict(name=scope['table'], date='after_sale_completed_at', audit=False,
                     account_column='shop_code', account_identity=False)
        audit = dict(table, name='kuaishou_after_sale_rpa_batch', audit=True)
        catalog = dict(program='kuaishou_shop_aftersale', period_type='day', scheduled=True,
                       tasks=[dict(name='kuaishou-shop-aftersale', args=['run', '--scheduled', '--shop-retries', '3'])],
                       tables=[table, audit])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'main.py').touch()
            with (patch.object(i_ai_link, 'HUB', root), patch.object(i_ai_link, 'powershell_output', return_value='idle'),
                  patch.object(i_ai_link, 'read_output', side_effect=[json.dumps(catalog), '--date DATE --shop SHOP'])):
                plan, selected_root, command = i_ai_link.resolve(scope)
        self.assertEqual(selected_root, root)
        self.assertEqual(plan['audit_tables'], [audit['name']])
        self.assertEqual(command[5:], ['kuaishou-shop-aftersale', 'run', '--date', '2026-12-06', '--shop', '88'])
        with self.assertRaises(i_ai_link.Unavailable):
            i_ai_link.scoped_arguments({'--shop', '--start-date', '--end-date'}, 'shop_code', '88', '2026-12-06')

    def test_magnetic_advertiser_runs_only_under_its_configured_login(self):
        scope = dict(ledger_id=12, job_code='kuaishou-cilijuxing-video-order',
                     table='kuaishou_cilijuxing_video_order_daily',
                     account_id=-865662602229610853, account_name='账号 / advertiser_account_id=59324155',
                     business_day='2026-11-23')
        table = dict(name=scope['table'], date='report_date', audit=False,
                     account_column='advertiser_account_id', account_identity=False)
        catalog = dict(program='kuaishou_cilijuxing', period_type='day', scheduled=True,
                       tasks=[dict(name=scope['job_code'], args=['run'])], tables=[table])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'main.py').touch()
            with (patch.object(i_ai_link, 'HUB', root),
                  patch.object(i_ai_link, 'powershell_output', return_value='idle'),
                  patch.object(i_ai_link, 'read_output', side_effect=[
                      json.dumps(catalog), '--date DATE --advertiser-id ID --account ACCOUNT', '["bound-login"]'])):
                plan, _, command = i_ai_link.resolve(scope)
        self.assertEqual(plan['live_snapshot_time_column'], 'data_update_time')
        self.assertEqual(command[-6:], ['--date', '2026-11-23', '--advertiser-id', '59324155', '--account', 'bound-login'])
        self.assertNotIn('bound-login', str(plan))
        with patch.object(i_ai_link, 'read_output', return_value='["first","second"]'):
            with self.assertRaisesRegex(i_ai_link.Unavailable, 'account_unavailable'):
                i_ai_link.advertiser_login(Path('python'), Path('.'), '59324155', {'--account'})

    def test_external_project_resolves_from_its_existing_windows_wrapper(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            script = root / 'run_daily.ps1'
            script.write_text(r'''$p = '.venv\Scripts\python.exe'
& $p main.py daily
$env:PYTHONUTF8 = 1
''', encoding='utf-8')
            task = dict(executable='powershell.exe', args='-NoProfile -File "run_daily.ps1"')
            python = root / '.venv/Scripts/python.exe'
            self.assertTrue(i_ai_link.matches_original_wrapper(task, root, python))
            script.write_text(script.read_text(encoding='utf-8') + '$env:PROGRAM_SCOPE = "all"\n', encoding='utf-8')
            self.assertFalse(i_ai_link.matches_original_wrapper(task, root, python))

    def test_juguang_scoped_receiver_preserves_the_authorized_login_agreement(self):
        job, table = 'xhs-juguang-account-flow', 'xhs_juguang_account_flow_daily'
        catalog = dict(program='xhsjgRPA', period_type='day', scheduled=False, tasks=[], tables=[
            dict(name=table, date='operate_date', audit=False, account_column='account_code', account_identity=False)])
        accounts = [('wis_bgyxb', -789005225900105882), ('wis_muke_bg', -573900183691011479),
                    ('wis_boguan', -1121065170723202502)]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'main.py').touch()
            launch = (root, root / 'python.exe', ['run'], 'xhsjgRPA/main.py run')
            with patch.object(i_ai_link, 'original_launch', return_value=launch):
                for account, account_id in accounts:
                    with self.subTest(account=account), patch.object(i_ai_link, 'read_output', side_effect=[
                            json.dumps(catalog), '--date DATE --account ACCOUNT --accept-login-agreement']):
                        scope = dict(job_code=job, table=table, account_id=account_id,
                                     account_name=f'账号 / account_code={account}', business_day='2026-12-09')
                        proposal, _, command = i_ai_link.resolve(scope)
                        self.assertEqual(command[6:10], ['--date', '2026-12-09', '--account', account])
                        self.assertEqual('--accept-login-agreement' in command, account != 'wis_boguan')
                        self.assertEqual('login_agreement_policy' in proposal, account != 'wis_boguan')
                        row = dict(scope, id=52, source_type='rpa_I', table_name=table,
                                   period=scope['business_day'], period_type='day')
                        if account == 'wis_boguan':
                            with self.assertRaises(NativeError):
                                validate_plan(dict(proposal, login_agreement_policy=i_ai_link.JUGUANG_AGREEMENT_POLICY),
                                              row, date(2026, 12, 10))
                        else:
                            checked = validate_plan(proposal, row, date(2026, 12, 10))
                            self.assertEqual(checked['login_agreement_policy'], i_ai_link.JUGUANG_AGREEMENT_POLICY)


class StatusTests(unittest.TestCase):
    def test_agent_dispatch_requires_a_tailnet_https_profile(self):
        with tempfile.TemporaryDirectory() as directory, patch('agent_check.Path.home', return_value=Path(directory)):
            self.enterContext(patch('agent_check.PROJECT_CONFIG', Path(directory) / 'missing-config.toml'))
            config = Path(directory) / '.codex' / 'config.toml'
            config.parent.mkdir()
            previous = ('[mcp_servers.ai-link-rpa-g]\ncommand="apb-mcp"\n'
                        '[mcp_servers.ai-link-rpa-g.env]\nAPB_RELAY_URL="https://127.0.0.1:18788"\n')
            config.write_text(previous, encoding='utf-8')
            self.assertIsNone(link_for('rpa_G'))
            for url in ('https://127.0.0.1:18788', 'https://not-tailnet.example', 'http://rpa-g.tail123.ts.net',
                        'https://rpa-g.tail123.ts.net:8443'):
                config.write_text(previous + '[mcp_servers.ai-link-tail-rpa-g]\ncommand="apb-mcp"\n'
                                  '[mcp_servers.ai-link-tail-rpa-g.env]\n'
                                  f'APB_RELAY_URL="{url}"\n', encoding='utf-8')
                selected = link_for('rpa_G')
                if url == 'https://rpa-g.tail123.ts.net:8443':
                    self.assertEqual(selected[0], 'rpa_G')
                else:
                    self.assertIsNone(selected)

    def test_h_dispatch_selects_the_dedicated_deepseek_peer(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = Path(directory) / 'config.toml'
            self.enterContext(patch('agent_check.PROJECT_CONFIG', cfg))
            old = ('[mcp_servers.ai-link-tail-rpa-h]\ncommand="apb-mcp"\n'
                   '[mcp_servers.ai-link-tail-rpa-h.env]\nAPB_RELAY_URL="https://rpa-h.tail123.ts.net"\n')
            cfg.write_text(old, encoding='utf-8')
            self.assertIsNone(link_for(SOURCE))
            cfg.write_text(old + old.replace('tail-rpa-h', 'tail-rpa-h-deepseek'), encoding='utf-8')
            self.assertEqual(link_for(SOURCE)[0], 'rpa_H_DSH')

    def test_catalog_reports_reachability_of_the_configured_tailnet_peer(self):
        client = TestClient(create_app(None))
        tables = [dict(source_type='rpa_G', table_name=PDD_CASH.table, job_name='旧接单程序'),
                  dict(source_type='rpa_I', table_name='example_daily', job_name='已接入')]
        worker = {PDD_CASH.source: {'online': True, 'stage': 'READY'}}
        remote = SimpleNamespace(tool=lambda _: {'peers': [{'peer': 'rpa-I', 'online': True}]})

        @contextmanager
        def connected(source):
            self.assertEqual(source, 'rpa_I')
            yield 'rpa-I', remote

        with patch('dashboard.connect', return_value=SimpleNamespace(close=lambda: None)), \
                patch('dashboard.query', return_value=tables), patch('dashboard.get_workers', return_value=worker), \
                patch('dashboard.link_for', side_effect=lambda source: source == 'rpa_I'), \
                patch('dashboard.linked', connected):
            result = client.get('http://127.0.0.1:8765/api/backfill/catalog')
        g, i = result.json()['tables']
        self.assertFalse(g['agent_configured'])
        self.assertFalse(g['online'])
        self.assertTrue(i['agent_configured'])
        self.assertTrue(i['online'])

    def test_one_click_dispatches_the_plan_after_source_discovery(self):
        row = dict(id=301186, source_type='rpa_D', table_name='example_daily', job_code='example-daily',
                   account_id=99, account_name='测试店铺', period='2026-12-03', period_type='day',
                   reported_at=datetime(2026, 12, 4, 10), state='UNKNOWN', reason='refresh_failed:TimeoutError')
        plan = dict(job_code=row['job_code'], database='d_root_project_voyager_db', table=row['table_name'],
                    date_column='snapshot_date', account_column='shop_id', account_value='99',
                    entry='collector.py', single_table=True, account_access_verified=True, execution_ready=True)
        job = dict(id='approved-request', source_type=row['source_type'], table_name=row['table_name'],
                   job_code=row['job_code'], period=row['period'], account_id=99, state='AGENT_CHECKING',
                   recheck_empty=False, native_spec=json.dumps({'ledger_id': row['id']}))
        conn = SimpleNamespace(close=lambda: None)
        done = {'state': 'DONE', 'source': 'rpa_D', 'message': json.dumps(plan)}
        checks = SimpleNamespace(discovery=lambda *_: done, poll=lambda check: check)
        with patch('agent_backfill.ledger_record', return_value=row), \
                patch('agent_backfill.checked_scope', return_value=(plan, row, 0, 'failed')), \
                patch('agent_backfill.execute') as execute:
            prepare_job(lambda: conn, checks, job)
            queued = execute.call_args.args[2]
            self.assertEqual(queued[0], 'AGENT_QUEUED')
            self.assertEqual(json.loads(queued[1])['plan'], plan)
            self.assertEqual(queued[2], row['reported_at'])

    def test_one_click_resumes_distinct_discovery_and_execution_receipts(self):
        job = dict(id='a' * 32, source_type='rpa_D', job_code='job', table_name='sample', period='2026-12-03')
        scope = dict(ledger_id=301186, account_id=99)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'agent-checks.sqlite3'
            checks = AgentChecks(path)
            discovery = checks.discovery(job, scope)
            execution = checks.execution(job, scope)
            reopened = AgentChecks(path)
            self.assertEqual(reopened.discovery(job, scope)['id'], discovery['id'])
            self.assertEqual(reopened.execution_receipt(job['id'])['id'], execution['id'])
            self.assertNotEqual(discovery['id'], execution['id'])

    def test_repeated_dashboard_submission_returns_the_same_queue_job(self):
        client = TestClient(create_app(None))
        payload = dict(source_type='rpa_D', table_name='sample', period='2026-12-03',
                       ledger_id=301186, request_id='a' * 32)
        prior = dict(id=payload['request_id'], source_type='rpa_D', table_name='sample',
                     period=date(2026, 12, 3), state='AGENT_CHECKING', recheck_empty=0,
                     native_spec=json.dumps({'ledger_id': 301186}))
        conn = SimpleNamespace(close=lambda: None)
        with patch('dashboard.connect', return_value=conn), patch('dashboard.one', return_value=prior), \
                patch('dashboard.enqueue') as enqueue:
            url = 'http://127.0.0.1:8765/api/backfill/requests'
            origin = {'Origin': 'http://127.0.0.1:8765'}
            again = client.post(url, headers=origin, json=payload)
            self.assertEqual(again.status_code, 202)
            self.assertEqual(again.json()['id'], prior['id'])
            different = client.post(url, headers=origin, json=dict(payload, ledger_id=301187))
            self.assertEqual(different.status_code, 409)
            enqueue.assert_not_called()

    def test_g_cash_offers_agent_check_for_an_unmapped_store(self):
        enabled = {G_ACCOUNT_ID: {'name': '已接入店铺', 'shop': G_SHOP_CODE}}
        worker = {'routes': {PDD_CASH.task: {'accounts': enabled}}}
        unconfigured = 3625477135547819376
        failure = dict(id=313641, account_id=unconfigured, account_name='待核实店铺', state='UNKNOWN',
                       reason='task_failed:实际登录店铺与名单不符')
        with patch('dashboard.get_worker', return_value=worker), patch('dashboard.query', return_value=[failure]), \
                patch('dashboard.pilot_ledger', return_value=failure), patch('dashboard.link_for', return_value=True):
            accounts = known_accounts(None, PDD_CASH, '2026-12-03')
            self.assertEqual([item['id'] for item in accounts], [str(unconfigured), G_ACCOUNT_ID])
            self.assertEqual(accounts[0]['status'], 'failed')
            self.assertEqual(accounts[0]['ledgerId'], failure['id'])
            self.assertEqual(inspect_scope(None, PDD_CASH, '2026-12-03', unconfigured),
                             {'eligible': False, 'agent_check': True, 'ledger_id': failure['id']})

    def test_source_agent_can_plan_a_job_without_a_dashboard_route(self):
        row = dict(id=313641, source_type='rpa_G', table_name='example_daily', job_code='example-daily',
                   account_id=3625477135547819376, account_name='待核实店铺',
                   period='2026-12-03', period_type='day')
        plan = dict(job_code=row['job_code'], database=PDD_CASH.database, table=row['table_name'],
                    date_column='business_date', account_column='shop_name', account_value=row['account_name'],
                    entry=r'D:\RPA\collector.py', single_table=True, account_access_verified=True, execution_ready=True)
        self.assertEqual(validate_plan(plan, row, date(2026, 12, 4))['account_id'], row['account_id'])
        for change in ({'account_value': '其他店铺'}, {'execution_ready': False}, {'table': 'unrelated_daily'}):
            with self.assertRaises(NativeError):
                validate_plan(dict(plan, **change), row, date(2026, 12, 4))

    def test_source_agent_completion_requires_database_proof(self):
        plan = {'ledger_id': 313641}
        job = {'id': 'approved-request', 'native_spec': json.dumps({'plan': plan}), 'state': 'AGENT_RUNNING'}
        checks = SimpleNamespace(execution_receipt=lambda _: {'state': 'DONE', 'message': '{"status":"completed"}'},
                                 poll=lambda receipt: receipt)
        conn = SimpleNamespace(close=lambda: None)
        with patch('agent_backfill.evidence', return_value=(None, 0)), patch('agent_backfill.update_job') as update:
            dispatch_job(lambda: conn, checks, job)
            update.assert_called_once_with(conn, job, 'AGENT_VERIFYING', '正在核对原表和最新采集状态')
        with patch('agent_backfill.evidence', return_value=(('FILLED', '核对通过', 2), 2)), \
                patch('agent_backfill.update_job') as update:
            dispatch_job(lambda: conn, checks, job)
            update.assert_called_once_with(conn, job, 'FILLED', '核对通过', 2, receipt_verified=True, affected=None)

    def test_explicit_platform_empty(self):
        self.assertEqual(classify({'state': 'EMPTY', 'reason': 'v=2;verified_zero;run=completed'}), ('empty', False))
        self.assertEqual(classify({'state': 'EMPTY', 'reason': ''}), ('review', False))

    def test_unknown_failure_and_pending(self):
        self.assertEqual(classify({'state': 'UNKNOWN', 'reason': 'BUSINESS_DAY_OPEN'}), ('pending', False))
        self.assertEqual(classify({'state': 'UNKNOWN', 'reason': 'job_failed'}), ('review', False))
        self.assertEqual(classify({'state': 'UNKNOWN', 'reason': 'job_failed'}, 'FAILED'), ('failed', False))
        self.assertEqual(classify({'state': 'UNKNOWN', 'reason': 'run_id=123;task_failed'}), ('failed', False))

    def test_partial_and_zero_amount(self):
        self.assertEqual(classify({'state': 'READY', 'reason': 'partial: missing rows'}), ('success', True))
        self.assertEqual(classify({'state': 'READY', 'reason': 'cash_inclusive_spend=0'}), ('success', False))

    def test_inferred_rows_require_an_active_mapping(self):
        worker = {'cadence_from': date(2026, 12, 3), 'online': True, 'stage': 'READY',
                  'accounts': {'46': {'shop': 'kono', 'name': '测试店铺'}}}
        with patch('dashboard.today', return_value=date(2026, 12, 4)), patch('dashboard.due', return_value=True):
            self.assertEqual(expected_rows([], worker, '2026-12-02'), [])
            row, = expected_rows([], worker, '2026-12-03')
            self.assertEqual((row['source_type'], row['table_name'], row['job_code']), (SOURCE, TABLE, TASK))
            self.assertTrue(action_for(row, 'pending', worker)['enabled'])
            self.assertEqual(expected_rows([row], worker, '2026-12-03'), [])
            self.assertFalse(action_for(row, 'pending', dict(worker, online=False))['enabled'])
            self.assertIsNone(action_for(row, 'empty', dict(worker, accounts={})))

    def test_cross_origin_cannot_enqueue(self):
        client = TestClient(create_app(None))
        response = client.post('http://127.0.0.1:8765/api/backfills',
                               headers={'Origin': 'https://example.org'},
                               json={'period': '2026-12-03', 'account_id': 46})
        self.assertEqual(response.status_code, 403)

    def test_original_table_requires_matching_production_route(self):
        client = TestClient(create_app(None))
        response = client.get('http://127.0.0.1:8765/api/backfill/preview', params={
            'period': '2026-12-03', 'account_id': 55, 'source_type': SOURCE,
            'job_code': JD_UNION.task, 'table_name': JD_UNION.table,
        })
        self.assertEqual(response.status_code, 409)

    def test_c_advertiser_number_does_not_require_a_ledger_account_id(self):
        row = dict(source_type=C_JD_ADS.source, table_name=C_JD_ADS.table, job_code='jd_financialanalysis.ec9e7380ecd2b6385100',
                   account_id=None, account_name='京东投放账户 [1023583]', state='UNKNOWN',
                   period_type='day', period='2026-12-03')
        self.assertEqual(route_for(row), C_JD_ADS)
        self.assertEqual(ledger_account_id(row), 1023583)
        self.assertIsNone(ledger_account_id(dict(row, account_name='京东投放账户 [1023583] 辅助账号')))
        self.assertIsNone(ledger_account_id(dict(row, source_type='rpa_K')))
        self.assertIsNone(action_for(row, 'failed', {'online': True, 'stage': 'READY'}))
        plan = dict(job_code='jd_financialanalysis', args=['--stat-date', row['period'], '--advertiser-id', '1023583'],
                    database=C_JD_ADS.database, table=row['table_name'], date_column='stat_date',
                    account_column='advertiser_id', account_value='1023583', single_table=True, account_access_verified=True)
        row['id'] = 311789
        self.assertEqual(validate_plan(plan, row, date(2026, 12, 4))['account_id'], 1023583)
        with self.assertRaises(NativeError):
            validate_plan(dict(plan, account_access_verified=False), row, date(2026, 12, 4))

    def test_c_stopped_advertisers_do_not_appear_as_missing_or_offer_backfill(self):
        row = dict(id=11, source_type=C_JD_ADS.source, table_name=C_JD_ADS.table,
                   job_code='jd_financialanalysis.ec9e7380ecd2b6385100', account_id=None,
                   account_name='京东投放账户 [1023583]', state='UNKNOWN')
        numeric = dict(row, id=12, account_id=99937792502, account_name=None)
        ready = dict(row, id=13, account_id=1171882, account_name=None, state='READY')
        batch = dict(row, id=14, job_code=C_JD_ADS.task, account_id=1023583, account_name='京东投放账户 [task]')
        other_advertiser = dict(row, id=15, account_id=99972899398, account_name='京东投放账户 [99972899398]')
        other_machine = dict(row, id=16, source_type='rpa_H')
        other_table = dict(row, id=17, table_name='other_table')
        another_schema = dict(row, id=18, table_name=f'other_db.{C_JD_ADS.table}')
        with patch('dashboard.query', return_value=[row, numeric, ready, batch, other_advertiser,
                                                    other_machine, other_table, another_schema]):
            kept = ledger_snapshot(None, 'day', '2026-12-06')
        self.assertEqual([entry['id'] for entry in kept], [13, 14, 15, 16, 17, 18])
        with self.assertRaisesRegex(NativeError, '该广告主已停采'):
            source_scope(None, row)
        with patch('native_backfill.ledger_record', return_value=numeric):
            with self.assertRaisesRegex(NativeError, '该广告主已停采'):
                checked_scope(None, {}, numeric['id'], C_JD_ADS.source)

    def test_c_homepage_keeps_each_advertiser_with_no_raw_account_id(self):
        row = dict(source_type=C_JD_ADS.source, table_name=C_JD_ADS.table,
                   job_code='jd_financialanalysis.ec9e7380ecd2b6385100', account_id=None,
                   state='READY', reason='')
        newest = dict(row, id=3, account_name='京东投放账户 [123]')
        other = dict(row, id=2, account_name='京东投放账户 [456]')
        older = dict(row, id=1, account_id=123, account_name='京东投放账户 [123]')
        with patch('dashboard.query', return_value=[newest, other, older]):
            rows = ledger_snapshot(None, 'day', '2026-12-08')
        self.assertEqual([(item['id'], ledger_account_id(item)) for item in rows], [(3, 123), (2, 456)])

    def test_c_agent_can_propose_another_registered_job_without_dashboard_route(self):
        row = dict(id=101, source_type='rpa_C', table_name='example_order_daily', job_code='example_order_daily',
                   account_id=991, account_name='示例店铺', period_type='day', period='2026-12-03')
        plan = dict(job_code=row['job_code'], args=['--date', row['period'], '--account-id', '991'],
                    database='d_root_project_example_db', table=row['table_name'], date_column='stat_date',
                    account_column='account_id', account_value='991', single_table=True, account_access_verified=True)
        self.assertIsNone(route_for(row))
        self.assertEqual(validate_plan(plan, row, date(2026, 12, 4))['source_type'], 'rpa_C')
        with self.assertRaises(NativeError):
            validate_plan(dict(plan, args=['--date', row['period'], '--account-id', '992'],
                               account_value='992'), row, date(2026, 12, 4))

    def test_g_account_waits_for_verified_login(self):
        row = dict(source_type=PDD_CASH.source, job_code=PDD_CASH.task, table_name=PDD_CASH.table,
                   period_type='day', period='2026-12-03', account_id=int(G_ACCOUNT_ID), state='UNKNOWN')
        worker = {'online': True, 'stage': 'PRECHECK',
                  'routes': {PDD_CASH.task: {'accounts': {G_ACCOUNT_ID: {'shop': G_SHOP_CODE}}}}}
        with patch('dashboard.due', return_value=True):
            self.assertFalse(action_for(row, 'failed', worker)['enabled'])
            self.assertTrue(action_for(row, 'failed', dict(worker, stage='READY'))['enabled'])


class PddDispatchTests(unittest.TestCase):
    def test_one_shop_one_day_and_stable_production_request(self):
        calls = []

        def enqueue_task(**scope):
            calls.append(scope)
            return 'production-task'

        service = SimpleNamespace(enqueue_task=enqueue_task,
                                  repository=SimpleNamespace(get=lambda task_id: SimpleNamespace(status='success')))
        request_id = 'a' * 32
        period = date(2026, 12, 3)
        with patch('pdd_backfill.today', return_value=date(2026, 12, 4)):
            for _ in range(2):
                self.assertEqual(run_scope(service, G_SHOP_CODE, period, request_id), 0)
            with self.assertRaises(ValueError):
                run_scope(service, 'any-other-shop', period, request_id)
        self.assertEqual(calls, [
            dict(item_name='financial_cash_flow', shop_id=G_SHOP_CODE,
                 params={'begin_time': '2026-12-03', 'end_time': '2026-12-03'},
                 dedupe_key=f'availability-backfill:{request_id}'),
        ] * 2)

    def test_lost_production_ack_is_pending_verification(self):
        def enqueue_task(**scope):
            raise ConnectionError()

        service = SimpleNamespace(enqueue_task=enqueue_task)
        with patch('pdd_backfill.today', return_value=date(2026, 12, 4)):
            self.assertEqual(run_scope(service, G_SHOP_CODE, date(2026, 12, 3), 'a' * 32), REVIEW_EXIT)

    def test_source_history_finishes_run_with_stale_queue_state(self):
        task_id = 'production-task'
        service = SimpleNamespace(enqueue_task=lambda **scope: task_id,
                                  repository=SimpleNamespace(get=lambda key: SimpleNamespace(status='pending')))
        looked_up = []

        def history_status(key):
            looked_up.append(key)
            return 'success'

        with patch('pdd_backfill.today', return_value=date(2026, 12, 4)):
            self.assertEqual(run_scope(service, G_SHOP_CODE, date(2026, 12, 3), 'a' * 32,
                                       history_status=history_status), 0)
        self.assertEqual(looked_up, [task_id])


class VerificationTests(unittest.TestCase):
    def setUp(self):
        self.reported = datetime(2026, 12, 4, 3)
        self.job = {'baseline_batch': 'old', 'baseline_reported': self.reported}
        self.ledger = {'state': 'READY', 'rows_count': 2, 'reported_at': self.reported.replace(hour=10)}
        self.batch = {'status': 'success', 'row_count': 2, 'page_total': 2, 'sync_batch_id': 'new'}

    def test_matching_fresh_ledger_batch_and_rows(self):
        self.assertEqual(verify(self.job, self.ledger, self.batch, 2)[0], 'FILLED')
        self.assertIsNone(verify(self.job, self.ledger, self.batch, 1))
        self.assertIsNone(verify(self.job, dict(self.ledger, reported_at=self.reported), self.batch, 2))
        self.assertIsNone(verify(self.job, self.ledger, dict(self.batch, sync_batch_id='old'), 2))

    def test_confirmed_zero(self):
        ledger = dict(self.ledger, state='EMPTY', rows_count=0, reason='platform_no_data')
        batch = dict(self.batch, status='no_data', page_total=0, row_count=0)
        self.assertEqual(verify(self.job, ledger, batch, 0)[0], 'EMPTY')
        self.assertIsNone(verify(self.job, ledger, batch, 2))
        self.assertEqual(precheck(ledger, batch, 0)[0], 'EMPTY')

    def test_success_inconsistent_with_business_detail(self):
        self.assertEqual(precheck(self.ledger, self.batch, 0)[0], 'NEEDS_REVIEW')
        self.assertEqual(precheck(self.ledger, self.batch, 2)[0], 'AVAILABLE')

    def test_dry_run_targets_one_past_day_and_shop(self):
        argv = command({'python': 'python.exe'}, 'kono', date(2026, 12, 3), dry_run=True)
        self.assertEqual(argv[:2], ['python.exe', '-c'])
        self.assertIn('cli.report_records = lambda', argv[2])
        self.assertEqual(argv[3:], ['run', '--shop', 'kono', '--date', '2026-12-03', '--scheduled', '--no-database'])
        self.assertEqual(command({'python': 'python.exe'}, 'kono', date(2026, 12, 3)),
                         ['python.exe', 'main.py', TASK, 'run', '--shop', 'kono', '--date', '2026-12-03', '--scheduled'])

    def test_route_specific_command_arguments(self):
        config = {'python': 'python.exe'}
        self.assertEqual(command(config, 'account1', '2026-12-03', route=ALI_UD)[2:],
                         [ALI_UD.task, 'run', '--account', 'account1', '--date', '2026-12-03', '--scheduled'])
        self.assertEqual(command(config, '72', '2026-12-03', route=JD_LOGISTICS)[2:],
                         [JD_LOGISTICS.task, 'run', '--account-id', '72', '--date', '2026-12-03', '--dataset', 'orders'])

    def test_no_batch_route_requires_fresh_agreeing_ledger(self):
        self.assertEqual(verify(self.job, self.ledger, None, 2, JD_UNION)[0], 'FILLED')
        self.assertIsNone(verify(self.job, self.ledger, None, 1, JD_UNION))

    def test_scheduler_lock_defers_second_run(self):
        with tempfile.TemporaryDirectory() as directory:
            lock = Path(directory) / 'scheduler.lock'
            with scheduler_lock(lock) as acquired:
                self.assertTrue(acquired)
                with scheduler_lock(lock) as busy:
                    self.assertFalse(busy)
            with scheduler_lock(lock) as available:
                self.assertTrue(available)


class AgentCheckTests(unittest.TestCase):
    def test_single_agent_submission_retains_session_and_redacts_result(self):
        calls = []

        class Link:
            def tool(self, name, **arguments):
                calls.append((name, arguments))
                if name == 'list_peers':
                    return {'peers': [{'peer': SOURCE, 'online': True, 'revoked': False}]}
                if name == 'start_session':
                    return {'id': 'req-a', 'result': {'session_id': 'session-a'}}
                if name == 'read_session':
                    return {'result': {'status': 'idle', 'last_result': {
                        'result': '入口已核对 password=sample-secret', 'is_error': False}}}
                raise AssertionError(name)

        @contextmanager
        def test_link(_source):
            yield SOURCE, Link()

        with tempfile.TemporaryDirectory() as directory, patch('agent_check.linked', test_link):
            path = Path(directory) / 'agent-check-test.sqlite3'
            store = AgentChecks(path)
            first = store.create(SOURCE, TABLE, '2026-12-03', [TASK])
            repeated = store.create(SOURCE, TABLE, '2026-12-03', [TASK])
            self.assertEqual(repeated['id'], first['id'])
            self.assertEqual(calls[1][1]['client_id'], first['id'])
            resumed = AgentChecks(path).poll(repeated)
            self.assertEqual(resumed['state'], 'DONE')
            self.assertEqual(resumed['session_id'], 'session-a')
            self.assertNotIn('sample-secret', resumed['message'])
            self.assertEqual([name for name, _ in calls].count('start_session'), 1)
            self.assertEqual(store.latest(SOURCE, TABLE, '2026-12-03')['state'], 'DONE')


class NativeScopeTests(unittest.TestCase):
    def setUp(self):
        self.table = 'unknown_original_detail'
        self.row = dict(id=30, source_type=SOURCE, job_code='production-task', table_name=self.table,
                        period='2026-12-03', period_type='day', account_id=37, state='EMPTY')
        self.plan = dict(job_code='production-task', table=self.table, single_table=True,
                         database='d_root_project_mid_db_financialanalysis', date_column='stat_date',
                         account_column='merchant_code', account_value='one',
                         args=['--merchant', 'one', '--date', '2026-12-03', '--module', 'selected'])

    def test_native_scope_accepts_a_table_with_no_static_route(self):
        parsed = proposal_from(json.dumps(self.plan))
        self.assertEqual(validate_plan(parsed, self.row, date(2026, 12, 4))['table'], self.table)

    def test_native_scope_rejects_unrelated_args_and_second_day(self):
        for patch in ({'table': 'other_table'}, {'single_table': False}, {'account_value': 'another'},
                      {'args': [*self.plan['args'], '--no-database']},
                      {'args': ['--merchant', 'one', '--start-date', '2026-12-02', '--end-date', '2026-12-03']}):
            with self.subTest(patch=patch), self.assertRaises(NativeError):
                validate_plan(dict(self.plan, **patch), self.row, date(2026, 12, 4))

    def test_native_scope_only_rechecks_confirmed_empty_explicitly(self):
        self.assertIsNone(allowed_scope(self.row, 0, 'empty', True))
        with self.assertRaises(NativeError):
            allowed_scope(self.row, 0, 'empty', False)
        with self.assertRaises(NativeError):
            allowed_scope(self.row, 5, 'empty', True)

    def test_native_shop_uses_the_worker_mapping_for_the_selected_ledger_account(self):
        row = dict(self.row, job_code=XHS.task, table_name=XHS.table, account_id=46)
        plan = dict(self.plan, job_code=XHS.task, table=XHS.table, date_column=XHS.detail_date,
                    account_column=XHS.detail_account, account_value='kono',
                    args=['--shop', 'kono', '--date', row['period']])
        bindings = [{'account_id': 46, 'browser_port': 4111}, {'account_id': 47, 'browser_port': 4112}]
        fields = [{'name': XHS.detail_date, 'type': 'datetime'}, {'name': XHS.detail_account, 'type': 'varchar'}]
        worker = {'routes': {XHS.task: {'accounts': {'46': {'shop': 'kono'}, '47': {'shop': 'iry'}}}}}
        with patch('native_backfill.ledger_record', return_value=row), \
                patch('native_backfill.original_count', return_value=0), \
                patch('storage.today', return_value=date(2026, 12, 4)), \
                patch('storage.one', return_value={'n': 1}), \
                patch('storage.query', side_effect=lambda conn, sql, args: fields if 'information_schema' in sql else bindings), \
                patch('storage.get_worker', return_value=worker):
            self.assertEqual(checked_scope(None, plan, row['id'])[0]['account_value'], 'kono')
            for wrong in ('iry', '46'):
                with self.subTest(wrong=wrong), self.assertRaises(NativeError):
                    checked_scope(None, dict(plan, account_value=wrong,
                                             args=['--shop', wrong, '--date', row['period']]), row['id'])


class EmptyRecheckTests(unittest.TestCase):
    def test_native_empty_recheck_uses_the_already_validated_native_scope(self):
        job = dict(id='job', recheck_empty=True, native={'ledger_id': 3}, route=JD_UNION,
                   baseline_batch=None)
        with patch.multiple('worker', pulse=lambda *_: None, execute=lambda *_: None,
                            evidence=lambda *_: (('EMPTY', '核验完成', 0), None)), \
                patch('worker.run_child', return_value=(0, False)) as run, patch('worker.finish') as finish:
            run_job(None, 'source-worker', {}, job)
            run.assert_called_once()
            finish.assert_called_once_with(None, 'job', 'source-worker', 'EMPTY', '核验完成', 0, batch_id=None)

    def test_confirmed_empty_shows_one_available_action_for_ready_worker(self):
        worker = {'online': True, 'stage': 'READY', 'recheck_protocol': 1,
                  'routes': {ALI_UD.task: {'accounts': {'31': {'name': 'account1', 'shop': 'account1'}}}}}
        row = {'reason': 'platform_no_data', 'state': 'EMPTY'}
        with patch.multiple('dashboard', get_worker=lambda *_: worker,
                            pilot_ledger=lambda *_: row, active_job=lambda *_: None,
                            pilot_evidence=lambda *_: (None, 0), due=lambda *_: True):
            result = inspect_scope(None, ALI_UD, '2026-12-03', 31)
        self.assertTrue(result['eligible'])
        self.assertEqual(result['operation'], 'recheck')

    def test_recheck_needs_explicit_request_and_still_empty_data(self):
        confirmed = ('EMPTY', '平台无数据', 0)
        existing = ('AVAILABLE', '已有数据', 12)
        self.assertTrue(repeat_confirmed_empty({'recheck_empty': 1}, confirmed))
        self.assertFalse(repeat_confirmed_empty({'recheck_empty': 1}, existing))
        self.assertFalse(repeat_confirmed_empty({}, confirmed))

    def test_agent_response_hides_code_and_uses_plain_language(self):
        job = {'id': 'x', 'state': 'DONE', 'ledger_id': 3,
               'message': '{"job_code":"ali-ud","args":["--date"],"single_table":false, '
                          '"reason_code":"multiple_business_tables"}'}
        response = public_agent_check(job)
        self.assertIn('多份业务数据', response['summary'])
        self.assertNotIn('message', response)
        self.assertNotIn('--date', str(response))

    def test_old_read_only_check_never_says_still_running(self):
        job = dict(id='x', ledger_id=31, state='ATTENTION', message='internal paths')
        self.assertIn('人工关注', public_agent_check(job)['summary'])
        for prefix, field in [('仅跟踪原核查','不占用'),('已等待10分钟','10 分钟')]:
            response = public_agent_check(dict(job, state='CHECKING', message=prefix + ' internal paths'))
            self.assertIn(field, response['summary'])
            self.assertNotIn('internal paths', str(response))

    def test_agent_decline_preserves_the_specific_reason(self):
        message = '{"status":"not_submitted","reason_code":"production_route_unavailable"}'
        receipt = dict(id='x', state='DONE', source='rpa_I', ledger_id=330590, message=message)
        self.assertIn('找不到这项任务可调用的回补入口', public_agent_check(receipt)['summary'])
        self.assertNotIn('reason_code', str(public_agent_check(receipt)))
        with self.assertRaises(NativeError):
            proposal_from(message)


if __name__ == '__main__':
    unittest.main()
