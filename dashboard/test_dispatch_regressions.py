import json
import unittest
from contextlib import closing
from datetime import datetime
from unittest.mock import Mock, patch

import unknown_agent as agent
import unknown_dispatch as dispatch
from routes import C_JD_ADS, ledger_account_id
from unknown_watch import BEIJING, GRACE, observe, observe_indexed, open_state


class AutomaticScopeTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(id=51, source_type='rpa_D', job_code='orders', table_name='detail',
                        account_id=12, account_name='Shop A')
        self.plan = dict(database='d_root_project_orders', table='detail', account_column='shop_id',
                         account_value='12', date_column='business_day', entry='collector', locking='scheduler')

    def catalog(self, _conn, statement, args):
        if 'information_schema.tables' in statement:
            return [{'schema_name': self.plan['database']}]
        if 'information_schema.columns' in statement:
            return [{'COLUMN_NAME': args[-2]}, {'COLUMN_NAME': args[-1]}]
        self.fail(f'Unexpected query: {statement}')

    def test_rejects_free_text_alias_but_accepts_ledger_account(self):
        with patch.object(dispatch, 'query', side_effect=self.catalog):
            self.assertFalse(dispatch.plan_ok(None, self.row,
                                              dict(self.plan, account_value='34', account_binding='Agent explanation')))
            self.assertTrue(dispatch.plan_ok(None, self.row, self.plan))

    def test_non_registered_short_table_must_resolve_to_exactly_one_schema(self):
        def catalog(conn, statement, args):
            if 'information_schema.tables' in statement:
                return [{'schema_name': self.plan['database']}, {'schema_name': 'd_root_project_other'}]
            return self.catalog(conn, statement, args)

        with patch.object(dispatch, 'query', side_effect=catalog):
            self.assertFalse(dispatch.plan_ok(None, self.row, self.plan))
            qualified = dict(self.row, table_name=f"{self.plan['database']}.{self.plan['table']}")
            self.assertTrue(dispatch.plan_ok(None, qualified, self.plan))

    def test_c_advertiser_must_match_the_id_parsed_from_the_ledger(self):
        row = dict(self.row, source_type=C_JD_ADS.source, job_code='jd_financialanalysis.' + 'a' * 20,
                   table_name=C_JD_ADS.table, account_id=None, account_name='京东投放账户 [123]')
        plan = dict(self.plan, database=C_JD_ADS.database, table=C_JD_ADS.table,
                    account_column=C_JD_ADS.detail_account, date_column=C_JD_ADS.detail_date, account_value='123')
        with patch.object(dispatch, 'query', side_effect=self.catalog):
            self.assertFalse(dispatch.plan_ok(None, row, dict(plan, account_value='456', account_binding='claimed')))
            self.assertTrue(dispatch.plan_ok(None, row, plan))
            qualified = dict(row, table_name=f'{C_JD_ADS.database}.{C_JD_ADS.table}')
            self.assertEqual(ledger_account_id(qualified), 123)
            self.assertTrue(dispatch.plan_ok(None, qualified, plan))

    def test_wechat_shop_id_is_proven_by_the_production_store_mapping(self):
        row = dict(self.row, source_type='api', job_code='order.wechat-funds.daily.v1@store',
                   table_name='wechat_funds_flow')
        plan = dict(self.plan, database='d_root_project_mid_db_financialanalysis', table=row['table_name'],
                    account_column='shop_id', date_column='bookkeeping_time', account_value='wx-store')

        def catalog(conn, statement, args):
            if 'platform_store_config' in statement:
                return [{'source_platform_id': 'wx-store'}] if args == ('WECHAT', 12) else []
            return self.catalog(conn, statement, args)

        with patch.object(dispatch, 'query', side_effect=catalog):
            self.assertTrue(dispatch.plan_ok(None, row, plan))
            self.assertFalse(dispatch.plan_ok(None, row, dict(plan, account_value='12')))


class RemoteRecoveryTests(unittest.TestCase):
    def test_failed_d_readonly_launch_can_recover_without_resubmitting_execution(self):
        error = dict(id='audit-id', status='failed', is_error=True,
                     result=dict(outcome='executor_error', reason='FileNotFoundError'))
        with patch.object(agent,'remote_target',return_value=('rpa_D',{})),patch.object(agent,'StdioLink'):
            for phase,reply,expected in [('audit',error,True),('execute',error,False),
                    ('audit',dict(error,status='uncertain'),False),
                    ('audit',dict(error,id='other'),False)]:
                packet=dict(request_id='audit-id')
                with patch.object(agent,'source_request_status',return_value=reply):
                    agent.remote_poll(dict(phase=phase,source='rpa_D'),packet,Mock())
                self.assertEqual('launch_failure' in packet,expected)

    def test_only_failed_i_reviewer_launch_can_be_retired(self):
        failure = dict(id='audit-id', status='failed', is_error=True,
                       result=dict(outcome='executor_error', reason='FileNotFoundError'))
        for phase, reply, retry in [
            ('audit', failure, True), ('execute', failure, False),
            ('audit', dict(failure, id='different'), False),
            ('audit', dict(failure, status='uncertain'), False),
            ('audit', dict(failure, result=dict(failure['result'], session_id='live')), False),
            ('audit', dict(failure, result=dict(outcome='executor_error', reason='TimeoutError')), False),
        ]:
            with self.subTest(phase=phase, reply=reply), (
                    patch.object(agent, 'remote_target', return_value=('rpa-I-project', {}))
            ), patch.object(agent, 'StdioLink'), patch.object(agent, 'source_request_status', return_value=reply):
                receipt = dict(request_id='audit-id')
                agent.remote_poll(dict(phase=phase, source='rpa_I'), receipt, Mock())
                self.assertEqual(receipt['request_id'], 'audit-id')
                self.assertEqual('launch_failure' in receipt, retry)

    def test_replacing_failed_audit_keeps_original_i_flight_and_cooldown(self):
        row = dict(id=51, source_type='rpa_I', job_code='orders', table_name='detail', period='2026-12-08',
                   period_type='day', account_id=12, account_name='A', state='UNKNOWN', reason='missing',
                   reported_at=datetime(2026, 12, 9, 10))
        start = row['reported_at'].replace(tzinfo=BEIJING).timestamp()
        ref = 'a'*32
        req = dispatch.request(row, 'execute', ref, {'plan': {}})
        audit = dict(ref='b'*32, receiver='rpa-I-project', request_id='bad', deadline=start-1,
                     launch_failure=dict(request_id='bad', reason='FileNotFoundError'))
        receipt = dict(req=req, guard=True, session='original', receiver='rpa-I-project',
                       result=dict(status='uncertain'), audit_needed=True, audit=audit)
        with closing(open_state(':memory:')) as db, db:
            observe(db, row, start)
            gid = db.execute('SELECT id FROM gap').fetchone()[0]
            db.execute("UPDATE gap SET state='uncertain', attempts=1")
            db.execute('INSERT INTO dispatch VALUES (?,?,?,?,?,?,?)',
                       (ref, gid, 'rpa_I', 'detail', 'execute', json.dumps(receipt), start))
            db.commit()
            def run():
                dispatch.run_flight(db, None, db.execute('SELECT * FROM dispatch').fetchone())
            with (patch.object(dispatch, 'remote_poll', side_effect=[dict(status='uncertain'), None]) as poll,
                  patch.object(dispatch, 'release') as release, patch.object(dispatch, 'latest', return_value=row),
                  patch.object(dispatch, 'lookup', return_value={'status': 'miss', 'cases': []}),
                  patch.object(dispatch.time, 'time', return_value=start) as clock):
                run()
                saved = json.loads(db.execute('SELECT receipt FROM dispatch').fetchone()[0])
                self.assertEqual(saved['failed_audits'][0]['request_id'], 'bad')
                self.assertNotIn('audit', saved)
                run()
                self.assertEqual(poll.call_count, 1)
                clock.return_value += dispatch.REMOTE_RETRY_INTERVAL+1
                run()
                new = poll.call_args.args[0]
                self.assertEqual((new['phase'], new['original_ref'], new['original_session']),
                                 ('audit', ref, 'original'))
                self.assertNotEqual(new['ref'], audit['ref'])
                self.assertEqual(tuple(db.execute('SELECT attempts,state FROM gap').fetchone()), (1,'uncertain'))
                release.assert_not_called()

    def test_missing_session_enters_recovery_instead_of_polling_forever(self):
        client = Mock()
        client.tool.return_value = {'status': 'completed', 'is_error': True, 'result': {'error': 'session_not_found'}}
        with (patch.object(agent, 'remote_target', return_value=('rpa_D', {})),
              patch.object(agent, 'StdioLink', return_value=client)):
            result = agent.remote_poll({'phase': 'execute'}, {'session': 'prior-session'}, Mock())
        self.assertEqual(result['status'] if result else None, 'uncertain')

    def test_stuck_remote_session_retains_the_reservation_and_starts_audit(self):
        row = dict(id=51, source_type='rpa_D', job_code='orders', table_name='detail', period='2026-12-08',
                   period_type='day', account_id=12, account_name='Shop A', state='UNKNOWN', reason='missing',
                   reported_at=datetime(2026, 12, 9, 10))
        start = row['reported_at'].replace(tzinfo=BEIJING).timestamp()
        ref = 'a' * 32
        req = dispatch.request(row, 'execute', ref, {'plan': {}})
        with closing(open_state(':memory:')) as db, db:
            observe(db, row, start)
            gap_id = db.execute('SELECT id FROM gap').fetchone()[0]
            db.execute('UPDATE gap SET state=\'assigned\' WHERE id=?', (gap_id,))
            db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',
                       (ref, gap_id, row['source_type'], row['table_name'], 'execute',
                        json.dumps({'req': req, 'guard': True, 'session': 'prior-session'}), start))
            db.commit()
            with (patch.object(dispatch, 'remote_poll', return_value=None) as remote,
                  patch.object(dispatch, 'latest', return_value=row),
                  patch.object(dispatch, 'release') as release,
                  patch.object(dispatch, 'lookup', return_value={'status': 'miss', 'cases': []}),
                  patch.object(dispatch.time, 'time', return_value=start + 86400) as clock):
                dispatch.run_flight(db, None, db.execute('SELECT * FROM dispatch').fetchone())
                self.assertEqual(db.execute('SELECT state FROM gap').fetchone()[0], 'uncertain')
                clock.return_value += 300
                dispatch.run_flight(db, None, db.execute('SELECT * FROM dispatch').fetchone())
                release.assert_not_called()
                audit = remote.call_args.args[0]
            self.assertEqual((audit['phase'], audit['original_ref'], audit['original_session']),
                             ('audit', ref, 'prior-session'))

    def test_i_audit_packet_can_only_read_the_original_execution(self):
        ref = 'a' * 32
        audit_ref = 'b' * 32
        req = dict(phase='audit', ref=audit_ref, original_ref=ref, source='rpa_I',
                   baseline_reported='2026-12-09 10:00:00',
                   scope=dict(ledger_id=4, account_id=12, job_code='orders', business_day='2026-12-08'),
                   previous={'plan': {'table': 'detail'}})
        client = Mock()
        client.tool.side_effect = [{'result': {'session_id': 'audit-session'}},
                                   {'result': {'status': 'completed', 'last_result': {
                                       'result': json.dumps({'status': 'not_started', 'task_id': ref,
                                                             'reason_code': 'prelaunch_rejected'})}}}]
        receipt = {}
        with (patch.object(agent, 'remote_target', return_value=(agent.PEER, {})),
              patch.object(agent, 'StdioLink', return_value=client),
              patch.object(agent, 'require_online_peer')):
            agent.remote_poll(req, receipt, Mock())
            wire = client.tool.call_args.kwargs
            self.assertEqual(wire['client_id'], audit_ref)
            packet = json.loads(wire['text'])
            self.assertEqual((packet['action'], packet['scope']['ref'], packet['scope']['dispatch_mode']),
                             ('audit', ref, 'automatic'))
            result = agent.remote_poll(req, receipt, Mock())
            self.assertEqual(result['status'], 'not_started')


class IndexedDispatchTests(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.started = '2026-12-09 09:59:00'
        self.reported = datetime.fromisoformat('2026-12-09 10:00:00')
        self.now = self.reported.replace(tzinfo=BEIJING).timestamp()
        self.row = dict(id=51, source_type='rpa_E', job_code='orders', table_name='detail', period='2026-12-08',
                        period_type='day', account_id=12, account_name='Shop A', state='UNKNOWN', reason='missing',
                        reported_at=self.reported)
        with self.db:
            self.db.execute('INSERT INTO indexed_cursor VALUES(1,?,?,?)', (self.started, self.started, self.now))
            observe_indexed(self.db, self.row, self.now, indexed_since=self.started)

    def test_due_recheck_detects_a_new_report_before_the_monitor(self):
        new = dict(self.row, reported_at=datetime.fromisoformat('2026-12-09 10:14:00'))
        with (patch.object(dispatch, 'latest', return_value=new),
              patch.object(dispatch.time, 'time', return_value=self.now + GRACE)):
            dispatch.enqueue_due(self.db, None, indexed=True)
        req = dispatch.json.loads(self.db.execute('SELECT receipt FROM dispatch').fetchone()[0])['req']
        self.assertEqual(req['baseline_reported'], str(new['reported_at']))
        self.assertEqual(self.db.execute('SELECT due FROM gap').fetchone()[0], self.now + GRACE)

    def test_gap_keeps_grace_if_new_report_arrives_after_assignment_before_submission(self):
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now + GRACE)):
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        new = dict(self.row, reported_at=datetime.fromisoformat('2026-12-09 10:15:02'))
        now = self.now + GRACE + 3
        with (patch.object(dispatch, 'latest', return_value=new),
              patch.object(dispatch, 'held', return_value=True), patch.object(dispatch, 'release') as release,
              patch.object(dispatch, 'lookup', return_value={'status': 'miss', 'cases': []}),
              patch.object(dispatch, 'remote_poll') as remote,
              patch.object(dispatch.time, 'time', return_value=now)):
            dispatch.run_flight(self.db, None, flight)
        remote.assert_not_called()
        release.assert_called_once()
        self.assertIsNone(self.db.execute('SELECT id FROM dispatch').fetchone())
        self.assertEqual(tuple(self.db.execute('SELECT state,due FROM gap').fetchone()), ('waiting', self.now + GRACE))

    def test_automatic_dispatch_uses_report_date_instead_of_business_date(self):
        yesterday = dict(self.row, id=50, reported_at=datetime(2026, 12, 8, 23, 59))
        with self.db:
            dispatch.observe(self.db, yesterday, self.now - 12 * 3600)
            self.db.execute('INSERT OR IGNORE INTO indexed_gap SELECT id FROM gap')
        with (patch.object(dispatch, 'latest', side_effect=lambda _, gap:
                                  {50: yesterday, 51: self.row}[gap['ledger']]),
              patch.object(dispatch.time, 'time', return_value=self.now + GRACE)):
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT receipt FROM dispatch').fetchone()
        self.assertEqual(dispatch.json.loads(flight['receipt'])['req']['scope']['ledger_id'], 51)

    def test_second_midnight_expires_unsubmitted_flight_but_manual_can_pick_it(self):
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now+GRACE)):
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        next_day = self.now + 48 * 3600
        with (patch.object(dispatch.time, 'time', return_value=next_day),
              patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'release'),
              patch.object(dispatch, 'remote_poll') as remote):
            dispatch.run_flight(self.db, None, flight, automatic=True)
            remote.assert_not_called()
            dispatch.enqueue_due(self.db, None, indexed=True)
            self.assertIsNone(self.db.execute('SELECT id FROM dispatch').fetchone())
            dispatch.enqueue_due(self.db, None, pilot=self.row['id'])
        self.assertIsNotNone(self.db.execute('SELECT id FROM dispatch').fetchone())

    def test_missing_scoped_entry_schedules_repair_with_zero_executions(self):
        proof = dict(file='collector.py:10', limitation='导入固定滚动窗口', test='比较生成的写入日期')
        plan = dict(database='d_root_project_example', table='detail', date_column='day',
                    account_column='account_id', account_value=12, entry='collector --day', locking='original')
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch.time, 'time', return_value=self.now + GRACE),
              patch.object(dispatch, 'release'), patch.object(dispatch, 'valid_patch', return_value=True),
              patch.object(dispatch, 'plan_ok', return_value=True)):
            for phase, result in [
                ('check', dict(status='repair_required', reason_code='scoped_entry_missing', defect_evidence=proof)),
                ('prepare_repair', dict(status='prepared', plan=plan)),
            ]:
                dispatch.enqueue_due(self.db, None, indexed=True)
                flight = self.db.execute('SELECT * FROM dispatch').fetchone()
                self.assertEqual(flight['phase'], phase)
                req = dispatch.json.loads(flight['receipt'])['req']
                gap = self.db.execute('SELECT * FROM gap WHERE id=?', (flight['gap_id'],)).fetchone()
                dispatch.complete(self.db, None, flight, gap, req, result)
            dispatch.enqueue_due(self.db, None, indexed=True)
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(flight['phase'], 'repair')
        self.assertEqual(dispatch.json.loads(flight['receipt'])['req']['previous']['plan'], plan)
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0], 0)
