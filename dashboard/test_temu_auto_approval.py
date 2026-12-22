import json
import unittest
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import temu_auto_approval as temu
import unknown_delivery as delivery
from unknown_watch import BEIJING, GRACE, observe_indexed, open_state


class TemuAutoApproval(unittest.TestCase):
    def test_single_line_retry_requires_proof_and_deduplicates(self):
        original = temu.build_approval(self.item, self.row, self.now)
        previous = dict(native_spec=json.dumps(dict(approval=original)),
                        message='未通过单行审批格式校验。未启动采集，未写库')
        corrected = temu.single_line_retry(original)
        self.assertNotEqual(original['check_id'], corrected['check_id'])
        for evidence, duplicate, allowed in (
                (previous, None, True), (previous, {'id':corrected['check_id']}, False),
                (dict(previous,message='已启动'),None,False),
                (dict(previous,native_spec='{}'),None,False)):
            with patch.object(temu,'queue_admission',return_value=nullcontext()), \
                    patch.object(temu,'one',side_effect=[self.row,evidence,duplicate]), \
                    patch.object(temu,'overlapping_backfill',return_value=False), \
                    patch.object(temu,'target_rows',return_value={'rows_count':0}), \
                    patch.object(temu,'execute') as write:
                result=temu.reserve(Mock(),self.item,self.now,rejected_format_ref=original['check_id'])
                self.assertEqual(result,corrected if allowed else None)
                self.assertEqual(write.call_count,int(allowed))

    def test_relay_approval_is_exactly_one_machine_line(self):
        approval = temu.build_approval(self.item, self.row, self.now)
        body = temu.approval_text(approval)
        self.assertEqual(body.splitlines(), [body])
        self.assertTrue(body.startswith('TEMU_AUTO_APPROVAL='))
        self.assertEqual(json.loads(body.split('=', 1)[1]), approval)

    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.now = datetime(2026, 12, 10, 18, tzinfo=BEIJING).timestamp()
        self.baseline = datetime(2026, 12, 10, 16, 10)
        self.row = {'id': 900001, 'source_type': 'rpa_D', 'job_code': temu.TASK,
                    'table_name': temu.BUSINESS_TABLE, 'period_type': 'day', 'period': '2026-12-10',
                    'account_id': -8, 'account_name': 'WIS US', 'state': 'UNKNOWN', 'rows_count': None,
                    'reported_at': self.baseline.isoformat(sep=' '), 'reason': 'refresh_failed:ZiniaoAuthenticationRequired'}
        self.route = ('rpa_D', {'env': {'APB_RELAY_URL': 'https://fixture.invalid'}})
        self.session = 'b78d4932-51cb-4105-a109-69c4e9f60577'
        route_patch = patch.object(temu, 'remote_target', return_value=self.route)
        route_patch.start()
        self.addCleanup(route_patch.stop)
        with self.db:
            observe_indexed(self.db, self.row, self.now-GRACE-10, indexed_since='2026-12-10 00:00:00')
        gaps = delivery.notice_candidates(self.db, self.now, indexed=True)
        with patch.object(delivery, 'one', return_value=self.row):
            delivery.enqueue_notices(self.db, Mock(), gaps, self.now)
        pending = self.db.execute('SELECT * FROM dispatch_delivery').fetchone()
        self.client = Mock()
        self.client.tool.side_effect = (
            {'peers': [{'peer': 'rpa_D', 'online': True}]},
            {'id': 'req_' + 'a'*32, 'status': 'completed', 'result': {'session_id': self.session}},
        )
        with patch.object(delivery, 'remote_target', return_value=self.route), \
                patch.object(delivery, 'StdioLink', return_value=self.client):
            delivery.send_remote(self.db, pending, json.loads(pending['payload']), self.now, current=True)
        self.item = self.db.execute('''SELECT n.*,g.ledger,g.identity,g.observed FROM dispatch_delivery n
            JOIN gap g ON g.id=n.gap_id WHERE n.status='delivered' ''').fetchone()

    def test_next_day_executes_in_original_notice_and_confirms_both_tables(self):
        conn = Mock()
        current = dict(self.row, reported_at=self.baseline)
        with patch.object(temu, 'one', side_effect=(current, None)), \
                patch.object(temu, 'queue_admission', return_value=nullcontext()), \
                patch.object(temu, 'overlapping_backfill', return_value=None), \
                patch.object(temu, 'target_rows', return_value={'rows_count': 0}), \
                patch.object(temu, 'execute') as write:
            temu.reserve(conn, self.item, self.now)
        self.assertEqual(write.call_count, 1)
        spec = json.loads(write.call_args.args[2][-1])
        approval = spec['approval']
        self.assertEqual((approval['ledger_id'], approval['business_day']), (900001, '2026-12-10'))
        self.assertEqual(approval['session_id'], self.session)
        self.assertEqual(approval['delivery_ref'], self.item['ref'])
        ref = approval['check_id']
        job = {'created_at': datetime.fromtimestamp(self.now-15, timezone.utc).replace(tzinfo=None),
               'native_spec': json.dumps(spec)}
        self.client.tool.side_effect = TimeoutError('response lost')
        @contextmanager
        def linked(_source):
            yield 'rpa_D', self.client
        with patch.object(temu, 'linked', linked), patch.object(temu, 'one', return_value=current), \
                patch.object(temu, 'execute') as write, patch.object(temu, 'release') as release, \
                patch.object(temu, 'target_rows', return_value={'rows_count': 0}):
            temu.advance(self.db, conn, job, self.now)
            self.assertFalse(release.called)
        job['native_spec'] = write.call_args.args[2][0]
        before_retry = self.client.tool.call_args
        result = dict(ref=ref, status='completed', started=True, exit_code=0)
        self.client.tool.side_effect = (
            {'id': 'req_' + 'b'*32, 'status': 'completed'},
            {'result': {'status': 'idle', 'queued': 0, 'last_result': {
                'result': 'TEMU_AUTO_RESULT=' + json.dumps(result)}}},
        )
        ready = dict(current, state='READY', rows_count=18, reason=None,
                     reported_at=self.baseline + timedelta(minutes=40))
        with patch.object(temu, 'linked', linked), patch.object(temu, 'one', side_effect=(current, ready)), \
                patch.object(temu, 'execute'), patch.object(temu, 'release') as release, \
                patch.object(temu, 'target_rows', side_effect=({'rows_count': 0}, {
                    'rows_count': 18, 'first_collection': self.baseline + timedelta(minutes=39)})):
            temu.advance(self.db, conn, job, self.now)
        after_retry = self.client.tool.call_args_list[-2]
        self.assertEqual(before_retry, after_retry)
        self.assertEqual(after_retry.kwargs['client_id'], ref)
        self.assertEqual(after_retry.kwargs['session_id'], self.session)
        self.assertEqual(after_retry.kwargs['text'], temu.approval_text(approval))
        self.assertIn('--repair-ledger-id 900001', temu.execution_text(approval))
        self.assertEqual(json.loads(after_retry.kwargs['text'].splitlines()[-1].partition('=')[2]), approval)
        release.assert_called_once_with(conn, ref, 'FILLED', '已回查 Temu 原表和台账，核验 18 行', 18,
                                        receipt_verified=True)

    def test_rejects_old_date_wrong_account_open_day_and_changed_route(self):
        for change in ({'period': '2026-12-09'}, {'account_name': '其他店'}, {'source_type': 'rpa_H'},
                       {'reason': 'business_day_open'}, {'reason': 'collection_pending'}, {'state': 'READY'}):
            with self.subTest(change=change):
                self.assertIsNone(temu.build_approval(self.item, dict(self.row, **change), self.now))
        changed = dict(self.item, route='other')
        self.assertIsNone(temu.build_approval(changed, self.row, self.now))

    def test_existing_reservation_or_data_prevents_approval(self):
        for duplicate, busy, rows in ((True, False, 0), (False, True, 0), (False, False, 1)):
            with self.subTest(duplicate=duplicate, busy=busy, rows=rows), \
                    patch.object(temu, 'one', side_effect=(self.row, duplicate)), \
                    patch.object(temu, 'queue_admission', return_value=nullcontext()), \
                    patch.object(temu, 'overlapping_backfill', return_value=busy), \
                    patch.object(temu, 'target_rows', return_value={'rows_count': rows}), \
                    patch.object(temu, 'execute') as write:
                temu.reserve(Mock(), self.item, self.now)
                write.assert_not_called()

    def test_indexed_cycle_only_reserves_live_unpaused_deliveries(self):
        conn = Mock()
        self.db.execute('INSERT INTO indexed_cursor VALUES (1,?,?,?)',
                        ('2026-12-10 00:00:00', '2026-12-10 17:55:00', self.now))
        with patch.object(temu.time, 'time', return_value=self.now), patch.object(temu, 'connect', return_value=conn), \
                patch.object(temu, 'query', return_value=[]), patch.object(temu, 'reserve') as reserve:
            temu.process_approvals(self.db)
            self.assertEqual(reserve.call_args.args[1]['ref'], self.item['ref'])
            reserve.reset_mock()
            self.db.execute('INSERT INTO automatic_pause VALUES (?,?,?,?)',
                            ('rpa_D', temu.DATABASE, temu.BUSINESS_TABLE, '-8'))
            temu.process_approvals(self.db)
            reserve.assert_not_called()

    def test_late_or_partial_rows_do_not_confirm_completion(self):
        approval = temu.build_approval(self.item, self.row, self.now)
        updated = dict(self.row, state='READY', rows_count=18, reported_at=self.baseline + timedelta(minutes=2))
        with patch.object(temu, 'target_rows', return_value={'rows_count': 17}):
            self.assertIsNone(temu.verified_state(Mock(), approval, updated, {}))
        with patch.object(temu, 'target_rows', return_value={'rows_count': 18, 'first_collection': self.baseline}):
            self.assertIsNone(temu.verified_state(Mock(), approval, updated, {}))
            self.assertIsNone(temu.verified_state(Mock(), approval, dict(updated, reason='partial: one page'), {}))

    def test_cutover_only_reads_a_previously_attempted_approval(self):
        approval = temu.build_approval(self.item, self.row, self.now)
        spec = dict(approval=approval, route=self.item['route'], attempted=True)
        job = dict(created_at=datetime.fromtimestamp(self.now-15, timezone.utc).replace(tzinfo=None),
                   native_spec=json.dumps(spec))
        self.client.tool.reset_mock(side_effect=True)
        self.client.tool.return_value = {'status':'completed', 'result':{'status':'running', 'queued':0}}
        @contextmanager
        def linked(_source):
            yield 'rpa_D', self.client
        with patch.object(temu, 'linked', linked), patch.object(temu, 'one', return_value=dict(self.row, reported_at=self.baseline)), \
                patch.object(temu, 'execute'), patch.object(temu, 'release') as release, \
                patch.object(temu, 'target_rows', return_value={'rows_count':0}):
            temu.advance(self.db, Mock(), job, self.now, resume_only=True)
        self.client.tool.assert_called_once_with('read_session', peer='rpa_D', session_id=self.session, limit=1)
        release.assert_not_called()
