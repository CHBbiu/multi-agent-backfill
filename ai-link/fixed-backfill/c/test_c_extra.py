"""Only simulated local requests. Never invoke C's production modules."""
from datetime import datetime
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, Mock

import c_extra as c

NOW = datetime(2026, 12, 21, 14, 0, tzinfo=c.old.BJ).timestamp()


def sample(task='pdd_orders'):
    req = dict(task=task, ref='e'*32, shop='样本店铺')
    if task == c.HOURLY:
        req.update(day='2026-12-20', hour=8, table=c.HOUR_TABLES[0])
    elif task == c.WIS:
        req.update(day='2026-12-20', shop='jd-001', table=c.WIS_TABLE)
    else:
        req.update(table=c.ORDERS[task], start='2026-12-19 00:00:00', end='2026-12-19 23:59:59')
        if task.startswith(('douyin_', 'kuaishou_')):
            req['time_type'] = 'updated'
    return req


class Manual(unittest.TestCase):
    def test_original_deadline_beats_new_window(self):
        from datetime import datetime, timezone
        limit = datetime.fromtimestamp(NOW + 101, timezone.utc).isoformat()
        with patch.dict(c.os.environ, BACKFILL_NOT_AFTER=limit):
            self.assertEqual(c.manual_deadline(), NOW + 101)
        with patch.dict(c.os.environ, BACKFILL_NOT_AFTER='2026-12-22T20:00:00'):
            with self.assertRaises(ValueError):
                c.manual_deadline()

    def setUp(self):
        clock = patch.object(c.time, 'time', return_value=NOW)
        clock.start()
        self.addCleanup(clock.stop)

    def test_orders_keep_original_fields(self):
        for task, table in c.ORDERS.items():
            with self.subTest(task=task):
                req = sample(task)
                p = c.plan(req)
                self.assertEqual(p.table, table)
                self.assertEqual(p.args[1], req['shop'])
                self.assertRaises(c.Rejected, c.plan, dict(req, table='tmall_order;SELECT'))
                if task == 'pdd_orders':
                    self.assertEqual(p.args[2:], ('--start-confirm-at', str(int(NOW)-62*3600),
                                                  '--end-confirm-at', str(int(NOW)-38*3600-1)))
                elif task == 'weixin_orders':
                    self.assertEqual(p.args[2:], ('--start-time', req['start'], '--end-time', req['end']))
                elif task.startswith('tmall_'):
                    self.assertEqual(p.args[2:], ('--start-modified', req['start'], '--end-modified', req['end']))
                else:
                    self.assertEqual(p.args[2:], ('--start', req['start'], '--end', req['end'],
                                                  '--time-type', 'updated'))
                    self.assertRaises(c.Rejected, c.plan, dict(req, time_type='all'))

    def test_does_not_accept_an_automatic_job_or_command(self):
        for extra in (dict(ledger_id=1), dict(cd_targets=[]), dict(job_code='pdd_orders_refresh.123'),
                      dict(scope={}), dict(argv=[]), dict(script='x'), dict(source='rpa_C'),
                      dict(shop='全店'), dict(shop='--all'), dict(shop='../../other'), dict(shop=''),
                      dict(shop='某店\n其他店'), dict(ref='../original')):
            self.assertRaises(c.Rejected, c.plan, {**sample(), **extra})

    def test_time_and_account_boundaries(self):
        for req in (
            dict(sample(), end='2026-12-19 00:00:00'),
            dict(sample(), start='2026-12-18 12:00:00'),
            dict(sample(), start='2026-12-21 12:00:00', end='2026-12-21 14:10:00'),
            dict(sample('kuaishou_aftersales'), start='2026-08-01 12:00:00', end='2026-08-01 13:00:00'),
            dict(sample(c.HOURLY), hour=True), dict(sample(c.HOURLY), hour=-1),
            dict(sample(c.HOURLY), hour=24), dict(sample(c.HOURLY), day='2026-12-21', hour=14),
            dict(sample(c.HOURLY), table='pdd_shop_live_daily_data'),
            dict(sample(c.WIS), shop='jd-003'), dict(sample(c.WIS), day='2026-12-21'),
            dict(sample(c.WIS), table='jd_promotion_account_section_daily_data'),
        ):
            self.assertRaises(c.Rejected, c.plan, req)

    def test_wis_explicit_account_and_date(self):
        for account in ('jd-001', 'jd-002'):
            req = dict(sample(c.WIS), shop=account)
            self.assertEqual(c.plan(req).args, ('--day', req['day'], '--account', account, '--write'))

    def test_hourly_scope(self):
        for table in c.HOUR_TABLES:
            p = c.plan(dict(sample(c.HOURLY), table=table))
            self.assertEqual(p.args[:8], ('--start', '2026-12-20', '--end', '2026-12-20',
                                         '--start-hour', '8', '--end-hour', '8'))
            self.assertEqual(p.args[8:], ('--tables', table, '--shop-name', '样本店铺'))

    def test_inventory_never_auto_and_original_only(self):
        inv = c.inventory()
        self.assertFalse(inv['automatic'])
        routes = {r['task']: r for r in inv['routes']}
        self.assertEqual(len(routes), 15)
        for task in c.DISABLED.keys() | c.ORIGINAL_ONLY.keys():
            self.assertEqual(routes[task]['mode'], 'agent')
            req = sample(task) if task in c.ORIGINAL_ONLY else dict(sample(), task=task)
            self.assertEqual(c.inspect_target(req)['mode'], 'agent')
            self.assertFalse(c.execute_local(req)['started'])
        for bad in (None, [], {}, {'task': []}, dict(sample(), start='明天')):
            self.assertEqual(c.inspect_target(bad)['mode'], 'agent')

    def test_foreign_host_refused_without_invoking_any_command(self):
        with patch.object(c, 'local_host', return_value=False), patch.object(c.subprocess, 'Popen') as run:
            self.assertEqual(c.execute_local(sample())['status'], 'needs_agent')
            run.assert_not_called()

    def test_timeout_holds_original_and_does_not_launch_twice(self):
        req = sample()
        with tempfile.TemporaryDirectory() as tmp, patch.object(c, 'STATE', Path(tmp)), \
                patch.object(c, 'local_host', return_value=True), patch.object(c.subprocess, 'Popen') as run:
            run.return_value.wait.side_effect = c.subprocess.TimeoutExpired('sample', 1)
            self.assertEqual(c.execute_local(req)['status'], 'uncertain')
            self.assertEqual(c.execute_local(req)['status'], 'uncertain')
            self.assertEqual(c.execute_local(dict(req, ref='7'*32))['status'], 'wait')
            run.assert_called_once()
            run.return_value.kill.assert_not_called()

    def test_completed_original_not_repeated(self):
        req = sample()
        with tempfile.TemporaryDirectory() as tmp, patch.object(c, 'STATE', Path(tmp)), \
                patch.object(c, 'local_host', return_value=True), patch.object(c.subprocess, 'Popen') as run:
            def finished(timeout):
                c.old.write_result(c.STATE / req['ref'], dict(ref=req['ref'], status='process_verified'))
            run.return_value.wait.side_effect = finished
            self.assertEqual(c.execute_local(req)['status'], 'process_verified')
            self.assertEqual(c.execute_local(req)['status'], 'process_verified')
            self.assertEqual(c.execute_local(dict(req, shop='其他'))['status'], 'uncertain')
            self.assertFalse((c.STATE / 'manual.active').exists())
            run.assert_called_once()

    def test_only_confirmed_unstarted_wait_can_recheck_same_request(self):
        req = sample()
        with tempfile.TemporaryDirectory() as tmp, patch.object(c, 'STATE', Path(tmp)), \
                patch.object(c, 'local_host', return_value=True), patch.object(c.subprocess, 'Popen') as run:
            def finished(timeout):
                n = run.call_count - 1
                result = c.old.wait(req, 'scheduled') if n == 0 else c.old.uncertain(req)
                c.old.write_result(c.attempt_folder(req['ref'], n), result)
            run.return_value.wait.side_effect = finished
            self.assertEqual(c.execute_local(req)['status'], 'wait')
            self.assertEqual(c.execute_local(dict(req, shop='other'))['status'], 'uncertain')
            self.assertEqual(c.execute_local(req)['status'], 'uncertain')
            self.assertEqual(c.execute_local(req)['status'], 'uncertain')
            self.assertEqual(run.call_count, 2)
            self.assertEqual(c.old.cached(req, c.STATE / req['ref'])['status'], 'wait')

    def test_orders_require_existing_lease_and_no_active_process(self):
        cur = Mock()
        p = c.plan(sample())
        old = dict(mode='backfill', platform='pdd', shop_name=p.shop, lease_owner=None, pending=1)
        cur.fetchall.return_value = [old]
        self.assertEqual(c.leases(cur, p), old)
        for rows in ([], [old, old], [dict(old, shop_name='other')],
                     [old, dict(old, mode='incremental', lease_owner='still-running')]):
            cur.fetchall.return_value = rows
            self.assertRaises(c.Rejected, c.leases, cur, p)
        cur.fetchone.side_effect = [None, {'id': 12}]
        self.assertRaises(c.Rejected, c.original_jobs, cur, p, sample())
        backend = Mock()
        backend.guard.return_value = 'SKIPPED_SCHEDULE_WINDOW'
        self.assertRaises(c.Busy, c.schedule, backend, Mock(), p)

    def test_opposing_platform_schema_changes_are_also_blocked(self):
        cur = Mock()
        rows = [dict(TABLE_NAME=t, COLUMN_NAME=k) for t, keys in (
            ('douyin_order_api_data', ['shop_name', 'actual_receive_amount']),
            ('platform_order_sync_state', ['platform', 'shop_name', 'mode', 'cursor_end', 'lease_owner', 'lease_until']),
            ('kuaishou_order_api_data', ['shop_name', 'estimated_income', 'actual_receive_amount', 'fee_detail']))
            for k in keys]
        cur.fetchall.return_value = rows
        p = c.plan(sample('douyin_orders'))
        c.schema(cur, p)
        cur.fetchall.return_value = rows[:-1]
        self.assertRaises(c.Rejected, c.schema, cur, p)

    def test_order_receipt_needs_exact_scope_and_caught_up(self):
        req = sample('douyin_orders')
        shop = dict(shop_name=req['shop'], start=req['start'], end=req['end'], completed_through=req['end'],
                    caught_up=True, status='success', processed=11)
        self.assertEqual(c.order_receipt(req, dict(errors=[], shops=[shop])), 11)
        for changes in (dict(completed_through=req['start']), dict(status='skipped'), dict(caught_up=False),
                        dict(processed=-1), dict(shop_name='其他')):
            self.assertRaises(c.Rejected, c.order_receipt, req, dict(errors=[], shops=[{**shop, **changes}]))

    def test_pdd_hour_preview_then_only_fill_missing_keys(self):
        req = sample(c.HOURLY)
        row = dict(table=req['table'], status='dry_run', sources=['archive'], issues=[],
                   missing_slots=0, candidate_rows=7, existing_rows=2, would_insert_rows=5, inserted_rows=0)
        manifest = dict(shop_name=req['shop'], tables=[req['table']], start=req['day'], end=req['day'],
                        hours=[req['hour']], write=False)
        self.assertEqual(c.archive_receipt(req, manifest, dict(tables=[row]), False), row)
        done = dict(row, status='success', inserted_rows=5)
        self.assertEqual(c.archive_receipt(req, dict(manifest, write=True), dict(tables=[done]), True), done)
        for changed in (dict(row, candidate_rows=3), dict(row, sources=[]), dict(row, missing_slots=1),
                        dict(row, status='incomplete'), dict(row, issues=['missing'])):
            self.assertRaises(c.Rejected, c.archive_receipt, req, manifest, dict(tables=[changed]), False)
        self.assertRaises(c.Rejected, c.archive_receipt, req, dict(manifest, hours=[8, 9]),
                          dict(tables=[row]), False)
        self.assertNotIn('--write', c.archive_command(c.plan(req), Path('preview'), False))
        self.assertIn('--write', c.archive_command(c.plan(req), Path('write'), True))

    def test_historical_daily_is_only_a_preview(self):
        for table in c.DAILY_ARCHIVES:
            args = c.historical_preview_args('样本', table, '2025-12-01')
            self.assertNotIn('--write', args)
            self.assertEqual(args[args.index('--tables') + 1], table)
        self.assertRaises(c.Rejected, c.historical_preview_args, '样本', c.HOUR_TABLES[0], '2025-12-01')
