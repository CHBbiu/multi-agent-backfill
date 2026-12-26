import json
import unittest
from contextlib import nullcontext
from datetime import datetime
from unittest.mock import Mock, patch

import unknown_dispatch as dispatch
import wis_vn_profile_recovery as recovery
from unknown_agent import instruction
from unknown_watch import BEIJING, observe_indexed, open_state


class WisVnProfileRecovery(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.day = '2026-12-11'
        self.report = datetime(2026, 12, 11, 9, 30)
        self.now = datetime(2026, 12, 11, 10, tzinfo=BEIJING).timestamp()
        self.rows = {}
        self.conn = Mock()
        self.latest = lambda conn, gap: self.rows[gap['ledger']]

    def add(self, key, index=0, **overrides):
        table, (job, account) = list(recovery.TARGETS.items())[index]
        row = dict(id=key, source_type='rpa_D', job_code=job, table_name=table, period='2026-12-10',
                   period_type='day', account_id=account, account_name='WIS.VN', state='UNKNOWN',
                   rows_count=None, reason='refresh_failed:TimeoutError', reported_at=self.report)
        row.update(overrides)
        self.rows[key] = row
        with self.db:
            observe_indexed(self.db, row, self.now-1100, indexed_since=self.day + ' 00:00:00')
        return self.db.execute('SELECT * FROM gap WHERE ledger=?', (key,)).fetchone()

    def schedule(self, now=None):
        now = self.now if now is None else now
        gaps = recovery.candidates(self.db, now)
        with patch.object(recovery, 'time', Mock(time=Mock(return_value=now))):
            recovery.enqueue(self.db, self.conn, gaps, latest=self.latest, original_busy=lambda *_: False)
        return self.db.execute('SELECT * FROM dispatch').fetchone()

    def run_flight(self, flight, result, now=None):
        now = self.now if now is None else now
        with (patch.object(dispatch.time,'time',return_value=now),
              patch.object(dispatch, 'latest', self.latest), patch.object(dispatch, 'held', return_value=True),
              patch.object(dispatch, 'release') as release, patch.object(dispatch, 'remote_poll', return_value=result) as remote,
              patch.object(recovery, 'time', Mock(time=Mock(return_value=now)))):
            dispatch.run_flight(self.db, self.conn, flight, automatic=True)
        return remote, release

    def test_requires_two_distinct_tables_and_exact_profile(self):
        self.add(1, 0, reason='collector_failed')
        self.add(2, 0, period=self.day)
        self.add(3, 1, account_name='WIS.US')
        self.add(4, 2, source_type='rpa_H')
        self.add(5, 3, reason='refresh_failed:order_export_page_timeout')
        self.assertEqual(recovery.candidates(self.db, self.now), [])
        self.add(6, 1)
        self.assertEqual({g['ledger'] for g in recovery.candidates(self.db, self.now)}, {2, 6})
        with self.db:
            self.db.execute("UPDATE gap SET detail='CDP connection timed out before navigation' WHERE ledger=1")
        self.assertEqual({g['ledger'] for g in recovery.candidates(self.db, self.now)}, {1, 2, 6})

    def test_connection_timeout_phrasing_from_d_without_matching_export_timeouts(self):
        self.add(1, 0, reason='collector_failed')
        self.add(2, 1, reason='collector_failed')
        with self.db:
            self.db.execute("UPDATE gap SET detail='原采集器连接紫鸟浏览器时超时，未取得官方报表' WHERE ledger=1")
            self.db.execute("UPDATE gap SET detail='已连接浏览器，等待导出超时' WHERE ledger=2")
        self.assertFalse(recovery.candidates(self.db,self.now))
        with self.db:
            self.db.execute("UPDATE gap SET detail='采集程序连接浏览器超时，未能导出订单' WHERE ledger=2")
        self.assertEqual({g['ledger'] for g in recovery.candidates(self.db,self.now)}, {1,2})

    def test_recovery_never_reopens_a_final_result(self):
        self.add(1, 0)
        self.add(2, 1)
        with self.db:
            self.db.execute("UPDATE gap SET state='blocked',attempts=3,notified='d-result-1' WHERE ledger=1")
        flight=self.schedule()
        if flight:
            self.run_flight(flight,dict(ref=flight['id'],profile='WIS.VN',status='ready',verified=True,restarted=True))
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts,notified FROM gap WHERE ledger=1').fetchone()),
                         ('blocked',3,'d-result-1'))

    def test_shared_recovery_can_drain_occupied_slots_without_preempting(self):
        self.add(1,0)
        self.add(2,1)
        old=self.add(3,2,reason='other')
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE id=?",(old['id'],))
            self.db.execute("INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)",
                            ('active',old['id'],'rpa_D#5','old','delivery_audit','{}',self.now))
        pending=recovery.pending(self.db,self.now)
        self.assertEqual(len(pending),2)
        self.assertEqual(self.schedule()['id'],'active')
        with self.db:
            self.db.execute("DELETE FROM dispatch WHERE id='active'")
        with patch.object(dispatch.time,'time',return_value=self.now):
            dispatch.enqueue_due(self.db,self.conn,indexed=True,defer_d=True)
        self.assertFalse(self.db.execute("SELECT 1 FROM dispatch").fetchone())
        self.assertEqual(self.schedule()['phase'],'profile_recovery')

    def test_ready_uses_original_slot_and_resumes_per_ledger_flow(self):
        self.add(1, 0)
        self.add(2, 1)
        self.add(3, 2, account_name='WIS.US')
        with self.db:
            self.db.execute("UPDATE gap SET state='blocked', attempts=2 WHERE ledger=2")
        flight = self.schedule()
        self.assertEqual(flight['phase'], 'profile_recovery')
        self.assertEqual(recovery.candidates(self.db, self.now), [])
        req = json.loads(flight['receipt'])['req']
        line = next(line for line in instruction(req).splitlines() if line.startswith('WIS_VN_PROFILE_RECOVERY='))
        packet = json.loads(line.split('=', 1)[1])
        self.assertEqual(packet['ledger_ids'], [1, 2])
        self.assertEqual(packet['ref'], flight['id'])
        confirmation = dict(ref=flight['id'], profile='WIS.VN', status='ready', verified=True, restarted=True)
        self.run_flight(flight, confirmation)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        self.assertEqual(recovery.candidates(self.db, self.now), [])
        states = [tuple(r) for r in self.db.execute('SELECT ledger,state,attempts FROM gap ORDER BY ledger')]
        self.assertEqual(states, [(1, 'waiting', 0), (2, 'waiting', 2), (3, 'waiting', 0)])
        self.assertTrue(recovery.last_verified(self.db, 1, self.now))
        self.assertFalse(recovery.last_verified(self.db, 3, self.now))

    def test_lock_wait_uses_cooldown_without_losing_original_counts(self):
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        until = datetime.fromtimestamp(self.now+70, BEIJING).isoformat()
        self.run_flight(flight, dict(ref=flight['id'], profile='WIS.VN', status='wait', restarted=False, until=until))
        self.assertEqual(recovery.candidates(self.db, self.now+20), [])
        next_flight = self.schedule(self.now+71)
        self.assertNotEqual(next_flight['id'], flight['id'])

    def test_busy_profile_keeps_connection_evidence_for_next_check(self):
        self.add(1, 0, reason='collector_failed')
        self.add(2, 1, reason='collector_failed')
        with self.db:
            self.db.execute("UPDATE gap SET detail='连接紫鸟浏览器时超时',attempts=1")
        flight = self.schedule()
        until = datetime.fromtimestamp(self.now+90, BEIJING).isoformat()
        self.run_flight(flight, dict(ref=flight['id'],profile='WIS.VN', status='wait',
                                     reason='原定时任务占锁',restarted=False,until=until))
        self.assertFalse(self.schedule(self.now+89))
        self.assertIsNotNone(self.schedule(self.now+91))
        self.assertEqual([r[0] for r in self.db.execute('SELECT attempts FROM gap')], [1,1])

    def test_stale_candidates_cannot_resubmit_after_uncertain_restart(self):
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        stale = recovery.pending(self.db, self.now)
        self.assertEqual(len(stale), 2)
        self.run_flight(flight, dict(ref=flight['id'],profile='WIS.VN',status='uncertain',
                                     restarted=True, reason='official_page_unverified'))
        with patch.object(recovery, 'time', Mock(time=Mock(return_value=self.now+1))):
            recovery.enqueue(self.db, self.conn, stale, latest=self.latest, original_busy=lambda *_: False)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_existing_unsent_reservation_respects_new_cooldown(self):
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        with self.db:
            self.db.execute("INSERT INTO wis_vn_profile_event VALUES (?,?,?,?,?)",
                            ('prior', self.now, 'uncertain', self.now+3600, '{}'))
        remote, _ = self.run_flight(flight, None)
        remote.assert_not_called()
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        self.assertFalse(recovery.pending(self.db, self.now+1))

    def test_invalid_receipt_keeps_original_request_until_cutoff(self):
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        self.run_flight(flight, dict(ref='wrong', profile='WIS.VN', status='ready', verified=True, restarted=True))
        retained = self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(retained['id'], flight['id'])
        self.assertTrue(json.loads(retained['receipt'])['submission_started'])
        _, release = self.run_flight(retained, None, now=self.now+recovery.REQUEST_TTL+90)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        release.assert_called_once()
        self.assertEqual(recovery.candidates(self.db, self.now+recovery.REQUEST_TTL+100), [])

    def test_request_expires_on_the_same_beijing_report_day(self):
        self.report = datetime(2026, 12, 11, 23, 20)
        self.now = datetime(2026, 12, 11, 23, 55, tzinfo=BEIJING).timestamp()
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        packet = json.loads(flight['receipt'])['req']['profile_recovery']
        self.assertEqual(datetime.fromisoformat(packet['expires_at']).astimezone(BEIJING).date().isoformat(), self.day)

    def test_shortest_member_deadline_is_sent_and_ttl_does_not_start_a_clock(self):
        self.add(1, 0)
        self.add(2, 1)
        with self.db:
            self.db.execute("INSERT INTO task_clock VALUES(2,?,?,'running',NULL)",(self.now-5250,self.now+150))
        flight = self.schedule()
        receipt = json.loads(flight['receipt'])
        self.assertEqual(receipt['deadline'],self.now+150)
        self.assertEqual(self.db.execute('SELECT count(*) FROM task_clock').fetchone()[0],1)
        with self.db:
            self.db.execute("UPDATE task_clock SET deadline=? WHERE gap_id=2",(self.now+40,))
        remote, _ = self.run_flight(flight,None)
        sent = remote.call_args.args[0]
        packet = sent['profile_recovery']
        self.assertEqual(datetime.fromisoformat(packet['expires_at']).timestamp(),self.now+40)
        self.assertEqual(sent['task_deadline'],self.now+40)
        self.assertEqual(self.db.execute("SELECT min(started) FROM task_clock").fetchone()[0],self.now-5250)

    def test_expired_or_paused_member_prevents_stale_reservation(self):
        self.add(1,0)
        self.add(2,1)
        gaps = recovery.candidates(self.db,self.now)
        with self.db:
            self.db.execute("INSERT INTO task_clock VALUES(2,?,?,'running',NULL)",(self.now-5400,self.now))
        with patch.object(recovery, 'time', Mock(time=Mock(return_value=self.now))):
            recovery.enqueue(self.db,self.conn,gaps,latest=self.latest,original_busy=lambda *_:False)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        with self.db:
            self.db.execute("DELETE FROM task_clock")
        flight = self.schedule()
        with self.db:
            self.db.execute("INSERT INTO automatic_source_pause VALUES('rpa_D','test pause')")
        remote, _ = self.run_flight(flight,None)
        remote.assert_not_called()
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_deadline_crossed_while_acquiring_hold_cancels_before_send(self):
        self.add(1,0)
        self.add(2,1)
        flight = self.schedule()
        def acquire(*args):
            with self.db:
                self.db.execute("INSERT INTO task_clock VALUES(2,?,?,'running',NULL)",(self.now-5400,self.now))
            return True
        remote, release = Mock(), Mock()
        with patch.object(recovery,'time',Mock(time=Mock(return_value=self.now))):
            recovery.run(self.db,self.conn,flight,json.loads(flight['receipt']),latest=self.latest,
                         original_busy=lambda *_:False,hold=acquire,release=release,remote_poll=remote)
        remote.assert_not_called()
        release.assert_called_once()
        self.assertEqual(release.call_args.args[2],'AUTO_EXPIRED')
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_no_new_submission_in_read_only_grace_period(self):
        self.add(1,0)
        self.add(2,1)
        flight = self.schedule()
        self.assertEqual(json.loads(flight['receipt'])['deadline'],self.now+recovery.REQUEST_TTL)
        self.assertFalse(self.db.execute('SELECT 1 FROM task_clock').fetchone())
        self.run_flight(flight,None)
        retained = self.db.execute("SELECT * FROM dispatch").fetchone()
        remote, release = self.run_flight(retained,None,self.now+recovery.REQUEST_TTL)
        remote.assert_not_called()
        release.assert_not_called()
        self.assertEqual(self.db.execute('SELECT id FROM dispatch').fetchone()[0],flight['id'])

    def test_live_ledger_is_rechecked_before_contacting_source(self):
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        self.rows[2]['state'] = 'READY'
        remote, _ = self.run_flight(flight, None)
        remote.assert_not_called()
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_profile_recovery_continues_with_one_production_scope_and_warehouse_check(self):
        self.add(1, 0)
        self.add(2, 1)
        flight = self.schedule()
        self.run_flight(flight, dict(ref=flight['id'], profile='WIS.VN', status='ready', verified=True, restarted=True))
        with (patch.object(dispatch, 'latest', self.latest), patch.object(dispatch.time, 'time', return_value=self.now)):
            dispatch.enqueue_due(self.db, self.conn, indexed=True)
        ordinary = self.db.execute('SELECT * FROM dispatch').fetchone()
        req = json.loads(ordinary['receipt'])['req']
        self.assertEqual(req['phase'], 'execute')
        self.assertIn('h_owner',req)
        self.assertIn('不重复恢复',instruction(req))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM dispatch').fetchone()[0],1)
        self.assertEqual(req['verified_wis_vn_profile'], flight['id'])
        scope = req['scope']
        row = self.rows[scope['ledger_id']]
        columns = [{'COLUMN_NAME': 'shop_id'}, {'COLUMN_NAME': 'order_local_date'}]
        plan = dict(database='d_root_project_voyager_db', table=row['table_name'], account_column='shop_id',
                    account_value=recovery.SHOP_ID, date_column='order_local_date', entry='creator single day', locking='original locks')
        with patch.object(dispatch, 'query', return_value=columns):
            self.assertFalse(dispatch.plan_ok(self.conn, row, dict(plan, account_value=recovery.SHOP_ID+1)))
            self.assertTrue(dispatch.plan_ok(self.conn, row, plan))
        # Persisted pre-upgrade requests still use controller verification.
        req = dispatch.request(row, 'execute', ordinary['id'], {'plan': plan})
        req['baseline_reported'] = str(row['reported_at'])
        ready = dict(row, state='READY', rows_count=4, reported_at=datetime.fromtimestamp(self.now+1, BEIJING).replace(tzinfo=None))
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=?', (row['id'],)).fetchone()
        result = dict(status='completed', started=True, terminal=True, run_id='creator-vn-proof', full_scope_verified=True)
        with (patch.object(dispatch, 'latest', return_value=ready), patch.object(dispatch, 'release'),
              patch.object(dispatch, 'query', return_value=columns), patch('solution_memory.case_payload', return_value=None),
              patch.object(dispatch, 'one', return_value={'n':4}) as count):
            dispatch.complete(self.db, self.conn, ordinary, gap, req, result)
        self.assertEqual(count.call_args.args[2][0], recovery.SHOP_ID)
        self.assertEqual(self.db.execute('SELECT state FROM gap WHERE ledger=?', (row['id'],)).fetchone()[0], 'closed')
