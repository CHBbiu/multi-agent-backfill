import json
import unittest
from contextlib import closing

import unknown_dispatch as dispatch
from unknown_watch import open_state


class AdmissionEventTests(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        with self.db:
            self.db.execute("""INSERT INTO gap
                (ledger,identity,source,tbl,period,payload,observed,due,state)
                VALUES(?,?,?,?,?,?,0,0,'waiting')""",
                (101, 'identity', 'rpa_C', 'table_a', '2026-12-26',
                 json.dumps({'id': 101, 'source_type': 'rpa_C'})))

    def test_event_table_is_created_and_writes_are_idempotent(self):
        gap_id = self.db.execute('SELECT id FROM gap WHERE ledger=101').fetchone()[0]
        with self.db:
            dispatch.record_admission_event(self.db, gap_id, 'admission_attempt',
                                            evidence={'source': 'rpa_C'})
            dispatch.record_admission_event(self.db, gap_id, 'admission_attempt',
                                            evidence={'source': 'rpa_C'})
        rows = self.db.execute('SELECT stage,evidence FROM admission_event WHERE gap_id=?',
                               (gap_id,)).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['stage'], 'admission_attempt')

    def test_change_persists_block_and_terminal_events(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.change(self.db, gap, 'blocked', '同一浏览器档案被占用', 60)
        blocked = self.db.execute("SELECT * FROM admission_event WHERE gap_id=? AND stage='blocked'",
                                 (gap['id'],)).fetchone()
        self.assertEqual(blocked['outcome'], 'blocked')
        self.assertEqual(blocked['next_probe'] is not None, True)
        current = self.db.execute('SELECT blocker_code,next_probe FROM gap WHERE id=?',
                                  (gap['id'],)).fetchone()
        self.assertEqual(current['blocker_code'], 'blocked')
        self.assertIsNotNone(current['next_probe'])
        with self.db:
            dispatch.change(self.db, gap, 'closed', '已完成核验')
        terminal = self.db.execute("SELECT * FROM admission_event WHERE gap_id=? AND stage='terminal'",
                                  (gap['id'],)).fetchone()
        self.assertEqual(terminal['outcome'], 'closed')

    def test_receipt_fields_create_start_and_no_start_events(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.record_receipt_events(self.db, gap, 'ref-101', {
                'submission_started': True,
                'request_id': 'request-101',
                'result': {'started': True, 'run_id': 'run-101', 'source_type': 'rpa_C'},
            })
        stages = {row['stage'] for row in self.db.execute(
            'SELECT stage FROM admission_event WHERE gap_id=?', (gap['id'],))}
        self.assertTrue({'delivery_sent', 'accepted', 'started'} <= stages)
        with self.db:
            dispatch.record_receipt_events(self.db, gap, 'ref-102', {
                'result': {'started': False, 'reason_code': 'scheduled_task_running'},
            })
        no_start = self.db.execute("SELECT * FROM admission_event WHERE gap_id=? AND stage='no_start'",
                                  (gap['id'],)).fetchone()
        self.assertEqual(no_start['reason_code'], 'scheduled_task_running')

    def test_i_nested_terminal_run_creates_started_event_with_real_run_id(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.record_receipt_events(self.db, gap, 'ref-i', {
                'req': {'source': 'rpa_I'},
                'request_id': 'request-i',
                'session': 'session-i',
                'result': {
                    'started': True, 'terminal': True, 'round_finished': True,
                    'status': 'failed', 'availability': 'UNKNOWN',
                    'backfill_runs': [{
                        'run_id': 'real-i-run', 'started': True,
                        'terminal': True, 'status': 'failed',
                    }],
                },
            })
        event = self.db.execute(
            "SELECT * FROM admission_event WHERE gap_id=? AND stage='started'",
            (gap['id'],)).fetchone()
        self.assertIsNotNone(event)
        self.assertEqual(json.loads(event['evidence'])['run_id'], 'real-i-run')

    def test_scheduler_fault_is_recorded_without_business_failure(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.record_scheduler_faults(self.db, 'mysql_unavailable', 'OperationalError', now=1)
        fault = self.db.execute("SELECT * FROM admission_event WHERE gap_id=? AND stage='scheduler_fault'",
                                (gap['id'],)).fetchone()
        self.assertEqual(fault['outcome'], 'deferred')
        self.assertEqual(fault['reason_code'], 'mysql_unavailable')
        self.assertEqual(self.db.execute("SELECT state FROM gap WHERE id=?", (gap['id'],)).fetchone()[0], 'waiting')

    def test_queued_behind_running_is_durable_and_retried(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.record_admission_event(
                self.db, gap['id'], 'queued', outcome='waiting',
                reason_code='queued_behind_running',
                evidence={'source': 'rpa_C', 'table': 'table_a'}, next_probe=60)
        event = self.db.execute(
            "SELECT * FROM admission_event WHERE gap_id=? AND stage='queued'", (gap['id'],)
        ).fetchone()
        self.assertEqual(event['reason_code'], 'queued_behind_running')
        current = self.db.execute(
            'SELECT state,blocker_code,next_probe FROM gap WHERE id=?', (gap['id'],)
        ).fetchone()
        self.assertEqual(current['state'], 'waiting')
        self.assertEqual(current['blocker_code'], 'queued_behind_running')
        self.assertEqual(current['next_probe'], 60)

    def test_duplicate_blocker_cannot_erase_queue_deadline(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.record_admission_event(
                self.db, gap['id'], 'queued', outcome='waiting',
                reason_code='queued_behind_unresolved_hold', next_probe=60)
            # A late duplicate callback has no retry time.  The durable queue
            # deadline must remain available for the next admission probe.
            dispatch.record_admission_event(
                self.db, gap['id'], 'blocked', outcome='waiting',
                reason_code='waiting', next_probe=None)
        current = self.db.execute(
            'SELECT blocker_code,next_probe FROM gap WHERE id=?', (gap['id'],)
        ).fetchone()
        self.assertEqual(current['blocker_code'], 'waiting')
        self.assertEqual(current['next_probe'], 60)

    def test_queue_event_repairs_cleared_projection(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            dispatch.record_admission_event(
                self.db, gap['id'], 'queued', outcome='waiting',
                reason_code='queued_behind_unresolved_hold', next_probe=60)
            self.db.execute('UPDATE gap SET next_probe=NULL WHERE id=?', (gap['id'],))
            dispatch.record_admission_event(self.db, gap['id'], 'admission_attempt')
        current = self.db.execute(
            'SELECT blocker_code,next_probe FROM gap WHERE id=?', (gap['id'],)
        ).fetchone()
        self.assertEqual(current['blocker_code'], 'queued_behind_unresolved_hold')
        self.assertEqual(current['next_probe'], 60)

    def test_late_blocker_does_not_reopen_terminal_gap(self):
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=101').fetchone()
        with self.db:
            self.db.execute("UPDATE gap SET state='timed_out',blocker_code='',next_probe=NULL WHERE id=?",
                            (gap['id'],))
            dispatch.record_admission_event(
                self.db, gap['id'], 'blocked', outcome='pending_probe',
                reason_code='resource_fingerprint_incomplete', next_probe=120)
        current = self.db.execute(
            'SELECT state,blocker_code,next_probe FROM gap WHERE id=?', (gap['id'],)
        ).fetchone()
        self.assertEqual(current['state'], 'timed_out')
        self.assertEqual(current['blocker_code'], '')
        self.assertIsNone(current['next_probe'])


if __name__ == '__main__':
    unittest.main()
