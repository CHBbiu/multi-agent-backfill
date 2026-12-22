import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from unknown_watch import BEIJING, observe, open_state, poll_indexed


class IndexedContinuity(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'state.sqlite3'
        self.start = datetime(2026, 12, 8, 14, 0)
        self.row = dict(id=52, source_type='api', table_name='table_a', period='2026-12-07',
                        period_type='day', account_id=3, account_name='A', job_code='job',
                        state='UNKNOWN', reason='missing')

    def report(self, minute, second=0, state='UNKNOWN'):
        return dict(self.row, state=state,
                    reported_at=self.start + timedelta(minutes=minute, seconds=second))

    def poll(self, db, minute, *ledger_images, second=10):
        now = self.start + timedelta(minutes=minute, seconds=second)

        def fetch(_conn, _sql, bounds):
            upper, point, _, ledger = bounds
            return [row for row in ledger_images
                    if row['reported_at'] <= upper and (row['reported_at'], row['id']) > (point, ledger)]

        with (patch('unknown_watch.one', return_value={'ts': now}),
              patch('unknown_watch.query', side_effect=fetch),
              patch('unknown_watch.time.time', return_value=now.replace(tzinfo=BEIJING).timestamp())):
            poll_indexed(db, None)

    def waiting_time(self, db):
        rows = db.execute("""SELECT observed, due FROM gap JOIN indexed_gap ON gap_id=id
            WHERE state='waiting'""")
        return [tuple(datetime.fromtimestamp(value, BEIJING).replace(tzinfo=None)
                      for value in row) for row in rows]

    def test_first_scan_includes_today_and_yesterday_only(self):
        today = self.report(-120)
        yesterday = dict(self.report(-15 * 60), id=53)
        midnight = dict(self.report(-14 * 60), id=54)
        with closing(open_state(self.path)) as db:
            self.poll(db, 0, yesterday, midnight, today,dict(self.report(-39*60),id=55))
            ledgers = db.execute('SELECT ledger FROM gap ORDER BY ledger').fetchall()
            self.assertEqual([row['ledger'] for row in ledgers], [52,53,54])

    def test_repeated_unknown_does_not_postpone_first_report(self):
        with closing(open_state(self.path)) as db:
            self.poll(db, 0)
            first_report = self.report(1)
            self.poll(db, 1, first_report)
            for minute in (5, 9, 13):
                self.poll(db, minute, first_report)

            # The ledger had a READY report after minute 13, overwritten before this poll.
            self.poll(db, 15, self.report(15))
            self.assertEqual(self.waiting_time(db), [
                (datetime(2026, 12, 8, 14, 1, 0), datetime(2026, 12, 8, 14, 16, 0))
            ])

    def test_overlap_after_restart_neither_moves_wait_nor_applies_an_older_recovery(self):
        latest = self.report(1, 15)
        with closing(open_state(self.path)) as db:
            self.poll(db, 0)
            self.poll(db, 1, self.report(1))
            self.poll(db, 1, latest, second=25)

        with closing(open_state(self.path)) as db:
            self.poll(db, 1, self.report(1, state='READY'), second=35)
            self.poll(db, 1, latest, second=45)
            self.assertEqual(self.waiting_time(db), [
                (datetime(2026, 12, 8, 14, 1, 0), datetime(2026, 12, 8, 14, 16, 0))
            ])

    def test_older_unknown_cannot_reopen_a_recovered_gap(self):
        with closing(open_state(self.path)) as db:
            self.poll(db, 0)
            report = self.report(1)
            self.poll(db, 1, report)
            self.poll(db, 1, self.report(1, 15, 'READY'), second=25)

        with closing(open_state(self.path)) as db:
            self.poll(db, 1, report, second=35)
            self.assertEqual(self.waiting_time(db), [])
            self.poll(db, 1, self.report(1, 32), second=45)
            self.assertEqual(self.waiting_time(db), [
                (datetime(2026, 12, 8, 14, 1, 32), datetime(2026, 12, 8, 14, 16, 32))
            ])

    def test_new_report_preserves_attempts_and_an_existing_longer_wait(self):
        with closing(open_state(self.path)) as db:
            self.poll(db, 0)
            self.poll(db, 1, self.report(1))
            cooldown = datetime(2026, 12, 8, 14, 19, tzinfo=BEIJING)
            with db:
                db.execute('UPDATE gap SET attempts=2,due=?', (cooldown.timestamp(),))
            self.poll(db, 2, self.report(2))
            self.assertEqual(db.execute('SELECT attempts FROM gap').fetchone()[0], 2)
            self.assertEqual(self.waiting_time(db), [
                (datetime(2026, 12, 8, 14, 1, 0), cooldown.replace(tzinfo=None))
            ])
            self.poll(db, 5, self.report(5))
            self.assertEqual(self.waiting_time(db), [
                (datetime(2026, 12, 8, 14, 1, 0), cooldown.replace(tzinfo=None))
            ])

    def test_existing_sqlite_wait_is_preserved_for_legacy_reports(self):
        first_seen = datetime(2026, 12, 8, 14, 1, 0, tzinfo=BEIJING).timestamp()
        replacement = self.report(4)
        with closing(open_state(self.path)) as db:
            self.poll(db, 0)
            started = self.start + timedelta(seconds=10)
            with db:
                observe(db, self.report(1), first_seen, indexed_since=started)
                observe(db, replacement, first_seen + 180, indexed_since=started)
                db.execute('INSERT INTO indexed_gap SELECT id FROM gap')

        with closing(open_state(self.path)) as db:
            self.poll(db, 4, replacement)
            self.assertEqual(self.waiting_time(db), [
                (datetime(2026, 12, 8, 14, 1, 0), datetime(2026, 12, 8, 14, 16, 0))
            ])

    def test_late_discovery_is_due_and_half_hour_sweep_finds_old_missed_row(self):
        from unknown_watch import indexed_alive
        with closing(open_state(self.path)) as db:
            self.poll(db, 22)
            self.poll(db, 27, self.report(1))
            self.assertEqual(self.waiting_time(db), [])
            self.poll(db, 32, self.report(1))
            self.assertEqual(self.waiting_time(db), [(self.start+timedelta(minutes=1),self.start+timedelta(minutes=16))])
            self.assertTrue(indexed_alive(401, 100))
            self.assertFalse(indexed_alive(445, 100))
            self.assertFalse(indexed_alive(100, 0))
