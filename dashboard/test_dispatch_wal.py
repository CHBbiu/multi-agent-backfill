"""Two local SQLite connections, one simulated ledger read, no remote work."""
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import unknown_dispatch as dispatcher
import unknown_watch as watch


class DispatchWal(unittest.TestCase):
    def test_recent_i_audit_does_not_pin_a_read_snapshot_across_ledger_lookup(self):
        now = datetime(2026, 12, 21, 11, 59, tzinfo=watch.BEIJING)
        report = (now-timedelta(minutes=20)).replace(tzinfo=None)
        row = dict(id=9, source_type='rpa_C', table_name='pdd_shop_video_daily_data',
                   job_code='pdd_daily.abc', account_id=7, account_name='店 [shop]',
                   period='2026-12-20', period_type='day', state='UNKNOWN',
                   reason='collector_failed', reported_at=report, rows_count=None)
        path = Path(self.enterContext(TemporaryDirectory()))/'state.sqlite3'
        with closing(watch.open_state(path)) as db, closing(sqlite3.connect(path,timeout=1)) as worker:
            self.assertEqual(db.execute('PRAGMA journal_mode').fetchone()[0], 'wal')
            start = '2026-12-21 00:00:00'
            with db:
                db.execute("INSERT INTO indexed_cursor VALUES(1,?,'',?)", (start,now.timestamp()))
                db.execute("""INSERT INTO gap(id,ledger,identity,source,tbl,period,payload,observed,due,state)
                              VALUES(1,1,'old','rpa_I','old','2026-12-20','{}',0,0,'closed')""")
                db.executemany("INSERT INTO history VALUES(?,1,'delivery_audit','{}',?)",
                               [(str(i),now.timestamp()-i) for i in (1,2,3)])
                watch.observe_indexed(db,row,now.timestamp()-1200,indexed_since=start)

            def lookup(conn,gap):
                # A different worker commits while the dispatcher waits for MySQL.
                with worker:
                    worker.execute('UPDATE indexed_cursor SET live_at=live_at+1')
                return row

            with (patch.object(dispatcher,'latest',side_effect=lookup),
                  patch.object(dispatcher.time,'time',return_value=now.timestamp())):
                try:
                    dispatcher.enqueue_due(db,None,indexed=True)
                    dispatcher.enqueue_due(db,None,indexed=True)
                except sqlite3.OperationalError as exc:
                    self.fail(f'{exc.sqlite_errorname}: {exc}')
            self.assertEqual(db.execute('SELECT live_at FROM indexed_cursor').fetchone()[0],now.timestamp()+1)
            self.assertEqual([tuple(r) for r in db.execute('SELECT machine,scope FROM dispatch')],
                             [('rpa_C',row['table_name'])])
