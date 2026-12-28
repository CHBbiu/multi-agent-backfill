import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import unknown_dispatch as dispatcher
import unknown_watch as watch


class SqliteBusyTimeout(unittest.TestCase):
    def test_monitor_state_waits_for_shared_writer(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'state.sqlite3'
            db = watch.open_state(path)
            try:
                self.assertEqual(db.execute('PRAGMA busy_timeout').fetchone()[0], 60000)
            finally:
                db.close()

    def test_dispatch_worker_waits_for_shared_writer(self):
        with tempfile.TemporaryDirectory() as folder:
            runtime = Path(folder)
            (runtime / 'state.sqlite3').touch()
            with patch.object(dispatcher, 'RUNTIME', runtime):
                db = dispatcher.worker_db()
                try:
                    self.assertEqual(db.execute('PRAGMA busy_timeout').fetchone()[0], 60000)
                finally:
                    db.close()


if __name__ == '__main__':
    unittest.main()
