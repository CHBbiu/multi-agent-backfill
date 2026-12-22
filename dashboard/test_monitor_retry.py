import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import unknown_watch as watch


class MonitorRetry(unittest.TestCase):
    def test_locked_poll_and_locked_error_handler_resume_same_cursor(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / 'state.sqlite3'
            with closing(watch.open_state(path)) as writer:
                writer.execute("INSERT INTO indexed_cursor VALUES(1,'day','before',123)")
                writer.commit()

                def fast_open(path):
                    db = sqlite3.connect(path, timeout=0)
                    writer.execute('BEGIN IMMEDIATE')
                    return db

                def poll(db, conn):
                    db.execute("UPDATE indexed_cursor SET scanned='after'")
                    db.commit()

                def sleep(seconds):
                    if seconds == 10:
                        self.assertEqual(writer.execute('SELECT scanned FROM indexed_cursor').fetchone()[0], 'before')
                        writer.rollback()
                    else:
                        raise KeyboardInterrupt()

                with (patch.object(watch, 'RUNTIME', root), patch.object(watch.logging, 'basicConfig'),
                      patch.object(watch, 'open_state', side_effect=fast_open),
                      patch.object(watch, 'connect'), patch.object(watch, 'poll_indexed', side_effect=poll) as calls,
                      patch.object(watch.time, 'sleep', side_effect=sleep), self.assertLogs(watch.LOG, 'ERROR') as log,
                      self.assertRaises(KeyboardInterrupt)):
                    watch.run(True)
                self.assertIn('locked', ' '.join(log.output))
                self.assertEqual(calls.call_count, 2)
                self.assertEqual(writer.execute('SELECT scanned FROM indexed_cursor').fetchone()[0], 'after')
