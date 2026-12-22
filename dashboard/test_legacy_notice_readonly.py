import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from task_result_notice import cycle, open_outbox
from unknown_watch import open_state


class LegacyNoticeReadOnly(unittest.TestCase):
    def test_default_observer_does_not_send_queued_intermediate_message(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'state.sqlite3'
            source = open_state(path)
            source.close()
            db = open_outbox(':memory:')
            self.addCleanup(db.close)
            db.execute('INSERT INTO event(key,id,gap_id,kind,body,evidence,created) VALUES(?,?,?,?,?,?,?)',
                       ('old','old',1,'checked','核查已完成，尚未执行回补','{}',100))
            db.commit()
            sender = Mock(return_value={'message_id':'om_unwanted'})
            sent = cycle(db,path,{},now=200,sender=sender)
            self.assertEqual(sent,0)
            sender.assert_not_called()
            row = db.execute("SELECT receipt,attempts FROM event WHERE key='old'").fetchone()
            self.assertEqual(tuple(row),(None,0))
            self.assertIsNotNone(db.execute("SELECT value FROM meta WHERE key='history_cursor'").fetchone())
