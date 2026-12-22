import json
import unittest
from contextlib import nullcontext
from unittest.mock import patch
import unknown_dispatch as d
import withdrawn_intake as w
import test_i_dispatch_slots as fixtures

class Withdrawn(unittest.TestCase):
    setUp=fixtures.DualSlotTests.setUp

    def test_waiting_withdrawal_does_not_consume_slots_or_claim_success(self):
        fixtures.DualSlotTests.add(self,1,'tmall-sold-order')
        g=self.db.execute('SELECT * FROM gap').fetchone()
        with patch.object(d,'latest',return_value=self.rows[1]):
            self.assertFalse(w.retire_waiting(self.db,None,g,d))
        with patch.object(d,'latest',return_value=None):
            with patch.object(d,'overlaps_original_delivery',return_value=True):
                self.assertFalse(w.retire_waiting(self.db,None,g,d))
            self.assertTrue(w.retire_waiting(self.db,None,g,d))
            self.assertFalse(w.retire_waiting(self.db,None,g,d))
        self.assertEqual(tuple(self.db.execute('select state,detail,attempts,notified from gap').fetchone()),
                         ('recovered',w.WAIT_NOTE,0,None))
        self.assertIsNone(self.db.execute('SELECT * FROM notification').fetchone())

    def test_returned_row_or_previous_dispatch_stays_protected(self):
        f,p=self.seed()
        with self.db:
            self.db.execute("UPDATE gap SET state='waiting'")
        g=self.db.execute('SELECT * FROM gap').fetchone()
        self.assertFalse(w.retire_waiting(self.db,None,g,d))
        self.assertEqual(self.db.execute('select state from gap').fetchone()[0],'waiting')

    def seed(self):
        fixtures.DualSlotTests.add(self,1,'tmall-sold-order')
        fixtures.DualSlotTests.enqueue(self)
        f=dict(self.db.execute("SELECT * FROM dispatch").fetchone())
        p=json.loads(f['receipt'])
        p.update(guard=True,submission_started=True,launch_pending=False,receiver='rpa-I-project',
                 result=dict(status='uncertain',reason='原请求可能已提交，按原请求核查'),audit_needed=True,
                 last_i_audit=dict(read_finished=True,observed_end=self.now,ref='reader',receiver='rpa-I-project',
                                   session='s',request_id='read'))
        f['receipt']=json.dumps(p)
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=?",(f['receipt'],))
        self.enterContext(patch.object(d,'queue_admission',return_value=nullcontext()))
        self.enterContext(patch.object(w.storage,'transaction',return_value=nullcontext()))
        self.release=self.enterContext(patch.object(d,'release'))
        self.job=dict(self.rows[1],id=f['id'],active=1,state='AUTO_HELD',worker_id=None,
                      started_at=None,native_spec='{"period_type":"day"}')
        self.enterContext(patch.object(d,'one',return_value=self.job))
        self.latest=self.enterContext(patch.object(d,'latest',return_value=None))
        return f,p

    def test_no_sent_request_no_collection_no_success_notification(self):
        f,p=self.seed()
        self.assertTrue(w.retire(self.db,None,f,p,d))
        self.assertFalse(w.retire(self.db,None,f,p,d))
        self.release.assert_called_once_with(None,f['id'],'AUTO_EXPIRED',w.NOTE)
        self.assertEqual(tuple(self.db.execute('SELECT state,attempts FROM gap').fetchone()),('recovered',0))
        self.assertIsNone(self.db.execute('SELECT * FROM notification').fetchone())
        self.assertEqual(self.db.execute('SELECT count(*) FROM expired_receipt_archive').fetchone()[0],1)

    def test_do_not_touch_ambiguous_or_delivered_requests(self):
        f,p=self.seed()
        for key in ('session','request_id','execution_watch','j_uu','audit','submitted_at','launch_pending'):
            self.assertFalse(w.retire(self.db,None,f,dict(p,**{key:True}),d))
        self.assertFalse(w.retire(self.db,None,f,dict(p,launch_pending=None),d))
        self.latest.return_value=self.rows[1]
        self.assertFalse(w.retire(self.db,None,f,p,d))
        self.latest.return_value=None
        self.job['worker_id']='worker'
        self.assertFalse(w.retire(self.db,None,f,p,d))
        self.release.assert_not_called()
