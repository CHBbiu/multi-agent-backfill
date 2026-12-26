"""Real session and reservation validators, isolated relay and queue."""
import unittest
import json
from unittest.mock import patch, Mock
from contextlib import nullcontext
from types import SimpleNamespace
import test_exit_review as r,hold_reconcile as h

class ReservationLifecycle(unittest.TestCase):
    def test_read_original_before_release(self):
        for bad in ['pending','turn','rollback','expired','duplicate','safe']:
            t=r.OriginalExit('test_exact_original_read_only_preserves_proof_time_and_reservation');t.setUp()
            try:
                db=t.db
                h.init(db)
                row=dict(id=51,table_name='orders',account_id=42,account_name='shop',period_type='day',period='2026-12-24',job_code='orders-daily')
                with db:
                    db.execute('UPDATE gap SET payload=? WHERE id=1',(json.dumps(row),))
                if bad=='pending':t.answer['pending_write']=True
                if bad=='turn':t.info['turns']=2
                if bad=='rollback':t.answer['exit_proof'].pop('no_rollback')
                if bad=='expired':t.answer['exit_proof']['checked_at']=t.created-10
                if bad=='duplicate':t.answer['exit_proof']['ref']='other'
                job=dict(id=t.ref,source_type='rpa_D',table_name='orders',account_id=42,account_name='shop',
                                                                                                period='2026-12-24',job_code='orders-daily',state='AUTO_HELD',active=1,
                                                                                                native_spec='{"period_type":"day"}')
                d=SimpleNamespace(queue_admission=lambda conn:nullcontext(),JOB_TABLE='jobs',
                                                    ledger_account_id=lambda row:row['account_id'],reservation_dates=lambda r:(r['period'],None),
                                                    one=lambda *a:job,release=Mock(side_effect=lambda conn,ref,state,msg:job.update(state=state,active=None,message=msg)))
                f=db.execute('SELECT * FROM dispatch').fetchone()
                with patch('hold_reconcile.time.time',return_value=t.now):
                    settled=h.reconcile_one(db,Mock(),f,d,read_remote=True)
                self.assertEqual(t.sent,['request_status','read_session'])
                self.assertEqual(settled,bad=='safe',bad)
                self.assertEqual(d.release.call_count,int(settled))
                self.assertIsNone(db.execute('select 1 from history').fetchone())
            finally:t.doCleanups()
