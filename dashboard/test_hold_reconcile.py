import json
import sqlite3
import unittest
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import hold_reconcile as h


class Holds(unittest.TestCase):
    def setUp(self):
        self.db=db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.row_factory=sqlite3.Row
        db.executescript("""
          CREATE TABLE dispatch(id TEXT PRIMARY KEY,machine,scope,gap_id,phase,created,receipt);
          CREATE TABLE gap(id INTEGER PRIMARY KEY,tbl,source,period,ledger,state,detail,payload);
          CREATE TABLE history(id);
          CREATE TABLE task_clock(gap_id,deadline);
          CREATE TABLE timeout_queue(gap_id,status,detail,updated,next_check);
          INSERT INTO timeout_queue VALUES(1,'tracking','',1,1);
          INSERT INTO task_clock VALUES(1,5500);
        """)
        h.init(db)
        self.proof=dict.fromkeys(h.QUIET,True)|dict(source='rpa_C',ref='x',session='sess',checked_at=5700)
        scope=dict(job_code='j',table='table1',ledger_id=2,account_id=99,business_day='2026-12-24')
        payload=dict(id=2,table_name='table1',account_id=99,account_name='shop',
                     period_type='day',period=scope['business_day'],job_code='j')
        self.j=dict(req=dict(ref='x',phase='execute',source='rpa_C',task_deadline=5500,scope=scope),
                    guard=True,session='sess',observed_end=5800,source='rpa_C',request_id='rid',
                    receiver='rpa_C',submission_started=True,result=dict(ref='x',exit_proof=self.proof))
        self.job=dict(id='x',source_type='rpa_C',table_name='table1',account_id=99,account_name='shop',
                      period=scope['business_day'],job_code='j',state='AUTO_HELD',active=1,
                      native_spec='{"period_type":"day"}')
        db.execute("INSERT INTO gap VALUES(1,'table1','rpa_C','2026-12-24',2,'uncertain','',?)",
                   (json.dumps(payload),))
        db.execute("INSERT INTO dispatch VALUES('x','tracking:x','table1',1,'execute',100,?)",
                   (json.dumps(self.j),))
        db.commit()
        self.f=db.execute("SELECT * FROM dispatch").fetchone()
        self.conn=Mock()
        self.d=SimpleNamespace(queue_admission=lambda conn:nullcontext(),
           JOB_TABLE='jobs',ledger_account_id=lambda row:row['account_id'],
           reservation_dates=lambda r:(r['period'],None),one=lambda *a:self.job,
           release=Mock(side_effect=lambda conn,ref,state,msg:self.job.update(state=state,active=None,message=msg)))

    def settle(self):
        return h.settle(self.db,self.conn,self.f,self.d,
                        dict(self.proof,request_id='rid',scope=self.j['req']['scope']),now=6000)

    def test_local_hint_and_old_legacy_flags_are_not_clearance(self):
        self.assertFalse(h.settle(self.db,self.conn,self.f,self.d,now=6000))
        self.assertFalse(h.settle(self.db,self.conn,self.f,self.d,self.proof,now=6000))
        self.d.release.assert_not_called()

    def test_previous_audit_conflict(self):
        for k in ('pending_transaction','pending_export','process_running','business_lock_held','delayed_retry'):
            packet=self.j|dict(last_h_audit=dict(last_answer={k:True}))
            self.assertFalse(h.valid(self.f,packet,self.proof,6000))

    def test_exit_only(self):
        self.assertTrue(self.settle())
        self.assertFalse(self.settle())
        self.d.release.assert_called_once()
        self.assertEqual('timed_out',self.db.execute('SELECT state FROM gap').fetchone()[0])
        self.assertEqual('released',self.db.execute('SELECT stage FROM hold_reconcile').fetchone()[0])
        self.assertEqual('expired',self.db.execute('SELECT status FROM timeout_queue').fetchone()[0])
        self.assertEqual(5500,self.db.execute("SELECT deadline FROM task_clock").fetchone()[0])
        self.assertFalse(self.db.execute('SELECT 1 FROM history').fetchone())

    def test_recovered_unchanged(self):
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered'")
        self.assertTrue(self.settle())
        self.assertEqual('recovered',self.db.execute('SELECT state FROM gap').fetchone()[0])

    def test_unconfirmed_or_stale(self):
        for key in h.QUIET:
            self.assertFalse(h.valid(self.f,self.j,dict(self.proof,**{key:False}),6000))
        for bad in (dict(session='s2'),dict(request_id='new'),dict(ref='y'),dict(checked_at=50),
                    dict(source='rpa_D'),dict(checked_at=6200),dict(pending_write=True)):
            self.assertFalse(h.valid(self.f,self.j,self.proof|bad,6000))
        for bad in (dict(result=dict(process_active=True)),dict(audit=dict(session='x')),
                    dict(source_active=True),dict(restatement_pending=True),dict(pending_export=True)):
            self.assertFalse(h.valid(self.f,self.j|bad,self.proof,6000))
        self.assertFalse(h.valid(self.f,self.j,None,6000))

    def test_late_poll_discarded(self):
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt='{}'")
        self.assertFalse(self.settle())
        self.d.release.assert_not_called()

    def test_same_ref_wrong_ownership(self):
        for bad in (dict(worker_id=4),dict(active=None),dict(source_type='rpa_G'),
                    dict(id='other'),dict(account_id=77),dict(period='2026-12-22')):
            old=self.job
            self.job=old|bad
            self.assertFalse(self.settle())
            self.job=old
        self.d.release.assert_not_called()

    def test_readback_and_crash_replay(self):
        self.d.release.side_effect=None
        with self.assertRaises(RuntimeError):
            self.settle()
        self.assertEqual('releasing',self.db.execute('SELECT stage FROM hold_reconcile').fetchone()[0])
        self.job.update(state='AUTO_EXPIRED',active=None,message=h.NOTE)
        self.assertTrue(h.settle(self.db,self.conn,self.f,self.d,now=6000))
        self.d.release.assert_called_once()
        self.assertEqual(1,self.db.execute("SELECT COUNT(*) FROM expired_receipt_archive").fetchone()[0])

    def test_other_member_not_expired(self):
        with self.db:
            packet=self.j|dict(members=[2])
            self.db.execute("UPDATE dispatch SET receipt=?",(json.dumps(packet),))
            self.db.execute("INSERT INTO gap SELECT 2,tbl,source,period,ledger,state,detail,payload FROM gap")
            self.db.execute("INSERT INTO task_clock VALUES(2,6100)")
        self.f=self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertFalse(self.settle())
        self.d.release.assert_not_called()

    def test_never_override_terminal_history(self):
        with self.db:
            self.db.execute("INSERT INTO history VALUES('x')")
        self.assertFalse(self.settle())
        self.d.release.assert_not_called()

    def test_verified_never_started_preflight_releases_only_old_reservation(self):
        packet = json.loads(self.f['receipt'])
        packet.pop('session', None)
        packet.pop('request_id', None)
        packet.pop('receiver', None)
        packet.pop('submission_started', None)
        packet['result'] = {'status': 'blocked', 'started': False,
                            'production_unchanged': True}
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?', (json.dumps(packet),))
        self.f = self.db.execute('SELECT * FROM dispatch').fetchone()
        probe = {
            'ref': 'x', 'source': 'rpa_C', 'started': False, 'queued': False,
            'process_running': False, 'lock_held': False, 'pending_download': False,
            'pending_write': False, 'pending_deploy': False, 'pending_rollback': False,
            'checked_at': 5800,
        }
        self.assertTrue(h.settle_never_started(self.db, self.conn, self.f, self.d, probe, now=6000))
        self.assertEqual('released', self.db.execute('SELECT stage FROM hold_reconcile').fetchone()[0])
        self.assertEqual('timed_out', self.db.execute('SELECT state FROM gap').fetchone()[0])
        self.d.release.assert_called_once()

    def test_never_started_requires_every_quiet_flag(self):
        packet = json.loads(self.f['receipt'])
        packet.pop('session', None)
        packet.pop('request_id', None)
        packet.pop('receiver', None)
        packet.pop('submission_started', None)
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?', (json.dumps(packet),))
        self.f = self.db.execute('SELECT * FROM dispatch').fetchone()
        probe = {'ref': 'x', 'source': 'rpa_C', 'started': False,
                 'queued': False, 'process_running': False, 'lock_held': False,
                 'pending_download': False, 'pending_write': None,
                 'pending_deploy': False, 'pending_rollback': False,
                 'checked_at': 5800}
        self.assertFalse(h.settle_never_started(self.db, self.conn, self.f, self.d, probe, now=6000))
        self.d.release.assert_not_called()
