"""In-memory scheduling only. No worker, external ledger or service is started."""
import json
import unittest
from datetime import timedelta
from unittest.mock import patch

import task_budget as budget
import test_automatic_dispatch
import unknown_dispatch as dispatch


class DeadlineInheritance(unittest.TestCase):
    def setUp(self):
        fixture=self.fx=test_automatic_dispatch.AutomaticDispatch()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.db=fixture.db
        self.now=fixture.now

    def clock(self,gid,start,end,expiry=None):
        with self.db as db:
            db.execute("INSERT INTO task_clock VALUES(?,?,?,'running',?)",(gid,start,end,expiry))

    def test_same_scope_different_ledgers_share_minimum_start_and_stricter_deadline(self):
        t=self.now
        self.fx.observe(dict(self.fx.row,id=52))
        self.fx.observe(dict(self.fx.row,id=53))
        self.clock(1,t-200,t+300)
        self.clock(2,t-100,t+30)
        with self.db as db:
            db.execute("UPDATE gap SET state='assigned' WHERE id=2")
        for when in (t,t+1):
            budget.sweep(self.db,when)
            self.assertEqual([tuple(x) for x in self.db.execute(
                "SELECT started,deadline FROM task_clock ORDER BY gap_id")],[(t-200,t+30)]*3)
        budget.sweep(self.db,t+30)
        self.assertTrue(all(budget.due(self.db,i,t+30) for i in (1,2,3)))

    def test_late_duplicate_inherits_expiry_between_sweep_and_bind(self):
        t=self.now
        self.clock(1,t-300,t-10,t-9)
        budget.sweep(self.db,t)
        self.fx.observe(dict(self.fx.row,id=52))
        packet=dict(req=dict(source='rpa_E',ref='late',automatic_report_day='2026-12-09'))
        with self.db as db:
            db.execute("UPDATE gap SET state='assigned' WHERE id=2")
            deadline=budget.bind(db,2,packet,t)
            self.assertEqual(deadline,t-10)
            self.assertEqual(db.execute("SELECT expired_at FROM task_clock WHERE gap_id=2").fetchone()[0],t-9)
            self.assertTrue(budget.expired(packet['req'],t))
            self.assertEqual(budget.bind(db,2,packet,t+1),t-10)
            self.assertEqual(db.execute("SELECT started FROM task_clock WHERE gap_id=2").fetchone()[0],t-300)

    def test_genuine_recovery_and_different_accounts_do_not_share_old_deadline(self):
        t=self.now
        self.clock(1,t-6000,t-600,t-599)
        self.fx.observe(dict(self.fx.row,id=52,account_id=13))
        budget.sweep(self.db,t)
        self.assertFalse(budget.due(self.db,2,t))
        for i,state in enumerate(('READY','UNKNOWN'),1):
            self.fx.observe(dict(self.fx.row,reported_at=self.fx.reported+timedelta(seconds=i),state=state))
        budget.sweep(self.db,t)
        with self.db as db:
            packet=dict(req=dict(source='rpa_E',ref='new',automatic_report_day='2026-12-09'))
            self.assertIsNone(budget.bind(db,3,packet,t))
            self.assertEqual(db.execute("SELECT state FROM gap WHERE id=1").fetchone()[0],'recovered')
            self.assertFalse(budget.due(db,3,t))

    def test_expired_followups_do_not_hide_a_valid_read_only_audit(self):
        t=self.now
        for n in range(90):
            if n:
                self.fx.observe(dict(self.fx.row,id=51+n,account_id=n+12))
            self.clock(n+1,t-5401,t-1,t-1)
        self.fx.observe(dict(self.fx.row,id=141,account_id=102))
        with self.db as db:
            db.execute("UPDATE gap SET state='recovered'")
            for gid in range(1,92):
                db.execute("INSERT INTO delivery_followup VALUES(?,'ready',0)",(gid,))
                db.execute("""INSERT INTO dispatch_delivery(gap_id,ref,source,payload,status,next_attempt)
                              VALUES(?,?,'rpa_E',?,'delivered',0)""",
                           (gid,'orig-'+str(gid),json.dumps({'reported_at':str(self.fx.reported)})))
        with patch.object(dispatch.time,'time',return_value=t):
            dispatch.enqueue_due(self.db,None,indexed=True,audits_only=True)
        self.assertEqual([tuple(x) for x in self.db.execute("SELECT gap_id,phase FROM dispatch")],
                         [(91,'delivery_audit')])
        self.assertEqual(self.db.execute("SELECT count(*) FROM delivery_followup WHERE status='ready'").fetchone()[0],91)

    def test_timeout_queue_cannot_fill_candidate_page(self):
        t=self.now
        for n in range(1,91):
            self.fx.observe(dict(self.fx.row,id=51+n,account_id=12+n))
        with self.db as db:
            db.execute("""INSERT INTO timeout_queue
                 (gap_id,first_start,round_start,until_at,next_check,status,detail,updated)
                 SELECT id,?,?,?,?,'resolved','',? FROM gap WHERE id<=90""",
                 (t-87000,t-87000,t-600,t-1,t))
        with patch.object(dispatch.time,'time',return_value=t),patch.object(
                dispatch,'latest',side_effect=lambda _,g:self.fx.ledger[g['ledger']]):
            dispatch.enqueue_due(self.db,None,indexed=True)
        self.assertEqual([tuple(x) for x in self.db.execute("SELECT gap_id,phase FROM dispatch")],
                         [(91,'check')])
