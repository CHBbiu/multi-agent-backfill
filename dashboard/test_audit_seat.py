"""Only local, in-memory dispatches. A read-only review is not a production start."""
import json
import time
import unittest

import task_budget as budget
import test_j_uu as cases
import unknown_watch


class AuditSeat(unittest.TestCase):
    def setUp(self):
        self.db = unknown_watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.row, self.req = cases.setup_case(self.db, 'execute')
        self.created = time.time() - 2400

    def flight(self):
        return self.db.execute('SELECT * FROM dispatch').fetchone()

    def save(self, packet):
        with self.db:
            self.db.execute('UPDATE gap SET source=?,state=?', (self.req['source'], 'uncertain'))
            self.db.execute('UPDATE dispatch SET machine=?,created=?,receipt=?',
                            (self.req['source'], self.created, json.dumps(packet)))

    def review(self, start):
        return dict(ref='2'*32, session='review', request_id='review-only',
                    execution_watch=dict(session='review', ref='2'*32, since=start, turn=1))

    def test_replaced_finished_audit_keeps_first_deadline_but_returns_seat(self):
        # D 15553: original request has no session. The first reviewer started
        # 21 minutes after admission and a later reviewer replaced its handle.
        self.req['source'] = 'rpa_D'
        first = self.created + 1281
        packet = dict(req=self.req, guard=True, submission_started=True, launch_pending=True,
                      request_id='original', audit_needed=True, result=dict(status='uncertain'),
                      audit=self.review(first))
        self.save(packet)
        budget.migrate(self.db, self.created + 1799)
        self.assertFalse(budget.tracking_only(self.db, self.flight()))
        self.req['task_deadline'] = first + 5400
        packet.pop('audit')
        packet['last_h_audit'] = dict(self.review(self.created+1850), read_finished=True,
                                      observed_end=self.created+1930)
        self.save(packet)
        original = self.flight()
        budget.migrate(self.db, self.created + 2000)
        self.assertTrue(budget.tracking_only(self.db, original))
        self.assertEqual(budget.admission_age(self.db, original, self.created+2000), 2000)
        self.assertEqual(self.flight()['receipt'], original['receipt'])
        self.assertEqual(self.flight()['scope'], original['scope'])
        self.assertEqual(tuple(self.db.execute('SELECT started,deadline FROM task_clock').fetchone()),
                         (first, first+5400))
        self.assertIsNone(budget.tracking_guards(self.db, dict(self.row, source_type='rpa_D')))
        self.assertFalse(self.db.execute('SELECT 1 FROM timeout_queue').fetchone())

    def test_failed_review_moved_to_fallback_does_not_restore_a_seat(self):
        self.req['source'] = 'rpa_I'
        start = self.created + 900
        packet = dict(req=self.req, guard=True, audit_needed=True, request_id='unconfirmed',
                      result=dict(status='uncertain'), audit=self.review(start))
        self.save(packet)
        budget.migrate(self.db, self.created + 1799)
        self.assertFalse(budget.tracking_only(self.db, self.flight()))
        packet.update(failed_audits=[packet.pop('audit')], fallback_needed='receiver unavailable')
        self.save(packet)
        budget.sweep(self.db, self.created + 1800)
        self.assertTrue(budget.tracking_only(self.db, self.flight()))
        self.assertEqual(self.db.execute('SELECT deadline FROM task_clock').fetchone()[0],start+5400)

    def test_real_work_still_owns_original_seat_across_review(self):
        start = self.created + 900
        self.req['source'] = 'rpa_C'
        watch = dict(ref=self.req['ref'], session='real', since=start+60, turn=1)
        for proof in (dict(session='real', execution_watch=watch),
                      dict(result=dict(status='uncertain', started=True)),
                      dict(last_i_audit=dict(last_answer=dict(pending_write=True))),
                      dict(result=dict(status='uncertain', evidence=[dict(started=True, run_id='run')]))):
            with self.subTest(proof=proof):
                packet = dict(req=self.req, guard=True, request_id='original', audit_needed=True,
                              result=dict(status='uncertain'), audit=self.review(start))
                packet.update(proof)
                self.save(packet)
                budget.migrate(self.db, self.created + 1800)
                self.assertFalse(budget.tracking_only(self.db, self.flight()))
                self.assertEqual(budget.admission_age(self.db, self.flight(), self.created+1800), 0)
                budget.sweep(self.db, start+5400)
                self.assertTrue(budget.tracking_only(self.db, self.flight()))
                self.db.execute('DELETE FROM task_clock')
                self.db.commit()
