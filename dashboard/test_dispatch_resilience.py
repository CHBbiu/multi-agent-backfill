import json
import unittest
from unittest.mock import patch, Mock

import unknown_dispatch as dispatch
import test_automatic_dispatch as fixtures
from dispatch_runtime import ResultNotifications


class DispatchResilience(unittest.TestCase):
    setUp = fixtures.AutomaticDispatch.setUp
    observe = fixtures.AutomaticDispatch.observe
    cycle = fixtures.AutomaticDispatch.cycle
    old_delivery = fixtures.AutomaticDispatch.old_delivery

    def test_notification_failure_does_not_block_collection(self):
        with patch.object(dispatch.i_result, 'notify', side_effect=RuntimeError('outbox unavailable')):
            self.cycle()
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch').fetchone()[0], 1)

    def test_busy_i_outbox_does_not_starve_h_outbox(self):
        with patch.object(dispatch.i_result, 'notify', return_value=True), patch.object(dispatch.h_result, 'notify') as other:
            self.cycle()
        other.assert_called_once()

    def test_legacy_tracking_failure_does_not_block_collection(self):
        with patch('unknown_delivery.track_original_deliveries', side_effect=RuntimeError('unreadable old receipt')):
            self.cycle()
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch').fetchone()[0], 1)

    def test_failed_tracking_keeps_original_delivery_and_does_not_redispatch(self):
        gap, ref = self.old_delivery()
        with patch('unknown_delivery.track_original_deliveries', side_effect=RuntimeError('offline')):
            self.cycle()
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch').fetchone()[0], 0)
        row = self.db.execute('SELECT ref,session_id FROM dispatch_delivery WHERE gap_id=?', (gap,)).fetchone()
        self.assertEqual(tuple(row), (ref, 'original-session'))

    def test_busy_owner_outbox_does_not_starve_legacy_notifications(self):
        with self.db:
            self.db.execute("INSERT INTO notification(id,gaps,body) VALUES('legacy','[]','pending')")
        with patch.object(dispatch.i_result, 'notify', return_value=True), \
                patch.object(dispatch.h_result, 'notify', return_value=True), \
                patch.object(dispatch, 'notify') as legacy:
            self.cycle()
        legacy.assert_called_once()
        self.assertFalse(legacy.call_args.kwargs['include_owners'])

    def test_offline_bad_flight_does_not_block_other_accepted_session(self):
        active = [dict(id='bad', machine='rpa_H', receipt='{'),
                  dict(id='good', machine='rpa_H', receipt=json.dumps(dict(
                      req={'h_owner': {}},guard=True,submission_started=True,session='original')))]
        with patch.object(dispatch.h_result, 'active', return_value=True), patch.object(dispatch, 'run_flight') as run:
            dispatch.poll_accepted_h(self.db, active)
        self.assertEqual(run.call_count, 1)
        self.assertEqual(run.call_args.args[2]['id'], 'good')

    def test_failed_notifications_wait_without_blocking_other_queue(self):
        pump = ResultNotifications()
        with patch.object(dispatch.i_result, 'notify', side_effect=RuntimeError('offline')) as first, \
                patch.object(dispatch.h_result, 'notify', return_value=True) as other, \
                self.assertLogs(level='ERROR'):
            self.assertTrue(pump.advance(self.db, {}, 100, Mock()))
            self.assertFalse(pump.advance(self.db, {}, 104, Mock()))
            self.assertTrue(pump.advance(self.db, {}, 145, Mock()))
        self.assertEqual(first.call_count, 2)
        self.assertEqual(other.call_count, 2)

    def test_offline_does_not_submit_unaccepted_or_repeat_completed_flight(self):
        packet = dict(req={'h_owner': {}}, guard=True, submission_started=True, session='original')
        active = [dict(id='not-submitted', machine='rpa_H', receipt=json.dumps(dict(packet, submission_started=False))),
                  dict(id='no-session', machine='rpa_H', receipt=json.dumps(dict(packet, session=None))),
                  dict(id='ended', machine='rpa_H', receipt=json.dumps(packet))]
        with self.db:
            self.db.execute("INSERT INTO history VALUES('ended',1,'execute','{}',0)")
        with patch.object(dispatch.h_result, 'active', return_value=True), patch.object(dispatch, 'run_flight') as run:
            dispatch.poll_accepted_h(self.db, active)
        run.assert_not_called()
