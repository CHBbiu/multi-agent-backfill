"""D's completed source audit can omit plan and carry only a bare table name."""
import json
import unittest
from unittest.mock import Mock, patch

import hourly_failures
import receipt_backfills as rb
from unknown_watch import open_state


class TikTokReceipt(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.row = dict(source_type='rpa_D', job_code='voyage:tiktok_vn_live_video_detail',
                        table_name='ttvn_wis_tiktok_ads_live_room_creative_record')
        self.scope = dict(table=self.row['table_name'], job_code=self.row['job_code'])
        self.req = dict(phase='execute', source='rpa_D', scope=self.scope)
        self.result = dict(status='completed', started=True, terminal=True, run_id='original',
                           round_finished=True, scope=self.scope)
        self.gap = dict(payload=json.dumps(self.row), period='2026-12-21')

    def test_original_verdict_replayed_once_without_finance_or_hourly_failure(self):
        client = Mock(sources=rb.SOURCES)
        for now in (10, 11):
            rb.record_owner(self.db, 'd-result-1', self.gap, self.req, self.result, now, client)
        event, = self.db.execute('SELECT * FROM receipt_event')
        self.assertEqual(event['outcome'], rb.SKIPPED_NO_RULE)
        self.assertEqual(json.loads(event['request']), {})
        self.assertFalse(rb.advance(self.db, client, 12))
        client.request.assert_not_called()
        with patch.object(hourly_failures, 'failed_events', return_value=[]):
            self.assertEqual(list(hourly_failures.receipt_failures(self.db, 0, 20)), [])

    def test_other_source_job_or_table_is_not_inferred(self):
        for change in (dict(source_type='rpa_K'), dict(job_code='unrelated'),
                       dict(table_name='ttvn_another_table')):
            row = dict(self.row, **change)
            plan = rb.owner_plan(row, {}, {})
            self.assertIsNone(plan.get('database'))

    def test_explicit_other_database_still_submits(self):
        for origin in ('plan', 'previous', 'schema'):
            row, req, result = self.row.copy(), self.req.copy(), self.result.copy()
            explicit = dict(database=rb.TARGET_DB, table=row['table_name'])
            if origin == 'schema':
                row['table_name'] = rb.TARGET_DB + '.' + row['table_name']
            elif origin == 'previous':
                req['previous'] = dict(plan=explicit)
            else:
                result['plan'] = explicit
            plan = rb.owner_plan(row, req, result)
            payload, outcome = rb.receipt_request('id', plan, self.gap['period'], None, rb.SOURCES)
            self.assertIsNone(outcome)
            self.assertEqual(payload['changes'][0]['sourceDatabaseId'], rb.SOURCES[rb.TARGET_DB])

    def test_conflicting_or_malformed_evidence_does_not_skip(self):
        for change in (dict(scope=dict(self.scope, job_code='other')),
                       dict(scope=dict(self.scope, table='other')),
                       dict(plan='invalid'), dict(table='other'),
                       dict(database=rb.TARGET_DB, plan=dict(database='d_root_project_voyager_db'))):
            plan = rb.owner_plan(self.row, self.req, dict(self.result, **change))
            self.assertFalse(plan.get('database'))
