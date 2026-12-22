"""Dispatch real route shapes into an in-memory queue and simulated source replies."""
import json
import unittest
from unittest.mock import patch

import paired_batch
import paired_routes
import test_i_dispatch_slots as fixtures
import test_paired_routes as cases
import unknown_agent
import unknown_dispatch as d
from unknown_watch import observe_indexed


class PairedCollectors(unittest.TestCase):
    setUp = fixtures.DualSlotTests.setUp

    def seed(self, source, job, *, count=None):
        spec = cases.request(source, job)
        if source != 'rpa_K':
            spec['scope']['business_day'] = '2026-12-12'
        tables = paired_routes.ROUTES[source][job][:count]
        for table in tables:
            row = cases.ledger(spec, table, 100+len(self.rows))
            row.update(reported_at=self.start, reason='COLLECT_FAILED', rows_count=0)
            self.rows[row['id']] = row
            with self.db:
                observe_indexed(self.db, row, self.now-1000, indexed_since='2026-12-13 00:00:00')
        return tables

    def dispatch(self):
        with (patch.object(d.time, 'time', return_value=self.now),
              patch.object(d, 'latest', side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(d, 'git_repair_enabled', return_value=True),
              patch.object(unknown_agent, 'git_repair_enabled', return_value=False)):
            d.enqueue_due(self.db, None, indexed=True)
        return [json.loads(r[0])['req'] for r in self.db.execute('SELECT receipt FROM dispatch ORDER BY machine')]

    def finish(self, req):
        scope = req['scope']
        members = req['paired_batch']['members']
        items = {table:dict(ledger_id=member['ledger'], availability='READY' if n else 'EMPTY',
                            rows_count=n, round_finished=True, reason='已由原程序核实')
                 for n,(table,member) in enumerate(members.items())}
        reply = dict(ref=req['ref'], source_type=req['source'], job_code=scope['job_code'],
                     account_id=scope['account_id'], account_name=scope['account_name'],
                     database=req['paired_batch']['database'],
                     business_day=scope['business_day'], status='completed', run_id='run-'+req['ref'],
                     started=True, terminal=True, attempts=1, repair_used=False, code_changes=0,
                     ledger_ids=[m['ledger'] for m in members.values()], table_results=items)
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=?', (scope['ledger_id'],)).fetchone()
        with patch.object(d.time, 'time', return_value=self.now), patch.object(d, 'release'):
            self.assertIsNone(d.complete(self.db, None, dict(id=req['ref']), gap, req, reply))
        for table,m in members.items():
            entry = self.db.execute('''SELECT g.state,g.attempts,h.evidence FROM gap g
                JOIN history h ON h.gap_id=g.id WHERE g.ledger=?''', (m['ledger'],)).fetchone()
            result = json.loads(entry['evidence'])['result']
            self.assertEqual((entry['state'],entry['attempts']), ('closed',1))
            self.assertEqual(result['run_id'], reply['run_id'])
            self.assertEqual(result['availability'], items[table]['availability'])
            self.assertEqual(result['rows_count'], items[table]['rows_count'])

    def test_one_order_per_machine_and_independent_outcomes(self):
        expected = {source:self.seed(source, job) for source,job in (
            ('rpa_C','pdd_promotion'), ('rpa_H','dewu-promotion'),
            ('rpa_I','qianniu-expense-daily-summary'), ('rpa_K','jd-self-operated-rebate'))}
        orders = self.dispatch()
        self.assertEqual(len(orders), len(expected))
        self.assertEqual(self.dispatch(), orders)
        for req in orders:
            source = req['source']
            with self.subTest(source=source):
                self.assertEqual(set(req['paired_batch']['members']), set(expected[source]))
                if source == 'rpa_K':
                    self.assertEqual((req['period_type'], req['scope']['business_day']), ('month','2026-11'))
                if source == 'rpa_C':
                    self.assertIsNone(req['scope']['account_id'])
                prompt = unknown_agent.remote_instruction(req)
                self.assertNotIn('--report', prompt)
                for table in expected[source]:
                    self.assertIn(table, prompt)
                gap = self.db.execute('SELECT * FROM gap WHERE ledger=?', (req['scope']['ledger_id'],)).fetchone()
                with (patch.object(d.time, 'time', return_value=self.now),
                      patch.object(d, 'latest', side_effect=lambda _,g:self.rows[g['ledger']])):
                    self.assertTrue(paired_batch.available(self.db, None, req, gap, d))
                self.finish(req)
        self.assertEqual(self.dispatch(), [])

    def test_subset_limits_the_actual_targets(self):
        targets = self.seed('rpa_I', 'qianniu-expense-daily-summary', count=3)
        req, = self.dispatch()
        self.assertEqual(set(req['paired_batch']['members']), set(targets))
        self.assertNotIn('qianniu_settlement_daily_summary', paired_batch.instruction(req))
        self.finish(req)

    def test_c_uses_the_exact_alias_even_after_reservation(self):
        self.seed('rpa_C', 'pdd_daily', count=2)
        req, = self.dispatch()
        self.assertEqual(len(req['paired_batch']['members']), 2)
        self.rows[101]['account_name'] = '店铺 [pdd_another]'
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=?', (req['scope']['ledger_id'],)).fetchone()
        with (patch.object(d.time, 'time', return_value=self.now),
              patch.object(d, 'latest', side_effect=lambda _,g:self.rows[g['ledger']])):
            self.assertFalse(paired_batch.available(self.db, None, req, gap, d))

    def test_wrong_c_alias_never_applies_a_shared_reply(self):
        self.seed('rpa_C', 'pdd_daily')
        req, = self.dispatch()
        reply = dict(ref=req['ref'], source_type=req['source'], job_code=req['scope']['job_code'],
                     account_id=None, business_day=req['scope']['business_day'], status='blocked',
                     ledger_ids=list(self.rows), started=False, reason='等待空闲')
        for changes in ({}, dict(account_name='店铺 [another]'),
                        dict(account_name=req['scope']['account_name'], account_id='None')):
            with self.assertRaises(paired_batch.Unconfirmed):
                paired_batch.outcomes(req, dict(reply, **changes))
        self.assertEqual(len(paired_batch.outcomes(req, dict(reply, account_name=req['scope']['account_name']))),3)

    def test_common_defect_can_move_all_four_sources_to_repair_in_place(self):
        for source,job in (('rpa_C','pdd_daily'), ('rpa_H','dewu-gravity-wallet'),
                           ('rpa_I','qianniu-expense-daily-summary'), ('rpa_K','jd-self-operated-rebate')):
            self.seed(source, job)
        orders = self.dispatch()
        self.assertEqual(len(orders), 4)
        for req in orders:
            scope = req['scope']
            members = req['paired_batch']['members']
            reply = dict(ref=req['ref'], source_type=req['source'], job_code=scope['job_code'],
                         account_id=scope['account_id'], account_name=scope['account_name'],
                         business_day=scope['business_day'], status='blocked', started=False,
                         activity='review_only', observation_only=True, production_unchanged=True,
                         needs_repair=True, repair_used=False, code_changes=0, attempts=0,
                         reason_code='collector_defect', reason='旧版布局识别错误',
                         defect_evidence=dict(file='page.py', limitation='按钮名称错误', test='新版重现'),
                         ledger_ids=[m['ledger'] for m in members.values()])
            gap = self.db.execute('SELECT * FROM gap WHERE ledger=?', (scope['ledger_id'],)).fetchone()
            with patch.object(d.time, 'time', return_value=self.now), patch.object(d, 'release'):
                self.assertIsNone(d.complete(self.db, None, dict(id=req['ref']), gap, req, reply))
        self.assertEqual(self.db.execute('SELECT count(*) FROM gap WHERE attempts>0 OR due>?',(self.now,)).fetchone()[0],0)
        repairs = self.dispatch()
        self.assertEqual(len(repairs), len(orders))
        for req,repair in zip(orders, repairs):
            self.assertEqual(repair['phase'], 'repair')
            self.assertEqual(set(req['paired_batch']['members']), set(repair['paired_batch']['members']))
