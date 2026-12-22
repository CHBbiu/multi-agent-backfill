"""Synthetic ledgers and a private queue. No relay, collector, or production DB."""
import unittest
from unittest.mock import patch

import backfill_rollout
import paired_routes
import test_range_batch
import unknown_agent
import unknown_dispatch as dispatch


class RangePairPriority(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(backfill_rollout,'stage',return_value='all'))
        self.enterContext(patch.object(unknown_agent,'config',return_value={}))
        self.enterContext(patch.object(dispatch,'connect',side_effect=AssertionError('live connection')))
        self.enterContext(patch.object(dispatch,'remote_poll',side_effect=AssertionError('live relay')))

    def fixture(self,source='rpa_C',job='pdd_promotion'):
        x=test_range_batch.DailyRanges()
        self.addCleanup(x.doCleanups)
        x.setUp()
        tables=paired_routes.ROUTES[source][job]
        options={}
        if source=='rpa_C':
            job+='.'+'a'*20
            options=dict(account_id=None,account_name='店 [pdd_shop]')
        def seed(n,table,offset=0):
            x.seed(n,source,job,tables[table],offset=offset,**options)
        return x,seed,tables

    def test_fourteen_days_take_priority_over_same_day_sibling(self):
        for source,job in [('rpa_C','pdd_promotion'),('rpa_I','qianniu-expense-daily-summary'),
                           ('rpa_H','dewu-gravity-wallet')]:
            with self.subTest(source=source):
                x,seed,tables=self.fixture(source,job)
                seed(14,0)
                seed(14,1,50)
                req,=x.dispatch()
                self.assertEqual(len(req.get('range_batch',{}).get('members',{})),14)
                self.assertNotIn('paired_batch',req)
                self.assertIn(req['scope']['table'],tables[:2])

    def test_one_day_still_pairs_both_tables(self):
        x,seed,tables=self.fixture()
        seed(1,0)
        seed(1,1,50)
        req,=x.dispatch()
        self.assertNotIn('range_batch',req)
        self.assertEqual(set(req['paired_batch']['members']),set(tables[:2]))

    def test_single_day_lead_cannot_take_the_first_day_of_a_sibling_range(self):
        x,seed,tables=self.fixture()
        seed(1,0)
        seed(14,1,50)
        lead,=x.dispatch()
        self.assertNotIn('paired_batch',lead)
        if lead['scope']['table']==tables[0]:
            x.finish(lead,status='empty',started=True,terminal=True,round_finished=True,
                     run_id='single',rows_count=0,repair_used=False)
            lead,=x.dispatch()
        self.assertEqual(lead['scope']['table'],tables[1])
        self.assertEqual(len(lead['range_batch']['members']),14)

    def waiting_range(self):
        x,seed,tables=self.fixture()
        seed(14,0)
        req,=x.dispatch()
        req.update(phase_receipt=dict(session='original',receiver='rpa_C',request_id='first'),
                   source_turn=dict(session_id='original',peer='rpa_C',turns=1))
        started=x.now
        with x.db:
            dispatch.task_budget.bind(x.db,1,dict(req=req,session='original',
                execution_watch=dict(session='original',ref=req['ref'],turn=1,since=started)),started)
        x.finish(req,status='wait',started=False,needs_exclusive=True,observation_only=True,
                 activity='review_only',reason_code='scheduled_task_running',scheduled_run_id='active',
                 source_type='rpa_C',job_code=req['scope']['job_code'],table=tables[0],account_id=None,
                 window_start='2026-10-01',window_end='2026-10-14',reason='定时采集中')
        x.now=x.db.execute('SELECT max(due) FROM gap').fetchone()[0]+1
        seed(1,1,50)
        # A matching timestamp alone does not entitle a new sibling to take over the old session.
        with x.db:
            x.db.execute('UPDATE gap SET due=? WHERE ledger=51',(x.now,))
            x.db.execute("""INSERT INTO task_clock SELECT (SELECT id FROM gap WHERE ledger=51),
                             started,deadline,basis,NULL FROM task_clock WHERE gap_id=1""")
        return x,tables,started

    def test_existing_exclusive_wait_keeps_its_session_and_clock(self):
        x,tables,started=self.waiting_range()
        req,=x.dispatch()
        self.assertEqual(req['scope']['table'],tables[0])
        self.assertEqual(len(req.get('range_batch',{}).get('members',{})),14)
        self.assertNotIn('paired_batch',req)
        self.assertFalse(req.get('h_parallel'))
        self.assertEqual(unknown_agent.owner_turn(req,'rpa_C')['session_id'],'original')
        with x.db:
            end=dispatch.task_budget.bind(x.db,1,dict(req=req),x.now)
        self.assertEqual(end,started+5400)
        self.assertEqual(dispatch.task_budget.members(1,dict(req=req)),set(range(1,15)))

    def test_pair_cannot_take_a_waiting_sibling_from_either_direction(self):
        x,tables,_=self.waiting_range()
        with x.db:
            x.db.execute('UPDATE gap SET due=? WHERE id=3',(x.now+5,))
        for req in x.dispatch():
            self.assertNotIn('paired_batch',req)
            self.assertNotEqual(req['scope']['table'],tables[0])
        self.assertEqual(x.db.execute("SELECT count(*) FROM gap WHERE id<=14 AND state='waiting'").fetchone()[0],14)
        self.assertEqual(x.db.execute('SELECT sum(attempts) FROM gap').fetchone()[0],0)
