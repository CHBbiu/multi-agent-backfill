"""A fixed C receiver can run its preflight while the collector never launches."""
import sqlite3
import unittest

import task_budget as clock


class CPreflightClock(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE task_clock(gap_id INTEGER PRIMARY KEY,started REAL,deadline REAL,
                                    basis TEXT,expired_at REAL);
            CREATE TABLE timeout_queue(gap_id INTEGER PRIMARY KEY,until_at REAL,status TEXT);
        """)
        self.req = dict(ref='r', source='rpa_C', phase='execute', cd_direct='cd-fixed-2',
                        indexed_since=1, paired_batch={'members': {'b': {'id': 2}}})
        self.flight = dict(created=100)
        self.gap = dict(id=1, ledger=11, attempts=0, tbl='a')
        self.target = dict(ledger_id=11, table='a', job_code='pdd_promotion.test',
                           account_name='test', account_id=None, business_day='2026-12-24')
        self.result = dict(self.target, ref='r', source_type='rpa_C', status='wait', started=False,
                           reason='原定时任务、档案或业务锁占用，未启动',
                           confirmed_not_started=True, observation_only=True, production_unchanged=True,
                           cd_execution=dict(version='cd-fixed-2', peer='rpa_C', targets=[self.target]))
        self.packet = dict(req=self.req, observed_end=105)
        clock.bind(self.db, 1, self.packet, 110)

    def save(self, **changes):
        clock.discard_wait_clock(self.db, self.gap, self.flight, self.req, dict(self.result, **changes))

    def starts(self):
        return list(self.db.execute('SELECT gap_id,started FROM task_clock ORDER BY gap_id'))

    def test_observed_end_and_duplicate_refusal(self):
        self.save()
        self.save()
        self.assertEqual(self.starts(), [(2,105)])
        self.assertFalse(clock.due(self.db, 1, 6000))

    def test_preflight_running_without_collector(self):
        self.packet.update(session='s', execution_watch={'session':'s','ref':'r','since':102})
        clock.bind(self.db, 1, self.packet, 110)
        self.save()
        self.assertEqual(self.starts(), [(2,102)])

    def test_preserve_older_clock_and_resumption(self):
        self.flight['created'] = 120
        self.save()
        self.flight['created'] = 100
        self.db.execute('INSERT INTO timeout_queue VALUES(1,8000,NULL)')
        self.save()
        self.assertEqual(self.starts(), [(1,105),(2,105)])

    def test_other_busy_responses(self):
        for reason in ('原任务锁已占用，未启动', '原定时任务或业务锁占用，执行器拒绝启动',
                       '拼多多业务锁或原进程仍在使用，未启动'):
            self.assertTrue(clock.fixed_wait(dict(self.result, reason=reason), 11, 'a'))
        self.assertFalse(clock.fixed_wait(dict(self.result, reason='未知错误'), 11, 'a'))

    def test_keep_clock_if_ambiguous_or_real(self):
        for fields in (dict(started=True), dict(confirmed_not_started=False), dict(run_id='one'),
                       dict(status='uncertain'), dict(ledger_id=12), dict(ref='another'),
                       dict(pending_write=True), dict(cd_execution={}), dict(production_unchanged=False)):
            self.save(**fields)
            self.assertEqual(self.starts(), [(1,105),(2,105)])
        self.gap['attempts'] = 1
        self.save()
        self.assertEqual(self.starts(), [(1,105),(2,105)])
