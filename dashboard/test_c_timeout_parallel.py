"""Timeout reviews are read-only. Only an independent ordinary collector can pass."""
import json
import sqlite3
import unittest
from unittest.mock import patch

import timeout_queue as tq
import unknown_dispatch as d


class CProbe(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE timeout_probe(source TEXT,ref TEXT,packet TEXT);
            CREATE TABLE timeout_queue(gap_id INTEGER,original TEXT,status TEXT);
            CREATE TABLE dispatch(id TEXT, machine TEXT, gap_id INTEGER);
            CREATE TABLE gap(id INTEGER,source TEXT);
        """)
        scope=dict(ledger_id=11, table='jd_trade_summary', job_code='jd_trade_summary_daily.1',
                   account_id=3, account_name='JD', business_day='2026-12-24')
        check=dict(source='rpa_C',original_ref='old',targets={'11':'2026-12-24'},
                   job_code=scope['job_code'],table=scope['table'],repair=True)
        self.probe=dict(source='rpa_C',ref='check',phase='audit',original_ref='old',
                        scope=scope,period_type='day',timeout_check=check)
        self.first=dict(id=8,status='checking',original='old',tbl='jd_trade_summary',ledger=11,
                        period='2026-12-24',payload=json.dumps(scope))
        self.req=dict(source='rpa_C',phase='execute',h_parallel=True,phase_contract=3,period_type='day',
                      scope=dict(ledger_id=12,job_code='pdd_promotion.one',table='pdd_product_promotion_daily_data',
                                 account_id=None,account_name='PDD [shop1]'))
        self.enterContext(patch.object(tq, 'history', return_value=('old', {'confirmed_defect': True}, 1)))
        self.write_probe()

    def write_probe(self):
        self.db.execute('DELETE FROM timeout_probe')
        self.db.execute("INSERT INTO timeout_probe VALUES ('rpa_C','check',?)",
                        (json.dumps(dict(req=self.probe,ids=[8])),))

    def reserved(self,ready=None):
        with patch.object(tq,'first_turn',side_effect=[self.first,ready]):
            return tq.reserved_for_other(self.db,self.req,9,300,d)

    def test_read_only_jd_check_does_not_block_pdd(self):
        self.assertFalse(self.reserved())

    def test_real_priority_query_preserves_a_second_ready_task(self):
        now = 1798190000
        self.db.executescript("""
            CREATE TABLE eligible_gap(id, source, attempts, state, due, payload, ledger, period, tbl);
            ALTER TABLE timeout_queue ADD COLUMN until_at;
            ALTER TABLE timeout_queue ADD COLUMN updated;
            ALTER TABLE timeout_queue ADD COLUMN next_check;
            ALTER TABLE timeout_queue ADD COLUMN first_start;
        """)
        payload = json.dumps(dict(self.probe['scope'], reported_at=tq.work_days(now)[0]))
        def add(gid, status, state):
            self.db.execute("INSERT INTO eligible_gap VALUES (?, 'rpa_C', 0, ?, ?, ?, 11, "
                            "'2026-12-24', 'jd_trade_summary')", (gid, state, now, payload))
            self.db.execute("INSERT INTO timeout_queue VALUES (?, 'old', ?, ?, ?, ?, ?)",
                            (gid, status, now+3600, now, now+60, now-1800+gid))
        add(8, 'checking', 'timed_out')
        self.assertFalse(tq.reserved_for_other(self.db, self.req, 9, now, d))
        add(10, 'ready', 'waiting')
        self.assertTrue(tq.reserved_for_other(self.db, self.req, 9, now, d))

    def test_real_repair_or_ready_slot_keeps_priority(self):
        ready=dict(self.first,status='ready')
        self.assertTrue(self.reserved(ready))
        self.first=ready
        self.assertTrue(self.reserved())

    def test_no_overlap_with_unknown_scope_same_platform_or_shared_account(self):
        for changes in (dict(phase='repair'),dict(previous={'confirmed_defect':True}),
                        dict(h_parallel=False),dict(source='rpa_G')):
            with patch.dict(self.req,changes):
                self.assertTrue(self.reserved())
        for changes in (dict(account_id=3),dict(account_name=''),dict(job_code='unknown'),
                        dict(job_code='jd_trade_summary_daily.2',table='jd_trade_summary')):
            with patch.dict(self.req['scope'], changes):
                self.assertTrue(self.reserved())

    def test_require_real_matching_probe(self):
        for changes in (dict(phase='repair'),dict(ref='bad'),dict(original_ref='unrelated')):
            with patch.dict(self.probe,changes):
                self.write_probe()
                self.assertTrue(self.reserved())
        self.db.execute("DELETE FROM timeout_probe")
        self.assertTrue(self.reserved())
