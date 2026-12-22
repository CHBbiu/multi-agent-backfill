import json
import sqlite3
import unittest
import unknown_dispatch as d


class FinishedTimeout(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE history(id TEXT,gap_id INTEGER,phase TEXT,evidence TEXT)')
        self.req=dict(source='rpa_C',phase='execute',ref='new',i_owner={'ordinary':2},task_deadline=1,
                      scope=dict(ledger_id=10,table='daily',business_day='2026-12-17'))
        self.gap=dict(id=1,ledger=10,attempts=1)
        self.ev=dict(original_session='s',turn=4,production_turn=1,production_ref='first',
                     turn_status='completed',session_status='idle',session_pid=None,queue_count=0,
                     unfinished_commands=0,active_backfill_process=False,business_lock_held=False,
                     database_written=False,deployed=False,deployment_pending=False,finished_at='done',
                     business_exit_code=1,table='daily',business_day='2026-12-17',export_result='uncertain')
        self.result=dict(ref='new',original_ref='new',source_type='rpa_C',status='failed',terminal=True,
                         started=True,repair_used=False,round_finished=False,run_id='old',ledger_id=10,
                         evidence=self.ev)
        turn=dict(peer='rpa_C',session_id='s',turns=4)
        self.p=dict(req=self.req,session='s',receiver='rpa_C',observed_end=2,source_turn=turn,
                    result=self.result,audit_needed=True)
        old=dict(result=dict(self.result,ref='first',original_ref='first',evidence={}),
                 source_turn=dict(turn,turns=1))
        self.db.execute("insert into history values ('first',1,'execute',?)",(json.dumps(old),))

    def check(self,**delta):
        return d.ended_at_timeout(self.db,self.gap,dict(self.p,**delta))

    def test_finished_run_stops_without_new_round_or_recount(self):
        r=self.check()
        self.assertFalse(r['started'])
        self.assertEqual(r['status'],'wait')
        self.assertEqual(r['original_run_id'],'old')
        self.assertNotIn('run_id',r)
        self.assertIn('禁止再次提交',d.c_owner.instruction(dict(self.req,previous={'result':r})))

    def test_never_clear_live_missing_or_other_run(self):
        for delta in (dict(queue_count=1),dict(active_backfill_process=True),dict(business_lock_held=True),
                      dict(session_status='running'),dict(turn=2),dict(production_turn=4),
                      dict(deployment_pending=True),dict(pending_write=True),dict(finished_at=None)):
            self.assertIsNone(self.check(result=dict(self.result,evidence=dict(self.ev,**delta))))
        for delta in (dict(req=dict(self.req,task_deadline=1e12)),dict(session='other'),dict(observed_end=None),
                      dict(audit={'ref':'busy'}),dict(result=dict(self.result,run_id='different'))):
            self.assertIsNone(self.check(**delta))
        self.db.execute('update history set gap_id=99')
        self.assertIsNone(self.check())

