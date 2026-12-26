import json
import unittest
from threading import Event
from unittest.mock import MagicMock, patch
from contextlib import nullcontext

import unknown_dispatch as d
from dispatch_runtime import IndependentChecks, schedule_sources


class IndependentWork(unittest.TestCase):
    def test_crossing_wait_cutoff_does_not_launch_from_a_stale_local_read(self):
        import test_j_uu
        import time
        db=d.open_state(':memory:')
        self.addCleanup(db.close)
        _,req=test_j_uu.setup_case(db)
        req['source']='api'
        now=time.time()
        db.execute("UPDATE dispatch SET machine='api',created=?,receipt=?",
                   (now-1900,json.dumps(dict(req=req,guard=True,submission_started=True))))
        row=db.execute('select * from dispatch').fetchone()
        d.task_budget.sweep(db,now)
        with patch.object(d,'local_poll',return_value=None) as submit,patch.object(d,'local_result',return_value=None),patch('solution_memory.lookup',return_value={'status':'miss','cases':[]}):
            d.run_flight(db,None,row,automatic=True)
        submit.assert_not_called()
        saved=json.loads(db.execute('select receipt from dispatch').fetchone()[0])
        self.assertNotIn('_tracking_only',saved['req'])

    def test_saturated_old_reads_cannot_block_live_or_notifications(self):
        gate, live, notice = Event(), Event(), Event()
        with IndependentChecks() as pool:
            try:
                rows=[dict(machine='tracking:'+str(i),id=str(i)) for i in range(40)]
                schedule_sources(pool,rows,lambda ids,finance:gate.wait(5),False)
                pool.submit('rpa_C',live.set)
                pool.submit('notices',notice.set)
                self.assertTrue(live.wait(1) and notice.wait(1))
                self.assertLessEqual(sum(k.startswith('tracking:') for k in pool.active),8)
            finally:
                gate.set()

    def test_week_reserves_real_dates_preserves_label(self):
        conn=MagicMock()
        row=dict(source_type='rpa_D',period='2026-W50',period_type='week',table_name='weekly',
                 account_id=42,account_name='x',job_code='rank',id=48)
        with patch.object(d,'queue_admission',return_value=nullcontext()), patch.object(
                d,'overlapping_backfill',return_value=False),patch.object(d,'one',return_value=None):
            self.assertTrue(d.held(conn,{},row,'abc','execute'))
        args=conn.cursor.return_value.__enter__.return_value.execute.call_args.args[-1]
        self.assertEqual(args[4],'2026-12-07')
        self.assertEqual(json.loads(args[-1])['rolling_end'],'2026-12-13')
        self.assertEqual(row['period'],'2026-W50')
