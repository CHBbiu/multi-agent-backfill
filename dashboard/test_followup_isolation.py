import unittest
from unittest.mock import patch
from threading import Event
import unknown_dispatch as d
import unknown_agent


class Followup(unittest.TestCase):
    def test_only_exact_original_turn_can_guide_retry(self):
        packet=dict(session='s',execution_watch=dict(session='s',turn=5,ref='r'),
                    last_i_audit=dict(read_finished=True,receiver_failure='routing'))
        req=dict(source='rpa_I',ref='r',phase='execute',i_owner={'ordinary':2})
        hint=d.original_turn_hint(req,packet)
        self.assertEqual(hint,5)
        audit=dict(req,phase='audit',original_turn_hint=hint)
        with patch.object(unknown_agent,'_instruction',return_value='only read'):
            text=unknown_agent.instruction(audit)
            self.assertIn('第5轮',text)
            self.assertIn('只读',text)
        for changed in (dict(ref='new'),dict(session='new'),dict(turn='?')):
            self.assertIsNone(d.original_turn_hint(req,dict(packet,execution_watch=dict(packet['execution_watch'],**changed))))

    def test_notification_does_not_block_a_case_or_a_source(self):
        blocked,done,source=Event(),Event(),Event()
        with d.IndependentChecks() as workers:
            try:
                workers.submit('notices',blocked.wait,5)
                workers.submit('cases',done.set)
                workers.submit('rpa_C',source.set)
                self.assertTrue(done.wait(1) and source.wait(1))
                self.assertFalse(workers.submit('notices',self.fail))
            finally:
                blocked.set()


class SalesLimit(unittest.TestCase):
    def test_thirty_one_days_have_separate_daily_statuses(self):
        import test_controller_upgrade
        c=test_controller_upgrade.SalesRange()
        c.setUp()
        self.addCleanup(c.doCleanups)
        c.sales(31)
        req,=c.dispatch()
        self.assertEqual(len(req['range_batch']['members']),30)
        c.finish(req,**c.reply(req))
        self.assertEqual(c.db.execute("select count(*) from gap where state='closed' and attempts=1").fetchone()[0],30)
        last,=c.dispatch()
        self.assertNotIn('range_batch',last)
        self.assertEqual(last['scope']['business_day'],'2026-10-31')

class SameProgram(unittest.TestCase):
    def test_shop_specific_job_aliases_never_cross_programs(self):
        import shared_fix
        import test_shared_fix as fixture
        case=fixture.SharedFix()
        case.setUp()
        self.addCleanup(case.db.close)
        row=dict(source_type='rpa_I',table_name='xhs_merchant_order_detail')
        first=case.gap(1,fixture.row(job_code='five_rpa.xhs_orders.kono', **row))
        case.gap(2,fixture.row(job_code='five_rpa.xhs_orders.wis',account_id=12, **row))
        proof=dict(fixture.PROOF,file='D:/rpa/scripts/xhs_merchant_orders_hourly.py', limitation='150行删后重插')
        case.history(2,dict(confirmed_defect=True,result=dict(status='wait',started=False,
                     reason_code='repair_whitelist_blocked',defect_evidence=proof)))
        other=dict(proof, limitation='第150至158行按店铺删除后批量插入')
        req=dict(source='rpa_I',phase='repair',previous=dict(confirmed_defect=True,result=dict(defect_evidence=other)))
        delay,hint=shared_fix.decision(case.db,first,req,case.now)
        self.assertGreater(delay,0)
        self.assertEqual(shared_fix.decision(case.db,dict(first,detail=hint),req,case.now),(0,''))
        other['file']='D:/rpa/scripts/other.py'
        self.assertEqual(shared_fix.decision(case.db,first,req,case.now),(0,''))
