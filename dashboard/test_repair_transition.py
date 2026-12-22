"""Use only in-memory dispatch databases and mocked remote receipts."""
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import repair_transition
import test_automatic_dispatch as staged
import test_d_batch as d_range
import test_i_owner as i
import test_range_batch as ranges
import test_shopee_batch as shopee
import unknown_dispatch as dispatch


PROOF=dict(file='jd_rpa/page.py',limitation='错误查找导出记录按钮',test='回放新版导出账单页面')
PREFLIGHT=dict(status='blocked',reason_code='collector_defect',started=False,production_unchanged=True,
               observation_only=True,activity='review_only',repair_used=False,defect_evidence=PROOF)
FAILED=dict(status='failed',reason_code='collector_defect',started=True,terminal=True,
            run_id='job-1',repair_used=False,defect_evidence=PROOF)


class DirectRepair(unittest.TestCase):
    def fixture(self,cls):
        obj=cls()
        self.addCleanup(obj.doCleanups)
        obj.setUp()
        return obj

    def test_i_jd_without_extra_nonstart_flag(self):
        x=self.fixture(i.IOwner)
        req=x.next_order()
        req['source_turn']=dict(peer='rpa-I-project',session_id='same',turns=1)
        x.end(req,**PREFLIGHT,needs_repair=True,code_changes=0,round_finished=False,
              evidence=dict(morning_retry_error='PermissionError',export_submitted=False))
        self.assertEqual(x.gap()['due'],x.now)
        self.assertEqual(x.gap()['attempts'],0)
        self.assertFalse(x.db.execute('select 1 from notification').fetchone())
        repair=x.next_order()
        self.assertEqual(repair['phase'],'repair')
        self.assertEqual(repair['previous']['source_turn'],req['source_turn'])
        self.assertEqual((repair['i_owner']['ordinary'],repair['i_owner']['repairs']),(3,2))
        self.assertEqual(repair['previous']['result']['defect_evidence'],PROOF)
        # A blocked repair is never a reason to keep reissuing the repair immediately.
        x.end(repair,**PREFLIGHT,needs_repair=True)
        self.assertGreater(x.gap()['due'],x.clock.return_value)

    def test_six_owner_sources_no_initial_or_terminal_dead_time(self):
        for answer,attempts in ((PREFLIGHT,0),(FAILED,1)):
            for source,job,table in (
                    ('rpa_I','tmall-sold-order','tmall_sold_order_daily'),
                    ('rpa_C','pdd_orders_refresh.abcdef','pdd_sales_order_detail'),
                    ('rpa_G','export','shop_orders'),
                    ('rpa_H','xhs-qianfan-account-flow','xhs_qianfan_account_flow_detail'),
                    ('rpa_D','voyage:amazon_uk_orders','amazon_uk_sales_order_record'),
                    ('rpa_K','jd-logistics','jd_logistics_arrival_order_detail')):
                with self.subTest(source=source,attempts=attempts):
                    x=self.fixture(ranges.DailyRanges)
                    x.seed(1,source,job,table)
                    req,=x.dispatch()
                    self.assertEqual(req['phase'],'execute')
                    x.finish(req,**answer)
                    self.assertEqual(tuple(x.db.execute('select state,due,attempts from gap').fetchone()),
                                     ('waiting',x.now,attempts))
                    repair,=x.dispatch()
                    self.assertEqual(repair['phase'],'repair')
                    self.assertEqual((repair.get('i_owner') or repair['h_owner'])['ordinary'],3-attempts)
                    self.assertFalse(x.db.execute('select 1 from notification').fetchone())

    def test_each_member_of_range_under_original_budget(self):
        for source,job,table in (
                ('rpa_I','tmall-sold-order','tmall_sold_order_daily'),
                ('rpa_K','jd-logistics','jd_logistics_arrival_order_detail')):
            x=self.fixture(ranges.DailyRanges)
            x.seed(3,source,job,table)
            req,=x.dispatch()
            self.assertEqual(len(req['range_batch']['members']),3)
            x.finish(req,**PREFLIGHT)
            self.assertEqual(x.states(),[('waiting',0)]*3)
            self.assertEqual(x.db.execute('select max(due) from gap').fetchone()[0],x.now)
            self.assertTrue(all(json.loads(r[0])['confirmed_defect']
                                for r in x.db.execute('select evidence from history')))

    def test_needs_exclusive_is_not_a_block_when_defect_confirmed(self):
        for answer in (PREFLIGHT,dict(status='wait',started=False,production_unchanged=True,
                reason_code='write_mode_conflict',evidence='必须清表再写入')):
            x=self.fixture(ranges.DailyRanges)
            x.seed(1,'rpa_C','pdd_orders_refresh.abcdef','pdd_sales_order_detail')
            req,=x.dispatch()
            x.finish(req,**answer,needs_exclusive=True)
            retry,=x.dispatch()
            self.assertEqual(retry['phase'],'repair')
            self.assertNotIn('h_parallel',retry)
            self.assertEqual(retry['i_owner']['ordinary'],3)
            self.assertEqual(retry['i_owner']['repairs'],2)
        self.assertFalse(repair_transition.confirmed_code_defect(dict(
            status='wait',started=False,needs_exclusive=True,production_unchanged=True)))

    def test_mixed_range_preserves_daily_defect_and_other_days_access_block(self):
        for source,job,table in (
                ('rpa_I','tmall-sold-order','tmall_sold_order_daily'),
                ('rpa_K','jd-logistics','jd_logistics_arrival_order_detail')):
            x=self.fixture(ranges.DailyRanges)
            x.seed(3,source,job,table)
            req,=x.dispatch()
            reply=x.reply(req)
            reply['daily']['2026-10-02'].update(availability='UNKNOWN',reason_code='collector_defect',
                                                 round_finished=False,defect_evidence=PROOF)
            reply['daily']['2026-10-03'].update(availability='UNKNOWN',reason_code='needs_login',
                                                 access_failure='login',round_finished=False)
            x.finish(req,**reply)
            self.assertEqual(x.states(),[('closed',1),('waiting',1),('waiting',1)])
            self.assertEqual([r[0] for r in x.db.execute('select due from gap where ledger>1 order by ledger')],
                             [x.now,x.now+1800])
            retry,=x.dispatch()
            self.assertEqual(retry['phase'],'repair')
            self.assertEqual(retry['scope']['business_day'],'2026-10-02')

    def test_d_rolling_and_d_dedicated_batches(self):
        for cls,field in ((d_range.RangeTests,'d_batch'),(shopee.ShopeeRolling,'shopee_batch')):
            x=self.fixture(cls)
            x.seed()
            req,=x.running().values()
            x.finish(req,**FAILED)
            self.assertEqual(x.db.execute('select max(due) from gap').fetchone()[0],x.now)
            retry,=x.running().values()
            self.assertEqual(retry['phase'],'repair')
            self.assertEqual(retry[field]['members'],req[field]['members'])

    def test_staged_and_local_preserve_repair_preparation(self):
        for source in ('rpa_B','rpa_E','rpa_J','api'):
            for phase,answer in (('check',PREFLIGHT),('execute',FAILED)):
                with self.subTest(source=source,phase=phase):
                    x=self.fixture(staged.AutomaticDispatch)
                    row=dict(x.row,source_type=source,id=52)
                    x.observe(row)
                    with x.db:
                        x.db.execute("update gap set state='recovered' where ledger=51")
                    gap=x.db.execute('select * from gap where ledger=52').fetchone()
                    req=dispatch.request(row,phase,'first',{'plan':{'table':'detail'}} if phase=='execute' else {})
                    with (patch.object(dispatch,'latest',return_value=row),patch.object(dispatch,'release'),
                          patch.object(dispatch.time,'time',return_value=x.now)):
                        dispatch.complete(x.db,None,dict(id='first'),gap,req,dict(answer))
                        self.assertEqual(x.db.execute('select due from gap where ledger=52').fetchone()[0],x.now)
                        dispatch.enqueue_due(x.db,None,indexed=True)
                    self.assertEqual(x.db.execute('select phase from dispatch').fetchone()[0],'prepare_repair')

    def test_explicit_hold_and_stale_or_unconfirmed_replies(self):
        x=self.fixture(i.IOwner)
        req=x.next_order()
        until=datetime.fromtimestamp(x.now+100,timezone.utc).isoformat()
        x.end(req,**PREFLIGHT,until=until)
        self.assertEqual(x.gap()['due'],x.now+100)
        for override in (dict(defect_evidence={}),dict(failure_kind='quota'),dict(permission_denied=True),
                         dict(pending_job=True),dict(deployment_pending=True),dict(queued=True),
                         dict(process_running=True),dict(delayed_retry=True),dict(no_inflight=False),
                         dict(production_unchanged=False),dict(until='unclear'),
                         dict(external_blocker=True),dict(access_failure='captcha'),dict(lock_held=True),
                         dict(ref='wrong'),dict(original_ref='prior'),dict(run_id='unresolved'),
                         dict(reason_code='invalid_credentials'),dict(reason_code='cooldown')):
            with self.subTest(override=override):
                self.assertEqual(repair_transition.delay(req,dict(PREFLIGHT,needs_repair=True,**override),
                                                          x.now,1800),1800)
        self.assertEqual(repair_transition.delay(dict(req,task_deadline=x.now),FAILED,x.now,1800),1800)
        self.assertEqual(repair_transition.delay(req,dict(FAILED,terminal=False),x.now,1800),1800)

    def test_unsupported_capabilities_are_not_confirmed_code_defects(self):
        multi=dict(PREFLIGHT,needs_repair=True,defect_evidence=dict(PROOF,file=['page.py','runner.py']))
        self.assertTrue(repair_transition.confirmed_code_defect(multi))
        for code in ('range_unsupported','historical_window_unsupported','aggregate_refresh_unsupported'):
            self.assertFalse(repair_transition.confirmed_code_defect(dict(multi,reason_code=code)))

    def test_write_conflict_is_confirmed_but_a_flag_alone_is_not(self):
        x=self.fixture(i.IOwner)
        x.end(x.next_order(),status='blocked',started=False,needs_repair=True,production_unchanged=True)
        self.assertGreater(x.gap()['due'],x.now)
        req=x.next_order()
        self.assertEqual(req['phase'],'execute')
        x.end(req,status='blocked',reason_code='write_mode_conflict',reason='原入口必须先删后插',
              started=False,production_unchanged=True)
        self.assertEqual(x.gap()['due'],x.clock.return_value)
        self.assertEqual(x.next_order()['phase'],'repair')
