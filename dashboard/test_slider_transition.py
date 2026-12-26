"""Slider diagnosis across dispatch protocols, using isolated SQLite fixtures."""
import unittest
from unittest.mock import patch

import repair_transition
import test_automatic_dispatch as staged
import test_range_batch as ranges
import unknown_dispatch as dispatch


SOURCES = (
    ('rpa_I','tmall-sold-order','tmall_sold_order_daily'),
    ('rpa_C','pdd_orders_refresh.abcdef','pdd_sales_order_detail'),
    ('rpa_G','export','shop_orders'),
    ('rpa_H','xhs-qianfan-account-flow','xhs_qianfan_account_flow_detail'),
    ('rpa_D','voyage:amazon_uk_orders','amazon_uk_sales_order_record'),
    ('rpa_K','jd-logistics','jd_logistics_arrival_order_detail'),
)
SLIDER = dict(status='blocked', started=False, access_failure='captcha',
              reason_code='slider_drag_failed', repair_used=False)


class SliderTransition(unittest.TestCase):
    def fixture(self,cls):
        x=cls()
        self.addCleanup(x.doCleanups)
        x.setUp()
        return x

    def test_preflight_and_terminal_are_charged_once_then_exclusive(self):
        for source,job,table in SOURCES:
            for reply in (SLIDER,dict(status='failed',started=True,terminal=True,run_id='job',
                    reason='拖拽滑块不成功',round_finished=True,repair_used=False)):
                with self.subTest(source=source,started=reply['started']):
                    x=self.fixture(ranges.DailyRanges)
                    x.seed(1,source,job,table)
                    req,=x.dispatch()
                    x.finish(req,**reply)
                    self.assertEqual(x.states(),[('waiting',1)])
                    self.assertFalse(x.db.execute('select 1 from notification').fetchone())
                    self.assertEqual(x.db.execute('select due from gap').fetchone()[0],x.now+1800)
                    self.assertEqual(x.dispatch(),[])
                    x.now+=1801
                    repair,=x.dispatch()
                    self.assertEqual(repair['phase'],'repair')
                    self.assertFalse(repair.get('h_parallel'))
                    budget=repair.get('i_owner') or repair['h_owner']
                    self.assertEqual((budget['ordinary'],budget['repairs']),(2,2))
                    x.finish(repair,**dict(SLIDER,reason_code='no_code_defect',
                        reason='滑块拖动失败，仅能本人验证',round_finished=True))
                    self.assertEqual(x.states(),[('blocked',2)])

    def test_lock_preserves_diagnosis_but_sms_does_not_reopen_it(self):
        for source,job,table in SOURCES:
            with self.subTest(source=source):
                x=self.fixture(ranges.DailyRanges)
                x.seed(1,source,job,table)
                req,=x.dispatch()
                x.finish(req,**SLIDER)
                x.now+=1800
                repair,=x.dispatch()
                x.finish(repair,status='wait',reason_code='lock_busy',started=False,repair_used=False)
                self.assertEqual(x.states(),[('waiting',1)])
                x.now=x.db.execute('select due from gap').fetchone()[0]
                retry,=x.dispatch()
                self.assertEqual(retry['phase'],'repair')
                x.finish(retry,status='blocked',started=False,repair_used=False,
                         reason='短信验证码未收到',access_failure='captcha')
                self.assertEqual(x.states(),[('waiting',2)])
                x.now+=1800
                ordinary,=x.dispatch()
                self.assertEqual(ordinary['phase'],'execute')
                self.assertEqual((ordinary.get('i_owner') or ordinary['h_owner'])['repairs'],2)

    def test_j_staged_repair_preserves_cooldown(self):
        x=self.fixture(staged.AutomaticDispatch)
        row=dict(x.row,source_type='rpa_J',id=52)
        x.observe(row)
        with x.db:
            x.db.execute("update gap set state='recovered' where ledger=51")
        gap=x.db.execute('select * from gap where ledger=52').fetchone()
        req=dispatch.request(row,'execute','first',{'plan':{'table':'detail'}})
        with (patch.object(dispatch,'latest',return_value=row),patch.object(dispatch,'release'),
              patch.object(dispatch.time,'time',return_value=x.now) as clock):
            dispatch.complete(x.db,None,dict(id='first'),gap,req,dict(SLIDER))
            self.assertEqual(x.db.execute('select due from gap where ledger=52').fetchone()[0],x.now+1800)
            clock.return_value+=1801
            dispatch.enqueue_due(x.db,None,indexed=True)
            self.assertEqual(x.db.execute('select phase from dispatch').fetchone()[0],'prepare_repair')

    def test_only_current_explicit_drag_failure(self):
        req=dict(source='rpa_D',phase='execute',ref='current')
        for reason in ('登录过期','验证码未通过','短信验证码未收到','出现滑块，登录失败',
                       '此前滑块拖动失败','滑块验证成功，登录失败','滑块未出现，登录失败',
                       '滑块识别失败，平台限流','滑块未通过，需本人验证','历史滑块拖拽失败',
                       '上次滑块验证失败','正在等待滑块','滑块拖动成功，导出失败'):
            with self.subTest(reason=reason):
                self.assertFalse(repair_transition.slider_failure(req,dict(SLIDER,reason_code=None,reason=reason)))
        for field,value in (('ref','wrong'),('status','uncertain'),('reason_code','invalid_credentials'),
                            ('observation_only',True),('access_failure','rate_limit'),('queued',True),
                            ('started',True),('lock_held',True),('permission_denied',True),
                            ('original_ref','old'),('deployment_pending',True),('pending_write',True)):
            with self.subTest(field=field):
                self.assertFalse(repair_transition.slider_failure(req,dict(SLIDER,**{field:value})))
        self.assertFalse(repair_transition.slider_failure(dict(req,phase='audit'),SLIDER))
        for reason in ('滑块验证失败','拖拽滑块不成功','拼图未通过','无法拖动滑块','slider drag failed',
                       '滑块托拽不成功','滑块拖动后仍不通过'):
            with self.subTest(reason=reason):
                self.assertTrue(repair_transition.slider_failure(req,
                    dict(SLIDER,reason_code='verification_required',reason=reason)))
