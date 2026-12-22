import json
import unittest
from datetime import timedelta
from unittest.mock import patch

import shopee_batch as batch
import h_dispatch_slots as slots
import h_owner
import test_d_parallel as fixtures
import unknown_agent
import unknown_dispatch as dispatch


class ShopeeRolling(unittest.TestCase):
    setUp = fixtures.DProductionRoutes.setUp
    enqueue = fixtures.DProductionRoutes.enqueue
    running = fixtures.DProductionRoutes.running
    gap = fixtures.DProductionRoutes.gap
    finish = fixtures.DProductionRoutes.finish
    add = fixtures.DProductionRoutes.add

    def seed(self,job=batch.SETTLEMENT,offset=0,lag=0):
        for n in range(1,31):
            self.add(n+offset,'rpa_D',job,account_id=1281153270,account_name='VN',
                     period=(self.start.date()-timedelta(days=31-n+lag)).isoformat(),
                     reason='refresh_failed:RuntimeError')

    def success(self,req):
        return dict(status='completed',terminal=True,started=True,task_completed=True,run_id=123,
                    window_start=req['shopee_batch']['start'],window_end=req['shopee_batch']['end'])

    def test_one_export_one_outcome_even_after_monitor_recovery(self):
        self.seed()
        req, = self.running().values()
        self.assertEqual(req['d_collection'],'shopee_desktop')
        self.assertIn('ensure_store',unknown_agent.remote_instruction(req))
        self.assertEqual(len(req['shopee_batch']['members']),30)
        self.assertEqual(self.running()[1]['ref'],req['ref'])
        self.assertIn('只启动一次',unknown_agent.remote_instruction(req))
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE id<15")
        self.finish(req,**self.success(req))
        self.finish(req,**self.success(req))
        self.assertEqual(self.db.execute('SELECT sum(attempts) FROM gap').fetchone()[0],30)
        self.assertEqual(self.db.execute('SELECT count(*) FROM history').fetchone()[0],1)
        item, = self.db.execute('SELECT * FROM notification')
        self.assertEqual(len(json.loads(item['gaps'])),30)
        self.assertIn('正常跑完',item['body'])
        self.assertNotIn('已补齐',item['body'])
        self.assertFalse(self.running())
        dispatch.enqueue_h_recovery(self.db,self.now+3600)
        self.assertFalse(self.running())

    def test_pending_anchor_and_independent_routes(self):
        self.seed(batch.AFFILIATE,lag=2)
        self.seed(batch.RETURNS,offset=30,lag=2)
        self.seed(offset=60)
        for _ in range(3):
            req, = self.running().values()
            spec = req['shopee_batch']
            self.assertEqual(req['d_collection'],'shopee_desktop')
            self.assertNotIn('d_archive_only',req)
            self.assertEqual(len(spec['members']),30)
            prompt = unknown_agent.remote_instruction(req)
            self.assertNotIn('单日入口',prompt)
            if req['scope']['job_code']!=batch.SETTLEMENT:
                self.assertEqual((spec['start'],spec['end']),('2026-11-11','2026-12-10'))
                self.assertIn('--today',prompt)
            self.finish(req,**self.success(req))
        self.assertFalse(self.running())

    def test_cooldown_and_retry_share_budget(self):
        self.seed()
        with self.db:
            self.db.execute("UPDATE gap SET due=? WHERE id=3",(self.now+60,))
            self.db.execute("UPDATE gap SET state='closed' WHERE id=9")
        self.assertFalse(self.running())
        self.now+=61
        req, = self.running().values()
        self.assertEqual(len(req['shopee_batch']['members']),29)
        self.finish(req,status='wait',started=False,observation_only=True)
        self.assertFalse(self.running())
        self.now+=1801
        req, = self.running().values()
        self.finish(req,status='blocked',started=False,access_failure='captcha')
        self.assertFalse(self.running())
        self.now+=1801
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE id=1")
        req, = self.running().values()
        self.assertEqual(req['h_owner']['ordinary'],2)
        self.assertEqual(self.gap(9)['attempts'],0)

    def test_no_daily_success_or_resend_on_unconfirmed_result(self):
        self.seed()
        req, = self.running().values()
        reply = dict(self.success(req),window_end='2026-12-10')
        self.assertEqual(self.finish(req,**reply),'owner_audit')
        self.assertEqual(self.running()[1]['ref'],req['ref'])
        self.assertFalse(self.db.execute('SELECT * FROM notification').fetchall())
        self.assertEqual(self.gap(2)['attempts'],0)

    def test_submission_guard_and_pause(self):
        self.seed(batch.RETURNS)
        req, = self.running().values()
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        with (patch.object(dispatch.time,'time',return_value=self.now),
              patch.object(dispatch,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(dispatch,'held',return_value=True) as held,
              patch.object(dispatch,'release'),patch.object(dispatch,'poll_remote_until',return_value=None) as send):
            with self.db:
                self.db.execute("INSERT INTO automatic_pause VALUES('rpa_D','db',?,'1281153270')",
                                (req['scope']['table'],))
            dispatch.run_flight(self.db,None,flight,automatic=True)
            self.assertEqual(held.call_args.kwargs['rolling'],req['shopee_batch'])
            send.assert_not_called()
        self.assertFalse(self.running())

    def test_login_limits_cover_whole_window(self):
        self.seed()
        for i in range(3):
            req, = self.running().values()
            self.assertEqual(req['h_owner']['ordinary'],3-i)
            self.finish(req,status='blocked',started=False,access_failure='login')
            self.now+=1801
        self.assertFalse(self.running())
        self.assertEqual(self.db.execute("SELECT count(*) FROM gap WHERE state='blocked'").fetchone()[0],30)
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],1)

    def test_video_uses_one_desktop_and_does_not_block_independent_live(self):
        job='voyage:tiktok_vn_live_video_detail'
        for i in (1,2):
            self.add(i,'rpa_D',job,account_id=int(slots.D_VN_ADS[0]),account_name=slots.D_VN_ADS[1],
                     period=(self.start.date()-timedelta(days=i)).isoformat())
            previous=dict(d_exclusive=True,result=dict(status='wait',started=False,reason_code='desktop_lock_busy'))
            with self.db:
                self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                                (f'old{i}',self.gap(i)['id'],'execute',json.dumps(previous),self.now-1000))
        self.add(40,'rpa_D',fixtures.JOBS[0],account_id=fixtures.SELLER[0],account_name=fixtures.SELLER[1])
        active=self.running()
        self.assertEqual({req['d_collection'] for req in active.values()},{'ads_desktop','vn_background'})
        self.assertEqual(len(self.running()),2)
        video=next(req for req in active.values() if req['d_collection']=='ads_desktop')
        self.assertNotIn('d_exclusive',video)
        text=unknown_agent.remote_instruction(video)
        self.assertIn('--owned-vn-ads-tab',text)
        self.assertIn('collector_process_lock',text)
        self.assertIn('ensure_store',text)
        self.assertNotIn('ziniao_browser_sync.py',text)
        self.assertIsNone(slots.d_mode(dict(video,previous=dict(d_isolation_failed=True))))
        self.assertIsNone(slots.d_mode(dict(video,scope=dict(video['scope'],account_id=7))))
        self.assertIsNone(slots.d_mode(dict(video,phase='repair')))
        self.assertFalse(slots.d_compatible(dict(video,d_collection=None),active[40],{}))
        self.assertFalse(slots.d_compatible(video,active[40],{'audit_needed':True}))

    def test_d_creator_review_only_for_verified_original_route(self):
        self.add(1,'rpa_D','five_rpa:tiktok_creator',account_id=-2,account_name='WIS.VN')
        req=self.running()[1]
        req.update(automatic_report_day='2026-12-17',previous={'confirmed_defect':True,
                   'd_collection':'vn_desktop','result':{'reason_code':'collector_defect'}})
        req['scope'].update(ledger_id=494981,business_day='2026-12-17')
        self.assertTrue(h_owner.creator_lock_review(req))
        for change in (dict(previous={}),dict(phase='audit'),dict(h_owner={'repairs':0}),
                       dict(scope=dict(req['scope'],account_name='US')),dict(d_batch={'rolling':True})):
            self.assertFalse(h_owner.creator_lock_review(dict(req,**change)))
        trial=dict(req,creator_lock_review=True,d_exclusive=True,phase='repair',h_parallel=False)
        text=unknown_agent.remote_instruction(trial)
        self.assertIn('ExitStack',text)
        blocked=dict(trial,previous=dict(req['previous'],result=dict(
            reason_code='collector_defect',external_blocker=True)))
        self.assertIn('activate_creator_tab',unknown_agent.remote_instruction(blocked))
        self.assertNotIn('ExitStack',unknown_agent.remote_instruction(blocked))
        self.assertNotIn('ExitStack',unknown_agent.remote_instruction(req))

    def test_one_desktop_with_independent_background(self):
        self.seed()
        self.add(40,'rpa_D',fixtures.JOBS[0],account_id=fixtures.SELLER[0],account_name=fixtures.SELLER[1])
        self.assertEqual({req['d_collection'] for req in self.running().values()},
                         {'shopee_desktop','vn_background'})

    def test_settlement_lock_review_does_not_expand_the_batch(self):
        self.seed()
        req,=self.running().values()
        spec=dict(req['shopee_batch'],start='2026-11-17',end='2026-12-16',
                  members={**{str(i):i for i in range(1,30)},'13682':10917})
        req=dict(req,automatic_report_day='2026-12-17',phase='repair',shopee_batch=spec,
                 previous={'result':{'ref':'34b2ddc58b464773adbe401f3ab91328'}},
                 d_exclusive=True,scope=dict(req['scope'],ledger_id=10917))
        req.pop('h_parallel',None)
        req.pop('d_collection',None)
        self.assertTrue(h_owner.settlement_lock_review(req))
        self.assertIn('假提交',unknown_agent.remote_instruction(req))
        installed=dict(req,phase='execute',previous=dict(result=dict(
            change_id='sha256:cc9d4b38809d8dc9f4b06a2627b6f7bc78735e6e86918500520167afb09fcff0')))
        self.assertIn('--owned-window 2026-11-17 2026-12-16',unknown_agent.remote_instruction(installed))
        for delta in [dict(phase='audit'),dict(previous={}),dict(automatic_report_day='2026-12-18'),
                      dict(h_owner={'ordinary':0}),dict(shopee_batch=dict(spec,start='2026-11-18'))]:
            self.assertFalse(h_owner.installed_settlement_window(dict(installed,**delta)))
        granted=dict(req,previous={'result':{'ref':'5815ce3ed3bc4130b0c9cdc2e16a43ef'}})
        self.assertIn('下载完就让出桌面',unknown_agent.remote_instruction(granted))
        self.assertNotIn('下载完就让出桌面',unknown_agent.remote_instruction(req))
        candidate=dict(req,previous=dict(
            source_turn=dict(peer='rpa_D',session_id='45929fc9-4801-4cf1-b326-50f8c2fb6b56',turns=8),
            result=dict(ref='7a324f8d469d4f82ae7088f0914b24fe',started=False,production_unchanged=True,
                        original_run_id='20261217_132002_777159',
                        candidate_sha256='f3dab6c699ef444616bda0f8e7264cc9d00ce8e8d31cb329389e6d056a9aebf6')))
        self.assertIn('自建页',unknown_agent.remote_instruction(candidate))
        self.assertIn('下载完就让出桌面',unknown_agent.remote_instruction(candidate))
        candidate['previous']['result']['reason_code']='browser_cleanup_deadline_unverified'
        self.assertIn('visit_page',unknown_agent.remote_instruction(candidate))
        candidate['previous']['result']['started']=True
        self.assertFalse(h_owner.settlement_lock_review(candidate))
        self.assertFalse(h_owner.settlement_lock_review(dict(granted,scope=dict(req['scope'],account_id=7))))
        for delta in [dict(phase='audit'),dict(automatic_report_day='2026-12-18'),dict(previous={}),
                      dict(h_owner={'repairs':0}),dict(scope=dict(req['scope'],account_id=7)),
                      dict(shopee_batch=dict(spec,end='2026-12-15'))]:
            self.assertFalse(h_owner.settlement_lock_review(dict(req,**delta)))

    def test_repeat_report_and_foreign_account(self):
        self.seed()
        self.add(31,'rpa_D',batch.SETTLEMENT,account_id=7,account_name='other',period='2026-12-12')
        req, = self.running().values()
        self.assertEqual(len(req['shopee_batch']['members']),30)
        self.finish(req,**self.success(req))
        self.assertEqual(self.gap(31)['attempts'],0)
        self.assertNotIn('shopee_batch',self.running()[31])

    def test_repair_keeps_whole_window(self):
        self.seed()
        req, = self.running().values()
        self.finish(req,status='blocked',started=False,needs_repair=True,reason_code='collector_defect')
        retry, = self.running().values()
        self.assertEqual(retry['phase'],'repair')
        self.assertEqual(retry['shopee_batch'],req['shopee_batch'])
        self.assertNotIn('h_parallel',retry)
        self.assertIn('只启动一次',unknown_agent.remote_instruction(retry))
