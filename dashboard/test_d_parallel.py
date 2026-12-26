"""Exercise real D job codes in a private queue, never send a production job."""
import json
from itertools import combinations
import unittest
from unittest.mock import patch

import h_dispatch_slots as slots
import test_dk_owner as fixtures
import unknown_agent as agent
import unknown_dispatch as dispatch


LIVE = 'voyage:tiktok_vn_live_dashboard_'
SELLER = (7495805375576902554, 'WIS.VN')
SHOPEE = (1281153270, 'VN')
JOBS = [LIVE+'key_metrics', LIVE+'traffic_source', LIVE+'5min_trend',
        'voyage:tiktok_vn_finance_transactions', 'voyage:shopee_vn_affiliate_orders']


class DProductionRoutes(unittest.TestCase):
    setUp = fixtures.DKOwner.setUp
    enqueue = fixtures.DKOwner.enqueue
    add = fixtures.DKOwner.add
    gap = fixtures.DKOwner.gap
    finish = fixtures.DKOwner.finish

    def submit(self,i,job,account,previous=None):
        self.add(i,'rpa_D',job,account_id=int(account[0]),account_name=account[1])
        if previous:
            with self.db:
                self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                                (f'old{i}',self.gap(i)['id'],'execute',json.dumps(previous),self.now-1000))

    def running(self):
        self.enqueue()
        reqs=[json.loads(f['receipt'])['req'] for f in slots.reservations(self.db,'rpa_D')]
        return {r['scope']['ledger_id']:r for r in reqs}

    def test_half_hour_poll_never_dispatches_but_ended_daily_and_creator_remain(self):
        for i in range(1,5):
            self.submit(i,JOBS[2],SELLER)
        self.submit(5,'five_rpa:tiktok_creator',(-2,'WIS.VN'))
        with self.db:
            self.db.execute("UPDATE gap SET payload=json_remove(payload,'$.job_code') WHERE ledger=1")
            self.db.execute("UPDATE gap SET payload=json_set(payload,'$.period_type','minute') WHERE ledger=2")
            self.db.execute("""UPDATE gap SET tbl='d_root_project_voyager_db.'||tbl,
                payload=json_set(payload,'$.job_code','OverseasTiktokVnLiveTrendPollingCollector') WHERE ledger=3""")
        self.assertEqual([r[0] for r in self.db.execute('SELECT ledger FROM eligible_gap ORDER BY ledger')],[4,5])
        self.assertEqual(self.db.execute('SELECT count(*) FROM gap').fetchone()[0],5)
        msg=agent.remote_instruction(self.running()[4])
        self.assertIn('禁止调用 --live',msg)
        self.assertIn('已结束场次',msg)

    def archive_gap(self,i,refund=False,**kwargs):
        job='voyage:shopee_vn_return_refund' if refund else JOBS[4]
        self.add(i,'rpa_D',job,account_id=SHOPEE[0],account_name=SHOPEE[1],
                 reason='refresh_failed:RuntimeError',**kwargs)

    def test_distinct_archive_reports_with_one_desktop_and_no_duplicate(self):
        self.archive_gap(1)
        self.archive_gap(2,refund=True)
        self.archive_gap(3,period='2026-10-02')
        self.submit(4,JOBS[3],SELLER)
        self.submit(5,'voyage:tiktok_vn_live_gmv_max_campaign',slots.D_VN_ADS)
        active=self.running()
        self.assertEqual({i:r['d_collection'] for i,r in active.items()},
                         {1:'shopee_archive',2:'shopee_archive',4:'vn_desktop'})
        self.assertEqual(self.running(),active)
        for i in (1,2):
            msg=agent.remote_instruction(active[i])
            self.assertIn('只补报本单',msg)
            self.assertIn('禁止启动浏览器',msg)
            self.assertNotIn('本单预留唯一桌面名额',msg)
            self.assertNotIn('shopee_affiliate_backfill.py',msg)
        with (patch.object(dispatch.time,'time',return_value=self.now),
              patch.object(dispatch,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(dispatch,'held',return_value=True) as held,
              patch.object(dispatch,'poll_remote_until',return_value=None) as send):
            for flight in slots.reservations(self.db,'rpa_D'):
                dispatch.run_flight(self.db,None,flight,automatic=True)
                self.assertEqual(len(held.call_args.kwargs['h_peers']),2)
            self.assertEqual(send.call_count,3)

    def test_archive_miss_requires_a_new_checked_desktop_turn(self):
        self.archive_gap(1)
        req=self.running()[1]
        self.assertEqual(req['d_collection'],'shopee_archive')
        self.finish(req,status='wait',started=False,observation_only=True,
                    production_unchanged=True,reason_code='archive_unavailable')
        self.assertEqual(self.gap(1)['attempts'],0)
        self.assertFalse(self.running())
        self.now=self.gap(1)['due']+1
        retry=self.running()[1]
        self.assertEqual(retry['d_collection'],'shopee_desktop')
        self.assertNotEqual(req['ref'],retry['ref'])
        self.assertIn('shopee_affiliate_backfill.py',agent.remote_instruction(retry))

    def test_old_shopee_request_cannot_change_to_archive_mid_run(self):
        self.submit(1,JOBS[4],SHOPEE)
        self.assertEqual(self.running()[1]['d_collection'],'shopee_desktop')
        self.archive_gap(2,refund=True)
        self.assertEqual(set(self.running()),{1})
        self.finish(self.running()[1],status='empty',started=True,terminal=True)
        self.assertEqual(self.running()[2]['d_collection'],'shopee_archive')

    def test_archive_reservation_is_scoped_and_wait_does_not_enable_browser(self):
        self.archive_gap(1,refund=True)
        req=self.running()[1]
        self.assertIn('--route shopee_vn_return_refund ',agent.remote_instruction(req))
        for scope in (dict(account_name='other'),dict(account_id=1),dict(table='other.'+req['scope']['table'])):
            self.assertIsNone(slots.d_mode(dict(req,scope=dict(req['scope'],**scope))))
        self.assertIsNone(slots.d_mode(dict(req,phase='repair')))
        self.assertIsNone(slots.d_mode(dict(req,source='rpa_K')))
        self.assertNotIn('availability_report.py',agent.remote_instruction(dict(req,phase='audit',original_ref='old')))
        self.finish(req,status='wait',started=False,observation_only=True,
                    reason_code='archive_unavailable')
        self.now=self.gap(1)['due']+1
        self.assertEqual(self.running()[1]['d_collection'],'shopee_archive')

    def test_shopee_verify_committed_archive_before_browser_export(self):
        for i,job in enumerate((JOBS[4], 'voyage:shopee_vn_return_refund',
                                'voyage:shopee_vn_sales_orders'),1):
            self.submit(i,job,SHOPEE)
            req=self.running()[i]
            self.assertEqual(req['d_collection'],'shopee_desktop')
            text=agent.remote_instruction(req)
            if i<3:
                self.assertIn('先只读核对批量归档',text)
                self.assertIn('逐一核对业务键',text)
                self.assertIn('禁止重复导入',text)
                self.assertIn('只补报本单',text)
                self.assertIn('原桌面锁',text)
                self.assertEqual('shopee_affiliate_backfill.py' in text,i==1)
            else:
                self.assertNotIn('先只读核对批量归档',text)
            self.finish(req,status='empty',started=True,terminal=True)

    def test_next_desktop_only_waits_for_desktop_background_can_refill(self):
        self.submit(1,JOBS[4],SHOPEE)
        desktop=self.running()[1]
        self.submit(2,'voyage:shopee_vn_return_refund',SHOPEE,
                    dict(d_exclusive=True,result=dict(status='wait',started=False,needs_exclusive=True)))
        self.submit(3,JOBS[0],SELLER)
        self.submit(4,'voyage:tiktok_us_target_invitation',slots.D_US_SELLER)
        self.assertEqual(set(self.running()),{1,3,4})
        self.finish(desktop,status='empty',started=True,terminal=True)
        next_jobs=self.running()
        self.assertEqual(set(next_jobs),{2,3,4})
        self.assertEqual(next_jobs[2]['d_collection'],'shopee_desktop')
        self.assertNotIn('shopee_affiliate_backfill.py',agent.remote_instruction(next_jobs[2]))

    def test_vn_desktop_shares_vn_profile_but_not_us_background(self):
        self.submit(1,'five_rpa:tiktok_creator',(-2,'WIS.VN'))
        self.running()
        self.submit(2,JOBS[1],SELLER)
        self.submit(3,'voyage:tiktok_us_target_invitation',slots.D_US_SELLER)
        self.submit(4,JOBS[4],SHOPEE)
        self.assertEqual(set(self.running()),{1,3})

    def test_old_slot_is_only_a_preference_for_finished_independent_wait(self):
        self.submit(1,JOBS[4],SHOPEE)
        self.running()
        self.submit(2,JOBS[1],SELLER,dict(d_collection='vn_background',d_slot='rpa_D',
                    source_turn=dict(peer='rpa_D',session_id='prior-vn',turns=1),
                    result=dict(status='wait',started=False,observation_only=True)))
        active=self.running()
        self.assertEqual(set(active),{1,2})
        self.assertEqual(agent.owner_turn(active[2],'rpa_D')['session_id'],'prior-vn')
        self.assertEqual(self.running(),active)

    def test_a_busy_desktop_does_not_turn_into_a_machine_wide_hold(self):
        self.submit(1,JOBS[4],SHOPEE)
        first=self.running()[1]
        self.assertIn('desktop_lock_busy',agent.remote_instruction(first))
        self.finish(first,status='wait',started=False,needs_exclusive=True,observation_only=True,
                    reason_code='desktop_lock_busy')
        self.submit(2,JOBS[0],SELLER)
        background=self.running()[2]
        self.assertIn('本入口不取桌面锁',agent.remote_instruction(background))
        fixtures.mark_running(self.db,self.gap(2)['id'],self.now)
        self.now=self.gap(1)['due']+1
        self.assertEqual(set(self.running()),{1,2})
        self.assertEqual(self.gap(1)['attempts'],0)

    def test_read_only_status_check_does_not_take_the_desktop_or_collection_slot(self):
        self.submit(1,'voyage:shopee_vn_sales_orders',SHOPEE)
        old=agent.request(self.rows[1],'delivery_audit','prior',{})
        old.update(h_owner={'read_only':True},h_parallel=True)
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=1")
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',
                            ('prior',self.gap(1)['id'],'rpa_D',self.rows[1]['table_name'],'delivery_audit',
                             json.dumps(dict(req=old)),self.now))
        self.submit(2,JOBS[0],SELLER)
        self.submit(3,'voyage:tiktok_us_target_invitation',slots.D_US_SELLER)
        self.submit(4,JOBS[4],SHOPEE)
        self.submit(5,'voyage:shopee_vn_return_refund',SHOPEE)
        self.assertEqual(set(self.running()),{1,2,3,4})

    def test_close_owned_pages_last_for_d_writes_only(self):
        self.submit(1,JOBS[1],SELLER)
        req=self.running()[1]
        repair=dict(req,phase='repair',h_parallel=False,previous={'d_collection':'vn_background'})
        for job in (req,repair):
            text=agent.remote_instruction(job)
            self.assertIn('先入库、核验并上报',text)
            self.assertIn('最后只关闭本单自建页面',text)
            self.assertIn('清理异常只记本地',text)
            self.assertIn('不得改写业务结果或重放',text)
        audit=agent.remote_instruction(dict(req,phase='audit',original_ref='old'))
        self.assertNotIn('先入库、核验并上报',audit)

    def test_installed_routes_take_two_background_slots_and_only_one_desktop(self):
        self.assertEqual(len(slots.machine_slots('rpa_D')),5)
        self.assertEqual(slots.D_COLLECTION_LIMIT,3)
        jobs=[(JOBS[1],SELLER),(JOBS[0],SELLER),(JOBS[4],SHOPEE),
              ('voyage:tiktok_us_target_invitation',slots.D_US_SELLER),
              ('voyage:tiktok_vn_live_gmv_max_campaign',slots.D_VN_ADS),(JOBS[3],SELLER)]
        for i,(job,account) in enumerate(jobs,1):
            self.add(i,'rpa_D',job,account_id=int(account[0]),account_name=account[1])
        self.assertEqual(len(self.enqueue()),3)
        active=[json.loads(row['receipt'])['req'] for row in slots.reservations(self.db,'rpa_D')]
        instructions={req['scope']['ledger_id']:agent.remote_instruction(req) for req in active}
        self.assertEqual(set(instructions),{1,3,4})
        self.assertIn('scripts.d_live_backfill',instructions[1])
        self.assertIn('shopee_affiliate_backfill.py',instructions[3])
        self.assertIn('scripts.d_invitation_backfill',instructions[4])
        with self.db:
            self.db.execute("DELETE FROM dispatch WHERE machine='rpa_D#2'")
        self.assertEqual(self.enqueue()['rpa_D#2'],self.rows[5]['table_name'])

    @patch.object(dispatch.cd_direct,'catalog_enabled',return_value=False)
    def test_even_four_distinct_legacy_platforms_cannot_launch_four_collectors(self,_legacy):
        for i,job in enumerate(('five_rpa:tiktok_creator','voyage:shopee_vn_sales_orders',
                                'voyage:amazon_us_orders','voyage:temu_product_sales_management'),1):
            self.add(i,'rpa_D',job)
        self.assertEqual(len(self.enqueue()),3)
        self.assertEqual(len(self.enqueue()),3)


class DParallel(unittest.TestCase):
    enqueue = fixtures.DKOwner.enqueue
    add = fixtures.DKOwner.add
    gap = fixtures.DKOwner.gap
    finish = fixtures.DKOwner.finish

    def setUp(self):
        fixtures.DKOwner.setUp(self)
        self.enterContext(patch.object(slots,'D_COLLECTION_LIMIT',5))
        self.enterContext(patch.dict(slots.D_PATHS,{JOBS[3]:(slots.D_VN_SELLER,'vn_background')}))
        self.enterContext(patch.object(slots,'D_ISOLATED',frozenset(JOBS+['voyage:shopee_vn_return_refund'])))
        self.enterContext(patch.object(slots,'D_SAME_PROFILE_PAIRS',
                                      frozenset(map(frozenset,combinations(JOBS[:4],2)))))

    def seed(self, i, job, account=SELLER, previous=None):
        self.add(i,'rpa_D',job,account_id=account[0],account_name=account[1])
        if previous is not None:
            with self.db:
                self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                                (f'old{i}',self.gap(i)['id'],'execute',json.dumps(previous),self.now-1000))

    def active(self):
        return {r['machine']:json.loads(r['receipt'])['req'] for r in slots.reservations(self.db,'rpa_D')}

    def test_real_five_routes_same_shop_cannot_take_same_table_twice(self):
        # This uses simulated per-pair isolation approvals, not live browser permissions.
        for i,job in enumerate(JOBS,1):
            self.seed(i,job,SHOPEE if i==5 else SELLER,
                      dict(d_exclusive=True,d_slot='rpa_D',result=dict(status='wait',started=False),
                           source_turn=dict(peer='rpa_D',session_id=f's{i}',turns=1)))
        self.seed(6,JOBS[0])
        self.seed(7,'voyage:shopee_vn_return_refund',SHOPEE)
        self.enqueue()
        first=self.active()
        self.assertEqual(len(first),5)
        self.assertEqual({req['scope']['ledger_id'] for req in first.values()},set(range(1,6)))
        for req in first.values():
            self.assertTrue(req['h_parallel'])
            self.assertFalse(req.get('d_exclusive'))
            self.assertEqual(agent.owner_turn(req,'rpa_D')['session_id'],f"s{req['scope']['ledger_id']}")
        self.enqueue()
        self.assertEqual(self.active(),first)
        with (patch.object(dispatch.time,'time',return_value=self.now),
              patch.object(dispatch,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(dispatch,'held',return_value=True) as held,
              patch.object(dispatch,'poll_remote_until',return_value=None) as send):
            for flight in slots.reservations(self.db,'rpa_D'):
                dispatch.run_flight(self.db,None,flight,automatic=True)
                self.assertEqual(len(held.call_args.kwargs['h_peers']),4)
            self.assertEqual(send.call_count,5)

    def test_unverified_account_no_relaxation_or_old_protocol_mixing(self):
        self.seed(1,JOBS[0])
        self.seed(2,JOBS[1],(1,'WIS.VN'))
        self.seed(3,JOBS[2],(SELLER[0],'Unknown'))
        self.seed(4,'five_rpa:tiktok_creator',(-2,'WIS.VN'))
        self.assertEqual(len(self.enqueue()),1)
        row=slots.reservations(self.db,'rpa_D')[0]
        packet=json.loads(row['receipt'])
        self.assertTrue(packet['req'].pop('d_collection',None))
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        self.seed(5,JOBS[1])
        self.assertEqual(len(self.enqueue()),1)

    def test_repair_and_same_session_remain_exclusive(self):
        shared=dict(source_turn=dict(peer='rpa_D',session_id='one',turns=1))
        self.seed(1,JOBS[0],previous=shared)
        self.seed(2,JOBS[1],previous=shared)
        self.assertEqual(len(self.enqueue()),1)
        req=next(iter(self.active().values()))
        self.finish(req,status='blocked',started=False,needs_repair=True)
        self.now=self.gap(1)['due']+1
        exclusive,background=dispatch.d_due_groups(self.db,self.now,True)
        self.assertIn(self.gap(1)['id'],exclusive)
        self.assertNotIn(self.gap(1)['id'],background)
        self.enqueue()
        self.assertEqual([r['phase'] for r in self.active().values()],['repair'])
        self.assertNotIn('d_collection',next(iter(self.active().values())))
        self.assertIn('后台采集转入原单独占修复', agent.remote_instruction(next(iter(self.active().values()))))

    def test_d_repeated_repair_without_write_yields_the_slot(self):
        self.seed(1,JOBS[0])
        self.enqueue()
        first=next(iter(self.active().values()))
        self.finish(first,status='blocked',started=False,needs_repair=True)
        self.now=self.gap(1)['due']+1
        self.enqueue()
        repair=next(iter(self.active().values()))
        self.assertEqual(repair['phase'],'repair')
        self.finish(repair,status='blocked',started=False,needs_repair=True,repair_used=False)
        self.assertGreaterEqual(self.gap(1)['due'],self.now+1800)
        self.assertEqual(self.gap(1)['attempts'],0)
        self.seed(2,JOBS[1])
        self.enqueue()
        self.assertEqual(next(iter(self.active().values()))['scope']['ledger_id'],2)

    def test_isolation_denial_cannot_reuse_permission(self):
        self.seed(1,JOBS[0])
        self.enqueue()
        req=next(iter(self.active().values()))
        self.finish(req,status='wait',observation_only=True,started=False,needs_exclusive=True)
        self.now=self.gap(1)['due']+1
        self.enqueue()
        retry=next(iter(self.active().values()))
        self.assertNotIn('d_collection',retry)
        self.assertTrue(retry['d_exclusive'])
        self.assertEqual(self.gap(1)['attempts'],0)

    def test_older_exclusive_work_gets_a_turn_after_a_batch(self):
        self.seed(1,JOBS[0])
        self.seed(2,JOBS[1])
        self.seed(3,'five_rpa:tiktok_creator',(-2,'WIS.VN'),dict(d_exclusive=True))
        self.enqueue()
        first=self.active()
        self.assertEqual({req['scope']['ledger_id'] for req in first.values()},{1,2})
        self.finish(next(iter(first.values())),status='empty',started=True,terminal=True)
        self.seed(4,JOBS[2])
        self.assertEqual(len(self.enqueue()),1)
        self.finish(next(iter(self.active().values())),status='empty',started=True,terminal=True)
        self.enqueue()
        self.assertEqual([req['scope']['ledger_id'] for req in self.active().values()],[3])

    def test_no_grant_for_a_different_database_or_forged_mode(self):
        self.seed(1,JOBS[0])
        self.enqueue()
        req=next(iter(self.active().values()))
        row=dict(req['scope'],table='other.'+req['scope']['table'])
        self.assertIsNone(slots.d_route(row))
        row=dict(req['scope'],job_code=JOBS[1],ledger_id=2,table=slots.D_GROUPS[JOBS[1]][1][0])
        forged=dict(req,ref='bad',scope=row,d_collection='shopee_desktop')
        peer=slots.reservations(self.db,'rpa_D')[0]
        self.assertIsNone(slots.peer_scope(peer,forged))
        self.assertTrue(slots.peer_scope(peer,dict(forged,d_collection='vn_background')))
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=json_set(receipt,'$.audit_needed',1)")
        self.assertIsNone(slots.choose(self.db,dict(req,ref='new',scope=row)))

    def test_us_profile_requires_exact_identity(self):
        job='voyage:tiktok_us_target_invitation'
        with patch.object(slots,'D_ISOLATED',slots.D_ISOLATED | {job}):
            self.seed(1,JOBS[4],SHOPEE)
            self.seed(2,job,SELLER)
            self.seed(3,job,(7495333522684546038,'WIS US Store'))
            self.enqueue()
            self.assertEqual({req['scope']['ledger_id'] for req in self.active().values()},{1,3})

    def test_shared_cookies_block_only_same_profile_even_when_tables_differ(self):
        job='voyage:tiktok_us_target_invitation'
        with patch.object(slots,'D_ISOLATED',slots.D_ISOLATED | {job}), \
                patch.object(slots,'D_SAME_PROFILE_PAIRS',frozenset()):
            self.seed(1,JOBS[0],previous=dict(d_exclusive=True,d_slot='rpa_D'))
            self.seed(2,JOBS[1])
            self.seed(3,job,(7495333522684546038,'WIS US Store'))
            self.seed(4,JOBS[4],SHOPEE)
            self.seed(5,'voyage:shopee_vn_return_refund',SHOPEE)
            self.enqueue()
            self.assertEqual({req['scope']['ledger_id'] for req in self.active().values()},{1,3,4})

    def test_live_route_instructions_are_not_used_for_audit_or_repair(self):
        job='voyage:tiktok_us_target_invitation'
        with patch.object(slots,'D_ISOLATED',slots.D_ISOLATED | {job}):
            self.seed(1,job,(7495333522684546038,'WIS US Store'))
            self.enqueue()
            req=next(iter(self.active().values()))
            prompt=agent.remote_instruction(req)
            self.assertIn('scripts.d_invitation_backfill',prompt)
            self.assertIn('--check',prompt)
            self.assertIn('禁止删除已有记录',prompt)
            self.assertNotIn('scripts.d_invitation_backfill',agent.remote_instruction(
                dict(req,phase='audit',original_ref='old')))
            self.assertNotIn('scripts.d_invitation_backfill',agent.remote_instruction(
                dict(req,phase='repair',h_parallel=False)))

    def test_us_invitation_requires_full_window_before_capture_only(self):
        self.seed(1,'voyage:tiktok_us_target_invitation',(7495333522684546038,'WIS US Store'))
        self.enqueue()
        req=next(iter(self.active().values()))
        for phase in ('execute','repair'):
            prompt=agent.remote_instruction(dict(req,phase=phase,h_parallel=phase=='execute'))
            self.assertIn('至少连续 2100 秒',prompt)
            self.assertIn('--check 和持原锁启动采集前均要重算',prompt)
            self.assertNotIn('不预判未来排期',prompt)
        audit=agent.remote_instruction(dict(req,phase='audit',original_ref='old'))
        self.assertNotIn('至少连续 2100 秒',audit)
        other=dict(req,scope=dict(req['scope'],job_code=JOBS[0]),d_collection='vn_background')
        self.assertNotIn('至少连续 2100 秒',agent.remote_instruction(other))

    def test_no_profile_recovery_while_even_one_background_task_is_active(self):
        self.seed(1,JOBS[1])
        self.enqueue()
        with patch.object(dispatch.wis_vn_profile,'pending',return_value=['unexpected']):
            self.assertEqual(dispatch.wis_vn_profile.candidates(self.db,self.now),[])
