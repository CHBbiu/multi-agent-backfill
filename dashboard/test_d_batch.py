import unittest
from datetime import timedelta

import d_batch
import h_owner
import unknown_agent
from test_d_parallel import DProductionRoutes as _Fixture


class RangeTests(unittest.TestCase):
    setUp = _Fixture.setUp
    add = _Fixture.add
    finish = _Fixture.finish
    running = _Fixture.running
    enqueue = _Fixture.enqueue
    gap = _Fixture.gap

    def seed(self, days=(1,2,3), offset=0, account=(7495805375576902554,'WIS.VN'),
             job='voyage:tiktok_vn_finance_transactions'):
        for i,day in enumerate(days,offset+1):
            self.add(i,'rpa_D',job,account_id=account[0],account_name=account[1],
                     period=(self.start.date()-timedelta(days=day)).isoformat())

    def test_multiday_success_once(self):
        self.seed()
        req, = self.running().values()
        b=req['d_batch']
        self.assertEqual((b['start'],b['end']),('2026-12-10','2026-12-12'))
        self.assertIn('一次采集',unknown_agent.remote_instruction(req))
        self.assertEqual(req['d_collection'],'vn_desktop')
        success=dict(status='completed',terminal=True,started=True,task_completed=True,run_id=24,
                     window_start=b['start'],window_end=b['end'])
        self.finish(req,**success)
        self.finish(req,**success)
        self.assertFalse(self.running())
        notice, = self.db.execute('select body from notification')
        self.assertIn('3 天采集任务已正常跑完',notice[0])
        self.assertNotIn('Shopee',notice[0])

    def test_approved_archive_matches_only_one_exclusive_repair(self):
        self.seed()
        req, = self.running().values()
        req.update(phase='repair',d_exclusive=True,automatic_report_day='2026-12-17')
        req.pop('d_collection',None)
        req['scope'].update(ledger_id=467456,business_day='2026-12-14')
        req['d_batch'].update(start='2026-12-14',end='2026-12-16',
                              members={'1':467456,'2':481568,'3':496683})
        prompt = unknown_agent.remote_instruction(req)
        self.assertIn('三日整批归档导入入口',prompt)
        self.assertIn('禁止重放',prompt)
        self.assertIn('task_completed=true',prompt)
        self.assertNotIn('--start-date',prompt)
        again=dict(req,phase='execute',previous={'repair_rounds':2},h_owner={'repairs':0,'ordinary':3})
        self.assertIn('仅复用已部署',unknown_agent.remote_instruction(again))
        self.assertIn('scripts/import_tiktok_vn_finance_batch_20261214.py',unknown_agent.remote_instruction(again))
        self.assertIn('不持任何业务锁',unknown_agent.remote_instruction(again))
        self.assertNotIn('用户本次明确授权',unknown_agent.remote_instruction(again))
        for change in (dict(phase='audit'),dict(phase='execute'),dict(d_exclusive=False),
                       dict(automatic_report_day='2026-12-18'),dict(h_owner={'repairs':0}),
                       dict(h_owner={'repairs':1,'repair_paused':True}),
                       dict(scope=dict(req['scope'],account_id=1)),
                       dict(d_batch=dict(req['d_batch'],members={'1':467456,'2':481568})),
                       dict(d_batch=dict(req['d_batch'],end='2026-12-17'))):
            self.assertFalse(h_owner.vn_finance_archive(dict(req,**change)))

    def test_wait_then_retry(self):
        self.seed()
        req, = self.running().values()
        self.finish(req,status='wait',started=False,observation_only=True)
        self.assertFalse(self.running())
        self.now += 1801
        retry, = self.running().values()
        self.assertEqual(retry['d_batch'],req['d_batch'])
        self.assertEqual(retry['h_owner']['ordinary'],3)
        self.finish(retry,status='blocked',started=False,access_failure='login')
        self.now += 1801
        again, = self.running().values()
        self.assertEqual(again['h_owner']['ordinary'],2)
        self.assertEqual(again['d_batch'],req['d_batch'])

    def test_two_window_yields_admit_only_exclusive_finance_review(self):
        from unittest.mock import patch
        import unknown_dispatch as d
        import timeout_queue as tq
        import task_budget as clock
        self.start+=timedelta(days=5)
        self.now+=5*86400
        for day,id_ in enumerate((481568,496683,511687),15):
            self.add(id_,'rpa_D','voyage:tiktok_vn_finance_transactions',
                     account_id=7495805375576902554,account_name='WIS.VN',period=f'2026-12-{day}')
        for _ in range(2):
            req,=self.running().values()
            self.finish(req,ref=req['ref'],status='wait',started=False,observation_only=True,
                        reason_code='insufficient_schedule_window')
            self.now+=1900
        ids=[r[0] for r in self.db.execute('select id from gap')]
        with self.db:
            # Test a resource recheck before the one final deadline. A genuine
            # timeout no longer authorizes the finance review or a second round.
            start=self.now-900
            clock._record(self.db,ids,start,'running')
            self.db.execute("UPDATE gap SET state='timed_out'")
            self.db.executemany("""INSERT INTO timeout_queue
                (gap_id,first_start,round_start,until_at,next_check,status,detail,original,updated)
                VALUES(?,?,?,?,?,'waiting','',?,?)""",
                [(gid,start,start,start+clock.MAX_AGE,self.now,req['ref'],self.now) for gid in ids])
        clock.sweep(self.db,self.now)
        def answer(req,p,save):
            check=req['timeout_check']
            return dict(ref=req['ref'],original_ref=check['original_ref'],source='rpa_D',targets=check['targets'],
                        original_ended=True,no_inflight=True,permission_ok=True,started=False,status='wait',
                        reason_code='timeout_recovery_unconfirmed',resources_free=False,unblocked=False,
                        evidence='业务锁空闲，缺少持锁上限')
        def reject(req,p,save):
            return dict(answer(req,p,save),no_inflight=False)
        with (patch.object(d,'one',return_value=None),patch.object(d,'remote_poll',side_effect=reject),
              patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),patch.object(d.time,'time',return_value=self.now)):
            tq.work(self.db,None,'rpa_D',d)
        self.assertFalse(self.running())
        self.now+=1
        with self.db as db:
            db.execute('UPDATE timeout_queue SET next_check=?',(self.now,))
        with (patch.object(d,'one',return_value=None),patch.object(d,'remote_poll',side_effect=answer),
              patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),patch.object(d.time,'time',return_value=self.now)):
            tq.work(self.db,None,'rpa_D',d)
        # A different read-only probe cannot take the handoff slot between
        # accepting the technical review and reserving the source.
        with self.db as db:
            db.execute("insert into timeout_probe values('rpa_D','another','{}',?)",(self.now,))
        self.assertFalse(self.running())
        with self.db as db:
            db.execute("delete from timeout_probe where source='rpa_D'")
        review,=self.running().values()
        self.assertEqual(review['phase'],'repair')
        self.assertTrue(review['d_exclusive'])
        self.assertFalse(review.get('h_parallel'))
        self.assertEqual(review['d_batch']['members'],req['d_batch']['members'])
        self.assertIn('专项排查',unknown_agent.remote_instruction(review))
        self.assertEqual(self.db.execute('select sum(attempts) from gap').fetchone()[0],0)
        self.finish(review,ref=review['ref'],status='blocked',started=False,needs_repair=True,
                    reason_code='collector_defect',production_unchanged=True,deployed=False,
                    repair_used=True,change_id='768654f3006e10c32a2aa456aac6367595c6fa5fbed0826f0e8da22ebd7912ea',
                    candidate_directory='var/finance_repair_e30bdf10245747b397fb15d8041653f2/candidate')
        with self.db as db:
            db.execute("update timeout_queue set status='running'")
            # The actual source supplied a future retry time after its first review.
            db.execute("update gap set due=? where source='rpa_D'",(self.now+1800,))
        self.now+=1500
        self.add(911,'rpa_D','voyage:shopee_vn_sales_orders',account_id=1281153270,
                 account_name='VN',period='2026-12-08')
        with self.db as db:
            db.execute("update gap set state='recovered',observed=?,due=? where ledger=911",(self.now,self.now))
        d.enqueue_h_recovery(self.db,self.now)
        self.assertFalse(self.db.execute("select 1 from dispatch").fetchone())
        self.now+=301
        follow,=self.running().values()
        self.assertEqual(follow['h_owner']['repairs'],1)
        self.assertTrue(follow['d_exclusive'])
        self.assertIn('guarded_transfer.py',unknown_agent.remote_instruction(follow))
        wrong=dict(follow,source='rpa_K')
        self.assertNotIn('guarded_transfer.py',unknown_agent.remote_instruction(wrong))
        # A verified deployment with no export has a source appointment.
        # The default half-hour observation delay would miss that appointment.
        import window_review as review_policy
        from datetime import datetime,timezone
        def stamp(offset):
            return datetime.fromtimestamp(self.now+offset,timezone.utc).isoformat()
        slot=dict(start=stamp(1530),end=stamp(2490),required_seconds=720,evidence='正式页已核验')
        result=dict(ref=follow['ref'],status='blocked',started=False,activity='review_only',
                    reason_code='scheduled_resource_conflict',deployed=True,repair_used=True,
                    change_id='2380d48e04aff9e43ff5ec71180273aa3e300d6b4bda37e3d180c482ab5a535b',
                    until=slot['start'],next_window=slot)
        for extra in [dict(deployed=False),dict(process_active=True),dict(run_id='busy'),
                      dict(started=True),dict(access_failure='login'),dict(change_id='unrelated'),
                      dict(next_window=dict(slot,required_seconds=300)),
                      dict(next_window=dict(slot,end=stamp(2010)))]:
            self.assertIsNone(review_policy.appointment(dict(result,**extra),self.now))
        self.finish(follow,**result)
        with self.db as db:
            db.execute('delete from gap where ledger=911')
            clock._record(db,ids,self.now-2900,'running')
        self.assertTrue(review_policy.restore_appointment(self.db,self.now+1))
        self.assertFalse(review_policy.restore_appointment(self.db,self.now+1))
        self.assertEqual([r[0] for r in self.db.execute('select due from gap')],[self.now+1530]*3)
        self.assertFalse(review_policy.approaching(self.db,self.now+900))
        self.assertTrue(review_policy.approaching(self.db,self.now+1000))
        self.now+=1531
        final,=self.running().values()
        self.assertEqual((final['phase'],final['h_owner']['ordinary'],final['h_owner']['repairs']),('execute',3,0))
        self.assertTrue(review_policy.reserved(self.db))
        self.assertIn('复用已通过正式页面核验',unknown_agent.remote_instruction(final))
        self.assertNotIn('复用已通过正式页面核验',unknown_agent.remote_instruction(dict(final,source='rpa_K')))

    def test_gap_and_foreign_account(self):
        self.seed((1,2,4))
        self.seed((1,2),offset=3,account=(45,'other'))
        plans=d_batch.candidates(self.db,'2026-12-13',self.now,True)
        self.assertEqual(set(plans),{1,2})
        self.assertEqual(plans[2]['start'],'2026-12-11')

    def test_no_batch_for_snapshots(self):
        self.seed(job='voyage:tiktok_us_target_invitation',account=(7495333522684546038,'WIS US Store'))
        self.assertFalse(d_batch.candidates(self.db,'2026-12-13',self.now,True))

    def test_single_chat_gap_is_left_for_normal_dispatch(self):
        self.seed(days=(2,), job='voyage:tiktok_us_creator_chat',
                  account=(7495333522684546038,'WIS US Store'))
        self.assertFalse(d_batch.candidates(self.db,'2026-12-13',self.now,True))

    def test_timed_out_adjacent_day_does_not_poison_new_finance_gap(self):
        account=(7495805375576902554,'WIS.VN')
        for i, period in enumerate(('2026-12-10','2026-12-11','2026-12-12'), 1):
            self.add(i,'rpa_D','voyage:tiktok_vn_finance_transactions',
                     account_id=account[0],account_name=account[1],period=period)
        with self.db:
            self.db.execute("UPDATE gap SET state='timed_out' WHERE id=1")
        plans = d_batch.candidates(self.db, '2026-12-13', self.now, True)
        self.assertNotIn(1, plans)
        self.assertEqual(plans[2]['start'], '2026-12-11')
        self.assertEqual(plans[2]['end'], '2026-12-12')

    def test_wrong_window_stays_in_original_session(self):
        self.seed()
        req, = self.running().values()
        self.assertEqual(self.finish(req,status='completed',terminal=True,started=True,
                         task_completed=True,run_id=9,window_start='2026-12-11',window_end='2026-12-12'),
                         'owner_audit')
        self.assertEqual(self.running()[3]['ref'],req['ref'])


    def test_fixed_window_by_shop_and_task(self):
        for i,job in enumerate(('five_rpa:tiktok_creator','five_rpa:tiktok_affiliate')):
            self.seed((1,9,45),6*i,(-2,'WIS.VN'),job)
            self.seed((1,9,45),6*i+3,(-3,'WIS.US'),job)
        plans=d_batch.candidates(self.db,'2026-12-13',self.now,True)
        self.assertEqual(sum(bool(p) for p in plans.values()),4)
        for b in filter(None,plans.values()):
            self.assertTrue(b['rolling'])
            self.assertEqual(len(b['members']),3)
            self.assertEqual(len({self.rows[i]['account_id'] for i in b['members'].values()}),1)
            self.assertTrue(d_batch.finished(b,dict(started=True,terminal=True,run_id='abc',task_completed=True,
                                                   window_start='2026-09-15',window_end='2026-12-13')))
        req, = self.running().values()
        self.assertIn('禁止传单日',unknown_agent.remote_instruction(req))

    def test_chat_respects_30_day_limit(self):
        self.seed(range(2,34),account=(7495333522684546038,'WIS US Store'),job='voyage:tiktok_us_creator_chat')
        plans=d_batch.candidates(self.db,'2026-12-13',self.now,True)
        self.assertEqual(sorted(len(b['members']) for b in plans.values() if b),[2,30])

    def test_partial_repair_does_not_merge_different_budgets(self):
        self.seed()
        with self.db:
            self.db.execute("UPDATE gap SET attempts=1 WHERE id=3")
        plans=d_batch.candidates(self.db,'2026-12-13',self.now,True)
        self.assertEqual(set(plans),{1,2})


del _Fixture
