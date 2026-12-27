"""Private SQLite queue and mock source. No production dispatch."""
import json
import unittest
from datetime import date, timedelta
from unittest.mock import patch

import test_i_dispatch_slots as fixtures
import unknown_agent
import unknown_dispatch as d
import range_batch
from unknown_watch import observe_indexed


class DailyRanges(unittest.TestCase):
    setUp = fixtures.DualSlotTests.setUp

    def seed(self, n=3, source='rpa_K', job='jd-logistics', table='jd_logistics_arrival_order_detail',
             offset=0, **overrides):
        for i in range(1,n+1):
            row = dict(id=i+offset, source_type=source, job_code=job, table_name=table,
                       account_id=65, account_name='Shop', period_type='day',
                       period=(date(2026,10,1)+timedelta(days=i-1)).isoformat(),
                       state='UNKNOWN', reason='job_failed', reported_at=self.start, rows_count=0)
            row.update(overrides)
            self.rows[row['id']] = row
            with self.db:
                observe_indexed(self.db,row,self.now-1000,indexed_since='2026-12-13 00:00:00')

    def dispatch(self):
        with (patch.object(d.time,'time',return_value=self.now),
              patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(d,'git_repair_enabled',return_value=True),
              patch.object(unknown_agent,'git_repair_enabled',return_value=False)):
            d.enqueue_due(self.db,None,indexed=True)
        return [json.loads(r[0])['req'] for r in self.db.execute('SELECT receipt FROM dispatch')]

    def finish(self, req, **result):
        with patch.object(d.time,'time',return_value=self.now), patch.object(d,'release'):
            gap = self.db.execute('SELECT * FROM gap WHERE ledger=?',(req['scope']['ledger_id'],)).fetchone()
            return d.complete(self.db,None,dict(id=req['ref']),gap,req,dict(ref=req['ref'],**result),finance=True)

    def reply(self, req):
        b = req['range_batch']
        return dict(status='completed',run_id='job1',started=True,terminal=True,window_start=b['start'],
                    window_end=b['end'],daily={day:dict(ledger_id=m['ledger'],availability='READY')
                                               for day,m in b['members'].items()})

    def states(self):
        return [tuple(r) for r in self.db.execute('SELECT state,attempts FROM gap ORDER BY ledger')]

    def test_owner_protocols_and_audit(self):
        for i,(source,job,table) in enumerate((
            ('rpa_I','tmall-sold-order','tmall_sold_order_daily'),
            ('rpa_C','pdd_orders_refresh.abcdef','pdd_sales_order_detail'),
            ('rpa_G','export','shop_orders'),
            ('rpa_H','xhs-qianfan-account-flow','xhs_qianfan_account_flow_detail'),
            ('rpa_D','voyage:amazon_uk_orders','amazon_uk_sales_order_record'),
            ('rpa_K','jd-logistics','jd_logistics_arrival_order_detail'))):
            self.seed(2,source,job,table,offset=10*i)
        requests = self.dispatch()
        self.assertEqual(len(requests),6)
        for req in requests:
            with self.subTest(source=req['source']):
                self.assertIn('一次导出',unknown_agent.remote_instruction(req))
                audit = dict(req,phase='audit',original_ref=req['ref'],ref='audit',original_session='s')
                self.assertIn('仅只读追查此前整批',unknown_agent.remote_instruction(audit))
                self.finish(req,**self.reply(req))
        self.assertEqual(self.states(),[('closed',1)]*12)

    def test_mixed_outcome_replay_and_finance(self):
        self.seed()
        req, = self.dispatch()
        reply = self.reply(req)
        reply['daily']['2026-10-02'].update(availability='EMPTY')
        reply['daily']['2026-10-03'].update(availability='UNKNOWN',reason='failed',round_finished=False)
        self.finish(req,**reply)
        self.finish(req,**reply)
        self.assertEqual(self.states(),[('closed',1),('closed',1),('waiting',1)])
        notice, = self.db.execute('SELECT body FROM notification')
        self.assertIn('确认无数据｜2026-10-02',notice[0])
        self.assertNotIn('2026-10-03',notice[0])
        event, = self.db.execute('SELECT request FROM receipt_event')
        self.assertEqual(json.loads(event[0])['changes'][0]['businessDates'],['2026-10-01','2026-10-02'])
        self.now += 2000
        retry, = self.dispatch()
        self.assertNotIn('range_batch',retry)
        self.assertEqual(retry['scope']['ledger_id'],3)

    def test_i_terminal_range_receipt_accepts_run_ledger(self):
        self.seed(2,source='rpa_I',job='qianniu-expense-daily-summary',
                  table='qianniu_expense_daily_summary')
        req, = self.dispatch()
        batch = req['range_batch']
        daily = {}
        runs = []
        for day, member in batch['members'].items():
            daily[day] = dict(ledger_id=member['ledger'], availability='UNKNOWN',
                              status='failed', round_finished=True,
                              business_day=day, started=True, terminal=True,
                              job_code=req['scope']['job_code'],
                              account_id=req['scope']['account_id'],
                              table=req['scope']['table'], reason='login failed')
            runs.append(dict(run_id='job1', kind='backfill', phase='execute',
                             status='failed', started=True, terminal=True,
                             job_code=req['scope']['job_code'],
                             account_id=req['scope']['account_id'],
                             business_day=day, ledger_ids=[member['ledger']],
                             report_day=str(self.start)[:10], evidence='login failed'))
        answer = dict(source_type='rpa_I',
                      job_code=req['scope']['job_code'], table=req['scope']['table'],
                      account_id=req['scope']['account_id'], status='failed',
                      availability='UNKNOWN', run_id='job1', started=True,
                      terminal=True, round_finished=True, daily=daily,
                      backfill_runs=runs, reason='login failed')
        self.finish(req, **answer)
        self.assertEqual(self.states(), [('blocked', 1), ('blocked', 1)])
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_i_terminal_audit_releases_range_seat_after_exit_proof(self):
        self.seed(2,source='rpa_I',job='qianniu-expense-daily-summary',
                  table='qianniu_expense_daily_summary')
        req, = self.dispatch()
        receipt = {'result': {'run_id': 'job1'}}
        audit = {'ref': 'audit-1', 'original_ref': req['ref']}
        answer = dict(
            original_ref='audit-1', status='failed', started=True, terminal=True,
            run_id='job1', daily={day: {'ledger_id': member['ledger'],
                                        'availability': 'UNKNOWN',
                                        'round_finished': False}
                                  for day, member in req['range_batch']['members'].items()},
            window_start='2026-12-27T21:53:51+08:00',
            window_end='2026-12-27T21:54:29+08:00',
            exit_proof={
                'ref': req['ref'], 'run_id': 'job1',
                'exited': True, 'no_queue': True, 'no_process': True,
                'no_lock': True, 'no_download': True, 'no_write': True,
                'no_deploy': True, 'no_rollback': True,
            },
        )
        adopted = d.adopt_terminal_range_audit(req, receipt, audit, answer)
        self.assertEqual(adopted['ref'], req['ref'])
        self.assertEqual(adopted['original_ref'], req['ref'])
        self.assertEqual(adopted['audit_ref'], 'audit-1')
        self.assertEqual(set(range_batch.daily_results(req, adopted)),
                         set(req['range_batch']['members']))
        answer['exit_proof']['no_write'] = False
        self.assertIsNone(d.adopt_terminal_range_audit(req, receipt, audit, answer))

    def test_scope_and_cooldown(self):
        self.seed(5)
        self.seed(3,offset=10,account_id=66)
        with self.db:
            self.db.execute('UPDATE gap SET due=? WHERE ledger=3',(self.now+10,))
        req, = self.dispatch()
        self.assertEqual([m['ledger'] for m in req['range_batch']['members'].values()],[1,2])
        self.finish(req,status='blocked',started=False,access_failure='login')
        self.assertEqual(self.states()[:2],[('waiting',1)]*2)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_different_budget_and_non_contiguous_days(self):
        self.seed(6)
        with self.db:
            self.db.execute("UPDATE gap SET attempts=1 WHERE ledger=3")
            self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=5")
        req, = self.dispatch()
        self.assertEqual(list(req['range_batch']['members']),['2026-10-01','2026-10-02'])
        self.finish(req,**self.reply(req))
        next_req, = self.dispatch()
        self.assertNotIn('range_batch',next_req)

    def test_respects_dedicated_day_only_route(self):
        self.seed(source='rpa_G',job='pdd-financial-cash-flow',table='pdd_financial_cash_flow')
        req, = self.dispatch()
        self.assertNotIn('range_batch',req)

    def test_daily_job_waits_then_retries_as_one(self):
        self.seed()
        req, = self.dispatch()
        self.finish(req,status='wait',started=False,observation_only=True,reason_code='lock_busy')
        self.assertFalse(self.dispatch())
        self.now += 2000
        again, = self.dispatch()
        self.assertEqual(len(again['range_batch']['members']),3)
        self.assertEqual(again['h_owner']['ordinary'],3)

    def test_bad_or_missing_detail_keeps_original(self):
        self.seed()
        req, = self.dispatch()
        for change in ('date','ledger','window'):
            reply = self.reply(req)
            if change=='date':
                del reply['daily']['2026-10-03']
            elif change=='ledger':
                reply['daily']['2026-10-02']['ledger_id'] = 1
            else:
                reply['window_end'] = '2026-10-02'
            self.assertEqual(self.finish(req,**reply),'owner_audit')
            self.assertEqual(self.dispatch()[0]['ref'],req['ref'])
            self.assertFalse(self.db.execute('SELECT 1 FROM history').fetchone())
        self.finish(req,**self.reply(req))
        self.assertEqual(self.states(),[('closed',1)]*3)

    def test_smaller_limit_and_no_start_fallback(self):
        self.seed(35)
        for limit,expected in ((5,31),(1,5)):
            req, = self.dispatch()
            self.assertEqual(len(req['range_batch']['members']),expected)
            self.finish(req,status='wait',started=False,production_unchanged=True,confirmed_not_started=True,
                        reason_code='range_unsupported',max_days=limit)
        req, = self.dispatch()
        self.assertNotIn('range_batch',req)
        self.assertFalse(any(n for _,n in self.states()))
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_i_range_read_only_unknown_observations(self):
        self.seed(2,source='rpa_I',job='qianniu-expense-daily-summary',table='qianniu_expense_daily_summary')
        req, = self.dispatch()
        b=req['range_batch']
        daily={day:dict(ledger_id=m['ledger'],availability='UNKNOWN',rows_count=12,
                        reason='original report',round_finished=False) for day,m in b['members'].items()}
        answer=dict(status='wait',started=False,production_unchanged=True,confirmed_not_started=True,
                    reason_code='range_unsupported',max_days=1,source_type='rpa_I',observation_only=True,
                    activity='review_only',availability='UNKNOWN',round_finished=False,window_start=b['start'],
                    window_end=b['end'],job_code=req['scope']['job_code'],account_id=65,evidence={'check':'read'},
                    daily=daily)
        for change in (dict(submitted=True),dict(process_active=True),dict(window_start='other'),
                       dict(observation_only=False),dict(run_id='live'),dict(daily={b['start']:daily[b['start']]}),
                       dict(evidence={'pending_write':True}),dict(confirmed_not_started=False)):
            with self.assertRaises(range_batch.Unconfirmed):
                range_batch.daily_results(req,dict(answer,ref=req['ref']) | change)
        for change in (dict(availability='READY'),dict(ledger_id=99),dict(run_id='live'),dict(round_finished=True)):
            bad=dict(daily)
            bad[b['end']]=dict(bad[b['end']],**change)
            with self.assertRaises(range_batch.Unconfirmed):
                range_batch.daily_results(req,dict(answer,ref=req['ref'],daily=bad))
        self.finish(req,**answer)
        self.assertEqual(self.states(),[('waiting',0)]*2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM history WHERE phase='range_check'").fetchone()[0],2)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertNotIn('range_batch',self.dispatch()[0])

    def test_qianniu_strict_nested_scope_and_no_launch(self):
        self.seed(2,source='rpa_I',job='qianniu-expense-daily-summary',table='qianniu_expense_daily_summary')
        req,=self.dispatch()
        b=req['range_batch']
        req['automatic_report_day']=str(self.start)[:10]
        daily={day:dict(ledger_id=m['ledger'],availability='UNKNOWN',rows_count=0,
                        reason='original report',round_finished=False) for day,m in b['members'].items()}
        ev=dict(job_code=req['scope']['job_code'],table=req['scope']['table'],account_id=65,source_type='rpa_I',
                original_run_id=req['automatic_report_day'].replace('-','')+'T085904-21e5e154',
                original_finished_at=str(self.start),reported_at=self.start.isoformat()+'+08:00',
                process='none',submission='none')
        reply=dict(status='wait',started=False,production_unchanged=True,confirmed_not_started=True,
                   reason_code='range_unsupported',max_days=1,observation_only=True,activity='review_only',
                   availability='UNKNOWN',round_finished=False,window_start=b['start'],window_end=b['end'],
                   evidence=ev,daily=daily)
        for delta in [dict(account_id=66),dict(source_type='rpa_C'),dict(table='other'),dict(job_code='other'),
                      dict(original_run_id='unknown'),dict(pending_write=True),dict(submitted=True),
                      dict(original_finished_at=None),dict(reported_at='stale'),dict(reported_at=self.start.isoformat()+'+00:00')]:
            with self.assertRaises(range_batch.Unconfirmed):
                range_batch.daily_results(req,dict(reply,ref=req['ref'],evidence=ev|delta))
        for delta in [dict(job_code='other'),dict(run_id='live'),dict(account_id=55),dict(queued=True),
                      dict(scheduled_export_pending=True),dict(started=True),dict(export_pending=True)]:
            with self.assertRaises(range_batch.Unconfirmed):
                range_batch.daily_results(req,dict(reply,ref=req['ref'])|delta)
        for _ in range(2):
            self.finish(req,**reply)
        self.assertEqual(self.states(),[('waiting',0)]*2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM history WHERE phase='range_check'").fetchone()[0],2)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertFalse(self.db.execute('SELECT 1 FROM receipt_event').fetchone())
        self.assertNotIn('range_batch',self.dispatch()[0])

    def test_recovered_qianniu_history_does_not_count_as_launch(self):
        self.seed(2,source='rpa_I',job='qianniu-expense-daily-summary',table='qianniu_expense_daily_summary')
        req, = self.dispatch()
        b=req['range_batch']
        req['automatic_report_day']=str(self.start)[:10]
        daily={day:dict(ledger_id=m['ledger'],availability='UNKNOWN',rows_count=2,reason='login',
                         round_finished=False) for day,m in b['members'].items()}
        answer=dict(ref=req['ref'],status='wait',started=False,production_unchanged=True,confirmed_not_started=True,
                    reason_code='range_unsupported',max_days=1,observation_only=True,activity='review_only',
                    availability='UNKNOWN',round_finished=False,window_start=b['start'],window_end=b['end'],
                    original_run_id=req['automatic_report_day'].replace('-','')+'T120004-59aa5e52',
                    evidence=['scheduled job ended, no export or write'],daily=daily)
        def verify(x):
            return range_batch.daily_results(req,range_batch.recovered_observation(self.db,req,x))
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=1")
        with self.assertRaises(range_batch.Unconfirmed):
            verify(answer)
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered'")
        for delta in [dict(account_id=87),dict(source_type='rpa_C'),dict(job_code='other'),dict(run_id='live'),
                      dict(submitted=True),dict(pending_write=True),dict(confirmed_not_started=False),
                      dict(original_run_id='other'),dict(scheduled_export_pending=True),dict(ref='other')]:
            with self.assertRaises(range_batch.Unconfirmed):
                verify(dict(answer,**delta))
        self.assertEqual(len(verify(answer)),2)
        answer.pop('ref')
        for _ in range(2):
            self.finish(req,**answer)
        self.assertEqual(self.states(),[('recovered',0)]*2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM history WHERE phase='range_check'").fetchone()[0],2)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertFalse(self.db.execute('SELECT 1 FROM receipt_event').fetchone())

    def test_fallback_requires_evidence(self):
        self.seed()
        req, = self.dispatch()
        self.assertEqual(self.finish(req,status='wait',started=False,reason_code='range_unsupported'),'owner_audit')
        self.assertEqual(self.dispatch()[0]['ref'],req['ref'])

    def test_no_scope_no_range(self):
        self.seed(account_id=None,account_name=None)
        req, = self.dispatch()
        self.assertNotIn('range_batch',req)

    def test_k_noon_attribution_is_visible_but_never_recollected(self):
        table = 'douyin_jingxuanlianmeng_team_service_fee_order_daily'
        job = 'douyin-buyin-service-fee-finance'
        self.seed(3, job=job, table=table)
        noon = self.rows[2]
        noon.update(reason='[team_fee_noon_no_collect] waiting_for_original', rows_count=18,
                    reported_at=self.start+timedelta(seconds=1))
        with self.db:
            observe_indexed(self.db,noon,self.now,indexed_since='2026-12-13 00:00:00')
        self.assertEqual([r[0] for r in self.db.execute('SELECT ledger FROM eligible_gap ORDER BY ledger')],[1,3])
        req, = self.dispatch()
        self.assertNotIn('range_batch', req)
        self.assertIn(req['scope']['ledger_id'], (1,3))
        row = self.db.execute('SELECT * FROM gap WHERE ledger=2').fetchone()
        self.assertEqual(json.loads(row['payload'])['state'],'UNKNOWN')
        self.assertEqual(row['attempts'],0)
        # A new, real collection failure on the same ledger is eligible again.
        noon.update(reason='job_failed', reported_at=self.start+timedelta(seconds=2))
        with self.db:
            observe_indexed(self.db,noon,self.now,indexed_since='2026-12-13 00:00:00')
        self.assertTrue(self.db.execute('SELECT 1 FROM eligible_gap WHERE ledger=2').fetchone())

    def test_k_collected_fees_wait_for_labels_without_suppressing_other_jobs(self):
        table = 'douyin_jingxuanlianmeng_team_service_fee_order_daily'
        job = 'douyin-buyin-service-fee-finance'
        reason = 'collection_complete_attribution_pending'
        self.seed(1,job=job,table=table,reason=reason,rows_count=9)
        self.seed(1,offset=1,job=job,table='d_root_project_mid_db_financialanalysis.'+table,reason=reason)
        self.seed(1,offset=2,job='douyin-buyin-service-fee',table=table,reason=reason)
        self.seed(1,offset=3,source='rpa_D',job=job,table=table,reason=reason)
        self.seed(1,offset=4,job=job,table=table,reason='job_failed',account_id=66)
        self.assertEqual([r[0] for r in self.db.execute('SELECT ledger FROM eligible_gap ORDER BY ledger')],[3,4,5])

    def test_k_permission_skip_is_accepted_as_empty(self):
        self.seed(1,job='douyin-buyin-service-fee-finance',table='douyin_jingxuanlianmeng_team_service_fee_order_daily')
        req, = self.dispatch()
        answers=[dict(status='failed',terminal=True,round_finished=True,started=True,run_id='test',rows_count=0,
                      reason='平台以权限不足跳过该店采集'),
                 dict(status='empty',terminal=True,round_finished=True,started=True,run_id='test2',rows_count=0,
                      permission_denied=True)]
        for answer in answers:
            self.assertEqual(self.finish(req,**answer),None)
            self.assertEqual(self.states(),[('closed',1)])
            self.assertTrue(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_k_verified_scheduled_recovery(self):
        self.seed(job='douyin-buyin-service-fee-finance',table='douyin_jingxuanlianmeng_team_service_fee_order_daily',
                  account_id=None,account_name=None)
        req, = self.dispatch()
        self.assertNotIn('h_parallel',req)
        self.assertIn('原任务配置',unknown_agent.remote_instruction(req))
        reply = self.reply(req)
        reply.pop('run_id')
        reply.update(started=False,scheduled_recovery=True,original_run_id='scheduled',evidence='原表已核实')
        self.assertEqual(self.finish(req,**reply),'owner_audit')
        self.finish(req,**dict(reply,shop_scope_verified=True))
        self.assertEqual(self.states(),[('closed',0)]*3)
        self.assertFalse(self.db.execute('SELECT 1 FROM receipt_event').fetchone())
        self.assertIn('原定时作业已覆盖',self.db.execute('SELECT body FROM notification').fetchone()[0])

    def test_k_mixed_shop_coverage_is_read_only_and_separate(self):
        self.seed(8,job='douyin-buyin-alliance-order',table='douyin_jingxuanlianmeng_alliance_order_detail',
                  account_id=None,account_name=None)
        req, = self.dispatch()
        batch = req['range_batch']
        shops = [dict(period=day,account_id=i,state='UNKNOWN' if day==batch['end'] else 'EMPTY' if i<5 else 'READY')
                 for day in batch['members'] for i in range(13)]
        req['range_batch'] = range_batch.partition_shops(batch,batch['start'],shops)
        self.assertEqual(len(req['range_batch']['members']),7)
        self.assertIn('严格只读',unknown_agent.remote_instruction(req))
        self.assertNotIn('直接执行',unknown_agent.remote_instruction(req))
        remaining = range_batch.partition_shops(batch,batch['end'],shops)
        self.assertFalse(remaining['verify_existing'])
        self.assertEqual(len(remaining['members']),1)
        reply = self.reply(req)
        reply.update(shop_scope_verified=True)
        self.assertEqual(self.finish(req,**reply),'owner_audit')
        reply.pop('run_id')
        reply.update(started=False,scheduled_recovery=True,original_run_id=['daily1','daily2'],evidence='逐日核实')
        self.finish(req,**reply)
        self.assertEqual(self.states(),[('closed',0)]*7+[('waiting',0)])

    def test_day_loop_is_not_a_range_export(self):
        self.seed(source='rpa_C',job='weixin-spend.shop',table='wechat_shop_live_ad_daily_data')
        req, = self.dispatch()
        self.assertNotIn('range_batch',req)

    def test_credential_failure_stops_all_without_repair(self):
        self.seed()
        req, = self.dispatch()
        self.finish(req,status='blocked',started=False,reason_code='invalid_credentials',reason='账号或密码不匹配')
        self.assertEqual(self.states(),[('blocked',1)]*3)
        self.assertFalse(self.dispatch())
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_waiting_delivery_splits_range(self):
        self.seed(6)
        with self.db:
            self.db.execute("""INSERT INTO dispatch_delivery(gap_id,ref,source,payload,status,session_id,next_attempt)
                VALUES(3,'original','rpa_K','{}','delivered','s',0)""")
        req, = self.dispatch()
        self.assertEqual(len(req['range_batch']['members']),2)

    def test_incomplete_duplicate_rolls_back_all_days(self):
        self.seed()
        req, = self.dispatch()
        original = d.new_terminal_runs
        with patch.object(d,'new_terminal_runs',side_effect=lambda db,g,r,n: {} if g['ledger']==3 else original(db,g,r,n)):
            self.assertEqual(self.finish(req,**self.reply(req)),'owner_audit')
        self.assertFalse(self.db.execute('SELECT 1 FROM history').fetchone())
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertFalse(any(n for _,n in self.states()))

    def test_before_send_rechecks_all_ledgers(self):
        self.seed()
        req, = self.dispatch()
        flight = self.db.execute('SELECT * FROM dispatch').fetchone()
        with (patch.object(d.time,'time',return_value=self.now),
              patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(d,'query',return_value=list(self.rows.values())),
              patch.object(d,'held',return_value=True) as held,patch.object(d,'release'),
              patch.object(d,'poll_remote_until') as submit):
            self.assertTrue(d.range_available(self.db,None,req,self.db.execute('SELECT * FROM gap WHERE ledger=1').fetchone()))
            self.rows[2]['state']='READY'
            d.run_flight(self.db,None,flight,automatic=True)
            self.assertEqual(held.call_args.kwargs['rolling']['end'],'2026-10-03')
            submit.assert_not_called()
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        self.assertEqual(self.states()[1],('recovered',0))
