import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import receipt_backfills as rb
import receipt_audit
import unknown_dispatch as dispatch
from routes import JD_UNION
import test_automatic_dispatch as fixtures
from unknown_watch import open_state

DAY = '2026-12-06'
PLAN = dict(database=rb.TARGET_DB, table='pdd_order_detail', date_column='confirm_date')


def reply(payload, *states):
    days = payload['changes'][0]['businessDates']
    return {'code': 0, 'data': {'eventId': payload['eventId'], 'dates': [
        dict(businessDate=day, status=state, reason='规则依赖缺失') for day, state in zip(days, states)]}}


class Queue(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.client = Mock()
        self.ref = 'recovery-job-integration'

    def row(self):
        return self.db.execute('SELECT * FROM receipt_event').fetchone()

    def test_reviewed_sources_keep_one_result_and_never_call_finance(self):
        cases = [('d_root_project_mid_db_ecommerce_development', 'alimama_universal_campaign_data'),
                 ('d_root_project_voyager_db', 'ttvn_wis_tiktok_ads_live_room_creative_record'),
                 (rb.TARGET_DB, 'xhs_juguang_collection_log')]
        for database, table in cases:
            plan = dict(database=database, table=table)
            for now in (10, 20):
                rb.register(self.db, table, plan, DAY, now, summary='已核实无数据')
        rows = self.db.execute('SELECT * FROM receipt_event').fetchall()
        self.assertEqual(len(rows), 3)
        for row in rows:
            self.assertEqual(json.loads(row['request']), {})
            self.assertEqual(row['summary'], '已核实无数据')
            self.assertEqual(row['outcome'], '该表未关联收支单，已跳过制单')
        self.assertFalse(rb.advance(self.db, self.client, 30))
        self.client.request.assert_not_called()
        cursor = Mock()
        cursor.fetchall.return_value = [('now',)]
        audit = receipt_audit.audit(cursor, [(r['event_id'],r['ref'],r['outcome']) for r in rows])
        self.assertEqual(audit['events'], [])
        cursor.execute.assert_called_once_with('SELECT NOW()', ())

    def test_shopee_settlement_and_other_databases_still_submit(self):
        for database, table in [('d_root_project_voyager_db', 'shopee_vn_order_settlement_record'),
                                ('d_root_project_marketing_db', 'alimama_universal_campaign_data'),
                                (rb.TARGET_DB, 'xhs_juguang_account_flow_daily')]:
            rb.register(self.db, table, dict(database=database, table=table), DAY, 10)
            row = self.db.execute('SELECT * FROM receipt_event WHERE ref=?', (table,)).fetchone()
            self.assertIsNone(row['outcome'])
            self.assertEqual(json.loads(row['request'])['changes'][0]['tableName'], table)

    def register(self, **kwargs):
        with self.db:
            rb.register(self.db, self.ref, PLAN, DAY, 10, summary='测试回补', **kwargs)
        return json.loads(self.row()['request'])

    def test_pending_then_submitted_once(self):
        payload = self.register()
        self.assertEqual(payload['changes'], [dict(sourceDatabaseId='root-financial-analysis',
                                                  tableName='pdd_order_detail', businessDates=[DAY])])
        self.client.request.side_effect = [(202,reply(payload,'pending')), (200,reply(payload,'submitted'))]
        rb.advance(self.db, self.client, 10)
        self.assertIsNone(self.row()['outcome'])
        self.assertEqual(self.register(), payload)
        with patch.object(dispatch, 'send_outbox') as send:
            dispatch.notify_recovery(self.db, None, {}, 12)
            send.assert_not_called()
        rb.advance(self.db, self.client, 20)
        self.assertEqual('收支单已提交生成', self.row()['outcome'])
        self.assertFalse(rb.advance(self.db, self.client, 1000))
        self.assertEqual([x.args[0] for x in self.client.request.call_args_list], ['POST','GET'])
        with patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"ok"}')) as send:
            for now in (30,300):
                dispatch.notify_recovery(self.db,None,dict(recipient='user',lark_node='node',lark_entry='cli'),now)
            self.assertEqual(send.call_count,1)
            self.assertIn('测试回补\n收支单已提交生成',send.call_args.args[0])

    def test_multiple_dates_wait_for_all_no_match_and_failure(self):
        payload = self.register(affected=[DAY, DAY, '2026-12-07','2026-12-08'])
        self.client.request.side_effect = [(202,reply(payload,'no_match','pending','submitted')),
                                           (200,reply(payload,'no_match','failed','submitted'))]
        rb.advance(self.db,self.client,10)
        self.assertIsNone(self.row()['outcome'])
        rb.advance(self.db,self.client,20)
        text = self.row()['outcome']
        self.assertIn(DAY + ' 收支单未生成，未匹配到生成规则', text)
        self.assertIn('2026-12-07 收支单未生成，提交失败，规则依赖缺失', text)
        self.assertIn('2026-12-08 收支单已提交生成', text)

    def test_post_timeout_get_404_reuse_exact_request(self):
        payload = self.register()
        self.client.request.side_effect = [TimeoutError(), (404,{'message':'回补事件不存在'}), (202,reply(payload,'submitted'))]
        for now in (10,40,100):
            rb.advance(self.db,self.client,now)
        self.assertEqual([x.args for x in self.client.request.call_args_list],
                         [(m,payload) for m in ('POST','GET','POST')])
        self.assertEqual(self.row()['outcome'],'收支单已提交生成')

    def test_missing_endpoint_does_not_repost_and_task_can_be_traced(self):
        payload = self.register()
        response = reply(payload,'submitted')
        response['data']['dates'][0].update(taskId='task-1',matchedRuleIds=['rule-a','rule-b'])
        self.client.request_id = 'request-1'
        self.client.request.side_effect = [TimeoutError(), (404,{'detail':'Not Found'}), (200,response)]
        for now in (10,40,100):
            rb.advance(self.db,self.client,now)
        self.assertEqual([x.args[0] for x in self.client.request.call_args_list],['POST','GET','GET'])
        row = self.db.execute("SELECT * FROM receipt_trace WHERE status='submitted'").fetchone()
        self.assertEqual((row['event_id'], row['business_day'], row['task_id'],row['request_id']),
                         (payload['eventId'],DAY,'task-1','request-1'))
        self.assertEqual(json.loads(row['rule_ids']),['rule-a','rule-b'])

    def test_wechat_auxiliary_uses_only_explicit_bookkeeping_days(self):
        plan = dict(PLAN,table='wechat_order_channel_attribution',date_column='pay_time')
        with self.assertRaises(ValueError):
            rb.scope(plan,DAY)
        self.assertEqual(rb.scope(plan,DAY,['2026-12-08','2026-12-08','2026-12-07']),
                         dict(sourceDatabaseId='root-financial-analysis',tableName='wechat_funds_flow',
                              businessDates=['2026-12-07','2026-12-08']))
        with self.assertRaises(ValueError):
            rb.scope(dict(plan,table='wechat_funds_flow'),DAY)

    def test_never_report_another_event_or_partial_as_success(self):
        payload = self.register()
        wrong = reply(payload,'submitted')
        wrong['data']['eventId'] = 'other'
        self.client.request.side_effect = [(202,wrong), (200,reply(payload))] + [TimeoutError()] * 4
        for now in range(10,6010,1000):
            rb.advance(self.db,self.client,now)
        self.assertEqual(self.row()['outcome'], rb.UNKNOWN)

    def test_unauthorized_does_not_echo_response(self):
        self.register()
        self.client.request.return_value = (401, {'detail':'secret'})
        rb.advance(self.db,self.client,10)
        self.assertIn('凭证无效',self.row()['outcome'])
        self.assertNotIn('secret',self.row()['outcome'])

    def test_rule_field_and_month(self):
        self.assertEqual(len(rb.scope(PLAN,'2024-02')['businessDates']),29)
        self.assertEqual(rb.scope(PLAN,DAY,[])['businessDates'],[DAY])
        plan = dict(PLAN,table='pdd_fund_bill',date_column='occurred_at')
        with self.assertRaises(ValueError):
            rb.scope(plan,DAY)
        self.assertEqual(rb.scope(plan,DAY,['2026-12-05'])['businessDates'],['2026-12-05'])
        with self.assertRaises(ValueError):
            rb.scope(PLAN,DAY,['2026-12-99'])
        self.assertIsNone(rb.configured_client({}))
        with self.assertRaises(ValueError):
            rb.configured_client({'receipt_backfills_origin':rb.TEST_ORIGIN})

    def test_manual_worker_poll_and_old_empty(self):
        job = dict(id='job',source_type=JD_UNION.source,job_code=JD_UNION.task,table_name=JD_UNION.table,
                   period=DAY,account_id=7,account_name='店',state='EMPTY',verified_rows=0,started_at=1,
                   message='已核实平台无数据',native_spec=None)
        self.assertIsNone(rb.manual_scope(job))
        self.assertIsNone(rb.manual_scope(dict(job,native_spec='{"period_type":"day"}')))
        job['message']='原表和新台账均确认无数据'
        with patch.object(rb,'query',return_value=[job]):
            for now in (10,50,100):
                rb.scan_manual(self.db,None,now)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],1)
        self.assertIn('无数据', self.row()['summary'])
        self.assertEqual(json.loads(self.row()['request'])['changes'][0]['tableName'], JD_UNION.table)
        job['table_name'] = PLAN['table']
        spec = dict(plan=PLAN,via_agent=True)
        self.assertIsNone(rb.manual_scope(dict(job,native_spec=json.dumps(spec))))
        spec['receipt_verified']=True
        self.assertEqual(rb.manual_scope(dict(job,native_spec=json.dumps(spec))),PLAN)


class VerifiedGap(unittest.TestCase):
    setUp = fixtures.AutomaticDispatch.setUp
    observe = fixtures.AutomaticDispatch.observe
    old_delivery = fixtures.AutomaticDispatch.old_delivery

    def test_audit_uses_confirmed_job_and_not_the_number_of_audits(self):
        gap_id, ref = self.old_delivery()
        row = dict(self.row,state='READY',rows_count=4,reported_at=self.reported+timedelta(minutes=16))
        req = dispatch.request(row,'delivery_audit','audit',{})
        req.update(delivery={'ref':ref},baseline_reported=str(self.reported))
        result = dict(status='audited',original_ref=ref,ledger_id=51,quiescent=True,evidence='原作业回执',
                      plan=dict(PLAN,table='detail'),full_scope_verified=True,runs=[],
                      affected_business_dates=['2026-12-07','2026-12-08'])
        with (patch.object(dispatch,'verify',return_value=True),
              patch.object(dispatch,'latest',return_value=row),
              patch.object(dispatch.time,'time',return_value=self.now)):
            for i in range(3):
                gap = self.db.execute('SELECT * FROM gap WHERE id=?',(gap_id,)).fetchone()
                dispatch.complete(self.db,None,{'id':str(i)},gap,req,result,finance=True)
                self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],min(i,1))
                result['runs'] = [dict(phase='execute',status='completed',run_id='real',
                                       ended_at=datetime.fromtimestamp(self.now-30,timezone.utc).isoformat())]
        request=json.loads(self.db.execute('SELECT request FROM receipt_event').fetchone()[0])
        self.assertEqual(request['changes'][0]['businessDates'],result['affected_business_dates'])

    def test_unverified_run_never_registers(self):
        row = dict(self.row,state='READY',rows_count=4,reported_at=self.reported+timedelta(minutes=16))
        req = dispatch.request(row,'execute','no-evidence',{'plan':dict(PLAN,table='detail')})
        req['baseline_reported']=str(self.reported)
        result = dict(status='completed',started=True,terminal=True,run_id='no-proof')
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch,'latest',return_value=row),patch.object(dispatch,'release'),
              patch.object(dispatch,'verify',return_value=False)):
            dispatch.complete(self.db,None,{'id':'missing'},gap,req,result,finance=True)
        self.assertIsNone(self.db.execute('SELECT 1 FROM receipt_event').fetchone())

    def test_automatic_empty_waits_then_sends_once_across_midnight(self):
        row = dict(self.row, state='EMPTY',rows_count=0,reported_at=self.reported+timedelta(minutes=16))
        plan = dict(PLAN,table='detail')
        req = dispatch.request(row, 'execute', 'finished', {'plan':plan})
        req['baseline_reported'] = str(self.reported)
        proof = dict(status='completed',started=True,terminal=True,run_id='actual',full_scope_verified=True)
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(dispatch,'latest',return_value=row),patch.object(dispatch,'release'),
              patch.object(dispatch,'case_payload',return_value=None),patch.object(dispatch,'verify',return_value=True),
              patch.object(dispatch.time,'time',return_value=self.now),
              patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"ok"}')) as send):
            dispatch.complete(self.db,None,{'id':'first'},gap,req,proof,finance=True)
            event = self.db.execute('SELECT * FROM receipt_event').fetchone()
            self.assertEqual(event['ref'],'recovery-1')
            cfg=dict(recipient='user',lark_node='node',lark_entry='cli')
            dispatch.notify_recovery(self.db,None,cfg,self.now)
            send.assert_not_called()
            client=Mock()
            client.request.return_value=(202,reply(json.loads(event['request']),'no_match'))
            rb.advance(self.db,client,self.now)
            for offset in (86400,90000):
                dispatch.notify_recovery(self.db,None,cfg,self.now+offset)
            self.assertEqual(send.call_count,1)
            body=send.call_args.args[0][send.call_args.args[0].index('--text')+1]
            self.assertIn('已核实无数据',body)
            self.assertIn('未匹配到生成规则',body)
