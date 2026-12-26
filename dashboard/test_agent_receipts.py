"""Exercise dispatcher contracts without connecting to collectors, finance, or Feishu."""
import json
import os
import unittest
from unittest.mock import Mock, patch

import receipt_backfills as finance
import agent_backfill
import test_automatic_dispatch as fixtures
import unknown_dispatch as dispatch
from test_receipt_backfills import reply

ROOT = finance.TARGET_DB
VOYAGER = 'd_root_project_voyager_db'
OWNERS = {
    'D': ('voyage:tiktok_us_orders', 'ttus_wis_shop_order_record', VOYAGER, 'created_time'),
    'H': ('vipshop-marketing-finance', 'vipshop_marketing_finance_record_detail', ROOT, 'stat_date'),
    'K': ('jd-union-settlement-daily', 'jd_union_settlement_daily', ROOT, 'expense_date'),
    'I': ('xhs-merchant-order', 'xhs_merchant_order_detail', ROOT, 'order_created_at'),
}
GENERIC = {
    'C': ('jd_financialanalysis.01234567890123456789', 'jd_promotion_account_section_daily_data', ROOT, 'stat_date'),
    'G': ('pdd-financial-cash-flow', 'pdd_financial_cash_flow', ROOT, 'owning_date'),
    'J': ('mogujie-account-detail', 'mogujie_account_detail', ROOT, 'booked_at'),
}


class AgentReceipts(unittest.TestCase):
    setUp = fixtures.AutomaticDispatch.setUp
    observe = fixtures.AutomaticDispatch.observe

    def order(self, machine, phase='execute'):
        job, table, database, field = {**OWNERS, **GENERIC}[machine]
        n = self.db.execute('SELECT MAX(ledger) FROM gap').fetchone()[0]+1
        row = dict(self.row, source_type='rpa_'+machine, job_code=job, table_name=table,id=n)
        self.observe(row)
        gap = self.db.execute('SELECT * FROM gap WHERE ledger=?',(n,)).fetchone()
        plan = dict(database=database,table=table,date_column=field)
        req = dispatch.request(row,phase,f'order-{n}',{} if machine in OWNERS else {'plan':plan})
        req.update(baseline_reported=str(self.reported))
        if machine in OWNERS:
            req['i_owner' if machine=='I' else 'h_owner']=dict(ordinary=3,repairs=2,repair_paused=False)
        result=dict(status='completed',terminal=True,started=True,run_id=req['ref'],plan=plan,
                    round_finished=True,full_scope_verified=True,rows_count=8)
        if phase=='delivery_audit':
            req['delivery']={'ref':'original'}
            result.update(original_ref='original')
        return row,gap,req,result

    def finish(self, order, enabled=True):
        row,gap,req,result=order
        actual=dict(row,state='READY',rows_count=8,reported_at='2026-12-09 10:05:00')
        with (patch.object(dispatch,'latest',return_value=actual) as latest,
              patch.object(dispatch,'verify',return_value=True) as verify,
              patch('solution_memory.case_payload',return_value=None),
              patch.object(dispatch,'release'),patch.object(dispatch.time,'time',return_value=self.now)):
            dispatch.complete(self.db,None,{'id':req['ref']},gap,req,result,finance=enabled)
        if row['source_type'][-1] in OWNERS:
            latest.assert_not_called()
            verify.assert_not_called()

    def test_c_owner_also_submits_and_combines_notice(self):
        order = self.order('C')
        row,gap,req,result = order
        req['i_owner'] = dict(ordinary=3,repairs=2,repair_paused=False)
        result['availability']='READY'
        self.finish(order)
        ref = 'c-result-'+str(gap['id'])
        event = self.db.execute('SELECT * FROM receipt_event WHERE ref=?',(ref,)).fetchone()
        payload = json.loads(event['request'])
        self.assertEqual(payload['changes'][0]['tableName'],row['table_name'])
        client,send = Mock(),Mock()
        client.request.return_value = (202,reply(payload,'submitted'))
        self.assertFalse(dispatch.i_result.notify(self.db,{},self.now,send))
        finance.advance(self.db,client,self.now)
        self.assertTrue(dispatch.i_result.notify(self.db,{},self.now+10,send))
        self.assertIn('收支单已提交生成',send.call_args.args[3])

    def test_c_new_brand_backfills_submit_once_and_notify_on_no_match(self):
        database = 'd_root_project_new_brand_db'
        for table, status in [('pdd_shop_live_daily_data','completed'), ('pdd_shop_video_daily_data','empty')]:
            with self.subTest(table=table), patch.dict(GENERIC, {'C':(
                    'pdd_daily.01234567890123456789',table,database,'stat_date')}):
                order = self.order('C')
                row,gap,req,result = order
                req['i_owner'] = dict(ordinary=3,repairs=2,repair_paused=False)
                result.update(status=status,availability='EMPTY' if status=='empty' else 'READY',
                              rows_count=0 if status=='empty' else 8)
                client = Mock()
                client.sources = {**finance.SOURCES,database:'new-brand'}
                self.finish(order,enabled=client)
                self.finish(order,enabled=client)
                ref = 'c-result-'+str(gap['id'])
                event = self.db.execute('SELECT * FROM receipt_event WHERE ref=?',(ref,)).fetchone()
                payload = json.loads(event['request'])
                self.assertEqual(payload['changes'],[dict(sourceDatabaseId='new-brand',
                                  tableName=table,businessDates=[row['period']])])
                client.request.return_value = (202,reply(payload,'no_match'))
                self.assertTrue(finance.advance(self.db,client,self.now))
                client.request.assert_called_once_with('POST',payload)
                cfg = dict(recipient='test',lark_node='node',lark_entry='cli')
                ack = Mock(returncode=0,stdout='{"message_id":"ack"}')
                with patch.object(dispatch.subprocess,'run',return_value=ack) as send:
                    self.assertTrue(dispatch.i_result.notify(self.db,cfg,self.now,dispatch.send_outbox))
                    self.assertFalse(dispatch.i_result.notify(self.db,cfg,self.now+70,dispatch.send_outbox))
                    self.assertEqual(send.call_count,1)
                    args = send.call_args.args[0]
                    self.assertIn('未匹配到生成规则',args[args.index('--text')+1])

    def test_four_owners_submit_once_wait_for_result_and_retry_only_message(self):
        for machine in OWNERS:
            with self.subTest(machine=machine):
                order=self.order(machine)
                row,gap,_,result=order
                result['affected_business_dates']=['2026-12-07',row['period']]
                self.finish(order)
                self.finish(order)
                ref=machine.lower()+'-result-'+str(gap['id'])
                event=self.db.execute('SELECT * FROM receipt_event WHERE ref=?',(ref,)).fetchone()
                payload=json.loads(event['request'])
                self.assertEqual(payload['changes'],[dict(tableName=row['table_name'],
                    sourceDatabaseId='voyager' if machine=='D' else 'root-financial-analysis',
                    businessDates=['2026-12-07','2026-12-08'])])
                client=Mock()
                client.request.side_effect=[(202,reply(payload,'pending','no_match')),
                                             (200,reply(payload,'submitted','no_match'))]
                notify = dispatch.i_result.notify if machine=='I' else dispatch.h_result.notify
                send=Mock()
                finance.advance(self.db,client,self.now)
                self.assertFalse(notify(self.db,{},self.now,send))
                send.assert_not_called()
                finance.advance(self.db,client,self.now+11)
                self.assertTrue(notify(self.db,{},self.now+12,send))
                self.assertFalse(notify(self.db,{},self.now+13,send))
                self.assertTrue(notify(self.db,{},self.now+75,send))
                self.assertEqual(send.call_args_list[0],send.call_args_list[1])
                self.assertEqual(send.call_args.args[2],ref)
                body=send.call_args.args[3]
                self.assertEqual(body.count('收支单已提交生成'),1)
                self.assertIn('未匹配到生成规则',body)
                with self.db:
                    self.db.execute("UPDATE notification SET receipt='ack' WHERE id=?",(ref,))
                self.assertFalse(notify(self.db,{},self.now+150,send))
                self.assertFalse(finance.advance(self.db,client,self.now+150))
                self.assertEqual(client.request.call_count,2)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],4)

    def test_d_recovery_audit_of_a_completed_backfill_has_one_finance_event(self):
        order=self.order('D','delivery_audit')
        row,gap,req,result=order
        req.update(h_recovery=True,h_owner={'read_only':True})
        result.pop('run_id')
        result.update(ref=req['ref'],observation_only=True,attempts=1,report_id='report-1',
                      affected_business_dates=[row['period']])
        self.finish(order)
        self.finish(order)
        events=self.db.execute('SELECT ref,request FROM receipt_event').fetchall()
        self.assertEqual(len(events),1)
        self.assertEqual(events[0]['ref'],'d-result-'+str(gap['id']))
        self.assertEqual(json.loads(events[0]['request'])['changes'],[
            dict(sourceDatabaseId='voyager',tableName=row['table_name'],businessDates=[row['period']])])
        send=Mock()
        self.assertFalse(dispatch.h_result.notify(self.db,{},self.now,send))
        client=Mock()
        client.request.return_value=(202,reply(json.loads(events[0]['request']),'no_match'))
        self.assertTrue(finance.advance(self.db,client,self.now))
        self.assertTrue(dispatch.h_result.notify(self.db,{},self.now+1,send))
        self.assertIn('未匹配到生成规则',send.call_args.args[3])

    def test_read_only_no_write_evidence_does_not_trigger_receipt(self):
        for change in (dict(started=False),dict(attempts=0),dict(confirmed_not_started=True),
                       dict(original_ref='another'),dict(report_id=None),dict(round_finished=False)):
            order=self.order('D','delivery_audit')
            req,result=order[2:]
            req.update(h_recovery=True,h_owner={'read_only':True})
            result.pop('run_id')
            result.update(ref=req['ref'],observation_only=True,attempts=1,report_id='report-1')
            result.update(change)
            self.finish(order)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],0)

    def test_h_and_k_recovery_with_verified_run_is_not_a_preflight(self):
        for machine,status in [('H','completed'),('K','empty')]:
            with self.subTest(machine=machine):
                order=self.order(machine,'delivery_audit')
                row,gap,req,result=order
                req.update(h_recovery=True,h_owner={'read_only':True})
                result.update(ref=req['ref'],observation_only=True,attempts=1,status=status,
                              rows_count=0 if status=='empty' else 3)
                self.finish(order)
                self.finish(order)
                ref=machine.lower()+'-result-'+str(gap['id'])
                events=self.db.execute('SELECT request FROM receipt_event WHERE ref=?',(ref,)).fetchall()
                self.assertEqual(len(events),1)
                self.assertEqual(json.loads(events[0]['request'])['changes'][0]['tableName'],row['table_name'])

    def test_delivery_audit_and_empty_are_eligible(self):
        for machine in OWNERS:
            order=self.order(machine,'delivery_audit')
            order[3].update(status='empty',platform_empty=True,rows_count=0)
            self.finish(order)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event WHERE outcome IS NULL').fetchone()[0],4)

    def test_no_request_on_failed_or_unstarted_or_pilot_or_disabled(self):
        for machine in OWNERS:
            for change in ({'status':'failed'}, {'started':False,'confirmed_not_started':True},
                           {'observation_only':True},{'status':'wait','terminal':False,'started':False,
                            'round_finished':False,'run_id':None}):
                order=self.order(machine)
                order[3].update(change)
                self.finish(order)
            self.finish(self.order(machine),False)
            order=self.order(machine)
            order[2]['pilot']=True
            self.finish(order)
        self.assertEqual(self.db.execute('SELECT count(*) FROM receipt_event').fetchone()[0],0)

    def test_old_receipt_route_and_conflicting_table(self):
        order=self.order('K')
        del order[3]['plan']
        self.finish(order)
        order=self.order('D')
        order[3]['plan']['table']='wrong'
        self.finish(order)
        events=list(self.db.execute('SELECT * FROM receipt_event ORDER BY rowid'))
        self.assertIsNone(events[0]['outcome'])
        self.assertIn('jd_union_settlement_daily',events[0]['request'])
        self.assertIn('未提交',events[1]['outcome'])
        send=Mock()
        self.assertTrue(dispatch.h_result.notify(self.db,{},self.now,send))
        self.assertIn('未提交',send.call_args.args[3])

    def test_generic_dispatch_paths(self):
        for machine in GENERIC:
            order=self.order(machine)
            self.finish(order)
            ref='recovery-'+str(order[1]['id'])
            request=self.db.execute('SELECT request FROM receipt_event WHERE ref=?',(ref,)).fetchone()
            payload=json.loads(request[0])
            self.assertEqual(payload['changes'][0]['tableName'],GENERIC[machine][1])
            client=Mock()
            result=reply(payload,'submitted')
            result['data']['dates'][0]['matchedRuleIds']=['rule-1','rule-2']
            client.request.return_value=(202,result)
            finance.advance(self.db,client,self.now)
            with (patch.object(dispatch,'latest',return_value=dict(order[0],state='READY')),
                  patch.object(dispatch,'verify',return_value=True),
                  patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"ack"}')) as send):
                cfg=dict(recipient='test',lark_node='node',lark_entry='cli')
                self.assertTrue(dispatch.notify_recovery(self.db,None,cfg,self.now))
                self.assertFalse(dispatch.notify_recovery(self.db,None,cfg,self.now+70))
                self.assertEqual(send.call_count,1)
                self.assertIn('收支单已提交生成',send.call_args.args[0][send.call_args.args[0].index('--text')+1])
            client.request.assert_called_once_with('POST',payload)

    def test_source_mapping_requires_explicit_id_and_is_isolated(self):
        db_name='d_root_project_new_brand_db'
        plan=dict(database=db_name,table='pdd_shop_video_daily_data',date_column='stat_date')
        finance.register(self.db,'unmapped',plan,'2026-12-06',self.now)
        self.assertIn('尚未配置',self.db.execute('SELECT outcome FROM receipt_event').fetchone()[0])
        with patch.dict(os.environ,{'RPA_RECEIPT_TOKEN':'isolated'}):
            cfg=dict(receipt_backfills_origin='https://example.invalid',receipt_source_ids={db_name:'fixture'})
            client=finance.configured_client(cfg)
            self.assertEqual(finance.scope(plan,'2026-12-06',sources=client.sources)['sourceDatabaseId'],'fixture')
            self.assertNotIn(db_name,finance.SOURCES)
            with self.assertRaises(ValueError):
                finance.configured_client(dict(cfg,receipt_source_ids={ROOT:'wrong'}))

    def test_manual_agent_keeps_dates(self):
        dates=['2026-12-01','2026-12-02']
        job=dict(id='manual',state='AGENT_RUNNING')
        with patch.object(agent_backfill,'execute') as write:
            agent_backfill.update_job(None,job,'FILLED','已补齐',8,receipt_verified=True,affected=dates)
            self.assertEqual(json.loads(write.call_args.args[2][0]),dates)
        job.update(source_type='rpa_J',job_code='mogujie-account-detail',table_name='mogujie_account_detail',
                   state='FILLED',period='2026-12-01',verified_rows=8,account_name='测试店铺',
                   native_spec=json.dumps(dict(receipt_verified=True,via_agent=True,
                       plan=dict(database=ROOT,table='mogujie_account_detail',affected_business_dates=dates))))
        with patch.object(finance,'query',return_value=[job]):
            finance.scan_manual(self.db,None,self.now)
            finance.scan_manual(self.db,None,self.now+30)
        payload=json.loads(self.db.execute('SELECT request FROM receipt_event').fetchone()[0])
        self.assertEqual(payload['changes'][0]['businessDates'],dates)
