import json
import unittest
from unittest.mock import Mock, patch

import h_accounts
import test_h_direct_repair as fixtures
import unknown_dispatch as d


class HOutcome(unittest.TestCase):
    setUp=fixtures.DirectRepair.setUp
    observe=fixtures.DirectRepair.observe
    gap=fixtures.DirectRepair.gap
    finish=fixtures.DirectRepair.finish
    next_request=fixtures.DirectRepair.next_request

    def notices(self):
        return self.db.execute("SELECT * FROM notification").fetchall()

    def no_business_reads(self):
        for name in ('latest','query','one','verify','message_rows','unresolved','audited_runs','plan_ok'):
            self.enterContext(patch.object(d,name,side_effect=AssertionError(name)))

    def send_once(self):
        cfg=dict(lark_node='node',lark_entry='cli',recipient='test')
        with patch.object(d.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"om_test"}')) as send:
            for _ in range(2):
                d.notify(self.db,None,cfg)
            send.assert_called_once()
        self.assertEqual(self.notices()[0]['receipt'],'om_test')

    def test_final_without_plan_job_or_database(self):
        req=self.next_request()
        self.no_business_reads()
        result=dict(ref=req['ref'],round_finished=True,status='completed',started=True,rows_count=5)
        for _ in range(2):
            self.finish(req,result)
        self.assertEqual(self.gap()['attempts'],1)
        self.assertEqual(len(self.notices()),1)
        self.assertIn('执行端报告已补齐，共 5 条',self.notices()[0]['body'])
        self.assertNotIn('核验',self.notices()[0]['body'])
        self.send_once()

    def test_release_interrupted_does_not_lose_or_duplicate_notice(self):
        req=self.next_request()
        self.no_business_reads()
        answer=dict(status='empty',round_finished=True,started=True)
        with patch.object(d,'release',side_effect=OSError), self.assertRaises(OSError):
            self.finish(req,answer)
        self.assertIn('确认无数据',self.notices()[0]['body'])
        self.assertTrue(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        self.send_once()
        self.finish(req,answer)
        self.assertEqual(self.gap()['attempts'],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        self.assertEqual(len(self.notices()),1)

    def test_source_final_definitive_failure_without_fabricated_repair(self):
        for _ in range(3):
            self.finish(self.next_request(),dict(status='failed',started=True,terminal=True))
            self.assertFalse(self.notices())
        req=self.next_request()
        self.no_business_reads()
        self.finish(req,dict(status='failed',started=False,round_finished=True,code_changes=0,
                             reason_code='no_code_defect',reason='token=secret'))
        body=self.notices()[0]['body']
        for part in ('未补齐','回补：3 次','已确认 0 次','未查到可修复'):
            self.assertIn(part,body)
        self.assertNotIn('secret',body)
        self.send_once()

    def test_wait_and_unknown_cannot_create_result(self):
        self.finish(self.next_request(),dict(status='wait',started=False))
        self.finish(self.next_request(),dict(status='uncertain'))
        self.assertFalse(self.notices())
        self.assertEqual(self.gap()['state'],'uncertain')

    def test_offline_only_polls_accepted_session_past_deadline(self):
        req=self.next_request()
        self.no_business_reads()
        packet=dict(req=req,guard=True,submission_started=True,session='existing',remote_deadline=self.now-5)
        answer=dict(ref=req['ref'],status='completed',round_finished=True,started=True)
        def active():
            return self.db.execute('SELECT * FROM dispatch').fetchall()
        with patch.object(d,'remote_poll',return_value=answer) as poll,patch.object(d,'release') as release:
            d.poll_accepted_h(self.db,active())
            poll.assert_not_called()
            with self.db:
                self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
            for _ in range(2):
                d.poll_accepted_h(self.db,active())
            poll.assert_called_once()
            release.assert_not_called()
            self.send_once()
            d.run_flight(self.db,None,active()[0],automatic=True)
            release.assert_called_once()
            poll.assert_called_once()
            self.assertFalse(active())
            self.assertEqual(self.gap()['attempts'],1)

    def test_source_final_can_reference_previous_run(self):
        self.finish(self.next_request(),dict(status='failed',started=True,terminal=True,run_id='old'))
        self.finish(self.next_request(),dict(status='failed',started=True,round_finished=True,
                                             run_id='old',summary='平台已停止提供当天的报表'))
        self.assertEqual(self.gap()['attempts'],1)
        self.assertIn('平台已停止提供当天的报表',self.notices()[0]['body'])

    def test_early_batch_without_dispatch_only_new_gap(self):
        since=self.now-1000
        d.enqueue_h_recovery(self.db,since)
        self.row.update(state='READY',reported_at='2026-12-09 10:20:00')
        self.observe(self.row)
        self.no_business_reads()
        self.clock.return_value+=86400
        d.enqueue_h_recovery(self.db,self.clock.return_value)
        req=json.loads(self.db.execute('SELECT receipt FROM dispatch').fetchone()[0])['req']
        self.assertEqual(req['phase'],'delivery_audit')
        self.finish(req,dict(status='empty',round_finished=True,attempts=1,code_changes=0,runs=1))
        self.assertIn('回补：1 次',self.notices()[0]['body'])
        self.send_once()
        d.enqueue_h_recovery(self.db,self.clock.return_value+3600)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_legacy_gap_does_not_trigger_new_batch(self):
        self.row.update(state='READY',reported_at='2026-12-09 10:20:00')
        self.observe(self.row)
        d.enqueue_h_recovery(self.db,self.now+86400)
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_audit_answer_does_not_require_proof(self):
        req=self.next_request()
        packet=dict(req=req,session='original',guard=True,submission_started=True,
                    result=dict(status='uncertain'),audit_needed=True)
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        self.no_business_reads()
        answer=dict(original_ref=req['ref'],status='completed',round_finished=True)
        with patch.object(d,'poll_remote_until',return_value=answer):
            d.run_flight(self.db,None,self.db.execute('SELECT * FROM dispatch').fetchone(),automatic=True)
        self.assertIn('已补齐',self.notices()[0]['body'])
        self.assertIn('次数未确认',self.notices()[0]['body'])


class HAccounts(unittest.TestCase):
    def test_vip_login_and_advertiser_are_distinct(self):
        row=dict(source_type='rpa_H',job_code=h_accounts.VIP.task,table_name=h_accounts.VIP.table,
                 account_id=7,account_name='Shop A')
        mapping=dict(name='Shop A',shop='entry',target='86')
        worker=dict(routes={h_accounts.VIP.task:dict(accounts={'7':mapping})})
        with patch.object(h_accounts,'get_worker',return_value=worker):
            self.assertEqual(h_accounts.routing(None,row),dict(shop='entry',advertiser_id='86'))
            self.assertIsNone(h_accounts.routing(None,dict(row,account_name='other')))

    def test_kuaishou_by_agent_and_scope(self):
        row=dict(source_type='rpa_H',job_code='kuaishou-agent-account-analysis',period='2026-12-01',
                 table_name='kuaishou_agent_account_full_site_daily',account_name='Shop A',
                 account_id=h_accounts.ks_key('full_site','123'))
        with patch.object(h_accounts,'query',return_value=[dict(agent_id=123),dict(agent_id=999)]):
            self.assertEqual(h_accounts.routing(None,row),dict(scope='full_site',agent_id='123'))
            row['table_name']='kuaishou_agent_account_non_full_site_daily'
            self.assertIsNone(h_accounts.routing(None,row))
