import json
import unittest
from unittest.mock import patch

import h_dispatch_slots as slots
import storage
import test_i_dispatch_slots as fixtures
import unknown_agent as agent
import unknown_dispatch as d
from unknown_watch import observe_indexed


class CGSlots(unittest.TestCase):
    setUp = fixtures.DualSlotTests.setUp
    enqueue = fixtures.DualSlotTests.enqueue

    def c_order(self):
        self.enqueue()
        f=self.db.execute("SELECT * FROM dispatch WHERE machine='rpa_C'").fetchone()
        self.assertIsNotNone(f)
        return f,json.loads(f['receipt'])['req']

    def finish_c(self,flight,req,**result):
        gap=self.db.execute('SELECT * FROM gap WHERE id=?',(flight['gap_id'],)).fetchone()
        with (patch.object(d.time,'time',return_value=self.now),patch.object(d,'release'),
              patch.object(d,'latest',side_effect=AssertionError('controller verification'))):
            return d.complete(self.db,None,flight,gap,req,dict(ref=req['ref'],**result))

    def test_c_owner_daily_alias_three_access_failures_then_two_repairs(self):
        self.add(1,'rpa_C','pdd_daily.abc','pdd_shop_video_daily_data','店 [shop]')
        for i in range(5):
            f,req=self.c_order()
            self.assertEqual(req['phase'],'execute' if i<3 else 'repair')
            self.assertNotIn('git_repair_tool',req)
            text=agent.remote_instruction(req)
            self.assertIn('C 机',text)
            self.assertNotIn('rpa-I-project',text)
            self.assertIn('店 [shop]',text)
            if i<3:
                self.finish_c(f,req,status='blocked',started=False,access_failure=('login','captcha','rate_limit')[i])
            else:
                self.assertNotIn('h_parallel',req)
                self.assertIn('本地 Git',text)
                self.finish_c(f,req,status='failed',run_id='run'+str(i),started=True,terminal=True,
                              repair_used=True,change_id=str(i)*40,reason='正常路径仍未通过')
            self.now+=1900
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM notification').fetchone()[0],int(i==4))
        n=self.db.execute('SELECT * FROM notification').fetchone()
        self.assertTrue(n['id'].startswith('c-result-'))
        self.assertIn('C 机',n['body'])
        self.assertIn('UNKNOWN',n['body'])
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0],5)

    def test_c_durable_result_and_no_controller_reads(self):
        for index,state in enumerate(('READY','EMPTY','UNKNOWN'),1):
            self.add(index,'rpa_C','pdd_daily.abc','pdd_shop_transaction_daily_data','P [shop]')
            f,req=self.c_order()
            self.finish_c(f,req,status=state,started=True,terminal=True,round_finished=True,
                          run_id=f'run{index}',repair_used=False,rows_count=int(index==1))
            self.finish_c(f,req,status=state,started=True,terminal=True,round_finished=True,
                          run_id=f'run{index}',repair_used=False)
            n=self.db.execute('SELECT * FROM notification ORDER BY rowid DESC LIMIT 1').fetchone()
            self.assertIn(state,n['body'])
            self.assertTrue(n['id'].startswith('c-result-'))
        self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],3)
        with patch.object(d,'send_outbox') as send:
            d.notify(self.db,None,{})
            send.assert_called_once()
            self.assertTrue(send.call_args.args[2].startswith('c-result-'))

    def test_c_unknown_keeps_original_and_no_fault_notice(self):
        self.add(1,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','P [shop]')
        f,req=self.c_order()
        self.assertEqual(self.finish_c(f,req,status='uncertain',failure_kind='capability'),'owner_audit')
        with self.db:
            packet=dict(req=req,submission_started=True,submitted_at=self.now)
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        d.check_receiver_stall(self.db,self.now+601)
        d.check_receiver_stall(self.db,self.now+605)
        self.assertEqual(self.db.execute('SELECT kind FROM c_stall').fetchall()[0][0],'queue')
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0],0)
        self.assertEqual(self.db.execute('SELECT id FROM dispatch').fetchone()[0],req['ref'])
        self.assertIn('只读追查',agent.remote_instruction(dict(req,phase='audit',original_ref=req['ref'])))
        self.assertFalse(d.i_result.active(dict(req,source='rpa_J')))
        self.assertFalse(d.i_result.active(dict(req,source='rpa_G',i_owner=None)))
        self.assertFalse(d.i_result.active(dict(req,i_owner=None)))

    def test_c_rejects_wrong_ledger_and_reuses_candidate_without_spending_attempts(self):
        self.add(1,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','P [shop]')
        with self.db:
            self.db.execute("UPDATE gap SET attempts=3")
        f,req=self.c_order()
        self.assertEqual(self.finish_c(f,req,status='READY',ledger_id=2,terminal=True),'owner_audit')
        self.finish_c(f,req,status='wait',reason_code='lock_busy',case='c'*32,change_id='a'*40,
                      production_unchanged=True,started=False,repair_used=False)
        self.now+=d.COOLDOWN+1
        _,retry=self.c_order()
        self.assertEqual(retry['i_owner']['repairs'],2)
        self.assertIn('c'*32,agent.remote_instruction(retry))
        self.assertIn('a'*40,agent.remote_instruction(retry))
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())

    def test_c_admission_is_local_and_does_not_change_i(self):
        self.add(1,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','P [shop]')
        gap_id=self.db.execute('SELECT id FROM gap').fetchone()[0]
        with self.db:
            d.c_owner.admission(self.db,gap_id,True,self.now)
        d.check_receiver_stall(self.db,self.now+1801)
        self.assertEqual(self.db.execute('SELECT kind FROM c_stall').fetchone()[0],'lock')
        self.assertFalse(self.db.execute('SELECT 1 FROM i_receiver_incident').fetchone())
        with self.db:
            d.c_owner.admission(self.db,gap_id,False,self.now+1802)
        d.check_receiver_stall(self.db,self.now+1803)
        self.assertFalse(self.db.execute('SELECT 1 FROM c_stall').fetchone())

    def add(self, i, source, job, table, name, account=None, execution=False):
        row = dict(id=i, source_type=source, job_code=job, table_name=table,
                   account_id=account, account_name=name, period='2026-12-12', period_type='day',
                   state='UNKNOWN', reason='failed', reported_at=self.start, rows_count=0)
        self.rows[i] = row
        with self.db:
            observe_indexed(self.db, row, self.now-1000, indexed_since='2026-12-13 00:00:00')
            if execution:
                self.db.execute("""INSERT INTO history SELECT ?, id, 'check', ?, ? FROM gap WHERE ledger=?""",
                                (str(i), json.dumps({'plan': {'table': table}}), self.now-60, i))

    def test_both_machines_can_execute_two_and_keep_original_contract(self):
        # Exercise the second platform on G synthetically. Production routing stays unchanged.
        for i, source in ((1, 'rpa_C'), (4, 'rpa_G')):
            self.add(i, source, 'pdd-financial-cash-flow', 'pdd_financial_cash_flow', 'P', 10, True)
            self.add(i+1, source, 'jd_financialanalysis.'+'a'*20,
                     'jd_promotion_account_section_daily_data', 'J [1234567]', execution=True)
            self.add(i+2, source, 'alimama_reports.'+'b'*20, 'alimama_universal_campaign_data',
                     'A [alimama_demo]', execution=True)
            pair = self.enqueue()
            self.assertEqual(set(pair), {source, source+'#2'})
            flights = slots.reservations(self.db, source)
            self.assertEqual(pair, self.enqueue())
            with (patch.object(d.time, 'time', return_value=self.now),
                  patch.object(d, 'latest', side_effect=lambda _,g:self.rows[g['ledger']]),
                  patch.object(d, 'held', return_value=True) as held,
                  patch('solution_memory.lookup', return_value=dict(status='ok', cases=[])),
                  patch.object(d, 'plan_ok', return_value=True),
                  patch.object(d, 'poll_remote_until', return_value=None) as poll):
                for pos, flight in enumerate(flights):
                    d.run_flight(self.db, None, flight, automatic=True)
                    req = poll.call_args.args[0]
                    self.assertEqual(req['phase'], 'execute')
                    self.assertNotIn('h_owner', req)
                    self.assertIn('needs_exclusive', agent.remote_instruction(req))
                    peer = held.call_args.kwargs['h_peer']
                    self.assertEqual(peer[0], flights[1-pos]['id'])
                    with patch.object(storage, 'one') as one:
                        storage.overlapping_backfill(None, source, 'tbl', '2026-12-12', h_peer=peer)
                        _, sql, args = one.call_args.args
                        self.assertIn(peer[0], args)
                        self.assertIn("id=%s AND state='AUTO_HELD' AND job_code=%s AND table_name=%s", sql)
                        self.assertIn('SUBSTRING_INDEX', sql)
            with self.db:
                self.db.execute('DELETE FROM dispatch')
                self.db.execute("UPDATE gap SET state='closed'")

    def test_alias_conflicts_unknown_jobs_same_platform_and_refill(self):
        self.add(1,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','P [shop]')
        self.add(2,'rpa_C','pdd_review.abc','pdd_shop_review_daily_data','P2 [shop2]')
        self.add(3,'rpa_C','alimama_reports.xyz','alimama_universal_campaign_data','A [SHOP]')
        self.add(4,'rpa_C','other','other_table','U',4)
        self.add(5,'rpa_C','weixin-spend.demo','wechat_shop_live_ad_daily_data','W')
        self.assertEqual(len(self.enqueue()),1)
        self.add(6,'rpa_C','weixin-spend.demo','wechat_shop_live_ad_daily_data','W',6)
        self.assertEqual(self.enqueue()['rpa_C#2'], self.rows[6]['table_name'])
        with self.db:
            self.db.execute("DELETE FROM dispatch WHERE machine='rpa_C'")
        self.assertEqual(self.enqueue()['rpa_C'], self.rows[2]['table_name'])

    def test_old_requests_repairs_and_desktop_wait_exclusive(self):
        self.add(1,'rpa_G','pdd-financial-cash-flow','pdd_financial_cash_flow','P',1)
        self.enqueue()
        flight = slots.reservations(self.db,'rpa_G')[0]
        req = json.loads(flight['receipt'])['req']
        for phase in ('repair','prepare_repair','audit','delivery_audit'):
            self.assertIsNone(slots.family(dict(req,phase=phase)))
        self.assertIsNone(slots.family(dict(req,previous={'cg_exclusive': True})))
        req.pop('h_parallel')
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=?", (json.dumps({'req':req}),))
        self.add(2,'rpa_G','weixin-spend.demo','wechat_shop_live_ad_daily_data','W',2)
        self.assertEqual(len(self.enqueue()),1)
        self.assertIsNone(d.slot_policy('rpa_E'))
        self.assertIsNone(d.slot_policy('rpa_J'))

    def test_unstarted_shared_desktop_wait_retries_alone_without_using_attempt(self):
        self.add(1,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','P [shop]')
        self.enqueue()
        flight = slots.reservations(self.db,'rpa_C')[0]
        req = json.loads(flight['receipt'])['req']
        gap = self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(d.time,'time',return_value=self.now),
              patch.object(d,'latest',return_value=self.rows[1]),patch.object(d,'release')):
            d.complete(self.db,None,flight,gap,req,dict(status='wait', started=False,
                       needs_exclusive=True,reason='共享桌面'))
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0],0)
        self.assertTrue(json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])['cg_exclusive'])
        self.now += d.COOLDOWN + 10
        self.enqueue()
        self.add(2,'rpa_C','weixin-spend.demo','wechat_shop_live_ad_daily_data','W',2)
        self.assertEqual(self.enqueue(),{'rpa_C':'pdd_shop_live_daily_data'})
