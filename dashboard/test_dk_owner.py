import json
import unittest
from unittest.mock import Mock, patch

import h_dispatch_slots as slots
import storage
import test_i_dispatch_slots as fixtures
import unknown_agent as agent
import unknown_dispatch as d
from unknown_watch import observe_indexed


def mark_running(db, gap_id, now):
    """Model a real active turn across a simulated 30-minute desktop cooldown."""
    row=db.execute('SELECT id,receipt FROM dispatch WHERE gap_id=?',(gap_id,)).fetchone()
    receipt=json.loads(row['receipt'])
    receipt.update(guard=True,submission_started=True,request_id='request-2',session='active-2',
                   receiver='rpa_D',execution_watch=dict(session='active-2',turn=1,ref=row['id'],since=now))
    with db:
        db.execute('UPDATE dispatch SET receipt=? WHERE id=?',(json.dumps(receipt),row['id']))
        d.task_budget.bind(db,gap_id,receipt,now)


class DKOwner(unittest.TestCase):
    def setUp(self):
        fixtures.DualSlotTests.setUp(self)
        # These fixtures exercise legacy agent routes, independently of the
        # machine's live C/D direct-routing rollout switches.
        if isinstance(self, DKOwner):
            from tempfile import TemporaryDirectory
            from pathlib import Path
            runtime = self.enterContext(TemporaryDirectory())
            self.enterContext(patch.object(d, 'RUNTIME', Path(runtime)))
    enqueue = fixtures.DualSlotTests.enqueue

    def add(self, i, source, job, **values):
        row = dict(id=i, source_type=source, job_code=job, table_name=slots.BY_SOURCE[source][job][1][0],
                   account_id=i, account_name=f'Shop {i}', period='2026-10-01', period_type='day',
                   state='UNKNOWN', reason='failure', reported_at=self.start, rows_count=0)
        row.update(values)
        self.rows[i] = row
        with self.db:
            observe_indexed(self.db, row, self.now-1000, indexed_since='2026-12-13 00:00:00')

    def gap(self, ledger):
        return self.db.execute('SELECT * FROM gap WHERE ledger=?',(ledger,)).fetchone()

    def request(self, ledger):
        self.now = max(self.now,self.gap(ledger)['due']+1)
        self.enqueue()
        flight = self.db.execute('SELECT receipt FROM dispatch WHERE gap_id=?',(self.gap(ledger)['id'],)).fetchone()
        return json.loads(flight[0])['req'] if flight else None

    def finish(self, req, **result):
        with (patch.object(d.time,'time',return_value=self.now),patch.object(d,'release'),
              patch.object(d,'latest',side_effect=AssertionError('unexpected business read'))):
            flight=self.db.execute('SELECT * FROM dispatch WHERE id=?',(req['ref'],)).fetchone()
            return d.complete(self.db,None,flight or {'id':req['ref']},self.gap(req['scope']['ledger_id']),req,result)

    def test_k_switch_diagnostics_limited_to_alliance_orders(self):
        self.add(1,'rpa_K','douyin-buyin-alliance-order')
        req=self.request(1)
        prompt=agent.remote_instruction(req)
        self.assertIn('shop_switcher.py',prompt)
        self.assertIn('禁止手工更新 availability_backfill_job',prompt)
        for delta in [dict(job_code='douyin-buyin-service-fee'),dict(table='another_table')]:
            self.assertNotIn('shop_switcher.py',agent.remote_instruction(dict(req,scope=dict(req['scope'],**delta))))

    def test_k_notice_counts_completed_runs_not_reservations(self):
        self.add(1,'rpa_K','douyin-buyin-alliance-order')
        ordinary=dict(kind='ordinary',started=True,outcome='failed',at='2026-12-17T14:12:20+08:00')
        self.finish(self.request(1),status='failed',started=True,terminal=True,attempts=[ordinary])
        fix=dict(kind='repair',started=True,outcome='failed',run_id='first')
        self.finish(self.request(1),status='completed',started=True,terminal=True,repair_used=True,
                    change_id='same',round_finished=True,attempts=[
                        ordinary,dict(ordinary,at='2026-12-17T15:46:36+08:00'),
                        dict(fix,started=False),fix,dict(fix,run_id='second',outcome='completed')])
        body=self.db.execute('SELECT body FROM notification').fetchone()[0]
        self.assertIn('4 次（含改代码后重试 2 次）',body)
        self.assertIn('已确认 1 次',body)

    def test_d_new_recovery_audit_uses_report_day_not_business_period(self):
        self.db.commit()
        d.enqueue_h_recovery(self.db,self.now-2000)
        self.add(1,'rpa_D','voyage:shopee_vn_sales_orders')
        self.now+=86400
        self.add(2,'rpa_D','five_rpa:tiktok_creator',reported_at=self.start.replace(day=14))
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered',due=0")
        d.enqueue_h_recovery(self.db,self.now)
        flight=self.db.execute("SELECT * FROM dispatch").fetchone()
        self.assertEqual(flight['phase'],'delivery_audit')
        self.assertEqual(flight['gap_id'],self.gap(1)['id'])

    def test_independent_slots_original_receivers_and_mysql_guards(self):
        self.add(1,'rpa_D','five_rpa:tiktok_creator')
        self.add(2,'rpa_D','voyage:tiktok_us_orders')
        self.add(3,'rpa_D','voyage:shopee_vn_sales_orders')
        self.add(4,'rpa_D','voyage:amazon_us_orders')
        self.add(5,'rpa_K','jd-logistics')
        self.add(6,'rpa_K','jd-union-settlement-daily')
        self.add(7,'rpa_K','douyin-buyin-service-fee')
        self.assertEqual(self.enqueue(),{'rpa_D':self.rows[1]['table_name'],'rpa_D#2':self.rows[3]['table_name'],
                                         'rpa_D#3':self.rows[4]['table_name'],
                                         'rpa_K':self.rows[5]['table_name'],'rpa_K#2':self.rows[7]['table_name']})
        for source,receiver in [('rpa_D','rpa_D'),('rpa_K','rpa_K_code')]:
            flights=slots.reservations(self.db,source)
            for pos,flight in enumerate(flights):
                req=json.loads(flight['receipt'])['req']
                self.assertEqual(req['phase'],'execute')
                with patch.object(agent,'link_for',return_value=(source,{})):
                    self.assertEqual(agent.remote_target(req)[0],receiver)
                    self.assertEqual(agent.remote_target(dict(req,phase='repair'))[0],receiver)
                    self.assertEqual(agent.remote_target(dict(req,phase='audit',original_receiver=receiver))[0],receiver)
                    self.assertEqual(agent.remote_target(dict(req,phase='delivery_audit'))[0],source)
                text=agent.remote_instruction(req)
                self.assertIn('并行采集单',text)
                self.assertNotIn('H 机',text)
                self.assertNotIn('唯品会',text)
                self.assertEqual(req['h_owner'],dict(ordinary=3,repairs=2,repair_paused=False))
                with (patch.object(d.time,'time',return_value=self.now),
                      patch.object(d,'latest',return_value=self.rows[req['scope']['ledger_id']]),
                      patch.object(d,'held',return_value=True) as held,patch.object(d,'poll_remote_until',return_value=None) as send):
                    d.run_flight(self.db,None,flight,automatic=True)
                    send.assert_called_once()
                    options=held.call_args.kwargs
                    peers=options['h_peers'] if source=='rpa_D' else (options['h_peer'],)
                    self.assertEqual({p[0] for p in peers},{f['id'] for f in flights if f['id']!=flight['id']})
                    with patch.object(storage,'one') as one:
                        storage.overlapping_backfill(None,source,'table','2026-10-01',**options)
                        _,sql,args=one.call_args.args
                        self.assertEqual(sql.count('%s'),len(args))
                        self.assertEqual(sql.count("state='AUTO_HELD'"),len(peers))
                        for peer in peers:
                            self.assertIn(peer[0],args)

    def test_five_independent_d_slots_and_refill_only_the_vacant_slot(self):
        # Simulate two future independent integrations without allowing them in production.
        extra = {f'test{i}':(f'platform{i}',(f'table{i}',)) for i in (5,6)}
        with patch.dict(slots.D_GROUPS, extra), patch.object(slots,'D_COLLECTION_LIMIT',5):
            for i,job in enumerate(('five_rpa:tiktok_creator','voyage:shopee_vn_sales_orders',
                    'voyage:amazon_us_orders','voyage:temu_product_sales_management','test5','test6'),1):
                self.add(i,'rpa_D',job)
            self.assertEqual(len(self.enqueue()),5)
            before={f['machine']:f['id'] for f in slots.reservations(self.db,'rpa_D')}
            with (patch.object(d.time,'time',return_value=self.now),
                  patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
                  patch.object(d,'held',return_value=True) as held,
                  patch.object(d,'poll_remote_until',return_value=None) as send):
                for flight in slots.reservations(self.db,'rpa_D'):
                    d.run_flight(self.db,None,flight,automatic=True)
                    refs={p[0] for p in held.call_args.kwargs['h_peers']}
                    self.assertEqual(refs,set(before.values())-{flight['id']})
                self.assertEqual(send.call_count,5)
            self.enqueue()
            self.assertEqual(before,{f['machine']:f['id'] for f in slots.reservations(self.db,'rpa_D')})
            self.assertEqual(self.gap(6)['state'],'waiting')
            with self.db:
                self.db.execute("DELETE FROM dispatch WHERE machine='rpa_D#3'")
            self.assertEqual(self.enqueue()['rpa_D#3'],'table6')
            self.assertEqual(len(slots.reservations(self.db,'rpa_D')),5)
        for source in ('rpa_H','rpa_K','rpa_C','rpa_G'):
            self.assertEqual(len(slots.machine_slots(source)),2)

    def test_d_checks_every_peer_and_reuses_slot_after_wait(self):
        self.add(1,'rpa_D','five_rpa:tiktok_creator')
        self.add(2,'rpa_D','voyage:shopee_vn_sales_orders')
        self.add(3,'rpa_D','voyage:amazon_us_orders')
        self.add(4,'rpa_D','voyage:temu_product_sales_management',account_name=' shop 3 ')
        self.add(5,'rpa_D','voyage:amazon_uk_orders')
        self.assertEqual(len(self.enqueue()),3)
        req=self.request(2)
        copy=dict(req,scope=dict(req['scope'],job_code='voyage:temu_product_sales_management',
                                 table='temu_product_sales_management_detail_record',account_id=90,account_name='unrelated'))
        self.assertIsNone(slots.choose(self.db,copy))
        self.assertIn('定时采集优先',agent.instruction(req))
        self.finish(req,status='wait',started=False,observation_only=True)
        self.finish(self.request(1),status='empty',started=True,terminal=True)
        self.now=self.gap(2)['due']+1
        self.assertEqual(self.enqueue()['rpa_D#2'],self.rows[2]['table_name'])

    def test_d_mysql_only_exempts_exact_automatic_reservations(self):
        db=self.db
        db.create_function('SUBSTRING_INDEX',3,lambda table,sep,n:table.split(sep)[n])
        db.create_function('JSON_UNQUOTE',1,lambda value:value)
        db.create_function('LAST_DAY',1,lambda value:'2026-10-31')
        db.execute("""CREATE TABLE availability_backfill_job (
            id TEXT,source_type TEXT,job_code TEXT,table_name TEXT,period TEXT,
            state TEXT,active INT DEFAULT 1,native_spec TEXT DEFAULT '{}')""")
        peers=tuple((f'id{i}',f'job{i}',f'table{i}') for i in range(4))
        db.executemany("""INSERT INTO availability_backfill_job
            (id,job_code,table_name,source_type,period,state)
            VALUES(?,?,?,'rpa_D','2026-10-01','AUTO_HELD')""",peers)
        def execute(_,sql,params):
            return db.execute(sql.replace('%s','?'),tuple(map(str,params))).fetchone()
        with patch.object(storage,'one',side_effect=execute):
            def occupied(table='new',**kw):
                return storage.overlapping_backfill(None,'rpa_D',table,'2026-10-01',h_peers=peers,**kw)
            self.assertIsNone(occupied())
            self.assertTrue(occupied('db.table3'))
            self.assertTrue(occupied(automatic_only=True))
            for field,value in [('job_code','other'),('id','unknown'),('table_name','other'),('state','RUNNING')]:
                with self.subTest(field=field):
                    db.execute('SAVEPOINT simulate')
                    db.execute(f"UPDATE availability_backfill_job SET {field}=? WHERE id='id3'",(value,))
                    self.assertTrue(occupied())
                    db.execute('ROLLBACK TO simulate')
                    db.execute('RELEASE simulate')
            with self.assertRaises(ValueError):
                storage.overlapping_backfill(None,'rpa_K','new','2026-10-01',h_peers=peers)

    def test_exclusive_repair_preserves_turn_and_sends_one_final(self):
        self.add(1,'rpa_K','jd-logistics')
        first=self.request(1)
        first['source_turn']=dict(peer='rpa_K_code',session_id='original',turns=1)
        self.finish(first,status='blocked',started=False,needs_repair=True)
        self.add(2,'rpa_K','douyin-buyin-service-fee')
        req=self.request(1)
        self.assertEqual(req['phase'],'repair')
        self.assertEqual(agent.owner_turn(req,'rpa_K_code')['session_id'],'original')
        self.assertNotIn('h_parallel',req)
        self.assertEqual(len(slots.reservations(self.db,'rpa_K')),1)
        for _ in range(2):
            self.finish(req,status='empty',started=True,terminal=True,repair_used=True,change_id='x')
        self.assertEqual(self.gap(1)['attempts'],1)
        send=Mock(return_value=Mock(returncode=0,stdout='{"message_id":"om_test"}'))
        with patch.object(d.subprocess,'run',send):
            for _ in range(2):
                d.notify(self.db,None,dict(lark_node='node',lark_entry='cli',recipient='test'))
        send.assert_called_once()
        row=self.db.execute('SELECT * FROM notification').fetchone()
        self.assertTrue(row['id'].startswith('k-result-'))
        self.assertIn('K 机本轮处理结束，执行端报告确认无数据',row['body'])
        self.assertIn('已确认 1 次',row['body'])

    def test_access_counts_only_real_attempts_and_respects_cooldown(self):
        self.add(1,'rpa_D','voyage:tiktok_us_orders')
        self.finish(self.request(1),status='wait',started=False,reason='等待冷却',observation_only=True)
        self.assertEqual(self.gap(1)['attempts'],0)
        for i,kind in enumerate(('captcha','login','rate_limit'),1):
            req=self.request(1)
            self.assertEqual(req['h_owner']['ordinary'],4-i)
            self.assertFalse(self.gap(1)['notified'])
            for _ in range(2):
                self.finish(req,status='blocked',access_failure=kind,started=False)
            self.assertEqual(self.gap(1)['attempts'],i)
            if i<3:
                self.assertGreaterEqual(self.gap(1)['due'],self.now+1800)
        self.assertEqual(self.gap(1)['state'],'blocked')
        self.assertIsNone(self.request(1))
        notice=self.db.execute('SELECT * FROM notification').fetchone()
        self.assertIn('D 机本轮处理结束',notice['body'])
        self.assertIn('已确认 0 次',notice['body'])

    def test_unknown_scope_and_pending_receipt_exclude_other_work(self):
        self.add(1,'rpa_K','pupu-other-fees',account_id=None)
        self.add(2,'rpa_K','jd-logistics')
        req=self.request(1)
        self.assertNotIn('h_parallel',req)
        self.assertEqual(self.finish(req,status='uncertain'),'owner_audit')
        self.assertEqual(len(self.enqueue()),1)
        self.assertFalse(self.gap(1)['notified'])
        self.assertEqual(self.gap(1)['attempts'],0)

    def test_same_account_alias_and_remaining_second_slot_exclude_profile(self):
        self.add(1,'rpa_D','voyage:amazon_uk_orders')
        self.add(2,'rpa_D','voyage:shopee_vn_sales_orders',account_id=1)
        self.add(3,'rpa_D','voyage:tiktok_us_orders',account_name='Shop 1')
        self.assertEqual(len(self.enqueue()),1)
        self.add(4,'rpa_D','voyage:tiktok_vn_orders')
        self.assertEqual(len(self.enqueue()),2)
        with self.db:
            self.db.execute("DELETE FROM dispatch WHERE machine='rpa_D'")
        with patch.object(d.wis_vn_profile,'matching',return_value=True):
            self.assertFalse(d.wis_vn_profile.candidates(self.db,self.now))

    def test_existing_merge_is_bound_to_one_d_gap_and_report_day(self):
        self.add(1,'rpa_D','voyage:shopee_vn_sales_orders')
        req=self.request(1)
        marker='用户已确认本单原表'
        confirmation=dict(scope=dict(req['scope']),report_day=req['automatic_report_day'])
        req['previous']['result']=dict(confirmed_d_merge=confirmation)
        self.assertNotIn(marker,agent.remote_instruction(req))
        req['previous']['confirmed_d_merge']=confirmation
        self.assertIn(marker,agent.remote_instruction(req))
        for field in ('ledger_id','account_id','account_name','table','business_day','job_code'):
            altered=dict(req,scope=dict(req['scope'],**{field:'other'}))
            self.assertNotIn(marker,agent.remote_instruction(altered))
        for overrides in (dict(source='rpa_K'),dict(automatic_report_day='2026-12-14'),
                          dict(phase='audit',original_ref=req['ref']),dict(period_type='month')):
            self.assertNotIn(marker,agent.remote_instruction(dict(req,**overrides)))

    def test_shared_desktop_waits_for_drain_then_runs_alone_on_original_turn(self):
        self.add(1,'rpa_D','voyage:tiktok_vn_product_gmv_max_campaign')
        self.add(2,'rpa_D','voyage:shopee_vn_sales_orders')
        first=self.request(1)
        first['source_turn']=dict(peer='rpa_D',session_id='d-original',turns=2)
        self.assertTrue(first['h_parallel'])
        self.finish(first,status='wait',started=False,observation_only=True,reason='共用下载目录，需独占执行')
        self.assertEqual(self.gap(1)['attempts'],0)
        self.assertEqual(len(self.enqueue()),1)
        mark_running(self.db,self.gap(2)['id'],self.now)
        self.now=self.gap(1)['due']+1
        self.add(3,'rpa_D','voyage:amazon_uk_orders')
        self.assertEqual(len(self.enqueue()),1)
        second=self.request(2)
        self.finish(second,status='empty',started=True,terminal=True)
        retry=self.request(1)
        self.assertEqual(retry['phase'],'execute')
        self.assertNotIn('h_parallel',retry)
        self.assertTrue(retry['d_exclusive'])
        self.assertEqual(agent.owner_turn(retry,'rpa_D')['session_id'],'d-original')
        self.assertIn('本单已由主控单独安排',agent.instruction(retry))
        self.assertEqual(len(self.enqueue()),1)
        self.finish(retry,status='wait',started=False,reason='定时采集正在运行')
        self.assertTrue(self.request(1)['d_exclusive'])
        self.assertEqual(self.gap(1)['attempts'],0)

    def test_exclusive_signals_do_not_change_normal_wait_or_charge_repairs(self):
        for signal in (dict(reason_code='desktop_lock_busy'),dict(reason='生产桌面锁被占用'),
                       dict(reason='共享桌面锁已存在'),dict(needs_exclusive=True)):
            self.assertTrue(slots.needs_desktop(dict(result=dict(status='wait',started=False,**signal))))
        self.assertFalse(slots.needs_desktop(dict(result=dict(status='wait',started=False,reason='等待冷却'))))

    def test_d_uses_job_specific_window_and_preserves_scheduled_collectors(self):
        self.add(1,'rpa_D','voyage:tiktok_vn_live_dashboard_key_metrics')
        req=self.request(1)
        for phase in ('execute','repair'):
            prompt=agent.remote_instruction(dict(req,phase=phase))
            self.assertIn('90 分钟是本轮整单上限',prompt)
            self.assertIn('今天或昨天',prompt)
            self.assertIn('只填 original_run_id',prompt)
            self.assertIn('释放原锁',prompt)
            self.assertIn('当前可用就立即取原锁执行',prompt)
            self.assertNotIn('无法确认时仍须让行',prompt)
            self.assertNotIn('下一段足够长的空档',prompt)
            self.assertIn('带时区的 until',prompt)
        for source in ('rpa_H','rpa_K'):
            self.assertNotIn('90 分钟是本轮整单上限',agent.remote_instruction(dict(req,source=source)))

    def test_d_ziniao_connection_defect_goes_to_exclusive_repair(self):
        self.add(1,'rpa_D','voyage:tiktok_vn_orders',reason='refresh_failed:ZiniaoCliError')
        req=self.request(1)
        rule='紫鸟连接故障纳入采集代码排查'
        self.assertIn(rule,agent.remote_instruction(req))
        self.assertNotIn(rule,agent.remote_instruction(dict(req,source='rpa_K')))
        self.assertNotIn(rule,agent.remote_instruction(dict(req,phase='audit',original_ref='prior')))
        req['source_turn']=dict(peer='rpa_D',session_id='d-ziniao',turns=1)
        self.finish(req,status='blocked',started=False,production_unchanged=True,
                    reason_code='collector_defect',needs_repair=True,
                    defect_evidence=dict(file='client.py',limitation='错误复用失效连接',test='连接超时后复用失效端点'))
        self.add(2,'rpa_D','voyage:shopee_vn_sales_orders')
        repair=self.request(1)
        self.assertEqual(repair['phase'],'repair')
        self.assertIn(rule,agent.remote_instruction(repair))
        self.assertEqual(agent.owner_turn(repair,'rpa_D')['session_id'],'d-ziniao')
        self.assertNotIn('h_parallel',repair)
        self.assertEqual(self.gap(1)['attempts'],0)
        self.assertEqual(len(slots.reservations(self.db,'rpa_D')),1)

    def test_d_page_probe_only_on_live_owner_turn_and_no_charge_for_observation(self):
        self.add(1,'rpa_D','voyage:tiktok_vn_orders',reason='refresh_failed:ZiniaoCliError')
        req=self.request(1)
        for phase in ('execute','repair'):
            self.assertIn('紫鸟页面预检',agent.remote_instruction(dict(req,phase=phase)))
        self.assertNotIn('紫鸟页面预检',agent.remote_instruction(dict(req,source='rpa_K')))
        self.assertNotIn('紫鸟页面预检',agent.remote_instruction(dict(req,phase='audit',original_ref='prior')))
        self.finish(req,status='wait',started=False,observation_only=True,
                    reason='紫鸟页面预检连接超时，无法判断登录状态')
        self.assertEqual(self.gap(1)['attempts'],0)
        self.assertFalse(self.gap(1)['notified'])
        self.assertEqual(self.gap(1)['state'],'waiting')
        self.finish(self.request(1),status='blocked',started=False,access_failure='login')
        self.assertEqual(self.gap(1)['attempts'],1)

    def test_d_audit_links_the_exact_failed_turn_without_replaying_it(self):
        self.add(1,'rpa_D','voyage:tiktok_us_orders')
        req=self.request(1)
        packet=dict(req=req,guard=True,submission_started=True,receiver='rpa_D',
                    session='original',request_id='req_original',audit_needed=True,
                    result=dict(status='uncertain',reason='来源会话未返回有效终态'))
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        with patch.object(d.time,'time',return_value=self.now),patch.object(d,'poll_remote_until',return_value=None) as poll:
            d.run_flight(self.db,None,flight,automatic=True)
        audit=poll.call_args.args[0]
        self.assertEqual(audit['phase'],'audit')
        text,data=agent.remote_instruction(audit).rsplit('\n',1)
        self.assertIn('仅只读',text)
        self.assertIn('admission-v1.sqlite3',text)
        self.assertIn('全部命令均为只读检查',text)
        self.assertIn('production_unchanged=true',text)
        self.assertEqual(json.loads(data)['original_request_id'],'req_original')
        self.assertEqual(json.loads(data)['original_session'],'original')
        self.assertNotIn('admission-v1.sqlite3',agent.instruction(dict(audit,source='rpa_K')))
        self.assertNotIn('admission-v1.sqlite3',agent.instruction(dict(audit,last_receipt=dict(run_id='live'))))
        self.assertEqual(self.gap(1)['attempts'],0)
        self.assertEqual(self.db.execute('SELECT id FROM dispatch').fetchone()[0],req['ref'])

    def test_d_readonly_confirmation_preserves_original_write_and_receipt(self):
        self.add(1,'rpa_D','voyage:tiktok_vn_live_dashboard_product_performance')
        req=self.request(1)
        plan=dict(database='d_root_project_voyager_db',table=self.rows[1]['table_name'],
                  date_column='ended_business_date')
        prior=dict(ref=req['ref'],original_ref='archive',status='completed',started=True,
                   terminal=True,round_finished=True,run_id='new-write',plan=plan,rows_count=48)
        answer=dict(prior,ref='check',original_ref=req['ref'],observation_only=True)
        packet=dict(req=req,guard=True,submission_started=True,receiver='rpa_D',
                    session='original',request_id='req_original',audit_needed=True,
                    audit=dict(ref='check'),result=prior)
        for delta in (dict(run_id='older'),dict(started=False),dict(original_ref='other'),
                      dict(ref='stale'),dict(status='failed'),dict(confirmed_not_started=True)):
            self.assertFalse(d.confirmed_d_write(req,packet,dict(answer,**delta)))
        self.assertFalse(d.confirmed_d_write(dict(req,phase='delivery_audit'),packet,answer))
        self.assertFalse(d.confirmed_d_write(req,dict(packet,result=dict(prior,observation_only=True)),answer))
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        with patch.object(d.time,'time',return_value=self.now),patch.object(d,'poll_remote_until',return_value=answer),patch.object(d,'release'):
            d.run_flight(self.db,None,flight,automatic=True,finance=True)
        event=self.db.execute('SELECT * FROM receipt_event').fetchone()
        self.assertIsNotNone(event)
        self.assertEqual(event['ref'],self.gap(1)['notified'])
        self.assertEqual(json.loads(event['request'])['changes'][0]['tableName'],plan['table'])
        self.assertEqual(self.gap(1)['attempts'],1)

    def test_d_verified_read_only_wait_with_old_run_requires_exact_audit(self):
        self.add(1,'rpa_D','voyage:tiktok_vn_live_dashboard_product_performance')
        req=self.request(1)
        original=dict(ref=req['ref'],status='wait',started=False,observation_only=True,
                      needs_exclusive=True,run_id='prior-job')
        audit=dict(ref='check',original_ref=req['ref'],status='not_started',started=False,
                   observation_only=True,production_unchanged=True,reason='原会话已结束，未启动回补',
                   evidence=['执行日志只有只读检查','核对生产进程与写入，无在途'])
        packet=dict(req=req,guard=True,submission_started=True,receiver='rpa_D',
                    session='original',request_id='req_original',audit_needed=True,
                    audit={'ref':'check'},result=original)
        for delta in (dict(ref='other'),dict(original_ref='other'),dict(started=True),
                      dict(production_unchanged=False),dict(evidence=[]),dict(run_id='new')):
            self.assertFalse(d.verified_d_observation(req, packet, dict(audit,**delta)))
        for delta in (dict(started=True),dict(observation_only=False),dict(status='failed')):
            self.assertFalse(d.verified_d_observation(req,dict(packet,result=dict(original,**delta)),audit))
        self.assertFalse(d.verified_d_observation(dict(req,source='rpa_K'),packet,audit))
        with self.db:
            self.db.execute('UPDATE dispatch SET receipt=?',(json.dumps(packet),))
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        with (patch.object(d.time,'time',return_value=self.now),patch.object(d,'release') as release,
              patch.object(d,'poll_remote_until',return_value=audit) as poll):
            d.run_flight(self.db,None,flight,automatic=True)
            release.assert_called_once()
            self.assertEqual(poll.call_args.args[0]['phase'],'audit')
        self.assertFalse(self.db.execute('SELECT * FROM dispatch').fetchone())
        self.assertEqual(self.gap(1)['attempts'],0)
        self.assertEqual(self.gap(1)['state'],'waiting')
        evidence=json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertEqual(evidence['result']['original_run_id'],'prior-job')
        self.assertTrue(slots.needs_desktop(evidence))

    def test_old_k_preview_requires_matching_production_and_isolated_files(self):
        self.add(1,'rpa_K','jd-logistics')
        req=agent.request(self.rows[1],'prepare_repair','a'*32,dict(inplace_fix=True,modified_files=['src/a.py']))
        prod=dict(path='D:/project/d_project_rpa/src/a.py',changed=False,sha256='a'*64,before_sha256='a'*64)
        copy=dict(path='D:/rpa-repairs/'+req['ref']+'/patch/src/a.py',committed=True)
        result=dict(phase='audit',source='rpa_K',original_ref=req['ref'],scope=req['scope'],confirmed_not_started=True,
                    started=False,same_scope_running=False,production_modified=False,read_only=True,files=[prod,copy],
                    prepare_repair=dict(scope='preparation_only',production_started=False,production_backfill_run=False))
        self.assertTrue(d.isolated_k_audit(req,result))
        for invalid in (dict(original_ref='other'),dict(files=[prod]),dict(files=[copy]),
                        dict(files=[dict(prod,sha256='b'*64),copy]),dict(same_scope_running=True)):
            self.assertFalse(d.isolated_k_audit(req,dict(result,**invalid)))
