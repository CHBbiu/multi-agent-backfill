import json
import sqlite3
import tempfile
import unittest
from datetime import datetime
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import unknown_dispatch as dispatch
import unknown_agent as agent
from routes import C_JD_ADS, collection_excluded
from native_backfill import EXECUTION_RULES
from unknown_agent import instruction, local_root
from unknown_watch import BEIJING, COOLDOWN, GRACE, identity, observe, open_state, poll_indexed


class MoxueLiveRouting(unittest.TestCase):
    def test_only_moxue_live_is_removed_even_from_old_queue(self):
        from report_audit import allowed
        row = dict(source_type='rpa_C', job_code='pdd_daily.48fa3a6f9d150d1c6eb4',
                   account_name='拼多多墨雪官方旗舰店 [pdd_moxue_official]',
                   table_name='pdd_shop_live_daily_data', state='UNKNOWN',
                   reported_at='2026-12-23 08:44:27', period_type='day', period='2026-12-22', account_id=None)
        with closing(open_state(':memory:')) as db:
            for i,(updates,excluded) in enumerate([
                    ({},True), (dict(account_name=None),True),
                    (dict(table_name='d_root_project_new_brand_db.pdd_shop_live_daily_data'),True),
                    (dict(account_name='墨雪官方旗舰店'),True),
                    (dict(account_name='pdd_moxue_official'),True),
                    (dict(account_name='店 [pdd_moxue_official2]'),False),
                    (dict(account_name='其他店 [pdd_other]'),False),
                    (dict(table_name='pdd_shop_video_daily_data'),False),
                    (dict(table_name='pdd_shop_transaction_daily_data'),False),
                    (dict(source_type='rpa_G'),False)],1):
                r = dict(row, id=i, **updates)
                self.assertEqual(collection_excluded(r),excluded)
                self.assertEqual(allowed(r),not excluded)
                db.execute("""INSERT INTO gap(ledger,identity,source,tbl,period,payload,observed,due,state)
                              VALUES(?,?,?,?,?,?,0,0,'waiting')""",
                           (i,identity(r),r['source_type'],r['table_name'],r['period'],json.dumps(r)))
                self.assertEqual(bool(db.execute('SELECT 1 FROM eligible_gap WHERE ledger=?',(i,)).fetchone()),not excluded)
                if excluded:
                    observe(db,r,0)
                    self.assertEqual(db.execute('SELECT state FROM gap WHERE ledger=?',(i,)).fetchone()[0],'waiting')


class TaobaoAffiliateRouting(unittest.TestCase):
    def test_retired_shops_are_scoped_to_h_affiliate_only(self):
        from report_audit import allowed
        row = dict(source_type='rpa_H', job_code='taobao-affiliate-order-daily',
                   table_name='taobao_affiliate_order_detail')
        for shop, account in [('天猫森益旗舰店', -1808696031), ('淘宝WIS品牌店', 26)]:
            for key in [dict(account_id=str(account)), dict(account_id=account), dict(account_name=shop)]:
                self.assertTrue(collection_excluded(dict(row, **key)))
                self.assertFalse(allowed(dict(row, **key)))
                for other in [dict(source_type='rpa_I'), dict(job_code='other'), dict(table_name='other')]:
                    self.assertFalse(collection_excluded({**row, **key, **other}))
        for shop, account in [('天猫WIS旗舰店', 23), ('天猫魔渍旗舰店', -952536331)]:
            self.assertTrue(allowed(dict(row, account_name=shop, account_id=account)))

    @patch.object(agent, 'config', return_value={})
    def test_affiliate_attribution_check_uses_the_production_preview(self, _config):
        req = dict(source="rpa_H", phase="check", ref="b" * 32,
                   reason="ATTRIBUTION_INCOMPLETE:3/110",
                   scope=dict(ledger_id=333299, table="taobao_affiliate_order_detail",
                              job_code="taobao-affiliate-order-daily"))
        self.assertEqual(json.loads(instruction(req)), {
            "protocol": "rpa.h-taobao-affiliate.v1", "action": "check",
            "ledger": 333299, "ref": "b" * 32, "policy": EXECUTION_RULES,
        })

    @patch.object(agent, 'config', return_value={'h_taobao_legacy_packet': True})
    def test_legacy_h_receiver_accepts_only_four_fields_in_each_phase(self, _config):
        for phase in ('check', 'execute', 'audit'):
            with self.subTest(phase=phase):
                req = dict(source='rpa_H', phase=phase, ref='b' * 32, original_ref='a' * 32,
                           reason='ATTRIBUTION_INCOMPLETE:3/110',
                           scope=dict(ledger_id=333299, table='taobao_affiliate_order_detail',
                                      job_code='taobao-affiliate-order-daily'),
                           shared_solutions=[{'case_id': 'sample', 'notes': 'sample'}])
                self.assertEqual(json.loads(instruction(req)), {
                    'protocol': 'rpa.h-taobao-affiliate.v1', 'action': phase,
                    'ledger': 333299, 'ref': ('a' if phase == 'audit' else 'b') * 32,
                })


class UnknownLifecycle(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path=Path(self.temp.name)/'state.sqlite3'
        self.db=open_state(self.path)
        self.addCleanup(self.db.close)
        self.start=datetime(2026,12,8,23,55,tzinfo=BEIJING).timestamp()
        self.row=dict(id=52,source_type='api',table_name='table_a',period='2026-12-07',
                      period_type='day',account_id=3,account_name='A',job_code='job',
                      state='UNKNOWN',reason='missing',reported_at=datetime(2026,12,8,23,55))
        with self.db:
            observe(self.db,self.row,self.start)

    def gap(self):
        return self.db.execute('SELECT * FROM gap ORDER BY id DESC LIMIT 1').fetchone()

    def test_nested_ready_receipt_clears_previous_errors_and_keeps_only_current_plan(self):
        plan = dict(database='d_root_project_test', table='table_a', account_column='account_id',
                    account_value=3, date_column='business_date', entry={'command':'original'},
                    locking={'original':True})
        req = dispatch.request(self.row, 'check', 'nested-check',
                               {'plan_errors':{'table':'old'}, 'plan_corrections':1})
        result = dict(status='ready', plan=plan, evidence={'files':'historical'})
        with patch.object(dispatch, 'latest', return_value=self.row), \
             patch.object(dispatch, 'release'), \
             patch.object(dispatch, 'plan_ok', side_effect=lambda c,r,p:p.get('table')=='table_a'):
            dispatch.complete(self.db, None, {'id':'nested-check'}, self.gap(), req, result)
        evidence=json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertEqual(evidence.get('plan'), plan)
        self.assertNotIn('plan_errors', evidence)
        self.assertNotIn('plan_corrections', evidence)

    def test_persisted_old_plan_errors_force_recheck_before_execute(self):
        with self.db:
            self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                ('old-check',self.gap()['id'],'check',
                 json.dumps({'plan':{'table':'table_a'},'plan_errors':{'scope':'old'}}),self.start))
        with patch.object(dispatch,'latest',return_value=self.row), \
             patch.object(dispatch.time,'time',return_value=self.start+GRACE+1):
            dispatch.enqueue_due(self.db,None)
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertEqual(flight['phase'],'check')

    def test_conflicting_nested_and_flat_scope_never_becomes_executable(self):
        req = dispatch.request(self.row, 'check', 'conflict-check', {})
        result = dict(status='ready', table='table_a', database='d_root_project_test',
                      plan={'table':'table_b','database':'d_root_project_test'})
        with patch.object(dispatch, 'latest', return_value=self.row), \
             patch.object(dispatch, 'release'), patch.object(dispatch, 'plan_ok', return_value=True):
            dispatch.complete(self.db, None, {'id':'conflict-check'}, self.gap(), req, result)
        evidence=json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertNotIn('plan', evidence)
        self.assertIn('table', evidence['plan_errors'])

    def test_receipt_correction_without_launch_returns_to_check_instead_of_audit_loop(self):
        req=dispatch.request(self.row,'execute','correction',{'plan':{'table':'table_a'},
                                                           'plan_errors':{'table':'old'}})
        result=dict(status='ready',receipt_only=True,started=False,run_id=None,
                    reason='Only corrected the old response')
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch,'release'):
            dispatch.complete(self.db,None,{'id':'correction'},self.gap(),req,result)
        evidence=json.loads(self.db.execute('SELECT evidence FROM history').fetchone()[0])
        self.assertEqual(self.gap()['state'],'waiting')
        self.assertNotIn('plan_errors',evidence)
        self.assertNotIn('plan',evidence)
        self.assertEqual(self.gap()['attempts'],0)

    def test_monthly_bill_policy_blocks_existing_gaps_only_for_i_monthly_table(self):
        table = 'xhs_merchant_monthly_bill_detail'
        for i, (source, name, excluded) in enumerate((
                ('rpa_I', table, True),
                ('rpa_I', 'd_root_project_mid_db_financialanalysis.' + table, True),
                ('rpa_H', table, False),
                ('rpa_I', 'xhs_merchant_order_detail', False)), start=70):
            row = dict(self.row, id=i, source_type=source, table_name=name)
            self.assertEqual(collection_excluded(row), excluded)
            # Recreate gaps left by a dispatcher started before the policy change.
            with self.db, patch('unknown_watch.collection_excluded', return_value=False):
                observe(self.db, row, self.start)
            eligible = self.db.execute('SELECT 1 FROM eligible_gap WHERE ledger=?', (i,)).fetchone()
            self.assertEqual(eligible is None, excluded)
            self.assertEqual(self.db.execute('SELECT state FROM gap WHERE ledger=?', (i,)).fetchone()[0],
                             'waiting')

    def test_midnight_duplicate_and_restart(self):
        with self.db:
            observe(self.db,self.row,self.start+180)
        with closing(sqlite3.connect(self.path)) as restarted:
            self.assertEqual(restarted.execute('SELECT due FROM gap').fetchall(),[(self.start+GRACE,)])

    def test_recovery_before_deadline_starts_fresh_episode(self):
        with self.db:
            observe(self.db,dict(self.row,state='READY'),self.start+840)
            observe(self.db,dict(self.row,reported_at=datetime(2026,12,9)),self.start+850)
        self.assertEqual(self.gap()['due'],self.start+850+GRACE)
        self.assertEqual(self.db.execute("SELECT count(*) FROM gap WHERE state='recovered'").fetchone()[0],1)

    def test_no_historical_report_or_a_machine(self):
        with self.db:
            observe(self.db,dict(self.row,id=53,source_type='rpa_A'),self.start)
            observe(self.db,dict(self.row,id=54,reported_at=datetime(2026,12,6)),self.start)
        self.assertEqual(self.db.execute('SELECT count(*) FROM gap').fetchone()[0],1)

    def test_stopped_c_advertiser_cannot_open_or_resend_an_alert(self):
        stopped = dict(self.row, id=53, source_type=C_JD_ADS.source, table_name=C_JD_ADS.table,
                       job_code='jd_financialanalysis.ec9e7380ecd2b6385100',
                       account_id=None, account_name='京东投放账户 [1023583]')
        ordinary = dict(stopped, id=54, account_name='京东投放账户 [99972899398]')
        with self.db:
            observe(self.db, stopped, self.start)
            observe(self.db, ordinary, self.start)
        self.assertEqual([r['ledger'] for r in self.db.execute('SELECT ledger FROM gap ORDER BY ledger')], [52, 54])
        old_gap = {'ledger': 53, 'identity': identity(stopped)}
        with patch.object(dispatch, 'query', return_value=[stopped, ordinary]):
            self.assertEqual(dispatch.unresolved(None, [old_gap, self.gap()]), [self.gap()])
        with self.db, patch('unknown_watch.collection_excluded', return_value=False):
            observe(self.db, stopped, self.start)
            self.db.execute('INSERT INTO notification(id,gaps,body) VALUES(?,?,?)',
                            ('old-alert', json.dumps([self.gap()['id']]), 'old message'))
        with patch.object(dispatch, 'query', return_value=[stopped]), patch.object(dispatch.subprocess, 'run') as send:
            dispatch.notify(self.db, None, {})
        send.assert_not_called()
        self.assertEqual(self.db.execute('SELECT receipt FROM notification').fetchone()[0], 'recovered')

    def test_only_due_and_one_flight(self):
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch.time,'time',return_value=self.start+899):
            dispatch.enqueue_due(self.db,None)
            self.assertIsNone(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch.time,'time',return_value=self.start+900):
            dispatch.enqueue_due(self.db,None)
            dispatch.enqueue_due(self.db,None)
        flights=self.db.execute('SELECT * FROM dispatch').fetchall()
        self.assertEqual(len(flights),1)
        self.assertEqual((flights[0]['machine'],flights[0]['phase']),('api','check'))

    def test_five_actual_executions_two_repairs_and_cooldowns(self):
        now=self.start+GRACE
        plan={'status':'ready','entry':'native'}
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch,'release'),patch.object(dispatch,'plan_ok',return_value=True),patch.object(dispatch,'valid_patch',return_value=True):
            for phase in ('check','execute','execute','execute','prepare_repair','repair','prepare_repair','repair'):
                with patch.object(dispatch.time,'time',return_value=now):
                    dispatch.enqueue_due(self.db,None)
                    flight=self.db.execute('SELECT * FROM dispatch').fetchone()
                    self.assertEqual(flight['phase'],phase)
                    req=json.loads(flight['receipt'])['req']
                    res=plan if phase=='check' else dict(status='failed',started=True,terminal=True,
                                                         run_id=flight['id'],defect_evidence='test failure')
                    if phase=='prepare_repair':
                        res=dict(status='prepared',reason='verified')
                    dispatch.complete(self.db,None,flight,self.gap(),req,res)
                if phase in {'execute','repair'}:
                    with patch.object(dispatch.time,'time',return_value=now+COOLDOWN-1):
                        dispatch.enqueue_due(self.db,None)
                        self.assertIsNone(self.db.execute('SELECT * FROM dispatch').fetchone())
                    now+=COOLDOWN
        self.assertEqual((self.gap()['state'],self.gap()['attempts']),('blocked',5))

    def test_api_owners_and_unknown_accounts(self):
        cfg={'gateway_master':'gateway','finance':'finance'}
        self.assertEqual(local_root(self.row,cfg),'gateway')
        self.assertEqual(local_root(dict(self.row,table_name='d.fin_order_goods_cost'),cfg),'finance')
        gap=dict(self.gap(),payload=json.dumps(dict(self.row,account_id=None),default=str))
        self.assertIn('身份待核实',dispatch.build_message([gap]))
        self.assertIn('本机',dispatch.build_message([gap]))

    def test_pdd_key_failure_counts_once_and_updates_previous_alert(self):
        row=dict(self.row,table_name='pdd_fund_bill')
        with self.db:
            observe(self.db,row,self.start+1)
            gap=self.gap()
            self.db.execute("INSERT INTO notification(id,gaps,body,receipt) VALUES('prior','[]','old','ack')")
            self.db.execute("UPDATE gap SET notified='prior' WHERE id=?",(gap['id'],))
        req=dispatch.request(row,'execute','one',{'plan':{}})
        failed=dict(status='failed',run_id='one',started=True,terminal=True,external_blocker=True,
                    reason='Invalid padding')
        with patch.object(dispatch,'latest',return_value=row),patch.object(dispatch,'release'):
            dispatch.complete(self.db,None,{'id':'one'},self.gap(),req,failed)
        self.assertEqual((self.gap()['state'],self.gap()['attempts']),('blocked',1))
        self.assertIsNone(self.gap()['notified'])

    def test_proven_affiliate_partial_report_retries_before_giving_up(self):
        row = dict(self.row, source_type='rpa_H', table_name='taobao_affiliate_order_detail',
                   job_code='taobao-affiliate-order-daily', reason='ATTRIBUTION_INCOMPLETE:4/130')
        with self.db:
            observe(self.db, row, self.start + 1)
        req = dispatch.request(row, 'execute', 'one', {'plan': {}})
        req['baseline_reported'] = str(row['reported_at'])
        fresh = dict(row, reason='ATTRIBUTION_INCOMPLETE:1/130', rows_count=130,
                     reported_at=datetime(2026, 12, 9, 0, 15))
        result = dict(status='failed', run_id='one', started=True, terminal=True,
                      reported_pending=1, reported_rows=130, reason='Still waiting for one original')

        with patch.object(dispatch, 'latest', return_value=fresh), patch.object(dispatch, 'release'):
            dispatch.complete(self.db, None, {'id': 'one'}, self.gap(), req, result)

        gap = self.gap()
        self.assertEqual((gap['state'], gap['attempts']), ('waiting', 1))
        self.assertGreaterEqual(gap['due'], self.start + 1 + dispatch.COOLDOWN)

    def test_timeout_keeps_scope_and_does_not_relaunch(self):
        now=self.start+GRACE
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch,'release'),patch.object(dispatch,'plan_ok',return_value=True),patch.object(dispatch.time,'time',return_value=now):
            dispatch.enqueue_due(self.db,None)
            check=self.db.execute('SELECT * FROM dispatch').fetchone()
            dispatch.complete(self.db,None,check,self.gap(),json.loads(check['receipt'])['req'],
                              {'status':'ready','entry':'native'})
            dispatch.enqueue_due(self.db,None)
            flight=self.db.execute('SELECT * FROM dispatch').fetchone()
            dispatch.complete(self.db,None,flight,self.gap(),json.loads(flight['receipt'])['req'],
                              {'status':'uncertain','run_id':'job-52'})
            dispatch.enqueue_due(self.db,None)
        self.assertEqual(self.gap()['state'],'uncertain')
        self.assertEqual(self.db.execute('SELECT id FROM dispatch').fetchone()[0],flight['id'])
        self.assertEqual(self.gap()['attempts'],0)

    def test_overdue_local_write_keeps_reservation_and_audits_the_same_request(self):
        def poll(req, *, deadline=None):
            if req['phase'] == 'audit':
                return None
            if deadline is not None and clock.return_value >= deadline:
                return {'status': 'uncertain', 'reason': 'execution timed out'}
            return None

        now = self.start + GRACE
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'held', return_value=True),
              patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch, 'release') as release,
              patch('solution_memory.lookup', return_value={'status': 'miss', 'cases': []}),
              patch.object(dispatch, 'local_poll', side_effect=poll) as local,
              patch.object(dispatch.time, 'time', return_value=now) as clock):
            self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                            ('prior', self.gap()['id'], 'check', json.dumps({'plan': {}}), now))
            self.db.commit()
            dispatch.enqueue_due(self.db, None)
            flight = self.db.execute('SELECT * FROM dispatch').fetchone()
            dispatch.run_flight(self.db, None, flight)
            clock.return_value += 86400
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
            self.assertEqual(self.gap()['state'], 'uncertain')
            clock.return_value += COOLDOWN
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
        self.assertEqual(local.call_args.args[0]['phase'], 'audit')
        self.assertEqual(local.call_args.args[0]['original_ref'], flight['id'])
        release.assert_not_called()
        self.assertEqual(self.db.execute('SELECT id FROM dispatch').fetchone()[0], flight['id'])

    def test_expired_local_request_cannot_launch_after_the_deadline(self):
        ref = 'a' * 32
        with (patch.object(agent, 'RUNTIME', self.path.parent),
              patch.object(agent.subprocess, 'Popen') as launch):
            result = agent.local_poll({'ref': ref, 'phase': 'execute'}, deadline=0)
            self.assertEqual(result['status'], 'uncertain')
            launch.assert_not_called()
            agent.local_run(ref)
            self.assertTrue(agent.local_runner_stopped(ref))

    def test_local_audit_does_not_release_until_the_runner_stops(self):
        self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                        ('prior', self.gap()['id'], 'check', json.dumps({'plan': {}}), self.start))
        self.db.commit()
        overdue = {'status': 'uncertain', 'reason': 'execution timed out'}
        audit = {'status': 'not_started', 'reason': 'no matching production run'}
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'held', return_value=True),
              patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch, 'release') as release,
              patch('solution_memory.lookup', return_value={'status': 'miss', 'cases': []}),
              patch.object(dispatch, 'local_poll', side_effect=[overdue, audit, audit]),
              patch.object(dispatch, 'local_runner_stopped', side_effect=[False, True]),
              patch.object(dispatch.time, 'time', return_value=self.start + GRACE) as clock):
            dispatch.enqueue_due(self.db, None)
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
            clock.return_value += COOLDOWN
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
            release.assert_not_called()
            clock.return_value += 1800
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
        release.assert_called_once()
        self.assertEqual(self.gap()['state'], 'blocked')
        self.assertIsNone(self.db.execute('SELECT id FROM dispatch').fetchone())

    def test_a_late_local_terminal_receipt_resolves_the_existing_flight(self):
        self.db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                        ('prior', self.gap()['id'], 'check', json.dumps({'plan': {}}), self.start))
        self.db.commit()
        overdue = {'status': 'uncertain', 'reason': 'execution timed out'}
        with (patch.object(dispatch, 'latest', return_value=self.row),
              patch.object(dispatch, 'held', return_value=True),
              patch.object(dispatch, 'plan_ok', return_value=True),
              patch.object(dispatch, 'release') as release,
              patch('solution_memory.lookup', return_value={'status': 'miss', 'cases': []}),
              patch.object(dispatch, 'local_poll', return_value=overdue) as local,
              patch.object(dispatch, 'local_runner_stopped', return_value=True),
              patch.object(agent, 'RUNTIME', self.path.parent),
              patch.object(dispatch.time, 'time', return_value=self.start + GRACE)):
            dispatch.enqueue_due(self.db, None)
            flight = self.db.execute('SELECT * FROM dispatch').fetchone()
            dispatch.run_flight(self.db, None, flight)
            folder = self.path.parent/'jobs'/flight['id']
            folder.mkdir(parents=True)
            (folder/'result.json').write_text(json.dumps({'status': 'failed', 'run_id': 'production-1',
                                                          'started': True, 'terminal': True}), encoding='utf-8')
            dispatch.run_flight(self.db, None, self.db.execute('SELECT * FROM dispatch').fetchone())
        local.assert_called_once()
        release.assert_called_once()
        self.assertEqual((self.gap()['state'], self.gap()['attempts']), ('waiting', 1))

    def test_machines_cannot_claim_same_physical_table_concurrently(self):
        rpa=dict(self.row,id=60,source_type='rpa_C',table_name='db.table_a')
        with self.db:
            observe(self.db,rpa,self.start)
        def fetch(_conn,gap):
            return self.row if gap['source']=='api' else rpa
        with patch.object(dispatch,'latest',side_effect=fetch),patch.object(dispatch.time,'time',return_value=self.start+GRACE):
            dispatch.enqueue_due(self.db,None)
            dispatch.enqueue_due(self.db,None)
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch').fetchone()[0],1)

    def test_platform_wait_does_not_spend_attempt(self):
        now=self.start+GRACE
        with patch.object(dispatch,'latest',return_value=self.row),patch.object(dispatch,'release'),patch.object(dispatch.time,'time',return_value=now):
            dispatch.enqueue_due(self.db,None)
            flight=self.db.execute('SELECT * FROM dispatch').fetchone()
            until=datetime.fromtimestamp(now+7200,BEIJING)
            dispatch.complete(self.db,None,flight,self.gap(),json.loads(flight['receipt'])['req'],
                              dict(status='wait',until=until.isoformat(),reason='账单尚未生成'))
        self.assertEqual(self.gap()['attempts'],0)
        self.assertEqual(self.gap()['due'],now+7200)

    def test_no_lookup_for_initial_ordinary_source_call(self):
        with patch.object(dispatch,'latest',return_value=self.row), \
                patch.object(dispatch,'held',return_value=True), \
                patch.object(dispatch.time,'time',return_value=self.start+GRACE), \
                patch('solution_memory.lookup') as lookup, \
                patch.object(dispatch,'local_poll',return_value=None) as local:
            dispatch.enqueue_due(self.db,None)
            flight=self.db.execute('SELECT * FROM dispatch').fetchone()
            dispatch.run_flight(self.db,None,flight)
            dispatch.run_flight(self.db,None,self.db.execute('SELECT * FROM dispatch').fetchone())
        lookup.assert_not_called()
        self.assertNotIn('shared_solutions',local.call_args.args[0])
        self.assertNotIn('shared_solution_lookup',json.loads(self.db.execute('SELECT receipt FROM dispatch').fetchone()[0])['req'])

    def test_successful_ordinary_replay_does_not_publish_a_repair(self):
        ref='a'*32
        req=dispatch.request(self.row,'execute',ref,{'plan':{'entry':'原调度入口','locking':'业务互斥'}})
        req.update(baseline_reported=str(self.row['reported_at']),shared_solution_lookup='miss')
        success=dict(self.row,state='READY',rows_count=5,reported_at=datetime(2026,12,9,0,35))
        result={'status':'completed','started':True,'terminal':True,'run_id':'job',
                'solution':{'steps':['核对字段并使用原任务重试。']}}
        with patch.object(dispatch,'latest',return_value=success),patch.object(dispatch,'release'), \
                patch.object(dispatch,'verify',return_value=False):
            dispatch.complete(self.db,None,{'id':'b'*32},self.gap(),req,result)
        self.assertEqual(self.gap()['state'],'review')
        self.assertIsNone(self.db.execute('SELECT 1 FROM solution_outbox').fetchone())
        with patch.object(dispatch,'latest',return_value=success),patch.object(dispatch,'release'), \
                patch.object(dispatch,'verify',return_value=True):
            dispatch.complete(self.db,None,{'id':ref},self.gap(),req,result)
        self.assertEqual(self.gap()['state'],'closed')
        self.assertIsNone(self.db.execute('SELECT 1 FROM solution_outbox').fetchone())

    def test_confirmed_execution_failure_does_not_request_an_extra_review(self):
        ref = '7' * 32
        req = dispatch.request(self.row, 'execute', ref, {'plan': {'entry': 'native'}})
        result = {'status': 'failed', 'started': True, 'terminal': True, 'run_id': ref}
        with self.db:
            self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',
                            (ref, self.gap()['id'], 'api', 'table_a', 'execute',
                             json.dumps({'req': req, 'result': result}), self.start))
        with patch('solution_memory.lookup') as review, \
                patch.object(dispatch, 'complete') as complete:
            for _ in range(2):
                flight = self.db.execute('SELECT * FROM dispatch').fetchone()
                dispatch.run_flight(self.db, None, flight)
        review.assert_not_called()
        self.assertNotIn('failure_case_review',complete.call_args.args[4])

    def test_indexed_monitor_claims_new_reports_and_keeps_prior_backlog_out(self):
        now=datetime(2026,12,8,23,57)
        new=dict(self.row,id=65,reported_at=datetime(2026,12,8,23,57,15))
        with patch('unknown_watch.one',side_effect=[{'ts':now},{'ts':datetime(2026,12,8,23,57,30)}]), \
                patch('unknown_watch.query',return_value=[new]) as fetch, \
                patch('unknown_watch.time.time',return_value=self.start+150):
            poll_indexed(self.db,None)
            poll_indexed(self.db,None)
        self.assertIn('FORCE INDEX (idx_reported)',fetch.call_args.args[1])
        self.assertEqual([r[0] for r in self.db.execute(
            'SELECT ledger FROM gap JOIN indexed_gap ON gap.id=indexed_gap.gap_id')],[65])

    def test_indexed_monitor_starts_grace_when_it_observes_a_report_across_midnight(self):
        report = dict(self.row, id=65, reported_at=datetime(2026, 12, 8, 23, 59, 58))
        seen = datetime(2026, 12, 9, 0, 0, 12, tzinfo=BEIJING).timestamp()
        with (patch('unknown_watch.one', side_effect=[{'ts': datetime(2026, 12, 8, 23, 59, 40)},
                                                     {'ts': datetime(2026, 12, 9, 0, 0, 12)}]),
              patch('unknown_watch.query', return_value=[report]),
              patch('unknown_watch.time.time', return_value=seen)):
            poll_indexed(self.db, None)
            poll_indexed(self.db, None)
        rows = self.db.execute('SELECT ledger, observed, due FROM gap JOIN indexed_gap ON gap.id=gap_id')
        self.assertEqual([tuple(row) for row in rows], [(65, seen - 14, seen - 14 + GRACE)])
