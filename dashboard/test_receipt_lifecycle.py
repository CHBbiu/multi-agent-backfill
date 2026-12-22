"""Isolated receipt lifecycle checks. Never start a relay, collector or SQL connection."""
import json
import unittest
from unittest.mock import Mock, patch

import unknown_agent as agent
import unknown_dispatch as d
import range_batch as rb
import test_held_original


def broken(ref, request_id, source='rpa_D'):
    return dict(ref=ref,receiver=source,request_id=request_id,poll_state='unresolved',
                launch_failure=dict(request_id=request_id,reason='FileNotFoundError'),
                last_answer=dict(status='uncertain'))


class CRangeIdentity(unittest.TestCase):
    def setUp(self):
        scope=dict(table='pdd_sales_order_detail',job_code='pdd_orders_refresh.123',
                   business_day='2026-12-06',account_name='店 [pdd_example]',account_id=None,ledger_id=1)
        members={f'2026-12-{day:02}':dict(ledger=day) for day in range(6,20)}
        batch=dict(start='2026-12-06',end='2026-12-19',members=members)
        self.req=dict(ref='r',source='rpa_C',phase='execute',scope=scope,range_batch=batch)
        self.reply=dict(ref='r',status='wait',source_type='rpa_C',account_id='pdd_example',
            table=scope['table'],job_code=scope['job_code'],reason_code='range_unsupported',max_days=1,
            window_start=batch['start'],window_end=batch['end'],activity='review_only',
            started=False,confirmed_not_started=True,production_unchanged=True,observation_only=True,
            repair_used=False,needs_repair=False,code_changes=0,attempts=0,deployment_status='unchanged',
            evidence=dict(account_name=scope['account_name'],table=scope['table']))

    def test_read_only_split_recognizes_exact_alias_but_keeps_raw_evidence(self):
        daily=rb.daily_results(self.req,self.reply)
        self.assertEqual(len(daily),14)
        self.assertEqual(rb.split_limit(self.reply,len(daily)),1)
        self.assertEqual(self.reply['account_id'],'pdd_example')
        self.assertIsNone(self.req['scope']['account_id'])
        self.assertIn('scope.account_id',rb.instruction(self.req))

    def test_never_replace_an_executor_account_or_cross_shop_or_production_evidence(self):
        for changes in [dict(account_id='pdd_other'),dict(evidence={'account_name':'别家 [pdd_example]'}),
                        dict(run_id='real'),dict(started=True),dict(submitted=True),dict(queued=1),
                        dict(window_end='2026-12-20'),dict(deployment_pending=True),dict(code_changes=1),
                        dict(status='completed'),dict(job_code='pdd_orders_refresh.456'),dict(attempts=1),
                        dict(activity='backfill'),dict(confirmation=False,observation_only=False)]:
            with self.subTest(changes=changes),self.assertRaises(rb.Unconfirmed):
                rb.daily_results(self.req,dict(self.reply,**changes))
        for req in [dict(self.req,phase='audit'),dict(self.req,source='rpa_D'),
                    dict(self.req,scope=dict(self.req['scope'],account_id='other'))]:
            with self.assertRaises(rb.Unconfirmed):
                rb.daily_results(req,dict(self.reply,source_type=req['source']))


class ReceiptRecovery(unittest.TestCase):
    def setUp(self):
        self.x=x=test_held_original.HeldOrder()
        self.addCleanup(x.doCleanups)
        x.setUp()
        x.audit_case()
        self.clock=self.enterContext(patch.object(d.time,'time',return_value=x.now))
        self.enterContext(patch.object(d,'connect',side_effect=AssertionError('live connection')))
        self.enterContext(patch.object(d,'send_outbox',side_effect=AssertionError('live notification')))

    def poll(self):
        d.run_flight(self.x.db,None,self.x.current(),automatic=True)
        return json.loads(self.x.current()['receipt']) if self.x.current() else None

    def startup(self,source='rpa_D'):
        x=self.x
        req=dict(x.packet['req'],source=source)
        packet=dict(req=req,guard=True,submission_started=True,request_id='original',
            receiver=source,startup_error_id='original',audit_needed=True,
            result=dict(status='uncertain',reason='启动失败'),next_audit=x.now+600,
            failed_audits=[broken('first','id1',source)],audit=broken('second','id2',source))
        with x.db:
            x.db.execute("update gap set source=?,state='uncertain'",(source,))
            x.db.execute("update dispatch set machine='tracking:'||id")
        x.store(packet)
        return packet

    def test_restart_after_second_failed_reviewer_retires_handle_before_next_read(self):
        self.startup()
        for offset in (0,610,86410):
            self.clock.return_value=self.x.now+offset
            saved=self.poll()
            self.assertTrue(saved.get('fallback_needed'))
            self.assertEqual([a['request_id'] for a in saved['failed_audits']],['id1','id2'])
            self.assertNotIn('audit',saved)
            self.assertEqual(saved['request_id'],'original')
        self.x.release.assert_not_called()
        self.x.client.tool.assert_not_called()
        self.assertIsNone(self.x.db.execute('SELECT 1 FROM history').fetchone())
        self.assertIsNone(self.x.db.execute('SELECT 1 FROM task_clock').fetchone())

    def test_second_distinct_failed_review_is_handled_on_every_peer(self):
        packet=self.startup('rpa_C')
        packet['audit']=dict(ref='second',request_id='id2',receiver='rpa_C')
        packet['next_audit']=0
        self.x.store(packet)
        failure=dict(id='id2',status='failed',is_error=True,
                     result=dict(outcome='executor_error',reason='FileNotFoundError'))
        with patch.object(agent,'source_request_status',return_value=failure) as read:
            saved=self.poll()
            self.assertTrue(saved.get('fallback_needed'))
            self.clock.return_value+=3660
            self.poll()
            read.assert_called_once()
        self.x.release.assert_not_called()

    def test_protected_review_or_mismatched_id_is_never_retired(self):
        for changes in [dict(session='running'),dict(accepted=True),dict(request_id='different'),
                        dict(execution_watch={'session':'s1'}),dict(launch_failure={})]:
            with self.subTest(changes=changes):
                packet=self.startup()
                packet['audit'].update(changes)
                self.x.store(packet)
                saved=self.poll()
                self.assertIn('audit',saved)
                self.assertNotIn('fallback_needed',saved)

    def test_tracking_only_does_not_start_a_reviewer(self):
        packet=self.startup()
        packet.pop('audit')
        packet.pop('failed_audits')
        packet['next_audit']=0
        packet['req']['_tracking_only']=True
        self.x.store(packet)
        with patch.object(d,'poll_remote_until',return_value=None) as poll:
            saved=self.poll()
        poll.assert_not_called()
        self.assertTrue(saved.get('fallback_needed'))
        self.assertNotIn('audit',saved)

    def test_tracking_only_rejects_unsent_requests_and_restatements(self):
        req=dict(self.x.packet['req'],_tracking_only=True)
        client=Mock()
        self.assertFalse(agent.request_complete_receipt(client,'rpa_C',req,dict(session='s1'),1,Mock()))
        client.tool.assert_not_called()
        self.assertIsNone(agent.remote_poll(req,{},Mock()))
        self.x.client.tool.assert_not_called()

    def expired_case(self,**changes):
        x=self.x
        x.packet['execution_watch']['since']=x.now-5401
        x.store(x.packet)
        result=dict(ref=x.ref,status='READY',started=True,terminal=True,round_finished=True,
                    run_id='real',rows_count=5,repair_used=False)
        result.update(changes)
        def tool(name,**kwargs):
            self.assertEqual(name,'read_session')
            if kwargs['session_id']=='original':
                return dict(result=dict(session_id='original',turns=1,status='idle',queued=0,
                                        last_result=dict(result=json.dumps(result))))
            raise TimeoutError('review unavailable')
        x.client.tool.side_effect=tool

    def test_late_original_can_settle_when_existing_review_is_offline(self):
        self.expired_case()
        self.assertIsNone(self.poll())
        self.x.release.assert_called_once()
        self.assertEqual(self.x.db.execute('SELECT attempts,state FROM gap').fetchone()[:],(1,'closed'))
        self.assertEqual(self.x.db.execute('SELECT count(*) FROM notification').fetchone()[0],1)
        self.assertEqual([c.kwargs['session_id'] for c in self.x.client.tool.call_args_list],['original','audit'])

    def test_older_controller_already_observed_end_but_lost_late_original(self):
        self.x.packet.update(observed_end=self.x.now-100,next_task_read=self.x.now-90)
        self.expired_case()
        self.assertIsNone(self.poll())
        self.x.release.assert_called_once()

    def test_conflicting_reviewer_cannot_overwrite_a_real_late_run(self):
        self.expired_case()
        result=dict(ref=self.x.ref,status='READY',started=True,terminal=True,round_finished=True,
                    run_id='real',rows_count=5,repair_used=False)
        self.x.packet.update(observed_end=self.x.now-50,late_original=result,late_original_checked=True)
        self.x.store(self.x.packet)
        wrong=dict(ref='check',original_ref=self.x.ref,status='completed',started=True,
                   terminal=True,round_finished=True,run_id='wrong',rows_count=5,repair_used=False)
        with patch.object(d,'poll_remote_until',side_effect=[wrong,None]):
            for _ in range(2):
                saved=self.poll()
                self.x.release.assert_not_called()
                self.assertEqual(saved['late_original']['run_id'],'real')
                self.assertTrue(saved.get('fallback_needed'))
                self.clock.return_value+=1900

    def test_ambiguous_or_conflicting_late_original_does_not_clear_guard(self):
        for changes in [dict(ref='wrong'),dict(table='wrong'),dict(account_id='wrong'),
                        dict(source_type='rpa_D'),dict(run_id=None),dict(terminal=False),
                        dict(evidence={'process_active':True}),dict(deployment_pending=True)]:
            with self.subTest(changes=changes):
                self.expired_case(**changes)
                self.assertTrue(self.poll()['audit_needed'])
                self.x.release.assert_not_called()
                self.assertIsNone(self.x.db.execute('SELECT 1 FROM notification').fetchone())
