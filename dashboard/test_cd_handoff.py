"""C/D execution, exception handoff, restart and review using a stub relay only."""
import copy
import json
import time
import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import cd_direct
import cd_handoff
import unknown_agent as agent


class NativeHandoff(unittest.TestCase):
    def setUp(self):
        self.link=Mock()
        for name,options in (
                ('remote_target',dict(side_effect=lambda req:(req['source'],{}))),
                ('require_online_peer',{}), ('StdioLink',dict(return_value=self.link))):
            ctx=patch.object(agent,name,**options)
            ctx.start()
            self.addCleanup(ctx.stop)
        self.fresh()

    def fresh(self, peer='rpa_D', previous=None):
        now=time.time()
        stamp=datetime.fromtimestamp(now,cd_direct.ZONE)-timedelta(seconds=1)
        when=stamp.replace(tzinfo=None).isoformat(' ')
        scope=dict(ledger_id=41,job_code='test_1',table='test_detail',
                   business_day=(stamp.date()-timedelta(days=1)).isoformat(),account_name='Test',account_id=8)
        req=dict(source=peer,scope=scope,phase='execute',phase_contract=3,ref='c'*32,period_type='day',
                 automatic_report_day=stamp.date().isoformat(),baseline_reported=when,previous=previous or {},
                 reason='采集失败',cd_direct=cd_direct.CATALOG_VERSION,cd_issued=now,
                 task_deadline=now+60,cd_targets=[dict(scope,baseline_reported=when)])
        req['h_owner' if peer=='rpa_D' else 'i_owner']=dict(ordinary=2,repairs=1)
        self.packet=dict(guard=True,req=req,submission_started=True,launch_pending=False)
        self.saved=[]
        self.link.reset_mock()
        self.link.tool.side_effect=None

    @property
    def req(self):
        return self.packet['req']

    def poll(self,response):
        self.link.tool.return_value=response
        return agent.remote_poll(self.req,self.packet,lambda p:self.saved.append(copy.deepcopy(p)))

    def start(self):
        self.assertIsNone(self.poll(dict(id='native_req',status='completed',
            result=dict(session_id='native',status='running',turn=1,queued=0))))
        sent=self.link.tool.call_args
        self.assertEqual(sent.args,('start_session',))
        self.assertEqual(sent.kwargs['client_id'],self.req['ref'])
        self.assertTrue(sent.kwargs['text'].startswith(cd_direct.PREFIX))
        self.assertEqual(self.packet['session'],'native')

    def native_answer(self,**patches):
        marker=dict(version=self.req['cd_direct'],scope=self.req['scope'],targets=self.req['cd_targets'],
                    received=self.req['cd_issued'],finished=time.time(),peer=self.req['source'])
        answer=dict(ref=self.req['ref'],status='needs_agent',reason='需要核实既有导出任务',
                    confirmed_not_started=True,started=False,production_unchanged=True,cd_execution=marker)
        answer.update(patches)
        return dict(status='completed',result=dict(session_id='native',status='idle',turns=1,queued=0,
                    last_result=dict(is_error=False,exit_code=0,result=json.dumps(answer))))

    def stage(self):
        self.start()
        deadline=self.req['task_deadline']
        self.assertIsNone(self.poll(self.native_answer()))
        self.assertEqual(self.link.tool.call_count,2)
        self.packet=json.loads(json.dumps(self.saved[-1]))
        self.assertEqual(self.packet['cd_handoff']['request_id'],'native_req')
        self.assertEqual(self.packet['cd_handoff']['session'],'native')
        self.assertTrue(self.packet['guard'])
        self.assertFalse(self.packet['submission_started'])
        for key in ('request_id','session','execution_watch','observed_end','source_turn','submitted_at'):
            self.assertNotIn(key,self.packet)
        self.assertEqual(self.req['task_deadline'],deadline)
        self.packet['submission_started']=True  # Normal owner revalidation completed.

    def test_only_unstarted_native_turn_may_transfer_once_and_keep_both_handles(self):
        for peer in ('rpa_C','rpa_D'):
            with self.subTest(source=peer):
                self.fresh(peer)
                self.stage()
                self.assertIsNone(self.poll(dict(id='owner_req',status='completed',
                            result=dict(session_id='owner',status='running',turn=1,queued=0))))
                sent=self.link.tool.call_args
                self.assertEqual(sent.args,('start_session',))
                self.assertEqual(sent.kwargs['peer'],peer)
                self.assertNotEqual(sent.kwargs['client_id'],self.req['ref'])
                self.assertEqual(sent.kwargs['client_id'],self.req['cd_handoff'])
                self.assertFalse(sent.kwargs['text'].startswith(cd_direct.PREFIX))
                self.assertIn('需要核实既有导出任务',sent.kwargs['text'])
                self.assertIn(self.req['ref'],sent.kwargs['text'])
                self.assertEqual(self.packet['execution_watch']['session'],'owner')
                result=dict(ref=self.req['ref'],status='completed',started=True,terminal=True,
                            run_id='run-1',round_finished=True,rows_count=3)
                reply=dict(status='completed',result=dict(session_id='owner',status='idle',turns=1,queued=0,
                    last_result=dict(is_error=False,exit_code=0,result=json.dumps(result))))
                self.assertEqual(self.poll(reply),result)
                self.assertEqual(self.packet['source_turn']['session_id'],'owner')
                trace=cd_handoff.phase_receipt(self.packet)
                self.assertEqual(trace['client_id'],sent.kwargs['client_id'])
                self.assertEqual(trace['request_id'],'owner_req')
                self.assertEqual(trace['cd_handoff']['session'],'native')
                self.assertIn('finished',trace['cd_handoff']['answer']['cd_execution'])
                self.assertEqual([c.args[0] for c in self.link.tool.call_args_list],
                                 ['start_session','read_session','start_session','read_session'])

    def test_retry_lost_agent_post_uses_same_owner_client_id_and_identical_prompt(self):
        self.stage()
        self.link.tool.side_effect=TimeoutError
        with self.assertRaises(TimeoutError):
            self.poll(None)
        first=self.link.tool.call_args
        self.packet=json.loads(json.dumps(self.saved[-1]))
        self.assertTrue(self.packet['launch_pending'])
        self.link.tool.side_effect=None
        with patch.object(agent,'remote_instruction',side_effect=AssertionError('regenerated payload')):
            self.assertIsNone(self.poll(dict(id='owner_req',status='pending')))
        self.assertEqual(first,self.link.tool.call_args)
        self.assertIsNone(self.poll(dict(id='owner_req',status='completed',result=dict(session_id='owner'))))
        self.assertEqual(self.link.tool.call_args.args,('request_status',))
        self.assertEqual(self.link.tool.call_args.kwargs['request_id'],'owner_req')

    def test_started_failed_unknown_and_wait_are_never_reissued(self):
        for outcome in ('completed','failed','uncertain','wait','empty','blocked'):
            with self.subTest(status=outcome):
                self.fresh()
                self.start()
                answer=self.poll(self.native_answer(status=outcome,started=True,run_id='existing'))
                self.assertEqual(answer['status'],outcome)
                self.assertEqual(self.packet['session'],'native')
                self.assertNotIn('source_turn',self.packet)
                self.assertNotIn('cd_handoff',self.req)

    def test_uncertain_or_contradictory_native_claim_never_authorizes_owner(self):
        for bad in (dict(ref='other'),dict(confirmed_not_started=False),dict(started=True),dict(run_id='x'),
                    dict(production_unchanged=False),dict(export_submitted=True),dict(reason=''),
                    dict(evidence={'pending_write':True}),dict(repair_used=True),dict(cd_execution={})):
            with self.subTest(changes=bad):
                self.fresh()
                self.start()
                self.assertEqual(self.poll(self.native_answer(**bad))['status'],'uncertain')
                self.assertEqual(self.packet['session'],'native')
                self.assertNotIn('cd_handoff',self.req)

    def test_expired_or_tracking_only_and_ambiguous_native_reply_preserve_original(self):
        for flag in ('expired','tracking','stop','wrong_session','duplicate','truncated','error'):
            with self.subTest(flag=flag):
                self.fresh()
                self.start()
                reply=self.native_answer()
                final=reply['result']['last_result']
                if flag=='expired':
                    self.req['task_deadline']=time.time()-1
                elif flag=='tracking':
                    self.req['_tracking_only']=True
                elif flag=='stop':
                    self.packet['execution_watch']['stop_requested']=time.time()
                elif flag=='wrong_session':
                    reply['result']['session_id']='different'
                elif flag=='duplicate':
                    final['result']='{"started":true,'+final['result'][1:]
                elif flag=='truncated':
                    final['result']+='…(+1000)'
                else:
                    final['is_error']=True
                self.assertEqual(self.poll(reply)['status'],'uncertain')
                self.assertNotIn('cd_handoff',self.packet)

    def test_native_uses_new_session_owner_continues_prior_conversation(self):
        self.fresh('rpa_C',dict(source_turn=dict(peer='rpa_C',session_id='prior',turns=4)))
        self.stage()
        self.assertIsNone(self.poll(dict(id='owner_req',status='completed',
                        result=dict(session_id='prior',turn=5,status='running',queued=0))))
        self.assertEqual(self.link.tool.call_args.args,('send_message',))
        self.assertEqual(self.link.tool.call_args.kwargs['session_id'],'prior')
        self.assertEqual(self.packet['execution_watch']['turn'],5)

    def test_credential_failure_stops_handoff_and_a_changed_scope_cannot_relaunch(self):
        self.start()
        self.assertEqual(self.poll(self.native_answer(reason_code='invalid_credentials'))['status'],'blocked')
        self.assertNotIn('cd_handoff',self.req)
        self.fresh()
        self.stage()
        self.req['scope']['ledger_id']=42
        self.assertEqual(self.poll(None)['status'],'uncertain')
        self.assertEqual(self.link.tool.call_count,2)

    def test_native_precheck_cannot_bypass_revalidation_or_resend_after_torn_save(self):
        self.stage()
        self.packet['submission_started']=False
        self.assertIsNone(self.poll(None))
        self.packet['submission_started']=True
        self.packet['cd_handoff']['answer']['started']=True
        self.assertEqual(self.poll(None)['status'],'uncertain')
        self.assertEqual(self.link.tool.call_count,2)

    def test_uncertain_handoff_is_a_read_only_review_with_its_own_client_id(self):
        self.stage()
        audit_ref='a'*32
        request=cd_handoff.owner_request(dict(self.req,phase='audit',ref=audit_ref,original_ref=self.req['ref'],
                   original_receiver='rpa_D',original_session='owner',original_request_id='owner_req',
                   last_receipt=dict(status='uncertain')))
        self.assertFalse(any(k.startswith('cd_') for k in request))
        packet=dict(req=request)
        self.link.tool.return_value=dict(status='completed',id='audit_req',result={'session_id':'audit'})
        self.assertIsNone(agent.remote_poll(request,packet,lambda _:None))
        args=self.link.tool.call_args.kwargs
        self.assertEqual(args['client_id'],audit_ref)
        self.assertIn('只读',args['text'])
        self.assertIn(self.req['ref'],args['text'])
        self.assertFalse(args['text'].startswith(cd_direct.PREFIX))

    def test_version_one_and_unmatched_native_turns_do_not_trigger_handoff(self):
        self.req['cd_direct']=cd_direct.VERSION
        self.start()
        self.assertEqual(self.poll(self.native_answer())['status'],'uncertain')
        self.assertNotIn('cd_handoff',self.packet)
        self.fresh()
        self.start()
        reply=self.native_answer()
        reply['result']['queued']=1
        self.assertIsNone(self.poll(reply))
        self.assertNotIn('cd_handoff',self.packet)
        reply['result'].update(queued=0,turns=2)
        self.assertEqual(self.poll(reply)['status'],'uncertain')
        self.assertNotIn('cd_handoff',self.packet)
