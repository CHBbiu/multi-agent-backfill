"""In-memory message generation. No receiver, guard, collector or store is started."""
import json
import unittest
from unittest.mock import patch

import unknown_agent as agent


class GuardDirective(unittest.TestCase):
    def setUp(self):
        self.req=dict(ref='a'*32,clock_episode='gap-51',phase='execute',source='rpa_G',
                      previous={},phase_contract=3,period_type='day',reason='test',
                      scope=dict(table='products',job_code='rpa-products',ledger_id=101,
                                 business_day='2026-12-24',account_id=1,account_name='Sample'))
        self.enterContext(patch.object(agent,'config',return_value={}))

    def test_first_launch_then_retry_and_repair_keep_controller_episode(self):
        for phase in ('execute','prepare_repair','repair'):
            with self.subTest(phase=phase):
                req=dict(self.req,phase=phase)
                text=agent.remote_instruction(req)
                command=r'& "$HOME\.rpa-clock\guard.cmd" --episode gap-51 --ref '
                self.assertIn(command+req['ref']+'\n',text)
                self.assertNotIn('--until',text)
                self.assertIn('-- 原程序 参数',text)
                self.assertIn('返回124',text)
                self.assertIn('只查原单',text)
                self.assertEqual(text.count('guard.cmd'),1)
                self.assertIn('BACKFILL_NOT_AFTER',text)
                for key in ('exited','no_queue','no_process','no_lock','no_download','no_write','no_deploy','no_rollback'):
                    self.assertIn(key+':true',text)
                self.assertIn('exit_proof={ref,session,source',text)
                self.assertIn('checked_at:Unix秒',text)
                self.assertIn('原 AI Link 会话号',text)
                self.assertIn('不能用核查会话号',text)
                self.assertIn('原作业 run_id 已核实',text)
                self.assertIn('未知不得猜填',text)
                self.assertIn('有缺项不填证明',text)
                retry=dict(req,ref='b'*32,previous=dict(status='retry_original'),
                           task_deadline=1798099800,episode_until=1798099200)
                text=agent.remote_instruction(retry)
                stamp=agent.datetime.fromtimestamp(1798099200,agent.BEIJING).isoformat(timespec='seconds')
                self.assertIn(command+retry['ref']+' --until '+stamp+'\n',text)
                self.assertLessEqual(len(text),16000)
                self.assertEqual(req['clock_episode'],'gap-51')

    def test_read_only_tracking_cannot_claim_or_start(self):
        for kwargs in (dict(phase='check'),dict(phase='delivery_audit'),dict(pilot=True),
                       dict(_tracking_only=True),dict(read_only=True),dict(verify_only=True),dict(h_recovery=True),
                       dict(range_batch={'verify_existing':True}),dict(h_owner={'read_only':True}),
                       dict(i_owner={'read_only':True})):
            with self.subTest(kwargs=kwargs),patch.object(agent,'_instruction',return_value='只读'),\
                 patch('range_batch.instruction',return_value='只查旧任务'):
                self.assertNotIn('guard.cmd',agent.instruction(dict(self.req,**kwargs)))
        audit=dict(self.req,phase='audit',original_session='original',original_ref='c'*32)
        text=agent.instruction(audit)
        self.assertNotIn('guard.cmd',text)
        self.assertIn('exit_proof',text)
        self.assertIn('只读追查',text)

    def test_native_json_legacy_and_current_keep_original_wire_contract(self):
        req=dict(self.req,source='rpa_H',scope=dict(self.req['scope'],table='taobao_affiliate_order_detail',
                 job_code='taobao-affiliate-order-daily'),reason='ATTRIBUTION_INCOMPLETE: test')
        for legacy in (True,False):
            with patch.object(agent,'config',return_value={'h_taobao_legacy_packet':legacy}):
                wire=agent.remote_instruction(req)
                self.assertEqual(json.loads(wire)['ref'],req['ref'])
                self.assertNotIn('guard.cmd',wire)
                self.assertEqual(wire,agent.remote_instruction({k:v for k,v in req.items() if k!='clock_episode'}))

    def test_j_read_only_plan_and_guarded_production_are_separate(self):
        import j_uu
        req=dict(self.req,source='rpa_J',phase='check')
        message=agent.remote_instruction(req)
        self.assertIn('本轮 check 只核查',message)
        self.assertNotIn('guard.cmd',message)
        self.assertFalse(j_uu.permit(req,dict(guard=True),{},None,paused=False,conflict=False))
        self.assertIn('guard.cmd',agent.remote_instruction(dict(req,phase='execute')))
        for legacy in (1,2):
            old=dict(req,phase_contract=legacy)
            text=agent.remote_instruction(old)
            self.assertIn('只读检查严禁启动作业或调用下列命令',text)
            self.assertIn('guard.cmd',text)
            self.assertNotIn('guard.cmd',agent.remote_instruction(dict(old,read_only=True)))
            self.assertNotIn('guard.cmd',agent.remote_instruction(dict(old,previous={'plan_errors':['recheck']})))

    def test_combined_owner_check_can_only_bind_if_execution_is_already_authorized(self):
        for source,owner in (('rpa_C','i_owner'),('rpa_I','i_owner'),('rpa_D','h_owner')):
            req=dict(self.req,source=source,phase='check',**{owner:dict(ordinary=1,repairs=0)})
            text=agent._guard_directive(req,None)
            self.assertIn('仅原协议明确授权',text)
            self.assertIn('--episode gap-51',text)
            req[owner]['read_only']=True
            self.assertEqual(agent._guard_directive(req,None),'')

    def test_cd_native_protocol_keeps_absolute_deadline_and_owner_handoff_binds_episode(self):
        import test_cd_handoff
        for source in ('rpa_C','rpa_D'):
            with self.subTest(source=source):
                h=test_cd_handoff.NativeHandoff()
                h.setUp()
                try:
                    h.fresh(source)
                    h.req['clock_episode']='gap-51'
                    issued=h.req['cd_issued']
                    deadline=h.req['task_deadline']
                    h.start()
                    wire=h.link.tool.call_args.kwargs['text']
                    self.assertNotIn('guard.cmd',wire)
                    self.assertNotIn('clock_episode',wire)
                    self.assertEqual(agent.cd_direct.decode(wire,source,issued+1)['task_deadline'],deadline)
                    with self.assertRaises(ValueError):
                        agent.cd_direct.decode(wire,source,deadline)
                    trace={'cd_handoff':{'answer':{'reason':'unstarted'}}}
                    text=agent.cd_handoff.prompt(h.req,trace,agent.remote_instruction)
                    self.assertIn('--episode gap-51 --ref '+h.req['ref'],text)
                    self.assertIn('--until '+agent.datetime.fromtimestamp(deadline,agent.BEIJING).isoformat(
                        timespec='seconds'),text)
                    self.assertLessEqual(len(text),16000)
                finally:
                    h.doCleanups()

    def test_missing_episode_keeps_previous_protocol_and_bad_command_values_fail_closed(self):
        old={k:v for k,v in self.req.items() if k!='clock_episode'}
        self.assertNotIn('guard.cmd',agent.instruction(old))
        for extra in (dict(clock_episode='gap-1&other'),dict(ref='x; run'),dict(ref='--until')):
            text=agent.instruction(dict(self.req,**extra))
            self.assertNotIn('guard.cmd',text)
            self.assertIn('禁止启动生产或修复',text)

    def test_maximum_length_guarded_message_keeps_command_and_scope(self):
        size=len(agent.remote_instruction(self.req))
        req=dict(self.req,reason='x'*(16000-size+len(self.req['reason'])))
        text=agent.remote_instruction(req)
        self.assertEqual(len(text),16000)
        self.assertIn('guard.cmd',text)
        self.assertEqual(json.loads(text.splitlines()[-1])['scope'],self.req['scope'])
