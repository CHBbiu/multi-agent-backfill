import json
import time
import unittest
from datetime import datetime
from unittest.mock import Mock, patch
import unknown_agent as agent
import temu_auto_approval as policy
import h_dispatch_slots as slots
from unknown_watch import open_state
import temu_owner as flow


class TestOwnerApproval(unittest.TestCase):
    def setUp(self):
        self.db=open_state(':memory:')
        self.addCleanup(self.db.close)
        day=datetime.now(policy.BEIJING).date().isoformat()
        stamp=day+' 00:00:00.123000'
        self.now=datetime.fromisoformat(day+'T16:30:00+08:00').timestamp()
        self.req=dict(source='rpa_D',phase='execute',period_type='day',automatic_report_day=day,
                      phase_contract=3,ref='f'*32,baseline_reported=stamp,task_deadline=self.now+3000,
                      h_owner=dict(ordinary=2,repairs=2),previous={},
                      scope=dict(table=policy.BUSINESS_TABLE,job_code=policy.TASK,ledger_id=71,
                                 account_id=-8,account_name='WIS US',business_day=day))
        self.row=dict(id=71,period=day,source_type='rpa_D',table_name=policy.BUSINESS_TABLE,
                      period_type='day',account_id=-8,account_name='WIS US',job_code=policy.TASK,
                      state='UNKNOWN',reason='refresh_failed:ZiniaoAuthenticationRequired',
                      reported_at=datetime.fromisoformat(stamp),rows_count=None)
        self.sid='f64f2252-1455-4b67-ada6-445581856162'
        self.packet=dict(guard=True,receiver='rpa_D',session=self.sid,request_id='req_'+'a'*32,
                         submission_started=True,observed_end=self.now)
        self.ready=dict(ref='f'*32,status='wait',started=False,reason_code='temu_ready',
                        ledger_id=71,no_inflight=True,resources_free=True,login_ready=True)
        self.info=dict(session_id=self.sid,turns=1,status='idle',queued=0,last_result=dict(
                       result=json.dumps(self.ready),exit_code=0,is_error=False))
        self.client=Mock()
        self.client.tool.return_value=dict(id='req_'+'b'*32,status='completed',result=dict(session_id=self.sid))

    def test_reserve_desktop_only_for_exact_scope(self):
        for delta in [dict(account_id=0),dict(table='other'),dict(account_name='other')]:
            req=dict(self.req,scope=dict(self.req['scope'],**delta))
            self.assertFalse(flow.permitted(req,self.now))
        for delta in [dict(phase='repair'),dict(h_owner={'ordinary':0}),dict(source='rpa_C'),dict(pilot=71)]:
            self.assertFalse(flow.permitted(dict(self.req,**delta),self.now))
        with patch.object(time,'time',return_value=self.now):
            self.assertTrue(slots.choose(self.db,self.req))
        self.assertTrue(self.req['d_exclusive'])
        self.assertTrue(self.req['temu_owner'])
        self.assertNotIn('h_parallel',self.req)
        text=agent.remote_instruction(self.req)
        self.assertIn('temu_wis_us_preflight.py',text)
        self.assertIn('--until '+str(int(self.req['task_deadline'])),text)
        self.assertNotIn('直接执行，无需主控批准',text)
        self.assertIn('temu_ready',text)
        self.assertIn('--ref '+flow.approval_id(self.req['ref']),text)

    def test_live_guard_missing_hold_existing_rows_or_competing_job(self):
        self.req.update(d_exclusive=True,temu_owner=True)
        for hold,count,other,allowed in [(None,0,None,False),('other',0,None,False),
                (self.req['ref'],3,None,False),(self.req['ref'],0,{'id':'busy'},False),
                (self.req['ref'],0,None,True)]:
            with self.subTest(hold=hold,count=count,other=other), \
                    patch.object(time,'time',return_value=self.now), \
                    patch.object(policy,'connect') as connect, \
                    patch.object(policy,'one',side_effect=[self.row,dict(id=hold) if hold else None,other]), \
                    patch.object(policy,'target_rows',return_value={'rows_count':count}):
                self.assertEqual(bool(flow.verified_approval(self.req,self.packet)),allowed)
                connect.assert_called_once_with(policy.ENV,readonly=True)

    def test_reopened_case_uses_own_round_budget(self):
        self.req.pop('task_deadline')
        self.req.update(temu_owner=True,d_exclusive=True,episode_until=self.now+70000)
        text=agent.remote_instruction(self.req)
        self.assertIn('--until FIRST_TURN_DEADLINE',text)
        self.assertIn('password_not_filled',text)
        self.assertNotIn('--until '+str(int(self.now+70000)),text)

    def test_auto_login_is_limited_to_two_store_routes(self):
        from h_owner import login_policy
        uk = dict(self.req['scope'], table='amazon_uk_ad_spend_record',
                  job_code='voyage:amazon_uk_ad_spend',account_id=-7)
        for scope in (uk,self.req['scope']):
            req = dict(self.req,scope=scope)
            self.assertIn('自动登录',login_policy(req))
            self.assertIn('密码错误立即停止',login_policy(req))
            for other in (dict(req,source='rpa_H'),dict(req,scope=dict(scope,account_id=-99)),
                          dict(req,scope=dict(scope,table='other'))):
                self.assertNotIn('自动登录',login_policy(other))
        self.req.update(temu_owner=True,d_exclusive=True)
        text = agent.remote_instruction(self.req)
        self.assertIn('已证实自动登录程序缺陷',text)
        self.assertIn('保留采集前审批',text)
        self.assertNotIn('验证码、登录失效、平台限流不改代码',text)

    def test_approval_bound_to_current_report_and_original_delivery(self):
        self.req.update(d_exclusive=True,temu_owner=True)
        data=flow.build(self.req,self.packet,self.row,self.now)
        self.assertEqual(data['delivery_request_id'],self.packet['request_id'])
        self.assertEqual(data['delivery_ref'],self.req['ref'])
        self.assertEqual(data['session_id'],self.sid)
        self.assertNotEqual(data['check_id'],self.req['ref'])
        for delta in [dict(state='READY'),dict(id=94),dict(account_name='other'),dict(reported_at=datetime.now())]:
            self.assertIsNone(flow.build(self.req,self.packet,dict(self.row,**delta),self.now))
        self.assertIsNone(flow.build(self.req,self.packet,self.row,self.now+3001))

    def test_only_authorized_second_turn_and_no_repeat(self):
        self.req.update(d_exclusive=True,temu_owner=True)
        with patch.object(time,'time',return_value=self.now),patch.object(flow,'verified_approval') as verify:
            verify.return_value=flow.build(self.req,self.packet,self.row,self.now)
            def advance(info):
                return flow.approve(self.client,self.req,self.packet,info,Mock())
            for invalid in (dict(login_ready=False),dict(login_ready=1),dict(started=0),
                            dict(no_inflight=False),dict(resources_free=False),
                            dict(started=True),dict(run_id='active'),dict(ledger_id=23),dict(ref='x')):
                info=dict(self.info,last_result=dict(self.info['last_result'],result=json.dumps(dict(self.ready,**invalid))))
                self.assertFalse(advance(info))
            for invalid in (dict(turns=2),dict(queued=1),dict(session_id='other'),dict(status='running')):
                self.assertFalse(advance(dict(self.info,**invalid)))
            self.client.tool.assert_not_called()
            self.assertTrue(advance(self.info))
            call=self.client.tool.call_args
            self.assertEqual(call.args,('send_message',))
            self.assertEqual(call.kwargs['text'],policy.approval_text(verify.return_value))
            self.assertEqual(call.kwargs['client_id'],verify.return_value['check_id'])
            self.assertEqual(self.packet['temu_delivery']['request_id'],'req_'+'a'*32)
            self.assertFalse(advance(self.info))
            self.client.tool.assert_called_once()

    def test_original_poll_replayed_then_terminal(self):
        self.req.update(d_exclusive=True,temu_owner=True)
        self.req['previous']={'source_turn':dict(peer='rpa_D',session_id=self.sid,turns=4)}
        self.assertIsNone(agent.owner_turn(self.req,'rpa_D'))
        packet=dict(self.packet,req=self.req)
        deadline=self.req['task_deadline']
        final=dict(ref=self.req['ref'],status='failed',started=True,terminal=True,run_id='P1')
        second=dict(self.info,turns=2,last_result=dict(result=json.dumps(final),exit_code=0))
        self.client.tool.side_effect=[dict(result=self.info),self.client.tool.return_value,
                                      dict(result=self.info),dict(result=second)]
        with patch.object(time,'time',return_value=self.now),patch.object(flow,'verified_approval') as verify, \
                patch.object(agent,'StdioLink',return_value=self.client), \
                patch.object(agent,'remote_target',return_value=('rpa_D',{})):
            verify.return_value=flow.build(self.req,packet,self.row,self.now)
            self.assertIsNone(agent.remote_poll(self.req,packet,Mock()))
            restored=json.loads(json.dumps(packet))
            self.assertIsNone(agent.remote_poll(restored['req'],restored,Mock()))
            result=agent.remote_poll(restored['req'],restored,Mock())
            self.assertEqual(result['run_id'],'P1')
            self.assertEqual(restored['source_turn']['turns'],2)
            self.assertEqual(restored['req']['task_deadline'],deadline)
            self.assertEqual([c.args[0] for c in self.client.tool.call_args_list],
                             ['read_session','send_message','read_session','read_session'])

    def test_lost_approval_ack_never_resends(self):
        self.req.update(d_exclusive=True,temu_owner=True)
        self.client.tool.side_effect=TimeoutError()
        with patch.object(time,'time',return_value=self.now),patch.object(flow,'verified_approval') as verify:
            verify.return_value=flow.build(self.req,self.packet,self.row,self.now)
            saved=[]
            with self.assertRaises(TimeoutError):
                flow.approve(self.client,self.req,self.packet,self.info,lambda p:saved.append(json.dumps(p)))
            self.assertFalse(flow.approve(self.client,self.req,json.loads(saved[0]),self.info,Mock()))
            self.client.tool.assert_called_once()

    def test_expiring_during_save_leaves_no_phantom_turn(self):
        self.req.update(d_exclusive=True,temu_owner=True)
        with patch.object(time,'time',return_value=self.now),patch.object(flow,'verified_approval') as verify:
            verify.return_value=flow.build(self.req,self.packet,self.row,self.now)
            def expire(packet):
                self.req['task_deadline']=self.now
            self.assertFalse(flow.approve(self.client,self.req,self.packet,self.info,expire))
            self.assertNotIn('temu_delivery',self.packet)
            self.client.tool.assert_not_called()
