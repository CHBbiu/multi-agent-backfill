import json
import unittest
from unittest.mock import Mock, patch

import executor_policy as rules
import executor_watch as watch
import i_owner
import test_cg_slots as cg
import test_dk_owner as dk
import test_automatic_dispatch as generic
import test_i_owner as io
import unknown_agent as agent
import unknown_dispatch as d


class ExecutionRules(unittest.TestCase):
    def fixture(self,kind):
        x=kind()
        self.addCleanup(x.doCleanups)
        x.setUp()
        if kind==cg.CGSlots:
            x.add(1,'rpa_C','pdd_daily.abc','pdd_shop_video_daily_data','店 [shop]')
        return x

    def test_both_sources_promote_text_and_codes(self):
        for kind in (cg.CGSlots,io.IOwner):
            for code in (None,'write_mode_conflict','write_policy_conflict'):
                with self.subTest(kind=kind,code=code):
                    x=self.fixture(kind)
                    r=dict(status='wait',started=False,production_unchanged=True,observation_only=True,
                           reason_code=code,reason='冲突' if code else '原生产入口采用先删除后插入的写入方式，与本单禁止删后重插的要求冲突。')
                    if kind==cg.CGSlots:
                        f,req=x.c_order()
                        x.finish_c(f,req,**r)
                        x.now+=d.COOLDOWN+1
                        _,n=x.c_order()
                    else:
                        req=x.next_order()
                        x.end(req,**r)
                        n=x.next_order()
                    self.assertIn('90分钟',agent.remote_instruction(req))
                    self.assertIn('禁止用 REPLACE INTO',agent.remote_instruction(req))
                    self.assertEqual(n['phase'],'repair')
                    self.assertEqual(n['i_owner']['ordinary'],3)
                    self.assertEqual(n['i_owner']['repairs'],2)
                    x.doCleanups()

    def test_no_inference_on_ambiguous_or_busy(self):
        for reason in ('禁止删后重插','原生产入口不再执行先删后插','原程序可能必须先删除后重插',
                       '原生产入口未采用先删后插','等待锁，原程序必须先删后插'):
            self.assertFalse(rules.text_write_conflict(reason),reason)
        v=dict(status='wait',started=False,production_unchanged=True,reason='原程序必须先删后插')
        for override in (dict(production_unchanged=False),dict(started=True),dict(run_id='x'),
                         dict(access_failure='login'),dict(needs_exclusive=True),dict(failure_kind='quota')):
            self.assertFalse(i_owner.write_defect(dict(v,**override)))

    def test_credentials_not_session_expiry(self):
        for reason in ('密码错误','账号或密码不正确','账号密码不匹配','login.invalid_credentials'):
            self.assertTrue(rules.credentials(dict(reason=reason)))
        for reason in ('登录超时','未确认密码错误','登录过期','密码错误已修复','可能是密码错误','验证码错误'):
            self.assertFalse(rules.credentials(dict(reason=reason)))
        row=dict(source_type='rpa_I',account_name='账号｜hexi_181',table_name='xhs_juguang_collection_log')
        self.assertTrue(rules.pause(row,{}))
        self.assertFalse(rules.pause(dict(row,account_name='hexi_1810'),{}))
        self.assertFalse(rules.pause(dict(row,table_name='xhs_pgy_order_batch'),{}))

    def test_hexi_only_four_tables_both_accounts(self):
        for table,code,account in (
            ('xhs_juguang_collection_log','hexi_181',-296168002517050651),
            ('xhs_juguang_account_flow_daily','hexi_181',-296168002517050651),
            ('xhs_pgy_order_batch','pg003',-91590456755470358),
            ('xhs_pgy_order_detail','pg003',-91590456755470358)):
            row=dict(source_type='rpa_I',table_name='db.'+table,account_name='账号｜赫系 / account_code='+code)
            self.assertTrue(rules.pause(row,{}))
            self.assertEqual(rules.pause_reason(row),rules.HEXI_HOLD)
            self.assertTrue(rules.pause(dict(row,account_name='',account_id=account),{}))
            self.assertFalse(rules.pause(dict(row,source_type='rpa_H'),{}))
            self.assertFalse(rules.pause(dict(row,table_name='xhs_merchant_order_detail'),{}))
            self.assertFalse(rules.pause(dict(row,account_name=code+'0'),{}))
            self.assertFalse(rules.pause(dict(row,account_name='账号｜【墨雪】【赫系】/WIS/KONO / source_account_code=pg001'),{}))
            req=dict(source='rpa_I',scope=dict(table=table,account_id=account))
            self.assertIn('禁止登录',agent.i_collection_rules(req))

    def test_timeout_audit_tracks_specific_turn(self):
        x=self.fixture(cg.CGSlots)
        _,req=x.c_order()
        text=agent.remote_instruction(dict(req,phase='audit',original_ref=req['ref'],
            expired_turn={'session':'expired_source','turn':3,'since':100}))
        for expected in ('expired_source','第 3 轮','task_runs','生产未变','禁止启动采集','original_ref'):
            self.assertIn(expected,text)

    def test_h_d_k_confirmed_conflict_before_start(self):
        for source in ('rpa_D','rpa_H','rpa_K'):
            x=self.fixture(dk.DKOwner)
            x.add(1,source,next(iter(dk.slots.BY_SOURCE[source])))
            req=x.request(1)
            self.assertIn('异常退出追查原单',agent.remote_instruction(req))
            x.finish(req,status='blocked',started=False,production_unchanged=True,
                     reason_code='write_mode_conflict',reason='原程序必须先删后插')
            self.assertEqual(x.request(1)['phase'],'repair')
            self.assertEqual(x.gap(1)['attempts'],0)
            x.doCleanups()

    def test_generic_wait_advances_to_original_repair_protocol(self):
        x=self.fixture(generic.AutomaticDispatch)
        req=d.request(x.row,'execute','original',{'plan':{'table':'detail'}})
        gap=x.db.execute('SELECT * FROM gap').fetchone()
        result=dict(status='wait',started=False,production_unchanged=True,
                    reason='原生产入口采用先删除后插入的写入方式')
        with (patch.object(d,'latest',return_value=x.row),patch.object(d,'release'),
              patch.object(d.time,'time',return_value=x.now) as clock):
            d.complete(x.db,None,{'id':'original'},gap,req,result)
            clock.return_value+=d.COOLDOWN+1
            d.enqueue_due(x.db,None,indexed=True)
        self.assertEqual(x.db.execute('SELECT phase FROM dispatch').fetchone()[0],'prepare_repair')
        self.assertEqual(x.db.execute('SELECT attempts FROM gap').fetchone()[0],0)

    def test_credentials_never_promote_or_emit_intermediate_notice(self):
        for kind in (io.IOwner,cg.CGSlots):
            x=self.fixture(kind)
            result=dict(status='blocked',started=False,reason_code='login.invalid_credentials',needs_repair=True)
            if kind==io.IOwner:
                x.end(x.next_order(),**result)
                gap=x.gap()
            else:
                x.finish_c(*x.c_order(),**result)
                gap=x.db.execute('SELECT * FROM gap WHERE ledger=1').fetchone()
            self.assertEqual((gap['state'],gap['attempts']),('blocked',1))
            self.assertFalse(x.db.execute('SELECT 1 FROM notification').fetchone())
            x.doCleanups()

    def test_confirmed_absence_releases_slot_but_uncertain_does_not(self):
        x=self.fixture(cg.CGSlots)
        f,req=x.c_order()
        p=json.loads(f['receipt'])
        # After 90 minutes only a previously accepted read-only handle can be polled.
        p.update(guard=True,submission_started=True,session='orig',receiver='rpa_C',request_id='rq',
                 execution_watch=dict(session='orig',ref=f['id'],turn=1,stop_requested=x.now-1,since=x.now-5401),
                 observed_end=x.now,result={'status':'uncertain'},
                 audit=dict(ref='check',session='readonly',request_id='probe',receiver='rpa_C',deadline=x.now-1),
                 next_audit=x.now-1,audit_needed=True)
        with x.db:
            x.db.execute('update dispatch set receipt=? where id=?',(json.dumps(p),f['id']))
        def flight():
            return x.db.execute('select * from dispatch where id=?',(f['id'],)).fetchone()
        answer=dict(original_ref=f['id'],status='not_started',started=False,reason='进程未启动')
        with (patch.object(d,'release') as release,patch.object(d,'poll_remote_until',return_value=answer) as read,
              patch.object(d,'one',return_value={'state':'AUTO_HELD','active':1}),
              patch.object(d.time,'time',return_value=x.now) as now):
            d.run_flight(x.db,None,flight(),automatic=True)
            self.assertIsNotNone(flight())
            release.assert_not_called()
            now.return_value+=2000
            answer.update(production_unchanged=True,evidence='该轮执行记录完整，未启动，进程已退出且没有写入')
            d.run_flight(x.db,None,flight(),automatic=True)
            self.assertEqual([call.args[0]['ref'] for call in read.call_args_list],['check','check'])
            release.assert_called_once()
            self.assertIsNone(flight())
            self.assertEqual(x.db.execute('select attempts from gap where ledger=1').fetchone()[0],0)
            self.assertFalse(x.db.execute('select 1 from notification').fetchone())
        x.add(2,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','店 [shop]')
        self.assertEqual(x.c_order()[1]['scope']['ledger_id'],2)


class Deadline(unittest.TestCase):
    def setUp(self):
        self.req=dict(ref='r',source='rpa_C',phase='execute',automatic_report_day='2026-12-15')
        self.receipt=dict(session='s',receiver='p',request_id='q')
        self.live=dict(session_id='s',turns=1,queued=0,status='running')
        self.client=Mock()
        self.client.tool.side_effect=lambda name,**kw: {'peers':[],'result':dict(self.live),'status':'completed'}

    def see(self,t,previous=None,**override):
        with patch.object(watch.time,'time',return_value=t):
            watch.observe(self.client,'p',self.req,self.receipt,dict(self.live,**override),previous,Mock())

    def stops(self):
        return [c for c in self.client.tool.call_args_list if c.args[0]=='stop_session']

    def test_cap_is_running_time_only_and_idempotent(self):
        self.see(1,status='queued')
        self.see(5000,queued=1)
        self.assertNotIn('execution_watch',self.receipt)
        self.see(6000)
        self.see(11399)
        self.assertFalse(self.stops())
        self.see(11400)
        self.see(11500)
        self.assertEqual(len(self.stops()),1)
        self.assertEqual(self.stops()[0].kwargs['session_id'],'s')
        self.assertFalse(watch.safe_absence(self.req,self.receipt,dict(status='not_started')))

    def test_newer_turn_and_completion_race(self):
        self.see(1)
        self.see(5401,turns=2)
        self.see(5402,queued=1)
        self.see(5403,session_id='other')
        self.client.tool.return_value={}
        self.client.tool.side_effect=lambda *args,**kwargs:{'result':dict(self.live,status='idle')}
        self.see(5404)
        self.assertFalse(self.stops())

    def test_followup_turn_all_execution_sources(self):
        for src in 'CDGHIJK':
            self.req['source']='rpa_'+src
            self.assertTrue(watch.applies(self.req))
        previous={'session_id':'s','turns':1}
        self.live['turns']=2
        self.see(1,previous)
        self.see(5401,previous)
        self.assertEqual(len(self.stops()),1)
