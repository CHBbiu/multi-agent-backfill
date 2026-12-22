"""The queue and clock are real. The relay, production guard and business rows are isolated."""
import json
import unittest
from unittest.mock import patch, Mock

import test_held_original
import unknown_dispatch as d
import unknown_agent as agent
import task_budget as budget
import storage


class WholeOrder(unittest.TestCase):
    def setUp(self):
        self.x=x=test_held_original.HeldOrder()
        self.addCleanup(x.doCleanups)
        x.setUp()
        x.audit_case()
        self.db=x.db
        self.p=x.packet
        self.clock=self.enterContext(patch.object(d.time,'time',return_value=x.now))

    def run_one(self):
        self.x.store(self.p)
        d.run_flight(self.db,None,self.x.current(),automatic=True)
        if self.x.current():
            self.p=json.loads(self.x.current()['receipt'])

    def start(self,elapsed=5401):
        self.p['execution_watch']['since']=self.x.now-elapsed
        return self.p['execution_watch']['since']

    def test_expired_original_frees_seat_but_keeps_same_table_and_late_receipt(self):
        self.start(5399)
        self.p.pop('audit')
        self.x.store(self.p)
        budget.migrate(self.db,self.x.now)
        self.assertEqual(len(d.h_slots.reservations(self.db,'rpa_C')),1)
        self.clock.return_value=self.x.now+1
        budget.sweep(self.db,self.clock.return_value)
        self.assertEqual(d.h_slots.reservations(self.db,'rpa_C'),[])
        self.assertEqual(self.x.current()['scope'],'pdd_product_promotion_daily_data')
        self.assertEqual(json.loads(self.x.current()['receipt'])['session'],'original')
        budget.migrate(self.db,self.clock.return_value)
        self.assertEqual(d.h_slots.reservations(self.db,'rpa_C'),[])
        self.x.release.assert_not_called()
        self.x.client.tool.return_value={'result':dict(session_id='original',turns=1,status='idle',queued=0,
            last_result=dict(result=json.dumps(dict(ref=self.x.ref,status='READY',started=True,
                terminal=True,round_finished=True,run_id='real',rows_count=5,repair_used=False))))}
        d.run_flight(self.db,None,self.x.current(),automatic=True)
        self.x.release.assert_called_once()
        self.assertIsNone(self.x.current())

    def test_only_exact_expired_guard_can_share_machine_with_unrelated_collection(self):
        self.start()
        self.p.pop('audit')
        self.p['result'].update(ref=self.x.ref,original_ended=True,no_inflight=True)
        self.x.store(self.p)
        budget.migrate(self.db,self.x.now)
        old=self.p['req']['scope']
        new=dict(source_type='rpa_C',table_name='other',job_code='other',period='2026-12-12')
        self.assertFalse(budget.tracking_guards(self.db,dict(new,table_name=old['table'])))
        guards=budget.tracking_guards(self.db,new)
        self.assertEqual(guards,[(self.x.ref,old['job_code'],old['table'])])
        self.db.create_function('SUBSTRING_INDEX',3,lambda s,_,n:s.split('.')[-1])
        self.db.create_function('JSON_UNQUOTE',1,lambda s:s)
        self.db.create_function('LAST_DAY',1,lambda s:s)
        self.db.execute('CREATE TABLE jobs(id,source_type,state,job_code,table_name,period,active,native_spec)')
        self.db.execute("INSERT INTO jobs VALUES(?,'rpa_C','AUTO_HELD',?,?,'2026-12-12',1,'{}')",guards[0])
        def check(conn,sql,params):
            return conn.execute(sql.replace('%s','?'),params).fetchone()
        with patch.object(storage,'one',check),patch.object(storage,'JOB_TABLE','jobs'):
            def blocked(table):
                return storage.overlapping_backfill(self.db,'rpa_C',table,new['period'],tracking=guards)
            self.assertFalse(blocked('other'))
            self.assertTrue(blocked(old['table']))
            self.db.execute("UPDATE jobs SET state='RUNNING'")
            self.assertTrue(blocked('other'))

    def test_all_sources_free_slot_at_deadline_preserving_original_ref(self):
        for source in ('rpa_C','rpa_D','rpa_E','rpa_G','rpa_H','rpa_I','rpa_J','rpa_K','api'):
            with self.subTest(source=source),self.db:
                self.db.execute("update gap set source=?",(source,))
                self.db.execute("update dispatch set machine=?",(source,))
                self.p['req']['source']=source
                self.start(5400)
                self.x.store(self.p)
                budget.migrate(self.db,self.x.now)
                self.assertEqual(self.x.current()['machine'],'tracking:'+self.x.ref)
                if source in d.h_slots.SOURCES:
                    self.assertEqual(d.h_slots.reservations(self.db,source),[])
                elif source=='rpa_I':
                    self.assertEqual(d.i_slots.reservations(self.db),[])

    def test_failure_before_launch_leaves_only_original_tracking_not_a_fake_clock(self):
        self.p.pop('audit')
        for k in ('session','execution_watch'):
            self.p.pop(k)
        self.p.update(request_id='rid',result=dict(status='uncertain'))
        failure=dict(id='rid',status='failed',is_error=True,
                     result=dict(outcome='executor_error',reason='FileNotFoundError'))
        with patch.object(agent,'source_request_status',return_value=failure):
            agent.remote_poll(self.p['req'],self.p,self.x.store)
        budget.sweep(self.db,self.x.now)
        self.assertEqual(d.h_slots.reservations(self.db,'rpa_C'),[])
        self.assertFalse(self.db.execute('select 1 from task_clock').fetchone())
        self.assertEqual(json.loads(self.x.current()['receipt'])['request_id'],'rid')
        self.x.release.assert_not_called()

    def test_cumulative_cap_stops_exact_running_audit_not_queued_or_newer_turn(self):
        self.start()
        self.p['next_audit']=self.x.now+1700
        info=dict(session_id='audit',turns=1,status='running',queued=0)
        def read(name,**kw):
            if name=='read_session':
                if kw['session_id']=='original':
                    return dict(result=dict(session_id='original',turns=1,status='idle',queued=0))
                return dict(result=info)
            if name=='stop_session':
                self.assertEqual(kw['session_id'],'audit')
                return dict(status='completed')
            self.assertEqual(name,'list_peers')
            return dict(peers=[])
        self.x.client.tool.side_effect=read
        for info['turns'],info['queued'] in [(2,0),(1,1),(1,0)]:
            self.clock.return_value+=65
            self.run_one()
            calls=[c for c in self.x.client.tool.call_args_list if c.args[0]=='stop_session']
            self.assertEqual(len(calls),int(info['turns']==1 and not info['queued']))
        self.assertIsNotNone(self.x.current())
        self.x.release.assert_not_called()

    def test_restart_repair_and_new_request_do_not_reset_deadline(self):
        start=self.start(5300)
        with self.db:
            budget.bind(self.db,self.x.current()['gap_id'],self.p,self.x.now)
        clone=d.open_state(':memory:')
        self.addCleanup(clone.close)
        self.db.backup(clone)
        self.db=clone
        self.x.db=clone
        req=dict(self.p['req'],ref='repair',phase='repair')
        self.p=dict(req=req,guard=True,submission_started=False)
        with clone:
            clone.execute("UPDATE dispatch SET id='repair',phase='repair'")
        self.x.ref='repair'
        self.clock.return_value+=101
        self.run_one()
        self.x.client.tool.assert_not_called()
        self.x.release.assert_called_once()
        self.assertIsNone(self.x.current())
        self.assertEqual(clone.execute("select started from task_clock").fetchone()[0],start)
        self.assertEqual(clone.execute("select state from gap").fetchone()[0],'timed_out')
        with clone:
            clone.execute("update gap set state='waiting'")
        self.x.now=self.clock.return_value+1
        self.x.enqueue()
        self.assertFalse(clone.execute('select 1 from dispatch').fetchone())

    def test_no_new_agent_when_expired_while_awaiting_receipt(self):
        self.start()
        self.p.pop('audit')
        self.x.client.tool.return_value={'result':dict(session_id='original',turns=1,status='idle',queued=0)}
        self.run_one()
        self.x.release.assert_not_called()
        self.assertIsNotNone(self.x.current())
        self.assertTrue(all(c.args[0]=='read_session' for c in self.x.client.tool.call_args_list))
        self.assertFalse(self.db.execute('select 1 from notification').fetchone())

    def test_verified_late_reviewer_can_release_but_never_retry(self):
        self.start()
        self.p['observed_end']=self.x.now-400
        self.p['next_receipt_read']=self.x.now+60
        self.x.store(self.p)
        self.x.poll()
        self.assertIsNone(self.x.current())
        self.x.release.assert_called_once()
        self.assertEqual(self.db.execute('select attempts,state from gap').fetchone()[:],(0,'timed_out'))
        self.clock.return_value+=4000
        self.x.now=self.clock.return_value
        self.x.enqueue()
        self.assertFalse(self.db.execute('select 1 from dispatch').fetchone())

    def test_late_success_settles_once_with_no_extra_attempt(self):
        self.start()
        self.p.pop('audit')
        result=dict(ref=self.x.ref,status='READY',started=True,terminal=True,round_finished=True,
                    run_id='real',rows_count=5,repair_used=False)
        self.x.client.tool.return_value={'result':dict(session_id='original',turns=1,status='idle',queued=0,
                                     last_result=dict(result=json.dumps(result)))}
        self.run_one()
        self.x.release.assert_called_once()
        self.assertEqual(self.db.execute('select attempts,state from gap').fetchone()[:],(1,'closed'))
        self.assertEqual(self.db.execute('select count(*) from notification').fetchone()[0],1)

    def test_first_queue_does_not_start_clock_and_all_members_share_it(self):
        self.p=dict(req=self.p['req'],session='waiting',request_id='q',submitted_at=self.x.now-7000)
        self.p['req']['range_batch']=dict(members={'day1':dict(id=1),'day2':dict(id=2)})
        with self.db:
            self.assertIsNone(budget.bind(self.db,1,self.p,self.x.now))
            self.p['execution_watch']=dict(ref=self.x.ref,session='waiting',turn=1,since=self.x.now)
            self.assertEqual(budget.bind(self.db,1,self.p,self.x.now),self.x.now+5400)
            self.assertEqual(budget.bind(self.db,2,dict(req=dict(self.p['req'],range_batch=None)),self.x.now+3000),self.x.now+5400)

    def test_absence_conflict_remains_protected_even_when_no_stop_was_needed(self):
        self.start()
        self.p['observed_end']=self.x.now-400
        self.p['next_receipt_read']=self.x.now+60
        self.x.answer.update(process_active=True)
        self.x.store(self.p)
        self.x.poll()
        self.x.release.assert_not_called()
        self.assertIsNotNone(self.x.current())

    def test_no_receipt_restatement_or_new_session_after_expiry(self):
        req=dict(self.x.req,task_deadline=self.x.now)
        client=Mock()
        self.assertFalse(agent.request_complete_receipt(client,'rpa_C',req,self.p,1,Mock()))
        agent.remote_poll(req,{},Mock())
        client.tool.assert_not_called()
        self.x.client.tool.assert_not_called()

    def test_original_turn_started_before_restart_audit_never_resets_it(self):
        first=self.start(4900)
        self.x.store(self.p)
        budget.migrate(self.db,self.x.now)
        self.p['audit'].update(session='changed',execution_watch=dict(
            session='changed',ref='check',turn=1,since=self.x.now+10))
        self.p.pop('execution_watch')
        self.x.store(self.p)
        budget.migrate(self.db,self.x.now+20)
        self.assertEqual(self.db.execute('select started,deadline from task_clock').fetchone()[:],(first,first+5400))

    def test_legacy_confirmation_before_new_turn_and_duplicate_gap(self):
        old=self.x.now-7500
        with self.db:
            self.db.execute("delete from dispatch")
            self.db.execute("update gap set state='waiting'")
            self.db.execute("insert into history values ('early',1,'execute',?,?)",
                (json.dumps(dict(source_turn=dict(turns=1,session_id='prior'))),old))
            self.db.execute("""insert into gap(id,ledger,identity,source,tbl,period,payload,observed,due,state)
                select 2,22,identity,source,tbl,period,payload,observed,due,'waiting' from gap where id=1""")
        budget.migrate(self.db,self.x.now)
        self.assertEqual([tuple(r) for r in self.db.execute('select state,started from gap join task_clock on gap_id=id')],
                         [('timed_out',old)]*2)
        self.assertFalse(self.db.execute('select 1 from notification').fetchone())

    def test_expired_repair_with_fresh_session_is_stopped_once(self):
        self.start(5300)
        with self.db:
            budget.bind(self.db,1,self.p,self.x.now)
        req=dict(self.x.req,phase='repair',ref='fix',previous={'source_turn':dict(peer='rpa_C',session_id='new',turns=3)})
        self.p=dict(req=req,guard=True,session='new',request_id='new_rid',receiver='rpa_C',
                    submission_started=True,next_original_poll=self.x.now+1800,remote_deadline=self.x.now+1800)
        with self.db:
            self.db.execute("update dispatch set phase='repair',id='fix'")
        self.x.ref='fix'
        live=dict(session_id='new',turns=4,queued=0,status='running')
        self.x.client.tool.side_effect=lambda name,**kw: dict(result=live,status='completed')
        for seconds in (0,99,100,111,185):
            self.clock.return_value=self.x.now+seconds
            self.run_one()
            stops=[c for c in self.x.client.tool.call_args_list if c.args[0]=='stop_session']
            self.assertEqual(len(stops),int(seconds>=100))
        self.assertEqual(stops[0].kwargs['session_id'],'new')
        self.x.release.assert_not_called()

    def test_conflicting_late_success_cannot_clear_an_active_collector(self):
        self.start()
        self.p.pop('audit')
        result=dict(ref=self.x.ref,status='READY',started=True,terminal=True,round_finished=True,
                    run_id='real',rows_count=5,repair_used=False,evidence={'process_active':True})
        self.x.client.tool.return_value={'result':dict(session_id='original',turns=1,status='idle',queued=0,
                                     last_result=dict(result=json.dumps(result)))}
        self.run_one()
        self.x.release.assert_not_called()
        self.assertIsNotNone(self.x.current())
        self.assertFalse(self.db.execute('select 1 from notification').fetchone())

    def test_unrelated_job_admission_after_timeout(self):
        self.start()
        self.p['observed_end']=self.x.now-400
        self.x.store(self.p)
        self.x.poll()
        self.x.add(2,'rpa_C','pdd_daily.abc','pdd_shop_live_daily_data','店 [shop]')
        self.assertEqual(self.x.c_order()[1]['scope']['ledger_id'],2)

    def test_expired_j_fallback_never_converts_probe_to_launch(self):
        req=dict(self.x.req,source='rpa_J',task_deadline=self.x.now)
        p=dict(j_uu=dict(never_sent=True,fallback=True,since=self.x.now-1000))
        can_write=Mock(return_value=True)
        d.j_uu.poll(req,p,Mock(),Mock(),can_write)
        can_write.assert_not_called()
        self.assertNotIn('committed',p['j_uu'])
