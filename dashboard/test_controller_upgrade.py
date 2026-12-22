"""In-memory behavioral checks. No remote connections or notices."""
import json
import unittest
from unittest.mock import patch
import test_range_batch
import unknown_dispatch as d
import unknown_agent
from h_dispatch_slots import D_VN_SHOPEE


class SalesRange(unittest.TestCase):
    setUp = test_range_batch.DailyRanges.setUp
    seed = test_range_batch.DailyRanges.seed
    dispatch = test_range_batch.DailyRanges.dispatch
    finish = test_range_batch.DailyRanges.finish
    reply = test_range_batch.DailyRanges.reply

    def sales(self,n):
        self.seed(n,'rpa_D','voyage:shopee_vn_sales_orders','shopee_vn_sales_order_record',
                  account_id=D_VN_SHOPEE[0], account_name=D_VN_SHOPEE[1])

    def test_sales_one_request_and_verified_split(self):
        self.sales(30)
        req, = self.dispatch()
        self.assertEqual(len(req['range_batch']['members']),30)
        self.assertIn('range_unsupported',unknown_agent.remote_instruction(req))
        self.finish(req,status='wait',reason_code='range_unsupported',started=False,
                    confirmed_not_started=True,production_unchanged=True,max_days=1,reason='daily only')
        next_req, = self.dispatch()
        self.assertNotIn('range_batch',next_req)
        self.assertEqual(self.db.execute('select sum(attempts) from gap').fetchone()[0],0)

    def test_no_bridge_over_cooling_day(self):
        self.sales(4)
        with self.db:
            self.db.execute('update gap set due=? where ledger=3',(self.now+500,))
        req, = self.dispatch()
        self.assertEqual(len(req['range_batch']['members']),2)


class Recovery(unittest.TestCase):
    def test_existing_audit_read_soon_never_new_request(self):
        for source,receiver in [('rpa_I','rpa-I-project'),('rpa_H','rpa_H_DSH'),('rpa_K','rpa_K')]:
            req=dict(source=source,phase='execute',i_owner={'ordinary':2} if source=='rpa_I' else None,
                     h_owner={'ordinary':2} if source!='rpa_I' else None)
            audit=dict(receiver=receiver,session='s',request_id='id',last_poll_at=100,poll_state='awaiting_evidence')
            self.assertEqual(d.audit_due_at(req,dict(audit=audit,next_audit=1900),120),160)
            self.assertEqual(d.audit_due_at(req,dict(audit=dict(audit,session=None),next_audit=1900),120),1900)

    def test_lost_repair_recheck_original_session_only(self):
        req=dict(source='rpa_G',phase='repair',ref='orig',i_owner={'repairs':2})
        packet=dict(session='original',receiver='rpa_G',request_id='id',audit_needed=True,
                    result=dict(status='uncertain',reason='来源会话未返回有效终态'))
        with patch.object(d,'remote_poll',return_value=None) as read:
            for i in range(2):
                self.assertFalse(d.recover_original_receipt(req,packet,lambda p:None))
            read.assert_called_once()
            self.assertEqual(read.call_args.args[1]['session'],'original')
            self.assertTrue(packet['audit_needed'])


class IsolatedChecks(unittest.TestCase):
    def test_slow_source_does_not_block_other_source_or_duplicate(self):
        from threading import Event
        from dispatch_runtime import IndependentChecks
        started,release,other=Event(),Event(),Event()
        def slow():
            started.set()
            release.wait(3)
        with IndependentChecks() as checks:
            try:
                self.assertTrue(checks.submit('rpa_D',slow))
                self.assertTrue(started.wait(1))
                self.assertFalse(checks.submit('rpa_D',slow))
                self.assertTrue(checks.submit('rpa_K',other.set))
                self.assertTrue(other.wait(1))
            finally:
                release.set()


    def test_file_workers_reopen_live_rows_and_keep_original_slots(self):
        from contextlib import closing
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from threading import Event
        from unittest.mock import Mock
        from dispatch_runtime import IndependentChecks,schedule_sources
        slow,other,release=Event(),Event(),Event()
        calls=[]
        def flight(db,conn,row,**kwargs):
            calls.append(row['id'])
            if row['machine']=='rpa_D':
                slow.set()
                release.wait(5)
            elif row['machine']=='rpa_K':
                other.set()
        with TemporaryDirectory() as folder, patch.object(d,'RUNTIME',Path(folder)), \
                patch.object(d,'connect',side_effect=lambda *args:Mock()), patch.object(d,'run_flight',flight):
            with closing(d.sqlite3.connect(Path(folder)/'state.sqlite3')) as db:
                with db:
                    db.execute("create table dispatch(id text, machine text, created real)")
                    db.executemany("insert into dispatch values(?,?,?)",[('1','rpa_D',1),('2','rpa_D#2',2),('3','rpa_K',3)])
            active=[dict(id=i,machine=m) for i,m in [('1','rpa_D'),('2','rpa_D#2'),('4','rpa_D#3')]]
            with IndependentChecks() as workers:
                try:
                    schedule_sources(workers,active,d.check_source,False)
                    self.assertTrue(slow.wait(2))
                    schedule_sources(workers,active+[dict(id='3',machine='rpa_K')],d.check_source,False)
                    self.assertTrue(other.wait(2))
                    self.assertEqual(calls,['1','3'])
                finally:
                    release.set()
            self.assertEqual(calls,['1','3','2'])


class SlotPolls(unittest.TestCase):
    def test_slow_accepted_slot_does_not_block_peer_or_duplicate_a_handoff(self):
        from threading import Event
        from dispatch_runtime import IndependentChecks,schedule_sources
        for source in ('rpa_C','rpa_D'):
            slow,other,release=Event(),Event(),Event()
            calls=[]
            def run(ids,finance):
                calls.extend(ids)
                if 'old' in ids:
                    slow.set()
                    release.wait(5)
                if 'next' in ids:
                    other.set()
            accepted=json.dumps(dict(guard=True,session='s',request_id='r',submission_started=True))
            a=dict(machine=source,id='old',receipt='{}',phase='execute')
            b=dict(machine=source+'#2',id='next',receipt=accepted,phase='execute')
            with IndependentChecks() as workers:
                try:
                    schedule_sources(workers,[a],run,True)
                    self.assertTrue(slow.wait(1))
                    a['receipt']=accepted
                    schedule_sources(workers,[a,b],run,True)
                    self.assertTrue(other.wait(1))
                    self.assertEqual(calls,['old','next'])
                finally:
                    release.set()


class Reconnect(unittest.TestCase):
    def test_g_original_wait_requires_scope_and_no_writes(self):
        scope=dict(ledger_id=46,job_code='cash',account_id=12,business_day='2026-12-15')
        req=dict(source='rpa_G',phase='repair',i_owner={'repairs':1},ref='ref',scope=scope)
        packet=dict(session='s',request_id='id',receiver='rpa_G',
                    execution_watch=dict(session='s',turn=4,ref='ref'))
        state=dict(backfill_process_started=False,writes_performed=False,deployment_performed=False,
                   attempts_consumed_this_turn=0)
        result=dict(**scope,source_type='rpa_G',ref='ref',status='wait',reason_code='lock_busy',
                    started=False,repair_used=False,observation_only=True,production_unchanged=True,
                    round_finished=False,execution_state=state,evidence={'lock_busy':True})
        info=dict(session_id='s',turns=4,status='idle',queued=0,
                  last_result=dict(is_error=True,exit_code=0,result='Reconnecting...'))
        def recover(**overrides):
            info['events']=[dict(role='assistant',text=json.dumps(dict(result,**overrides)))]
            return unknown_agent.g_repair_wait(req,packet,info)
        self.assertEqual(recover(),result)
        for change in [dict(run_id='j'),dict(account_id=13),dict(ref='other'),dict(started=True),
                       dict(execution_state=dict(state,writes_performed=True)),dict(deployment_pending=True)]:
            self.assertIsNone(recover(**change))
        info['turns']=5
        self.assertIsNone(recover())

class DesktopReservation(unittest.TestCase):
    setUp=test_range_batch.DailyRanges.setUp
    seed=test_range_batch.DailyRanges.seed
    dispatch=test_range_batch.DailyRanges.dispatch

    def test_recent_verified_busy_only_delays_shared_desktop(self):
        from datetime import datetime, timezone
        self.seed(1,'rpa_D','voyage:shopee_vn_sales_orders','shopee_vn_sales_order_record',
                  account_id=D_VN_SHOPEE[0],account_name=D_VN_SHOPEE[1])
        self.seed(1,'rpa_D','voyage:tiktok_vn_live_video_detail','ttvn_wis_tiktok_ads_live_room_creative_record',offset=1)
        self.seed(1,'rpa_K',offset=2)
        proof=dict(d_collection='ads_desktop',result=dict(status='wait',started=False,
                   reason_code='desktop_lock_busy',until=datetime.fromtimestamp(self.now+200,timezone.utc).isoformat()))
        with self.db:
            self.db.execute("update gap set due=? where ledger=2",(self.now+300,))
            self.db.execute("insert into history select 'x',id,'execute',?,? from gap where ledger=2",
                            (json.dumps(proof),self.now-4))
        self.assertEqual([r['source'] for r in self.dispatch()],['rpa_K'])
        self.now+=210
        self.assertIn('rpa_D',[r['source'] for r in self.dispatch()])


class SharedRepair(unittest.TestCase):
    def test_other_shop_same_loader_waits_without_charging_budget(self):
        import test_i_owner
        c=test_i_owner.IOwner()
        c.setUp()
        self.addCleanup(c.doCleanups)
        first=c.gap()
        other=dict(c.row,id=53,account_id=13,account_name='Shop B')
        c.observe(other)
        proof=dict(file='D:/project/scripts/load.py',limitation='必须先删除后重插',test='only read production SQL')
        conflict=dict(started=False,production_unchanged=True,status='blocked',reason_code='write_mode_conflict',
                      needs_repair=True,defect_evidence=proof)
        with c.db:
            c.db.execute("INSERT INTO history SELECT 'a',id,'execute',?,? FROM gap WHERE ledger=52",
                         (json.dumps(dict(i_owner=True,confirmed_defect=True,result=conflict)),c.now-600))
            c.db.execute("INSERT INTO history SELECT 'b',id,'repair',?,? FROM gap WHERE ledger=53",
                         (json.dumps(dict(i_owner=True,confirmed_defect=True,result=dict(conflict,
                            reason_code='repair_whitelist_blocked'))),c.now-45))
            c.db.execute("UPDATE gap SET due=? WHERE ledger=53",(c.now+2000,))
        self.assertIsNone(c.next_order())
        self.assertEqual(c.gap()['attempts'],0)
        self.assertGreater(c.gap()['due'],c.now)
        self.assertLessEqual(c.gap()['due'],c.now+1800)
        c.clock.return_value=c.now+1801
        self.assertEqual(c.next_order()['phase'],'repair')

