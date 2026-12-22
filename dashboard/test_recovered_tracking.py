"""Local recovery fixtures only. No polling, notifications, or real holds."""
import json
from contextlib import nullcontext
from datetime import datetime
from unittest import TestCase
from unittest.mock import patch

import recovered_tracking as rt
import unknown_dispatch as d
import unknown_watch


class RecoveredTracking(TestCase):
    def setUp(self):
        self.db=unknown_watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.now=1800000000
        self.enterContext(patch.object(rt.time,'time',return_value=self.now))
        self.enterContext(patch.object(d,'queue_admission',return_value=nullcontext()))
        self.enterContext(patch.object(rt.storage,'transaction',return_value=nullcontext()))
        self.release=self.enterContext(patch.object(d,'release'))
        self.rows=[]
        self.ref='old'
        when=datetime.fromtimestamp(self.now-100,d.BEIJING).replace(tzinfo=None)
        with self.db:
            for i,table in enumerate(rt.ROUTES['rpa_I']['qianniu-expense-daily-summary'],1):
                row=dict(id=i,source_type='rpa_I',job_code='qianniu-expense-daily-summary',
                         table_name=table,account_id=-400281208800128009,account_name='Store',
                         period='2026-12-17',period_type='day',state='UNKNOWN',reason='failed',
                         reported_at=when,rows_count=0)
                unknown_watch.observe(self.db,row,self.now-900,indexed_since='2026-01-01')
                row.update(state='EMPTY',reason='platform_no_data')
                self.rows.append(row)
            self.db.execute("UPDATE gap SET state='closed'")
            self.db.execute("UPDATE gap SET state='recovered',attempts=1 WHERE ledger=1")
            self.db.execute("INSERT INTO timeout_queue VALUES (1,1,2,3,4,'manual','detail','old-review',1,NULL,5)")
        self.scope=dict(ledger_id=1,table=self.rows[0]['table_name'],job_code=row['job_code'],
                        account_id=row['account_id'],account_name='Store',business_day=row['period'])
        self.req=dict(ref=self.ref,phase='execute',source='rpa_I',period_type='day',phase_contract=3,
                      task_deadline=self.now-150,scope=self.scope)
        self.result=dict(self.scope,ref=self.ref,status='uncertain',started=True,run_id='interrupted',
                         process_running=False,lock_released=True)
        self.packet=dict(req=self.req,result=self.result,guard=True,audit_needed=True,observed_end=self.now-300,
                         receiver='rpa-I-project',session='old-session',request_id='old-req',
                         execution_watch=dict(session='old-session',ref=self.ref,turn=1))
        self.job=dict(self.rows[0],id=self.ref,state='AUTO_HELD',active=1,native_spec='{"period_type":"day"}')
        self.session=dict(session_id='old-session',receiver='rpa-I-project',request_id='old-req',
                          review_session='check-session',status='idle',queued=0,turns=1,checked=self.now)
        self.proof=dict(self.scope,ref=self.ref,run_id='interrupted',recovery_run_id='another',
                        availability='EMPTY',evidence='source audit',**dict.fromkeys(rt.QUIET,True))
        self.proof['account_id']=str(self.scope['account_id'])
        self.other=None
        self.enterContext(patch.object(d,'one',side_effect=lambda _,sql,args:
                                       self.other if 'id!=' in sql else self.job))
        self.enterContext(patch.object(d,'query',return_value=self.rows))
        self.store()

    def store(self):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO dispatch VALUES('old',1,'tracking:old',?,'execute',?,1)",
                            (self.scope['table'],json.dumps(self.packet)))
        self.flight=self.db.execute('SELECT * FROM dispatch').fetchone()

    def run_check(self):
        return rt.settle(self.db,None,self.flight,self.proof,self.session,d)

    def test_live_tracking_release_keeps_read_only_verification(self):
        with self.db:
            self.db.execute("UPDATE timeout_queue SET status='tracking',until_at=?",(self.now+3600,))
        self.assertTrue(self.run_check())
        self.assertFalse(self.run_check())
        status=self.db.execute('SELECT status,original FROM timeout_queue').fetchone()
        self.assertEqual(tuple(status),('verify','old'))
        rows=d.timeout_queue.candidates(self.db,'rpa_I',self.now)
        self.assertEqual([r['id'] for r in rows],[1])
        review=d.timeout_queue.packet(rows,self.db,self.now)['req']['timeout_check']
        self.assertTrue(review['verify_only'])
        self.assertEqual(review['original_ref'],'old')
        self.assertEqual(tuple(self.db.execute("SELECT state,attempts FROM gap WHERE id=1").fetchone()),('recovered',1))
        self.assertIsNone(self.db.execute("SELECT 1 FROM notification").fetchone())
        self.assertIsNone(self.db.execute("SELECT 1 FROM receipt_event").fetchone())

    def test_retire_hold_only_and_preserve_original(self):
        self.assertTrue(self.run_check())
        self.assertFalse(self.run_check())
        self.release.assert_called_once_with(None,self.ref,'AUTO_EXPIRED',rt.REASON)
        self.assertIsNone(self.db.execute("SELECT 1 FROM dispatch").fetchone())
        record=json.loads(self.db.execute("SELECT record FROM expired_receipt_archive").fetchone()[0])
        self.assertEqual(json.loads(record['flight']['receipt'])['result'],self.result)
        self.assertEqual(len(record['recovered']),4)
        self.assertEqual(tuple(self.db.execute("SELECT state,attempts FROM gap WHERE id=1").fetchone()),('recovered',1))
        self.assertEqual(tuple(self.db.execute("SELECT status,original FROM timeout_queue").fetchone()),('resolved','old'))
        self.assertIsNone(self.db.execute("SELECT 1 FROM notification").fetchone())

    def test_wrong_ref_weak_or_contradictory_evidence_cannot_release(self):
        for target,changes in (
            (self.session,dict(queued=1,status='running',turns=2,session_id='wrong',request_id='wrong',
                               receiver='other',checked=self.now-301,review_session='old-session')),
            (self.proof,dict(ref='other',run_id='other',recovery_run_id='interrupted',ledger_id=2,
                             account_id=-400281208800128000,job_code='other',business_day='other',
                             availability='READY',pending_write=True,evidence={'delayed_retry':True},
                             **dict.fromkeys(rt.QUIET,False))),
            (self.job,dict(state='RUNNING',active=None,worker_id='w',started_at='now',table_name='other',
                           native_spec='{"period_type":"day","rolling_start":"bad"}')),
            (self.result,dict(process_running=True,lock_released=False,terminal=True,change_id='change')),
            (self.rows[-1],dict(state='UNKNOWN',rows_count=1,account_name='other',reported_at=None)),
            (self.req,dict(range_batch={'members':{}},paired_batch={'members':{}},phase='repair',pilot=True))):
            for key,value in changes.items():
                with self.subTest(key=key), patch.dict(target,{key:value}):
                    self.store()
                    self.assertFalse(self.run_check())
        self.release.assert_not_called()

    def test_only_complete_current_and_superseded_hold(self):
        missing=self.rows.pop()
        self.assertFalse(self.run_check())
        self.rows.append(missing)
        with self.db:
            self.db.execute("UPDATE gap SET state='waiting' WHERE ledger=2")
        self.assertFalse(self.run_check())
        with self.db:
            self.db.execute("UPDATE gap SET state='recovered' WHERE ledger=2")
            self.db.execute("UPDATE dispatch SET receipt='{}'")
        self.assertFalse(self.run_check())
        self.release.assert_not_called()

    def test_resume_after_remote_commit_only_for_exact_reason(self):
        self.job.update(state='AUTO_EXPIRED',active=None,message='not this hold')
        self.assertFalse(self.run_check())
        self.job.update(message=rt.REASON)
        self.assertTrue(self.run_check())
        self.release.assert_not_called()

    def test_delayed_dispatch_or_pending_confirmation_cannot_release(self):
        self.other={'id':'other'}
        self.assertFalse(self.run_check())
        self.other=None
        with self.db:
            self.db.execute("""INSERT INTO timeout_probe VALUES('rpa_I','ref','{"ids":[2]}',1)""")
        self.assertFalse(self.run_check())
        with self.db:
            self.db.execute("DELETE FROM timeout_probe")
            self.db.execute("UPDATE timeout_queue SET status='checking'")
        self.assertFalse(self.run_check())
        self.release.assert_not_called()

    def test_readonly_audit_requires_ended_reviewer_and_never_overrides_terminal(self):
        self.packet['audit']=dict(ref='check',request_id='check-req',session='check-session',
                                  read_finished=True,observed_end=self.now)
        self.store()
        flight=dict(self.flight,_snapshot=self.flight['receipt'])
        answer=dict(ref='check',original_ref=self.ref,status='uncertain',reservation_recovery=self.proof)
        for change in (dict(ref='other'),dict(original_ref='other'),dict(status='completed'),dict(pending_job=True)):
            self.assertFalse(rt.from_audit(self.db,None,flight,self.packet,answer|change,d))
        self.assertTrue(rt.from_audit(self.db,None,flight,self.packet,answer,d))
        self.release.assert_called_once()

    def test_verified_exit_only_allows_separate_resources_without_releasing(self):
        audit=dict(ref='check',request_id='check-req',session='check-session',read_finished=True,observed_end=self.now)
        self.packet.update(audit=audit,task_expired=self.now-100)
        self.store()
        flight=dict(self.flight,_snapshot=self.flight['receipt'])
        proof=self.proof|dict(recovered=False,availability='UNKNOWN')
        proof.pop('recovery_run_id')
        answer=dict(ref='check',original_ref=self.ref,status='uncertain',reservation_recovery=proof)
        self.assertFalse(rt.from_audit(self.db,None,flight,self.packet,answer,d))
        self.assertIn('resource_exit',audit)
        self.packet['last_i_audit']=self.packet.pop('audit')
        self.store()
        peer=dict(self.flight,source='rpa_I',tbl=self.scope['table'])
        new=dict(self.req,ref='new',scope=dict(self.scope,ledger_id=8,account_id=23,account_name='other',
                 job_code='kuaishou-after-sale',table='kuaishou_after_sale_rpa_detail'))
        def permitted(request=new):
            return rt.tracking_scope.guards([(peer,self.packet)],request) is not None
        self.assertTrue(permitted())
        self.assertFalse(permitted(self.req))
        self.assertFalse(permitted(dict(new,phase='repair')))
        for change in (dict(account_id=self.scope['account_id']),dict(account_name=self.scope['account_name']),
                       dict(table=self.scope['table']),dict(job_code='unverified'),
                       dict(job_code='tmall-sold-order',table='tmall_sold_order_daily')):
            self.assertFalse(permitted(dict(new,scope=new['scope']|change)))
        for field in rt.QUIET:
            if field!='recovered':
                with patch.dict(proof,{field:False}):
                    self.assertFalse(permitted())
        with patch.dict(self.packet,{'audit':{'session':'another'}}):
            self.assertFalse(permitted())
        with patch.dict(self.result,{'queued':True}):
            self.assertFalse(permitted())
        self.release.assert_not_called()

    def test_dispatcher_receives_late_review_without_new_submission(self):
        self.req.update(i_owner={'ordinary':2,'repairs':2},previous={},automatic_report_day='2026-12-20')
        self.packet['execution_watch'].update(since=self.now-5600)
        self.packet.update(task_expired=self.now-100,audit=dict(ref='check',request_id='check-req',
            session='check-session',receiver='rpa-I-project',deadline=self.now-3))
        self.store()
        def poll(req,audit,save,deadline):
            self.assertEqual((req['phase'],audit['session']),('audit','check-session'))
            audit.update(observed_end=self.now,read_finished=True)
            return dict(ref='check',original_ref=self.ref,status='uncertain',reservation_recovery=self.proof)
        with (patch.object(d,'poll_remote_until',side_effect=poll) as remote,
              patch.object(d.uu_fallback,'latest',return_value={})):
            d.run_flight(self.db,None,self.flight,automatic=True)
        remote.assert_called_once()
        self.release.assert_called_once_with(None,self.ref,'AUTO_EXPIRED',rt.REASON)
        self.assertIsNone(self.db.execute("SELECT * FROM dispatch").fetchone())
