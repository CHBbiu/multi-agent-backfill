"""Private SQLite state and a strict fake relay. No real links or production calls."""
import json
import unittest
from unittest.mock import Mock,patch

import exit_review as review
import unknown_watch


class OriginalExit(unittest.TestCase):
    def setUp(self):
        self.db=unknown_watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.now=1798099200
        self.created=self.now-5900
        self.ref='a'*32
        self.req=dict(ref=self.ref,source='rpa_D',phase='execute',phase_contract=3,
                      scope=dict(table='orders',job_code='orders-daily',ledger_id=51,
                                 account_id=42,business_day='2026-12-24'),previous={})
        self.packet=dict(req=self.req,request_id='old-id',session='old-session',receiver='rpa_D',
                         observed_end=self.now-80,task_expired=True,guard=True,submission_started=True,
                         result=dict(ref=self.ref,status='uncertain'),
                         execution_watch=dict(session='old-session',ref=self.ref,turn=1,since=self.created+40))
        with self.db as db:
            db.execute("""INSERT INTO gap(id,ledger,identity,source,tbl,period,payload,observed,due,state)
                       VALUES(1,51,'scope','rpa_D','orders','2026-12-24','{}',0,0,'uncertain')""")
            db.execute("INSERT INTO dispatch VALUES(?,1,'tracking:'||?,'orders','execute',?,?)",
                       (self.ref,self.ref,json.dumps(self.packet),self.created))
            db.execute("INSERT INTO task_clock VALUES(1,?,?,'running',?)",
                       (self.created+40,self.created+5440,self.now-460))
        self.proof=dict(ref=self.ref,source='rpa_D',session='old-session',checked_at=self.now-85,
                        **dict.fromkeys(review.FLAGS,True))
        self.answer=dict(ref=self.ref,status='uncertain',exit_proof=dict(self.proof,private='not-for-output'))
        self.admission=dict(id='old-id',status='completed',result=dict(session_id='old-session'))
        self.info=dict(session_id='old-session',status='idle',queued=0,turns=1)
        self.final=dict(is_error=False,exit_code=0)
        self.sent=[]
        self.config={'opaque':'original-connection'}
        self.target=self.enterContext(patch.object(review.unknown_agent,'remote_target',return_value=('rpa_D',self.config)))
        self.client=Mock()
        self.client.tool.side_effect=self.relay
        self.link=self.enterContext(patch.object(review.agent_check,'StdioLink',return_value=self.client))

    def relay(self,name,**args):
        self.sent.append(name)
        if name=='request_status':
            self.assertEqual(args,dict(request_id='old-id'))
            return self.admission
        self.assertEqual(name,'read_session')
        self.assertEqual(args,dict(peer='rpa_D',session_id='old-session',limit=1))
        final=dict(result=json.dumps(self.answer),**self.final)
        return dict(status='completed',result=dict(self.info,last_result=final))

    def persist(self):
        with self.db as db:
            db.execute('UPDATE dispatch SET receipt=?',(json.dumps(self.packet),))

    def read(self):
        return review.check(self.db,self.packet,self.now)

    def test_exact_original_read_only_preserves_proof_time_and_reservation(self):
        self.db.execute('PRAGMA query_only=ON')
        proof=self.read()
        self.assertEqual(proof,self.proof)
        import hold_reconcile
        flight=self.db.execute('SELECT * FROM dispatch').fetchone()
        self.assertTrue(hold_reconcile.valid(flight,self.packet,proof,self.now))
        self.link.assert_called_once_with(self.config)
        self.assertEqual(self.sent,['request_status','read_session'])
        self.client.close.assert_called_once()
        self.assertEqual(self.db.execute('SELECT machine FROM dispatch').fetchone()[0],'tracking:'+self.ref)
        self.assertNotIn('exit_proof',self.packet)

    def test_each_positive_fact_is_required_and_original_identity_cannot_drift(self):
        proof=self.answer['exit_proof']
        for key in review.FLAGS:
            for value in (None,False,1,'true'):
                with self.subTest(key=key,value=value),patch.dict(proof,{key:value}):
                    self.assertIsNone(self.read())
        for key,value in (('checked_at',self.created-1),('checked_at',self.now+31),('session','new'),
                          ('ref','other'),('source','rpa_C'),('pending_write',True),('rollback_pending',True),
                          ('request_id','different'),('original_session','old'),('waiting_rollback',True)):
            with self.subTest(key=key),patch.dict(proof,{key:value}):
                self.assertIsNone(self.read())
        for override in (dict(ref='other'),dict(source='rpa_I'),dict(lock_held=True),
                         dict(queue_count=1),dict(pending_export=True),dict(process_running=True)):
            with patch.dict(self.answer,override):
                self.assertIsNone(self.read())

    def test_idle_quota_or_old_event_alone_do_not_prove_exit(self):
        self.info['events']=[dict(role='assistant',text=json.dumps(self.answer))]
        self.answer=dict(ref=self.ref,status='wait',reason='usage limit',quiescent=True)
        self.assertIsNone(self.read())
        self.answer={}
        self.assertIsNone(self.read())

    def test_old_explicit_evidence_must_cover_every_resource_including_rollback(self):
        legacy=dict(ref=self.ref,source_type='rpa_D',session='old-session',scope=self.req['scope'],
                    evidence=['verified local log'],no_pending_export=True,no_download=True,
                    no_rollback=True,checked_at=self.proof['checked_at'],**dict.fromkeys(review.resource_exit.QUIET,True))
        self.answer=dict(ref=self.ref,status='uncertain',resource_exit=legacy)
        self.assertEqual(self.read(),self.proof)
        for key in ('scope','evidence','no_pending_export','no_download','no_rollback','no_deployment'):
            with patch.dict(legacy,{key:None}):
                self.assertIsNone(self.read())

    def test_reused_session_accepts_only_expected_turn_and_no_successor(self):
        self.req['previous']=dict(source_turn=dict(peer='rpa_D',session_id='old-session',turns=3))
        self.packet['execution_watch']['turn']=4
        self.persist()
        self.info['turns']=4
        self.assertEqual(self.read(),self.proof)
        for change in (dict(turns=3),dict(turns=5),dict(status='running'),dict(session_id='another'),
                       dict(queued=1),dict(queued=None),dict(unfinished_commands=1)):
            with patch.dict(self.info,change):
                self.assertIsNone(self.read())
        with patch.dict(self.final,is_error=True):
            self.assertIsNone(self.read())
        with patch.dict(self.admission,id='wrong'):
            self.assertIsNone(self.read())
        with patch.dict(self.admission,result=dict(session_id='wrong')):
            self.assertIsNone(self.read())

    def test_explicit_read_only_continuation_accepts_later_turn(self):
        self.info['turns']=2
        answer=dict(self.answer)
        answer.update(continuation_proof=True,observation_only=True,status='wait',
                      session='old-session',
                      original_ref=self.ref,original_session='old-session',
                      request_id='old-id',source='rpa_D',source_type='rpa_D',
                      scope=self.req['scope'])
        self.answer=answer
        proof=self.read()
        self.assertEqual(proof,self.proof)

    def test_later_turn_without_explicit_continuation_is_rejected(self):
        self.info['turns']=2
        self.assertIsNone(self.read())

    def test_saved_source_turn_can_be_older_than_read_only_continuation(self):
        self.packet['source_turn']=dict(peer='rpa_D',session_id='old-session',turns=3)
        self.info['turns']=4
        answer=dict(self.answer)
        answer.update(continuation_proof=True,observation_only=True,status='wait',
                      session='old-session',original_ref=self.ref,
                      original_session='old-session',request_id='old-id',
                      source='rpa_D',source_type='rpa_D',scope=self.req['scope'])
        self.answer=answer
        self.persist()
        self.assertEqual(self.read(),self.proof)

    def test_change_during_read_and_failed_link_never_grant_clearance(self):
        self.client.tool.side_effect=TimeoutError('offline')
        self.assertIsNone(self.read())
        self.client.close.assert_called_once()
        def stale(name,**args):
            if name=='read_session':
                with self.db as db:
                    db.execute("UPDATE dispatch SET receipt='{}'")
            return self.relay(name,**args)
        self.client.tool.side_effect=stale
        self.assertIsNone(self.read())

    def test_pause_new_receiver_busy_or_unexpired_skip_network(self):
        with self.db as db:
            db.execute("INSERT INTO automatic_source_pause VALUES('rpa_D','pause')")
        self.assertIsNone(self.read())
        with self.db as db:
            db.execute('DELETE FROM automatic_source_pause')
        self.target.return_value=('different-peer',self.config)
        self.assertIsNone(self.read())
        self.target.return_value=('rpa_D',self.config)
        for change in (dict(observed_end=None),dict(request_id=None),dict(process_running=True),
                       dict(audit={'session':'review'}),dict(restatement_turn=2)):
            with patch.dict(self.packet,change):
                self.persist()
                self.assertIsNone(self.read())
        self.persist()
        with self.db as db:
            db.execute('UPDATE task_clock SET deadline=?',(self.now+10,))
        self.assertIsNone(self.read())
        with self.db as db:
            db.execute('UPDATE task_clock SET deadline=?',(self.now-1,))
            db.execute("UPDATE dispatch SET machine='rpa_D'")
        self.assertIsNone(self.read())
        self.link.assert_not_called()
