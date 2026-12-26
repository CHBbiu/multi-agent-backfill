"""Private queue, cache, receipts and review. No real lookup or notification."""
import collections
from datetime import datetime, timezone
from contextlib import closing
import os
import json
import threading
import http.client
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import repair_hub as hub
import repair_dispatch
import repair_memory as rm
import repair_node as node
import repair_review as review

real_call=node.call

class ExecutionMemory(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base=Path(tmp.name)
        for obj,key,val in [(node,'HOME',self.base/'node'),(rm,'HOME',self.base/'events'),
                            (rm,'STATE',self.base/'state.sqlite3')]:
            self.enterContext(patch.object(obj,key,val))
        self.cfg=dict(source='rpa_H',host=os.environ.get('COMPUTERNAME'))
        self.args=SimpleNamespace(ref='manual-rpa_H-unique',table='pdd_sample',action='lookup',
                                  reason='实际登录店铺与名单不符',exclude=[],offline=False)
        self.case=review.make_case(dict(source='rpa_G',table='pdd_sample',status='success',ref='original',
            cause='核对店铺别名',steps=['核对稳定标识'],reason='task_failed:dead:retryable:'+self.args.reason,
            verification='已核对',applicability='同一店铺',time=time.time()))
        self.case.update(published=True)
        self.cid=self.case['case_id']
        data=dict(version=1,cases=[self.case],lessons=[])
        data.update(digest=rm.digest(data))
        self.data=data
        self.enterContext(patch.object(hub,'snapshot',return_value=data))
        self.enterContext(patch.object(node,'call',side_effect=self.call))

    def call(self,cfg,packet=None):
        return hub.ingest(cfg['source'],packet) if packet else dict(self.data,source=cfg['source'])

    def test_prefix_and_exclude_persist(self):
        result=node.run(self.args,self.cfg)
        self.assertEqual(result['cases'][0]['source'],'rpa_G')
        self.assertEqual(result['cases'][0]['level'],'同表同异常')
        self.assertTrue(result['reported'])
        self.args.exclude=[self.cid]
        self.assertEqual(node.run(self.args,self.cfg)['cases'],[])
        self.args.exclude=[]
        self.assertEqual(node.run(self.args,self.cfg)['cases'],[])
        self.assertEqual(len(review.event_log()),1)
        self.assertEqual(rm.read_event('lookup',self.args.ref)['cases'],[dict(case_id=self.cid)])
        self.args.table='pdd_other'
        with self.assertRaises(ValueError):node.run(self.args,self.cfg)

    def test_cache_and_replay(self):
        node.sync(self.cfg)
        self.args.offline=True
        result=node.run(self.args,self.cfg)
        self.assertFalse(result['reported'])
        self.assertEqual(result['mode'],'cache')
        self.assertFalse(review.event_log())
        node.flush(self.cfg)
        node.flush(self.cfg)
        self.assertEqual(len(review.event_log()),1)
        self.assertFalse(list((node.HOME/'outbox').glob('*')))
        for diff in (dict(at=time.time()-node.MAX_AGE-1),dict(source='api'),dict(cases=[])):
            cache=node.read(node.HOME/'cache.json')
            with self.assertRaises(ValueError):node.checked(dict(cache,**diff),self.cfg)

    def test_deadline_disallows_lookup_and_preserves_feedback(self):
        node.sync(self.cfg)
        stamp=lambda delta:datetime.fromtimestamp(time.time()+delta,timezone.utc).isoformat()
        with patch.object(node,'call',side_effect=AssertionError('do not connect')) as online:
            for end in (stamp(-2),'bad','2027-01-01T00:00:00'):
                with patch.dict(os.environ,BACKFILL_NOT_AFTER=end):
                    self.assertEqual(node.run(self.args,self.cfg)['mode'],'expired')
            self.assertFalse(list((node.HOME/'outbox').glob('*')))
            with patch.dict(os.environ,BACKFILL_NOT_AFTER=stamp(3)):
                result=node.run(self.args,self.cfg)
                self.assertEqual(result['mode'],'cache')
                self.assertFalse(result['reported'])
                self.assertEqual(len(list((node.HOME/'outbox').glob('*'))),1)
            online.assert_not_called()
        node.flush(self.cfg)
        self.assertEqual(len(review.event_log()),1)
        with patch.dict(os.environ,BACKFILL_NOT_AFTER=stamp(50)):
            self.assertTrue(node.run(self.args,self.cfg)['reported'])
        self.assertEqual(len(review.event_log()),1)

    def test_scope(self):
        ref='a'*32
        with closing(sqlite3.connect(rm.STATE)) as db, db:
            db.executescript("""CREATE TABLE dispatch(id TEXT PRIMARY KEY,gap_id INTEGER,phase TEXT);
                CREATE TABLE history(id TEXT PRIMARY KEY,gap_id INTEGER,phase TEXT,evidence TEXT);
                CREATE TABLE gap(id INTEGER PRIMARY KEY,source TEXT,tbl TEXT);
                INSERT INTO gap VALUES(1,'rpa_H','pdd_sample');""")
            db.execute("INSERT INTO dispatch VALUES(?,1,'repair')",(ref,))
            db.execute("INSERT INTO dispatch VALUES(?,1,'execute')",('b'*32,))
        self.assertEqual(hub.scope('rpa_H',ref,'pdd_sample'),'auto')
        for src,r,t in [('rpa_H',ref,'wrong'),('rpa_G',ref,'pdd_sample'),
                        ('rpa_H','b'*32,'pdd_sample'),('rpa_G',self.args.ref,'pdd_sample')]:
            with self.assertRaises(ValueError):hub.scope(src,r,t)
        self.args.ref=ref
        self.assertTrue(node.run(self.args,self.cfg)['reported'])
        with self.assertRaises(ValueError):
            hub.ingest('rpa_H',dict(kind='result',ref=ref,table='pdd_sample',result={}))

    def test_manual_final_idempotent(self):
        node.run(self.args,self.cfg)
        file=self.base/'result.json'
        node.write(file,dict(ref=self.args.ref,table=self.args.table,status='completed',
            terminal=True,round_finished=True,availability='READY',memory_final_state='closed',code_changes=1,
            solution=dict(cause='别名变化',steps=['验证稳定标识'],verification='已核验',applicability='同一店铺',
                adopted_case_ids=[self.cid],case_feedback={self.cid:'success'})))
        for _ in range(2):self.assertTrue(node.run(SimpleNamespace(action='result',file=file),self.cfg)['sent'])
        events=review.event_log()
        self.assertEqual(len(events),2)
        review.evaluate([self.case],events,collections.defaultdict(collections.Counter))
        self.assertEqual((self.case['adopted'],self.case['success'],self.case['cross']),(1,1,1))
        self.assertNotIn('lesson',self.case)

    def test_http_auto_offline_recovery_to_verified_outcome(self):
        # Real HTTP, temporary service and SQLite only. Never use the live event port.
        ref='f'*32
        with closing(sqlite3.connect(rm.STATE)) as db, db:
            db.executescript("""CREATE TABLE dispatch(id TEXT PRIMARY KEY,gap_id INTEGER,phase TEXT);
                CREATE TABLE history(id TEXT PRIMARY KEY,gap_id INTEGER,phase TEXT,evidence TEXT);
                CREATE TABLE gap(id INTEGER PRIMARY KEY,source TEXT,tbl TEXT,state TEXT,ledger INTEGER);
                INSERT INTO gap VALUES(1,'api','pdd_sample','closed',10);""")
            db.execute("INSERT INTO dispatch VALUES(?,1,'repair')",(ref,))
        cfg=dict(self.cfg,source='api')
        self.args.ref=ref
        conn=http.client.HTTPConnection
        with hub.Server(('127.0.0.1',0),hub.Handler) as server:
            def channel(host,port,timeout):
                self.assertEqual((host,port),('127.0.0.1',18945))
                return conn(host,server.server_port,timeout=timeout)
            thread=threading.Thread(target=server.serve_forever,daemon=True)
            thread.start()
            try:
                with patch.object(node,'call',real_call),patch.object(http.client,'HTTPConnection',channel):
                    self.assertEqual(node.sync(cfg)[1],'online')
                    self.args.offline=True
                    self.assertFalse(node.run(self.args,cfg)['reported'])
                    res=dict(status='completed',terminal=True,round_finished=True,availability='READY',
                             code_changes=1,solution=dict(adopted_case_ids=[self.cid],
                             verification='核对正确',case_feedback={self.cid:'success'}))
                    with closing(sqlite3.connect(rm.STATE)) as db,db:
                        db.execute("DELETE FROM dispatch WHERE id=?",(ref,))
                        db.execute("INSERT INTO history VALUES(?,1,'repair',?)",(ref,json.dumps(dict(result=res))))
                        repair_dispatch.flush(db)
                    self.assertIsNone(rm.read_event('outcome',ref))
                    node.flush(cfg)
                    outcome=rm.read_event('outcome',ref)
                    self.assertEqual(outcome['status'],'success')
                    self.assertEqual(outcome['case_feedback'],{self.cid:'success'})
            finally:
                server.shutdown()
                thread.join()

    def test_only_confirmed_defect_retires_recommendation(self):
        node.run(self.args,self.cfg)
        for rating in ('unknown','external','partial','mismatch','invalid',None):
            c=self.case.copy()
            events=review.event_log()
            events['outcome',self.args.ref]=(time.time(),dict(status='success',verification='已核验',
                adopted_case_ids=[self.cid],case_feedback={self.cid:rating},lesson='核对稳定标识' if rating=='invalid' else ''))
            review.evaluate([c],events,collections.defaultdict(collections.Counter))
            self.assertEqual(c['success'],0)
            self.assertEqual(c['status']=='待优化',rating=='invalid')
            self.assertEqual(len(review.lessons(events)),int(rating=='invalid'))

    def test_selftest_no_events(self):
        for offline in (False,True):
            r=node.run(SimpleNamespace(action='selftest',offline=offline),self.cfg)
            self.assertEqual(r['from_node'],'rpa_G')
        self.assertFalse(review.event_log())

    def receipt_db(self):
        self.args.ref='a'*32
        db=sqlite3.connect(rm.STATE)
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE dispatch(id TEXT PRIMARY KEY,gap_id INTEGER,phase TEXT);
            CREATE TABLE history(id TEXT PRIMARY KEY,gap_id INTEGER,phase TEXT,evidence TEXT);
            CREATE TABLE expired_receipt_archive(ref TEXT PRIMARY KEY,gap_id INTEGER,record TEXT);
            CREATE TABLE gap(id INTEGER PRIMARY KEY,source TEXT,tbl TEXT,state TEXT,ledger INTEGER);
            INSERT INTO gap VALUES(1,'rpa_H','pdd_sample','closed',10);
            INSERT INTO gap VALUES(2,'rpa_H','pdd_pair','closed',11);
            """)
        return db

    def receipt(self,**changes):
        result=dict(ref=self.args.ref,status='completed',terminal=True,round_finished=True,
                    repair_used=True,code_changes=1,run_id='run',availability='READY',
                    solution=dict(adopted_case_ids=[self.cid],verification='完整回读',
                                  case_feedback={self.cid:'success'}))
        result.update(changes)
        return result

    def test_event_db_failure_does_not_lose_history_or_advance_cursor(self):
        db=self.receipt_db()
        ref=self.args.ref
        with db:
            db.execute("INSERT INTO history VALUES(?,1,'repair',?)",
                       (ref,json.dumps(dict(memory_ref=ref,result=self.receipt()))))
        with patch.object(rm,'events',side_effect=sqlite3.OperationalError('locked')), \
             self.assertLogs('repair_dispatch',level='ERROR'):
            repair_dispatch.flush(db)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM history').fetchone()[0],1)
        rm.store('lookup',ref,dict(source='rpa_H',table=self.args.table,executor=True,cases=[dict(case_id=self.cid)]))
        db.execute('PRAGMA query_only=ON')
        with patch.object(rm,'record_outcome',side_effect=sqlite3.OperationalError('busy')), \
             self.assertLogs('repair_dispatch',level='ERROR'):
            repair_dispatch.flush(db)
        self.assertIsNone(rm.read_event('outcome',ref))
        repair_dispatch.flush(db)
        before=review.event_log()
        self.assertEqual(before['outcome',ref][1]['status'],'success')
        repair_dispatch.flush(db)
        self.assertEqual(before,review.event_log())
        rows=review.reconcile([dict(ref=ref,status='success',source='rpa_H',table=self.args.table,
                                    adopted_case_ids=[])],before)
        self.assertEqual(rows[0]['adopted_case_ids'],[self.cid])

    def test_archive_scope_is_not_a_success_and_late_audit_is_bound(self):
        db=self.receipt_db()
        ref=self.args.ref
        request=dict(ref=ref,source='rpa_H',phase='repair',scope=dict(table=self.args.table))
        flight=dict(id=ref,gap_id=1,phase='repair',receipt=json.dumps(dict(req=request)))
        with db:
            db.execute("INSERT INTO expired_receipt_archive VALUES(?,1,?)",
                       (ref,json.dumps(dict(flight=flight))))
        for src,t in [('rpa_D',self.args.table),('rpa_H','wrong')]:
            with self.assertRaises(ValueError):hub.scope(src,ref,t)
        self.assertEqual(hub.scope('rpa_H',ref,self.args.table),'auto')
        repair_dispatch.flush(db)
        self.assertIsNone(rm.read_event('outcome',ref))
        with db:
            info=dict(result=self.receipt(ref='late',original_ref=ref))
            repair_dispatch.remember_lookup(dict(phase='delivery_audit',delivery=dict(ref=ref)),info)
            db.execute("INSERT INTO history VALUES('late',1,'delivery_audit',?)",(json.dumps(info),))
        repair_dispatch.flush(db)
        self.assertIsNone(rm.read_event('outcome',ref))
        for _ in range(2):
            self.assertTrue(node.run(self.args,self.cfg)['reported'])
        self.assertEqual(rm.read_event('outcome',ref)['status'],'success')
        self.assertEqual(len(review.event_log()),2)

    def test_partial_scheduled_recovery_and_rollback_cannot_claim_success(self):
        db=self.receipt_db()
        for index,delta in enumerate((dict(rolled_back=True),dict(status='failed'),
                dict(availability='UNKNOWN'),dict(observed_scheduled_run='separate'),
                dict(round_finished=False),dict(run_id='another'),dict())):
            ref=self.args.ref=format(index,'032x')
            with db:
                req=dict(phase='repair',ref=ref,shared_solution_lookup='executor',
                         paired_batch=dict(members={'t':dict(id=1),'s':dict(id=2)}))
                for gid,update in ((1,{}),(2,delta)):
                    info=dict(result=self.receipt(**update))
                    repair_dispatch.remember_lookup(req,info)
                    db.execute("INSERT INTO history VALUES(?,?,'repair',?)",
                               (ref if gid==1 else ref+'-2',gid,json.dumps(info)))
            self.assertTrue(node.run(self.args,self.cfg)['reported'])
            repair_dispatch.flush(db)
            self.assertEqual(rm.read_event('outcome',ref)['status'],
                             'success' if not delta else 'pending',delta)
            self.assertIsNone(rm.read_event('outcome',ref+'-2'))
