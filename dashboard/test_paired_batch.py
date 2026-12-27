"""Replay the I-machine WIS JD sequence with a private queue, never a live dispatch."""
import json
import unittest
from unittest.mock import patch, MagicMock

import paired_batch
import task_budget
import test_paired_collectors as fixtures
import unknown_agent
import unknown_dispatch as d


class PairedJob(unittest.TestCase):
    dispatch = fixtures.PairedCollectors.dispatch
    seed = fixtures.PairedCollectors.seed

    def setUp(self):
        fixtures.PairedCollectors.setUp(self)
        self.tables=self.seed('rpa_I','jd-merchant-settlement')

    def gap(self):
        return self.db.execute('SELECT * FROM gap WHERE ledger=100').fetchone()

    def base(self,req):
        s=req['scope']
        return dict(ref=req['ref'],source_type=req['source'],account_id=str(s['account_id']),
                    job_code=s['job_code'],business_day=s['business_day'],ledger_ids=[100,101])

    def finish(self, req, reply):
        with patch.object(d.time,'time',return_value=self.now), patch.object(d,'release'):
            return d.complete(self.db,None,dict(id=req['ref']),self.gap(),req,reply,finance=True)

    def defect(self,req):
        return dict(self.base(req),status='blocked',reason_code='collector_defect',
                    reason='实为导出账单，原程序定位导出记录',activity='review_only',
                    started=False,observation_only=True,production_unchanged=True,
                    repair_used=False,needs_repair=True,code_changes=0,attempts=0,
                    availability='UNKNOWN',round_finished=False,
                    defect_evidence=dict(file='jd_rpa/page.py',limitation='页面识别错误',test='新旧页面'))

    def done(self,req):
        result={t:dict(ledger_id=i+100,availability=('READY','EMPTY')[i],rows_count=(539,0)[i],
                       round_finished=True,reason='已核验',database='d_root_project_mid_db_financialanalysis')
                for i,t in enumerate(self.tables)}
        return dict(self.base(req),status='completed',started=True,terminal=True,run_id='one',
                    repair_used=req['phase']=='repair',table_results=result)

    def test_same_failure_one_review_immediate_repair_then_two_distinct_verdicts(self):
        req,=self.dispatch()
        self.assertEqual(req['phase'],'execute')
        self.assertEqual(set(req['paired_batch']['members']),set(self.tables))
        self.assertIn('table_results',unknown_agent.remote_instruction(req))
        self.assertEqual(self.finish(req,self.defect(req)),None)
        self.assertEqual([(g['attempts'],g['due']) for g in self.db.execute('select * from gap')],[(0,self.now)]*2)
        second,=self.dispatch()
        self.assertEqual(second['phase'],'repair')
        self.assertEqual(len(second['paired_batch']['members']),2)
        self.assertIn('仅只读追查原批次',unknown_agent.remote_instruction(dict(second,phase='audit',original_ref=second['ref'])))
        done=self.done(second)
        self.assertIsNone(self.finish(second,done))
        self.assertIsNone(self.finish(second,done))
        self.assertEqual(self.dispatch(),[])
        self.assertEqual([tuple(g) for g in self.db.execute('select state,attempts from gap')],[('closed',1)]*2)
        saved=[json.loads(h[0]) for h in self.db.execute("select evidence from history where phase='repair' order by gap_id")]
        self.assertEqual([(e['result']['availability'],e['result']['rows_count']) for e in saved],[('READY',539),('EMPTY',0)])
        self.assertEqual(self.db.execute("select count(*) from notification").fetchone()[0],2)
        self.assertEqual(self.db.execute("select count(*) from receipt_event").fetchone()[0],2)

    def test_missing_mismatched_or_partial_receipts_keep_original(self):
        req,=self.dispatch()
        for k,v in (('ledger_ids',[100]),('job_code','else'),('business_day','2020-01-01'),
                    ('account_id',42),('table_results',{}),('pending_write',True)):
            reply=self.done(req)
            reply[k]=v
            self.assertEqual(self.finish(req,reply),'owner_audit')
        for k,v in (('run_id','other'),('ledger_id',100),('availability','bad'),('rows_count',2)):
            reply=self.done(req)
            reply['table_results'][self.tables[1]][k]=v
            self.assertEqual(self.finish(req,reply),'owner_audit')
        self.assertEqual(self.db.execute("select count(*) from history").fetchone()[0],0)
        self.assertEqual(self.db.execute("select count(*) from notification").fetchone()[0],0)
        self.assertEqual([r['ref'] for r in self.dispatch()],[req['ref']])

    def test_safe_split_exactly_once(self):
        req,=self.dispatch()
        reply=dict(self.base(req),status='wait',reason_code='pair_unsupported',reason='需两个独立导出',
            started=False,confirmed_not_started=True,production_unchanged=True,no_inflight=True)
        self.assertEqual(self.finish(req,dict(reply,queued=True)),'owner_audit')
        self.assertIsNone(self.finish(req,reply))
        single,=self.dispatch()
        self.assertNotIn('paired_batch',single)
        self.assertEqual(sum(r[0] for r in self.db.execute('select attempts from gap')),0)

    def test_terminal_unknown_no_start_releases_pair(self):
        req,=self.dispatch()
        items={t:dict(ledger_id=i,availability='UNKNOWN',reason='整轮到期，未执行')
               for t,i in zip(self.tables,(100,101))}
        reply=dict(self.base(req),status='failed',terminal=True,round_finished=True,
                   started=False,observation_only=True,production_unchanged=True,
                   database='d_root_project_mid_db_financialanalysis',
                   reason_code='deadline_expired',reason='整轮到期，未执行',table_results=items)
        self.assertIsNone(self.finish(req,reply))
        self.assertEqual(self.dispatch(),[])
        self.assertEqual([r[0] for r in self.db.execute('select state from gap')],['blocked','blocked'])

    def test_terminal_login_block_no_start_releases_pair(self):
        req,=self.dispatch()
        items={t:dict(ledger_id=i,availability='UNKNOWN',reason='status=local_auth_required',
                      round_finished=True)
               for t,i in zip(self.tables,(100,101))}
        reply=dict(self.base(req),status='blocked',terminal=True,round_finished=True,
                   started=False,observation_only=True,production_unchanged=True,
                   access_failure='login',reason_code='manual_login_required',
                   reason='需要人工登录',database='d_root_project_mid_db_financialanalysis',
                   table_results=items)
        self.assertIsNone(self.finish(req,reply))
        self.assertEqual(self.dispatch(),[])
        self.assertEqual([r[0] for r in self.db.execute('select state from gap')],['blocked','blocked'])

    def test_late_original_and_group_clock(self):
        req,=self.dispatch()
        packet=dict(req=req,session='s',execution_watch=dict(session='s',ref=req['ref'],since=self.now))
        with self.db:
            task_budget.bind(self.db,self.gap()['id'],packet,self.now)
        self.assertEqual(self.db.execute('select count(*) from task_clock where deadline=?',(self.now+5400,)).fetchone()[0],2)
        self.assertTrue(paired_batch.reserved(self.db,self.tables[1]))
        self.now+=5500
        task_budget.sweep(self.db,self.now)
        self.assertEqual(len(self.dispatch()),1)
        self.assertTrue(paired_batch.reserved(self.db,self.tables[1]))
        self.assertIsNone(self.finish(req,self.done(req)))
        self.assertEqual(self.dispatch(),[])

    def test_started_login_failure_releases_i_pair(self):
        req,=self.dispatch()
        items={t:dict(ledger_id=i,availability='UNKNOWN',reason='invalid_credentials',
                      round_finished=True)
               for t,i in zip(self.tables,(100,101))}
        reply=dict(self.base(req),status='failed',started=True,terminal=True,
                   run_id='20261227T223700-6c17609d',
                   round_finished=True,access_failure='login',reason='invalid_credentials',
                   database='d_root_project_mid_db_financialanalysis',
                   table_results=items)
        reply.pop('account_id')
        reply.pop('ledger_ids')
        reply['backfill_runs']=[dict(run_id='20261227T223700-6c17609d',kind='backfill',phase='execute',
                                     report_day=str(self.start)[:10],job_code=req['scope']['job_code'],
                                     account_id=req['scope']['account_id'],
                                     business_day=req['scope']['business_day'],
                                     ledger_ids=[100,101],status='failed',
                                     started=True,terminal=True,evidence='invalid_credentials')]
        self.assertIsNone(self.finish(req,reply))
        self.assertFalse(self.db.execute('SELECT 1 FROM dispatch').fetchone())
        self.assertEqual([r[0] for r in self.db.execute('SELECT state FROM gap ORDER BY id')],
                         ['blocked','blocked'])

    def test_recheck_each_table_before_send(self):
        req,=self.dispatch()
        with patch.object(d.time,'time',return_value=self.now),patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]):
            self.assertTrue(paired_batch.available(self.db,None,req,self.gap(),d))
            self.rows[101]['state']='READY'
            self.assertFalse(paired_batch.available(self.db,None,req,self.gap(),d))
            self.rows[101]['state']='UNKNOWN'
            self.db.execute("UPDATE gap SET due=? WHERE ledger=101",(self.now+10,))
            self.assertFalse(paired_batch.available(self.db,None,req,self.gap(),d))

    def test_reject_different_database_even_with_identical_table_and_ledger(self):
        req,=self.dispatch()
        self.assertEqual(req['paired_batch']['database'],'d_root_project_mid_db_financialanalysis')
        self.assertIn('禁止跨库',unknown_agent.remote_instruction(req))
        for bad in ({'database':'wrong'},{'plan':{'database':'wrong'}},{'database':None}):
            reply=self.done(req)
            reply['table_results'][self.tables[1]].update(bad)
            self.assertEqual(self.finish(req,reply),'owner_audit')
        self.assertEqual(self.db.execute('select count(*) from history').fetchone()[0],0)
        self.assertEqual(self.db.execute('select count(*) from receipt_event').fetchone()[0],0)

    def test_different_schema_rejected_before_launch(self):
        req,=self.dispatch()
        with patch.object(d.time,'time',return_value=self.now),patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]):
            self.rows[101]['database']='d_root_project_new_brand_db'
            self.assertFalse(paired_batch.available(self.db,None,req,self.gap(),d))

    def test_pause_and_conflict(self):
        with self.db:
            self.db.execute("INSERT INTO automatic_table_pause VALUES('rpa_I','db',?,'暂停')",(self.tables[1],))
        req,=self.dispatch()
        self.assertNotIn('paired_batch',req)
        with patch.object(d,'queue_admission'),patch.object(d,'one',return_value=None), \
                patch.object(d,'overlapping_backfill',side_effect=[False,True]) as busy:
            self.assertFalse(d.held(MagicMock(),self.gap(),self.rows[100],'test',paired=self.tables))
            self.assertEqual([call.args[2] for call in busy.call_args_list],list(self.tables))
