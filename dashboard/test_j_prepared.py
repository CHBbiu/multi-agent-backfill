"""Prepared J candidate must retain all submission, isolation and schema checks."""
import copy
import unittest
from datetime import datetime
from unittest.mock import patch

import j_prepared as jp
import unknown_dispatch as d


class Prepared(unittest.TestCase):
    def setUp(self):
        self.account='10000000000'
        self.row=dict(id=101,source_type='rpa_J',job_code=jp.HAITUN,table_name=jp.MATERIALS,
                      period_type='day',period='2026-12-24',account_id=2,
                      account_name='海豚智投-'+self.account)
        self.req=dict(source='rpa_J',ref='7'*32,phase='prepare_repair',previous={})
        self.plan=dict(database='d_root_project_marketing_db',table=jp.MATERIALS,
                       account_column='account_name',account_value=self.account,
                       date_column='report_end_date',write_mode='upsert',locking='original',
                       entry='main.py '+jp.HAITUN+' --account '+self.account+' --backfill-day 2026-12-24')
        self.result=dict(ref=self.req['ref'],phase='prepare_repair',status='prepared',
                         production_unchanged=True,started=False,
                         scope=dict(source='rpa_J',account_id=2,ledger_id=101,business_day='2026-12-24'),
                         base='1'*40,revision='2'*40,files=['entry.py'],
                         patch_root='C:/isolated/'+self.req['ref']+'/patch',plan=self.plan,
                         execution=dict(production_writes=0,deployment=False,rollback=False),
                         tests={name:dict(command='run '+name,result='PASS',exit_code=0)
                                for name in ('failure_case','normal_case','idempotency')},
                         solution=dict(cause='采集入口不能保留其他字段'))
        self.previous=dict(result=self.result,preflight_repair=True,confirmed_defect=True,
                           defect_evidence='confirmed',source_turn=dict(peer='rpa_J_code'))

    def test_keep_original_only_same_candidate(self):
        old=copy.deepcopy(self.previous)
        with patch.object(d,'plan_ok',return_value=True):
            candidate=jp.recovered(self.previous,self.req,self.row,None,d,0)
        self.assertEqual(old,self.previous)
        self.assertNotIn('reason',candidate['result'])
        self.assertEqual(self.result['solution']['cause'],candidate['patch']['reason'])
        self.assertEqual(self.result['revision'],candidate['patch']['revision'])
        self.assertEqual(1,candidate['prepared_for'])
        self.assertFalse(d.valid_patch(self.req,self.result))

    def test_not_same_candidate(self):
        for overlay in (dict(started=True),dict(scope={}),dict(run_id='active'),
                        dict(ref='x'),dict(production_write=True),dict(rollback_pending=True),
                        dict(revision=self.result['base']),dict(tests={}),dict(files=['../other.py']),
                        dict(solution={}),dict(execution={'production_writes':0}),
                        dict(patch_root='C:/other/'+'9'*32+'/patch')):
            self.assertIsNone(jp.candidate(self.req,self.result|overlay,self.row,d))
        for key in ('command','result','exit_code'):
            r=copy.deepcopy(self.result)
            del r['tests']['normal_case'][key]
            self.assertIsNone(jp.candidate(self.req,r,self.row,d))
        for overlay in (dict(source='rpa_C'),dict(git_repair_required=True),dict(pilot=True)):
            self.assertIsNone(jp.candidate(self.req|overlay,self.result,self.row,d))

    def test_exact_ledger_name_and_source(self):
        self.assertTrue(jp.exact_label(self.row,self.plan))
        for overlay in (dict(account_name='其他-'+self.account),dict(period_type='month'),
                        dict(source_type='rpa_I'),dict(job_code='different'),dict(account_id=0)):
            self.assertFalse(jp.exact_label(self.row|overlay,self.plan))
        for overlay in (dict(table='other'),dict(account_value='20000000000'),dict(date_column='collected_at'),
                        dict(database='d_root_project_mid_db_financialanalysis'),dict(account_column='account_id')):
            self.assertFalse(jp.exact_label(self.row,self.plan|overlay))
        for value in (self.plan['entry']+' --account other',self.plan['entry'].replace('12-24','12-23')):
            self.assertIsNone(jp.candidate(self.req,self.result|dict(plan=self.plan|dict(entry=value)),self.row,d))

    def test_no_reuse_if_unverified_or_exhausted(self):
        with patch.object(d,'plan_ok',return_value=False):
            self.assertIsNone(jp.recovered(self.previous,self.req,self.row,None,d,0))
        with patch.object(d,'plan_ok',return_value=True):
            for overlay in (dict(repair_attempts=2),dict(source_turn={}),dict(preflight_repair=False),
                            dict(confirmed_defect=False),dict(defect_evidence=None),dict(prepared_for=1)):
                self.assertIsNone(jp.recovered(self.previous|overlay,self.req,self.row,None,d,0))
            self.assertIsNone(jp.recovered(self.previous,self.req,self.row,None,d,3))

    def test_only_bound_source_table_accepted_with_mirrors(self):
        def metadata(conn,sql,args):
            if 'information_schema.columns' in sql:
                return [{'COLUMN_NAME':'account_name'},{'COLUMN_NAME':'report_end_date'}]
            return [dict(schema_name=x) for x in ('d_root_project_marketing_db',
                    'd_root_project_mid_db_brandcreativity','d_root_project_mid_db_financialanalysis')]
        with patch.object(d,'query',side_effect=metadata):
            for label in (self.account,'海豚智投-'+self.account):
                self.assertTrue(d.plan_ok(None,self.row|dict(account_name=label),self.plan))
            self.assertFalse(d.plan_ok(None,self.row,self.plan|dict(database='d_root_project_mid_db_financialanalysis')))
            self.assertFalse(d.plan_ok(None,self.row,self.plan|dict(account_value='20000000000')))
            self.assertFalse(d.plan_ok(None,self.row|dict(account_name='其他-'+self.account),self.plan))

    def test_one_hour_three_copies_and_full_evidence(self):
        row=self.row|dict(state='READY',rows_count=93,reported_at='2026-12-24 21:20:11')
        proof=dict(source_rows=93,rows_count=93,hourly_rows=93,hourly_state='READY',after='READY',
                   reported_at='2026-12-24T21:20:11+08:00',process_exited=True,window=['2026-12-23','2026-12-24'])
        result=dict(terminal=True,full_scope_verified=True,scope=self.result['scope'],evidence=proof)
        snap=dict(n=93,collection_hour=datetime(2026,12,24,20))
        with patch.object(d,'one',return_value=snap) as read:
            self.assertTrue(jp.verify_snapshot(None,row,self.plan,result,d))
            self.assertEqual(read.call_count,3)
            for args,database in zip(read.call_args_list,jp.DATABASES):
                self.assertIn(database,args.args[1])
                self.assertIn('account_name=%s AND collection_hour>=%s',args.args[1])
        for bad in (None,dict(snap,n=92),dict(snap,collection_hour=datetime(2026,12,24,19))):
            with patch.object(d,'one',side_effect=[snap,bad]):
                self.assertFalse(jp.verify_snapshot(None,row,self.plan,result,d))
        for bad in (dict(source_rows=92),dict(hourly_state='UNKNOWN'),dict(window=[]),
                    dict(reported_at='2026-12-24 18:12:00'),dict(process_exited=False)):
            self.assertFalse(jp.verify_snapshot(None,row,self.plan,result|dict(evidence=proof|bad),d))
