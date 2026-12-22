import copy
import unittest
from unittest.mock import patch

import i_local_repair as local
import unknown_agent as agent
import unknown_dispatch as dispatch


class LocalRepair(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(agent, 'config', return_value={
            'git_repair_sources': ['rpa_I', 'rpa_H'],
            'git_repair_tools': {'rpa_I': {'script': 'legacy-i'}, 'rpa_H': {'script': 'legacy-h'}},
        }))
        self.row = dict(id=17, source_type='rpa_I', table_name='db.sample', job_code='sample',
                        account_id=9, account_name='test', period='2026-12-10', period_type='day')
        self.plan = dict(account_value='one', table='sample', database='db')
        self.req = agent.request(self.row, 'prepare_repair', 'b'*32, {'plan':self.plan})
        rev, case = 'd'*40, 'e'*32
        self.patch = dict(status='prepared', base='a'*40, revision=rev, reason='fixture',
                          patch_root=str(local.ROOT/'private/candidates'/case/'repository'),
                          files=['app/job.py'], plan=self.plan, defect_evidence={'file':'app/job.py'},
                          tests={key:dict(revision=rev, driver_sha256='0'*64, exit_code=0, result='PASS',
                                          tree_quiescent=True,command='test '+key) for key in local.TESTS},
                          local_update=dict(mode=local.MODE,case=case,stage='tests_passed',table='sample',
                                            ledger_id=17,project='main',period=self.row['period'],account='one',
                                            hashes={'app/job.py':dict(before='1'*64,after='2'*64)}))
        self.repair = agent.request(self.row,'repair','c'*32,dict(plan=self.plan,patch=self.patch))

    def test_new_and_inflight_routes(self):
        self.assertTrue(local.active(self.req))
        self.assertTrue(local.active(self.repair))
        self.assertIn('prepare-b', agent.remote_instruction(self.req))
        self.assertIn('finish-external',agent.remote_instruction(self.repair))
        audit = dict(self.repair,phase='audit',original_ref='c'*32)
        self.assertIn('只读核对 previous.patch',agent.remote_instruction(audit))
        for req in (self.req,self.repair,audit):
            self.assertNotIn('git_repair.py',agent.remote_instruction(req))
        old = agent.request(self.row,'repair','f'*32,{'patch':{'git_repair':{'protocol':'git-repair/v1'}}})
        self.assertEqual(old['git_repair_tool']['script'],'legacy-i')
        self.assertIn('git_repair.py',agent.instruction(old))
        h = agent.request(dict(self.row,source_type='rpa_H'),'prepare_repair','1'*32,{})
        self.assertEqual(h['git_repair_tool']['script'],'legacy-h')
        self.assertIn('git-repair/v1',agent.instruction(h))
        self.assertFalse(dispatch.valid_patch(h,self.patch))

    def test_prepared_scope_and_checks(self):
        self.assertTrue(dispatch.valid_patch(self.req,self.patch))
        self.assertTrue(dispatch.valid_patch(self.repair,self.patch))
        for k,v in [('ledger_id',18),('period','2026-11-01'),('project','pgy'),('account','two'),
                    ('table','other'),('case','0'*32),('hashes',{}),('stage','deployed')]:
            with self.subTest(field=k):
                result = copy.deepcopy(self.patch)
                result['local_update'][k]=v
                self.assertFalse(dispatch.valid_patch(self.req,result))
        for k,v in [('tree_quiescent',False),('exit_code',1),('result','FAIL'),('revision','e'*40)]:
            result=copy.deepcopy(self.patch)
            result['tests']['normal_case'][k]=v
            self.assertFalse(dispatch.valid_patch(self.req,result))
        self.assertFalse(dispatch.valid_patch(self.req,dict(self.patch,patch_root='D:/temp/repository')))

    def test_bound_business_or_restored_version(self):
        for status,stage,digit in [('completed','business_verified','2'),('failed','rolled_back','1')]:
            proof=dict(self.patch['local_update'],reference=self.repair['ref'],run_id='run',
                       stage=stage,tree_quiescent=True,base=self.patch['base'],revision=self.patch['revision'],
                       disk={'app/job.py':digit*64})
            result=dict(status=status,local_update=proof,started=True,terminal=True,run_id='run')
            self.assertTrue(local.terminal_proof(self.repair,result))
            for k,v in [('run_id','other'),('disk',{}),('tree_quiescent',False),('case','a'*32),
                        ('reference','5'*32),('revision','1'*40),('stage','deployed')]:
                self.assertFalse(local.terminal_proof(self.repair,dict(result,local_update=dict(proof,**{k:v}))))
