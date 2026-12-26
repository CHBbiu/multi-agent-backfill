"""Exercise production prompts and the owner completion path against private data."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import i_local_repair
import repair_dispatch as bridge
import repair_memory as memory
import test_h_direct_repair as fixtures
import unknown_agent as agent
import unknown_dispatch as dispatch


CASE = {'case_id': 'a'*32, 'level': '跨平台技术参考', 'notes': '校验文件表头是否保留字节序标记。'}


class RepairDispatch(unittest.TestCase):
    observe = fixtures.DirectRepair.observe
    gap = fixtures.DirectRepair.gap
    next_request = fixtures.DirectRepair.next_request
    start_repair = fixtures.DirectRepair.start_repair
    finish = fixtures.DirectRepair.finish

    def setUp(self):
        fixtures.DirectRepair.setUp(self)
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(memory,'HOME',Path(folder)))
        self.enterContext(patch.object(memory,'is_live',return_value=True))
        self.lookup = self.enterContext(patch.object(memory,'lookup',return_value=[CASE]))

    def test_executor_query_confirmed_and_written_only_after_accepted_verdict(self):
        req = self.start_repair()
        self.assertEqual(req['phase'],'repair')
        send = self.enterContext(patch.object(dispatch,'poll_remote_until',return_value=None))
        self.enterContext(patch.object(dispatch,'held',return_value=True))
        for _ in range(2):
            flight = self.db.execute('SELECT * FROM dispatch').fetchone()
            dispatch.run_flight(self.db,None,flight,automatic=True)
        self.lookup.assert_not_called()
        req = send.call_args.args[0]
        self.assertEqual(req['shared_solution_lookup'],'executor')
        self.assertEqual(json.loads(self.db.execute('SELECT receipt FROM dispatch').fetchone()[0])
                         ['req']['shared_solution_lookup'],'executor')
        self.assertNotIn('shared_solutions',req)
        memory.store('lookup',req['ref'],dict(source=req['source'],cases=[CASE],executor=True))
        self.assertIsNone(memory.read_event('outcome',req['ref']))
        solution=dict(adopted_case_ids=[CASE['case_id'],'wrong'],cause='列名带标记',
                      steps=['改用兼容读取方式'],applicability='仅限带标记的文本', verification='全部核对成功')
        result=dict(ref=req['ref'],status='completed',started=True,terminal=True,run_id='repaired',
                    full_scope_verified=True,plan=self.plan,change_id='fix1',repair_used=True,solution=solution)
        self.assertEqual(self.finish(req,dict(result,ref='wrong')), 'owner_audit')
        self.assertIsNone(memory.read_event('outcome',req['ref']))
        with patch.object(memory,'read_event',side_effect=AssertionError('no sync read')) as lookup, \
                patch.object(memory,'record_outcome',side_effect=AssertionError('no sync write')) as write:
            self.finish(req,result)
            lookup.assert_not_called()
            write.assert_not_called()
        self.assertIsNone(memory.read_event('outcome',req['ref']))
        bridge.flush(self.db)
        event=memory.read_event('outcome',req['ref'])
        self.assertEqual(event['status'],'success')
        self.assertEqual(event['adopted_case_ids'],[CASE['case_id']])
        raw = self.db.execute('SELECT evidence FROM history WHERE id=?',(req['ref'],)).fetchone()[0]
        self.assertEqual(json.loads(raw)['memory_ref'],req['ref'])
        self.assertEqual(json.loads(raw)['shared_solution_lookup'],'unconfirmed')

    def test_every_project_agent_and_local_prompt_requests_lookup_only_on_repair(self):
        for src in ['api']+['rpa_'+c for c in 'ACDEGHIJK']:
            with self.subTest(src=src):
                req=agent.request(dict(self.row,source_type=src),'repair','repair-'+src,{'plan':self.plan})
                budget=dict(ordinary=1,repairs=2,repair_paused=False)
                if src in ('rpa_D','rpa_H','rpa_K'):
                    req.update(h_owner=budget)
                elif src in ('rpa_C','rpa_I','rpa_G'):
                    req.update(i_owner=budget)
                if src=='rpa_I':
                    req.update(git_repair_tool=i_local_repair.TOOL.copy(),git_repair_required=True)
                bridge.prepare(self.db,req,self.gap())
                prompt=agent.instruction if src=='api' else agent.remote_instruction
                text=prompt(req)
                self.assertIn('memory.cmd',text)
                self.assertIn('失败步骤、具体症状和错误类型',text)
                self.assertIn('--reason "$fault"',text)
                self.assertNotIn("--reason '脱敏的现场故障'",text)
                self.assertNotIn(CASE['case_id'],text)
                self.assertIn('adopted_case_ids',text)
                self.assertNotIn('memory.cmd',prompt(dict(req,phase='execute')))

    def test_ordinary_and_read_only_work_does_not_query_or_call_external_review(self):
        for phase in ('check','execute','notice','delivery_audit','audit'):
            req=agent.request(self.row,phase,phase,{})
            bridge.prepare(self.db,req,self.gap())
            self.assertNotIn('shared_solution_lookup',req)
        self.lookup.assert_not_called()

    def test_staged_local_preparation_and_repeat_send(self):
        req=agent.request(dict(self.row,source_type='api'),'prepare_repair','local-case',{'plan':self.plan})
        bridge.prepare(self.db,req,self.gap())
        text=agent.instruction(req)
        self.assertIn('memory.cmd',text)
        bridge.prepare(self.db,req,self.gap())
        self.lookup.assert_not_called()
        self.assertEqual(text,agent.instruction(req))

    def test_no_solution_is_inferred_from_case_hit(self):
        req=self.start_repair()
        bridge.prepare(self.db,req,self.gap())
        memory.store('lookup',req['ref'],dict(source=req['source'],cases=[CASE],executor=True))
        self.finish(req,dict(status='completed',started=True,terminal=True,run_id='repaired',
                             full_scope_verified=True,plan=self.plan,change_id='fix1'))
        bridge.flush(self.db)
        self.assertFalse(memory.read_event('outcome',req['ref'])['adopted_case_ids'])

    def test_memory_failure_is_not_a_production_failure(self):
        req=self.start_repair()
        self.lookup.side_effect=Exception('offline')
        bridge.prepare(self.db,req,self.gap())
        self.assertEqual(req['shared_solution_lookup'],'executor')
        self.assertIn('adopted_case_ids',agent.remote_instruction(req))
        self.assertNotIn('shared_solutions',req)
        self.lookup.assert_not_called()

    def test_audit_can_retain_a_solution_only_for_the_identical_job(self):
        req = dict(phase='repair',ref='claimed')
        prior = dict(ref='claimed',run_id='run',change_id='change',solution={'adopted_case_ids':[CASE['case_id']]})
        final = dict(original_ref='claimed',run_id='run',change_id='change',status='completed')
        for key in ('original_ref','run_id','change_id'):
            other = dict(final,**{key:'another'})
            bridge.carry_solution(req,prior,other)
            self.assertNotIn('solution',other)
        bridge.carry_solution(req,prior,final)
        self.assertEqual(prior['solution'],final['solution'])

    def test_optional_hint_does_not_break_the_relay_limit(self):
        req = self.start_repair()
        req['reason'] = 'x'*(15999-len(agent.remote_instruction(req))+len(req['reason']))
        expected = agent.remote_instruction(req)
        bridge.prepare(self.db,req,self.gap())
        self.assertEqual(expected,agent.remote_instruction(req))
