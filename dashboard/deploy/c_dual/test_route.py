import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock,patch
import c_route as r


class TestC(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(r.time,'time',return_value=r.OPENAI_ONLY_UNTIL))
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(r.PENDING.clear)
        self.path = Path(temp.name)/'test.jsonl'
        err = self.path.with_suffix('.stderr')
        err.write_text('offline')
        self.item = dict(turns=1, logs=[str(self.path)], stderr_log=str(err), pid=42, cwd=temp.name)
        self.owner = Mock(processes={},backend=Mock(clean_env=lambda:{}))
        self.old = SimpleNamespace(pid=42,poll=lambda:1)
        self.argv = ['codex','exec','--sandbox','read-only','-c',r.MODEL,'-']
        self.key=self.enterContext(patch.object(r,'configured_key',return_value='fake'))
        self.cmd,self.env = r.primary('a',self.item,self.argv,{},'request')
        self.events = [{'type':'thread.started'}, {'type':'item.completed','item':{'type':'error'}},
                       {'type':'turn.started'}, {'type':'error'},
                       {'type':'turn.failed','error':{'message':'HTTP 503'}}]

    def write(self,events):
        self.path.write_text(''.join(json.dumps(e)+'\n' for e in events))

    def test_route(self):
        self.assertNotIn(r.MODEL,self.cmd)
        self.assertIn('model="gpt-6.3-astra"',self.cmd)
        self.assertEqual(self.item['c_route'],'openai')
        self.key.assert_not_called()
        self.assertNotIn('fake',str(self.cmd))
        self.assertNotIn(r.KEY,self.env)
        self.assertEqual(self.cmd[-1],'-')
        self.assertEqual(self.cmd[:4],self.argv[:4])
        self.assertEqual(r.primary('x',dict(model='pinned'),self.argv,{},''),(self.argv,{}))

    def test_beijing_cutoff_blocks_explicit_glm_and_fallback(self):
        self.write(self.events)
        with patch.object(r.time,'time',return_value=r.OPENAI_ONLY_UNTIL-1):
            self.assertFalse(r.retry(self.owner,'a',self.item,1,self.old))
            for model in (None,r.GLM_SHORT):
                item=dict(model=model,turns=1)
                args=self.argv[:-1]+(['--model',model] if model else [])+['-']
                cmd,env=r.primary('today',item,args,{},'request')
                self.assertEqual(item['c_route'],'openai')
                self.assertIn('model="gpt-6.3-astra"',cmd)
                self.assertNotIn(r.GLM_SHORT,cmd)
                self.assertNotIn('today',r.PENDING)
                self.assertNotIn(r.KEY,env)
            self.key.assert_not_called()

    def test_only_once(self):
        self.write(self.events)
        with patch.object(r.subprocess,'Popen',return_value=SimpleNamespace(pid=44)) as start:
            self.assertTrue(r.retry(self.owner,'a',self.item,1,self.old))
            self.assertFalse(r.retry(self.owner,'a',self.item,1,self.old))
            self.assertEqual(start.call_count,1)
            self.assertEqual(start.call_args.kwargs['env'][r.KEY],'fake')
            self.assertEqual(self.item['c_route'],'glm_after_openai')
            self.assertNotIn('fake',str(start.call_args.args[0]))
            self.assertIn(r.MODEL,start.call_args.args[0])
            self.assertTrue(self.path.with_suffix('.jsonl.openai').exists())
            self.assertEqual(self.item['turns'],1)

    def test_explicit_glm_for_fresh_readonly_review(self):
        item=dict(model='GLM-5.3-Flash-B',turns=1)
        args=self.argv[:-1]+['--model',item['model'],'-']
        cmd,env=r.primary('audit',item,args,{},'readonly')
        self.assertEqual(cmd[cmd.index('--model')+1],r.GLM)
        self.assertEqual(item['c_route'],'glm_explicit')
        self.assertIn('model_provider="rpa_c_glm"',cmd)
        self.assertEqual(env[r.KEY],'fake')
        self.assertNotIn('audit',r.PENDING)

    def test_forbid_uncertain_and_tools(self):
        for kind in ['item.started','item.completed','turn.completed','tool_call','unknown']:
            self.write(self.events[:-1]+[{'type':kind,'item':{'type':'command_execution'}}]+self.events[-1:])
            self.assertFalse(r.rejected_before_work(self.path))
        self.write(self.events[:-1])
        self.assertFalse(r.rejected_before_work(self.path))
        self.events[-1]['error']['message']='business failed'
        self.write(self.events)
        self.assertFalse(r.rejected_before_work(self.path))
        self.path.write_text('malformed')
        self.assertFalse(r.rejected_before_work(self.path))

    def test_capacity_and_missing_provider(self):
        self.events[-1]['error']['message']='Selected model is at capacity. Please try a different model.'
        self.write(self.events)
        self.assertTrue(r.rejected_before_work(self.path))
        self.key.side_effect=ValueError()
        self.assertFalse(r.retry(self.owner,'a',self.item,1,self.old))
        self.assertFalse(self.path.with_suffix('.jsonl.openai').exists())

    def test_stop(self):
        self.write(self.events)
        self.item['stop_requested']=True
        self.assertFalse(r.retry(self.owner,'a',self.item,1,self.old))

    def test_restart(self):
        self.write(self.events)
        self.assertFalse(r.retry(self.owner,'a',self.item,1,None))


if __name__=='__main__':
    unittest.main()
