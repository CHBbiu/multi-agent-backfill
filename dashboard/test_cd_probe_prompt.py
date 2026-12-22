"""The wire scope must survive the timing hint. No relay, credentials or real jobs."""
from copy import deepcopy
from datetime import datetime
import json
import unittest

import recovered_batch
import unknown_agent as agent


def packet(source, multi=False, verify=True):
    check = dict(source=source, original_ref='prior', verify_only=verify,
                 table='example', job_code='test', account_id=10, account_name='shop',
                 targets={'1':'2026-12-19'})
    if multi:
        check.update(verification=recovered_batch.VERSION, scheduled_run_id='scheduled-1')
        check['targets']['2'] = '2026-12-20'
    return dict(phase='audit', source=source, ref='review', original_ref='prior',
                timeout_check=check, previous={}, project=True,
                task_deadline=datetime.fromisoformat('2026-12-21T12:19:13+08:00').timestamp())


class ProbeDeadline(unittest.TestCase):
    def test_failed_admission_does_not_presume_a_browser_timeout(self):
        for source in ('rpa_C','rpa_D'):
            request=packet(source,verify=False)
            request['timeout_check']['reason']='未进入接单流程'
            text=agent.remote_instruction(request)
            self.assertNotIn('曾经页面超时，',text)
            self.assertIn('仅在本单有页面超时证据时',text)
            self.assertIn('核实接单服务恢复和原冲突解除',text)
            self.assertIn('无在途或延迟执行风险',text)
            self.assertIn('不操作页面',text)
            self.assertNotIn('按本单实际故障核实',agent.remote_instruction(packet(source)))

    def test_only_cd_timeout_reviews_see_the_original_absolute_deadline(self):
        for src in ('rpa_C','rpa_D'):
            for verify,multi in ((True,False),(True,True),(False,False)):
                with self.subTest(src=src, verify=verify, multi=multi):
                    req = packet(src,multi,verify)
                    original = deepcopy(req)
                    text = agent.remote_instruction(req)
                    self.assertIn('北京时间',text)
                    self.assertIn('2026-12-21 12:19:13',text)
                    self.assertIn('2026-12-21 12:18:13',text)
                    self.assertIn('两次',text)
                    self.assertIn('wait',text)
                    self.assertEqual(req,original)
                    unmodified = dict(req)
                    unmodified.pop('task_deadline')
                    self.assertEqual(text.split('\n',1)[1],agent.remote_instruction(unmodified))
                    wire = json.loads(text.splitlines()[-1])
                    self.assertEqual(wire['targets'],req['timeout_check']['targets'])
                    self.assertEqual(wire['original_ref'],'prior')
                    self.assertEqual(wire['ref'],'review')

    def test_other_sources_and_non_audit_messages_are_unchanged(self):
        for source in ('rpa_G','rpa_H','rpa_I','rpa_J','rpa_K','api','rpa_C','rpa_D'):
            req = packet(source)
            if source in ('rpa_C','rpa_D'):
                req['phase']='execute'
            plain = dict(req)
            plain.pop('task_deadline')
            self.assertEqual(agent.instruction(req),agent.instruction(plain))

    def test_shortened_horizon_keeps_exact_date_even_at_midnight(self):
        req = packet('rpa_C')
        req['task_deadline']=datetime.fromisoformat('2026-12-22T00:00:05+08:00').timestamp()
        text=agent.instruction(req)
        self.assertIn('2026-12-21 23:59:05',text)
        self.assertIn('2026-12-22 00:00:05',text)
