import hashlib
import json
import unittest
from unittest.mock import patch
from agent_check import StdioLink, AgentError


class CompleteReceiptClient(unittest.TestCase):
    def test_prior_turn_descriptor_is_not_current_terminal(self):
        parts=self.responses()
        packet=json.loads(parts[0]['content'][0]['text'])
        packet['result']['turns']=2
        parts[0]['content'][0]['text']=json.dumps(packet)
        client=object.__new__(StdioLink)
        with patch.object(client,'_call',side_effect=parts):
            with self.assertRaises(AgentError): client.tool('read_session',peer='p',session_id='s')

    def test_dashboard_preserves_formal_json_and_pending_states(self):
        import tempfile
        from pathlib import Path
        from agent_check import AgentChecks,checked_proposal
        from contextlib import contextmanager
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as directory:
            checks=AgentChecks(Path(directory)/'state.db')
            job=checks.execution({'id':'job','source_type':'rpa_D','table_name':'t','period':'2026-12-10','job_code':'job'}, {})
            for state in ('queued','claimed','uncertain'):
                job=checks._accept(job,{'id':'req_one','status':state})
                self.assertEqual(job['state'],'SUBMIT_UNKNOWN')
            job=checks._accept(job,{'id':'req_one','result':{'session_id':'s'}})
            text=json.dumps({'job_code':'job','single_table':True,'account_access_verified':True,'execution_ready':True,'evidence':'x'*5000})
            client=Mock()
            client.tool.return_value={'result':{'status':'idle','queued':0,'last_result':{'result':text,'is_error':False}}}
            @contextmanager
            def link(source): yield 'rpa_D',client
            with patch('agent_check.linked',link): job=checks.poll(job)
            self.assertEqual(job['raw_receipt'],text)
            self.assertLessEqual(len(job['message']),2000)
            self.assertIsNotNone(checked_proposal(job)[0])
            from dashboard import public_agent_check
            self.assertNotIn('raw_receipt',public_agent_check(job))
    def test_lost_relay_ack_recovers_only_matching_admission(self):
        from source_receipts import request_status
        from unittest.mock import Mock
        client=Mock()
        client.tool.side_effect=[{'id':'req_one','status':'uncertain','result':None},
            {'status':'completed','result':{'admission':{'protocol':'apb.admission.v1','evidence_kind':'agent_turn',
             'request':'req_one','workspace':'rpa','state':'accepted','session_id':'s','result':{'session_id':'s','status':'queued'}}}}]
        result=request_status(client,'p','req_one')
        self.assertEqual(result['result']['session_id'],'s')
        self.assertEqual(result['status'],'completed')

    def test_legacy_or_different_request_never_authorizes_a_retry(self):
        from source_receipts import request_status
        from unittest.mock import Mock
        original={'id':'req_one','status':'uncertain','result':None}
        client=Mock()
        client.tool.side_effect=[original,{'status':'completed','result':{'sessions':[]}}]
        self.assertEqual(request_status(client,'p','req_one'),original)
    def responses(self, corrupt=False):
        full=json.dumps({'result':json.dumps({'status':'ready','evidence':'中文'*3000}),
                         'is_error':False,'exit_code':0},ensure_ascii=False)
        digest=hashlib.sha256(full.encode()).hexdigest()
        descriptor={'protocol':'apb.receipt.v1','turn':1,'sha256':digest,'bytes':len(full.encode()),'chars':len(full),
                    'cursor':f'receipt:v1:1:0:{digest}'}
        initial={'status':'completed','result':{'session_id':'s','status':'idle','queued':0,'turns':1,
                 'last_result':{'is_error':True,'result':'paged','reason_code':'receipt_paged','receipt':descriptor}}}
        parts=[initial]
        for offset in range(0,len(full),3000):
            end=min(offset+3000,len(full))
            parts.append({'status':'completed','result':{'session_id':'s','receipt':dict(descriptor,
                          offset=offset,text=('bad' if corrupt and offset==0 else full[offset:end]),
                          next_cursor=f'receipt:v1:1:{end}:{digest}' if end<len(full) else None)}})
        return [{'content':[{'text':json.dumps(p,ensure_ascii=False)}]} for p in parts]

    def test_client_reassembles_and_verifies_formal_result(self):
        client=object.__new__(StdioLink)
        with patch.object(client,'_call',side_effect=self.responses()):
            value=client.tool('read_session',peer='p',session_id='s')
        self.assertFalse(value['result']['last_result']['is_error'])
        self.assertEqual(json.loads(value['result']['last_result']['result'])['evidence'],'中文'*3000)

    def test_corrupt_or_missing_page_fails_closed(self):
        client=object.__new__(StdioLink)
        for parts in (self.responses(True), self.responses()[:1]+[{'content':[{'text':'{"status":"uncertain"}'}]}]):
            with self.subTest(),patch.object(client,'_call',side_effect=parts):
                with self.assertRaises(AgentError): client.tool('read_session',peer='p',session_id='s')

    def test_small_legacy_receipt_remains_unchanged(self):
        value={'result':{'session_id':'s','last_result':{'result':'ok','is_error':False}}}
        client=object.__new__(StdioLink)
        with patch.object(client,'_call',return_value={'content':[{'text':json.dumps(value)}]}):
            self.assertEqual(client.tool('read_session',peer='p',session_id='s'),value)
