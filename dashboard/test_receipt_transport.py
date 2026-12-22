import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import unknown_agent as agent
import unknown_dispatch as dispatch


class ReceiptTransport(unittest.TestCase):
    def test_large_historical_receipt_is_archived_and_current_plan_preserved(self):
        plan=dict(database='d_root_project_test',table='test_table',account_column='shop',
                  account_value='one',date_column='day',entry='original',locking='original')
        req=dict(source='rpa_I',phase='audit',ref='a'*32,scope={'table':'test_table'},reason='missing',
                 original_session='source-session',original_ref='b'*32,
                 previous={'plan':dict(plan,evidence={'long':'x'*25000}),
                           'result':{'status':'ready','evidence':{'long':'y'*25000}}},
                 last_receipt={'status':'ready','receipt_only':True,'started':False,
                               'files':{'historical':'z'*25000}})
        with tempfile.TemporaryDirectory() as tmp, patch.object(agent,'RUNTIME',Path(tmp)), \
             patch.object(agent,'config',return_value={}):
            message=agent.remote_instruction(req)
            self.assertLessEqual(len(message),16000)
            packet=json.loads(message.rsplit('\n',1)[-1])
            self.assertEqual(packet['previous']['plan'],plan)
            self.assertFalse(packet['last_receipt']['started'])
            archived=Path(packet['transport_evidence']['controller_archive'])
            self.assertEqual(json.loads(archived.read_text(encoding='utf-8')),req)
            self.assertEqual(packet['transport_evidence']['source_session'],'source-session')

    def test_untransmitted_oversize_is_not_a_business_run(self):
        req={'phase':'execute'}
        receipt={}
        with patch.object(dispatch,'remote_poll',side_effect=agent.TransportSizeError('too large')):
            result=dispatch.poll_remote_until(req,receipt,lambda _:None,10**12)
        self.assertEqual(result['status'],'blocked')
        self.assertFalse(result['started'])
        self.assertTrue(result['confirmed_not_started'])

    def test_accepted_job_keeps_reservation_when_transport_is_unknown(self):
        req={'phase':'execute'}
        receipt={'session':'existing','request_id':'existing-request'}
        with patch.object(dispatch,'remote_poll',side_effect=agent.TransportSizeError('too large')):
            result=dispatch.poll_remote_until(req,receipt,lambda _:None,10**12)
        self.assertIsNone(result)
