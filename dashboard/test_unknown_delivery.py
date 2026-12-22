import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

import unknown_agent
import unknown_delivery as delivery
import unknown_dispatch as dispatch
from unknown_watch import BEIJING, GRACE, observe_indexed, open_state


class NoticeDelivery(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.now = datetime(2026, 12, 9, 18, tzinfo=BEIJING).timestamp()
        self.start = '2026-12-09 00:00:00'
        self.report = {
            'id': 123, 'job_code': 'sample-job', 'table_name': 'sample_table',
            'source_type': 'rpa_I', 'account_id': 10, 'account_name': '示例店',
            'period_type': 'day', 'period': '2026-12-08', 'state': 'UNKNOWN',
            'reason': '示例异常', 'reported_at': '2026-12-09 17:40:00',
        }

    def observe(self, **fields):
        row = dict(self.report, **fields)
        with self.db:
            observe_indexed(self.db,row,self.now-GRACE-10,indexed_since=self.start)
        return row

    def queue(self, row):
        with patch.object(delivery,'one',return_value=row):
            gaps = delivery.notice_candidates(self.db,self.now,indexed=True)
            delivery.enqueue_notices(self.db,Mock(),gaps,self.now)

    def item(self):
        return self.db.execute('SELECT * FROM dispatch_delivery').fetchone()

    def client(self, *responses):
        client = Mock()
        client.tool.side_effect = ({'peers':[{'peer':'rpa-I-project','online':True}]},*responses)
        return client

    def test_handoff_uses_project_agent_and_stops_after_receiving_session(self):
        row = self.observe()
        self.queue(row)
        item = self.item()
        packet = json.loads(item['payload'])
        client = self.client({'id':'relay-1','status':'completed','result':{'session_id':'session-1','status':'queued'}})
        with patch.object(delivery,'remote_target',return_value=('rpa-I-project',{})) as route, \
             patch.object(delivery,'StdioLink',return_value=client):
            delivery.send_remote(self.db,item,packet,self.now,current=True)
        route.assert_called_once_with(packet)
        self.assertTrue(packet['project'])
        call = client.tool.call_args
        self.assertEqual(call.args, ('start_session',))
        self.assertIn('sample_table',call.kwargs['text'])
        self.assertEqual(call.kwargs['client_id'],item['ref'])
        self.assertEqual(self.item()['status'],'delivered')
        self.observe(reported_at='2026-12-09 17:41:00')
        self.queue(row)
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch_delivery').fetchone()[0],1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM dispatch').fetchone()[0],0)

    def test_timeout_reuses_client_id_then_polls_receipt_without_resubmitting(self):
        self.queue(self.observe())
        item = self.item()
        packet = json.loads(item['payload'])
        client = self.client(TimeoutError(), {'id':'relay-1','status':'claimed'},
                             {'id':'relay-1','status':'completed','result':{'session_id':'session-1'}})
        with patch.object(delivery,'remote_target',return_value=('rpa-I-project',{})), \
             patch.object(delivery,'StdioLink',return_value=client):
            with self.assertRaises(TimeoutError):
                delivery.send_remote(self.db,item,packet,self.now,current=True)
            delivery.send_remote(self.db,self.item(),packet,self.now,current=True)
            delivery.send_remote(self.db,self.item(),packet,self.now,current=False)
        submissions = [call for call in client.tool.call_args_list if call.args == ('start_session',)]
        self.assertEqual(submissions[0],submissions[1])
        self.assertEqual(client.tool.call_args.args,('request_status',))
        self.assertEqual(self.item()['status'],'delivered')

    def test_open_business_period_and_in_flight_legacy_job_are_skipped(self):
        row = self.observe(period='2026-12-09',reason='business_day_open')
        self.queue(row)
        self.assertIsNone(self.item())
        row = self.observe(reported_at='2026-12-09 17:41:00')
        with self.db:
            gap_id = self.db.execute("SELECT id FROM gap WHERE state='waiting'").fetchone()[0]
            self.db.execute('INSERT INTO dispatch VALUES (?,?,?,?,?,?,?)',
                            ('legacy',gap_id,'rpa_I','sample','execute','{}',self.now))
        self.queue(row)
        self.assertIsNone(self.item())

    def test_local_start_event_delivers_without_waiting_for_business_result(self):
        self.queue(self.observe(source_type='api'))
        item = self.item()
        packet = json.loads(item['payload'])
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            job = root/'jobs'/item['ref']
            job.mkdir(parents=True)
            events = job/'notice.jsonl'
            events.write_text('{"type":"thread.started","thread_id":"native-1"}\n',encoding='utf-8')
            with patch.object(unknown_agent,'RUNTIME',root):
                self.assertIsNone(unknown_agent.notice_session(item['ref']))
                with events.open('a',encoding='utf-8') as log:
                    log.write('{"type":"turn.started"}\n')
                with patch.object(delivery,'local_poll') as poll:
                    delivery.send_local(self.db,item,packet,self.now,current=True)
                poll.assert_not_called()
        self.assertEqual(self.item()['session_id'],'native-1')

    def test_switch_releases_unsubmitted_legacy_request_without_starting_it(self):
        self.observe()
        gap_id = self.db.execute('SELECT id FROM gap').fetchone()[0]
        flight = {'id':'legacy','gap_id':gap_id,'receipt':json.dumps({
            'req':{'phase':'execute'},'guard':True,'submission_started':False})}
        with patch.object(dispatch,'complete') as complete, patch.object(dispatch,'run_flight') as run:
            dispatch.drain_legacy_flight(self.db,Mock(),flight)
        complete.assert_called_once()
        run.assert_not_called()
