"""Public boundaries of the C/D native protocol. No bridge, production DB or browser."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from datetime import datetime, timezone, timedelta
import cd_direct as cd


def sample(now):
    today=datetime.fromtimestamp(now,timezone(timedelta(hours=8)))
    return dict(ref='a'*32,source='rpa_D',phase='execute',phase_contract=3,period_type='day',
                scope=dict(ledger_id=71,job_code='five_rpa:tiktok_creator',account_name='WIS.VN',
                           account_id=-2,table='tiktok_shop_creator_order_detail_daily',business_day=today.date().isoformat()),
                h_owner=dict(ordinary=3,repairs=2),d_collection='vn_desktop',
                automatic_report_day=today.date().isoformat(),baseline_reported=str(today.replace(tzinfo=None)-timedelta(microseconds=1)),
                previous={})


class DirectTests(unittest.TestCase):
    def test_exact_peer_receives_only_approved_structured_task(self):
        now=time.time()
        req=sample(now)
        enabled={'rpa_D':cd.VERSION}
        self.assertFalse(cd.prepare(req,{},[],now))
        self.assertTrue(cd.prepare(req,enabled,[],now))
        task=cd.decode(cd.message(req),'rpa_D',now+10)
        self.assertEqual(task['scope'],req['scope'])
        self.assertEqual(task['task_deadline'],now+5410)
        self.assertEqual(task['cd_targets'][0]['ledger_id'],71)
        self.assertNotIn('previous',task)
        with self.assertRaises(ValueError):
            cd.decode(cd.message(req),'rpa_C',now+10)

    def test_retry_after_restart_replays_durable_result_and_never_starts_again(self):
        now=time.time()
        req=sample(now)
        cd.prepare(req,{'rpa_D':cd.VERSION},[],now)
        calls=[]
        def run(task):
            calls.append(task['ref'])
            return dict(ref=task['ref'],status='wait',started=False,reason='busy')
        with tempfile.TemporaryDirectory() as folder:
            text=cd.message(req)
            first=cd.process(text,'rpa_D',Path(folder),run)
            self.assertEqual(first['reason'],'busy')
            self.assertEqual(cd.process(text,'rpa_D',Path(folder),run),first)
            req['scope']['ledger_id']=72
            req['cd_targets'][0]['ledger_id']=72
            self.assertEqual(cd.process(cd.message(req),'rpa_D',Path(folder),run)['status'],'uncertain')
            self.assertEqual(calls,[req['ref']])

    def test_two_days_one_call_no_alternate_route_for_unverified_work(self):
        now=time.time()
        req=sample(now)
        old=(datetime.fromtimestamp(now,timezone(timedelta(hours=8))).date()-timedelta(days=1)).isoformat()
        batch=dict(route=req['scope']['job_code'],members={'1':71,'2':72},start=old,
                   end=req['scope']['business_day'],rolling=True)
        req['d_batch']=batch
        targets=[dict(ledger_id=ledger,business_day=day,baseline_reported=req['baseline_reported'])
                 for ledger,day in [(71,batch['end']),(72,old)]]
        enabled={'rpa_D':cd.VERSION}
        for changes in [dict(phase='repair'),dict(previous={'source_turn':dict(peer='rpa_D')}),
                        dict(delivery={'ref':'other'}),dict(task_deadline=now),
                        dict(h_owner={'ordinary':0}),dict(_tracking_only=True),
                        dict(d_batch={**batch,'members':{'1':71,'2':77}}),
                        dict(scope={**req['scope'],'account_name':'wrong'})]:
            self.assertFalse(cd.prepare(dict(req,**changes),enabled,targets,now),str(changes))
        self.assertTrue(cd.prepare(req,enabled,targets,now))
        self.assertEqual(cd.decode(cd.message(req),'rpa_D',now)['cd_targets'],targets)
        with self.assertRaises(ValueError):
            cd.decode(cd.message(req),'rpa_D',now+1800)

    def test_c_shop_is_bound_to_its_real_job_and_past_business_day(self):
        now=time.time()
        req=sample(now)
        req.pop('d_collection')
        req.update(source='rpa_C',i_owner=req.pop('h_owner'),reason='failed')
        req['scope'].update(account_name='拼多多KONO护理旗舰店 [209817574]',account_id=None,
            job_code='pdd_promotion.49841486bb66ccf332bd',table='pdd_product_promotion_daily_data',
            business_day=(datetime.fromtimestamp(now,timezone(timedelta(hours=8))).date()-timedelta(days=1)).isoformat())
        enabled={'rpa_C':cd.VERSION}
        self.assertFalse(cd.prepare(dict(req,reason='download timed out'),enabled,[],now))
        self.assertTrue(cd.prepare(req,enabled,[],now))
        self.assertEqual(cd.decode(cd.message(req),'rpa_C',now)['scope'],req['scope'])
        req['scope']['account_name']='其他店 [209817574]'
        self.assertFalse(cd.prepare(req,enabled,[],now))

    def test_controller_only_uses_verified_route_for_fresh_held_flight(self):
        import unknown_agent
        from unittest.mock import patch
        from unittest.mock import Mock
        req=sample(time.time())
        client=Mock()
        client.tool.return_value=dict(id='req_test',status='completed',result=dict(session_id='from_peer',status='running',turn=1,queued=0))
        peer=req['source']
        receipt=dict(guard=True,submission_started=True,launch_pending=False)
        self.assertTrue(cd.prepare(req,{peer:cd.VERSION},[],time.time()))
        with patch.object(unknown_agent,'remote_target',return_value=(peer,{})), \
                patch.object(unknown_agent,'StdioLink',return_value=client), \
                patch.object(unknown_agent,'require_online_peer'):
            self.assertIsNone(unknown_agent.remote_poll(req,receipt,lambda _:None))
            sent=client.tool.call_args.kwargs
            self.assertEqual(sent['client_id'],req['ref'])
            self.assertTrue(sent['text'].startswith(cd.PREFIX))
            client.tool.return_value={'status':'completed','result':dict(session_id='from_peer',status='idle',
                queued=0,turns=1,last_result={'result':json.dumps(dict(ref=req['ref'],status='completed',started=True))})}
            self.assertEqual(unknown_agent.remote_poll(req,receipt,lambda _:None)['status'],'uncertain')
            self.assertNotIn('source_turn',receipt)

    def test_native_health_check_never_opens_a_browser(self):
        def forbidden(packet):
            self.fail('must not invoke the adapter')
        with tempfile.TemporaryDirectory() as folder:
            ping=cd.PREFIX+'ping '+'b'*32
            result=cd.receive(ping,'rpa_D',Path(folder),forbidden)
            self.assertEqual(result['probe'],'b'*32)
            self.assertFalse(result['started'])
            self.assertEqual(list(Path(folder).iterdir()),[])
