import json
import unittest
from unittest.mock import patch

import h_dispatch_slots as slots
import storage
import test_i_dispatch_slots as fixtures
import unknown_agent as agent
import unknown_dispatch as d
from unknown_watch import observe_indexed


class HSlots(unittest.TestCase):
    setUp = fixtures.DualSlotTests.setUp
    enqueue = fixtures.DualSlotTests.enqueue

    def add(self,i,job,account=None):
        row=dict(id=i,source_type='rpa_H',job_code=job,table_name=slots.GROUPS[job][1][0],
                 account_id=account or i,account_name=f'Shop {i}',period='2026-12-12',period_type='day',
                 state='UNKNOWN',reason='failed',reported_at=self.start,rows_count=0)
        self.rows[i]=row
        with self.db:
            observe_indexed(self.db,row,self.now-1000,indexed_since='2026-12-13 00:00:00')

    def test_parallel_refill_restart_and_same_platform(self):
        self.add(1,'heat-wave-engine-tcp-daily')
        self.add(2,'taobao-affiliate-order-daily')
        self.add(3,'vipshop-marketing-finance')
        self.add(4,'dewu-promotion')
        self.assertEqual(self.enqueue(),{'rpa_H':self.rows[1]['table_name'],'rpa_H#2':self.rows[3]['table_name']})
        before=[r['id'] for r in slots.reservations(self.db)]
        self.enqueue()
        self.assertEqual(before,[r['id'] for r in slots.reservations(self.db)])
        with self.db:
            self.db.execute("DELETE FROM dispatch WHERE machine='rpa_H'")
        self.assertEqual(self.enqueue()['rpa_H'],self.rows[2]['table_name'])

    def test_two_collectors_can_both_reach_source_with_narrow_mysql_exemptions(self):
        self.add(1,'heat-wave-engine-tcp-daily')
        self.add(2,'vipshop-marketing-finance')
        self.enqueue()
        flights=slots.reservations(self.db)
        with (patch.object(d.time,'time',return_value=self.now),
              patch.object(d,'latest',side_effect=lambda _,g:self.rows[g['ledger']]),
              patch.object(d,'held',return_value=True) as held,
              patch.object(d,'poll_remote_until',return_value=None) as poll):
            for flight in flights:
                d.run_flight(self.db,None,flight,automatic=True)
                self.assertIn('并行采集单',agent.remote_instruction(poll.call_args.args[0]))
            self.assertEqual(poll.call_count,2)
            for pos,call in enumerate(held.call_args_list):
                peer=call.kwargs['h_peer']
                self.assertEqual(peer[0],flights[1-pos]['id'])
                with patch.object(storage,'one') as one:
                    storage.overlapping_backfill(None,'rpa_H','table','2026-12-12',h_peer=peer)
                    _,sql,args=one.call_args.args
                    self.assertEqual(sql.count('%s'),len(args))
                    self.assertIn(peer[0],args)
                    self.assertIn("id=%s AND state='AUTO_HELD' AND job_code=%s AND table_name=%s",sql)
                    self.assertIn('SUBSTRING_INDEX',sql)

    def test_repair_is_exclusive_and_never_needs_approval(self):
        self.add(1,'heat-wave-engine-tcp-daily')
        self.enqueue()
        flight=slots.reservations(self.db)[0]
        req=json.loads(flight['receipt'])['req']
        gap=self.db.execute('SELECT * FROM gap').fetchone()
        with (patch.object(d.time,'time',return_value=self.now),
              patch.object(d,'latest',return_value=self.rows[1]),patch.object(d,'release')):
            d.complete(self.db,None,flight,gap,req,dict(status='blocked',started=False,needs_repair=True))
        self.add(2,'vipshop-marketing-finance')
        self.now+=1000
        self.enqueue()
        busy=slots.reservations(self.db)
        self.assertEqual([r['phase'] for r in busy],['repair'])
        self.assertNotIn('h_parallel',json.loads(busy[0]['receipt'])['req'])

    def test_other_account_required_and_legacy_reservations_exclusive(self):
        self.add(1,'dewu-promotion')
        self.add(2,'vipshop-marketing-finance',account=1)
        self.assertEqual(len(self.enqueue()),1)
        receipt=json.loads(slots.reservations(self.db)[0]['receipt'])
        receipt['req'].pop('h_parallel')
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=?",(json.dumps(receipt),))
        self.add(3,'heat-wave-engine-tcp-daily')
        self.assertEqual(len(self.enqueue()),1)
