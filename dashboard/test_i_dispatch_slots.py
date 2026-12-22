import json
import unittest
from datetime import datetime
from unittest.mock import patch

import i_dispatch_slots as slots
import storage
import unknown_dispatch as d
from unknown_watch import BEIJING, observe_indexed, open_state


class DualSlotTests(unittest.TestCase):
    def setUp(self):
        self.db = open_state(':memory:')
        self.addCleanup(self.db.close)
        self.rows = {}
        self.start = datetime(2026, 12, 13, 9)
        self.now = self.start.replace(tzinfo=BEIJING).timestamp() + 1000
        self.db.execute("INSERT INTO indexed_cursor VALUES(1,'2026-12-13 00:00:00','',?)",(self.now,))

    def add(self, i, job, source='rpa_I', account=None):
        row = dict(id=i, source_type=source, job_code=job,
                   table_name=slots.GROUPS[job][1][0], account_id=account or i,
                   account_name=f'shop{i}', period='2026-12-12', period_type='day',
                   state='UNKNOWN', reason='failed', reported_at=self.start, rows_count=0)
        self.rows[i] = row
        with self.db:
            observe_indexed(self.db,row,self.now-1000,indexed_since='2026-12-13 00:00:00')

    def enqueue(self):
        with (patch.object(d.time,'time',return_value=self.now),
              patch.object(d,'latest',side_effect=lambda _,g: self.rows[g['ledger']]),
              patch('unknown_agent.git_repair_enabled',return_value=False)):
            d.enqueue_due(self.db,None,indexed=True)
        return {r['machine']:r['scope'] for r in self.db.execute('SELECT * FROM dispatch')}

    def test_only_two_independent_groups_and_restart(self):
        self.add(1,'kuaishou-after-sale')
        self.add(2,'kuaishou-fund-bill-hourly')
        self.add(3,'tmall-sold-order')
        self.add(4,'xhs-pgy-order')
        both = self.enqueue()
        self.assertEqual(both, {'rpa_I':'kuaishou_after_sale_rpa_batch','rpa_I#2':'tmall_sold_order_daily'})
        self.assertEqual(self.enqueue(),both)
        with self.db:
            self.db.execute("DELETE FROM dispatch WHERE machine='rpa_I'")
        self.assertEqual(self.enqueue()['rpa_I'],'kuaishou_fund_bill_realtime')

    def test_other_machines_remain_serial(self):
        self.add(1,'kuaishou-after-sale','rpa_H')
        self.add(2,'tmall-sold-order','rpa_H')
        self.assertEqual(list(self.enqueue()),['rpa_H'])

    def test_only_attribution_waits_and_original_receipt_can_still_be_audited(self):
        self.add(1,'kuaishou-freight-insurance')
        row = self.rows[1]
        row.update(reason='attribution_incomplete=2/16',rows_count=16)
        with self.db:
            self.db.execute("UPDATE gap SET payload=?",(json.dumps(row,default=str),))
        self.assertEqual(self.enqueue(),{})
        for reason in ('missing_shops','COLLECT_FAILED','attribution_incomplete=2/16 partial'):
            self.assertFalse(slots.pending_order_match(dict(row,reason=reason)))
        self.assertFalse(slots.pending_order_match(dict(row,rows_count=15)))
        self.assertTrue(slots.pending_order_match(dict(row,rows_count=None,account_name='快手账号*0000')))
        with self.db:
            self.db.execute("""INSERT INTO dispatch_delivery(gap_id,ref,source,payload,status,session_id,next_attempt)
                VALUES(1,'original','rpa_I','{}','delivered','s',0)""")
            self.db.execute("INSERT INTO delivery_followup VALUES(1,'ready',0)")
        self.assertEqual(len(self.enqueue()),1)
        self.assertEqual(self.db.execute("SELECT phase FROM dispatch").fetchone()[0],'delivery_audit')

    def test_real_operator_sessions_count_once_and_share_the_same_cap(self):
        for i,job in enumerate(('kuaishou-after-sale','kuaishou-fund-bill-hourly',
                                'tmall-sold-order','xhs-pgy-order'),1):
            self.add(i,job)
        with self.db:
            for i,s in ((1,'one'),(2,'one'),(3,'two')):
                self.db.execute("""INSERT INTO dispatch_delivery
                    (gap_id,ref,source,payload,status,route,session_id,next_attempt)
                    VALUES (?,?,'rpa_I','{}','delivered','operator-batch:abc',?,0)""",(i,str(i),s))
        self.assertEqual(len(slots.operator_sessions(self.db)),2)
        self.assertEqual(self.enqueue(),{})
        with self.db:
            self.db.execute("INSERT INTO delivery_followup VALUES(3,'ready',0)")
        self.assertEqual(len(slots.operator_sessions(self.db)),1)
        self.assertEqual(len(self.enqueue()),1)

    def test_sibling_rule_stays_within_the_registered_pair(self):
        import unknown_agent
        self.add(1,'xhs-juguang-account-flow')
        req = d.request(self.rows[1],'check','a'*32,{})
        message = unknown_agent.remote_instruction(req)
        self.assertIn('xhs_juguang_collection_log',message)
        self.assertIn('只读阶段仍不得写入',message)
        self.assertIn('PowerShell',message)
        self.assertNotIn('kuaishou_after_sale_rpa_batch',message)

    def test_operator_deploy_drains_even_readonly_helpers_until_finished(self):
        self.add(1,'kuaishou-after-sale')
        self.add(2,'xhs-pgy-order')
        with self.db:
            self.db.execute("""INSERT INTO dispatch_delivery
                (gap_id,ref,source,payload,status,route,session_id,next_attempt)
                VALUES(1,'old','rpa_I','{"needs_project_idle":true}','delivered',
                'operator-batch:abc','s',0)""")
        self.assertEqual(self.enqueue(),{})
        with self.db:
            self.db.execute("INSERT INTO delivery_followup VALUES(1,'ready',0)")
        self.assertEqual(len(self.enqueue()),2)

    def test_blocked_family_does_not_hide_an_unrelated_job(self):
        self.add(1,'kuaishou-after-sale')
        self.enqueue()
        for i in range(2,102):
            self.add(i,'kuaishou-northwest-logistics')
        self.add(102,'xhs-juguang-account-flow')
        self.assertEqual(self.enqueue()['rpa_I#2'],'xhs_juguang_account_flow_daily')

    def test_inflight_scope_preserved_and_repairs_exclusive(self):
        self.add(1,'kuaishou-after-sale')
        self.add(2,'tmall-sold-order',account=1)
        self.assertEqual(len(self.enqueue()),1)
        flight = slots.reservations(self.db)[0]
        old = json.loads(flight['receipt'])['req']
        self.add(3,'xhs-pgy-order')
        new = d.request(self.rows[3],'execute','b'*32,{})
        self.assertTrue(slots.compatible(dict(old,phase='execute'),new))
        for phase in ('repair','prepare_repair','unknown'):
            self.assertFalse(slots.compatible(dict(old,phase=phase),new))
        self.assertFalse(slots.compatible(old,dict(new,scope=dict(new['scope'],job_code='other'))))
        self.assertFalse(slots.compatible(old,dict(new,previous={'inplace_fix':True})))
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=?",(json.dumps(dict(req=old, audit_needed=True,
                result={'status':'uncertain'},result_at=self.now-2000)),))
        self.assertEqual(len(self.enqueue()),2)
        self.assertEqual(slots.reservations(self.db)[0]['id'],flight['id'])

    def test_mysql_guard_keeps_all_other_active_holds(self):
        peer = ('x'*32, 'kuaishou-after-sale', 'kuaishou_after_sale_rpa_batch')
        with patch.object(storage,'one') as one:
            for source, manual, excepted in [('rpa_I',False,True),('rpa_H',False,False),('rpa_I',True,False)]:
                storage.overlapping_backfill(None,source,'tmall_sold_order_daily','2026-12-12',
                                             automatic_only=manual,i_peer=peer)
                _, sql, args = one.call_args.args
                self.assertEqual(sql.count('%s'),len(args))
                self.assertEqual(peer[0] in args,excepted)
                self.assertIn('SUBSTRING_INDEX',sql)
                if excepted:
                    self.assertIn("id=%s AND state='AUTO_HELD' AND job_code=%s AND table_name=%s",sql)

    def test_faults_and_recovery_stay_local(self):
        self.add(1,'kuaishou-after-sale')
        before=tuple(self.db.execute('SELECT * FROM gap').fetchone())
        with self.db, self.assertLogs(level='WARNING') as logs:
            for kind in d.RECEIVER_FAULTS:
                d.receiver_event(self.db,kind,self.now)
                d.receiver_event(self.db,kind,self.now+1)
            self.assertEqual(len(logs.output),len(d.RECEIVER_FAULTS))
            d.receiver_event(self.db,'healthy',self.now+2)
            d.check_receiver_stall(self.db,self.now+3)
        self.assertFalse(self.db.execute('SELECT 1 FROM i_receiver_incident').fetchone())
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
        self.assertEqual(tuple(self.db.execute('SELECT * FROM gap').fetchone()),before)

    def test_legacy_service_alert_never_sent_or_retried(self):
        with self.db:
            self.db.execute("INSERT INTO notification(id,gaps,body) VALUES('i-fault-old','[]','old')")
        with patch.object(d,'send_outbox') as send, patch.object(d.time,'time',return_value=self.now):
            d.notify(self.db,None,{})
            send.assert_not_called()
            with self.db:
                self.db.execute("INSERT INTO notification(id,gaps,body) VALUES('i-result-82','[82]','UNKNOWN')")
            d.notify(self.db,None,{})
            send.assert_called_once_with(self.db,{},'i-result-82','UNKNOWN')
        with patch.object(d.subprocess,'run') as run:
            d.send_outbox(self.db,{},'i-fault-old','old')
            run.assert_not_called()
        self.assertEqual(tuple(self.db.execute("SELECT tried,receipt FROM notification WHERE id='i-fault-old'").fetchone()),(None,None))

    def test_only_unresolved_execution_triggers_stall(self):
        self.add(1,'kuaishou-after-sale')
        self.enqueue()
        d.check_receiver_stall(self.db,self.now+4000)
        with self.db:
            self.db.execute("UPDATE dispatch SET receipt=?", (json.dumps(dict(result_at=self.now,
                            result={'status':'uncertain'},audit_needed=True)),))
        d.check_receiver_stall(self.db,self.now+1799)
        self.assertFalse(self.db.execute('SELECT 1 FROM i_receiver_incident').fetchone())
        for elapsed in (1800,2400):
            d.check_receiver_stall(self.db,self.now+elapsed)
        self.assertEqual(self.db.execute('SELECT count(*) FROM i_receiver_incident').fetchone()[0],1)
        self.assertFalse(self.db.execute('SELECT 1 FROM notification').fetchone())
