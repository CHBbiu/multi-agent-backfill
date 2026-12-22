"""Exercise real dispatch and owner paths with in-memory state, no live calls."""
import json
import unittest
from unittest.mock import Mock, patch

import test_cg_slots as fixtures
import unknown_agent as agent
import unknown_dispatch as d
from routes import PDD_CASH
from test_receipt_backfills import reply


class GOwner(unittest.TestCase):
    setUp = fixtures.CGSlots.setUp
    add = fixtures.CGSlots.add
    enqueue = fixtures.CGSlots.enqueue

    def order(self, ledger=1):
        if ledger:
            self.add(ledger,'rpa_G',PDD_CASH.task,PDD_CASH.table,'旧店名',100+ledger)
        self.enqueue()
        f=self.db.execute("SELECT * FROM dispatch WHERE machine='rpa_G'").fetchone()
        self.assertIsNotNone(f)
        req=json.loads(f['receipt'])['req']
        self.assertTrue(d.i_result.active(req))
        self.assertNotIn('git_repair_tool',req)
        self.assertEqual(agent.remote_target(req)[0],'rpa_G')
        return f,req

    def finish(self,flight,req,**values):
        gap=self.db.execute('SELECT * FROM gap WHERE id=?',(flight['gap_id'],)).fetchone()
        with (patch.object(d.time,'time',return_value=self.now), patch.object(d,'release'),
              patch.object(d,'latest',side_effect=AssertionError('controller read')),
              patch.object(d,'verify',side_effect=AssertionError('duplicate verification'))):
            return d.complete(self.db,None,flight,gap,req,dict(ref=req['ref'],**values),finance=True)

    def test_success_empty_failed_and_replay(self):
        for ledger,status in enumerate(('READY','EMPTY','UNKNOWN'),1):
            flight,req=self.order(ledger)
            self.assertEqual(req['phase'],'execute')
            prompt=agent.remote_instruction(req)
            for field in ('G 机','mall_id','transaction_time','owning_date','不得发飞书'):
                self.assertIn(field,prompt)
            self.assertNotIn('rpa-I-project',prompt)
            result=dict(status=status,source_type='rpa_G',ledger_id=ledger,account_id=100+ledger,
                        business_day='2026-12-12',account_name='新店名',started=True,terminal=True,
                        round_finished=True,rows_count=int(ledger==1),run_id='run-'+str(ledger))
            for _ in range(2):
                self.finish(flight,req,**result)
            ref='g-result-'+str(flight['gap_id'])
            event=self.db.execute('SELECT * FROM receipt_event WHERE ref=?',(ref,)).fetchone()
            client=Mock()
            send=Mock(return_value=Mock(returncode=0,stdout='{"message_id":"ack"}'))
            cfg=dict(lark_node='node',lark_entry='cli',recipient='test')
            expected='UNKNOWN'
            with patch.object(d.subprocess,'run',send):
                if status=='UNKNOWN':
                    self.assertIsNone(event)
                else:
                    self.assertFalse(d.i_result.notify(self.db,cfg,self.now,d.send_outbox))
                    payload=json.loads(event['request'])
                    self.assertEqual(payload['changes'],[dict(sourceDatabaseId='root-financial-analysis',
                                     tableName=PDD_CASH.table,businessDates=['2026-12-12'])])
                    client.request.return_value=(202,reply(payload,'submitted' if ledger==1 else 'no_match'))
                    self.assertTrue(d.receipts.advance(self.db,client,self.now))
                    self.assertFalse(d.receipts.advance(self.db,client,self.now+60))
                    client.request.assert_called_once_with('POST',payload)
                    expected='已提交生成' if ledger==1 else '未匹配到生成规则'
                self.assertTrue(d.i_result.notify(self.db,cfg,self.now,d.send_outbox))
                self.assertFalse(d.i_result.notify(self.db,cfg,self.now+61,d.send_outbox))
            args=send.call_args.args[0]
            self.assertEqual(send.call_count,1)
            self.assertEqual(args[-1],ref)
            self.assertIn(expected,args[args.index('--text')+1])
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM notification').fetchone()[0],3)

    def test_defect_direct_to_exclusive_repair(self):
        f,req=self.order()
        self.finish(f,req,status='blocked',started=False,production_unchanged=True,
                    reason_code='write_mode_conflict',evidence='delete before insert')
        self.now+=d.COOLDOWN+1
        f,req=self.order(None)
        self.assertEqual(req['phase'],'repair')
        self.assertNotIn('h_parallel',req)
        self.assertEqual(req['i_owner']['ordinary'],3)
        self.assertIn('G 机本地 Git',agent.remote_instruction(req))
        self.assertEqual(self.finish(f,req,status='wait',started=False,deployment_pending=True),'owner_audit')
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM notification').fetchone()[0],0)

    def test_wrong_scope_pending_and_legacy(self):
        f,req=self.order()
        for mismatch in (dict(ledger_id=2),dict(source_type='rpa_I'),dict(account_id=202),
                         dict(business_day='2026-12-11')):
            self.assertEqual(self.finish(f,req,status='completed',terminal=True,**mismatch),'owner_audit')
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0],0)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM receipt_event').fetchone()[0],0)
        legacy=dict(req,phase='check')
        legacy.pop('i_owner')
        self.assertFalse(d.i_result.active(legacy))
        self.assertFalse(d.owner_budget(legacy))
        self.assertIn('只读追查',agent.remote_instruction(dict(req,phase='audit',original_ref=req['ref'])))

    def test_reconcile_real_g_run_once(self):
        f,req=self.order()
        prior=dict(run_id='original',phase='execute',kind='backfill',status='failed',started=True,
                   terminal=True,job_code=PDD_CASH.task,source_type='rpa_G',account_id=101,
                   report_day='2026-12-13',business_day='2026-12-12',ledger_ids=[1],evidence='job record')
        self.assertFalse(d.i_runs.match(dict(prior,source_type='rpa_I'),self.rows[1]))
        for _ in range(2):
            self.finish(f,req,status='wait',started=False,observation_only=True,backfill_runs=[prior])
            self.now+=1900
            f,req=self.order(None)
            self.assertEqual(req['known_runs'],{'original':'execute'})
            self.assertEqual(req['i_owner']['ordinary'],2)

    def test_credentials_pause(self):
        f,req=self.order()
        self.finish(f,req,status='blocked',started=False,reason_code='invalid_credentials')
        self.assertEqual(self.db.execute('SELECT state FROM gap').fetchone()[0],'blocked')
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM notification').fetchone()[0],0)

    def test_limits_and_exclusive_repair(self):
        for i in range(5):
            f,req=self.order(1 if i==0 else None)
            self.assertEqual(req['phase'],'execute' if i<3 else 'repair')
            if i<3:
                self.finish(f,req,status='blocked',started=False,access_failure=('captcha','login','rate_limit')[i])
            else:
                self.assertNotIn('h_parallel',req)
                self.finish(f,req,status='failed',started=True,terminal=True,repair_used=True,
                            run_id='retry-'+str(i),change_id=str(i)*40)
            self.now+=1900
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM notification').fetchone()[0],int(i==4))
        self.assertEqual(self.db.execute('SELECT attempts FROM gap').fetchone()[0],5)
