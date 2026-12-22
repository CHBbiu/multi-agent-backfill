import json
import unittest
from unittest.mock import Mock, patch

import unknown_dispatch as dispatch
import test_automatic_dispatch as fixtures


class FinalNotifications(unittest.TestCase):
    setUp = fixtures.AutomaticDispatch.setUp
    observe = fixtures.AutomaticDispatch.observe

    def stage(self, attempts, repairs, *, state='blocked', rounds=0):
        gap_id = self.db.execute('SELECT id FROM gap WHERE ledger=51').fetchone()[0]
        self.db.execute('UPDATE gap SET attempts=?,state=?,due=?,observed=? WHERE id=?',
                        (attempts,state,self.now-100,self.now-20000,gap_id))
        evidence = dict(repair_attempts=repairs, repair_rounds=rounds, plan={'table':'detail'},
                        result=dict(status='failed',started=True,terminal=True,run_id='run',reason='Login expired'))
        self.db.execute('INSERT OR REPLACE INTO history VALUES(?,?,?,?,?)',
                        ('run',gap_id,'repair',json.dumps(evidence),self.now-1))
        self.db.commit()
        return gap_id

    def notify(self, **config):
        with (patch.object(dispatch,'query',return_value=list(self.ledger.values())),
              patch.object(dispatch,'latest',return_value=dict(self.row,state='READY')),
              patch.object(dispatch,'verify',return_value=True),
              patch('dashboard.physical_tables',return_value={'detail':['db']}),
              patch.object(dispatch.subprocess,'run',return_value=Mock(returncode=0,stdout='{"message_id":"om_final"}')) as send,
              patch.object(dispatch.time,'time',return_value=self.now)):
            dispatch.notify(self.db,None,dict(lark_node='node',lark_entry='cli',recipient='user',**config))
        return send

    def test_zero_runs_three_runs_and_first_repair_are_silent(self):
        for attempts,repairs,state in ((0,0,'blocked'),(0,0,'waiting'),(3,0,'blocked'),
                                        (4,1,'blocked'),(5,2,'uncertain'),(5,0,'blocked')):
            with self.subTest(attempts=attempts,repairs=repairs,state=state):
                self.stage(attempts,repairs,state=state)
                self.notify().assert_not_called()
                self.assertEqual(self.db.execute('SELECT count(*) FROM notification').fetchone()[0],0)

    def test_complete_round_sends_once(self):
        self.stage(5,2)
        self.assertEqual(self.notify().call_count,1)
        self.notify().assert_not_called()
        self.assertEqual(self.db.execute("SELECT count(*) FROM notification WHERE receipt='om_final'").fetchone()[0],1)

    def test_two_code_rounds_that_could_not_start_are_final_after_three_backfills(self):
        self.stage(3,0,rounds=2)
        self.assertEqual(self.notify().call_count,1)

    def test_queued_intermediate_notice_is_retired_and_later_final_can_send(self):
        gap_id=self.stage(0,0)
        self.db.execute('INSERT INTO notification(id,gaps,body) VALUES(?,?,?)',('old',json.dumps([gap_id]),'中途消息'))
        self.db.execute("UPDATE gap SET notified='old' WHERE id=?",(gap_id,))
        self.db.commit()
        self.notify().assert_not_called()
        self.assertEqual(self.db.execute("SELECT receipt FROM notification WHERE id='old'").fetchone()[0],'suppressed_intermediate')
        self.assertIsNone(self.db.execute('SELECT notified FROM gap WHERE id=?',(gap_id,)).fetchone()[0])
        self.stage(5,2)
        self.assertEqual(self.notify().call_count,1)

    def test_verified_success_sends_once_without_prior_intermediate_notice(self):
        self.stage(1,0,state='closed')
        send=self.notify()
        self.assertEqual(send.call_count,1)
        body=send.call_args.args[0][send.call_args.args[0].index('--text')+1]
        self.assertIn('已核验恢复',body)
        self.assertIn('回补：1 次',body)
        self.notify().assert_not_called()

    def test_old_successes_are_not_replayed_after_policy_change(self):
        self.stage(1,0,state='closed')
        self.notify(final_notice_since=self.now).assert_not_called()

    def test_running_request_prevents_final_notice(self):
        gap_id=self.stage(5,2)
        self.db.execute('INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)',
                        ('pending',gap_id,'rpa_D','scope','repair','{}',self.now))
        self.db.commit()
        self.notify().assert_not_called()

    def test_mixed_old_outbox_is_replaced_with_only_final_accounts(self):
        final_id=self.stage(5,2)
        self.observe(dict(self.row,id=52,account_id=34,account_name='Shop B'))
        other_id=self.db.execute('SELECT id FROM gap WHERE ledger=52').fetchone()[0]
        self.db.execute("UPDATE gap SET state='blocked',notified='mixed'")
        self.db.execute('INSERT INTO notification(id,gaps,body,tried) VALUES(?,?,?,?)',
                        ('mixed',json.dumps([final_id,other_id]),'中途混合消息',self.now-90))
        self.db.commit()
        self.notify().assert_not_called()
        sent=self.notify()
        self.assertEqual(sent.call_count,1)
        args=sent.call_args.args[0]
        self.assertNotEqual(args[args.index('--idempotency-key')+1],'mixed')
        self.assertNotIn('Shop B',args[args.index('--text')+1])
