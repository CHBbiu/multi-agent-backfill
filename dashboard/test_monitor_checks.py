import unittest
from datetime import datetime
from unittest.mock import patch, Mock

import report_audit
import receipt_audit


class Checks(unittest.TestCase):
    def test_missing_scope_is_local_only_and_excludes_reports_and_future_tasks(self):
        hints=[['rpa_D','shop','daily',str(a),m] for a,m in [(1,100),(2,200),(3,800)]]
        existing=dict(source_type='rpa_D',job_code='shop',table_name='daily',account_id=1)
        with (patch.object(report_audit,'one',return_value={'ts':datetime(2026,12,16,9)}),
              patch.object(report_audit,'get_workers',return_value={}),
              patch.object(report_audit,'history',return_value=hints),
              patch.object(report_audit,'query',side_effect=[[existing],[existing]])):
            found=report_audit.check(None)['missing']
        self.assertEqual([(r['account'],r['active_scope']) for r in found],[('2',True)])

    def test_paused_sources_and_monthly_bills_never_create_hints(self):
        for source,table in [('api','test'),('rpa_A','a'),('rpa_I','xhs_merchant_monthly_bill_detail')]:
            self.assertFalse(report_audit.allowed(dict(source_type=source,table_name=table)))

    def test_receipts_require_original_task_and_actual_bills(self):
        now=datetime(2026,12,16,9)
        for task,found,expected in [('old',True,'有相关单据更新'),('current',False,'已提交'),
                                    ('current',True,'任务匹配')]:
            cur=Mock()
            cur.fetchall.side_effect=[[(now,)],[('e',now.date(),'submitted','current','{"rule":1}',now)],
                                      [('rule',now.date(),'sn','shop','item',0,'pending',now)] if found else [],[('rule',now.date(),task,0)]]
            event=receipt_audit.audit(cur,[('e','r','submitted')])['events'][0]
            self.assertTrue(event['state'].startswith(expected))
            for call in cur.execute.call_args_list:
                self.assertTrue(call.args[0].startswith('SELECT'))
