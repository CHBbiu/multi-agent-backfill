import json
import time
import unittest
from datetime import datetime,timedelta
import cd_guard as cg


class ControllerReservation(unittest.TestCase):
    def setUp(self):
        self.now=time.time()
        stamp=datetime.fromtimestamp(self.now-5,cg.BJ)
        day=(stamp.date()-timedelta(days=1)).isoformat()
        scope=dict(ledger_id=56,job_code='sample',account_name='店铺',account_id=None,
                   business_day=day,table='x')
        self.req=dict(ref='e'*32,scope=scope,period_type='day',source='rpa_C',
                      automatic_report_day=stamp.date().isoformat(),reason='failed',
                      phase='execute',task_deadline=self.now+5300,i_owner={'ordinary':1},
                      baseline_reported=stamp.isoformat(),
                      cd_targets=[dict(scope,baseline_reported=stamp.isoformat())])
        self.job=dict(id=self.req['ref'],account_id=-56,account_name='店铺',shop_code='',period=day,
                      job_code='sample',table_name='x',source_type='rpa_C',active=1,state='AUTO_HELD',
                      message=cg.LEAD_MESSAGE,native_spec=json.dumps(dict(period_type='day')))
        self.row=dict(id=56,account_id=None,account_name='店铺',period=day,period_type='day',
                      job_code='sample',table_name='x',source_type='rpa_C',state='UNKNOWN',
                      reported_at=stamp,reason='failed')

    def test_reject_stale_or_conflicting_claim(self):
        self.assertTrue(cg.matches(self.req,self.job,[self.row],self.now))
        for change in [dict(active=0),dict(worker_id='busy'),dict(message='已启动'),dict(period='2001-01-01'),
                       dict(job_code='other'),dict(account_id=56),dict(table_name='other')]:
            self.assertFalse(cg.matches(self.req,dict(self.job,**change),[self.row],self.now))
        for change in [dict(state='READY'),dict(reason='task_running'),dict(id=111),dict(source_type='rpa_D'),
                       dict(reported_at=self.row['reported_at']+timedelta(seconds=1)),dict(account_name='其他')]:
            self.assertFalse(cg.matches(self.req,self.job,[dict(self.row,**change)],self.now))

    def test_both_members_checked(self):
        self.req['paired_batch']=dict(members={'x':{},'y':{}})
        self.req['cd_targets'].append(dict(self.req['cd_targets'][0],ledger_id=57,table='y'))
        rows=[self.row,dict(self.row,id=57,table_name='y')]
        self.assertFalse(cg.matches(self.req,self.job,rows,self.now))
        self.job.update(native_spec=json.dumps(dict(period_type='day',paired_tables=['x','y'])))
        self.assertTrue(cg.matches(self.req,self.job,rows,self.now))
        rows[1]['state']='EMPTY'
        self.assertFalse(cg.matches(self.req,self.job,rows,self.now))
