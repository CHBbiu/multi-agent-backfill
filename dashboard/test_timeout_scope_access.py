"""Timeout readiness uses real scope predicates and never launches a collector."""
import calendar
import json
import unittest
from datetime import date
from unittest.mock import patch

import agent_check
import storage
import test_timeout_queue
import timeout_queue
import unknown_dispatch as dispatch


class TimeoutAccess(unittest.TestCase):
    def setUp(self):
        self.r=r=test_timeout_queue.Recovery()
        self.addCleanup(r.doCleanups)
        r.setUp()
        self.db=db=r.db
        db.create_function('SUBSTRING_INDEX',3,lambda name,sep,n:name.split(sep)[-1])
        db.create_function('JSON_UNQUOTE',1,lambda v:v)
        def month_end(stamp):
            day=date.fromisoformat(stamp)
            return day.replace(day=calendar.monthrange(day.year,day.month)[1]).isoformat()
        db.create_function('LAST_DAY',1,month_end)
        db.execute('''CREATE TABLE jobs(id,source_type,state,job_code,table_name,period,
                       active,native_spec,account_id,account_name)''')
        def query(_,sql,params):
            return db.execute(sql.replace('%s','?'),tuple(str(v) if isinstance(v,date) else v for v in params))
        self.enterContext(patch.object(storage,'JOB_TABLE','jobs'))
        self.enterContext(patch.object(dispatch,'JOB_TABLE','jobs'))
        self.enterContext(patch.object(storage,'query',query))
        dispatch.one.side_effect=lambda *args:query(*args).fetchone()

    def seed(self,source='rpa_E',**scope):
        if scope:
            self.r.x.row=dict(self.r.x.row,**scope)
            with self.db:
                self.db.execute('UPDATE gap SET tbl=?,period=? WHERE id=1',
                                (self.r.x.row['table_name'],self.r.x.row['period']))
        self.r.seed(source)

    def job(self,source='rpa_D',table='detail',day='2026-12-08',job='orders',state='AUTO_HELD',
            account=35,**spec):
        with self.db:
            self.db.execute("""INSERT INTO jobs VALUES('peer',?,?,?,?,?,1,?,?,'Shop B')""",
                            (source,state,job,table,day,json.dumps(spec),account))

    def test_cross_machine_same_table_outside_business_range_can_resume(self):
        self.seed()
        self.job(day='2026-12-09')
        self.r.work()
        self.assertEqual(self.r.status(),'ready')

    def test_paired_member_and_rolling_bounds_block_same_business_day(self):
        self.seed()
        self.job(table='primary',day='2026-12-06',paired_tables=['primary','detail'],
                 rolling_start='2026-12-06',rolling_end='2026-12-08')
        self.r.work()
        self.r.remote.assert_not_called()
        self.assertEqual(self.r.status(),'waiting')
        self.db.execute("UPDATE jobs SET native_spec=json_set(native_spec,'$.rolling_end','2026-12-07')")
        self.r.work(301)
        self.assertEqual(self.r.status(),'ready')

    def test_full_iso_week_is_protected(self):
        self.seed(period_type='week',period='2026-W50')
        self.job(day='2026-12-13')
        self.r.work()
        self.r.remote.assert_not_called()
        self.db.execute("UPDATE jobs SET period='2026-12-14'")
        self.r.work(301)
        self.assertEqual(self.r.status(),'ready')

    def test_month_reservation_covers_the_day_and_not_the_next_month(self):
        self.seed()
        self.job(day='2026-12-01',period_type='month')
        self.r.work()
        self.r.remote.assert_not_called()
        self.db.execute("UPDATE jobs SET period='2026-11-01'")
        self.r.work(301)
        self.assertEqual(self.r.status(),'ready')

    def test_unidentified_same_machine_job_never_discounted(self):
        self.seed(account_id=None)
        self.job(source='rpa_E',table='different',job='unknown',day='2025-11-01',account=-51)
        self.r.work()
        self.r.remote.assert_not_called()
        self.assertEqual(self.r.status(),'waiting')

    def test_only_exact_automatic_peer_is_exempt(self):
        self.seed('rpa_I',job_code='xhs-juguang-account-flow',table_name='xhs_juguang_account_flow_daily')
        other=dict(self.r.x.row,id=65,job_code='kuaishou-freight-insurance',
                   table_name='kuaishou_freight_insurance_realtime',account_id=35,account_name='Shop B')
        self.r.x.observe(other)
        req=dispatch.request(other,'execute','peer',{})
        with self.db:
            self.db.execute("INSERT INTO dispatch VALUES('peer',2,'rpa_I',?,'execute',?,?)",
                            (other['table_name'],json.dumps(dict(req=req)),self.r.t))
        self.job(source='rpa_I',table=other['table_name'],job=other['job_code'],state='RUNNING')
        self.r.work()
        self.r.remote.assert_not_called()
        self.db.execute("UPDATE jobs SET state='AUTO_HELD'")
        self.r.work(301)
        self.assertEqual(self.r.status(),'ready')

    def test_seat_return_wakes_preflight_but_does_not_waive_original_guard(self):
        self.seed()
        other=dict(self.r.x.row,id=65,job_code='separate',table_name='separate',account_id=35)
        self.r.x.observe(other)
        req=dispatch.request(other,'execute','peer',{})
        with self.db:
            self.db.execute("INSERT INTO dispatch VALUES('peer',2,'rpa_E','separate','execute',?,?)",
                            (json.dumps(dict(req=req,guard=True)),self.r.t))
        self.r.work()
        self.r.remote.assert_not_called()
        with self.db:
            self.db.execute("UPDATE dispatch SET machine='tracking:peer'")
            timeout_queue.sync(self.db,self.r.t+7,timeout_queue.work_days(self.r.t+7))
        self.assertIn('rpa_E',timeout_queue.source_due(self.db,self.r.t+7))
        self.r.work(7)
        self.r.remote.assert_not_called()
        self.assertTrue(self.db.execute("SELECT 1 FROM dispatch WHERE id='peer'").fetchone())


class OriginalRead(unittest.TestCase):
    def setUp(self):
        self.r=r=test_timeout_queue.Recovery()
        self.addCleanup(r.doCleanups)
        r.setUp()
        r.seed('rpa_C')

    def timeout(self,name='read_session',**arguments):
        return agent_check.call_timeout('tools/call',dict(name=name,arguments=arguments))

    def test_default_and_submission_stay_at_15_only_matching_old_reads_can_extend(self):
        args=dict(peer='rpa_C',session_id='s')
        self.assertEqual(self.timeout(**args),15)
        p=dict(session='s',receiver='rpa_C',request_id='r',slow_read=True)
        with agent_check.original_probe_read(p,self.r.t+90):
            self.assertEqual(self.timeout(**args),35)
            self.assertEqual(self.timeout('request_status',request_id='r'),35)
            self.assertEqual(self.timeout('list_sessions',peer='rpa_C',cursor='request:v1:r'),35)
            self.assertEqual(self.timeout('request_status',request_id='other'),15)
            self.assertEqual(self.timeout(peer='rpa_D',session_id='s'),15)
            self.assertEqual(self.timeout(peer='rpa_C',session_id='other'),15)
            self.assertEqual(self.timeout('start_session',**args),15)
            self.assertEqual(self.timeout('send_message',**args),15)
            self.assertEqual(agent_check.call_timeout('initialize',{}),15)
        self.assertEqual(self.timeout(**args),15)
        with agent_check.original_probe_read(p,self.r.t+4):
            self.assertEqual(self.timeout(**args),4)
            self.r.now.return_value=self.r.t+4
            with self.assertRaises(TimeoutError):
                self.timeout(**args)

    def test_slow_read_retries_only_the_saved_handle_with_backoff(self):
        waits=[]
        def poll(req,p,save):
            if not p.get('session'):
                p.update(session='s',request_id='r',receiver='rpa_C')
                save(p)
                return
            self.assertEqual((p['session'],p['request_id']),('s','r'))
            waits.append(self.timeout(peer='rpa_C',session_id='s'))
            if len(waits)<3:
                raise TimeoutError('not logged')
            return self.r.answer(req,p,save)
        self.r.remote.side_effect=poll
        with self.assertLogs(level='WARNING') as captured:
            for elapsed in (0,1,2,15,16,17,45,46):
                self.r.work(elapsed)
        self.assertEqual(waits,[15,35,35])
        self.assertEqual(len(captured.output),2)
        self.assertIn('TimeoutError',captured.output[0])
        self.assertNotIn('not logged',captured.output[0])
        self.assertEqual(self.r.status(),'ready')
        self.assertFalse(self.r.db.execute('SELECT 1 FROM dispatch').fetchone())

    def test_submission_timeout_does_not_repeat_submission(self):
        self.r.remote.side_effect=TimeoutError
        with self.assertLogs(level='WARNING'):
            self.r.work()
        self.r.work(23)
        self.r.work(301)
        self.r.remote.assert_called_once()
        self.assertEqual(self.r.status(),'waiting')
