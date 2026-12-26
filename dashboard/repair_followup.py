"""Observe only later evidence for the same source / job / table / account.

A later READY is a useful signal but not proof of an unattended run. Never
attribute a manual rerun to the scheduler. No production writes or new jobs.
"""
import json
import logging
import re
from contextlib import closing
from datetime import datetime, timedelta

import repair_memory as rm
from storage import BEIJING, connect, query
from unknown_watch import ENV
from report_audit import allowed

LEDGER = """SELECT id,period,reported_at,state,reason,rows_count
 FROM data_availability_status FORCE INDEX (uk_job_table_period_account_source)
 WHERE job_code=%s AND table_name=%s AND period BETWEEN %s AND %s AND source_type=%s
 AND account_id <=> %s AND (account_id IS NOT NULL OR account_name <=> %s)
 AND period_type=%s AND reported_at>%s AND reported_at<=%s"""
RUN = """SELECT trigger_type,state,finished_at FROM data_collection_run
 WHERE run_id=%s AND job_code=%s"""
LOG = logging.getLogger(__name__)


def checked(conn,sql,args):
    plan=query(conn,'EXPLAIN '+sql,args)
    if len(plan)==1 and plan[0].get('Extra')=='no matching row in const table':
        return []
    if not plan or any(not r['key'] or r['type'] in ('ALL','index') or (r['rows'] or 0)>5000 for r in plan):
        raise ValueError('未确认限定索引范围')
    return query(conn,sql,args)


def scheduled(conn, row, job):
    # Only an explicit run ID links a ledger record unambiguously to a scheduled run.
    match=re.search(r'(?i)(?:^|[\s;,])run_id=([\w-]{6,80})(?:$|[\s;,])',row['reason'] or '')
    if not match:
        return False
    runs=checked(conn,RUN,(match[1],job))
    if len(runs)!=1:
        return False
    run=runs[0]
    return (str(run['trigger_type']).lower() in ('scheduled','schedule','scheduler','cron','timer')
            and str(run['state']).lower() in ('completed','succeeded','success','successful')
            and run['finished_at'] is not None
            and abs((run['finished_at']-row['reported_at']).total_seconds())<3600)


def observe(db,cases,rows,now):
    sources={ref:c for c in cases if c['level']=='专项' for ref in c['refs']}
    until=datetime.fromtimestamp(now,BEIJING).replace(tzinfo=None)
    window=until-timedelta(days=30)
    scopes={}
    for record in rows:
        c=sources.get(record['ref'])
        if not c or not record.get('gap_id'):
            continue
        raw=db.execute('SELECT payload FROM gap WHERE id=?',(record['gap_id'],)).fetchone()
        if not raw:
            continue
        item=json.loads(raw[0])
        if (item['source_type']!=c['source'] or item['table_name'].split('.')[-1]!=c['table']
                or not allowed(item) or item.get('period_type') not in ('day','month')
                or item.get('account_id') is None and not item.get('account_name')):
            continue
        when=datetime.fromtimestamp(record['time'],BEIJING).replace(tzinfo=None)
        fmt='%Y-%m-%d' if item['period_type']=='day' else '%Y-%m'
        args=(item['job_code'],item['table_name'],(window-timedelta(days=1)).strftime(fmt),
              until.strftime(fmt),c['source'],item.get('account_id'),item.get('account_name'),
              item['period_type'],max(when,window),until)
        scopes[c['case_id'],args]=c
    if not scopes:
        return 0,0
    signals=set()
    deferred=0
    with closing(connect(ENV,readonly=True)) as conn:
        indexes={}
        for tab in ('data_availability_status','data_collection_run'):
            for r in query(conn,'SHOW INDEX FROM '+tab):
                indexes.setdefault((tab,r['Key_name']),[]).append(r['Column_name'])
        if (indexes.get(('data_availability_status','uk_job_table_period_account_source'),[])[:3]
                !=['job_code','table_name','period'] or
                indexes.get(('data_collection_run','uk_run_id'),[])[:1]!=['run_id']):
            raise ValueError('复查索引发生变化')
        for (cid,args),c in scopes.items():
            try:
                for row in checked(conn,LEDGER,args):
                    if row['state'] not in ('READY','EMPTY'):
                        continue
                    if not scheduled(conn,row,args[0]):
                        signals.add((cid,row['id']))
                        continue
                    when=row['reported_at'].replace(tzinfo=BEIJING).timestamp()
                    rm.store('observe',rm.digest('schedule',cid,row['id'],when),
                             dict(case_id=cid,kind='scheduled_ok',evidence='台账与定时作业编号核对一致'),stamp=when)
            except ValueError:
                deferred+=1
    return len(signals),deferred

