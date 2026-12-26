"""Read-only missing-report checks. A missing row has no ledger ID or report date."""
import json
import logging
import os
from collections import defaultdict
from contextlib import closing
from datetime import timedelta

from routes import ROUTES, collection_excluded, moxue_live_retired
from storage import connect, query, get_workers, one
from unknown_watch import RUNTIME, ENV


def key(row):
    return (row['source_type'], row['job_code'], row['table_name'],
            str(row['account_id']) if row['account_id'] is not None else row['account_name'] or '')


def allowed(row):
    if row['source_type'] in ('api','rpa_A') or collection_excluded(row):
        return False
    if row['source_type']=='rpa_I' and row['table_name'].split('.')[-1] in {
            'xhs_pgy_order_detail','xhs_pgy_order_batch','xhs_juguang_account_flow_daily','xhs_juguang_collection_log'}:
        label = str(row.get('account_name')) + str(row['job_code'])
        if any(tag in label.lower() for tag in ('hexi_181','pg003','赫系')):
            return False
    return True


def save(path, data):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False, default=str, indent=2),encoding='utf8')
    os.replace(tmp, path)


def history(conn, today):
    path = RUNTIME/'daily-patterns.json'
    if path.exists():
        data = json.loads(path.read_text(encoding='utf8'))
        if data['date']==str(today):
            return data['items']
    rows=query(conn, """SELECT source_type,job_code,table_name,account_id,account_name,period,reported_at
        FROM data_availability_status FORCE INDEX (idx_period)
        WHERE period BETWEEN %s AND %s AND period_type='day'
        AND source_type NOT IN ('api','rpa_A') AND reported_at IS NOT NULL""",
        (str(today-timedelta(days=7)),str(today-timedelta(days=2))))
    seen=defaultdict(dict)
    for row in rows:
        ts=row['reported_at']
        if allowed(row) and str(ts.date()-timedelta(days=1))==row['period']:
            seen[key(row)][row['period']]=ts.hour*60+ts.minute
    # Patterns are hints only. Never convert one into an UNKNOWN or submit a job.
    items=[[*k,max(days.values())+30] for k,days in seen.items() if len(days)>=5]
    save(path,dict(date=today,items=items))
    return items


def check(conn):
    now=one(conn,'SELECT NOW() AS ts')['ts']
    today=now.date()
    day=today-timedelta(days=1)
    expected={tuple(r[:4]):(r[4],'历史规律待核实') for r in history(conn,today)
              if not moxue_live_retired(dict(source_type=r[0],job_code=r[1],table_name=r[2],account_name=r[3]))}
    workers=get_workers(conn)
    for route in ROUTES.values():
        worker=workers.get(route.source,{})
        settings=worker.get('routes',{}).get(route.task,{})
        since=settings.get('cadence_from') or worker.get('cadence_from')
        if not since or str(since)>str(day) or not worker.get('online'):
            continue
        for account,info in settings.get('accounts',{}).items():
            row=dict(source_type=route.source,table_name=route.table,job_code=route.task,
                     account_id=account,account_name=info.get('name',''))
            if allowed(row):
                expected[key(row)]=(int(settings.get('hour',route.hour))*60,'执行端登记')
    received={key(row) for row in query(conn,"""SELECT source_type,job_code,table_name,account_id,account_name
        FROM data_availability_status FORCE INDEX (idx_period)
        WHERE period=%s AND period_type='day' AND reported_at IS NOT NULL""",(str(day),))}
    running={key(r)[:3] for r in query(conn,"""SELECT source_type,job_code,table_name,account_id,account_name
        FROM availability_backfill_job WHERE period=%s AND active=1""",(str(day),))}
    missing=[]
    for k,(minute,basis) in sorted(expected.items()):
        if k in received or minute>now.hour*60+now.minute:
            continue
        missing.append(dict(source=k[0],job=k[1],table=k[2],account=k[3],basis=basis,
                            due=f'{minute//60:02}:{minute%60:02}',active_scope=k[:3] in running))
    return dict(checked=now,period=day,expected=len(expected),
                configured=sum(v[1]=='执行端登记' for v in expected.values()),missing=missing)


if __name__=='__main__':
    logging.basicConfig(filename=RUNTIME/'report-audit.log',encoding='utf8',level=logging.INFO,
                        format='%(asctime)s %(message)s')
    try:
        with closing(connect(ENV,readonly=True)) as conn:
            data=check(conn)
        save(RUNTIME/'missing-reports.json',data)
        logging.info('Expected %s, missing %s',data['expected'],len(data['missing']))
    except Exception as exc:
        logging.error('Missing report check deferred: %s',type(exc).__name__)
        raise
