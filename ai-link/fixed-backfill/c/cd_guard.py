"""Verify C's original controller reservation inside the local production interpreter."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import time

PROD=Path(r'C:\Users\admin\Desktop\D-DataCollector\D-DataCollector')
BJ=timezone(timedelta(hours=8))
LEAD_MESSAGE='已安排执行，等待生产启动证据'


def stamp(v):
    d=datetime.fromisoformat(str(v))
    return d.astimezone(BJ) if d.tzinfo else d.replace(tzinfo=BJ)


def aid(row):
    if row['account_id'] is not None:
        return row['account_id']
    if row['table_name'].split('.')[-1]=='jd_promotion_account_section_daily_data':
        m=re.fullmatch(r'京东投放账户 \[([1-9][0-9]{0,17})\]',row.get('account_name') or '')
        if m:
            return int(m[1])
    return None


def matches(req,job,rows,now):
    if (req.get('source')!='rpa_C' or req['phase']!='execute' or req['period_type']!='day'
        or not 0<req['task_deadline']-now<=5405 or req.get('cd_exception')
        or not 1<=req['i_owner']['ordinary']<=3 or req['i_owner'].get('read_only')):
        return False
    scope=req['scope']
    account=scope['account_id']
    spec={'period_type':'day'}
    if batch:=req.get('range_batch'):
        spec.update(rolling_start=batch['start'],rolling_end=batch['end'])
    if pair:=req.get('paired_batch'):
        spec.update(paired_tables=list(pair['members']))
    if (not job or job['id']!=req['ref'] or job['source_type']!='rpa_C'
            or job['state']!='AUTO_HELD' or job['active']!=1 or job['message']!=LEAD_MESSAGE
            or job.get('worker_id') or job.get('started_at') or json.loads(job['native_spec'])!=spec
            or job['account_id']!=(account if account is not None else -scope['ledger_id'])
            or job['account_name']!=(scope['account_name'] or '') or job['shop_code']!=str(account or '')[:32]
            or job['job_code']!=scope['job_code'] or job['table_name']!=scope['table']
            or str(job['period'])!=scope['business_day']):
        return False
    targets=req['cd_targets']
    index={row['id']:row for row in rows}
    if (dict(scope,baseline_reported=req['baseline_reported']) not in targets
            or len(index)!=len(targets) or set(index)!={t['ledger_id'] for t in targets}):
        return False
    today=datetime.fromtimestamp(now,BJ).date()
    for t in targets:
        r=index[t['ledger_id']]
        rpt=stamp(r['reported_at'])
        if (r['state']!='UNKNOWN' or r['source_type']!='rpa_C'
                or r['period_type']!='day' or str(r['period'])!=t['business_day']
                or r['table_name']!=t['table'] or r['job_code']!=t['job_code']
                or aid(r)!=t['account_id'] or r['account_name']!=t['account_name']
                or rpt!=stamp(t['baseline_reported']) or rpt.timestamp()>now
                or (today-rpt.date()).days not in (0,1) or rpt.date().isoformat()!=req['automatic_report_day']
                or (r['id']==scope['ledger_id'] and str(r.get('reason') or '')[:350]!=req.get('reason',''))):
            return False
    return True


def admitted(req):
    if os.environ.get('COMPUTERNAME')!='DESKTOP-HILFQI0':
        return False
    try:
        import pymysql
        import yaml
        cfg=yaml.safe_load((PROD/'config/config.yaml').read_text('utf-8'))['prod']['new_brand_d_project_mysql']
        ids=tuple(t['ledger_id'] for t in req['cd_targets'])
        with pymysql.connect(host=cfg['host'],port=int(cfg['port']),user=cfg['user'],password=cfg['password'],
                       connect_timeout=5,read_timeout=10,write_timeout=10,charset='utf8mb4',
                       cursorclass=pymysql.cursors.DictCursor) as conn,conn.cursor() as cur:
            cur.execute('START TRANSACTION READ ONLY')
            cur.execute("""SELECT id,source_type,job_code,table_name,account_id,account_name,shop_code,
                        period,state,active,native_spec,worker_id,started_at,message
                        FROM d_root_project_task_db.availability_backfill_job WHERE id=%s""",(req['ref'],))
            job=cur.fetchone()
            cur.execute("""SELECT id,source_type,job_code,table_name,account_id,account_name,
                         period_type,period,state,reported_at,reason
                         FROM d_root_project_task_db.data_availability_status WHERE id IN %s""",(ids,))
            return matches(req,job,cur.fetchall(),time.time())
    except Exception:
        return False
