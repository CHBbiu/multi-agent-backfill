"""Retain the original J receipt while validating the same isolated candidate."""
import re
from datetime import datetime,timedelta
from pathlib import PureWindowsPath

import tracking_scope

HAITUN='haitun-zhitou-launch-material-two-day'
MATERIALS='haitun_zhitou_short_video_launch_material_two_day_hourly_detail'
DATABASES=('d_root_project_marketing_db','d_root_project_mid_db_brandcreativity',
           'd_root_project_mid_db_financialanalysis')


def exact_label(row,plan):
    """Only this source emits an account name prefixed by the platform label."""
    value=plan.get('account_value')
    return bool(row.get('source_type')=='rpa_J' and row.get('job_code')==HAITUN
        and row.get('table_name')==plan.get('table')==MATERIALS and row.get('period_type')=='day'
        and plan.get('database')=='d_root_project_marketing_db'
        and plan.get('account_column')=='account_name' and plan.get('date_column')=='report_end_date'
        and type(row.get('account_id')) is int and row['account_id']>0
        and isinstance(value,str) and re.fullmatch('[0-9]{11}',value)
        and row.get('account_name') in (value,'海豚智投-'+value)
        and plan.get('business_day',row['period'])==row['period']
        and plan.get('account_id',row['account_id'])==row['account_id'])


def candidate(req,result,row,d):
    if (req.get('source')!='rpa_J' or req.get('phase')!='prepare_repair'
        or req.get('pilot') or req.get('git_repair_required') or not isinstance(result,dict)
        or result.get('ref')!=req.get('ref') or result.get('phase')!='prepare_repair'
        or result.get('status')!='prepared' or result.get('reason') or result.get('reason_code')
        or result.get('started') is not False or result.get('production_unchanged') is not True
        or result.get('production_write',False) is not False or result.get('source_unchanged',True) is not True
        or result.get('prepared_only',True) is not True or tracking_scope.live(result)
        or any(result.get(k) for k in ('run_id','modified_files','inplace_fix','deployment_pending',
                 'rollback_pending','pending_acceptance','change_id','rolled_back'))):
        return None
    if not all(isinstance(result.get(k),dict) for k in ('scope','solution','execution','tests','plan')):
        return None
    execution,scope,plan=result['execution'],result['scope'],result['plan']
    if (type(execution.get('production_writes')) is not int or execution['production_writes']!=0
        or execution.get('deployment') is not False or execution.get('rollback') is not False
        or tracking_scope.live(execution) or scope.get('source')!='rpa_J'
        or scope.get('ledger_id')!=row['id'] or scope.get('business_day')!=row['period']
        or scope.get('account_id')!=row['account_id'] or scope.get('table',row['table_name'])!=row['table_name']
        or scope.get('job_code',row['job_code'])!=row['job_code'] or plan.get('table')!=row['table_name']
        or plan.get('write_mode')!='upsert' or not exact_label(row,plan)):
        return None
    entry=plan.get('entry')
    if not isinstance(entry,str):
        return None
    args=entry.split()
    for flag,value in (('--account',plan['account_value']),('--backfill-day',row['period'])):
        if args.count(flag)!=1 or args[args.index(flag)+1:args.index(flag)+2]!=[value]:
            return None
    if args[:2]!=['main.py',HAITUN]:
        return None
    root=result.get('patch_root')
    if not isinstance(root,str) or PureWindowsPath(root).parent.name!=req['ref']:
        return None
    cause=result['solution'].get('cause')
    if not isinstance(cause,str) or not cause.strip():
        return None
    normalized=dict(result,reason=cause.strip())
    for name in ('failure_case','normal_case','idempotency'):
        proof=result['tests'].get(name)
        if (not isinstance(proof,dict) or type(proof.get('exit_code')) is not int
                or proof['exit_code']!=0 or not d.valid_test_receipt(proof)):
            return None
    return normalized if d.valid_patch(req,normalized) else None


def recovered(previous,req,row,conn,d,attempts):
    """Reuse the same candidate only when the complete original range still verifies."""
    if (not previous.get('preflight_repair') or not previous.get('confirmed_defect')
        or not previous.get('defect_evidence') or previous.get('prepared_for') or previous.get('patch')
        or previous.get('repair_attempts',0)>=2 or attempts>=3
        or (previous.get('source_turn') or {}).get('peer')!='rpa_J_code'):
        return None
    raw=previous.get('result') or {}
    patch=candidate(req,raw,row,d)
    if not patch or not d.plan_ok(conn,row,patch['plan']):
        return None
    return dict(previous,patch=patch,prepared_for=attempts+1,plan=patch['plan'],
                patch_reason_source='result.solution.cause')


def verify_snapshot(conn,row,plan,result,d):
    """The day receipt names one hourly snapshot, never the sum of all hours."""
    proof=result.get('evidence')
    scope=result.get('scope')
    if (not exact_label(row,plan) or not isinstance(proof,dict) or not isinstance(scope,dict)
            or result.get('full_scope_verified') is not True or result.get('terminal') is not True
            or scope.get('source')!='rpa_J' or scope.get('business_day')!=row['period']
            or scope.get('ledger_id')!=row['id'] or scope.get('account_id')!=row['account_id']
            or proof.get('hourly_state')!='READY' or proof.get('after')!='READY'
            or proof.get('process_exited') is not True or tracking_scope.live(result)):
        return False
    n=row['rows_count']
    if (type(n) is not int or n<=0 or any(type(proof.get(k)) is not int or proof[k]!=n
            for k in ('source_rows','rows_count','hourly_rows'))):
        return False
    day=datetime.fromisoformat(row['period'])
    if proof.get('window')!=[(day-timedelta(days=1)).date().isoformat(),row['period']]:
        return False
    try:
        posted=d.report_time(row['reported_at'])
        if d.report_time(proof['reported_at'])!=posted:
            return False
        local=posted.astimezone(d.BEIJING).replace(tzinfo=None) if posted.tzinfo else posted
        end=min(day+timedelta(days=1),local+timedelta(microseconds=1))
    except (TypeError,ValueError,KeyError,AttributeError):
        return False
    if end<=day:
        return False
    # Covering index (account_name,collection_hour,source_row_number). Choose
    # latest as of the source report, never search for a matching row count.
    hour=None
    for database in DATABASES:
        snapshot=d.one(conn,f"""SELECT /*+ MAX_EXECUTION_TIME(4000) */ collection_hour,COUNT(*) n
                FROM `{database}`.`{MATERIALS}`
                WHERE account_name=%s AND collection_hour>=%s AND collection_hour<%s
                GROUP BY collection_hour ORDER BY collection_hour DESC LIMIT 1""",
                (plan['account_value'],day,end))
        if (not snapshot or snapshot.get('n')!=n or not isinstance(snapshot.get('collection_hour'),datetime)
                or not day<=snapshot['collection_hour']<end
                or hour is not None and hour!=snapshot['collection_hour']):
            return False
        hour=snapshot['collection_hour']
    return True
