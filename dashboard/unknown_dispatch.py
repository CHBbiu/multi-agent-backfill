"""Resource-aware source dispatch, durable receipts and Feishu outbox."""
from __future__ import annotations

import json
import argparse
import uu_fallback
import logging
import msvcrt
import re
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from pathlib import Path, PurePosixPath, PureWindowsPath
from uuid import uuid4

from pymysql.err import MySQLError

from storage import BEIJING, JOB_TABLE, LEDGER_COLUMNS, classify, clean_reason, connect, one, query
from unknown_watch import (COOLDOWN, CURRENT_INTAKE, ENV, GRACE, ROOT, RUNTIME, TABLE, identity, indexed_alive,
                           in_current_intake, intake_arguments, observe_indexed, open_state, report_time, reported_today)
from unknown_agent import (
    api_workdir, config, git_repair_enabled, local_poll, local_result, local_root, local_runner_stopped, local_timeout, owner_turn,
    remote_failure, remote_poll, request, uses_i_login_repair, uses_taobao_receiver,
    TransportSizeError, heat_wave_verification,
)
from agent_check import AgentError
from i_production import (JUGUANG_AGREEMENT_POLICY, PEER as I_PEER, PROTOCOL as I_PROTOCOL,
                          SOURCE as I_SOURCE, ledger_account_key)
from native_backfill import NativeError, validate_plan
from storage import TARGET_DB, get_worker, overlapping_backfill, queue_admission, today
from storage import release_auto_hold as release
from routes import C_JD_ADS, collection_excluded, ledger_account_id, route_for
from solution_memory import flush_outbox
import repair_dispatch
from unknown_watch import observe
from unknown_watch import WORK_INTAKE, work_days
import wis_vn_profile_recovery as wis_vn_profile
from unknown_notice import build_message, notice_history, attempt_label
from repair_policy import repair_deferred, DEFERRED_REASON
import repair_transition
from repair_transition import confirmed_code_defect, repairable_preflight
from receipt_plan import normalize_plan
import receipt_backfills as receipts
import i_local_repair
import h_owner
import h_accounts
import h_result
import shopee_batch
import d_batch
import cd_direct
import cd_handoff
import range_batch
import paired_batch
import withdrawn_intake
import shared_fix
from execution_counts import classify_activity
import h_dispatch_slots as h_slots
import cg_slots
import c_owner
import i_owner
import i_runs
import executor_policy
import executor_watch
import task_budget
import hold_reconcile
import tracking_scope
import timeout_queue
import observation_gate
import window_review
import j_uu
import j_prepared
import i_result
import i_watchdog
import i_dispatch_slots as i_slots
import i_batch_verification
from dispatch_runtime import ResultNotifications, poll_flights, IndependentChecks, schedule_sources


@contextmanager
def service_lock(path):
    with open(path,'a+b') as handle:
        handle.seek(0)
        msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
        try:
            yield
        finally:
            handle.seek(0)
            msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)


def latest(conn, gap):
    return one(conn,f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s',(gap['ledger'],))


def still_unknown(row,gap):
    return bool(row and row['state']=='UNKNOWN' and not collection_excluded(row)
                and identity(row)==gap['identity'])


def reservation_dates(row):
    """Convert the queue's DATE only. Keep the ledger period intact for the source."""
    period=str(row['period'])
    if re.fullmatch(r'\d{4}-W\d\d',period):
        monday=datetime.fromisocalendar(int(period[:4]),int(period[-2:]),1).date()
        return monday.isoformat(),dict(start=monday.isoformat(),end=(monday+timedelta(days=6)).isoformat())
    if re.fullmatch(r'\d{4}-\d\d',period):
        period+='-01'
    if not re.fullmatch(r'\d{4}-\d\d-\d\d',period):
        raise ValueError('unsupported business period')
    return datetime.fromisoformat(period).date().isoformat(),None


def held(conn, gap, row, job, phase='check', *, i_peer=None, h_peer=None, h_peers=(), rolling=None, tracking=(), paired=()):
    """Use the existing production backfill queue as the cross-process reservation."""
    period,week=reservation_dates(row)
    if week:
        rolling=week
    with queue_admission(conn):
        if one(conn,f'SELECT id FROM {JOB_TABLE} WHERE id=%s AND active=1',(job,)):
            return True
        if any(overlapping_backfill(conn,row['source_type'],table,period if week else row['period'],
                                candidate=dict(row,phase=phase,table_name=table),
                                **({'rolling':rolling} if rolling else {}),
                                **({'tracking':tracking} if tracking else {}),
                                **({'h_peers': h_peers} if h_peers else {'i_peer': i_peer} if i_peer
                                   else {'h_peer':h_peer} if h_peer else {}))
               for table in (paired or (row['table_name'],))):
            return False
        account = ledger_account_id(row)
        message = {'check': '正在核查原采集入口', 'prepare_repair': '来源 Agent 正在准备定向修复',
                   'execute': '已安排执行，等待生产启动证据',
                   'repair': '已安排修复版执行，等待生产启动证据',
                   wis_vn_profile.PHASE: '正在核查 D 机 WIS.VN 共用紫鸟档案'}[phase]
        with conn.cursor() as cur:
            cur.execute(f"""INSERT INTO {JOB_TABLE}
                (id,source_type,job_code,table_name,period,account_id,account_name,shop_code,
                 state,active,created_at,update_at,message,native_spec) VALUES
                (%s,%s,%s,%s,%s,%s,%s,%s,'AUTO_HELD',1,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3),%s,%s)""",
                (job,row['source_type'],row['job_code'],row['table_name'],period,
                 account if account is not None else -row['id'],row['account_name'] or '',
                 str(account or '')[:32],message,json.dumps({'period_type':row['period_type'],
                     **({'ledger_period':row['period']} if week else {}),
                     **({'paired_tables':list(paired)} if paired else {}),
                     **({'rolling_start':rolling['start'],'rolling_end':rolling['end']} if rolling else {})})))
    return True


def record_admission_event(db, gap_id, stage, *, ref='', attempt=None, outcome='',
                           reason_code='', blocker_ref='', evidence=None, next_probe=None,
                           created=None):
    """Append one idempotent control-plane event for a backfill admission.

    ``dispatch`` remains the live reservation. This table is deliberately append-only
    so deleting a completed reservation can never erase the fact that it was admitted.
    The unique key is gap/ref/attempt/stage. A repeated write for the same
    lifecycle event is ignored, so retrying a dispatcher cycle cannot duplicate
    a start or terminal transition. The first evidence for that event is kept.
    """
    if attempt is None:
        row = db.execute('SELECT attempts FROM gap WHERE id=?', (gap_id,)).fetchone()
        attempt = int(row[0]) if row else 0
    if evidence is None:
        evidence = {}
    if not isinstance(evidence, str):
        evidence = json.dumps(evidence, ensure_ascii=False, default=str)
    db.execute('''INSERT OR IGNORE INTO admission_event
        (gap_id,ref,attempt,stage,outcome,reason_code,blocker_ref,evidence,next_probe,created)
        VALUES(?,?,?,?,?,?,?,?,?,?)''',
        (gap_id, ref or '', int(attempt), stage, outcome or '', reason_code or '',
         blocker_ref or '', evidence, next_probe, created if created is not None else time.time()))
    if stage in {'blocked', 'queued', 'scheduler_fault'}:
        current = db.execute('SELECT state,blocker_code,next_probe FROM gap WHERE id=?',
                             (gap_id,)).fetchone()
        # A late poll can still emit a stale blocker after the flight has
        # reached a terminal state.  Keep the audit event, but do not put a
        # live blocker back on a closed, recovered, or timed-out gap.
        if current and current['state'] not in {'closed', 'recovered', 'timed_out'}:
            # A duplicate lifecycle callback can carry no retry time.  Never
            # erase a durable queue deadline in that case.  The terminal
            # stages below are the only transitions allowed to clear it.
            if next_probe is None:
                next_probe = current['next_probe']
                if next_probe is None and str(current['blocker_code'] or '').startswith('queued_'):
                    # Recover the deadline from the immutable queue event if
                    # another legacy callback already cleared the projection.
                    queued = db.execute(
                        """SELECT next_probe FROM admission_event
                           WHERE gap_id=? AND stage='queued' AND next_probe IS NOT NULL
                           ORDER BY created DESC,id DESC LIMIT 1""", (gap_id,)
                    ).fetchone()
                    if queued:
                        next_probe = queued[0]
            db.execute('UPDATE gap SET blocker_code=?,next_probe=? WHERE id=?',
                       (reason_code or outcome or stage, next_probe, gap_id))
    elif stage == 'admission_attempt':
        # Keep a prior durable queue deadline while the candidate is being
        # rechecked.  Clearing it here made a blocked H/C gap look untracked
        # when the next cycle stopped before it could append the next queue
        # event.  A successful reservation still clears both fields below.
        current = db.execute('SELECT blocker_code,next_probe FROM gap WHERE id=?',
                             (gap_id,)).fetchone()
        if current and current['blocker_code']:
            if current['next_probe'] is None and str(current['blocker_code']).startswith('queued_'):
                queued = db.execute(
                    """SELECT next_probe FROM admission_event
                       WHERE gap_id=? AND stage='queued' AND next_probe IS NOT NULL
                       ORDER BY created DESC,id DESC LIMIT 1""", (gap_id,)
                ).fetchone()
                if queued:
                    db.execute('UPDATE gap SET next_probe=? WHERE id=?', (queued[0], gap_id))
        else:
            db.execute("UPDATE gap SET next_probe=NULL WHERE id=?", (gap_id,))
    elif stage in {'dispatch_created', 'started', 'terminal', 'released'}:
        db.execute("UPDATE gap SET blocker_code='',next_probe=NULL WHERE id=?", (gap_id,))


def _active_ref(db, gap_id):
    row = db.execute('SELECT id FROM dispatch WHERE gap_id=? ORDER BY created DESC LIMIT 1',
                     (gap_id,)).fetchone()
    return row[0] if row else ''


def record_scheduler_faults(db, reason_code, detail='', *, now=None):
    """Persist a dispatcher outage without turning it into a business result."""
    now = time.time() if now is None else now
    rows = db.execute("""SELECT id,source,tbl,due FROM gap
        WHERE state IN ('waiting','pending_probe') AND due<=?
        ORDER BY due,id LIMIT 90""", (now,)).fetchall()
    for gap in rows:
        record_admission_event(
            db, gap['id'], 'scheduler_fault', outcome='deferred',
            reason_code=reason_code, blocker_ref='dispatcher',
            evidence={'source': gap['source'], 'table': gap['tbl'], 'detail': detail},
            next_probe=now + COOLDOWN)


def record_receipt_events(db, gap, ref, receipt):
    """Translate durable receipt fields into idempotent admission events."""
    if receipt.get('submission_started') is True:
        record_admission_event(db, gap['id'], 'delivery_sent', ref=ref,
                               outcome='submission_started',
                               evidence={'submission_started': True})
    if receipt.get('request_id') or receipt.get('session') or receipt.get('accepted') is True:
        record_admission_event(db, gap['id'], 'accepted', ref=ref,
                               outcome='accepted', evidence={key: receipt.get(key)
                               for key in ('request_id', 'session', 'accepted') if receipt.get(key)})
    result = receipt.get('result')
    # I's project receiver may keep the real source run in one terminal
    # ``backfill_runs`` item while omitting the top-level id. Normalize the
    # same result used by finalization before recording the admission event so
    # the durable lifecycle shows the real run id as well.
    if isinstance(result, dict) and (receipt.get('req') or {}).get('source') == I_SOURCE:
        result = i_result.normalize(result)
    if not isinstance(result, dict):
        return
    if result.get('started') is True and result.get('run_id'):
        record_admission_event(db, gap['id'], 'started', ref=ref,
                               outcome='started', evidence={'run_id': result.get('run_id'),
                                                            'source': result.get('source_type')})
    elif result.get('started') is False:
        reason_code = str(result.get('reason_code') or result.get('access_failure')
                          or result.get('reason') or 'started_false')
        record_admission_event(db, gap['id'], 'no_start', ref=ref,
                               outcome='no_start', reason_code=reason_code,
                               evidence={'status': result.get('status'),
                                         'confirmed_not_started': result.get('confirmed_not_started') is True})


def change(db,gap,state,reason='',delay=0):
    cleaned = clean_reason(reason)
    db.execute("UPDATE gap SET state=?,detail=?,due=? WHERE id=? AND state NOT IN ('recovered','closed')",
               (state,cleaned,time.time()+delay,gap['id']))
    if state == 'assigned':
        record_admission_event(db, gap['id'], 'dispatch_created', ref=_active_ref(db, gap['id']),
                               outcome='assigned', evidence={'state': state})
    elif state in {'blocked', 'waiting', 'uncertain'}:
        record_admission_event(db, gap['id'], 'blocked', ref=_active_ref(db, gap['id']),
                               outcome=state, reason_code=state,
                               evidence={'reason': cleaned, 'delay': delay},
                               next_probe=time.time()+delay if delay else None)
    elif state in {'closed', 'recovered', 'timed_out'}:
        record_admission_event(db, gap['id'], 'terminal', ref=_active_ref(db, gap['id']),
                               outcome=state, evidence={'reason': cleaned})


API_SCOPE_COLUMNS = {
    'order.wechat-funds.daily.v1': ('wechat_funds_flow', 'shop_id', 'bookkeeping_time'),
    'order.financial-bills.daily.v1': ('pdd_fund_bill', 'mall_id', 'bill_date'),
}


LEDGER_ALIAS = re.compile(r'\s*(.*?)\s*\[([^\[\]]+)\]\s*\Z')


def account_names(row):
    """Names the ledger uses for one account: full text and its bracketed alias.

    C-machine rows often keep the production alias as ``显示名 [pdd_moxue_official]``
    while the source reports only the display name. Both parts name the same account.
    """
    name = row.get('account_name')
    if not isinstance(name, str):
        return set()
    names = {name.strip()}
    match = LEDGER_ALIAS.fullmatch(name)
    if match:
        names.update({match.group(1).strip(), match.group(2).strip()})
    return {item for item in names if item}


def account_matches(conn, row, plan, route, api_job):
    if j_prepared.exact_label(row,plan):
        return True
    if row.get('source_type')=='rpa_J' and j_uu.mapping(row,plan):
        return True
    account_id = ledger_account_id(row)
    value = plan['account_value']
    column = plan['account_column']
    if type(value) not in (str, int) or str(value).strip() == '':
        return False
    if h_accounts.ks_scope(row):
        return column=='agent_id' and h_accounts.matches_ks(row,value)
    if route == h_accounts.VIP:
        settings=get_worker(conn,route.source)['routes'].get(route.task,{})
        target=settings.get('accounts',{}).get(str(account_id),{}).get('target')
        return column=='advertiser_id' and bool(target) and str(value)==str(target)
    if route_for(row) == C_JD_ADS:
        # Only the JD advertising table keys accounts by advertiser number.
        return type(account_id) is int and account_id > 0 and str(value) == str(account_id)
    if api_job == 'order.wechat-funds.daily.v1':
        if account_id is None:
            return False
        stores = query(conn, '''SELECT source_platform_id FROM platform_store_config
            WHERE platform_name=%s AND mall_id=%s''', ('WECHAT', account_id))
        return (len(stores) == 1 and stores[0]['source_platform_id'] is not None
                and str(value) == str(stores[0]['source_platform_id']))
    if api_job in API_SCOPE_COLUMNS or column == 'account_id':
        return account_id is not None and str(value) == str(account_id)
    if route and account_id is not None and column != 'rpa_account_name':
        settings = get_worker(conn, route.source)['routes'].get(route.task, {})
        shop = settings.get('accounts', {}).get(str(account_id), {}).get('shop')
        if shop is not None:
            return str(value) == str(shop)
    if row['source_type'] == I_SOURCE:
        if ledger_account_key(row['job_code'], row.get('account_name'), account_id) == (column, str(value)):
            return True
    known = {str(key) for key in (account_id, row.get('account_name')) if key is not None}
    return str(value) in known | account_names(row)


def plan_ok(conn,row,plan,*,receipt_scope=None,verification_only=False):
    plan, errors = normalize_plan(plan)
    if errors:
        return False
    if not isinstance(plan,dict) or not isinstance(plan.get('table'),str):
        return False
    if verification_only and any(key in plan and plan[key] != row.get(field) for key,field in (
            ('business_day','period'),('ledger_id','id'),('job_code','job_code'),('source_type','source_type'))):
        return False
    names = [plan.get(k) for k in ('database','table','account_column','date_column')]
    database,table,account,day=names
    dedicated_route = {
        ('voyage:tiktok_us_orders', 'ttus_wis_shop_order_record'): -3,
        ('voyage:tiktok_vn_orders', 'ttvn_wis_shop_order_record'): -2,
    }.get((row['job_code'], table))
    dedicated_store = (
        (row['source_type'],row.get('period_type')) == ('rpa_D','day')
        and dedicated_route is not None
        and row['account_id'] == dedicated_route and plan.get('account_value') == dedicated_route
        and plan.get('business_day', row['period']) == row['period'] and 'account_column' in plan
        and tuple(names) == ('d_root_project_voyager_db',table,None,'created_time')
    )
    identifiers = (database, table, day) if dedicated_store else names
    if not all(isinstance(n,str) and re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]{0,63}',n) for n in identifiers):
        return False
    if not database.startswith('d_root_project_') or row['table_name'] not in {table,database+'.'+table}:
        return False
    if 'account_value' not in plan or (not verification_only and (not plan.get('entry') or not plan.get('locking'))):
        return False
    route = route_for({**row, 'table_name': table})
    api_job = row['job_code'].split('@', 1)[0] if row['source_type'] == 'api' else None
    tiktok_creator = (row['source_type'], row['job_code']) == ('rpa_D', 'five_rpa:tiktok_creator')
    tiktok_shop_id = tiktok_creator and plan.get('account_column') == 'shop_id'
    wis_vn = wis_vn_profile.profile_scope(row)
    if wis_vn:
        valid_accounts = {'shop_id': str(wis_vn_profile.SHOP_ID), 'shop_name': wis_vn_profile.PROFILE}
        if (str(plan['account_value']) != valid_accounts.get(account)
                or plan.get('business_day', row['period']) != row['period']):
            return False
        expected = ('d_root_project_voyager_db', row['table_name'], account, wis_vn_profile.DATE_COLUMNS[row['table_name']])
    elif route:
        expected = (route.database, route.table, route.detail_account, route.detail_date)
    elif api_job in API_SCOPE_COLUMNS:
        expected = (TARGET_DB, *API_SCOPE_COLUMNS[api_job])
    elif dedicated_store:
        expected = tuple(names)
    elif tiktok_creator:
        # The same table name also exists in the finance mirror; production writes to voyager.
        # The owner may scope by shop name or by the numeric platform shop id.
        expected = ('d_root_project_voyager_db', 'tiktok_shop_creator_order_detail_daily',
                    'shop_id' if tiktok_shop_id else 'shop_name', 'order_local_date')
    elif (row['source_type'], row['job_code']) == ('rpa_H', 'taobao-affiliate-order-daily'):
        expected = (TARGET_DB, 'taobao_affiliate_order_detail', 'shop_name', 'query_end_date')
    elif j_prepared.exact_label(row,plan):
        # J's collector config names Marketing as the source. Both mid-database
        # tables are distribution targets and cannot validate the source job.
        expected = ('d_root_project_marketing_db',j_prepared.MATERIALS,'account_name','report_end_date')
    else:
        expected = None
    if expected is not None and tuple(names) != expected:
        return False
    if expected is None and '.' not in row['table_name']:
        candidates = query(conn, '''SELECT TABLE_SCHEMA AS schema_name FROM information_schema.tables
            WHERE TABLE_NAME=%s AND TABLE_TYPE='BASE TABLE' ''', (table,))
        schemas = {item['schema_name'] for item in candidates if item['schema_name'].startswith('d_root_project_')}
        if schemas != {database}:
            return False
    if row.get('source_type') == I_SOURCE and plan.get('protocol') == I_PROTOCOL:
        try:
            validate_plan(plan, row, today())
        except NativeError:
            return False
    elif tiktok_shop_id:
        if not re.fullmatch(r'-?\d{1,20}', str(plan.get('account_value'))):
            return False
    elif (verification_only and row['source_type']==I_SOURCE
          and row['job_code']=='qianniu-expense-daily-summary' and table in {
              'qianniu_logistics_daily_summary','qianniu_expense_daily_summary',
              'qianniu_marketing_daily_summary','qianniu_settlement_daily_summary'}):
        # The ledger label includes a shop ID and the exact name stored in the source table.
        shop = re.fullmatch(r'店铺｜千牛 ([A-Za-z0-9_-]+) / shop_name=([^/\r\n]+)',row.get('account_name') or '')
        if (not shop or database!='d_root_project_mid_db_financialanalysis'
                or (account,plan['account_value'],day)!=('shop_name',shop[2],'stat_date')
                or plan.get('shop_id',shop[1])!=shop[1]
                or str(plan.get('account_id',row['account_id']))!=str(row['account_id'])):
            return False
    elif receipt_scope is not None:
        if ((account,plan['account_value'],day) != receipt_scope[:3] or database != TARGET_DB
                or table != row['table_name'] or receipt_scope != i_batch_verification.realtime_scope(row)):
            return False
    elif not (dedicated_store or wis_vn) and not account_matches(conn, row, plan, route, api_job):
        return False
    if dedicated_store:
        return bool(one(conn, """SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA=%s
            AND TABLE_NAME=%s AND COLUMN_NAME=%s AND DATA_TYPE='datetime'""", (database,table,day)))
    cols=query(conn,"""SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA=%s
        AND TABLE_NAME=%s AND COLUMN_NAME IN (%s,%s)""",tuple(names))
    return len(cols)==2


def verify(conn,row,plan,result):
    plan, errors = normalize_plan(plan)
    if errors:
        return False
    if not row:
        return False
    status,partial=classify(row)
    if partial or status not in {'success','empty'}:
        return False
    if result.get('status') == 'audited' and (scope := i_batch_verification.realtime_scope(row)):
        return (plan_ok(conn,row,plan,receipt_scope=scope)
                and i_batch_verification.check_realtime(conn,row,plan,result))
    if not plan_ok(conn,row,plan,verification_only=row['source_type'] in ('rpa_H', I_SOURCE)):
        return False
    if j_prepared.exact_label(row,plan):
        return status=='success' and j_prepared.verify_snapshot(conn,row,plan,result,sys.modules[__name__])
    batch_check = i_batch_verification.check(conn, row, plan, result)
    if batch_check is not None:
        return batch_check
    start=datetime.fromisoformat(row['period']+'-01' if len(row['period'])==7 else row['period'])
    end=((start.replace(day=28)+timedelta(days=4)).replace(day=1)
         if len(row['period'])==7 else start+timedelta(days=1))
    where = f"`{plan['date_column']}` >= %s AND `{plan['date_column']}` < %s"
    args = (start.date(),end.date())
    if plan['account_column'] is not None:
        where = f"`{plan['account_column']}`=%s AND {where}"
        args = (plan['account_value'],*args)
    taobao_attribution = ((row['source_type'], row['job_code'], plan['table']) ==
                          ('rpa_H', 'taobao-affiliate-order-daily', 'taobao_affiliate_order_detail'))
    columns = 'COUNT(*) n'
    if taobao_attribution:
        columns += (", COUNT(CASE WHEN attribution_status='classified' "
                    "AND attribution_source IN ('达播','非达播') THEN 1 END) classified")
    counts = one(conn,f"""SELECT /*+ MAX_EXECUTION_TIME(4000) */ {columns}
        FROM `{plan['database']}`.`{plan['table']}` WHERE {where}""",args)
    n = counts['n']
    if taobao_attribution and counts['classified'] != n:
        return False
    if status=='empty':
        return n==0 and row['rows_count'] in (0,None)
    return n>0 and n==row['rows_count'] and result.get('full_scope_verified') is True


def valid_test_receipt(value):
    """Accept an explicit pass, never merely a nonempty test description."""
    if isinstance(value, dict):
        if not isinstance(value.get('command'), str) or not value['command'].strip():
            return False
        if 'exit_code' in value and (type(value['exit_code']) is not int or value['exit_code'] != 0):
            return False
        value = value.get('result')
    return isinstance(value, str) and bool(re.fullmatch(
        r'(?:pass(?:ed)?|ok|success|通过|全部通过)(?:\s*[:：].+)?', value.strip(), re.I))


def plan_errors(plan):
    plan, errors = normalize_plan(plan)
    if errors:
        return errors
    errors = {}
    if not isinstance(plan,dict):
        return {'plan':'需要结构化对象'}
    for field in ('database','table','account_column','date_column'):
        value=plan.get(field)
        if field not in plan:
            errors[field]='回执缺少此字段'
            continue
        if field=='account_column' and value is None:
            continue  # Only plan_ok may allow a dedicated-store mapping.
        if not isinstance(value,str) or not re.fullmatch('[A-Za-z_][A-Za-z_0-9]{0,63}',value):
            errors[field]='只填写真实库表列名，解释放 reason；不得自动猜测或截断字段'
    return errors or {'scope':'原库表、账号、日期或入口映射未通过校验，请按原生产代码核实'}


def resume_executor(db, source, failed_at, evidence):
    """An operator/health probe resumes only the failure generation it actually verified."""
    if not has_audit_evidence(evidence):
        return 0
    with db:
        health=db.execute('SELECT * FROM executor_health WHERE source=? AND failed_at=?',(source,failed_at)).fetchone()
        if not health:
            return 0
        changed=db.execute("""UPDATE gap SET state='waiting',due=?,notified=NULL,
            detail='执行器已核验恢复，等待原范围重新核查' WHERE source=? AND state='blocked'
            AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.gap_id=gap.id)
            AND EXISTS(SELECT 1 FROM history h WHERE h.gap_id=gap.id
                AND h.id=(SELECT h2.id FROM history h2 WHERE h2.gap_id=gap.id ORDER BY h2.ended DESC,h2.rowid DESC LIMIT 1)
                AND json_extract(h.evidence,'$.result.failure_kind')=?)""",
            (time.time()+COOLDOWN,source,health['failure_kind'])).rowcount
        db.execute('UPDATE executor_health SET until_at=0,evidence=? WHERE source=?',
                   (json.dumps(evidence,ensure_ascii=False),source))
        return changed


def valid_inplace(result):
    files, manifest, tests = (result.get(k) for k in ('modified_files','file_manifest','tests'))
    if (result.get('inplace_fix') is not True or not result.get('backup_root')
            or not isinstance(files,list) or not files
            or not all(isinstance(f,str) and f for f in files) or len(set(files)) != len(files)
            or not isinstance(manifest,dict) or set(manifest) != set(files)
            or not isinstance(tests,dict) or not all(valid_test_receipt(tests.get(k))
                 for k in ('failure_case','normal_case','idempotency'))):
        return False
    return all(isinstance(m,dict) and all(isinstance(m.get(k),str) and re.fullmatch('[a-f0-9]{64}',m[k])
                for k in ('before_sha256','after_sha256')) for m in manifest.values())


def restored_inplace(previous, result):
    manifest = previous.get('file_manifest') or result.get('file_manifest')
    restored = result.get('restored_sha256')
    declared=[]
    for receipt in (previous,result):
        files=receipt.get('modified_files',[])
        if not isinstance(files,list) or not all(isinstance(f,str) and f for f in files):
            return False
        declared.extend(files)
    return (result.get('restore_verified') is True and isinstance(manifest,dict) and bool(manifest)
            and bool(declared) and set(declared)==set(manifest)
            and isinstance(restored,dict) and set(restored) == set(manifest)
            and all(isinstance(m,dict) and re.fullmatch('[a-f0-9]{64}', str(m.get('before_sha256','')))
                    and restored[f] == m['before_sha256'] for f,m in manifest.items()))


def isolated_k_audit(req, result):
    """Older K previews listed patch files as modified. Require proof for every production file."""
    previous = req['previous']
    prep = result.get('prepare_repair')
    files = result.get('files')
    paths = previous.get('modified_files')
    if not (req['source']=='rpa_K' and req['phase']=='prepare_repair' and previous.get('inplace_fix')
            and not previous.get('file_manifest') and not previous.get('backup_root')
            and result.get('phase')=='audit' and result.get('source')==req['source']
            and result.get('scope')==req['scope'] and result.get('original_ref')==req['ref']
            and result.get('confirmed_not_started') is True and result.get('started') is False
            and not result.get('run_id') and result.get('same_scope_running') is False
            and result.get('production_modified') is False and result.get('read_only') is True
            and isinstance(prep,dict) and prep.get('scope')=='preparation_only'
            and prep.get('production_started') is False and prep.get('production_backfill_run') is False
            and isinstance(files,list) and isinstance(paths,list) and paths):
        return False
    root = PureWindowsPath(r'D:\project\d_project_rpa')
    patch = PureWindowsPath(r'D:\rpa-repairs') / req['ref'] / 'patch'
    expected = {PureWindowsPath(path) for path in paths if isinstance(path,str)}
    if len(expected)!=len(paths) or any(p.anchor or '..' in p.parts or not p.parts for p in expected):
        return False
    seen, isolated = set(), set()
    for item in files:
        if not isinstance(item,dict) or not isinstance(item.get('path'),str):
            return False
        path = PureWindowsPath(item['path'])
        if '..' in path.parts:
            return False
        if path.is_relative_to(root):
            digest = item.get('sha256')
            if (item.get('changed') is not False or not isinstance(digest,str)
                    or not re.fullmatch('[a-fA-F0-9]{64}',digest) or digest!=item.get('before_sha256')):
                return False
            seen.add(path.relative_to(root))
        elif path.is_relative_to(patch) and item.get('committed') is True:
            isolated.add(path.relative_to(patch))
    return seen == isolated == expected


def valid_patch(req,result):
    if i_local_repair.active(req):
        if not i_local_repair.prepared(req,result):
            return False
    elif req.get("git_repair_required"):
        from git_repair_contract import valid_prepared
        if not valid_prepared(result):
            return False
    shas=[result.get(k,'') for k in ('base','revision')]
    if not all(isinstance(s,str) and re.fullmatch('[0-9a-f]{40}',s) for s in shas) or shas[0]==shas[1]:
        return False
    tests=result.get('tests')
    files=result.get('files')
    if not isinstance(files,list) or not files or not isinstance(tests,dict) or not result.get('reason'):
        return False
    if not all(valid_test_receipt(tests.get(k)) for k in ('failure_case','normal_case','idempotency')):
        return False
    for name in files:
        if not isinstance(name,str):
            return False
        path=PurePosixPath(name)
        if (path.is_absolute() or '..' in path.parts or '\\' in name or ':' in name
                or path.suffix not in {'.py','.ts','.js','.go','.cs','.java'}
                or any(p.lower() in {'.git','deploy','migrations','config','common','shared','scheduler'} for p in path.parts)):
            return False
    if i_local_repair.active(req):
        return True  # Already bound to this I-machine case's exact repository.
    if req['source']!='api':
        root = result.get('patch_root')
        if not isinstance(root, str):
            return False
        # Remote agents may name the working folder after their own job id, but it
        # must still be an absolute <32-hex>/patch directory.
        return any(folder.is_absolute() and '..' not in folder.parts
                   and len(folder.parts) >= 2 and folder.parts[-1] == 'patch'
                   and re.fullmatch('[0-9a-f]{32}', folder.parts[-2])
                   for folder in (PurePosixPath(root), PureWindowsPath(root)))
    if not result.get('patch_root'):
        return False
    patch=Path(result['patch_root']).resolve()
    allowed=(api_workdir(config(),'prepare_repair',req['ref'])/'patch',
             RUNTIME/'jobs'/req['ref']/'patch')
    if patch not in allowed:
        return False
    def git(*args):
        ret=subprocess.run(['git','-C',str(patch),*args],capture_output=True,encoding='utf-8',errors='replace')
        return ret.stdout.strip() if ret.returncode==0 else None
    changes=git('-c','core.quotepath=false','diff','--name-only',*shas)
    owner=local_root({'table_name':req['scope']['table']},config())
    base=subprocess.run(['git','-C',owner,'rev-parse','HEAD'],capture_output=True,text=True)
    return (base.returncode==0 and base.stdout.strip()==shas[0] and git('rev-parse','HEAD')==shas[1]
            and git('status','--porcelain')=='' and changes and set(changes.splitlines())==set(files))


def defect_signature(row,proof):
    return json.dumps([row['source_type'],row['job_code'],row['table_name'],proof],
                      ensure_ascii=False,sort_keys=True)


INDEXED_GAP=' AND g.id IN (SELECT gap_id FROM indexed_gap)'
TODAY_GAP=" AND substr(json_extract(g.payload,'$.reported_at'),1,10)=?"
READY_DELIVERY = "EXISTS(SELECT 1 FROM delivery_followup f WHERE f.gap_id=g.id AND f.status='ready')"
AUDITABLE_GAP = "g.state IN ('waiting','recovered','review','closed','uncertain','blocked')"
UNRESOLVED_DELIVERY = """EXISTS(SELECT 1 FROM dispatch_delivery n JOIN gap original ON original.id=n.gap_id
    LEFT JOIN delivery_followup f ON f.gap_id=n.gap_id
    WHERE original.ledger=g.ledger AND COALESCE(f.status,'tracking')!='cleared')"""
LOCAL_RECEIPT_GRACE = 60
REMOTE_RETRY_INTERVAL = 1800
VERIFICATION_GRACE = 300
SAFE_PHASE_RETRIES = 2
BLOCKED_RETRY_INTERVAL = 1800
STALL_ALERT = 3 * 3600


def remote_timeout(phase):
    # A check may now run the production entry, so it gets the execution budget.
    return 300 if phase in {'audit', 'delivery_audit'} else task_budget.LIMIT


def accepted_audit(receipt):
    return bool(receipt.get('request_id') or receipt.get('session') or receipt.get('accepted') is True)


def audit_due_at(req, receipt, now):
    """Accelerate reads of an accepted inquiry, never a new submission."""
    due = receipt.get('next_audit', 0)
    audit = receipt.get('audit') or {}
    if req.get('task_deadline') and accepted_audit(audit):
        due=min(due,max(req['task_deadline'],audit.get('last_poll_at',0)+10))
    source = req.get('source')
    peers = {'rpa_I': ('rpa-I-project',), 'rpa_H': ('rpa_H_DSH','rpa_H'),
             'rpa_K': ('rpa_K','rpa_K_code')}.get(source,(source,))
    if ((i_result.active(req) or h_result.active(req))
            and audit.get('receiver') in peers and audit.get('session')
            and audit.get('request_id') and audit.get('poll_state') == 'awaiting_evidence'):
        return min(due, audit.get('last_poll_at', now) + executor_watch.interval(audit, now))
    return due


def poll_remote_until(req, receipt, save, deadline):
    now = time.time()
    if task_budget.expired(req,now) or req.get('_tracking_only'):
        if not (receipt.get('session') or receipt.get('request_id')):
            return None
        if now < receipt.get('next_task_read',0):
            return None
        idle=receipt.get('idle_failure') or {}
        unchanged=(req.get('source')=='rpa_C' and req.get('phase')=='execute'
                   and receipt.get('observed_end') and receipt.get('session')
                   and idle.get('ref')==req.get('ref') and idle.get('session')==receipt['session']
                   and idle.get('reads',0)>=2)
        ended=bool(receipt.get('observed_end') and receipt.get('session') and receipt.get('audit_needed'))
        receipt['next_task_read']=now+(600 if unchanged or ended and receipt.get('ended_reads',0)>=2 else 10)
        save(receipt)
        try:
            answer=remote_poll(req,receipt,save)
        except (AgentError,TimeoutError,OSError):
            answer=None
        if ended and (not answer or answer.get('status')=='uncertain'):
            receipt['ended_reads']=min(2,receipt.get('ended_reads',0)+1)
            if receipt['ended_reads']>=2:
                receipt['next_task_read']=now+600
            save(receipt)
        return answer
    if ((i_result.active(req) or h_result.active(req) or executor_watch.applies(req) and receipt.get('session'))
            and req['phase']!='audit' and now>=deadline
            and (receipt.get('session') or receipt.get('request_id'))):
        # Preserve the original request. A delayed acceptance is not a new job.
        if now < receipt.get('next_original_poll',0):
            return None
        receipt['next_original_poll']=now+executor_watch.interval(receipt,now)
        save(receipt)
        try:
            return remote_poll(req,receipt,save)
        except (AgentError,TimeoutError,OSError):
            return None
    if req['phase'] == 'audit' and accepted_audit(receipt):
        # A deadline is not source termination. Read the existing accepted audit
        # even after expiry; never replace an audit that may still be queued.
        if not (receipt.get('request_id') or receipt.get('session')):
            return remote_failure(req, '审查已接收但缺少查询句柄，保留原审查等待核对，禁止重发')
        try:
            return remote_poll(req, receipt, save)
        except (AgentError, TimeoutError, OSError):
            return None
    # A confirmed running preflight is read-only. Give the same session one
    # extra interval instead of discarding its pending plan and issuing another.
    limit = deadline + COOLDOWN if (req['phase'] == 'check' and receipt.get('session')
                                    and receipt.get('source_active')) else deadline
    if now >= limit:
        if (req['phase'] == 'check' and receipt.get('session')
                and receipt.get('deadline_extensions', 0) < 2):
            # The source is still working in the same session. Keep polling that
            # request instead of closing the gap as a zero-run failure.
            receipt['deadline_extensions'] = receipt.get('deadline_extensions', 0) + 1
            receipt['remote_deadline'] = now + remote_timeout(req['phase'])
            save(receipt)
            return None
        return remote_failure(req, '远端会话等待超时，需按原请求号核查')
    try:
        return remote_poll(req, receipt, save)
    except TransportSizeError as exc:
        receipt['transport_error'] = str(exc)
        save(receipt)
        if not receipt.get('request_id') and not receipt.get('session'):
            return dict(status='blocked',started=False,confirmed_not_started=True,
                        reason=str(exc),reason_code='transport_payload_too_large')
        return None  # An accepted job still requires source-side terminal proof.
    except (AgentError, TimeoutError, OSError) as exc:
        if 'j_uu' in receipt:
            receipt['j_uu']['transport_error']=type(exc).__name__
            save(receipt)
        return None


def newer_report(row, req):
    actual = report_time(row['reported_at'])
    expected = report_time(req.get('baseline_reported'))
    return actual is not None and expected is not None and actual > expected


def used_repairs(gap, previous):
    return previous.get('repair_attempts', gap['attempts'] if previous.get('preflight_repair') else
                        max(0, gap['attempts'] - 3))


def isolated_preparation(result):
    return (result.get('status') == 'prepared' and result.get('prepared_only') is True
            and result.get('source_unchanged') is True and result.get('production_write') is False
            and not any(result.get(key) for key in ('started','run_id','modified_files','inplace_fix')))


def require_access_check(evidence):
    # Keep run counts and the source session. A prior plan cannot prove current access.
    for key in ('plan','confirmed_defect','preflight_repair','defect_evidence','prepared_for',
                'patch','receipt_corrections','plan_errors','plan_corrections'):
        evidence.pop(key,None)


def slot_policy(source):
    if source in h_slots.SOURCES:
        return h_slots
    if source == I_SOURCE:
        return i_slots


def d_due_groups(db, now, indexed, batches=None):
    """Separate verified D routes from tasks that still need the whole desktop."""
    clause=INDEXED_GAP if indexed else ''
    desktop, isolated = set(), set()
    for g in db.execute(f"""
        SELECT g.id,g.payload,h.evidence FROM eligible_gap g LEFT JOIN history h ON h.rowid=(
            SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
        WHERE g.source='rpa_D' AND g.state='waiting' AND g.due<=? {clause} AND {WORK_INTAKE}
          AND NOT {UNRESOLVED_DELIVERY}
          AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.gap_id=g.id
                         OR d.scope=lower(substr(g.tbl,instr(g.tbl,'.')+1)))""",(now,*work_days(now))):
        previous=json.loads(g['evidence'] or '{}')
        if batches and g['id'] in batches:
            if batches[g['id']]:
                exclusive = (batches[g['id']].get('exclusive') or previous.get('confirmed_defect')
                             or previous.get('d_isolation_failed'))
                (desktop if exclusive else isolated).add(g['id'])
            continue
        if h_slots.d_candidate(json.loads(g['payload']),previous):
            isolated.add(g['id'])
        elif previous.get('confirmed_defect') or h_slots.needs_desktop(previous):
            desktop.add(g['id'])
    return desktop,isolated


def desktop_delay(db,now):
    """A source's current desktop lock can delay only desktop work, never a new attempt."""
    item=db.execute("""SELECT h.ended, h.evidence FROM history h JOIN gap g ON h.gap_id=g.id
        WHERE g.source='rpa_D' AND h.phase IN ('execute','repair') AND h.ended BETWEEN ? AND ?
          AND json_extract(h.evidence,'$.d_collection') IN ('ads_desktop','shopee_desktop','vn_desktop')
        ORDER BY h.ended DESC,h.rowid DESC LIMIT 1""",(now-COOLDOWN,now)).fetchone()
    if item:
        result=json.loads(item['evidence']).get('result') or {}
        if (result.get('status')=='wait' and result.get('started') is False
                and result.get('reason_code')=='desktop_lock_busy' and not result.get('run_id')):
            try:
                until=datetime.fromisoformat(result['until'])
                if until.tzinfo:
                    return max(0,min(until.timestamp(),item['ended']+COOLDOWN)-now)
            except (KeyError,ValueError,TypeError,OverflowError,OSError):
                pass
    return 0


def enqueue_due(db,conn,pilot=None,indexed=False,*,automatic=False,audits_only=False,defer_d=False):
    now=time.time()
    automatic = automatic or indexed
    if automatic and not pilot:
        task_budget.sweep(db,now)
    report_day = datetime.fromtimestamp(now, BEIJING).date().isoformat()
    cursor = db.execute('SELECT started FROM indexed_cursor').fetchone() if indexed and not pilot else None
    clause=INDEXED_GAP if indexed and not pilot else ''
    if audits_only:
        clause += ' AND 0'
    params=[now]
    if automatic and pilot:
        clause += ' AND '+WORK_INTAKE
        params.extend(work_days(now))
    scope = ' AND g.ledger=?' if pilot else f' AND {WORK_INTAKE}' if automatic else ''
    if pilot:
        params.append(pilot)
    elif automatic:
        params.extend(work_days(now))
    # Filter incompatible I work before LIMIT so a large shop batch cannot
    # hide a different platform. Recheck the exact phase under the write lock.
    busy_i = i_slots.reservations(db)
    external_i = i_slots.operator_sessions(db)
    def can_try_i(payload,delivery_ready):
        if not delivery_ready and i_slots.pending_order_match(json.loads(payload)):
            return False
        if external_i and (busy_i or not i_slots.outside_allowed(external_i,json.loads(payload))):
            return False
        if not busy_i:
            return True
        if pilot or len(busy_i) >= 2:
            return False
        row = json.loads(payload)
        probe = dict(phase='check', source=I_SOURCE, phase_contract=3, period_type=row.get('period_type'),
                     scope=dict(job_code=row.get('job_code'), account_id=row.get('account_id'),
                                table=row.get('table_name')))
        return bool(i_slots.peer_scope(busy_i[0], probe))
    db.create_function('i_slot_available', 2, can_try_i)
    busy_h = {source:h_slots.reservations(db,source) for source in h_slots.SOURCES}
    # A stream of parallel work must not keep filling free slots when
    # the source has already reported that it needs the shared desktop.
    desktop_due, isolated_due = set(), set()
    prefer_batch = False
    batches = {}
    if automatic and not pilot and not audits_only:
        for day in work_days(now):
            batches.update(shopee_batch.candidates(db,day,now,indexed))
            batches.update(d_batch.candidates(db,day,now,indexed))
        desktop_due, isolated_due = d_due_groups(db,now,indexed,batches)
        if isolated_due and not busy_h['rpa_D']:
            last=db.execute("""SELECT json_extract(h.evidence,'$.d_collection') FROM history h
                JOIN gap g ON g.id=h.gap_id WHERE g.source='rpa_D' AND h.phase IN ('execute','repair')
                ORDER BY h.ended DESC,h.rowid DESC LIMIT 1""").fetchone()
            prefer_batch = not last or not last[0]
    # Fill a newly admitted group together. If an exclusive job is waiting,
    # don't keep refilling that group across subsequent dispatcher cycles.
    allow_batch = not busy_h['rpa_D']
    drain_review=automatic and not pilot and window_review.approaching(db,now)
    def can_try_h(source,payload,audit):
        if source=='rpa_D' and (defer_d or (audit and drain_review)):
            return False
        if source=='rpa_D' and desktop_due and busy_h[source] and not allow_batch:
            return False
        if batches and source=='rpa_D' and not audit and shopee_batch.rolling_job(json.loads(payload)):
            return h_slots.available(busy_h[source],payload,audit,pilot,source,rolling=True)
        return h_slots.available(busy_h[source],payload,audit,pilot,source)
    db.create_function('h_slot_available',3,can_try_h)
    db.create_function('d_desktop_due',1,lambda gap_id: int(gap_id in desktop_due))
    db.create_function('rolling_leader',1,lambda gap_id: int(batches.get(gap_id, True) is not None))
    db.create_function('d_batch_due',1,lambda gap_id:int(prefer_batch and gap_id in isolated_due))
    def appointment_due(raw,ended):
        if not automatic or pilot:
            return False
        result=json.loads(raw).get('result')
        delay=timeout_queue.window_delay(result,ended)
        if delay is None or ended+delay>now:
            return False
        slot=result['next_window']
        return now+slot['required_seconds']<=datetime.fromisoformat(slot['end']).timestamp()
    db.create_function('appointment_due',2,appointment_due)
    tracked=tracking_scope.snapshot(db)
    tracking_rejections=[]
    def tracking_allowed(payload):
        if not tracked:
            return True
        candidate=json.loads(payload)
        decision=tracking_scope.guard_decision(tracked,tracking_scope.preview(candidate))
        if decision.kind in {tracking_scope.SAME, tracking_scope.UNKNOWN}:
            # Any unresolved hold on the same source is a queue condition. Keep
            # the candidate visible so the admission loop can persist it and
            # retry after the old request receives an exit proof.
            target_source = candidate.get('source_type')
            if any(peer['source'] == target_source
                   for peer, packet in tracked):
                return True
        if decision.kind == tracking_scope.DIFFERENT:
            return True
        tracking_rejections.append((candidate,decision))
        return False
    db.create_function('tracking_allowed',1,tracking_allowed)
    # Give an overdue receipt a turn after three other I phases. A stream of
    # fresh failures must not keep already collected batches out of verification.
    recent = db.execute("""SELECT h.phase FROM history h JOIN gap g ON g.id=h.gap_id
        WHERE g.source='rpa_I' ORDER BY h.ended DESC,h.rowid DESC LIMIT 3""").fetchall()
    audit_turn = not any(r[0] == 'delivery_audit' for r in recent)
    params.append(now - 6 * COOLDOWN if audit_turn else -1)
    if automatic and not pilot:
        # Keep expired follow-ups out of the bounded candidate page. Original
        # requests still have their independent read-only tracking path.
        scope += f" AND NOT ({task_budget.admission_blocked('g.id')})"
        params[-1:-1] = (now,now)
    # A blocked candidate owns a durable next_probe.  Respect it here so the
    # same old hold cannot occupy every bounded candidate page and starve a
    # newer source that is otherwise ready to dispatch.
    probe_clause = ''
    if automatic and not pilot:
        # A slot blocker can disappear before its cooldown.  Re-open that
        # candidate immediately when the live slot check is now clear.  Other
        # blockers keep the durable probe time and therefore cannot starve the
        # bounded page with repeated retries.
        probe_clause = f""" AND (
            g.next_probe IS NULL OR g.next_probe<=?
            OR (g.blocker_code='i_slot_unavailable' AND i_slot_available(g.payload,{READY_DELIVERY}))
            OR (g.blocker_code='h_slot_unavailable' AND h_slot_available(g.source,g.payload,{READY_DELIVERY}))
        )"""
        params[-1:-1] = (now,)
    rows=db.execute(f"""SELECT g.*, {READY_DELIVERY} AS delivery_ready FROM eligible_gap g WHERE due<=?
        AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.gap_id=g.id OR
            (d.scope=lower(substr(g.tbl,instr(g.tbl,'.')+1)) AND d.machine!='tracking:'||d.id))
        -- Admission is allowed to observe a busy source.  The loop below
        -- records a durable queued_behind_running state and retries after the
        -- current job, instead of dropping the candidate before it can be
        -- queued.
        AND 1
        AND ((g.state='waiting' {clause} AND NOT {UNRESOLVED_DELIVERY}
              AND (g.source!='rpa_D' OR rolling_leader(g.id)))
        OR ({AUDITABLE_GAP} AND {READY_DELIVERY}))
        AND (g.state!='waiting' OR {READY_DELIVERY} OR NOT EXISTS(
            SELECT 1 FROM executor_health e WHERE e.source=g.source AND (e.until_at IS NULL OR e.until_at>{now})))
        {scope}{probe_clause} AND tracking_allowed(g.payload) ORDER BY CASE
                              WHEN g.source='rpa_I' AND i_slot_available(g.payload, {READY_DELIVERY}) THEN 0
                              WHEN g.source IN {h_slots.SOURCES} AND h_slot_available(g.source,g.payload, {READY_DELIVERY}) THEN 0
                              WHEN g.source NOT IN ('rpa_I',{','.join(repr(s) for s in h_slots.SOURCES)})
                                   AND NOT EXISTS(SELECT 1 FROM dispatch d0 WHERE d0.machine=g.source) THEN 0
                              ELSE 1 END,
                         CASE WHEN NOT delivery_ready AND EXISTS(
                                  SELECT 1 FROM timeout_queue tq WHERE tq.gap_id=g.id AND tq.status='ready'
                                  AND tq.next_check>{now} AND tq.until_at>{now}) THEN -3
                              WHEN NOT delivery_ready AND g.attempts=0 AND EXISTS(
                                  SELECT 1 FROM history ah WHERE ah.rowid=(
                                      SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
                                  AND json_type(ah.evidence,'$.result.next_window')='object'
                                  AND appointment_due(ah.evidence,ah.ended)) THEN -3
                              WHEN g.source='rpa_D' AND NOT delivery_ready AND d_batch_due(g.id) THEN -2
                              WHEN g.source='rpa_D' AND d_desktop_due(g.id) THEN -1
                              WHEN g.source='rpa_I' AND NOT delivery_ready AND g.state='waiting'
                              AND g.detail LIKE '%job_busy_wait_then_retry_same_case%' THEN -2
                              WHEN g.source='rpa_I' AND delivery_ready AND g.state='recovered'
                              AND g.due>=0 AND g.due<=? THEN -1
                              WHEN delivery_ready AND g.state='recovered' THEN 2
                              WHEN delivery_ready THEN 1 ELSE 0 END,
        CASE WHEN EXISTS(SELECT 1 FROM history h WHERE h.gap_id=g.id AND
            h.id=(SELECT h2.id FROM history h2 WHERE h2.gap_id=g.id ORDER BY h2.ended DESC,h2.rowid DESC LIMIT 1)
            AND (json_type(h.evidence,'$.plan')='object'
                OR json_extract(h.evidence,'$.confirmed_defect')=1
            OR json_extract(h.evidence,'$.preflight_repair')=1)) THEN 0 ELSE 1 END, due,id LIMIT 90""",params).fetchall()
    if tracking_rejections:
        with db:
            for candidate,decision in tracking_rejections:
                ledger = candidate.get('id') if isinstance(candidate, dict) else None
                blocked = (db.execute("SELECT id FROM gap WHERE ledger=? AND state NOT IN ('recovered','closed')",
                                     (ledger,)).fetchone() if ledger is not None else None)
                if blocked:
                    record_admission_event(
                        db, blocked['id'], 'blocked',
                        ref=decision.blocker_ref or '',
                        outcome='blocked_hard' if decision.kind == tracking_scope.SAME else 'pending_probe',
                        reason_code=decision.reason_code,
                        blocker_ref=decision.blocker_ref or 'tracking_scope',
                        evidence={'source': candidate.get('source_type'),
                                  'table': candidate.get('table_name'),
                                  'reason': decision.reason_code,
                                  'missing': list(decision.missing)},
                        next_probe=now + COOLDOWN)
    occupied={r['machine'] for r in db.execute('SELECT machine FROM dispatch')}
    for gap in rows:
        with db:
            record_admission_event(db, gap['id'], 'admission_attempt',
                                   evidence={'source': gap['source'], 'table': gap['tbl'],
                                             'due': gap['due']})
        if automatic and not pilot and task_budget.due(db,gap['id'],now):
            with db:
                record_admission_event(db, gap['id'], 'blocked', outcome='pending_probe',
                                       reason_code='task_budget_not_due',
                                       evidence={'source': gap['source']},
                                       next_probe=now + COOLDOWN)
            continue
        if gap['source'] == I_SOURCE:
            if not can_try_i(gap['payload'],gap['delivery_ready']):
                with db:
                    record_admission_event(db, gap['id'], 'queued', outcome='waiting',
                                           reason_code='i_slot_unavailable',
                                           evidence={'source': gap['source'], 'table': gap['tbl']},
                                           next_probe=now + COOLDOWN)
                continue
        elif gap['source'] in busy_h:
            if not can_try_h(gap['source'],gap['payload'],gap['delivery_ready']):
                with db:
                    record_admission_event(db, gap['id'], 'queued', outcome='waiting',
                                           reason_code='h_slot_unavailable',
                                           evidence={'source': gap['source'], 'table': gap['tbl']},
                                           next_probe=now + COOLDOWN)
                continue
        elif gap['source'] in occupied:
            with db:
                record_admission_event(db, gap['id'], 'queued', outcome='waiting',
                                       reason_code='queued_behind_running',
                                       evidence={'source': gap['source'], 'table': gap['tbl']},
                                       next_probe=now + COOLDOWN)
            continue
        row=json.loads(gap['payload'])
        delivery_ready = gap['delivery_ready']
        if not delivery_ready and row['reason'] and 'business_day_open' in row['reason'].lower():
            start=datetime.fromisoformat(row['period']+'-01' if len(row['period'])==7 else row['period']).replace(tzinfo=BEIJING)
            end=((start.replace(day=28)+timedelta(days=4)).replace(day=1)
                 if len(row['period'])==7 else start+timedelta(days=1))
            if end.timestamp()>now:
                with db:
                    change(db,gap,'waiting','业务期间尚未结束',end.timestamp()-now)
                continue
        if gap['source']!='api' and not re.fullmatch('rpa_[B-Z]',gap['source']):
            with db:
                change(db,gap,'blocked','未识别的来源')
            continue
        row = row if delivery_ready else latest(conn,gap)
        if automatic and not pilot and not delivery_ready and row is None:
            withdrawn_intake.retire_waiting(db,conn,gap,sys.modules[__name__])
            continue
        if automatic and not in_current_intake(row,now):
            continue
        if automatic:
            report_day=report_time(row['reported_at']).date().isoformat()
        if not delivery_ready and row and i_slots.pending_order_match(row):
            continue
        if not delivery_ready and row and cursor:
            with db:
                db.execute('BEGIN IMMEDIATE')
                observe_indexed(db, row, now, indexed_since=cursor['started'])
                gap = db.execute('SELECT * FROM eligible_gap WHERE id=?', (gap['id'],)).fetchone()
            if not gap or gap['state'] != 'waiting' or gap['due'] > now:
                continue
        if not delivery_ready and not still_unknown(row,gap):
            with db:
                change(db,gap,'recovered')
            continue
        if not delivery_ready and (gap['source']=='rpa_G' or (gap['source']==I_SOURCE and git_repair_enabled(I_SOURCE))):
            shared=i_runs.shared(db,gap)
            if shared:
                try:
                    updated=i_runs.reconcile(db,gap,shared,new_terminal_runs=new_terminal_runs,
                                             used_repairs=used_repairs,now=now)
                except ValueError:
                    logging.warning('%s scoped history conflict on gap %s. Retaining original.',gap['source'],gap['id'])
                    continue
                if updated:
                    gap=db.execute('SELECT * FROM eligible_gap WHERE id=?',(gap['id'],)).fetchone()
                    if not gap or gap['state']!='waiting':
                        continue
        prior_record=db.execute('SELECT evidence,id,phase FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',
                            (gap['id'],)).fetchone()
        previous=json.loads(prior_record[0]) if prior_record else {}
        if (prior_record and not delivery_ready and gap['source']=='rpa_J'
                and prior_record['phase']=='prepare_repair' and not previous.get('prepared_for')
                and (previous.get('result') or {}).get('status')=='prepared'):
            origin=request(row,'prepare_repair',prior_record['id'],previous)
            corrected=j_prepared.recovered(previous,origin,row,conn,sys.modules[__name__],gap['attempts'])
            if corrected:
                previous=corrected
        if not delivery_ready and executor_policy.pause(row,previous):
            with db:
                change(db,gap,'blocked',executor_policy.pause_reason(row))
            continue
        phase=('delivery_audit' if delivery_ready else
               'check' if 'plan' not in previous or previous.get('plan_errors') else 'execute')
        repairs = used_repairs(gap, previous)
        if (not delivery_ready and phase=='check' and gap['source']==I_SOURCE
                and row['job_code'] in ('xhs-juguang-account-flow','xhs-pgy-order')
                and gap['attempts']-repairs>=3):
            # A batch receipt can prove the runs without a reusable execution
            # plan. Carry the actual run count into the repair order.
            previous.update(preflight_repair=True,repair_attempts=repairs)
            previous.pop('prepared_for',None)
            previous.pop('plan',None)
        if (not delivery_ready and not previous.get('inplace_fix') and gap['source'].startswith('rpa_')
                and confirmed_code_defect(previous.get('result') or {})):
            previous['confirmed_defect']=True
            if phase=='check':
                previous['preflight_repair']=True
        requires_repair = (previous.get('preflight_repair') or previous.get('confirmed_defect')
                           or repairs or gap['attempts'] - repairs >= 3)
        # Switch only at admission. Stored requests (including audits) keep their contract.
        remaining = None
        policy = None
        if not delivery_ready and not previous.get('inplace_fix'):
            if gap['source'] in h_owner.SOURCES:
                policy = h_owner
            elif gap['source'] in cg_slots.SOURCES or (gap['source']==I_SOURCE and git_repair_enabled(I_SOURCE)):
                policy = i_owner
        if policy:
            remaining = policy.budget(row, previous, gap['attempts'], repairs)
            phase = policy.phase(remaining, previous)
            if not phase:
                with db:
                    change(db,gap,'blocked',DEFERRED_REASON if remaining['repair_paused'] else '本轮次数已用完')
                continue
            for key in ('patch','prepared_for','receipt_corrections','plan_errors','plan_corrections'):
                previous.pop(key,None)
        elif not delivery_ready and (previous.get('preflight_repair') or (phase=='execute' and requires_repair)):
            phase='repair' if previous.get('prepared_for')==gap['attempts']+1 else 'prepare_repair'
            if phase == 'repair':
                policy_req = request(row, 'repair', '0'*32, previous)
                if policy_req.get('git_repair_required') and not valid_patch(policy_req, previous.get('patch', {})):
                    phase = 'prepare_repair'
            if phase=='prepare_repair' and previous.get('defect_evidence'):
                cached=db.execute('SELECT * FROM repair_cache WHERE signature=?',
                                  (defect_signature(row,previous['defect_evidence']),)).fetchone()
                if cached:
                    patch=json.loads(cached['patch'])
                    origin=request(row,'prepare_repair',cached['prep_ref'],previous)
                    if not origin.get('git_repair_required') and previous.get('patch')!=patch and valid_patch(origin,patch):
                        previous.update(patch=patch,prepared_for=gap['attempts']+1)
                        phase='repair'
        if not delivery_ready and repair_deferred(row, previous, phase):
            with db:
                change(db, gap, 'blocked', DEFERRED_REASON)
            continue
        if not delivery_ready and remaining is None and repairs >= 2:
            with db:
                change(db,gap,'blocked','已到修码后回补上限，台账仍为 UNKNOWN')
            continue
        ref=uuid4().hex
        req=request(row,phase,ref,previous)
        if remaining is not None:
            if row['source_type'] in cg_slots.SOURCES:
                req.update(i_owner=remaining)
                if row['source_type']=='rpa_G':
                    req['known_runs']=i_runs.known(db,gap['id'])
            elif policy is i_owner:
                req.update(i_owner=remaining,git_repair_required=True,git_repair_tool=i_local_repair.TOOL.copy(),
                           known_runs=i_runs.known(db,gap['id']))
            else:
                req['h_owner']=remaining
                if row['source_type']=='rpa_H' and conn is not None and phase in ('execute','repair'):
                    try:
                        if mapping:=h_accounts.routing(conn,row):
                            req['scope']['source_account']=mapping
                    except (MySQLError,ValueError,KeyError,TypeError):
                        logging.warning('H account lookup unavailable for ledger %s; use source mapping',row['id'])
            if uses_taobao_receiver(req):
                previous['plan']=taobao_execution_plan(row)
        if indexed and not pilot and row['source_type']==wis_vn_profile.SOURCE and row['account_name']==wis_vn_profile.PROFILE:
            if profile_ref := wis_vn_profile.last_verified(db, gap['ledger'], now):
                req['verified_wis_vn_profile'] = profile_ref
        if pilot:
            req['pilot'] = True
        req['baseline_reported']=str(row['reported_at'])
        if delivery_ready:
            if row['source_type'] in h_owner.SOURCES:
                req['h_owner']={'read_only':True}
            elif row['source_type'] in cg_slots.SOURCES:
                req.update(i_owner={'read_only':True})
            elif row['source_type']==I_SOURCE and git_repair_enabled(I_SOURCE):
                req.update(i_owner={'read_only':True},git_repair_tool=i_local_repair.TOOL.copy())
            original = db.execute('SELECT ref,route,session_id,request_id,payload FROM dispatch_delivery WHERE gap_id=?',
                                  (gap['id'],)).fetchone()
            req['delivery'] = {key: original[key] for key in ('ref','session_id','request_id')}
            req['delivery']['original_runner_terminal'] = True
            if (original['route'] or '').startswith('operator-batch:'):
                req['delivery']['batch_ref'] = original['route'].split(':',1)[1]
            req['baseline_reported'] = json.loads(original['payload']).get('reported_at') or req['baseline_reported']
            if row['source_type']=='api':
                batch_ref = req['delivery'].get('batch_ref')
                if batch_ref and re.fullmatch('[a-f0-9]{32}', batch_ref):
                    folder = 'batch-notices-' + report_time(req['baseline_reported']).date().isoformat()
                    req['delivery']['local_events'] = str(RUNTIME/folder/batch_ref/'local.jsonl')
                elif re.fullmatch('[a-f0-9]{32}', original['ref']):
                    req['delivery']['local_events'] = str(RUNTIME/'jobs'/original['ref']/'notice.jsonl')
        elif automatic:
            req['automatic_report_day'] = report_day
        if cursor:
            req['indexed_since'] = cursor['started']
        req['project']=row['source_type']=='rpa_I' and (row['period_type']=='month' or
            row['period']>=datetime.now(BEIJING).date().isoformat() or previous.get('project',False))
        scope=row['table_name'].split('.')[-1].lower()
        with db:
            db.execute('BEGIN IMMEDIATE')
            current = db.execute('SELECT state, due, payload FROM eligible_gap WHERE id=?', (gap['id'],)).fetchone()
            allowed = ('waiting','recovered','review','closed','uncertain','blocked') if delivery_ready else ('waiting',)
            if not current or current['state'] not in allowed or current['due'] > now or current['payload'] != gap['payload']:
                continue
            if paired_batch.reserved(db,gap['tbl']):
                continue
            if (automatic and not pilot and not delivery_ready and gap['id'] not in batches
                    and observation_gate.observing_schedule(db,gap,row,req,now)):
                continue
            # A prior delivery may cover multiple accounts. Leave the slot free
            # for its audit or unrelated work. Recheck again just before launch.
            if (not delivery_ready and (owner_budget(req) or gap['source'] in cg_slots.SOURCES)
                    and overlaps_original_delivery(db, gap)):
                change(db,gap,'waiting','同表同期间的原派单尚未确认终态，等待核查',COOLDOWN)
                continue
            slots = slot_policy(gap['source'])
            if not delivery_ready and (batch := batches.get(gap['id'])):
                if not req.get('h_owner') or not d_batch.available(db,batch,req):
                    continue
                req['d_batch' if batch.get('route') else 'shopee_batch'] = batch
                if h_owner.settlement_lock_review(req):
                    phase=req['phase']='repair'
                if batch.get('exclusive') or phase == 'repair' or previous.get('d_isolation_failed'):
                    req['d_exclusive'] = True
            if not delivery_ready and h_owner.creator_lock_review(req):
                phase=req['phase']='repair'
                req.update(d_exclusive=True,creator_lock_review=True)
            if not delivery_ready and gap['source']=='rpa_D' and window_review.required(db,gap['id']):
                if not window_review.bind(db,req):
                    continue
                phase=req['phase']
            if automatic and not pilot and remaining is not None and not delivery_ready and phase=='repair':
                delay,hint=shared_fix.decision(db,gap,req,now)
                if delay:
                    change(db,gap,'waiting',hint,delay)
                    continue
                if hint:
                    req['shared_fix_hint']=hint
            if (automatic and not pilot and req['source']=='rpa_D' and phase=='execute'
                    and cd_direct.catalog_enabled(RUNTIME,'rpa_D')):
                # A route with no proven background or desktop lane must claim
                # an exclusive slot before either the worker or the owner sees it.
                h_slots.mark_d_mode(req)
                if not req.get('d_collection'):
                    req['d_exclusive']=True
                    req.pop('h_parallel',None)
            slot = slots.choose(db,req) if slots else gap['source']
            if not slot:
                continue
            if (automatic and not pilot and not delivery_ready
                    and timeout_queue.reserved_for_other(db,req,gap['id'],time.time(),sys.modules[__name__])):
                continue
            if (automatic and not pilot and req['source']=='rpa_D' and phase=='execute'
                    and req.get('d_collection','').endswith('_desktop') and not d_batch.spec(req)):
                delay=desktop_delay(db,now)
                if delay:
                    change(db,gap,'waiting','同机共享桌面正在使用，等到可用时段再检查',delay)
                    continue
            if automatic and not delivery_ready and not pilot and not d_batch.spec(req) and not uses_taobao_receiver(req):
                # Keep an admitted multi-day job intact, including its original clock
                # and short cooldown. Pair tables only when no such range exists.
                if window := range_batch.plan(db,req,gap,now,indexed,overlaps_original_delivery):
                    req['range_batch'] = window
                elif range_batch.pending_cohort(db,req,gap,now):
                    continue
                elif pair := paired_batch.plan(db,req,gap,now,indexed,sys.modules[__name__]):
                    req['paired_batch'] = pair
            if previous.get('order_checkpoint') and not req.get('range_batch'):
                continue  # Never fall back to fresh single-day work for a stopped range.
            if automatic and not pilot and any(task_budget.due(db,i,time.time())
                    for i in task_budget.members(gap['id'],dict(req=req))):
                continue
            req['resource_fingerprint'] = tracking_scope.resource_fingerprint(req, machine=slot)
            if not tracking_scope.reserve(db,req):
                same_source_holds = [
                    (peer['id'], tracking_scope.live(packet))
                    for peer, packet in tracked if peer['source'] == req['source']]
                if same_source_holds:
                    live_same_source = [ref for ref, live in same_source_holds if live]
                    reason_code = ('queued_behind_running' if live_same_source
                                   else 'queued_behind_unresolved_hold')
                    with db:
                        record_admission_event(
                            db, gap['id'], 'queued',
                            ref=(live_same_source or [same_source_holds[0][0]])[0],
                            outcome='waiting',
                            reason_code=reason_code,
                            blocker_ref=(live_same_source or [same_source_holds[0][0]])[0],
                            evidence={'source': req['source'], 'table': scope,
                                      'hold_refs': [ref for ref, _ in same_source_holds],
                                      'running_refs': live_same_source},
                            next_probe=now + COOLDOWN)
                continue
            if automatic and not pilot and task_budget.applies(req):
                req['clock_episode']='gap-'+str(gap['id'])
            added=db.execute("""INSERT OR IGNORE INTO dispatch VALUES(?,?,?,?,?,?,?)""",
                (ref,gap['id'],slot,scope,phase,json.dumps({'req':req},ensure_ascii=False),now))
            if added.rowcount:
                record_admission_event(db, gap['id'], 'dispatch_created', ref=ref,
                                       outcome='reserved', evidence={'machine': slot,
                                           'scope': scope, 'phase': phase})
            if added.rowcount and current['state']=='waiting':
                change(db,gap,'assigned')
        if not added.rowcount:
            continue
        occupied.add(slot)
        if gap['source'] in busy_h:
            busy_h[gap['source']]=h_slots.reservations(db,gap['source'])
            logging.info('Source reservation %s phase=%s table=%s ref=%s occupied=%d/%d',
                         slot, phase, scope, ref, len(busy_h[gap['source']]),len(h_slots.machine_slots(gap['source'])))
        if gap['source'] == I_SOURCE:
            busy_i = i_slots.reservations(db)
            logging.info('I reservation %s phase=%s table=%s ref=%s occupied=%d/2',
                         slot, phase, scope, ref, len(busy_i))
        # The MySQL guard is acquired by the runner before any source action, including after a crash.


def taobao_source_review(req, row, result):
    if (req['phase'] != 'check' or result.get('status') != 'blocked' or not uses_taobao_receiver(req)
            or result.get('reason') != '台账已准确记录仍缺归属的明细'):
        return None
    evidence = result.get('evidence')
    fields = ('archived', 'present', 'current', 'later', 'unclassified')
    if not isinstance(evidence, dict) or any(type(evidence.get(key)) is not int for key in fields):
        return None
    archived, present, current, later, pending = (evidence[key] for key in fields)
    if (0 < pending <= current == row['rows_count'] and later >= 0 and archived == present == current + later
            and (row['reason'] or '').split(' ',1)[0] == f'ATTRIBUTION_INCOMPLETE:{pending}/{current}'):
        return dict(ref=req['ref'], rows_count=current, unclassified=pending, reported_at=str(row['reported_at']))
    return None


def taobao_source_facts(conn, row, review):
    table = f'{TARGET_DB}.taobao_affiliate_order_detail'
    classified = "m.attribution_status='classified' AND m.attribution_source IN ('达播','非达播')"
    try:
        counts = one(conn, f"""SELECT /*+ MAX_EXECUTION_TIME(4000) */ COUNT(*) rows_count,
            COUNT(*) - COUNT(CASE WHEN {classified} THEN 1 END) pending,
            COUNT(CASE WHEN m.report_type='rights' AND NOT COALESCE({classified},0) AND NOT EXISTS (
                SELECT 1 FROM {table} sale WHERE sale.parent_order_id=m.parent_order_id
                    AND sale.shop_name=m.shop_name AND sale.report_type<>'rights'
            ) THEN 1 END) rights_without_sale,
            MIN(CASE WHEN NOT COALESCE({classified},0) THEN m.row_key END) pending_row_key
            FROM {table} m WHERE m.shop_name=%s AND m.query_end_date=%s""",
            (row['account_name'], row['period']))
    except MySQLError:
        logging.warning('H 机原表交接证据暂不可用，台账 %s', row['id'])
        return None
    if not counts or (counts['rows_count'], counts['pending']) != (review['rows_count'], review['unclassified']):
        return None
    facts = {key: counts[key] for key in ('rows_count', 'pending', 'rights_without_sale')}
    row_key = counts.get('pending_row_key')
    if counts['pending'] == 1 and isinstance(row_key, str) and re.fullmatch('[a-fA-F0-9]{64}', row_key):
        facts['archived_row_key'] = row_key
    return facts


def taobao_execution_plan(row):
    """The dedicated H receiver can run the production attribution routine now."""
    return dict(database=TARGET_DB, table='taobao_affiliate_order_detail',
                account_column='shop_name', account_value=row['account_name'],
                date_column='query_end_date',
                entry='H 机专用入口按留存生产归档，定向运行原归因和原上报',
                locking='中央回补占位与原生产同店同日互斥锁')


def has_audit_evidence(value):
    if isinstance(value, str):
        return bool(value.strip())
    return isinstance(value, dict) and any(
        item.strip() if isinstance(item, str) else item for item in value.values())


def audited_runs(req, result, now):
    if (result.get('status') != 'audited' or result.get('original_ref') != req['delivery']['ref']
            or result.get('ledger_id') != req['scope']['ledger_id'] or result.get('quiescent') is not True
            or not has_audit_evidence(result.get('evidence'))
            or not isinstance(result.get('runs'), list)):
        return None
    runs = {}
    for run in result['runs']:
        if (not isinstance(run, dict) or run.get('phase') not in {'execute','repair'}
                or run.get('status') not in {'completed','failed'}
                or not isinstance(run.get('run_id'), str) or not run['run_id'].strip() or run['run_id'] in runs):
            return None
        try:
            ended = datetime.fromisoformat(run['ended_at'])
        except (ValueError, TypeError, KeyError):
            return None
        if ended.tzinfo is None or not 0 < ended.timestamp() <= now:
            return None
        runs[run['run_id']] = (run['phase'], ended.timestamp())
    return runs


def new_terminal_runs(db, gap, runs, now):
    seen = set()
    original = db.execute('SELECT ref FROM dispatch_delivery WHERE gap_id=?', (gap['id'],)).fetchone()
    for item in db.execute('SELECT phase,evidence FROM history WHERE gap_id=?', (gap['id'],)):
        saved = json.loads(item['evidence'])
        result = saved.get('result') or {}
        seen.update(saved.get('counted_backfill_ids', ()))
        if item['phase'] in {'execute', 'repair'} and isinstance(result.get('run_id'),str) and (
                terminal_execution(result) or (saved.get('h_owner') and h_result.terminal(result))
                or (saved.get('i_owner') and i_result.terminal(result))):
            seen.add(result['run_id'])
        if original and item['phase'] == 'delivery_audit':
            original_req = {'delivery': {'ref': original[0]}, 'scope': {'ledger_id': gap['ledger']}}
            seen.update(audited_runs(original_req, result, now) or {})
    return {key: item for key, item in runs.items() if key not in seen}


def enqueue_h_recovery(db, now, *, defer_d=False):
    """Ask the source about its own batches. Never replay gaps predating rollout."""
    with db:
        db.execute('BEGIN IMMEDIATE')
        defer_d=defer_d or window_review.approaching(db,now)
        db.execute('CREATE TABLE IF NOT EXISTS h_outcome_start(id INTEGER PRIMARY KEY, since REAL NOT NULL)')
        db.execute('INSERT OR IGNORE INTO h_outcome_start VALUES(1,?)',(now,))
        # H's earlier rollout already has a watermark. D and K start together.
        db.execute('INSERT OR IGNORE INTO h_outcome_start VALUES(2,?)',(now,))
        items=db.execute(f"""SELECT g.*,h.id AS prior,h.evidence FROM eligible_gap g
            LEFT JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id
                                       ORDER BY ended DESC,rowid DESC LIMIT 1)
            WHERE g.source IN {h_owner.SOURCES} AND g.state='recovered' AND g.notified IS NULL
            AND NOT EXISTS(SELECT 1 FROM executor_health e WHERE e.source=g.source
                           AND (e.until_at IS NULL OR e.until_at>?))
            AND ((h.id IS NULL AND g.observed>=(SELECT since FROM h_outcome_start
                    WHERE id=CASE WHEN g.source='rpa_H' THEN 1 ELSE 2 END) AND g.due<=?)
              OR (json_extract(h.evidence,'$.h_owner')=1 AND COALESCE(json_extract(h.evidence,'$.h_round_final'),0)=0
                  AND (h.phase IN ('execute','repair') OR (h.phase='delivery_audit'
                    AND json_extract(h.evidence,'$.h_recovery')=1 AND g.due<=?))))
            AND NOT EXISTS(SELECT 1 FROM gap newer WHERE newer.ledger=g.ledger AND newer.id>g.id)
            AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.gap_id=g.id OR d.scope=lower(substr(g.tbl,instr(g.tbl,'.')+1)))
            AND NOT EXISTS(SELECT 1 FROM dispatch_delivery dd WHERE dd.gap_id=g.id)
            AND NOT EXISTS(SELECT 1 FROM notification n WHERE n.id='recovery-'||g.id AND n.receipt IS NOT NULL)
            ORDER BY COALESCE(h.ended,g.observed)""",(now,now,now)).fetchall()
        for item in items:
            if task_budget.due(db,item['id'],now):
                continue
            if timeout_queue.first_turn(db,item['source'],now):
                continue
            row=json.loads(item['payload'])
            if row['source_type']=='rpa_D' and d_batch.spec(json.loads(item['evidence'] or '{}')):
                # A rolling job has one verdict. Never start daily recovery audits.
                continue
            # A fresh D receipt check takes a slot too. Existing requests are
            # still followed by run_flight, including across midnight.
            if not in_current_intake(row,now) or (item['source']=='rpa_D' and defer_d):
                continue
            evidence=json.loads(item['evidence'] or '{}')
            ref=uuid4().hex
            req=request(row,'delivery_audit',ref,evidence)
            req.update(h_recovery=True,h_owner={'read_only':True},baseline_reported=row['reported_at'],
                       delivery=dict(ref=evidence.get('owner_ref') or item['prior'] or 'gap-'+str(item['id'])))
            slot=h_slots.choose(db,req)
            if slot:
                added = db.execute('INSERT OR IGNORE INTO dispatch VALUES(?,?,?,?,?,?,?)',
                           (ref,item['id'],slot,item['tbl'].split('.')[-1].lower(),'delivery_audit',
                            json.dumps({'req':req},ensure_ascii=False),now))
                if added.rowcount:
                    record_admission_event(db, item['id'], 'dispatch_created', ref=ref,
                                           outcome='reserved', evidence={'machine': slot,
                                                                         'scope': item['tbl'].split('.')[-1].lower(),
                                                                         'phase': 'delivery_audit'})
                return


def complete_delivery_audit(db, conn, flight, gap, req, result, row, now, *, finance=False,
                            interrupted_starts=None):
    runs = audited_runs(req, result, now)
    details = clean_reason(result.get('reason') or '未取得原派单的完整作业终态和无并发写入证据')
    followup, attempts, due = 'blocked', gap['attempts'], now
    poll_after = now + REMOTE_RETRY_INTERVAL
    evidence = dict(req['previous'], result=result)
    repair_dispatch.remember_lookup(req, evidence)
    if runs is None:
        if result.get('status') == 'wait':
            state, followup, due = 'waiting', 'ready', max(gap['due'], now + COOLDOWN)
            poll_after = due
        else:
            state = 'uncertain'
    else:
        new_runs = new_terminal_runs(db, gap, runs, now)
        attempts += len(new_runs)
        evidence['counted_backfill_ids'] = list(new_runs)
        evidence['repair_attempts'] = used_repairs(gap, req['previous']) + sum(
            phase == 'repair' for phase, _ in new_runs.values())
        evidence.pop('prepared_for', None)
        evidence.pop('patch', None)
        if result.get('defect_evidence'):
            evidence['defect_evidence'] = result['defect_evidence']
        followup = 'cleared'
        poll_after = 0
        if still_unknown(row, gap):
            ended = max((end for _, end in runs.values()), default=0)
            state, due = 'waiting', max(gap['due'], now, ended + COOLDOWN)
            details = '原会话及其生产作业已核查，沿用实际执行次数和冷却'
            if req.get('indexed_since') and not in_current_intake(row, now):
                state, details = 'blocked', '原会话已核查，台账仍为 UNKNOWN，上报日已过'
        elif row and identity(row) == gap['identity'] and not collection_excluded(row):
            plan = result.get('plan')
            verified = (newer_report(row, req) and isinstance(plan, dict) and verify(conn, row, plan, result))
            # Local reconciliation only. A preceding suite process may have an
            # attested launch but no exit timestamp. Never invent an end time
            # or use these starts to authorize another run or trigger a repair.
            if (verified and interrupted_starts and gap['source']==I_SOURCE
                    and row['job_code']=='kuaishou-after-sale' and result.get('full_scope_verified') is True
                    and any(run['status']=='completed' for run in result['runs'])):
                starts = {key:proof for key,proof in interrupted_starts.items()
                          if key not in runs and isinstance(key,str) and key.strip()
                          and isinstance(proof,dict) and proof.get('ledger')==gap['ledger']
                          and proof.get('phase')=='execute' and proof.get('started') is True
                          and proof.get('interrupted') is True and has_audit_evidence(proof.get('evidence'))}
                additional = new_terminal_runs(db,gap,starts,now)
                attempts += len(additional)
                evidence['counted_backfill_ids'].extend(additional)
                evidence['interrupted_starts'] = additional
            state = 'closed' if verified else 'review'
            details = '原表和台账已核验' if verified else '台账已变化，原表验收证据不足'
        else:
            state = 'recovered'
    verified_run = state == 'closed' and any(run['status'] == 'completed' for run in result['runs'])
    if req.get('h_recovery'):
        evidence.update(h_recovery=True,owner_ref=req['delivery']['ref'])
        if verified_run:
            evidence['h_final_verified']=True
        if not verified_run:
            state,due='recovered',now+REMOTE_RETRY_INTERVAL
    with db:
        db.execute('BEGIN IMMEDIATE')
        current = db.execute('SELECT state,due FROM gap WHERE id=?', (gap['id'],)).fetchone()
        if (current['state']=='recovered' and runs is None) or db.execute(
                'SELECT 1 FROM gap WHERE ledger=? AND id>? LIMIT 1', (gap['ledger'], gap['id'])).fetchone():
            state = 'recovered'
        elif current['state']=='closed' and state != 'waiting':
            state = 'closed'
        if state=='waiting':
            due=max(due,current['due'])
        if state == 'closed' and verified_run:
            evidence['plan'] = result['plan']
            if finance and not req.get('pilot'):
                receipts.record_auto(db, gap['id'], result['plan'], row, result, now, finance)
        if not req.get('h_recovery'):
            db.execute('''INSERT INTO delivery_followup VALUES(?,?,?) ON CONFLICT(gap_id)
                DO UPDATE SET status=excluded.status,poll_after=excluded.poll_after''',
                       (gap['id'], followup, poll_after))
        db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                   (flight['id'], gap['id'], req['phase'], json.dumps(evidence,ensure_ascii=False), now))
        db.execute('UPDATE gap SET state=?,attempts=?,due=?,detail=? WHERE id=?',
                   (state, attempts, due, details, gap['id']))
        if state not in {'waiting', 'review', 'uncertain'}:
            record_admission_event(db, gap['id'], 'terminal', ref=flight['id'],
                                   outcome=state, evidence={'reason': details})
        db.execute('DELETE FROM dispatch WHERE id=?', (flight['id'],))
        record_admission_event(db, gap['id'], 'released', ref=flight['id'],
                               outcome='released', evidence={'state': state})


def terminal_i_login(req, result):
    return (req['source'] == I_SOURCE and req['phase'] in ('execute','repair')
            and result.get('ref') in (None,req['ref'])
            and result.get('started') is True and result.get('terminal') is True
            and isinstance(result.get('run_id'), str) and bool(result['run_id'].strip())
            and result.get('reason_code') in ('needs_login','login.timeout','login_timeout','login_failed','login_rejected'))


def login_outcome(req, result):
    result=classify_activity(req,result)
    if (req['phase']=='execute'
            and result.get('ref') in (None,req['ref']) and confirmed_code_defect(result)):
        result=dict(result,needs_repair=True)
        if result.get('status')=='repair_required':
            result.update(status='blocked',original_status='repair_required')
    if (executor_policy.credentials(result) and not result.get('observation_only')
            and not result.get('original_ref') and req['phase'] in ('execute','repair')
            and result.get('status') in ('wait','blocked','failed')):
        result=dict(result,access_failure='login',needs_repair=False,reason=executor_policy.PAUSE,
                    reason_code='invalid_credentials')
    if i_result.active(req):
        result=i_result.normalize(result)
    # Legacy agents sometimes reported a terminal production error as "wait".
    # Preflight, partial receipts and pending verification must stay distinct.
    if result.get('status') in ('wait','blocked') and terminal_i_login(req, result):
        return dict(result, status='failed', original_status=result['status'])
    if i_result.active(req) and not result.get('access_failure'):
        kind=i_owner.ACCESS_CODES.get(str(result.get('reason_code') or '').strip().lower())
        if kind and h_owner.access_reason(dict(result,reason_code=h_owner.ACCESS[kind][0])):
            result=dict(result,access_failure=kind)
    return h_owner.normalize_access(req,result)


def owner_budget(req):
    if req['source'] in (I_SOURCE,*cg_slots.SOURCES):
        return req.get('i_owner')
    if req['source'] in h_owner.SOURCES:
        return req.get('h_owner')


DEFER_H_RELEASE = object()


def complete(db,conn,flight,gap,req,result,*,verify_until=0,finance=False):
    now=time.time()
    if i_result.active(req) or h_result.active(req):
        owner = i_result if i_result.active(req) else h_result
        save = (paired_batch.save if req.get('paired_batch') else
                range_batch.save if req.get('range_batch') else owner.save)
        pending=save(db,gap,flight,req,login_outcome(req,result),
                     used_repairs=used_repairs,new_terminal_runs=new_terminal_runs,finance=finance)
        if pending=='audit':
            with db:
                change(db,gap,'uncertain','原任务尚未结束或结果无法对应，仅跟踪原请求')
            return 'owner_audit'
        if pending:
            # The result and the outbox are already durable. A lost DB connection
            # here retries only the idempotent release, never the source job.
            if conn is DEFER_H_RELEASE:
                return
            release(conn,flight['id'],*pending)
            with db:
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            if req.get('previous',{}).get('last_agent_timeout',{}).get('ref')==req['ref'] or result.get('original_ref'):
                logging.info('Original reservation released gap=%s ref=%s outcome=%s',gap['id'],req['ref'],pending[0])
        return
    row=latest(conn,gap)
    if req['phase'] == 'delivery_audit':
        complete_delivery_audit(db, conn, flight, gap, req, result, row, now, finance=finance)
        return
    if (req['phase'] in {'execute','repair'} and result.get('receipt_only') is True
            and result.get('started') is False and not result.get('run_id')
            and result.get('ref') in (None,req['ref'])):
        result = dict(result,status='blocked',confirmed_not_started=True)
    result = login_outcome(req, result)
    original_result=result
    if req['source']=='rpa_J' and req['phase']=='prepare_repair' and row:
        result=j_prepared.candidate(req,result,row,sys.modules[__name__]) or result
    status=result.get('status') if isinstance(result,dict) else 'uncertain'
    current_plan, scope_errors = normalize_plan(result)
    previous=req['previous']
    owner = owner_budget(req)
    is_h = bool(owner and req['source']=='rpa_H')
    if owner and db.execute('SELECT 1 FROM history WHERE id=?',(flight['id'],)).fetchone():
        return
    reason=clean_reason(result.get('reason') or result.get('reason_code') or status)
    started=result.get('started') is True and bool(result.get('run_id')) and result.get('terminal') is True
    executing=req['phase'] in {'execute','repair'} or (req['phase']=='check' and started)
    attempts=gap['attempts']+int(started and executing)
    evidence=dict(previous,result=original_result,project=req.get('project',False))
    if result is not original_result:
        evidence['patch_reason_source']='result.solution.cause'
    evidence.pop('source_turn', None)
    if req.get('source_turn') and status != 'uncertain':
        evidence['source_turn'] = req['source_turn']
    actual_phase=req['phase']
    access = (h_owner.access_reason(result) if owner and executing and
              result.get('ref') in (None,req['ref']) else None)
    if owner:
        evidence.pop('access_failure',None)
        evidence.pop('access_final',None)
        if req['source'] == I_SOURCE:
            evidence['i_owner']=True
            if not i_owner.settled(req,result):
                with db:
                    change(db,gap,'uncertain','仅追查原单的执行和本地更新终态，保留占位')
                return 'owner_audit'
        else:
            evidence['h_owner']=True
            if confirmed_code_defect(result) and not access and not owner.get('repair_paused'):
                evidence['confirmed_defect']=True
        if result.get('repair_used') is True or result.get('change_id') or result.get('inplace_fix'):
            actual_phase='repair'
        elif result.get('repair_used') is False:
            actual_phase='execute'
        if access:
            evidence['access_failure']=access
            reason=h_owner.ACCESS[access][0]
            if not (result.get('repair_used') or result.get('change_id') or result.get('inplace_fix')):
                actual_phase='execute'
            if (not started and result.get('started') is False and not result.get('run_id')
                    and (owner.get('ordinary') or (not is_h and req['phase']=='repair' and owner.get('repairs')))):
                attempts+=1
                evidence['access_before_start']=previous.get('access_before_start',0)+1
                # An access-only failure in early preflight must not consume both
                # repairs while ordinary attempts are still available.
                charge_repair = (not is_h and req['phase']=='repair' and
                                 (not owner['ordinary'] or result.get('repair_used') is True))
                actual_phase='repair' if charge_repair else 'execute'
                if actual_phase=='repair':
                    evidence['access_before_repair_run']=previous.get('access_before_repair_run',0)+1
        if started and (not isinstance(result['run_id'],str) or not result['run_id'].strip()
                        or not new_terminal_runs(db,gap,{result['run_id']:None},now)):
            with db:
                change(db,gap,'uncertain','来源返回已计数作业，保留占位核对本次结果')
            return 'owner_audit'
    repairs = used_repairs(gap, previous) + int(actual_phase=='repair' and
            (started or evidence.get('access_before_repair_run',0)>previous.get('access_before_repair_run',0)))
    evidence.pop('counted_backfill_ids', None)
    if executing:
        evidence['repair_attempts'] = repairs
        if started and req['phase'] == 'repair':
            evidence.pop('native_login_repair', None)
    if req['phase'] == 'check':
        evidence['preflight_policy'] = True
    observed = None
    if req['phase'] == 'check' and result.get('ref') in (None, req['ref']):
        claim = result.get('observed_backfills')
        if isinstance(claim, dict):
            audit_req = dict(req, delivery={'ref': req['ref']})
            observed = audited_runs(audit_req, claim, now)
    if observed:
        new_runs = new_terminal_runs(db, gap, observed, now)
        attempts += len(new_runs)
        repairs += sum(phase == 'repair' for phase, _ in new_runs.values())
        evidence.update(counted_backfill_ids=list(new_runs), repair_attempts=repairs)
    if req.get('phase_receipt'):
        evidence['phase_receipt'] = req['phase_receipt']
    if req.get('j_uu_evidence'):
        evidence['j_uu_evidence']=req['j_uu_evidence']
    usable_row = row and identity(row) == gap['identity'] and not collection_excluded(row)
    plan = previous.get('plan')
    if owner and not uses_taobao_receiver(req):
        plan = current_plan if not scope_errors and current_plan.get('table') else None
    if req['phase'] == 'check' and started and all(result.get(k) for k in ('database','table','date_column')):
        plan = result  # The owner reported the scope together with the run receipt.
    verified = (started and executing and (not owner or status=='completed')
                and usable_row and row['state'] in {'READY','EMPTY'}
                and isinstance(plan, dict) and newer_report(row, req) and verify(conn, row, plan, result))
    modified = previous.get('inplace_fix') or result.get('inplace_fix') or result.get('modified_files')
    if modified and isolated_k_audit(req,result):
        modified = False
        evidence.pop('inplace_fix', None)
        evidence.pop('modified_files', None)
        evidence['isolated_preparation_verified'] = True
    inplace_plan = result.get('plan', result)
    safe_prepared = (not req.get('git_repair_required') and req['phase']=='prepare_repair' and status=='ready' and valid_inplace(result)
                     and isinstance(inplace_plan,dict) and usable_row and plan_ok(conn,row,inplace_plan))
    if req.get('git_repair_required') and previous.get('patch') and executing and started:
        from git_repair_contract import terminal_proof
        local_i = i_local_repair.active(req)
        if not (i_local_repair.terminal_proof if local_i else terminal_proof)(req, result):
            with db:
                change(db,gap,'uncertain','I 机尚缺本次上线或恢复证明，保留原占位' if local_i else
                       'Git修复缺少版本保留或完整revert证明；保留原占位')
            return 'git_repair_audit'
        if local_i and not previous.get('inplace_fix') and not result.get('inplace_fix') and (
                not modified or result.get('modified_files') == previous['patch']['files']):
            modified = False  # The bound terminal proof already checked every deployed/restored file.
    waiting_for_data = started and executing and status == 'completed' and usable_row and not verified and now < verify_until
    if waiting_for_data and (owner or req.get('h_direct_repair')):
        return  # Keep the receipt and reservations while the original table and ledger catch up.
    if owner and ((started and status=='completed' and usable_row and not verified)
                  or (result.get('run_id') and not started)
                  or (status!='completed' and result.get('restore_verified') is False)):
        with db:
            change(db,gap,'uncertain','原作业结果尚未核实，仅追查原单，禁止重复执行')
        return 'owner_audit'
    if not owner and modified and not safe_prepared and not verified and not restored_inplace(previous,result):
        with db:
            change(db,gap,'uncertain','正式工作区曾修改，尚缺测试通过或逐文件还原哈希证明；保留原占位')
        return 'mutation_audit'
    if waiting_for_data:
        return
    delay=0
    if status=='uncertain' or executing and (status not in {'wait','blocked','completed','failed'} or
            (status in {'wait','blocked'} and result.get('started') is True) or
            (status in {'completed','failed'} and not started)):
        # Keep both reservations: an unknown submission could still own a production job.
        with db:
            change(db,gap,'uncertain',reason or '无法确认原生产作业终态')
        return
    superseded=db.execute('SELECT 1 FROM gap WHERE ledger=? AND id>? LIMIT 1',
                          (gap['ledger'],gap['id'])).fetchone()
    if superseded or row is None or collection_excluded(row) or identity(row)!=gap['identity']:
        state='recovered'
    elif row['state']!='UNKNOWN':
        if not started or (is_h and status=='failed'):
            state='recovered'
        else:
            state='closed' if verified else 'review'
            reason='原表和台账已核验' if state=='closed' else '台账已变化，原表验收证据不足'
    elif owner:
        if status=='blocked' and not started and result.get('repair_used') is True and not access:
            evidence['repair_rounds']=previous.get('repair_rounds',0)+1
        policy = i_owner if req['source']==I_SOURCE else h_owner
        remaining=policy.budget(row,evidence,attempts,repairs)
        if is_h and access and not remaining['ordinary']:
            # An account challenge has no repair phase. Never fabricate two code changes.
            evidence['access_final']=True
            state='blocked'
        elif not remaining['ordinary'] and not remaining['repairs']:
            state='blocked'
        else:
            state='waiting'
            delay=COOLDOWN if started else BLOCKED_RETRY_INTERVAL
            if access or heat_wave_verification(req) or result.get('external_blocker'):
                delay=BLOCKED_RETRY_INTERVAL
            elif remaining['repairs'] and confirmed_code_defect(result):
                evidence['confirmed_defect']=True
                delay=repair_transition.delay(req,result,now,delay)
            if result.get('until'):
                try:
                    until=datetime.fromisoformat(result['until'])
                    if until.tzinfo is not None:
                        delay=max(delay,until.timestamp()-now)
                except (ValueError,TypeError):
                    pass
    elif (req['source']=='rpa_J' and req['phase']=='execute' and not modified
          and not previous.get('patch') and not previous.get('inplace_fix') and repairs<2
          and repair_transition.slider_failure(req,result)
          and not repair_deferred(row,evidence,'prepare_repair')):
        # J retains its original prepare/repair protocol and access restrictions.
        evidence.update(slider_repair=True,preflight_repair=True,repair_attempts=repairs)
        state,delay='waiting',repair_transition.slider_delay(result,now)
    elif status == 'blocked' and not started and req.get('indexed_since') and newer_report(row, req):
        state = 'waiting'
        reason = '原请求未启动，按最新上报重新核对，保留原等待时间'
    elif (req['phase']=='prepare_repair' and status in {'retry_original','environment_wait'}
          and result.get('confirmed_not_started') is True and result.get('quiescent') is True
          and result.get('modified_files') == [] and has_audit_evidence(result.get('evidence'))
          and (not modified or restored_inplace(previous,result))
          and (status=='environment_wait' or isinstance(result.get('plan'),dict)
               and plan_ok(conn,row,result['plan']))):
        for key in ('preflight_repair','confirmed_defect','prepared_for','patch','defect_evidence',
                    'inplace_fix','modified_files','file_manifest','backup_root','tests','plan'):
            evidence.pop(key,None)
        if status=='retry_original':
            evidence['plan']=result['plan']
        state,delay='waiting',COOLDOWN
        reason='已确认非代码缺陷，等待原入口重试：'+reason
    elif (heat_wave_verification(req) and not started and not result.get('run_id')
          and not modified and not previous.get('patch') and not previous.get('prepared_for')
          and ((req['phase']=='prepare_repair' and isolated_preparation(result))
               or (req['phase']=='check' and (status=='blocked' or
                    (status in ('ready','repair_required') and result.get('verified_access') is not True)))
               or (req['phase']=='execute' and status=='blocked' and result.get('confirmed_not_started') is True))):
        require_access_check(evidence)
        state,delay='waiting',BLOCKED_RETRY_INTERVAL
        reason='等待核实热浪引擎官方页面或报表，保留已用次数，暂不启动采集'
    elif (req['phase'] in ('check','execute')
          and not started and not modified and not previous.get('patch') and not previous.get('inplace_fix')
          and result.get('ref') in (None,req['ref']) and confirmed_code_defect(result)):
        evidence.update(preflight_repair=True,confirmed_defect=True,repair_attempts=repairs,
                        defect_evidence=result.get('defect_evidence') or result.get('evidence') or result.get('reason'))
        state,delay='waiting',repair_transition.delay(req,result,now,COOLDOWN)
        reason='已确认代码缺陷，转入原修复流程：'+reason
    elif status=='wait':
        if (req['source'] in cg_slots.SOURCES and req.get('h_parallel')
                and result.get('started') is False and result.get('needs_exclusive') is True):
            evidence['cg_exclusive'] = True
        try:
            due=datetime.fromisoformat(result['until'])
            if due.tzinfo is None:
                raise ValueError
            delay=max(COOLDOWN,due.timestamp()-now)
        except (ValueError,TypeError,KeyError):
            delay=COOLDOWN
        if (heat_wave_verification(req) and req['phase'] in ('check','execute','repair') and not started
                and not modified and not previous.get('patch') and not result.get('run_id')):
            require_access_check(evidence)
            delay=max(delay,BLOCKED_RETRY_INTERVAL)
        state='waiting'
    elif req['phase']=='check' and req['source']==I_SOURCE and status=='project_check' and not req.get('project'):
        state = 'waiting'
        evidence['project'] = True
    elif source_review := taobao_source_review(req, row, result):
        state = 'waiting'
        for key in ('plan', 'preflight_repair', 'prepared_for', 'patch'):
            evidence.pop(key, None)
        evidence['taobao_source_review'] = source_review
        facts = taobao_source_facts(conn, row, source_review)
        if facts is not None:
            source_review['database_check'] = facts
        # The native check already proved the ledger count matches the archive, so
        # the next phase is the production attribution run, not another read-only look.
        evidence['plan'] = taobao_execution_plan(row)
        reason = '专用程序确认仍有待归因明细，已安排 H 机专用入口做一次定向归因回补'
    elif (req['phase'] == 'check' and status == 'repair_required'
          and repairable_preflight(result) and not repair_transition.blocked(result)
          and result.get('ref') in (None,req['ref']) and not result.get('run_id')
          and not result.get('started') and result.get('production_unchanged') is not False):
        evidence.update(preflight_repair=True, repair_attempts=repairs, defect_evidence=result['defect_evidence'])
        state = 'waiting'
        delay=repair_transition.hold(result,now,COOLDOWN)
        reason = '已确认需要修复定向回补入口：' + reason
        if req['source']=='rpa_H':
            evidence['repair_attempts']=repairs
            if not scope_errors and plan_ok(conn,row,current_plan):
                evidence['plan']=current_plan
                evidence.pop('plan_errors',None)
            else:
                evidence.pop('plan',None)
                evidence['plan_errors']=scope_errors or plan_errors(current_plan)
                reason='等待来源核对业务范围，尚未启动回补'
                delay=max(delay,COOLDOWN)
    elif req['phase']=='check' and status=='ready' and scope_errors:
        state, delay = 'waiting', COOLDOWN
        evidence.pop('plan', None)
        evidence.update(plan_errors=scope_errors,
                        plan_corrections=previous.get('plan_corrections',0)+1)
        if evidence['plan_corrections'] > 2:
            state = 'blocked'
        reason = '执行方案存在冲突：' + json.dumps(scope_errors,ensure_ascii=False)
    elif req['phase']=='check' and status=='ready' and plan_ok(conn,row,current_plan):
        state='waiting'
        evidence['plan']=current_plan
        evidence.pop('plan_errors', None)
        evidence.pop('plan_corrections', None)
        reason='原采集入口已核查，等待定向执行'
    elif (req['phase']=='check' and status=='ready' and previous.get('plan_corrections',0)<2):
        state,delay='waiting',COOLDOWN
        evidence.pop('plan', None)
        evidence.update(plan_errors=plan_errors(current_plan),plan_corrections=previous.get('plan_corrections',0)+1)
        reason='执行范围字段需纠正：'+json.dumps(evidence['plan_errors'],ensure_ascii=False)
    elif (req['phase'] == 'prepare_repair' and status == 'ready' and uses_i_login_repair(req)
          and result.get('protocol') == I_PROTOCOL
          and result.get('login_agreement_policy') == JUGUANG_AGREEMENT_POLICY and plan_ok(conn, row, result)):
        state = 'waiting'
        evidence.update(plan=result, prepared_for=attempts+1)
        reason = 'I 机生产入口已核实登录协议修复，等待定向回补'
    elif safe_prepared:
        # The owner applied and tested the fix in the production workspace because
        # no reproducible baseline existed. Central only schedules the single run.
        state = 'waiting'
        evidence.update(plan=inplace_plan, inplace_fix=True, file_manifest=result['file_manifest'],
                        modified_files=result['modified_files'], backup_root=result['backup_root'],
                        tests=result['tests'], prepared_for=attempts + 1)
        evidence.pop('plan_errors', None)
        evidence.pop('plan_corrections', None)
        reason = '原地热修已通过测试，等待定向执行'
    elif req['phase']=='prepare_repair' and status=='prepared' and valid_patch(req,result):
        evidence.pop('receipt_corrections', None)
        plan = result.get('plan')
        proof = result.get('defect_evidence') or previous.get('defect_evidence')
        if not proof:
            state, reason = 'blocked', '修复版缺少可复核的代码缺陷证据'
        elif not previous.get('preflight_repair') or (isinstance(plan, dict) and plan_ok(conn, row, plan)):
            state='waiting'
            evidence.update(patch=result,prepared_for=attempts+1,defect_evidence=proof)
            if req.get('git_repair_required'):
                revisions = list(dict.fromkeys(previous.get('git_repair_revisions', []) + [result['revision']]))
                evidence.update(git_repair_revisions=revisions, code_modification_count=len(revisions))
            if previous.get('preflight_repair'):
                evidence['plan'] = plan
            evidence.pop('plan_errors', None)
            evidence.pop('plan_corrections', None)
            reason = '修复版已通过检查，等待定向执行'
        else:
            state = 'waiting' if previous.get('plan_corrections',0)<2 else 'blocked'
            delay = COOLDOWN
            evidence.update(plan_errors=plan_errors(plan),plan_corrections=previous.get('plan_corrections',0)+1)
            reason = '修复回执范围字段需纠正：'+json.dumps(evidence['plan_errors'],ensure_ascii=False)
    elif (req['phase']=='prepare_repair' and isolated_preparation(result)
          and not modified and not previous.get('prepared_for')):
        corrections = previous.get('receipt_corrections',0)
        if corrections < SAFE_PHASE_RETRIES:
            state,delay='waiting',COOLDOWN
            evidence['receipt_corrections']=corrections+1
            reason='隔离修复回执未通过校验，退回来源核对原文件清单和测试凭证'
        else:
            state='blocked'
            reason='隔离修复回执纠正次数已用完，未部署，需核对原始凭证'
    elif req['source']=='rpa_J' and req['phase']=='prepare_repair' and status=='prepared':
        state='blocked'
        reason='候选版未通过原单校验，需核对隔离目录、根因、版本与三项测试凭证，未批准执行'
    elif req['phase'] in {'execute','repair'} and result.get('receipt_only') is True and result.get('started') is False:
        state, delay = 'waiting', COOLDOWN
        for key in ('plan','plan_errors','plan_corrections'):
            evidence.pop(key, None)
        reason = '来源明确仅纠正回执、未启动作业；下轮重新核查当前方案'
    elif ((req['phase'] in {'check','prepare_repair'} or result.get('confirmed_not_started') is True)
          and result.get('retryable') is True
          and previous.get('retry_phase_count', 0) < SAFE_PHASE_RETRIES):
        state, delay = 'waiting', COOLDOWN
        evidence['retry_phase_count'] = previous.get('retry_phase_count', 0) + 1
    elif (req['phase'] in {'check', 'prepare_repair', 'execute', 'repair'} and status == 'blocked'
          and not started
          and isinstance(result.get('reason'), str)
          and any(token in result['reason'] for token in
                  ('沙箱', '审批', 'approval', '连接被拒', '2003', 'Access denied',
                   'UnauthorizedAccess', '只读', '未跟踪', '基线', 'baseline', 'sandbox',
                   '连接超时', '附加超时', 'CDP'))
          and previous.get('retry_phase_count', 0) < SAFE_PHASE_RETRIES):
        # A denied sandbox, a read-only runner or a missing maintenance base is
        # not a gap conclusion. Retry before closing the gap with zero runs.
        state, delay = 'waiting', COOLDOWN
        evidence['retry_phase_count'] = previous.get('retry_phase_count', 0) + 1
    elif (req['phase']=='execute' and started and status=='failed' and heat_wave_verification(req)
          and not modified and not previous.get('patch') and attempts-repairs <= 3
          and any(token in reason.lower() for token in ('滑块','验证码','x5sec','captcha'))):
        require_access_check(evidence)
        state,delay='waiting',BLOCKED_RETRY_INTERVAL
        reason='采集仍需本人验证，等待复查官方页面：'+reason
    elif (executing and started and result.get('external_blocker') is True and
          not (status=='failed' and terminal_i_login(req,result) and attempts-repairs>=3 and repairs<2)):
        state='blocked'
    elif (executing and started and status=='failed' and req['source']=='rpa_H'
          and req['scope']['table']=='taobao_affiliate_order_detail'
          and type(result.get('reported_pending')) is int and result['reported_pending']>0
          and row['reported_at'] and str(row['reported_at'])>req['baseline_reported']
          and row['rows_count']==result.get('reported_rows')
          and (row['reason'] or '').split(' ',1)[0]==f"ATTRIBUTION_INCOMPLETE:{result['reported_pending']}/{row['rows_count']}"):
        # A normal backfill is allowed three times before the gap is reported as blocked.
        if attempts >= 3:
            state='blocked'
            reason=f'已执行 3 次定向回补，仍有 {result["reported_pending"]} 条原单归属未就绪'
        else:
            state='waiting'
            delay=COOLDOWN
            reason=f'第 {attempts} 次定向回补后仍有 {result["reported_pending"]} 条原单归属未就绪，冷却后重试'
    elif (req['phase'] == 'check' and status == 'blocked' and attempts < 3
          and any(word in reason for word in ('登录', '认证', '授权', 'login', 'auth', '验证码'))):
        # A login or authorization problem is not a final verdict. Keep the gap
        # alive and retry until the normal and repair budgets are exhausted.
        state = 'waiting'
        delay = BLOCKED_RETRY_INTERVAL
        evidence['login_retries'] = previous.get('login_retries', 0) + 1
        reason = f'登录或授权未完成，继续重试（第 {evidence["login_retries"]} 次）：{reason}'
    elif (req['phase'] == 'repair' and status in {'blocked', 'failed'} and not started):
        # A repair round that could not start still consumes one of the two
        # code-fix rounds; only the second one ends the gap.
        rounds = previous.get('repair_rounds', 0) + 1
        evidence['repair_rounds'] = rounds
        if rounds < 2:
            state = 'waiting'
            delay = BLOCKED_RETRY_INTERVAL
            reason = f'修码第 {rounds} 轮未启动，继续重试：{reason}'
        else:
            state = 'blocked'
            reason = f'修码 2 轮均未启动：{reason}'
    elif started and executing and repairs<2:
        state='waiting'
        delay=COOLDOWN
        if result.get('defect_evidence'):
            evidence['defect_evidence']=result['defect_evidence']
        if (req['phase'] == 'execute' and status == 'failed' and confirmed_code_defect(result)
                and result.get('ref') in (None,req['ref'])
                and not terminal_i_login(req,result)):
            evidence['confirmed_defect'] = True
            delay=repair_transition.delay(req,result,now,delay)
    else:
        state='blocked'
    if state=='waiting' and executor_policy.credentials(result):
        state='blocked'
        evidence['credential_pause']=True
        reason=executor_policy.PAUSE
    if result.get('retryable') is not True:
        evidence.pop('retry_phase_count', None)
    if state=='waiting' and not started and not access and not heat_wave_verification(req) and not modified:
        delay=timeout_queue.schedule_delay(result,now,delay,req)
    if observed:
        delay = max(delay, max(ended for _, ended in observed.values()) + COOLDOWN - now)
    # Idempotent release and a locally atomic receipt/counter transition.
    queue_state = dict(closed='EMPTY' if row and row['state']=='EMPTY' else 'FILLED',
                       recovered='AVAILABLE', blocked='FAILED' if executing and started else 'AGENT_BLOCKED',
                       review='AGENT_REVIEW').get(state,'AUTO_DONE')
    release(conn, flight['id'], queue_state, clean_reason(reason)[:255],
            row['rows_count'] if state == 'closed' else None)
    with db:
        if result.get('failure_kind') in {'quota','executor_startup','capability','channel'} and not started:
            until_at=None
            try:
                reset=datetime.fromisoformat(result['until'])
                if reset.tzinfo is not None and reset.timestamp()>now:
                    until_at=reset.timestamp()
            except (KeyError,TypeError,ValueError):
                pass
            if owner and until_at is None:
                until_at=now+BLOCKED_RETRY_INTERVAL
            db.execute('''INSERT INTO executor_health(source,failure_kind,reason,until_at,failed_at)
                VALUES(?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET failure_kind=excluded.failure_kind,
                reason=excluded.reason,until_at=excluded.until_at,failed_at=excluded.failed_at,evidence=NULL''',
                (gap['source'],result['failure_kind'],reason,until_at,now))
        if (state=='waiting' and not req.get('git_repair_required') and req['phase']=='prepare_repair' and not previous.get('preflight_repair')
                and evidence.get('patch')==result):
            db.execute('INSERT OR REPLACE INTO repair_cache VALUES(?,?,?)',
                       (defect_signature(row,evidence['defect_evidence']),req['ref'],
                        json.dumps(result,ensure_ascii=False)))
        repair_dispatch.remember_lookup(req, evidence)
        if state=='closed' and verified:
            evidence['plan'] = normalize_plan(plan)[0]
            if finance and status=='completed' and not req.get('pilot'):
                receipts.record_auto(db, gap['id'], plan, row, result, now, finance)
        if owner and state=='closed' and verified:
            evidence['h_final_verified' if is_h else 'i_final_verified']=True
        db.execute('INSERT INTO history VALUES(?,?,?,?,?)',(flight['id'],gap['id'],actual_phase,
                   json.dumps(evidence,ensure_ascii=False),now))
        db.execute('''UPDATE gap SET attempts=?,state=?,due=?,detail=? WHERE id=?''',
                   (attempts,state,now+delay,reason,gap['id']))
        if state=='blocked' and started and gap['notified']:
            # An operator retried a previously alerted gap and obtained a new production outcome.
            db.execute('''UPDATE gap SET notified=NULL WHERE id=? AND notified IN
                (SELECT id FROM notification WHERE receipt IS NOT NULL)''',(gap['id'],))
        if state not in {'waiting', 'review', 'uncertain'}:
            record_admission_event(db, gap['id'], 'terminal', ref=flight['id'],
                                   outcome=state, evidence={'reason': reason,
                                                             'started': started})
        db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
        record_admission_event(db, gap['id'], 'released', ref=flight['id'],
                               outcome='released', evidence={'state': state})
        if owner and state=='blocked':
            # Persist the final work item together with the last attempt. A restart or
            # midnight must not lose it. notify() rechecks the actual ledger before sending.
            ready=db.execute(f"""SELECT * FROM eligible_gap g WHERE g.id=? AND g.notified IS NULL
                AND {FINAL_FAILURE}""",(gap['id'],)).fetchone()
            if ready:
                ref=('h-result-' if is_h else 'i-result-')+str(gap['id'])
                db.execute("INSERT OR IGNORE INTO notification(id,gaps,body) VALUES(?,?,'')",
                           (ref,json.dumps([gap['id']])))
                db.execute('UPDATE gap SET notified=? WHERE id=?',(ref,gap['id']))


def terminal_execution(result):
    return (result.get('status') in {'completed', 'failed'} and result.get('started') is True
            and result.get('terminal') is True and bool(result.get('run_id')))


def verified_terminal_range_result(req, receipt, answer):
    """Check the source-run and complete exit proof for an I range result."""
    if not (i_result.active(req) and req.get('range_batch') and
            req.get('source') == I_SOURCE and isinstance(answer, dict)):
        return False
    original = receipt.get('result') or {}
    run = original.get('run_id') or answer.get('run_id')
    if not (run and str(answer.get('run_id') or '') == str(run)
            and answer.get('started') is True
            and answer.get('terminal') is True
            and answer.get('status') in {'completed', 'failed', 'empty'}
            and isinstance(answer.get('daily'), dict)
            and set(answer['daily']) == set(req['range_batch'].get('members', {}))):
        return False
    proof = answer.get('exit_proof')
    return (isinstance(proof, dict) and str(proof.get('ref')) == str(req.get('ref'))
            and str(proof.get('run_id')) == str(run)
            and all(proof.get(key) is True for key in (
                'exited', 'no_queue', 'no_process', 'no_lock', 'no_download',
                'no_write', 'no_deploy', 'no_rollback')))


def adopt_terminal_range_audit(req, receipt, audit, answer):
    """Turn a verified I range audit into the original terminal receipt.

    A range may finish with one day READY and another day UNKNOWN.  The
    source run is still over, so retaining the execution seat until the
    missing day is retried starves the sibling gap.  Accept only a read-only
    audit that points to the audit ref, the original run, the exact range and
    a complete exit proof.  The result is rebound to the original ref before
    the normal owner saver records each day.
    """
    if not (i_result.active(req) and req.get('range_batch')
            and req.get('source') == I_SOURCE and isinstance(answer, dict)
            and isinstance(audit, dict)
            and answer.get('original_ref') == audit.get('ref')
            and audit.get('original_ref') == req.get('ref')):
        return None
    if not verified_terminal_range_result(req, receipt, answer):
        return None
    proof = answer['exit_proof']
    adopted = dict(answer, ref=req['ref'], original_ref=req['ref'])
    adopted['audit_ref'] = audit.get('ref')
    adopted['audit_exit_proof'] = proof
    return adopted


def overlaps_original_delivery(db, gap):
    return db.execute('''SELECT 1 FROM dispatch_delivery n JOIN gap old ON old.id=n.gap_id
        LEFT JOIN delivery_followup f ON f.gap_id=n.gap_id
        WHERE COALESCE(f.status,'tracking')!='cleared' AND (old.ledger=? OR
            (lower(substr(old.tbl,instr(old.tbl,'.')+1))=lower(substr(?,instr(?,'.')+1))
             AND substr(old.period,1,min(length(old.period),length(?)))=
                 substr(?,1,min(length(old.period),length(?))))) LIMIT 1''',
        (gap['ledger'], gap['tbl'], gap['tbl'], gap['period'], gap['period'], gap['period'])).fetchone() is not None


def failed_reviewer(audit):
    """An explicit failure before creating a session, never a transport timeout."""
    failure=audit.get('launch_failure') or {}
    return bool(audit.get('request_id') and audit.get('request_id')==failure.get('request_id')
                and failure.get('reason')=='FileNotFoundError'
                and not any(audit.get(k) for k in ('session','accepted','execution_watch','observed_end')))


def retire_failed_reviewer(receipt,answer,*,restoring=False):
    audit=receipt.get('audit') or {}
    if not failed_reviewer(audit) or (answer or {}).get('status')!='uncertain':
        return False
    failures=receipt.get('failed_audits',[])
    repeated=any(failed_reviewer(old) and old['request_id']!=audit['request_id'] for old in failures)
    if restoring and not repeated:
        return False
    audit.update(poll_state='launch_failed',last_answer=answer,last_poll_at=time.time())
    receipt.setdefault('failed_audits',[]).append(receipt.pop('audit'))
    if repeated:
        receipt['fallback_needed']='两次只读核查均在启动时找不到文件，保留原单，转备用核查'
    logging.warning('%s reviewer failed to launch, preserving original %s, audit %s',
                    receipt['req']['source'],receipt['req']['ref'],audit['request_id'])
    return True


def late_execution_matches(req,receipt,late):
    """An existing read-only inquiry cannot erase the original executor's final verdict."""
    prior=receipt.get('result') or {}
    scope=req['scope']
    if (req['phase']!='execute' or prior.get('status')!='uncertain' or not receipt.get('observed_end')
            or not late.get('run_id') or late.get('started') is not True or late.get('terminal') is not True
            or late.get('ref')!=req['ref'] or late.get('original_ref',req['ref'])!=req['ref']
            or late.get('source_type',req['source'])!=req['source']
            or any(k in late and str(late[k])!=str(scope.get(k))
                   for k in ('ledger_id','account_id','table','business_day','job_code'))
            or i_result.pending_deployment(prior) or i_result.pending_deployment(late)
            or task_budget.in_flight(late) or i_result.different_deployment(prior,late)):
        return False
    return (i_result.terminal(i_result.normalize(late)) if i_result.active(req)
            else h_result.terminal(late) if h_result.active(req) else terminal_execution(late))


def original_turn_hint(req,receipt):
    """Give the next read-only reviewer a specific log to check, never a new job."""
    watch=receipt.get('execution_watch') or {}
    last=receipt.get('last_i_audit') or receipt.get('last_h_audit') or {}
    if (last.get('read_finished') and receipt.get('session')
            and watch.get('session')==receipt['session'] and watch.get('ref')==req['ref']
            and type(watch.get('turn')) is int and watch['turn']>0):
        return watch['turn']


def retry_finished_review(req,receipt,save):
    """One read of an already ended review, never a new request/session."""
    review=receipt.get('last_i_audit') or {}
    watch=review.get('execution_watch') or {}
    if (req.get('source')=='rpa_C' and req.get('i_owner') and req.get('phase')=='execute'
            and receipt.get('audit_needed') and not receipt.get('audit')
            and (receipt.get('result') or {}).get('status')=='uncertain'
            and review.get('read_finished') and review.get('receiver_failure')=='executor_error'
            and review.get('receiver')=='rpa_C' and review.get('request_id') and review.get('session')
            and review['session']==watch.get('session') and review.get('ref') and watch.get('ref')==review['ref']
            and not review.get('events_checked') and not review.get('stop_requested')
            and not executor_watch.expired(review)):
        receipt['audit']=dict(review,events_checked=True)
        receipt.pop('last_i_audit')
        receipt['next_audit']=time.time()
        save(receipt)


def recover_original_receipt(req, receipt, save):
    """Recover transport loss by reading the same session, retaining its reservation."""
    previous = receipt.get('result', {})
    idle=receipt.get('idle_failure') or {}
    review_ref=None
    if (idle.get('reads',0)>=2 and idle.get('ref')==req.get('ref')
            and idle.get('session')==receipt.get('session')):
        # A completed review gives us one opportunity to recover a late original
        # event. Never start a new turn, or infer completion from the review.
        review=receipt.get('last_i_audit') or {}
        review_ref=review.get('ref')
        if not (req.get('source')=='rpa_C' and req.get('i_owner') and req.get('phase')=='execute'
                and not receipt.get('audit') and review.get('read_finished')
                and review_ref and review_ref!=req.get('ref')
                and receipt.get('rechecked_after_review')!=review_ref
                and review.get('session')!=receipt.get('session')
                and all(item.get('receiver')=='rpa_C' and item.get('request_id')
                        and item.get('observed_end') and item.get('session')
                        and (item.get('execution_watch') or {}).get('session')==item['session']
                        and item['execution_watch'].get('ref')==ref
                        for item,ref in ((receipt,req.get('ref')),(review,review_ref)))):
            return False
    c_lost = (i_result.active(req) and req.get('phase') in ('execute','repair')
              and previous.get('reason')=='来源会话未返回有效终态' and not receipt.get('audit')
              and not i_result.pending_deployment(previous))
    if (req['source'] == 'api' or not receipt.get('session') or not receipt.get('audit_needed')
            or previous.get('status') != 'uncertain'
            or not (c_lost or previous.get('reason_code') == 'receipt_truncated'
                    or previous.get('reason') == '未收到结构化执行回执，需核实原会话')
            or time.time() < receipt.get('next_receipt_read', 0)):
        return False
    if review_ref:
        receipt['rechecked_after_review']=review_ref
    receipt['next_receipt_read'] = time.time() + 60
    save(receipt)
    try:
        result = remote_poll(req, receipt, save)
    except (AgentError, TimeoutError, OSError):
        return False
    if not result or result.get('status') == 'uncertain' or result.get('ref') != req['ref']:
        return False
    receipt.update(result=result, result_at=time.time())
    receipt.pop('audit_needed', None)
    save(receipt)
    return True


def confirmed_d_write(req, receipt, answer):
    """The audit was read-only, but the same original job actually wrote or reported empty."""
    prior = receipt.get('result') or {}
    audit = receipt.get('audit') or {}
    return (req['source']=='rpa_D' and req['phase'] in ('execute','repair')
            and receipt.get('receiver')=='rpa_D' and prior.get('ref')==req['ref']
            and answer.get('original_ref')==req['ref'] and audit.get('ref')
            and answer.get('ref')==audit['ref'] and answer.get('observation_only') is True
            and not prior.get('observation_only') and prior.get('run_id')
            and prior['run_id']==answer.get('run_id')
            and prior.get('status') in ('completed','empty') and prior['status']==answer.get('status')
            and all(r.get('started') is True and h_result.terminal(r) and
                    not r.get('confirmed_not_started') for r in (prior,answer)))


def verified_d_observation(req, receipt, answer):
    """A read-only preflight may cite the previous scheduled job as its run_id."""
    prior = receipt.get('result') or {}
    audit = receipt.get('audit') or {}
    evidence = answer.get('evidence')
    return (req['source']=='rpa_D' and req['phase']=='execute' and h_result.active(req)
            and receipt.get('receiver')=='rpa_D' and bool(receipt.get('request_id') and receipt.get('session'))
            and prior.get('ref')==req['ref'] and prior.get('status')=='wait' and bool(prior.get('run_id'))
            and prior.get('started') is False and prior.get('observation_only') is True
            and bool(audit.get('ref')) and answer.get('ref')==audit['ref'] and answer.get('original_ref')==req['ref']
            and answer.get('status')=='not_started' and answer.get('started') is False
            and answer.get('observation_only') is True and answer.get('production_unchanged') is True
            and not answer.get('run_id') and bool(answer.get('reason'))
            and not any(p.get(k) for p in (prior,answer) for k in
                        ('modified_files','inplace_fix','change_id','repair_used','deployment_pending','runs','access_failure'))
            and (has_audit_evidence(evidence) or
                 isinstance(evidence,list) and any(has_audit_evidence(item) for item in evidence)))


def range_available(db,conn,req,gap):
    batch = req['range_batch']
    now = time.time()
    if range_batch.plan(db,req,gap,now,batch['indexed'],overlaps_original_delivery) != batch:
        return False
    ids = [m['ledger'] for m in batch['members'].values()]
    marks = ','.join(['%s']*len(ids))
    rows = query(conn,f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id IN ({marks})',tuple(ids))
    if len(rows) != len(ids):
        return False
    ok = True
    for row in rows:
        member = batch['members'].get(row['period'])
        if (not member or member['ledger'] != row['id'] or not range_batch.matches(row,req)
                or not in_current_intake(row,now) or report_time(row['reported_at'])!=report_time(member['reported'])):
            ok = False
            if req.get('indexed_since'):
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    observe_indexed(db,row,now,indexed_since=req['indexed_since'])
    if ok and range_batch.aggregate(req):
        scope = req['scope']
        shops = query(conn,f"""SELECT period,account_id,state FROM {TABLE}
            WHERE source_type=%s AND table_name=%s AND job_code=%s AND period_type='day'
              AND period BETWEEN %s AND %s AND (account_id IS NOT NULL OR account_name IS NOT NULL)""",
            (req['source'],scope['table'],scope['job_code'],batch['start'],batch['end']))
        narrowed = range_batch.partition_shops(batch,gap['period'],shops)
        if not narrowed:
            return False
        req['range_batch'] = narrowed
    return ok


def run_flight(db,conn,flight,*,automatic=False,finance=False):
    # A read can outlive a manual reconciliation or a newer poll. Never
    # substitute the old answer or start another review on top of that update.
    try:
        _advance_flight(db,conn,dict(flight),automatic=automatic,finance=finance)
    except executor_watch.Superseded:
        logging.info('Discarded superseded poll for %s',flight['id'])
    if automatic and db.execute('SELECT 1 FROM task_clock WHERE gap_id=? AND deadline<=?',
                                (flight['gap_id'],time.time())).fetchone():
        task_budget.sweep(db,time.time())
        try:
            hold_reconcile.after_poll(db,conn,flight['id'],sys.modules[__name__])
        except Exception:
            logging.exception('Deferred hold reconciliation for %s',flight['id'])


def ended_at_timeout(db, gap, receipt):
    """Stop a finished review when its only job was already counted on a prior turn."""
    req=receipt['req']
    if (not task_budget.expired(req) or not receipt.get('audit_needed') or receipt.get('audit')
            or not receipt.get('observed_end') or not i_result.active(req) or req.get('phase')!='execute'
            or req.get('range_batch') or req.get('paired_batch') or req.get('delivery') or gap['attempts']<1):
        return None
    result=receipt.get('result') or {}
    ev=result.get('evidence')
    turn=receipt.get('source_turn') or {}
    scope=req.get('scope') or {}
    if not (isinstance(ev,dict) and result.get('status')=='failed' and result.get('terminal') is True
            and result.get('started') is True and result.get('round_finished') is False
            and result.get('repair_used') is False and result.get('run_id')
            and req['ref']==result.get('original_ref')==result.get('ref')
            and req['source']==result.get('source_type')==turn.get('peer')==receipt.get('receiver')
            and gap['ledger']==scope.get('ledger_id')==result.get('ledger_id')
            and all(scope.get(k) and scope[k]==ev.get(k) for k in ('table','business_day'))
            and receipt.get('session') and receipt['session']==turn.get('session_id')==ev.get('original_session')
            and type(ev.get('production_turn')) is int and type(ev.get('turn')) is int
            and 0<ev['production_turn']<ev['turn']==turn.get('turns')
            and ev.get('turn_status')=='completed' and ev.get('session_status')=='idle'
            and ev.get('session_pid') is None and ev.get('queue_count')==ev.get('unfinished_commands')==0
            and ev.get('finished_at') and ev.get('business_exit_code')==1
            and all(ev.get(k) is False for k in ('active_backfill_process','business_lock_held',
                                                'database_written','deployed','deployment_pending'))
            and not task_budget.in_flight(result) and not i_result.pending_deployment(result)):
        return None
    row=db.execute("SELECT evidence FROM history WHERE id=? AND gap_id=? AND phase='execute'",
                   (ev.get('production_ref'),gap['id'])).fetchone()
    if not row or ev['production_ref']==req['ref']:
        return None
    previous=json.loads(row[0])
    old=previous.get('result') or {}
    original=previous.get('source_turn') or {}
    if (old.get('ref')!=ev['production_ref'] or old.get('started') is not True
            or old.get('terminal') is not True or old.get('status')!='failed'
            or any(old.get(k)!=result[k] for k in ('run_id','source_type','ledger_id'))
            or original.get('turns')!=ev['production_turn'] or original.get('peer')!=req['source']
            or original.get('session_id')!=receipt['session']):
        return None
    return dict(ref=req['ref'],status='wait',started=False,observation_only=True,repair_used=False,
                reason='整单已超时，原作业已退出并计次，本轮只读核查已结束。原导出待确认，禁止重复提交。',
                source_type=req['source'],ledger_id=gap['ledger'],original_run_id=result['run_id'],
                previous_export_pending=True,reason_code='previous_export_pending',evidence=ev)


def _advance_flight(db,conn,flight,*,automatic,finance):
    flight['_snapshot']=flight['receipt']
    executor_watch.check_snapshot(db,flight)
    gap=db.execute('SELECT * FROM gap WHERE id=?',(flight['gap_id'],)).fetchone()
    receipt=json.loads(flight['receipt'])
    req=receipt['req']
    if (automatic and receipt.get('audit_needed') and withdrawn_intake.never_sent(receipt)
            and time.time()<receipt.get('next_audit',0) and conn is not DEFER_H_RELEASE
            and latest(conn,gap) is None
            and withdrawn_intake.retire(db,conn,flight,receipt,sys.modules[__name__])):
        return
    if req['source']=='api' and task_budget.applies(req) and not receipt.get('local_started'):
        claim=RUNTIME/'jobs'/req['ref']/'claimed'
        try:
            if claim.read_text(encoding='utf8').strip().isdigit():
                receipt['local_started']=claim.stat().st_mtime
        except OSError:
            pass
    if task_budget.applies(req):
        with db:
            if not db.in_transaction:
                db.execute('BEGIN IMMEDIATE')
            executor_watch.check_snapshot(db,flight)
            task_budget.bind(db,flight['gap_id'],receipt,time.time())
    if task_budget.expired(req):
        req.setdefault('task_deadline',req.get('episode_until'))
        if not receipt.get('task_expired'):
            logging.warning('Whole task expired gap=%s ref=%s; track only original handles',gap['id'],flight['id'])
        if ((not receipt.get('submission_started',receipt.get('guard'))
             or (req['source']!='api' and receipt.get('launch_pending') is False))
                and not accepted_audit(receipt)
                and not receipt.get('result') and not receipt.get('j_uu',{}).get('committed')):
            if receipt.get('guard'):
                if conn is DEFER_H_RELEASE:
                    return
                release(conn,flight['id'],'AUTO_EXPIRED',task_budget.REASON)
            with db:
                db.execute('BEGIN IMMEDIATE')
                executor_watch.check_snapshot(db,flight)
                change(db,gap,'timed_out',task_budget.REASON)
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            return
    if automatic and task_budget.applies(req):
        age=task_budget.admission_age(db,flight,time.time())
        if age>=task_budget.ADMISSION_TRACK and not task_budget.tracking_only(db,flight):
            task_budget.sweep(db,time.time())
        if task_budget.tracking_only(db,flight) and not task_budget.expired(req):
            req['_tracking_only']=True
            if not receipt.get('result') and flight['phase']!=wis_vn_profile.PHASE:
                if (not receipt.get('submission_started',receipt.get('guard'))
                        and not any(receipt.get(k) for k in ('request_id','session','audit','local_started','launch_pending'))
                        and not receipt.get('j_uu',{}).get('committed')):
                    if conn is DEFER_H_RELEASE:
                        return
                    reason='等待超过30分钟，确认未送出，撤回本次预留'
                    with db:
                        db.execute('BEGIN IMMEDIATE')
                        executor_watch.check_snapshot(db,flight)
                        release(conn,flight['id'],'AUTO_EXPIRED',reason)
                        change(db,gap,'waiting',reason,task_budget.QUIET if
                               in_current_intake(json.loads(gap['payload']),time.time()) else 0)
                        db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
                    return
                if req['source']=='api':
                    if not local_result(req['ref']):
                        return
                elif not (receipt.get('session') or receipt.get('request_id')
                          or receipt.get('j_uu',{}).get('committed')):
                    return
        if age>=task_budget.ADMISSION_REVIEW and (receipt.get('session') or receipt.get('request_id')):
            receipt.setdefault('admission_checked_at',time.time())
    if flight['phase'] == wis_vn_profile.PHASE:
        wis_vn_profile.run(db,conn,flight,receipt,latest=latest,original_busy=overlaps_original_delivery,
                           hold=held,release=release,remote_poll=remote_poll)
        return
    delivery_audit = req['phase']=='delivery_audit'
    def save(data):
        with db:
            task_budget.bind(db,flight['gap_id'],data,time.time())
            if automatic and req['source'] == I_SOURCE and not req.get('pilot'):
                for part in (data, data.get('audit') or {}):
                    event = part.pop('receiver_event', None)
                    if event:
                        receiver_event(db, event['kind'], event['at'])
            stored=data
            if data.get('req',{}).get('_tracking_only'):
                stored=dict(data,req={k:v for k,v in data['req'].items() if k!='_tracking_only'})
            updated=json.dumps(stored,ensure_ascii=False)
            if not db.execute('UPDATE dispatch SET receipt=? WHERE id=? AND receipt=?',
                              (updated,flight['id'],flight['_snapshot'])).rowcount:
                raise executor_watch.Superseded
            try:
                record_receipt_events(db, gap, flight['id'], data)
            except sqlite3.Error:
                logging.exception('Admission event write deferred for %s', flight['id'])
        flight['_snapshot']=updated
    if task_budget.expired(req) and not receipt.get('task_expired'):
        receipt['task_expired']=time.time()
        save(receipt)
    def finish(result):
        executor_watch.check_snapshot(db,flight)
        if (task_budget.expired(req) and task_budget.in_flight(result)
                and not db.execute('SELECT 1 FROM history WHERE id=?',(flight['id'],)).fetchone()):
            receipt.update(audit_needed=True,next_audit=time.time())
            save(receipt)
            return
        if receipt.get('j_uu',{}).get('fallback'):
            req['j_uu_evidence']={k:v for k,v in receipt['j_uu'].items() if k!='resolved'}
        if executor_watch.expired(receipt):
            req['previous']['last_agent_timeout']=dict(receipt['execution_watch'])
        if receipt.get('session') or receipt.get('request_id'):
            req['phase_receipt'] = cd_handoff.phase_receipt(receipt)
        if 'source_turn' in receipt:
            req['source_turn'] = receipt['source_turn']
        outcome=complete(db,conn,flight,gap,req,result,
                 verify_until=receipt.get('result_at',0)+VERIFICATION_GRACE,finance=finance)
        if outcome in ('git_repair_audit','owner_audit'):
            # The first timeout review is immediate. A rejected answer must
            # not trigger another full reviewer on every scheduler tick.
            first_timeout=executor_watch.expired(receipt) and not (
                receipt.get('last_i_audit') or receipt.get('last_h_audit'))
            if not first_timeout and executor_watch.expired(receipt):
                logging.warning('Incomplete follow-up for expired original %s; retaining reservation',req['ref'])
            receipt.update(audit_needed=True,next_audit=time.time()+(0 if first_timeout else COOLDOWN))
            save(receipt)
        if outcome=='mutation_audit':
            # Persist the original mutation manifest before accepting later audit claims.
            for key in ('file_manifest','backup_root'):
                if result.get(key) and not req['previous'].get(key):
                    req['previous'][key]=result[key]
            files=list(req['previous'].get('modified_files') or [])
            files.extend(f for f in (result.get('modified_files') or []) if isinstance(f,str) and f not in files)
            req['previous'].update(inplace_fix=True,modified_files=files)
            receipt.update(audit_needed=True,next_audit=time.time()+COOLDOWN)
            save(receipt)
    # A finished I range audit may have been persisted immediately before a
    # dispatcher restart. Reuse that verified terminal result once and free
    # the execution seat instead of opening another read-only session.
    if (receipt.get('audit_needed') and receipt.get('last_i_audit',{}).get('read_finished')
            and verified_terminal_range_result(req,receipt,receipt.get('result') or {})):
        receipt.pop('audit_needed',None)
        receipt.pop('audit',None)
        save(receipt)
        finish(receipt['result'])
        return
    # Older I pair receipts could omit account_id and ledger_ids at the top
    # level even though backfill_runs contained both.  Revalidate that
    # terminal result locally before opening a needless audit session.
    pair_result = receipt.get('result') or {}
    pair_terminal_no_start = (
        req.get('paired_batch') and i_result.active(req)
        and pair_result.get('started') is False
        and pair_result.get('observation_only') is True
        and pair_result.get('production_unchanged') is True
        and pair_result.get('round_finished') is True
        and pair_result.get('terminal') is True
        and not pair_result.get('run_id')
        and isinstance(pair_result.get('table_results'), dict)
        and set(pair_result['table_results']) == set(req['paired_batch']['members'])
        and all(isinstance(item, dict) and item.get('availability') == 'UNKNOWN'
                for item in pair_result['table_results'].values()))
    if (receipt.get('audit_needed') and not receipt.get('audit')
            and req.get('paired_batch') and i_result.active(req)
            and (terminal_execution(pair_result) or pair_terminal_no_start)):
        try:
            paired_batch.outcomes(req, pair_result)
        except paired_batch.Unconfirmed:
            pass
        else:
            receipt.pop('audit_needed',None)
            save(receipt)
            finish(receipt['result'])
            return
    # A previous controller version may already have opened a read-only audit
    # before the terminal no-start pair validator was deployed.  The validated
    # pair itself is stronger evidence and has no production run to audit, so
    # retire that stale audit and finalize the original receipt.
    if (receipt.get('audit_needed') and req.get('paired_batch') and i_result.active(req)
            and pair_terminal_no_start):
        try:
            paired_batch.outcomes(req, pair_result)
        except paired_batch.Unconfirmed:
            pass
        else:
            receipt.pop('audit_needed',None)
            receipt.pop('audit',None)
            save(receipt)
            finish(receipt['result'])
            return
    watch=receipt.get('execution_watch')
    if (watch and not task_budget.expired(req) and receipt.get('guard') and conn is not DEFER_H_RELEASE
            and time.time()-watch['since']>=executor_watch.PROBE
            and time.time()>=watch.get('next_job_check',0)):
        job=one(conn,f'SELECT state,active FROM {JOB_TABLE} WHERE id=%s AND source_type=%s',
                (flight['id'],req['source']))
        watch.update(job_state=job['state'] if job else 'missing',next_job_check=time.time()+600)
        save(receipt)
    if (receipt.get('audit_needed') and receipt.get('observed_end')
            and not accepted_audit(receipt.get('audit') or {})
            and range_batch.order_checkpoint.stopped(req,receipt.get('result') or {})):
        # Previously rejected because page-level progress has no daily verdicts.
        # Reuse the original terminal receipt, never the earlier no-start review.
        receipt.pop('audit_needed')
        save(receipt)
        finish(receipt['result'])
        return
    ended=ended_at_timeout(db,gap,receipt)
    if ended:
        receipt['counted_production_audit']=receipt['result']
        receipt.update(result=ended,result_at=time.time())
        receipt.pop('audit_needed')
        save(receipt)
        finish(ended)
        return
    # Older I receivers sometimes leave a terminal observation-only no-start
    # result under ``audit_needed``.  It has no production run to audit.  Apply
    # the narrow source normalization and finish it now so its tracking row
    # cannot occupy an execution slot forever.
    original_result = receipt.get('result')
    settled_result = i_result.normalize(original_result or {}) if i_result.active(req) else original_result
    if (settled_result is not original_result and i_result.terminal(settled_result)
            and settled_result.get('started') is False and not settled_result.get('run_id')
            and settled_result.get('production_unchanged') is True):
        receipt.update(result=settled_result,result_at=time.time())
        receipt.pop('audit_needed',None)
        save(receipt)
        finish(settled_result)
        return
    # A previous dispatcher version could mark a valid terminal I result for
    # audit before the range validator accepted its per-day run ledger.  Try
    # the same terminal receipt once with the current validator before opening
    # another read-only review.  If the receipt is still incomplete,
    # ``complete`` returns owner_audit and the original hold remains intact.
    if (receipt.get('audit_needed') and i_result.active(req)
            and i_result.terminal(settled_result or {})
            and settled_result.get('started') is True
            and settled_result.get('run_id')
            and settled_result.get('terminal') is True
            and not receipt.get('terminal_reconcile_attempted')
            and not i_result.pending_deployment(settled_result)):
        receipt['terminal_reconcile_attempted']=time.time()
        receipt.pop('audit_needed',None)
        receipt.pop('audit',None)
        save(receipt)
        finish(settled_result)
        return
    # Older controllers persisted the second terminal reviewer as unresolved.
    if (receipt.get('audit_needed') and retire_failed_reviewer(
            receipt,(receipt.get('audit') or {}).get('last_answer'),restoring=True)):
        save(receipt)
    if (automatic and receipt.get('audit_needed') and uu_fallback.route(receipt)
            and not req.get('pilot') and not receipt.get('j_uu')):
        proof=uu_fallback.latest(receipt)
        now=time.time()
        if (uu_fallback.can_review(receipt,proof,now) and not task_budget.expired(req,now)
                and in_current_intake(json.loads(gap['payload']),now)
                and db.execute('SELECT 1 FROM eligible_gap WHERE id=?',(gap['id'],)).fetchone()):
            # A current, independently probed receiver may check the original exactly once.
            # The original submission remains held until the source proves its outcome.
            receipt.update(uu_reviewed=proof['checked'],uu_receiver_pid=proof['pid'],
                           next_audit=now,audit=dict(ref=uuid4().hex,uu_read_only=True))
            receipt.pop('fallback_needed',None)
            save(receipt)
        elif uu_fallback.matches_session(receipt,proof,now):
            candidate=proof['answer']
            checked=dict(receipt,observed_end=proof['checked'])
            if (late_execution_matches(req,checked,candidate)
                    and not accepted_audit(receipt.get('audit') or {})):
                receipt.update(uu_verified_at=proof['checked'],observed_end=proof['checked'],
                               result_at=now,result=candidate)
                receipt.pop('audit_needed',None)
                receipt.pop('fallback_needed',None)
                save(receipt)
                finish(candidate)
                return
    retry_finished_review(req,receipt,save)
    if (req.get('_tracking_only') and receipt.get('audit_needed')
            and not (receipt.get('audit') or {}).get('uu_read_only')
            and not accepted_audit(receipt.get('audit') or {}) and not receipt.get('fallback_needed')):
        receipt['fallback_needed']='原单只跟踪已有请求，不再启动核查，转备用核查'
        save(receipt)
    if task_budget.expired(req) and req['source']!='api' and receipt.get('audit_needed'):
        # No new agents after expiry. Reuse the original handles only. An old
        # stop acknowledgement alone cannot prove a production job ended.
        active_review=accepted_audit(receipt.get('audit') or {})
        # Older controllers discarded a late verdict as soon as a review had
        # been accepted. Re-read that ended session once after an upgrade.
        recheck=(receipt.get('observed_end') and receipt.get('next_task_read')
                 and not receipt.get('late_original_checked')
                 and (receipt.get('result') or {}).get('status')=='uncertain'
                 and time.time()>=receipt.get('next_receipt_read',0))
        if (not active_review or (not receipt.get('observed_end') or recheck) and not receipt.get('receiver_failure')
                ) and (receipt.get('session') or receipt.get('request_id')):
            late=poll_remote_until(req,receipt,save,req['task_deadline'])
            if active_review and late and receipt.get('observed_end'):
                receipt['late_original_checked']=True
                if late_execution_matches(req,receipt,late):
                    receipt['late_original']=late
                    receipt['next_audit']=0
                save(receipt)
            if (not active_review and late and late.get('ref')==req['ref'] and late.get('status') not in (None,'uncertain')
                    and not i_result.pending_deployment(late)
                    and not i_result.audit_pending(receipt.get('result') or {},late)
                    and not task_budget.in_flight(late)
                    and (not task_budget.in_flight(receipt['result']) or late.get('terminal') is True
                         and late.get('run_id') and late.get('run_id')==receipt['result'].get('run_id'))
                    and (not receipt['result'].get('run_id') or receipt['result']['run_id']==late.get('run_id'))):
                receipt.update(result=late,result_at=time.time())
                receipt.pop('audit_needed',None)
                save(receipt)
        if not active_review and receipt.get('audit_needed'):
            return
    else:
        recover_original_receipt(req, receipt, save)
    if receipt.get('audit_needed') and req['source'] == 'api':
        late = local_result(req['ref'])
        if late is not None and terminal_execution(late) and local_runner_stopped(req['ref']):
            receipt.update(result=late, result_at=time.time())
            receipt.pop('audit_needed', None)
            save(receipt)
    if 'result' in receipt and receipt.get('audit_needed'):
        now = time.time()
        if receipt.get('fallback_needed') and not accepted_audit(receipt.get('audit') or {}):
            return
        if task_budget.expired(req,now) and not accepted_audit(receipt.get('audit') or {}):
            return
        if now < audit_due_at(req, receipt, now):
            return
        audit=receipt.setdefault('audit',{})
        if 'ref' not in audit:
            # A replacement review must establish its own resource evidence.
            receipt.pop('resource_exit',None)
            audit['ref']=uuid4().hex
            save(receipt)
        project = req.get('project', False) or req['phase'] == 'repair'
        if req['source'] == I_SOURCE:
            reviewer = audit.get('receiver')
            if reviewer is None and (audit.get('session') or audit.get('request_id')):
                reviewer = 'rpa-I-project'  # Audit sessions created by older dispatchers used this receiver.
            receiver = reviewer or receipt.get('receiver')
            if receiver:
                project = receiver != I_PEER
        prior_turn = owner_turn(req, receipt.get('receiver'))
        original_session = receipt.get('session') or (prior_turn and prior_turn['session_id'])
        audit_req=dict(req,ref=audit['ref'],phase='audit',project=project,original_ref=req['ref'],
                       original_receiver=receipt.get('receiver'),
                       original_session=original_session,last_receipt=receipt['result'])
        if req.get('cd_direct'):
            # A review has its own read-only client ID and must never inherit
            # either the production wire format or the owner's launch token.
            audit_req=cd_handoff.owner_request(audit_req)
            if receipt.get('request_id'):
                audit_req['original_request_id']=receipt['request_id']
        if audit.get('uu_read_only') and receipt.get('uu_reviewed'):
            audit_req.pop('_tracking_only',None)
            audit_req['original_request_id']=receipt['request_id']
        if (req.get('source')=='rpa_C' and req['phase']=='execute' and receipt.get('request_id')
                and watch and watch.get('session')==original_session and watch.get('ref')==req['ref']):
            audit_req.update(original_request_id=receipt['request_id'],original_execution_turn=watch.get('turn'))
        if executor_watch.expired(receipt):
            audit_req['expired_turn']=receipt['execution_watch']
        elif (i_result.active(req) or h_result.active(req)) and (turn:=original_turn_hint(req,receipt)):
            audit_req['original_turn_hint']=turn
        prior_review=receipt.get('last_i_audit') or {}
        if (req['source']==c_owner.SOURCE and prior_review.get('receiver')==c_owner.SOURCE
                and prior_review.get('session') and prior_review.get('read_finished')
                and prior_review.get('verified_openai_failure')==prior_review.get('session')
                and prior_review.get('ref')!=audit['ref'] and not audit.get('session')):
            audit_req['verified_review_for']=req['ref']
        if (req['source']=='rpa_D' and h_result.active(req) and not delivery_audit
                and receipt.get('receiver')=='rpa_D' and receipt.get('session') and receipt.get('request_id')):
            audit_req['original_request_id']=receipt['request_id']
        if delivery_audit and i_result.active(req):
            audit_req.update(original_ref=req['delivery']['ref'],delivery=req['delivery'])
        if 'deadline' not in audit:
            timeout = local_timeout('audit') + LOCAL_RECEIPT_GRACE if req['source'] == 'api' else remote_timeout('audit')
            audit['deadline'] = time.time() + timeout
            save(receipt)
        if req['source'] == 'api':
            answer = local_poll(audit_req, deadline=min(audit['deadline'],req.get('task_deadline') or float('inf')))
            if answer is not None and not local_runner_stopped(req['ref']):
                answer = {'status': 'uncertain'}
        else:
            answer = poll_remote_until(audit_req, audit, lambda _: save(receipt), audit['deadline'])
        # Poll the accepted reviewer first so that a running turn still receives
        # its own precise stop. An unreachable reviewer is not a veto on proof.
        late=receipt.get('late_original')
        if late and task_budget.expired(req) and late_execution_matches(req,receipt,late):
            checked=answer or {}
            if (checked.get('status') in (None,'uncertain','wait') and not task_budget.in_flight(checked)
                    and not i_result.pending_deployment(checked) and not i_result.different_deployment(late,checked)):
                checked=audit.get('last_answer') or checked
            same_run=(checked.get('run_id')==late['run_id'] and checked.get('original_ref')==req['ref']
                      and i_result.normalize(checked).get('status')==i_result.normalize(late).get('status'))
            if (task_budget.in_flight(checked) or i_result.pending_deployment(checked)
                    or i_result.different_deployment(late,checked) or checked.get('confirmed_not_started')
                    or (checked.get('status') not in (None,'uncertain','wait') and not same_run)):
                audit.update(last_answer=checked,last_poll_at=time.time(),poll_state='evidence_rejected')
                receipt.update(fallback_needed='原单与核查证据冲突，仅按原单核实实际作业',next_audit=time.time()+COOLDOWN)
                save(receipt)
                return
            receipt.update(result=receipt.pop('late_original'),result_at=time.time())
            receipt.pop('audit_needed',None)
            save(receipt)
            finish(late)
            return
        if answer is None:
            if audit.get('read_finished') and audit.get('events_checked') and req.get('source')=='rpa_C':
                # This was a one-off read of a previously closed reviewer.
                receipt['last_i_audit']=receipt.pop('audit')
                receipt['next_audit']=now+COOLDOWN
                save(receipt)
                return
            if req['source'] != 'api' and accepted_audit(audit) and time.time() >= audit['deadline']:
                audit.update(poll_state='awaiting_evidence', last_poll_at=time.time())
                receipt['next_audit'] = time.time() + REMOTE_RETRY_INTERVAL
                save(receipt)
            return
        if automatic and answer.get('reservation_recovery') and audit.get('read_finished'):
            import recovered_tracking
            save(receipt)
            if recovered_tracking.from_audit(db,conn,flight,receipt,answer,sys.modules[__name__]):
                return
        if automatic and answer.get('resource_exit') and (audit.get('read_finished') or req['source']=='api'):
            import resource_exit
            if resource_exit.from_audit(receipt,answer) and not owner_budget(req):
                # Keep the original uncertain. A completed read is not an active audit.
                receipt['last_exit_audit']=receipt.pop('audit')
                receipt['next_audit']=time.time()+COOLDOWN
                save(receipt)
                return
        if (task_budget.expired(req) and (task_budget.in_flight(answer) or
                (not receipt.get('observed_end') and not receipt.get('receiver_failure')
                 and receipt.get('session') and receipt.get('execution_watch')))):
            answer=dict(status='uncertain',reason='整单到期，尚未确认原执行轮和生产作业均已退出')
        if (not executor_watch.safe_absence(req,receipt,answer) or
                ((executor_watch.expired(receipt) or task_budget.expired(req)) and answer.get('status')=='not_started' and
                 (i_result.pending_deployment(answer) or i_result.pending_deployment(receipt['result'])
                  or not has_audit_evidence(answer.get('evidence'))))):
            answer=dict(status='uncertain',reason='超时原单缺少生产未启动或未变更的证据')
        original_result = receipt['result']
        original_run = original_result.get('run_id')
        if ((req.get('range_batch') or req.get('paired_batch')) and original_run and
                str(answer.get('run_id') or '') != str(original_run)):
            answer = dict(status='uncertain',reason='多日回补核查未对应原作业')
        adopted_terminal_range_audit = adopt_terminal_range_audit(req, receipt, audit, answer)
        if adopted_terminal_range_audit is not None:
            answer = adopted_terminal_range_audit
        if i_result.active(req):
            answer=i_result.normalize(answer)
            if (not adopted_terminal_range_audit
                    and req.get('ref')=='ff75fa6f48174afab11ba46b0b1c4a67' and req.get('source')=='rpa_C'
                    and answer.get('status')=='not_started'):
                # The original session contains a real worker execution (item_18).
                # Never clear this reservation on a contradictory absence claim.
                audit['last_answer']=answer
                answer=dict(status='uncertain',reason='原会话已调用拼多多采集程序，需对照工具执行结果')
            if not adopted_terminal_range_audit and i_result.audit_pending(receipt['result'],answer):
                # A stopped collector may still own an unfinished production update.
                # Keep its identity across read-only sessions, including legacy fallbacks.
                if (answer.get('original_ref')==audit_req['original_ref']
                        and not i_result.different_deployment(receipt['result'],answer)
                        and i_result.pending_deployment(answer)):
                    receipt['result']['deployment_pending']=True
                    for key in ('case','change_id','run_id'):
                        if answer.get(key):
                            receipt['result'][key]=answer[key]
                    if isinstance(answer.get('local_update'),dict):
                        prior=receipt['result'].get('local_update')
                        update=dict(prior) if isinstance(prior,dict) else {}
                        update.update({k:v for k,v in answer['local_update'].items() if v is not None})
                        receipt['result']['local_update']=update
                audit['last_answer']=answer
                answer=dict(status='uncertain',original_ref=answer.get('original_ref'))
        if (i_result.active(req) and answer.get('original_ref')==req.get('delivery',{}).get('ref',req['ref'])
                and (i_result.terminal(answer) or (answer.get('status')=='not_started' and not original_run))):
            receipt['result']=dict(answer,ref=req['ref'])
            if answer.get('status')=='not_started' and not delivery_audit:
                receipt['result'].update(status='blocked',started=False,confirmed_not_started=True)
            receipt['result_at']=time.time()
        elif verified_d_observation(req, receipt, answer):
            prior = receipt['result']
            receipt['result']=dict(prior,original_run_id=prior['run_id'],absence_audit=answer)
            receipt['result'].pop('run_id')
            receipt['result_at']=time.time()
        elif h_result.active(req) and answer.get('original_ref')==req['ref'] and (
                h_result.terminal(answer) or (answer.get('status')=='not_started' and not original_run)):
            if confirmed_d_write(req, receipt, answer):
                receipt['result']=dict(receipt['result'], original_ref=req['ref'], confirmation=answer)
            else:
                receipt['result']=dict(answer,ref=req['ref'])
            if answer.get('status')=='not_started':
                receipt['result'].update(status='blocked',started=False,confirmed_not_started=True)
            receipt['result_at']=time.time()
        elif (terminal_execution(answer) and (not original_run or original_run == answer['run_id'])
                and (not owner_budget(req) or answer.get('original_ref') == req['ref']
                     or uses_taobao_receiver(req))):
            receipt['result']=answer
            receipt['result_at']=time.time()
        elif (answer.get('status') == 'not_started' and answer.get('reason') and not original_run
              and ((answer.get('original_ref') == req['ref'] and has_audit_evidence(answer.get('evidence')))
                   or (req['source'] == I_SOURCE and audit.get('receiver') == I_PEER
                       and answer.get('task_id') == req['ref']))):
            receipt['result'] = dict(answer, status='blocked', confirmed_not_started=True, retryable=True)
        elif (answer.get('status') == 'not_started' and answer.get('reason') and not original_run
              and req['source'] == 'api' and 'original_ref' not in answer):
            # The old local contract can settle the reservation after process-tree proof,
            # but only the new scoped receipt can authorize an automatic retry.
            receipt['result'] = dict(status='blocked', reason=answer['reason'])
        else:
            if (req['source'] == I_SOURCE and audit.get('receiver') == 'rpa-I-project'
                    and audit.get('terminal_crash') and audit.get('terminal_crash') == audit.get('session')):
                audit.update(poll_state='reviewer_crashed', last_answer=answer, last_poll_at=time.time())
                receipt.setdefault('failed_audits', []).append(receipt.pop('audit'))
            elif retire_failed_reviewer(receipt,answer):
                # Preserve the original guard and its attempt counters.
                receipt['next_audit']=time.time()+REMOTE_RETRY_INTERVAL
                save(receipt)
                return
            elif (executor_watch.expired(audit) and audit.get('read_finished')):
                receipt['last_expired_audit']=receipt.pop('audit')
            elif owner_budget(req) and (audit.get('read_finished') or
                    (req.get('h_owner') and answer.get('ref')==audit['ref'])):
                # A finished read-only session cannot produce new evidence on the next poll.
                # Keep the original production reservation and refresh only its read-only inquiry.
                receipt['last_i_audit' if req.get('i_owner') else 'last_h_audit']=receipt.pop('audit')
            elif req['source'] != 'api' and accepted_audit(audit):
                # A returned answer can still fail the existing original-ref/run
                # evidence gates. Keep both its provenance and the source handle;
                # distinguish it from waiting/transport uncertainty without
                # interpreting either condition as permission to launch anew.
                state = 'unresolved' if answer.get('status') in {'uncertain','wait'} else 'evidence_rejected'
                audit.update(poll_state=state, last_answer=answer, last_poll_at=time.time())
            else:
                receipt.pop('audit',None)
            receipt['next_audit']=time.time()+(COOLDOWN if executor_watch.expired(receipt) else REMOTE_RETRY_INTERVAL)
            save(receipt)
            return
        repair_dispatch.carry_solution(req, original_result, receipt['result'])
        receipt.pop('audit_needed',None)
        if owner_budget(req) and 'audit' in receipt:
            receipt['last_i_audit' if req.get('i_owner') else 'last_h_audit']=receipt.pop('audit')
        save(receipt)
    if 'result' in receipt:
        finish(receipt['result'])
        return
    if gap['state']=='uncertain' and not delivery_audit and not task_budget.expired(req):
        return
    unsubmitted = ((not receipt.get('submission_started', receipt.get('guard')) or withdrawn_intake.never_sent(receipt))
                   and not receipt.get('request_id')
                   and not receipt.get('session'))
    if unsubmitted and req['phase'] in {'execute','repair'} and overlaps_original_delivery(db, gap):
        if receipt.get('guard'):
            release(conn, flight['id'], 'AUTO_DONE')
        with db:
            change(db, gap, 'waiting', '同表同期间的原派单尚未确认终态，等待核查', COOLDOWN)
            db.execute('DELETE FROM dispatch WHERE id=?', (flight['id'],))
        return
    may_submit = not any(receipt.get(key) for key in ('request_id','session','result')) and not (
        receipt.get('j_uu',{}).get('committed') or receipt.get('j_uu',{}).get('never_sent') is False)
    if automatic and may_submit and not req.get('pilot') and not (delivery_audit and (h_result.active(req) or i_result.active(req))):
        current = latest(conn, gap)
        if not in_current_intake(current, time.time()):
            if not unsubmitted and req['phase'] in {'execute','repair'}:
                receipt.update(result={'status':'uncertain','reason':'原请求可能已提交，按原请求核查'},
                               audit_needed=True,next_audit=time.time())
                save(receipt)
                return
            if receipt.get('guard') and not delivery_audit:
                release(conn, flight['id'], 'AUTO_EXPIRED', '已退出自动派单日期范围')
            with db:
                if gap['state']=='assigned':
                    if current is None and not delivery_audit:
                        change(db,gap,'recovered',withdrawn_intake.NOTE)
                    else:
                        change(db,gap,'waiting','已退出自动派单日期范围')
                db.execute('DELETE FROM dispatch WHERE id=?', (flight['id'],))
            return
    if delivery_audit and not owner_budget(req) and req.get('delivery',{}).get('original_runner_terminal'):
        prior = db.execute("""SELECT id,evidence FROM history
            WHERE gap_id=? AND phase='delivery_audit'
              AND json_extract(evidence,'$.result.status')='audited'
              AND json_extract(evidence,'$.result.original_ref')=?
            ORDER BY ended DESC LIMIT 1""", (gap['id'], req['delivery']['ref'])).fetchone()
        if prior:
            answer = json.loads(prior['evidence'])['result']
            if audited_runs(req, answer, time.time()) is not None:
                req['previous']['source_audit_ref'] = prior['id']
                finish(answer)
                return
    if automatic and not delivery_audit and not unsubmitted and not req.get('automatic_report_day'):
        baseline = report_time(req.get('baseline_reported'))
        if baseline:
            req['automatic_report_day'] = baseline.date().isoformat()
            save(receipt)
    if unsubmitted and not delivery_audit and (automatic or req.get('automatic_report_day')):
        row = latest(conn, gap)
        if row and executor_policy.pause(row,req.get('previous') or {}):
            reason=executor_policy.pause_reason(row)
            if receipt.get('guard'):
                release(conn,flight['id'],'AUTO_EXPIRED',reason)
            with db:
                change(db,gap,'blocked',reason)
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            return
        report_day = report_time(row['reported_at']).date().isoformat() if row and row.get('reported_at') else None
        if not in_current_intake(row,time.time()) or req.get('automatic_report_day', report_day) != report_day:
            reason = '上报日期已变化或不在北京时间今天、昨天范围内'
            release(conn, flight['id'], 'AUTO_EXPIRED', reason)
            with db:
                change(db, gap, 'waiting', reason)
                db.execute('DELETE FROM dispatch WHERE id=?', (flight['id'],))
            return
        if 'automatic_report_day' not in req:
            req['automatic_report_day'] = report_day
            save(receipt)
    if not receipt.get('guard'):
        row = None if delivery_audit else latest(conn,gap)
        if not delivery_audit and not still_unknown(row,gap):
            if req.get('range_batch') or req.get('paired_batch'):
                # Nothing was submitted. Do not create an audit for a vanished lead.
                with db:
                    change(db,gap,'recovered','多日派单前主记录已变化')
                    db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
                return
            complete(db,conn,flight,gap,req,{'status':'blocked','reason':'台账已变化'})
            return
        if not delivery_audit:
            try:
                reservation_dates(row)
            except (ValueError,OverflowError):
                # No remote submission. A previous interrupted insert may still own a hold.
                if one(conn,f'SELECT id FROM {JOB_TABLE} WHERE id=%s AND active=1',(flight['id'],)):
                    release(conn,flight['id'],'AUTO_EXPIRED','业务日期格式无效，未派单')
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    executor_watch.check_snapshot(db,flight)
                    change(db,gap,'blocked','无法确定业务日期，未派单，待核实日期格式')
                    db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
                return
        if not delivery_audit and i_slots.pending_order_match(row):
            with db:
                change(db,gap,'waiting','明细已入库，等待匹配原单，暂不重复采集',COOLDOWN)
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            return
        options = {}
        if req.get('paired_batch'):
            options['paired']=tuple(req['paired_batch']['members'])
        if batch := d_batch.spec(req) or req.get('range_batch'):
            options['rolling'] = batch
        slots = slot_policy(req['source'])
        if slots and not delivery_audit:
            occupied = slots.reservations(db,req['source']) if slots is h_slots else slots.reservations(db)
            peers = [p for p in occupied if p['id'] != flight['id']]
            if peers and req['source']=='rpa_D' and len(peers)>1:
                others = h_slots.compatible_peers(peers, req)
                if not others:
                    return
                options['h_peers'] = others
            elif peers:
                other = slots.peer_scope(peers[0], req) if len(peers) == 1 else None
                if not other:
                    return
                options['i_peer' if slots is i_slots else 'h_peer'] = other
        tracking=task_budget.tracking_guards(db,row,req) if automatic and not delivery_audit else []
        if tracking:
            options['tracking']=tracking
        if not delivery_audit and (tracking is None or not held(conn,gap,row,flight['id'],req['phase'],**options)):
            with db:
                if i_result.active(req) and req['source']==I_SOURCE:
                    i_watchdog.admission(db,gap['id'],True,time.time())
                elif i_result.active(req) and req['source'] in cg_slots.SOURCES:
                    c_owner.admission(db,gap['id'],True,time.time())
                change(db,gap,'waiting','生产队列已有同机或同表任务',60)
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            return
        if i_result.active(req) and req['source']==I_SOURCE and not delivery_audit:
            with db:
                i_watchdog.admission(db,gap['id'],False,time.time())
        if i_result.active(req) and req['source'] in cg_slots.SOURCES and not delivery_audit:
            with db:
                c_owner.admission(db,gap['id'],False,time.time())
        receipt['guard']=True
        receipt['submission_started'] = False
        if automatic and j_uu.eligible(req):
            inherited=req['phase']=='execute' and req['previous']['plan'].get('recovery_source')=='j_uu'
            receipt['j_uu']=dict(since=time.time(),never_sent=True,fallback=inherited)
        if req['source'] == 'api':
            if not task_budget.applies(req) or req['phase'] in {'audit','delivery_audit','notice'}:
                receipt['local_deadline'] = time.time() + local_timeout(req['phase']) + LOCAL_RECEIPT_GRACE
        else:
            receipt['remote_deadline'] = time.time() + remote_timeout(req['phase'])
        save(receipt)
    if not delivery_audit and (receipt.get('submission_started') is False or withdrawn_intake.never_sent(receipt)):
        if ((batch := d_batch.spec(req)) and not d_batch.available(db,batch,req)
                or req.get('paired_batch') and not paired_batch.available(db,conn,req,gap,sys.modules[__name__])
                or req.get('range_batch') and not range_available(db,conn,req,gap)):
            release(conn,flight['id'],'AUTO_DONE','整批范围或占用已变化，待重新合并')
            with db:
                change(db,gap,'waiting','整批范围或占用已变化，待重新合并',60)
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            return
        row = latest(conn, gap)
        if req.get('automatic_report_day') and (req['automatic_report_day'] not in work_days(time.time())
                                               or (row and not in_current_intake(row,time.time()))):
            return  # The next cycle releases the expired, unsubmitted reservation.
        if not still_unknown(row, gap):
            if req.get('range_batch') or req.get('paired_batch'):
                release(conn,flight['id'],'AUTO_DONE','整批提交前台账已变化')
                with db:
                    change(db,gap,'recovered','多日提交前台账已变化')
                    db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
                return
            complete(db, conn, flight, gap, req, {'status': 'blocked', 'reason': '提交前台账已变化'})
            return
        if req.get('indexed_since') and newer_report(row, req):
            now = time.time()
            release(conn, flight['id'], 'AUTO_DONE')
            with db:
                db.execute('BEGIN IMMEDIATE')
                observe_indexed(db, row, now, indexed_since=req['indexed_since'])
                db.execute('DELETE FROM dispatch WHERE id=?', (flight['id'],))
                db.execute("""UPDATE gap SET state='waiting', detail=?
                    WHERE id=? AND state='assigned'""", ('台账重新上报，按原等待时间重新核对', gap['id']))
            return
        if not owner_budget(req) and req['phase'] in {'execute', 'repair'} and not plan_ok(conn, row, req['previous']['plan']):
            complete(db, conn, flight, gap, req, {'status': 'blocked', 'reason': '提交前无法确认账号、原表或时间字段'})
            return
        if task_budget.expired(req):
            return
        if (automatic and receipt.get('guard') and not receipt.get('cd_handoff')
                and not (receipt.get('request_id') or receipt.get('session'))):
            cd_direct.bind(db,req,RUNTIME)
        if not (receipt.get('request_id') or receipt.get('session')):
            repair_dispatch.prepare(db, req, gap)
            if task_budget.expired(req):
                save(receipt)
                return
        receipt['submission_started'] = True
        if req['source']!='api' and task_budget.applies(req):
            receipt['launch_pending']=False
        save(receipt)
    elif delivery_audit and receipt.get('submission_started') is False:
        if task_budget.expired(req):
            return
        receipt['submission_started'] = True
        if req['source']!='api' and task_budget.applies(req):
            receipt['launch_pending']=False
        save(receipt)
    legacy_launch = ('submission_started' not in receipt and not receipt.get('session')
                     and not receipt.get('request_id') and req['phase'] in {'execute', 'repair'})
    result = None
    if legacy_launch:
        row = latest(conn, gap)
        if not still_unknown(row, gap) or (not owner_budget(req) and not plan_ok(conn, row, req['previous']['plan'])):
            result = {'status': 'uncertain', 'reason': '升级前的请求范围已变化，需核查是否已经提交'}
    if result is None:
        if req['source'] == 'api':
            if task_budget.applies(req) and req['phase'] not in {'audit','delivery_audit','notice'}:
                # The claimant starts the execution clock. A queue timestamp cannot shorten it.
                deadline=req.get('task_deadline') or req.get('episode_until')
            else:
                deadline=receipt.get('local_deadline', flight['created'] + local_timeout(req['phase']) + LOCAL_RECEIPT_GRACE)
            if req.get('_tracking_only'):
                result=local_result(req['ref'])
            else:
                cap=req.get('task_deadline') or req.get('episode_until')
                result = local_poll(req, deadline=min(deadline,cap) if deadline and cap else deadline or cap)
        else:
            deadline = receipt.get('remote_deadline', flight['created'] + remote_timeout(req['phase']))
            if automatic and 'j_uu' in receipt and j_uu.eligible(req):
                def can_write():
                    row=latest(conn,gap)
                    return (not task_budget.expired(req) and still_unknown(row,gap) and j_uu.permit(req,receipt,gap,row,
                            paused=not db.execute('SELECT 1 FROM eligible_gap WHERE id=?',(gap['id'],)).fetchone(),
                            conflict=overlaps_original_delivery(db,gap))
                            and plan_ok(conn,row,req['previous']['plan']))
                result=j_uu.poll(req,receipt,save,lambda:poll_remote_until(req,receipt,save,deadline),can_write)
            else:
                result = poll_remote_until(req, receipt, save, deadline)
    if result is not None:
        result = login_outcome(req, result)
        if req['source']==c_owner.SOURCE and not i_result.pending_deployment(result):
            result = c_owner.scheduled_observation(req,receipt,result)
        receipt['result']=result
        receipt['result_at']=time.time()
        ran_now = req['phase'] in {'execute','repair'} or (req['phase']=='check' and result.get('started') is True)
        if not ((h_result.active(req) and h_result.terminal(result)) or
                (i_result.active(req) and i_result.terminal(result))) and (result.get('status')=='uncertain' or ran_now and (
                result.get('status') not in {'wait','blocked','completed','failed'} or
                (result.get('status') in {'wait','blocked'} and result.get('started') is True) or
                (result.get('status') in {'completed','failed'} and not terminal_execution(result)))):
            receipt['audit_needed']=True
            receipt['next_audit']=time.time()+(0 if executor_watch.expired(receipt) else COOLDOWN)
        save(receipt)
        if ran_now and not owner_budget(req) and terminal_execution(result):
            with conn.cursor() as cur:
                cur.execute(f"""UPDATE {JOB_TABLE} SET message=%s,update_at=UTC_TIMESTAMP(3)
                    WHERE id=%s AND state='AUTO_HELD'""",
                            ('已收到生产作业终态，正在核对原表和台账', flight['id']))
        finish(result)


def message_rows(conn, gaps):
    from dashboard import physical_tables
    schemas=physical_tables(conn,{g['tbl'] for g in gaps if '.' not in g['tbl']})
    result=[]
    for gap in gaps:
        item=dict(gap)
        name=gap['tbl']
        if '.' not in name:
            choices=schemas.get(name,[])
            item['tbl']=(choices[0]+'.'+name if len(choices)==1 else
                         name+'（库名待核实）')
        result.append(item)
    return result


def unresolved(conn,gaps,*,intake_at=None):
    live={}
    for offset in range(0,len(gaps),200):
        ids=[gap['ledger'] for gap in gaps[offset:offset+200]]
        marks=','.join(['%s']*len(ids))
        rows=query(conn,f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id IN ({marks})',ids)
        live.update((row['id'],row) for row in rows)
    return [g for g in gaps if still_unknown(live.get(g['ledger']),g)
            and (intake_at is None or in_current_intake(live[g['ledger']],intake_at))]


def missing_for_message(db, conn, gaps, now):
    # Do not silently add other accounts with different stages or causes to this alert.
    affected=[]
    for gap in unresolved(conn,gaps,intake_at=now):
        item=dict(gap)
        if not item['detail']:
            blocker=db.execute('''SELECT d.id,d.gap_id,d.phase FROM dispatch d JOIN gap b ON b.id=d.gap_id
                WHERE b.source=? ORDER BY d.created LIMIT 1''',(gap['source'],)).fetchone()
            health=db.execute('SELECT reason FROM executor_health WHERE source=? AND (until_at IS NULL OR until_at>?)',
                              (gap['source'],now)).fetchone()
            if blocker:
                item['detail']=f"等待同机原任务确认：请求 {blocker['id']}，阶段 {blocker['phase']}；保留生产占位"
            elif health:
                item['detail']='来源执行器等待恢复：'+health['reason']
        affected.append(item)
    return notice_history(db, message_rows(conn, affected))


FINAL_FAILURE = f"""g.state='blocked'
    AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.gap_id=g.id)
    AND EXISTS(SELECT 1 FROM history h WHERE h.gap_id=g.id
        AND h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
        AND g.attempts-COALESCE(json_extract(h.evidence,'$.repair_attempts'),0)>=3
        AND (COALESCE(json_extract(h.evidence,'$.repair_attempts'),0)
            +COALESCE(json_extract(h.evidence,'$.repair_rounds'),0)>=2
            OR (g.source IN {h_owner.SOURCES} AND json_extract(h.evidence,'$.h_owner')=1
                AND json_extract(h.evidence,'$.access_final')=1
                AND json_extract(h.evidence,'$.access_failure') IN ('captcha','login','rate_limit'))))"""

RECOVERY_ELIGIBLE = f"""g.state='closed' AND COALESCE(g.notified,'') NOT LIKE 'i-result-%' AND COALESCE(g.notified,'') NOT GLOB '[cdghk]-result-*'
    AND NOT (g.source IN {h_owner.SOURCES} AND EXISTS(SELECT 1 FROM history h WHERE h.gap_id=g.id
                                      AND json_extract(h.evidence,'$.h_round_final')=1))
    AND ({CURRENT_INTAKE}
    OR (g.source='rpa_I' AND NOT EXISTS(SELECT 1 FROM gap newer WHERE newer.ledger=g.ledger AND newer.id>g.id)
        AND EXISTS(SELECT 1 FROM history h WHERE h.gap_id=g.id AND json_extract(h.evidence,'$.i_final_verified')=1))
    OR (g.source='rpa_H' AND NOT EXISTS(SELECT 1 FROM gap newer WHERE newer.ledger=g.ledger AND newer.id>g.id)
        AND EXISTS(SELECT 1 FROM history h WHERE h.gap_id=g.id AND json_extract(h.evidence,'$.h_final_verified')=1))
    OR EXISTS(SELECT 1 FROM receipt_event e WHERE e.ref='recovery-'||g.id))
    AND NOT EXISTS(SELECT 1 FROM receipt_event e WHERE e.ref='recovery-'||g.id AND e.outcome IS NULL)
    AND EXISTS(SELECT 1 FROM history h WHERE h.gap_id=g.id AND h.ended>=?)
    AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.gap_id=g.id)
    AND NOT EXISTS(SELECT 1 FROM notification n WHERE n.id='recovery-'||g.id AND n.receipt IS NOT NULL)"""
RECOVERY_PENDING = 'SELECT 1 FROM eligible_gap g WHERE '+RECOVERY_ELIGIBLE
MANUAL_PENDING = """SELECT e.* FROM receipt_event e LEFT JOIN notification n ON e.ref=n.id
    WHERE e.summary<>'' AND e.outcome IS NOT NULL AND n.receipt IS NULL
    AND COALESCE(n.tried,0)<=? ORDER BY COALESCE(n.tried,0),e.created LIMIT 1"""


RECEIVER_FAULTS = {
    **i_watchdog.FAULTS,
    'missing_binary': '接单服务在线，但启动时找不到所需文件。',
    'quota': '项目接单程序额度用尽，已保留原任务，等待额度恢复。',
    'capability': '项目接单程序不支持当前模型，已保留原任务。',
    'crash': '接单程序的子进程异常退出。',
    'oom': '接单程序的子进程因内存不足退出。',
    'stalled': '超过 30 分钟仍无法确认原作业是否结束，原任务仍保留占用。',
}


def receiver_event(db, kind, now):
    """Infrastructure only. Never advance a business counter or mark a gap notified."""
    if kind == 'healthy':
        db.execute("DELETE FROM i_receiver_incident WHERE fault NOT IN ('stalled','i_lock','i_queue','i_timeout') AND last_seen<=?", (now,))
        return
    if kind not in RECEIVER_FAULTS:
        return
    if db.execute("UPDATE i_receiver_incident SET last_seen=? WHERE fault=?", (now,kind)).rowcount:
        return
    # Local incident tracking only. Recovery never creates a Feishu message.
    ref = 'local-' + uuid4().hex
    db.execute('INSERT INTO i_receiver_incident VALUES(?,?,?,?)', (kind,ref,now,now))
    logging.warning('I receiver incident %s: %s',kind,RECEIVER_FAULTS[kind])


def check_receiver_stall(db, now):
    i_watchdog.check(db,now,receiver_event)
    c_owner.observe_stalls(db,now)


def send_outbox(db,cfg,ref,body,*,hourly_card=False):
    if ref.lower().startswith('i-fault-'):
        return  # Historical service alerts must not be retried.
    if hourly_card:
        from hourly_bot import deliver
        from hourly_failures import PREFIX
        if not ref.startswith(PREFIX):
            raise ValueError('Invalid hourly queue item')
        ack=deliver(ref,body)
        if isinstance(ack,str) and ack.startswith('om_'):
            with db:
                db.execute('UPDATE notification SET receipt=? WHERE id=?',(ack,ref))
        return
    try:
        res=subprocess.run([cfg['lark_node'],cfg['lark_entry'],'im','+messages-send','--as','bot',
            '--user-id',cfg['recipient'],'--text',body,'--idempotency-key',ref],
            capture_output=True,timeout=40,encoding='utf-8',errors='replace')
        if res.returncode:
            logging.warning('Feishu delivery pending: exit %s, outbox %s',res.returncode,ref)
            return
        data=json.loads(res.stdout)
        ack=(data.get('data') or {}).get('message_id') or data.get('message_id')
    except (OSError,subprocess.TimeoutExpired,ValueError,AttributeError,TypeError) as exc:
        logging.warning('Feishu delivery pending: %s, outbox %s',type(exc).__name__,ref)
        return
    if isinstance(ack,str) and ack.strip():
        with db:
            db.execute('UPDATE notification SET receipt=? WHERE id=?',(ack,ref))
    else:
        logging.warning('Feishu delivery pending: no message id, outbox %s',ref)


def notify_recovery(db,conn,cfg,now):
    manual = db.execute(MANUAL_PENDING, (now-60,)).fetchone()
    if manual:
        ref = manual['ref']
        body = manual['summary'] + '\n' + manual['outcome']
        with db:
            db.execute("""INSERT INTO notification(id,gaps,body,tried) VALUES(?,'[]',?,?)
                          ON CONFLICT(id) DO UPDATE SET tried=excluded.tried""", (ref,body,now))
        send_outbox(db,cfg,ref,body)
        return True
    gaps=db.execute(f"""SELECT g.* FROM eligible_gap g WHERE {RECOVERY_ELIGIBLE}
        ORDER BY COALESCE((SELECT tried FROM notification n WHERE n.id='recovery-'||g.id),0),g.id LIMIT 50""",
        (*intake_arguments(now),cfg.get('final_notice_since',0))).fetchall()
    for gap in gaps:
        if notify_recovery_gap(db,conn,cfg,now,gap):
            return True
    return False


def notify_recovery_gap(db,conn,cfg,now,gap):
    ref='recovery-'+str(gap['id'])
    old=db.execute('SELECT tried FROM notification WHERE id=?',(ref,)).fetchone()
    if old and old['tried'] and now-old['tried']<60:
        return False
    history=db.execute('SELECT evidence FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',(gap['id'],)).fetchone()
    evidence=json.loads(history[0]) if history else {}
    row=latest(conn,gap)
    if (not row or identity(row)!=gap['identity'] or not isinstance(evidence.get('plan'),dict)
            or not verify(conn,row,evidence['plan'],evidence.get('result',{}))):
        with db:
            db.execute('INSERT OR IGNORE INTO notification(id,gaps,body) VALUES(?,?,?)',(ref,json.dumps([gap['id']]),''))
            db.execute('UPDATE notification SET tried=? WHERE id=?',(now,ref))
        return False
    item=notice_history(db,[gap])[0]
    count=item['code_changes']
    changed=f'已确认 {count} 次' if count is not None else '次数未确认'
    receipt = db.execute('SELECT outcome FROM receipt_event WHERE ref=?',(ref,)).fetchone()
    if receipt and not receipt['outcome']:
        return False
    result = '已核实无数据' if row['state']=='EMPTY' else '已确认数据完整'
    label=attempt_label(item) if item.get('access_before_start') else '含改代码后重试'
    body=(f"本轮处理结束：数据已核验恢复\n{row.get('account_name') or '指定账户'}｜{gap['period']}\n"
          f"数据表：{gap['tbl']}\n回补：{gap['attempts']} 次（{label}）。\n"
          f"代码修改：{changed}。\n结果：{result}。")
    if receipt:
        body += '\n' + receipt['outcome']
    with db:
        db.execute('INSERT OR IGNORE INTO notification(id,gaps,body) VALUES(?,?,?)',(ref,json.dumps([gap['id']]),body))
        db.execute('UPDATE notification SET body=?,tried=? WHERE id=?',(body,now,ref))
    send_outbox(db,cfg,ref,body)
    return True


def notify(db,conn,cfg,*,include_owners=True):
    now=time.time()
    if include_owners and ResultNotifications().advance(db,cfg,now,send_outbox):
        return
    final=db.execute("""SELECT * FROM notification WHERE ((id LIKE 'h-result-%' AND body='') OR (id LIKE 'i-result-%' AND body='')) AND receipt IS NULL
        AND COALESCE(tried,0)<=? ORDER BY COALESCE(tried,0),rowid LIMIT 1""",(now-60,)).fetchone()
    if not final and notify_recovery(db,conn,cfg,now):
        return
    intake=intake_arguments(now)
    message=final or db.execute("""SELECT * FROM notification WHERE receipt IS NULL
        AND id NOT LIKE 'recovery-%' AND id NOT LIKE 'i-fault-%' AND id NOT GLOB '[cdghk]-result-*' AND id NOT LIKE 'i-result-%'
        ORDER BY rowid LIMIT 1""").fetchone()
    if not message:
        group=db.execute(f"""SELECT source,tbl,period FROM eligible_gap g WHERE {FINAL_FAILURE}
            AND notified IS NULL AND due<=? AND {CURRENT_INTAKE} ORDER BY due,id LIMIT 1""",(now-45,*intake)).fetchone()
        if not group:
            return
        candidates=db.execute(f"""SELECT * FROM eligible_gap g WHERE {FINAL_FAILURE}
            AND notified IS NULL AND source=? AND tbl=? AND period=? AND {CURRENT_INTAKE} AND due<=?""",
            (*group,*intake,now-45)).fetchall()
        gaps=unresolved(conn,candidates,intake_at=now)
        live_ids={g['id'] for g in gaps}
        with db:
            excluded = [g for g in candidates if g['id'] not in live_ids]
            if excluded:
                still_missing = {g['id'] for g in unresolved(conn,excluded)}
                for gap in excluded:
                    if gap['id'] not in still_missing:
                        change(db,gap,'recovered')
        if not gaps:
            return
        ref=uuid4().hex
        with db:
            db.execute('INSERT INTO notification(id,gaps,body) VALUES(?,?,?)',
                       (ref,json.dumps([g['id'] for g in gaps]),build_message(notice_history(db, message_rows(conn,gaps)))))
            db.executemany('UPDATE gap SET notified=? WHERE id=?',[(ref,g['id']) for g in gaps])
        message=db.execute('SELECT * FROM notification WHERE id=?',(ref,)).fetchone()
    ids=json.loads(message['gaps'])
    candidates=[g for gid in ids if (g:=db.execute('SELECT * FROM eligible_gap WHERE id=?',(gid,)).fetchone())]
    intake_at=None if final else now
    current=[g for g in candidates if (final and g['source'] in ('rpa_H','rpa_I') and g['notified']==message['id']
             and not db.execute('SELECT 1 FROM gap WHERE ledger=? AND id>?',(g['ledger'],g['id'])).fetchone())
             or (not final and in_current_intake(json.loads(g['payload']),now))]
    eligible=unresolved(conn,current,intake_at=intake_at)
    if not eligible:
        receipt = 'paused' if not candidates else 'out_of_scope' if unresolved(conn,candidates) else 'recovered'
        with db:
            db.execute('UPDATE notification SET receipt=? WHERE id=?',(receipt,message['id']))
            if receipt=='out_of_scope' or (final and receipt=='recovered'):
                db.execute('UPDATE gap SET notified=NULL WHERE notified=?',(message['id'],))
        return
    final_ids={g['id'] for g in eligible if db.execute(
        f'SELECT 1 FROM eligible_gap g WHERE g.id=? AND {FINAL_FAILURE}',(g['id'],)).fetchone()}
    if final_ids != {g['id'] for g in eligible}:
        # Retire pre-policy or mixed outboxes. Final cases will get a new key on
        # the next pass; an earlier send must not reuse an intermediate body.
        with db:
            db.execute("UPDATE notification SET receipt='suppressed_intermediate' WHERE id=?",(message['id'],))
            db.execute('UPDATE gap SET notified=NULL WHERE notified=?',(message['id'],))
        return
    if message['tried'] and now-message['tried']<60:
        return
    affected=missing_for_message(db,conn,eligible,intake_at)
    if not {g['id'] for g in eligible}.intersection(g['id'] for g in affected):
        return  # The ledger changed between the two reads; reconcile the outbox on the next pass.
    body=build_message(affected)
    with db:
        db.execute('UPDATE notification SET tried=?,body=? WHERE id=?',(time.time(),body,message['id']))
    send_outbox(db,cfg,message['id'],body)


def seed_pilot(db, conn, ledger, *, today_only=False):
    row=one(conn,f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s',(ledger,))
    if not row or not row['reported_at'] or row['state']!='UNKNOWN' or collection_excluded(row):
        return False
    if today_only and not in_current_intake(row,time.time()):
        return False
    existing=db.execute('SELECT 1 FROM gap WHERE ledger=? LIMIT 1',(ledger,)).fetchone()
    if not existing:
        # A targeted pilot may recover an older row. Retain its original debounce.
        observed=min(time.time(),row['reported_at'].replace(tzinfo=BEIJING).timestamp())
        with db:
            observe(db,row,observed)
    return True


def drain_legacy_flight(db, conn, flight):
    receipt = json.loads(flight['receipt'])
    known_unsubmitted = (not receipt.get('submission_started', receipt.get('guard'))
                         and not any(receipt.get(key) for key in ('request_id','session','result','audit')))
    if known_unsubmitted:
        gap = db.execute('SELECT * FROM gap WHERE id=?',(flight['gap_id'],)).fetchone()
        complete(db,conn,flight,gap,receipt['req'],{'status':'blocked','reason':'切换到来源 Agent 接手，旧请求未提交'})
    else:
        run_flight(db,conn,flight,automatic=True)


def finance_cycle(client, scan):
    # Separate connections keep finance/network delays off the collection loop.
    with closing(sqlite3.connect(RUNTIME/'state.sqlite3', timeout=15)) as db:
        db.row_factory = sqlite3.Row
        if scan:
            try:
                with closing(connect(ENV,readonly=True)) as conn:
                    receipts.scan_manual(db, conn, time.time(), sources=client.sources)
            except Exception:
                logging.exception('Manual backfill receipt scan deferred')
        for _ in range(10):
            if not receipts.advance(db, client, time.time()):
                break


def poll_accepted_h(db,active,*,finance=False):
    """When MySQL is offline, only poll already accepted owner sessions."""
    poll_flights(db,DEFER_H_RELEASE,active,run_flight,finance=finance,accepted_only=True)


def worker_db():
    """Only the coordinator runs migrations. Workers never share a connection."""
    db=sqlite3.connect((RUNTIME/'state.sqlite3').as_uri()+'?mode=rw',uri=True,timeout=15)
    db.row_factory=sqlite3.Row
    # Worker checks share the coordinator's WAL database.  Wait through a
    # short coordinator/monitor write instead of dropping the pending flight.
    db.execute('PRAGMA busy_timeout=60000')
    db.execute('PRAGMA temp_store=MEMORY')
    return db


def check_timeout_source(source,finance):
    with closing(worker_db()) as db, closing(connect(ENV,readonly=True)) as conn:
        timeout_queue.work(db,conn,source,sys.modules[__name__],finance)


def check_source(ids, finance):
    with closing(worker_db()) as db:
        marks=','.join('?' for _ in ids)
        rows=db.execute(f'SELECT * FROM dispatch WHERE id IN ({marks}) ORDER BY created',ids).fetchall()
        if not rows:
            return
        try:
            conn=connect(ENV)
        except (MySQLError,OSError):
            poll_accepted_h(db,rows,finance=finance)
            return
        with closing(conn):
            poll_flights(db,conn,rows,run_flight,automatic=True,finance=finance)


def check_notices(queue,cfg,legacy):
    with closing(worker_db()) as db:
        queue.advance(db,cfg,time.time(),send_outbox)
        if legacy:
            with closing(connect(ENV)) as conn:
                notify(db,conn,cfg,include_owners=False)


def publish_cases():
    with closing(worker_db()) as db:
        repair_dispatch.flush(db)
        flush_outbox(db,None)


def check_prior_deliveries():
    from unknown_delivery import track_original_deliveries
    with closing(worker_db()) as db:
        track_original_deliveries(db,pilot=None,today_only=True)


def monitor_slow_cycle():
    """Local diagnostics only. Never touch a heartbeat, a slot or a remote process."""
    ident=threading.get_ident()
    def observe():
        reported=None
        while True:
            time.sleep(30)
            try:
                stamp=(RUNTIME/'dispatch.pulse').stat().st_mtime
                if stamp==reported or time.time()-stamp<120:
                    continue
                frame=sys._current_frames().get(ident)
                frames=[]
                while frame and len(frames)<14:
                    frames.append(f'{Path(frame.f_code.co_filename).name}:{frame.f_code.co_name}:{frame.f_lineno}')
                    frame=frame.f_back
                del frame
                reported=stamp
                logging.warning('Slow dispatcher cycle: %s',' <- '.join(frames))
            except OSError:
                continue
    threading.Thread(target=observe,daemon=True,name='slow-dispatch-diagnostic').start()


def main():
    from temu_auto_approval import process_approvals
    from unknown_delivery import track_original_deliveries

    parser=argparse.ArgumentParser()
    parser.add_argument('--pilot',type=int,help='Only claim this ledger row during rollout')
    parser.add_argument('--indexed',action='store_true',help='Consume cases observed by the indexed ledger monitor')
    parser.add_argument('--no-alerts',action='store_true',help='Leave the existing notification outbox untouched')
    parser.add_argument('--hourly-failures',action='store_true',help='Queue and send closed-hour failure cards only')
    parser.add_argument('--resume-executor',help='Resume only a verified executor failure generation; never clears active runs')
    parser.add_argument('--failure-at',type=float,help='failed_at value being verified')
    parser.add_argument('--health-evidence',type=Path,help='JSON: source, failed_at, checked_at and nonempty probe evidence')
    args=parser.parse_args()
    if args.hourly_failures:
        if args.no_alerts or args.pilot is not None or args.indexed or args.resume_executor:
            parser.error('--hourly-failures must run on its own')
        import hourly_failures
        logging.basicConfig(filename=RUNTIME/'hourly-failures.log',level=logging.INFO,
                            format='%(asctime)s %(levelname)s %(message)s',encoding='utf-8')
        try:
            with (service_lock(RUNTIME/'hourly-failures.lock'),
                  closing(sqlite3.connect((RUNTIME/'state.sqlite3').as_uri()+'?mode=rw',uri=True,timeout=15)) as db):
                db.row_factory=sqlite3.Row
                hourly_failures.run(db,config(),time.time(),send_outbox)
        except Exception as exc:
            logging.error('Hourly failure summary deferred: %s',type(exc).__name__)
            raise SystemExit(1) from None
        return
    if args.resume_executor:
        if not args.health_evidence or args.failure_at is None:
            parser.error('--resume-executor requires --failure-at and --health-evidence')
        proof=json.loads(args.health_evidence.read_text(encoding='utf-8-sig'))
        checked=datetime.fromisoformat(proof['checked_at'])
        if (proof.get('source')!=args.resume_executor or proof.get('failed_at')!=args.failure_at
                or checked.tzinfo is None or not 0<=time.time()-checked.timestamp()<=3600
                or not has_audit_evidence(proof.get('probe'))):
            parser.error('health evidence must match this executor/failure and a fresh verified probe')
        with closing(open_state(RUNTIME/'state.sqlite3')) as db:
            resumed=resume_executor(db,args.resume_executor,args.failure_at,proof)
        print(json.dumps({'resumed':resumed,'source':args.resume_executor}))
        return
    RUNTIME.mkdir(parents=True,exist_ok=True)
    logging.basicConfig(filename=RUNTIME/'dispatcher.log',level=logging.INFO,
                        format='%(asctime)s %(levelname)s %(message)s',encoding='utf-8')
    cfg=config()
    try:
        finance = None if args.pilot else receipts.configured_client(cfg)
    except (ValueError, TypeError, AttributeError, OSError):
        logging.error('收支单配置无效，暂不提交制单，回补任务继续运行')
        finance = None
    automatic = not args.pilot or args.indexed
    with (service_lock(RUNTIME/'dispatch.lock'),closing(open_state(RUNTIME/'state.sqlite3')) as db,
          ThreadPoolExecutor(max_workers=1) as pool, IndependentChecks() as checks):
        if not args.pilot:
            logging.info('Basic Memory repair-only lookup enabled for all project agents and local API')
            task_budget.migrate(db,time.time())
            hold_reconcile.init(db)
            logging.info('Final 90-minute deadline per unresolved gap, no restart, Beijing report days=%s',work_days(time.time()))
            logging.info('Whole-task clock enabled, %d seconds across retries, repairs and audits',task_budget.LIMIT)
            logging.info('回补后自动提交收支单：%s', '已启用' if finance else '未启用')
            logging.info('Remote execution cap %d seconds, credential pause, C/G/I write conflict handling enabled',
                         executor_watch.LIMIT)
            logging.info('Automatic scoped backfill dispatcher started, C/G two slots enabled, C/G source verdicts enabled, H/D/K source owners enabled, I local owner enabled=%s, I source final and queue watchdog enabled', git_repair_enabled(I_SOURCE))
            if args.indexed:
                logging.info('J UU fallback enabled: read original session after transport errors or %ss, task=%s',
                             j_uu.STALL,j_uu.TASK_NAME)
                logging.info('D Shopee VN rolling dispatch enabled: one task per 30-day window')
                logging.info('Paired table dispatch enabled; evidence-based immediate repair')
                logging.info('Source-verified daily range dispatch enabled, max days=%s',range_batch.MAX_DAYS)
                logging.info('D range exports enabled: %s', sorted(d_batch.ROUTES))
                logging.info('D single-day background routes: %s', sorted(
                    job for job, (_, mode) in h_slots.D_PATHS.items()
                    if job in h_slots.D_ISOLATED and mode in ('vn_background','us_background')))
                logging.info('D WIS.VN shared ZiNiao profile recovery enabled; rpa_D dispatcher slots=%d, collector limit=%d',
                             len(h_slots.machine_slots('rpa_D')),h_slots.D_COLLECTION_LIMIT)
        last_notify=0
        owner_notifications=ResultNotifications()
        last_temu=0
        last_scan=0
        last_h_recovery=0
        last_reconcile=0
        pending_finance=None
        last_pulse=0
        parallel = args.indexed and not args.pilot and bool(db.execute('PRAGMA database_list').fetchone()[2])
        if parallel:
            logging.info('Independent source polling enabled; separate notice and finance workers')
            if window_review.restore_appointment(db,time.time()):
                logging.info('Restored D finance appointment within original task deadline')
            monitor_slow_cycle()
        while True:
            try:
                if args.indexed and not args.pilot and time.time()-last_pulse>=15:
                    last_pulse=time.time()
                    task_budget.sweep(db,last_pulse)
                    if parallel:
                        if last_pulse-last_reconcile>=hold_reconcile.INTERVAL:
                            checks.submit('hold-reconcile',lambda: hold_reconcile.sweep(sys.modules[__name__]))
                            last_reconcile=last_pulse
                        try:
                            timeout_queue.overview(db,RUNTIME/'超时回补跟踪.html',last_pulse)
                        except OSError:
                            logging.warning('Timeout overview refresh deferred')
                    try:
                        (RUNTIME/'dispatch.pulse').touch()
                    except OSError:
                        logging.warning('Cannot save local dispatch heartbeat')
                if not (args.pilot or args.no_alerts):
                    try:
                        check_receiver_stall(db,time.time())
                    except Exception:
                        logging.exception('I receiver status check deferred')
                if not (parallel or args.pilot or args.no_alerts):
                    owner_notifications.advance(db,cfg,time.time(),send_outbox)
                if finance and (pending_finance is None or pending_finance.done()):
                    if pending_finance and pending_finance.exception():
                        logging.warning('Receipt submission deferred: %s', type(pending_finance.exception()).__name__)
                    scan = time.time()-last_scan >= 30
                    if scan:
                        last_scan = time.time()
                    if scan or db.execute('SELECT 1 FROM receipt_event WHERE outcome IS NULL AND due<=? LIMIT 1',
                                          (time.time(),)).fetchone():
                        pending_finance = pool.submit(finance_cycle, finance, scan)
                    else:
                        pending_finance = None
                if args.indexed and not args.pilot and time.time()-last_temu >= 15:
                    last_temu=time.time()
                    try:
                        process_approvals(db,resume_only=True)
                    except Exception:
                        logging.exception('Existing Temu approval check deferred')
                try:
                    if parallel:
                        checks.submit('original-deliveries',check_prior_deliveries)
                    else:
                        track_original_deliveries(db, pilot=args.pilot, today_only=not args.pilot)
                except Exception:
                    logging.exception('Original delivery tracking deferred')
                if args.pilot:
                    with closing(connect(ENV,readonly=True)) as read_conn:
                        present=seed_pilot(db,read_conn,args.pilot,today_only=args.indexed)
                    active=db.execute('SELECT d.* FROM dispatch d JOIN gap g ON d.gap_id=g.id '
                                      'WHERE g.ledger=? ORDER BY d.created',(args.pilot,)).fetchall()
                else:
                    active=db.execute('SELECT * FROM dispatch ORDER BY created').fetchall()
                live_row=db.execute('SELECT live_at FROM indexed_cursor' if args.indexed else
                                    'SELECT live_at FROM cursor_state').fetchone()
                live=live_row[0] if live_row else 0
                now = time.time()
                intake = intake_arguments(now)
                clause = ' AND g.ledger=?' if args.pilot else INDEXED_GAP if args.indexed else ''
                params = (now,args.pilot) if args.pilot else (now,)
                if not args.pilot:
                    clause += f' AND {WORK_INTAKE}'
                    params += work_days(now)
                elif automatic:
                    clause += ' AND '+WORK_INTAKE
                    params += work_days(now)
                due_params=list(params)
                due_clause=''
                if not args.pilot:
                    due_clause=' AND (g.next_probe IS NULL OR g.next_probe<=?)'
                    due_params.insert(1,now)
                due=db.execute(f"SELECT 1 FROM eligible_gap g WHERE state='waiting' AND due<=?{due_clause} AND NOT {UNRESOLVED_DELIVERY}"
                               + clause+' LIMIT 1', due_params).fetchone()
                audit_scope = ' AND g.ledger=?' if args.pilot else f' AND {WORK_INTAKE}'
                audit_params = list((now,args.pilot) if args.pilot else (now,*work_days(now)))
                audit_clause=''
                if not args.pilot:
                    audit_clause=' AND (g.next_probe IS NULL OR g.next_probe<=?)'
                    audit_params.insert(1,now)
                audit_due = db.execute(f"SELECT 1 FROM eligible_gap g WHERE due<=?{audit_clause} AND {AUDITABLE_GAP} AND {READY_DELIVERY}"
                                       + audit_scope + ' LIMIT 1', audit_params).fetchone()
                fresh = indexed_alive(now, live) if args.indexed else now-live < 45
                ready=due and (present if args.pilot else fresh)
                profile_gaps = wis_vn_profile.pending(db, now) if args.indexed and not args.pilot and fresh else []
                if args.indexed and not args.pilot and now-last_h_recovery>=60:
                    last_h_recovery=now
                    enqueue_h_recovery(db,now,defer_d=bool(profile_gaps or
                          (ready and any(d_due_groups(db,now,indexed=True)))))
                has_alert=not (args.pilot or args.no_alerts) and db.execute(f"""SELECT 1 FROM eligible_gap g WHERE {FINAL_FAILURE}
                    AND notified IS NULL AND {CURRENT_INTAKE}
                    UNION ALL SELECT 1 FROM notification WHERE receipt IS NULL
                    AND id NOT LIKE 'recovery-%' AND id NOT LIKE 'i-fault-%' LIMIT 1""",intake).fetchone()
                if not (args.pilot or args.no_alerts) and (db.execute(RECOVERY_PENDING+' LIMIT 1',
                        (*intake,cfg.get('final_notice_since',0))).fetchone()
                        or db.execute(MANUAL_PENDING, (now-60,)).fetchone()):
                    has_alert=True
                if parallel:
                    schedule_sources(checks,active,check_source,finance)
                    for source in timeout_queue.source_due(db,now):
                        if fresh or db.execute('SELECT 1 FROM timeout_probe WHERE source=?',(source,)).fetchone():
                            checks.submit('recovery-'+source,check_timeout_source,source,finance)
                    if not args.no_alerts:
                        legacy=bool(has_alert and time.time()-last_notify>=45)
                        if checks.submit('notices',check_notices,owner_notifications,cfg,legacy) and legacy:
                            last_notify=time.time()
                    active=[]
                    has_alert=False
                if active or ready or audit_due or has_alert or profile_gaps:
                    try:
                        connection=connect(ENV)
                    except (MySQLError,OSError) as exc:
                        with db:
                            record_scheduler_faults(
                                db, 'mysql_unavailable', type(exc).__name__, now=time.time())
                        poll_accepted_h(db,active,finance=finance)
                        raise
                    with closing(connection) as conn:
                        poll_flights(db,conn,active,run_flight,automatic=automatic,finance=finance)
                        draining_d = bool(profile_gaps and h_slots.reservations(db,'rpa_D'))
                        if profile_gaps and not draining_d:
                            wis_vn_profile.enqueue(db,conn,profile_gaps,latest=latest,original_busy=overlaps_original_delivery)
                        if ready or audit_due:
                            enqueue_due(db,conn,args.pilot,args.indexed,automatic=automatic,audits_only=not ready,
                                        defer_d=draining_d)
                        if has_alert and time.time()-last_notify>=45:
                            last_notify=time.time()
                            notify(db,conn,cfg,include_owners=False)
                if parallel:
                    checks.submit('cases',publish_cases)
                else:
                    flush_outbox(db,args.pilot)
                if args.pilot:
                    episode=db.execute('SELECT state FROM eligible_gap WHERE ledger=? ORDER BY id DESC LIMIT 1',
                                       (args.pilot,)).fetchone()
                    pending=db.execute('SELECT 1 FROM solution_outbox WHERE ledger=? AND published IS NULL LIMIT 1',
                                       (args.pilot,)).fetchone()
                    if not active and not pending and (not present or not episode or episode['state'] in {
                            'blocked','closed','review','recovered'}):
                        return
            except Exception:
                logging.exception('Dispatcher cycle deferred')
            time.sleep(4)


if __name__=='__main__':
    main()
