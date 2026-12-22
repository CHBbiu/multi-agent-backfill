"""Dispatch confirmed backfills to source Agents and verify the original table."""
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from threading import Thread

import task_budget
from agent_check import ACTIVE as AGENT_ACTIVE, checked_proposal
from native_backfill import (
    NativeError, allowed_scope, checked_scope, existing_data_review, ledger_record, native_route, original_count,
    source_scope, uses_source_agent,
)
from storage import JOB_TABLE, LEDGER_COLUMNS, TERMINAL, connect, execute, get_worker, one, query, verify

LOG = logging.getLogger('availability-dashboard')


def track(conn,job,*,since=None,discovery=False):
    """Keep the production reservation. A tracker has no authority to start another turn."""
    now=time.time()
    previous=json.loads(job['native_spec']).get('manual_tracking') or {}
    since=previous.get('since') or since or now-max(0,job.get('queue_age') or 0)
    attention=now-since>=task_budget.MAX_AGE
    if job['state']=='AGENT_TRACKING' and previous and (previous.get('attention') or not attention):
        return
    marker=dict(ref=job['id'],since=since,no_inflight=False,attention=attention,discovery=discovery,
                scope={k:job[k] for k in ('source_type','job_code','table_name','account_id','period')})
    message='已满24小时，转人工关注，仅跟踪原单' if attention else '等待原单结果，仅核查，不再派单'
    execute(conn,f"""UPDATE {JOB_TABLE} SET state='AGENT_TRACKING',message=%s,
        native_spec=JSON_SET(native_spec,'$.manual_tracking',CAST(%s AS JSON)),update_at=UTC_TIMESTAMP(3)
        WHERE id=%s AND state=%s AND active=1""",
        (message,json.dumps(marker,default=str),job['id'],job['state']))


def source_outcome(text):
    decoder = json.JSONDecoder()
    for index, char in enumerate(text or ''):
        if char == '{':
            try:
                result, _ = decoder.raw_decode(text[index:])
            except ValueError:
                continue
            if isinstance(result, dict) and result.get('status') in (
                    'completed', 'failed', 'not_submitted', 'still_running'):
                return result
    return {}


def tracking_due(checks,receipt):
    return getattr(checks,'tracking',lambda _:False)(receipt) is True


def readable(receipt):
    return receipt and ((receipt['state']=='CHECKING' and receipt.get('session_id'))
                        or (receipt['state']=='SUBMIT_UNKNOWN' and receipt.get('request_id')))


def follow_original(db,checks,job,receipt,*,discovery=False):
    """Only reconcile the original receipt. Neither launch nor request a new review."""
    with closing(db()) as conn:
        if receipt:
            state=receipt['state']
            if discovery and state in {'ERROR','DONE'}:
                update_job(conn,job,'AGENT_BLOCKED','只读核查已结束，超过时限，未派发采集')
                return
            if (state=='ERROR' and not receipt.get('session_id') and not receipt.get('request_id')
                    and receipt.get('message')=='已过等待时限，未发出请求'):
                update_job(conn,job,'AGENT_BLOCKED','超过等待时限，未发出回补请求')
                return
            outcome=source_outcome(receipt.get('raw_receipt') or receipt.get('message')) if state=='DONE' else {}
            if (not discovery and outcome.get('ref',job['id'])==job['id']
                    and not task_budget.in_flight(outcome) and outcome.get('terminal') is not False):
                status=outcome.get('status')
                if (status=='not_submitted' and not outcome.get('started') and not outcome.get('run_id')
                        and outcome.get('task_id') in (None,'',job['id'])):
                    update_job(conn,job,'AGENT_BLOCKED','来源电脑确认未启动采集，已停止本单')
                    return
                if status in ('completed','failed'):
                    proof,rows=evidence(conn,job,json.loads(job['native_spec'])['plan'])
                    if proof and status=='completed':
                        update_job(conn,job,*proof,receipt_verified=True,
                                   affected=outcome.get('affected_business_dates'))
                        return
                    if status=='failed' and rows==0:
                        update_job(conn,job,'FAILED','原程序已结束并返回失败，原表仍为 0 行',rows)
                        return
        since=checks.manual_since(receipt) if receipt and hasattr(checks,'manual_since') else None
        track(conn,job,since=since,discovery=discovery)


def update_job(conn, job, state, message, rows=None, *, receipt_verified=False, affected=None):
    if job['state'] == state:
        return
    finished = state in TERMINAL
    proof = ''
    values = ()
    if receipt_verified:
        proof = "native_spec=JSON_SET(native_spec,'$.receipt_verified',CAST('true' AS JSON)),"
        if affected is not None:
            proof = ("native_spec=JSON_SET(native_spec,'$.receipt_verified',CAST('true' AS JSON),"
                     "'$.plan.affected_business_dates',CAST(%s AS JSON)),")
            values = (json.dumps(affected),)
    execute(conn, f'''UPDATE {JOB_TABLE} SET {proof} state=%s, message=%s, verified_rows=%s,
        active=%s, completed_at=IF(%s, UTC_TIMESTAMP(3), NULL), update_at=UTC_TIMESTAMP(3)
        WHERE id=%s AND state=%s AND active=1''',
        (*values, state, message, rows, None if finished else 1, finished, job['id'], job['state']))


def prepare_job(db, checks, job):
    spec = json.loads(job['native_spec'])
    with closing(db()) as conn:
        row = ledger_record(conn, spec['ledger_id'], job['source_type'])
        if not row or (row['job_code'], row['table_name'], row['period']) != (
                job['job_code'], job['table_name'], str(job['period'])):
            update_job(conn, job, 'AGENT_BLOCKED', '这条采集记录已经变化，请重新选择。')
            return
        try:
            scope = source_scope(conn, row)
        except NativeError as exc:
            update_job(conn, job, 'AGENT_BLOCKED', str(exc))
            return
        if scope['account_id'] != job['account_id']:
            update_job(conn, job, 'AGENT_BLOCKED', '账号已变化，请重新选择。')
            return
    check = checks.poll(checks.discovery(job, scope))
    if tracking_due(checks,check):
        follow_original(db,checks,job,check,discovery=True)
        return
    if check['state'] in AGENT_ACTIVE:
        return
    with closing(db()) as conn:
        if check['state'] != 'DONE':
            checks.review_failure(check, scope['availability_reason'])
            update_job(conn, job, 'AGENT_BLOCKED', '暂时无法联系来源电脑或读取采集方式，请重新发起。')
            return
        proposal, reason = checked_proposal(check)
        if reason:
            checks.review_failure(check, scope['availability_reason'])
            update_job(conn, job, 'AGENT_BLOCKED', reason)
            return
        try:
            plan, row, rows, status = checked_scope(conn, proposal, scope['ledger_id'], job['source_type'])
            if rows:
                review = existing_data_review(plan, rows, status)
                update_job(conn, job, 'AGENT_BLOCKED' if review else 'AVAILABLE',
                           review or '原表已有数据，无需回补。', rows)
                return
            allowed_scope(row, rows, status, bool(job['recheck_empty']))
        except NativeError as exc:
            update_job(conn, job, 'AGENT_BLOCKED', str(exc))
            return
        via_agent = uses_source_agent(job['source_type'])
        if not via_agent:
            worker = get_worker(conn, job['source_type'])
            if not worker['online'] or worker.get('native_protocol') != 1 or worker.get('stage') not in {'READY', 'BUSY'}:
                update_job(conn, job, 'AGENT_BLOCKED', '已找到原程序，来源电脑的生产接单程序暂未就绪。')
                return
        spec.update(plan=plan, via_agent=via_agent)
        execute(conn, f'''UPDATE {JOB_TABLE} SET state=%s, native_spec=%s, baseline_reported=%s,
            message=%s, update_at=UTC_TIMESTAMP(3)
            WHERE id=%s AND state='AGENT_CHECKING' AND active=1''',
            ('AGENT_QUEUED' if via_agent else 'QUEUED', json.dumps(spec, ensure_ascii=False),
             row['reported_at'], '已找到原采集程序，等待执行。', job['id']))


def evidence(conn, job, plan):
    ledger = one(conn, f'''SELECT {LEDGER_COLUMNS} FROM data_availability_status
        WHERE source_type=%s AND job_code=%s AND table_name=%s AND (period_type='day' OR period_type IS NULL) AND period=%s
          AND (id=%s OR account_id=%s)
        ORDER BY reported_at DESC,id DESC LIMIT 1''',
        (job['source_type'], job['job_code'], job['table_name'], str(job['period']),
         plan['ledger_id'], job['account_id']))
    rows = original_count(conn, plan, job['period'])
    route = replace(native_route(job, plan), report_only=True)
    return verify(job, ledger, None, rows, route), rows


def dispatch_job(db, checks, job):
    stale=(job.get('state_age') or job.get('queue_age') or 0)>=task_budget.ADMISSION_TRACK
    if job['state'] == 'AGENT_CHECKING':
        if stale and checks.discovery_receipt(job['id']) is None:
            with closing(db()) as conn:
                update_job(conn,job,'AGENT_BLOCKED','等待超时，未进入生产采集')
            return
        prepare_job(db, checks, job)
        return
    spec = json.loads(job['native_spec'])
    if job['state']=='AGENT_TRACKING':
        discovery=bool((spec.get('manual_tracking') or {}).get('discovery'))
        receipt=checks.discovery_receipt(job['id']) if discovery else checks.execution_receipt(job['id'])
        if readable(receipt):
            receipt=checks.poll(receipt)
        follow_original(db,checks,job,receipt,discovery=discovery)
        return
    plan = spec['plan']
    receipt = checks.execution_receipt(job['id'])
    if receipt is None:
        if job['state']!='AGENT_QUEUED' or stale:
            with closing(db()) as conn:
                track(conn,job)
            return
        # Recheck the same record before contacting the source machine.
        with closing(db()) as conn:
            try:
                plan, row, rows, classification = checked_scope(conn, plan, plan['ledger_id'], job['source_type'])
                if rows:
                    review = existing_data_review(plan, rows, classification)
                    update_job(conn, job, 'AGENT_BLOCKED' if review else 'AVAILABLE',
                               review or '原表已查到数据，无需再跑采集', rows)
                    return
                allowed_scope(row, rows, classification, bool(job['recheck_empty']))
            except NativeError:
                update_job(conn, job, 'AGENT_BLOCKED', '提交前发现原表或账号状态已变化，请重新检查')
                return
        scope = dict(plan, ref=job['id'], business_day=str(job['period']),
                     account_name=job['account_name'], availability_reason=row.get('reason') or '')
        receipt = checks.execution(job, scope)
    if job['state']=='AGENT_QUEUED' or readable(receipt):
        receipt = checks.poll(receipt)
    if tracking_due(checks,receipt):
        follow_original(db,checks,job,receipt)
        return
    with closing(db()) as conn:
        if receipt['state'] in {'SUBMITTING', 'SUBMIT_UNKNOWN', 'CHECKING'}:
            if receipt['session_id']:
                update_job(conn, job, 'AGENT_RUNNING', '来源 Agent 已接单，等待生产启动证据')
            return
        proof, rows = evidence(conn, job, plan)
        outcome = source_outcome(receipt.get('raw_receipt') or receipt['message']) if receipt['state'] == 'DONE' else {}
        status = outcome.get('status')
        if proof:
            update_job(conn, job, *proof, receipt_verified=status == 'completed',
                       affected=outcome.get('affected_business_dates'))
            return
        if status in {'failed', 'not_submitted'} or receipt['state'] == 'ERROR':
            stored = json.loads(receipt.get('job_codes') or '{}')
            checks.review_failure(receipt, stored.get('scope', {}).get('availability_reason'))
        if status == 'not_submitted' and rows:
            update_job(conn, job, 'AVAILABLE', '原表已查到数据，无需再跑采集', rows)
        elif (status == 'not_submitted' or (receipt['state'] == 'ERROR'
                and not receipt['session_id'] and not receipt['request_id'])):
            update_job(conn, job, 'AGENT_BLOCKED', '来源电脑未能开始采集，请重新检查', rows)
        elif status == 'failed' and rows == 0:
            update_job(conn, job, 'FAILED', '原采集程序返回失败，原表仍为 0 行', rows)
        elif job['state'] in {'AGENT_QUEUED', 'AGENT_RUNNING'}:
            update_job(conn, job, 'AGENT_VERIFYING', '正在核对原表和最新采集状态')
        elif job['state'] == 'AGENT_VERIFYING' and job['state_age'] >= 120:
            update_job(conn, job, 'AGENT_REVIEW', '已回查原表，仍需确认最新采集状态', rows)


def run_queue(db_env, db_key, checks, stop):
    def db():
        return connect(db_env, db_key)

    # A single serial reader prevents slow standalone checks from occupying
    # production workers or depending on an open dashboard tab.
    watcher=Thread(target=_standalone_loop,args=(checks,stop),name='standalone-checks',daemon=True)
    watcher.start()
    try:
        with ThreadPoolExecutor(max_workers=4,thread_name_prefix='manual-receipt') as readers:
            _queue_loop(db,checks,stop,readers)
    finally:
        watcher.join(timeout=2)


def _standalone_loop(checks,stop):
    while not stop.is_set():
        try:
            checks.watch_standalone()
        except Exception as exc:
            LOG.warning('Standalone check awaiting original receipt (%s)',type(exc).__name__)
        stop.wait(4)


def _queue_loop(db,checks,stop,readers):
    def advance(job):
        try:
            dispatch_job(db,checks,job)
        except Exception as exc:
            LOG.warning('Source Agent job %s awaiting recovery (%s)', job['id'], type(exc).__name__)

    pending={}
    last_read={}
    while not stop.is_set():
        try:
            with closing(db()) as conn:
                jobs = query(conn, f'''SELECT *, TIMESTAMPDIFF(SECOND,update_at,UTC_TIMESTAMP(3)) AS state_age,
                    TIMESTAMPDIFF(SECOND,created_at,UTC_TIMESTAMP(3)) AS queue_age
                    FROM {JOB_TABLE} WHERE active=1
                      AND state IN ('AGENT_CHECKING','AGENT_QUEUED','AGENT_RUNNING','AGENT_VERIFYING','AGENT_REVIEW','AGENT_TRACKING')
                    ORDER BY state='AGENT_TRACKING', state='AGENT_REVIEW', update_at''')
            # Bound old reads independently, without building up duplicate polls.
            pending={ref:f for ref,f in pending.items() if not f.done()}
            last_read={j['id']:last_read.get(j['id'],0) for j in jobs if j['state']=='AGENT_TRACKING'}
            for job in sorted(jobs,key=lambda j:last_read.get(j['id'],-1)):
                if stop.is_set():
                    return
                ref=job['id']
                if ref in pending:
                    continue
                if job['state']!='AGENT_TRACKING':
                    advance(job)
                elif len(pending)<4:
                    last_read[ref]=time.monotonic()
                    pending[ref]=readers.submit(advance,job)
        except Exception as exc:
            LOG.warning('Source Agent queue temporarily unavailable (%s)', type(exc).__name__)
        stop.wait(8)
