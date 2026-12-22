"""Approve and verify WIS US Temu snapshots in their original delivery sessions."""
from __future__ import annotations

import json
import logging
import re
import time
from contextlib import closing
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from agent_check import AgentError, linked
from storage import (BEIJING, JOB_TABLE, LEDGER_COLUMNS, classify, clean_reason, connect,
                     execute, one, overlapping_backfill, query, queue_admission)
from storage import release_auto_hold as release
from unknown_delivery import is_current, remote_target, route_fingerprint
from unknown_watch import ENV, GRACE, TABLE, report_time

SOURCE = 'rpa_D'
CALLER = 'dashboard-D'
TASK = 'voyage:temu_product_sales_management'
BUSINESS_TABLE = 'temu_product_sales_management_detail_record'
DATABASE = 'd_root_project_voyager_db'
ACCOUNT_ID, ACCOUNT_NAME, STORE_ID, REGION = -8, 'WIS US', '27847905503035', '全球'
PROTOCOL = 'temu-snapshot-approval-v1'
TIMEOUT = 1800
LOG = logging.getLogger(__name__)


def current_scope(row, now):
    return bool(row and (row['source_type'], row['job_code'], row['table_name'], row['period_type'],
                        row['account_id'], row['account_name'], row['period']) == (
                            SOURCE, TASK, BUSINESS_TABLE, 'day', ACCOUNT_ID, ACCOUNT_NAME,
                            datetime.fromtimestamp(now, BEIJING).date().isoformat()))


def build_approval(item, row, now):
    if not current_scope(row, now) or not is_current(row, item, now) or classify(row)[0] != 'failed':
        return None
    stamp = report_time(row['reported_at'])
    if now - max(stamp.replace(tzinfo=BEIJING).timestamp(), item['observed']) < GRACE:
        return None
    if not all(re.fullmatch(pattern, item[key] or '') for key, pattern in (
            ('ref', r'[a-f0-9]{32}'), ('request_id', r'req_[a-f0-9]{32}'),
            ('session_id', r'[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}'))):
        return None
    packet = json.loads(item['payload'])
    scope = dict(ledger_id=row['id'], job_code=TASK, table=BUSINESS_TABLE,
                 business_day=row['period'], account_id=ACCOUNT_ID, account_name=ACCOUNT_NAME)
    if (packet['scope'] != scope or packet['source'] != SOURCE or packet['period_type'] != 'day'
            or packet['ref'] != item['ref']):
        return None
    route = remote_target(packet)
    if not route or route[0] != SOURCE or route_fingerprint(*route) != item['route']:
        return None
    ref = uuid5(NAMESPACE_URL, f'data-availability/{PROTOCOL}/{item["ref"]}').hex
    return dict(protocol=PROTOCOL, decision='approved', check_id=ref, delivery_ref=item['ref'],
                session_id=item['session_id'], delivery_request_id=item['request_id'], source_type=SOURCE,
                caller=CALLER, target_database=DATABASE, ziniao_store_id=STORE_ID, region=REGION,
                reported_at=str(stamp), **scope)


def target_rows(conn, period):
    return one(conn, f'''SELECT COUNT(*) AS rows_count, MIN(collected_at) AS first_collection
        FROM {DATABASE}.{BUSINESS_TABLE}
        WHERE stat_date=%s AND ziniao_store_id=%s AND shop_name=%s AND region=%s''',
               (period, STORE_ID, ACCOUNT_NAME, REGION))


def reserve(conn, item, now, *, rejected_format_ref=None):
    with queue_admission(conn):
        row = one(conn, f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s', (item['ledger'],))
        approval = build_approval(item, row, now)
        if not approval:
            return
        if rejected_format_ref:
            if rejected_format_ref != approval['check_id']:
                return
            previous = one(conn, f"""SELECT native_spec,message FROM {JOB_TABLE}
                WHERE id=%s AND source_type=%s AND state='AGENT_BLOCKED'
                AND COALESCE(active,0)=0""", (rejected_format_ref,SOURCE))
            if (not previous or json.loads(previous['native_spec']).get('approval') != approval
                    or '未通过单行审批格式校验。未启动采集，未写库' not in (previous['message'] or '')):
                return
            approval = single_line_retry(approval)
        ref = approval['check_id']
        if (one(conn, f'SELECT id FROM {JOB_TABLE} WHERE id=%s', (ref,))
                or overlapping_backfill(conn, SOURCE, BUSINESS_TABLE, row['period'])
                or target_rows(conn, row['period'])['rows_count']):
            return
        execute(conn, f'''INSERT INTO {JOB_TABLE}
            (id,source_type,job_code,table_name,period,account_id,account_name,shop_code,
             state,active,created_at,update_at,baseline_reported,message,native_spec)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'AUTO_HELD',1,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3),%s,%s,%s)''',
                (ref, SOURCE, TASK, BUSINESS_TABLE, row['period'], ACCOUNT_ID, ACCOUNT_NAME,
                 str(ACCOUNT_ID), row['reported_at'], '看板已自动批准 Temu 当日快照定向回补',
                 json.dumps(dict(approval=approval, period_type='day', route=item['route']), ensure_ascii=False)))
        LOG.info('Temu approval %s reserved for ledger %s in session %s', ref, row['id'], approval['session_id'])
        return approval


def single_line_retry(approval):
    return dict(approval, check_id=uuid5(NAMESPACE_URL, 'single-line/'+approval['check_id']).hex)


def approval_text(approval):
    # D verifies the entire relay request as one machine line, not its last line.
    return 'TEMU_AUTO_APPROVAL=' + json.dumps(approval, ensure_ascii=True, sort_keys=True)


def execution_text(approval):
    """Separate operator instruction, only after confirmed non-execution."""
    command = (r"& 'D:\oversea.data.collector\.venv\Scripts\python.exe' -B "
               r"'D:\oversea.data.collector\temu_product_sales_daily_collector.py' "
               f'--repair-ledger-id {approval["ledger_id"]} '
               r"--runtime-root 'D:\oversea.data.collector' "
               f'--ref {approval["check_id"]} --approval-session {approval["session_id"]}')
    return ('看板已明确批准一次 Temu 当日定向回补。请立即运行下面已安装的生产入口。'
            '入口从 D 机 AI Link 中继核对本次批准和原始送达记录，再检查台账、日期、目标表、现有生产锁和防重。'
            '不用访问派单端的回环地址，无需查询中央批准表或修改权限。'
            '等命令真实退出，若同店生产锁占用且尚未启动，按原冷却等待仍可复用同一批准，勿为已启动或退出不明的任务重跑。'
            '最终回复另起一行 TEMU_AUTO_RESULT= 加 JSON，字段 ref、status（completed 或 blocked）、'
            'started（布尔值）、exit_code、reason。仅完整执行并退出 0 回报 completed。\n'
            + command)


def verified_state(conn, approval, ledger, outcome):
    if not ledger or (ledger['source_type'], ledger['job_code'], ledger['table_name'], ledger['period'],
                      ledger['period_type'], ledger['account_id'], ledger['account_name']) != (
                          SOURCE, TASK, BUSINESS_TABLE, approval['business_day'], 'day', ACCOUNT_ID, ACCOUNT_NAME):
        return None
    baseline = datetime.fromisoformat(approval['reported_at'])
    if not ledger['reported_at'] or ledger['reported_at'] <= baseline:
        return None
    category, partial = classify(ledger)
    if partial or category not in {'success', 'empty'}:
        return None
    evidence = target_rows(conn, approval['business_day'])
    count = evidence['rows_count']
    if ledger['rows_count'] != count:
        return None
    completed = outcome and outcome.get('status') == 'completed' and outcome.get('started') is True and outcome.get('exit_code') == 0
    if category == 'success' and count > 0 and baseline < evidence['first_collection'] <= ledger['reported_at']:
        return 'FILLED' if completed else 'AVAILABLE', count
    if category == 'empty' and count == 0:
        return 'EMPTY', count
    return None


def result_for(session, ref):
    if session.get('status') != 'idle' or session.get('queued'):
        return None
    latest = session.get('last_result') or {}
    for line in (latest.get('result') or '').splitlines():
        if line.startswith('TEMU_AUTO_RESULT='):
            try:
                value = json.loads(line.partition('=')[2])
            except ValueError:
                continue
            if isinstance(value, dict) and value.get('ref') == ref:
                return value
    return None


def advance(db, conn, job, now, *, resume_only=False):
    spec = json.loads(job['native_spec'])
    approval = spec['approval']
    ref = approval['check_id']
    expired = now - job['created_at'].replace(tzinfo=timezone.utc).timestamp() >= TIMEOUT
    ledger = one(conn, f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s', (approval['ledger_id'],))
    item = db.execute('''SELECT n.*,g.ledger,g.identity,g.observed FROM dispatch_delivery n
        JOIN eligible_gap g ON g.id=n.gap_id WHERE n.ref=? AND n.status='delivered'
        AND g.state IN ('waiting','blocked','review')''', (approval['delivery_ref'],)).fetchone()
    attempt = spec.get('attempted')
    can_send = (not resume_only and not expired and item and build_approval(item, ledger, now) == approval
                and not target_rows(conn, approval['business_day'])['rows_count'])
    if not attempt and not can_send:
        if verified := verified_state(conn, approval, ledger, None):
            state, count = verified
            release(conn, ref, state, f'来源任务已恢复，核对原表和台账均为 {count} 行', count)
        else:
            release(conn, ref, 'AGENT_BLOCKED', '提交前发现台账、数据范围或观察期已变化')
        return

    outcome = None
    rejected = None
    try:
        if (resume_only and attempt) or (not expired and (can_send or spec.get('request_id'))):
            with linked(SOURCE) as (peer, client):
                route = remote_target(dict(source=SOURCE, phase='notice'))
                if not route or route[0] != peer or route_fingerprint(*route) != spec['route']:
                    raise AgentError('原送达路由已变化')
                if resume_only:
                    reply = client.tool('read_session', peer=peer, session_id=approval['session_id'], limit=1)
                    if not reply.get('is_error') and reply.get('status') == 'completed':
                        outcome = result_for(reply.get('result') or {}, ref)
                else:
                    if not attempt:
                        spec['attempted'] = True
                        execute(conn, f'UPDATE {JOB_TABLE} SET native_spec=%s WHERE id=%s',
                                (json.dumps(spec, ensure_ascii=False), ref))
                    if spec.get('request_id'):
                        response = client.tool('request_status', request_id=spec['request_id'])
                    else:
                        response = client.tool('send_message', peer=peer, session_id=approval['session_id'],
                                               client_id=ref, text=approval_text(approval))
                        if response.get('id'):
                            spec['request_id'] = response['id']
                    if response.get('status') == 'completed' and not response.get('is_error'):
                        session = client.tool('read_session', peer=peer, session_id=approval['session_id'], limit=1)
                        outcome = result_for(session.get('result') or {}, ref)
                    elif response.get('status') in {'expired', 'cancelled', 'failed', 'completed'}:
                        rejected = '来源 Agent 未确认接受该批准（' + response['status'] + '）'
    except (AgentError, TimeoutError, OSError, ValueError, KeyError):
        LOG.warning('Temu approval %s transport unavailable; retaining original ref', ref)

    ledger = one(conn, f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s', (approval['ledger_id'],))
    verified = verified_state(conn, approval, ledger, outcome)
    if verified and (outcome or expired and not resume_only or rejected):
        state, count = verified
        completed = bool(outcome and outcome.get('status') == 'completed'
                         and outcome.get('started') is True and outcome.get('exit_code') == 0)
        release(conn, ref, state, f'已回查 Temu 原表和台账，核验 {count} 行', count,
                receipt_verified=completed)
    elif (rejected or (expired and not resume_only) or (outcome and (
            outcome.get('status') == 'blocked' or resume_only and outcome.get('status') == 'completed'))):
        detail = rejected or (outcome or {}).get('reason') or '等待收据或查库超时，需按原批准核查'
        state = 'FAILED' if outcome and outcome.get('started') is True else 'AGENT_BLOCKED'
        release(conn, ref, state, clean_reason(detail))
    else:
        execute(conn, f'UPDATE {JOB_TABLE} SET native_spec=%s,update_at=UTC_TIMESTAMP(3) WHERE id=%s',
                (json.dumps(spec, ensure_ascii=False), ref))


def process_approvals(db, *, env=ENV, resume_only=False):
    now = time.time()
    cursor = db.execute('SELECT live_at FROM indexed_cursor').fetchone()
    items = []
    if not resume_only and cursor and now - cursor['live_at'] < 45:
        items = db.execute('''SELECT n.*,g.ledger,g.identity,g.observed FROM dispatch_delivery n
            JOIN eligible_gap g ON g.id=n.gap_id JOIN indexed_gap x ON x.gap_id=g.id
            WHERE n.source=? AND g.tbl=? AND g.period=? AND n.status='delivered'
            AND g.state IN ('waiting','blocked','review') AND g.due<=?
            ORDER BY g.due,g.id''', (SOURCE, BUSINESS_TABLE,
                                   datetime.fromtimestamp(now, BEIJING).date().isoformat(), now)).fetchall()
    with closing(connect(env)) as conn:
        for job in query(conn, f'''SELECT id,created_at,native_spec FROM {JOB_TABLE} WHERE state='AUTO_HELD'
                AND active=1 AND source_type=%s AND table_name=%s
                AND JSON_UNQUOTE(JSON_EXTRACT(native_spec,'$.approval.protocol'))=%s
                AND update_at<=UTC_TIMESTAMP(3)-INTERVAL 10 SECOND''', (SOURCE, BUSINESS_TABLE, PROTOCOL)):
            advance(db, conn, job, now, resume_only=resume_only)
        for item in items:
            reserve(conn, item, now)
