"""Hand a ledger anomaly to its owner and track delivery acknowledgements."""
from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from contextlib import closing
from datetime import datetime
from uuid import uuid4

from agent_check import AgentError, StdioLink, require_online_peer
from routes import collection_excluded
from storage import BEIJING, LEDGER_COLUMNS, clean_reason, connect, one
from unknown_agent import (local_notice_busy, local_poll, local_result, local_runner_stopped,
                           notice_session, notice_text, remote_target, request)
from unknown_watch import (COOLDOWN, WORK_INTAKE, ENV, GRACE, RUNTIME, TABLE, identity, work_days,
                           report_time, in_current_intake)

LOG = logging.getLogger(__name__)
POLL = 10
MAX_SEND_ATTEMPTS = 3
TRACK_TIMEOUT = 1800


def notice(row, ref):
    packet = request({**row, 'reason': clean_reason(row.get('reason'))}, 'notice', ref, {})
    if packet['source'] == 'rpa_I':
        packet['project'] = True
    packet['reported_at'] = str(row['reported_at'])
    return packet


def is_current(row, gap, now):
    return bool(row and row['state'] == 'UNKNOWN' and identity(row) == gap['identity']
                and row['source_type'] != 'rpa_A' and not collection_excluded(row)
                and in_current_intake(row, now) and not business_period_open(row,now))


def business_period_open(row, now):
    period = row['period']
    current = datetime.fromtimestamp(now,BEIJING).date().isoformat()[:len(period)]
    return 'business_day_open' in (row.get('reason') or '').lower() and current <= period


def notice_candidates(db, now, *, indexed):
    current = datetime.fromtimestamp(now, BEIJING)
    indexed_only = 'AND g.id IN (SELECT gap_id FROM indexed_gap)' if indexed else ''
    return db.execute(f"""WITH candidates AS (
            SELECT g.*, ROW_NUMBER() OVER (PARTITION BY g.source ORDER BY g.due,g.id) AS source_rank
            FROM eligible_gap g WHERE g.state IN ('waiting','blocked','review')
              AND g.due<=? AND g.observed<=? {indexed_only}
              AND {WORK_INTAKE}
              AND NOT EXISTS(SELECT 1 FROM timeout_queue t WHERE t.gap_id=g.id)
              AND NOT (instr(lower(COALESCE(json_extract(g.payload,'$.reason'),'')), 'business_day_open')>0
                       AND substr(?,1,length(g.period))<=g.period)
              AND NOT EXISTS (SELECT 1 FROM dispatch_delivery n WHERE n.gap_id=g.id
                               OR (n.source=g.source AND n.status='pending'))
              AND NOT EXISTS (SELECT 1 FROM dispatch d JOIN gap old ON old.id=d.gap_id
                               WHERE old.ledger=g.ledger)
        ) SELECT * FROM candidates WHERE source_rank<=4 ORDER BY source_rank,due,id""",
        (now, now-GRACE, *work_days(now), current.date().isoformat())).fetchall()


def enqueue_notices(db, conn, gaps, now):
    queued = set()
    for gap in gaps:
        if gap['source'] in queued:
            continue
        row = one(conn, f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s', (gap['ledger'],))
        if not is_current(row, gap, now):
            continue
        reported = report_time(row['reported_at']).replace(tzinfo=BEIJING).timestamp()
        if now-reported < GRACE:
            continue
        ref = uuid4().hex
        packet = notice(row, ref)
        with db:
            written = db.execute("""INSERT OR IGNORE INTO dispatch_delivery
                (gap_id,ref,source,payload,next_attempt) SELECT id,?,?,?,? FROM eligible_gap
                WHERE id=? AND payload=? AND state IN ('waiting','blocked','review')""",
                (ref, row['source_type'], json.dumps(packet, ensure_ascii=False), now,
                 gap['id'], gap['payload'])).rowcount
        if written:
            queued.add(gap['source'])


def record(db, item, now, status, detail='', *, request_id=None, session_id=None, delay=POLL):
    with db:
        db.execute("""UPDATE dispatch_delivery SET status=?, detail=?,
            request_id=COALESCE(?,request_id), session_id=?, delivered_at=?, next_attempt=? WHERE gap_id=?""",
            (status, clean_reason(detail), request_id, session_id, now if status == 'delivered' else None,
             now+delay, item['gap_id']))
    if status != 'pending':
        LOG.info('Notice %s for gap %s (%s): %s', item['ref'], item['gap_id'], item['source'], status)


def retry_undelivered(db, item, now, detail):
    if item['attempt'] >= MAX_SEND_ATTEMPTS:
        record(db, item, now, 'failed', detail)
        return
    packet = json.loads(item['payload'])
    packet['ref'] = uuid4().hex
    with db:
        db.execute("""UPDATE dispatch_delivery SET ref=?,payload=?,attempt=attempt+1,
            request_id=NULL,submitted_at=NULL,route=NULL,next_attempt=?,detail=? WHERE gap_id=?""",
            (packet['ref'], json.dumps(packet, ensure_ascii=False), now+COOLDOWN, detail, item['gap_id']))


def route_fingerprint(peer, config):
    env = config.get('env', {})
    return hashlib.sha256(json.dumps([peer, env.get('APB_RELAY_URL'),
        env.get('APB_CALLER_TOKEN_FILE')]).encode('utf-8')).hexdigest()


def send_remote(db, item, packet, now, *, current):
    route = remote_target(packet)
    if not route:
        if not re.fullmatch(r'rpa_[B-Z]', item['source']):
            record(db, item, now, 'failed', '未知来源')
        else:
            record(db, item, now, 'pending', '来源 Agent 尚未配置或路由暂不可用', delay=COOLDOWN)
        return
    peer, cfg = route
    fingerprint = route_fingerprint(peer, cfg)
    if item['route'] and item['route'] != fingerprint:
        record(db, item, now, 'failed', '原送达路由已更改，结果需按原请求核对')
        return
    client = StdioLink(cfg)
    try:
        client.initialize()
        if item['request_id']:
            response = client.tool('request_status', request_id=item['request_id'])
        elif current:
            if not item['submitted_at']:
                require_online_peer(peer, client)
                with db:
                    db.execute('UPDATE dispatch_delivery SET route=?,submitted_at=? WHERE gap_id=?',
                               (fingerprint,now,item['gap_id']))
            response = client.tool('start_session', peer=peer, workspace='rpa', client_id=item['ref'],
                                   title='数据表异常 '+packet['scope']['table'][:62], text=notice_text(packet))
        else:
            return
    finally:
        client.close()
    result = response.get('result')
    session = result.get('session_id') if isinstance(result, dict) and not response.get('is_error') else None
    request_id = response.get('id') or item['request_id']
    status = response.get('status')
    if session and status == 'completed':
        record(db,item,now,'delivered',peer,request_id=request_id,session_id=session)
    elif status in {'expired','cancelled'} and current:
        retry_undelivered(db,item,now,'中继确认该请求未送达')
    elif status in {'failed','uncertain','completed','expired','cancelled'}:
        record(db,item,now,'failed',f'来源 Agent 未返回接收凭据（{status}）',request_id=request_id)
    else:
        record(db,item,now,'pending','等待来源 Agent 接收',request_id=request_id)


def send_local(db, item, packet, now, *, current):
    session = notice_session(item['ref'])
    if session:
        record(db,item,now,'delivered','本机 API Agent 已启动',session_id=session)
    elif local_runner_stopped(item['ref']):
        result = local_result(item['ref']) or {}
        detail = result.get('reason') or '本机 API Agent 未启动'
        if current:
            retry_undelivered(db,item,now,detail)
        else:
            record(db,item,now,'failed',detail)
    elif current or item['submitted_at']:
        if not item['submitted_at']:
            if local_notice_busy():
                record(db,item,now,'pending','等待本机 API Agent 接收队列')
                return
            with db:
                db.execute('UPDATE dispatch_delivery SET submitted_at=? WHERE gap_id=?',(now,item['gap_id']))
        deadline = (item['submitted_at'] or now) + GRACE
        local_poll(packet,deadline=deadline)
        if now >= deadline and current and local_runner_stopped(item['ref']):
            retry_undelivered(db,item,now,'本机 Agent 未启动，等待重发')
        elif now >= deadline:
            record(db,item,now,'failed','本机 Agent 启动回执未确认')
        else:
            record(db,item,now,'pending','等待本机 Agent 接收')


def deliver_notices(db, *, indexed):
    now = time.time()
    cursor = db.execute('SELECT live_at FROM indexed_cursor' if indexed else 'SELECT live_at FROM cursor_state').fetchone()
    live = cursor and now-cursor['live_at'] < 45
    if live and (gaps := notice_candidates(db,now,indexed=indexed)):
        try:
            with closing(connect(ENV,readonly=True)) as conn:
                enqueue_notices(db,conn,gaps,now)
        except Exception:
            LOG.exception('Reading current ledger notices deferred')
    entries = db.execute("""SELECT n.*,g.ledger,g.identity,g.state AS gap_state,
        g.observed, g.payload AS latest_report,
        EXISTS(SELECT 1 FROM eligible_gap WHERE id=g.id) AS eligible
        FROM dispatch_delivery n JOIN gap g ON g.id=n.gap_id
        WHERE n.status='pending' AND n.next_attempt<=? ORDER BY n.next_attempt,n.gap_id""",(now,)).fetchall()
    for item in entries:
        now = time.time()
        packet = json.loads(item['payload'])
        latest = json.loads(item['latest_report'])
        current = bool(item['eligible'] and item['gap_state'] in {'waiting','blocked','review'}
                       and in_current_intake(latest,now) and not business_period_open(latest,now))
        if current and not item['submitted_at'] and not item['request_id']:
            stamp = report_time(latest['reported_at']).replace(tzinfo=BEIJING).timestamp()
            if now-max(stamp,item['observed']) < GRACE:
                record(db,item,now,'pending','台账重新上报，等待观察期结束',
                       delay=max(stamp,item['observed'])+GRACE-now)
                continue
            if report_time(packet['reported_at']) != report_time(latest['reported_at']):
                packet = notice(latest,item['ref'])
                with db:
                    db.execute('UPDATE dispatch_delivery SET payload=? WHERE gap_id=?',
                               (json.dumps(packet,ensure_ascii=False),item['gap_id']))
        if not current and not item['request_id'] and not (item['source']=='api' and item['submitted_at']):
            record(db,item,now,'failed','台账已变化或已过派单日期，未确认送达')
            continue
        if not live and not item['request_id'] and not (item['source']=='api' and item['submitted_at']):
            continue
        try:
            send = send_local if item['source']=='api' else send_remote
            send(db,item,packet,now,current=current)
        except (AgentError, TimeoutError, OSError, ValueError, KeyError) as exc:
            record(db,item,now,'pending',f'送达连接异常（{type(exc).__name__}）',delay=60)


def batch_record(route, filename):
    ref = (route or '').removeprefix('operator-batch:')
    if not re.fullmatch('[a-f0-9]{32}', ref):
        return {}
    for folder in RUNTIME.glob('batch-notices-????-??-??'):
        try:
            record = json.loads((folder/ref/filename).read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        if isinstance(record, dict):
            return record
    return {}


def read_original_session(item, *, batch=False):
    packet = notice(json.loads(item['ledger_payload']), item['ref'])
    target = remote_target(packet)
    session = item['session_id']
    request_id = item['request_id']
    if batch and not request_id and not session:
        request_id = batch_record(item['route'], 'request.json').get('request_id')
    if not target or not (request_id or session):
        return 'unconfirmed', session
    peer, cfg = target
    if item['route'] and not batch and item['route'] != route_fingerprint(peer, cfg):
        return 'unconfirmed', session
    if batch and item['status']=='delivered' and item['detail'] != peer:
        return 'unconfirmed', session
    client = StdioLink(cfg)
    try:
        client.initialize()
        if not session:
            reply = client.tool('request_status', request_id=request_id)
            data = reply.get('result')
            if reply.get('status') != 'completed' or reply.get('is_error') or not isinstance(data, dict):
                return 'unconfirmed', None
            session = data.get('session_id')
            if not session:
                return 'unconfirmed', None
        reply = client.tool('read_session', peer=peer, session_id=session, limit=1)
        data = reply.get('result')
        if reply.get('status') != 'completed' or reply.get('is_error') or not isinstance(data, dict):
            return 'unconfirmed', session
        if data.get('status') in {'idle', 'stopped', 'completed'} and data.get('queued') == 0 and data.get('last_result'):
            return 'ready', session
        return ('running' if data.get('status') in {'running', 'queued', 'starting'} or data.get('queued')
                else 'unconfirmed'), session
    finally:
        client.close()


def track_original_deliveries(db, *, pilot=None, today_only=False):
    """Track prior deliveries without starting, resuming, or cancelling any source job."""
    now = time.time()
    scope = f'AND {WORK_INTAKE}' if today_only else ''
    params = (now, pilot, pilot, *work_days(now)) if today_only else (now, pilot, pilot)
    items = db.execute(f'''SELECT n.*, g.ledger, g.payload AS ledger_payload, g.state AS gap_state,
          COALESCE(f.poll_after,0) AS poll_after
        FROM dispatch_delivery n JOIN gap g ON g.id=n.gap_id
        LEFT JOIN delivery_followup f ON f.gap_id=n.gap_id
        WHERE COALESCE(f.status,'tracking') IN ('tracking','blocked') AND COALESCE(f.poll_after,0)<=?
          AND (? IS NULL OR g.ledger=?) {scope}
        ORDER BY poll_after,n.gap_id LIMIT 200''', params).fetchall()
    remote = {}
    for item in items:
        session = item['session_id']
        batch = (item['route'] or '').startswith('operator-batch:')
        if not batch and item['status'] != 'delivered' and not any(
                item[field] for field in ('submitted_at', 'request_id', 'session_id', 'route')):
            status = 'cleared'  # The prior sender persisted its claim before any external call.
        elif item['source'] == 'api':
            if batch:
                end = batch_record(item['route'], 'local-end.json')
                status = 'cleared' if end.get('never_started') is True else (
                    'ready' if end.get('stopped') is True else 'unconfirmed')
            else:
                status = 'ready' if local_runner_stopped(item['ref']) else 'unconfirmed'
        else:
            key = (item['source'], item['route'], session or item['request_id'] or (item['route'] if batch else item['ref']))
            if key not in remote:
                if remote and time.time() - now >= 4:
                    continue
                try:
                    remote[key] = read_original_session(item, batch=batch)
                except (AgentError, TimeoutError, OSError, ValueError, KeyError):
                    remote[key] = 'unconfirmed', session
            status, session = remote[key]
        delay = POLL if status == 'running' else COOLDOWN
        queued_at = item['delivered_at'] or item['submitted_at'] or item['next_attempt']
        if batch and queued_at == float('inf'):
            queued_at = batch_record(item['route'], 'batch.json').get('created_at')
        expired = bool(queued_at and now - queued_at >= TRACK_TIMEOUT)
        with db:
            if session and not item['session_id']:
                db.execute('UPDATE dispatch_delivery SET session_id=? WHERE gap_id=?', (session, item['gap_id']))
            db.execute('''INSERT INTO delivery_followup VALUES(?,?,?) ON CONFLICT(gap_id)
                DO UPDATE SET status=excluded.status,poll_after=excluded.poll_after''',
                       (item['gap_id'], status if status in {'ready', 'cleared'} else 'tracking', now + delay))
            if status in {'ready', 'cleared'} and item['gap_state'] in {'blocked', 'uncertain'}:
                db.execute("UPDATE gap SET state='waiting' WHERE id=? AND state IN ('blocked','uncertain')",
                           (item['gap_id'],))
            elif status == 'unconfirmed' and expired:
                db.execute("""UPDATE gap SET state='uncertain',detail='原派单会话终态未确认，保留原请求并继续核查'
                    WHERE id=? AND state IN ('waiting','blocked','review')""", (item['gap_id'],))
