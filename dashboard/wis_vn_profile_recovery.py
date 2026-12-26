"""Recover the shared D-machine WIS.VN profile before individual backfills."""
from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import h_dispatch_slots
import task_budget
from agent_check import AgentError
from storage import BEIJING, clean_reason
from unknown_watch import GRACE, identity, in_current_intake, report_time

SOURCE, PROFILE = 'rpa_D', 'WIS.VN'
PHASE = 'profile_recovery'
PROTOCOL = 'wis-vn-profile-recovery-v1'
SHOP_ID = 7495805375576902554
TARGETS = {
    'tiktok_shop_creator_order_detail_daily': ('five_rpa:tiktok_creator', -2),
    'tiktok_shop_affiliate_partner_order_detail': ('five_rpa:tiktok_affiliate', -2),
    'ttvn_wis_tiktok_shop_live_dashboard_key_metrics_record': ('voyage:tiktok_vn_live_dashboard_key_metrics', SHOP_ID),
    'ttvn_wis_tiktok_shop_live_dashboard_5min_trend_record': ('voyage:tiktok_vn_live_dashboard_5min_trend', SHOP_ID),
    'ttvn_wis_tiktok_finance_transaction_order_detail_record': ('voyage:tiktok_vn_finance_transactions', SHOP_ID),
}
DATE_COLUMNS = {
    'tiktok_shop_creator_order_detail_daily': 'order_local_date',
    'tiktok_shop_affiliate_partner_order_detail': 'time_created',
    'ttvn_wis_tiktok_shop_live_dashboard_key_metrics_record': 'business_date',
    'ttvn_wis_tiktok_shop_live_dashboard_5min_trend_record': 'ended_business_date',
    'ttvn_wis_tiktok_finance_transaction_order_detail_record': 'order_settled_date',
}
# A reopened connection can be shared even if one of the collectors takes
# longer to report than the others. An unconfirmed action suppresses new automatic
# attempts for the report day. The original source locks always remain authoritative.
REPORT_SPREAD = 30 * 60
REPORT_MAX_AGE = 2 * 3600
REQUEST_TTL = 600
RECHECK = 60
SUCCESS_COOLDOWN = 3600
LOG = logging.getLogger(__name__)


def profile_scope(row):
    return (row['source_type'] == SOURCE and row.get('account_name') == PROFILE and row['period_type'] == 'day'
            and TARGETS.get(row['table_name']) == (row['job_code'], row['account_id']))


def matching(row, gap, now):
    if not (row and profile_scope(row) and row['state'] == 'UNKNOWN' and in_current_intake(row, now)
            and identity(row) == gap['identity']):
        return False
    age = now - max(gap['observed'], report_time(row['reported_at']).replace(tzinfo=BEIJING).timestamp())
    if not GRACE <= age <= REPORT_MAX_AGE:
        return False
    reason = row.get('reason') or ''
    if reason.strip().lower() == 'refresh_failed:timeouterror':
        return True  # Ask the source to distinguish connection from page or export timeouts.
    detail = reason + ' ' + gap['detail']
    # D also reports the connection verb before the browser name. Don't
    # treat "已连接浏览器，等待导出超时" as a failed attach.
    if re.search(r'(?:连接|附加)(?:到)?(?:紫鸟)?浏览器(?:时)?(?:发生)?超时', detail):
        return True
    return bool(re.search(r'CDP|WebSocket|Playwright|浏览器连接|浏览器会话|浏览器调试', detail, re.I)
                and re.search(r'timeout|timed out|超时', detail, re.I))


def report_span(gap):
    return report_time(json.loads(gap['payload'])['reported_at'])


def candidates(db, now):
    if h_dispatch_slots.reservations(db, SOURCE):
        return []
    return pending(db, now)


def deferred(db, now):
    return (db.execute('SELECT 1 FROM executor_health WHERE source=? AND (until_at IS NULL OR until_at>?)',
                          (SOURCE, now)).fetchone()
            or db.execute('SELECT 1 FROM wis_vn_profile_event WHERE retry_at>? LIMIT 1', (now,)).fetchone())


def pending(db, now):
    """Find work before slots drain so new work cannot starve shared recovery."""
    if deferred(db, now):
        return []
    gaps = [gap for gap in db.execute('''SELECT g.* FROM eligible_gap g JOIN indexed_gap i ON i.gap_id=g.id
        WHERE g.source=? AND g.due<=? AND g.state IN ('waiting','blocked','review')
        AND g.observed>=? ORDER BY g.id''', (SOURCE, now, now-REPORT_MAX_AGE))
        if not task_budget.due(db,gap['id'],now) and matching(json.loads(gap['payload']), gap, now)]
    # Prefer the latest group with two distinct tables and reports close together.
    gaps.sort(key=report_span, reverse=True)
    for newest in gaps:
        nearest = [gap for gap in gaps if 0 <= (report_span(newest)-report_span(gap)).total_seconds() <= REPORT_SPREAD]
        if len({gap['tbl'] for gap in nearest}) >= 2 and any(not g['notified'] for g in nearest):
            return sorted(nearest, key=lambda gap: gap['ledger'])
    return []


def live_members(db, conn, ids, now, *, latest, original_busy, evidence_required=True):
    members = []
    for gap_id in ids:
        gap = db.execute("SELECT * FROM eligible_gap WHERE id=? AND state IN ('waiting','blocked','review')",
                         (gap_id,)).fetchone()
        if not gap or original_busy(db, gap):
            continue
        row = latest(conn, gap)
        if not (row and row['state']=='UNKNOWN' and identity(row)==gap['identity']
                and row['account_name']==PROFILE and in_current_intake(row, now)):
            continue
        if evidence_required and not matching(row, gap, now):
            continue
        members.append((gap, row))
    return members


def _limit_request(db, receipt, now):
    """Cap the profile operation without starting or shortening the collection clocks."""
    req = receipt['req']
    packet = req['profile_recovery']
    ids = tuple(receipt['members'])
    if not ids or deferred(db, now) or req.get('_tracking_only'):
        return False
    marks = ','.join('?' for _ in ids)
    bounds = db.execute(f"""SELECT count(*),min(t.deadline),min(t.started+?),min(q.until_at),min(q.first_start+?)
        FROM eligible_gap g LEFT JOIN task_clock t ON t.gap_id=g.id
        LEFT JOIN timeout_queue q ON q.gap_id=g.id
        WHERE g.id IN ({marks}) AND g.source=? AND g.state IN ('waiting','blocked','review')
            AND g.due<=? AND NOT ({task_budget.admission_blocked('g.id')})""",
        (task_budget.LIMIT,task_budget.LIMIT,*ids,SOURCE,now,now,now)).fetchone()
    if bounds[0] != len(ids):
        return False
    deadline = min(t for t in (receipt['deadline'], datetime.fromisoformat(packet['expires_at']).timestamp(),
                               req.get('task_deadline'), req.get('episode_until'), *bounds[1:]) if t is not None)
    if deadline <= now:
        return False
    receipt['deadline'] = deadline
    packet['expires_at'] = datetime.fromtimestamp(deadline, timezone.utc).isoformat()
    return True


def enqueue(db, conn, gaps, *, latest, original_busy):
    now = time.time()
    members = live_members(db, conn, (g['id'] for g in gaps), now, latest=latest, original_busy=original_busy)
    if len({row['table_name'] for _, row in members}) < 2 or not any(not g['notified'] for g,_ in members):
        return
    stamps = [report_time(row['reported_at']) for _, row in members]
    if (max(stamps)-min(stamps)).total_seconds() > REPORT_SPREAD:
        return
    ref = uuid4().hex
    anchor, row = members[0]
    local_now = datetime.fromtimestamp(now, BEIJING)
    report_day = local_now.date().isoformat()
    midnight = datetime.combine(local_now.date()+timedelta(days=1), datetime.min.time(), BEIJING)
    deadline = min(now+REQUEST_TTL, midnight.timestamp()-1)
    if deadline <= now:
        return
    scope = dict(ledger_id=row['id'], table=row['table_name'])
    packet = dict(protocol=PROTOCOL, ref=ref, profile=PROFILE, report_day=report_day,
                  ledger_ids=sorted(r['id'] for _, r in members),
                  expires_at=datetime.fromtimestamp(deadline, timezone.utc).isoformat())
    request = dict(ref=ref, phase=PHASE, source=SOURCE, scope=scope, period_type='day', previous={},
                   automatic_report_day=report_day, profile_recovery=packet)
    receipt = dict(req=request, members=[g['id'] for g, _ in members], deadline=deadline)
    with db:
        db.execute('BEGIN IMMEDIATE')
        # The preceding flight may have completed between selection and
        # reservation in this very dispatcher cycle.
        if not _limit_request(db, receipt, time.time()):
            return
        if h_dispatch_slots.reservations(db, SOURCE):
            return
        if db.execute('INSERT OR IGNORE INTO dispatch VALUES(?,?,?,?,?,?,?)',
                      (ref,anchor['id'],SOURCE,PHASE,PHASE,json.dumps(receipt,ensure_ascii=False),now)).rowcount:
            LOG.info('WIS.VN profile check reserved: %s, ledger ids %s', ref, packet['ledger_ids'])


def prompt(req):
    packet = req['profile_recovery']
    return ('正式看板批准。仅用 D 机已安装的 WIS.VN 紫鸟档案恢复程序，核对真实 AI Link 请求、原店铺锁和桌面锁。'
            '请执行下方固定命令一次，等待退出并原样返回其完整 JSON。锁占用按程序返回 wait。'
            '禁止启动采集、改代码、改账号、写业务表或改台账。\n'
            r"& 'D:\oversea.data.collector\.venv\Scripts\python.exe' -B "
            r"'D:\oversea.data.collector\scripts\wis_vn_profile_recovery.py' "
            f"--ref {req['ref']}\nWIS_VN_PROFILE_RECOVERY=" + json.dumps(packet, ensure_ascii=False, separators=(',', ':')))


def valid_result(result, ref):
    if (not isinstance(result, dict) or result.get('ref') != ref or result.get('profile') != PROFILE
            or type(result.get('restarted')) is not bool):
        return False
    status = result.get('status')
    if status == 'ready':
        return result.get('verified') is True
    if status == 'wait':
        try:
            return not result['restarted'] and datetime.fromisoformat(result['until']).tzinfo is not None
        except (ValueError, TypeError, KeyError):
            return False
    return status in {'blocked', 'uncertain'}


def last_verified(db, ledger, now):
    row = db.execute('''SELECT ref FROM wis_vn_profile_event e WHERE e.status='ready' AND e.retry_at>?
        AND EXISTS(SELECT 1 FROM json_each(e.receipt,'$.ledger_ids') WHERE value=?)
        ORDER BY ended DESC LIMIT 1''', (now, ledger)).fetchone()
    return row['ref'] if row else None


def finish(db, conn, flight, receipt, result, now, *, latest, original_busy, release):
    request = receipt['req']
    status = result['status']
    reason = clean_reason(result.get('reason') or status)
    retry_at = now + SUCCESS_COOLDOWN
    if status == 'wait':
        retry_at = max(now+RECHECK, min(now+900, datetime.fromisoformat(result['until']).timestamp()))
    elif status == 'uncertain':
        today = datetime.fromtimestamp(now, BEIJING).date()
        retry_at = max(now+RECHECK, datetime.combine(today, datetime.min.time(), BEIJING).timestamp()+86400)
    elif status == 'obsolete':
        retry_at = now
    members = live_members(db, conn, receipt['members'], now, latest=latest, original_busy=original_busy,
                           evidence_required=False) if status in {'ready','wait'} else []
    state = {'ready':'AUTO_DONE', 'wait':'AUTO_DONE', 'obsolete':'AUTO_EXPIRED'}.get(status, 'AGENT_BLOCKED')
    # Also releases an orphaned hold if the dispatcher stopped after acquiring it
    # and before saving the acknowledgement in SQLite.
    release(conn, flight['id'], state, ('WIS.VN 档案检查：'+reason)[:255])
    evidence = dict(result=result, ledger_ids=request['profile_recovery']['ledger_ids'],
                    request_id=receipt.get('request_id'), session=receipt.get('session'))
    with db:
        for gap, _ in members:
            if task_budget.due(db, gap['id'], time.time()):
                continue  # A late profile result cannot revive an expired collection.
            if status == 'ready':
                db.execute("UPDATE gap SET state='waiting',detail=? WHERE id=? AND notified IS NULL AND state IN ('waiting','blocked','review')",
                           ('WIS.VN 共用档案已核验，继续原定向回补', gap['id']))
            else:
                # A generic collector_failed report may only name the connection
                # error in detail. The wait reason is also stored in the event.
                db.execute("""UPDATE gap SET due=MAX(due,?),detail=COALESCE(NULLIF(detail,''),?)
                              WHERE id=? AND state='waiting'""",
                           (retry_at, '等待 WIS.VN 原采集锁：'+reason, gap['id']))
        db.execute('INSERT OR IGNORE INTO wis_vn_profile_event VALUES (?,?,?,?,?)',
                   (flight['id'],now,status,retry_at,json.dumps(evidence,ensure_ascii=False)))
        db.execute('DELETE FROM dispatch WHERE id=?', (flight['id'],))
    LOG.info('WIS.VN profile check %s: %s (%s)', flight['id'], status, reason)


def run(db, conn, flight, receipt, *, latest, original_busy, hold, release, remote_poll):
    now = time.time()
    req = receipt['req']

    def save(data):
        with db:
            task_budget.bind(db,flight['gap_id'],data,time.time())
            db.execute('UPDATE dispatch SET receipt=? WHERE id=?', (json.dumps(data,ensure_ascii=False),flight['id']))

    def done(result):
        # Persist the source result first. A transient database error during the
        # final recheck must not cause a second remote submission.
        receipt['result'] = result
        save(receipt)
        finish(db, conn, flight, receipt, result, now, latest=latest, original_busy=original_busy, release=release)

    if 'result' in receipt:
        done(receipt['result'])
        return
    if not receipt.get('submission_started'):
        if not _limit_request(db, receipt, now):
            done(dict(status='obsolete', reason='原档案检查已过期、冷却或暂停，取消未发送的检查'))
            return
        members = live_members(db, conn, receipt['members'], now, latest=latest, original_busy=original_busy)
        if now >= receipt['deadline'] or len({row['table_name'] for _, row in members}) < 2:
            done(dict(status='obsolete', reason='提交前已无两个符合条件的异常表'))
            return
        if {row['id'] for _, row in members} != set(req['profile_recovery']['ledger_ids']):
            done(dict(status='obsolete', reason='提交前台账范围已变化，重新核对'))
            return
        gap, row = members[0]
        if not hold(conn, gap, row, flight['id'], PHASE):
            return
        if not _limit_request(db, receipt, time.time()):
            done(dict(status='obsolete', reason='登记占位后检查条件已变化，原请求未发送'))
            return
        receipt.update(guard=True, submission_started=True)
        save(receipt)

    now = time.time()
    if now >= receipt['deadline']+RECHECK:
        done(dict(status='uncertain', reason='未收到可核验的档案恢复终态，今天保留原请求不重开'))
        return
    if not (receipt.get('request_id') or receipt.get('session')) and not _limit_request(db, receipt, now):
        return  # A lost acknowledgement does not permit a fresh launch past the cutoff.
    try:
        result = remote_poll(req, receipt, save)
    except (AgentError, OSError, TimeoutError):
        return
    if valid_result(result, req['ref']):
        done(result)
