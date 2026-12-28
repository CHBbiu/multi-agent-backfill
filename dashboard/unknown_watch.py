"""Committed ledger changes and persistent UNKNOWN episodes on the dispatch host."""
from __future__ import annotations

import argparse
import json
import logging
import secrets
import sqlite3
import time
import pymysql
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.event import HeartbeatLogEvent, RotateEvent, XidEvent
from pymysqlreplication.row_event import DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent

from routes import collection_excluded, moxue_live_retired
from storage import BEIJING, LEDGER_COLUMNS, TASK_DB, connect, one, query

ROOT = Path(__file__).resolve().parent
ENV = ROOT.parent / 'config/local/task-db.env'
RUNTIME = ROOT / 'runtime/unknown-watch'
TABLE = 'data_availability_status'
GRACE = 900
POLL_SECONDS = 300
FULL_SECONDS = 1800
FRESH_SECONDS = POLL_SECONDS + 45
COOLDOWN = 300
LOG = logging.getLogger('unknown-watch')


def open_state(path):
    db = sqlite3.connect(path, timeout=15)
    db.row_factory = sqlite3.Row
    # The indexed monitor and dispatcher intentionally share one WAL state
    # database.  A short writer transaction should make the other side wait
    # instead of failing the whole scan with "database is locked".
    db.execute('PRAGMA busy_timeout=60000')
    db.execute('PRAGMA temp_store=MEMORY')
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript("""
        CREATE TABLE IF NOT EXISTS cursor_state (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), file TEXT, pos INTEGER,
            server_id INTEGER NOT NULL, live_at REAL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS gap (
            id INTEGER PRIMARY KEY, ledger INTEGER NOT NULL, identity TEXT NOT NULL,
            source TEXT NOT NULL, tbl TEXT NOT NULL, period TEXT NOT NULL, payload TEXT NOT NULL,
            observed REAL NOT NULL, due REAL NOT NULL, state TEXT NOT NULL,
            attempts INTEGER DEFAULT 0, detail TEXT DEFAULT '', notified TEXT, notified_at REAL);
        CREATE UNIQUE INDEX IF NOT EXISTS open_ledger ON gap(ledger)
            WHERE state NOT IN ('recovered','closed');
        CREATE INDEX IF NOT EXISTS gap_ledger ON gap(ledger,id);
        CREATE INDEX IF NOT EXISTS pending ON gap(state,due);
        CREATE TABLE IF NOT EXISTS task_clock (
            gap_id INTEGER PRIMARY KEY, started REAL NOT NULL, deadline REAL NOT NULL,
            basis TEXT NOT NULL, expired_at REAL);
        CREATE INDEX IF NOT EXISTS clock_due ON task_clock(deadline) WHERE expired_at IS NULL;
        CREATE INDEX IF NOT EXISTS gap_identity ON gap(identity);
        CREATE TABLE IF NOT EXISTS timeout_queue(
            gap_id INTEGER PRIMARY KEY, first_start REAL NOT NULL, round_start REAL NOT NULL,
            until_at REAL NOT NULL, next_check REAL NOT NULL, status TEXT NOT NULL,
            detail TEXT NOT NULL, original TEXT, round_no INTEGER NOT NULL DEFAULT 1,
            evidence TEXT, updated REAL NOT NULL);
        CREATE INDEX IF NOT EXISTS timeout_due ON timeout_queue(status,next_check);
        CREATE TABLE IF NOT EXISTS timeout_probe(
            source TEXT PRIMARY KEY, ref TEXT UNIQUE NOT NULL, packet TEXT NOT NULL, created REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS automatic_pause (
            source TEXT NOT NULL, database_name TEXT NOT NULL, table_name TEXT NOT NULL,
            account_id TEXT NOT NULL, PRIMARY KEY(source, database_name, table_name, account_id));
        CREATE TABLE IF NOT EXISTS automatic_source_pause (
            source TEXT PRIMARY KEY, reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS automatic_table_pause (
            source TEXT NOT NULL, database_name TEXT NOT NULL, table_name TEXT NOT NULL,
            reason TEXT NOT NULL, PRIMARY KEY(source,database_name,table_name));
        CREATE VIEW IF NOT EXISTS eligible_gap AS SELECT g.* FROM gap g
            WHERE NOT EXISTS (SELECT 1 FROM automatic_pause p WHERE p.source=g.source
                AND g.tbl IN (p.table_name,p.database_name||'.'||p.table_name)
                AND p.account_id=CAST(json_extract(g.payload,'$.account_id') AS TEXT));
        CREATE TABLE IF NOT EXISTS dispatch (
            id TEXT PRIMARY KEY, gap_id INTEGER NOT NULL, machine TEXT NOT NULL UNIQUE,
            scope TEXT NOT NULL UNIQUE, phase TEXT NOT NULL, receipt TEXT NOT NULL,
            created REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS dispatch_delivery (
            gap_id INTEGER PRIMARY KEY, ref TEXT NOT NULL UNIQUE, source TEXT NOT NULL,
            payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            next_attempt REAL NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
            route TEXT, submitted_at REAL, request_id TEXT, session_id TEXT,
            delivered_at REAL, detail TEXT NOT NULL DEFAULT '');
        CREATE INDEX IF NOT EXISTS delivery_pending ON dispatch_delivery(status,next_attempt);
        CREATE TABLE IF NOT EXISTS delivery_followup (
            gap_id INTEGER PRIMARY KEY, status TEXT NOT NULL, poll_after REAL NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS history (
            id TEXT PRIMARY KEY, gap_id INTEGER NOT NULL, phase TEXT NOT NULL,
            evidence TEXT NOT NULL, ended REAL NOT NULL);
        CREATE INDEX IF NOT EXISTS gap_history_latest ON history(gap_id,ended DESC);
        CREATE TABLE IF NOT EXISTS admission_event (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            gap_id INTEGER NOT NULL,
            ref TEXT NOT NULL DEFAULT '',
            attempt INTEGER NOT NULL DEFAULT 0,
            stage TEXT NOT NULL,
            outcome TEXT NOT NULL DEFAULT '',
            reason_code TEXT NOT NULL DEFAULT '',
            blocker_ref TEXT NOT NULL DEFAULT '',
            evidence TEXT NOT NULL DEFAULT '{}',
            next_probe REAL,
            created REAL NOT NULL,
            UNIQUE(gap_id,ref,attempt,stage));
        CREATE INDEX IF NOT EXISTS admission_event_gap ON admission_event(gap_id,created);
        CREATE INDEX IF NOT EXISTS admission_event_ref ON admission_event(ref,created);
        CREATE TABLE IF NOT EXISTS wis_vn_profile_event (
            ref TEXT PRIMARY KEY, ended REAL NOT NULL, status TEXT NOT NULL,
            retry_at REAL NOT NULL, receipt TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS notification (
            id TEXT PRIMARY KEY, gaps TEXT NOT NULL, body TEXT NOT NULL, receipt TEXT, tried REAL);
        CREATE TABLE IF NOT EXISTS i_receiver_incident (
            fault TEXT PRIMARY KEY, notice TEXT NOT NULL, opened REAL NOT NULL, last_seen REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS receipt_event (
            ref TEXT PRIMARY KEY, event_id TEXT NOT NULL UNIQUE, request TEXT NOT NULL,
            summary TEXT NOT NULL, due REAL NOT NULL, method TEXT NOT NULL DEFAULT 'POST',
            failures INTEGER NOT NULL DEFAULT 0, results TEXT NOT NULL DEFAULT '{}',
            outcome TEXT, created REAL NOT NULL);
        CREATE INDEX IF NOT EXISTS receipt_due ON receipt_event(due) WHERE outcome IS NULL;
        CREATE TABLE IF NOT EXISTS receipt_trace (
            event_id TEXT NOT NULL, requested REAL NOT NULL, method TEXT NOT NULL, http_status INTEGER,
            request_id TEXT, business_day TEXT, status TEXT, task_id TEXT, rule_ids TEXT);
        CREATE INDEX IF NOT EXISTS receipt_trace_event ON receipt_trace(event_id,requested);
        CREATE TABLE IF NOT EXISTS receipt_cursor (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), enabled_at TEXT, scanned TEXT);
        CREATE TABLE IF NOT EXISTS repair_cache (
            signature TEXT PRIMARY KEY, prep_ref TEXT NOT NULL, patch TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS executor_health (
            source TEXT PRIMARY KEY, failure_kind TEXT NOT NULL, reason TEXT NOT NULL,
            until_at REAL, failed_at REAL NOT NULL, evidence TEXT);
        CREATE TABLE IF NOT EXISTS solution_outbox (
            ref TEXT PRIMARY KEY, ledger INTEGER NOT NULL, payload TEXT NOT NULL,
            due REAL NOT NULL, published REAL);
        CREATE TABLE IF NOT EXISTS indexed_cursor (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), started TEXT NOT NULL,
            scanned TEXT NOT NULL, live_at REAL NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS indexed_gap (gap_id INTEGER PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS indexed_report (
            ledger INTEGER PRIMARY KEY, reported_at TEXT NOT NULL);
    """)
    # Keep the current blocker visible on the gap row. The immutable event
    # history remains the audit source, while these fields make the next probe
    # and current reason cheap to query from the dispatcher UI.
    gap_columns = {row[1] for row in db.execute('PRAGMA table_info(gap)')}
    for name, definition in (
            ('blocker_code', "TEXT NOT NULL DEFAULT ''"),
            ('next_probe', 'REAL')):
        if name not in gap_columns:
            db.execute(f'ALTER TABLE gap ADD COLUMN {name} {definition}')
    # Migrate the shared view so already-running dispatchers also honor pauses.
    view = db.execute("SELECT sql FROM sqlite_master WHERE type='view' AND name='eligible_gap'").fetchone()[0]
    # K's noon attribution can report UNKNOWN without authorizing another export.
    # Keep it visible in gap, but out of both single-day and range reservations.
    # D's half-hour live poll and daily ended-session job write the same table.
    # Only the latter reports a daily gap. Keep raw observations in gap.
    if any(rule not in view for rule in ('automatic_source_pause', 'automatic_table_pause',
            '[team_fee_noon_no_collect]', 'collection_complete_attribution_pending',
            'voyage:tiktok_vn_live_dashboard_5min_trend', 'pdd_moxue_official')):
        with db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('DROP VIEW eligible_gap')
            db.execute("""CREATE VIEW eligible_gap AS SELECT g.* FROM gap g
                WHERE NOT EXISTS (SELECT 1 FROM automatic_source_pause p WHERE p.source=g.source)
                  AND NOT EXISTS (SELECT 1 FROM automatic_table_pause p WHERE p.source=g.source
                    AND g.tbl IN (p.table_name,p.database_name||'.'||p.table_name))
                  AND NOT (g.source='rpa_C'
                    AND g.tbl IN ('pdd_shop_live_daily_data','d_root_project_new_brand_db.pdd_shop_live_daily_data')
                    AND (trim(COALESCE(json_extract(g.payload,'$.account_name'),'')) IN
                           ('pdd_moxue_official','拼多多墨雪官方旗舰店','墨雪官方旗舰店')
                      OR substr(rtrim(COALESCE(json_extract(g.payload,'$.account_name'),'')),
                                -length('[pdd_moxue_official]'))='[pdd_moxue_official]'
                      OR (trim(COALESCE(json_extract(g.payload,'$.account_name'),''))=''
                          AND COALESCE(json_extract(g.payload,'$.job_code'),'')='pdd_daily.48fa3a6f9d150d1c6eb4')))
                  AND NOT (g.source='rpa_D'
                    AND g.tbl IN ('ttvn_wis_tiktok_shop_live_dashboard_5min_trend_record',
                        'd_root_project_voyager_db.ttvn_wis_tiktok_shop_live_dashboard_5min_trend_record')
                    AND (COALESCE(json_extract(g.payload,'$.job_code'),'')<>'voyage:tiktok_vn_live_dashboard_5min_trend'
                         OR COALESCE(json_extract(g.payload,'$.period_type'),'')<>'day'))
                  AND NOT (g.source='rpa_K'
                    AND g.tbl IN ('douyin_jingxuanlianmeng_team_service_fee_order_daily',
                        'd_root_project_mid_db_financialanalysis.douyin_jingxuanlianmeng_team_service_fee_order_daily')
                    AND COALESCE(json_extract(g.payload,'$.job_code'),'')='douyin-buyin-service-fee-finance'
                    AND (COALESCE(json_extract(g.payload,'$.reason'),'')='collection_complete_attribution_pending'
                      OR instr(COALESCE(json_extract(g.payload,'$.reason'),''),'[team_fee_noon_no_collect]')>0))
                  AND NOT EXISTS (SELECT 1 FROM automatic_pause p WHERE p.source=g.source
                    AND g.tbl IN (p.table_name,p.database_name||'.'||p.table_name)
                    AND p.account_id=CAST(json_extract(g.payload,'$.account_id') AS TEXT))""")
    db.execute('''INSERT OR IGNORE INTO automatic_table_pause
        (source,database_name,table_name,reason) VALUES(?,?,?,?)''',
        ('rpa_I', 'd_root_project_mid_db_financialanalysis', 'xhs_merchant_monthly_bill_detail',
         '用户于2026-12-12要求仅每月1日由来源定时采集上月，停用自动缺口补跑'))
    db.execute('INSERT OR IGNORE INTO cursor_state(singleton,server_id) VALUES(1,?)',
               (secrets.randbelow(2**30) + 2**30,))
    db.commit()
    return db


def identity(row):
    fields = [row[k] for k in ('source_type','job_code','table_name','period_type','period','account_id')]
    if row['account_id'] is None:
        fields.append(row['account_name'])
    return json.dumps(fields, ensure_ascii=False)


def observe(db, row, when, deleted=False, *, indexed_since=None):
    # Retirement is not a successful backfill. Keep the actual episode intact.
    if moxue_live_retired(row):
        return
    ledger = row['id']
    current = db.execute("SELECT * FROM gap WHERE ledger=? AND state NOT IN ('recovered','closed')",
                         (ledger,)).fetchone()
    key = identity(row)
    unknown = (not deleted and row['state'] == 'UNKNOWN' and row['source_type'] != 'rpa_A'
               and not collection_excluded(row))
    if current and (not unknown or current['identity'] != key):
        db.execute("UPDATE gap SET state='recovered' WHERE id=?", (current['id'],))
        current = None
    if not unknown:
        return
    report = row['reported_at']
    if not current:
        if not report:
            return
        if indexed_since is not None:
            if report_time(report) < report_time(indexed_since):
                return
        elif not in_current_intake(row,when):
            return
    payload = json.dumps(row, ensure_ascii=False, default=str)
    if current:
        db.execute('UPDATE gap SET payload=? WHERE id=?', (payload,current['id']))
    else:
        db.execute("""INSERT INTO gap(ledger,identity,source,tbl,period,payload,observed,due,state)
            VALUES(?,?,?,?,?,?,?,?,'waiting')""", (ledger,key,row['source_type'],row['table_name'],
            row['period'],payload,when,when+GRACE))


def report_time(value):
    if value is None:
        return None
    stamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    if stamp.tzinfo is not None:
        stamp = stamp.astimezone(BEIJING).replace(tzinfo=None)
    return stamp


def indexed_alive(now, heartbeat):
    return bool(heartbeat and 0 <= now - heartbeat < FRESH_SECONDS)


def first_report_at(report, when):
    return min(when, report_time(report).replace(tzinfo=BEIJING).timestamp())


def reported_today(row, now=None):
    report = report_time(row.get('reported_at')) if row else None
    current = datetime.fromtimestamp(time.time() if now is None else now, BEIJING).replace(tzinfo=None)
    return report is not None and report.date() == current.date() and report <= current


# Intake follows the report day. The business period only scopes the actual job.
CURRENT_INTAKE = "substr(json_extract(g.payload,'$.reported_at'),1,10)=?"
WORK_INTAKE = "substr(json_extract(g.payload,'$.reported_at'),1,10) IN (?,?)"


def work_days(now):
    today=datetime.fromtimestamp(now,BEIJING).date()
    return today.isoformat(),(today-timedelta(days=1)).isoformat()


def intake_arguments(now):
    today = datetime.fromtimestamp(now, BEIJING).date()
    return (today.isoformat(),)


def in_current_intake(row, now):
    report=report_time(row.get('reported_at')) if row else None
    return (report is not None and report.date().isoformat() in work_days(now)
            and report<=datetime.fromtimestamp(now,BEIJING).replace(tzinfo=None))


def report_advanced(row, gap):
    report = report_time(row['reported_at'])
    previous = report_time(json.loads(gap['payload']).get('reported_at'))
    return report is not None and (previous is None or report > previous)


def observe_indexed(db, row, when, *, indexed_since):
    """Apply a latest-row observation while holding the SQLite write transaction."""
    if moxue_live_retired(row):
        return
    report = report_time(row['reported_at'])
    if report is None or report < report_time(indexed_since):
        return
    ledger = row['id']
    unknown = (row['state'] == 'UNKNOWN' and row['source_type'] != 'rpa_A'
               and not collection_excluded(row))
    current = db.execute("""SELECT * FROM gap WHERE ledger=?
        AND state NOT IN ('recovered','closed')""", (ledger,)).fetchone()
    recorded = db.execute('SELECT reported_at FROM indexed_report WHERE ledger=?', (ledger,)).fetchone()
    if not current and not recorded and not unknown:
        return
    prior = current
    if not prior and not recorded:
        # An existing SQLite database may only have the gap's saved report.
        prior = db.execute("""SELECT payload FROM gap JOIN indexed_gap ON id=gap_id
            WHERE ledger=? ORDER BY id DESC LIMIT 1""", (ledger,)).fetchone()
    previous = report_time(recorded['reported_at']) if recorded else None
    saved = report_time(json.loads(prior['payload']).get('reported_at')) if prior else None
    if saved is not None and (previous is None or saved > previous):
        previous = saved
    if previous is not None and (report < previous or (report == previous and not current)):
        return

    if unknown and current:
        same_identity = current['identity'] == identity(row)
        if not same_identity and report == previous:
            return
        advanced = previous is None or report > previous
        new_report_day = advanced and saved is not None and report.date() > saved.date()
        if same_identity and (current['state'] == 'blocked' or
                              (current['state'] == 'waiting' and new_report_day)):
            last = db.execute('SELECT phase,evidence FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',
                              (current['id'],)).fetchone()
            old_check = (last and last['phase'] == 'check' and current['attempts'] == 0
                         and not json.loads(last['evidence']).get('preflight_policy'))
            if new_report_day or old_check:
                # An updated report is new evidence, not a fresh 90-minute budget.
                db.execute("""UPDATE gap SET state='waiting', observed=?, due=MAX(due,?)
                    WHERE id=? AND NOT EXISTS (SELECT 1 FROM dispatch WHERE gap_id=gap.id)
                    AND NOT EXISTS (SELECT 1 FROM task_clock t WHERE t.gap_id=gap.id
                                    AND (t.expired_at IS NOT NULL OR t.deadline<=?))""",
                           (first_report_at(report, when), first_report_at(report, when) + GRACE,
                            current['id'], when))
    # Repeated UNKNOWN updates refresh the evidence, never the wait or cooldown.
    # A recovery observed between reports ends the episode in observe().
    observe(db, row, first_report_at(report, when), indexed_since=indexed_since)
    db.execute("""INSERT INTO indexed_report(ledger,reported_at) VALUES(?,?)
        ON CONFLICT(ledger) DO UPDATE SET reported_at=excluded.reported_at""",
               (ledger, report.isoformat()))
    if unknown:
        db.execute("""INSERT OR IGNORE INTO indexed_gap SELECT id FROM gap
            WHERE ledger=? AND identity=? AND state NOT IN ('closed','recovered')""",
                   (ledger, identity(row)))


def bootstrap(db, conn):
    # The position precedes the consistent read. Replaying the overlap is idempotent.
    marker = one(conn,'SHOW MASTER STATUS')
    now = time.time()
    start = datetime.fromtimestamp(now, BEIJING).date()
    rows = query(conn, f"""SELECT {LEDGER_COLUMNS} FROM {TABLE}
        WHERE reported_at >= %s AND reported_at < %s AND state='UNKNOWN'
        AND source_type <> 'rpa_A'""",(start,start+timedelta(days=1)))
    existing=db.execute("SELECT id,ledger FROM gap WHERE state NOT IN ('closed','recovered')").fetchall()
    confirmed={r['id']:r for r in rows}
    missing=[g['ledger'] for g in existing if g['ledger'] not in confirmed]
    for offset in range(0,len(missing),200):
        batch=missing[offset:offset+200]
        marks=','.join(['%s']*len(batch))
        details=query(conn,f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id IN ({marks})',batch)
        confirmed.update((r['id'],r) for r in details)
    with db:
        for g in existing:
            if g['ledger'] not in confirmed:
                db.execute("UPDATE gap SET state='recovered' WHERE id=?",(g['id'],))
        for row in confirmed.values():
            observe(db,row,now)
        if existing:
            # A purged log cannot prove continuity. Preserve budgets and restart only the debounce.
            db.execute("UPDATE gap SET due=MAX(due,?) WHERE state='waiting'",(now+GRACE,))
        db.execute('UPDATE cursor_state SET file=?,pos=?,live_at=0 WHERE singleton=1',
                   (marker['File'],marker['Position']))
    LOG.info('Bootstrap observed %d candidate ledger rows',len(rows))


def consume(db):
    with closing(connect(ENV, readonly=True)) as conn:
        cursor = db.execute('SELECT * FROM cursor_state').fetchone()
        if not cursor['file']:
            bootstrap(db,conn)
            cursor = db.execute('SELECT * FROM cursor_state').fetchone()
        settings = dict(host=conn.host,port=conn.port,user=conn.user,password=conn.password,
                        charset='utf8mb4',connect_timeout=8)
    stream = BinLogStreamReader(connection_settings=settings, server_id=cursor['server_id'],
        log_file=cursor['file'],log_pos=cursor['pos'],resume_stream=True,blocking=True,
        only_schemas=[TASK_DB],only_tables=[TABLE],use_column_name_cache=True,
        only_events=[WriteRowsEvent,UpdateRowsEvent,DeleteRowsEvent,XidEvent,RotateEvent,HeartbeatLogEvent],
        slave_heartbeat=5)
    pending = []
    saved = 0.
    with closing(stream):
        for event in stream:
            if isinstance(event,(WriteRowsEvent,UpdateRowsEvent,DeleteRowsEvent)):
                for change in event.rows:
                    row = change['after_values'] if isinstance(event,UpdateRowsEvent) else change['values']
                    pending.append((row,isinstance(event,DeleteRowsEvent)))
                continue
            now = time.time()
            if not isinstance(event,XidEvent) and pending:
                continue
            if isinstance(event,RotateEvent) or (not pending and now-saved<5):
                continue
            # Heartbeats don't always carry a position. Use the last complete transaction.
            if isinstance(event,HeartbeatLogEvent):
                with db:
                    db.execute('UPDATE cursor_state SET live_at=?',(now,))
                saved = now
                continue
            with db:
                # Only the final image of a ledger row within a transaction was visible.
                for row,deleted in {r['id']:(r,d) for r,d in pending}.values():
                    observe(db,row,event.timestamp or now,deleted)
                db.execute('UPDATE cursor_state SET file=?,pos=?,live_at=?',
                           (stream.log_file,stream.log_pos,min(now,event.timestamp or now)))
            pending.clear()
            saved = now


def poll_indexed(db, conn):
    """Consume recent ledger reports by their existing reported_at index."""
    now=one(conn,'SELECT NOW(3) AS ts')['ts']
    start=now.replace(hour=0, minute=0, second=0, microsecond=0)-timedelta(days=1)
    cursor=db.execute('SELECT * FROM indexed_cursor').fetchone()
    if not cursor or report_time(cursor['started']) != start:
        # Rewind existing installations once, and reset at Beijing midnight.
        with db:
            db.execute('''INSERT INTO indexed_cursor VALUES(1,?,?,0)
                ON CONFLICT(singleton) DO UPDATE SET started=excluded.started,scanned=excluded.scanned,live_at=0''',
                       (str(start),str(start)))
    scanned=report_time(cursor['scanned']) if cursor and report_time(cursor['started']) == start else start
    upper=now-timedelta(seconds=5)
    if upper<=scanned:
        return
    # At Beijing midnight rewind to the start of yesterday, keeping the indexed scan.
    full = (scanned == start or
            (upper-start).total_seconds() // FULL_SECONDS > (scanned-start).total_seconds() // FULL_SECONDS)
    point=start if full else max(start,scanned-timedelta(seconds=45))
    ledger=0
    total=0
    while True:
        rows=query(conn,f"""SELECT /*+ MAX_EXECUTION_TIME(2000) */ {LEDGER_COLUMNS}
            FROM {TABLE} FORCE INDEX (idx_reported)
            WHERE reported_at<=%s AND (reported_at>%s OR (reported_at=%s AND id>%s))
            ORDER BY reported_at,id LIMIT 256""",(upper,point,point,ledger))
        total += len(rows)
        with db:
            db.execute('BEGIN IMMEDIATE')
            for row in rows:
                observe_indexed(db, row, time.time(), indexed_since=start)
        if len(rows)<256:
            break
        point,ledger=rows[-1]['reported_at'],rows[-1]['id']
        time.sleep(0.2)
    with db:
        db.execute('UPDATE indexed_cursor SET scanned=?,live_at=?',
                   (str(upper),time.time() if now-upper<timedelta(seconds=30) else 0))
    LOG.info('Scan %s through %s rows=%s', 'full' if full else 'incremental',upper,total)


def next_indexed_delay(now):
    # Align to clock boundaries, allowing for the five-second commit buffer.
    # On restart scan immediately, then rejoin the regular schedule.
    return POLL_SECONDS - ((now - 8) % POLL_SECONDS)


def run(indexed=False):
    RUNTIME.mkdir(parents=True,exist_ok=True)
    logging.basicConfig(filename=RUNTIME/'monitor.log',level=logging.INFO,
                        format='%(asctime)s %(levelname)s %(message)s',encoding='utf-8')
    from unknown_dispatch import service_lock
    with service_lock(RUNTIME/'monitor.lock'), closing(open_state(RUNTIME/'state.sqlite3')) as db:
        LOG.info('Ledger monitor started indexed=%s', indexed)
        paused = False
        while True:
            try:
                if indexed:
                    try:
                        (RUNTIME/'monitor.pulse').touch()
                    except OSError:
                        LOG.warning('Cannot save local monitor heartbeat')
                    with closing(connect(ENV,readonly=True)) as conn:
                        poll_indexed(db,conn)
                    if paused:
                        LOG.info('Ledger monitor resumed')
                        paused = False
                    time.sleep(max(1, next_indexed_delay(time.time())))
                else:
                    consume(db)
            except Exception as exc:
                LOG.exception('Ledger monitor paused')
                paused = True
                try:
                    with db:
                        db.execute('UPDATE cursor_state SET live_at=0')
                        if indexed:
                            db.execute('UPDATE indexed_cursor SET live_at=0')
                        if not indexed and isinstance(exc,pymysql.OperationalError) and exc.args[0]==1236 and 'purged' in str(exc).lower():
                            db.execute('UPDATE cursor_state SET file=NULL,pos=NULL')
                except sqlite3.OperationalError as mark_error:
                    # Another writer can still hold the lock. The dispatcher
                    # expires stale heartbeats without moving our scan point.
                    if getattr(mark_error, 'sqlite_errorcode', 0) & 255 not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                        raise
                    LOG.warning('State busy while marking pause, retrying from last committed scan')
                time.sleep(10)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--indexed',action='store_true',help='Read recent ledger reports through idx_reported')
    try:
        run(parser.parse_args().indexed)
    except Exception:
        LOG.exception('Ledger monitor exited')
        raise
