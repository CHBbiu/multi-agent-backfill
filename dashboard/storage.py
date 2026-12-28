from __future__ import annotations

import json
import os
import re
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import pymysql
import h_dispatch_slots
from routes import XHS, Route

TASK_DB = 'd_root_project_task_db'
TARGET_DB, SOURCE, TASK, TABLE, BATCH = XHS.database, XHS.source, XHS.task, XHS.table, XHS.batch
BEIJING = timezone(timedelta(hours=8))
JOB_TABLE = 'availability_backfill_job'
WORKER_TABLE = 'availability_backfill_worker'
WORKER_TTL = 90
APP_DIR = Path(__file__).resolve().parent
LEDGER_COLUMNS = ('id, source_type, job_code, job_name, table_name, account_id, '
                  'account_name, period_type, period, state, rows_count, reason, reported_at')
RUN_ID = re.compile(r'\brun_id=([\da-fA-F-]{32,36})(?=;|\s|$)')
MISSING_REASONS = re.compile(r'\b(?:report_missing|not_collected|collection_pending|job_failed)\b', re.I)
TERMINAL = {'FILLED', 'EMPTY', 'FAILED', 'AVAILABLE', 'AGENT_BLOCKED'}
RUN_LOCK = 'data-availability-backfill-'


def env_file(path):
    values = {}
    for line in Path(path).read_text(encoding='utf-8-sig').splitlines():
        key, sep, value = line.strip().removeprefix('export ').partition('=')
        if sep and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', key.strip()):
            values[key.strip()] = value.strip().strip('\"\'')
    return values


def connect(path=None, key='TASK_DB_URL', *, readonly=False):
    values = env_file(path) if path else {}
    raw_url = os.environ.get('DAS_TASK_DB_URL') or values.get(key)
    if raw_url:
        url = urlsplit(raw_url)
        if url.scheme.split('+', 1)[0] != 'mysql' or not url.hostname:
            raise ValueError('需要有效的 MySQL 连接设置')
        config = dict(host=url.hostname, port=url.port or 3306,
                      user=unquote(url.username or ''), password=unquote(url.password or ''))
    else:
        config = dict(host=values['TASK_MYSQL_HOST'], port=int(values.get('TASK_MYSQL_PORT', 3306)),
                      user=values['TASK_MYSQL_USER'], password=values['TASK_MYSQL_PASSWORD'])
    config.update(database=TASK_DB, charset='utf8mb4', cursorclass=pymysql.cursors.DictCursor,
                  connect_timeout=5, read_timeout=10, write_timeout=10, autocommit=not readonly)
    bind = values.get('TASK_MYSQL_BIND_ADDRESS') if key == 'TASK_DB_URL' and not os.environ.get('DAS_TASK_DB_URL') else None
    def establish(kwargs):
        # Retry connection establishment only. No SQL has run at this point, so
        # a transient network failure cannot replay business work.
        for attempt in range(3):
            try:
                return pymysql.connect(**kwargs)
            except pymysql.OperationalError as exc:
                if exc.args[0] not in (2003, 2013) or attempt == 2:
                    raise
                time.sleep(0.2 * (attempt + 1))

    try:
        conn = establish(dict(config, **({'bind_address': bind} if bind else {})))
    except pymysql.OperationalError as exc:
        # A DHCP change can invalidate the preferred local address. Retry only
        # connection establishment, never replay SQL or retry rejected credentials.
        if not bind or exc.args[0] not in (2003, 2013):
            raise
        conn = establish(config)
    if readonly:
        with conn.cursor() as cur:
            cur.execute('START TRANSACTION READ ONLY')
    return conn


def query(conn, sql, args=()):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def one(conn, sql, args=()):
    return next(iter(query(conn, sql, args)), None)


def execute(conn, sql, args=()):
    with conn.cursor() as cur:
        return cur.execute(sql, args)


@contextmanager
def transaction(conn):
    conn.begin()
    try:
        yield
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def today():
    return datetime.now(BEIJING).date()


def create_queue(conn):
    execute(conn, f'''CREATE TABLE IF NOT EXISTS {JOB_TABLE} (
        id CHAR(32) NOT NULL PRIMARY KEY,
        source_type VARCHAR(32) NOT NULL DEFAULT '{SOURCE}',
        job_code VARCHAR(128) NOT NULL DEFAULT '{TASK}',
        table_name VARCHAR(128) NOT NULL DEFAULT '{TABLE}',
        period DATE NOT NULL,
        account_id BIGINT NOT NULL,
        account_name VARCHAR(255) NOT NULL,
        shop_code VARCHAR(32) NOT NULL,
        state VARCHAR(24) NOT NULL,
        active TINYINT NULL DEFAULT 1,
        worker_id VARCHAR(64) NULL,
        baseline_batch CHAR(32) NULL,
        baseline_reported DATETIME(3) NULL,
        message VARCHAR(255) NULL,
        verified_rows BIGINT NULL,
        batch_id CHAR(32) NULL,
        native_spec JSON NULL,
        recheck_empty TINYINT NOT NULL DEFAULT 0,
        created_at DATETIME(3) NOT NULL,
        started_at DATETIME(3) NULL,
        completed_at DATETIME(3) NULL,
        update_at DATETIME(3) NOT NULL,
        UNIQUE KEY uk_active_scope (source_type, job_code, table_name, period, account_id, active),
        KEY idx_queue (source_type, state, created_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
    fields = {row['Field'] for row in query(conn, f'SHOW COLUMNS FROM {JOB_TABLE}')}
    if 'source_type' not in fields:
        execute(conn, f'''ALTER TABLE {JOB_TABLE}
            ADD COLUMN source_type VARCHAR(32) NOT NULL DEFAULT '{SOURCE}' AFTER id,
            ADD COLUMN job_code VARCHAR(128) NOT NULL DEFAULT '{TASK}' AFTER source_type,
            ADD COLUMN table_name VARCHAR(128) NOT NULL DEFAULT '{TABLE}' AFTER job_code,
            DROP INDEX uk_active_scope, DROP INDEX idx_queue,
            ADD UNIQUE KEY uk_active_scope (source_type, job_code, table_name, period, account_id, active),
            ADD KEY idx_queue (source_type, state, created_at)''')
    if 'native_spec' not in fields:
        execute(conn, f'ALTER TABLE {JOB_TABLE} ADD COLUMN native_spec JSON NULL AFTER batch_id')
    if 'recheck_empty' not in fields:
        execute(conn, f'ALTER TABLE {JOB_TABLE} ADD COLUMN recheck_empty TINYINT NOT NULL DEFAULT 0 AFTER native_spec')
    execute(conn, f'''CREATE TABLE IF NOT EXISTS {WORKER_TABLE} (
        source_type VARCHAR(32) NOT NULL PRIMARY KEY,
        worker_id VARCHAR(64) NOT NULL,
        account_map JSON NOT NULL,
        stage VARCHAR(32) NOT NULL,
        cadence_from DATE NULL,
        heartbeat_at DATETIME(3) NOT NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')


def clean_reason(value):
    value = str(value or '')
    value = re.sub(r'(?i)(?:https?|mysql(?:\+\w+)?)://[^\s;]+', '[链接]', value)
    value = re.sub(r'(?i)(password|token|authorization|cookie|secret|sessionkey)(\s*[:=]\s*)[^\s;,]+',
                   r'\1\2[已隐藏]', value)
    return value[:450]


def classify(row, run_state=None):
    state = (row.get('state') or '').upper()
    reason = str(row.get('reason') or '').lower()
    if state == 'READY':
        partial = bool(re.search(r'(?:^|[;\s])(?:partial[:=]|window=|attribution_incomplete)', reason))
        return 'success', partial
    if state == 'EMPTY':
        confirmed = re.search(r'\b(?:platform_no_data|verified_zero)\b', reason)
        return ('empty' if confirmed else 'review'), False
    if state == 'EXPECTED' or re.search(r'\b(?:business_day_open|collection_pending|not_yet_generated)\b', reason):
        return 'pending', False
    explicit_failure = re.search(
        r'\b(?:task_failed|collect_failed|refresh_failed|parse_failed|generation_timeout|'
        r'decimal_out_of_range|invalid-sessionkey|login_required|proxyerror)\b', reason)
    if state in {'FAILED', 'ERROR'} or run_state in {'FAILED', 'TIMED_OUT', 'TIMEOUT', 'ERROR'} or explicit_failure:
        return 'failed', False
    return 'review', bool(re.search(r'\b(?:partial|attribution_incomplete)\b', reason))


def pilot_ledger(conn, period, account_id, route=XHS):
    return one(conn, f'''SELECT {LEDGER_COLUMNS} FROM data_availability_status
        WHERE job_code=%s AND table_name=%s AND period=%s AND account_id=%s AND source_type=%s
        ORDER BY reported_at DESC, id DESC LIMIT 1''',
        (route.task, route.table, str(period), account_id, route.source))


def pilot_evidence(conn, period, scope, route: Route = XHS):
    business_date = date.fromisoformat(str(period))
    batch = None
    if route.batch:
        periods = ' AND '.join(f'{field}=%s' for field in route.batch_dates)
        total = 'page_total' if route.page_total else "CASE WHEN status='no_data' AND row_count=0 THEN 0 END"
        batch = one(conn, f'''SELECT status, {total} AS page_total, row_count, sync_batch_id
            FROM {route.database}.{route.batch} WHERE {route.batch_account}=%s AND {periods}''',
            (scope, *((business_date,) * len(route.batch_dates))))
    if route.date_interval:
        detail_clause = f'{route.detail_date} >= %s AND {route.detail_date} < %s'
        details = (business_date, business_date + timedelta(days=1))
    else:
        detail_clause = f'{route.detail_date}=%s'
        details = (business_date,)
    if route.detail_condition:
        detail_clause = f'{detail_clause} AND {route.detail_condition}'
    rows = one(conn, f'''SELECT COUNT(*) AS n FROM {route.database}.{route.table}
        WHERE {route.detail_account}=%s AND {detail_clause}''', (scope, *details))['n']
    return batch, rows


def precheck(ledger, batch, rows):
    outcome = classify(ledger or {})[0]
    if rows:
        return 'AVAILABLE', '业务表已有数据，请核对最新台账', rows
    if outcome == 'success' or (batch and batch['status'] == 'success' and batch['row_count']):
        return 'NEEDS_REVIEW', '成功记录与业务表不一致，需核实', None
    if outcome == 'empty' or (batch and batch['status'] == 'no_data' and batch['page_total'] == 0):
        return 'EMPTY', '已核实平台无数据', 0
    return None


def missing_evidence(row, status):
    return status == 'failed' or row['state'] == 'EXPECTED' or bool(MISSING_REASONS.search(row.get('reason') or ''))


def verify(job, ledger, batch, rows, route=XHS):
    baseline_reported = job['baseline_reported']
    fresh_report = ledger and ledger['reported_at'] and (
        not baseline_reported or ledger['reported_at'] > baseline_reported)
    fresh_batch = batch and batch['sync_batch_id'] != job['baseline_batch']
    if fresh_report and route.report_only:
        outcome, partial = classify(ledger)
        if outcome == 'success' and not partial and rows > 0 and rows == ledger['rows_count']:
            return 'FILLED', '业务原表和新台账已核对', rows
        if outcome == 'empty' and rows == 0:
            return 'EMPTY', '原表和新台账均确认无数据', 0
    if not (fresh_report and fresh_batch):
        return None
    outcome, partial = classify(ledger)
    if outcome == 'success' and not partial and batch['status'] == 'success' and rows > 0:
        if rows == batch['row_count'] and rows == ledger['rows_count']:
            return 'FILLED', '业务明细、采集批次和台账已核对', rows
    if (outcome == 'empty' and batch['status'] == 'no_data' and batch['page_total'] == 0
            and rows == 0 and batch['row_count'] == 0):
        return 'EMPTY', '新批次、业务表和台账均确认无数据', 0
    return None


def heartbeat(conn, worker_id, accounts, stage, cadence_from, source=SOURCE):
    execute(conn, f'''INSERT INTO {WORKER_TABLE}
        (source_type, worker_id, account_map, stage, cadence_from, heartbeat_at)
        VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(3)) AS new
        ON DUPLICATE KEY UPDATE worker_id=new.worker_id, account_map=new.account_map,
           stage=new.stage, cadence_from=new.cadence_from, heartbeat_at=new.heartbeat_at''',
        (source, worker_id, json.dumps(accounts, ensure_ascii=False), stage, cadence_from))


def get_workers(conn):
    rows = query(conn, f'''SELECT source_type, worker_id, account_map, stage, cadence_from, heartbeat_at,
        heartbeat_at >= UTC_TIMESTAMP(3) - INTERVAL {WORKER_TTL} SECOND AS online
        FROM {WORKER_TABLE}''')
    workers = {}
    for raw in rows:
        mapping = json.loads(raw.pop('account_map'))
        raw['routes'] = mapping.get('routes', {XHS.task: {'accounts': mapping, 'hour': XHS.hour}})
        raw['native_protocol'] = mapping.get('native_protocol', 0)
        raw['recheck_protocol'] = mapping.get('recheck_protocol', 0)
        raw['online'] = bool(raw['online'])
        raw['accounts'] = raw['routes'].get(XHS.task, {}).get('accounts', {})
        workers[raw['source_type']] = raw
    return workers


def get_worker(conn, source=SOURCE):
    return get_workers(conn).get(source, {'online': False, 'stage': 'UNCONFIGURED', 'accounts': {}, 'routes': {}, 'cadence_from': None})


def active_job(conn, period, account_id, route=XHS):
    return one(conn, f'''SELECT * FROM {JOB_TABLE} WHERE period=%s AND account_id=%s AND active=1
        AND source_type=%s AND job_code=%s AND table_name=%s''',
        (str(period), account_id, route.source, route.task, route.table))


def enqueue(conn, period, account_id, account_name, shop_code, route=XHS, *, native_spec=None,
            recheck_empty=False, request_id=None, baseline_reported=None):
    with queue_admission(conn):
        candidate=dict(source_type=route.source,job_code=route.task,table_name=route.table,
                       period=str(period),period_type='day',account_id=account_id,account_name=account_name)
        held = overlapping_backfill(conn,route.source,route.table,str(period),automatic_only=True,candidate=candidate)
        if held:
            return None
        return _enqueue(conn,period,account_id,account_name,shop_code,route,native_spec=native_spec,
                        recheck_empty=recheck_empty,request_id=request_id,baseline_reported=baseline_reported)


@contextmanager
def queue_admission(conn):
    lock = 'availability-backfill-admission'
    if one(conn,'SELECT GET_LOCK(%s,5) AS ok',(lock,))['ok'] != 1:
        raise TimeoutError('回补队列正在登记其他请求')
    try:
        yield
    finally:
        one(conn,'SELECT RELEASE_LOCK(%s)',(lock,))


def first_conflict(conn,first,where,args,candidate):
    """Only fetch full manual scope when a matching manual tracker actually exists."""
    if not first or not candidate or 'state' not in first.keys() or first['state']!='AGENT_TRACKING':
        return first
    from tracking_scope import independent_manual
    for row in query(conn,f"SELECT * FROM {JOB_TABLE} WHERE {where}",args):
        if row['state']!='AGENT_TRACKING' or not independent_manual(dict(row),candidate):
            return row
    return None


def overlapping_backfill(conn,source,table,period,*,automatic_only=False,i_peer=None,h_peer=None,h_peers=(),
                         tracking=(),rolling=None,candidate=None,lookup=None):
    first=date.fromisoformat(period+'-01' if len(period)==7 else period)
    last=((first.replace(day=28)+timedelta(days=4)).replace(day=1)-timedelta(days=1)
          if len(period)==7 else first)
    if rolling:
        first=min(first,date.fromisoformat(rolling['start']))
        last=max(last,date.fromisoformat(rolling['end']))
    state="AND state IN ('AUTO_HELD','AGENT_TRACKING')" if automatic_only else ''
    # Exempt only the verified other automatic reservations, never a manual
    # launch, an unknown reservation, or a conflicting table/period.
    other = ''
    separate = ''
    separate_args = ()
    args = (source,)
    peer = h_peer if source in h_dispatch_slots.SOURCES else i_peer if source=='rpa_I' else None
    peers = (peer,) if peer else ()
    if h_peers:
        if source != 'rpa_D' or peer or len(h_peers) >= len(h_dispatch_slots.machine_slots(source)):
            raise ValueError('Invalid parallel reservations')
        peers = h_peers
    if not automatic_only:
        for reservation in (*peers,*tracking):
            exact = "id=%s AND state='AUTO_HELD' AND job_code=%s AND table_name=%s"
            if len(reservation)==4:
                # Same day, but two independently identified accounts. Verify the
                # original account in production as well as the SQLite receipt.
                exact += " AND COALESCE(account_id,0)=%s"
                separate += f" AND NOT (source_type=%s AND {exact})"
                separate_args += (source,*reservation)
            other += f" AND NOT ({exact})"
            args += reservation
    where=f"""active=1 {state}
        AND ((source_type=%s{other}) OR ((SUBSTRING_INDEX(table_name,'.',-1)=%s
            OR INSTR(JSON_UNQUOTE(JSON_EXTRACT(native_spec,'$.paired_tables')),%s)>0)
            AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(native_spec,'$.rolling_start')),period)<=%s
            AND (COALESCE(JSON_UNQUOTE(JSON_EXTRACT(native_spec,'$.rolling_end')),period)>=%s
                 OR (JSON_UNQUOTE(JSON_EXTRACT(native_spec,'$.period_type'))='month'
                 AND LAST_DAY(period)>=%s)){separate}))"""
    params=(*args,table.split('.')[-1],json.dumps(table.split('.')[-1].lower()),last,first,first,*separate_args)
    hit=(lookup or one)(conn,f"SELECT id,state FROM {JOB_TABLE} WHERE {where} LIMIT 1",params)
    return first_conflict(conn,hit,where,params,candidate)


def release_auto_hold(conn, ref, state, message=None, rows=None, *, receipt_verified=False):
    proof = "native_spec=JSON_SET(native_spec,'$.receipt_verified',CAST('true' AS JSON))," if receipt_verified else ''
    execute(conn, f'''UPDATE {JOB_TABLE} SET {proof} active=NULL,state=%s,completed_at=UTC_TIMESTAMP(3),
        message=COALESCE(%s,message), verified_rows=%s, update_at=UTC_TIMESTAMP(3)
        WHERE id=%s AND state='AUTO_HELD' ''', (state, message, rows, ref))


def _enqueue(conn, period, account_id, account_name, shop_code, route=XHS, *, native_spec=None,
             recheck_empty=False, request_id=None, baseline_reported=None):
    job_id = native_spec['check_id'] if native_spec else request_id or uuid4().hex
    state = 'QUEUED'
    if native_spec:
        if 'plan' not in native_spec:
            state = 'AGENT_CHECKING'
        elif native_spec.get('via_agent'):
            state = 'AGENT_QUEUED'
    with transaction(conn):
        execute(conn, f'''INSERT INTO {JOB_TABLE} (id, source_type, job_code, table_name,
            period, account_id, account_name, shop_code, native_spec, recheck_empty, state,
            baseline_reported, active, created_at, update_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1,
            UTC_TIMESTAMP(3), UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE id=id''',
            (job_id, route.source, route.task, route.table, str(period), account_id, account_name, shop_code,
             json.dumps(native_spec, ensure_ascii=False) if native_spec else None, recheck_empty, state, baseline_reported))
        submitted = one(conn, f'''SELECT * FROM {JOB_TABLE} WHERE id=%s AND source_type=%s AND job_code=%s
            AND table_name=%s AND period=%s AND account_id=%s''',
            (job_id, route.source, route.task, route.table, str(period), account_id))
        if submitted:
            return submitted
        return active_job(conn, period, account_id, route)


def finish(conn, job_id, worker_id, state, message, rows=None, batch_id=None):
    execute(conn, f'''UPDATE {JOB_TABLE} SET state=%s, message=%s, verified_rows=%s,
        batch_id=%s, active=%s, completed_at=UTC_TIMESTAMP(3), update_at=UTC_TIMESTAMP(3)
        WHERE id=%s AND worker_id=%s AND active=1 AND state IN ('RUNNING','VERIFYING','NEEDS_REVIEW')''',
        (state, message, rows, batch_id, None if state in TERMINAL else 1, job_id, worker_id))
