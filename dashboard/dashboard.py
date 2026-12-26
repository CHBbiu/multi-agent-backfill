from __future__ import annotations

import argparse
import json
import logging
import re
from contextlib import asynccontextmanager, closing
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from threading import Event, Thread
from time import monotonic
from typing import Literal

import pymysql
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from agent_backfill import run_queue
from agent_check import UNKNOWN_PROPOSAL, AgentChecks, AgentError, checked_proposal, link_for, linked, require_online_peer
from native_backfill import (
    C_SOURCE, NativeError, allowed_scope, checked_scope, ledger_record, native_route,
    proposal_from, source_machine, source_scope, uses_source_agent,
)
from pdd_backfill import UNCONFIRMED as G_SHOP_UNCONFIRMED
from routes import C_JD_ADS, PDD_CASH, ROUTES, XHS, collection_excluded, ledger_account_id, route_for
from solution_memory import case_context
from storage import (
    APP_DIR, BEIJING, JOB_TABLE, LEDGER_COLUMNS, RUN_ID, SOURCE, TABLE, TARGET_DB, TASK,
    active_job, classify, clean_reason, connect, create_queue, enqueue, get_worker, get_workers, missing_evidence,
    one, pilot_evidence, pilot_ledger, precheck, query, today,
)

LOG = logging.getLogger('availability-dashboard')
SOURCE_LABELS = {'api': 'API', 'rpa': 'RPA · 未注明机器'}
COST_TABLES = {'fin_order_goods_cost', 'fin_order_consumable_cost', 'fin_order_shipping_cost',
               'fin_goods_unmatched_snapshot', 'fin_consumable_unmatched_snapshot'}


def business_period(kind, value):
    previous = today() - timedelta(days=1)
    if value is None:
        if kind == 'day':
            return previous.isoformat()
        return (today().replace(day=1) - timedelta(days=1)).strftime('%Y-%m')
    pattern = r'\d{4}-\d{2}-\d{2}' if kind == 'day' else r'\d{4}-\d{2}'
    try:
        if re.fullmatch(pattern, value) is None:
            raise ValueError
        date.fromisoformat(value if kind == 'day' else value + '-01')
    except ValueError as exc:
        raise HTTPException(422, '业务期间格式有误') from exc
    return value


def source_label(source):
    if source.startswith('rpa_'):
        return 'RPA · ' + source[4:]
    return SOURCE_LABELS.get(source, source)


def ledger_snapshot(conn, kind, period):
    rows = query(conn, f'''SELECT {LEDGER_COLUMNS} FROM data_availability_status
        WHERE period=%s AND (period_type=%s OR period_type IS NULL)
        ORDER BY reported_at DESC, id DESC''', (period, kind))
    latest = {}
    for row in rows:
        key = (row['source_type'], row['table_name'], row['job_code'], ledger_account_id(row))
        latest.setdefault(key, row)
    return [row for row in latest.values()
            if not collection_excluded(row) or classify(row)[0] in {'success', 'empty'}]


def known_runs(conn, rows):
    ids = sorted({match.group(1) for row in rows if (match := RUN_ID.search(row.get('reason') or ''))})
    states = {}
    for offset in range(0, len(ids), 100):
        batch = ids[offset:offset + 100]
        placeholders = ','.join(['%s'] * len(batch))
        for table, column in [('rpa_task_run_event', 'status'), ('data_collection_run', 'state')]:
            results = query(conn, f'SELECT run_id, {column} AS state FROM {table} WHERE run_id IN ({placeholders})', batch)
            for row in results:
                states.setdefault(row['run_id'], str(row['state']).upper())
    return states


def physical_tables(conn, names):
    result = {TABLE: [TARGET_DB]}
    lookups = {}
    for name in set(names) - {TABLE}:
        schema, separator, short_name = name.partition('.')
        if separator:
            lookups.setdefault(short_name, []).append((name, schema))
        else:
            lookups.setdefault(name, []).append((name, None))
    tables = sorted(lookups)
    for offset in range(0, len(tables), 100):
        batch = tables[offset:offset + 100]
        placeholders = ','.join(['%s'] * len(batch))
        for row in query(conn, f'''SELECT TABLE_NAME AS name, TABLE_SCHEMA AS db
            FROM information_schema.tables WHERE TABLE_NAME IN ({placeholders})
            AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_SCHEMA''', batch):
            for original, required_schema in lookups.get(row['name'], ()):
                if required_schema is None or required_schema == row['db']:
                    result.setdefault(original, []).append(row['db'])
    return result


def due(period, hour=3):
    day = date.fromisoformat(period)
    now = datetime.now(BEIJING)
    return day < now.date() and (day < now.date() - timedelta(days=1) or now.hour >= hour)


def route_settings(worker, route):
    if 'routes' not in worker and route == XHS:
        return {'accounts': worker.get('accounts', {}), 'cadence_from': worker.get('cadence_from'), 'hour': route.hour}
    settings = worker.get('routes', {}).get(route.task, {})
    cadence = settings.get('cadence_from') or (worker.get('cadence_from') if route == XHS else None)
    return dict(settings, cadence_from=cadence, hour=settings.get('hour', route.hour))


def expected_rows(rows, worker, period, route=XHS):
    settings = route_settings(worker, route)
    cadence = settings['cadence_from']
    if not cadence or not date.fromisoformat(str(cadence)) <= date.fromisoformat(period) <= today():
        return []
    observed = {str(r['account_id']) for r in rows if route_for(r) == route}
    return [dict(id=None, source_type=route.source, job_code=route.task, job_name=route.name,
                 table_name=route.table, account_id=int(account_id), account_name=account['name'],
                 period_type='day', period=period, state='EXPECTED', rows_count=None,
                 reason='应采集，尚未收到台账' if due(period, settings['hour']) else '尚未到计划产出时间', reported_at=None)
            for account_id, account in settings.get('accounts', {}).items() if account_id not in observed]


def action_for(row, status, worker):
    route = route_for(row)
    if not route or row['source_type'] == C_SOURCE or row['period_type'] != 'day' or status in {'success', 'empty'}:
        return None
    settings = route_settings(worker, route)
    account = settings.get('accounts', {}).get(str(ledger_account_id(row)))
    if not account:
        return {'enabled': False, 'reason': '原采集入口或账号待核对'}
    if not due(row['period'], settings['hour']):
        return {'enabled': False, 'reason': '尚未到计划产出时间'}
    if not missing_evidence(row, status):
        return {'enabled': False, 'reason': '原因待核实'}
    if not worker['online'] or worker['stage'] not in {'READY', 'BUSY'}:
        reason = G_SHOP_UNCONFIRMED if route == PDD_CASH and worker['stage'] == 'PRECHECK' else '来源电脑接单程序未就绪'
        return {'enabled': False, 'reason': reason}
    return {'enabled': True, 'reason': None}


class RepairMetrics(BaseModel):
    lookups: int
    adopted: int
    success: int
    recurrences: int


class RepairCase(RepairMetrics):
    case_id: str
    title: str
    source: str
    table: str
    cause: str
    steps: list[str]
    status: str
    level: str
    cross: int
    last_verified: str | None
    advice: str
    time: float | None = None
    failed: int | None = None
    scheduled: int | None = None
    published: bool | None = None
    applicability: str = ''
    verification: str = ''


class RepairChanges(RepairMetrics):
    added: int
    optimized: int


class RepairDay(RepairChanges):
    day: str


class RepairSummary(RepairChanges):
    total: int
    pending_publish: int
    skipped: int


class RepairReport(BaseModel):
    generated_at: str
    day: str
    summary: RepairSummary
    cases: list[RepairCase]
    daily: list[RepairDay]
    notes: list[str]


class CreateBackfill(BaseModel):
    period: date
    account_id: int = Field(ge=-(2**63), le=2**63 - 1)
    source_type: str = Field(default=SOURCE, max_length=32)
    job_code: str = Field(default=TASK, max_length=128)
    table_name: str = Field(default=TABLE, max_length=128)
    recheck_empty: bool = False
    request_id: str | None = Field(default=None, pattern=r'^[a-f0-9]{32}$')


class CreateAgentCheck(BaseModel):
    source_type: str = Field(max_length=32)
    table_name: str = Field(max_length=128)
    period: date
    ledger_id: int | None = Field(default=None, gt=0)


class CreateNativeBackfill(BaseModel):
    check_id: str = Field(pattern=r'^[a-f0-9]{32}$')
    recheck_empty: bool = False


class CreateAgentBackfill(CreateAgentCheck):
    ledger_id: int = Field(gt=0)
    request_id: str = Field(pattern=r'^[a-f0-9]{32}$')
    recheck_empty: bool = False


def known_accounts(conn, route, period):
    settings = route_settings(get_worker(conn, route.source), route)
    enabled = settings.get('accounts', {})
    latest = {}
    rows = query(conn, f'''SELECT {LEDGER_COLUMNS} FROM data_availability_status
        WHERE source_type=%s AND table_name=%s AND job_code=%s AND period=%s
          AND (period_type='day' OR period_type IS NULL) AND account_id IS NOT NULL
        ORDER BY reported_at DESC,id DESC''', (route.source, route.table, route.task, period))
    for row in rows:
        latest.setdefault(str(row['account_id']), row)
    runs = known_runs(conn, list(latest.values()))
    accounts = []
    for account_id in enabled.keys() | latest.keys():
        row = latest.get(account_id)
        status = None
        if row:
            match = RUN_ID.search(row.get('reason') or '')
            status = classify(row, runs.get(match.group(1)) if match else None)[0]
        name = enabled.get(account_id, {}).get('name') or (row or {}).get('account_name') or account_id
        accounts.append(dict(id=account_id, name=name, status=status, ledgerId=row['id'] if row else None))
    return sorted(accounts, key=lambda a: (a['status'] != 'failed', a['id'] not in enabled, a['name'], a['id']))


def inspect_scope(conn, route, period, account_id):
    worker = get_worker(conn, route.source)
    settings = route_settings(worker, route)
    account = settings.get('accounts', {}).get(str(account_id))
    if account is None:
        if link_for(route.source):
            row = pilot_ledger(conn, period, account_id, route)
            if row:
                return {'eligible': False, 'agent_check': True, 'ledger_id': row['id']}
        result = {'eligible': False, 'message': '这个账号暂未启用看板回补。'}
        if route == PDD_CASH:
            row = pilot_ledger(conn, period, account_id, route)
            if row and '实际登录店铺与名单不符' in (row.get('reason') or ''):
                result['detail'] = '上次采集的登录店铺名与配置不一致，需要先核对 G 机的店铺编号。'
        return result
    row = pilot_ledger(conn, period, account_id, route)
    if row is None:
        row = next((r for r in expected_rows([], worker, period, route) if r['account_id'] == account_id), None)
    job = active_job(conn, period, account_id, route)
    batch, rows = pilot_evidence(conn, period, account.get('target', account['shop']), route)
    result = dict(eligible=False, rows=rows, ledger_state=None, ledger_reason=None,
                  existing=job['id'] if job else None, batch_status=batch['status'] if batch else None)
    if job:
        return dict(result, operation='history', eligible=True, message='这份数据已有回补任务，可以查看进度。')
    if row is None:
        return dict(result, message='找不到这一天的采集记录，请核对日期和账号。')
    match = RUN_ID.search(row.get('reason') or '')
    run_state = known_runs(conn, [row]).get(match.group(1)) if match else None
    classification = classify(row, run_state)[0]
    result.update(ledger_state=classification, ledger_reason=clean_reason(row.get('reason')))
    checked = precheck(row, batch, rows)
    if checked:
        if checked[0] == 'AVAILABLE':
            return dict(result, message=f'已有 {rows} 行数据，无需回补。')
        if checked[0] == 'EMPTY':
            if not due(period, settings['hour']):
                return dict(result, message='还没到这一天的采集时间，请稍后再试。')
            if not worker['online'] or worker['stage'] not in {'READY', 'BUSY'}:
                return dict(result, message='上次采集确认无数据，来源电脑暂时未就绪。')
            if worker.get('recheck_protocol') == 1:
                return dict(result, eligible=True, operation='recheck', _account=account,
                            message='上次采集确认无数据。可以重新采集，确认平台是否有新数据。')
            return dict(result, message='上次采集确认无数据，来源电脑暂时无法重新采集。')
        return dict(result, message='上次记录显示采集成功，但表里没有数据。请数据维护人员核对。')
    action = action_for(row, classification, worker)
    if not action or not action['enabled']:
        return dict(result, message=action['reason'] if action else '该记录当前无需回补或仍需核实')
    return dict(result, eligible=True, operation='backfill', message='已确认缺少数据，可以开始回补。', _account=account)


def public_agent_check(job):
    if job is None:
        return None
    status = job['state']
    text = str(job.get('message') or '')
    payload = {key: job[key] for key in ('id', 'state', 'ledger_id')}
    if status == 'ATTENTION':
        return dict(payload, summary='核查已超过 24 小时，结果仍未确认。已转人工关注，不再自动派单。')
    if status in {'CHECKING', 'SUBMITTING', 'SUBMIT_UNKNOWN'}:
        if text.startswith('仅跟踪原核查'):
            return dict(payload, summary='只跟踪原核查，不占用回补名额，不会重复派单。')
        if text.startswith('已等待10分钟'):
            return dict(payload, summary='已等待 10 分钟，正在核实原核查是否启动。')
    if status == 'DONE':
        if job.get('ledger_id'):
            _, reason = checked_proposal(job)
            if reason is None:
                return dict(payload, can_preview=True, summary='已找到采集方式，正在确认能否运行。')
            return dict(payload, summary=reason)
        return dict(payload, summary='还不能确定安全的回补方式，请联系数据维护人员。')
    if status == 'ERROR':
        if any(marker in text for marker in ('离线', '断开', '超时', '通道')):
            return dict(payload, summary='暂时联系不上来源电脑，请稍后再试。')
        return dict(payload, summary='暂时没有查到采集方式，请稍后再试。')
    return dict(payload, summary='正在检查采集方式，请稍等。')


def friendly_native_error(message):
    if '需要当天的原始归档' in message or '全天是否完整仍待核实' in message:
        return message
    if '多张表' in message:
        return '这项采集会更新多份业务数据，请数据维护人员确认后再运行。'
    if '未就绪' in message:
        return '来源电脑暂时未就绪，请稍后再试。'
    if '已有数据' in message:
        return '已经有数据，无需回补。'
    if '回补依据' in message:
        return '当前数据状态还需核对，请联系数据维护人员。'
    if '读取这个账号' in message:
        return '来源电脑尚未确认原采集程序可以读取这个账号。'
    return '还不能安全确定要采集的数据，请联系数据维护人员。'


def create_app(db_env, db_key='TASK_DB_URL', port=8765):
    agent_checks = AgentChecks(APP_DIR / 'runtime' / 'agent-checks.sqlite3')

    @asynccontextmanager
    async def lifespan(_app):
        stop = Event()
        worker = Thread(target=run_queue, args=(db_env, db_key, agent_checks, stop), daemon=True)
        worker.start()
        try:
            yield
        finally:
            stop.set()

    app = FastAPI(title='数据采集看板', docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=['localhost', '127.0.0.1'])
    app.mount('/assets', StaticFiles(directory=APP_DIR / 'web'), name='assets')
    origins = {f'http://127.0.0.1:{port}', f'http://localhost:{port}'}

    @app.exception_handler(pymysql.MySQLError)
    def mysql_error(_req, exc):
        LOG.error('MySQL error code %s', exc.args[0] if exc.args else '?')
        return JSONResponse({'detail': '数据库暂不可用，请稍后刷新'}, status_code=503)

    @app.exception_handler(NativeError)
    def native_error(_req, exc):
        LOG.info('Native backfill scope unavailable: %s', exc)
        return JSONResponse({'detail': friendly_native_error(str(exc))}, status_code=409)

    @lru_cache(maxsize=12)
    def snapshot(kind, period, cache_slot):
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            rows = ledger_snapshot(conn, kind, period)
            sources = query(conn, 'SELECT DISTINCT source_type FROM data_availability_status ORDER BY source_type')
            return rows, known_runs(conn, rows), physical_tables(conn, [row['table_name'] for row in rows]), sources

    @lru_cache(maxsize=32)
    def agent_online(source, cache_slot):
        try:
            with linked(source) as (peer, client):
                require_online_peer(peer, client)
        except (AgentError, TimeoutError):
            return False
        return True

    @app.get('/')
    def index():
        return FileResponse(APP_DIR / 'web' / 'index.html', headers={'Cache-Control': 'no-store'})

    @app.get('/api/repair-memory')
    def repair_memory(response: Response):
        # Serve only the public report fields, never raw receipts or dispatch history.
        path = APP_DIR / 'runtime' / 'repair-memory' / 'report.json'
        response.headers['Cache-Control'] = 'no-store'
        try:
            return RepairReport(**json.loads(path.read_text(encoding='utf-8-sig')))
        except FileNotFoundError:
            raise HTTPException(404, '还没有生成复盘报告。首次复盘完成后可在这里查看。') from None
        except (OSError, ValueError, TypeError):
            raise HTTPException(503, '暂时无法读取复盘报告，请稍后刷新。') from None

    @app.get('/api/status')
    def status(kind: Literal['day', 'month'] = 'day', period: str | None = None, refresh: bool = False):
        period = business_period(kind, period)
        if refresh:
            snapshot.cache_clear()
        rows, runs, tables, sources = snapshot(kind, period, int(monotonic() // 20))
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            workers = get_workers(conn)
        expected = [row for route in ROUTES.values() for row in expected_rows(rows, workers.get(route.source, {}), period, route)] if kind == 'day' else []
        agent_sources = {item['source_type'] for item in sources if link_for(item['source_type'])}
        h_online = SOURCE in agent_sources and agent_online(SOURCE, int(monotonic() // 20))
        h_stage = ('READY' if h_online else 'OFFLINE') if SOURCE in agent_sources else 'TAILNET_UNCONFIGURED'
        view = rows + expected
        result = []
        for row in view:
            match = RUN_ID.search(row.get('reason') or '')
            status_name, partial = classify(row, runs.get(match.group(1)) if match else None)
            scope_account = ledger_account_id(row)
            account_id = str(scope_account) if scope_account is not None else None
            backfill = None
            if (kind == 'day' and source_machine(row['source_type']) and row['id'] and account_id is not None
                    and row['period_type'] in {'day', None} and status_name in {'failed', 'pending'}):
                configured = row['source_type'] in agent_sources
                backfill = {'enabled': configured, 'reason': None if configured else '来源电脑待接入 Tailscale 和 AI Link'}
            result.append(dict(row, account_id=account_id, reason=clean_reason(row['reason']), status=status_name, partial=partial,
                               databases=tables.get(row['table_name'], [route_for(row).database] if route_for(row) else []),
                               backfill=backfill))
        return dict(period=period, kind=kind, sources=[{'id': s['source_type'], 'label': source_label(s['source_type'])}
                                                    for s in sources], rows=result,
                    as_of=datetime.now(BEIJING), worker={'online': h_online, 'stage': h_stage})

    @app.get('/api/backfill/catalog')
    def backfill_catalog():
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            workers = get_workers(conn)
            tables = query(conn, '''SELECT source_type, table_name, MAX(NULLIF(job_name, '')) AS job_name
                FROM data_availability_status GROUP BY source_type, table_name ORDER BY source_type, table_name''')
        routes = {(r.source, r.table): r for r in ROUTES.values()}
        configured_agents = {source for source in {table['source_type'] for table in tables} if link_for(source)}
        online = set()
        if configured_agents:
            cache_slot = int(monotonic() // 20)
            with ThreadPoolExecutor(max_workers=len(configured_agents)) as pool:
                probes = {source: pool.submit(agent_online, source, cache_slot) for source in configured_agents}
                online = {source for source, probe in probes.items() if probe.result()}
        for table in tables:
            route = routes.get((table['source_type'], table['table_name']))
            label = table.pop('job_name', None) or table['table_name']
            table['source_label'] = source_label(table['source_type'])
            table['agent_configured'] = table['source_type'] in configured_agents
            table['online'] = table['source_type'] in online
            table['agent_discovery'] = source_machine(table['source_type'])
            if table['agent_discovery'] and not table['agent_configured']:
                table['pending_reason'] = '这台电脑还未通过 Tailscale 和 AI Link 接入看板。'
            if table['source_type'] == C_SOURCE:
                if table['table_name'] == C_JD_ADS.table:
                    label = C_JD_ADS.name
                table.update(accounts=[], name=label)
                continue
            if route is None:
                table.update(accounts=[], name=label)
                if (table['source_type'] == 'api'
                        and table['table_name'].split('.')[-1] in COST_TABLES):
                    table['pending_reason'] = '财分计算会同时更新成本和快照，请联系数据维护人员统一处理。'
                continue
            worker = workers.get(route.source, {})
            settings = route_settings(worker, route)
            accounts = settings.get('accounts', {})
            table.update(job_code=route.task, name=route.name, database=route.database,
                         accounts=[{'id': account_id, 'name': account['name']} for account_id, account in accounts.items()])
        return {'period': business_period('day', None), 'tables': tables}

    @app.post('/api/backfill/agent-checks', status_code=202)
    def create_agent_check(body: CreateAgentCheck, request: Request):
        if request.headers.get('origin') not in origins:
            raise HTTPException(403, '请从本机看板提交')
        if not link_for(body.source_type):
            raise HTTPException(409, '该来源的机器 Agent 尚未配置或已停用')
        period = body.period.isoformat()
        scope = None
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            jobs = query(conn, '''SELECT job_code FROM data_availability_status
                WHERE source_type=%s AND table_name=%s
                GROUP BY job_code ORDER BY MAX(period=%s) DESC, MAX(reported_at) DESC LIMIT 12''',
                (body.source_type, body.table_name, period))
            if body.ledger_id is not None:
                row = ledger_record(conn, body.ledger_id, body.source_type)
                if not row or (row['source_type'], row['table_name'], row['period']) != (
                        body.source_type, body.table_name, period):
                    raise HTTPException(409, '所选台账记录与核查范围不一致')
                scope = source_scope(conn, row)
        if not jobs:
            raise HTTPException(404, '该来源下未找到所选原表')
        return public_agent_check(agent_checks.create(body.source_type, body.table_name, period,
                                                       [row['job_code'] for row in jobs], scope))

    @app.get('/api/backfill/agent-checks/{job_id}')
    def agent_check_status(job_id: str):
        if not re.fullmatch(r'[a-f0-9]{32}', job_id):
            raise HTTPException(404, '未找到核查任务')
        job = agent_checks.get(job_id)
        if job is None:
            raise HTTPException(404, '未找到核查任务')
        return public_agent_check(agent_checks.refresh(job))

    @app.get('/api/backfill/agent-checks')
    def latest_agent_check(source_type: str, table_name: str, period: date, ledger_id: int | None = None):
        return public_agent_check(agent_checks.latest(source_type, table_name, period.isoformat(), ledger_id))

    @app.get('/api/backfill/native/scopes')
    def native_scopes(source_type: str, table_name: str, period: date):
        if not source_machine(source_type) or period >= today():
            return {'scopes': []}
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            rows = query(conn, '''SELECT id, source_type, table_name, job_code, account_id, account_name, state, reason FROM data_availability_status
                WHERE source_type=%s AND table_name=%s AND period=%s AND (period_type='day' OR period_type IS NULL)
                ORDER BY reported_at DESC,id DESC''',
                (source_type, table_name, period.isoformat()))
        unique = {}
        for row in rows:
            if collection_excluded(row):
                continue
            account_id = ledger_account_id(row)
            if account_id is None or (source_type == C_SOURCE and account_id <= 0):
                continue
            unique.setdefault((row['job_code'], account_id),
                              dict(row, account_id=str(account_id), status=classify(row)[0]))
        records = list(unique.values())
        records.sort(key=lambda row: row['status'] not in {'failed', 'pending'})
        return {'scopes': [{key: row[key] for key in ('id', 'job_code', 'account_id', 'account_name', 'status')}
                           for row in records]}

    @app.get('/api/backfill/solutions/{ledger_id}')
    def backfill_solutions(ledger_id: int):
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            row = one(conn, 'SELECT table_name, reason FROM data_availability_status WHERE id=%s', (ledger_id,))
        if not row:
            raise HTTPException(404, '找不到所选台账记录')
        return case_context(row['table_name'], row['reason'], str(ledger_id))

    @app.post('/api/backfill/requests', status_code=202)
    def create_agent_backfill(body: CreateAgentBackfill, request: Request):
        if request.headers.get('origin') not in origins:
            raise HTTPException(403, '请从本机看板提交')
        period = body.period.isoformat()
        with closing(connect(db_env, db_key)) as conn:
            previous = one(conn, f'SELECT * FROM {JOB_TABLE} WHERE id=%s', (body.request_id,))
            if previous:
                spec = json.loads(previous['native_spec']) if previous['native_spec'] else {}
                if (previous['source_type'], previous['table_name'], str(previous['period']),
                        spec.get('ledger_id'), bool(previous['recheck_empty'])) != (
                        body.source_type, body.table_name, period, body.ledger_id, body.recheck_empty):
                    raise HTTPException(409, '所选数据已变化，请重新选择后再试。')
                return {'id': previous['id'], 'state': previous['state']}
            if not link_for(body.source_type):
                raise HTTPException(409, '这台电脑还未通过 Tailscale 和 AI Link 接入看板。')
            if body.period >= today():
                raise HTTPException(409, '请选择已结束的业务日期。')
            row = ledger_record(conn, body.ledger_id, body.source_type)
            if not row or (row['table_name'], row['period'], row['period_type']) not in {
                    (body.table_name, period, 'day'), (body.table_name, period, None)}:
                raise HTTPException(409, '采集记录已变化，请重新选择。')
            if collection_excluded(row):
                raise HTTPException(409, '该广告主已停采，无需回补。')
            account_id = ledger_account_id(row)
            if account_id is None:
                raise HTTPException(409, '这条采集记录缺少可以核对的账号。')
            job = enqueue(conn, body.period, account_id, row['account_name'] or str(account_id),
                          str(account_id), native_route(row),
                          native_spec=dict(check_id=body.request_id, ledger_id=body.ledger_id,
                                           recheck_empty=body.recheck_empty),
                          recheck_empty=body.recheck_empty)
        if job is None:
            raise HTTPException(409, '采集记录已变化，请刷新后再试。')
        return {'id': job['id'], 'state': job['state']}

    def native_proposal(conn, check_id):
        check = agent_checks.get(check_id)
        if not check or check['state'] != 'DONE' or not check['ledger_id'] or not source_machine(check['source']):
            raise NativeError('请等待来源电脑 Agent 返回精确的原调度方案')
        if uses_source_agent(check['source']):
            if not link_for(check['source']):
                raise NativeError('来源电脑的 Agent 未就绪')
        else:
            worker = get_worker(conn, check['source'])
            if not worker.get('online') or worker.get('native_protocol') != 1 or worker.get('stage') not in {'READY', 'BUSY'}:
                raise NativeError('来源电脑的原调度执行程序未就绪')
        return checked_scope(conn, proposal_from(check['message']), check['ledger_id'], check['source'])

    @app.get('/api/backfill/native/preview')
    def native_preview(check_id: str):
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            existing = one(conn, f'SELECT id, state FROM {JOB_TABLE} WHERE id=%s AND native_spec IS NOT NULL',
                           (check_id,))
            if existing:
                return {'existing_job': existing['id'], 'job_state': existing['state']}
            plan, row, count, classification = native_proposal(conn, check_id)
            existing = active_job(conn, row['period'], row['account_id'], native_route(row, plan))
            if existing:
                return {'existing_job': existing['id'], 'job_state': existing['state']}
            allowed_scope(row, count, classification, True, plan)
        return dict(table=f"{plan['database']}.{plan['table']}", period=row['period'],
                    job_code=row['job_code'], account_name=row['account_name'], account_id=row['account_id'],
                    current_rows=count, empty_recheck=classification == 'empty')

    @app.post('/api/backfill/native', status_code=202)
    def create_native_backfill(body: CreateNativeBackfill, request: Request):
        if request.headers.get('origin') not in origins:
            raise HTTPException(403, '请从本机看板提交')
        with closing(connect(db_env, db_key)) as conn:
            previous = one(conn, f'SELECT * FROM {JOB_TABLE} WHERE id=%s AND native_spec IS NOT NULL', (body.check_id,))
            if previous:
                return previous
            plan, row, count, classification = native_proposal(conn, body.check_id)
            route = native_route(row, plan)
            existing = active_job(conn, row['period'], row['account_id'], route)
            if existing:
                return existing
            allowed_scope(row, count, classification, body.recheck_empty, plan)
            via_agent = uses_source_agent(row['source_type'])
            job = enqueue(conn, row['period'], row['account_id'], row['account_name'] or str(row['account_id']),
                          str(row['account_id']) if via_agent else plan['account_value'], route,
                          native_spec=dict(check_id=body.check_id, plan=plan, ledger_id=row['id'],
                                           recheck_empty=body.recheck_empty, via_agent=via_agent),
                          baseline_reported=row['reported_at'], recheck_empty=body.recheck_empty)
        if job is None:
            raise NativeError('记录状态已变化，请刷新看板')
        return job

    @app.get('/api/backfill/known-accounts')
    def backfill_known_accounts(period: date, source_type: str, job_code: str, table_name: str):
        route = ROUTES.get((source_type, job_code, table_name))
        if route is None:
            raise HTTPException(409, '该表的账号列表暂不可用')
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            return {'accounts': known_accounts(conn, route, period.isoformat())}

    @app.get('/api/backfill/preview')
    def backfill_preview(period: date, account_id: int, source_type: str, job_code: str, table_name: str):
        route = ROUTES.get((source_type, job_code, table_name))
        if route is None or source_type == C_SOURCE:
            raise HTTPException(409, '该表的定向回补入口等待接入')
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            result = inspect_scope(conn, route, period.isoformat(), account_id)
        result.pop('_account', None)
        return result

    @app.get('/api/backfills')
    def backfills(limit: int = Query(30, ge=1, le=100)):
        with closing(connect(db_env, db_key, readonly=True)) as conn:
            workers = get_workers(conn)
            jobs = query(conn, f'SELECT * FROM {JOB_TABLE} ORDER BY created_at DESC LIMIT %s', (limit,))
        for job in jobs:
            if job['state'] == 'AGENT_BLOCKED' and job['message'] == UNKNOWN_PROPOSAL:
                receipt = agent_checks.discovery_receipt(job['id'])
                if receipt and receipt['state'] == 'DONE':
                    _, reason = checked_proposal(receipt)
                    if reason:
                        job['message'] = reason
            worker = workers.get(job['source_type'], {})
            if job['state'] in {'RUNNING', 'VERIFYING'} and (not worker.get('online') or job['worker_id'] != worker.get('worker_id')):
                job['interrupted'] = True
        return jobs

    @app.post('/api/backfills', status_code=202)
    def create_backfill(body: CreateBackfill, request: Request):
        if request.headers.get('origin') not in origins:
            raise HTTPException(403, '请从本机看板提交')
        period = body.period.isoformat()
        route = ROUTES.get((body.source_type, body.job_code, body.table_name))
        if not route or body.source_type == C_SOURCE:
            raise HTTPException(409, '该表的定向回补入口等待接入')
        with closing(connect(db_env, db_key)) as conn:
            if body.request_id:
                previous = one(conn, f'SELECT * FROM {JOB_TABLE} WHERE id=%s', (body.request_id,))
                if previous:
                    scope = (previous['source_type'], previous['job_code'], previous['table_name'],
                             str(previous['period']), previous['account_id'], bool(previous['recheck_empty']))
                    if scope != (route.source, route.task, route.table, period, body.account_id, body.recheck_empty):
                        raise HTTPException(409, '所选数据已变化，请重新选择后再试。')
                    return previous
            existing = active_job(conn, period, body.account_id, route)
            if existing:
                return existing
            result = inspect_scope(conn, route, period, body.account_id)
            if not result['eligible']:
                raise HTTPException(409, result['message'])
            if (result.get('operation') == 'recheck') != body.recheck_empty and not result.get('existing'):
                raise HTTPException(409, '数据状态已变化，请重新检查后再试。')
            if result.get('existing'):
                job = active_job(conn, period, body.account_id, route)
            else:
                account = result['_account']
                job = enqueue(conn, period, body.account_id, account['name'], account['shop'], route,
                              recheck_empty=body.recheck_empty, request_id=body.request_id)
        if job is None:
            raise HTTPException(409, '记录状态已变化，请刷新看板')
        return job

    return app


def main():
    parser = argparse.ArgumentParser(description='启动本机数据采集看板')
    db_env = APP_DIR.parent / 'config' / 'local' / 'task-db.env'
    parser.add_argument('--db-env', type=Path, default=db_env if db_env.is_file() else None, help='已有 Task DB 的环境文件路径')
    parser.add_argument('--db-key', default='TASK_DB_URL')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--init-queue', action='store_true', help='初始化两个回补专用表后退出')
    args = parser.parse_args()
    if args.init_queue:
        with closing(connect(args.db_env, args.db_key)) as conn:
            create_queue(conn)
        print('已初始化回补队列')
        return
    uvicorn.run(create_app(args.db_env, args.db_key, args.port), host='127.0.0.1', port=args.port)


if __name__ == '__main__':
    main()
