"""Durable, batch-scoped daily receipt submission. No generation-task polling."""
from __future__ import annotations

import calendar
import http.client
import json
import os
import re
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlsplit
from uuid import uuid4

from receipt_plan import normalize_plan
from routes import collection_excluded, route_for
from storage import APP_DIR, JOB_TABLE, TARGET_DB, env_file, query

TEST_ORIGIN = 'https://finance-center-platform-test.fandow.com'
PRODUCTION_ORIGIN = 'https://finance-center.fandow.com'
PATH = '/api/internal/finance/receipt-backfills'
SOURCES = {
    TARGET_DB: 'root-financial-analysis',
    'd_root_project_order_db': 'order',
    'd_root_project_mid_db_offlinechannels': 'offline-channels',
    'd_root_project_marketing_db': 'marketing',
    'd_root_project_crm_db': 'crm',
    'crm_wismall_com': 'crm',
    'd_root_project_task_db': 'task',
    'd_root_project_voyager_db': 'voyager',
}
TTVN_CREATIVE = ('d_root_project_voyager_db', 'ttvn_wis_tiktok_ads_live_room_creative_record')
# Production rule review, 2026-12-17. Scope the opt-out to the physical source.
NO_RECEIPT_RULE = frozenset({
    ('d_root_project_mid_db_ecommerce_development', 'alimama_universal_campaign_data'),
    TTVN_CREATIVE,
    (TARGET_DB, 'xhs_juguang_collection_log'),
})
SKIPPED_NO_RULE = '该表未关联收支单，已跳过制单'

# The rule's accounting date can differ from the collector's timestamp.
RULE_DATES = {
    'wechat_funds_flow': 'bookkeeping_time',
    'pdd_order_detail': 'confirm_date', 'pdd_fund_bill': 'bill_date',
    'pdd_after_sale_detail': 'applied_at', 'pdd_financial_cash_flow': 'owning_date',
    'xhs_merchant_order_detail': 'order_created_at',
    'xhs_platform_after_sales_order_detail': 'detail_finished_at',
    'jd_union_settlement_daily': 'expense_date', 'qianniu_expense_daily_summary': 'stat_date',
}
UNKNOWN = '收支单提交结果未确认'
ERRORS = {400: '来源配置不可用', 401: '接口凭证无效', 403: '接口无权限',
          404: '接口未找到', 409: '批次内容冲突', 422: '表名或日期等参数未通过校验'}


class Client:
    def __init__(self, origin, token):
        url = urlsplit(origin)
        if (url.scheme != 'https' or not url.hostname or url.username or url.password
                or url.path not in ('', '/') or url.query or url.fragment or not token.strip()):
            raise ValueError('收支单接口需要 HTTPS 站点和有效凭证')
        self.host = url.netloc
        self.token = token.strip()
        self.sources = SOURCES
        self.request_id = None

    def request(self, method, payload):
        self.request_id = None
        path = PATH if method == 'POST' else PATH + '/' + payload['eventId']
        body = json.dumps(payload).encode() if method == 'POST' else None
        headers = {'Authorization': 'Bearer ' + self.token, 'Content-Type': 'application/json'}
        # HTTPSConnection verifies the certificate and never forwards the bearer on redirects.
        with closing(http.client.HTTPSConnection(self.host, timeout=10)) as conn:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            self.request_id = response.getheader('X-Request-ID')
            if response.status not in (200, 202, 404):
                return response.status, {}
            try:
                return response.status, json.loads(response.read(512 * 1024))
            except ValueError:
                return response.status, {}


def configured_client(cfg):
    origin = cfg.get('receipt_backfills_origin')
    if not origin:
        return None
    if (urlsplit(origin).hostname or '').rstrip('.') == urlsplit(TEST_ORIGIN).hostname:
        raise ValueError('测试站只能通过独立联调入口调用，不能挂接正式回补队列')
    token = os.environ.get('RPA_RECEIPT_TOKEN')
    token_path = APP_DIR.parent / 'config/local/receipt-backfills.env'
    if not token and token_path.is_file() and origin.rstrip('/') == PRODUCTION_ORIGIN:
        token = env_file(token_path).get('RPA_RECEIPT_TOKEN')
    client = Client(origin, token or '')
    extra = cfg.get('receipt_source_ids', {})
    if not isinstance(extra, dict) or any(
            not isinstance(key, str) or not re.fullmatch(r'd_root_project_[A-Za-z0-9_]{1,49}', key)
            or not isinstance(value, str) or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,159}', value)
            or key in SOURCES and SOURCES[key] != value for key, value in extra.items()):
        raise ValueError('财务来源库标识配置无效')
    client.sources = {**SOURCES, **extra}
    return client


def scope(plan, period, affected=None, *, sources=SOURCES):
    database, table = plan.get('database'), plan.get('table')
    if not isinstance(database, str) or database not in sources or not isinstance(table, str) or not re.fullmatch('[A-Za-z0-9][A-Za-z0-9_]{0,63}', table):
        raise ValueError('来源库或表名未确认')
    if database == TARGET_DB and table == 'wechat_order_channel_attribution':
        if not affected:
            raise ValueError('缺少关联资金流水记账日')
        table = 'wechat_funds_flow'
    if affected is not None and affected != []:
        if not isinstance(affected, list) or not affected or any(
                not isinstance(d, str) or not re.fullmatch(r'\d{4}-\d\d-\d\d', d) for d in affected):
            raise ValueError('核算日期清单无效')
        dates = sorted({date.fromisoformat(d).isoformat() for d in affected})
    else:
        expected = RULE_DATES.get(table) if database == TARGET_DB else None
        if expected and plan.get('date_column') != expected:
            raise ValueError('核算日期字段与采集日期不同')
        if re.fullmatch(r'\d{4}-\d\d', period):
            start = date.fromisoformat(period + '-01')
            dates = [start.replace(day=i).isoformat()
                     for i in range(1, calendar.monthrange(start.year, start.month)[1] + 1)]
        else:
            dates = [date.fromisoformat(period).isoformat()]
    if len(dates) > 31:
        raise ValueError('核算日超过单次接口限制')
    return dict(sourceDatabaseId=sources[database], tableName=table, businessDates=dates)


def receipt_request(event_id, plan, period, affected, sources):
    database, table = plan.get('database'), plan.get('table')
    if isinstance(database, str) and isinstance(table, str) and (database, table) in NO_RECEIPT_RULE:
        # A terminal local result preserves the collection notice without scheduling HTTP.
        return {}, SKIPPED_NO_RULE
    try:
        change = scope(plan, str(period), affected, sources=sources)
        return dict(eventId=event_id, changes=[change]), None
    except (ValueError, TypeError, OverflowError):
        outcome = '收支单未提交，来源库、表名或核算日期需核实'
        if isinstance(plan.get('database'), str) and plan['database'] not in sources:
            outcome = '收支单未提交，财务系统的来源库标识尚未配置'
        elif plan.get('table') == 'wechat_order_channel_attribution':
            outcome = '收支单未提交，关联微信资金流水的记账日需核实'
        return {}, outcome


def register(db, ref, plan, period, now, *, summary='', affected=None, sources=SOURCES):
    """Caller owns the transaction. A replay keeps the first UUID and request."""
    event_id = str(uuid4())
    request, outcome = receipt_request(event_id, plan, period, affected, sources)
    db.execute('''INSERT OR IGNORE INTO receipt_event
        (ref,event_id,request,summary,due,created,outcome) VALUES(?,?,?,?,?,?,?)''',
        (ref, event_id, json.dumps(request), summary, now, now, outcome))


def record_auto(db, gap_id, plan, row, result, now, finance=None):
    normalized, errors = normalize_plan(plan)
    register(db, 'recovery-' + str(gap_id), {} if errors else normalized, row['period'], now,
             affected=result.get('affected_business_dates', normalized.get('affected_business_dates')),
             sources=getattr(finance, 'sources', SOURCES))


def _ttvn_creative_source(row, req, result, plan):
    """Resolve only the reviewed D job when the completed audit omitted its plan."""
    database, table = TTVN_CREATIVE
    job = 'voyage:tiktok_vn_live_video_detail'
    if (row['source_type'], row['job_code'], row['table_name']) != ('rpa_D', job, table):
        return None
    if req.get('source', 'rpa_D') != 'rpa_D':
        return None
    for scope in (req.get('scope', {}), result.get('scope', {}), plan):
        if (not isinstance(scope, dict) or scope.get('job_code', job) != job
                or scope.get('source_type', 'rpa_D') != 'rpa_D'
                or scope.get('table', table) not in (table, database + '.' + table)
                or scope.get('database') not in (None, '', database)):
            return None
    return database


def owner_plan(row, req, result):
    """Use the owner's routing fields only. Never recheck source data or pick a DB by machine."""
    schema, _, table = row['table_name'].rpartition('.')
    route = route_for(row)
    plan, errors = normalize_plan(result)
    if errors:
        return {}
    if not plan.get('database') and not schema and not route:
        prior, errors = normalize_plan(req.get('previous', {}).get('plan'))
        if not errors and prior.get('table') == table:
            for key in ('database', 'date_column'):
                if prior.get(key):
                    plan.setdefault(key, prior[key])
    if plan.get('table', table) not in (table, row['table_name']):
        return {}
    db_name = schema or (route.database if route else None)
    if db_name and plan.get('database', db_name) != db_name:
        return {}
    plan['table'] = table
    plan.setdefault('database', db_name)
    if not db_name and plan.get('database') in (None, ''):
        inferred = _ttvn_creative_source(row, req, result, plan)
        if inferred:
            plan['database'] = inferred
    if route:
        plan.setdefault('date_column', route.detail_date)
    return plan


def confirmed_owner_recovery(req, result):
    """A read-only follow-up can attest to the owner's completed backfill."""
    origin = req.get('delivery', {}).get('ref')
    return (req.get('source') in ('rpa_D','rpa_H','rpa_K') and req.get('phase') == 'delivery_audit'
            and req.get('h_recovery') is True and bool(origin) and result.get('original_ref') == origin
            and result.get('ref') == req['ref'] and result.get('started') is True
            and result.get('status') in ('completed', 'empty') and result.get('round_finished') is True
            and type(result.get('attempts')) is int and result['attempts'] > 0
            and bool(result.get('run_id') or result.get('report_id')))


def record_owner(db, ref, gap, req, result, now, finance):
    """Called in the same SQLite transaction as the final message, also on original-job audits."""
    row = json.loads(gap['payload'])
    if (collection_excluded(row) or result.get('confirmed_not_started') is True
            or (result.get('observation_only') is True and not confirmed_owner_recovery(req, result))
            or (result.get('attempts') == 0 and not result.get('run_id') and not result.get('runs')
                and result.get('started') is not True)
            or (result.get('started') is False and req['phase'] != 'delivery_audit' and not result.get('run_id'))):
        return
    plan = owner_plan(row, req, result)
    register(db, ref, plan, gap['period'], now,
             affected=result.get('affected_business_dates', plan.get('affected_business_dates')),
             sources=getattr(finance, 'sources', SOURCES))


def notify_owner(db, cfg, now, send, pattern):
    """Send the source verdict and receipt outcome together, keeping one stable delivery key."""
    item = db.execute("""SELECT n.id,n.body,e.outcome FROM notification n
        LEFT JOIN receipt_event e ON e.ref=n.id
        WHERE n.id GLOB ? AND n.receipt IS NULL AND n.body<>''
        AND (e.ref IS NULL OR e.outcome IS NOT NULL) AND COALESCE(n.tried,0)<=?
        ORDER BY COALESCE(n.tried,0),n.rowid LIMIT 1""", (pattern,now-60)).fetchone()
    if not item:
        return False
    body = item['body']
    if item['outcome'] and not body.endswith('\n' + item['outcome']):
        body += '\n' + item['outcome']
    with db:
        claimed = db.execute("""UPDATE notification SET tried=?,body=? WHERE id=? AND receipt IS NULL
                  AND COALESCE(tried,0)<=?""",(now,body,item['id'],now-60)).rowcount
    if claimed:
        send(db,cfg,item['id'],body)
    return bool(claimed)


def manual_scope(job):
    """Read verified worker results, excluding automatic holds and prechecks."""
    if job['state'] not in ('FILLED', 'EMPTY') or collection_excluded(job):
        return None
    count = job['verified_rows']
    if count is None or count < 0 or (count == 0) != (job['state'] == 'EMPTY'):
        return None
    spec = json.loads(job['native_spec'] or '{}')
    if not isinstance(spec, dict):
        return None
    if 'approval' in spec:
        if not spec.get('receipt_verified'):
            return None
        return dict(database=spec['approval']['target_database'],
                    table=spec['approval']['table'], date_column='stat_date')
    if 'plan' in spec:
        if spec.get('via_agent') and not spec.get('receipt_verified'):
            return None
        if not spec.get('via_agent') and not job['started_at']:
            return None
        plan = spec['plan']
        if not isinstance(plan, dict) or job['table_name'].split('.')[-1] != plan.get('table'):
            return None
        return plan
    if spec or not job['started_at']:
        return None
    route = route_for(job)
    if not route:
        return None
    if route.report_only:
        if job['state'] == 'EMPTY' and job['message'] != '原表和新台账均确认无数据':
            return None
    elif not job['batch_id'] or job['batch_id'] == job['baseline_batch']:
        return None
    return dict(database=route.database, table=route.table, date_column=route.detail_date)


def scan_manual(db, conn, now, *, sources=SOURCES):
    # Worker clocks use UTC_TIMESTAMP(3). Overlap covers late commits and restart.
    cursor = db.execute('SELECT enabled_at,scanned FROM receipt_cursor').fetchone()
    end = datetime.fromtimestamp(now, timezone.utc).replace(tzinfo=None)
    if not cursor:
        with db:
            db.execute('INSERT INTO receipt_cursor VALUES(1,?,?)', (str(end), str(end)))
        return
    start = max(datetime.fromisoformat(cursor[0]), datetime.fromisoformat(cursor[1]) - timedelta(minutes=5))
    jobs = query(conn, f'''SELECT id,source_type,job_code,table_name,period,account_id,account_name,
        state,verified_rows,started_at,native_spec,batch_id,baseline_batch,message FROM {JOB_TABLE}
        WHERE active IS NULL AND state IN ('FILLED','EMPTY') AND completed_at >= %s AND completed_at <= %s
        AND (started_at IS NOT NULL OR JSON_EXTRACT(native_spec,'$.receipt_verified')=true)''', (start, end))
    with db:
        for job in jobs:
            plan = manual_scope(job)
            if plan is None:
                continue
            result = '已核实当天无数据' if job['state'] == 'EMPTY' else '数据已补齐'
            summary = (f"回补结果：{result}\n{job['account_name']}｜{job['period']}\n"
                       f"数据表：{job['table_name']}")
            register(db, 'recovery-job-' + job['id'], plan, job['period'], now, summary=summary,
                     affected=plan.get('affected_business_dates'), sources=sources)
        db.execute('UPDATE receipt_cursor SET scanned=?', (str(end),))


def parse_response(payload, response, prior):
    if not isinstance(response, dict) or response.get('code') != 0:
        raise ValueError('接口未确认')
    data = response.get('data')
    if not isinstance(data, dict) or data.get('eventId') != payload['eventId']:
        raise ValueError('事件编号不匹配')
    expected = payload['changes'][0]['businessDates']
    rows = data.get('dates')
    if not isinstance(rows, list) or len(rows) != len(expected):
        raise ValueError('业务日未完整返回')
    results = dict(prior)
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError('业务日回执无效')
        day, state = row.get('businessDate'), row.get('status')
        if day not in expected or day in seen or state not in ('pending', 'submitted', 'no_match', 'failed'):
            raise ValueError('业务日或状态不匹配')
        seen.add(day)
        if state == 'pending' or day in results:
            continue
        if state == 'submitted':
            results[day] = '收支单已提交生成'
        elif state == 'no_match':
            results[day] = '收支单未生成，未匹配到生成规则'
        else:
            reason = row.get('reason')
            detail = reason.strip()[:80] if isinstance(reason, str) else ''
            if re.search(r'(?i)bearer|token|password|secret|https?://|[a-z0-9_-]{24,}', detail):
                detail = ''
            results[day] = '收支单未生成，提交失败' + ('，' + detail if detail else '')
    return results


def render(days, results, fallback=None):
    if len(days) == 1:
        return results.get(days[0], fallback)
    return '\n'.join(f'{day} {results.get(day, fallback)}' for day in days)


def advance(db, client, now):
    """One network operation per turn. Persist GET before POST for crash recovery."""
    item = db.execute('''SELECT * FROM receipt_event WHERE outcome IS NULL AND due<=?
                         ORDER BY due,rowid LIMIT 1''', (now,)).fetchone()
    if not item:
        return False
    payload = json.loads(item['request'])
    days = payload['changes'][0]['businessDates']
    method, failures = item['method'], item['failures']
    results = json.loads(item['results'])
    with db:
        db.execute("UPDATE receipt_event SET method='GET',due=? WHERE ref=?", (now + 30, item['ref']))
    outcome, delay, next_method = None, 5, 'GET'
    code, confirmed = None, []
    try:
        code, response = client.request(method, payload)
        if code == (202 if method == 'POST' else 200):
            results = parse_response(payload, response, results)
            confirmed = response['data']['dates']
            failures = 0
            if len(results) == len(days):
                outcome = render(days, results)
        elif code in ERRORS and method == 'POST':
            outcome = render(days, results, '收支单未生成，提交失败，' + ERRORS[code])
        else:
            if (code == 404 and method == 'GET' and not results and isinstance(response,dict)
                    and response.get('message') == '回补事件不存在'):
                next_method = 'POST'
            failures += 1
    except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError):
        failures += 1
    if failures:
        delay = min(300, 10 * 2 ** min(failures, 5))
        if failures >= 6:
            outcome = render(days, results, UNKNOWN)
    with db:
        request_id = getattr(client,'request_id',None)
        if not isinstance(request_id,str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,128}',request_id):
            request_id = None
        # Only retain routing evidence, never credentials, raw replies or customer data.
        for row in confirmed or [{}]:
            task = row.get('taskId')
            rules = row.get('matchedRuleIds')
            db.execute('''INSERT INTO receipt_trace(event_id,requested,method,http_status,request_id,
                          business_day,status,task_id,rule_ids) VALUES(?,?,?,?,?,?,?,?,?)''',
                       (item['event_id'], now, method, code, request_id, row.get('businessDate'),
                        row.get('status'), task if isinstance(task,str) else None,
                        json.dumps(rules) if isinstance(rules,list) else None))
        db.execute('''UPDATE receipt_event SET method=?,due=?,failures=?,results=?,outcome=?
                      WHERE ref=?''', (next_method, now + delay, failures, json.dumps(results, ensure_ascii=False),
                                      outcome, item['ref']))
    return True
