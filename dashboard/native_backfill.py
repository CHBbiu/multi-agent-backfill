"""Validate Agent proposals and call the source computer's production scheduler."""
from __future__ import annotations

import json
import importlib
import os
import re
import sys
import time
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from i_production import (JUGUANG_AGREEMENT_POLICY, PROTOCOL as I_PROTOCOL, SOURCE as I_SOURCE,
                          juguang_agreement_allowed, ledger_account_key)
from routes import PDD_CASH, Route, collection_excluded, ledger_account_id, route_for

SOURCE = 'rpa_H'
C_SOURCE = 'rpa_C'
SOURCES = {SOURCE, C_SOURCE}
SOURCE_MACHINE = re.compile(r'rpa_[A-Z]\Z')
IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z_0-9]{0,127}\Z')
TASK_NAME = re.compile(r'[a-z0-9][a-z0-9-]{0,127}\Z')
C_TASK_NAME = re.compile(r'[a-z0-9][a-z0-9_-]{0,127}\Z')
AGENT_TASK_NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}\Z')
ACCOUNTS = {'--merchant', '--account', '--account-id', '--shop', '--shop-id', '--agent'}
MODES = {'--module', '--window', '--dataset'}
DATES = {'--date', '--start-date', '--end-date'}
C_ACCOUNT_FLAGS = ACCOUNTS | {'--advertiser-id'}
C_DATE_FLAGS = DATES | {'--stat-date', '--begin-date'}
VALUES = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}\Z')
MISSING_ACCOUNTS = re.compile(r'\bmissing_shops=(\d{1,4}):([a-zA-Z0-9_-]+(?:,[a-zA-Z0-9_-]+)*)(?=$|[;\s])')

# Shared policy for every source Agent that executes a backfill. Keep these
# sentences identical wherever an execution prompt is built.
ACCOUNT_NAME_POLICY = (
    '台账账号名可能带方括号别名，形如“显示名 [生产别名]”。'
    '回报 account_value 时用显示名、方括号里的别名或台账整串都可以，中央三种写法都认，不必因此返回 blocked。'
)
SCOPE_POLICY = (
    '范围口径：同一家店顺带写兄弟表（例如交易、直播、视频同批）不算“多表”，'
    '只要写入限于目标账号、覆盖业务日不超出原程序自然窗口（含目标业务日），且入库按业务键幂等，'
    '就可以直接执行；single_table 按这个口径判断。只有会写到其他账号或超出原程序自然窗口时才返回 blocked。'
)
UPSERT_POLICY = (
    '入库必须按业务键幂等：同一业务键重复执行不新增重复行，新行插入，已有行按新值更新；'
    '不得整表重建、删除后重插，也不得覆盖其他程序对同键的更新。'
    '若现有写法不幂等，先改成幂等再执行，不得用“只写目标表”绕过。回执里说明写入方式（upsert 或等价写法）。'
)
from executor_policy import RULE as EXECUTOR_RULE
EXECUTION_RULES = EXECUTOR_RULE + ACCOUNT_NAME_POLICY + SCOPE_POLICY + UPSERT_POLICY
DISCOVERY_RULES = ACCOUNT_NAME_POLICY + SCOPE_POLICY



class NativeError(ValueError):
    pass


def source_machine(source):
    return isinstance(source, str) and SOURCE_MACHINE.fullmatch(source) is not None


def uses_source_agent(source):
    return source_machine(source) and source not in SOURCES


def proposal_from(text, *, include_decline=False):
    decoder = json.JSONDecoder()
    for item in re.finditer(r'\{', text or ''):
        try:
            candidate, _ = decoder.raw_decode(text[item.start():])
        except ValueError:
            continue
        if not isinstance(candidate, dict):
            continue
        if 'single_table' in candidate and 'job_code' in candidate:
            return candidate
        if (include_decline and candidate.get('status') == 'not_submitted'
                and isinstance(candidate.get('reason_code'), str)):
            return candidate
    raise NativeError('Agent 尚未返回可判定的定向采集参数')


def validate_plan(plan, row, today):
    source = row.get('source_type')
    is_c = source == C_SOURCE
    via_agent = uses_source_agent(source)
    if plan.get('single_table') is not True or not source_machine(source):
        raise NativeError('原调度涉及多张表，当前入口需要可限定到单张原表')
    if (is_c or via_agent) and plan.get('account_access_verified') is not True:
        raise NativeError('尚未确认来源电脑的原采集程序可以读取这个账号')
    task = plan.get('job_code')
    recorded = row.get('job_code') or ''
    recorded_task = re.sub(r'\.[0-9a-f]{20}\Z', '', recorded) if is_c else recorded
    task_pattern = AGENT_TASK_NAME if via_agent else (C_TASK_NAME if is_c else TASK_NAME)
    if not isinstance(task, str) or recorded_task != task or not task_pattern.fullmatch(task):
        raise NativeError('Agent 返回的任务与该台账记录不一致')
    required = ('database', 'table', 'date_column', 'account_column')
    if not all(isinstance(plan.get(key), str) and IDENTIFIER.fullmatch(plan[key]) for key in required):
        raise NativeError('目标库表或业务键格式不合法')
    if row['table_name'] not in {plan['table'], f"{plan['database']}.{plan['table']}"}:
        raise NativeError('Agent 返回的原表与选中表不同')
    if not plan['database'].startswith('d_root_project_'):
        raise NativeError('目标库不在业务原表范围')
    period = str(row['period'])
    try:
        business_date = date.fromisoformat(period)
    except ValueError as exc:
        raise NativeError('当前 Agent 调用支持完整的单个业务日') from exc
    if business_date >= today or period != business_date.isoformat() or row['period_type'] not in {'day', None}:
        raise NativeError('请选择已结束的单个业务日')
    if via_agent:
        account_id = ledger_account_id(row)
        account_value = plan.get('account_value')
        entry = plan.get('entry')
        valid_accounts = {str(account_id) if type(account_id) is int and account_id > 0 else '',
                          row.get('account_name') or ''}
        if source == I_SOURCE:
            if plan.get('protocol') != I_PROTOCOL or plan.get('account_id') != account_id:
                raise NativeError('I 机生产接单程序未确认这条台账的账号')
            binding = ledger_account_key(task, row.get('account_name'), account_id)
            if binding and binding[0] == plan['account_column']:
                valid_accounts.add(binding[1])
            report_mode = plan.get('native_report_mode')
            if report_mode is not None:
                if (report_mode != 'five_rpa_scoped' or not task.startswith('five_rpa.xhs_orders.')
                        or plan['table'] != 'xhs_merchant_order_detail' or plan['account_column'] != 'brand'
                        or type(account_id) is not int or account_id <= 0 or not isinstance(account_value, str)
                        or not re.fullmatch(r'[\w]{1,40}', account_value)):
                    raise NativeError('I 机订单回补的原台账范围不一致')
                valid_accounts.add(account_value)
        if type(account_id) is not int or not isinstance(account_value, str) or not account_value or account_value not in valid_accounts:
            raise NativeError('Agent 返回的查库账号与台账不一致')
        if not isinstance(entry, str) or not re.fullmatch(r'[\w .:/\\-]{1,180}', entry) or '..' in entry:
            raise NativeError('Agent 尚未核实本机原采集入口')
        if plan.get('execution_ready') is not True:
            raise NativeError('来源电脑的 Agent 尚未确认执行权限')
        normalized = dict({key: plan[key] for key in required}, job_code=task, account_value=account_value,
                          account_id=account_id, single_table=True, account_access_verified=True, execution_ready=True,
                          ledger_id=row['id'], source_type=source, entry=entry)
        if source == I_SOURCE:
            audit = plan.get('audit_tables', [])
            if (not isinstance(audit, list) or len(audit) > 4
                    or any(not isinstance(name, str) or not IDENTIFIER.fullmatch(name)
                           or not name.endswith(('_sync', '_batch', '_log')) or name == plan['table'] for name in audit)):
                raise NativeError('原调度的附带记录范围不明确')
            normalized.update(protocol=I_PROTOCOL, audit_tables=audit)
            if report_mode:
                normalized['native_report_mode'] = report_mode
            agreement_policy = plan.get('login_agreement_policy')
            if agreement_policy is not None:
                if (agreement_policy != JUGUANG_AGREEMENT_POLICY or not binding
                        or account_value != binding[1] or not juguang_agreement_allowed(
                            task, plan['table'], plan['account_column'], account_value)):
                    raise NativeError('I 机小红书聚光的登录协议授权与台账账号不一致')
                normalized['login_agreement_policy'] = agreement_policy
            snapshot = plan.get('live_snapshot_time_column')
            if snapshot is not None:
                if not isinstance(snapshot, str) or not IDENTIFIER.fullmatch(snapshot):
                    raise NativeError('原程序的快照时间字段不合法')
                normalized['live_snapshot_time_column'] = snapshot
        if plan.get('recovery_source') == 'archive':
            normalized['recovery_source'] = 'archive'
        return normalized
    args = plan.get('args')
    if not isinstance(args, list) or len(args) > 14 or any(not isinstance(p, str) for p in args):
        raise NativeError('原调度参数格式不合法')
    flags = {}
    items = iter(args)
    account_flags = C_ACCOUNT_FLAGS if is_c else ACCOUNTS
    date_flags = C_DATE_FLAGS if is_c else DATES
    mode_flags = (MODES | {'--section'}) if is_c else MODES
    for option in items:
        if option in flags:
            raise NativeError('原调度参数不能重复')
        if option == '--scheduled' and not is_c:
            flags[option] = None
            continue
        if option not in date_flags | account_flags | mode_flags:
            raise NativeError('原调度包含未登记的参数类型')
        value = next(items, None)
        if not value or not VALUES.fullmatch(value):
            raise NativeError('原调度参数值不合法')
        flags[option] = value
    dates = set(flags) & date_flags
    valid_dates = ({'--date'}, {'--start-date', '--end-date'})
    if is_c:
        valid_dates += ({'--stat-date'}, {'--stat-date', '--end-date'}, {'--begin-date', '--end-date'})
    if dates not in valid_dates or any(flags[k] != period for k in dates):
        raise NativeError('执行日期必须与台账业务日完全一致')
    selectors = set(flags) & account_flags
    if len(selectors) != 1 or plan.get('account_value') != flags[next(iter(selectors))]:
        raise NativeError('原调度和查库必须限定同一个账号')
    account_id = ledger_account_id(row) if is_c else row.get('account_id')
    if type(account_id) is not int:
        raise NativeError('台账还缺少可定位的账号 ID')
    if is_c and (account_id <= 0 or str(account_id) != plan['account_value']):
        raise NativeError('C 机 Agent 返回的账号编号与台账不一致')
    normalized = dict({key: plan[key] for key in required}, args=args, single_table=True, job_code=task,
                      account_value=plan['account_value'], ledger_id=row['id'], source_type=source)
    if is_c:
        normalized.update(account_access_verified=True, account_id=account_id)
    return normalized


def ledger_record(conn, ledger_id, source=SOURCE):
    from storage import LEDGER_COLUMNS, one

    if not source_machine(source):
        return None
    return one(conn, f'SELECT {LEDGER_COLUMNS} FROM data_availability_status WHERE id=%s AND source_type=%s',
               (ledger_id, source))


def checked_scope(conn, proposal, ledger_id, source=SOURCE):
    from storage import classify, get_worker, one, query, today

    row = ledger_record(conn, ledger_id, source)
    if row is None:
        raise NativeError('该原表的台账记录已变化')
    if collection_excluded(row):
        raise NativeError('该广告主已停采，无需回补。')
    plan = validate_plan(proposal, row, today())
    dates = plan['date_column']
    snapshot = plan.get('live_snapshot_time_column')
    if source == C_SOURCE or uses_source_agent(source):
        args = (source, plan['job_code'], rf'^{re.escape(plan["job_code"])}[.][0-9a-f]{{20}}$')
        if source == I_SOURCE:
            outputs = query(conn, '''SELECT DISTINCT table_name FROM data_availability_status
                WHERE source_type=%s AND (job_code=%s OR job_code REGEXP %s)''', args)
            allowed = {plan['table'], *plan['audit_tables']}
            allowed |= {f"{plan['database']}.{name}" for name in allowed}
            one_business_table = bool(outputs) and all(item['table_name'] in allowed for item in outputs)
        else:
            outputs = one(conn, '''SELECT COUNT(DISTINCT table_name) AS n FROM data_availability_status
                WHERE source_type=%s AND (job_code=%s OR job_code REGEXP %s)''', args)['n']
            one_business_table = outputs == 1
        if not one_business_table:
            raise NativeError('原调度关联多张表，需先核对能否限定到所选原表')
        if '.' not in row['table_name']:
            schemas = query(conn, '''SELECT TABLE_SCHEMA AS schema_name FROM information_schema.tables
                WHERE TABLE_NAME=%s AND TABLE_TYPE='BASE TABLE' ''', (plan['table'],))
            candidates = {entry['schema_name'] for entry in schemas
                          if entry['schema_name'].startswith('d_root_project_')}
            if candidates != {plan['database']}:
                raise NativeError('这份数据有同名库表，需先核对原调度实际写入的位置')
        row = dict(row, account_id=plan['account_id'])
    else:
        outputs = one(conn, '''SELECT COUNT(DISTINCT table_name) AS n FROM data_availability_status
            WHERE source_type=%s AND job_code=%s''', (source, row['job_code']))['n']
        if outputs > 1 and '--module' not in plan['args']:
            raise NativeError('现行任务关联多张表，需可限单表的模块参数')
        bindings = query(conn, '''SELECT a.account_id, a.account_name, a.browser_port FROM rpa_task_account_binding b
            JOIN rpa_platform_account a ON a.account_id=b.account_id
            WHERE b.task_code=%s AND b.enabled=1 AND a.enabled=1''', (row['job_code'],))
        account = next((r for r in bindings if r['account_id'] == row['account_id']), None)
        if account is None:
            raise NativeError('未查到该任务与账号的启用绑定')
        route = route_for(row)
        if route and route.account_option == '--shop':
            settings = get_worker(conn, source)['routes'].get(route.task, {})
            mapped = settings.get('accounts', {}).get(str(account['account_id']), {})
            if ('--shop' not in plan['args']
                    or plan['account_value'] != mapped.get('shop')
                    or (plan['database'], plan['table'], plan['account_column'], dates) !=
                    (route.database, route.table, route.detail_account, route.detail_date)):
                raise NativeError('原采集参数与来源电脑登记的店铺或原表不一致')
        elif len(bindings) > 1 and plan['account_value'] not in {str(account['account_id']), account['account_name']}:
            raise NativeError('该任务有多个账号，Agent 返回的账号别名仍需核实')
        plan['browser_port'] = account['browser_port']
    columns = query(conn, '''SELECT COLUMN_NAME AS name, DATA_TYPE AS type FROM information_schema.columns
        WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND COLUMN_NAME IN (%s,%s,%s)''',
        (plan['database'], plan['table'], dates, plan['account_column'], snapshot))
    fields = {r['name']: r['type'] for r in columns}
    date_types = {'date', 'datetime', 'timestamp'}
    if fields.get(dates) not in date_types or plan['account_column'] not in fields:
        raise NativeError('未核实目标表的业务日期与账号字段')
    if snapshot and fields.get(snapshot) not in date_types:
        raise NativeError('未核实平台快照时间字段')
    plan['date_interval'] = fields[dates] != 'date'
    count = original_count(conn, plan, row['period'])
    if not count and snapshot and plan.get('recovery_source') != 'archive':
        latest = one(conn, f'''SELECT DATE(MAX(`{snapshot}`)) AS snapshot_day
            FROM `{plan['database']}`.`{plan['table']}`
            WHERE `{plan['account_column']}`=%s''', (plan['account_value'],))
        snapshot_day = latest['snapshot_day'] if latest else None
        if snapshot_day and str(snapshot_day) > str(row['period']):
            raise NativeError('平台最新快照已晚于所选业务日，需要当天的原始归档才能回补。')
    return plan, row, count, classify(row)[0]


def original_count(conn, plan, day):
    from storage import one

    first = date.fromisoformat(str(day))
    dates = plan['date_column']
    if plan['date_interval']:
        condition = f'`{dates}` >= %s AND `{dates}` < %s'
        values = (first, first + timedelta(days=1))
    else:
        condition = f'`{dates}`=%s'
        values = (first,)
    if (plan['source_type'], plan['database'], plan['table']) == (PDD_CASH.source, PDD_CASH.database, PDD_CASH.table):
        condition += f' AND {PDD_CASH.detail_condition}'
    return one(conn, f'''SELECT COUNT(*) AS n FROM `{plan['database']}`.`{plan['table']}`
        WHERE `{plan['account_column']}`=%s AND {condition}''', (plan['account_value'], *values))['n']


def reported_missing_account(row):
    if row.get('source_type') != I_SOURCE or row.get('state') != 'UNKNOWN' or row.get('rows_count'):
        return False
    binding = ledger_account_key(row.get('job_code'), row.get('account_name'), ledger_account_id(row))
    report = MISSING_ACCOUNTS.search(row.get('reason') or '')
    if not binding or not report:
        return False
    missing = set(report[2].split(','))
    return len(missing) == int(report[1]) and binding[1] in missing


def existing_data_review(plan, count, classification):
    if (count and plan.get('native_report_mode') == 'five_rpa_scoped'
            and classification in {'review', 'failed', 'pending'}):
        return f'原表已有 {count} 行，全天是否完整仍待核实。重新采集会替换该店当天的订单。'
    return None


def allowed_scope(row, count, classification, recheck, plan=None):
    from storage import missing_evidence

    if count:
        raise NativeError(existing_data_review(plan or {}, count, classification)
                          or '原表已有数据，请先核对范围和覆盖影响')
    if classification == 'empty' and recheck:
        return
    if classification in {'success', 'empty'} or not (missing_evidence(row, classification) or reported_missing_account(row)):
        raise NativeError('该记录当前缺少已核实的回补依据')


def source_scope(conn, row):
    from storage import one

    if collection_excluded(row):
        raise NativeError('该广告主已停采，无需回补。')
    account_id = ledger_account_id(row)
    if account_id is None or (row['source_type'] == C_SOURCE and account_id <= 0):
        raise NativeError('这条台账缺少可核验的账号编号。')
    scope = dict(ledger_id=row['id'], job_code=row['job_code'], table=row['table_name'],
                 business_day=row['period'], account_id=account_id, account_name=row['account_name'],
                 availability_reason=row.get('reason') or '')
    if row['source_type'] == SOURCE:
        account = one(conn, 'SELECT browser_port FROM rpa_platform_account WHERE account_id=%s', (account_id,))
        scope['browser_port'] = account['browser_port'] if account else None
    return scope


def native_route(row, plan=None):
    return Route(row['source_type'], row['job_code'], row['table_name'], row['job_code'], '', 0,
                 database=plan['database'] if plan else '')


def backfill_end():
    """Inherit the original operator deadline, capped at one round for a direct call."""
    ceiling = time.time() + 90 * 60
    value = os.environ.get('BACKFILL_NOT_AFTER')
    if value is None:
        return ceiling
    try:
        limit = datetime.fromisoformat(value)
        if limit.utcoffset() is None:
            raise ValueError
        return min(ceiling, limit.timestamp())
    except (ValueError, OverflowError, OSError) as exc:
        raise NativeError('回补截止时间缺少时区或格式不正确') from exc


def child_deadline(end):
    return datetime.fromtimestamp(end, timezone.utc).isoformat()


def run_native(plan):
    end = backfill_end()
    if time.time() >= end:
        raise NativeError('已到原单截止时间，未启动采集')
    # Launched with the production repo as cwd and its own Python interpreter.
    sys.path.insert(0, str(Path.cwd()))
    if plan.get('source_type') == C_SOURCE:
        from collector_center.availability_bridge import Bridge
        from collector_center.executor import execute_task
        from collector_center.task_registry import get_task

        if get_task(plan['job_code']) is None:
            raise NativeError('C 机生产调度中找不到该任务')
        if time.time() >= end:
            raise NativeError('原单已到期，未启动采集')
        result = execute_task(plan['job_code'], plan['args'])
        reporter = Bridge(Path.cwd() / 'data')
        try:
            reporter.tick()
        finally:
            reporter.local.close()
        return 0 if result['status'] == 'success' else 1
    from src.scheduler import DEFAULT_CONFIG_PATH, load_tasks, run_task

    matching = [task for task in load_tasks(DEFAULT_CONFIG_PATH)
                if task.name == plan['job_code'] and task.args and task.args[0] == 'run']
    if len(matching) != 1:
        raise NativeError('生产调度配置中未找到唯一的已启用任务')
    if '--module' in plan['args']:
        models = importlib.import_module(f"src.platforms.{plan['job_code'].replace('-', '_')}.models")
        module_index = plan['args'].index('--module')
        module = getattr(models, 'MODULES_BY_CODE', {}).get(plan['args'][module_index + 1])
        if getattr(module, 'table', None) != plan['table']:
            raise NativeError('生产模块登记的目标表与所选原表不一致')
        if '--merchant' in plan['args']:
            merchant = getattr(models, 'MERCHANTS_BY_CODE', {}).get(plan['account_value'])
            if getattr(merchant, 'browser_port', None) != plan['browser_port']:
                raise NativeError('生产商家档位与台账账号绑定不一致')
    seconds = int(end - time.time())
    if seconds < 1:
        raise NativeError('原单已到期，未启动采集')
    # Override only the per-call copy. The scheduler otherwise uses the daily job's shorter limit.
    scheduled = replace(matching[0], args=('run', *plan['args']), retries=0, notify_completion=False,
                        timeout_seconds=seconds)
    return 0 if run_task(scheduled) else 1


if __name__ == '__main__':
    try:
        raise SystemExit(run_native(json.load(sys.stdin)))
    except NativeError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(2)
