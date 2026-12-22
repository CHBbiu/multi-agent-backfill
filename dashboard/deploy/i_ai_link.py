"""Dispatch scoped dashboard requests inside the I machine's production account."""

from __future__ import annotations

import ast
import json
import msvcrt
import errno
import os
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from uuid import UUID

import i_production
from i_production import (
    BEIJING, EMPTY_PROOF, EXECUTION_SCOPE_FIELDS, JUGUANG_AGREEMENT_POLICY, PROTOCOL, SOURCE,
    juguang_agreement_allowed, ledger_account_key, ledger_matches, ledger_time, write_decline,
)
from local_process import ProcessTree

if __package__:
    from . import i_five_rpa
else:
    import i_five_rpa


HOST = 'SC-202603071142'
HERE = Path(__file__).resolve().parent
HUB = Path(r'D:\RPA代码\d_project_rpa')
DATABASE = 'd_root_project_mid_db_financialanalysis'
HUB_PYTHON = HUB / '.venv/Scripts/python.exe'
NAME = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,99}\Z')
FLAGS = re.compile(r'(?<![\w-])--[a-z][a-z0-9-]*(?![\w-])')
SELECTORS = {
    'shop_code': ('--shop', '--shop-code'), 'merchant_code': ('--merchant', '--merchant-code', '--shop'),
    'account_code': ('--account', '--account-code'), 'source_account_code': ('--account', '--account-code'),
    'account_id': ('--account-id',), 'advertiser_account_id': ('--advertiser-id',),
}
MODE_OPTIONS = {'--bill-type', '--dataset', '--module', '--section'}
SCHEDULE_ONLY_OPTIONS = {'--shop-retries', '--retry-failed', '--retry-delay-seconds'}
WINDOWS_SCRIPT = re.compile(r'(?:^|\s)-file\s+(?:"([^"\r\n]+\.ps1)"|([^"\s]+\.ps1))', re.IGNORECASE)
WRAPPER_ENV = re.compile(r'^\s*\$env:([a-z0-9_]+)\s*=', re.IGNORECASE | re.MULTILINE)

CATALOG = """
import json
import sys
from pathlib import Path
from src.availability.registry import JOB_BY_CODE

job = JOB_BY_CODE.get(sys.argv[1])
if job is None:
    print('null')
    raise SystemExit(0)
schedule = json.loads(Path('config/schedule.json').read_text(encoding='utf-8-sig'))
tasks = [{key: item[key] for key in ('name', 'args')} for item in schedule['tasks']
         if item['name'] in job.scheduler_tasks and item.get('enabled', True)]
tables = [dict(name=table.table, date=table.date_column, audit=table.is_log,
               account_column=getattr(table.account, 'column', None),
               account_identity=bool(getattr(table.account, 'identity', False)))
          for table in job.tables]
print(json.dumps(dict(program=job.program, period_type=job.period_type,
                      tasks=tasks, scheduled=bool(job.scheduler_tasks), tables=tables)))
"""
ADVERTISER_LOGIN = """
import json
import sys
from src.platforms.kuaishou_cilijuxing.config import load_settings, select_accounts

accounts = select_accounts(load_settings()).accounts
print(json.dumps([account.key for account in accounts if sys.argv[1] in account.advertisers]))
"""
TASK_SCOPE = """
import json
import sys
from contextlib import closing
from src.security.credentials import connect_task_db

sys.path.insert(0, sys.argv[1])
from i_production import read_ledger_scope

with closing(connect_task_db()) as connection:
    print(json.dumps(read_ledger_scope(connection, json.load(sys.stdin)), default=str))
"""
WINDOWS_TASKS = """
$ErrorActionPreference='Stop'
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
$found = foreach($task in (Get-ScheduledTask -TaskName 'RPA-*')) {
    if($task.State -eq 'Disabled' -or $task.Actions.Count -ne 1) {continue}
    $action = $task.Actions[0]
    if($action.WorkingDirectory -and
       (Split-Path $action.WorkingDirectory -Leaf) -eq $env:DAS_DISCOVERY_PROJECT) {
        @{state=[string]$task.State; executable=$action.Execute; args=$action.Arguments;
          root=$action.WorkingDirectory}
    }
}
ConvertTo-Json -InputObject @($found | Where-Object {$_}) -Compress
"""
ACTIVE_CORE_TASK = r"""
$ErrorActionPreference='Stop'
$needle = '(?i)main\.py["\s]+{0}(?=["\s]|$)' -f [Regex]::Escape($env:DAS_DISCOVERY_TASK)
$active = Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object {
    $_.CommandLine -match $needle -and $_.CommandLine -notmatch '(?i)--help'
}
if($active){'busy'}else{'idle'}
"""


class Unavailable(Exception):
    pass


def read_output(command, *, cwd, env=None):
    result = subprocess.run(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL, capture_output=True,
                            encoding='utf-8', errors='replace', timeout=30, check=True)
    return result.stdout.strip()


def read_task_scope(scope):
    result = subprocess.run([str(HUB_PYTHON), '-X', 'utf8', '-c', TASK_SCOPE,
                             str(Path(i_production.__file__).resolve().parent)],
                            cwd=HUB, input=json.dumps(scope), capture_output=True, encoding='utf-8',
                            timeout=35, check=True)
    return json.loads(result.stdout)


def powershell_output(script, **environment):
    powershell = Path(os.environ['SystemRoot']) / 'System32/WindowsPowerShell/v1.0/powershell.exe'
    return read_output([str(powershell), '-NoProfile', '-NonInteractive', '-Command', script],
                       cwd=HUB, env={**os.environ, **environment})


def schedule_mode(args):
    """Keep original data modes while replacing the automatic schedule scope."""
    if not args or args[0] != 'run':
        raise Unavailable('production_scope_unsupported')
    original = iter(args[1:])
    options = {}
    for flag in original:
        if flag == '--scheduled':
            continue
        if flag not in MODE_OPTIONS | SCHEDULE_ONLY_OPTIONS or flag in options:
            raise Unavailable('production_scope_unsupported')
        value = next(original, '')
        if not NAME.fullmatch(value):
            raise Unavailable('production_scope_unsupported')
        options[flag] = value
    return [part for flag, value in options.items() if flag in MODE_OPTIONS for part in (flag, value)]


def matches_original_wrapper(task, root, python):
    arguments = task['args'] or ''
    executable = Path(task['executable'])
    if executable.resolve() == python and 'scheduled-run.py' in arguments:
        wrapper = ast.parse((root / 'scripts/scheduled-run.py').read_text(encoding='utf-8-sig'))
        literals = {node.value for node in ast.walk(wrapper) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
        return {'main.py', 'run'} <= literals
    if executable.name.lower() not in {'powershell.exe', 'pwsh.exe'}:
        return False
    match = WINDOWS_SCRIPT.search(arguments)
    if not match:
        return False
    wrapper = (root / (match[1] or match[2])).resolve(strict=True)
    if not wrapper.is_relative_to(root):
        return False
    source = wrapper.read_text(encoding='utf-8-sig').lower()
    return (all(marker in source for marker in ('main.py', '.venv', 'python.exe'))
            and set(WRAPPER_ENV.findall(source)) <= {'pythonioencoding', 'pythonutf8'}
            and not re.search(r'(?i)set(?:-item|-environmentvariable).*env:|setenvironmentvariable\s*\(', source))


def external_launch(program):
    """Resolve the native Python project behind an enabled Windows schedule."""
    if not NAME.fullmatch(program):
        raise Unavailable('production_route_unavailable')
    candidates = json.loads(powershell_output(WINDOWS_TASKS, DAS_DISCOVERY_PROJECT=program))
    if any(task['state'] in {'Running', 'Queued'} for task in candidates):
        raise Unavailable('production_busy')
    launches = set()
    for task in candidates:
        if task['state'] != 'Ready':
            continue
        root = Path(task['root']).resolve(strict=True)
        python = (root / '.venv/Scripts/python.exe').resolve(strict=True)
        if matches_original_wrapper(task, root, python):
            launches.add((root, python))
    if len(launches) != 1:
        raise Unavailable('production_route_unavailable')
    root, python = launches.pop()
    return root, python, ['run'], f'{program}/main.py run'


def original_launch(catalog):
    if not catalog['scheduled']:
        return external_launch(catalog['program'])
    tasks = catalog['tasks']
    if len(tasks) != 1 or not NAME.fullmatch(tasks[0]['name']):
        raise Unavailable('production_route_unavailable')
    task = tasks[0]
    mode = schedule_mode(task['args'])
    if powershell_output(ACTIVE_CORE_TASK, DAS_DISCOVERY_TASK=task['name']) != 'idle':
        raise Unavailable('production_busy')
    return HUB, HUB_PYTHON, [task['name'], 'run', *mode], f"main.py {task['name']} run"


def scoped_arguments(options, column, value, day):
    account = next((flag for flag in SELECTORS.get(column, ()) if flag in options), None)
    if not account or '--date' not in options:
        raise Unavailable('production_scope_unsupported')
    return ['--date', day, account, value]


def advertiser_login(python, root, advertiser, options):
    if '--account' not in options:
        raise Unavailable('production_scope_unsupported')
    keys = json.loads(read_output([str(python), '-X', 'utf8', '-c', ADVERTISER_LOGIN, advertiser], cwd=root))
    if len(keys) != 1 or not NAME.fullmatch(keys[0]):
        raise Unavailable('account_unavailable')
    return keys[0]


def resolve_five_rpa_orders(scope):
    if scope['table'] not in {i_five_rpa.TABLE, f'{DATABASE}.{i_five_rpa.TABLE}'} or scope['account_id'] <= 0:
        raise Unavailable('production_scope_unsupported')
    root = i_five_rpa.DATA_ROOT
    command = [str(i_five_rpa.PYTHON), '-X', 'utf8', '-u', str(HERE / 'i_five_rpa.py'),
               '--job-code', scope['job_code'], '--ledger-account', str(scope['account_id']),
               '--date', scope['business_day']]
    identity = json.loads(read_output([*command, '--check'], cwd=root))
    if (identity['job_code'], identity['account_id']) != (scope['job_code'], scope['account_id']):
        raise Unavailable('account_unavailable')
    proposal = dict(protocol=PROTOCOL, job_code=scope['job_code'], entry='five_rpa/orders scoped',
                    database=DATABASE, table=i_five_rpa.TABLE, date_column='order_created_at',
                    account_column='brand', account_value=identity['brand'], account_id=scope['account_id'],
                    audit_tables=[], account_access_verified=True, single_table=True, execution_ready=True,
                    recovery_source='live', native_report_mode=i_five_rpa.REPORT_MODE)
    return proposal, root, command


def resolve_ap019(scope):
    table = 'vipshop_settlement_sales_discount_detail_daily'
    if scope['account_id'] != 49 or scope['table'] not in {table, f'{DATABASE}.{table}'}:
        raise Unavailable('production_scope_unsupported')
    day = date.fromisoformat(scope['business_day']).isoformat()
    wrapper = HUB / 'scripts/run_vipshop_ap019_daily.ps1'
    if not wrapper.is_file():
        raise Unavailable('production_route_unavailable')
    schedules = powershell_output(
        "$ErrorActionPreference='Stop'; "
        "$tasks=Get-ScheduledTask -TaskName 'RPA-Before7-Vipshop-AP019-Daily','DProjectRPA-VipshopAP019-D2'; "
        "if($tasks.State -contains 'Running' -or $tasks.State -contains 'Queued'){'busy'}"
        "elseif($tasks.State -contains 'Ready'){'ready'}else{'unavailable'}"
    )
    if schedules.strip() != 'ready':
        raise Unavailable('production_busy' if schedules.strip() == 'busy' else 'production_route_unavailable')
    powershell = Path(os.environ['SystemRoot']) / 'System32/WindowsPowerShell/v1.0/powershell.exe'
    command = [str(powershell), '-NoProfile', '-NonInteractive', '-Command',
               f"& '.\\scripts\\run_vipshop_ap019_daily.ps1' -ExtraArgs @('run','--scheduled','--account','49','--date','{day}'); exit $LASTEXITCODE"]
    proposal = dict(protocol=PROTOCOL, job_code=scope['job_code'], entry=wrapper.name,
                    database=DATABASE, table=table, date_column='order_time', account_column='source_account_id',
                    account_value='49', account_id=49, audit_tables=[], account_access_verified=True,
                    single_table=True, execution_ready=True, recovery_source='live')
    return proposal, HUB, command


def resolve(scope):
    job = scope['job_code']
    if not NAME.fullmatch(job):
        raise Unavailable('production_route_unavailable')
    if job.startswith('five_rpa.xhs_orders.'):
        return resolve_five_rpa_orders(scope)
    if job == 'vipshop-vfs-ap019':
        return resolve_ap019(scope)
    catalog = json.loads(read_output([str(HUB_PYTHON), '-X', 'utf8', '-c', CATALOG, job], cwd=HUB))
    if catalog is None:
        raise Unavailable('production_route_unavailable')
    detail = [table for table in catalog['tables'] if not table['audit']]
    if len(detail) != 1 or catalog['period_type'] != 'day':
        raise Unavailable('production_scope_unsupported')
    table = detail[0]
    if scope['table'] not in {table['name'], f"{DATABASE}.{table['name']}"}:
        raise Unavailable('production_scope_unsupported')
    binding = ledger_account_key(job, scope.get('account_name'), scope['account_id'])
    if binding is None and table['account_identity'] and scope['account_id'] > 0:
        binding = (table['account_column'], str(scope['account_id']))
    if not binding or table['account_column'] not in {None, binding[0]}:
        raise Unavailable('account_unavailable')
    column, value = binding
    root, python, arguments, entry = original_launch(catalog)
    main = (root / 'main.py').resolve(strict=True)
    command = [str(python), '-X', 'utf8', '-u', str(main)]
    help_arguments = arguments[:arguments.index('run') + 1]
    options = set(FLAGS.findall(read_output([*command, *help_arguments, '--help'], cwd=root)))
    scoped = scoped_arguments(options, column, value, scope['business_day'])
    if '--retry-failed' in options:
        scoped.extend(['--retry-failed', '0'])
    proposal = dict(protocol=PROTOCOL, job_code=job, entry=entry, database=DATABASE,
                    table=table['name'], date_column=table['date'], account_column=column, account_value=value,
                    audit_tables=[item['name'] for item in catalog['tables'] if item['audit']],
                    account_id=scope['account_id'], account_access_verified=True, single_table=True,
                    execution_ready=True, recovery_source='live')
    if catalog['program'] == 'kuaishou_cilijuxing' and column == 'advertiser_account_id':
        scoped.extend(['--account', advertiser_login(python, root, value, options)])
        proposal['live_snapshot_time_column'] = 'data_update_time'
    if juguang_agreement_allowed(job, table['name'], column, value):
        flag = '--accept-login-agreement'
        if flag not in options:
            raise Unavailable('production_scope_unsupported')
        scoped.append(flag)
        proposal['login_agreement_policy'] = JUGUANG_AGREEMENT_POLICY
    return proposal, root, [*command, *arguments, *scoped]


def execute_original(scope, root, command, audit, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + 90 * 60

    def remaining():
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise subprocess.TimeoutExpired(command, 0)
        return seconds

    tree = ProcessTree()
    if scope.get('native_report_mode') == i_five_rpa.REPORT_MODE:
        try:
            result = tree.run([*command, '--ref', scope['ref']], cwd=root, stdout=audit, timeout=remaining())
        except subprocess.TimeoutExpired:
            return 'publish_unconfirmed' if tree.stopped else 'uncertain'
        except OSError:
            return 'uncertain'
        if result.returncode == 2 and original_busy(audit):
            return 'production_busy'
        return {0: 'completed', 3: 'publish_unconfirmed'}.get(result.returncode, 'failed')
    day = scope['business_day']
    started = datetime.now(BEIJING).isoformat()
    try:
        collector = tree.run(command, cwd=root, stdout=audit, timeout=remaining())
    except subprocess.TimeoutExpired:
        return 'publish_unconfirmed' if tree.stopped else 'uncertain'
    except OSError:
        return 'uncertain'
    if scope['job_code'] == 'vipshop-vfs-ap019':
        # The production wrapper already reports availability for the explicit date.
        return 'completed' if collector.returncode == 0 else 'failed'
    try:
        report = tree.run([str(HUB_PYTHON), '-X', 'utf8', '-m', 'src.availability', '--job', scope['job_code'],
                           '--mode', 'run', '--exit-code', str(collector.returncode), '--started-at', started,
                           '--date', day, '--account-id', str(scope['account_id'])],
                          cwd=HUB, stdout=audit, timeout=min(180, remaining()))
    except (OSError, subprocess.TimeoutExpired):
        return 'publish_unconfirmed' if tree.stopped else 'uncertain'
    if report.returncode:
        return 'publish_unconfirmed'
    return 'completed' if collector.returncode == 0 else 'failed'


def original_busy(audit):
    if audit is None:
        return False
    end = audit.seek(0, os.SEEK_END)
    audit.seek(max(0, end - 4096))
    for line in audit.read().splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if value == {'status': 'not_submitted', 'reason_code': 'production_busy'}:
            return True
    return False


def scope_from(request):
    action, scope = request['action'], request['scope']
    if (request['protocol'] != PROTOCOL or action not in {'check', 'execute', 'dry_run', 'audit'}
            or type(scope.get('ledger_id')) is not int or scope['ledger_id'] <= 0
            or type(scope.get('account_id')) is not int
            or scope.get('dispatch_mode') not in {None, 'automatic', 'manual'}):
        raise ValueError('Invalid request')
    day = date.fromisoformat(scope['business_day'])
    if day.isoformat() != scope['business_day'] or day >= datetime.now(BEIJING).date():
        raise ValueError('Invalid business day')
    if action in {'execute', 'dry_run', 'audit'}:
        if UUID(scope['ref']).hex != scope['ref'] or scope.get('source_type') != SOURCE:
            raise ValueError('Invalid job reference')
    return action, scope


def reply(value):
    print(json.dumps({'type': 'i-production-result', 'text': json.dumps(value, ensure_ascii=False)},
                     ensure_ascii=False), flush=True)
    return 0


def production_wait(ref=None):
    retry = datetime.now(BEIJING) + timedelta(minutes=5)
    result = dict(status='wait', until=retry.isoformat(), reason_code='production_busy',
                  reason='I 机原采集任务正在运行')
    if ref is not None:
        result['task_id'] = ref
    return result


def turn_result(action, scope, result):
    if action != 'audit' and scope.get('dispatch_mode') != 'automatic' and result['status'] == 'wait':
        return reply(dict(status='not_submitted', reason_code='production_busy'))
    return reply(result)


@contextmanager
def run_lease(path, mode):
    with path.open(mode) as handle:
        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            if exc.errno != errno.EACCES:
                raise
            yield False
        else:
            yield True


def resolve_publication(scope, prior):
    try:
        row = read_task_scope(scope)
        if not ledger_matches(scope, row):
            return 'uncertain', 'ledger_changed'
        start = ledger_time(prior['started_at'])
        end = ledger_time(prior['finished_at'])
        reported = ledger_time(row['reported_at'])
        rows = row['original_rows']
        state, reason = row['state'], row['reason'] or ''
        if reported and start <= reported <= end:
            if state == 'READY' and rows > 0 and rows == row['rows_count'] and not re.search(
                    r'(?:^|[;\s])(?:partial[:=]|window=|attribution_incomplete)', reason, re.I):
                return 'completed', 'fresh_scoped_publication'
            if state == 'EMPTY' and rows == 0 and row['rows_count'] in (0, None) and EMPTY_PROOF.search(reason):
                return 'completed', 'fresh_scoped_publication'
        if rows == 0 and state not in {'READY', 'EMPTY'}:
            return 'failed', 'publication_failed_no_rows'
        return 'uncertain', 'publication_not_confirmed'
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        return 'uncertain', 'database_verification_unavailable'


def dry_run_from_source(scope, root, command):
    result = subprocess.run([*command, '--ref', scope['ref'], '--dry-run'],
                            cwd=root, stdin=subprocess.DEVNULL, capture_output=True,
                            encoding='utf-8', errors='replace', timeout=900)
    for line in reversed(result.stdout.splitlines()):
        try:
            receipt = json.loads(line)
        except ValueError:
            continue
        if isinstance(receipt, dict) and receipt.get('status') in {'dry_run', 'failed', 'not_submitted'}:
            if receipt['status'] == 'dry_run' and result.returncode:
                break
            return receipt
    return {'status': 'failed', 'reason_code': 'source_dry_run_failed'}


def stored_result(scope, prior, *, audit=False):
    ref = scope['ref']
    key = (scope['job_code'], scope['business_day'], scope['account_id'])
    execution_scope = {field: scope[field] for field in EXECUTION_SCOPE_FIELDS}
    stored_scope = json.loads(prior['scope']) if prior.get('scope') else None
    if (prior['job'], prior['day'], prior['account']) != key or (
            stored_scope is not None and stored_scope != execution_scope):
        return dict(status='uncertain' if audit else 'not_submitted', task_id=ref, reason_code='scope_changed')
    if audit and stored_scope is None:
        return dict(status='uncertain', task_id=ref, reason_code='legacy_receipt_scope_missing')
    status, reason = prior['status'], prior.get('reason')
    if status in {'preparing', 'still_running'}:
        try:
            with run_lease(HERE / 'receipts' / f'{ref}.lock', 'rb') as acquired:
                if not acquired:
                    return (dict(status='uncertain', task_id=ref, reason_code='original_run_active') if audit
                            else production_wait(ref))
        except FileNotFoundError:
            return dict(status='uncertain', task_id=ref, reason_code='legacy_run_evidence_missing')
        if status == 'preparing':
            status, reason = 'not_submitted', 'receiver_stopped_before_launch'
        else:
            status, reason = 'uncertain', 'original_run_interrupted'
    if status == 'publish_unconfirmed':
        status, reason = resolve_publication(scope, prior)
    if status == 'wait':
        if not audit:
            return dict(production_wait(ref), until=prior['finished_at'])
        status, reason = 'not_submitted', 'production_busy'
    if audit and status == 'not_submitted':
        status = 'not_started' if reason else 'uncertain'
    result = dict(status=status, task_id=ref)
    if reason:
        result['reason_code'] = reason
    if status in {'completed', 'failed'} and stored_scope is not None:
        result['execution_scope'] = stored_scope
    return result


def prior_result(scope, *, audit=False):
    path = HERE / 'receipts' / 'runs.sqlite3'
    if path.is_file():
        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=15)) as conn:
            conn.row_factory = sqlite3.Row
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name='run' AND type='table'").fetchone():
                prior = conn.execute('SELECT * FROM run WHERE ref=?', (scope['ref'],)).fetchone()
                if prior:
                    return stored_result(scope, dict(prior), audit=audit)
    if audit:
        return dict(status='uncertain', task_id=scope['ref'], reason_code='original_receipt_missing')


def run_claimed(scope, root, command, *, deadline=None):
    ref = scope['ref']
    state = HERE / 'receipts'
    state.mkdir(exist_ok=True)
    key = (scope['job_code'], scope['business_day'], scope['account_id'])
    execution_scope = {field: scope[field] for field in EXECUTION_SCOPE_FIELDS}
    prior = prior_result(scope)
    if prior is not None:
        return prior
    with (run_lease(state / f'{ref}.lock', 'a+b') as acquired,
          closing(sqlite3.connect(state / 'runs.sqlite3', timeout=15)) as conn, conn):
        if not acquired:
            return production_wait(ref)
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('''CREATE TABLE IF NOT EXISTS run
            (ref TEXT PRIMARY KEY, job TEXT, day TEXT, account INTEGER, status TEXT NOT NULL, scope TEXT)''')
        columns = {column[1] for column in conn.execute('PRAGMA table_info(run)')}
        for column in ('scope', 'reason', 'started_at', 'finished_at'):
            if column not in columns:
                conn.execute(f'ALTER TABLE run ADD COLUMN {column} TEXT')
        conn.row_factory = sqlite3.Row
        prior = conn.execute('SELECT * FROM run WHERE ref=?', (ref,)).fetchone()
        if prior:
            return stored_result(scope, dict(prior))
        pending = conn.execute('''SELECT * FROM run WHERE job=? AND day=? AND account=?
            AND status IN ('preparing', 'still_running', 'publish_unconfirmed', 'uncertain')''', key).fetchall()
        for existing in pending:
            other_ref = existing['ref']
            previous_scope = dict(json.loads(existing['scope']) if existing['scope'] else scope, ref=other_ref)
            result = stored_result(previous_scope, dict(existing))
            if result['status'] == 'wait':
                return production_wait(ref)
            if result['status'] == 'uncertain':
                return dict(result, task_id=ref, blocking_task_id=other_ref)
            conn.execute('UPDATE run SET status=?, reason=? WHERE ref=?',
                         (result['status'], result.get('reason_code'), other_ref))
        conn.execute('INSERT INTO run (ref,job,day,account,status,scope) VALUES (?,?,?,?,?,?)',
                     (ref, *key, 'preparing', json.dumps(execution_scope, ensure_ascii=False)))
        conn.commit()
        with (state / (ref + '.log')).open('x+b') as audit:
            try:
                decline = write_decline(scope, read_task_scope(scope))
            except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
                decline = 'database_verification_unavailable'
            if decline:
                conn.execute("UPDATE run SET status='not_submitted', reason=? WHERE ref=?", (decline, ref))
            else:
                started = datetime.now(BEIJING).isoformat()
                conn.execute("UPDATE run SET status='still_running', started_at=? WHERE ref=?", (started, ref))
                conn.commit()
                status = execute_original(scope, root, command, audit, deadline)
                if status == 'production_busy':
                    wait = production_wait(ref)
                    conn.execute("UPDATE run SET status='wait', finished_at=? WHERE ref=?", (wait['until'], ref))
                else:
                    reason = 'original_writers_not_confirmed_stopped' if status == 'uncertain' else None
                    conn.execute('UPDATE run SET status=?, reason=?, finished_at=? WHERE ref=?',
                                 (status, reason, datetime.now(BEIJING).isoformat(), ref))
    return prior_result(scope)


def run_turn():
    deadline = time.monotonic() + 90 * 60
    action = None
    try:
        if os.environ.get('COMPUTERNAME', '').casefold() != HOST.casefold():
            raise Unavailable('production_workspace_unavailable')
        action, scope = scope_from(json.loads(sys.stdin.read(65536)))
        if action in {'execute', 'audit'}:
            prior = prior_result(scope, audit=action == 'audit')
            if prior is not None:
                return turn_result(action, scope, prior)
        proposal, root, command = resolve(scope)
        if action == 'check':
            return reply(proposal)
        if action == 'dry_run':
            if proposal.get('native_report_mode') != i_five_rpa.REPORT_MODE:
                raise Unavailable('production_scope_unsupported')
            return reply(dry_run_from_source(scope, root, command))
        if any(scope.get(key) != proposal[key] for key in proposal if key != 'recovery_source'):
            raise Unavailable('scope_changed')
    except Unavailable as exc:
        if str(exc) == 'production_busy' and action != 'dry_run':
            return turn_result(action, scope, production_wait(scope.get('ref')))
        return reply({'status': 'not_submitted', 'reason_code': str(exc)})
    except (OSError, ValueError, TypeError, AttributeError, KeyError, SyntaxError, sqlite3.Error,
            subprocess.SubprocessError):
        if action == 'audit' or (action == 'execute' and scope.get('dispatch_mode') == 'automatic'):
            return reply({'status': 'uncertain', 'reason_code': 'receipt_or_workspace_unavailable'})
        return reply({'status': 'not_submitted', 'reason_code': 'production_workspace_unavailable'})
    try:
        result = run_claimed(scope, root, command, deadline=deadline)
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError):
        result = {'status': 'uncertain', 'task_id': scope['ref'], 'reason_code': 'original_run_interrupted'}
    return turn_result(action, scope, result)


class IProduction:
    name = 'i-production-backfill'
    preassigns_ids = True
    supports_fork = False
    permission_keys = {}

    def __init__(self, options):
        pass

    @staticmethod
    def command(**request):
        return [sys.executable, str(Path(__file__).resolve()), '--turn'], {}

    @staticmethod
    def prompt(text, rules):
        return text

    @staticmethod
    def native_id_from(record):
        return None

    @staticmethod
    def events(record):
        if record.get('type') == 'i-production-result':
            return [{'role': 'result', 'is_error': False, 'text': record['text']}]
        return []

    @staticmethod
    def native_sessions(cwd):
        return []

    @staticmethod
    def native_records(cwd, native_id):
        return []

    @staticmethod
    def clean_env():
        return dict(os.environ, PYTHONUTF8='1')


if __name__ == '__main__':
    if sys.argv[1:] == ['--turn']:
        raise SystemExit(run_turn())
    from apb import executor
    executor.BACKENDS[IProduction.name] = IProduction
    executor.main()
