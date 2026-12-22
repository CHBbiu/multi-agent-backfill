"""Single-shop orders entry using I's scheduled project and its availability publisher."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import date
from pathlib import Path
from uuid import UUID


RUNTIME = Path(r'D:\RPA代码\xhs_runtime')
DATA_ROOT = RUNTIME / 'DataGet'
RPA_ROOT = RUNTIME / 'd_project_rpa'
PYTHON = RPA_ROOT / '.venv/Scripts/python.exe'
PROJECT = DATA_ROOT / 'scripts/scheduled_jobs/five_rpa'
JOB = 'xhs_orders'
SOURCE = 'rpa_I'
TABLE = 'xhs_merchant_order_detail'
REPORT_MODE = 'five_rpa_scoped'
FIRST_DAY = date(2026, 11, 1)  # The original dispatcher's lower bound.
ENV_VAR = r'[A-Z][A-Z0-9_]*'
ASSIGN = re.compile(rf'\$env:({ENV_VAR})\s*=\s*(.+)')
DEFAULT = re.compile(rf'if\s*\(\s*-not\s+\$env:({ENV_VAR})\s*\)\s*\{{\s*(.*?)\s*\}}', re.I)
SMS_TOKEN_FROM_USER = re.compile(
    r"""\[(?:System\.)?Environment\]::GetEnvironmentVariable\(\s*['"]JFBYM_TOKEN['"]\s*,\s*['"]User['"]\s*\)""",
    re.I,
)


def user_sms_token():
    import winreg

    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, 'Environment') as key:
            value, _ = winreg.QueryValueEx(key, 'JFBYM_TOKEN')
        return value
    except FileNotFoundError:
        return None


def scoped_publisher_source(source):
    """Add an opt-in scoped payload to the installed original publisher."""
    if 'DASHBOARD_ORDER_SCOPE = True' in source:
        return source

    changes = [
        ('    return sorted(rows.values(), key=lambda row:(row["job_code"],row["period"]))',
         '''    selection = report.get("dashboard_scope")
    if selection is not None:
        target = (selection["job"], selection["shop"], selection["period"])
        if target[0] != "xhs_orders" or target not in rows:
            raise ValueError("Invalid scoped dashboard order status")
        return [dict(rows[target], strict_scope=True)]
    return sorted(rows.values(), key=lambda row:(row["job_code"],row["period"]))'''),
        ('SELECT state,rows_count,reason FROM data_availability_status',
         'SELECT state,rows_count,reason,source_type FROM data_availability_status'),
        ('        if previous_event and (',
         '''        if incoming.get("strict_scope") and existing and (
                existing[3] != SOURCE_TYPE or (previous_event and
                int(row.get("event_ms", 0)) <= int(previous_event[1]))):
            incoming.update(state=existing[0], rows_count=existing[1], skipped=True)
            continue
        if previous_event and ('''),
        ("row['state'],row['rows_count'],row['reason'] = existing",
         "row['state'],row['rows_count'],row['reason'] = existing[:3]"),
        ('            for pending in sorted(OUTBOX.glob("*.json")):',
         '''            pending_reports = [target] if report.get("dashboard_scope") else sorted(OUTBOX.glob("*.json"))
            for pending in pending_reports:'''),
    ]
    for before, after in changes:
        if source.count(before) != 1:
            raise ValueError('The original availability publisher changed')
        source = source.replace(before, after, 1)
    source += '\nDASHBOARD_ORDER_SCOPE = True\n'
    compile(source, 'availability_status.py', 'exec')
    return source


def read_runtime_environment(script, root, inherited):
    """Read the deployed wrapper's simple environment settings as data."""
    environment = dict(inherited)
    for line in script.splitlines():
        line = line.strip()
        if (not line or line.startswith('#') or line == '$root = $PSScriptRoot'
                or line == "$ErrorActionPreference = 'Stop'"):
            continue
        default = DEFAULT.fullmatch(line)
        assignment = ASSIGN.fullmatch(default[2] if default else line)
        if not assignment or (default and default[1] != assignment[1]):
            raise ValueError('Unsupported original runtime settings')
        key, value = assignment.groups()
        if not (key.startswith(('FIVE_RPA_', 'XHS_')) or key in {'PYTHONIOENCODING', 'JFBYM_TOKEN'}):
            raise ValueError('Unexpected original runtime setting')
        if default and environment.get(key):
            continue
        if re.fullmatch(rf'\$env:{ENV_VAR}', value):
            value = environment[value[5:]]
        elif re.fullmatch(r"'(?:[^']|'')*'", value):
            value = value[1:-1].replace("''", "'")
        elif len(value) > 2 and value.startswith('"$root\\') and value.endswith('"') and '$' not in value[6:-1]:
            value = str(root) + value[6:-1]
        elif key == 'JFBYM_TOKEN' and SMS_TOKEN_FROM_USER.fullmatch(value):
            value = user_sms_token()
        else:
            raise ValueError('Unsupported value in original runtime settings')
        if value is None:
            environment.pop(key, None)
        else:
            environment[key] = value
    return environment


def selected_shop(status, code, account_id):
    for shop in status.SHOPS[JOB]:
        if status.job_code(JOB, shop) == code:
            info = status.load_accounts().get(shop, {})
            if str(info.get('account_id')) == str(account_id):
                return shop
    raise ValueError('No matching production shop')


def exact_outcome(results, shop, day):
    matches = [item for item in results if (item.get('shop'), item.get('period'), item.get('period_type'))
               == (shop, day, 'day')]
    if len(matches) != 1:
        raise ValueError('No unique production result for the selected shop and date')
    return matches[0]


def dry_run_result(stdout, shop, day):
    matches = []
    with Path(stdout).open(encoding='utf-8') as stream:
        for line in stream:
            try:
                item = json.loads(line)
            except ValueError:
                continue
            if (isinstance(item, dict) and item.get('brand') == shop and item.get('date') == day
                    and item.get('status') in {'dry_run', 'no_data', 'failed'}):
                matches.append(item)
    if len(matches) != 1 or matches[0]['status'] == 'failed':
        return {'status': 'failed', 'reason_code': 'source_dry_run_failed'}
    item = matches[0]
    if type(item.get('page_orders')) is not int or item['page_orders'] < 0:
        return {'status': 'failed', 'reason_code': 'source_dry_run_unverified'}
    return {'status': 'dry_run', 'platform_rows': item['page_orders'],
            'database_rows': item.get('database_rows')}


def run_scoped(runner, status, execution, shop, day, ref, *, dry_run=False):
    import msvcrt

    runner.OUTPUT.mkdir(parents=True, exist_ok=True)
    with runner.LOCK.open('a+b') as handle:
        if handle.seek(0, 2) == 0:
            handle.write(b'0')
            handle.flush()
        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            print(json.dumps({'status': 'not_submitted', 'reason_code': 'production_busy'}))
            return 2
        try:
            directory = runner.OUTPUT / '_dashboard_orders' / ref
            directory.mkdir(parents=True, exist_ok=False)
            window = {'start': day.isoformat(), 'end': day.isoformat(), 'period_type': 'day'}
            args = [*runner.backfill_args(JOB, day, day), '--shop', shop]
            if dry_run:
                args.append('--dry-run')
            result = runner.run_job(JOB, directory, extra_args=args, label='dashboard_orders')
            if dry_run:
                receipt = dry_run_result(result['stdout'], shop, day.isoformat())
                print(json.dumps(receipt), flush=True)
                return 0 if receipt['status'] == 'dry_run' and result['exit_code'] == 0 else 1
            result = execution.enrich_job(JOB, result, window)
            outcome = exact_outcome(result['period_results'], shop, day.isoformat())
            result['period_results'] = [outcome]
            report = {
                'started_at': result['started_at'], 'finished_at': result['finished_at'],
                'run_type': 'manual_backfill', 'selected_jobs': [JOB], 'jobs': {JOB: result},
                'business_windows': {JOB: window},
                'dashboard_scope': {'job': JOB, 'shop': shop, 'period': day.isoformat()},
            }
            runner.write_json(directory / 'status.json', report)
            try:
                report['availability_status'] = status.publish(None, report)
            except Exception as error:
                print('Original availability publisher pending:', type(error).__name__)
                return 3
            runner.write_json(directory / 'status.json', report)
            print(json.dumps({'state': outcome['state'], 'rows': outcome['row_count']}))
            return 0 if outcome['state'] in {'READY', 'EMPTY'} else 1
        finally:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--job-code', required=True)
    parser.add_argument('--ledger-account', type=int, required=True)
    parser.add_argument('--date', type=date.fromisoformat, required=True)
    parser.add_argument('--dry-run', action='store_true')
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--check', action='store_true')
    action.add_argument('--ref')
    args = parser.parse_args()
    if args.ref and UUID(args.ref).hex != args.ref:
        parser.error('Invalid request reference')
    if args.check and args.dry_run:
        parser.error('Choose scope check or production dry run')
    env = read_runtime_environment((RUNTIME / 'env.ps1').read_text(encoding='utf-8-sig'), RUNTIME, os.environ)
    os.environ.update(env)
    sys.path.insert(0, str(PROJECT))
    import availability_status as status
    import execution_status as execution
    import run as runner

    if not getattr(status, 'DASHBOARD_ORDER_SCOPE', False):
        raise ValueError('Scoped original publisher is unavailable')
    if not FIRST_DAY <= args.date < runner.now().date():
        parser.error('The original orders entry requires a closed date within its configured range')
    shop = selected_shop(status, args.job_code, args.ledger_account)
    if args.check:
        print(json.dumps({'job_code': args.job_code, 'brand': shop, 'account_id': args.ledger_account}))
        return 0
    return run_scoped(runner, status, execution, shop, args.date, args.ref, dry_run=args.dry_run)


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (KeyError, OSError, ValueError) as exc:
        print('Scoped XHS orders:', type(exc).__name__, file=sys.stderr)
        raise SystemExit(1) from None
