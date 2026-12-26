"""Pull one approved backfill at a time for the configured source."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
from pathlib import Path
from time import monotonic, sleep, time
from uuid import uuid4

import pymysql
from native_backfill import (
    C_SOURCE, NativeError, allowed_scope, backfill_end, checked_scope, child_deadline, native_route, original_count,
)
from routes import JD_LOGISTICS, PDD_CASH, ROUTES, VIP, XHS, route_for
import pdd_backfill

from storage import (
    JOB_TABLE, LEDGER_COLUMNS, RUN_ID, RUN_LOCK, TASK, TASK_DB, classify, clean_reason, connect, execute, finish, heartbeat,
    missing_evidence, one, pilot_evidence, pilot_ledger, precheck, query, today, transaction, verify,
)

C_REGISTRY = Path('collector_center/task_registry.py')


@contextmanager
def scheduler_lock(path):
    import msvcrt

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a+b') as handle:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b'\0')
            handle.flush()
        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            yield False
        else:
            try:
                yield True
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def load_config(path):
    config = json.loads(path.read_text(encoding='utf-8-sig'))
    config['root'] = Path(config['root']).resolve(strict=True)
    config['python'] = Path(config['python']).resolve(strict=True)
    if not config.get('production_db'):
        config['env'] = Path(config['env']).resolve(strict=True)
    config['lock'] = config['root'] / '.rpa-locks' / 'xhs-qianfan.scheduler.lock'
    config['source'] = config.get('source', XHS.source)
    entry = {PDD_CASH.source: pdd_backfill.ENTRY, C_SOURCE: C_REGISTRY}.get(config['source'], Path('main.py'))
    if not (config['root'] / entry).is_file() or not config['python'].is_file():
        raise ValueError('生产采集入口路径无效')
    if 'routes' not in config:
        config['routes'] = {XHS.task: {'accounts': config['accounts'], 'cadence_from': config['cadence_from']}}
    for task, definition in config['routes'].items():
        route = next((r for r in ROUTES.values() if (r.source, r.task) == (config['source'], task)), None)
        if route is None:
            raise ValueError('该来源的采集任务未登记')
        definition['hour'] = int(definition.get('hour', route.hour))
        definition['lock_path'] = config['root'] / '.rpa-locks' / f'{task}.scheduler.lock'
        if route == XHS:
            definition['lock_path'] = config['lock']
        accounts = definition['accounts']
        if not accounts or any(not re.fullmatch(r'-?[0-9]+', account_id) for account_id in accounts):
            raise ValueError('接单账号映射无效')
        if route == PDD_CASH:
            if (list(accounts) != [pdd_backfill.ACCOUNT_ID]
                    or accounts[pdd_backfill.ACCOUNT_ID]['shop'] != pdd_backfill.SHOP_CODE
                    or accounts[pdd_backfill.ACCOUNT_ID]['name'] != pdd_backfill.ACCOUNT_LABEL):
                raise ValueError('G 机回补仅登记了可麦慕可专卖店')
        elif any(not re.fullmatch(r'[a-z0-9][a-z0-9_\-]{0,30}', item['shop']) or not item['name']
                 for item in accounts.values()):
            raise ValueError('店铺映射无效')
        if len({a['shop'] for a in accounts.values()}) != len(accounts):
            raise ValueError('店铺映射包含重复档位')
        if route == VIP:
            definition['accounts'] = load_vip_identities(config['root'], accounts)
    return config


def load_vip_identities(root, accounts):
    root_path = str(root)
    if root_path not in sys.path:
        sys.path.insert(0, root_path)
    from src.platforms.vipshop_marketing.models import identity_path

    result = {}
    for account_id, account in accounts.items():
        path = identity_path(root, account['shop'])
        identity = json.loads(path.read_text(encoding='utf-8-sig'))
        target = str(identity['advertiser_id'])
        if not target or len(target) > 64:
            raise ValueError('唯品会广告主身份无效')
        result[account_id] = dict(account, target=target)
    return result


def command(config, shop, period, *, route=XHS, dry_run=False, request_id=None):
    if route == PDD_CASH:
        if not request_id or dry_run:
            raise ValueError('G 机原队列需要有效的回补请求')
        return [str(config['python']), str(Path(__file__).with_name('pdd_backfill.py')),
                '--shop', shop, '--date', str(period), '--request-id', request_id]
    args = ['run', route.account_option, shop, '--date', str(period)]
    if route == JD_LOGISTICS:
        args += ['--dataset', 'orders']
    if route.scheduled_option:
        args.append('--scheduled')
    if dry_run:
        if route != XHS:
            if route == VIP:
                driver = ('import sys; from src.platforms.vipshop_marketing import cli; '
                          'assert callable(cli.report_records); cli.report_records = lambda *args, **kwargs: 0; '
                          'raise SystemExit(cli.main(sys.argv[1:]))')
                return [str(config['python']), '-c', driver, *args, '--no-database']
            return [str(config['python']), 'main.py', route.task, *args, '--no-database']
        # H's production CLI calls the ledger reporter even with --no-database.
        # Disable its writer only inside this one preflight subprocess.
        driver = (
            'import sys; from src.platforms.xhs_qianfan import cli; '
            'assert callable(cli.report_records); cli.report_records = lambda *args, **kwargs: 0; '
            'raise SystemExit(cli.main(sys.argv[1:]))'
        )
        return [str(config['python']), '-c', driver, *args, '--no-database']
    return [str(config['python']), 'main.py', route.task, *args]


def collect_config_options(config):
    if config['source'] == C_SOURCE:
        result = subprocess.run([str(config['python']), '-c',
            'from collector_center.task_registry import get_task; '
            'from collector_center.executor import execute_task; '
            'assert callable(get_task) and callable(execute_task)'],
            cwd=config['root'], capture_output=True, timeout=30)
        if result.returncode:
            raise ValueError('C 机原调度注册表未能通过检查')
    for route in ROUTES.values():
        if route.source != config['source'] or route.task not in config['routes']:
            continue
        if route == PDD_CASH:
            check = subprocess.run([str(config['python']), '-c',
                                    'import sys; from pathlib import Path; '
                                    'sys.path.insert(0, sys.argv[1]); import pdd_backfill; '
                                    'pdd_backfill.check_account(Path.cwd())',
                                    str(Path(__file__).parent)],
                                   cwd=config['root'], capture_output=True, timeout=30)
            if check.returncode:
                raise ValueError('G 机原采集程序的目标店铺绑定校验失败')
            continue
        result = subprocess.run([str(config['python']), 'main.py', route.task, 'run', '--help'],
                                cwd=config['root'], capture_output=True, timeout=30, check=True)
        for option in (route.account_option.encode(), b'--date'):
            if option not in result.stdout:
                raise ValueError(f'{route.task} 生产入口缺少 {option.decode()} 参数')


def open_worker_db(config):
    if config.get('production_db'):
        root = str(config['root'])
        if root not in sys.path:
            sys.path.insert(0, root)
        if config['source'] == PDD_CASH.source:
            return pdd_backfill.connect_task_queue()
        if config['source'] == C_SOURCE:
            from collector_center.availability_bridge import Bridge

            bridge = Bridge(config['root'] / 'data')
            try:
                conn = bridge.connect()
            finally:
                bridge.local.close()
            conn.select_db(TASK_DB)
            conn.cursorclass = pymysql.cursors.DictCursor
            conn.autocommit(True)
            return conn
        from src.security.credentials import connect_task_db

        conn = connect_task_db()
        conn.autocommit(True)
        return conn
    return connect(config['env'], config.get('db_key', 'TASK_DB_URL'))


def pulse(conn, worker_id, config, stage):
    mapping = {task: {k: v for k, v in cfg.items() if k != 'lock_path'} for task, cfg in config['routes'].items()}
    heartbeat(conn, worker_id, {'routes': mapping, 'native_protocol': 1 if config.get('native_enabled') else 0,
                               'recheck_protocol': 1},
              stage, None, config['source'])


def _job_end(job):
    end = min(job.get('_backfill_end', float('inf')), backfill_end())
    spec = job.get('native_spec')
    if isinstance(spec, str):
        try:
            spec = json.loads(spec)
        except ValueError:
            spec = None  # claim_native owns validation and the review receipt
    if not isinstance(spec, dict):
        spec = {}
    for value in (job.get('task_deadline'), spec.get('task_deadline'), spec.get('backfill_not_after')):
        if value is not None:
            if isinstance(value,str):
                dt = datetime.fromisoformat(value)
                if dt.utcoffset() is None:
                    raise NativeError('回补截止时间缺少时区')
                value = dt.timestamp()
            import math
            if not math.isfinite(value):
                raise NativeError('回补截止时间无效')
            end = min(end, value)
    return end


def _set_running(conn, job, worker_id):
    if '_backfill_end' not in job:
        job['_backfill_end'] = _job_end(job)
        previous = job.get('started_at')
        if isinstance(previous, datetime):
            if previous.tzinfo is None:  # UTC_TIMESTAMP(3) in the task database
                previous = previous.replace(tzinfo=timezone.utc)
            job['_backfill_end'] = min(job['_backfill_end'], previous.timestamp() + 5400)
    execute(conn, f'''UPDATE {JOB_TABLE} SET state='RUNNING', worker_id=%s,
        baseline_batch=%s, baseline_reported=%s, started_at=COALESCE(started_at,UTC_TIMESTAMP(3)),
        update_at=UTC_TIMESTAMP(3) WHERE id=%s''',
        (worker_id, job.get('baseline_batch'), job.get('baseline_reported'), job['id']))


def claim_native(conn, job, worker_id, config):
    _set_running(conn, job, worker_id)
    try:
        if not config.get('native_enabled'):
            raise NativeError('来源电脑的原调度执行组件尚未启用')
        spec = json.loads(job['native_spec'])
        plan, row, count, status = checked_scope(conn, spec['plan'], spec['ledger_id'], job['source_type'])
        if (row['period'], row['account_id'], row['job_code'], row['table_name']) != (
                str(job['period']), job['account_id'], job['job_code'], job['table_name']):
            raise NativeError('提交后的台账范围已变化')
        allowed_scope(row, count, status, spec.get('recheck_empty') is True)
    except (NativeError, KeyError, TypeError) as exc:
        message = str(exc) if isinstance(exc, NativeError) else '原调度请求格式不合法'
        finish(conn, job['id'], worker_id, 'FAILED', message)
        return None
    job['baseline_reported'] = row['reported_at']
    _set_running(conn, job, worker_id)
    lock_path = config['root'] / '.rpa-locks' / f"{row['job_code']}.scheduler.lock"
    return dict(job, route=native_route(row, plan), native=plan, lock_path=lock_path)


def candidate_still_missing(conn, ledger, job, config):
    if ledger is None:
        cadence = config.get('cadence_from')
        return bool(cadence and job['period'] >= date.fromisoformat(str(cadence)))
    match = RUN_ID.search(ledger.get('reason') or '')
    run_state = None
    if match:
        row = one(conn, 'SELECT status FROM rpa_task_run_event WHERE run_id=%s', (match.group(1),))
        if row is None:
            row = one(conn, 'SELECT state AS status FROM data_collection_run WHERE run_id=%s', (match.group(1),))
        run_state = str(row['status']).upper() if row else None
    return missing_evidence(ledger, classify(ledger, run_state)[0])


def repeat_confirmed_empty(job, checked):
    return bool(job.get('recheck_empty') and checked and checked[0] == 'EMPTY')


def claim(conn, worker_id, config):
    with transaction(conn):
        job = one(conn, f'''SELECT * FROM {JOB_TABLE} WHERE source_type=%s AND state='QUEUED' AND active=1
            ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED''', (config['source'],))
        if job is None:
            return None
        if job.get('native_spec'):
            return claim_native(conn, job, worker_id, config)
        route = route_for(job)
        route_cfg = config['routes'].get(job['job_code'], {})
        account = route_cfg.get('accounts', {}).get(str(job['account_id'])) if route else None
        if account is None or account['shop'] != job['shop_code'] or job['period'] >= today():
            execute(conn, f'''UPDATE {JOB_TABLE} SET state='NEEDS_REVIEW', worker_id=%s,
                message='店铺映射或业务日期已变化', update_at=UTC_TIMESTAMP(3) WHERE id=%s''',
                (worker_id, job['id']))
            return None
        scope = account.get('target', job['shop_code'])
        ledger = pilot_ledger(conn, job['period'], job['account_id'], route)
        batch, rows = pilot_evidence(conn, job['period'], scope, route)
        job['baseline_batch'] = batch['sync_batch_id'] if batch else None
        job['baseline_reported'] = ledger['reported_at'] if ledger else None
        _set_running(conn, job, worker_id)
        checked = precheck(ledger, batch, rows)
        repeated_empty = repeat_confirmed_empty(job, checked)
        if checked and not repeated_empty:
            finish(conn, job['id'], worker_id, *checked, batch_id=job['baseline_batch'])
            return None
        if not repeated_empty and not candidate_still_missing(conn, ledger, job, route_cfg):
            finish(conn, job['id'], worker_id, 'NEEDS_REVIEW', '上报原因已变化，需核对缺口')
            return None
    return dict(job, scope=scope, route=route, lock_path=route_cfg['lock_path'])


def evidence(conn, job):
    route = job['route']
    plan = job.get('native')
    if plan and route.source == C_SOURCE:
        ledger = one(conn, f'''SELECT {LEDGER_COLUMNS} FROM data_availability_status
            WHERE source_type=%s AND table_name=%s AND job_code=%s AND period_type='day' AND period=%s
              AND (id=%s OR account_id=%s OR (account_id IS NULL AND account_name=%s))
            ORDER BY reported_at DESC,id DESC LIMIT 1''',
            (route.source, route.table, route.task, str(job['period']), plan['ledger_id'],
             job['account_id'], job['account_name']))
    else:
        ledger = pilot_ledger(conn, job['period'], job['account_id'], route)
    if plan:
        count = original_count(conn, plan, job['period'])
        if ledger and ledger['reported_at'] and (not job['baseline_reported'] or ledger['reported_at'] > job['baseline_reported']):
            status, partial = classify(ledger)
            if status == 'success' and not partial and count and count == ledger['rows_count']:
                return ('FILLED', '原表与新台账已核对', count), None
            if status == 'empty' and count == 0 and ledger['rows_count'] == 0:
                return ('EMPTY', '原调度已重采，新台账与原表均确认无数据', 0), None
        return None, None
    batch, rows = pilot_evidence(conn, job['period'], job['scope'], route)
    return verify(job, ledger, batch, rows, route), batch


def reconcile_interrupted(conn, config):
    jobs = query(conn, f'''SELECT * FROM {JOB_TABLE} WHERE active=1
        AND source_type=%s AND state IN ('RUNNING','VERIFYING','NEEDS_REVIEW') AND started_at IS NOT NULL''',
        (config['source'],))
    for job in jobs:
        if job.get('native_spec'):
            try:
                spec = json.loads(job['native_spec'])
                plan, snapshot, _, _ = checked_scope(conn, spec['plan'], spec['ledger_id'], job['source_type'])
                verified, _ = evidence(conn, dict(job, native=plan, route=native_route(snapshot, plan)))
            except (NativeError, KeyError, TypeError):
                verified = None
            if verified:
                finish(conn, job['id'], job['worker_id'], *verified)
            elif job['state'] != 'NEEDS_REVIEW':
                finish(conn, job['id'], job['worker_id'], 'NEEDS_REVIEW', '执行连接中断，等待核对原采集记录')
            continue
        route = route_for(job)
        account = config['routes'].get(job['job_code'], {}).get('accounts', {}).get(str(job['account_id']))
        if route is None or account is None:
            continue
        scoped_job = dict(job, route=route, scope=account.get('target', job['shop_code']))
        verified, batch = evidence(conn, scoped_job)
        if verified:
            finish(conn, job['id'], job['worker_id'], *verified, batch_id=batch['sync_batch_id'] if batch else None)
        elif job['state'] != 'NEEDS_REVIEW':
            finish(conn, job['id'], job['worker_id'], 'NEEDS_REVIEW', '执行连接中断，等待核对原采集批次')


def run_child(conn, worker_id, config, job):
    end = _job_end(job)
    job['_backfill_end'] = end
    deadline = monotonic() + min(90 * 60, end - time())
    plan = job.get('native')
    args = [str(config['python']), str(Path(__file__).with_name('native_backfill.py'))] if plan else command(
        config, job['shop_code'], job['period'], route=job['route'], request_id=job['id'])
    if min(deadline - monotonic(), end - time()) <= 0:
        return None, True
    process = subprocess.Popen(args, cwd=config['root'],
                               env=dict(os.environ, BACKFILL_NOT_AFTER=child_deadline(end)),
                               stdin=subprocess.PIPE if plan else subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
    if plan:
        try:
            process.stdin.write(json.dumps(plan).encode('utf-8'))
        finally:
            process.stdin.close()
    while True:
        try:
            return process.wait(timeout=max(0, min(12, deadline - monotonic(), end - time()))), False
        except subprocess.TimeoutExpired:
            if monotonic() >= deadline or time() >= end:
                process.terminate()
                process.wait(timeout=30)
                return process.returncode, True
            try:
                pulse(conn, worker_id, config, 'BUSY')
            except pymysql.MySQLError:
                # Keep holding the production lock until the collector exits.
                print('接单心跳暂未提交，原采集进程继续运行', flush=True)


def run_job(conn, worker_id, config, job):
    pulse(conn, worker_id, config, 'BUSY')
    if job.get('recheck_empty') and not job.get('native'):
        ledger = pilot_ledger(conn, job['period'], job['account_id'], job['route'])
        batch, rows = pilot_evidence(conn, job['period'], job['scope'], job['route'])
        checked = precheck(ledger, batch, rows)
        if not repeat_confirmed_empty(job, checked):
            outcome = checked or ('NEEDS_REVIEW', '重新采集前数据状态已变化，请核对', None)
            finish(conn, job['id'], worker_id, *outcome, batch_id=batch['sync_batch_id'] if batch else None)
            return
        job['baseline_batch'] = batch['sync_batch_id'] if batch else None
        job['baseline_reported'] = ledger['reported_at'] if ledger else None
        _set_running(conn, job, worker_id)
    try:
        code, timed_out = run_child(conn, worker_id, config, job)
    except OSError:
        finish(conn, job['id'], worker_id, 'FAILED', '无法启动来源电脑的生产采集程序')
        return
    execute(conn, f'''UPDATE {JOB_TABLE} SET state='VERIFYING', update_at=UTC_TIMESTAMP(3)
        WHERE id=%s AND worker_id=%s AND state='RUNNING' ''', (job['id'], worker_id))
    for attempt in range(5):
        verified, batch = evidence(conn, job)
        if verified:
            finish(conn, job['id'], worker_id, *verified, batch_id=batch['sync_batch_id'] if batch else None)
            return
        if attempt < 4 and code == 0:
            pulse(conn, worker_id, config, 'BUSY')
            sleep(5)
    is_pdd = job['route'] == PDD_CASH
    if timed_out or (is_pdd and code == pdd_backfill.REVIEW_EXIT):
        finish(conn, job['id'], worker_id, 'NEEDS_REVIEW', '采集超时，需核对原采集批次')
    elif code != 0 and not (batch and batch['sync_batch_id'] != job['baseline_batch']):
        if is_pdd:
            message = 'G 机原采集未完成，请检查目标店铺的登录身份和生产任务记录。'
        else:
            message = '采集登录态需要恢复' if code == 20 else f'采集退出码 {code}，请查看当日采集日志'
        finish(conn, job['id'], worker_id, 'FAILED', message)
    else:
        finish(conn, job['id'], worker_id, 'NEEDS_REVIEW', '新业务批次与台账暂未核对一致')


def serve(config):
    worker_id = uuid4().hex
    g_route = config['routes'].get(PDD_CASH.task)
    ready = g_route is None or g_route.get('identity_verified') is True
    while True:
        try:
            with closing(open_worker_db(config)) as conn:
                if one(conn, 'SELECT GET_LOCK(%s, 0) AS acquired', (RUN_LOCK + config['source'],))['acquired'] != 1:
                    sleep(10)
                    continue
                pulse(conn, worker_id, config, 'PRECHECK')
                while True:
                    reconcile_interrupted(conn, config)
                    if not ready:
                        pulse(conn, worker_id, config, 'PRECHECK')
                        sleep(8)
                        continue
                    job = claim(conn, worker_id, config)
                    if job:
                        with scheduler_lock(job['lock_path']) as available:
                            if available:
                                run_job(conn, worker_id, config, job)
                            else:
                                execute(conn, f'''UPDATE {JOB_TABLE} SET state='QUEUED', worker_id=NULL,
                                    started_at=NULL, update_at=UTC_TIMESTAMP(3) WHERE id=%s AND worker_id=%s''',
                                    (job['id'], worker_id))
                    pulse(conn, worker_id, config, 'READY')
                    sleep(8)
        except pymysql.MySQLError as exc:
            print(f'来源电脑队列连接暂不可用（MySQL {exc.args[0]}）', flush=True)
            worker_id = uuid4().hex
            sleep(10)


def dry_run(config, account_id, period):
    account = config['routes'].get(XHS.task, {}).get('accounts', {}).get(str(account_id))
    if not account or period >= today():
        return 2
    with scheduler_lock(config['lock']) as available:
        if not available:
            print('生产采集正在占用调度锁，请稍后再做预检')
            return 3
        result = subprocess.run(command(config, account['shop'], period, dry_run=True),
                                cwd=config['root'], stdin=subprocess.DEVNULL, capture_output=True,
                                encoding='utf-8', errors='replace', timeout=600,
                                env={**os.environ, 'PYTHONUTF8': '1'})
    validated = False
    for line in result.stdout.splitlines():
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if isinstance(record, dict) and record.get('shop_code') == account['shop']:
            windows = record.get('windows', [])
            if len(windows) == 1:
                window = windows[0]
                dates = re.findall(r'\d{4}-\d{2}-\d{2}', str(window.get('window', '')))
                validated = bool(dates) and set(dates) == {period.isoformat()} and window.get('status') in {'success', 'no_data'}
                checked = {key: window.get(key) for key in ('window', 'status', 'row_count', 'page_total')}
                checked['error'] = clean_reason(window.get('error'))
            else:
                checked = {'window_count': len(windows), 'error': clean_reason(record.get('error'))}
            print(json.dumps({'shop_code': account['shop'], **checked}, ensure_ascii=False))
    print(f'校验结束，采集程序退出码 {result.returncode}')
    return result.returncode or (0 if validated else 4)


def main():
    parser = argparse.ArgumentParser(description='来源电脑数据回补接单程序')
    parser.add_argument('config', type=Path)
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--check', action='store_true')
    group.add_argument('--dry-run', nargs=2, metavar=('ACCOUNT_ID', 'DATE'))
    args = parser.parse_args()
    config = load_config(args.config)
    collect_config_options(config)
    if args.dry_run:
        return dry_run(config, args.dry_run[0], date.fromisoformat(args.dry_run[1]))
    if args.check:
        with closing(open_worker_db(config)) as conn:
            one(conn, f'SELECT id FROM {JOB_TABLE} LIMIT 1')
        print('生产入口与回补队列连通')
        return 0
    serve(config)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
