"""Local, explicit C backfills outside the daily availability ledger.

This module is never a cd_wire handler. An existing trusted operator on the
source machine supplies one shop and one original request. There is no
automatic reservation, synthetic ledger identity or bridge replay here.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parent))
import cd_adapter as old


STATE = Path(__file__).resolve().parent / 'c-local-receipts'
ORDERS = {
    'pdd_orders': 'pdd_sales_order_detail',
    'weixin_orders': 'wechat_shop_order',
    'tmall_orders': 'tmall_order',
    'tmall_aftersales': 'tmall_aftersale_order',
    'douyin_orders': 'douyin_order_api_data',
    'douyin_aftersales': 'douyin_aftersale_order',
    'kuaishou_orders': 'kuaishou_order_api_data',
    'kuaishou_aftersales': 'kuaishou_aftersale_order',
}
HOURLY = 'pdd_promotion_hourly'
WIS = 'WIS独立投放'
HOUR_TABLES = ('pdd_product_promotion_hourly_data', 'pdd_star_shop_promotion_hourly_data',
               'pdd_goods_managed_promotion_hourly_data')
WIS_TABLE = 'jd_wis_promotion_section_daily'
NEW = 'd_root_project_new_brand_db'
DAILY_ARCHIVES = ('pdd_shop_live_daily_data', 'pdd_shop_video_daily_data')
ORIGINAL_ONLY = {
    'tmall_orders': '原程序会合并其他日期到期重试，未确认单一时段，须查原单',
    WIS: '原脚本无共用业务锁，且双库独立提交，须先核对定时、登录态和双库部分写入',
}
DISABLED = {
    'weixin_managed': '原程序只接受昨日全店，不能按店定向，也不属于营销库的微信花费日台账',
    'middle_layer_calculation': '六平台销售和经营日报先删除全表再重建，禁止直接执行',
    **{task: '原京东调度器明确禁止人工创建小时或日内作业'
       for task in ('jd_trade_summary_hourly', 'jd_promotion_hourly', 'jd_promotion_intraday')},
}


class Rejected(ValueError):
    """Before any call to a production collector."""


class Busy(Rejected):
    """A production reservation, schedule or mutex still owns the scope."""


def check(ok, reason):
    if not ok:
        raise Rejected(reason)


@dataclass(frozen=True)
class Plan:
    task: str
    table: str
    shop: str
    day: date
    args: tuple[str, ...]


def fields(req, *names):
    check(set(req) == {'ref', 'task', 'table', 'shop', *names},
          '只接收本机独立请求，不能带自动派单、台账、命令或额外参数')


def instant(value):
    moment = datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
    check(moment.isoformat(' ') == value, '时间必须精确到秒，使用北京时间')
    return moment.replace(tzinfo=old.BJ)


def valid_shop(shop):
    check(shop and shop == shop.strip() and len(shop) <= 150
          and not re.search(r'(^[-@]|[\x00-\x1f\x7f\\/:*?"<>|,;])', shop)
          and shop.lower() not in ('all', 'unknown', 'task', '全店', '全部', '.', '..'),
          '需精确到一户，不能指定全店或路径')


def plan(req):
    task, table, shop = req['task'], req['table'], req['shop']
    check(re.fullmatch(r'[0-9a-f]{32}', req['ref']), '需提供唯一原请求编号')
    if task in DISABLED:
        raise Rejected(DISABLED[task])
    valid_shop(shop)
    now = datetime.fromtimestamp(time.time(), old.BJ)
    if task in ORDERS:
        check(ORDERS[task] == table, '订单任务与目标表不匹配')
        typed = task.startswith(('douyin_', 'kuaishou_'))
        fields(req, 'start', 'end', *(['time_type'] if typed else []))
        start, end = instant(req['start']), instant(req['end'])
        check(start < end < now and end - start <= timedelta(days=1),
              '单次订单请求仅接受已结束的时间段，最长一天')
        if task == 'kuaishou_aftersales':
            check(start >= now - timedelta(days=90), '快手售后仅允许近90天')
        if typed:
            check(req['time_type'] in ('created', 'updated', 'both'), '时间类型必须匹配原采集程序')
            args = ('--shop-name', shop, '--start', req['start'], '--end', req['end'],
                    '--time-type', req['time_type'])
        elif task == 'pdd_orders':
            args = ('--root-shop-name', shop, '--start-confirm-at', str(int(start.timestamp())),
                    '--end-confirm-at', str(int(end.timestamp())))
        elif task.startswith('tmall_'):
            args = ('--root-shop-name', shop, '--start-modified', req['start'], '--end-modified', req['end'])
        else:
            args = ('--root-shop-name', shop, '--start-time', req['start'], '--end-time', req['end'])
        return Plan(task, table, shop, start.date(), args)
    check(task in (HOURLY, WIS), '本机没有登记这项独立任务')
    fields(req, 'day', *(['hour'] if task == HOURLY else []))
    day = date.fromisoformat(req['day'])
    check(str(day) == req['day'], '日期格式错误')
    if task == WIS:
        check(table == WIS_TABLE and shop in ('jd-001', 'jd-002') and day < now.date(),
              '只允许WIS原双库、指定账号和已结束业务日')
        args = ('--day', str(day), '--account', shop, '--write')
    else:
        h = req['hour']
        check(table in HOUR_TABLES and type(h) is int and 0 <= h <= 23 and
              (day, h) < (now.date(), now.hour), '只接收已结束的指定小时及单一推广表')
        args = ('--start', str(day), '--end', str(day), '--start-hour', str(h), '--end-hour',
                str(h), '--tables', table, '--shop-name', shop)
    return Plan(task, table, shop, day, args)


def entry(task):
    if task == HOURLY:
        return 'scripts/backfill_pdd_tables.py'
    if task == WIS:
        return 'ops.wis_development'
    if task in ORDERS:
        return 'collector_center.executor.execute_task'
    return task if task in DISABLED else ''


def inventory():
    return dict(automatic=False, routes=[
        dict(task=task, entry=entry(task), tables=tables,
             mode='agent' if task in ORIGINAL_ONLY or task in DISABLED else 'local',
             reason=ORIGINAL_ONLY.get(task) or DISABLED.get(task) or
             ('只从原小时归档补缺' if task == HOURLY else '限原店铺及显式起止时间，先核结构、租约、在途和定时'))
        for task, tables in [
            *((t, [name]) for t, name in ORDERS.items()),
            (HOURLY, list(HOUR_TABLES)), (WIS, [WIS_TABLE]), *((t, []) for t in DISABLED)]])


def inspect_target(req):
    try:
        p = plan(req)
        if p.task in ORIGINAL_ONLY:
            raise Rejected(ORIGINAL_ONLY[p.task])
        return dict(mode='local', entry=entry(p.task), automatic=False,
                    reason='仅本机定向请求，实际启动前须核实本机守卫及原锁')
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError) as exc:
        message = str(exc) if isinstance(exc, Rejected) else '本机定向请求参数无效'
        return dict(mode='agent', automatic=False, reason=message,
                    entry=entry(req.get('task')) if isinstance(req, dict) and
                    isinstance(req.get('task'), str) else '')


def platform_of(p):
    return 'tmall_aftersales' if p.task == 'tmall_aftersales' else p.task.partition('_')[0]


def lease_table(p):
    return ('aftersale_sync_state' if p.task in ('douyin_aftersales', 'kuaishou_aftersales')
            else 'platform_order_sync_state')


def registered(p):
    platform = p.task.partition('_')[0]
    if p.task == HOURLY:
        from collector_center.availability_bridge import catalog
        shops = [r['shop_name'] for r in catalog('pdd_promotion')]
    elif platform in ('douyin', 'kuaishou'):
        from service.aftersale.common import SHOPS
        shops = list(SHOPS[platform])
    else:
        from importlib import import_module
        check(platform in ('pdd', 'weixin', 'tmall'), '平台不在本机名单')
        mod = import_module('service.get_' + platform + '_sales_order_detail_service')
        shops = list(mod.TARGET_SHOP_NAME)
    check(shops.count(p.shop) == 1, '未在原平台匹配到唯一店铺')


def leases(cur, p):
    # Only precede a genuinely configured backfill. Never manufacture a cursor
    # or a lease for a new store. The original worker will take the actual lease.
    cur.execute(f"""SELECT platform, shop_name, mode, lease_owner, lease_until, cursor_end,
                          (lease_until IS NULL OR lease_until > NOW()) AS pending
                   FROM {NEW}.{lease_table(p)} WHERE platform=%s AND shop_name=%s""",
                (platform_of(p), p.shop))
    rows = cur.fetchall()
    if any(r['lease_owner'] and r['pending'] for r in rows):
        raise Busy('该订单店铺的原租约尚未结束')
    matching = [r for r in rows if r['mode'] == 'backfill' and r['platform'] == platform_of(p)
                and r['shop_name'] == p.shop]
    check(len(matching) == 1, '本店没有唯一的原回补租约记录')
    return matching[0]


def original_jobs(cur, p, req):
    cur.execute("""SELECT id FROM d_root_project_task_db.availability_backfill_job
                WHERE active=1 AND (source_type='rpa_C' OR table_name=%s) LIMIT 1""", (p.table,))
    if cur.fetchone():
        raise Busy('原调度存在在途任务，不占用原执行器')
    if p.task == 'pdd_orders':
        # This collector and the 14 day refresh write the same physical table.
        # A one-off manual request may never become an alternative refresh retry.
        last = (instant(req['end']) - timedelta(seconds=1)).date()
        cur.execute("""SELECT id FROM d_root_project_task_db.data_availability_status
                    WHERE source_type='rpa_C' AND table_name=%s AND state='UNKNOWN'
                    AND period BETWEEN %s AND %s AND SUBSTRING_INDEX(account_name,' [',1)=%s
                    LIMIT 1""", (p.table, str(p.day), str(last), p.shop))
        check(not cur.fetchone(), '同店订单已有未结的日回补，必须沿原断点处理')


def schema(cur, p):
    required = {p.table: {'shop_name'}}
    if p.task in ORDERS:
        required[lease_table(p)] = {'platform', 'shop_name', 'mode', 'cursor_end',
                                    'lease_owner', 'lease_until'}
    if p.task in ('douyin_orders', 'kuaishou_orders'):
        # platform_orders.py inspects BOTH tables and can ALTER or backfill
        # historical rows when one of these four columns is missing.
        required.update(douyin_order_api_data={'shop_name', 'actual_receive_amount'},
                        kuaishou_order_api_data={'shop_name', 'actual_receive_amount',
                                                 'fee_detail', 'estimated_income'})
    if p.task == HOURLY:
        required[p.table].update(('stat_date', 'stat_time'))
    cur.execute("""SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.columns
                WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN %s""", (NEW, tuple(required)))
    cols = cur.fetchall()
    for table, wanted in required.items():
        actual = {r['COLUMN_NAME'] for r in cols if r['TABLE_NAME'] == table}
        check(wanted <= actual, '原表或迁移前提缺失，不允许在回补时自动改表或修改其他日期')


def inspect_database(backend, p, req):
    with backend.connect() as conn, conn.cursor() as cur:
        cur.execute('START TRANSACTION READ ONLY')
        original_jobs(cur, p, req)
        schema(cur, p)
        if p.task in ORDERS:
            leases(cur, p)


@contextmanager
def order_file_lock(p):
    if p.task == 'pdd_orders':
        yield
        return
    import msvcrt
    path = old.PROD / 'data/backfill_order_tables.runlock'
    with path.open('a+b') as f:
        if not f.tell():
            f.write(b'0')
            f.flush()
        f.seek(0)
        try:
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            raise Busy('原订单回补工具正在运行') from exc
        yield


def schedule(backend, target, p):
    if backend.guard(target, p.day) is not None:
        raise Busy('原定时或作业守卫未放行，订单每5分钟定时可能没有空档')
    if p.task.startswith('pdd_') and old.busy():
        raise Busy('拼多多生产锁或进程仍在使用')


def order_receipt(req, summary):
    check('errors' in summary and not summary['errors'], '原订单程序有失败项')
    shops = summary.get('shops', summary.get('results', []))
    check(len(shops) == 1, '订单回执店铺数量异常')
    one = shops[0]
    check(one['shop_name'] == req['shop'] and one.get('status') not in ('skipped', 'failed')
          and one['caught_up'] is True, '目标店铺未追平')
    check(old.bj(one['start']) == instant(req['start']) and old.bj(one['end']) == instant(req['end'])
          and old.bj(one['completed_through']) == instant(req['end']), '回执时间与原请求不符')
    if req['task'].startswith(('douyin_', 'kuaishou_')):
        n = one['processed']
    else:
        details = one['results']
        key = 'saved_count' if req['task'] == 'tmall_aftersales' else 'detail_count'
        check(details and all(r['root_shop_name'] == req['shop'] and type(r[key]) is int
                            and r[key] >= 0 for r in details), '分段回执有缺失或涉及其他店铺')
        n = sum(r[key] for r in details)
    check(type(n) is int and n >= 0, '处理量无效')
    return n


def run_order(backend, req, p, folder):
    from collector_center.executor import execute_task
    from scripts.backfill_order_tables import read_summary, classify
    # The native executor takes its original mutex. The service verifies
    # and takes the DB lease. We never acquire, renew or release that lease.
    started = time.time()
    check(started < manual_deadline(), '原单已到期，未启动')
    (folder / 'started').touch(exist_ok=False)
    result = execute_task(p.task, list(p.args))
    if not result.get('run_id') and str(result.get('error', '')).startswith('资源正在被其他任务使用: '):
        return old.wait(req, '原执行器未取得业务锁，本次没有启动')
    log = Path(result['log_path']).resolve()
    check(result['run_id'] and result['status'] == 'success' and result['exit_code'] == 0
          and log.parent == (old.PROD / 'data/logs').resolve() and log.name.startswith(p.task + '-')
          and log.stat().st_mtime >= started - 2, '未找到本次成功作业日志')
    summary = read_summary(log.read_text(encoding='utf-8-sig'))
    check(classify(summary, result['exit_code']) == 'success', '原程序未确认完整处理')
    count = order_receipt(req, summary)
    with backend.connect() as conn, conn.cursor() as cur:
        cur.execute('START TRANSACTION READ ONLY')
        leases(cur, p)
    return dict(ref=req['ref'], status='process_verified', started=True, run_id=result['run_id'],
                processed=count, reason='原作业已追平，处理量不代表净新增数，未上报日台账')


def archive_command(p, output, write):
    check(p.task == HOURLY and p.table in HOUR_TABLES, '只允许已登记的小时归档表')
    script = old.PROD / 'scripts/backfill_pdd_tables.py'
    return [str(old.PYTHON), '-B', '-X', 'utf8', str(script), '--source-root', str(old.ROOT),
            '--project-root', str(old.PROD), *p.args, '--output-dir', str(output),
            *(['--write'] if write else [])]


def archive_receipt(req, manifest, summary, write):
    check(manifest['shop_name'] == req['shop'] and manifest['tables'] == [req['table']]
          and manifest['start'] == manifest['end'] == req['day']
          and manifest['hours'] == [req['hour']] and manifest['write'] is write,
          '原归档店铺、表、日期、小时或写入模式不符')
    rows = summary['tables']
    check(len(rows) == 1, '原程序可能涉及其他推广表')
    r = rows[0]
    check(r['table'] == req['table'] and r['status'] == ('success' if write else 'dry_run')
          and r['sources'] and not r['issues'] and r['missing_slots'] == 0,
          '小时原始来源缺失、覆盖不完整或归档有异常')
    for key in ('candidate_rows', 'would_insert_rows', 'existing_rows', 'inserted_rows'):
        check(type(r[key]) is int and r[key] >= 0, '归档缺少有效的数量证据')
    check(r['candidate_rows'] > 0 and r['candidate_rows'] == r['existing_rows'] + r['would_insert_rows']
          and r['inserted_rows'] == (r['would_insert_rows'] if write else 0),
          '归档候选数量和已存在、待写数量不匹配')
    return r


def archive_once(req, p, output, write):
    check(not output.exists(), '拒绝复用其他批次的归档报告')
    cmd = archive_command(p, output, write)
    check(time.time() < manual_deadline(), '已到截止时间，停止后续归档步骤')
    code = subprocess.call(cmd, cwd=old.PROD, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    check(code == 0, '原小时归档程序未成功结束')
    def read(name):
        return json.loads((output / name).read_text(encoding='utf-8-sig'))
    return archive_receipt(req, read('manifest.json'), read('summary.json'), write)


def hour_count(backend, req, p):
    check(p.table in HOUR_TABLES, '表未登记')
    with backend.connect() as conn, conn.cursor() as cur:
        cur.execute('START TRANSACTION READ ONLY')
        cur.execute(f"""SELECT COUNT(*) n FROM {NEW}.{p.table}
                     WHERE shop_name=%s AND stat_date=%s AND HOUR(stat_time)=%s""",
                    (p.shop, str(p.day), req['hour']))
        return cur.fetchone()['n']


def run_hour(backend, target, req, p, folder):
    from collector_center.executor import mutex_lock
    before = hour_count(backend, req, p)
    preview = archive_once(req, p, folder / 'preview', False)
    check(preview['would_insert_rows'] > 0, '本小时没有可新增的归档业务键，不重复执行')
    schedule(backend, target, p)
    with mutex_lock('pdd') as acquired:
        if not acquired:
            raise Busy('原拼多多锁未取得')
        inspect_database(backend, p, req)
        check(hour_count(backend, req, p) == before, '小时原表已变化，须查原单')
        (folder / 'started').touch(exist_ok=False)
        done = archive_once(req, p, folder / 'write', True)
        check(all(preview[k] == done[k] for k in ('candidate_rows', 'sources', 'would_insert_rows'))
              and hour_count(backend, req, p) == before + done['inserted_rows'],
              '归档与原表增量未吻合')
    return dict(ref=req['ref'], status='archive_verified', started=True,
                inserted=done['inserted_rows'], reason='原小时报告和原表增量一致，未上报日台账')


def local_host():
    return (os.environ.get('COMPUTERNAME') == old.HOST
            and Path(sys.executable).resolve() == old.PYTHON.resolve()
            and sys.flags.isolated and old.PYTHON.is_file())


def environment():
    check(local_host(), '请在 C 机原项目隔离解释器内运行')
    os.chdir(old.PROD)
    os.environ.update(ENV='prod', D_COLLECTOR_CONFIG_DIR=str(old.PROD / 'config'),
                      D_COLLECTOR_DATA_DIR=str(old.PROD / 'data'))
    sys.path.insert(1, str(old.ROOT))
    sys.path.insert(2, str(old.PROD))


def financial_evidence(day):
    """Local history only. No recompute, global outbox flush, or ledger claim."""
    d = date.fromisoformat(day)
    check(str(d) == day and d < datetime.now(old.BJ).date(), '仅核对已结束业务日')
    environment()
    from collector_center.rpa_c_repair_v2 import full_financial_evidence
    evidence = full_financial_evidence(old.ROOT, d)
    return dict(day=day, complete_run_found=isinstance(evidence, dict) and bool(evidence),
                observation_only=True, reason='仅核实原整轮记录，未触发重算或台账上报')


def historical_preview_args(shop, table, day):
    """Build only a preview. No daily production writes or availability updates."""
    d = date.fromisoformat(day)
    check(str(d) == day and d < datetime.now(old.BJ).date() and table in DAILY_ARCHIVES,
          '仅核实已结束业务日的直播或视频原归档')
    valid_shop(shop)
    return ('--source-root', str(old.ROOT), '--project-root', str(old.PROD),
            '--tables', table, '--shop-name', shop, '--start', day, '--end', day)


def refused(req, reason):
    return dict(ref=req.get('ref'), status='needs_agent', reason=reason, started=False,
                confirmed_not_started=True, production_unchanged=True)


def work(req, folder):
    p = plan(req)
    check(p.task not in ORIGINAL_ONLY, ORIGINAL_ONLY.get(p.task))
    from collector_center.availability_repair import Target
    from collector_center.rpa_c_repair_v3 import MachineBackendV3
    backend = MachineBackendV3(p.day, folder / 'guard')
    target = Target(task=p.task, job=p.task, tables=[p.table], shop=p.shop)
    registered(p)
    schedule(backend, target, p)
    inspect_database(backend, p, req)
    if p.task == HOURLY:
        return run_hour(backend, target, req, p, folder)
    with order_file_lock(p):
        schedule(backend, target, p)
        inspect_database(backend, p, req)
        return run_order(backend, req, p, folder)


def attempt_folder(ref, number):
    check(re.fullmatch('[0-9a-f]{32}', ref) and type(number) is int and number >= 0, '编号无效')
    return STATE / (ref if number == 0 else f'{ref}.{number}')


def next_attempt(req):
    """A confirmed resource wait is not a business attempt. Retain each original receipt."""
    number = 0
    while True:
        folder = attempt_folder(req['ref'], number)
        if not folder.exists():
            return folder, number
        result = old.cached(req, folder)
        if not (result.get('status') == 'wait' and result.get('confirmed_not_started') is True
                and result.get('started') is False and result.get('production_unchanged') is True):
            return folder, number
        number += 1


def worker(ref, number):
    environment()
    folder = attempt_folder(ref, number)
    check((STATE / 'manual.active').read_text(encoding='utf8') == ref, '原单未占用本地执行器')
    req = json.loads((folder / 'request.json').read_text(encoding='utf8'))
    check(req['ref'] == ref, '原请求不匹配')
    (folder / 'claimed').touch(exist_ok=False)
    try:
        reply = work(req, folder)
    except Exception as exc:
        if (folder / 'started').exists():
            reply = old.uncertain(req)
        elif isinstance(exc, Busy):
            reply = old.wait(req, str(exc))
        else:
            reply = refused(req, str(exc) if isinstance(exc, Rejected) else '本机检查异常，未启动')
    old.write_result(folder, reply)


def manual_deadline():
    ceiling = time.time() + 90 * 60
    raw = os.environ.get('BACKFILL_NOT_AFTER')
    if raw is None:
        return ceiling
    stamp = datetime.fromisoformat(raw)
    if stamp.utcoffset() is None:
        raise ValueError('missing timezone')
    return min(ceiling, stamp.timestamp())


def execute_local(req):
    """Manual source operator only. This function is never installed as a network verb."""
    mode = inspect_target(req)
    if mode['mode'] != 'local':
        return refused(req if isinstance(req, dict) else {}, mode['reason'])
    if not local_host():
        return refused(req, '仅允许原 C 机项目解释器的本地定向请求')
    folder, number = next_attempt(req)
    if folder.exists():
        return old.cached(req, folder)
    try:
        end = manual_deadline()
    except (ValueError, OSError, OverflowError):
        return refused(req, '原单截止时间无效，未启动')
    if end <= time.time():
        return refused(req, '原单已到期，未启动')
    STATE.mkdir(exist_ok=True)
    active = STATE / 'manual.active'
    try:
        with active.open('x', encoding='utf8') as f:
            f.write(req['ref'])
    except FileExistsError:
        return old.wait(req, '本机有其他定向请求或原单仍待核实')
    try:
        # Check again after acquiring the exclusive claim. Another caller
        # might have completed this same ref between the two tests.
        folder, number = next_attempt(req)
        if folder.exists():
            return old.cached(req, folder)
        folder.mkdir()
        (folder / 'request.json').write_text(json.dumps(req, ensure_ascii=False), encoding='utf8')
        child = subprocess.Popen([str(old.PYTHON), '-I', '-B', '-X', 'utf8',
                                  str(Path(__file__).resolve()), '--worker', req['ref'], str(number)],
                                 env=dict(os.environ, BACKFILL_NOT_AFTER=datetime.fromtimestamp(end, timezone.utc).isoformat()),
                                 cwd=old.PROD, stdin=subprocess.DEVNULL,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        child.wait(timeout=max(0, end - time.time()))
        return old.cached(req, folder)
    except (OSError, subprocess.TimeoutExpired):
        return old.uncertain(req)
    finally:
        # Do not release the manual slot on ambiguous process termination.
        # In particular, never kill any production task on a wrapper timeout.
        reply = old.cached(req, folder)
        if reply.get('status') in ('needs_agent', 'wait', 'archive_verified', 'process_verified'):
            if active.read_text(encoding='utf8') == req['ref']:
                active.unlink()


if __name__ == '__main__':
    if sys.argv[1:2] == ['--worker'] and len(sys.argv) == 4:
        worker(sys.argv[2], int(sys.argv[3]))
    else:
        import argparse
        cli = argparse.ArgumentParser(description='C 机独立手工请求。请求从标准输入读取 JSON。')
        options = cli.add_mutually_exclusive_group(required=True)
        options.add_argument('--inventory', action='store_true')
        options.add_argument('--inspect', action='store_true')
        options.add_argument('--run', action='store_true')
        options.add_argument('--financial-evidence', metavar='YYYY-MM-DD')
        args = cli.parse_args()
        if args.inventory:
            response = inventory()
        elif args.financial_evidence:
            response = financial_evidence(args.financial_evidence)
        else:
            data = json.load(sys.stdin)
            response = execute_local(data) if args.run else inspect_target(data)
        print(json.dumps(response, ensure_ascii=False))
