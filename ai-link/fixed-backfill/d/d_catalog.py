"""D's original collector entries. All paths and flags are receiver-side constants."""
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

HERE = Path(__file__).resolve().parent
ROOT = Path(r'D:\oversea.data.collector')
RPA = Path(r'D:\project\d_project_rpa')
AMAZON = Path(r'C:\Users\admin\Desktop\财分根数据\overseas-local-collector_windows-x64_20261109-amazon-sales-01')
FINANCE = 'd_root_project_mid_db_financialanalysis'
DB = 'd_root_project_voyager_db'
BJ = timezone(timedelta(hours=8))
VN = timezone(timedelta(hours=7))
SELLER = (7495805375576902554, 'WIS.VN')
US = (7495333522684546038, 'WIS US Store')
ADS = (7430661141527101441, 'WIS-越南-欣芝妍-汇量-10251')
SHOP = (1281153270, 'VN')
FAST = (None, None)
ROUTES = {}


def _add(key, table, account, entry, channel=None, period='day', reason=''):
    job = key if ':' in key and not key.endswith(':rpa_D') else 'voyage:' + key
    account_id, account_name = account
    ROUTES[(job, table, str(account_id), account_name)] = dict(
        job_code=job, table=table, account_id=account_id, account_name=account_name,
        key=key, entry=entry, channel=channel, period=period, reason=reason)


def _find(scope):
    return ROUTES[(scope['job_code'], scope['table'], str(scope['account_id']), scope['account_name'])]


def _period(value, kind):
    if kind == 'week':
        if not re.fullmatch(r'[0-9]{4}-W[0-9]{2}', value):
            raise ValueError('week')
        start = date.fromisocalendar(int(value[:4]), int(value[-2:]), 1)
        return start, start + timedelta(days=6)
    if kind == 'month':
        first = date.fromisoformat(value + '-01')
        if first.isoformat()[:-3] != value:
            raise ValueError('month')
        last = (first.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
        return first, last
    day = date.fromisoformat(value)
    if kind != 'day' or day.isoformat() != value:
        raise ValueError('day')
    return day, day


def _stamp(text):
    stamp = datetime.fromisoformat(str(text))
    return stamp.astimezone(BJ) if stamp.tzinfo else stamp.replace(tzinfo=BJ)


def _targets(req, route, now):
    scope = req['scope']
    kind = req['period_type']
    targets = req['cd_targets']
    ids, periods = set(), set()
    today = datetime.fromtimestamp(now, BJ).date()
    if route['period'] != kind or not targets or len(targets) > 90:
        raise ValueError('scope')
    for t in targets:
        if (_find(t) != route or type(t['ledger_id']) != int or t['ledger_id'] < 1
                or t['ledger_id'] in ids or t['business_day'] in periods):
            raise ValueError('member')
        ids.add(t['ledger_id'])
        periods.add(t['business_day'])
        stamp = _stamp(t['baseline_reported'])
        if (stamp.timestamp() > now or (today - stamp.date()).days not in (0, 1)
                or stamp.date().isoformat() != req['automatic_report_day']
                or _period(t['business_day'], kind)[0] > today):
            raise ValueError('expired')
    if not any((t['ledger_id'], t['business_day'], t['baseline_reported']) ==
               (scope['ledger_id'], scope['business_day'], req['baseline_reported']) for t in targets):
        raise ValueError('lead')
    return sorted(periods)


def _register():
    for site, aid, oid, title in (('uk', -7, -5, 'WIS Store'), ('us', -6, -4, 'WIS Official Store')):
        job = f'amazon_{site}_ad_spend' + (':rpa_D' if site == 'us' else '')
        _add(job, f'amazon_{site}_ad_spend_record', (aid, title), 'ziniao_browser_sync')
        _add(f'amazon_{site}_orders', f'amazon_{site}_sales_order_record',
             (oid, f'Amazon {site.upper()} WIS 销售订单记录'), 'ziniao_browser_sync')
        _add(f'amazon-transactions:{site}:15984052864301:dc9331c4bcdb', f'amazon_{site}_transaction_record',
             (-15984052864301, f'亚马逊WIS旗舰店 [{site.upper()}; ziniao:15984052864301]'),
             'amazon_transaction')
    for kind, period in (('weekly', 'week'), ('monthly', 'month')):
        _add('fastmoss_vn_creator_' + kind, f'fastmoss_vn_creator_{kind}_rank_record',
             FAST, f'fastmoss_{kind}_collector', period=period)
    for site, aid in (('vn', -2), ('us', -3)):
        shop = (aid, 'WIS.' + site.upper())
        _add(f'tiktok_{site}_orders', f'tt{site}_wis_shop_order_record',
             (aid, f'TT{site.upper()}-WIS 店铺订单'), 'ziniao_browser_sync')
        for key, table, name in (
            ('creator', 'tiktok_shop_creator_order_detail_daily', 'sync_tiktok_creator_orders_financial'),
            ('affiliate', 'tiktok_shop_affiliate_partner_order_detail', 'tiktok_affiliate_creator_desktop_job')):
            _add('five_rpa:tiktok_' + key, table, shop, name,
                 'vn_desktop' if site == 'vn' else None)
    for index, name in enumerate(('WIS', '赫系', 'MVE', 'IRY', 'KONO'), 101):
        _add('five_rpa:xhs_orders', 'xhs_merchant_order_detail', (-index, name),
             '', reason='原五链路小红书任务已停用，不自动恢复')
    _add('tiktok_us_account_daily_spend', 'ttus_wis_tiktok_ads_account_daily_spend_record',
         (7664851042261270549, '海外部KONO-TT-新户1'), 'ziniao_browser_sync')
    for key, column in (
            ('account_daily_spend', 'account_daily_spend'),
            ('gmv_max_account_daily', 'gmv_max_account_daily'),
            ('product_gmv_max_campaign', 'product_gmv_max_campaign'),
            ('live_gmv_max_campaign', 'live_gmv_max_campaign'),
            ('gmv_max_account_creative', 'account_creative'),
            ('live_video_detail', 'live_room_creative')):
        _add('tiktok_vn_' + key, f'ttvn_wis_tiktok_ads_{column}_record', ADS,
             'tiktok_live_video_detail_collector' if key == 'live_video_detail' else 'ziniao_browser_sync',
             None if key == 'account_daily_spend' else 'ads_desktop')
    for name, program in (('audience_profile', 'tiktok_live_audience_collector'),
                          ('product_performance', 'tiktok_live_product_collector'),
                          ('key_metrics', 'scripts.d_live_backfill'), ('traffic_source', 'scripts.d_live_backfill'),
                          ('5min_trend', 'scripts.d_live_backfill')):
        _add('tiktok_vn_live_dashboard_' + name, f'ttvn_wis_tiktok_shop_live_dashboard_{name}_record',
             SELLER, program, 'vn_background' if program.startswith('scripts.') else None)
    _add('tiktok_us_target_invitation', 'ttus_wis_target_invitation_detail_record',
         US, 'scripts.d_invitation_backfill', 'us_background')
    _add('tiktok_us_sample_progress', 'ttus_wis_sample_progress_record', US, 'tiktok_sample_progress_daily_collector')
    _add('tiktok_us_creator_chat', 'ttus_wis_creator_chat_message_record', US, 'tiktok_creator_chat_daily_collector')
    _add('tiktok_vn_finance_transactions', 'ttvn_wis_tiktok_finance_transaction_order_detail_record',
         SELLER, 'tiktok_vn_finance_transactions_collector', 'vn_desktop')
    _add('temu_product_sales_management', 'temu_product_sales_management_detail_record',
         (-8, 'WIS US'), 'temu_product_sales_daily_collector', reason='Temu 仅同会话审批后执行，历史日仅核实原档')
    _add('shopee_vn_ad_spend', 'shopee_vn_ad_spend_record', SHOP, 'shopee_ad_backfill')
    _add('shopee_vn_sales_orders', 'shopee_vn_sales_order_record', SHOP, 'shopee_open_api', 'shopee_desktop')
    _add('shopee_vn_affiliate_orders', 'shopee_vn_affiliate_order_daily_record', SHOP,
         'shopee_affiliate_backfill', 'shopee_desktop')
    _add('shopee_vn_return_refund', 'shopee_vn_return_refund_detail_record', SHOP,
         'shopee_return_rolling_collector', 'shopee_desktop')
    _add('shopee_vn_order_settlement', 'shopee_vn_order_settlement_record', SHOP,
         'shopee_settlement_rolling_collector', 'shopee_desktop')


_register()


def inventory():
    return dict(routes=[dict(job_code=r['job_code'], table=r['table'], account_name=r['account_name'],
                             period_type=r['period'], entry=r['entry'],
                             mode='agent' if r['reason'] else 'direct',
                             reason=r['reason'] or '按原授权范围核实业务日、通道、原锁和回执')
                        for r in ROUTES.values()])


def _zone(name):
    try:
        return ZoneInfo(name)
    except ZoneInfoNotFoundError:
        filename = ROOT/'.venv/Lib/site-packages/tzdata/zoneinfo'/name
        if not filename.is_file():
            raise ValueError('no local tzdata')
        with filename.open('rb') as f:
            return ZoneInfo.from_file(f,key=name)


def _local(now, route):
    us = ('_us_' in route['key'] or route['account_name'] == 'WIS.US' or ':us:' in route['key'])
    if us:
        # Windows receiver may not ship the IANA tzdata package. Never guess
        # today's business date when DST changes, use the project's timezone.
        return datetime.fromtimestamp(now, _zone('America/Los_Angeles'))
    if 'amazon_uk_' in route['key'] or ':uk:' in route['key']:
        return datetime.fromtimestamp(now, _zone('Europe/London'))
    return datetime.fromtimestamp(now, BJ if route['key'].startswith('temu_') else VN)


def _validate_batch(req, route, days):
    batches = [k for k in ('d_batch', 'shopee_batch', 'range_batch', 'paired_batch') if req.get(k)]
    if not batches:
        if len(days) != 1:
            raise ValueError('batch missing')
        return days[0], days[0]
    if len(batches) != 1 or req['period_type'] != 'day' or req.get('paired_batch'):
        raise ValueError('batch type')
    b = req[batches[0]]
    start = date.fromisoformat(b['start'])
    end = date.fromisoformat(b['end'])
    if start.isoformat() != b['start'] or end.isoformat() != b['end'] or not b['start'] <= days[0] <= days[-1] <= b['end']:
        raise ValueError('date interval')
    members = b['members']
    ids = {t['ledger_id'] for t in req['cd_targets']}
    if not isinstance(members, dict) or len(members) != len(ids):
        raise ValueError('members')
    if req.get('range_batch'):
        if (b.get('verify_existing') or set(members) != set(days)
                or any(members[t['business_day']]['ledger'] != t['ledger_id'] for t in req['cd_targets'])):
            raise ValueError('range')
        # These D routes have single-date CLI and no proven shared export.
        raise ValueError('multi-day range not isolated')
    if set(members.values()) != ids:
        raise ValueError('membership')
    if req.get('shopee_batch'):
        if (route['key'] not in ('shopee_vn_return_refund', 'shopee_vn_order_settlement', 'shopee_vn_affiliate_orders')
                or (end - start).days != 29):
            raise ValueError('rolling')
    else:
        if b['route'] != route['job_code'] or days[0] != b['start'] or days[-1] != b['end']:
            raise ValueError('route')
        if route['key'].startswith('five_rpa:'):
            if b['rolling'] is not True or (end - start).days >= 90:
                raise ValueError('partner')
        elif (route['key'] not in ('tiktok_us_creator_chat', 'tiktok_vn_finance_transactions')
              or b.get('rolling') or (end - start).days + 1 != len(days)
              or len(days) > (30 if route['key']=='tiktok_us_creator_chat' else 90)):
            raise ValueError('range')
    return b['start'], b['end']


def _plan(req, now):
    r = _find(req['scope'])
    if r['reason'] and r['key']!='temu_product_sales_management':
        return 'agent', r['reason'], {}
    days = _targets(req, r, now)
    start, end = _validate_batch(req, r, days)
    key, entry = r['key'], r['entry']
    mode = req.get('d_collection')
    local = _local(now, r)
    today = local.date()
    main_day = date.fromisoformat(end) if r['period']=='day' else None
    if key == 'temu_product_sales_management':
        if main_day != today:
            return 'agent', 'Temu 历史快照只能核实原档，不启动当日采集', {}
        return 'agent', 'Temu 原单需同会话登录核实及原始单行审批，沿原审批通道执行', {}
    if req.get('d_archive_only') or mode == 'shopee_archive':
        if (key not in ('shopee_vn_return_refund', 'shopee_vn_affiliate_orders') or len(days) != 1
                or mode != 'shopee_archive' or req.get('d_archive_only') is not True
                or req.get('shopee_batch')):
            raise ValueError('archive')
        return 'agent', '仅限原归档核验，须先逐行核实原文件及业务键，禁止启动浏览器', {}
    if mode:
        if mode != r['channel'] or req.get('d_exclusive'):
            raise ValueError('channel')
    elif req.get('d_exclusive') is not True:
        return 'wait', '未取得本单原桌面或独占资源', {}
    if r['channel'] in ('us_background','vn_background') and mode != r['channel']:
        return 'agent', '限定后台独立入口，未取得原后台通道，不改用前台', {}
    if r['period'] != 'day':
        if _period(start, r['period'])[1] >= today:
            return 'wait', '仅能采集已结束的完整榜期', {}
        args = ['run-once','--issue',start.replace('-W','-')]
    elif main_day > today:
        return 'wait', '来源当地业务日尚未开始', {}
    elif entry=='amazon_transaction':
        if main_day >= today:
            return 'wait', '交易报表只采已结束的当地业务日', {}
        args = []
    elif key.startswith('five_rpa:'):
        if (today-date.fromisoformat(start)).days >= 90:
            return 'agent', '原平台窗口不覆盖该日期，需核实历史归档', {}
        if key.endswith('affiliate') and not req.get('d_batch'):
            return 'agent', '服务商仅支持原窗口采集，未获整批范围', {}
        if r['account_name']=='WIS.US' and key.endswith('creator') and (
            main_day >= today or ((today-main_day).days == 1 and local.hour < 4)):
            return 'wait', '美区达人订单须等当地次日04时', {}
        args = [entry, '--browser-batch-root',str(ROOT),'--shop',r['account_name']]
        if not req.get('d_batch'):
            args += ['--date',start]
    elif entry.startswith('scripts.'):
        if entry=='scripts.d_invitation_backfill' and main_day != today:
            return 'agent', '美区邀约不可用当前快照补历史日期，仅核实原档', {}
        if entry=='scripts.d_live_backfill' and main_day >= today:
            return 'wait', '直播单日入口只采集已结束的当地业务日', {}
        args = ['--ref', req['ref'], '--ledger-id', str(req['scope']['ledger_id']),
                '--job-code',r['job_code'],'--business-day', start]
    elif key == 'tiktok_us_sample_progress':
        if main_day == today:
            return 'agent', '当日样品进度原程序会清除过期明细，仅允许已结束日保护性回放', {}
        args = ['--replay-date',start]
    elif entry=='shopee_open_api':
        args = ['sync','--date',start,'--routes','shopee_vn_sales_orders']
    elif entry=='shopee_ad_backfill':
        if not (HERE/'shopee_ad_backfill.py').is_file():
            return 'agent', 'write_mode_conflict 缺少广告增量入口，禁止使用原删除重插入口', {}
        args = ['--date',start]
    elif entry=='ziniao_browser_sync':
        args = ['--date', start,'--routes', key.removesuffix(':rpa_D')]
        if key in ('tiktok_vn_account_daily_spend','tiktok_vn_gmv_max_account_daily',
                   'tiktok_vn_live_gmv_max_campaign','tiktok_vn_gmv_max_account_creative'):
            args += ['--owned-vn-ads-tab']
    elif req.get('shopee_batch'):
        if main_day >= today:
            return 'wait', '滚动报表仅能选择已结束的越南业务日', {}
        if key == 'shopee_vn_order_settlement':
            if main_day != today-timedelta(days=1):
                return 'agent', '结算原窗口已变化，仅查原归档', {}
            args = []
        else:
            if key == 'shopee_vn_affiliate_orders':
                entry = 'shopee_affiliate_rolling_collector'
            args = ['--today',(main_day+timedelta(days=1)).isoformat()]
    elif key in ('shopee_vn_order_settlement', 'shopee_vn_return_refund'):
        return 'agent', '单日不可扩大到滚动30天，核实原归档与账期', {}
    else:
        args = ['--start-date',start,'--end-date',end]
        if key == 'tiktok_vn_live_video_detail':
            args += ['--owned-vn-ads-tab','--retries','0']
    return 'direct', '本机原入口已匹配', dict(route=r, entry=entry, args=args,
                                        start=start, end=end, days=days, channel=mode)


def inspect_target(req):
    try:
        if 'cd_targets' not in req:
            # Catalog probes do not carry a live dispatch reservation.
            s = req['scope']
            route = _find(s)
            ts = datetime.now(BJ).replace(tzinfo=None,microsecond=0)
            req = dict(req, ref='0'*32, automatic_report_day=str(ts.date()),
                       cd_targets=[dict(s,baseline_reported=str(ts))],baseline_reported=str(ts))
            if not req.get('d_exclusive') and not req.get('d_collection'):
                req.update(d_collection=route['channel'], d_exclusive=not route['channel'])
        mode, reason, p = _plan(req, time.time())
        return dict(mode=mode, reason=reason, entry=p.get('entry', ''))
    except (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError):
        return dict(mode='agent', reason='未确认原入口、账号、批次、时区或执行通道，需核实', entry='')


class Hold(Exception):
    """No safe start now, e.g. original scheduled job active."""


class Review(Exception):
    """Cannot prove permission for this request with the current route."""


class Uncertain(Exception):
    """The original entry reported activity. Never dispatch a second job."""


def _reservation(req, rows):
    s = req['scope']
    if len(rows) != 1:
        return False
    job = rows[0]
    start, end = _period(s['business_day'], req['period_type'])
    spec = {'period_type': req['period_type']}
    if req['period_type'] == 'week':
        spec.update(ledger_period=s['business_day'], rolling_start=start.isoformat(), rolling_end=end.isoformat())
    elif batch := (req.get('d_batch') or req.get('shopee_batch') or req.get('range_batch')):
        spec.update(rolling_start=batch['start'], rolling_end=batch['end'])
    return (job['id'] == req['ref'] and job['state'] == 'AUTO_HELD' and job['active'] == 1
            and job['source_type'] == req['source'] == 'rpa_D' and job['job_code'] == s['job_code']
            and job['table_name'] == s['table'] and str(job['period']) == str(start)
            and job['account_id'] == (s['account_id'] if s['account_id'] is not None else -s['ledger_id'])
            and job['account_name'] == (s['account_name'] or '')
            and job['shop_code'] == str(s['account_id'] or '')
            and job['message'] == '已安排执行，等待生产启动证据'
            and job['started_at'] is None and job['worker_id'] is None
            and json.loads(job['native_spec']) == spec)


_OCCUPANCY_SCOPE = ('source','ref','scope','period_type','cd_targets','d_batch','range_batch',
                    'shopee_batch','paired_batch','d_collection','d_exclusive','baseline_reported')


def _scope_hash(req):
    packed = json.dumps({k:req.get(k) for k in _OCCUPANCY_SCOPE}, ensure_ascii=False,
                        separators=(',',':'),sort_keys=True,allow_nan=False)
    return hashlib.sha256(packed.encode('utf8')).hexdigest()


def _unique_object(items):
    parsed = dict(items)
    if len(parsed) != len(items):
        raise ValueError('duplicate key')
    return parsed


def _controller_held(conn, req):
    """Only the live controller can answer for this exact D dispatch. No retries or cache."""
    from sqlalchemy import text
    if (os.environ.get('COMPUTERNAME')!='DESKTOP-EEOIIBE' or req['source']!='rpa_D'
            or req['cd_direct']!='cd-fixed-2' or req['phase']!='execute' or req['phase_contract']!=3
            or not re.fullmatch('[a-f0-9]{32}',req['ref']) or req.get('cd_exception')
            or req.get('previous') or req.get('temu_owner') or req['task_deadline']<=time.time()):
        return False
    ident = conn.execute(text("""SELECT LEFT(SHA2(@@server_uuid,256),16) AS instance,
                                CURRENT_USER() AS db_account""")).mappings().one()
    if ident['instance']!='67faaf47983720a5' or ident['db_account']!='fandow_voyager@%':
        return False
    payload = dict(ref=req['ref'],nonce=uuid4().hex,scope_hash=_scope_hash(req),instance=ident['instance'])
    client = http.client.HTTPSConnection('127.0.0.1',18834,timeout=12)
    client.set_tunnel('laptop-p1k1lsa6.tail909826.ts.net',9443)
    try:
        client.request('POST','/d/held',body=json.dumps(payload,separators=(',',':')).encode('ascii'),
                       headers={'Content-Type':'application/json','Cache-Control':'no-store'})
        response = client.getresponse()
        if response.status!=200:
            return False
        raw = response.read(2049)
        if len(raw)>2048:
            return False
        data = json.loads(raw.decode('utf8'),object_pairs_hook=_unique_object)
        return (isinstance(data,dict) and data.get('held') is True and data==dict(payload,held=True)
                and time.time()<req['task_deadline'])
    finally:
        client.close()


def _check_occupancy(conn, req):
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError
    s = req['scope']
    try:
        jobs = conn.execute(text("""SELECT id,source_type,job_code,table_name,account_id,account_name,
            shop_code,period,state,active,worker_id,started_at,native_spec,message
            FROM d_root_project_task_db.availability_backfill_job WHERE active=1
            AND (id=:ref OR (source_type='rpa_D' AND (table_name=:tbl OR job_code=:job)))"""),
            dict(ref=req['ref'], tbl=s['table'], job=s['job_code']))
    except DBAPIError as error:
        # Only the driver's numeric MySQL permission error on this SELECT.
        # Missing rows, conflicts and ledger failures never use the controller.
        orig = error.orig
        args = getattr(orig,'args',())
        code = getattr(orig,'errno',args[0] if args else None)
        if (conn.dialect.name=='mysql' and type(code) is int and code==1142
                and not error.connection_invalidated):
            return _controller_held(conn,req)
        return False
    return _reservation(req,jobs.mappings().all())


def _ledger(conn, req, before):
    from sqlalchemy import text
    s = req['scope']
    if before:
        try:
            held = _check_occupancy(conn,req)
        except Exception:
            held = False
        if not held:
            raise Hold('原单预留或任务占用未核实，不启动采集')
    targets = {t['ledger_id']:t for t in req['cd_targets']}
    params = dict(tbl=s['table'], job=s['job_code'], account=s['account_id'], name=s['account_name'],
                  kind=req['period_type'])
    params.update({'a'+str(i):t['business_day'] for i,t in enumerate(targets.values())})
    periods = ','.join(':a'+str(i) for i in range(len(targets)))
    rows = conn.execute(text(f"""SELECT id,period,state,rows_count,reported_at FROM
        d_root_project_task_db.data_availability_status WHERE source_type='rpa_D'
        AND table_name=:tbl AND job_code=:job AND account_id <=> :account AND account_name <=> :name
        AND period_type=:kind AND period IN ({periods})"""), params).mappings().all()
    if len(rows)!=len(targets) or {row['id'] for row in rows} != set(targets):
        raise Hold('台账身份或条数发生变化')
    for row in rows:
        target = targets[row['id']]
        stamp = _stamp(target['baseline_reported'])
        if str(row['period'])!=target['business_day']:
            raise Hold('台账日期不符')
        if before and (row['state']!='UNKNOWN' or _stamp(row['reported_at'])!=stamp):
            raise Hold('台账已更新，避免重复采集')
        if not before and _stamp(row['reported_at'])<=stamp:
            raise ValueError('no fresh result')
    return [dict(row) for row in rows]


def _live_event(req, r, cursor, row, expected_scope):
    """Only a fresh, single-ref publish by scripts.d_live_backfill can complete this launch."""
    import sqlite3
    from contextlib import closing

    def require(ok):
        if not ok:
            raise ValueError('unverified LIVE receipt')

    def parse(raw):
        return json.loads(raw, object_pairs_hook=_unique_object)

    def same(a, b):
        # Python considers true and 1 equal. A malformed success flag is not evidence.
        return json.dumps(a, sort_keys=True, allow_nan=False)==json.dumps(b, sort_keys=True, allow_nan=False)

    ref = req['ref']
    target, = req['cd_targets']
    ledger, day = target['ledger_id'], target['business_day']
    start, end = cursor['started'], cursor['ended']
    require(re.fullmatch('[0-9a-f]{32}', ref) and req['source']=='rpa_D' and req['period_type']=='day'
            and target==dict(req['scope'], baseline_reported=req['baseline_reported'])
            and _find(target)==r and (row['id'],row['period'])==(ledger,day)
            and start < end <= req['task_deadline'] and cursor['pid'] > 0
            and type(cursor['code']) is int and cursor['code']==0)

    def checked(path, lo=start, hi=end):
        info = path.stat()
        require(path.resolve(strict=True)==path and path.is_file() and info.st_nlink==1
                and lo <= info.st_mtime <= hi)
        return path

    def read(path, lo=start, hi=end):
        return parse(checked(path,lo,hi).read_bytes())

    launch = HERE/'d-receipts'/ref
    claim_file = HERE.parent/'cd-receipts'/ref/'claim.json'
    claim = read(claim_file,start-5400,start)
    require(claim['scope']==req['scope'] and claim['targets']==[target]
            and claim['deadline']==req['task_deadline'] and claim['started'] <= claim_file.stat().st_mtime
            and 0 < claim['deadline']-claim['started'] <= 5400)
    require(read(launch/'started.json')==dict(ref=ref, at=start, pid=cursor['pid'], cursor=cursor['seq'],
            entry=r['entry'], deadline=req['task_deadline'], targets=[target]))
    require(same(read(launch/'exit.json',end,end+1), dict(code=0,at=end)))

    base = ROOT/'var/d_live_exclusive_backfill'
    key = hashlib.sha256(f"{r['table']}:{r['account_id']}:{day}:{r['job_code']}".encode()).hexdigest()
    token = hashlib.sha256(ref.encode()).hexdigest()
    folder = base/key/token
    require(read(base/'refs'/(token+'.json'))==dict(scope=key,ledger_id=ledger))
    request = read(folder/'request.json')
    require(request['directory']==str(folder) and request['route']==r['key'] and request['ledger']==ledger
            and request['day']==day and _stamp(request['reported_at'])==_stamp(target['baseline_reported'])
            and 'archive' not in request and not (folder/'worker_failure.json').exists())
    count = row['rows_count']
    require(type(count) is int and count >= 0 and row['state']==('READY' if count else 'EMPTY'))
    status = 'completed' if count else 'empty'
    result = dict(status=status, started=True, terminal=True, reason='original_ledger_verified', rows_count=count)
    reported = _stamp(row['reported_at']).timestamp()
    require(same(read(folder/'result.json',reported), dict(ledger_id=ledger,result=result))
            and read(folder.parent/'latest.json',reported)==dict(ref=token,ledger_id=ledger,status=status)
            and same(read(launch/'launcher.log',reported), dict(ref=ref,**result)))

    journal = checked(folder/'availability.sqlite3',reported)
    require(list(folder.glob('availability.sqlite3*'))==[journal])
    with closing(sqlite3.connect(journal.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        db.row_factory = sqlite3.Row
        event, = db.execute('SELECT * FROM events LIMIT 2')
    created = datetime.fromisoformat(event['created_at'])
    require(created.tzinfo is not None and start <= created.timestamp() <= reported <= end
            and event['seq']==1 and type(event['pid']) is int and event['pid']>0
            and event['status']=='sent' and event['outcome']=='success' and event['error'] is None
            and parse(event['identity'])==[r['key'],r['table'],day,r['account_id']]
            and same(parse(event['scope']),expected_scope))

    manifest = read(folder/'capture.json',start,created.timestamp())
    files = manifest['files']
    require(manifest['route']==r['key'] and manifest['day']==day and bool(files)==bool(count)
            and files==[f'complete_{i}.json' for i in range(len(files))]
            and set(folder.glob('complete_*.json'))=={folder/name for name in files})
    history = list(folder.glob('history_*.json'))
    require(history and all(re.fullmatch(r'history_\d{4}-\d\d-\d\d_\d{4}-\d\d-\d\d_\d+\.json',p.name)
                            for p in history))
    sources = [folder/'capture.json', *(folder/name for name in files), *history]
    hashes = {}
    for path in sources:
        with checked(path,start,created.timestamp()).open('rb') as stream:
            hashes[str(path)] = hashlib.file_digest(stream,'sha256').hexdigest()
    proof = parse(event['proof'])
    require(same(proof, dict(confirmed=True, empty=count==0, status='IMPORTED' if count else 'NO_DATA',
                             expected_counts={day:count}, files=hashes)))
    return dict(event)


def _events(req, r, after):
    import sqlite3
    from contextlib import closing
    path = ROOT/'var/data_availability/journal.sqlite3'
    key = r['key'].removesuffix(':rpa_D').removeprefix('five_rpa:')
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True,timeout=6)) as db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        live = r['entry']=='scripts.d_live_backfill'
        if after is None or live:
            if db.execute("SELECT 1 FROM events WHERE status='pending' LIMIT 1").fetchone():
                raise Hold('原回执仍待发送，避免夹带其他单')
            unfinished = db.execute("SELECT identity FROM events WHERE status='started'").fetchall()
            if any(json.loads(e['identity'])[1] == r['table'] for e in unfinished):
                raise Hold('同表采集仍有未结束记录')
            high = db.execute("SELECT coalesce(max(seq),0) FROM events").fetchone()[0]
            if after is None:
                return high
            if high < after['seq']:
                raise ValueError('global journal changed')
        matches = {}
        days = {t['business_day'] for t in req['cd_targets']}
        for event in db.execute("SELECT * FROM events WHERE seq>? ORDER BY seq", (after['seq'],)):
            ident = json.loads(event['identity'])
            if ident[1] != r['table'] or ident[2] not in days or str(ident[3]) != str(r['account_id']):
                continue
            if live:
                raise ValueError('competing global LIVE event')
            day = ident[2]
            created = datetime.fromisoformat(event['created_at'])
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            if (ident[0] != key or day in matches or event['status'] != 'sent'
                    or not event['pid'] or created.timestamp() < int(after['started'])
                    or created.timestamp() > after['ended']+1):
                raise ValueError('uncertain source event')
            matches[day] = dict(event)
        if live:
            return None  # LIVE writes only to its private journal.
        if set(matches) != days or len({e['pid'] for e in matches.values()}) != 1:
            raise ValueError('incomplete or mixed source events')
        return matches


def _read_database(req, cursor):
    # Production engines are imported only in a fixed, isolated Python process.
    sys.path.insert(0,str(ROOT))
    from service.data_availability import task_engine, count_rows, business_read_engine
    from service.availability_routes import routes, scope
    from sqlalchemy import text
    r = _find(req['scope'])
    key = r['key'].removesuffix(':rpa_D')
    five = key.startswith('five_rpa:')
    if not five and r['entry']!='amazon_transaction':
        native = routes()[key]
        if (native.table != r['table'] or native.account_id != r['account_id']
                or native.account_name != r['account_name'] or native.period_type != r['period']
                or native.job_code != r['job_code']):
            raise Review('原项目账号或表的注册范围已变化')
    with task_engine().connect() as conn:
        conn.execute(text('START TRANSACTION READ ONLY'))
        rows = _ledger(conn, req, cursor is None)
    if r['entry']=='amazon_transaction':
        return dict(cursor=0) if cursor is None else dict(rows=rows)
    events = _events(req,r,cursor)
    if cursor is None:
        return dict(cursor=events)
    if r['entry']=='scripts.d_live_backfill':
        row, = rows
        day = row['period']
        events = {day: _live_event(req,r,cursor,row,scope(native,day))}
    with business_read_engine().connect() as conn:
        conn.execute(text('START TRANSACTION READ ONLY'))
        for row in rows:
            day = row['period']
            event = events[day]
            outcome = event['outcome']
            row.update(seq=event['seq'],success=outcome=='success')
            if not row['success']:
                continue
            proof = json.loads(event['proof'] or '{}')
            if not proof.get('confirmed'):
                raise ValueError('missing confirmation')
            evaluated = proof.get('evaluated_status') or {}
            if evaluated and (evaluated.get('state') != row['state']
                              or evaluated.get('rows_count') != row['rows_count']):
                raise ValueError('source evaluation differs')
            if row['state']=='EMPTY' and not (proof.get('empty') is True or evaluated.get('state')=='EMPTY'):
                raise ValueError('no explicit empty confirmation')
            if five:
                row.update(_partner_count(r, day, proof, conn))
            else:
                keys = (proof.get('period_keys') or {}).get(day, ())
                if key=='shopee_vn_ad_spend' and (row['state']!='READY' or row['rows_count']!=1
                        or (proof.get('expected_counts') or {}).get(day)!=1):
                    raise ValueError('advertisement requires exactly one store summary')
                if native.date_column=='@report_keys' and not keys and row['rows_count']:
                    raise ValueError('missing row keys')
                row.update(actual=count_rows(scope(native, day), keys, connection=conn),
                           date_column=native.date_column)
    return dict(rows=rows)


def _read(req, cursor=None):
    result = subprocess.run([str(ROOT/'.venv/Scripts/python.exe'),'-I','-B','-X','utf8',
                             str(Path(__file__).resolve()),'--read'], cwd=ROOT, input=json.dumps([req,cursor]),
                            capture_output=True, check=True, text=True, encoding='utf8',timeout=30)
    data = json.loads(result.stdout.splitlines()[-1])
    if data.get('hold'):
        raise Hold(data['hold'])
    if data.get('review'):
        raise Review(data['review'])
    return data


def _partner_count(r, day, proof, conn):
    # Same effective day, shop and shop ID as five_rpa/tiktok_availability.
    from sqlalchemy import text
    if not proof.get('confirmed') or not proof.get('evaluated_status'):
        raise ValueError('unconfirmed partner report')
    shop = r['account_name']
    shop_id = SELLER[0] if shop=='WIS.VN' else US[0]
    field = 'order_local_date' if r['key'].endswith('creator') else 'time_created'
    counts = conn.execute(text(f"""SELECT DATE(time_created), COUNT(*) FROM {DB}.{r['table']}
                  WHERE shop_name=:shop AND shop_id=:sid AND {field}>=:start AND {field}<:end
                  GROUP BY DATE(time_created)"""),
                  dict(shop=shop,sid=str(shop_id),start=day,end=str(date.fromisoformat(day)+timedelta(days=1)))).all()
    n = sum(v for _,v in counts)
    verdict = proof['evaluated_status']
    if verdict.get('state') not in ('READY','EMPTY') or verdict.get('rows_count') != n:
        raise ValueError('source mismatch')
    return dict(actual=n,date_column='time_created',accounting_days=[str(d) for d,_ in counts])


def _command(req, plan, cutoff, check=False):
    five = plan['route']['key'].startswith('five_rpa:')
    working = RPA if five else ROOT
    args = [str(working/'.venv/Scripts/python.exe'), '-B','-X','utf8']
    entry = plan['entry']
    if entry=='amazon_transaction':
        return AMAZON, [str(AMAZON/'.venv/Scripts/python.exe'),'-I','-B','-X','utf8',
                        str(Path(__file__).resolve()),'--transaction']
    if entry=='shopee_ad_backfill':
        # Production modules come from the project. The only permitted ad
        # script is bundled with this adapter on the receiver.
        wrapper = ('import runpy,sys;sys.path.insert(0,' + repr(str(ROOT)) +
                   ');runpy.run_path(' + repr(str(HERE/'shopee_ad_backfill.py')) + ',run_name="__main__")')
        args = [args[0],'-I','-B','-X','utf8','-c',wrapper]
    elif five:
        launcher = (ROOT/'scripts/tiktok_vn_partner_launcher.py'
                    if plan['route']['account_name']=='WIS.VN' else RPA/'deployment/run_job.py')
        args += [str(launcher)]
    elif entry.startswith('scripts.'):
        args += ['-m',entry]
    else:
        args += [str(ROOT/(entry+'.py'))]
    args += plan['args']
    if entry.startswith('scripts.'):
        args += ['--not-after',datetime.fromtimestamp(cutoff, BJ).isoformat(timespec='seconds')]
    if check:
        if not entry.startswith('scripts.'):
            raise ValueError('no preflight')
        args += ['--check']
    return working, args


def _schedule(plan):
    # Task arguments are used only to match locally registered files. Nothing
    # from argv, task definitions or external requests is evaluated as code.
    import base64
    code = r"""
$ErrorActionPreference='Stop'
$entry=[regex]::Escape($env:CD_FIXED_FILE)
$pattern='^(Overseas|AmazonTransactionsDaily19|RPA-(tiktok_affiliate_creator_desktop_job|sync_tiktok_creator_orders_financial))'
$ts=@(Get-ScheduledTask|Where-Object {$_.State -ne 'Disabled' -and $_.TaskName -match $pattern})
if(!$ts.Count){throw 'cannot establish scheduling'}
$match=@($ts|Where-Object {$_.TaskName -match $entry -or $_.Actions.Arguments -match $entry})
if($env:CD_FIXED_DESKTOP -eq '1'){
    $match=@($ts|Where-Object {$_.TaskName -notmatch '^Overseas(TiktokVnLive|TiktokTargetInvitation)'})
}
$jobs=@($match|Get-ScheduledTaskInfo|Where-Object {$_.NextRunTime -and $_.NextRunTime.Year -gt 2000}|Sort-Object NextRunTime)
$next=if($jobs.Count){($jobs[0].NextRunTime-(Get-Date)).TotalSeconds}else{$null}
$running=@(Get-CimInstance Win32_Process|Where-Object {$_.Name -match '^pythonw?\.exe$' -and $_.CommandLine -match $entry})
@{busy=[bool]($running.Count -or @($match|Where-Object {$_.State -in 'Running','Queued'}).Count);next=$next}|ConvertTo-Json -Compress
"""
    match = plan['entry']
    if match=='amazon_transaction':
        match='amazon_daily_scheduler'
    if match.startswith('scripts.'):
        if plan['channel']=='us_background':
            match = 'tiktok_target_invitation_daily_collector'
        else:
            match = {'key_metrics':'tiktok_live_dashboard_collector','5min_trend':'tiktok_live_trend_collector',
                     'traffic_source':'tiktok_live_traffic_collector'}[
                         plan['route']['key'].removeprefix('tiktok_vn_live_dashboard_')]
    cmd = [r'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe',
           '-NonInteractive','-NoProfile','-EncodedCommand',base64.b64encode(code.encode('utf-16-le')).decode()]
    desktop = plan['channel'] not in ('us_background','vn_background')
    proc = subprocess.run(cmd,env=dict(os.environ,CD_FIXED_FILE=match,CD_FIXED_DESKTOP=str(int(desktop))),
                          capture_output=True,timeout=25,
                          check=True,text=True,encoding='utf8',errors='replace')
    return json.loads(proc.stdout)


def _busy(plan):
    import cd_adapter
    channel = plan['channel']
    if channel not in ('vn_background','us_background') and cd_adapter.locked('OverseasLocalCollectorRun'):
        raise Hold('原桌面锁被占用，未启动')
    store = {'vn_background':'27186039876916', 'vn_desktop':'27186039876916',
             'ads_desktop':'27852300037196'}.get(channel)
    if store and cd_adapter.locked('OverseasZiniaoStore.'+store):
        raise Hold('原店铺档案正在使用')


def _window(req, plan):
    info = _schedule(plan)
    if info['busy']:
        raise Hold('同入口原任务在途或排队')
    now = time.time()
    expiry = req['task_deadline']
    if info['next'] is not None:
        expiry = min(expiry, now + float(info['next']))
    if plan['entry'].startswith('scripts.'):
        expiry = min(expiry, (datetime.fromtimestamp(now,BJ)+timedelta(days=1)).replace(
            hour=0,minute=0,second=0,microsecond=0).timestamp())
        local = _local(now,plan['route'])
        expiry = min(expiry,(local+timedelta(days=1)).replace(
            hour=0,minute=0,second=0,microsecond=0).timestamp())
    if expiry-now < (60 if plan['entry'].startswith('scripts.') else 360):
        raise Hold('本轮截止或下次同入口任务临近，无法安全启动')
    return expiry


def _preflight(req, plan, cutoff):
    if not plan['entry'].startswith('scripts.'):
        return
    work,args = _command(req,plan,cutoff,check=True)
    result = subprocess.run(args,cwd=work,stdin=subprocess.DEVNULL,capture_output=True,text=True,
                            encoding='utf8',errors='replace',timeout=max(1,cutoff-time.time()))
    report = json.loads(result.stdout.strip().splitlines()[-1])
    if report.get('ref') != req['ref'] or report.get('started') is not False:
        raise Uncertain('uncertain preflight')
    if report.get('status')=='wait' and result.returncode==75:
        if report.get('reason') in ('original_live_page_preflight_unconfirmed',
                                     'original_us_profile_not_running','original_us_cdp_listener_not_verified'):
            raise Review('原后台档案、页面或调试连接需核实')
        raise Hold('原生入口核实定时或档案冲突')
    if (result.returncode or report.get('status')!='ready' or report.get('observation_only') is not True
            or report.get('reason')!='read_only_preflight'):
        raise Review('原生后台预检未确认可执行，沿原入口检查档案、登录和剩余时段')


def _answer(req, plan, rows, code):
    target = {t['ledger_id']:t['business_day'] for t in req['cd_targets']}
    if (len(rows)!=len(target) or {r['id']:r['period'] for r in rows}!=target):
        raise ValueError('incomplete receipt')
    info = dict(ref=req['ref'], started=True, terminal=True, activity='backfill',
                window_start=plan['start'], window_end=plan['end'], code_changes=0)
    if plan['entry']!='scripts.d_live_backfill':
        info['run_id'] = 'journal-' + str(min(r['seq'] for r in rows)) + '-' + str(max(r['seq'] for r in rows))
    elif code or any(not row['success'] for row in rows):
        raise ValueError('LIVE launch not confirmed')
    if all(not r['success'] and r['state']=='UNKNOWN' for r in rows):
        return dict(info,status='failed',reason='原采集程序已结束，来源失败回执与台账一致，需核查原作业')
    if (code or any(not r['success'] or r['state'] not in ('EMPTY','READY')
            or type(r['actual']) is not int or r['actual']<0 or r['rows_count']!=r['actual']
            or (r['state']=='EMPTY' and r['actual']!=0) for r in rows)):
        raise ValueError('outcome mismatch')
    days = sorted({day for r in rows for day in (r.get('accounting_days') or [r['period']])})
    if req['period_type']!='day':
        a,b=_period(req['scope']['business_day'],req['period_type'])
        days = [(a+timedelta(days=i)).isoformat() for i in range((b-a).days+1)]
    empty = all(r['state']=='EMPTY' for r in rows)
    return dict(info, status='empty' if empty else 'completed', terminal=True, round_finished=True,
                task_completed=True, platform_empty=empty, rows_count=sum(r['actual'] for r in rows),
                daily_results=[dict(ledger_id=r['id'], business_day=r['period'],
                                    state=r['state'], rows_count=r['actual']) for r in rows],
                plan=dict(database=DB,table=req['scope']['table'],date_column=rows[0]['date_column']),
                affected_business_dates=days, reason='本次原程序回执、原表行数和台账已逐项核实')


def _agent(req, reason):
    return dict(ref=req.get('ref'),status='needs_agent',started=False,confirmed_not_started=True,
                production_unchanged=True,reason=reason)


def _wait(req, reason):
    return dict(ref=req.get('ref'),status='wait',started=False,confirmed_not_started=True,
                production_unchanged=True,observation_only=True,reason=reason,
                needs_exclusive=not req.get('d_collection') and not req.get('d_exclusive'))


def _uncertain(req):
    return dict(ref=req.get('ref'), status='uncertain', reason='本机原作业或回执未核实完整，仅追查原请求')


def _check_transaction_payload(s, payload):
    expect = dict(source_type='rpa_D', job_code=s['job_code'], table_name=s['table'], period_type='day',
                  account_id=s['account_id'], account_name=s['account_name'], period=s['business_day'])
    if any(payload[k]!=v for k,v in expect.items()):
        raise ValueError('Amazon scope changed')


def _check_transaction_rows(source, rows):
    expected = {p['source_record_key']:p for _,p in source}
    if len(rows)!=len(expected) or {r.source_record_key for r in rows}!=set(expected):
        raise ValueError('Amazon keys differ')
    for row in rows:
        for key,value in expected[row.source_record_key].items():
            if key!='record_update_at' and getattr(row,key)!=value:
                raise ValueError('Amazon report field mismatch')
    return len(rows)


def _transaction(req):
    """Run one site's original scheduler logic, excluding its unrelated queue replay."""
    from contextlib import ExitStack
    now = time.time()
    mode,_,plan = _plan(req, now)
    if (os.environ.get('COMPUTERNAME')!='DESKTOP-EEOIIBE' or req['source']!='rpa_D'
            or req['phase']!='execute' or req.get('previous') or req.get('cd_exception')
            or req['h_owner'].get('read_only') or not 1<=req['h_owner']['ordinary']<=3
            or not re.fullmatch('[0-9a-f]{32}',req['ref']) or not now<req['task_deadline']<=now+5405
            or mode!='direct' or plan['entry']!='amazon_transaction'):
        raise ValueError('Amazon dispatch')
    sys.path.insert(0,str(AMAZON))
    from amazon_daily_scheduler import single_instance
    from sqlalchemy import select
    from sqlalchemy.orm import Session
    from model.sql.base import financial_engine
    from model.sql.amazon_us_transaction_record import AmazonUsTransactionRecord as USModel
    from model.sql.amazon_uk_transaction_record import AmazonUkTransactionRecord as UKModel
    from service.ziniao_browser_config import ZINIAO_AMAZON_TRANSACTION_ROUTES as routes
    from service.ziniao_browser_sync_service import _load_state, sync_ziniao_route
    from service.data_availability_service import availability_payload, report_availability
    s = req['scope']
    day = date.fromisoformat(s['business_day'])
    site = plan['route']['key'].split(':')[1]
    name = f'amazon_{site}_transactions'
    route, = [r for r in (routes.values() if isinstance(routes,dict) else routes) if r.key==name]
    _check_transaction_payload(s, availability_payload(route,day,{}))
    model = USModel if site=='us' else UKModel
    if financial_engine.url.database!=FINANCE or model.__tablename__!=s['table']:
        raise ValueError('Amazon destination')
    with ExitStack() as stack:
        try:
            stack.enter_context(single_instance())
        except RuntimeError as error:
            if str(error)=='Another Amazon daily scheduler is running':
                return _wait(req,'Amazon 原定时锁被占用')
            raise
        if any((AMAZON/'var/availability_outbox').glob('*.json')):
            return _wait(req,'Amazon 尚有原回执待发送')
        _read(req)
        if time.time()>=req['task_deadline']:
            return _wait(req,'本轮截止，未启动交易采集')
        state = _load_state(route,day)
        if state.get('status') not in ('IMPORTED','NO_DATA'):
            sync_ziniao_route(name,day,import_data=True,force_refresh=False)
            state = _load_state(route,day)
        payload = availability_payload(route,day,state)
        _check_transaction_payload(s,payload)
        if state.get('status') not in ('IMPORTED','NO_DATA') or payload['state'] not in ('READY','EMPTY'):
            return _uncertain(req)
        _,source = model._payloads(state['raw_file'],business_date=day)
        with Session(financial_engine) as session:
            rows = session.scalars(select(model).where(model.business_date==day,model.is_deleted==0)).all()
            count = _check_transaction_rows(source,rows)
        if count!=payload['rows_count'] or time.time()>=req['task_deadline']:
            return _uncertain(req)
        _read(req)
        published = report_availability(route,day,state)
        _check_transaction_payload(s,published)
        row, = _read(req,dict(verified=True))['rows']
        if row['state']!=payload['state'] or published['state']!=row['state']:
            return _uncertain(req)
        row.update(seq=0,success=True,date_column='business_date',actual=count)
        result = _answer(req,plan,[row],0)
        result['plan']['database']=FINANCE
        result['run_id']='amazon-'+req['ref']
        return result


def execute(req):
    now = time.time()
    try:
        budget = req['h_owner']
        if (os.environ.get('COMPUTERNAME')!='DESKTOP-EEOIIBE' or req['source']!='rpa_D'
                or req['phase']!='execute' or req['phase_contract']!=3 or req.get('previous')
                or not re.fullmatch('[0-9a-f]{32}',req['ref']) or budget.get('read_only')
                or type(budget['ordinary']) is not int or not 1<=budget['ordinary']<=3
                or not math.isfinite(req['task_deadline']) or not now < req['task_deadline'] <= now+5405
                or any(req.get(k) for k in ('pilot','delivery','timeout_check','_tracking_only',
                                            'cd_exception','task_expired','original_ref','paired_batch'))):
            return _wait(req,'原单授权、范围或有效期未确认')
        mode, reason, plan = _plan(req,now)
        if mode!='direct':
            return (_wait if mode=='wait' else _agent)(req,reason)
    except (TypeError,KeyError,ValueError,IndexError,OverflowError,AttributeError):
        return _agent(req,'未确认本机原任务、授权范围或日期')
    folder = HERE/'d-receipts'/req['ref']
    if folder.exists():
        return _uncertain(req)
    try:
        work, args = _command(req,plan,req['task_deadline'])
        if not Path(args[0]).is_file():
            raise Review('本机项目解释器不可用')
        _busy(plan)
        cutoff = _window(req,plan)
        before = _read(req)['cursor']
        _preflight(req,plan,cutoff)
        if plan['entry'].startswith('scripts.'):
            before = _read(req)['cursor']
        _busy(plan)
        then = time.time()
        if cutoff-then < 60 or _plan(req,then)[2] != plan:
            raise Hold('本机日期或原任务范围变化，未启动')
        work,args = _command(req,plan,cutoff)
        folder.mkdir(parents=True,exist_ok=False)
    except Hold as error:
        return _wait(req,str(error))
    except Review as error:
        return _agent(req,str(error))
    except (FileExistsError, Uncertain, subprocess.TimeoutExpired):
        return _uncertain(req)
    except Exception:
        return _agent(req,'原入口、锁、计划和回执预检未通过，尚未启动生产采集')
    try:
        amazon = plan['entry']=='amazon_transaction'
        log = folder/'launcher.log'
        with log.open('xb') as stream:
            proc = subprocess.Popen(args,cwd=work,stdin=subprocess.PIPE if amazon else subprocess.DEVNULL,stdout=stream,
                                    stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
        (folder/'started.json').write_text(json.dumps(dict(ref=req['ref'],at=then,pid=proc.pid,cursor=before,
             entry=plan['entry'],deadline=req['task_deadline'],targets=req['cd_targets'])),encoding='utf8')
        if amazon:
            proc.communicate(input=json.dumps(req).encode('ascii'),timeout=max(0,req['task_deadline']-time.time()))
            code=proc.returncode
        else:
            code = proc.wait(timeout=max(0,req['task_deadline']-time.time()))
        exited = time.time()
        (folder/'exit.json').write_text(json.dumps(dict(code=code,at=exited)),encoding='ascii')
        if amazon:
            if code:
                return _uncertain(req)
            data = json.loads(log.read_bytes().splitlines()[-1])
            return data if data['ref']==req['ref'] else _uncertain(req)
        if plan['entry']=='shopee_ad_backfill' and code:
            return _uncertain(req)
        cursor = dict(seq=before,started=then,ended=time.time())
        if plan['entry']=='scripts.d_live_backfill':
            if code:
                return _uncertain(req)
            cursor.update(ended=exited, pid=proc.pid, code=code)
        return _answer(req,plan,_read(req,cursor)['rows'],code)
    except Exception:
        return _uncertain(req)


if __name__ == '__main__' and sys.argv[1:]==['--read']:
    try:
        data = _read_database(*json.load(sys.stdin))
    except Hold as error:
        data = dict(hold=str(error))
    except Review as error:
        data = dict(review=str(error))
    print(json.dumps(data,default=str,ensure_ascii=True))
elif __name__ == '__main__' and sys.argv[1:]==['--transaction']:
    print(json.dumps(_transaction(json.load(sys.stdin)),ensure_ascii=True))
