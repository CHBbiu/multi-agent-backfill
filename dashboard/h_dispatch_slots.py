"""Source-specific limits for independent collectors. Unknown jobs stay exclusive."""
import json
import re

import cg_slots

SOURCE = 'rpa_H'
LIMITS = {'rpa_D': 5}
# Five AI Link turns, but only three independent production collectors.
D_COLLECTION_LIMIT = 3


def machine_slots(source):
    return (source, *(f'{source}#{n}' for n in range(2, LIMITS.get(source, 2)+1)))


SLOTS = machine_slots(SOURCE)
GROUPS = {
    'taobao-affiliate-order-daily': ('alibaba', ('taobao_affiliate_order_detail',)),
    'heat-wave-engine-tcp-daily': ('alibaba', ('heat_wave_engine_tcp_estimated_order_detail',)),
    'ali-ud-account-water': ('alibaba', ('ali_ud_account_daily_water',)),
    'vipshop-marketing-finance': ('vipshop', ('vipshop_marketing_finance_record_detail',)),
    'xhs-qianfan-account-flow': ('xhs', ('xhs_qianfan_account_flow_detail',)),
    'dewu-promotion': ('dewu', ('dewu_content_seeding_promotion_detail',
                               'dewu_product_seeding_promotion_detail','dewu_product_promotion_plan_detail')),
    'dewu-gravity-wallet': ('dewu', ('dewu_gravity_wallet_consumption_detail',
                                    'dewu_gravity_wallet_consumption_status_history')),
    'kuaishou-agent-account-analysis': ('kuaishou', ('kuaishou_agent_account_full_site_daily',
                                                    'kuaishou_agent_account_non_full_site_daily')),
}


# Only verified job/table pairs can share a machine. Treat regional sites and
# all aliases of a platform as a single group. A missing account stays exclusive.
D_GROUPS = {
    'voyage:shopee_vn_ad_spend': ('shopee', ('shopee_vn_ad_spend_record',)),
    'voyage:shopee_vn_affiliate_orders': ('shopee', ('shopee_vn_affiliate_order_daily_record',)),
    'voyage:shopee_vn_return_refund': ('shopee', ('shopee_vn_return_refund_detail_record',)),
    **{f'voyage:tiktok_{region}_account_daily_spend':
       ('tiktok', (f'tt{region}_wis_tiktok_ads_account_daily_spend_record',)) for region in ('vn','us')},
    **{f'voyage:tiktok_vn_live_dashboard_{name}':
       ('tiktok', (f'ttvn_wis_tiktok_shop_live_dashboard_{name}_record',))
       for name in ('5min_trend','audience_profile','key_metrics','product_performance','traffic_source')},
    **{f'voyage:tiktok_vn_{name}': ('tiktok', (f'ttvn_wis_tiktok_ads_{table}_record',))
       for name,table in (('gmv_max_account_creative','account_creative'),('gmv_max_account_daily','gmv_max_account_daily'),
                          ('live_gmv_max_campaign','live_gmv_max_campaign'),('live_video_detail','live_room_creative'),
                          ('product_gmv_max_campaign','product_gmv_max_campaign'))},
    'five_rpa:tiktok_creator': ('tiktok', ('tiktok_shop_creator_order_detail_daily',)),
    'five_rpa:tiktok_affiliate': ('tiktok', ('tiktok_shop_affiliate_partner_order_detail',)),
    'voyage:tiktok_us_orders': ('tiktok', ('ttus_wis_shop_order_record',)),
    'voyage:tiktok_vn_orders': ('tiktok', ('ttvn_wis_shop_order_record',)),
    'voyage:tiktok_us_creator_chat': ('tiktok', ('ttus_wis_creator_chat_message_record',)),
    'voyage:tiktok_us_sample_progress': ('tiktok', ('ttus_wis_sample_progress_record',)),
    'voyage:tiktok_us_target_invitation': ('tiktok', ('ttus_wis_target_invitation_detail_record',)),
    'voyage:tiktok_vn_finance_transactions': ('tiktok', ('ttvn_wis_tiktok_finance_transaction_order_detail_record',)),
    'voyage:shopee_vn_order_settlement': ('shopee', ('shopee_vn_order_settlement_record',)),
    'voyage:shopee_vn_sales_orders': ('shopee', ('shopee_vn_sales_order_record',)),
    'voyage:amazon_uk_orders': ('amazon', ('amazon_uk_sales_order_record',)),
    'voyage:amazon_us_orders': ('amazon', ('amazon_us_sales_order_record',)),
    'voyage:amazon_uk_ad_spend': ('amazon', ('amazon_uk_ad_spend_record',)),
    'voyage:amazon_us_ad_spend:rpa_D': ('amazon', ('amazon_us_ad_spend_record',)),
    'voyage:temu_product_sales_management': ('temu', ('temu_product_sales_management_detail_record',)),
}
K_GROUPS = {
    'jd-logistics': ('jd', ('jd_logistics_arrival_order_detail',)),
    'jd-union-settlement-daily': ('jd', ('jd_union_settlement_daily',)),
    'jd-product-performance-daily': ('jd', ('jd_self_operated_product_performance_daily_summary',)),
    'douyin-buyin-service-fee': ('douyin', ('douyin_jingxuanlianmeng_team_service_fee_order_daily',)),
    'douyin-buyin-service-fee-finance': ('douyin', ('douyin_jingxuanlianmeng_team_service_fee_order_daily',)),
    'douyin-buyin-alliance-order': ('douyin', ('douyin_jingxuanlianmeng_alliance_order_detail',)),
    'jd-coupon-performance-daily': ('jd', ('jd_self_operated_coupon_detail',)),
    'jd-purchase-order': ('jd', ('jd_self_operated_purchase_order_detail',)),
    'pupu-profit-monthly': ('pupu', ('pupu_city_product_daily_stat',)),
    'pupu-other-fees': ('pupu', ('pupu_other_fee_bill',)),
}
BY_SOURCE = {SOURCE: GROUPS, 'rpa_D': D_GROUPS, 'rpa_K': K_GROUPS}
SOURCES = (*BY_SOURCE, *cg_slots.SOURCES)

# Explicitly opt in only after the D collector has been deployed and tested.
# The route is re-derived from the job, account and table at every admission.
D_CHAT = 'voyage:tiktok_us_creator_chat'
D_NEW_LIVE = frozenset({'voyage:tiktok_vn_live_dashboard_product_performance',
                        'voyage:tiktok_vn_live_dashboard_audience_profile'})
D_SINGLE_DAY_BG = D_NEW_LIVE | {D_CHAT}
D_ISOLATED = D_SINGLE_DAY_BG | frozenset({
    'voyage:tiktok_vn_live_video_detail',
    'voyage:tiktok_us_target_invitation',
    'voyage:shopee_vn_affiliate_orders',
    'voyage:shopee_vn_return_refund',
    'voyage:shopee_vn_sales_orders',
    'five_rpa:tiktok_creator',
    'five_rpa:tiktok_affiliate',
    'voyage:tiktok_vn_finance_transactions',
    'voyage:tiktok_vn_live_dashboard_key_metrics',
    'voyage:tiktok_vn_live_dashboard_traffic_source',
    'voyage:tiktok_vn_live_dashboard_5min_trend',
    'voyage:tiktok_vn_gmv_max_account_creative',
    'voyage:tiktok_vn_gmv_max_account_daily',
    'voyage:tiktok_vn_live_gmv_max_campaign',
    'voyage:tiktok_vn_product_gmv_max_campaign',
})
# A different page in the same Chromium profile still shares authentication.
# A pair is eligible only after the source verifies session AND output isolation.
D_SAME_PROFILE_PAIRS = frozenset()
D_VN_SELLER = ('7495805375576902554', 'WIS.VN')
D_VN_SHOPEE = ('1281153270', 'VN')
D_US_SELLER = ('7495333522684546038', 'WIS US Store')
D_VN_ADS = ('7430661141527101441', 'WIS-越南-欣芝妍-汇量-10251')
D_SETTLEMENT = 'voyage:shopee_vn_order_settlement'
D_PATHS = {
    'voyage:tiktok_vn_live_video_detail': (D_VN_ADS,'ads_desktop'),
    **{f'voyage:tiktok_vn_live_dashboard_{name}': (D_VN_SELLER,'vn_background')
       for name in ('key_metrics','traffic_source','5min_trend')},
    **{job: (D_VN_SELLER,'vn_background') for job in D_NEW_LIVE},
    D_CHAT: (D_US_SELLER,'us_background'),
    # Finance downloads and partner exports are not verified background routes.
    'voyage:tiktok_vn_finance_transactions': (D_VN_SELLER,'vn_desktop'),
    'five_rpa:tiktok_creator': (('-2','WIS.VN'),'vn_desktop'),
    'five_rpa:tiktok_affiliate': (('-2','WIS.VN'),'vn_desktop'),
    'voyage:tiktok_us_target_invitation': (D_US_SELLER,'us_background'),
    'voyage:shopee_vn_affiliate_orders': (D_VN_SHOPEE,'shopee_desktop'),
    'voyage:shopee_vn_return_refund': (D_VN_SHOPEE,'shopee_desktop'),
    'voyage:shopee_vn_sales_orders': (D_VN_SHOPEE,'shopee_desktop'),
    **{f'voyage:tiktok_vn_{name}': (D_VN_ADS,'ads_desktop')
       for name in ('gmv_max_account_creative','gmv_max_account_daily',
                    'live_gmv_max_campaign','product_gmv_max_campaign')},
}

D_RESOURCES = {
    'vn_background': frozenset({'vn_seller'}),
    'us_background': frozenset({'us_seller'}),
    'vn_desktop': frozenset({'desktop','vn_seller'}),
    'shopee_desktop': frozenset({'desktop','vn_shopee'}),
    # No browser, downloads or business-table writes. Event publication is
    # serialized by the source's existing SQLite transaction.
    'shopee_archive': frozenset(),
    'ads_desktop': frozenset({'desktop','vn_ads'}),
}

D_ARCHIVE_JOBS = frozenset({'voyage:shopee_vn_affiliate_orders','voyage:shopee_vn_return_refund'})


def peer_scope_decision(peer, req, *, tracking=False):
    """Explain a slot rejection without changing the fail-closed peer_scope.

    The dispatcher still calls ``peer_scope`` today.  This helper gives the
    admission audit a stable reason and keeps unknown legacy sessions from
    being treated as isolated.
    """
    blocker_ref = peer['id']
    try:
        receipt = json.loads(peer['receipt'])
    except (TypeError, ValueError):
        return {'kind': 'unknown', 'reason_code': 'invalid_peer_receipt',
                'blocker_ref': blocker_ref}
    other = receipt.get('req') or {}
    left, right = family(other), family(req)
    if not left or not right:
        return {'kind': 'unknown', 'reason_code': 'unclassified_route',
                'blocker_ref': blocker_ref}
    if not other.get('h_parallel') or not req.get('h_parallel'):
        return {'kind': 'unknown', 'reason_code': 'parallel_contract_missing',
                'blocker_ref': blocker_ref}
    if receipt.get('audit_needed') or receipt.get('audit'):
        return {'kind': 'same', 'reason_code': 'audit_hold',
                'blocker_ref': blocker_ref}
    if peer_scope(peer, req, tracking=tracking) is not None:
        return {'kind': 'different', 'reason_code': 'verified_slot_isolation',
                'blocker_ref': blocker_ref}
    return {'kind': 'same', 'reason_code': 'slot_conflict',
            'blocker_ref': blocker_ref}


def archive_candidate(req):
    previous=req.get('previous',{})
    return (req.get('source')=='rpa_D' and req.get('phase')=='execute'
            and req['scope'].get('job_code') in D_ARCHIVE_JOBS
            and str(req.get('reason') or '').startswith('refresh_failed:')
            and not any(previous.get(key) for key in ('d_archive_unavailable','d_isolation_failed',
                        'confirmed_defect','preflight_repair','repair_attempts','repair_rounds',
                        'inplace_fix','access_failure')))


def d_route(scope):
    job = scope.get('job_code')
    table=scope.get('table') or ''
    if (job not in D_ISOLATED or job not in D_PATHS or not scope.get('ledger_id')
            or table.removeprefix('d_root_project_voyager_db.') not in D_GROUPS[job][1]):
        return None
    expected,mode=D_PATHS[job]
    account = (str(scope.get('account_id')), scope.get('account_name'))
    return mode if account==expected else None


def d_mode(req):
    if (req.get('source')!='rpa_D' or req.get('phase')!='execute' or not family(req)
            or req.get('previous',{}).get('d_isolation_failed')):
        return None
    if (req.get('shopee_batch') and req['scope']['job_code']==D_SETTLEMENT
            and (str(req['scope'].get('account_id')),req['scope'].get('account_name'))==D_VN_SHOPEE):
        return 'shopee_desktop'
    # A single-day worker cannot consume a range or inherit an old exclusive grant.
    if req['scope'].get('job_code') in D_SINGLE_DAY_BG and any(req.get(k) for k in
            ('d_batch','shopee_batch','paired_batch','range_batch','window_review')):
        return None
    mode=d_route(req['scope'])
    if req.get('d_archive_only') is True:
        return 'shopee_archive' if mode=='shopee_desktop' and archive_candidate(req) else None
    return mode


def d_candidate(row, previous):
    if row.get('source_type')!='rpa_D' or row.get('period_type')!='day' or any(
            previous.get(k) for k in ('inplace_fix','confirmed_defect','preflight_repair',
                                      'repair_attempts','repair_rounds','d_isolation_failed')):
        return None
    return d_route(dict(row,table=row.get('table_name'),ledger_id=row.get('id')))


def mark_d_mode(req):
    req.pop('d_collection',None)
    req.pop('d_archive_only',None)
    # Set this contract only at admission. Never reclassify a flight that
    # already has permission to open the browser on a previous version.
    if not req.get('shopee_batch') and d_mode(req)=='shopee_desktop' and archive_candidate(req):
        req['d_archive_only']=True
    if mode := d_mode(req):
        req['d_collection'] = mode


def d_compatible(other, req, receipt):
    """No implicit upgrades for older sessions, and only one desktop user."""
    modes=[]
    for job in (other,req):
        if (job.get('phase')=='delivery_audit' and job.get('h_owner')=={'read_only':True}
                and not job.get('d_collection')):
            modes.append('read_only')
            continue
        mode=d_mode(job)
        if not mode or job.get('d_collection')!=mode:
            return False
        modes.append(mode)
    if receipt.get('audit_needed') or receipt.get('audit'):
        return False
    if 'read_only' in modes:
        return True
    if 'shopee_archive' in modes and 'shopee_desktop' in modes:
        return False
    shared=D_RESOURCES[modes[0]] & D_RESOURCES[modes[1]]
    if 'desktop' in shared:
        return False
    if shared:
        pair=frozenset((other['scope']['job_code'],req['scope']['job_code']))
        return len(pair)==2 and pair in D_SAME_PROFILE_PAIRS
    return True


def needs_desktop(previous):
    """Keep an observed D desktop conflict exclusive for the rest of that gap."""
    if previous.get('d_exclusive'):
        return True
    result = previous.get('result') or {}
    return (result.get('status') in ('wait', 'blocked') and result.get('started') is False
            and (result.get('needs_exclusive') is True or result.get('reason_code') == 'desktop_lock_busy'
                 or any(term in str(result.get('reason') or '') for term in
                        ('共享桌面锁', '生产桌面锁', '独占执行', '共享桌面互斥'))))


def reservations(db, source=SOURCE):
    slots = machine_slots(source)
    marks = ','.join('?' for _ in slots)
    return db.execute(f"""SELECT d.* FROM dispatch d LEFT JOIN gap g ON g.id=d.gap_id
        WHERE (g.source=? OR d.machine IN ({marks})) AND d.machine!='tracking:'||d.id""",(source,*slots)).fetchall()


def _read_only_audit(peer):
    """A delivery audit only reads the old result and does not use a collector lane."""
    if peer['phase'] != 'delivery_audit':
        return False
    try:
        req = json.loads(peer['receipt']).get('req') or {}
    except (TypeError, ValueError):
        return False
    return req.get('h_owner') == {'read_only': True}


def family(req):
    if req.get('source') in cg_slots.SOURCES:
        return cg_slots.family(req)
    if req.get('d_exclusive'):
        return None
    scope = req.get('scope') or {}
    groups = BY_SOURCE.get(req.get('source'), {})
    job = scope.get('job_code') or ''
    group, tables = groups.get(job, (None, ()))
    if req.get('source') == 'rpa_D' and (match := re.fullmatch(r'amazon-transactions:(us|uk):[0-9]+:[a-f0-9]{12}',job)):
        group, tables = 'amazon', (f'amazon_{match[1]}_transaction_record',)
    if (req.get('phase_contract') == 3 and not req.get('pilot')
            and req.get('phase') in ('execute','delivery_audit') and req.get('period_type') == 'day'
            and req.get('h_owner') and not req.get('previous',{}).get('inplace_fix')
            and scope.get('account_id') not in (None,'') and (scope.get('table') or '').split('.')[-1] in tables):
        return group


def peer_scope(peer, req, *, tracking=False):
    receipt = json.loads(peer['receipt'])
    other = receipt.get('req') or {}
    left, right = family(other), family(req)
    source = req.get('source')
    if (not left or not right or source != other.get('source') or not other.get('h_parallel') or not req.get('h_parallel')
            or peer['machine'] not in (('tracking:'+peer['id'],) if tracking else machine_slots(source))
            or peer['id'] != other.get('ref')
            or peer['phase'] != other.get('phase')):
        return None
    scope = other['scope']
    isolated = source=='rpa_D' and (req.get('d_collection') or other.get('d_collection'))
    if isolated:
        if not d_compatible(other,req,receipt):
            return None
    elif left==right:
        return None
    if source == 'rpa_D':
        # The slot number is never part of the business identity.
        if (not scope.get('ledger_id') or not req['scope'].get('ledger_id')
                or str(scope['ledger_id']) == str(req['scope']['ledger_id'])):
            return None
        session = (req.get('previous',{}).get('source_turn') or {}).get('session_id')
        if session and session in (receipt.get('session'),
                                   (other.get('previous',{}).get('source_turn') or {}).get('session_id')):
            return None
    if source in cg_slots.SOURCES:
        if (receipt.get('audit_needed') or receipt.get('audit')
                or cg_slots.accounts(scope) & cg_slots.accounts(req['scope'])):
            return None
    elif source != SOURCE and not isolated:
        name = str(scope.get('account_name') or '').strip().casefold()
        other_name = str(req['scope'].get('account_name') or '').strip().casefold()
        if name and name == other_name:
            return None
    if (peer['scope'] == req['scope']['table'].split('.')[-1].lower()
            or (not isolated and source not in cg_slots.SOURCES and str(scope['account_id']) == str(req['scope']['account_id']))
            or peer['scope'] != scope['table'].split('.')[-1].lower()):
        return None
    return peer['id'],scope['job_code'],scope['table']


def compatible_peers(busy, req):
    """Only exact, individually checked reservations can share a machine."""
    if len(busy) >= len(machine_slots(req['source'])):
        return None
    if (req['source']=='rpa_D' and req['phase']=='execute'
            and sum(peer['phase']=='execute' for peer in busy)>=D_COLLECTION_LIMIT):
        return None
    peers = tuple(peer_scope(peer, req) for peer in busy)
    return peers if all(peers) else None


def available(busy, payload, audit, pilot, source=SOURCE, *, rolling=False):
    if not busy:
        return True
    if len(busy) >= len(machine_slots(source)) or pilot:
        return False
    # A read-only delivery audit still keeps its AI Link seat, but it does not
    # consume a production collector lane.  Ignore it for compatibility checks
    # so an independent execute job can use the other source slot.
    blocking = tuple(peer for peer in busy if not _read_only_audit(peer))
    if not blocking:
        return True
    row = json.loads(payload)
    probe = dict(source=source,phase_contract=3,h_owner={'read_only':True} if audit and source=='rpa_D' else True,h_parallel=True,
                 phase='delivery_audit' if audit else 'execute',period_type=row.get('period_type'),
                 scope=dict(ledger_id=row.get('id'),table=row['table_name'],job_code=row['job_code'],account_id=row.get('account_id'),
                            account_name=row.get('account_name')))
    if source == 'rpa_D':
        probe['reason']=row.get('reason')
        if rolling:
            probe['shopee_batch']=True
        mark_d_mode(probe)
    return compatible_peers(blocking,probe) is not None


def choose(db, req):
    source = req['source']
    busy = reservations(db,source)
    if source == 'rpa_D' and req['phase'] == 'execute':
        import temu_owner
        import time
        if temu_owner.permitted(req,time.time()):
            req.update(d_exclusive=True,temu_owner=True)
            req.pop('h_parallel',None)
        mark_d_mode(req)
        if not req.get('d_collection') and needs_desktop(req.get('previous',{})):
            req['d_exclusive'] = True
            req.pop('h_parallel', None)
    # An operator batch may include an update covering the entire project.
    if db.execute("""SELECT 1 FROM dispatch_delivery n LEFT JOIN delivery_followup f ON f.gap_id=n.gap_id
         WHERE n.source=? AND n.route LIKE 'operator-batch:%'
         AND COALESCE(f.status,'tracking') NOT IN ('ready','cleared') LIMIT 1""",(source,)).fetchone():
        return None
    if family(req):
        req['h_parallel'] = True
    blocking = tuple(peer for peer in busy if not _read_only_audit(peer))
    if compatible_peers(blocking, req) is None:
        return None
    occupied = {peer['machine'] for peer in busy}
    slots = machine_slots(source)
    if source == 'rpa_D' and req['phase'] in ('execute','repair'):
        original = req.get('previous',{}).get('d_slot')
        if original in slots:
            if not req.get('d_collection'):
                slots = (original,)
            elif original not in occupied:
                # Only a settled turn reaches choose(). Keep the original AI Link
                # session, but don't make a free resource wait on a logical slot.
                return original
    return next((slot for slot in slots if slot not in occupied), None)
