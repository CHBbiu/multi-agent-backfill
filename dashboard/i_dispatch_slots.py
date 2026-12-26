"""Two durable I reservations. Never give a second slot to an unclassified writer."""
import json
import re

SOURCE = 'rpa_I'
SLOTS = (SOURCE, 'rpa_I#2')
# Sibling tables, account rollups and jobs using the same browser suite share a lock.
# A new collector must be reviewed before it can run next to another collector.
GROUPS = {
    'kuaishou-after-sale': ('kuaishou', ('kuaishou_after_sale_rpa_batch', 'kuaishou_after_sale_rpa_detail')),
    'kuaishou-fund-bill-hourly': ('kuaishou', ('kuaishou_fund_bill_realtime',)),
    'kuaishou-freight-insurance': ('kuaishou', ('kuaishou_freight_insurance_realtime',)),
    'kuaishou-northwest-logistics': ('kuaishou', ('kuaishou_merchant_backend_northwest_logistics_realtime',)),
    'tmall-sold-order': ('alibaba', ('tmall_sold_order_daily', 'tmall_sold_order_daily_sync')),
    'ud-zhihuitou-account-water': ('alibaba', ('ud_zhihuitou_account_daily_water',
                                                'ud_zhihuitou_account_daily_water_batch')),
    'xhs-juguang-account-flow': ('xhs', ('xhs_juguang_account_flow_daily', 'xhs_juguang_collection_log')),
    'xhs-pgy-order': ('xhs', ('xhs_pgy_order_batch', 'xhs_pgy_order_detail')),
    # Legacy after-sale collector that predates the slot metadata.  Keeping it
    # classified avoids treating every old I tracker as an unknown machine-wide
    # writer while preserving same-account and same-browser protection.
    'five_rpa.xhs_aftersale.hexi': ('xhs', ('xhs_platform_after_sales_order_detail',
                                            'xhs_platform_after_sales_order_batch')),
}


def group(job, table):
    entry = GROUPS.get(job)
    if entry and (table or '').split('.')[-1] in entry[1]:
        return entry[0]


def pending_order_match(row):
    """A fresh missing-shop or collection failure on the same shop must remain eligible."""
    if (row.get('source_type') != SOURCE
            or group(row.get('job_code'),row.get('table_name')) != 'kuaishou'
            or row['table_name'].split('.')[-1] not in {
                'kuaishou_after_sale_rpa_detail', 'kuaishou_freight_insurance_realtime',
                'kuaishou_merchant_backend_northwest_logistics_realtime'}):
        return False
    reason = re.fullmatch(r'attribution_incomplete=([1-9][0-9]*)/([1-9][0-9]*)',row.get('reason') or '')
    if not reason:
        return False
    missing, total = map(int,reason.groups())
    return missing <= total and (row.get('rows_count') == total or
        (row.get('rows_count') is None and (row.get('account_name') or '').startswith('快手账号')))


def reservations(db):
    return db.execute("""SELECT d.* FROM dispatch d JOIN gap g ON g.id=d.gap_id
        WHERE (g.source=? OR d.machine IN (?,?)) AND d.machine!='tracking:'||d.id""", (SOURCE, *SLOTS)).fetchall()


def operator_sessions(db):
    """A delivered operator batch occupies one seat, not one per ledger key."""
    groups = {}
    for row in db.execute("""SELECT n.session_id,n.route,g.payload,
            json_extract(n.payload,'$.needs_project_idle') AS needs_idle FROM dispatch_delivery n
            JOIN gap g ON g.id=n.gap_id LEFT JOIN delivery_followup f ON f.gap_id=n.gap_id
            WHERE n.source=? AND n.route LIKE 'operator-batch:%'
            AND COALESCE(f.status,'tracking') NOT IN ('cleared','ready')""",(SOURCE,)):
        item = json.loads(row['payload'])
        # The update tool checks the entire project, including helpers started
        # by read-only sessions. Drain new admissions until the owner finishes.
        groups.setdefault(row['session_id'] or row['route'],set()).add(
            None if row['needs_idle'] else group(item.get('job_code'),item.get('table_name')))
    return groups


def outside_allowed(external, row):
    if not external:
        return True
    family = group(row.get('job_code'),row.get('table_name'))
    return (len(external) == 1 and bool(family)
            and all(None not in used and family not in used for used in external.values()))


def compatible(left, right):
    scopes = []
    for req in (left, right):
        scope = req.get('scope') or {}
        if (req.get('source') != SOURCE or req.get('phase_contract') != 3
                or req.get('phase') not in ('check', 'delivery_audit', 'execute')
                or req.get('period_type') != 'day' or scope.get('account_id') is None
                or req.get('pilot') or req.get('previous', {}).get('inplace_fix')):
            return False
        family = group(scope.get('job_code'), scope.get('table'))
        if not family:
            return False
        scopes.append((family, str(scope['account_id'])))
    return scopes[0][0] != scopes[1][0] and scopes[0][1] != scopes[1][1]


def peer_scope(peer, req, *, tracking=False):
    old = json.loads(peer['receipt']).get('req') or {}
    if (peer['machine'] not in (('tracking:'+peer['id'],) if tracking else SLOTS) or peer['id'] != old.get('ref')
            or peer['phase'] != old.get('phase') or not compatible(old, req)):
        return None
    scope = old['scope']
    if peer['scope'] != scope['table'].split('.')[-1].lower():
        return None
    return peer['id'], scope['job_code'], scope['table']


def peer_scope_decision(peer, req, *, tracking=False):
    """Explain an I-seat rejection while keeping ``peer_scope`` fail-closed."""
    blocker_ref = peer['id']
    try:
        old = json.loads(peer['receipt']).get('req') or {}
    except (TypeError, ValueError):
        return {'kind': 'unknown', 'reason_code': 'invalid_peer_receipt',
                'blocker_ref': blocker_ref}
    if not group((old.get('scope') or {}).get('job_code'), (old.get('scope') or {}).get('table')):
        return {'kind': 'unknown', 'reason_code': 'unclassified_route',
                'blocker_ref': blocker_ref}
    if peer_scope(peer, req, tracking=tracking) is not None:
        return {'kind': 'different', 'reason_code': 'verified_slot_isolation',
                'blocker_ref': blocker_ref}
    return {'kind': 'same', 'reason_code': 'slot_conflict',
            'blocker_ref': blocker_ref}


def choose(db, req):
    busy = reservations(db)
    external = operator_sessions(db)
    if external:
        scope = req['scope']
        if (busy or req['phase'] not in ('delivery_audit','check') or req.get('phase_contract') != 3
                or not outside_allowed(external,dict(job_code=scope['job_code'],table_name=scope['table']))):
            return None
    if not busy:
        return SOURCE
    if len(busy) == 1 and peer_scope(busy[0], req):
        return next(slot for slot in SLOTS if slot != busy[0]['machine'])
    return None
