"""Candidate co-products of one collector. The source must still confirm the exact subset.

Never infer a collector from a shared browser, platform, or account alone. The dispatcher
checks due time, current intake, active jobs, locks and remaining attempts for EVERY row.
"""
from datetime import date
import re

import cg_slots
import executor_policy
import i_dispatch_slots
from repair_policy import repair_deferred
from routes import collection_excluded, ledger_account_id
from unknown_watch import report_time


# Keep these explicit. Adding a concurrency group must not authorize new combined writes.
# C's suffix identifies the exact production job and remains part of the match below.
ROUTES = {
    'rpa_C': {
        'pdd_daily': ('pdd_shop_transaction_daily_data', 'pdd_shop_live_daily_data',
                      'pdd_shop_video_daily_data'),
        'pdd_promotion': ('pdd_product_promotion_daily_data', 'pdd_star_shop_promotion_daily_data',
                          'pdd_goods_managed_promotion_daily_data'),
        'weixin-spend': ('wechat_shop_live_ad_daily_data', 'wechat_shop_product_managed_daily_data'),
    },
    'rpa_I': {
        'jd-merchant-settlement': ('jd_merchant_settlement_pending_daily',
                                   'jd_merchant_settlement_settled_daily'),
        'qianniu-expense-daily-summary': ('qianniu_expense_daily_summary', 'qianniu_logistics_daily_summary',
                                          'qianniu_marketing_daily_summary', 'qianniu_settlement_daily_summary'),
        'tmall-sold-order': ('tmall_sold_order_daily', 'tmall_sold_order_daily_sync'),
        'kuaishou-after-sale': ('kuaishou_after_sale_rpa_detail', 'kuaishou_after_sale_rpa_batch'),
        'kuaishou-cilijuxing-video-order': ('kuaishou_cilijuxing_video_order_daily',
                                            'kuaishou_cilijuxing_video_order_batch'),
        'dewu-reward-fund': ('dewu_reward_fund_flow_detail', 'dewu_reward_fund_export_batch'),
        'ud-zhihuitou-account-water': ('ud_zhihuitou_account_daily_water', 'ud_zhihuitou_account_daily_water_batch'),
        'xhs-juguang-account-flow': ('xhs_juguang_account_flow_daily', 'xhs_juguang_collection_log'),
        'xhs-pgy-order': ('xhs_pgy_order_detail', 'xhs_pgy_order_batch'),
    },
    # Kuaishou full-site and non-full-site use different account scopes even for one agency.
    'rpa_H': {
        'dewu-gravity-wallet': ('dewu_gravity_wallet_consumption_detail',
                                'dewu_gravity_wallet_consumption_status_history'),
        'dewu-promotion': ('dewu_content_seeding_promotion_detail', 'dewu_product_seeding_promotion_detail',
                           'dewu_product_promotion_plan_detail'),
    },
    # K logistics has separate daily and monthly exports. Only a closed rebate month qualifies.
    'rpa_K': {
        'jd-self-operated-rebate': ('jd_self_operated_rebate_bill_advertising_detail',
                                    'jd_self_operated_rebate_bill_offset_detail',
                                    'jd_self_operated_rebate_bill_order_detail'),
    },
}


def database(source, job):
    """The availability ledger only contains bare names. Bind the reviewed production schema."""
    job=job.partition('.')[0] if source=='rpa_C' else job
    if job not in ROUTES.get(source,{}):
        return None
    if source=='rpa_C':
        return 'd_root_project_marketing_db' if job=='weixin-spend' else 'd_root_project_new_brand_db'
    return 'd_root_project_mid_db_financialanalysis'


def same_database(record, expected):
    if not isinstance(record,dict):
        return False
    plan=record.get('plan') or {}
    return (isinstance(plan,dict) and record.get('database',expected)==expected
            and plan.get('database',expected)==expected)


def _eligible(row, previous):
    reason = str(row.get('reason') or '').lower()
    return not (any(flag in reason for flag in ('business_day_open', 'attribution_incomplete', 'task_running'))
                or collection_excluded(row) or i_dispatch_slots.pending_order_match(row)
                or executor_policy.pause(row, previous) or repair_deferred(row, previous, 'repair'))


def tables(req):
    """Return the entire registered family, including the anchor, or () for a single order."""
    source = req.get('source')
    scope = req.get('scope') or {}
    phase = req.get('phase')
    owner = req.get('i_owner' if source in ('rpa_C', 'rpa_I') else 'h_owner') or {}
    if (source not in ROUTES or phase not in ('execute', 'repair') or req.get('phase_contract') != 3
            or not isinstance(owner, dict) or owner.get('read_only') or owner.get('repair_paused')
            or not owner.get('ordinary' if phase == 'execute' else 'repairs')
            or any(req.get(k) for k in ('pilot', 'delivery', 'range_batch', 'd_batch', 'shopee_batch',
                                        'original_ref', '_tracking_only'))):
        return ()
    previous = req.get('previous') or {}
    last = previous.get('result') or {}
    if (any(previous.get(k) for k in ('inplace_fix', 'patch', 'pending_case', 'order_checkpoint'))
            or any(last.get(k) for k in ('scheduled_export_pending', 'previous_export_pending',
                                          'pending_write', 'deployment_pending', 'queued'))):
        return ()
    job = scope.get('job_code')
    account = scope.get('account_id')
    name = scope.get('account_name') or ''
    if (not isinstance(job, str) or not isinstance(name, str)
            or name.strip().lower().endswith(('[task]', '[all]', '[unknown]'))
            or (account is not None and (type(account) is not int or not account))):
        return ()
    if source == 'rpa_C':
        job, _, suffix = job.partition('.')
        if job == 'weixin-spend':
            if not account or not suffix or suffix != name:
                return ()
        elif not re.fullmatch('[0-9a-f]{20}', suffix) or not cg_slots.accounts(scope):
            return ()
    elif account is None:
        return ()
    expected=database(source,job)
    if not expected or not all(same_database(item,expected) for item in (scope,previous,last,req.get('paired_batch') or {})):
        return ()
    family = ROUTES[source].get(job, ())
    if scope.get('table') not in family:
        return ()
    try:
        business = scope['business_day']
        reported = date.fromisoformat(req['automatic_report_day'])
        if source == 'rpa_K':
            if (req['period_type'] != 'month' or date.fromisoformat(business + '-01') >= reported.replace(day=1)):
                return ()
        elif req['period_type'] != 'day' or date.fromisoformat(business).isoformat() != business:
            return ()
    except (TypeError, ValueError, KeyError):
        return ()
    anchor = dict(source_type=source, table_name=scope['table'], account_id=account,
                  account_name=name, reason=req.get('reason'))
    return family if _eligible(anchor, previous) else ()


def matches(row, req):
    """A relation between exact ledger keys. Intake time is checked with the dispatcher's clock."""
    family = tables(req)
    if not family or not row:
        return False
    scope = req['scope']
    try:
        report = report_time(row.get('reported_at'))
    except (TypeError, ValueError, AttributeError):
        return False
    return bool(report and report.date().isoformat() == req['automatic_report_day']
                and same_database(row,database(req['source'],scope['job_code']))
                and row.get('state') == 'UNKNOWN' and row.get('source_type') == req['source']
                and row.get('job_code') == scope['job_code'] and row.get('table_name') in family
                and row.get('period_type') == req['period_type'] and row.get('period') == scope['business_day']
                and type(row.get('id')) is int and type(scope.get('ledger_id')) is int
                and (row['id'] == scope['ledger_id']) == (row['table_name'] == scope['table'])
                and type(row.get('account_id')) is type(scope.get('account_id'))
                and ledger_account_id(row) == scope.get('account_id')
                and row.get('account_name') == scope.get('account_name') and _eligible(row, {}))
