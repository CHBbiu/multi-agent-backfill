"""Recognize independent daily collectors without changing the source's owner or route."""
import re

SOURCES = ('rpa_C', 'rpa_G')

# Match both the job and table. These pairs identify platforms, never authorize
# moving a job between machines. The ledger continues to select the receiver.
GROUPS = {
    'jd_financialanalysis': ('jd', ('jd_promotion_account_section_daily_data',)),
    'jd_promotion_daily': ('jd', ('jd_promotion',)),
    'jd_trade_summary_daily': ('jd', ('jd_trade_summary',)),
    'jd_traffic_source_daily': ('jd', ('jd_traffic_source',)),
    'alimama_reports': ('alibaba', ('alimama_universal_campaign_data',)),
    'weixin-spend': ('wechat', ('wechat_shop_product_managed_daily_data', 'wechat_shop_live_ad_daily_data')),
    'pdd-financial-cash-flow': ('pdd', ('pdd_financial_cash_flow',)),
    'pdd_review': ('pdd', ('pdd_shop_review_daily_data',)),
    'pdd_orders_refresh': ('pdd', ('pdd_sales_order_detail',)),
    'pdd_daily': ('pdd', ('pdd_shop_transaction_daily_data', 'pdd_shop_live_daily_data',
                          'pdd_shop_video_daily_data')),
    'pdd_promotion': ('pdd', ('pdd_goods_managed_promotion_daily_data', 'pdd_product_promotion_daily_data',
                              'pdd_star_shop_promotion_daily_data')),
}


def accounts(scope):
    # C often reports only a display name followed by [production alias].
    name = (scope.get('account_name') or '').strip().casefold()
    match = re.fullmatch(r'(.*?)\s*\[([\w-]+)\]', name)
    alias = match[2] if match else ''
    identity = str(scope.get('account_id') if scope.get('account_id') is not None else '').strip().casefold()
    if alias in ('task', 'all', 'unknown') or identity in ('task', 'all', 'unknown') or not (identity or alias):
        return set()
    return {identity, alias, match[1].strip() if match else name} - {''}


def family(req):
    previous = req.get('previous') or {}
    if (req.get('phase_contract') != 3 or req.get('phase') not in ('check', 'execute')
            or req.get('pilot') or req.get('period_type') != 'day'
            or any(previous.get(k) for k in ('inplace_fix', 'patch', 'preflight_repair',
                                            'confirmed_defect', 'cg_exclusive'))):
        return None
    scope = req['scope']
    job = (scope.get('job_code') or '').split('.', 1)[0]
    platform, tables = GROUPS.get(job, (None, ()))
    if (scope.get('table') or '').split('.')[-1] in tables and accounts(scope):
        return platform
