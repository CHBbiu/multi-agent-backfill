"""Normalize source plans without treating an agent's status as execution proof."""

import copy

FINANCE_SCOPE = (
    '实际回补已补齐或确认无数据时，附 plan 对象，仅填实际来源库 database、裸表名 table、业务日期字段 date_column。'
    '跨日、月度或核算日与采集日不同时，在顶层附 affected_business_dates 字符串数组，'
    '按各关联规则取日期的字段合并去重，含已核实的空日，格式 YYYY-MM-DD。仅供主控提交收支单，不自行调用财务接口。'
    '若只补 wechat_order_channel_attribution，按本次变动的同店订单关联 wechat_funds_flow，'
    'affected_business_dates 只填 bookkeeping_time 对应的记账日，不用支付日代替。'
)


def date_hint(table):
    # The financial rule catalog lists multiple date fields for some source tables.
    fields = {
        'wechat_funds_flow': 'bookkeeping_time',
        'wechat_order_channel_attribution': '按同店订单关联 wechat_funds_flow.bookkeeping_time',
        'taobao_affiliate_order_detail': 'commission_settled_at、rights_completed_at',
        'shopee_vn_sales_order_record': 'order_date、order_paid_time',
        'pdd_fund_bill': 'bill_date',
        'pdd_order_detail': 'confirm_date',
        'heat_wave_engine_tcp_estimated_order_detail': 'order_paid_at',
        'tiktok_shop_creator_order_detail_daily': 'time_created',
        'pupu_city_product_daily_stat': 'period_end',
    }.get(str(table).split('.')[-1])
    if not fields:
        return ''
    return f'本表请核实 {fields} 涉及的核算日，按本次实际变动填写 affected_business_dates，不能用采集时间代替。'

PLAN_FIELDS = frozenset({
    'database', 'table', 'account_column', 'account_value', 'date_column', 'business_day',
    'account_name', 'ledger_account_id', 'ledger_id', 'source_type', 'job_code',
    'entry', 'locking', 'idempotency', 'write_method', 'write_semantics', 'reason',
    'protocol', 'single_table', 'execution_scope', 'shop_code', 'shop_id', 'recheck_empty',
    'account_id', 'account_access_verified', 'execution_ready', 'audit_tables',
    'native_report_mode', 'login_agreement_policy', 'args', 'browser_port',
    'date_interval', 'live_snapshot_column', 'recovery_source',
})
CONFLICT_FIELDS = PLAN_FIELDS - {'reason'}


def normalize_plan(receipt):
    if not isinstance(receipt, dict):
        return {}, {'plan': '回执必须是对象'}
    nested = receipt.get('plan')
    if nested is not None and not isinstance(nested, dict):
        return {}, {'plan': 'plan必须是对象'}
    nested = nested or {}
    errors = {key: '方案内外的值不一致，须重新核实'
              for key in CONFLICT_FIELDS if key in nested and key in receipt
              and nested[key] != receipt[key]}
    plan = {key: copy.deepcopy(value) for key, value in receipt.items() if key in PLAN_FIELDS}
    plan.update(copy.deepcopy(nested))
    return plan, errors
