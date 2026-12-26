from dataclasses import dataclass
import re


@dataclass(frozen=True)
class Route:
    source: str
    task: str
    table: str
    name: str
    account_option: str
    hour: int
    batch: str | None = None
    detail_account: str = ''
    detail_date: str = ''
    batch_account: str = ''
    batch_dates: tuple[str, ...] = ()
    date_interval: bool = False
    page_total: bool = True
    report_only: bool = False
    scheduled_option: bool = True
    database: str = 'd_root_project_mid_db_financialanalysis'
    detail_condition: str = ''


XHS = Route('rpa_H', 'xhs-qianfan-account-flow', 'xhs_qianfan_account_flow_detail',
            '小红书千帆账户流水', '--shop', 3,
            batch='xhs_qianfan_account_flow_batch', detail_account='shop_code',
            detail_date='occurred_at', batch_account='shop_code',
            batch_dates=('operate_date_from', 'operate_date_to'), date_interval=True)
ALI_UD = Route('rpa_H', 'ali-ud-account-water', 'ali_ud_account_daily_water',
               '阿里 UD 账户流水', '--account', 8,
               batch='ali_ud_account_daily_water_batch', detail_account='rpa_account_name',
               detail_date='stat_date', batch_account='rpa_account_name',
               batch_dates=('stat_date',), page_total=False)
VIP = Route('rpa_H', 'vipshop-marketing-finance', 'vipshop_marketing_finance_record_detail',
            '唯品会营销平台财务记录', '--account', 8,
            batch='vipshop_marketing_finance_record_batch', detail_account='advertiser_id',
            detail_date='stat_date', batch_account='advertiser_id',
            batch_dates=('start_date', 'end_date'), scheduled_option=False)
JD_UNION = Route('rpa_K', 'jd-union-settlement-daily', 'jd_union_settlement_daily',
                 '京东联盟结算', '--account-id', 8, detail_account='account_id',
                 detail_date='expense_date', report_only=True, scheduled_option=False)
JD_LOGISTICS = Route('rpa_K', 'jd-logistics', 'jd_logistics_arrival_order_detail',
                     '京东物流到仓订单', '--account-id', 8, detail_account='account_id',
                     detail_date='order_time', date_interval=True, report_only=True,
                     scheduled_option=False)
PDD_CASH = Route('rpa_G', 'pdd-financial-cash-flow', 'pdd_financial_cash_flow',
                 '拼多多财务现金流水', '--shop', 12, detail_account='shop_id',
                 detail_date='owning_date', report_only=True, scheduled_option=False,
                 detail_condition='transaction_time IS NOT NULL')
C_JD_ADS = Route('rpa_C', 'jd_financialanalysis', 'jd_promotion_account_section_daily_data',
                 '京东投放分版位日数据', '--advertiser-id', 6, detail_account='advertiser_id',
                 detail_date='stat_date', report_only=True, scheduled_option=False)
C_JD_ACCOUNT = re.compile(r'京东投放账户 \[([1-9][0-9]{0,17})\]\Z')
C_JD_LEDGER_JOB = r'^jd_financialanalysis[.][0-9a-f]{20}$'
C_JD_EXCLUDED_ADVERTISERS = frozenset({
    '383724', '387423', '639616', '870137', '885112', '890434', '900941', '905067', '913975',
    '1023583', '1171882', '1610042', '1648604', '2041549', '2066244', '2077253', '2347772',
    '2421598', '2468400', '3698567', '3721533', '4764559', '99937792502',
})


ROUTES = { (route.source, route.task, route.table): route for route in
           (XHS, ALI_UD, VIP, JD_UNION, JD_LOGISTICS, PDD_CASH) }


def route_for(row):
    name = row['table_name']
    if not isinstance(name, str):
        return None
    schema, qualified, table = name.rpartition('.')
    route = ROUTES.get((row['source_type'], row['job_code'], table))
    if route and (not qualified or schema == route.database):
        return route
    if (row['source_type'] == C_JD_ADS.source and table == C_JD_ADS.table
            and (not qualified or schema == C_JD_ADS.database)
            and re.fullmatch(C_JD_LEDGER_JOB, row['job_code'])):
        return C_JD_ADS
    return None


def ledger_account_id(row):
    account_id = row.get('account_id')
    if account_id is not None:
        return account_id
    if route_for(row) == C_JD_ADS:
        match = C_JD_ACCOUNT.fullmatch(row.get('account_name') or '')
        if match:
            return int(match.group(1))
    return None


def moxue_live_retired(row):
    if row.get('source_type') != 'rpa_C' or row.get('table_name') not in {
        'pdd_shop_live_daily_data', 'd_root_project_new_brand_db.pdd_shop_live_daily_data',
    }:
        return False
    name = (row.get('account_name') or '').strip()
    return (name in {'pdd_moxue_official', '拼多多墨雪官方旗舰店', '墨雪官方旗舰店'}
            or name.endswith('[pdd_moxue_official]')
            or (not name and row.get('job_code') == 'pdd_daily.48fa3a6f9d150d1c6eb4'))


def collection_excluded(row):
    if moxue_live_retired(row):
        return True
    if (row['source_type'] == 'rpa_H' and row.get('job_code') == 'taobao-affiliate-order-daily'
            and row['table_name'] in {'taobao_affiliate_order_detail',
                                      'd_root_project_mid_db_financialanalysis.taobao_affiliate_order_detail'}):
        return (str(row.get('account_id')) in {'-1808696031', '26'}
                or row.get('account_name') in {'天猫森益旗舰店', '淘宝WIS品牌店'})
    # Monthly bills run once on the source machine, without automatic gap retries.
    if row['source_type'] == 'rpa_I' and row['table_name'] in {
        'xhs_merchant_monthly_bill_detail',
        'd_root_project_mid_db_financialanalysis.xhs_merchant_monthly_bill_detail',
    }:
        return True
    if row['source_type'] != C_JD_ADS.source or row['table_name'] not in {
        C_JD_ADS.table, f'{C_JD_ADS.database}.{C_JD_ADS.table}',
    }:
        return False
    name = row.get('account_name') or ''
    if name.endswith('[task]'):
        return False
    match = C_JD_ACCOUNT.fullmatch(name)
    advertiser = match.group(1) if match else str(row.get('account_id'))
    return advertiser in C_JD_EXCLUDED_ADVERTISERS
