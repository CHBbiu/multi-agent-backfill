"""I collector ledgers count published detail rows, not the batch header itself."""
from datetime import date, timedelta
import re

from storage import TARGET_DB, one


REALTIME = {
    ('kuaishou-fund-bill-hourly', 'kuaishou_fund_bill_realtime'): 'settlement_time',
    ('kuaishou-freight-insurance', 'kuaishou_freight_insurance_realtime'): 'effective_time',
    ('kuaishou-northwest-logistics', 'kuaishou_merchant_backend_northwest_logistics_realtime'): 'operation_time',
}


def realtime_scope(row):
    """Decode only the I ledger's shop format, never use a partial name match."""
    key = (row['job_code'], row['table_name'])
    if row['source_type'] != 'rpa_I' or key not in REALTIME or row['period_type'] != 'day':
        return None
    label = row.get('account_name') or ''
    fund = key[0] == 'kuaishou-fund-bill-hourly'
    shop = re.fullmatch(r'账号\*([0-9]{4}) / 快手([^/]+)', label)
    summary = re.fullmatch(r'快手账号\*([0-9]{4})（([1-9][0-9]*)店）', label)
    if shop:
        return ('shop_name', shop[2] if fund else '快手'+shop[2], REALTIME[key], shop[1])
    if fund and summary:
        return ('source_account', label, REALTIME[key], summary[1])


def check_realtime(conn, row, plan, result):
    """Read-only audit of a finished suite. Require the source's per-key count."""
    scope = realtime_scope(row)
    evidence = result.get('evidence')
    if (not scope or plan['database'] != TARGET_DB or plan['table'] != row['table_name']
            or (plan['account_column'],plan['account_value'],plan['date_column']) != scope[:3]
            or result.get('status') != 'audited' or result.get('quiescent') is not True
            or result.get('ledger_id') != row['id'] or result.get('full_scope_verified') is not True
            or not isinstance(evidence,dict) or not evidence.get('per_key_receipt')
            or type(evidence.get('source_rows')) is not int
            or evidence['source_rows'] != row['rows_count']
            or not any(r.get('status')=='completed' for r in result.get('runs',[]))):
        return False
    start = date.fromisoformat(row['period'])
    column, name, day, suffix = scope
    table = row['table_name']
    sql = (f'SELECT /*+ MAX_EXECUTION_TIME(4000) */ COUNT(*) AS n FROM `{TARGET_DB}`.`{table}` '
           f'WHERE `{day}` >= %s AND `{day}` < %s')
    args = [start,start+timedelta(days=1)]
    if column == 'shop_name':
        sql += ' AND shop_name=%s'
        args.append(name)
    if row['job_code'] == 'kuaishou-fund-bill-hourly':
        # Never accept a suffix shared by multiple accounts.
        accounts = one(conn, sql.replace('COUNT(*) AS n','COUNT(DISTINCT source_account) AS n')
                       + ' AND RIGHT(source_account,4)=%s', (*args,suffix))
        if accounts['n'] != int(row['rows_count']>0):
            return False
        sql += ' AND RIGHT(source_account,4)=%s'
        args.append(suffix)
    return one(conn,sql,tuple(args))['n'] == row['rows_count']


# (job, receipt table): account, receipt day, detail table, detail day
PAIRS = {
    ('ud-zhihuitou-account-water', 'ud_zhihuitou_account_daily_water_batch'):
        ('login_account', 'stat_date', 'ud_zhihuitou_account_daily_water', 'stat_date'),
    ('tmall-sold-order', 'tmall_sold_order_daily_sync'):
        ('shop_code', 'payment_date', 'tmall_sold_order_daily', 'payment_date'),
    ('kuaishou-after-sale', 'kuaishou_after_sale_rpa_batch'):
        ('shop_code', 'complete_date_from', 'kuaishou_after_sale_rpa_detail', 'after_sale_completed_at'),
    ('xhs-juguang-account-flow', 'xhs_juguang_collection_log'):
        ('account_code', 'operate_date_from', 'xhs_juguang_account_flow_daily', 'operate_date'),
}


def check(conn, row, plan, result):
    table = plan['table']
    key = (row['job_code'], table)
    if row['source_type'] != 'rpa_I' or key not in PAIRS:
        return None
    account, day, detail, detail_day = PAIRS[key]
    if (plan['database'] != TARGET_DB or plan['account_column'] != account
            or plan['date_column'] != day or row['period_type'] != 'day'
            or result.get('full_scope_verified') is not True):
        return False
    start = date.fromisoformat(row['period'])
    value = plan['account_value']
    if table == 'xhs_juguang_collection_log':
        # Keep failed attempts. Only the latest finished query can establish an empty day.
        batch = one(conn, f"""SELECT status, stage, published_row_count AS n,
                 batch_id AS batch, finished_at FROM `{TARGET_DB}`.`{table}`
                 WHERE account_code=%s AND operate_date_from=%s AND operate_date_to=%s
                 ORDER BY started_at DESC, attempt_no DESC LIMIT 1""", (value,start,start))
        if not batch or not batch['finished_at'] or batch['stage'] != 'complete':
            return False
    else:
        extra = ' AND complete_date_to=%s' if table == 'kuaishou_after_sale_rpa_batch' else ''
        batch = one(conn, f"""SELECT COUNT(*) AS headers, MAX(status) AS status,
                 MAX(row_count) AS n, MAX(sync_batch_id) AS batch FROM `{TARGET_DB}`.`{table}`
                 WHERE `{account}`=%s AND `{day}`=%s{extra}""",
                 (value,start,start) if extra else (value,start))
        if not batch or batch['headers'] != 1:
            return False
    if not batch['batch'] or batch['n'] != row['rows_count']:
        return False
    if not ((row['state']=='EMPTY' and batch['status']=='no_data' and batch['n']==0)
            or (row['state']=='READY' and batch['status']=='success' and batch['n']>0)):
        return False
    counts = one(conn, f"""SELECT /*+ MAX_EXECUTION_TIME(4000) */ COUNT(*) AS n,
            COUNT(CASE WHEN sync_batch_id=%s THEN 1 END) AS matched
            FROM `{TARGET_DB}`.`{detail}` WHERE `{account}`=%s
            AND `{detail_day}`>=%s AND `{detail_day}`<%s""",
            (batch['batch'],value,start,start+timedelta(days=1)))
    return counts['n'] == counts['matched'] == batch['n']
