"""Payload shared by the dashboard and the I computer's production receiver."""

import hashlib
import json
import re
from datetime import date, datetime, timedelta, timezone

SOURCE = 'rpa_I'
PEER = 'rpa-I-production'
PROTOCOL = 'availability-i-production/v1'
JUGUANG_JOB = 'xhs-juguang-account-flow'
JUGUANG_TABLE = 'xhs_juguang_account_flow_daily'
JUGUANG_AGREEMENT_POLICY = 'xiaohongshu-juguang-commercial-services'
JUGUANG_AGREEMENT_ACCOUNTS = frozenset({'wis_bgyxb', 'wis_muke_bg'})
ACCOUNT_SUFFIX = re.compile(
    r' / (shop_code|merchant_code|account_code|source_account_code|advertiser_account_id|account_id)'
    r'=([a-zA-Z0-9][a-zA-Z0-9_-]{0,63})\Z'
)

EXECUTION_SCOPE_FIELDS = (
    'source_type', 'ledger_id', 'job_code', 'database', 'table', 'account_id',
    'account_column', 'account_value', 'business_day', 'date_column',
)
BEIJING = timezone(timedelta(hours=8))
IDENTIFIER = re.compile(r'[a-zA-Z_][a-zA-Z_0-9]{0,127}\Z')
EMPTY_PROOF = re.compile(r'\b(?:platform_no_data|verified_zero)\b', re.I)


def juguang_agreement_allowed(job, table, column, account):
    return ((job, table, column) == (JUGUANG_JOB, JUGUANG_TABLE, 'account_code')
            and account in JUGUANG_AGREEMENT_ACCOUNTS)


def ledger_time(value):
    if value is None:
        return None
    stamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    return stamp.replace(tzinfo=BEIJING) if stamp.tzinfo is None else stamp.astimezone(BEIJING)


def ledger_matches(scope, row):
    return bool(row and row['id'] == scope['ledger_id'] and row['source_type'] == SOURCE
                and row['job_code'] == scope['job_code'] and row['account_id'] == scope['account_id']
                and str(row['period']) == scope['business_day'] and row['period_type'] in {None, 'day'}
                and row['table_name'] in {scope['table'], f"{scope['database']}.{scope['table']}"}
                and ('account_name' not in scope or row['account_name'] == scope['account_name']
                     or (not row['account_name'] and scope['account_name'] == str(row['account_id']))))


def read_ledger_scope(connection, scope):
    """Look up the original and latest scope and the exact production queue reference."""
    database, table, account, dates = (scope[field] for field in ('database', 'table', 'account_column', 'date_column'))
    if not all(IDENTIFIER.fullmatch(field) for field in (database, table, account, dates)):
        raise ValueError('Invalid scope identifiers')
    first = date.fromisoformat(scope['business_day'])
    with connection.cursor() as cursor:
        cursor.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        cursor.execute('START TRANSACTION READ ONLY')
        cursor.execute(f'''SELECT /*+ MAX_EXECUTION_TIME(4000) */ COUNT(*) AS n
            FROM `{database}`.`{table}` WHERE `{account}`=%s AND `{dates}` >= %s AND `{dates}` < %s''',
                       (scope['account_value'], first, first + timedelta(days=1)))
        rows = cursor.fetchone()['n']
        cursor.execute('''SELECT s.id,s.source_type,s.job_code,s.table_name,s.account_id,s.account_name,
                   s.period_type,s.period,s.state,s.reported_at,s.reason,s.rows_count,
                   j.id AS ref,j.active,j.state AS queue_state,j.baseline_reported AS queue_baseline,
                   j.recheck_empty,JSON_EXTRACT(j.native_spec,'$.ledger_id') AS queue_ledger_id
            FROM data_availability_status s LEFT JOIN availability_backfill_job j ON j.id=%s
                AND j.source_type=s.source_type AND j.job_code=s.job_code AND j.table_name=s.table_name
                AND j.period=s.period AND j.account_id=s.account_id
            WHERE s.source_type=%s AND s.job_code=%s AND s.table_name IN (%s,%s)
                AND s.period=%s AND (s.period_type='day' OR s.period_type IS NULL) AND s.account_id=%s
            ORDER BY s.reported_at DESC,s.id DESC LIMIT 1''',
                       (scope['ref'], SOURCE, scope['job_code'], table, f'{database}.{table}',
                        first, scope['account_id']))
        row = cursor.fetchone()
    return dict(row, original_rows=rows) if row else None


def write_decline(scope, row):
    if not ledger_matches(scope, row):
        return 'ledger_changed'
    if row['ref'] != scope['ref'] or row['active'] != 1:
        return 'reservation_changed'
    if scope.get('dispatch_mode') == 'automatic' or row['queue_state'] == 'AUTO_HELD':
        if row['queue_state'] != 'AUTO_HELD' or scope.get('dispatch_mode') == 'manual':
            return 'reservation_changed'
        baseline = ledger_time(scope.get('baseline_reported'))
        if row['state'] != 'UNKNOWN' or baseline is None or ledger_time(row['reported_at']) != baseline:
            return 'ledger_changed'
        return 'business_data_changed' if row['original_rows'] != (row.get('rows_count') or 0) else None
    if row['queue_state'] not in {'AGENT_QUEUED', 'AGENT_RUNNING'}:
        return 'reservation_changed'
    reserved_ledger = row['queue_ledger_id']
    if isinstance(reserved_ledger, str):
        reserved_ledger = json.loads(reserved_ledger)
    if reserved_ledger != scope['ledger_id']:
        return 'reservation_changed'
    baseline = ledger_time(row['queue_baseline'])
    if ledger_time(row['reported_at']) != baseline or row['state'] == 'READY':
        return 'ledger_changed'
    if row['state'] == 'EMPTY' and (row['recheck_empty'] != 1 or not EMPTY_PROOF.search(row['reason'] or '')):
        return 'ledger_changed'
    return 'business_data_changed' if row['original_rows'] != 0 else None


def ledger_account_key(job_code, account_name, account_id):
    """Resolve a business key only when the original ledger identity agrees."""
    match = ACCOUNT_SUFFIX.search(account_name or '')
    if not match or type(account_id) is not int or account_id >= 0:
        return None
    column, code = match.groups()
    digest = hashlib.sha256(f'{SOURCE}:{job_code}:{code}'.encode()).hexdigest()
    return (column, code) if account_id == -2 - int(digest[:15], 16) else None
