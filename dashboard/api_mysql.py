"""Read the committed scope for a local API flight using the dispatcher's MySQL connection."""
from contextlib import closing

from storage import JOB_TABLE, LEDGER_COLUMNS, connect, one, query
from unknown_watch import ENV, TABLE


def database_facts(req):
    scope = req['scope']
    with closing(connect(ENV, readonly=True)) as conn:
        row = one(conn, f'SELECT {LEDGER_COLUMNS} FROM {TABLE} WHERE id=%s', (scope['ledger_id'],))
        if (not row or row['source_type'] != 'api' or
                (row['job_code'], row['table_name'], row['period'], row['account_id']) !=
                (scope['job_code'], scope['table'], scope['business_day'], scope['account_id'])):
            raise ValueError('台账业务键与本机请求不一致')
        base_job = row['job_code'].split('@', 1)[0]
        runs = (query(conn, '''SELECT status,COUNT(*) AS count FROM task_run
            WHERE job_code=%s AND biz_date=%s GROUP BY status''', (base_job, row['period']))
                if len(row['period'])==10 else [])
        period = row['period']+'-01' if len(row['period'])==7 else row['period']
        account = row['account_id'] if row['account_id'] is not None else -row['id']
        guard = one(conn, f'''SELECT id FROM {JOB_TABLE} WHERE id=%s AND source_type='api'
            AND job_code=%s AND table_name=%s AND period=%s AND account_id=%s
            AND active=1 AND state='AUTO_HELD' ''',
                    (req.get('original_ref', req['ref']), row['job_code'], row['table_name'],period,account))
        return dict(ledger_id=row['id'], state=row['state'], reported_at=str(row['reported_at']),
                    rows_count=row['rows_count'], scheduled_runs=runs, scope_reserved=bool(guard))
