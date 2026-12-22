"""Local adapter for the gateway's single archived PDD daily bill recovery operation."""
import json
import re
import sys
from datetime import date, datetime, timedelta, timezone

from sqlalchemy import text
from src.core.config.database import task_engine
from src.domains.department_distribution.service import DepartmentDistributionService
from src.domains.order import financial_bills as bills
from src.domains.order.financial_bill_tasks import ENCRYPTED_API, daily_bill_key, resume_pdd_file
from src.domains.order.pdd_bill_shops import bill_shop_name, require_bill_date
from src.domains.order.pdd_collection_scope import pdd_bill_excluded
from src.domains.order.sync.service import OrderSyncService


def one(conn, sql, **params):
    return conn.execute(text(sql), params).mappings().one_or_none()


def wait(reason):
    until = datetime.now(timezone.utc) + timedelta(minutes=5)
    return dict(status='wait', until=until.isoformat(), reason=reason)


def run(req):
    scope = req['scope']
    ref = req['ref']
    if req['phase'] not in {'check', 'execute'} or not re.fullmatch('[a-f0-9]{32}', ref):
        raise ValueError('invalid flight')
    engine = task_engine()
    with engine.connect() as conn:
        if conn.scalar(text('SELECT DATABASE()')) != 'd_root_project_task_db':
            raise ValueError('unexpected gateway database')
        row = one(conn, '''SELECT s.account_id,s.period,s.job_code,s.state FROM data_availability_status s
            JOIN availability_backfill_job j ON j.id=:ref AND j.source_type=s.source_type
            AND j.job_code=s.job_code AND j.table_name=s.table_name AND j.period=s.period
            AND j.account_id=s.account_id AND j.active=1 AND j.state='AUTO_HELD'
            WHERE s.id=:ledger AND s.source_type='api' AND s.table_name='pdd_fund_bill'
            AND s.period_type='day' ''', ref=ref, ledger=scope['ledger_id'])
        if not row or row['state'] != 'UNKNOWN' or (row['job_code'],row['period'],row['account_id']) != (
                scope['job_code'],scope['business_day'],scope['account_id']):
            return dict(status='blocked', reason='台账或队列占位已变化')
        if row['job_code'].split('@',1)[0] != bills.JOB_CODE:
            raise ValueError('unexpected bill job')
        day = date.fromisoformat(row['period'])
        mall = str(row['account_id'])
        if day >= datetime.now(timezone(timedelta(hours=8))).date():
            return wait('账单业务日尚未结束')
        # Hold a connection-local lock for the whole replay. Pool connections must release it explicitly.
        lock = 'availability:pdd-bill:'+mall+':'+str(day)
        if conn.scalar(text('SELECT GET_LOCK(:name,0)'),dict(name=lock)) != 1:
            return wait('同店同日的本机回补正在执行')
        try:
            return scoped_run(conn,req,day,mall)
        finally:
            conn.execute(text('SELECT RELEASE_LOCK(:name)'),dict(name=lock))


def scoped_run(conn,req,day,mall):
    active = one(conn, '''SELECT run_id FROM task_run WHERE job_code=:job AND biz_date=:day
        AND status NOT IN ('SUCCEEDED','DEAD_LETTER','FAILED','CANCELLED','CANCELED','COMPLETED')
        LIMIT 1''', job=bills.JOB_CODE, day=day)
    if active:
        return wait('此业务日仍有生产账单任务在运行')
    store = one(conn, """SELECT source_platform_id FROM platform_store_config
        WHERE platform_name='PDD' AND mall_id=:mall""", mall=mall)
    if not store:
        return dict(status='blocked',reason='未找到该店铺的生产账户映射')
    source = str(store['source_platform_id'])
    if pdd_bill_excluded('PDD', source, mall):
        return dict(status='blocked', reason='原生产登记排除该店铺')
    bill_shop_name(source,mall)
    require_bill_date(source,day)
    daily_bill_key(mall)  # Verify that this mall's configured key is available; never return it.
    raw = one(conn, '''SELECT id,api_name FROM platform_raw_data WHERE platform_name='PDD'
        AND mall_id=:source AND biz_key=:biz AND api_name IN (:encrypted,:snapshot)
        ORDER BY id DESC LIMIT 1''',source=source,biz='bill:'+str(day),encrypted=ENCRYPTED_API,
              snapshot=bills.SNAPSHOT_API)
    if not raw:
        return dict(status='blocked', reason='没有该店铺该日可恢复的账单归档')
    scope = dict(mall=mall,day=day)
    current = one(conn, '''SELECT COUNT(*) AS n FROM d_root_project_mid_db_financialanalysis.pdd_fund_bill
        WHERE mall_id=:mall AND bill_date=:day''',**scope)
    batch = one(conn, """SELECT row_count FROM d_root_project_mid_db_financialanalysis.financial_bill_daily_batch
        WHERE platform='PDD' AND shop_id=:mall AND bill_date=:day""",**scope)
    if req['phase']=='check':
        return dict(status='ready', database=bills.SCHEMA,table='pdd_fund_bill',account_column='mall_id',
                    account_value=mall,date_column='bill_date',entry='resume_pdd_file + financial distribute',
                    locking='店日互斥、生产任务检查、原解析队列认领、批次行锁',raw_id=raw['id'],
                    original_rows=current['n'], batch_rows=batch['row_count'] if batch else None)
    service=OrderSyncService(collector_only=True)
    payload=service.raw.get_payload(raw['id'])
    if isinstance(payload,str):
        payload=json.loads(payload)
    if str(payload.get('mall_id'))!=mall or payload.get('bill_date')!=str(day):
        return dict(status='blocked',reason='归档账单内的店铺或日期不匹配')
    receipt=dict(started=True,terminal=True,run_id=req['ref'],archive_id=raw['id'])
    if raw['api_name']==ENCRYPTED_API:
        try:
            snapshot=resume_pdd_file(service,raw['id'])
        except ValueError as exc:
            if 'padding' in str(exc).lower():
                return dict(receipt,status='failed',external_blocker=True,
                            reason='留存账单校验后，使用本店配置密钥解密失败（Invalid padding）。请核对该店账单密钥及对应日期。')
            return dict(receipt,status='failed',reason='原生产账单校验失败：'+type(exc).__name__)
    else:
        snapshot=raw['id']
    DepartmentDistributionService(task_engine(),lane='financial').distribute(
        source_job_code=bills.JOB_CODE,raw_data_ids=[snapshot],max_retries=1)
    # Read in a fresh transaction after the production parser committed.
    conn.commit()
    saved=one(conn,"""SELECT row_count,raw_data_id FROM d_root_project_mid_db_financialanalysis.financial_bill_daily_batch
        WHERE platform='PDD' AND shop_id=:mall AND bill_date=:day""",**scope)
    full=bool(saved and saved['raw_data_id']==snapshot)
    return dict(receipt,status='completed' if full else 'failed',snapshot_id=snapshot,
                full_scope_verified=full,platform_empty=full and saved['row_count']==0,
                reason='已执行原生产解析；验收该店铺该日的账单批次')


if __name__=='__main__':
    packet=json.loads(sys.stdin.read())
    try:
        result=run(packet)
    except Exception as exc:
        result=dict(status='blocked' if packet['phase']=='check' else 'uncertain',
                    reason='本机生产账单入口异常：'+type(exc).__name__)
    print('PDD_RECEIPT '+json.dumps(result,ensure_ascii=True))
