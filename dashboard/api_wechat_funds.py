"""Use the gateway's existing WeChat funds recovery for one reserved shop/day."""
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import text

from scripts import repair_wechat_funds_availability as native
from src.domains.department_distribution import wechat_funds_bulk as bulk


def wait(reason):
    return {'status': 'wait', 'until': (datetime.now(timezone.utc)+timedelta(minutes=5)).isoformat(),
            'reason': reason}


def current(conn, req):
    scope = req['scope']
    return conn.execute(text("""
        SELECT s.account_id,s.account_name,s.period,s.job_code
        FROM data_availability_status s JOIN availability_backfill_job j
          ON j.id=:ref AND j.source_type=s.source_type AND j.job_code=s.job_code
          AND j.table_name=s.table_name AND j.period=s.period AND j.account_id=s.account_id
          AND j.active=1 AND j.state='AUTO_HELD'
        WHERE s.id=:ledger AND s.source_type='api' AND s.table_name='wechat_funds_flow'
          AND s.period_type='day' AND s.state='UNKNOWN'
          AND s.account_id=:account AND s.period=:day AND s.job_code=:job
    """), {'ref': req['ref'], 'ledger': scope['ledger_id'], 'account': scope['account_id'],
           'day': scope['business_day'], 'job': scope['job_code']}).mappings().one_or_none()


def run(req):
    if req['phase'] not in {'check','execute'} or req['scope']['job_code'].split('@',1)[0] != native.m.JOB:
        raise ValueError('unexpected scope')
    native.BASE = Path.cwd()
    repair = native.Repair()
    with repair.task.connect() as conn:
        row = current(conn,req)
        if not row:
            return {'status': 'blocked', 'reason': '原台账或回补占位已变化'}
        day = date.fromisoformat(row['period'])
        if day >= datetime.now(timezone(timedelta(hours=8))).date():
            return wait('业务日尚未结束')
        shop = repair.shops.get(str(row['account_id']))
        if not shop:
            return {'status': 'blocked', 'reason': '生产配置未找到同一店铺'}
        source = str(shop['source_platform_id'])
        lock = f'availability:wechat-funds:{source}:{day}'
        if conn.scalar(text('SELECT GET_LOCK(:lock,0)'), {'lock': lock}) != 1:
            return wait('同店同日的回补已占用')
        try:
            active = conn.scalar(text("""SELECT 1 FROM task_run
                WHERE job_code=:job AND biz_date=:day AND status NOT IN
                ('SUCCEEDED','DEAD_LETTER','FAILED','CANCELLED','CANCELED','COMPLETED') LIMIT 1"""),
                {'job': native.m.JOB, 'day': day})
            if active:
                return wait('该业务日已有生产作业运行')
            if req['phase'] == 'check':
                return dict(status='ready', database='d_root_project_mid_db_financialanalysis',
                            table='wechat_funds_flow', account_column='shop_id', account_value=source,
                            date_column='bookkeeping_time', account_binding='生产 platform_store_config 的 WECHAT 店铺映射',
                            entry='Repair.scope 按店铺与业务日恢复资金流水及关联费用',
                            locking='回补队列占位、店日互斥及同日生产任务终态核对')
            if req['previous']['plan']['account_value'] != source:
                return {'status': 'blocked', 'reason': '执行前发现生产店铺映射已变更'}
            return recover(conn, repair, req, row, source, day)
        finally:
            conn.execute(text('SELECT RELEASE_LOCK(:lock)'), {'lock': lock})


def day_targets(states, flows, day):
    on_day = {key: value for key,value in states.items() if value['bookkeeping_time'].date()==day}
    for key in flows.values():
        value = states[key]
        if key not in on_day and value['flow_raw_data_id']!=0:
            raise ValueError('existing funds detail belongs to a different date')
        on_day[key]=value  # Native transaction seeds new flow rows with raw ID zero.
    return on_day,flows


def recover(conn, repair, req, row, source, day):
    project = repair.project
    load_targets = bulk.load_targets

    def scoped_project(raws):
        batch = list(raws)
        if any(str(raw['mall_id']) != source for raw in batch):
            raise ValueError('projection shop differs from the reserved shop')
        if any(native.m.flow_row(raw)['bookkeeping_time'].date()!=day for raw in batch
               if raw['api_name'] in native.m.FLOW_APIS):
            raise ValueError('funds detail differs from the reserved date')
        return project(batch)

    def scoped_targets(connection, operations):
        # Keep the native writer and its per-shop transaction. A fee snapshot is order-scoped,
        # so filter the locked target rows before the writer merges and persists them.
        return day_targets(*load_targets(connection, operations),day)

    repair.project = scoped_project
    conn.commit()
    if not current(conn, req):
        return {'status': 'blocked', 'reason': '执行前发现台账或占位已变更'}
    bulk.load_targets = scoped_targets
    try:
        result = repair.scope(dict(account_id=row['account_id'], account_name=row['account_name'], period=row['period']))
    finally:
        bulk.load_targets = load_targets
    verified = result.get('result') == 'VERIFIED'
    return dict(status='completed' if verified else 'failed', run_id=req['ref'], started=True, terminal=True,
                full_scope_verified=verified, platform_empty=verified and result.get('flows') == 0,
                reason='原资金流水入口已核实源明细、费用与目标覆盖率' if verified else
                       '原资金流水入口未通过验收：'+str(result.get('error_type') or result.get('stage') or 'unknown'),
                solution={'applicability': '视频号资金流水未完成且可由原入口核对单店、单日的完整源流水与费用。',
                          'steps': ['从台账和生产店铺配置确认业务键，检查同日生产任务终态与回补占用。',
                                    '用原资金流水入口复用留存列表、明细和费用凭据，只补缺失部分。',
                                    '同一订单跨日时，在原交易内将费用投影限定到待修日期。',
                                    '核对源流水覆盖率，通过原生产入口上报并回查台账。']})


if __name__ == '__main__':
    request = json.loads(sys.stdin.read())
    try:
        receipt = run(request)
    except Exception as error:
        receipt = dict(status='blocked' if request['phase']=='check' else 'uncertain',
                       reason='原资金流水入口异常：'+type(error).__name__)
    print('WECHAT_RECEIPT '+json.dumps(receipt,ensure_ascii=True),flush=True)
