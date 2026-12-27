"""One source export for consecutive daily gaps. The source must confirm support before launch."""
import json
import re
import backfill_rollout
import executor_watch
import task_budget
import tracking_scope
import time
from datetime import date, datetime, timedelta

import executor_policy
import h_owner
import h_result
import i_dispatch_slots
import i_result
import i_runs
import order_checkpoint
import receipt_backfills
from repair_policy import repair_deferred
from routes import collection_excluded, ledger_account_id
from unknown_notice import plain_reason
from unknown_watch import COOLDOWN, identity, in_current_intake


# Keep each request within the finance endpoint's businessDates limit.
MAX_DAYS = 31

# These two K jobs publish a job-level failure row in addition to the shop rows.
AGGREGATES = {
    ('douyin-buyin-alliance-order','douyin_jingxuanlianmeng_alliance_order_detail'),
    ('douyin-buyin-service-fee-finance','douyin_jingxuanlianmeng_team_service_fee_order_daily'),
}


def aggregate(req):
    scope = req['scope']
    return (req['source']=='rpa_K' and scope['account_id'] is None and scope['account_name'] is None
            and (scope['job_code'],scope['table']) in AGGREGATES and req.get('reason')=='job_failed')


def supports_request(req):
    scope = req['scope']
    if (req['phase'] != 'execute' or req.get('pilot') or not req.get('automatic_report_day')
            or req['period_type'] != 'day' or not (req.get('i_owner') or req.get('h_owner'))
            or not scope['job_code'] or (scope['account_id'] is None and not (scope['account_name'] or '').strip()
                                         and not aggregate(req))
            or (scope['account_name'] or '').endswith('[task]')):
        return False
    # Dedicated receivers and D's fixed windows have separate execution contracts.
    table = scope['table'].split('.')[-1]
    if req['source']=='rpa_C' and (
            (table in ('wechat_shop_live_ad_daily_data','wechat_shop_product_managed_daily_data')
             and scope['job_code'].startswith('weixin-spend.'))
            or (table=='alimama_universal_campaign_data' and scope['job_code'].startswith('alimama_reports.'))):
        # These entry points accept two dates but submit one platform request per day.
        return False
    if req['source'] == 'rpa_D':
        if scope['job_code']=='voyage:shopee_vn_sales_orders':
            from h_dispatch_slots import D_VN_SHOPEE
            return (table=='shopee_vn_sales_order_record'
                    and (str(scope['account_id']),scope['account_name'])==D_VN_SHOPEE
                    and req.get('d_collection')=='shopee_desktop')
        return scope['job_code'] in ('voyage:amazon_uk_orders', 'voyage:amazon_us_orders')
    if req['source'] == 'rpa_G' and table == 'pdd_financial_cash_flow':
        return False
    return req['source'] in ('rpa_C','rpa_G','rpa_H','rpa_I','rpa_K')


def matches(row, req):
    scope = req['scope']
    return (row and row['state']=='UNKNOWN' and row['source_type']==req['source']
            and row['job_code']==scope['job_code'] and row['table_name']==scope['table']
            and row['period_type']=='day' and (not aggregate(req) or row.get('reason')=='job_failed')
            and 'business_day_open' not in str(row.get('reason')).lower()
            and str(row['reported_at'])[:10]==req['automatic_report_day']
            and ledger_account_id(row)==scope['account_id'] and row['account_name']==scope['account_name']
            and not collection_excluded(row) and not executor_policy.pause(row,{})
            and not i_dispatch_slots.pending_order_match(row)
            and not repair_deferred(row,{},'repair')
            and 'attribution_incomplete' not in str(row.get('reason')).lower())


def _exclusive_wait(req, prior):
    """Only a finished read of this exact scheduled range can be shared again."""
    result=prior.get('result') or {}
    turn=prior.get('source_turn') or {}
    receipt=prior.get('phase_receipt') or {}
    scope=req['scope']
    ref=prior.get('range_ref')
    if (not all(isinstance(item,dict) for item in (result,turn,receipt))
            or prior.get('cg_exclusive') is not True or not ref or result.get('ref')!=ref
            or result.get('source_type')!=req['source'] or result.get('status')!='wait'
            or result.get('reason_code') not in ('scheduled_task_running','scheduled_receipt_pending')
            or result.get('observation_only') is not True or result.get('activity')!='review_only'
            or result.get('started') is not False or result.get('production_unchanged') is False
            or not result.get('scheduled_run_id') or i_result.pending_deployment(result) or task_budget.in_flight(result)
            or result.get('account_name',scope.get('account_name'))!=scope.get('account_name')
            or any(result.get(k) for k in ('run_id','submitted','queued','repair_used','code_changes',
                                           'change_id','needs_repair','access_failure','pending_write'))
            or any(prior.get(k) for k in ('credential_pause','order_checkpoint','access_failure','patch'))
            or any(k not in result or result[k]!=scope[k] for k in ('job_code','table','account_id'))
            or not receipt.get('session') or receipt.get('receiver')!=req['source'] or not receipt.get('request_id')
            or turn.get('peer')!=req['source'] or turn.get('session_id')!=receipt['session']
            or type(turn.get('turns')) is not int or turn['turns']<1):
        return None
    try:
        start,end=(date.fromisoformat(result[k]) for k in ('window_start','window_end'))
    except (KeyError,TypeError,ValueError):
        return None
    if 0<(end-start).days<MAX_DAYS:
        return (start.isoformat(),end.isoformat(),ref,result['scheduled_run_id'],
                receipt['request_id'],receipt['session'],turn['turns'])


def pending_cohort(db,req,gap,now):
    """Briefly wait for a sibling's cooldown only while the whole original set still matches."""
    if not (req.get('previous') or {}).get('cg_exclusive'):
        return False
    # This check can only defer a single day. Actual planning still checks every delivery.
    return bool(plan(db,req,gap,now,bool(req.get('indexed_since')),lambda *_:False,_pending=True))


def plan(db, req, gap, now, indexed, overlaps, *, _pending=False):
    """Called under the reservation lock, including a second check before submission."""
    if not supports_request(req) or req['previous'].get('pair_ref'):
        return None
    exclusive=None
    if req['previous'].get('cg_exclusive'):
        if (req['source'] not in ('rpa_C','rpa_G') or req.get('h_parallel') or req.get('phase_contract')!=3
                or req.get('_tracking_only') or not backfill_rollout.enabled(req['source'])
                or not isinstance(req.get('i_owner'),dict) or not req['i_owner'].get('ordinary')
                or not (exclusive:=_exclusive_wait(req,req['previous']))):
            return None
    shared_clock=None
    waiting=False
    if aggregate(req) and db.execute("""SELECT 1 FROM automatic_pause
            WHERE source=? AND table_name=?""",(gap['source'],gap['tbl'])).fetchone():
        return None
    try:
        anchor = date.fromisoformat(gap['period'])
    except (ValueError, TypeError):
        return None
    days = {}
    tracked=tracking_scope.snapshot(db)
    for g in db.execute("""SELECT g.*,h.id AS prior_id,h.evidence
            FROM eligible_gap g LEFT JOIN history h ON h.rowid=(
                SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
            WHERE g.source=? AND g.tbl=? AND g.state IN ('waiting','assigned')
              AND g.period BETWEEN date(?,'-30 days') AND date(?,'+30 days')
              AND substr(json_extract(g.payload,'$.reported_at'),1,10)=?
              AND (?=0 OR g.id IN (SELECT gap_id FROM indexed_gap))""",
            (gap['source'],gap['tbl'],gap['period'],gap['period'],req['automatic_report_day'],indexed)):
        row = json.loads(g['payload'])
        if not matches(row,req) or g['identity'] != identity(row) or not in_current_intake(row,now):
            continue
        prior = json.loads(g['evidence'] or '{}')
        day = g['period']
        if exclusive:
            if not exclusive[0]<=day<=exclusive[1]:
                continue
            if (_exclusive_wait(req,prior)!=exclusive or prior['result'].get('ledger_id')!=g['ledger']
                    or prior['result'].get('business_day')!=day
                    or g['prior_id'] not in (exclusive[2],f"{exclusive[2]}-{g['id']}")
                    or task_budget.due(db,g['id'],now)):
                return None
            clock=db.execute("""SELECT started,deadline FROM task_clock
                                WHERE gap_id=? AND expired_at IS NULL AND deadline>?""",(g['id'],now)).fetchone()
            if (not clock or shared_clock and shared_clock!=tuple(clock) or g['due']>=clock[1]
                    or req.get('task_deadline',clock[1])!=clock[1]):
                return None
            shared_clock=tuple(clock)
            if g['due']>now:
                if not _pending or g['due']>now+COOLDOWN:
                    return None
                waiting=True
        if (day in days or g['notified'] or g['attempts'] != gap['attempts']
                or (g['id'] != gap['id'] and (g['state']!='waiting' or not _pending and g['due']>now))
                or executor_policy.pause(row,prior) or repair_deferred(row,prior,'repair')
                or any(prior.get(k) for k in ('pending_case','inplace_fix','repair_attempts','repair_rounds',
                    'preflight_repair','confirmed_defect','patch','h_round_final','access_final','pending_revision',
                    'd_isolation_failed','deployment_pending'))
                or prior.get('pair_ref') or (prior.get('cg_exclusive') and not exclusive)
                or prior.get('access_failure') != req['previous'].get('access_failure')
                or prior.get('order_checkpoint')!=req['previous'].get('order_checkpoint')
                or (tracked and tracking_scope.guards(tracked,tracking_scope.preview(row)) is None)
                or overlaps(db,g) or (g['source'] in ('rpa_I','rpa_G') and
                    (i_runs.shared(db,g) or i_runs.known(db,g['id']) != req.get('known_runs',{})))):
            days[day] = None
            continue
        limit = prior.get('range_limit',MAX_DAYS)
        if req['source']=='rpa_D' and req['scope']['job_code']=='voyage:shopee_vn_sales_orders':
            limit = min(30,limit)
        days[day] = (dict(id=g['id'],ledger=g['ledger'],reported=row['reported_at'],prior=g['prior_id']),limit)
    if not days.get(gap['period']):
        return None
    member, limit = days[gap['period']]
    members = {gap['period']:member}
    for direction in (-1,1):
        day = anchor
        while len(members) < limit:
            day += timedelta(days=direction)
            item = days.get(day.isoformat())
            if not item or item[1] != limit:
                break
            members[day.isoformat()] = item[0]
    if len(members)>1:
        if (exclusive and (min(members),max(members))!=exclusive[:2]) or (_pending and not waiting):
            return None
        if req['previous'].get('order_checkpoint') and not order_checkpoint.ready(db,req['previous'],members,now):
            return None
        return dict(start=min(members),end=max(members),indexed=indexed,attempts=gap['attempts'],
                    members=dict(sorted(members.items())))


def partition_shops(batch, anchor, rows):
    """Narrow an aggregate reservation before its first send. Never expand it."""
    shops = {day:{} for day in batch['members']}
    for row in rows:
        day = row['period']
        if day not in shops:
            continue
        account = row['account_id']
        if account is None or account in shops[day]:
            return None
        shops[day][account] = row['state'] in ('READY','EMPTY')
    expected = shops[anchor]
    if not expected:
        return None
    days = sorted(shops)
    first = last = days.index(anchor)
    while first and shops[days[first-1]]==expected:
        first -= 1
    while last+1<len(days) and shops[days[last+1]]==expected:
        last += 1
    return dict(batch,start=days[first],end=days[last],
                members={d:batch['members'][d] for d in days[first:last+1]},
                verify_existing=any(expected.values()),shop_count=len(expected))


def instruction(req):
    batch = req['range_batch']
    targets = {day:m['ledger'] for day,m in batch['members'].items()}
    action = ('仅只读追查此前整批作业，禁止重新执行。' if req['phase']=='audit' else
        '启动前逐日核对同一店铺、任务、表、台账仍为北京时间今天或昨天上报的 UNKNOWN，无在途、冲突、暂停或重复导出。'
        '先查本机原程序和平台实际能力。仅在确认可按下列完整日期一次导出、原入口安全按日入库及上报时，'
        '持原锁一次采集整个区间。禁止逐日循环、扩大范围、删后重插或只跑首日。'
        '已经确认程序缺陷且整批未启动、未修改生产时，直接按整批返回 blocked、started=false、'
        'production_unchanged=true、needs_repair=true、reason_code=collector_defect 和'
        ' defect_evidence（file、limitation、test），不附 daily，不按区间不支持拆单。'
        '若不支持或无法证实区间能力，或需先按日核对未计次作业，确认没有提交、排队、写入或代码改动后，'
        '返回 status=wait,reason_code=range_unsupported,started=false,production_unchanged=true,'
        'confirmed_not_started=true,reason 和 max_days（若有较小上限填实际天数，否则填1），主控会拆单。历史作业放到拆单后逐日核对。'
        '拆单请在顶层写明 source_type、job_code、account_id、table，无需 daily 或历史作业编号。'
        'account_id 原样复制 scope.account_id，空值用 null，勿用店名括号内的标识替代。'
        '登录、等待和锁忙仍按原规则，确认代码缺陷按原流程转独占修复，不为合并改码。')
    if req['phase']=='execute' and req.get('previous',{}).get('order_checkpoint'):
        action=order_checkpoint.instruction(req['previous']['order_checkpoint'])
    if req['phase']=='execute' and req['source'] in ('rpa_C','rpa_G') and backfill_rollout.enabled(req['source']):
        action+=('若同一原定时作业仍覆盖整批，禁止另起采集。只读核对整批一次，返回 wait、'
                 'reason_code=scheduled_task_running、started=false、activity=review_only、observation_only=true，'
                 '附真实 scheduled_run_id、ref、source_type、job_code、account_id、table、window_start、window_end。'
                 '原任务未结束仍须遵守独占与原截止时间，严禁重启或延长。')
    identity_rule = ('这些是同一原作业的汇总失败记录。只在逐日核实原任务配置、授权店铺集合完全相同且无暂停、'
                     '确需采集时合并。按原范围逐店核验结果，附 shop_scope_verified=true。禁止从空账号推定全店。'
                     if aggregate(req) else '')
    if batch.get('verify_existing'):
        action = ('本批已有店铺上报有效结果。下文关于执行、登录或修复的指令不适用，本次严格只读核对原作业，'
                  '禁止登录、重新导出、采集、修改代码、写库或改台账。核实原区间作业、逐店日期与原表是否一致。'
                  '不同原作业覆盖时 original_run_id 填真实作业号清单并在 evidence 写明日期对应关系。'
                  '有任何日期仍缺数据或不确定时返回 wait、started=false、observation_only=true 和原因，不拆单重跑。')
    return ('本单为多日回补。scope.business_day 和 ledger_id 只定位主记录，实际授权日期及台账号为 '
            + json.dumps(targets,ensure_ascii=False) + '。' + identity_rule + action +
            '若已结束的原定时作业已覆盖并核实全部日期，禁止再运行。返回 completed、started=false、'
            'terminal=true、scheduled_recovery=true、original_run_id、逐日核验依据 evidence、目标区间和 daily，'
            '不填本次 run_id。仅在允许执行时，部分已恢复且本单未提交才按 range_unsupported 安全拆单。'
            '执行端按日验证原表、回执和台账。已启动且结束只返回一个 JSON，保留 ref、真实 run_id、started=true、'
            'terminal=true、status、plan 等原字段，附 window_start、window_end（含首尾），'
            'daily 为日期到该日结果的对象，每日含 ledger_id、availability（READY、EMPTY 或 UNKNOWN）、'
            'reason、round_finished，按实际提供 rows_count 及 affected_business_dates。'
            '各日期原因不同的，在对应日期分别提供 reason_code、defect_evidence 或登录、限流及截止时间等证据。'
            '配套表按日返回 ledger_ids 与 evidence。仅当所有日均已补齐或确认无数据时才在顶层汇总核算日。'
            '单次失败仍可再试的日期填 UNKNOWN 和 round_finished=false。缺证据只追查原单，不得推断全批成功。\n')


class Unconfirmed(Exception):
    """Roll back every day if even one needs a read-only follow-up."""


def scheduled_days(req,result):
    """Translate C's verified daily row map. Never infer an empty day from zero rows."""
    scope=req['scope']
    batch=req['range_batch']
    days=batch['members']
    counts=result.get('daily_rows_count')
    plan=result.get('plan')
    if (req.get('source')!='rpa_C' or not req.get('i_owner')
            or not scope['job_code'].startswith('pdd_orders_refresh.')
            or scope['table'].split('.')[-1]!='pdd_sales_order_detail'
            or not isinstance(plan,dict) or plan.get('table')!='pdd_sales_order_detail'
            or result.get('source_type')!='rpa_C' or result.get('ledger_id')!=scope['ledger_id']
            or result.get('availability')!='READY' or result.get('round_finished') is not True
            or result.get('original_ref')!=req['ref'] or result.get('attempts')!=0
            or result.get('code_changes') or result.get('local_update')
            or executor_watch.contradicts_absence(result)
            or not isinstance(result.get('original_run_id'),str) or not result['original_run_id'].strip()
            or not isinstance(counts,dict) or counts.keys()!=days.keys()
            or any(type(n) is not int or n<=0 for n in counts.values())
            or type(result.get('rows_count')) is not int or sum(counts.values())!=result['rows_count']
            or result.get('affected_business_dates')!=sorted(days)
            or any(result.get(k)!=0 for k in ('failed_order_count','skipped_order_count','pending_order_count'))):
        raise Unconfirmed
    return {day:dict(ledger_id=member['ledger'],availability='READY',rows_count=counts[day])
            for day,member in days.items()}


def observation_scope_matches(req, result):
    """Qianniu may put all four scope fields in the original schedule evidence."""
    scope=req['scope']
    expected={k:scope[k] for k in ('job_code','account_id','table')}
    expected['source_type']=req['source']
    keys=('job_code','account_id','source_type')
    if any(k in result and str(result[k])!=str(v) for k,v in expected.items()):
        return False
    if all(k in result for k in keys):
        return True
    ev=result.get('evidence')
    if (scope['job_code']!='qianniu-expense-daily-summary'
            or scope['table']!='qianniu_expense_daily_summary' or not isinstance(ev,dict)
            or any(str(ev.get(k))!=str(v) for k,v in expected.items())
            or set(ev)-{'entry','dispatch','export','original_run_id','original_finished_at','reported_at',
                        'source_type','account_id','job_code','table','process','submission'}
            or not ev.get('process') or not ev.get('submission') or not ev.get('original_finished_at')
            or not re.fullmatch(r'[0-9]{8}T[0-9]{6}-[a-f0-9]{8}',str(ev.get('original_run_id')))
            or ev['original_run_id'][:8]!=str(req.get('automatic_report_day','')).replace('-','')
            or any(result.get(k) for k in ('scheduled_export_pending','export_pending','original_ref',
                                           'pending_transaction','browser_active','lock_held'))):
        return False
    from datetime import datetime, timezone
    beijing=timezone(timedelta(hours=8))
    def instant(value):
        at=datetime.fromisoformat(str(value))
        return at if at.tzinfo else at.replace(tzinfo=beijing)
    try:
        reported=instant(ev.get('reported_at'))
        finished=instant(ev.get('original_finished_at'))
        return (finished<=reported and finished.astimezone(beijing).date().isoformat()==req.get('automatic_report_day')
                and all(instant(m['reported'])==reported for m in req['range_batch']['members'].values()))
    except (ValueError,OverflowError):
        return False


def observation_only_split(req, result):
    """A scoped read of old UNKNOWN counts can accompany an unstarted I range.
    Never treat the counts as a collection receipt or an actual attempt.
    """
    batch = req['range_batch']
    days = result.get('daily')
    if (req['source'] != 'rpa_I' or req['phase'] != 'execute'
            or result.get('ref') != req['ref'] or result.get('status') != 'wait'
            or result.get('observation_only') is not True or result.get('activity') != 'review_only'
            or result.get('availability') != 'UNKNOWN' or result.get('round_finished') is not False
            or result.get('window_start') != batch['start'] or result.get('window_end') != batch['end']
            or not observation_scope_matches(req,result) or not result.get('evidence')
            or not isinstance(days,dict) or days.keys() != batch['members'].keys()
            or any(result.get(k) for k in ('scheduled_recovery','original_run_id','code_changes',
                   'attempts','terminal','batch_id','affected_business_dates','job_id'))
            or task_budget.in_flight(result) or not split_limit(result,len(days))):
        return False
    for day, item in days.items():
        if (not isinstance(item,dict) or set(item) != {'ledger_id','availability','rows_count','reason','round_finished'}
                or item['ledger_id'] != batch['members'][day]['ledger']
                or item['availability'] != 'UNKNOWN' or item['round_finished'] is not False
                or type(item['rows_count']) is not int or item['rows_count'] < 0 or not item['reason']):
            return False
    return True


def c_order_split_alias(req,result):
    """Only reconcile the shop suffix on an explicitly unstarted split, never a business result."""
    scope=req['scope']
    batch=req['range_batch']
    evidence=result.get('evidence')
    if (req['source']!='rpa_C' or req['phase']!='execute' or scope['account_id'] is not None
            or scope['table']!='pdd_sales_order_detail' or not str(scope['job_code']).startswith('pdd_orders_refresh.')
            or result.get('ref')!=req['ref'] or result.get('source_type')!=req['source']
            or any(result.get(k)!=scope[k] for k in ('table','job_code'))
            or result.get('window_start')!=batch['start'] or result.get('window_end')!=batch['end']
            or not isinstance(evidence,dict) or not scope.get('account_name')
            or evidence.get('account_name')!=scope['account_name'] or evidence.get('table')!=scope['table']
            or result.get('activity')!='review_only' or result.get('observation_only') is not True
            or result.get('status')!='wait' or result.get('reason_code')!='range_unsupported'
            or result.get('deployment_status')!='unchanged' or task_budget.in_flight(result)
            or any(result.get(k) for k in ('attempts','code_changes','original_run_id','daily','scheduled_recovery',
                                           'database_written','deployed','pending_transaction'))):
        return False
    match=re.fullmatch(r'[^\[\]]+\[([A-Za-z0-9_.-]+)\]',scope['account_name'])
    return bool(match and result.get('account_id')==match[1] and split_limit(result,len(batch['members'])))


def daily_results(req, result):
    batch = req['range_batch']
    scope = req['scope']
    if result.get('account_id') is not None and c_order_split_alias(req,result):
        result=dict(result,account_id=scope['account_id'])
    if batch.get('verify_existing') and (result.get('started') is not False or result.get('run_id')
            or result.get('reason_code')=='range_unsupported' or result.get('repair_used')
            or result.get('change_id') or result.get('production_unchanged') is False):
        raise Unconfirmed
    if (result.get('original_ref',result.get('ref')) != req['ref']
            or result.get('source_type',req['source']) != req['source']
            or any(str(result.get(k,scope[k])) != str(scope[k]) for k in
                   ('ledger_id','job_code','account_id','business_day','table'))
            or result.get('runs') or i_result.pending_deployment(result)):
        raise Unconfirmed
    if result.get('status') in ('wait','blocked') and result.get('started') is False and not result.get('run_id'):
        if (result.get('production_unchanged') is False
                or result.get('daily') and not observation_only_split(req,result)):
            raise Unconfirmed
        return {day:result for day in batch['members']}
    daily = result.get('daily')
    scheduled = result.get('scheduled_recovery') is True
    run = result.get('run_id')
    if scheduled:
        if 'daily' not in result and 'daily_rows_count' in result:
            daily=scheduled_days(req,result)
        if (result.get('started') is not False or run or not result.get('original_run_id')
                or not result.get('evidence') or result.get('status')!='completed'
                or result.get('repair_used') or result.get('change_id')):
            raise Unconfirmed
    elif (result.get('started') is not True or not isinstance(run,(str,int)) or isinstance(run,bool)
          or not str(run or '').strip() or result.get('confirmed_not_started')):
        raise Unconfirmed
    if result.get('backfill_runs'):
        # The I owner may include its per-day terminal run ledger in an
        # otherwise valid range receipt.  Validate that evidence against the
        # requested range before ignoring it for the per-day state transition.
        # Older receivers omit window_start/window_end, so the exact daily key
        # set is the authoritative range boundary in that case.
        records = result.get('backfill_runs')
        if (not isinstance(records, list) or not records
                or any(not isinstance(item, dict)
                       or str(item.get('run_id')) != str(run)
                       or item.get('started') is not True
                       or item.get('terminal') is not True
                       or item.get('status') not in ('completed', 'failed')
                       or item.get('job_code', scope['job_code']) != scope['job_code']
                       or str(item.get('account_id', scope['account_id'])) != str(scope['account_id'])
                       or not isinstance(item.get('ledger_ids'), list)
                       or not any(member['ledger'] in item['ledger_ids'] for member in batch['members'].values())
                       for item in records)):
            raise Unconfirmed
    window_start = result.get('window_start', batch['start'])
    window_end = result.get('window_end', batch['end'])
    # Receivers use these fields for the actual execution interval.  Older
    # receivers used the business-date bounds, so accept both formats while
    # still requiring a parseable, ordered execution interval.
    window_ok = window_start == batch['start'] and window_end == batch['end']
    if not window_ok:
        try:
            start_text, end_text = str(window_start), str(window_end)
            # A date-only value is a business bound.  Only the timestamp form
            # may differ from the requested business-date range.
            if 'T' in start_text and 'T' in end_text:
                started_at = datetime.fromisoformat(start_text)
                ended_at = datetime.fromisoformat(end_text)
                window_ok = started_at <= ended_at
        except (TypeError, ValueError, OverflowError):
            window_ok = False
    if (not h_result.terminal(result) or result.get('terminal') is not True
            or (aggregate(req) and result.get('shop_scope_verified') is not True)
            or not window_ok
            or not isinstance(daily,dict) or daily.keys() != batch['members'].keys()):
        raise Unconfirmed
    outcomes = {}
    statuses = {'READY':'completed','EMPTY':'empty','UNKNOWN':'failed'}
    for day, member in batch['members'].items():
        entry = daily[day]
        if (not isinstance(entry,dict) or str(entry.get('ledger_id')) != str(member['ledger'])
                or not isinstance(entry.get('availability'),str) or entry['availability'] not in statuses
                or str(entry.get('run_id',run)) != str(run)
                or entry.get('business_day',day) != day or entry.get('started',result['started']) is not result['started']
                or any(str(entry.get(k,scope[k])) != str(scope[k]) for k in ('job_code','account_id','table'))
                or entry.get('terminal',True) is not True):
            raise Unconfirmed
        state = entry['availability']
        if (entry.get('status',statuses[state]) != statuses[state]
                or (state=='UNKNOWN' and (scheduled or type(entry.get('round_finished')) is not bool))
                or (state=='EMPTY' and entry.get('rows_count') not in (0,None))):
            raise Unconfirmed
        item = dict(result,status=statuses[state],run_id=None if scheduled else str(run),business_day=day,
                    ledger_id=member['ledger'],availability=state,platform_empty=state=='EMPTY',
                    round_finished=state!='UNKNOWN' or entry['round_finished'])
        for k in ('daily','backfill_runs','ledger_ids','rows_count','summary','affected_business_dates'):
            item.pop(k,None)
        for k in ('reason','rows_count','affected_business_dates','ledger_ids','evidence'):
            if k in entry:
                item[k] = entry[k]
        # Never attach another day's defect to a login failure or a success.
        # Preserve batch-level restrictions even if the per-day reply omits them.
        if state!='UNKNOWN' or any(k in entry for k in ('reason_code','defect_evidence',
                'access_failure','external_blocker','permission_denied','failure_kind','needs_repair')):
            for k in ('reason_code','defect_evidence','needs_repair'):
                item.pop(k,None)
        if state=='UNKNOWN':
            for k in ('reason_code','defect_evidence','access_failure','external_blocker',
                      'permission_denied','failure_kind','lock_held','pending_job'):
                if entry.get(k):
                    item[k]=entry[k]
            if entry.get('until'):
                if item.get('until'):
                    try:
                        item['until']=max(item['until'],entry['until'],key=datetime.fromisoformat)
                    except (ValueError,TypeError,OverflowError):
                        raise Unconfirmed
                else:
                    item['until']=entry['until']
        outcomes[day] = item
    return outcomes


def split_limit(result, size):
    # A busy job, uncertain launch, or account failure is never a capability decision.
    if result.get('reason_code') != 'range_unsupported':
        return None
    if (result.get('status') not in ('wait','blocked') or result.get('started') is not False
            or result.get('confirmed_not_started') is not True or result.get('production_unchanged') is not True
            or any(result.get(k) for k in ('run_id','queued','submitted','access_failure','repair_used',
                'change_id','modified_files','needs_repair','inplace_fix')) or executor_policy.credentials(result)
            or h_owner.access_reason(result)):
        raise Unconfirmed
    limit = result.get('max_days')
    return limit if type(limit) is int and 0 < limit < size else 1


def notify_final(db, req, result, finals, now, finance):
    if not finals:
        return
    ref = req['source'][-1].lower()+'-result-range-'+req['ref']
    ids = [g['id'] for g,_,_ in finals]
    sample = finals[0][0]
    account = '原作业店铺汇总' if aggregate(req) else req['scope']['account_name'] or req['scope']['account_id']
    lines = [f"{req['source'][-1]} 机多日回补结果",f"{account}｜{sample['tbl']}"]
    success = []
    groups = {}
    for g,info,state in finals:
        item = info['result']
        if state=='closed':
            label = '确认无数据' if item['status']=='empty' else '已补齐'
            success.append((g,item))
        else:
            label = '未补齐，'+plain_reason(item.get('reason') or item.get('reason_code'))
        groups.setdefault(label,[]).append(g['period'])
    lines.extend(label+'｜'+'、'.join(days) for label,days in groups.items())
    attempts = db.execute('SELECT attempts FROM gap WHERE id=?',(sample['id'],)).fetchone()[0]
    changes = result.get('code_changes')
    changed = f'{changes} 次' if type(changes) is int and changes>=0 else '次数未确认'
    if result.get('scheduled_recovery') is True:
        lines.append('原定时作业已覆盖，本次没有重复回补。')
    else:
        lines.append(f'每个日期回补 {attempts} 次（含改代码后重试），代码修改{changed}。')
    db.execute('INSERT INTO notification(id,gaps,body) VALUES(?,?,?)',(ref,json.dumps(ids),'\n'.join(lines)))
    db.executemany('UPDATE gap SET notified=? WHERE id=?',[(ref,i) for i in ids])
    if not finance or not success or result.get('started') is not True:
        return
    # Never submit failed days, or infer accounting dates when they differ from collection dates.
    g = success[0][0]
    plan = receipt_backfills.owner_plan(json.loads(g['payload']),req,result)
    sources = getattr(finance,'sources',receipt_backfills.SOURCES)
    try:
        affected = result.get('affected_business_dates')
        if not affected or len(success)!=len(req['range_batch']['members']):
            dates = set()
            for day_gap,item in success:
                if affected and not item.get('affected_business_dates'):
                    raise ValueError('部分成功时需要按日核实核算日')
                change = receipt_backfills.scope(plan,day_gap['period'],item.get('affected_business_dates'),sources=sources)
                dates.update(change['businessDates'])
            affected = sorted(dates)
    except (TypeError,ValueError,OverflowError):
        plan,affected = {},None
    receipt_backfills.register(db,ref,plan,g['period'],now,affected=affected,sources=sources)


def recovered_observation(db, req, reply):
    """Only reconcile a read-only Qianniu split after every original ledger has recovered.
    An old scheduled run ID belongs to the observation, never to a new backfill.
    """
    scope=req['scope']
    historical=reply.get('original_run_id')
    if (req.get('source')!='rpa_I' or req.get('phase')!='execute'
            or scope.get('job_code')!='qianniu-expense-daily-summary'
            or scope.get('table')!='qianniu_expense_daily_summary'
            or reply.get('reason_code')!='range_unsupported' or reply.get('run_id')
            or not isinstance(historical,str) or not re.fullmatch(r'[0-9]{8}T[0-9]{6}-[a-f0-9]{8}',historical)
            or historical[:8] != str(req.get('automatic_report_day','')).replace('-','')
            or reply.get('max_days')!=1 or not reply.get('daily')
            or any(reply.get(k) for k in ('scheduled_export_pending','export_pending','original_ref',
                                          'pending_transaction','browser_active','lock_held'))):
        return reply
    for day,m in req['range_batch']['members'].items():
        g=db.execute("SELECT payload FROM gap WHERE id=? AND ledger=? AND period=? AND state='recovered'",
                     (m['id'],m['ledger'],day)).fetchone()
        if not g:
            return reply
        row=json.loads(g[0])
        if (row.get('id')!=m['ledger'] or row.get('period')!=day or not matches(row,req)
                or str(row['reported_at'])!=str(m['reported'])):
            return reply
    # Fill only absent scope fields from the matched immutable queue snapshots.
    # All regular split checks, including evidence and no launch, still apply.
    checked=reply.copy()
    checked['observed_scheduled_run']=checked.pop('original_run_id')
    checked.setdefault('job_code',scope['job_code'])
    checked.setdefault('account_id',scope['account_id'])
    checked.setdefault('source_type',req['source'])
    return checked


def save(db,gap,flight,req,result,*,used_repairs,new_terminal_runs,finance=False):
    batch = req['range_batch']
    owner = i_result if i_result.active(req) else h_result
    release = ['AUTO_DONE',f"{batch['start']} 至 {batch['end']} 按日记录执行结果"]
    checkpoint=order_checkpoint.stopped(req,result)
    if checkpoint:
        release=['AUTO_EXPIRED',f"原作业已结束，断点还剩 {checkpoint['pending_order_count']} 单，未确认补齐"]
    try:
        with db:
            db.execute('BEGIN IMMEDIATE')
            executor_watch.check_snapshot(db,flight)
            if db.execute('SELECT 1 FROM history WHERE id=?',(flight['id'],)).fetchone():
                return release
            result = recovered_observation(db,req,result)
            # No daily allocation can be inferred from the page cursor. Keep all
            # targets UNKNOWN and tie their counters to the same source run.
            outcomes = {day:result for day in batch['members']} if checkpoint else daily_results(req,result)
            limit = split_limit(result,len(outcomes))
            now = time.time()
            finals = []
            for day,m in batch['members'].items():
                g = db.execute('SELECT * FROM gap WHERE id=? AND ledger=?',(m['id'],m['ledger'])).fetchone()
                if (not g or g['period']!=day or g['attempts']!=batch['attempts']
                        or g['state'] not in ('assigned','waiting','uncertain','recovered')
                        and not (g['state']=='timed_out' and task_budget.expired(req,now)
                                 and db.execute('SELECT 1 FROM task_clock WHERE gap_id=? AND deadline=?',
                                                (g['id'],req['task_deadline'])).fetchone())):
                    raise Unconfirmed
                primary = g['id']==gap['id']
                ref = flight['id'] if primary else flight['id']+'-'+str(g['id'])
                prior = db.execute('SELECT id,evidence FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',
                                   (g['id'],)).fetchone()
                if (prior['id'] if prior else None) != m['prior']:
                    raise Unconfirmed
                previous = req['previous'] if primary else json.loads(prior['evidence'] if prior else '{}')
                if checkpoint:
                    previous=dict(previous,order_checkpoint=checkpoint)
                elif previous.get('order_checkpoint') and limit:
                    raise Unconfirmed  # A partial order must not be split or restarted from scratch.
                if limit:
                    info = dict(previous,range_limit=limit,range_ref=req['ref'],range_reason=str(result.get('reason') or '')[:250])
                    if result.get('daily'):
                        info['range_observation'] = result['daily'][day]
                        if result.get('observed_scheduled_run'):
                            info['observed_scheduled_run']=result['observed_scheduled_run']
                        info['range_receipt'] = req.get('phase_receipt',{})
                    db.execute('INSERT INTO history VALUES(?,?,?,?,?)',(ref,g['id'],'range_check',json.dumps(info),now))
                    db.execute("UPDATE gap SET state='waiting' WHERE id=? AND state!='recovered'",(g['id'],))
                    continue
                scope = dict(req['scope'],business_day=day,ledger_id=g['ledger'])
                part = dict(req,scope=scope,previous=previous,baseline_reported=m['reported'])
                item = dict(outcomes[day],ledger_id=g['ledger'],business_day=day)
                pending = owner.save(db,g,dict(flight,id=ref),part,item,used_repairs=used_repairs,
                                     new_terminal_runs=new_terminal_runs,range_finals=finals)
                if pending=='audit':
                    raise Unconfirmed
                if checkpoint:
                    db.execute("UPDATE gap SET state='timed_out',detail=? WHERE id=? AND state='waiting'",
                               (release[1],g['id']))
                    # Other dates may have entered cooldown before the late
                    # receipt arrived. Bind them atomically to the original.
                    db.execute("""UPDATE timeout_queue SET original=?,next_check=max(next_check,?)
                                  WHERE gap_id=? AND status IN ('tracking','cooling','waiting')""",
                               (req['ref'],now+task_budget.QUIET,g['id']))
            notify_final(db,req,result,finals,now,finance)
        return release
    except Unconfirmed:
        return 'audit'
