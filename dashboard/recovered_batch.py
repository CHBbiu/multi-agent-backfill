"""One read of a finished scheduled job, with separate proof and outbox per day."""
import json
import re
import time
from datetime import date

import backfill_rollout
import task_budget
from unknown_watch import identity, in_current_intake, report_time


LIMIT=6
VERSION='daily-recovery-v1'
PLAN=('database','table','date_column','account_column','account_value','entry','locking')
DAILY=('ledger_id','business_day','status','rows_count','ledger_rows_count','reported_at',
       'full_scope_verified','evidence')


def snapshot(g,row,now):
    """The old UNKNOWN reason and the original batch ID are not completion proof."""
    if (not row or row.get('id')!=g['ledger'] or identity(row)!=g['identity']
            or row.get('period_type')!='day' or row.get('period')!=g['period']
            or row.get('state') not in ('READY','EMPTY') or not in_current_intake(row,now)
            or not row.get('job_code') or (not row.get('account_id') and not row.get('account_name'))):
        return
    old=json.loads(g['payload'])
    keys=('source_type','job_code','table_name','account_id','account_name')
    if (not in_current_intake(old,now) or any(old.get(k)!=row.get(k) for k in keys)
            or report_time(row['reported_at'])<report_time(old['reported_at'])):
        return
    try:
        if date.fromisoformat(row['period']).isoformat()!=row['period']:
            return
    except (TypeError,ValueError):
        return
    ids=re.findall(r'(?:^|[;\s,])run_id=([0-9A-Za-z_.:-]{1,128})(?=$|[;\s,])',str(row.get('reason') or ''))
    run=row.get('scheduled_run_id') or row.get('run_id')
    if run:
        ids.append(str(run))
    if len(set(ids))!=1 or ids[0].lower() in ('null','none','unknown','0'):
        return
    count=row.get('rows_count')
    if type(count) is not int or count<0 or (row['state']=='EMPTY')!=(count==0):
        return
    return dict(scope=[row.get(k) for k in keys],run=ids[0],day=g['period'],state=row['state'],
                rows=count,reported=str(row['reported_at']))


def extend(db,conn,rows,now,d,check):
    """Only append other due recovered dates; leave all launch/retry checks untouched."""
    lead=rows[0]
    if (len(rows)!=1 or lead['state']!='recovered' or not lead['original']
            or not backfill_rollout.enabled(lead['source'])):
        return rows,None
    candidates=db.execute("""SELECT g.*,q.original,q.until_at FROM eligible_gap g
        JOIN timeout_queue q ON q.gap_id=g.id WHERE g.source=? AND g.tbl=? AND q.original=?
        AND g.state='recovered' AND g.notified IS NULL AND q.status='verify'
        AND q.next_check<=? AND q.until_at>? AND coalesce(json_extract(q.evidence,'$.recovered_single'),0)=0
        ORDER BY q.next_check,g.id""",(lead['source'],lead['tbl'],lead['original'],now,now)).fetchall()
    if len(candidates)<2 or not any(g['id']==lead['id'] for g in candidates):
        return rows,None
    head=snapshot(lead,d.latest(conn,lead),now)
    if not head:
        return rows,None
    selected=[lead]
    proof={str(lead['ledger']):head}
    days={lead['period']}
    for g in candidates:
        if g['period'] in days or str(g['ledger']) in proof:
            continue
        old=json.loads(g['payload'])
        if [old.get(k) for k in ('source_type','job_code','table_name','account_id','account_name')]!=head['scope']:
            continue
        item=snapshot(g,d.latest(conn,g),now)
        if (not item or item['scope']!=head['scope'] or item['run']!=head['run']
                or check(db,conn,[g],now,d)):
            continue
        selected.append(g)
        proof[str(g['ledger'])]=item
        days.add(g['period'])
        if len(selected)==LIMIT:
            break
    return (selected,proof) if len(selected)>1 else (rows,None)


def attach(packet,proof):
    # Keep expected counts on the controller. The source must read its own data.
    packet['daily_snapshot']=proof
    packet['req']['timeout_check'].update(verification=VERSION,scheduled_run_id=next(iter(proof.values()))['run'])


def still_due(db,rows,now):
    return all(db.execute("""SELECT 1 FROM eligible_gap g JOIN timeout_queue q ON q.gap_id=g.id
        WHERE g.id=? AND g.payload=? AND g.notified IS NULL AND g.state='recovered'
        AND q.status='verify' AND q.original=? AND q.next_check<=? AND q.until_at>?""",
        (g['id'],g['payload'],g['original'],now,now)).fetchone() for g in rows)


def fallback(db,waiting):
    db.executemany("""UPDATE timeout_queue SET evidence=json_set(coalesce(evidence,'{}'),'$.recovered_single',1)
        WHERE gap_id=? AND status='verify'""",[(i,) for i in waiting])


def prompt(req):
    c=req['timeout_check']
    fields=('verification','source','original_ref','scheduled_run_id','table','job_code','account_id','account_name','targets')
    scope={key:c[key] for key in fields}
    return ('只查原作业回执、台账和原表，禁止采集、导出、登录商家平台、改码、写入、部署、通知或释放锁。'
            '请使用本项目已有授权的数据库只读连接核对台账和原表，禁止改权限、输出连接配置或凭据。'
            '只查 targets 列出的台账号和日期，不能扩展到中间日期。只读一次原定时作业结束证据，'
            '原表按指定店铺和业务日分组，逐日核对台账、来源回执、行数和上报时间。确认无在途、待写入或重试。'
            '旧接收端超过2000字符会截断。仅返回一行紧凑 JSON，总长小于1700字符，不加空格缩进或说明。'
            '完整复制下面字段，增加 status=completed（部分可核实为 partial），'
            'terminal、round_finished、quiescent 为 true，started=false。evidence 简述共同作业结束凭据。'
            'plan 仅含 database,table,date_column,account_column,account_value,entry,locking。'
            'daily 用二维数组，每天一行，禁止重复写字段名。每行按顺序放8个值，'
            '[台账号整数,"业务日YYYY-MM-DD","completed或empty",实查原表行数,台账行数,'
            '"上报时间含原始小数秒",true,"当日来源上报证据限20字"]。'
            '第7个值 true 表示完整范围已核实，未核实的日期不得填 true。共同证据限80字。'
            '有可核实日期就返回 partial 和相应日期，无法核实的日期省略。'
            '整单无法核实时返回 JSON，含 ref、status=wait、started=false、reason_code 和 evidence，'
            '写明具体卡在哪、已查的作业记录、还缺什么证据。禁止只写 wait。'
            '作业号指定的是后续定时恢复作业，旧单失败不代表该作业失败。'
            '同一查询连续两次无变化，请改查作业日志。不要输出订单内容或凭据。\n'
            +json.dumps(dict(scope,ref=req['ref']),ensure_ascii=False,separators=(',',':')))


def unsafe(item):
    return (task_budget.in_flight(item) or any(item.get(k,True) is not True for k in
        ('terminal','round_finished','quiescent','no_inflight','original_ended')) or any(item.get(k) for k in
        ('started','run_id','runs','backfill_runs','process_running','repair_used','deployed','modified_files',
         'database_written','writes_performed','permission_denied','affected_business_dates')))


def verified_days(p,answer):
    req=p['req']
    c=req['timeout_check']
    if (not isinstance(answer,dict) or not c.get('verify_only') or c.get('verification')!=VERSION
            or not p.get('daily_snapshot') or answer.get('ref')!=req['ref']
            or any(key not in answer or answer[key]!=c[key] for key in
                   ('verification','original_ref','source','targets','job_code','table','account_id','account_name','scheduled_run_id'))
            or answer.get('status') not in ('completed','partial') or answer.get('started') is not False
            or any(answer.get(k) is not True for k in ('terminal','round_finished','quiescent'))
            or unsafe(answer) or not isinstance(answer.get('evidence'),str) or not answer['evidence'].strip()):
        return {}
    plan=answer.get('plan')
    names={str(c[k]).strip() for k in ('account_name','account_id') if c[k] is not None}
    if c['account_name']:
        names.add(re.sub(r'\s+\[[^\]]+\]$','',c['account_name']).strip())
    if (not isinstance(plan,dict) or plan.get('table')!=c['table'] or set(plan)!=set(PLAN)
            or not all(isinstance(plan[k],str) and plan[k].strip() for k in PLAN if k!='account_value')
            or plan.get('account_value') is None or str(plan['account_value']) not in names):
        return {}
    days={}
    daily=answer.get('daily')
    if not isinstance(daily,list) or not 0<len(daily)<=len(c['targets']):
        return {}
    for item in daily:
        # Old relays cap a single result at 2,000 characters. The positional
        # format carries the exact same proof as the original per-day object.
        if isinstance(item,list) and len(item)==len(DAILY):
            item=dict(zip(DAILY,item))
        if not isinstance(item,dict) or type(item.get('ledger_id')) is not int:
            return {}
        lid=str(item['ledger_id'])
        if lid in days or lid not in c['targets']:
            return {}
        days[lid]=item
    return days


def same_report(item,original):
    try:
        return isinstance(item,str) and report_time(item)==report_time(original)
    except (TypeError,ValueError,AttributeError,OverflowError):
        return False


def settle(db,conn,p,answer,d,finance,check,reconcile):
    """A stale, missing or invalid date cannot validate (or discard) another date."""
    req=p['req']
    c=req['timeout_check']
    days=verified_days(p,answer)
    if not days:
        return False
    closed=0
    for gid in p['ids']:
        now=time.time()
        if now>=req['task_deadline']:
            break
        g=db.execute("""SELECT g.*,q.original,q.until_at FROM eligible_gap g
            JOIN timeout_queue q ON q.gap_id=g.id WHERE g.id=? AND g.state='recovered'
            AND g.notified IS NULL AND q.status='checking' AND q.original=? AND q.until_at>?
            AND EXISTS(SELECT 1 FROM timeout_probe WHERE source=g.source AND ref=?)""",
            (gid,req['original_ref'],now,req['ref'])).fetchone()
        if not g:
            continue
        lid=str(g['ledger'])
        original=p['daily_snapshot'].get(lid)
        item=days.get(lid)
        if (not original or not item or unsafe(item) or item.get('full_scope_verified') is not True
                or original['run']!=c['scheduled_run_id'] or item.get('business_day')!=original['day']
                or c['targets'].get(lid)!=g['period'] or original['day']!=g['period']
                or item.get('status')!=('completed' if original['state']=='READY' else 'empty')
                or any(type(item.get(k)) is not int or item[k]!=original['rows']
                       for k in ('rows_count','ledger_rows_count'))
                or not same_report(item.get('reported_at'),original['reported'])
                or any(item.get(k,answer[k])!=answer[k] for k in
                       ('ref','source','original_ref','scheduled_run_id','job_code','account_name','account_id','table'))
                or not isinstance(item.get('evidence'),str) or not item['evidence'].strip()
                or c['reported'].get(lid)!=str(json.loads(g['payload'])['reported_at'])
                or check(db,conn,[g],now,d)):
            continue
        # Preserve the actual source ref on every verdict. Only the local history
        # primary key is per gap, as in the normal date-range path.
        reply={k:answer[k] for k in ('ref','source','original_ref','targets','scheduled_run_id','plan',
                                     'round_finished','quiescent','terminal','started')}
        reply.update(status=item['status'],rows_count=original['rows'],full_scope_verified=True,
                     ledger_id=g['ledger'],business_day=g['period'],
                     evidence=dict(common=answer['evidence'],daily=item))
        per_day=dict(req,scope=dict(req['scope'],ledger_id=g['ledger'],business_day=g['period']))
        if reconcile(db,conn,g,per_day,reply,now,d,finance,expected=original):
            with db:
                db.execute("""UPDATE timeout_queue SET status='resolved',detail='原单已收尾',updated=?
                              WHERE gap_id=? AND status='checking'""",(time.time(),gid))
            closed+=1
    return closed==len(p['ids'])
