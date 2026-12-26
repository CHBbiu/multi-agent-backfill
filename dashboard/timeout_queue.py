"""Durable timeout recovery. A probe has no execution slot, guard, or write authority."""
import html
import json
import logging
import time
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import task_budget as budget
import cg_slots
from agent_check import original_probe_read
import observation_gate
import backfill_rollout
import recovered_batch
import order_checkpoint
import tracking_scope
import storage
import window_review
import executor_policy
from unknown_watch import BEIJING, RUNTIME, WORK_INTAKE, in_current_intake, work_days, identity
from repair_policy import repair_deferred

MANUAL='已达24小时，转人工关注，禁止自动重开'
LABELS={'expired':'已到最终时限','manual':'人工关注','tracking':'只跟踪原单','cooling':'等待冷却','waiting':'等待条件','verify':'核实恢复结果',
        'checking':'只读核查','ready':'等候原调度','running':'恢复处理中','resolved':'已退出待处理队列',
        'outside':'超出日期范围','paused':'暂停','limit':'次数已用完'}


def history(db,gid):
    h=db.execute('SELECT id,evidence,ended FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',
                 (gid,)).fetchone()
    if not h:
        return None,{},0
    info=json.loads(h['evidence'])
    ref=info.get('batch_ref') or info.get('range_ref') or h['id']
    if ref!=h['id']:
        leader=db.execute('SELECT evidence FROM history WHERE id=?',(ref,)).fetchone()
        if leader:
            info={**json.loads(leader[0]),**info}
    return ref,info,h['ended']


def sync(db,now,days):
    # Only use the dispatcher ledger, never synthesize a source verdict here.
    # Wake only a local slot wait. Never shorten a cooldown, login wait or a
    # source's future appointment. The normal checks run again on wakeup.
    db.execute("""UPDATE timeout_queue SET next_check=?,evidence=CASE
            WHEN json_extract(evidence,'$.watch') IS NOT NULL THEN json_remove(evidence,'$.busy_ids') END,
            detail='同机名额已释放，重新核对资源'
        WHERE status='waiting' AND next_check>? AND until_at>? AND evidence IS NOT NULL
        AND EXISTS(SELECT 1 FROM json_each(evidence,'$.busy_ids') b
                   WHERE NOT EXISTS(SELECT 1 FROM dispatch WHERE id=b.value
                                    AND machine!='tracking:'||id))""",(now,now,now))
    pending=db.execute(f"""SELECT g.id,g.state,g.due,t.started,t.deadline
        FROM task_clock t JOIN gap g ON g.id=t.gap_id LEFT JOIN timeout_queue q ON q.gap_id=g.id
        WHERE t.deadline<=? AND {WORK_INTAKE} AND (g.state='timed_out'
        OR (g.state='recovered' AND g.notified IS NULL AND t.started+86400>?
            AND g.detail IN (?, '整单已满90分钟，停止自动重试和修复，保留原单结果'))
        OR EXISTS(
            SELECT 1 FROM dispatch d WHERE d.gap_id=g.id))
        AND q.gap_id IS NULL""",(now,*days,now,budget.REASON)).fetchall()
    for g in pending:
        gid=g['id']
        ref,_,_=history(db,gid)
        db.execute("""INSERT OR IGNORE INTO timeout_queue
            (gap_id,first_start,round_start,until_at,next_check,status,detail,original,updated)
            VALUES(?,?,?,?,?,'expired',?,?,?)""",
            (gid,g['started'],g['started'],g['started']+budget.MAX_AGE,now,budget.REASON,ref,now))
    items=db.execute("""SELECT q.*,g.state,g.due,g.payload,g.source, t.deadline, t.started,
            EXISTS(SELECT 1 FROM dispatch WHERE gap_id=g.id) busy
            FROM timeout_queue q JOIN gap g ON g.id=q.gap_id LEFT JOIN task_clock t ON g.id=t.gap_id
            WHERE q.status!='resolved'""").fetchall()
    wake_sources={}
    for r in items:
        gid=r['gap_id']
        state=r['state']
        detail=r['detail']
        status=r['status']
        if state=='closed' and not r['busy']:
            status,detail='resolved','原单已收尾'
        elif now>=r['until_at']:
            status,detail='manual',MANUAL+('，原单仍受保护' if r['busy'] else '')
        elif not in_current_intake(json.loads(r['payload']),now):
            status,detail='outside','上报时间不在北京时间今天或昨天'
        elif (state=='recovered' and status=='verify' and not r['busy']
              and r['next_check']>now and r['evidence'] and '"busy_ids"' in r['evidence']):
            # Only a local slot wait may wake early. Wait for the entire recorded
            # set to leave so eligible days can be verified together.
            if r['source'] not in wake_sources:
                wake_sources[r['source']]=backfill_rollout.enabled(r['source'])
            if wake_sources[r['source']]:
                db.execute("""UPDATE timeout_queue SET next_check=?,evidence=json_remove(evidence,'$.busy_ids'),
                    detail='同机已释放，重新核对恢复日期' WHERE gap_id=? AND status='verify' AND evidence=?
                    AND json_array_length(evidence,'$.busy_ids')>0
                    AND NOT EXISTS(SELECT 1 FROM json_each(evidence,'$.busy_ids') b
                                   JOIN dispatch d ON d.id=b.value
                                   AND d.machine!='tracking:'||d.id)""",(now,gid,r['evidence']))
        elif state=='recovered' and not r['busy'] and status not in ('verify','checking'):
            status,detail='verify','台账发生变化，仅核实恢复结果，不再采集'
            db.execute('UPDATE timeout_queue SET next_check=? WHERE gap_id=?',(now,gid))
        elif (r['busy'] or state!='recovered') and (
                r['first_start']+budget.LIMIT<=now or r['deadline'] is not None and r['deadline']<=now):
            if r['busy']:
                status,detail='tracking','原任务未确认结束，禁止重复提交'
            else:
                status,detail='expired',budget.REASON
                # Some receipts only reach history after the expiry sweep.
                if r['status']=='tracking' or not r['original']:
                    ref,_,_=history(db,gid)
                    if ref:
                        db.execute('UPDATE timeout_queue SET original=? WHERE gap_id=?',(ref,gid))
        elif r['status']=='ready' and r['busy'] and r['started']:
            status,detail='running','已按原次数续办，沿用原单90分钟截止时间'
        elif state=='blocked' and r['status']=='running' and not r['busy']:
            status,detail='limit','原任务已停止，保留原执行结论'
        elif r['status']=='ready' and not r['busy'] and r['next_check']<=now:
            status,detail='waiting','空闲确认已过期，须重新核实'
        if status in ('expired','manual','outside','waiting','cooling','checking','paused','limit') and state=='waiting':
            db.execute("UPDATE gap SET state='timed_out',detail=? WHERE id=? AND state='waiting'",(detail,gid))
        if (status,detail)!=(r['status'],r['detail']):
            db.execute('UPDATE timeout_queue SET status=?,detail=?,updated=? WHERE gap_id=?',(status,detail,now,gid))


def update(db,ids,status,detail,now,delay=budget.QUIET,proof=None):
    raw=json.dumps(proof,ensure_ascii=False) if proof else None
    # Don't lose an earlier observation boundary while an unrelated job is busy.
    busy=status=='waiting' and isinstance(proof,dict) and bool(proof.get('busy_ids'))
    db.executemany("""UPDATE timeout_queue SET status=?,detail=?,updated=?,next_check=?,evidence=
        CASE WHEN ? AND json_valid(evidence) AND json_extract(evidence,'$.watch') IS NOT NULL
             THEN json_patch(evidence,?)
             WHEN ? IN ('verify','checking') AND json_valid(evidence) AND json_extract(evidence,'$.recovered_single')=1
             THEN json_set(coalesce(?,'{}'),'$.recovered_single',1) ELSE ? END
        WHERE gap_id=? AND status NOT IN ('expired','resolved','manual','outside')""",
        [(status,detail[:320],now,now+delay,busy,raw,status,raw,raw,i) for i in ids])


def source_due(db,now):
    return [r[0] for r in db.execute(f"""SELECT source FROM timeout_probe
        WHERE coalesce(json_extract(packet,'$.read_after'),0)<=? UNION
        SELECT g.source FROM timeout_queue q JOIN eligible_gap g ON q.gap_id=g.id
        WHERE ((q.status IN ('waiting','cooling','paused') AND g.state='timed_out' AND q.first_start>?
                AND NOT EXISTS(SELECT 1 FROM task_clock t WHERE t.gap_id=q.gap_id AND t.deadline<=?))
          OR (q.status='verify' AND g.state='recovered')) AND {WORK_INTAKE}
          AND q.next_check<=? AND q.until_at>?
          AND NOT EXISTS(SELECT 1 FROM timeout_probe b WHERE b.source=g.source)""",
          (now,now-budget.LIMIT,now,*work_days(now),now,now))]


def first_turn(db,source,now,*,ready_only=False):
    """Brief admission preference only. No job, remote session, or execution slot is claimed."""
    return db.execute(f"""SELECT g.*,q.status,q.original FROM timeout_queue q
        JOIN eligible_gap g ON g.id=q.gap_id
        WHERE g.source=? AND g.attempts=0 AND q.until_at>? AND q.first_start>? AND {WORK_INTAKE}
        AND ((?=0 AND q.status='checking' AND g.state='timed_out' AND q.updated>?
             AND EXISTS(SELECT 1 FROM timeout_probe p WHERE p.source=g.source))
         OR (q.status='ready' AND g.state='waiting' AND q.next_check>? AND g.due<=?))
        ORDER BY q.first_start,g.id LIMIT 1""",
        (source,now,now-budget.LIMIT,*work_days(now),int(ready_only),now-300,now,now)).fetchone()


def independent_c_probe(db,first,req):
    """A read-only timeout probe cannot claim the future repair's exclusive slot."""
    if (not first or first['status']!='checking' or req.get('source')!='rpa_C'
            or req.get('phase')!='execute' or not req.get('h_parallel')
            or not cg_slots.family(req)):
        return False
    item=db.execute("SELECT ref,packet FROM timeout_probe WHERE source='rpa_C'").fetchone()
    if not item:
        return False
    try:
        packet=json.loads(item['packet'])
        probe=packet['req']
        check=probe['timeout_check']
        scope=probe['scope']
        if (probe['ref']!=item['ref'] or probe['phase']!='audit' or probe['source']!='rpa_C'
                or check['source']!='rpa_C' or check.get('review_scope') or check.get('verify_only')
                or first['id'] not in packet['ids'] or check['original_ref']!=first['original']
                or probe['original_ref']!=first['original']
                or check['targets'].get(str(first['ledger']))!=first['period']
                or first['tbl']!=scope['table'] or scope['table']!=check['table']
                or scope['job_code']!=check['job_code']):
            return False
        row=json.loads(first['payload'])
        if any(row.get(k)!=scope.get(k) for k in ('job_code','account_id','account_name')):
            return False
        # Only compare platform / account identity. Actual reservations, unresolved
        # originals and deployment locks still go through the usual admission checks.
        other=cg_slots.family(dict(probe,phase='check',phase_contract=3))
        return bool({other,cg_slots.family(req)}=={'jd','pdd'}
                    and not cg_slots.accounts(scope) & cg_slots.accounts(req['scope']))
    except (KeyError,TypeError,AttributeError,ValueError):
        return False


def reserved_for_other(db,req,gid,now,d):
    """Keep the first verified slot free; allow normal, independent parallel work."""
    source=req['source']
    first=first_turn(db,source,now)
    if independent_c_probe(db,first,req):
        first=first_turn(db,source,now,ready_only=True)
    if not first or first['id']==gid:
        return False
    if db.execute("SELECT 1 FROM timeout_queue WHERE gap_id=? AND original=? AND status='ready'",
                  (gid,first['original'])).fetchone():
        return False
    slots=d.slot_policy(source)
    if not slots:
        return True
    peers=slots.reservations(db,source) if slots is d.h_slots else slots.reservations(db)
    if peers and len(peers)+2>(len(slots.machine_slots(source)) if slots is d.h_slots else len(slots.SLOTS)):
        return True
    _,info,_=history(db,first['id'])
    if any(info.get(k) for k in ('confirmed_defect','preflight_repair','repair_attempts','repair_rounds',
                                  'd_exclusive','d_isolation_failed','inplace_fix')):
        return True
    row=json.loads(first['payload'])
    candidate=d.request(row,'execute','reserved',info)
    candidate.update(phase_contract=3,h_owner=True)
    slot=slots.choose(db,candidate)
    if not slot:
        return True
    peer=dict(id='reserved',machine=slot,phase='execute',scope=first['tbl'].split('.')[-1].lower(),
              receipt=json.dumps(dict(req=candidate),default=str))
    return not slots.peer_scope(peer,req)


def candidates(db,source,now):
    rows=db.execute(f"""SELECT g.*,q.original,q.until_at,q.next_check,q.round_no FROM timeout_queue q
        JOIN eligible_gap g ON g.id=q.gap_id WHERE g.source=? AND {WORK_INTAKE}
        AND ((g.state='timed_out' AND q.status IN ('waiting','cooling','paused') AND q.first_start>?
              AND NOT EXISTS(SELECT 1 FROM task_clock t WHERE t.gap_id=q.gap_id AND t.deadline<=?))
             OR (g.state='recovered' AND q.status='verify'))
        AND q.until_at>? ORDER BY
          CASE WHEN q.next_check<=? AND g.state='timed_out' AND g.attempts=0 THEN 0
               WHEN g.state='timed_out' AND ? AND q.next_check<=? THEN 1 ELSE 2 END,
          q.next_check,q.first_start,g.id""",
          (source,*work_days(now),now-budget.LIMIT,now,now,now,backfill_rollout.enabled(source),now)).fetchall()
    if not rows or rows[0]['next_check']>now:
        return []
    lead=rows[0]
    return [g for g in rows if g['id']==lead['id'] or (lead['state']==g['state']=='timed_out'
            and lead['original'] and g['original']==lead['original']
            and g['tbl']==lead['tbl'] and g['next_check']<=now)]


def check(db,conn,rows,now,d):
    """Source preflight and the normal admission lock are both required."""
    source=rows[0]['source']
    if db.execute('SELECT 1 FROM executor_health WHERE source=? AND (until_at IS NULL OR until_at>?)',
                  (source,now)).fetchone():
        return 'paused','接单服务尚未恢复'
    busy=db.execute("SELECT * FROM dispatch WHERE machine=? OR machine GLOB ?",
                    (source,source+'#*')).fetchall()
    slots=d.slot_policy(source)
    def busy_wait(reason):
        return 'waiting',reason,dict(busy_ids=[r['id'] for r in busy])
    if busy and (not slots or rows[0]['state']=='recovered'):
        return busy_wait('同机仍有任务，等待空闲')
    for g in rows:
        ref,p,ended=history(db,g['id'])
        result=p.get('result') or {}
        if tracking_scope.blocks_gap(db,g):
            return 'waiting','已有派单与本单范围冲突，或原单资源尚未确认独立'
        if g['state']=='recovered':
            row=d.latest(conn,g)
            if (not ref or ref!=g['original'] or not row or not in_current_intake(row,now)
                    or identity(row)!=g['identity'] or row['state'] not in ('READY','EMPTY')
                    or executor_policy.pause(row,p) or g['notified'] or d.overlaps_original_delivery(db,g)
                    or db.execute("SELECT 1 FROM gap WHERE ledger=? AND id>?",(g['ledger'],g['id'])).fetchone()):
                return 'verify','等候可验证的原台账与来源回执'
            continue
        if db.execute("SELECT 1 FROM timeout_queue WHERE original=? AND status='manual'",(ref,)).fetchone():
            return 'paused','原批次包含已转人工日期，禁止扩大回补范围'
        if (not ref or ref!=g['original'] or not isinstance(result,dict) or ended+budget.QUIET>now
                or budget.in_flight(result) or d.i_result.pending_deployment(result)
                or result.get('status') in ('uncertain','running','pending','queued')
                or result.get('started') and not (result.get('terminal') or result.get('round_finished'))
                or d.overlaps_original_delivery(db,g)):
            return 'waiting','原单尚无充分结束证据，保留原单'
        if (p.get('credential_pause') or executor_policy.credentials(result) or p.get('access_final')
                or p.get('h_round_final') or p.get('i_final_verified') or g['notified']):
            return 'paused','原单已终止或账号受限，禁止自动重试'
        row=d.latest(conn,g)
        if not row or identity(row)!=g['identity'] or not in_current_intake(row,now):
            return 'waiting','台账范围已变化，等待监测核实'
        if row['state']!='UNKNOWN':
            return 'waiting','台账状态已变化，等待原监测核实'
        if not d.still_unknown(row,g) or executor_policy.pause(row,p):
            return 'paused','保留来源或账号暂停'
        if d.report_time(row['reported_at'])!=d.report_time(json.loads(g['payload'])['reported_at']):
            return 'waiting','上报记录已更新，等待同步'
        repairs=d.used_repairs(g,p)
        ordinary=g['attempts']-repairs
        fix=repairs+p.get('repair_rounds',0)
        wants_fix=bool(p.get('confirmed_defect') or p.get('preflight_repair') or fix or ordinary>=3)
        if ordinary<0 or ordinary>3 or fix>2 or wants_fix and fix>=2:
            return 'limit','普通回补或代码修复次数已用完，不再启动'
        if wants_fix and repair_deferred(row,p,'repair'):
            return 'paused','保留已有修复暂停'
        phase='repair' if wants_fix else 'execute'
        probe=d.request(row,phase,'resource-check',p)
        if source in d.h_owner.SOURCES:
            probe['h_owner']=True
        elif source==d.I_SOURCE and wants_fix and probe.get('git_repair_required'):
            probe['i_owner']=d.i_owner.budget(row,p,g['attempts'],repairs)
            probe['git_repair_tool']=d.i_local_repair.TOOL.copy()
        if busy and (wants_fix or p.get('d_exclusive') or p.get('d_isolation_failed') or p.get('inplace_fix')):
            return busy_wait('等待独占执行所需的资源')
        if slots and not slots.choose(db,probe):
            return busy_wait('同机任务的执行资源存在冲突或尚未确认隔离')
        options={}
        if busy:
            peers=[]
            for peer in busy:
                receipt=json.loads(peer['receipt'])
                exact=slots.peer_scope(peer,probe)
                if (not exact or receipt.get('audit_needed') or receipt.get('audit')
                        or peer['scope']==g['tbl'].split('.')[-1].lower()):
                    return busy_wait('原单或资源范围尚未确认')
                peers.append(exact)
            if len(peers)>1:
                if source!='rpa_D':
                    return busy_wait('同机名额已满')
                options['h_peers']=tuple(peers)
            else:
                options['h_peer' if slots is d.h_slots else 'i_peer']=peers[0]
        tracking=budget.tracking_guards(db,row,probe)
        if tracking is None:
            return 'waiting','原单仍在跟踪，共用资源尚未确认空闲'
        # Use the actual launch predicate, including paired tables, month/week
        # bounds and exact AUTO_HELD peers. The probe never acquires the lock.
        try:
            period,week=d.reservation_dates(row)
        except (ValueError,OverflowError):
            return 'paused','无法确定业务日期，待核实日期格式'
        if storage.overlapping_backfill(conn,source,row['table_name'],period if week else row['period'],
                rolling=week,tracking=tracking,candidate=dict(row,phase=phase),lookup=d.one,**options):
            return 'waiting','生产队列仍有冲突，保持等待'
        if source=='api' and not d.local_runner_stopped(ref):
            return 'waiting','本机原进程退出尚未确认'
    return None


def packet(rows,db,now):
    lead=rows[0]
    ref,info,ended=history(db,lead['id'])
    row=json.loads(lead['payload'])
    result=info.get('result') or {}
    check=dict(original_ref=ref,source=lead['source'],job_code=row['job_code'],table=lead['tbl'],
        account_id=row.get('account_id'),account_name=row.get('account_name'),
        targets={str(g['ledger']):g['period'] for g in rows},
        reported={str(g['ledger']):str(json.loads(g['payload'])['reported_at']) for g in rows},
        verify_only=lead['state']=='recovered',reason=str(result.get('reason') or result.get('reason_code') or '')[:370],
        repair=bool(info.get('confirmed_defect') or info.get('preflight_repair') or info.get('repair_attempts')
                    or info.get('repair_rounds') or lead['attempts']>=3))
    if info.get('order_checkpoint') and not check['verify_only']:
        check['order_checkpoint']=info['order_checkpoint']
    receipt=info.get('phase_receipt') or {}
    turn=info.get('source_turn') or {}
    if (isinstance(receipt,dict) and isinstance(turn,dict) and result.get('ref')==ref
            and receipt.get('session') and receipt['session']==turn.get('session_id')
            and receipt.get('receiver') and receipt['receiver']==turn.get('peer')
            and receipt.get('request_id') and type(turn.get('turns')) is int and turn['turns']>0):
        check['previous_turn']=dict(receiver=receipt['receiver'],session=receipt['session'],
            request_id=receipt['request_id'],turn=turn['turns'],ended=datetime.fromtimestamp(
                ended,BEIJING).isoformat(),status=result.get('status'),
            started=result.get('started'),observation_only=result.get('observation_only'),
            reason_code=result.get('reason_code'),original_run_id=result.get('original_run_id'))
    if (window_review.trial(rows) and not check['verify_only']
            and window_review.yielded_twice(db,lead['id'],ref)):
        check['review_scope']='连续让行的原财务三日单，用户已授权安排独占专项排查'
    req=dict(ref=uuid4().hex,phase='audit',project=True,source=lead['source'],previous={},
        period_type=row['period_type'],reason='超时后只读核实',original_ref=ref,timeout_check=check,
        scope=dict(ledger_id=lead['ledger'],table=lead['tbl'],job_code=row['job_code'],
                   business_day=lead['period'],account_name=row.get('account_name'),account_id=row.get('account_id')),
        task_deadline=min(now+300,min(g['until_at'] for g in rows)))
    return dict(req=req,ids=[g['id'] for g in rows],created=now)


def prompt(req):
    body=_probe_prompt(req)
    deadline=req.get('task_deadline')
    if (req.get('phase')!='audit' or req.get('source') not in ('rpa_C','rpa_D')
            or req.get('pilot') or not deadline):
        return body
    end=datetime.fromtimestamp(deadline,BEIJING).strftime('%Y-%m-%d %H:%M:%S')
    reply=datetime.fromtimestamp(deadline-60,BEIJING).strftime('%Y-%m-%d %H:%M:%S')
    return (f'本次只读核查按北京时间 {end} 截止。请在 {reply} 前结束查询并立即回报，预留60秒传输。'
            '若已到回报时间，立即停止查找。相同查询连续两次没有新证据就停止重复搜索，'
            '只核对原作业记录。保留可核实的日期。按下文格式回报，整单证据不足时返回 wait 并说明缺少什么。\n'+body)


def _probe_prompt(req):
    if req['timeout_check'].get('verify_only'):
        if req['timeout_check'].get('verification')==recovered_batch.VERSION:
            return recovered_batch.prompt(req)
        return ('原台账状态变化，只查原作业回执、台账和原表，不启动任务、不导出、不写库、不改码、不发通知。'
                '核对指定店铺、台账号、表、业务日、作业已结束且无待写入。完整一致才返回 JSON，'
                '复制 ref、original_ref、source、targets。status 为 completed 或 empty，'
                'full_scope_verified、terminal、round_finished、quiescent 为 true，started 为 false，'
                '附真实 rows_count、scheduled_run_id、evidence、plan（含 database、table、date_column、'
                'account_column、account_value、entry、locking）。缺证据则 status 为 wait。\n'
                +json.dumps(dict(req['timeout_check'],ref=req['ref']),ensure_ascii=False))
    checkpoint=('仅当核对原 run_id、持久化分页记录和准确的未完成订单集合，且正式入口可排除所有已完成订单后，'
                '才可回复 ready，原样复制 order_checkpoint 并填 checkpoint_verified=true、remaining_only=true。'
                '仅有数量、日期或无法证明可从断点续跑时必须回复 wait，禁止从头重跑。'
                if req['timeout_check'].get('order_checkpoint') else '')
    review=('只读确认原单已结束、无在途和该项目正式入口权限。若仍为页面超时未解除，'
            '请明确 status=wait、reason_code=timeout_recovery_unconfirmed、started=false，'
            '分别如实填写original_ended、no_inflight、permission_ok、resources_free、unblocked。'
            '主控另行安排独占离线专项排查，本次不允许执行。' if req['timeout_check'].get('review_scope') else '')
    recovery=('按本单实际故障核实。调度超时本身不代表页面超时。仅在本单有页面超时证据时，'
              '检查后续同入口运行等恢复证据，证据不足返回wait。若仅接单失败或锁冲突且未进入页面，'
              '核实接单服务恢复和原冲突解除，不要求已有一次后续采集成功。'
              if req.get('source') in ('rpa_C','rpa_D') else
              '曾经页面超时，检查后续同入口运行证据，证据不足如实返回。')
    return ('仅只读核查超时任务的恢复条件，不是执行授权。禁止采集、启动导出、发码、登录、占锁、改码、部署、写库或改配置。'
            '先复核原任务和已有回执、原作业进程、队列、写入、部署、导出、桌面、档案、锁和已有权限。'
            'previous_turn 是主控留存的原轮回执摘要，按原会话和轮次核实，勿将原定时作业当作回补。'
            '区分本次只读限制和正式执行入口权限。检查实际文件和运行记录，无证据不得推定空闲。'
            '只看指定账号表和日期。controller_snapshot是主控本次刚查的中心台账和主控回补队列。'
            '主控负责核对上报日、主控排队及在途、冲突和次数，正式派单前会重查。若发现更新或冲突必须返回wait。'
            '只核实来源端的进程、延迟作业、权限、锁和资源，不要求在来源电脑访问主控本地文件。'
            f'仅代表可接受正式派单，不授权本次执行。{recovery}'
            '只用已有只读记录，不操作页面。'
            '仅在原请求已结束，无在途或延迟执行风险，原阻碍确已解除，当前资源可用且权限具备时回答ready。'
            'repair为真时检查修复权限和独占条件。只返回JSON，复制ref、original_ref、source和targets，'
            'status为ready或wait，original_ended、no_inflight、unblocked、resources_free、permission_ok分别为布尔值，'
            'evidence用一句话给出实际证据，无法确认返回wait。不要输出凭据。\n'
            +CURRENT_RESOURCES+review+checkpoint+'\n'
            +json.dumps(dict(req['timeout_check'],ref=req['ref']),ensure_ascii=False))


def proved(req,answer):
    expected=req['timeout_check']
    return (isinstance(answer,dict) and answer.get('ref')==req['ref'] and answer.get('status')=='ready'
            and (not expected.get('order_checkpoint') or order_checkpoint.verified(expected['order_checkpoint'],answer))
            and all(answer.get(k)==expected[k] for k in ('original_ref','targets','source'))
            and all(answer.get(k) is True for k in ('original_ended','no_inflight','unblocked','resources_free','permission_ok'))
            and not budget.in_flight(answer) and not answer.get('started') and not answer.get('run_id')
            and isinstance(answer.get('evidence'),str) and bool(answer['evidence'].strip()))


def reopen(db,rows,req,answer,now):
    ids=[g['id'] for g in rows]
    review=window_review.can_prepare(db,rows,req,answer)
    if (not review and not proved(req,answer)) or now>=req['task_deadline']:
        return False
    with db:
        db.execute('BEGIN IMMEDIATE')
        for g in rows:
            ref,info,_=history(db,g['id'])
            if checkpoint:=info.get('order_checkpoint'):
                if (req['timeout_check'].get('order_checkpoint')!=checkpoint
                        or {str(row['ledger']):row['period'] for row in rows}!=checkpoint['targets']
                        or not order_checkpoint.verified(checkpoint,answer)):
                    return False
            # A readiness reply cannot renew a task, including a pre-upgrade
            # probe that returns after a restart. Validate all members atomically.
            current=db.execute("""SELECT g.*,q.original,q.until_at,q.status FROM eligible_gap g JOIN timeout_queue q
                    ON g.id=q.gap_id JOIN task_clock t ON t.gap_id=g.id
                    WHERE g.id=? AND g.state='timed_out' AND t.deadline>? AND t.expired_at IS NULL
                    AND q.first_start>?""",(g['id'],now,now-budget.LIMIT)).fetchone()
            if (not current or current['status']!='checking' or current['original']!=req['original_ref']
                    or current['until_at']<=now or not in_current_intake(json.loads(current['payload']),now)
                    or current['payload']!=g['payload'] or current['attempts']!=g['attempts']
                    or ref!=req['original_ref']
                    or tracking_scope.blocks_gap(db,g)):
                return False
        if review:
            update(db,ids,'ready','连续让行，预约独占专项排查，正式运行仍需复核',now,600,
                   dict(answer,window_review_only=True))
        else:
            update(db,ids,'ready','条件已核实，等待原调度复核',now,180,
                   {k:v for k,v in answer.items() if k!='window_review_only'})
        db.executemany("""UPDATE gap SET state='waiting',due=?,detail='条件已核实，保留原执行截止时间'
                          WHERE id=? AND state='timed_out'""",[(now,i) for i in ids])
    return True


def reconcile(db,conn,g,req,answer,now,d,finance,*,expected=None):
    """Only a matching final source receipt can reach the existing result/finance queues."""
    ref,prior,_=history(db,g['id'])
    row=d.latest(conn,g)
    record_id=req['ref']
    if expected is not None:
        now=time.time()
        if now>=req['task_deadline'] or recovered_batch.snapshot(g,row,now)!=expected:
            return False
        record_id+='-'+str(g['id'])
    if (not row or row['state'] not in ('READY','EMPTY') or identity(row)!=g['identity']
            or not in_current_intake(row,now) or not isinstance(answer,dict) or not ref
            or req['original_ref']!=ref or answer.get('original_ref')!=ref or answer.get('ref')!=req['ref']
            or answer.get('targets')!=req['timeout_check']['targets'] or answer.get('source')!=g['source']
            or answer.get('status')!=('completed' if row['state']=='READY' else 'empty')
            or type(answer.get('rows_count')) is not int or answer['rows_count']!=(row['rows_count'] or 0)
            or (row['state']=='EMPTY' and answer['rows_count']!=0)
            or answer.get('started') is not False or answer.get('run_id') or answer.get('runs')
            or not answer.get('scheduled_run_id') or not d.has_audit_evidence(answer.get('evidence'))
            or budget.in_flight(answer) or any(answer.get(k) is not True for k in
                    ('quiescent','terminal','round_finished','full_scope_verified'))):
        return False
    packet=dict(req,phase='delivery_audit',previous=prior,delivery=dict(ref=ref),h_recovery=True)
    if prior.get('h_owner') or prior.get('i_owner'):
        packet['h_owner' if prior.get('h_owner') else 'i_owner']=dict(read_only=True)
        if not (d.h_result.active(packet) or d.i_result.active(packet)):
            return False
        d.complete(db,conn,dict(id=record_id,gap_id=g['id'],phase='delivery_audit'),g,
                   packet,answer,finance=finance)
    else:
        plan=answer.get('plan')
        if (not isinstance(plan,dict) or not d.verify(conn,row,plan,answer)
                or (expected is not None and time.time()>=req['task_deadline'])):
            return False
        with db:
            if not db.execute("UPDATE gap SET state='closed',detail='原任务已核实恢复' WHERE id=? AND state='recovered'",
                              (g['id'],)).rowcount:
                return False
            db.execute("INSERT INTO history VALUES(?,?,'delivery_audit',?,?)",
                       (record_id,g['id'],json.dumps(dict(prior,result=answer,plan=plan)),now))
            if finance:
                d.receipts.record_auto(db,g['id'],plan,row,answer,now,finance)
    return bool(db.execute("SELECT 1 FROM gap WHERE id=? AND state='closed'",(g['id'],)).fetchone())


CURRENT_RESOURCES = (
    '定时采集优先，保留原入口的安全时段和独占要求。仅按当前实际占用判断资源，'
    '不能仅凭未来排期、时长未知或无关店铺排队认定冲突。'
    '同单在途、排队、结果未明只跟原单。实际冲突附具体锁、进程或共享资源证据。'
    '禁止强解锁或中断别的作业。')


WINDOW_REQUEST = (
    CURRENT_RESOURCES+
    '只读任务仍只读。仅限本阶段已授权且无冲突的正式操作，当前可用就立即取原锁执行。'
    '若确因共享桌面、档案、下载、写入或业务锁冲突让行，核实下个可安全完成的空闲时段。'
    '返回status=wait、reason_code=scheduled_resource_conflict、started=false、'
    'until为候选开始时间、next_window={start,end,required_seconds}。'
    'start和end用带时区的ISO时间，required_seconds是原入口从取锁至清理释放含余量的可靠上界秒数，'
    '附evidence说明依据。不按历史平均猜测。无法确定就说明缺哪项，禁止自行挂后台任务、改定时或强解锁。')


def window_delay(answer,now):
    if (not isinstance(answer,dict) or answer.get('status')!='wait'
            or answer.get('reason_code')!='scheduled_resource_conflict'
            or answer.get('started') is not False or answer.get('run_id') or answer.get('runs')
            or answer.get('external_blocker') or answer.get('needs_repair') or answer.get('failure_kind')
            or answer.get('activity')=='access_blocked' or answer.get('repair_used')
            or answer.get('code_changes') or answer.get('modified_files') or answer.get('access_failure')
            or budget.in_flight(answer) or not answer.get('evidence')):
        return None
    slot=answer.get('next_window')
    if not isinstance(slot,dict):
        return None
    try:
        start,end=(datetime.fromisoformat(slot[k]) for k in ('start','end'))
        n=slot.get('required_seconds')
        if (not start.tzinfo or not end.tzinfo or type(n) is not int or not 0<n<=budget.LIMIT
                or not now<start.timestamp()<now+budget.MAX_AGE or end.timestamp()-start.timestamp()<n):
            return None
        if answer.get('until'):
            until=datetime.fromisoformat(answer['until'])
            if not until.tzinfo or until.timestamp()>start.timestamp():
                return None
        return start.timestamp()-now
    except (ValueError,TypeError,KeyError,OverflowError,OSError):
        return None


def schedule_delay(result,now,delay,req=None):
    from unknown_watch import COOLDOWN
    from round_clock import window
    req=req or {}
    deadline=min((req[k] for k in ('task_deadline','episode_until') if req.get(k)),default=None)
    appointment=window_delay(result,now)
    if (deadline and appointment is None and isinstance(result,dict)
            and result.get('reason_code')=='scheduled_resource_conflict'
            and result.get('started') is False):
        return min(delay,max(0,deadline-now))
    if deadline and appointment is not None:
        slot=result['next_window']
        if not window(now+appointment,datetime.fromisoformat(slot['end']).timestamp(),
                      slot['required_seconds'],deadline,now+COOLDOWN):
            # Keep the raw receipt for audit. The normal sweep owns expiry and recovery.
            return max(0,deadline-now)
    return max(COOLDOWN,appointment) if appointment is not None else delay


def wait_reason(answer,verify):
    if not answer:
        return '只读核查未收到有效回执，等待复查'
    reason=str(answer.get('reason') or '')
    if reason.startswith('来源接单未确认'):
        return '来源机接单失败，未确认核查结果' if reason.endswith('：failed') else '来源机接单未确认，等待复查'
    if not verify:
        for key,detail in [('original_ended','原任务尚未确认结束'),('no_inflight','尚未排除在途作业'),
                           ('permission_ok','执行权限不足或尚未确认'),('resources_free','执行资源尚未确认空闲'),
                           ('unblocked','原阻碍尚未解除')]:
            if answer.get(key) is False:
                return detail
    if answer.get('status')=='ready':
        return '核查回执与当前任务或恢复条件不一致，等待复核'
    return str(answer.get('evidence') or reason or '恢复条件尚未确认，等待复查')[:250]


def work(db,conn,source,d,finance=False):
    now=time.time()
    old=db.execute('SELECT packet FROM timeout_probe WHERE source=?',(source,)).fetchone()
    if old:
        p=json.loads(old[0])
        if p.get('read_after',0)>now:
            return
        rows=[db.execute("""SELECT g.*,q.original,q.until_at,q.status FROM eligible_gap g
                        JOIN timeout_queue q ON q.gap_id=g.id WHERE g.id=?""",(i,)).fetchone() for i in p['ids']]
    else:
        rows=candidates(db,source,now)
        if not rows:
            return
        hold=check(db,conn,rows,now,d)
        if hold:
            with db:
                status='verify' if rows[0]['state']=='recovered' else hold[0]
                update(db,[g['id'] for g in rows],status,hold[1],now,delay=300 if hold[0]=='waiting' else budget.QUIET,
                       proof=hold[2] if len(hold)>2 else None)
            return
        if observation_gate.wait_for_change(db,conn,rows,now,d):
            return
        rows,proof=recovered_batch.extend(db,conn,rows,now,d,check)
        p=packet(rows,db,now)
        if proof:
            recovered_batch.attach(p,proof)
        if not p['req']['timeout_check']['verify_only']:
            # Only the successful preflight above can attach this snapshot.
            # check() runs again after the answer; this never replaces a guard.
            p['req']['timeout_check']['controller_snapshot']=dict(
                checked_at=datetime.fromtimestamp(now,BEIJING).isoformat(),
                ledger={str(g['ledger']):'UNKNOWN' for g in rows},
                no_conflicting_backfill=True,no_unresolved_delivery=True)
        with db:
            db.execute('BEGIN IMMEDIATE')
            if source=='rpa_D' and (window_review.reserved(db) or window_review.approaching(db,now)):
                return
            if proof and not recovered_batch.still_due(db,rows,time.time()):
                return
            if not db.execute('INSERT OR IGNORE INTO timeout_probe VALUES(?,?,?,?)',
                    (source,p['req']['ref'],json.dumps(p,ensure_ascii=False),now)).rowcount:
                return
            update(db,p['ids'],'checking','来源正在只读核实，不占回补名额',now)
    req=p['req']
    def save(_):
        with db:
            if not db.execute('UPDATE timeout_probe SET packet=? WHERE source=? AND ref=?',
                    (json.dumps(p,ensure_ascii=False),source,req['ref'])).rowcount:
                raise RuntimeError('superseded recovery probe')
    verify=req['timeout_check'].get('verify_only')
    if not verify:
        # Pending probes can outlive a service restart or the business cutoff.
        # A read-only check of a confirmed recovery is independent of retry eligibility.
        marks=','.join('?' for _ in p['ids'])
        cutoff=db.execute(f"""SELECT min(min(q.first_start+?,coalesce(t.deadline,0)))
            FROM timeout_queue q LEFT JOIN task_clock t ON t.gap_id=q.gap_id
            WHERE q.gap_id IN ({marks})""",(budget.LIMIT,*p['ids'])).fetchone()[0]
        req['task_deadline']=min(req['task_deadline'],cutoff or now)
    multi=verify and req['timeout_check'].get('verification')==recovered_batch.VERSION
    eligible=any if multi and p.get('sent') else all
    valid=eligible(g and g['state']==('recovered' if verify else 'timed_out') and g['until_at']>now and in_current_intake(json.loads(g['payload']),now)
              and req['timeout_check']['reported'].get(str(g['ledger']))==str(json.loads(g['payload'])['reported_at'])
              for g in rows)
    if multi and not p.get('sent') and not backfill_rollout.enabled(source):
        valid=False
    if not valid:
        req['task_deadline']=min(now,req['task_deadline'])
    answer=None
    try:
        if source=='api' and valid and now<req['task_deadline']:
            answer=d.local_poll(req,deadline=req['task_deadline'])
        elif p.get('request_id') or p.get('session'):
            # An expired probe cannot authorize work. Never extend its original deadline.
            if now<req['task_deadline']:
                with original_probe_read(p,req['task_deadline']):
                    answer=d.remote_poll(req,p,save)
            if p.pop('read_failures',None):
                p.pop('read_after',None)
                save(p)
        elif valid and not p.get('sent') and now<req['task_deadline']:
            p['sent']=True
            save(p)
            answer=d.remote_poll(req,p,save)
    except (d.AgentError,TimeoutError,OSError,ValueError) as exc:
        logging.warning('Timeout readiness check unavailable for %s (%s)',source,type(exc).__name__)
        if source!='api' and (p.get('request_id') or p.get('session')):
            failures=p['read_failures']=p.get('read_failures',0)+1
            if isinstance(exc,TimeoutError):
                p['slow_read']=True
            p['read_after']=min(req['task_deadline'],time.time()+min(15*2**min(2,failures-1),60))
            save(p)
    now=time.time()
    if (answer and answer.get('status')=='uncertain' and p.get('session')
            and not p.get('observed_end') and now<req['task_deadline']):
        # A lost read does not end the remote session. Keep its exact handle.
        return
    if answer is None and now<req['task_deadline']:
        return
    if answer is None and p.get('session') and not p.get('observed_end') and now<req['task_deadline']+120:
        # Preserve the existing late-session guard, without repeated network queries.
        p['read_after']=req['task_deadline']+120
        save(p)
        return
    ok=False
    hold=check(db,conn,rows,now,d) if valid and not multi and now<req['task_deadline'] else None
    if valid and now<req['task_deadline'] and not hold:
        if multi:
            ok=recovered_batch.settle(db,conn,p,answer,d,finance,check,reconcile)
        elif verify:
            ok=reconcile(db,conn,rows[0],req,answer,now,d,finance)
        elif proved(req,answer) or window_review.can_prepare(db,rows,req,answer):
            ok=reopen(db,rows,req,answer,time.time())
    with db:
        if not ok:
            hint=hold[1] if hold else wait_reason(answer,verify)
            if (not hold and answer and answer.get('status')=='wait' and answer.get('ref')==req['ref']
                    and isinstance(answer.get('evidence'),str) and answer['evidence'] not in hint):
                hint+='。'+d.clean_reason(answer['evidence'])[:245]
            # Crash between atomic reopening and clearing probe must not put a ready order back.
            waiting=[i for i in p['ids'] if db.execute("SELECT 1 FROM timeout_queue WHERE gap_id=? AND status='checking'",(i,)).fetchone()]
            delay=budget.QUIET
            if (not verify and not hold and valid and now<req['task_deadline'] and answer
                    and answer.get('ref')==req['ref'] and answer.get('permission_ok') is True
                    and answer.get('original_ended') is True and answer.get('no_inflight') is True
                    and all(answer.get(k)==req['timeout_check'][k] for k in ('targets','original_ref','source'))):
                delay=window_delay(answer,now) or delay
                if delay!=budget.QUIET:
                    hint='已预约下一段安全空档，到点复查原单和资源'
            proof=hold[2] if hold and len(hold)>2 else None
            update(db,waiting,'verify' if verify else 'waiting',hint,now,300 if proof else delay,proof)
            # A whole-job wait (including a lost connection) provides no
            # per-day exception. Do not turn it into six separate inquiries.
            if multi and 0<len(waiting)<len(p['ids']):
                recovered_batch.fallback(db,waiting)
        db.execute('DELETE FROM timeout_probe WHERE source=? AND ref=?',(source,req['ref']))
    logging.info('Timeout preflight %s gaps=%s resumed=%s',source,p['ids'],ok)


def _hold_overview(db,now,stamp):
    """Display original requests, not one row per covered day. Never infer release from tracking."""
    columns={r[1] for r in db.execute('PRAGMA table_info(hold_reconcile)')}
    if not {'ref','gap_id','stage','detail','checked','next_check'}<=columns:
        return ''
    rows=db.execute("""WITH checks AS (
        SELECT h.ref,h.gap_id,h.stage,h.detail,h.checked,h.next_check,d.id active,d.receipt
        FROM hold_reconcile h LEFT JOIN dispatch d ON d.id=h.ref AND d.gap_id=h.gap_id
        WHERE h.stage!='released' OR h.checked>=? OR d.id IS NOT NULL
        UNION ALL
        SELECT d.id,d.gap_id,'verify','尚无原单退出证明',NULL,NULL,d.id,d.receipt
        FROM dispatch d LEFT JOIN task_clock t ON t.gap_id=d.gap_id
        WHERE (d.machine='tracking:'||d.id OR t.deadline<=?)
        AND NOT EXISTS(SELECT 1 FROM hold_reconcile h WHERE h.ref=d.id AND h.gap_id=d.gap_id))
        SELECT c.*,g.source,g.tbl,g.period,t.deadline FROM checks c
        LEFT JOIN gap g ON g.id=c.gap_id LEFT JOIN task_clock t ON t.gap_id=c.gap_id
        ORDER BY c.stage='released',c.next_check,c.ref""",(now-86400,now)).fetchall()
    if not rows:
        return ''
    out=['<h2>异常自检与原单收尾</h2>',
         '<p>转入跟踪只退还调度名额。是否还占用生产资源，要核对原单。已撤位仅显示最近 24 小时的记录。</p>',
         '<table><tr><th>机器 / 编号</th><th>数据表 / 业务日期</th><th>核查状态</th>'
         '<th>上次核查</th><th>下次核查</th><th>阻塞原因或处理结果</th></tr>']
    for r in rows:
        try:
            receipt=json.loads(r['receipt'] or '{}')
            activity=isinstance(receipt,dict) and tracking_scope.live(receipt)
        except (TypeError,ValueError,RecursionError):
            activity=False
        stage=r['stage']
        expired=r['deadline'] is not None and r['deadline']<=now
        if stage=='released' and not r['active']:
            label='已撤位'
        elif stage in ('mismatch','released'):
            label='原单记录不一致，待核实'
        elif stage=='releasing':
            label='已确认退出，等待撤位'
        elif activity:
            label=('已超时，' if expired else '')+'原回执有生产活动迹象，待核实'
        else:
            label=('已超时，' if expired else '')+'原单是否退出待核实'
        machine='主控本机' if r['source']=='api' else (r['source'] or '未知').removeprefix('rpa_')+' 机'
        next_check=stamp(r['next_check']) if label!='已撤位' else '—'
        cells=(f"{machine} / {r['gap_id']}",f"{r['tbl'] or '—'} / {r['period'] or '—'}",
               label,stamp(r['checked']),next_check,r['detail'] or '暂无核查说明')
        out.append('<tr>'+''.join('<td>'+html.escape(str(v))+'</td>' for v in cells)+'</tr>')
    return ''.join(out)+'</table>'


def _memory_overview(runtime,outbox):
    """Only local, persisted evidence. No network, catalog lookup or event submission."""
    notes=[]
    try:
        pending=sum(1 for p in outbox.glob('*.json') if len(p.stem)==32
                    and all(c in '0123456789abcdef' for c in p.stem) and not p.is_symlink() and p.is_file())
        if pending:
            notes.append(f'主控本机离线队列有 {pending} 个待补传文件，未统计远端。')
    except OSError:
        pass
    try:
        report=json.loads((runtime.parent/'repair-memory'/'report.json').read_text(encoding='utf-8-sig'))
        generated=datetime.strptime(report['generated_at'],'%Y-%m-%d %H:%M:%S')
        summary=report['summary']
        fields=('lookups','adopted','success','pending_publish')
        if (report['day']==generated.date().isoformat() and isinstance(summary,dict)
                and all(type(summary[k]) is int and summary[k]>=0 for k in fields)):
            notes.append(f"经验报告生成于 {generated:%Y-%m-%d %H:%M}。当天查询 {summary['lookups']} 单，"
                         f"采用 {summary['adopted']} 个案例，验证成功 {summary['success']} 个，"
                         f"待发布 {summary['pending_publish']} 个。")
    except (OSError,ValueError,KeyError,TypeError,RecursionError):
        pass
    return '<h2>共享修复经验</h2><p>'+'<br>'.join(notes)+'</p>' if notes else ''


def overview(db,path,now):
    def stamp(t):
        try:
            return datetime.fromtimestamp(t,BEIJING).strftime('%m-%d %H:%M') if t else '—'
        except (TypeError,ValueError,OverflowError,OSError):
            return '—'
    rows=db.execute("""SELECT g.source,g.tbl,g.period,g.payload,g.attempts,g.state,q.*
                       FROM timeout_queue q JOIN gap g ON q.gap_id=g.id
                       WHERE q.status!='resolved' ORDER BY q.status='manual' DESC,q.until_at,g.id""").fetchall()
    out=['<!doctype html><html lang="zh-CN"><meta charset="UTF-8"><meta http-equiv="refresh" content="60">',
         '<title>超时回补跟踪</title><style>body{font:16px/1.55 "Microsoft YaHei",sans-serif;background:#f1f5f9;color:#142d46;margin:4%}table{border-collapse:collapse;background:white;width:100%}th,td{padding:12px;text-align:left;border-bottom:1px solid #e2e8f0;overflow-wrap:anywhere}th{background:#174761;color:white}th:nth-child(2){width:24%}th:last-child{width:28%}b{color:#aa4200}small{color:#516573}h1{letter-spacing:.04em}</style>',
         '<h1>超时回补跟踪</h1>',f'<p>北京时间 {stamp(now)} 更新　<b>人工关注 {sum(r["status"]=="manual" for r in rows)} 条</b>　未收尾 {len(rows)} 条</p>',
         '<p>按今天和昨天的上报时间安排新任务。同一缺口从首次实际执行起最多 90 分钟，到期不再自动重开。未确认结束的原单继续跟踪，满 24 小时转人工关注。</p>',
         _hold_overview(db,now,stamp),
         _memory_overview(RUNTIME,Path.home()/'.rpa-memory'/'outbox') if path.parent==RUNTIME else '',
         '<h2>按业务日期跟踪超时任务</h2>',
         '<table><tr><th>机器 / 编号</th><th>店铺 / 数据表</th><th>业务日期</th><th>上报时间</th><th>状态</th><th>转人工时间</th><th>处理情况</th></tr>']
    esc=lambda v:html.escape(str(v))
    for r in rows:
        p=json.loads(r['payload'])
        label=LABELS[r['status']]
        if r['status']=='manual':
            label='<b>'+label+'</b>'
        elif r['attempts']==0 and r['state'] in ('timed_out','waiting') and r['status'] in ('waiting','ready','checking'):
            label='<b>优先处理，尚无回补记录</b><br>'+label
        _,info,_=history(db,r['gap_id'])
        result=info.get('result') or {}
        reason=result.get('reason','') if isinstance(result,dict) else ''
        extra=('<br><small>'+esc(reason[:200])+'</small>') if r['status']=='manual' and reason else ''
        machine='主控本机' if r['source']=='api' else r['source'].removeprefix('rpa_')+' 机'
        if r['status'] in ('waiting','cooling','paused','verify'):
            extra+='<br><small>下次检查 '+stamp(r['next_check'])+'</small>'
        out.append('<tr>'+''.join('<td>'+v+'</td>' for v in (esc(machine)+'<br>'+str(r['gap_id']),
          esc(p.get('account_name',''))+'<br><small>'+esc(p.get('job_name') or r['tbl'])+'</small>',
          esc(r['period']),esc(str(p.get('reported_at'))[:16]),label,stamp(r['until_at']),esc(r['detail'])+extra))+'</tr>')
    out.append('</table></html>')
    tmp=path.with_suffix('.tmp')
    tmp.write_text(''.join(out),encoding='utf-8')
    tmp.replace(path)

