"""Persist the source's final decision before releasing the reservation. No business DB reads."""
import json
import repair_dispatch
import executor_watch
from contextlib import nullcontext
import executor_policy
import re
import time
from datetime import datetime

import h_owner
import d_batch
import repair_transition
import receipt_backfills
import task_budget
from storage import clean_reason
from unknown_notice import activity_lines, attempt_label, notice_history, plain_reason
from unknown_watch import COOLDOWN


def active(req):
    return req.get('source') in h_owner.SOURCES and bool(req.get('h_owner'))


def terminal(result):
    return (result.get('status') in ('completed','empty','failed') and
            (result.get('terminal') is True or result.get('round_finished') is True))


def k_execution_count(db,gap):
    """A K verdict can list several actual runs under a single reservation."""
    runs = {}
    times = {}
    for row in db.execute('SELECT evidence FROM history WHERE gap_id=? ORDER BY ended,rowid',(gap['id'],)):
        entry=json.loads(row['evidence'])
        reply=entry.get('result') or {}
        attempts=reply.get('attempts')
        if not isinstance(attempts,list):
            if reply.get('started') or entry.get('access_failure'):
                return None
            continue
        for a in attempts:
            if not isinstance(a,dict):
                return None
            if a.get('started') is False and not a.get('access_failure'):
                continue
            if a.get('started') is not True and not (a.get('started') is False and
                    a.get('access_failure') in ('captcha','login','rate_limit')):
                return None
            if (a.get('kind') not in ('ordinary','repair') or
                    a.get('outcome') not in ('completed','failed','empty','blocked')):
                return None
            run=a.get('run_id')
            if run is not None and not isinstance(run,str):
                return None
            stamp=None
            if a.get('at'):
                try:
                    moment=datetime.fromisoformat(a['at'])
                    if not moment.tzinfo:
                        return None
                    stamp=moment.timestamp()
                except (TypeError,ValueError,OverflowError,OSError):
                    return None
            if not run and stamp is None:
                return None
            key=run or stamp
            if stamp is not None and times.setdefault(stamp,key)!=key:
                return None
            if runs.setdefault(key,a['kind'])!=a['kind']:
                return None
    if not runs or len(runs)<gap['attempts']:
        return None
    return len(runs),sum(kind=='repair' for kind in runs.values())


def message(db,gap,evidence,state):
    result=evidence['result']
    item=notice_history(db,[gap])[0]
    scope=json.loads(gap['payload'])
    account=scope.get('account_name') or scope.get('account_id') or '指定账户'
    changes=item.get('code_changes')
    if evidence.get('count_unknown') and not changes:
        changes=None
    if type(result.get('code_changes')) is int and result['code_changes']>=0:
        changes=max(changes or 0,result['code_changes'])
    modified='次数未确认' if changes is None else f'已确认 {changes} 次'
    count=f"{gap['attempts']} 次（{attempt_label(item)}）"
    if type(result.get('attempts')) is int and result['attempts']>=0 and result.get('round_finished') is True:
        count=f"{result['attempts']} 次（含改代码后重试）"
    elif evidence.get('count_unknown'):
        count='次数未确认'
    elif gap['source']=='rpa_K' and isinstance(result.get('attempts'),list):
        detail=k_execution_count(db,gap)
        count=(f'{detail[0]} 次（含改代码后重试 {detail[1]} 次）' if detail else '次数未确认')
    if state=='closed':
        outcome='确认无数据' if result.get('platform_empty') is True or result['status']=='empty' else '已补齐'
        rows=result.get('rows_count')
        if outcome=='已补齐' and type(rows) is int and rows>=0:
            outcome+=f'，共 {rows} 条'
    else:
        outcome='未补齐'
    period = gap['period']
    if batch := d_batch.spec(evidence):
        period = f"{batch['start']} 至 {batch['end']}"
        days=(datetime.fromisoformat(batch['end'])-datetime.fromisoformat(batch['start'])).days+1
        label = '滚动采集任务' if batch.get('rolling') else f'{days} 天采集任务'
        outcome = label + ('已正常跑完' if state=='closed' else '未成功完成')
    lines=[f"{gap['source'][-1]} 机本轮处理结束，执行端报告{outcome}",f"{account}｜{period}",
           f"数据表：{gap['tbl']}",*activity_lines(item,evidence,count),f'代码修改：{modified}。']
    if state!='closed':
        why=item.get('access_reason') or plain_reason(result.get('reason') or result.get('reason_code'))
        summary=result.get('summary')
        if (isinstance(summary,str) and re.fullmatch(r'[一-鿿，。 、]{3,100}',summary)
                and not item.get('access_reason')):
            why=summary.rstrip('。')
        elif result.get('reason_code')=='no_code_defect' and not (
                evidence.get('slider_repair') or evidence.get('vip_slider_repair')):
            why='执行端未查到可修复的程序问题'
        lines.append('回补未成功的原因：'+why+'。')
        if changes!=0:
            lines.append(item['repair_note'])
    return '\n'.join(lines)


def denied_empty(req, result):
    # The user explicitly accepts a permission-denied shop as empty for this
    # one K-machine table. Keep this scoped to the approved table.
    return (req.get('source')=='rpa_K' and
            req.get('scope',{}).get('table','').split('.')[-1]=='douyin_jingxuanlianmeng_team_service_fee_order_daily'
            and (result.get('permission_denied') is True or
                 bool(re.search(r'(?:平台以|因|由于)(?:店铺|平台|账号)?权限不足[，、 ]*跳过',
                                str(result.get('reason') or '')))))


def save(db,gap,flight,req,result,*,used_repairs,new_terminal_runs,finance=False,range_finals=None):
    """Only the dispatcher owns attempts and locks. The source owns the business result."""
    old=db.execute('SELECT evidence FROM history WHERE id=?',(flight['id'],)).fetchone()
    if old:
        return json.loads(old[0]).get('h_release')
    prev=req['previous']
    now=time.time()
    phase=req['phase']
    delivery=phase=='delivery_audit'
    origin=req.get('delivery',{}).get('ref') if delivery else req['ref']
    # Permission denial for the approved table follows the user's EMPTY policy.
    if denied_empty(req,result):
        result=dict(result)
        result['status']='empty'
        result['platform_empty']=True
        result['rows_count']=0
        result['permission_denied']=True
        result['reason']=result.get('reason') or '平台权限不足，按无数据处理'
    status=result.get('status')
    if result.get('original_ref') and result['original_ref']!=origin:
        return 'audit'
    if not result.get('original_ref') and result.get('ref') not in (None,req['ref']):
        return 'audit'
    info=dict(prev,h_owner=True,result=result)
    repair_dispatch.remember_lookup(req, info)
    batch = d_batch.spec(req)
    info.pop('d_batch',None)
    info.pop('shopee_batch',None)
    if batch:
        if status in ('completed','empty') and not d_batch.finished(batch,result):
            return 'audit'
        info['d_batch' if req.get('d_batch') else 'shopee_batch']=batch
        info['batch_ref']=req['ref']
        info['batch_ended']=now
    if req['source']=='rpa_D' and not delivery and 'machine' in flight.keys():
        info['d_slot']=flight['machine']
        if req.get('d_collection'):
            info.pop('d_exclusive',None)
            info['d_collection']=req['d_collection']
            if (req.get('d_archive_only') is True and req['d_collection']=='shopee_archive'
                    and result.get('status')=='wait' and result.get('reason_code')=='archive_unavailable'
                    and result.get('started') is False and result.get('observation_only') is True
                    and result.get('production_unchanged') is True and not result.get('run_id')):
                # Only a conclusive read-only miss may fall back on a later
                # admission. A submission with unknown outcome stays in audit.
                info['d_archive_unavailable']=True
            desktop_busy=(req['d_collection'].endswith('_desktop') and result.get('status')=='wait'
                          and result.get('started') is False and result.get('reason_code')=='desktop_lock_busy')
            if result.get('needs_exclusive') is True and not desktop_busy:
                info['d_isolation_failed']=True
    if req.get('d_exclusive'):
        info['d_exclusive']=True
    for k in ('access_failure','access_final','source_turn','h_release','counted_backfill_ids',
              'phase_receipt','h_final_verified','repair_paused'):
        info.pop(k,None)
    for k in ('source_turn','phase_receipt'):
        if req.get(k):
            info[k]=req[k]
    attempts=gap['attempts']
    repairs=used_repairs(gap,prev)
    budget=req['h_owner']
    delay=0
    done=terminal(result)
    if delivery:
        info.update(h_recovery=True,owner_ref=origin)
        # Compatibility with old summaries: read job IDs only to deduplicate counters.
        records=result.get('runs')
        runs={r['run_id']:r for r in (records if isinstance(records,list) else []) if isinstance(r,dict)
              and isinstance(r.get('run_id'),str) and r['run_id'] and r.get('status') in ('failed','completed')}
        if result.get('run_id') and isinstance(result['run_id'],str) and done:
            runs.setdefault(result['run_id'],result)
        fresh=new_terminal_runs(db,gap,runs,now)
        info['counted_backfill_ids']=list(fresh)
        attempts+=len(fresh)
        repairs+=sum(r.get('phase')=='repair' for r in fresh.values())
        if status=='audited' and any(r['status']=='completed' for r in runs.values()):
            status='completed'
            done=True
        if done and (status!='failed' or result.get('round_finished') is True):
            state='closed' if status!='failed' else 'blocked'
            if not runs:
                info['count_unknown']=True
        else:
            state='recovered'
            delay=1800
            if status=='not_backfill':
                info['h_recovery']=False
    else:
        slider = repair_transition.slider_failure(req,result)
        prior_slider = prev.get('slider_repair') or prev.get('vip_slider_repair')
        access='captcha' if slider else h_owner.access_reason({k:v for k,v in result.items() if k!='original_ref'})
        started=result.get('started') is True
        if (not done and (status not in ('wait','blocked') or started or result.get('run_id'))
                or (result.get('restore_verified') is False and not result.get('round_finished'))):
            return 'audit'
        run=result.get('run_id')
        duplicate=done and isinstance(run,str) and run and not new_terminal_runs(db,gap,{run:None},now)
        if duplicate and (range_finals is not None or result.get('round_finished') is not True):
            return 'audit'
        fixed=bool(result.get('repair_used') or result.get('change_id') or result.get('inplace_fix'))
        if fixed:
            phase='repair'
        elif access or result.get('repair_used') is False:
            phase='execute'
        if access:
            info['access_failure']=access
        # A fixed login preflight can still encounter a challenge. Charge only
        # the repair round in that case, never an extra ordinary attempt.
        slider_fix = fixed and not started and status == 'blocked' and (
            slider or prior_slider)
        if not duplicate and (started or (access and budget.get('ordinary') and not slider_fix)):
            attempts+=1
            if started and phase=='repair':
                repairs+=1
            if not started:
                info['access_before_start']=prev.get('access_before_start',0)+1
        elif done and not duplicate and result.get('started') is None:
            info['count_unknown']=True
        if fixed and not started and status=='blocked' and (not access or slider_fix):
            info['repair_rounds']=prev.get('repair_rounds',0)+1
        # H/D/K also accept a source-owned repair request under their original
        # contract. An explicit resource, access or service failure wins.
        legacy=(result.get('needs_repair') is True and result.get('started') is False
                and result.get('status')=='blocked' and result.get('production_unchanged') is not False
                and result.get('reason_code') in (None,'collector_defect') and not result.get('reason')
                and not result.get('defect_evidence') and not result.get('needs_exclusive'))
        promote=((legacy or repair_transition.confirmed_code_defect(result))
                 and not access and not budget.get('repair_paused')
                 and not repair_transition.blocked(result))
        if promote:
            info['confirmed_defect']=True
        left=h_owner.budget(json.loads(gap['payload']),info,attempts,repairs)
        # Keep the ordinary access cooldown, but route the next admission to
        # exclusive diagnosis. An unchanged repair must not loop on a CAPTCHA.
        inspect_slider = (slider and not duplicate and not budget.get('repair_paused')
                          and left['repairs'] > 0 and not executor_policy.credentials(result)
                          and (req['phase'] == 'execute' or fixed))
        if done and status in ('completed','empty'):
            state='closed'
        elif prior_slider and result.get('reason_code')=='no_code_defect':
            state='blocked'
            info['access_final']=True
        elif access and not inspect_slider and (not left['ordinary'] or
                (prior_slider and (slider or not left['repairs']))):
            state='blocked'
            info['access_final']=True
        elif done and result.get('round_finished') is True and not left['repair_paused'] and not inspect_slider:
            state='blocked'
            info['source_finished']=True
        elif not left['ordinary'] and not left['repairs']:
            state='blocked'
            info['repair_paused']=left['repair_paused']
        else:
            if inspect_slider:
                info['slider_repair'] = True
            elif prior_slider and access and not fixed:
                # A new, unrelated access problem follows the ordinary rules.
                info.pop('slider_repair',None)
                info.pop('vip_slider_repair',None)
            state='waiting'
            delay=COOLDOWN if started else 1800
            if access or result.get('external_blocker'):
                delay=1800
            elif (legacy and promote and left['repairs'] and req['phase']=='execute'
                  and not result.get('until') and not task_budget.expired(req,now)):
                # Keep immediate hand-off for existing source-owned preflights.
                # A repair that couldn't start must yield the exclusive slot.
                delay=0
            try:
                until=datetime.fromisoformat(result.get('until'))
                if until.tzinfo:
                    delay=max(delay,until.timestamp()-now)
            except (ValueError,TypeError,OverflowError):
                pass
            if promote and left['repairs']:
                delay=repair_transition.delay(req,result,now,delay)
    if state=='waiting' and not delivery and not started and not access and not fixed:
        from timeout_queue import schedule_delay
        delay=schedule_delay(result,now,delay,req)
        # A later verified non-start should not reset a completed startup cooldown.
        startup=req.get('verified_startup_review') or {}
        if (startup.get('ref')==req['ref'] and startup.get('ledger')==gap['ledger']
                and startup.get('request_id') and startup.get('review_session')
                and result.get('failure_kind')=='executor_startup'
                and all(result.get(k) is True for k in
                        ('confirmed_not_started','production_unchanged','no_inflight','original_ended'))
                and not any(result.get(k) for k in ('until','external_blocker','next_window','run_id'))
                and type(startup.get('failed_at')) in (float,int) and 0<startup['failed_at']<=now):
            info['verified_startup_review']=startup
            delay=max(0,startup['failed_at']+1800-now)
    info['repair_attempts']=repairs
    reason=clean_reason(result.get('reason') or result.get('reason_code') or status)
    if state!='closed' and not delivery and executor_policy.credentials(result):
        info['credential_pause']=True
        state='blocked'
    final=state=='closed' or (state=='blocked' and not info.get('repair_paused') and
                             (not info.get('credential_pause') or done and result.get('round_finished') is True))
    info['h_round_final']=final
    if not delivery:
        empty=status=='empty' or result.get('platform_empty') is True
        info['h_release']=['EMPTY' if empty else 'FILLED', f"{gap['source'][-1]} 机报告本轮完成"] if state=='closed' else [
            'FAILED' if final else 'AUTO_DONE',reason[:255]]
    if batch and state=='closed':
        info['h_release']=['AUTO_DONE',f"{batch['start']} 至 {batch['end']} 整批采集任务已正常跑完"]
    # A range writes all daily results and the final outbox in one transaction.
    if range_finals is not None:
        info['range_ref'] = req['ref']
    with db if range_finals is None else nullcontext():
        if range_finals is None:
            db.execute('BEGIN IMMEDIATE')
            executor_watch.check_snapshot(db,flight)
        db.execute('INSERT INTO history VALUES(?,?,?,?,?)',(flight['id'],gap['id'],phase,
                   json.dumps(info,ensure_ascii=False),now))
        # A monitor update may precede the source response. Never reopen a superseded gap.
        db.execute("""UPDATE gap SET state=CASE WHEN state='recovered' AND ? IN ('waiting','blocked')
                      THEN 'recovered' ELSE ? END,attempts=?,due=?,detail=? WHERE id=?""",
                   (state,state,attempts,now+delay,reason,gap['id']))
        notification=None
        if final and range_finals is not None:
            range_finals.append((gap,info,state))
        elif final:
            ref=gap['source'][-1].lower()+'-result-'+str(gap['id'])
            current=db.execute('SELECT * FROM gap WHERE id=?',(gap['id'],)).fetchone()
            if not current['notified'] and not req.get('pilot'):
                body=message(db,current,info,state)
                notification=ref
                ids = list(map(int,batch['members'])) if batch else [gap['id']]
                db.execute('INSERT OR IGNORE INTO notification(id,gaps,body) VALUES(?,?,?)',
                           (ref,json.dumps(ids),body))
                db.execute('UPDATE gap SET notified=? WHERE id=?',(ref,gap['id']))
                if finance and state=='closed':
                    receipt_backfills.record_owner(db,ref,current,req,result,now,finance)
        if batch:
            d_batch.apply_result(db,req,gap,info,state,attempts,now+delay,reason,notification)
        if delivery:
            if not req.get('h_recovery'):
                db.execute('INSERT OR REPLACE INTO delivery_followup VALUES(?,?,?)',
                           (gap['id'],'cleared' if final or status=='not_backfill' else 'ready',now+delay))
            db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
    return info.get('h_release')


def notify(db,cfg,now,send):
    return receipt_backfills.notify_owner(db,cfg,now,send,'[dhk]-result-*')
