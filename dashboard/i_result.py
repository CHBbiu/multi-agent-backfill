"""Source-owned final results for I. The controller owns routing, counters and the outbox."""
import json
import repair_dispatch
import executor_watch
import task_budget
from contextlib import nullcontext
import executor_policy
import re
import time
from datetime import datetime

import h_owner
import i_runs
import c_owner
import repair_transition
import receipt_backfills
from repair_transition import busy, pending_deployment
from storage import BEIJING, clean_reason
from unknown_notice import activity_lines, attempt_label, notice_history, plain_reason
from unknown_watch import COOLDOWN

def different_deployment(original, answer):
    def identity(record, key):
        local=record.get('local_update')
        return record.get(key) or (local.get(key) if isinstance(local,dict) else None)
    for key in ('case','run_id'):
        known=identity(original,key)
        received=identity(answer,key)
        if known and received and known!=received:
            return True
    return False


def audit_pending(original, answer):
    if pending_deployment(original) and different_deployment(original,answer):
        return True
    if pending_deployment(answer):
        return True
    if answer.get('status')!='not_started':
        return False
    return (pending_deployment(original) or original.get('production_unchanged') is False
            or answer.get('production_unchanged') is False)


def active(req):
    return req.get('source') in ('rpa_I',*c_owner.SOURCES) and bool(req.get('i_owner'))


def normalize(reply):
    """Business UNKNOWN is a valid decision. Transport uncertainty is not."""
    # Some I project responses put the only real execution id in
    # ``backfill_runs`` while omitting the top-level ``run_id``.  The
    # controller needs one unambiguous id for admission, counting and the
    # final receipt.  Promote it only when the response is terminal and there
    # is exactly one terminal nested run.  Multiple runs remain nested so we
    # never guess which job belongs to the gap.
    if (isinstance(reply, dict) and not reply.get('run_id')
            and (reply.get('terminal') is True or reply.get('round_finished') is True)):
        nested_ids = []
        for key in ('backfill_runs', 'runs', 'source_runs_detail'):
            records = reply.get(key)
            if not isinstance(records, list):
                continue
            for item in records:
                if not isinstance(item, dict):
                    continue
                run_id = item.get('run_id')
                if (isinstance(run_id, str) and run_id.strip()
                        and item.get('started') is True and item.get('terminal') is True
                        and item.get('status') in ('completed', 'failed')):
                    nested_ids.append(run_id.strip())
        unique_ids = list(dict.fromkeys(nested_ids))
        if len(unique_ids) == 1:
            reply = dict(reply, run_id=unique_ids[0])
    if reply.get('terminal') is not True and reply.get('round_finished') is not True:
        return reply
    state=str(reply.get('status') or '').strip()
    # Some older I-project receivers returned a final, observation-only
    # no-start result as ``wait``.  The source contract says a finished round
    # must be a business verdict.  This narrow conversion is safe because it
    # requires terminal evidence, no run id, unchanged production, and no
    # access or deployment blocker.  It lets the controller release the old
    # reservation instead of treating a completed read as an in-flight job.
    if (state in ('wait', 'blocked') and reply.get('terminal') is True
            and reply.get('round_finished') is True
            and reply.get('started') is False and not reply.get('run_id')
            and reply.get('observation_only') is True
            and reply.get('production_unchanged') is True
            and not reply.get('availability') and not reply.get('ledger_state')
            and not reply.get('access_failure')
            and not reply.get('deployment_pending')):
        return dict(reply, status='failed', availability='UNKNOWN')
    if state.lower() not in ('completed','failed','empty','ready','unknown'):
        return reply
    value=str(reply.get('availability') or reply.get('ledger_state') or state).strip().upper()
    if value not in ('READY','EMPTY','UNKNOWN'):
        return reply
    if state.lower()=='failed' and value!='UNKNOWN':
        return reply
    normalized=dict(reply,availability=value,status={'READY':'completed','EMPTY':'empty','UNKNOWN':'failed'}[value])
    if state.upper()=='UNKNOWN' and 'round_finished' not in reply:
        normalized['round_finished']=True
    return normalized


def terminal(reply):
    return (reply.get('status') in ('completed','empty','failed')
            and (reply.get('terminal') is True or reply.get('round_finished') is True))


def message(db,gap,evidence,success):
    result=evidence['result']
    row=json.loads(gap['payload'])
    account=row.get('account_name') or row.get('account_id') or '指定账户'
    item=notice_history(db,[gap])[0]
    count=item['code_changes']
    if result.get('round_finished') is True and type(result.get('code_changes')) is int and result['code_changes']>=0:
        count=result['code_changes']
        if item['code_changes'] is not None:
            count=max(count,item['code_changes'])
    elif evidence.get('count_unknown') and not count:
        count=None
    changes='次数未确认' if count is None else f'已确认 {count} 次'
    label=attempt_label(item)
    amount='次数未确认' if evidence.get('count_unknown') else f"{gap['attempts']} 次（{label}）"
    if result.get('round_finished') is True and type(result.get('attempts')) is int and result['attempts']>=0:
        total=result['attempts']
        if gap['source'] in ('rpa_I','rpa_G'):
            total=max(total,gap['attempts'])
        amount=f"{total} 次（{label}）" if gap['source'] in ('rpa_I','rpa_G') else f"{total} 次（含改代码后重试）"
    empty=result.get('platform_empty') is True or result.get('status')=='empty'
    verdict=('EMPTY｜确认无数据' if empty else 'READY｜已补齐') if success else 'UNKNOWN｜尚未确认补齐'
    if success and not empty and type(result.get('rows_count')) is int and result['rows_count']>=0:
        verdict+=f"，共 {result['rows_count']} 条"
    lines=[f"{gap['source'][-1]} 机报告本轮处理结束，{verdict}",f"{account}｜{gap['period']}",f"数据表：{gap['tbl']}",
           *activity_lines(item,evidence,amount),f'代码修改：{changes}。']
    if not success:
        reason=item.get('access_reason') or plain_reason(result.get('reason') or result.get('reason_code'))
        summary=result.get('summary')
        unmatched=re.search(r'attribution_incomplete=(\d+)/(\d+)',str(result.get('ledger_reason') or ''))
        if unmatched:
            reason=f'{unmatched[2]} 条中有 {unmatched[1]} 条仍未匹配到原订单'
        elif isinstance(summary,str) and re.fullmatch(r'[一-鿿，。、 0-9]{3,100}',summary):
            reason=summary.rstrip('。')
        elif re.search(r'待原单|待匹配原单|等待原单|等待原始订单|未归属|waiting_for_original|attribution_incomplete',
                       str(result.get('reason') or '')):
            reason='部分记录仍未匹配到原订单'
        if not unmatched and type(result.get('rows_count')) is int and result['rows_count']>=0:
            lines.append(f"执行端报告 {result['rows_count']} 条，仍未确认完整。")
        lines.append('回补未成功的原因：'+reason+'。')
        update=result.get('local_update')
        if isinstance(update,dict) and update.get('stage')=='rolled_back':
            lines.append('本次代码已回退，采集数据保留。')
        elif count and '还没说明具体原因' not in item['repair_note']:
            lines.append(item['repair_note'])
    return '\n'.join(lines)


def notification_key(db,gap,req):
    key=gap['source'][-1].lower()+'-result-'+str(gap['id'])
    if not gap['notified']:
        return key
    # A renewed report can reuse a gap that still points to a legacy notice.
    # The prior day's delivered message is not this round's delivery receipt.
    previous=db.execute('SELECT tried,receipt FROM notification WHERE id=?',(gap['notified'],)).fetchone()
    if not previous or not previous['receipt'] or not previous['tried']:
        return None
    day=req.get('automatic_report_day')
    reported=str(req.get('baseline_reported') or '')[:10]
    if (day and day==reported and day>datetime.fromtimestamp(previous['tried'],BEIJING).date().isoformat()
            and req['phase'] in ('execute','repair')):
        return key+'-'+day
    return None


def save(db,gap,flight,req,result,*,used_repairs,new_terminal_runs,finance=False,range_finals=None):
    old=db.execute('SELECT evidence FROM history WHERE id=?',(flight['id'],)).fetchone()
    if old:
        return json.loads(old[0]).get('i_release')
    phase=req['phase']
    delivery=phase=='delivery_audit'
    origin=req['delivery']['ref'] if delivery else req['ref']
    if req['source'] in ('rpa_I',*c_owner.SOURCES) and (
            result.get('source_type') not in (None,req['source']) or
            str(result.get('ledger_id',gap['ledger']))!=str(gap['ledger'])):
        return 'audit'
    if req['source']=='rpa_G':
        # Compare only identifiers already supplied by G. Store aliases can change.
        scope=req['scope']
        for key in ('business_day','account_id'):
            if (scope.get(key) is not None and result.get(key) is not None
                    and str(result[key])!=str(scope[key])):
                return 'audit'
    if (result.get('original_ref') not in (None,origin) or
            (not result.get('original_ref') and result.get('ref') not in (None,req['ref']))):
        return 'audit'
    now=time.time()
    prior=req['previous']
    info=dict(prior,result=result,i_owner=True)
    repair_dispatch.remember_lookup(req, info)
    if req['source'] in c_owner.SOURCES and req.get('h_parallel') and result.get('needs_exclusive') is True:
        info['cg_exclusive']=True
    for key in ('source_runs_detail','source_runs','access_failure','access_final','source_turn','i_release','i_final_verified','lock_since',
                'counted_backfill_ids','phase_receipt','prepared_for','patch'):
        info.pop(key,None)
    for key in ('source_turn','phase_receipt'):
        if req.get(key):
            info[key]=req[key]
    attempts=gap['attempts']
    repairs=used_repairs(gap,prior)
    status=result.get('status')
    done=terminal(result)
    started=result.get('started') is True
    run=result.get('run_id')
    delay=0
    inspect_slider=False
    slider_final=False
    if pending_deployment(result):
        return 'audit'
    if delivery:
        # This read-only inquiry can retire the previous order only on the source's decision.
        if (result.get('original_ref')==origin and status=='wait'
                and req['delivery'].get('original_runner_terminal') and not started and not run):
            # The inquiry has ended. Keep the original protected by UNRESOLVED_DELIVERY,
            # without tying up an execution slot between read-only checks.
            due=max(gap['due'],now+COOLDOWN)
            info['i_followup_since']=prior.get('i_followup_since',now)
            with db:
                db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                           (flight['id'],gap['id'],phase,json.dumps(info,ensure_ascii=False),now))
                db.execute("""UPDATE gap SET state=CASE WHEN state='assigned' THEN 'waiting' ELSE state END,
                              due=?,detail=? WHERE id=?""",(due,'只读核查等待原单结果，不重派',gap['id']))
                db.execute('INSERT OR REPLACE INTO delivery_followup VALUES(?,?,?)',(gap['id'],'ready',due))
                db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
            return
        info.pop('i_followup_since',None)
        if not result.get('original_ref') or status in ('uncertain','wait') or not (
                done or status in ('not_backfill','audited','not_started')):
            return 'audit'
        records=result.get('runs')
        runs={r['run_id']:r for r in (records if isinstance(records,list) else []) if isinstance(r,dict)
              and isinstance(r.get('run_id'),str) and r['run_id'].strip()
              and r.get('status') in ('completed','failed')}
        if run and isinstance(run,str) and done:
            runs.setdefault(run,result)
        fresh=new_terminal_runs(db,gap,runs,now)
        info['counted_backfill_ids']=list(fresh)
        attempts+=len(fresh)
        repairs+=sum(r.get('phase')=='repair' for r in fresh.values())
        if not runs and done:
            info['count_unknown']=True
        if not done and status=='audited':
            done=result.get('source_outcome') in ('completed','empty')
            status=result.get('source_outcome') if done else status
    else:
        if (status=='uncertain'
                or (result.get('confirmed_not_started') and result.get('production_unchanged') is False)
                or (not done and (status not in ('wait','blocked') or started or run))):
            return 'audit'
        if run and (not isinstance(run,str) or not run.strip() or not new_terminal_runs(db,gap,{run:None},now)):
            return 'audit'
        if req['source'] in ('rpa_I','rpa_G') and result.get('backfill_runs'):
            try:
                fresh=i_runs.checked(db,gap,result['backfill_runs'],new_terminal_runs,now,current=run)
            except ValueError:
                return 'audit'
            if fresh:
                info['counted_backfill_ids']=list(fresh)
                info['source_runs_detail']=list(fresh.values())
                attempts+=len(fresh)
                repairs+=sum(r['phase']=='repair' for r in fresh.values())
        slider=repair_transition.slider_failure(req,result)
        prior_slider=prior.get('slider_repair')
        access='captcha' if slider else h_owner.access_reason(result)
        lock=busy(result) and not access
        if lock:
            info['lock_since']=prior.get('lock_since',now)
        # A read-only follow-up or a failed agent launch must not erase the
        # tested candidate. Never associate an old revision with a new case.
        waiting=(phase=='repair' and not done and not started and not run and not access and
                 result.get('production_unchanged') is not False and
                 (lock or result.get('observation_only') or result.get('confirmed_not_started')))
        if waiting:
            case=result.get('case') or prior.get('pending_case')
            if case:
                info['pending_case']=case
                if case!=prior.get('pending_case'):
                    info.pop('pending_revision',None)
                if result.get('change_id'):
                    info['pending_revision']=result['change_id']
                elif not info.get('pending_revision'):
                    old_result=prior.get('result') or {}
                    if old_result.get('case')==case and old_result.get('change_id'):
                        info['pending_revision']=old_result['change_id']
        else:
            info.pop('pending_case',None)
            info.pop('pending_revision',None)
        if access:
            info['access_failure']=access
        fixed=(result.get('repair_used') is True and not result.get('observation_only')
               or bool(result.get('change_id') and not lock and not waiting))
        if started or (done and run):
            if fixed:
                phase='repair'
            elif result.get('repair_used') is False:
                phase='execute'
            attempts+=1
            repairs+=int(phase=='repair')
            if req['source'] in ('rpa_I','rpa_G') and done and started and run and result.get('ledger_ids'):
                record=dict(result,kind='backfill',phase=phase,report_day=req.get('automatic_report_day'))
                if i_runs.match(record,json.loads(gap['payload'])):
                    fields=('run_id','phase','status','kind','report_day','started','terminal','evidence',
                            'ledger_ids','business_day','account_id','job_code','change_id')
                    info.setdefault('source_runs_detail',[]).append({k:record[k] for k in fields if k in record})
        elif access and (req['i_owner'].get('ordinary') or (
                req['i_owner'].get('repairs') and (fixed or not prior_slider))):
            attempts+=1
            info['access_before_start']=prior.get('access_before_start',0)+1
            phase='repair' if phase=='repair' and (fixed or not req['i_owner']['ordinary']) else 'execute'
            if phase=='repair':
                repairs+=1
                info['access_before_repair_run']=prior.get('access_before_repair_run',0)+1
        elif fixed and not lock and status=='blocked':
            info['repair_rounds']=prior.get('repair_rounds',0)+1
        elif done and not result.get('scheduled_run_id'):
            info['count_unknown']=True
        defect=(req['phase']=='execute' and repair_transition.confirmed_code_defect(result)
                and not access and not lock and not req['i_owner'].get('repair_paused'))
        if defect:
            info['confirmed_defect']=True
        # A live slider failure changes the next phase, never the counters
        # for an unmodified diagnosis or the limits on the existing order.
        repair_left=repairs+info.get('repair_rounds',0)<2 and req['i_owner'].get('repairs')
        inspect_slider=(slider and repair_left and not req['i_owner'].get('repair_paused')
                        and (req['phase']=='execute' or fixed))
        if inspect_slider:
            info['slider_repair']=True
        elif prior_slider and (slider or result.get('reason_code')=='no_code_defect'
                               or (not repair_left and access)):
            slider_final=True
            if access:
                info['access_final']=True
        elif prior_slider and access and not fixed:
            info.pop('slider_repair',None)
        delay=COOLDOWN if started or lock or result.get('confirmed_not_started') else 1800
        if req['source'] in c_owner.SOURCES and result.get('needs_exclusive') and not started:
            delay=COOLDOWN
        if access or result.get('external_blocker'):
            delay=1800
        try:
            until=datetime.fromisoformat(result.get('until'))
            if until.tzinfo:
                delay=max(delay,until.timestamp()-now)
        except (ValueError,TypeError,OverflowError):
            pass
        if defect and req['i_owner']['repairs'] and repairs+info.get('repair_rounds',0)<2:
            delay=repair_transition.delay(req,result,now,delay)
    if not delivery and not started and not access and not done:
        from timeout_queue import schedule_delay
        delay=schedule_delay(result,now,delay,req)
    info['repair_attempts']=repairs
    success=done and status in ('completed','empty')
    exhausted=attempts-repairs>=3 and repairs+info.get('repair_rounds',0)>=2
    if done and status=='failed' and result.get('round_finished') is True and not inspect_slider:
        info['source_finished']=True
        exhausted=True
    state='closed' if success else 'blocked' if exhausted or slider_final else 'waiting'
    if not success and not delivery and executor_policy.credentials(result):
        info['credential_pause']=True
        state='blocked'
    if req['source'] in ('rpa_I','rpa_G') and exhausted and not done and result.get('backfill_runs'):
        # Evidence of previous runs is not a new final business verdict.
        state='review'
    if delivery and not success:
        delay=COOLDOWN
    reason=clean_reason(result.get('reason') or result.get('reason_code') or status)
    if success:
        reason=req['source'][-1]+(' 机报告已确认无数据' if status=='empty' or result.get('platform_empty') else ' 机报告已补齐')
    if not delivery:
        info['i_release']=[('EMPTY' if status=='empty' or result.get('platform_empty') else 'FILLED')
                           if success else 'FAILED' if state=='blocked' else 'AUTO_DONE',reason[:255]]
    # A range writes all daily results and the final outbox in one transaction.
    if range_finals is not None:
        info['range_ref'] = req['ref']
    with db if range_finals is None else nullcontext():
        if range_finals is None:
            db.execute('BEGIN IMMEDIATE')
            executor_watch.check_snapshot(db,flight)
        if state=='waiting' and not attempts and not repairs:
            task_budget.discard_wait_clock(db,gap,flight,req,result)
        db.execute('INSERT INTO history VALUES(?,?,?,?,?)',(flight['id'],gap['id'],phase,json.dumps(info,ensure_ascii=False),now))
        db.execute("""UPDATE gap SET state=CASE WHEN state IN ('closed','recovered') AND ?='waiting'
                    THEN state ELSE ? END, attempts=?,due=?,detail=? WHERE id=?""",
                   (state,state,attempts,now+delay if state=='waiting' else now,reason,gap['id']))
        current=db.execute('SELECT * FROM gap WHERE id=?',(gap['id'],)).fetchone()
        ref=notification_key(db,current,req) if state in ('closed','blocked') and (
            not info.get('credential_pause') or done and result.get('round_finished') is True) else None
        if (ref and current['state']==state
                and not req.get('pilot') and not db.execute('SELECT 1 FROM gap WHERE ledger=? AND id>?',
                                                          (gap['ledger'],gap['id'])).fetchone()):
            if range_finals is not None:
                range_finals.append((current,info,state))
                return info.get('i_release')
            body=message(db,current,info,success)
            db.execute('INSERT OR IGNORE INTO notification(id,gaps,body) VALUES(?,?,?)',(ref,json.dumps([gap['id']]),body))
            db.execute('UPDATE gap SET notified=? WHERE id=?',(ref,gap['id']))
            if finance and success:
                receipt_backfills.record_owner(db,ref,current,req,result,now,finance)
        if delivery:
            db.execute('INSERT OR REPLACE INTO delivery_followup VALUES(?,?,?)',(gap['id'],'cleared',now))
            db.execute('DELETE FROM dispatch WHERE id=?',(flight['id'],))
    return info.get('i_release')


def notify(db,cfg,now,send):
    # Durable outbox, independent of the availability of the production database.
    return receipt_backfills.notify_owner(db,cfg,now,send,'[cgi]-result-*')
