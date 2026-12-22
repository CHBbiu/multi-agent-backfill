"""J-only fallback. The dispatcher owns admission and final accounting; UU never invents an AI receipt."""
import datetime as dt
import json
import logging
from pathlib import Path
import re
import time
import task_budget
from unknown_watch import in_current_intake
from uuid import uuid4

import executor_policy
from j_uu_source import HOST, BJ, expected_plan, matches, ROUTES, MG

ROOT = Path(__file__).resolve().parent
OUT = ROOT/'runtime/unknown-watch/j-uu'
TASK_NAME = 'RPA-J-UU-Fallback'
STALL = 600
RETRY = 60


def eligible(req):
    return (req.get('source')=='rpa_J' and not req.get('pilot') and req.get('phase') in ('check','execute')
            and req.get('phase_contract')==3 and req.get('period_type')=='day'
            and re.fullmatch('[0-9a-f]{32}',req.get('ref','')) is not None
            and matches(req.get('scope') or {}) and not req.get('previous',{}).get('patch')
            and not req.get('previous',{}).get('inplace_fix'))


def mapping(row, plan):
    if (row['source_type'],row['job_code'],row['table_name'],row.get('account_id'),row.get('account_name')) != (
            'rpa_J',ROUTES[MG][0],MG,*ROUTES[MG][1:3]):
        return False
    return all(plan.get(k)==v for k,v in expected_plan({'table':MG}).items()
               if k in ('database','account_column','account_value','date_column','table'))


def permit(req, receipt, gap, row, *, paused, conflict):
    if not eligible(req) or req['phase']!='execute' or not receipt.get('guard') or not row:
        return False
    scope=req['scope']
    plan=req['previous'].get('plan') or {}
    if (paused or conflict or gap['attempts']>=3 or gap['state']!='assigned'
            or row.get('state')!='UNKNOWN' or str(row['reported_at'])!=req['baseline_reported']
            or not in_current_intake(row,time.time())
            or executor_policy.pause(row,req['previous']) or row.get('source_type')!='rpa_J'
            or row.get('period_type')!='day' or scope['ledger_id']!=row.get('id')
            or scope['business_day']!=row.get('period') or scope['table']!=row.get('table_name')
            or any(scope[k]!=row.get(k) for k in ('account_id','account_name','job_code'))):
        return False
    return all(plan.get(k)==v for k,v in expected_plan(scope).items()
               if k in ('database','table','date_column','account_column','account_value'))


def result_path(ref, nonce):
    if not all(re.fullmatch('[a-f0-9]{32}',s) for s in (ref, nonce)):
        raise ValueError('invalid UU request id')
    return OUT/(ref+'-'+nonce+'.json')


def wait(req, reason):
    return dict(ref=req['ref'],status='wait',started=False,confirmed_not_started=True,
                reason=reason,until=(dt.datetime.now(BJ)+dt.timedelta(minutes=5)).isoformat(),route='uu')


def interpret(req, receipt, result):
    """Never transfer an ambiguous submission, or allow a read-only phase to collect."""
    u=receipt['j_uu']
    ref=req['ref']
    if result.get('host')!=HOST or result.get('ref')!=ref:
        return None
    link=result.get('link')
    action=result.get('action')
    if action in ('claimed','finished') and u.get('committed') and req['phase']=='execute':
        started=result.get('started_at')
        if (type(started) in (float,int) and 0<started<=time.time()
                and started>=u.get('commit_time',0)):
            u['confirmed_start']=min(started,u.get('confirmed_start') or started)
        elif action=='finished' and not u.get('confirmed_start'):
            # Legacy results have no launch stamp. Keep the terminal upper bound
            # explicitly separate from a confirmed start.
            receipt.setdefault('observed_end',time.time())
    if u.get('confirmed_start') and action in ('missing','skipped'):
        return None
    if action=='missing' and result.get('expired') is True and u.get('committed'):
        return wait(req,'J 机确认未取得本次执行锁，原启动窗口已过')
    if action=='finished' and u.get('committed') and req['phase']=='execute':
        code=result.get('reason_code')
        ok=result.get('ok') is True and result.get('verified') and result.get('source_report')
        if result.get('ok') and not ok:
            return None
        reason={'invalid_credentials':'平台确认账号或密码不匹配','generation_timeout':'平台报表生成超时',
                'collect_failed':'J 机生产采集未成功，未取得完整入库证据'}.get(code,'已核对来源回执和台账')
        return dict(ref=ref,route='uu',status='completed' if ok else 'failed',started=True,terminal=True,
                    full_scope_verified=bool(ok),run_id='uu-'+ref,reason=reason,reason_code=code,
                    source_report=result.get('source_report'),rows=result.get('count'),reported_at=result.get('reported'))
    if action=='skipped' and u.get('committed'):
        return wait(req,'J 机启动前复核未通过，未启动采集')
    if action!='probe':
        return None
    if result.get('session') and receipt.get('session') not in (None,result['session']):
        return None
    if result.get('request_id') and receipt.get('request_id') not in (None,result['request_id']):
        return None
    if result.get('request_id') and not receipt.get('request_id'):
        receipt['request_id']=result['request_id']
    if result.get('session') and not receipt.get('session'):
        receipt['session']=result['session']
    if link in ('running','unknown'):
        return None
    check=req['phase']=='check'
    if (check and result.get('verified') and result.get('source_report')
            and result.get('ledger') in ('READY','EMPTY') and link in ('absent','ended','not_launched')):
        return wait(req,'UU 已核实来源回执与入库结果，按最新台账收尾')
    safe=(link=='absent' and u.get('never_sent') is True and not receipt.get('session')
          and not receipt.get('request_id')) or (link=='not_launched' and not receipt.get('session'))
    if link=='ended':
        original=result.get('original') or {}
        if not check:
            if (original.get('status') in ('completed','failed') and original.get('run_id')
                    and original.get('started') is True and original.get('terminal') is True):
                return dict(original,route='uu_original')
            if (result.get('verified') and result.get('source_report') and result.get('business_trace')
                    and result.get('reported','')>req['baseline_reported']):
                return dict(ref=ref,route='uu_original',status='completed',run_id=ref,started=True,
                            terminal=True,full_scope_verified=True,reason='UU 已核实原会话、生产回执和台账')
            if original.get('confirmed_not_started') and original.get('started') is False:
                return wait(req,'原会话确认未启动，按原冷却时间重查')
            return None
        # This contract is strictly read-only. Do not treat an interrupted write as a plan.
        safe=not result.get('business_trace') and result.get('block')!='busy'
    if not safe:
        return None
    block=result.get('block')
    if block=='invalid_credentials':
        return dict(ref=ref,status='blocked',reason_code=block,reason='平台确认账号或密码不匹配',
                    started=False,confirmed_not_started=True,route='uu')
    if block:
        return wait(req,{'changed':'上报状态已变化，重新核对','existing_rows':'目标已有数据，等待原采集程序核查',
                         'date':'现有入口只能采集昨天，保留原范围','binding':'账号绑定发生变化',
                         'busy':'J 机正在处理原任务或临近定时采集','guard':'未核实原生产锁',
                         'write_mode':'无法确认原入口按业务键写入'}.get(block,'J 机暂不具备执行条件'))
    if check and result.get('ledger')=='UNKNOWN':
        return dict(ref=ref,status='ready',route='uu',**expected_plan(req['scope']))
    return None


def poll(req, receipt, save, primary, can_write, *, tracking_only=False):
    """Called only by the automatic J flight, after the normal guard and preflight."""
    u=receipt['j_uu']
    now=time.time()
    ref=req['ref']
    if u.get('pending'):
        path=result_path(ref,u['pending'])
        if path.exists():
            info=json.loads(path.read_text(encoding='utf8'))
            u['last']=info
            answer=interpret(req,receipt,info)
            if answer is not None:
                # Save result before consuming a terminal record. A restart cannot launch again.
                u['resolved']=answer
            u.pop('pending')
            u['next']=now+RETRY
            if info.get('action')=='probe' and info.get('link')=='not_launched' and not info.get('block'):
                u['not_launched']=True
                u['next']=0
            if info.get('action')=='error':
                logging.warning('J UU %s: %s',ref,info.get('error'))
                if not u.get('committed') and u['never_sent'] and not receipt.get('session') and not receipt.get('request_id'):
                    u.update(fallback=False,ai_next=now+RETRY,since=now+RETRY)
                    u.pop('transport_error',None)
            save(receipt)
        elif now-u['queued_at']>180:
            # A missing worker response must not strand the only pending nonce.
            # The old launch window is closed. A committed send may ONLY be followed.
            if u.get('committed'):
                u.setdefault('commit_time',u['queued_at'])
            u.pop('pending')
            u['next']=0 if u.get('committed') else now+RETRY
            save(receipt)
        if u.get('pending') and not receipt.get('session'):
            return None
    if u.get('resolved'):
        return u['resolved']
    tracking_only=tracking_only or req.get('_tracking_only') or task_budget.expired(req,now)
    if tracking_only and not u.get('committed') and not receipt.get('session') and not receipt.get('request_id'):
        if u.get('never_sent') is True and not u.get('pending'):
            return None
        u['fallback']=True  # unknown POST: read relay status by original ref only
    if not u.get('committed') and (not u.get('fallback') or receipt.get('session') or
                                    not u.get('never_sent') and not u.get('not_launched')):
        if now>=u.get('ai_next',0):
            u['ai_next']=now+(RETRY if u.get('fallback') else 15)
            save(receipt)
            # If POST acknowledgement is lost, ask UU about the same client_id.
            # Do not issue a second AI request while reconciling it.
            result=None if u.get('fallback') and not receipt.get('request_id') and not receipt.get('session') else primary()
            if result and (executor_policy.credentials(result) or not (
                               result.get('retryable') or result.get('failure_kind') or
                               result.get('status')=='uncertain' or result.get('reason')=='来源机未配置 Agent')):
                return result
            if result or u.get('transport_error') or now-u['since']>=STALL:
                if not u.get('fallback'):
                    logging.warning('J switching to UU for %s, issued=%s',ref,not u.get('never_sent'))
                u['fallback']=True
            save(receipt)
    if (not u.get('fallback') and not u.get('committed')) or u.get('pending') or now<u.get('next',0):
        return None
    action='follow' if u.get('committed') else 'probe'
    if (not tracking_only and action=='probe' and req['phase']=='execute' and not receipt.get('session')
            and (u.get('never_sent') and not receipt.get('request_id') or u.get('not_launched'))):
        if task_budget.expired(req):
            return wait(req,'整单已到截止时间，未启动备用采集')
        if not can_write():
            return wait(req,'主控复核未通过，未通过 UU 启动采集')
        action='execute'
        u['committed']=True
        u['commit_time']=now
    u.update(action=action,pending=uuid4().hex,queued_at=now)
    save(receipt)
    # The interactive task polls this durable marker. A restart doesn't require a new ticket.
    return None
