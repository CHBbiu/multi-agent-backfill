"""A finished writer can leave its result unresolved without owning the entire source.

This evidence never clears an AUTO_HELD row. It only lets another platform through
the old tracker; admission still checks every active slot and production reservation.
"""
import json
import re
import cg_slots
import h_dispatch_slots as h_slots
import i_dispatch_slots as i_slots
import task_budget

OWNERS = {'rpa_H': ('rpa_H', 'rpa_H_DSH'), 'rpa_I': ('rpa-I-project',), 'rpa_K': ('rpa_K_code',),
          'rpa_J': ('rpa_J_code',)}
QUIET = ('process_exited','no_inflight','lock_released','no_delayed_retry','no_pending_write',
         'no_deployment','queue_empty')
PENDING = ('audit','late_original','queued','pending_transaction','deployment_pending','pending_write',
           'process_running','browser_active','pending_export','lock_held','pending_acceptance',
           'restore_pending','local_update','inplace_fix','modified_files','change_id','code_changes')
SUPERMARKET = {f'tmall-supermarket-{variant}{kind}-bill':'tmall_supermarket_payable_bill_detail'
               for variant in ('','kono-') for kind in ('payable','receivable')}


def family(source,scope):
    job,table=scope.get('job_code'),scope.get('table')
    if not job or not table:
        return None
    if source=='rpa_I':
        from paired_routes import ROUTES
        if SUPERMARKET.get(job)==table:
            return 'alibaba'
        if job in ('jd-merchant-settlement','qianniu-expense-daily-summary') and table in ROUTES[source][job]:
            return 'jd' if job=='jd-merchant-settlement' else 'alibaba'
        return i_slots.group(job,table)
    group,tables=h_slots.BY_SOURCE.get(source,{}).get(job,(None,()))
    return group if table in tables else None


def receivers(source):
    if not isinstance(source,str) or not re.fullmatch(r'rpa_[A-Z]',source):
        return ()
    return OWNERS.get(source,(source,))


def instruction(req):
    source=req.get('source')
    local=source=='api'
    if ((not local and (not receivers(source) or not req.get('original_session'))) or
            any(req.get(k) for k in ('delivery','range_batch','paired_batch','d_batch','shopee_batch','pilot'))):
        return ''
    identity='本机按原请求号核对进程树，省略 session。' if local else 'session 为 original_session。'
    return ('若业务终态仍为 uncertain 但确证原作业已退出，保留原判定及核查 ref、original_ref，附 resource_exit 对象。'
            '对象中 ref 为 original_ref。'+identity+'原样附原 scope、有作业号时附 run_id、evidence 证据列表及布尔字段 '
            + '、'.join(QUIET) + '、no_pending_export。修复单另附 repair_writes、pending_acceptance。'
            '按原会话、实际进程、排队、锁、导出、写入和部署逐项核实，未知填 null。process_exited 仅指原进程实际已退出。'
            '只据现有记录判断同机独立入口的账号、表、浏览器、桌面、下载、队列和写入锁，禁止启动。'
            '只列有证据完全独立的入口，independent_jobs 为任务代码字符串数组，independent_routes 每项含 job_code、table、account_id。'
            '若仅平台导出未知且已排除本地下载或续写风险，附 local_export_clear=true。')


def record(packet,proof,review):
    """Bind an independent, completed source review to the exact original writer."""
    req=packet['req']
    watch=packet.get('execution_watch') or {}
    if not isinstance(proof,dict) or not isinstance(review,dict):
        return False
    key=dict(ref=req['ref'],source=req['source'],phase=req['phase'],scope=dict(req['scope']),
             result_at=packet.get('result_at'))
    if req['source']=='api':
        key['local_started']=packet.get('local_started')
    else:
        key.update(session=packet.get('session'),request_id=packet.get('request_id'),
                   receiver=packet.get('receiver'),turn=watch.get('turn'))
    candidate=dict(key=key,proof=proof,review=review)
    if not valid(packet,candidate):
        return False
    packet['resource_exit']=candidate
    return True


def local_exit(packet,key,proof,review):
    # A wrapper PID or the lack of a remote session cannot prove local exit.
    from unknown_agent import local_runner_stopped
    ref,check=key['ref'],review.get('ref')
    return bool(key.get('local_started') and key['local_started']==packet.get('local_started')
                and packet['result'].get('ref')==ref and not proof.get('session')
                and isinstance(check,str) and check!=ref and review.get('read_finished') is True
                and all(isinstance(x,str) and re.fullmatch('[a-f0-9]{32}',x)
                        and local_runner_stopped(x) for x in (ref,check)))


def valid(packet,certificate):
    from tracking_scope import live
    req=packet['req']
    result=packet.get('result') or {}
    watch=packet.get('execution_watch') or {}
    if not isinstance(certificate,dict) or not isinstance(result,dict):
        return False
    key,proof,review=(certificate.get(k) for k in ('key','proof','review'))
    if not all(isinstance(v,dict) for v in (key,proof,review)):
        return False
    source=req['source']
    local=source=='api'
    if (req.get('phase_contract')!=3 or req.get('phase') not in ('execute','repair')
            or any(req.get(k) for k in ('pilot','delivery','range_batch','paired_batch','original_ref','shopee_batch','d_batch'))
            or not packet.get('guard') or not packet.get('submission_started')
            or (packet.get('j_uu') or {}).get('committed')
            or key.get('result_at',packet.get('result_at'))!=packet.get('result_at')
            or not packet.get('audit_needed') or result.get('status')!='uncertain'
            or result.get('terminal') or result.get('ref',req['ref'])!=req['ref']
            or result.get('original_ref',req['ref'])!=req['ref']
            or live(packet) or task_budget.in_flight(proof)
            or any(v.get('lock_released') is False or v.get('process_exited') is False
                   or v.get('no_inflight') is False for v in (result,proof))
            or any(v.get(k) for v in (packet,result,proof) for k in PENDING)):
        return False
    if any(not key.get(k) or key[k]!=req[k] for k in ('ref','source','phase','scope')):
        return False
    if local:
        if not local_exit(packet,key,proof,review):
            return False
    elif (not packet.get('observed_end') or packet.get('receiver') not in receivers(source)
            or any(not key.get(k) or key[k]!=packet.get(k) for k in ('session','receiver','request_id'))
            or watch.get('session')!=key['session'] or watch.get('ref')!=key['ref']
            or type(key.get('turn')) is not int or key['turn']<1 or watch.get('turn')!=key['turn']
            or not review.get('session') or review['session']==key['session']
            or not review.get('request_id') or review['request_id']==key['request_id']
            or review.get('receiver') not in receivers(source) or review.get('read_finished') is not True
            or type(review.get('observed_end')) not in (int,float)
            or type(packet.get('observed_end')) not in (int,float)
            or review['observed_end']<packet['observed_end']):
        return False
    if (proof.get('ref')!=key['ref'] or proof.get('session')!=key.get('session') or proof.get('scope')!=key['scope']
            or proof.get('source_type',source)!=source
            or not isinstance(proof.get('evidence'),list) or not proof['evidence']
            or not all(isinstance(v,str) and v.strip() for v in proof['evidence'])
            or any(proof.get(k) is not True for k in QUIET)
            or (result.get('run_id') and proof.get('run_id')!=result['run_id'])):
        return False
    if 'independent_jobs' in proof and (not isinstance(proof['independent_jobs'],list)
            or not all(isinstance(job,str) and job.strip() for job in proof['independent_jobs'])):
        return False
    if req['phase']=='repair' and (proof.get('repair_writes') is not False or proof.get('pending_acceptance') is not False):
        return False
    # A remote export that cannot be checked does not permit a retry or shared work.
    # Require positive, explicit confirmation for each unaffected local job.
    return proof.get('no_pending_export') is True or (
        proof.get('no_pending_export') is None and proof.get('local_export_clear') is True
        and isinstance(proof.get('independent_jobs'),list) and bool(proof['independent_jobs']))


def from_audit(packet,answer):
    audit=packet.get('audit') or {}
    req=packet['req']
    if (not audit.get('ref') or audit['ref']==req['ref'] or answer.get('status')!='uncertain'
            or answer.get('terminal') or answer.get('lock_released') is False or answer.get('no_inflight') is False
            or answer.get('process_exited') is False
            or (answer.get('run_id') and answer['run_id']!=(packet.get('result') or {}).get('run_id'))
            or answer.get('ref')!=audit['ref'] or answer.get('original_ref')!=req['ref']
            or audit.get('last_answer') or audit.get('receiver_failure') or task_budget.in_flight(answer)
            or any(answer.get(k) for k in PENDING)):
        return False
    copy=dict(packet)
    copy.pop('audit')
    if req['source']=='api':
        review=dict(ref=audit['ref'],read_finished=True)
    else:
        review={k:audit.get(k) for k in ('receiver','request_id','session','read_finished','observed_end')}
    if not record(copy,answer.get('resource_exit'),review):
        return False
    packet['resource_exit']=copy['resource_exit']
    return True


def freight_fix(req):
    """Only the reviewed aggregate repair. The owner still has to acquire exclusive deployment."""
    import i_local_repair
    scope=req.get('scope') or {}
    prior=req.get('previous') or {}
    result=prior.get('result') or {}
    evidence=result.get('defect_evidence') or {}
    owner=req.get('i_owner') or {}
    return (req.get('phase')=='repair' and i_local_repair.active(req)
            and isinstance(owner,dict) and owner.get('repairs',0)>0 and not owner.get('repair_paused')
            and scope.get('job_code')=='kuaishou-freight-insurance'
            and scope.get('table')=='kuaishou_freight_insurance_realtime' and scope.get('account_id')==77
            and prior.get('confirmed_defect') is True and result.get('reason_code')=='aggregate_refresh_unsupported'
            and isinstance(evidence,dict) and evidence.get('file')=='src/platforms/kuaishou_suite/recovery.py')


def read_only_store(req):
    scope=req['scope']
    if (req.get('phase')!='verify_recovered' or req['source']!='rpa_I' or req.get('period_type')!='day'
            or type(scope.get('account_id')) is not int or scope['account_id']<=0):
        return False
    job,_,alias=scope['job_code'].rpartition('.')
    return bool(alias and (job,scope['table']) in (
        ('five_rpa.xhs_aftersale','xhs_platform_after_sales_order_detail'),
        ('five_rpa.xhs_orders','xhs_merchant_order_detail')))


def independent(peer,packet,req):
    old=packet['req']
    source=old['source']
    left,right=old['scope'],req['scope']
    if (peer['machine']!='tracking:'+peer['id'] or peer['phase']!=old['phase'] or peer['id']!=old['ref']
            or source!=req['source'] or not packet.get('task_expired') or not valid(packet,packet.get('resource_exit'))
            or req.get('phase_contract')!=3
            or any(req.get(k) for k in ('delivery','pilot','original_ref','_tracking_only','range_batch',
                                        'paired_batch','shopee_batch','d_batch','d_exclusive'))
            or any((req.get('previous') or {}).get(k) for k in ('inplace_fix','patch','deployment_pending'))
            or not right.get('ledger_id') or left.get('ledger_id')==right['ledger_id']
            or left['job_code']==right.get('job_code')
            or left['table'].split('.')[-1].casefold()==(right.get('table') or '').split('.')[-1].casefold()):
        return False
    # These reviews only read existing receipts and rows. No collector or browser is opened.
    jug=source=='rpa_I' and left['job_code']=='xhs-juguang-account-flow' and family(source,left)=='xhs'
    if jug and read_only_store(req):
        return bool(left.get('account_id') and str(right['account_id'])!=str(left['account_id']))
    generic=source not in (*h_slots.SOURCES,'rpa_I')
    if ((req.get('phase')!='execute' and not (generic and req.get('phase')=='check'))
            or (req.get('previous') or {}).get('confirmed_defect')) and not (
            jug and freight_fix(req)):
        return False
    proof=packet['resource_exit']['proof']
    if 'independent_jobs' in proof and (not isinstance(proof['independent_jobs'],list)
                                         or right['job_code'] not in proof['independent_jobs']):
        return False
    if packet.get('session') and (req.get('previous',{}).get('source_turn') or {}).get('session_id')==packet['session']:
        return False
    if generic or source in (*cg_slots.SOURCES,'rpa_D'):
        if (req.get('period_type')!='day' or old.get('period_type')!='day'
                or not left.get('account_id') or not right.get('account_id')
                or not cg_slots.accounts(left) or not cg_slots.accounts(right)
                or cg_slots.accounts(left)&cg_slots.accounts(right)
                or not proof.get('independent_jobs') or not right.get('job_code') or not right.get('table')):
            return False
        if generic:
            # With no registered platform map, require explicit per-account isolation.
            routes=proof.get('independent_routes')
            return (proof.get('no_pending_export') is True and isinstance(routes,list)
                    and any(isinstance(route,dict) and all(route.get(k)==right[k]
                            for k in ('job_code','table','account_id')) for route in routes))
        if source=='rpa_D':
            clean=dict(peer,receipt=json.dumps(dict(req=old,session=packet['session'])))
            return bool(old.get('d_collection') and req.get('d_collection')
                        and h_slots.peer_scope(clean,req,tracking=True))
        a,b=cg_slots.family(old),cg_slots.family(req)
    else:
        a,b=family(source,left),family(source,right)
    if not a or not b or a==b:
        return False
    # K's all-shop Douyin reservation remains exclusive for every Douyin shop.
    all_shops=(source=='rpa_K' and left['job_code']=='douyin-buyin-service-fee'
               and left.get('account_id') is None and left.get('account_name') is None)
    monthly=(source=='rpa_K' and right['job_code']=='pupu-profit-monthly'
             and right.get('account_name')=='朴朴WIS旗舰店' and req.get('period_type')=='month')
    x,y=cg_slots.accounts(left),cg_slots.accounts(right)
    return bool((x or all_shops) and (y or monthly) and not x&y
                and (monthly or req.get('period_type')=='day'))
