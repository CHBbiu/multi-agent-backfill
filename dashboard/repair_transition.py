"""Decide when an ordinary task can hand off to its original repair protocol."""
from datetime import datetime
import re

import executor_policy
import h_owner
import i_owner
import task_budget


LOCK_WAIT = re.compile(r'job_busy|production_busy|deploy_pending|lock_busy|waiting_for_lock|pending_transaction_requires_review|等待.{0,5}锁|锁.{0,3}占用|生产.{0,4}忙',re.I)


def pending_deployment(reply):
    """An idle collector does not establish that an installed version was settled."""
    update=reply.get('local_update')
    stage=update.get('stage') if isinstance(update,dict) else None
    return (reply.get('deployment_pending') is True or reply.get('restore_verified') is False
            or stage in ('deployed','awaiting','awaiting_acceptance','rollback_pending')
            or reply.get('stage') in ('deployed','awaiting','awaiting_acceptance','rollback_pending'))


def busy(reply):
    return (reply.get('status') in ('wait','blocked') and reply.get('started') is False
            and not reply.get('run_id') and not reply.get('local_update')
            and reply.get('production_unchanged') is not False
            and bool(LOCK_WAIT.search(' '.join(str(reply.get(k) or '') for k in
                                               ('reason_code','reason','stage')))))


def repairable_preflight(result):
    proof = result.get('defect_evidence')
    if not isinstance(proof,dict) or result.get('reason_code') not in ('scoped_entry_missing','collector_defect'):
        return False
    paths=proof.get('file')
    if isinstance(paths,str):
        paths=[paths]
    return (isinstance(paths,list) and bool(paths) and all(isinstance(v,str) and v.strip()
            for v in (*paths,proof.get('limitation'),proof.get('test'))))


def blocked(result, *, slider=False):
    """A simultaneous external block or an ambiguous write takes precedence."""
    return (not isinstance(result,dict) or any(result.get(k) for k in (
            'original_ref','receipt_only','failure_kind','external_blocker',
            'permission_denied','lock_held','process_running','queued','pending_transaction',
            'next_window','waiting_for_lock','pending_export','cooldown','cooldown_until',
            'scheduled_export_pending','export_pending','pending_submission'))
            or result.get('no_inflight') is False or result.get('original_ended') is False
            or result.get('permission_ok') is False or result.get('lock_released') is False
            or result.get('reason_code') in ('queued','waiting_for_retry','cooldown','scheduled_resource_conflict',
                'permission_denied','desktop_lock_busy','executor_startup','waiting_for_export')
            or executor_policy.credentials(result) or busy(result) or pending_deployment(result)
            or task_budget.in_flight(result)
            or (not slider and (result.get('access_failure') or h_owner.access_reason(result))))


_SLIDER_FAILURE = re.compile(
    r'(?:滑块|拼图)(?:验证码?|滑块|拖动|[拖托]拽|拖拉|校验|尝试|多次|仍|均|操作|后|[0-9]+次|\s){0,6}'
    r'(?:失败|[未不]通过|[未不]成功|无法拖|拖不动)'
    r'|(?:slider|puzzle)(?:[ _-]*(?:drag|verification|captcha|challenge|validation|check)){0,3}'
    r'[ _-]*(?:fail(?:ed|ure)?|rejected)'
    r'|(?:无法拖动|无法拖拽|拖拽失败|拖动失败|拖拽不成功|拖动不成功|failed to drag).{0,8}?(?:滑块|拼图|slider|puzzle)',
    re.I)
_SLIDER_EXCLUDE = re.compile(
    r'本人|人工验证|手动验证|真人|扫码|短信|余额不足|服务欠费|未尝试|未触发|未出现|未进行|未拖|'
    r'上次|前次|此前|历史|仅查|仅复核|排队|等待冷却|冷却中|已通过|已成功|manual.verification|human.verification|'
    r'no slider|previous attempt|not attempted|sms|otp|(?:滑块|slider)[ _-]?(?:通过|成功|passed|succeeded)',
    re.I)


def slider_failure(req, result):
    """Only route a live rejected slider attempt to exclusive diagnosis."""
    if (req.get('phase') not in ('execute','repair') or not isinstance(result,dict)
            or req.get('source') not in (*h_owner.SOURCES,'rpa_C','rpa_G','rpa_I','rpa_J')
            or result.get('ref') not in (None,req.get('ref')) or result.get('observation_only')
            or result.get('access_failure') not in (None,'captcha','login')
            or result.get('activity') in ('review_only','scheduled_recovery')
            or result.get('status') not in ('failed','blocked','wait')
            or result.get('reason_code') in ('no_code_defect','manual_verification','human_verification_required')
            or not (result.get('started') is False and not result.get('run_id')
                    or result.get('started') is True and result.get('terminal') is True and result.get('run_id'))
            or blocked(result,slider=True)):
        return False
    # Do not use the ledger, prior receipts, or access_failure=captcha alone.
    text=' '.join(str(result.get(k) or '') for k in ('reason_code','reason','verification_type'))
    return (not _SLIDER_EXCLUDE.search(text)
            and not re.search(h_owner.ACCESS['rate_limit'][1],text,re.I)
            and (result.get('slider_drag_failed') is True or bool(_SLIDER_FAILURE.search(text))))


def slider_delay(result,now):
    """Retain the normal access cooldown and any longer platform hold."""
    return max(1800,hold(result,now,1800))


def confirmed_code_defect(result):
    """A failed terminal run or a safe preflight with reproducible evidence."""
    if (blocked(result) or any(result.get(k) for k in ('repair_used','change_id','modified_files',
            'inplace_fix','local_update','deployed','code_changes'))):
        return False
    # Exclusive admission is normal for repair. An exclusive resource request
    # alone is not proof. Require explicit evidence even for a write conflict.
    write=result
    if (result.get('needs_exclusive') is True
            and result.get('reason_code') in ('write_mode_conflict','write_policy_conflict')
            and (result.get('evidence') or executor_policy.text_write_conflict(result.get('reason')))):
        write=dict(result,needs_exclusive=False)
    return (i_owner.write_defect(write) or repairable_preflight(result) and (
        (result.get('status') in ('blocked','wait','repair_required') and result.get('started') is False
         and not result.get('run_id') and result.get('production_unchanged') is True)
        or (result.get('status')=='failed' and result.get('started') is True
            and result.get('terminal') is True and bool(result.get('run_id')))))


def delay(req,result,now,default):
    """Only waive the ordinary queue delay on the first transition to repair.

    The scheduler still checks the remaining budget, business locks, deadlines,
    pauses and active jobs. Never shorten a reported platform hold.
    """
    if (req['phase'] not in ('execute','check') or result.get('ref') not in (None,req['ref'])
            or result.get('round_finished') is True or task_budget.expired(req,now)
            or not confirmed_code_defect(result)):
        return default
    return hold(result,now,default)


def hold(result,now,default):
    if not result.get('until'):
        return 0
    try:
        until=datetime.fromisoformat(result['until'])
        if until.tzinfo is not None:
            return max(0,until.timestamp()-now)
    except (ValueError,TypeError,OverflowError,OSError):
        pass
    return default
