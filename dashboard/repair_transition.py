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


def blocked(result):
    """A simultaneous external block or an ambiguous write takes precedence."""
    return (not isinstance(result,dict) or any(result.get(k) for k in (
            'original_ref','receipt_only','failure_kind','external_blocker','access_failure',
            'permission_denied','lock_held','process_running','queued','pending_transaction',
            'next_window','waiting_for_lock','pending_export','cooldown','cooldown_until',
            'scheduled_export_pending','export_pending','pending_submission'))
            or result.get('no_inflight') is False or result.get('original_ended') is False
            or result.get('permission_ok') is False or result.get('lock_released') is False
            or result.get('reason_code') in ('queued','waiting_for_retry','cooldown','scheduled_resource_conflict',
                'permission_denied','desktop_lock_busy','executor_startup','waiting_for_export')
            or executor_policy.credentials(result) or busy(result) or pending_deployment(result)
            or task_budget.in_flight(result) or h_owner.access_reason(result))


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
