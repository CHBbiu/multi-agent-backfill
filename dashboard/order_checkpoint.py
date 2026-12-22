"""A stopped PDD refresh proves progress for one batch, never completion of any day."""
import json
from datetime import datetime

import i_result
import task_budget


def stopped(req,result):
    batch=req.get('range_batch') or {}
    if (not batch or req.get('source')!='rpa_C' or req.get('phase')!='execute'
            or not req.get('i_owner') or not req.get('task_deadline') or batch.get('verify_existing')
            or result.get('reason_code')!='deadline_reached' or result.get('daily')):
        return None
    scope=req['scope']
    if (scope['table']!='pdd_sales_order_detail' or not str(scope['job_code']).startswith('pdd_orders_refresh.')
            or req['ref']!=result.get('ref') or req['ref']!=result.get('original_ref')
            or result.get('source_type')!=req['source']
            or any(k not in result or result[k]!=scope[k] for k in ('ledger_id','table','job_code','account_id'))
            or result.get('account_name',scope.get('account_name'))!=scope.get('account_name')
            or result.get('window_start')!=batch['start'] or result.get('window_end')!=batch['end']
            or result.get('status')!='failed' or result.get('availability')!='UNKNOWN'
            or result.get('started') is not True or result.get('terminal') is not True
            or result.get('round_finished') is not False or result.get('activity')!='backfill'
            or result.get('observation_only') is not False or result.get('repair_used') is not False
            or result.get('process_status')!='ended' or result.get('lock_status')!='released'
            or result.get('deployment_status')!='unchanged' or task_budget.in_flight(result)
            or i_result.pending_deployment(result) or result.get('attempts')!=1
            or not isinstance(result.get('run_id'),str) or not result['run_id'].strip()
            or any(result.get(k) for k in ('needs_repair','change_id','code_changes','backfill_runs','runs',
                    'pending_transaction','queued','pending_export','confirmed_not_started','skipped_order_count'))):
        return None
    try:
        start,end=(datetime.fromisoformat(result[k]) for k in ('started_at','finished_at'))
        if not start.tzinfo or not end.tzinfo or end<start:
            return None
    except (TypeError,KeyError,ValueError):
        return None
    keys=('selected_order_count','success_order_count','pending_order_count','failed_order_count')
    if any(type(result.get(k)) is not int for k in keys):
        return None
    total,done,left,failed=(result[k] for k in keys)
    if failed or done<=0 or left<=0 or total!=done+left:
        return None
    return dict(run_id=result['run_id'],selected_order_count=total,success_order_count=done,
                pending_order_count=left,targets={str(m['ledger']):day for day,m in batch['members'].items()})


def verified(checkpoint,answer):
    return (isinstance(answer,dict) and answer.get('order_checkpoint')==checkpoint and answer.get('checkpoint_verified') is True
            and answer.get('remaining_only') is True and answer.get('targets')==checkpoint['targets'])


def ready(db,previous,members,now):
    """Revalidate the entire immutable set at admission and before submission."""
    checkpoint=previous['order_checkpoint']
    if checkpoint['targets']!={str(m['ledger']):day for day,m in members.items()}:
        return False
    for m in members.values():
        proof=db.execute("""SELECT evidence FROM timeout_queue WHERE gap_id=? AND original=?
                            AND status='ready' AND next_check>? AND until_at>? AND json_valid(evidence)""",
                         (m['id'],previous.get('range_ref'),now,now)).fetchone()
        if not proof or not verified(checkpoint,json.loads(proof[0])):
            return False
    return True


def instruction(checkpoint):
    return (f"只允许续接已核验断点，原作业 {checkpoint['run_id']}，已完成 {checkpoint['success_order_count']} 单，"
            f"仅续剩余 {checkpoint['pending_order_count']} 单。禁止从头执行、重复刷新已完成订单、按日重开、"
            "仅凭数量或日期推断断点。持原锁复核持久化订单清单、已提交页、未完成集合及范围，"
            "若断点变化、无法排除已完成订单或原入口不支持精确续跑，只读返回 wait，禁止执行。")
