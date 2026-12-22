"""Plain Chinese task outcomes based only on saved execution evidence."""
import json
import re
from repair_policy import attribution_deferred
from unknown_notice import plain_reason


def terminal(result):
    return (isinstance(result, dict) and result.get('status') in {'completed', 'failed'}
            and result.get('started') is True and result.get('terminal') is True
            and isinstance(result.get('run_id'), str) and bool(result['run_id'].strip()))


def counts(history, phase, result, previous, *, baseline_attempts=0):
    runs, changes = set(), set()
    unknown_runs = unknown_changes = False
    records = list(history) + [{'phase': phase, 'evidence': dict(previous, result=result)}]
    for item in records:
        evidence = item['evidence']
        if isinstance(evidence, str): evidence = json.loads(evidence)
        r = evidence.get('result') or {}
        p = item['phase']
        nested = r.get('runs') if r.get('status') != 'audited' else None
        all_nested = bool(nested) and isinstance(nested, list) and all(
            terminal(x) and x.get('ref') in (None, r.get('ref')) for x in nested)
        if all_nested: runs.update(x['run_id'] for x in nested)
        if terminal(r): runs.add(r['run_id'])
        elif not all_nested and p in {'execute', 'repair', 'notice'} and r.get('status') in {'completed', 'failed', 'uncertain'}:
            unknown_runs = True
        runs.update(x for x in evidence.get('counted_backfill_ids', []) if isinstance(x, str))
        has_change = False
        for patch in (evidence, evidence.get('patch'), evidence.get('code_change_report'), r):
            if isinstance(patch, dict) and patch.get('revision') and patch.get('files'):
                changes.add(('git', patch['revision'])); has_change = True
            if isinstance(patch, dict) and patch.get('modified_files'):
                if patch.get('backup_root'):
                    changes.add(('inplace', patch['backup_root'])); has_change = True
                else: unknown_changes = True
        if p == 'repair' and not has_change and r.get('confirmed_not_started') is not True:
            unknown_changes = True
        if (p in {'prepare_repair', 'notice'} and not has_change and 'modified_files' not in r
                and (evidence.get('code_change_report') or {}).get('modified_files') != []):
            unknown_changes = True
    if baseline_attempts > len(runs): unknown_runs = True
    return (None if unknown_runs else len(runs), None if unknown_changes else len(changes))


def outcome(phase, result, *, verified=False):
    if terminal(result):
        if result['status'] == 'failed': return 'failure', '回补失败'
        if verified: return 'verified', '回补成功（原表和台账已核验）'
        if result.get('full_scope_verified') is True: return 'source_success', '回补成功（来源机已核验）'
        return 'pending_success', '执行已结束，数据结果待核验'
    if result.get('confirmed_not_started') is True or result.get('status') in {'not_started', 'not_submitted'}:
        return 'not_started', '尚未执行回补'
    if (phase == 'prepare_repair' and result.get('status') in {'prepared', 'ready'}
            and ((result.get('revision') and result.get('files'))
                 or (result.get('inplace_fix') and result.get('modified_files') and result.get('backup_root')))):
        return 'prepared', '代码修改已完成，回补效果待确认'
    if phase in {'check', 'notice'} and result.get('status') in {'ready', 'repair_required', 'project_check'}:
        return 'checked', '核查已完成，尚未执行回补'
    if phase == 'check' and result.get('status') == 'wait':
        return 'waiting', '核查已完成，等待后续处理'
    if phase in {'check', 'prepare_repair'} and result.get('status') == 'blocked':
        return 'blocked', '任务未能继续'
    return 'uncertain', '执行结果待确认'


def build_message(gap, phase, result, history, previous, *, verified=False):
    kind, title = outcome(phase, result, verified=verified)
    attempts, changes = counts(history, phase, result, previous, baseline_attempts=gap.get('attempts', 0))
    row = json.loads(gap['payload']) if isinstance(gap['payload'], str) else gap['payload']
    name = str(row.get('account_name') or row.get('account_id') or '店铺身份待核实').replace('\n', ' ')
    technical = re.fullmatch(r'店铺[｜|]快手登录账号ID=\d+\s*/\s*shop_code=(\d+)', name)
    if technical: name = '快手店铺 ' + technical[1]
    where = '本机' if gap['source'] == 'api' else gap['source'].replace('rpa_', '') + ' 机'
    reason = str(result.get('reason') or result.get('reason_code') or '')
    deferred = attribution_deferred(gap['tbl'], reason)
    if kind in {'source_success', 'verified'}:
        detail = ('来源机已核对本次范围的数据；中央核账状态另行确认。' if not verified else '原表和台账一致，本次数据已补齐。')
    elif kind == 'pending_success': detail = '程序已运行结束，但还没有完整的数据核验结果。'
    elif kind == 'uncertain': detail = '还没收到与本次任务对应的完整结果，不能判断成功或失败。'
    elif deferred: detail = '部分售后订单没有找到对应的原订单，数据仍未完整归属。'
    elif kind == 'prepared': detail = '修复版已准备好，是否补齐数据要等实际回补后核验。'
    elif kind == 'checked': detail = '已取得来源核查结果，后续回补尚未执行。'
    elif kind == 'waiting': detail = '已收到完整核查结果；本次核查未启动回补，按来源给出的等待条件继续处理。'
    else: detail = plain_reason(reason) + '。'
    a = '次数未确认' if attempts is None else f'{attempts} 次'
    c = '次数未确认' if changes is None else f'{changes} 次'
    if deferred: repair = '按你的要求暂缓修改这类归属代码，保留未归属状态。'
    elif (result.get('git_repair') or {}).get('stage') == 'rolled_back': repair = '本次修改已回退，业务数据仍需按原记录核查。'
    elif changes is None: repair = '修改记录不完整，次数和效果尚未确认。'
    elif changes == 0: repair = '本次缺口尚无业务代码修改记录。'
    elif kind in {'source_success', 'verified'}:
        repair = ('修改后的程序已完成本次回补核验。' if phase == 'repair' else
                  '已有修改记录；本次数据已核验，是否使用该修复版本未注明。')
    elif kind == 'prepared': repair = '代码已修改，效果待实际回补确认。'
    elif kind == 'failure':
        repair = ('修改后的程序仍未补齐：' + plain_reason(reason) + '。' if phase == 'repair' else
                  '已有修改记录，这次仍未补齐，修改效果尚未确认。')
    else: repair = '已有代码修改记录，效果尚未确认。'
    return (f'{title}\n{gap["period"]}｜{name}｜{where}\n数据表：{gap["tbl"]}\n'
            f'回补：{a}（本次缺口已确认执行结束的次数，含改代码后重试）。\n'
            f'本次结果：{detail}\n代码修改：{c}。{repair}')
