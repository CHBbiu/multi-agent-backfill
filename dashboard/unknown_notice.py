"""Plain-language Feishu notices, derived from saved execution evidence."""
import json
import re

from routes import ledger_account_id
from storage import clean_reason
from h_owner import ACCESS


def plain_reason(reason):
    text = clean_reason(reason).lower()
    rules = (
        (r'未就绪|attribution_incomplete|归属.*不完整', '部分订单还没匹配到所属店铺或业务日期，数据还不完整'),
        (r'unauthorizedaccess|read-only mode|access denied|拒绝访问|只读.*写|没有.*写.*权限',
         '当前运行账号没有修改文件的权限，程序改不了'),
        (r'额度用尽|quota|usage limit', '处理任务的工具额度已用完，暂时无法继续'),
        (r'浏览器.*超时|附加.*超时|playwright.*timeout|browser.*timeout|websocket.*超时',
         '采集程序连接网页超时，没能继续读取数据'),
        (r'login expired|登录.*过期|登录.*失效|登录页|人工登录|登录.*超时|认证失败',
         '平台登录没有通过，暂时读不到报表'),
        (r'验证码|短信验证', '平台要求完成验证码验证，暂时无法继续登录'),
        (r'尚未出数|未生成|not_yet_generated|collection_pending', '平台还没生成这段时间的报表，暂时没有数据可取'),
        (r'互斥|占用|生产锁', '其他采集任务正在运行，这次还不能开始'),
        (r'请求号不一致|回执.*不一致', '收到的处理结果和这次任务对不上，暂时无法确认结果'),
        (r'等待超时|会话.*超时|timeout|timed out', '等待处理结果超时，还没收到完整结果'),
        (r'修复版缺少|缺陷证据|尚未定位代码缺陷|未证实.*代码缺陷', '还没查清具体哪段程序有问题，暂时无法确定怎么修改'),
        (r'定向入口|范围字段|回执范围', '还没确认程序能只处理指定店铺和日期，暂时无法继续'),
        (r'invalid padding', '读取平台数据时，加密内容解析失败'),
        (r'入库失败|写库失败|数据库.*失败', '数据保存到数据库时出错，没能保存完整'),
    )
    for pattern, explanation in rules:
        if re.search(pattern, text):
            return explanation
    return '现有记录还没说明具体原因，需要继续核查'


def notice_history(db, gaps):
    enriched = []
    for gap in gaps:
        item = dict(gap)
        history = db.execute('SELECT id,phase,evidence FROM history WHERE gap_id=? ORDER BY ended,rowid',
                             (gap['id'],)).fetchall()
        changes = set()
        access_events = {}
        unproven_repairs = False
        repair_result = None
        backfill_reason = None
        for entry in history:
            evidence = json.loads(entry['evidence'])
            result = evidence.get('result') or {}
            kind = evidence.get('access_failure')
            if (kind in ACCESS and not result.get('observation_only') and not result.get('original_ref')
                    and not result.get('receipt_only') and entry['phase'] in ('execute','repair')):
                access_events[entry['id']] = kind
            if (evidence.get('repair_attempts',0)>evidence.get('access_before_repair_run',0)) or (entry['phase'] == 'repair'
                    and not (evidence.get('access_failure') and not result.get('repair_used'))):
                unproven_repairs = True
            # The same revision can be reused by multiple executions or audits.
            if item.get('source')=='rpa_I':
                records=evidence.get('source_runs_detail',[])
                if entry['phase']=='source_reconcile':
                    records=result.get('runs',[])
                for run in records:
                    if run.get('phase')=='repair' and run.get('change_id'):
                        changes.add(('revision',run['change_id']))
            if (evidence.get('i_owner') and not result.get('code_reused')
                    and isinstance(result.get('change_id'),str) and result['change_id'].strip()
                    and not (item.get('source')=='rpa_I' and (result.get('observation_only')
                        or result.get('status')=='wait' or result.get('repair_used') is False))):
                changes.add(('revision',result['change_id'].strip()))
            elif (evidence.get('h_owner') and isinstance(result.get('change_id'),str) and result['change_id'].strip()
                  and result.get('repair_used') is not False and not result.get('observation_only')
                  and not result.get('code_reused')):
                changes.add(('source',result['change_id'].strip()))
            else:
                for patch in (evidence.get('patch'), result):
                    if isinstance(patch, dict) and patch.get('revision') and patch.get('files'):
                        changes.add(('revision', patch['revision']))
                if result.get('inplace_fix') and result.get('modified_files'):
                    changes.add(('inplace', result.get('backup_root') or entry['id']))
            if entry['phase'] in {'prepare_repair', 'repair'}:
                repair_result = (entry['phase'], result)
            if entry['phase'] in {'execute', 'repair'} or (
                    entry['phase'] == 'check' and result.get('started') is True):
                backfill_reason = result.get('reason')
        # A repair execution count is not proof that code was changed that many times.
        item['access_events'] = list(access_events.values())
        item['code_changes'] = len(changes) if changes or (history and not unproven_repairs) else None
        item['backfill_reason'] = backfill_reason or item.get('detail', '')
        if repair_result:
            phase, result = repair_result
            status = result.get('status')
            if status == 'uncertain':
                repair_note = '修改结果还没确认：' + plain_reason(result.get('reason'))
            elif phase == 'prepare_repair' and status in {'prepared', 'ready'} and changes:
                repair_note = '代码已修改，是否能补齐数据还未确认'
            elif phase == 'repair' and status in {'failed', 'completed'}:
                repair_note = '修改后的程序仍未补齐数据：' + plain_reason(result.get('reason'))
            else:
                repair_note = '修改未完成：' + plain_reason(result.get('reason'))
        elif changes:
            repair_note = '已找到代码修改记录，修改效果还未确认'
        elif history:
            repair_note = '尚未确认有代码修改；' + plain_reason(item.get('detail'))
        else:
            repair_note = '没有完整的修改记录，次数和原因还未确认'
        item['repair_note'] = repair_note
        if history and (evidence.get('h_owner') or evidence.get('i_owner')):
            item['access_before_start']=evidence.get('access_before_start',0)
            if (evidence.get('access_final') or evidence.get('i_owner')) and evidence.get('access_failure') in ACCESS:
                item['access_reason']=ACCESS[evidence['access_failure']][0]
                if not unproven_repairs and not changes:
                    item['repair_note']='本次是平台验证或访问限制，未改代码'
        enriched.append(item)
    return enriched


def activity_lines(item,evidence,amount):
    result=evidence['result']
    scheduled=(result.get('activity')=='scheduled_recovery' and result.get('observation_only')
               and result.get('scheduled_run_id'))
    events=item.get('access_events') or []
    if not events and not scheduled:
        return [f'回补：{amount}。']
    blocked=item.get('access_before_start',0)
    actual=item['attempts']-blocked
    label=('次数未确认' if actual<0 or evidence.get('count_unknown')
           else f'{actual} 次（含改码后重试）')
    lines=[f'实际定向回补：{label}。']
    if events:
        parts=[f'{ACCESS[k][0]} {events.count(k)} 次' for k in ACCESS if k in events]
        lines.append('平台受阻：'+'，'.join(parts)+'。')
    if blocked:
        lines.append(f"按次数限制计入回补：{item['attempts']} 次（含 {blocked} 次启动前被平台拦截）。")
    if scheduled:
        lines.insert(0,'恢复来源：原定时采集，本次核对没有再次采集。')
    return lines


def attempt_label(item):
    count=item.get('access_before_start',0)
    return (f'含 {count} 次启动前被平台拦截，修改后如有重试也计入' if count else
            '每个账户已确认执行结束的次数，含改代码后重试')


def build_message(gaps):
    groups = {}
    for gap in gaps:
        gap = dict(gap)
        row = json.loads(gap['payload'])
        uncertain = gap['state'] == 'uncertain'
        reason = ('执行结果待确认，还不能判断是否成功' if uncertain else
                  plain_reason(gap.get('backfill_reason', gap.get('detail'))))
        changes = gap.get('code_changes')
        repair_note = gap.get('repair_note', '没有完整的修改记录，次数和原因还未确认')
        reason=gap.get('access_reason') or reason
        key = (gap['source'], gap['tbl'], gap['period'], gap['attempts'], changes, reason, repair_note, uncertain,attempt_label(gap))
        accounts = groups.setdefault(key, {})
        account = ledger_account_id(row)
        name = row.get('account_name') or (str(account) if account is not None else '账户身份待核实')
        if account is None and row.get('account_name'):
            name += '（账户身份待核实）'
        accounts[(account, row.get('job_code'), name)] = name
    lines = ['本轮处理结束：数据仍未补齐']
    for (source, table, period, attempts, changes, reason, repair_note, uncertain,label), accounts in groups.items():
        where = '本机' if source == 'api' else source.replace('rpa_', '') + ' 机'
        count = f'已确认 {changes} 次' if changes is not None else '次数未确认'
        names = '、'.join(accounts.values())
        backfill_label = '当前情况' if uncertain or not attempts else '回补未成功的原因'
        lines.append(f'{period}｜{names}｜{where}\n数据表：{table}\n'
                     f'回补：{attempts} 次（{label}）。\n'
                     f'{backfill_label}：{reason}。\n'
                     f'代码修改：{count}。{repair_note}。')
    return '\n\n'.join(lines)
