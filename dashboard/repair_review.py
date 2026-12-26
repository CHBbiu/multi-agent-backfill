"""Idempotent Beijing close-of-day review; no job submission or notifications."""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sqlite3
import time
from collections import defaultdict, Counter
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import yaml
import repair_memory as rm
import solution_memory
from storage import BEIJING

LOG = logging.getLogger(__name__)
LEGACY = {
    '121c443349cc428f87c4cb83c5918e51':'跨日订单的费用投影超出待修业务日。',
    '2995b5598294473db59aaf7d8fd5238a':'',
    '46f8dd538c6b46ee9f04a5b6aee80b15':'',
    'f5519d31d1df48b9b41dc1a970dccf84':'',
}
# A template can only be promoted when two *different platforms* have
# independently verified the same technique; never copy their shop rules.
TEMPLATES = {
    '幂等写入': ('目标入口存在先删后插或覆盖并发变更的风险。','已查清业务唯一键、事务范围和锁，允许按键增量修复。',
              ['按业务唯一键新增或条件更新，保留其他进程的改动。','隔离验证原故障、正常写入及重复运行，核对相邻范围未变。']),
    '分页终止': ('默认分页边界可能造成数据遗漏或错误终止。','能核实响应页码、范围和平台总数。',
              ['核验每一页的范围和连续性，按本平台协议判断结束。','用短页、空页和重复页验证完整性，对比官方总量。']),
    '文件完整性': ('下载中的文件可能被提前读取。','导出任务与本次文件一一匹配。',
              ['确认临时文件消失且大小稳定，校验文件格式及必要字段。','核对目标范围、导出总数和写入结果。']),
    '页面状态': ('未确认页面状态时使用旧页面数据或重复点击。','登录身份已核实，能识别目标页面的选中状态或数据版本。',
              ['等待本次查询对应的响应与页面状态一致，已选中时避免重复点击。','核对筛选范围与结果条数，保留原有验证和超时。']),
    '日期边界': ('处理窗口与业务日期不一致可能影响其他期间。','已明确平台时区、自然日边界及写入键。',
              ['先核实来源批次实际覆盖日期，限制写入及上报到授权范围。','核对目标日完整性并验证相邻日期没有被改动。']),
}


def stamp(ts):
    return datetime.fromtimestamp(ts,BEIJING).strftime('%Y-%m-%d %H:%M:%S')


def atomic(path, value):
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+'.'+uuid4().hex+'.tmp')
    tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf8')
    os.replace(tmp,path)


def legacy():
    """Keep existing notes untouched. Only specific code fixes reviewed for reuse qualify."""
    for cid,fallback in LEGACY.items():
        path=rm.PROJECT/'cases'/(cid+'.md')
        if not path.exists():
            continue
        body=path.read_text(encoding='utf-8-sig')
        meta=yaml.safe_load(body.split('---',2)[1])
        if meta.get('status')!='verified' or meta.get('case_id')!=cid:
            continue
        parts={k:v.strip() for k,v in re.findall(r'## ([^\n]+)\n(.*?)(?=## |\Z)',body,re.S)}
        steps=[s[2:] for s in parts['处理步骤'].splitlines() if s.startswith('- ') and not s.startswith('- 原')]
        yield dict(ref=cid,source=meta['source_machine'],table=meta['dataset'],reason=meta['symptom'],
                   cause=parts.get('已确认原因') or fallback,applicability=parts['适用条件'],steps=steps,
                   verification=parts['验收'].split('中央回补记录')[0],time=path.stat().st_mtime,
                   evidence='cases/'+cid+'.md',status='success',legacy=True,file_hash=rm.digest(body))


def make_case(row):
    cleaned=rm.sanitized_solution(row,set())
    cleaned.pop('lesson')
    cleaned.pop('case_feedback')
    if (row['status']!='success' or not all(cleaned[k] for k in ('cause','steps','verification','applicability'))
            or not row.get('source') or not row.get('table')):
        return None
    table=rm.clean(row['table'].split('.')[-1].casefold(),110)
    source=rm.clean(row['source'],40)
    legacy_note=row.get('legacy',False)
    cid=row['ref'] if legacy_note else rm.digest('repair',source,table,cleaned['cause'],cleaned['steps'])
    reason=rm.signature(row.get('reason'))
    features=rm.tags(' '.join([reason,cleaned['cause'],*cleaned['steps']]))
    return dict(cleaned,case_id=cid,title=cleaned['cause'][:55],source=source,table=table,
                reason=reason,time=row['time'],tags=features,level='专项',folder='cases' if legacy_note else 'repairs',
                file_hash=row.get('file_hash'),published=legacy_note,refs=[row['ref']],status='待验证',
                lookups=0,adopted=0,success=0,cross=0,recurrences=0,failed=0,scheduled=0,
                last_verified=stamp(row['time']),advice='等待后续定时采集核验。')


def generalize(cases):
    for tag,(cause,scope,steps) in TEMPLATES.items():
        group=[c for c in cases if tag in c['tags'] and c['status'] not in ('已失效','待优化') and c['level']=='专项']
        if len({rm.platform(c['table']) for c in group}-{''})<2:
            continue
        cid=rm.digest('common',tag,steps)
        ordered=sorted(group,key=lambda c:c['time'])
        first=next(c for c in ordered if rm.platform(c['table']))
        other=next(c for c in ordered if rm.platform(c['table']) and rm.platform(c['table'])!=rm.platform(first['table']))
        c=make_case(dict(ref=cid,source='综合',table='common',status='success',time=other['time'],
                         cause=cause,reason=tag,applicability=scope,steps=steps,
                         verification='跨平台归纳，适用性须逐单核实。'))
        c.update(case_id=cid,level='通用',tags=[tag],refs=sorted(x['case_id'] for x in group),
                 title=tag+'通用检查',last_verified='')
        yield c


def event_log():
    with rm.events() as db:
        rows=db.execute('SELECT kind,ref,ts,body FROM event WHERE seq>? ORDER BY seq',(0,)).fetchall()
    return {(k,r):(t,json.loads(b)) for k,r,t,b in rows}


def reconcile(rows, events):
    """Use actual accepted history first. Manual/local repairs can supply a standalone result."""
    known={r['ref']:r for r in rows}
    for (kind,ref),(ts,item) in list(events.items()):
        if kind!='lookup':
            continue
        old=known.get(ref)
        t,answer=events.get(('outcome',ref),(0,{}))
        if (old and answer and item.get('executor') and not item.get('manual') and
                (old.get('source'),old.get('table'))==(item.get('source'),item.get('table'))):
            # An offline lookup can arrive after history is committed. Rejoin
            # explicit adoption from the verified event, never infer it from a hit.
            adopted=rm.sanitized_solution(answer,{c['case_id'] for c in item['cases']})
            if adopted['adopted_case_ids']:
                old=known[ref]=dict(old,adopted_case_ids=adopted['adopted_case_ids'],
                                    case_feedback=adopted['case_feedback'])
        if old and old['status'] in ('success','failed') and answer.get('status','pending')=='pending':
            sol=rm.sanitized_solution(old,{c['case_id'] for c in item['cases']})
            sol['adopted_case_ids']=sol['adopted_case_ids'] or answer.get('adopted_case_ids',[])
            events['outcome',ref]=(old['time'],dict(sol,status=old['status']))
        elif not old and answer.get('manual') and answer.get('changed'):
            from repair_history import _UNSAFE
            if _UNSAFE.search(json.dumps([item['reason'],answer],ensure_ascii=False)):
                continue
            known[ref]=dict(item,**answer,ref=ref,time=t,evidence='event/'+ref)
    return list(known.values())


def evaluate(cases,events,counts):
    by_id={c['case_id']:c for c in cases}
    observations=defaultdict(list)
    for (kind,ref),(ts,item) in events.items():
        if kind=='observe' and item['case_id'] in by_id:
            observations[item['case_id']].append((ts,item['kind']))
        if kind!='lookup':
            continue
        when,result=events.get(('outcome',ref),(ts,{}))
        for match in item['cases']:
            cid=match['case_id']
            c=by_id.get(cid)
            if not c:
                continue
            c['lookups']+=1
            if cid not in result.get('adopted_case_ids',[]):
                continue
            c['adopted']+=1
            counts[stamp(when)[:10]]['adopted']+=1
            if c['source']!=item['source'] and c['level']=='专项':
                c['cross']+=1
            rating=(result.get('case_feedback') or {}).get(cid)
            if result['status']=='success' and (rating=='success' or
                                                 (rating is None and not item.get('executor'))):
                c['success']+=1
                counts[stamp(when)[:10]]['success']+=1
                c['last_verified']=max(c['last_verified'],stamp(when))
            if (rating=='invalid' and result.get('lesson') and result.get('verification')
                    and result['status'] in ('success','failed')) or (
                    result['status']=='failed' and not item.get('executor') and rating is None):
                c['failed']+=1
                observations[cid].append((when,'failed'))
    for c in cases:
        cid=c['case_id']
        counts[stamp(c['time'])[:10]]['added']+=1
        for when,kind in sorted(observations[cid]):
            if kind=='scheduled_ok':
                c['scheduled']+=1
                c['last_verified']=max(c['last_verified'],stamp(when))
            if kind=='recurrence':
                c['recurrences']+=1
                counts[stamp(when)[:10]]['recurrences']+=1
            if kind=='restore':
                c.update(status='待验证',scheduled=0,advice='已重新核实，等待新的定时证据。')
            if kind=='retire':
                c.update(status='已失效',advice='已确认不再适用，保留历史并停止推荐。')
            if kind in ('recurrence','failed') and c['status'] not in ('已失效','待优化'):
                c.update(status='待优化',advice='暂停推荐，复查失败原因、版本差异及适用条件。')
                counts[stamp(when)[:10]]['optimized']+=1
        if c['status'] in ('已失效','待优化'):
            continue
        if c['scheduled']:
            c.update(status='已验证',advice='有后续定时成功证据，继续观察。')
            if c['success']>=3 and c['scheduled']>=2 and not c['recurrences'] and not c['failed']:
                c.update(status='优质经验',advice='多次复用及定时验证通过，同等条件下优先推荐。')


def note(c):
    meta={'title':c['title'],'dataset':c['table'],'source_machine':c['source'],'symptom':c['reason'],
          'case_id':c['case_id'],'lifecycle':c['status'],'category':'repair','managed_by':'repair-review-v1'}
    lines=['---',*[k+': '+json.dumps(v,ensure_ascii=False) for k,v in meta.items()],'---','',
           '## 现象',c['reason'] or '见已确认原因','','## 已确认原因',c['cause'],'','## 适用条件',c['applicability'],
           '','## 处理步骤',*['- '+s for s in c['steps']],'','## 核验',c['verification'],'',
           '## 后续观察',c['advice'],f"检索命中 {c['lookups']}，采用 {c['adopted']}，成功 {c['success']}，"
           f"跨机采用 {c['cross']}，复发 {c['recurrences']}，定时成功 {c['scheduled']}。",
           '','## 依据编号',*['- '+rm.digest(r) for r in c['refs']]]
    return '\n'.join(lines)+'\n'


def publish(client,c,previous):
    """Reconcile a previous interrupted write; never overwrite a user edit."""
    cid=c['case_id']
    name='repairs/'+cid+'.md'
    path=rm.PROJECT/name
    text=note(c)
    exists=path.is_file()
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError('案例路径异常')
    raw=path.read_text(encoding='utf-8-sig') if exists else ''
    def identical(content):
        if not content.startswith('---\n') or content.count('---\n')<2:
            return False
        _,front,body=content.split('---\n',2)
        meta=yaml.safe_load(front)
        return (all(meta.get(k)==v for k,v in yaml.safe_load(text.split('---\n')[1]).items())
                and body.strip()==text.split('---\n',2)[2].strip())
    if not identical(raw):
        if exists and (not previous or previous.get('file_hash')!=rm.digest(raw)):
            raise ValueError('内容有外部变动，保留人工编辑')
        result=client.tool('bm_write',identifier=name,content=text,overwrite=exists)
        if not isinstance(result,dict) or result.get('file_path')!=name:
            raise ValueError('未收到对应笔记回执')
        # MCP may acknowledge before its local Markdown mirror is flushed.
        deadline=time.monotonic()+30
        while True:
            raw=path.read_text(encoding='utf-8-sig') if path.is_file() else ''
            if identical(raw):
                break
            if time.monotonic()>=deadline:
                raise ValueError('笔记写后核对失败')
            time.sleep(0.5)
    if not previous or not previous.get('published') or previous.get('file_hash')!=rm.digest(raw):
        hits=client.tool('bm_search',filters={'case_id':cid,'category':'repair'},compact=True,page_size=2)['results']
        if [h['file_path'] for h in hits]!=[name]:
            raise ValueError('案例索引未确认')
    c.update(file_hash=rm.digest(raw),published=True)


def sync(cases,old):
    previous={c['case_id']:c for c in old}
    changed=[]
    for c in cases:
        if c['folder']=='cases':
            continue
        prior=previous.get(c['case_id'])
        path=rm.PROJECT/'repairs'/(c['case_id']+'.md')
        if (prior and prior['published'] and note(prior)==note(c) and not path.is_symlink() and path.is_file()
                and rm.digest(path.read_text(encoding='utf-8-sig'))==prior['file_hash']):
            c.update(published=True,file_hash=prior['file_hash'])
        else:
            c['file_hash']=(prior or {}).get('file_hash')
            changed.append(c)
    if not changed:
        return
    try:
        # Creating a new note also runs the server's optional similar-note
        # search. It can take minutes on the local CPU. Never run on dispatch.
        with solution_memory.memory(timeout=150) as client:
            for c in changed:
                try:
                    publish(client,c,previous.get(c['case_id']))
                except Exception as exc:
                    LOG.warning('案例 %s 仍待发布 %s',c['case_id'],type(exc).__name__)
    except Exception as exc:
        LOG.warning('等待 Basic Memory 恢复 %s',type(exc).__name__)



def build(rows,events,now,signals=(0,0),previous=None):
    counts=defaultdict(Counter)
    for (kind,ref),(ts,item) in events.items():
        if kind=='lookup':
            counts[stamp(ts)[:10]]['lookups']+=1
    grouped={}
    # Only additional confirmed code defects count as recurrences. Same raw
    # status (e.g. collector_failed) is not a diagnosis.
    reasons={}
    for row in sorted(rows,key=lambda x:x['time']):
        case=make_case(row)
        if not case:
            continue
        key=case['source'],case['table'],case['cause']
        older=reasons.get(key)
        if (older and older['ref']!=row['ref'] and row.get('gap_id')
                and older.get('gap_id') and older['gap_id']!=row['gap_id']
                and row['time']>older['time']+86400
                and older['case_id'] not in row.get('adopted_case_ids',[])):
            events['observe','repeat-'+row['ref']]=(row['time'],dict(case_id=older['case_id'],kind='recurrence'))
        reasons[key]=dict(row,case_id=case['case_id'])
        prior=grouped.setdefault(case['case_id'],case)
        if row['ref'] not in prior['refs']:
            prior['refs'].append(row['ref'])
    cases=list(grouped.values())
    evaluate(cases,events,counts)
    common=list(generalize(cases))
    evaluate(common,events,counts)
    cases.extend(common)
    # Preserve disabled common notes when their supporting evidence disappeared.
    for old in previous or []:
        if old['level']=='通用' and not any(c['case_id']==old['case_id'] for c in common):
            cases.append(dict(old,status='已失效',advice='支持该归纳的有效平台不足两个，已撤回。'))
    day=stamp(now)[:10]
    days={day,*counts}
    for i in range(7):
        days.add(stamp(now-i*86400)[:10])
    daily=[dict(day=d,**{k:counts[d][k] for k in ('added','lookups','adopted','success','recurrences','optimized')})
           for d in sorted(days,reverse=True) if d<=day]
    skipped=Counter(row['status'] for row in rows if row['status']!='success')
    summary=dict(daily[0],total=len(cases),skipped=sum(skipped.values()),pending_publish=0)
    notes=[f"按原单去重。{skipped['pending']} 条缺少完整证据或未结，{skipped['failed']} 条修复未通过，均未推荐。",
           '检索按原请求统计。采用和成功按案例统计，仅以实际回执为准。待验证方案仅供核对。',
           '首次修复日期决定新增归属。漏报及跨天终态在下次复盘回填，历史查询不推算采用。',
           f'另有 {signals[0]} 条后续台账结果未能证明由定时作业产生，未计定时成功。' if signals[0]>=0
           else '本次后续定时核对未完成，保留已有证据。']
    if signals[1]:
        notes.append(f'{signals[1]} 组定时核对因索引范围未确认而暂缓。')
    return cases,dict(generated_at=stamp(now),day=day,summary=summary,daily=daily,notes=notes)


def lessons(events):
    """Only confirmed failure lessons; never recommend them as success recipes."""
    from repair_history import _UNSAFE
    out=[]
    for (kind,ref),(ts,row) in events.items():
        if kind!='outcome' or row.get('status') not in ('success','failed'):
            continue
        query=events.get(('lookup',ref),(0,{}))[1]
        note=rm.clean(row.get('lesson'))
        reason=rm.clean(query.get('reason'),180)
        if not (note and row.get('verification') and query.get('table') and reason):
            continue
        if _UNSAFE.search(note+' '+reason):continue
        out.append(dict(table=query['table'],reason=reason,tags=rm.tags(reason),
                        lesson=note,at=stamp(ts)))
    return sorted(out,key=lambda x:x['at'],reverse=True)[:200]


def review(*, dry=False, follow=True):
    from repair_history import extract
    now=time.time()
    old=rm.read_catalog()
    signals=(-1,0)
    with closing(sqlite3.connect(rm.STATE.as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
        db.row_factory=sqlite3.Row
        base=list(legacy())+list(extract(db))
        rows=reconcile(base,event_log())
        if follow and not dry:
            from repair_followup import observe
            try:
                signals=observe(db,[c for r in rows if (c:=make_case(r))],rows,now)
            except Exception as exc:
                LOG.warning('定时核验暂缓 %s',type(exc).__name__)
    events=event_log()
    rows=reconcile(base,events)
    cases,report=build(rows,events,now,signals,old)
    if dry:
        return dict(report['summary'],sources=Counter(c['source'] for c in cases),
                    levels=Counter(c['level'] for c in cases))
    sync(cases,old)
    report['generated_at']=stamp(time.time())
    report['summary']['pending_publish']=sum(not c['published'] for c in cases)
    report['cases']=[{k:v for k,v in c.items() if k not in
                      {'file_hash','refs','reason','adopted_case_ids','folder'}} for c in cases]
    atomic(rm.HOME/'review-evidence.json',[{k:r.get(k) for k in
           ('ref','source','table','time','evidence','status','ledger','gap_id')} for r in rows])
    atomic(rm.HOME/'catalog.json',cases)
    atomic(rm.HOME/'lessons.json',lessons(events))
    atomic(rm.HOME/'daily'/(report['day']+'.json'),report)
    atomic(rm.HOME/'report.json',report)
    LOG.info('复盘结束 %s',report['summary'])
    return report['summary']


def main():
    import msvcrt
    parser=argparse.ArgumentParser()
    parser.add_argument('--dry-run',action='store_true')
    parser.add_argument('--offline',action='store_true',help='仅跳过远端定时核对')
    args=parser.parse_args()
    rm.HOME.mkdir(parents=True,exist_ok=True)
    logging.basicConfig(filename=rm.HOME/'review.log',level=logging.INFO,encoding='utf8',
                        format='%(asctime)s %(levelname)s %(message)s')
    with (rm.HOME/'review.lock').open('a+b') as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        try:
            result=review(dry=args.dry_run,follow=not args.offline)
            if __import__('sys').stdout:
                print(json.dumps(result,ensure_ascii=False))
            return 2 if result['pending_publish'] else 0
        except Exception:
            LOG.exception('复盘未完成，保留原报告')
            raise


if __name__=='__main__':
    raise SystemExit(main())

