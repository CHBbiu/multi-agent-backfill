"""Suppress only redundant new observations. Never clear a production hold or infer success."""
import json
import logging
import re
from datetime import datetime

import backfill_rollout
from unknown_watch import BEIJING, report_time


def observing_schedule(db,gap,row,req,now):
    """Read the ledger instead of asking a third time about the same run or export."""
    if (not backfill_rollout.enabled(gap['source']) or req.get('phase')!='execute'
            or gap['state']!='waiting' or req.get('pilot') or req.get('delivery')
            or req.get('d_batch') or req.get('shopee_batch') or not row or row['state']!='UNKNOWN'):
        return False
    running=re.match(r'run_id=([a-zA-Z0-9_.:-]+);',str(row.get('reason') or ''))
    if not running or not row.get('job_code') or row.get('id')!=gap['ledger']:
        return False
    pair=db.execute("""SELECT phase,evidence,ended FROM history WHERE gap_id=?
                       ORDER BY ended DESC,rowid DESC LIMIT 2""",(gap['id'],)).fetchall()
    if len(pair)!=2 or any(h['phase']!='execute' for h in pair):
        return False
    refs=set()
    reason=str(row['reason'])[running.end():]
    scheduled=reason=='task_running'
    exported='download' in reason.lower() and 'timeout' in reason.lower()
    report=report_time(row.get('reported_at'))
    if not report or report>datetime.fromtimestamp(pair[0]['ended'],BEIJING).replace(tzinfo=None):
        return False
    for item in pair:
        prev=json.loads(item['evidence'])
        a=prev.get('result') or {}
        if (not isinstance(a,dict) or a.get('scheduled_run_id')!=running[1] or not a.get('ref')
                or a.get('status')!='wait' or a.get('started') is not False
                or a.get('observation_only') is not True
                or not ((scheduled and a.get('reason_code')=='scheduled_task_running')
                        or (exported and a.get('scheduled_export_pending') is True
                            and a.get('ledger_id')==gap['ledger'] and a.get('production_unchanged') is True))
                or any(a.get(k) for k in ('run_id','queued','submitted','until','next_window','needs_repair','access_failure'))
                or any(prev.get(k) for k in ('order_checkpoint','confirmed_defect','repair_attempts','repair_rounds'))):
            return False
        refs.add(a['ref'])
    if len(refs)!=2 or db.execute("SELECT 1 FROM timeout_queue WHERE gap_id=?",(gap['id'],)).fetchone():
        return False
    # Short DB-only recheck. Keep the original task_clock and every existing deadline.
    detail='同一定时作业仍在运行' if scheduled else '同一报表已提交，下载仍未确认'
    db.execute("""UPDATE gap SET due=?,detail=? WHERE id=? AND state='waiting' AND due<=?""",
               (now+60,detail+'，只查台账，不重复派单',gap['id'],now))
    return True


def blocked_by(answer):
    if not isinstance(answer,dict) or answer.get('next_window') or answer.get('until'):
        return
    if answer.get('status') not in ('wait','failed','blocked') or answer.get('needs_repair') or answer.get('repair_used'):
        return
    if answer.get('started') is True and answer.get('terminal') is not True:
        return
    if answer.get('started') is False:
        if answer.get('reason_code')=='historical_snapshot_unavailable':
            return 'snapshot'
        if (answer.get('scheduled_export_pending') is True and answer.get('observation_only') is True
                and answer.get('production_unchanged') is True and answer.get('scheduled_run_id')):
            return 'export'
    if answer.get('access_failure')=='login' and type(answer.get('started')) is bool:
        return 'login'


def repeated(db,g):
    """History is scoped by gap, not by ledger. A newly reopened ledger starts afresh."""
    pair=db.execute("""SELECT id,phase,evidence,ended FROM history WHERE gap_id=?
                       ORDER BY ended DESC,rowid DESC LIMIT 2""",(g['id'],)).fetchall()
    if len(pair)!=2 or any(h['phase']!='execute' for h in pair):
        return
    results=[json.loads(h['evidence']).get('result') or {} for h in pair]
    kind=blocked_by(results[0])
    if kind=='export' and not all(isinstance(a,dict) and a.get('ledger_id')==g['ledger']
            and a.get('scheduled_run_id')==results[0]['scheduled_run_id'] for a in results):
        return
    if kind and kind==blocked_by(results[1]) and all(a.get('ref')==h['id'] for a,h in zip(results,pair)):
        return kind,pair[0]['id'],pair[0]['ended']


def wait_for_change(db,conn,rows,now,d):
    if rows[0]['state']!='timed_out' or not backfill_rollout.enabled(rows[0]['source']):
        return False
    g=rows[0]
    # reopen() must refuse a subset of an immutable checkpoint. Reconsult the
    # ledger locally until all are due or a recovered day can be verified.
    original,prior,_=d.timeout_queue.history(db,g['id'])
    checkpoint=prior.get('order_checkpoint')
    if (checkpoint and original==g['original'] and
            checkpoint.get('targets')!={str(r['ledger']):r['period'] for r in rows}):
        with db:
            db.executemany("""UPDATE timeout_queue SET status='waiting',next_check=min(?,until_at),
                updated=?,detail='原断点日期已变化，仅跟踪台账，不按旧批次重跑'
                WHERE gap_id=? AND original=? AND status IN ('waiting','cooling','paused')
                AND next_check<=? AND NOT EXISTS(SELECT 1 FROM timeout_probe WHERE source=?)""",
                [(now+300,now,r['id'],original,now,r['source']) for r in rows])
        return True
    if len(rows)!=1:
        return False
    reason=repeated(db,g)
    if not reason or reason[1]!=g['original']:
        return False
    q=db.execute("SELECT * FROM timeout_queue WHERE gap_id=?",(g['id'],)).fetchone()
    if (not q or q['status']!='waiting' or q['updated']<reason[2] or q['next_check']>now or
            str(q['detail']).startswith('已预约') or
            q['until_at']<=now or q['original']!=g['original']):
        return False
    previous=json.loads(q['evidence'] or '{}')
    if previous and previous.get('watch')!=reason[0]:
        return False
    row=json.loads(g['payload'])
    since=previous.get('since',q['updated'])
    stamp=datetime.fromtimestamp(since,BEIJING).replace(tzinfo=None)
    reported=report_time(row.get('reported_at'))
    if not reported or reported>stamp or not row.get('job_code') or not (row.get('account_name') or row.get('account_id') is not None):
        return False
    # A later success from this exact authorized entry can signal a restored account.
    # It only permits a fresh preflight; it is never applied to a different day.
    changed=d.one(conn,f"""SELECT id FROM {d.TABLE} WHERE job_code=%s AND table_name=%s
        AND source_type=%s AND account_id<=>%s AND account_name<=>%s AND state IN ('READY','EMPTY')
        AND reported_at>%s AND reported_at<=%s LIMIT 1""",
        (row['job_code'],row['table_name'],g['source'],row.get('account_id'),row.get('account_name'),
         stamp,datetime.fromtimestamp(now,BEIJING).replace(tzinfo=None)))
    if changed:
        return False
    detail={'snapshot':'缺少历史快照','login':'登录验证未恢复','export':'原报表下载未确认'}[reason[0]]
    detail+='，只查台账变化，有新证据再核实原单'
    proof=json.dumps(dict(watch=reason[0],since=since,original=g['original']))
    with db:
        updated=db.execute("""UPDATE timeout_queue SET next_check=?,updated=?,detail=?,evidence=?
            WHERE gap_id=? AND status='waiting' AND original=? AND updated=? AND next_check<=?
            AND until_at>? AND NOT EXISTS(SELECT 1 FROM timeout_probe WHERE source=?)
            AND EXISTS(SELECT 1 FROM eligible_gap WHERE id=? AND state='timed_out' AND payload=?)""",
            (min(now+300,q['until_at']),now,detail,proof,g['id'],q['original'],q['updated'],now,now,
             g['source'],g['id'],g['payload'])).rowcount
    if updated and not previous:
        logging.info('Waiting for changed evidence source=%s gap=%s cause=%s',g['source'],g['id'],reason[0])
    return True
