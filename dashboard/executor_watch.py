"""Bound one AI Link turn, independently of queue time and production locks."""
import logging
import re
import time
import task_budget
from uuid import uuid5, NAMESPACE_URL

LIMIT = 90 * 60
PROBE = 30 * 60


class Superseded(Exception):
    """A newer durable receipt owns this flight."""


def check_snapshot(db,flight):
    if isinstance(flight,dict) and '_snapshot' in flight:
        if not db.execute('SELECT 1 FROM dispatch WHERE id=? AND receipt=?',
                          (flight['id'],flight['_snapshot'])).fetchone():
            raise Superseded


def contradicts_absence(record):
    """An explicit pending operation overrides a no-start claim, including nested evidence."""
    if not isinstance(record,dict):
        return False
    if (any(record.get(k) for k in ('started','run_id','runs','backfill_runs','pending_write',
            'process_active','active_backfill_process','backfill_process_started','deployment_pending',
            'deployed','database_written','writes_performed','deployment_performed','modified_files',
            'unfinished_commands','queue_count','backfill_run_count','pending_job','delayed_retry'))
            or record.get('production_unchanged') is False):
        return True
    ev=record.get('evidence')
    return any(contradicts_absence(row) for row in (ev if isinstance(ev,list) else [ev]))


def applies(req):
    return (req.get('source','').startswith('rpa_') and not req.get('pilot')
            and req.get('phase') in ('check','execute','prepare_repair','repair','audit','delivery_audit','profile_recovery')
            and (task_budget.applies(req) or req.get('phase')=='profile_recovery'))


def interval(receipt,now):
    watch=receipt.get('execution_watch') or {}
    if watch.get('stop_requested'):
        return 10
    return max(1,min(60,max(watch.get('next_stop',0),watch.get('since',now)+LIMIT)-now))


def model_failure(final):
    if not final.get('is_error'):
        return None
    message=str(final.get('result') or '')
    for kind,pattern in (('quota','usage limit|quota|额度不足'),
                         ('permission','not supported|unsupported|no permission|无使用权限|permission denied'),
                         ('routing','workspace routing|connection|timeout|timed out|连接超时')):
        if re.search(pattern,message,re.I):
            return kind
    return 'executor_error'


def observe(client,peer,req,receipt,info,previous,save):
    """Only stop the exact running turn submitted by this dispatcher, never a later user turn."""
    if not applies(req) or not receipt.get('request_id') or not receipt.get('session'):
        return
    sid=receipt['session']
    if info.get('session_id')!=sid or info.get('status')!='running' or info.get('queued')!=0:
        return
    expected=receipt.get('restatement_turn') or (previous['turns']+1 if previous else 1)
    if (info.get('turns')!=expected or receipt.get('receiver')!=peer
            or previous and previous['session_id']!=sid):
        return
    now=time.time()
    watch=receipt.get('execution_watch')
    if not watch:
        watch=receipt['execution_watch']=dict(session=sid,turn=expected,ref=req['ref'],since=now)
        save(receipt)
    if (watch['session'],watch['turn'],watch['ref'])!=(sid,expected,req['ref']):
        return
    elapsed=now-watch['since']
    total_expired=task_budget.expired(req,now)
    if elapsed<PROBE and not total_expired:
        return
    if not total_expired and now>=watch.get('next_probe',0):
        cursor=info.get('next_cursor')
        watch.update(next_probe=now+600,checked=now,session_status='running',
                     model_status=('activity' if cursor and watch.get('cursor')!=cursor
                                   else 'no_new_activity' if cursor else 'unconfirmed'),cursor=cursor)
        try:
            peers=client.tool('list_peers').get('peers') or []
            watch['receiver_online']=any(p.get('peer')==peer and p.get('online') and not p.get('revoked') for p in peers)
        except Exception:
            watch['receiver_online']=None
        save(receipt)
    if (elapsed<LIMIT and not total_expired) or now<watch.get('next_stop',0) or watch.get('stop_status')=='completed':
        return
    # Stop only the agent turn. This never kills a collector or releases a database reservation.
    token=uuid5(NAMESPACE_URL,'rpa-expire:'+req['ref']+':'+sid+':'+str(expected)).hex
    watch.update(stop_id=token,next_stop=now+60,stop_cause='task' if total_expired else 'turn')
    save(receipt)
    # Re-read after probing the receiver. Do not interrupt a completed or queued follow-up.
    reply=client.tool('read_session',peer=peer,session_id=sid,limit=1)
    live=reply.get('result') or {}
    if (reply.get('error') or reply.get('is_error') or live.get('session_id')!=sid
            or live.get('turns')!=expected or live.get('status')!='running' or live.get('queued')!=0):
        return
    watch['stop_requested']=now
    save(receipt)
    response=client.tool('stop_session',peer=peer,session_id=sid,client_id=token)
    watch['stop_status']=('unconfirmed' if response.get('error') or response.get('is_error')
                          else response.get('status','unconfirmed'))
    logging.warning('90 min agent deadline %s, %s. Awaiting original session and production evidence.',
                    req['ref'],watch['stop_status'])
    save(receipt)


def expired(receipt):
    return bool((receipt.get('execution_watch') or {}).get('stop_requested'))


def safe_absence(req,receipt,answer):
    if not (expired(receipt) or task_budget.expired(req)) or answer.get('status')!='not_started':
        return True
    prior=receipt.get('result') or {}
    return (not contradicts_absence(prior) and not contradicts_absence(answer)
            and answer.get('original_ref')==req['ref'] and answer.get('started') is False
            and answer.get('production_unchanged') is True and not answer.get('run_id')
            and not answer.get('deployment_pending') and answer.get('process_active') is not True
            and isinstance(answer.get('evidence'),(dict,str))
            and bool(answer.get('evidence')) and bool(str(answer.get('evidence')).strip()))
