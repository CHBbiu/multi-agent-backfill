"""Retire only an exact, quiescent reservation superseded by a later run.

The interrupted collector keeps its own result in the archive. Neither an
expired clock nor an updated ledger proves the old collector is safe to retire.
"""
import json
import re
import time
from datetime import datetime

import cg_slots
import storage
import task_budget
import tracking_scope
from paired_routes import ROUTES
from routes import ledger_account_id
from unknown_watch import report_time, in_current_intake


REASON = '原作业已退出，另一次作业已恢复全部数据，仅撤销原单占位'
QUIET = ('original_ended','no_inflight','lock_released','no_delayed_retry',
         'no_pending_export','no_pending_write','no_deployment','recovered')
ACTIVE = ('process_running','pending_transaction','queued','lock_held','browser_active',
          'pending_export','deployment_pending','pending_write','repair_used','deployed',
          'local_update','inplace_fix','change_id','modified_files','code_changes')


def _c_alias(req):
    """Only registered, scoped C jobs whose ledger uses a production alias instead of an ID."""
    scope=req.get('scope') or {}
    name=scope.get('account_name')
    job=scope.get('job_code')
    if (req.get('source')!='rpa_C' or 'account_id' not in scope or scope['account_id'] is not None
            or not isinstance(name,str) or not isinstance(job,str)
            or type(scope.get('ledger_id')) is not int or scope['ledger_id']<=0):
        return
    key,_,suffix=job.partition('.')
    family,tables=cg_slots.GROUPS.get(key,(None,()))
    if not re.fullmatch('[0-9a-f]{20}',suffix) or scope.get('table') not in tables:
        return
    match=re.fullmatch(r'([^\[\]\r\n]+?)\s*\[([a-zA-Z0-9_-]+)\]',name)
    if not match or not match[1].strip() or not cg_slots.accounts(scope):
        return
    alias=match[2]
    if ((family=='pdd' and re.fullmatch(r'pdd_[a-zA-Z0-9_-]+',alias))
            or (key=='pdd_promotion' and re.fullmatch(r'[1-9][0-9]{0,17}',alias))
            or (key=='alimama_reports' and re.fullmatch(r'alimama_[a-zA-Z0-9_-]+',alias))):
        return alias


def _account_bound(req,result,proof):
    scope=req['scope']
    if scope.get('account_id'):
        return all(str(item.get('account_id'))==str(scope['account_id']) for item in (result,proof))
    alias=_c_alias(req)
    return (bool(alias) and proof.get('account_alias')==alias and proof.get('unique_account') is True
            and all('account_id' in item and item['account_id'] is None
                    and item.get('account_name')==scope['account_name']
                    and item.get('account_alias',alias)==alias and item.get('table')==scope['table']
                    and item.get('source_type')==req['source'] for item in (result,proof)))


def audit_instruction(req):
    if (req.get('period_type')!='day' or req.get('range_batch') or req.get('d_batch')
            or req.get('shopee_batch') or req.get('paired_batch') or not (req.get('last_receipt') or {}).get('run_id')):
        return ''
    account=('核对原命令及生产任务注册表，按完整 job_code、账号别名和店名唯一定位原账号，'
             '不能唯一定位则省略该对象。附 account_id=null、完整 account_name（含方括号）、'
             'account_alias（方括号内原值）、unique_account=true、source_type、table，禁止以台账号代账号。'
             if _c_alias(req) else '附 account_id（十进制字符串）。')
    return ('仅当原作业异常退出、无业务终态时，'
            '保留原作业的 uncertain，按原协议回复，并附 reservation_recovery 对象。'
            '核实原会话结束、队列为空、原进程退出、锁释放，无延迟重试或待处理导出、写入、部署，'
            '缺退出证据请省略该对象。对象内 ref 填 original_ref，'
            'run_id 填原作业号。'+account+'附 ledger_id、business_day、job_code、'
            'evidence 及布尔值 '+ '、'.join(QUIET)+'。'
            '仅在另一次作业已核实原表、回执及同店同日全部配套表后填 recovered=true，'
            '并附 recovery_run_id（另一次作业）、availability（本表 READY 或 EMPTY）。否则 recovered=false。')


def _bound(flight,packet,proof,session,now,*,exit_only=False):
    req=packet['req']
    result=packet.get('result') or {}
    scope=req['scope']
    watch=packet.get('execution_watch') or {}
    ref=flight['id']
    if (not isinstance(proof,dict) or not isinstance(session,dict) or not isinstance(result,dict)
            or req.get('ref')!=ref or req.get('phase')!='execute' or flight['phase']!='execute'
            or req.get('period_type')!='day' or req.get('phase_contract')!=3
            or not task_budget.applies(req) or not req.get('source','').startswith('rpa_')
            or any(req.get(k) for k in ('pilot','range_batch','d_batch','shopee_batch','paired_batch','delivery'))
            or packet.get('members') or packet.get('j_uu') or packet.get('late_original')
            or not packet.get('guard') or not packet.get('audit_needed') or not packet.get('observed_end')
            or not packet.get('session') or not packet.get('request_id') or not packet.get('receiver')
            or session.get('session_id')!=packet['session'] or session.get('request_id')!=packet['request_id']
            or session.get('receiver')!=packet['receiver'] or session.get('status')!='idle'
            or type(session.get('queued')) is not int or session['queued']!=0
            or type(session.get('checked')) not in (float,int) or not 0<=now-session['checked']<=300
            or not session.get('review_session') or session['review_session']==packet['session']
            or watch.get('session')!=packet['session'] or watch.get('ref')!=ref
            or type(watch.get('turn')) is not int or watch['turn']<1 or watch['turn']!=session.get('turns')
            or result.get('ref')!=ref or result.get('status')!='uncertain' or result.get('terminal')
            or result.get('started') is not True or not result.get('run_id')
            or result.get('round_finished') or result.get('process_running') is not False
            or result.get('lock_released') is not True or tracking_scope.live(packet)
            or any(item.get(k) for item in (result,proof) for k in ACTIVE)
            or task_budget.in_flight(proof) or proof.get('ref')!=ref or proof.get('run_id')!=result['run_id']
            or any(proof.get(k) is not True for k in QUIET if k!='recovered') or not proof.get('evidence')
            or any(item.get('source_type',req['source'])!=req['source'] for item in (result,proof))
            or any(item.get('table',scope['table'])!=scope['table'] for item in (result,proof))
            or not _account_bound(req,result,proof) or any(not scope.get(k) or item.get(k)!=scope[k]
               for item in (result,proof) for k in ('ledger_id','business_day','job_code'))):
        return False
    if not exit_only and (proof.get('recovered') is not True or not isinstance(proof.get('recovery_run_id'),str)
            or proof['recovery_run_id'].strip().lower() in ('','0','none','unknown','null',str(result['run_id']).lower())
            or proof.get('availability') not in ('READY','EMPTY')):
        return False
    turn=packet.get('source_turn') or {}
    if turn and (turn.get('peer')!=packet['receiver'] or turn.get('session_id')!=packet['session']
                 or turn.get('turns')!=watch['turn']):
        return False
    audit=packet.get('audit')
    return not audit or (audit.get('session')==session['review_session'] and audit.get('request_id')
                         and audit.get('observed_end') and audit.get('read_finished') is True)


def _reports(db,conn,gap,packet,proof,d,now):
    req=packet['req']
    scope=req['scope']
    # C's JD placement route derives a numeric advertiser from a typed name.
    # Its production hold uses that number, but both ledgers keep a NULL ID.
    original=json.loads(gap['payload'])
    by_name=req['source']=='rpa_C' and 'account_id' in original and original['account_id'] is None
    if by_name and (not scope.get('account_name') or original.get('account_name')!=scope['account_name']
                    or ledger_account_id(original)!=scope['account_id']):
        return
    match='account_id IS NULL AND BINARY account_name=%s' if by_name else 'account_id=%s'
    account=scope['account_name'] if by_name else scope['account_id']
    rows=d.query(conn,f"""SELECT {d.LEDGER_COLUMNS} FROM {d.TABLE}
        WHERE source_type=%s AND job_code=%s AND period_type='day' AND period=%s AND {match}""",
        (req['source'],scope['job_code'],scope['business_day'],account))
    tables={r['table_name'] for r in rows}
    family=scope['job_code'].split('.')[0] if req['source']=='rpa_C' else scope['job_code']
    expected=set(ROUTES.get(req['source'],{}).get(family,()))
    if (not rows or len(rows)!=len(tables) or scope['table'] not in tables or not expected<=tables):
        return
    # Every formerly missing sibling must have recovered. A renamed, deleted
    # or newly failing ledger row must never pass as a successful recovery.
    match=("json_type(payload,'$.account_id')='null' AND json_extract(payload,'$.account_name')=?"
           if by_name else "json_extract(payload,'$.account_id')=?")
    local=db.execute(f"""SELECT * FROM gap WHERE source=? AND period=?
             AND json_extract(payload,'$.job_code')=? AND {match}""",
             (req['source'],scope['business_day'],scope['job_code'],account)).fetchall()
    by_id={r['id']:r for r in rows}
    if not local or not any(g['id']==gap['id'] for g in local):
        return
    probe=db.execute("SELECT packet FROM timeout_probe WHERE source=?",(req['source'],)).fetchone()
    if probe and set(json.loads(probe[0])['ids']).intersection(g['id'] for g in local):
        return
    for g in local:
        row=by_id.get(g['ledger'])
        if (not row or g['state'] not in ('closed','recovered') or d.identity(row)!=g['identity']
                or d.overlaps_original_delivery(db,g)
                or db.execute("""SELECT 1 FROM timeout_queue WHERE gap_id=? AND status IN
                              ('waiting','ready','checking','running','verify')""",(g['id'],)).fetchone()
                or db.execute('SELECT 1 FROM dispatch WHERE gap_id=? AND id!=?',(g['id'],req['ref'])).fetchone()):
            return
    start=datetime.fromtimestamp(packet['observed_end'],d.BEIJING).replace(tzinfo=None)
    end=datetime.fromtimestamp(now,d.BEIJING).replace(tzinfo=None)
    for row in rows:
        stamp=report_time(row['reported_at'])
        if (row['source_type']!=req['source'] or row['job_code']!=scope['job_code']
                or row['period']!=scope['business_day'] or row['period_type']!='day'
                or row['account_id']!=(None if by_name else scope['account_id'])
                or row['account_name']!=scope.get('account_name')
                or row['state'] not in ('READY','EMPTY') or not stamp or not start<stamp<=end
                or type(row['rows_count']) is not int or row['rows_count']<0
                or (row['state']=='EMPTY')!=(row['rows_count']==0)):
            return
    primary=by_id[gap['ledger']]
    if primary['table_name']==scope['table'] and primary['state']==proof['availability']:
        return rows


def settle(db,conn,flight,proof,session,d):
    """Archive a superseded hold, never issue a business verdict or touch production locks."""
    now=time.time()
    packet=json.loads(flight['receipt'])
    if (conn is d.DEFER_H_RELEASE or not _bound(flight,packet,proof,session,now)
            or db.in_transaction):
        return False
    req=packet['req']
    scope=req['scope']
    ref=flight['id']
    with d.queue_admission(conn), db:
        db.execute('BEGIN IMMEDIATE')
        current=db.execute('SELECT * FROM dispatch WHERE id=?',(ref,)).fetchone()
        if (not current or any(current[k]!=flight[k] for k in current.keys())
                or db.execute('SELECT 1 FROM history WHERE id=?',(ref,)).fetchone()):
            return False
        gap=db.execute('SELECT * FROM gap WHERE id=?',(flight['gap_id'],)).fetchone()
        if (not gap or gap['state']!='recovered' or gap['ledger']!=scope['ledger_id']
                or gap['source']!=req['source'] or gap['tbl']!=scope['table']
                or gap['period']!=scope['business_day'] or gap['notified']):
            return False
        with storage.transaction(conn):
            job=d.one(conn,f'SELECT * FROM {d.JOB_TABLE} WHERE id=%s FOR UPDATE',(ref,))
            # held() uses -ledger_id only in the reservation table. Sibling
            # reservations for the same C job have different synthetic IDs.
            alias=_c_alias(req)
            reserved_account=-scope['ledger_id'] if alias else scope['account_id']
            if (not job or job['id']!=ref or job['source_type']!=req['source']
                    or job['job_code']!=scope['job_code'] or job['table_name']!=gap['tbl']
                    or job['account_id']!=reserved_account or str(job['period'])!=gap['period']
                    or job['account_name']!=scope.get('account_name') or job.get('started_at')
                    or job.get('worker_id') or json.loads(job['native_spec'])!={'period_type':'day'}):
                return False
            rows=_reports(db,conn,gap,packet,proof,d,now)
            if not rows:
                return False
            match='' if alias else ' AND account_id=%s'
            args=(req['source'],ref,scope['job_code'])
            if d.one(conn,f"""SELECT id FROM {d.JOB_TABLE} WHERE source_type=%s AND id!=%s
                      AND active=1 AND job_code=%s{match} LIMIT 1 FOR UPDATE""",
                     args if alias else (*args,scope['account_id'])):
                return False
            if job['state']=='AUTO_HELD' and job['active']==1:
                d.release(conn,ref,'AUTO_EXPIRED',REASON)
            elif not (job['state']=='AUTO_EXPIRED' and job['active'] is None and job['message']==REASON):
                return False
            # Retry safely if MySQL committed but the local archive transaction didn't.
            db.execute("""CREATE TABLE IF NOT EXISTS expired_receipt_archive(
                       ref TEXT PRIMARY KEY,gap_id INTEGER,record TEXT,ended REAL)""")
            archive=dict(flight=dict(current),proof=proof,session=session,recovered=rows)
            db.execute('INSERT INTO expired_receipt_archive VALUES(?,?,?,?)',
                       (ref,gap['id'],json.dumps(archive,ensure_ascii=False,default=str),now))
            db.execute("UPDATE gap SET detail=? WHERE id=?",(REASON,gap['id']))
            # A released reservation is not a business verdict. A live recovery
            # still needs its ordinary read-only audit before any outbox event.
            if (in_current_intake(json.loads(gap['payload']),now) and db.execute(
                    """UPDATE timeout_queue SET status='verify',detail=?,original=?,updated=?,
                        next_check=?,evidence=NULL WHERE gap_id=? AND until_at>?
                        AND status IN ('tracking','cooling')""",
                    ('原占位已退出，待只读核实恢复结果',ref,now,now,gap['id'],now)).rowcount):
                info={key:req[key] for key in ('i_owner','h_owner') if req.get(key)}
                info['result']=packet['result']
                db.execute("INSERT INTO history VALUES(?,?,'reservation_exit',?,?)",
                           (ref,gap['id'],json.dumps(info,ensure_ascii=False),now))
            else:
                db.execute("""UPDATE timeout_queue SET status='resolved',detail=?,updated=?,original=?
                              WHERE gap_id=?""",(REASON,now,ref,gap['id']))
            db.execute('DELETE FROM dispatch WHERE id=?',(ref,))
    return True


def from_audit(db,conn,flight,packet,answer,d):
    """Consume a completed read-only review only. Never request another turn."""
    audit=packet.get('audit') or {}
    if (not isinstance(answer,dict) or answer.get('status')!='uncertain'
            or answer.get('original_ref')!=flight['id'] or not audit.get('ref')
            or answer.get('ref')!=audit['ref'] or not answer.get('reservation_recovery')
            or task_budget.in_flight(answer) or any(answer.get(k) for k in ACTIVE)):
        return False
    # observed_end is only recorded for the exact original session/turn with
    # a completed relay status and queued=0. The source must also verify exit.
    session=dict(session_id=packet.get('session'),request_id=packet.get('request_id'),
                 receiver=packet.get('receiver'),status='idle',queued=0,
                 turns=(packet.get('execution_watch') or {}).get('turn'),
                 review_session=audit.get('session'),checked=audit.get('observed_end'))
    proof=answer['reservation_recovery']
    if isinstance(proof,dict) and proof.get('recovered') is False:
        if _bound(flight,packet,proof,session,time.time(),exit_only=True):
            # The normal owner path persists this exact finished review. Never
            # convert absence of work into a success or a release of the hold.
            audit['resource_exit']=dict(proof=proof,session=session,review_ref=audit['ref'])
        return False
    return settle(db,conn,dict(flight,receipt=flight['_snapshot']),proof,session,d)


def separate_after_exit(peer,packet,req):
    """No broad machine hold after a verified exit. Keep the original scope protected."""
    old=packet.get('req') or {}
    target=req.get('scope') or {}
    scope=old.get('scope') or {}
    if (not packet.get('task_expired') or packet.get('audit') or req.get('phase')!='execute'
            or req.get('source')!=old.get('source') or not target.get('job_code')
            or target['job_code']==scope.get('job_code')
            or not (target.get('account_id') or _c_alias(req))
            or (scope.get('account_id') is not None and str(target['account_id'])==str(scope['account_id']))
            or req.get('phase_contract')!=3 or req.get('period_type')!='day' or req.get('pilot')
            or req.get('delivery') or (req.get('previous') or {}).get('inplace_fix')
            or target.get('table','').split('.')[-1].casefold()==scope.get('table','').split('.')[-1].casefold()):
        return False
    review=packet.get('last_i_audit') or packet.get('last_h_audit') or packet.get('last_expired_audit') or {}
    bound=review.get('resource_exit') or {}
    proof=bound.get('proof') or {}
    session=bound.get('session') or {}
    if (not bound or not review.get('ref') or review['ref']!=bound.get('review_ref')
            or proof.get('recovered') is not False or not review.get('observed_end')
            or review['observed_end']!=session.get('checked') or review.get('last_answer')
            or review.get('receiver_failure')):
        return False
    if not _bound(peer,dict(packet,audit=review),proof,session,review['observed_end'],exit_only=True):
        return False
    from h_dispatch_slots import family, peer_scope
    from i_dispatch_slots import group
    def resources(item):
        if item['source']!='rpa_I':
            return family(item)
        job,table=item['scope']['job_code'],item['scope']['table']
        if table in ROUTES.get('rpa_I',{}).get(job,()):
            if job=='qianniu-expense-daily-summary':
                return 'alibaba'
            if job=='jd-merchant-settlement':
                return 'jd'
        return group(job,table)
    a,b=cg_slots.accounts(scope),cg_slots.accounts(target)
    left,right=resources(old),resources(req)
    if not a or not b or a&b or not left or not right:
        return False
    if req['source']=='rpa_D':
        if not old.get('d_collection') or not req.get('d_collection'):
            return False
        # _bound verified the completed exit review. The outstanding business
        # verdict must not masquerade as an active audit. Recheck the original
        # routes, session, IDs and resource sets including same-platform pairs.
        checked=dict(peer,receipt=json.dumps(dict(req=old,session=packet['session'])))
        return peer_scope(checked,req,tracking=True) is not None
    return left!=right
