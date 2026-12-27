"""One original job, multiple independent ledger outcomes. Never infer a sibling's success."""
import json
import time

import executor_policy
import executor_watch
import h_owner
import h_result
import i_owner
import i_result
import i_runs
import paired_routes
import receipt_backfills
import task_budget
import tracking_scope
from repair_policy import repair_deferred
from unknown_watch import identity, in_current_intake, report_time


def reserved(db, table, exclude=''):
    """The dispatch row owns all sibling reservations even after its seat is returned."""
    return db.execute("""SELECT 1 FROM dispatch d, json_each(d.receipt,'$.req.paired_batch.members') m
                         WHERE d.id<>? AND lower(substr(m.key,instr(m.key,'.')+1))=? LIMIT 1""",
                      (exclude,table.split('.')[-1].lower())).fetchone() is not None


def _same_stage(g, row, prior, req, d):
    if (not paired_routes.tables(dict(req,previous=prior))
            or any(prior.get(k) for k in ('pair_split','order_checkpoint','access_final','credential_pause',
                'pending_case','pending_revision','deployment_pending','inplace_fix','patch','source_hold',
                'd_isolation_failed','source_finished','h_round_final','i_final_verified','access_failure'))
            or executor_policy.pause(row,prior) or repair_deferred(row,prior,'repair')):
        return False
    policy=i_owner if i_result.active(req) else h_owner
    left=policy.budget(row,prior,g['attempts'],d.used_repairs(g,prior))
    if left!=d.owner_budget(req) or left.get('repair_paused') or policy.phase(left,prior)!=req['phase']:
        return False
    # A previous repair or a separate export may have its own revision, checkpoint or deadline.
    previous=req['previous']
    # A previous pair also uses the range result writer. Only that same pair
    # can carry its shared receipt forward to the next phase.
    if (prior.get('pair_ref')!=previous.get('pair_ref')
            or prior.get('range_ref') not in (None,prior.get('pair_ref'))
            or (prior.get('cg_exclusive') and not prior.get('pair_ref'))
            or prior.get('source_turn')!=previous.get('source_turn')):
        return False
    if req['phase']=='repair' and not prior.get('pair_ref'):
        a,b=prior.get('result') or {},previous.get('result') or {}
        return (d.confirmed_code_defect(a) and d.confirmed_code_defect(b)
                and a.get('reason_code')==b.get('reason_code')
                and (a.get('defect_evidence') or {}).get('file')==(b.get('defect_evidence') or {}).get('file'))
    return True


def plan(db,req,gap,now,indexed,d):
    """Plan under BEGIN IMMEDIATE and reproduce the exact membership before first send."""
    tables=paired_routes.tables(req)
    if not tables or not (i_result.active(req) or h_result.active(req)):
        return None
    scope=req['scope']
    members={}
    tracked=tracking_scope.snapshot(db)
    clocks=set()
    rows=db.execute("""SELECT g.*,h.id prior_id,h.evidence,t.started,t.deadline
         FROM eligible_gap g LEFT JOIN history h ON h.rowid=(
            SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
         LEFT JOIN task_clock t ON t.gap_id=g.id
         WHERE g.source=? AND g.period=? AND g.state IN ('assigned','waiting')
           AND (?=0 OR g.id IN (SELECT gap_id FROM indexed_gap))
           AND json_extract(g.payload,'$.job_code')=? ORDER BY g.id""",
         (req['source'],gap['period'],indexed,scope['job_code']))
    for g in rows:
        row=json.loads(g['payload'])
        table=g['tbl']
        if table not in tables or not paired_routes.matches(row,req):
            continue
        prior=json.loads(g['evidence'] or '{}')
        if (table in members or g['notified'] or g['attempts']!=gap['attempts']
                or g['identity']!=identity(row) or g['ledger']!=row['id'] or table!=row['table_name']
                or not in_current_intake(row,now) or task_budget.due(db,g['id'],now)
                or (g['id']!=gap['id'] and (g['state']!='waiting' or g['due']>now))
                or not _same_stage(g,row,prior,req,d)
                or d.overlaps_original_delivery(db,g)
                or db.execute('SELECT 1 FROM gap WHERE ledger=? AND id>?',(g['ledger'],g['id'])).fetchone()
                or db.execute('SELECT 1 FROM dispatch WHERE id<>? AND (gap_id=? OR scope=?)',
                              (req['ref'],g['id'],table.split('.')[-1].lower())).fetchone()
                or reserved(db,table,req['ref'])):
            return None
        if req['source'] in ('rpa_I','rpa_G'):
            known=i_runs.known(db,g['id'])
            if (known!=req.get('known_runs',{}) or any(r['run_id'] not in known for r in i_runs.shared(db,g))):
                return None
        part=dict(req,scope=dict(scope,table=table,ledger_id=g['ledger']))
        if g['id']!=gap['id'] and req['phase']=='execute' and not prior.get('pair_ref'):
            # A one-day lead must not take a sibling out of its own date range.
            member=dict(part,previous=prior)
            if (d.range_batch.plan(db,member,g,now,indexed,d.overlaps_original_delivery)
                    or d.range_batch.pending_cohort(db,member,g,now)):
                return None
        if tracked and tracking_scope.guards(tracked,part) is None:
            return None
        clocks.add((g['started'],g['deadline']))
        members[table]=dict(id=g['id'],ledger=g['ledger'],reported=str(row['reported_at']),prior=g['prior_id'])
    if len(members)>1 and len(clocks)==1 and members.get(scope['table'],{}).get('id')==gap['id']:
        return dict(indexed=indexed,attempts=gap['attempts'],members=members,
                    database=paired_routes.database(req['source'],scope['job_code']))


def available(db,conn,req,gap,d):
    batch=req['paired_batch']
    now=time.time()
    if plan(db,req,gap,now,batch['indexed'],d)!=batch:
        return False
    for table,m in batch['members'].items():
        row=d.latest(conn,dict(ledger=m['ledger']))
        if (not row or row['id']!=m['ledger'] or row['table_name']!=table or not paired_routes.matches(row,req)
                or not in_current_intake(row,now) or report_time(row['reported_at'])!=report_time(m['reported'])):
            return False
    return True


def instruction(req):
    targets={t:m['ledger'] for t,m in req['paired_batch']['members'].items()}
    schema=req['paired_batch'].get('database')
    bound=(f'本批只允许同一原入口的同库配套表，目标库 {schema}。逐表核对正式配置，禁止跨库或更换库。'
           '库名不明或不同则不执行。终态须在顶层或每表原样返回 database。' if schema else '')
    action=('仅只读追查原批次全部表，禁止重跑。' if req['phase']=='audit' else
            '同一来源、任务、账号和业务期间只查一次原作业、入口、锁及共同故障。逐表确认台账仍在本次可补范围、'
            '未暂停、无在途、无延迟导出及冲突。仅在原入口能一次安全完成这些表且不越权时，按本阶段授权持原锁执行一次。'
            '禁止循环逐表启动或仅跑主表。已确认共同代码问题沿用原证据转独占修复，不重复诊断。'
            '若确实不支持合并，完全未提交、无排队且未改动才返回 status=wait、reason_code=pair_unsupported、'
            'started=false、confirmed_not_started=true、production_unchanged=true、no_inflight=true 和原因。')
    return ('本单合并处理配套表，scope 是主表。目标表与台账号为 '+json.dumps(targets,ensure_ascii=False)+'。'
            +bound+action+'共同回执必须保留 ref、source_type、job_code、account_id（大整数用十进制字符串）、business_day、'
            'account_name、ledger_ids（全部台账号的整数数组）。未启动的共同阻断只回顶层，注明 started=false 和具体证据。'
            '同一次实际执行只报一个 run_id，沿用原协议标明 started、terminal、repair_used、code_changes。'
            '终态必须另附 table_results 对象，按表名逐项写 ledger_id、availability（READY/EMPTY/UNKNOWN）、'
            'rows_count、reason、round_finished 及各表收支单定位字段。不得用某张表的结果代替其他表。\n')


class Unconfirmed(Exception):
    pass


def _fill_i_run_scope(req, reply):
    """Recover omitted pair scope fields from a validated I run ledger."""
    if req.get('source') != 'rpa_I' or not isinstance(reply, dict):
        return reply
    if reply.get('ledger_ids') is not None and reply.get('account_id') is not None:
        return reply
    records = reply.get('backfill_runs')
    scope = req['scope']
    if not isinstance(records, list) or not records:
        return reply
    ledgers = set()
    accounts = set()
    for item in records:
        if (not isinstance(item, dict) or item.get('job_code') != scope['job_code']
                or str(item.get('business_day')) != str(scope['business_day'])
                or str(item.get('account_id')) != str(scope['account_id'])
                or not isinstance(item.get('ledger_ids'), list)
                or item.get('status') not in ('completed', 'failed')
                or item.get('started') is not True or item.get('terminal') is not True):
            return reply
        accounts.add(str(item['account_id']))
        ledgers.update(item['ledger_ids'])
    if len(accounts) != 1 or any(type(ledger) is not int for ledger in ledgers):
        return reply
    filled = dict(reply)
    filled.setdefault('account_id', next(iter(accounts)))
    filled.setdefault('ledger_ids', sorted(ledgers))
    return filled


def outcomes(req,reply):
    reply = _fill_i_run_scope(req, reply)
    members=req['paired_batch']['members']
    ids=[m['ledger'] for m in members.values()]
    scope=req['scope']
    given=reply.get('ledger_ids')
    expected=req['paired_batch'].get('database')
    if expected and not paired_routes.same_database(reply,expected):
        raise Unconfirmed
    if ((reply.get('original_ref') or reply.get('ref'))!=req['ref']
            or reply.get('source_type',req['source'])!=req['source']
            or 'account_id' not in reply
            or (scope['account_id'] is None and (reply['account_id'] is not None or not scope.get('account_name')
                or reply.get('account_name')!=scope['account_name']))
            or reply.get('account_name',scope.get('account_name'))!=scope.get('account_name')
            or any(str(reply.get(k))!=str(scope[k]) for k in ('job_code','account_id','business_day'))
            or not isinstance(given,list) or any(type(i) is not int for i in given) or sorted(given)!=sorted(ids)
            or reply.get('ledger_id',scope['ledger_id'])!=scope['ledger_id']
            or reply.get('table',scope['table'])!=scope['table']
            or task_budget.in_flight(reply) or i_result.pending_deployment(reply)):
        raise Unconfirmed
    common={k:v for k,v in reply.items() if k not in ('table_results','table','ledger_id','availability',
            'platform_empty','ledger_state','rows_count','plan','affected_business_dates','date_column','database')}
    items=reply.get('table_results')
    terminal_no_start = (reply.get('started') is False and reply.get('observation_only') is True
                         and reply.get('production_unchanged') is True
                         and reply.get('round_finished') is True
                         and reply.get('terminal') is True and not reply.get('run_id')
                         and all(isinstance(item,dict) and item.get('availability') == 'UNKNOWN'
                                 for item in (items or {}).values()))
    if (reply.get('status') in ('wait','blocked') and reply.get('started') is False
            and not reply.get('run_id') and not terminal_no_start):
        if items or reply.get('round_finished') or reply.get('queued') or reply.get('submitted'):
            raise Unconfirmed
        if reply.get('reason_code')=='pair_unsupported':
            if (not all(reply.get(k) is True for k in ('confirmed_not_started','production_unchanged','no_inflight'))
                    or not reply.get('reason') or any(reply.get(k) for k in ('needs_repair','change_id','repair_used',
                        'access_failure','external_blocker','until','next_window','failure_kind','backfill_runs'))
                    or executor_policy.credentials(reply) or i_result.busy(reply)):
                raise Unconfirmed
            return None
        return {t:dict(common,table=t,ledger_id=m['ledger']) for t,m in members.items()}
    # A terminal observation-only pair can be blocked by a real login or
    # platform access requirement.  It has no production run to audit, so the
    # pair can be finalized as UNKNOWN and its execution seat released.  The
    # older validator required status=failed here, which left terminal
    # status=blocked receipts in audit_needed forever.
    terminal_pair = terminal_no_start or (
        reply.get('started') is False and reply.get('observation_only') is True
        and reply.get('production_unchanged') is True
        and reply.get('round_finished') is True
        and reply.get('terminal') is True and not reply.get('run_id')
        and isinstance(items, dict) and set(items) == set(members)
        and all(isinstance(item, dict) and item.get('availability') == 'UNKNOWN'
                for item in items.values()))
    if (not isinstance(items,dict) or set(items)!=set(members)
            or not (i_result.terminal(reply) or terminal_pair)
            or not (reply.get('started') is True and isinstance(reply.get('run_id'),str) and reply['run_id'].strip()
                    or terminal_pair
                    or reply.get('started') is False and reply.get('observation_only') is True
                    and reply.get('scheduled_run_id') and not reply.get('run_id'))):
        raise Unconfirmed
    results={}
    for t,m in members.items():
        item=items[t]
        if terminal_no_start and isinstance(item,dict):
            # Older I pair receipts supplied only ledger_id, availability and
            # reason for each UNKNOWN table.  The top-level terminal proof is
            # sufficient for this no-start verdict, so fill the contract's
            # unambiguous per-table defaults before validating it.
            item=dict(item,table=t,status='failed',round_finished=True,
                      terminal=True)
        if not isinstance(item,dict) or item.get('ledger_id')!=m['ledger']:
            raise Unconfirmed
        if expected and (not paired_routes.same_database(item,expected)
                         or item.get('database',reply.get('database'))!=expected):
            raise Unconfirmed
        state=item.get('availability')
        status={'READY':'completed','EMPTY':'empty','UNKNOWN':'failed'}.get(state) if isinstance(state,str) else None
        count=item.get('rows_count')
        if (not status or type(item.get('round_finished')) is not bool
                or item.get('table',t)!=t or item.get('status',status)!=status
                or any(k in item and str(item[k])!=str(reply.get(k)) for k in
                       ('started','run_id','source_type','job_code','business_day','account_id','ref','original_ref','terminal'))
                or (state=='UNKNOWN' and not item.get('reason'))
                or (state!='UNKNOWN' and (type(count) is not int or count<0 or not item['round_finished']))
                or state=='EMPTY' and count!=0 or task_budget.in_flight(item) or i_result.pending_deployment(item)):
            raise Unconfirmed
        part={k:item[k] for k in ('ledger_id','rows_count','reason','availability','round_finished',
              'affected_business_dates','database','date_column','plan','evidence') if k in item}
        results[t]={**common,**part}
        if expected:
            results[t]['database']=expected
        results[t].update(table=t,status=status,platform_empty=state=='EMPTY')
    return results


def _finals(db,req,owner,finals,finance,now):
    # Each table keeps its own stable notification and accounting routing key.
    for g,info,state in finals:
        current=db.execute('SELECT * FROM gap WHERE id=?',(g['id'],)).fetchone()
        if current['state']!=state or current['notified'] or db.execute(
                'SELECT 1 FROM gap WHERE ledger=? AND id>?',(g['ledger'],g['id'])).fetchone():
            continue
        key=current['source'][-1].lower()+'-result-'+str(g['id'])
        body=owner.message(db,current,info,state=='closed' if owner is i_result else state)
        db.execute('INSERT INTO notification(id,gaps,body) VALUES(?,?,?)',(key,json.dumps([g['id']]),body))
        db.execute('UPDATE gap SET notified=? WHERE id=?',(key,g['id']))
        if finance and state=='closed':
            part=dict(req,scope=dict(req['scope'],table=g['tbl'],ledger_id=g['ledger']))
            receipt_backfills.record_owner(db,key,current,part,info['result'],now,finance)


def save(db,gap,flight,req,result,*,used_repairs,new_terminal_runs,finance=False):
    batch=req['paired_batch']
    owner=i_result if i_result.active(req) else h_result
    release=['AUTO_DONE','配套表按同一原单分别记录结果']
    now=time.time()
    try:
        with db:
            db.execute('BEGIN IMMEDIATE')
            executor_watch.check_snapshot(db,flight)
            if db.execute('SELECT 1 FROM history WHERE id=?',(flight['id'],)).fetchone():
                return release
            parts=outcomes(req,result)
            finals=[]
            for table,m in batch['members'].items():
                g=db.execute('SELECT * FROM gap WHERE id=? AND ledger=?',(m['id'],m['ledger'])).fetchone()
                last=db.execute('SELECT id,evidence FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',
                                (m['id'],)).fetchone()
                if (not g or g['tbl']!=table or g['attempts']!=batch['attempts']
                        or g['period']!=req['scope']['business_day'] or g['source']!=req['source']
                        or (last['id'] if last else None)!=m['prior']
                        or g['state'] not in ('assigned','waiting','recovered','uncertain')
                        and not (g['state']=='timed_out' and task_budget.expired(req,now))):
                    raise Unconfirmed
                main=gap['id']==g['id']
                previous=dict(req['previous'] if main else json.loads(last['evidence'] if last else '{}'))
                previous['pair_ref']=req['ref']
                ref=flight['id'] if main else flight['id']+'-'+str(g['id'])
                if parts is None:
                    info=dict(previous,pair_split=True,pair_reason=result['reason'],pair_receipt=req.get('phase_receipt'))
                    db.execute('INSERT INTO history VALUES(?,?,?,?,?)',(ref,g['id'],'pair_check',json.dumps(info),now))
                    db.execute("""UPDATE gap SET state='waiting',due=?,detail='原入口不支持一次采集，按原范围拆分'
                               WHERE id=? AND state IN ('waiting','assigned','uncertain')""",(now,g['id']))
                    continue
                scope=dict(req['scope'],ledger_id=g['ledger'],table=table)
                part=dict(req,scope=scope,previous=previous,baseline_reported=m['reported'])
                pending=owner.save(db,g,dict(flight,id=ref),part,parts[table],used_repairs=used_repairs,
                                   new_terminal_runs=new_terminal_runs,range_finals=finals)
                if pending=='audit':
                    raise Unconfirmed
            _finals(db,req,owner,finals,finance,now)
        return release
    except Unconfirmed:
        return 'audit'
