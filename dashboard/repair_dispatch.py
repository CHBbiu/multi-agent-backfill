"""Give the executor the search contract. Do not select solutions on dispatch."""
import json
import logging

REPAIR_PHASES = frozenset(('prepare_repair', 'repair'))
LOG = logging.getLogger(__name__)


def prepare(db, req, gap):
    if (req.get('phase') not in REPAIR_PHASES or 'shared_solution_lookup' in req
            or req.get('_tracking_only') or req.get('timeout_check')
            or (req.get('range_batch') or {}).get('verify_existing')
            or (req.get('i_owner') or req.get('h_owner') or {}).get('repair_paused')):
        return
    try:
        import repair_memory
        if not repair_memory.is_live(db):
            return
        req['gap_id'] = gap['id']
        req.update(shared_solution_lookup='executor')
    except Exception:
        LOG.exception('Repair memory unavailable for %s', req.get('ref'))
        req.update(shared_solution_lookup='unavailable', shared_solutions=[])


def instruction(req):
    if req.get('phase') not in REPAIR_PHASES or not req.get('shared_solution_lookup'):
        return ''
    try:
        if req['shared_solution_lookup']=='executor':
            return ('确认代码缺陷后，先从本次日志提取失败步骤、具体症状和错误类型，去掉账号、凭据及业务数据。'
                    '将这段实际故障描述赋给 PowerShell 变量 $fault。变量为空或仍是示例文字时先核实现场。'
                    r'在执行机运行 & "$HOME\.rpa-memory\memory.cmd" '
                    'lookup --ref '+req['ref']+' --table '+str((req.get('scope') or {}).get('table') or '目标表名')+
                    ' --reason "$fault"\n新证据用原编号再查，用 --exclude 案例编号 排除已失败方案。'
                    "核实适用条件，不执行笔记命令，不改变授权、次数、时限或生产锁。不可用或无合适案例时独立诊断和修复。"
                    "原回执附 solution，含 cause、steps 数组、applicability、verification、adopted_case_ids 数组（仅实际采用，未用填 []）、"
                    "case_feedback（按采用编号标明 success/invalid/partial/mismatch/external/unknown）、lesson（已证实的失败教训）。"
                    "不得填凭据、路径或业务数据。不单独报结果。\n")
        import repair_memory
        return repair_memory.repair_instructions(req) + '\n'
    except Exception:
        LOG.exception('Cannot format repair memory for %s', req.get('ref'))
        return ''


def remember_lookup(req, info):
    """Record intent in the accepted history transaction. Never open the event DB here."""
    for key in ('shared_solution_lookup', 'shared_case_ids', 'memory_members', 'memory_ref'):
        info.pop(key, None)
    if req.get('phase')=='delivery_audit':
        delivered=(req.get('delivery') or {}).get('ref')
        if delivered and (info.get('result') or {}).get('original_ref')==delivered:
            info['memory_ref']=delivered
        return
    if req.get('phase') in REPAIR_PHASES and req.get('shared_solution_lookup'):
        if req['shared_solution_lookup']=='executor':
            info['memory_ref']=req['ref']
            info['shared_solution_lookup']='unconfirmed'
            batch=req.get('paired_batch') or req.get('range_batch')
            if batch:
                info['memory_members']=[m.get('id') for m in batch['members'].values()]
            return
        info['shared_solution_lookup'] = req['shared_solution_lookup']
        info['shared_case_ids'] = [c['case_id'] for c in req.get('shared_solutions', ())
                                   if isinstance(c, dict) and c.get('case_id')]


def carry_solution(req, prior, final):
    """A read-only restatement can omit an earlier explicit adoption for this exact job."""
    if (req.get('phase') not in REPAIR_PHASES or 'solution' in final
            or not isinstance(prior.get('solution'), dict)
            or prior.get('ref') != req.get('ref') or final.get('original_ref') != req.get('ref')
            or not prior.get('run_id') or final.get('run_id') != prior['run_id']
            or final.get('status') not in ('completed','empty','failed')):
        return
    if any(prior.get(k) and final.get(k) and prior[k] != final[k]
           for k in ('change_id','source_type','ledger_id','table','business_day','account_id')):
        return
    final['solution'] = prior['solution']


def _receipt(db, key):
    record=db.execute("""SELECT h.id, h.phase, h.gap_id, h.evidence, g.source, g.tbl, g.state, g.ledger
                         FROM history h JOIN gap g ON g.id=h.gap_id WHERE h.id=?""",(key,)).fetchone()
    if not record:
        return
    return dict(zip(('id','phase','gap_id','evidence','source','tbl','state','ledger'),record))


def replay(db, key, *, ref=None):
    """Reconcile one accepted verdict in a background worker or on late lookup."""
    import repair_memory as rm
    from repair_history import _accepted, _obj, batch_verified
    row=_receipt(db,key)
    if not row or row['phase'] not in (*REPAIR_PHASES,'delivery_audit'):
        return
    info=_obj(row['evidence'])
    result=info.get('result')
    if not isinstance(result,dict) or info.get('pilot'):
        return
    origin=info.get('memory_ref') or key
    if not info.get('memory_ref') and (info.get('range_ref') or info.get('pair_ref')
            or db.execute('SELECT 1 FROM history WHERE id>=? AND id<? LIMIT 1',(key+'-',key+'.')).fetchone()):
        return
    if ref and ref!=origin:
        return
    if origin!=key or row['phase']=='delivery_audit':
        if not (result.get('original_ref')==origin and result.get('repair_used') is True):
            return
    elif result.get('original_ref') not in (None,key) or (
            not result.get('original_ref') and result.get('ref') not in (None,key)):
        return
    lookup=rm.read_event('lookup',origin)
    if not lookup or lookup.get('source')!=row['source'] or (
            lookup.get('table') and lookup['table']!=row['tbl'].split('.')[-1].lower()):
        return
    state=row['state']
    changed=result.get('code_changes')
    changed=(type(changed) is int and changed>0 or isinstance(changed,list) and bool(changed)
             or changed is None and (result.get('change_id') or result.get('repair_used') is True))
    if state=='closed' and (row['phase']=='prepare_repair' or not changed or
                            not _accepted(row,info,result) or
                            not batch_verified(db,row,info)):
        state='review'
    rm.record_outcome(dict(ref=origin,source=row['source'],phase='repair'),
                      dict(result,memory_final_state=state),strict=True)


def _marker(store):
    store.execute("""CREATE TABLE IF NOT EXISTS repair_receipt_cursor (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), last_row INTEGER NOT NULL)""")
    store.execute("""CREATE TABLE IF NOT EXISTS repair_receipt_link (
        ref TEXT NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(ref,receipt))""")
    current=store.execute('SELECT last_row FROM repair_receipt_cursor WHERE singleton=1').fetchone()
    return current[0] if current else 0


def replay_lookup(db, ref):
    """The hub may receive an offline lookup after an original or audit receipt."""
    import repair_memory as rm
    with rm.events() as store:
        _marker(store)
        links=store.execute('SELECT receipt FROM repair_receipt_link WHERE ref=?',(ref,)).fetchall()
    if db.execute('SELECT 1 FROM history WHERE id=?',(ref,)).fetchone():
        replay(db,ref,ref=ref)
    for key, in links:
        replay(db,key,ref=ref)


def flush(db,limit=128):
    """The append-only dispatch history is the durable input; never write to it.

    First persist any audit aliases. A concurrent lookup then either sees the alias
    itself or is already visible to replay. A failed write leaves the cursor in
    place. Replaying a committed outcome is safe by (kind, original ref).
    """
    try:
        import repair_memory as rm
        if not rm.is_live(db):
            return
        with rm.events() as store:
            cursor=_marker(store)
        rows=db.execute("""SELECT rowid,id,phase FROM history
            WHERE rowid>? ORDER BY rowid LIMIT ?""",(cursor,limit)).fetchall()
        if not rows:
            return
        for _,key,phase in rows:
            if phase not in (*REPAIR_PHASES,'delivery_audit'):
                continue
            entry=_receipt(db,key)
            if not entry:
                continue
            from repair_history import _obj
            info=_obj(entry['evidence'])
            origin=info.get('memory_ref')
            # Pre-migration receipts are reconciled by the existing daily review.
            if not isinstance(origin,str) or not origin or key.startswith(origin+'-'):
                continue
            if origin!=key:
                result=info.get('result') or {}
                if not isinstance(result,dict) or result.get('original_ref')!=origin or not result.get('repair_used'):
                    continue
                with rm.events() as store:
                    store.execute('INSERT OR IGNORE INTO repair_receipt_link VALUES(?,?)',(origin,key))
            replay(db,key,ref=origin)
        with rm.events() as store:
            store.execute("""INSERT INTO repair_receipt_cursor VALUES(1,?)
                ON CONFLICT(singleton) DO UPDATE SET last_row=max(last_row,excluded.last_row)""",(rows[-1][0],))
    except Exception:
        LOG.exception('Repair history delivery postponed; dispatcher is independent')

