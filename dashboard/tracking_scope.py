"""A returned execution seat does not prove that its production resources are idle."""
import json
from calendar import monthrange
from datetime import date,timedelta
from dataclasses import dataclass

import h_dispatch_slots as h_slots
import i_dispatch_slots as i_slots
import i_local_repair
import cg_slots
from routes import ledger_account_id
import task_budget


# Resource admission is deliberately three-valued.  UNKNOWN is kept separate
# from DIFFERENT so a missing profile, lock or output path can never be used as
# proof that two collectors are isolated.
SAME = 'same'
DIFFERENT = 'different'
UNKNOWN = 'unknown'

_RESOURCE_KEYS = (
    'machine', 'source', 'table', 'account_id', 'browser_profile',
    'download_dir', 'lock_key', 'entry', 'group',
)
_HARD_RESOURCE_KEYS = ('browser_profile', 'download_dir', 'lock_key', 'entry')


@dataclass(frozen=True)
class ResourceDecision:
    kind: str
    reason_code: str
    missing: tuple = ()
    blocker_ref: str | None = None

    @property
    def allowed(self):
        return self.kind == DIFFERENT


def resource_fingerprint(req, *, machine=None):
    """Return the persisted resource identity used for admission decisions.

    Callers may provide a complete ``resource_fingerprint`` mapping.  Legacy
    requests are read from ``scope`` when possible.  Missing values are kept as
    ``None`` instead of being guessed from platform or job names.
    """
    scope = req.get('scope') or {}
    supplied = req.get('resource_fingerprint') or {}
    return {
        'machine': supplied.get('machine', machine if machine is not None else req.get('machine')),
        'source': supplied.get('source', req.get('source')),
        'table': supplied.get('table', scope.get('table')),
        'account_id': supplied.get('account_id', scope.get('account_id')),
        'browser_profile': supplied.get('browser_profile', scope.get('browser_profile')),
        'download_dir': supplied.get('download_dir', scope.get('download_dir')),
        'lock_key': supplied.get('lock_key', scope.get('lock_key')),
        'entry': supplied.get('entry', scope.get('entry')),
        'group': supplied.get('group', scope.get('group')),
    }


def resource_decision(left, right, *, blocker_ref=None):
    """Compare two resource fingerprints without inferring isolation.

    SAME is returned for an explicit shared browser, output, lock or entry, or
    for the same source/table/account.  DIFFERENT requires every admission
    field to be present and all hard resource identities to be distinct.
    Any missing field becomes UNKNOWN and must be probed before admission.
    """
    a = resource_fingerprint(left) if 'scope' in left or 'resource_fingerprint' in left else dict(left)
    b = resource_fingerprint(right) if 'scope' in right or 'resource_fingerprint' in right else dict(right)
    missing = tuple(key for key in _RESOURCE_KEYS if a.get(key) in (None, '') or b.get(key) in (None, ''))
    if missing:
        return ResourceDecision(UNKNOWN, 'resource_fingerprint_incomplete', missing, blocker_ref)
    if any(a[key] == b[key] for key in _HARD_RESOURCE_KEYS):
        return ResourceDecision(SAME, 'shared_resource', (), blocker_ref)
    if (a['source'] == b['source'] and a['table'].split('.')[-1].casefold()
            == b['table'].split('.')[-1].casefold()
            and str(a['account_id']) == str(b['account_id'])):
        return ResourceDecision(SAME, 'same_source_table_account', (), blocker_ref)
    return ResourceDecision(DIFFERENT, 'verified_resource_isolation', (), blocker_ref)


def guard_decision(tracked, req):
    """Return a structured reason while preserving the legacy ``guards`` API."""
    legacy = guards(tracked, req)
    table = (req.get('scope') or {}).get('table', '').split('.')[-1].casefold()
    # Only a same-table hold or a live same-source hold can block this
    # candidate.  The previous loop compared the candidate with every tracked
    # receipt, so an unrelated old job with a missing browser profile made new
    # requests report resource_fingerprint_incomplete.
    relevant = []
    for peer, packet in tracked:
        old = packet.get('req') or {}
        old_table = (old.get('scope') or {}).get('table', '').split('.')[-1].casefold()
        same_table = old_table == table
        same_source_live = old.get('source') == req.get('source') and live(packet)
        if not same_table and not same_source_live:
            continue
        relevant.append((peer, packet))
        decision = resource_decision(old, req, blocker_ref=peer['id'])
        if decision.kind == SAME:
            return decision
    # Existing source-specific guards can prove isolation for legacy receipts
    # that predate the persisted fingerprint. Keep those explicit proofs valid.
    if legacy is not None:
        return ResourceDecision(DIFFERENT, 'source_guard_allowed')
    for peer, packet in relevant:
        old = packet.get('req') or {}
        decision = resource_decision(old, req, blocker_ref=peer['id'])
        if decision.kind == UNKNOWN:
            return decision
    if legacy is None:
        return ResourceDecision(UNKNOWN, 'source_guard_rejected')
    return ResourceDecision(DIFFERENT, 'source_guard_allowed')


def snapshot(db):
    return [(peer, json.loads(peer['receipt'])) for peer in db.execute("""
        SELECT d.*,g.source,g.tbl FROM dispatch d JOIN gap g ON g.id=d.gap_id
        WHERE d.machine='tracking:'||d.id""")]


def preview(row):
    """Optimistic SQL prefilter only. Recheck the exact phase and batch before admission."""
    req = dict(source=row['source_type'], phase='execute', phase_contract=3,
               h_parallel=True, h_owner=True, period_type=row.get('period_type'),
               scope=dict(ledger_id=row.get('id'), job_code=row['job_code'],
                          table=row['table_name'], business_day=row['period'],
                          account_id=ledger_account_id(row), account_name=row.get('account_name')))
    if req['source']=='rpa_D':
        h_slots.mark_d_mode(req)
    return req


def live(packet):
    def active(record):
        return task_budget.in_flight(record) or isinstance(record,dict) and any(
            record.get(k) for k in ('process_running','queued','lock_held','pending_transaction',
                                    'browser_active','business_lock_held','pending_export'))
    for part in (packet,packet.get('result'),packet.get('audit'),packet.get('last_h_audit'),
                 packet.get('last_i_audit'),packet.get('last_expired_audit')):
        if isinstance(part,dict) and any(active(v) for v in
                (part,part.get('last_answer'),part.get('result'))):
            return True
    return False


def idle(packet):
    """An idle relay, a stop acknowledgement or elapsed time alone are insufficient."""
    result = packet.get('result') or {}
    if not isinstance(result,dict) or live(packet):
        return False
    if (packet.get('startup_error_id') and packet['startup_error_id']==packet.get('request_id')
            and not any(packet.get(k) for k in ('session','accepted','execution_watch'))
            and not result.get('started') and not result.get('run_id')):
        return True
    if (result.get('original_ref') or result.get('ref'))!=packet['req']['ref']:
        return False
    return (result.get('original_ended') is True and result.get('no_inflight') is True
            or result.get('started') is False and result.get('confirmed_not_started') is True
            and result.get('production_unchanged') is True and not result.get('run_id'))


def independent_manual(job,row):
    """The manual queue has no automated slot contract. Require a known isolated pair."""
    try:
        spec=json.loads(job['native_spec'])
        marker=spec['manual_tracking']
        scope=marker['scope']
        if (marker.get('ref')!=job['id'] or not marker.get('since')
                or any(str(job[k])!=str(scope[k]) for k in
                       ('source_type','job_code','table_name','account_id','period'))
                or job['source_type']!=row['source_type']
                or job['job_code']==row['job_code']
                or job['table_name'].split('.')[-1].casefold()==row['table_name'].split('.')[-1].casefold()):
            return False
        if marker.get('no_inflight') is True and not task_budget.in_flight(marker):
            return True
        if (marker.get('no_inflight') is not False or row.get('phase','execute')!='execute'
                or job['source_type']=='rpa_D' or row.get('period_type')!='day'
                or spec.get('period_type','day')!='day' or spec.get('rolling_start')
                or marker.get('deployment_pending')):
            return False
        left=preview(dict(job,period=str(job['period']),period_type='day'))
        right=preview(row)
        if (not cg_slots.accounts(left['scope']) or not cg_slots.accounts(right['scope'])
                or cg_slots.accounts(left['scope']) & cg_slots.accounts(right['scope'])):
            return False
        if job['source_type']==i_slots.SOURCE:
            return i_slots.compatible(left,right)
        a,b=h_slots.family(left),h_slots.family(right)
        return bool(a and b and a!=b)
    except (ValueError,TypeError,KeyError,AttributeError):
        return False


def window(req):
    """Use actual export bounds. Missing, rolling or malformed bounds fail closed."""
    scope=req['scope']
    try:
        period=scope['business_day']
        if req.get('period_type')=='week':
            year,week=period.split('-W')
            first=date.fromisocalendar(int(year),int(week),1)
            return first,first+timedelta(days=6)
        if req.get('period_type')=='month':
            first=date.fromisoformat(period+'-01' if len(period)==7 else period).replace(day=1)
            return first,first.replace(day=monthrange(first.year,first.month)[1])
        if req.get('period_type')!='day':
            return None
        day=date.fromisoformat(period)
        batch=req.get('range_batch') or req.get('d_batch') or req.get('shopee_batch')
        if not batch:
            return day,day
        if batch.get('rolling'):
            return None
        first,last=date.fromisoformat(batch['start']),date.fromisoformat(batch['end'])
        if first<=day<=last:
            return first,last
    except (KeyError,TypeError,ValueError,AttributeError):
        return None


def separate_accounts(old,req):
    """Never infer shop isolation from a display name or a job-level placeholder."""
    if old['source']!=req['source'] or old['scope']['job_code']!=req['scope']['job_code']:
        return False
    for part in (old,req):
        scope=part['scope']
        if (part.get('period_type')!='day' or part.get('phase')!='execute'
                or type(scope.get('account_id')) is not int or scope['account_id']<=0
                or not cg_slots.accounts(scope) or part.get('shopee_batch') or part.get('d_batch')):
            return False
        if part['source']==i_slots.SOURCE:
            if not i_slots.group(scope['job_code'],scope['table']):
                return False
        elif not h_slots.family(part):
            return False
    return not (cg_slots.accounts(old['scope']) & cg_slots.accounts(req['scope']))


def isolated_from_ended_qianniu(peer, packet, req):
    """Keep the old export protected. Only admit a reviewed, separate browser and store.

    The Qianniu runner has exited without a business verdict. Its private browser_profiles,
    downloads and collector.lock are distinct from Juguang .profiles/.locks/output and
    the freight Edge profile, profile lock and downloads/kuaishou-freight-insurance.
    JD reconciliation has its own project, account profile and DB lock. Its local
    repair still needs the exclusive machine slot and the owner deployment lock.
    Never admit a second Qianniu run or shared Alibaba work.
    """
    old=packet.get('req') or {}
    result=packet.get('result') or {}
    watch=packet.get('execution_watch') or {}
    scope=old.get('scope') or {}
    target=req.get('scope') or {}
    jd_tables=('jd_merchant_settlement_pending_daily','jd_merchant_settlement_settled_daily')
    jd=target.get('job_code')=='jd-merchant-settlement' and target.get('table') in jd_tables
    routes={
        'jd-merchant-settlement':jd_tables,
        'xhs-juguang-account-flow':('xhs_juguang_account_flow_daily','xhs_juguang_collection_log'),
        'kuaishou-freight-insurance':('kuaishou_freight_insurance_realtime',),
    }
    if (peer['machine']!='tracking:'+peer['id'] or peer['phase']!='execute'
            or peer['scope']!='qianniu_expense_daily_summary' or peer['source']!='rpa_I'
            or old.get('ref')!=peer['id'] or scope.get('table')!=peer['scope']
            or scope.get('job_code')!='qianniu-expense-daily-summary'
            or target.get('table') not in routes.get(target.get('job_code'),())
            or str(scope.get('account_id'))==str(target.get('account_id'))
            or not packet.get('guard') or not packet.get('observed_end') or not packet.get('task_expired')
            or not packet.get('session') or packet.get('audit') or not packet.get('request_id')
            # launch_pending stays True after submission. Bind the observed end to that exact turn.
            or packet.get('launch_pending') is not True or packet.get('submission_started') is not True
            or not isinstance(packet.get('source_turn'),dict)
            or packet['source_turn'].get('session_id')!=packet['session']
            or packet['source_turn'].get('peer')!='rpa-I-project'
            or not watch.get('turn') or watch.get('turn')!=packet['source_turn'].get('turns')
            or not (packet.get('last_i_audit') or {}).get('observed_end')
            or watch.get('session')!=packet.get('session') or watch.get('ref')!=peer['id']
            or not (packet.get('last_i_audit') or {}).get('read_finished') or live(packet)
            or not isinstance(result,dict) or result.get('ref')!=peer['id']
            or result.get('started') is not True or not result.get('run_id')
            or result.get('status')!='uncertain' or result.get('activity')!='backfill'
            or result.get('process_running') is not False or result.get('lock_released') is not True
            or result.get('repair_used') is not False or result.get('deployed') is not False
            or any(result.get(k) for k in ('code_changes','local_update','deployment_pending',
                   'needs_repair','queued','pending_write','lock_held','browser_active','pending_transaction'))
            or any(not scope.get(k) or result.get(k)!=scope[k] for k in
                   ('ledger_id','job_code','account_id','business_day'))):
        return False
    # A missing business verdict must not allow a concurrent update. Require
    # two completed turns and an exited, non-writing collector, as checked above.
    for item in (old,req):
        jd_update=(item is req and jd and item.get('phase')=='repair'
                   and i_local_repair.active(item)
                   and (item.get('i_owner') or {}).get('repairs',0)>0
                   and (item.get('previous') or {}).get('confirmed_defect') is True)
        if (item.get('source')!='rpa_I' or item.get('phase_contract')!=3 or (item.get('phase')!='execute' and not jd_update)
                or item.get('period_type')!='day' or not item['scope'].get('account_id')
                or item.get('pilot') or item.get('range_batch') or item.get('delivery')
                or (item.get('previous') or {}).get('inplace_fix')):
            return False
    return True


def guards(tracked, req):
    """None indicates a conflict. Only exact AUTO_HELD rows may be discounted."""
    source = req['source']
    table = req['scope']['table'].split('.')[-1].casefold()
    approved = []
    for peer, packet in tracked:
        same_table=peer['tbl'].split('.')[-1].casefold()==table
        if peer['source']!=source and not same_table:
            continue
        old = packet.get('req') or {}
        scope = old.get('scope') or {}
        if (old.get('ref')!=peer['id'] or old.get('source')!=peer['source']
                or scope.get('table')!=peer['tbl'] or not scope.get('job_code')
                or peer['scope'] not in (scope['table'].split('.')[-1].casefold(),peer['machine'])):
            return None
        same_job=source==peer['source'] and scope['job_code']==req['scope']['job_code']
        account=()
        if same_table or same_job:
            a,b=window(old),window(req)
            if not a or not b:
                return None
            if a[0]<=b[1] and b[0]<=a[1]:
                if not same_table or not separate_accounts(old,req):
                    return None
                account=(scope['account_id'],)
        if peer['source']!=source:
            continue
        if not idle(packet):
            slots = h_slots if source in h_slots.SOURCES else i_slots if source==i_slots.SOURCE else None
            from recovered_tracking import separate_after_exit
            from resource_exit import independent
            if not (slots and slots.peer_scope(peer,req,tracking=True)
                    or isolated_from_ended_qianniu(peer,packet,req)
                    or packet.get('resource_exit') and independent(peer,packet,req)
                    or separate_after_exit(peer,packet,req)):
                return None
        if packet.get('guard'):
            approved.append((peer['id'],scope['job_code'],scope['table'],*account))
    return approved


def reserve(db, req):
    """Under BEGIN IMMEDIATE, give the bare UNIQUE table key to the new active job.

    A tracked original keeps its machine, ID, receipt, gap and production guard.
    Later checks recover its table from the gap and verify it against the receipt.
    """
    tracked=snapshot(db)
    if guards(tracked,req) is None:
        return False
    # Returning an Agent seat cannot raise the verified production concurrency.
    # Only count real in-flight evidence, never the number of old tracker rows.
    source=req['source']
    running=sum(1 for peer,packet in tracked if peer['source']==source and live(packet))
    if running and req['phase']!='delivery_audit':
        limit=h_slots.D_COLLECTION_LIMIT if source=='rpa_D' else 2
        active=db.execute("""SELECT count(*) FROM dispatch d JOIN gap g ON g.id=d.gap_id
                WHERE g.source=? AND d.machine!='tracking:'||d.id AND d.phase!='delivery_audit'""",
                (source,)).fetchone()[0]
        if active+running>=limit:
            return False
    db.execute("""UPDATE dispatch SET scope=machine WHERE machine='tracking:'||id AND scope=?""",
               (req['scope']['table'].split('.')[-1].casefold(),))
    return True


def blocks_gap(db, gap):
    from paired_batch import reserved
    if reserved(db,gap['tbl']):
        return True
    table=gap['tbl'].split('.')[-1].casefold()
    if db.execute("""SELECT 1 FROM dispatch WHERE gap_id=? OR
            (scope=? AND machine!='tracking:'||id)""",(gap['id'],table)).fetchone():
        return True
    row=json.loads(gap['payload'])
    if gap['state']=='recovered' and row['source_type']=='rpa_I':
        from resource_exit import read_only_store
        read=dict(preview(row),phase='verify_recovered')
        if read_only_store(read) and guards(snapshot(db),read) is not None:
            return False
    return task_budget.tracking_guards(db,row) is None
