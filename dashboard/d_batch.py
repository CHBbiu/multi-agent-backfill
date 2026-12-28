"""Group D-machine requests only when the actual source supports a single range export."""
import json
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import shopee_batch
from h_dispatch_slots import D_CHAT, D_GROUPS, D_US_SELLER, D_VN_SELLER, d_candidate


def spec(record):
    return record.get('d_batch') or record.get('shopee_batch')


VN = 'Asia/Ho_Chi_Minh'
US = 'America/Los_Angeles'
SHOPS = {('-2','WIS.VN'),('-3','WIS.US')}
ROUTES = {
    'voyage:tiktok_vn_finance_transactions':dict(accounts={D_VN_SELLER}, zone=VN, limit=90,
        entry='tiktok_vn_finance_transactions_collector.py --start-date START --end-date END'),
    'voyage:tiktok_us_creator_chat':dict(accounts={D_US_SELLER}, zone=US, limit=30,
        entry='tiktok_creator_chat_daily_collector.py --start-date START --end-date END'),
    'five_rpa:tiktok_creator':dict(accounts=SHOPS, rolling=True, limit=90,
        entry='RPA-sync_tiktok_creator_orders_financial 对应原脚本 --shop SHOP'),
    'five_rpa:tiktok_affiliate':dict(accounts=SHOPS, rolling=True, limit=90,
        entry='RPA-tiktok_affiliate_creator_desktop_job 对应原脚本 --shop SHOP'),
}


def route(row):
    job = row.get('job_code')
    if (job not in ROUTES or row.get('period_type')!='day' or row.get('source_type')!='rpa_D'
            or row['table_name'] not in D_GROUPS[job][1]
            or (str(row.get('account_id')), row.get('account_name')) not in ROUTES[job]['accounts']):
        return None
    return job


def candidates(db, report_day, now, indexed):
    groups = {}
    for g in db.execute("""
        SELECT g.*,i.gap_id AS indexed_id,h.evidence FROM gap g
        LEFT JOIN indexed_gap i ON i.gap_id=g.id
        LEFT JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id
                                         ORDER BY ended DESC,rowid DESC LIMIT 1)
        WHERE g.source='rpa_D' AND g.state NOT IN ('closed','recovered','timed_out')
          AND substr(json_extract(g.payload,'$.reported_at'),1,10)=?
        ORDER BY g.period,g.id""",(report_day,)):
        row = json.loads(g['payload'])
        job = route(row)
        if not job:
            continue
        try:
            day = date.fromisoformat(g['period'])
        except (TypeError,ValueError):
            continue
        rule = ROUTES[job]
        zone = rule.get('zone') or (VN if row['account_name']=='WIS.VN' else US)
        local_day = datetime.fromtimestamp(now, ZoneInfo(zone)).date()
        if rule.get('rolling'):
            if not 0 <= (local_day-day).days < rule['limit']:
                continue
        elif day >= local_day:
            continue
        # Preserve budgets when days have different prior attempts or repairs.
        prior = json.loads(g['evidence'] or '{}')
        if prior.get('inplace_fix') or prior.get('credential_pause'):
            continue
        key = (job,g['tbl'],row['account_id'],row['account_name'])
        budget = (g['attempts'],
               prior.get('repair_attempts',0),prior.get('repair_rounds',0),
               bool(prior.get('confirmed_defect')),prior.get('access_failure'),prior.get('batch_ref'))
        if not rule.get('rolling'):
            key += budget
        groups.setdefault(key,[]).append((day,g))
    plans = {}
    for key, items in groups.items():
        job = key[0]
        rule = ROUTES[job]
        chunk = []
        for day,g in items:
            # Do not let a closed/timed-out/unindexed day poison the next
            # waiting day in a D chat range.  The normal admission path can
            # handle the latter as a standalone gap, while eligible adjacent
            # days still retain the existing 30-day batching behaviour.
            if (job == D_CHAT and
                    (g['state'] != 'waiting' or g['due'] > now or
                     (indexed and not g['indexed_id']))):
                if chunk:
                    plan(plans,job,chunk,rule,now,indexed)
                    chunk = []
                plan(plans,job,[(day,g)],rule,now,indexed)
                continue
            if chunk and not rule.get('rolling') and (day != chunk[-1][0]+timedelta(days=1) or len(chunk)>=rule['limit']):
                plan(plans,job,chunk,rule,now,indexed)
                chunk = []
            chunk.append((day,g))
        plan(plans,job,chunk,rule,now,indexed)
    return plans


def plan(plans,job,chunk,rule,now,indexed):
    if len(chunk)<2:
        # A single-day D route is handled by the normal admission path.  Do
        # not leave a ``None`` placeholder in ``plans`` because the dispatcher
        # uses that map to decide which D gaps are range leaders.  A lone
        # placeholder was incorrectly treated as a non-leader and never got a
        # dispatch at all.
        return
    group = [g for _,g in chunk]
    plans.update((g['id'],None) for g in group)
    if any(g['state']!='waiting' or g['due']>now or (indexed and not g['indexed_id']) for g in group):
        return
    lead = max(group,key=lambda g:(g['attempts'],bool(json.loads(g['evidence'] or '{}').get('confirmed_defect'))))
    # Chat's background entry only accepts a single business date. Never split
    # an eligible range into several launches to make it fit that entry.
    exclusive = job == D_CHAT or not d_candidate(json.loads(lead['payload']),json.loads(lead['evidence'] or '{}'))
    plans[lead['id']] = dict(start=group[0]['period'],end=group[-1]['period'],route=job,
                             rolling=bool(rule.get('rolling')),
                             entry=rule['entry'],exclusive=exclusive,
                             members={str(g['id']):g['ledger'] for g in group})


def available(db, batch, req):
    """Run inside the reservation transaction and again before the first send."""
    ids = list(batch['members'])
    marks = ','.join('?' for _ in ids)
    rows = db.execute(f"""SELECT * FROM eligible_gap WHERE id IN ({marks})""", ids).fetchall()
    if len(rows) != len(ids):
        return False
    for g in rows:
        row = json.loads(g['payload'])
        if batch.get('route'):
            if (route(row)!=batch['route'] or row['job_code']!=req['scope']['job_code']
                    or row['table_name']!=req['scope']['table']
                    or str(row['account_id'])!=str(req['scope']['account_id'])
                    or row['account_name']!=req['scope']['account_name']):
                return False
        elif shopee_batch.rolling_job(row) != req['scope']['job_code']:
            return False
        if (batch['members'][str(g['id'])] != g['ledger']
                or g['state'] not in ('assigned', 'waiting')
                or row['reported_at'][:10] != req['automatic_report_day']
                or not batch['start'] <= row['period'] <= batch['end']):
            return False
    return not db.execute("""SELECT 1 FROM dispatch_delivery n JOIN gap old ON old.id=n.gap_id
        LEFT JOIN delivery_followup f ON f.gap_id=n.gap_id
        WHERE COALESCE(f.status,'tracking')!='cleared'
        AND lower(substr(old.tbl,instr(old.tbl,'.')+1))=?
        AND substr(old.period,1,10) BETWEEN substr(?,1,length(old.period)) AND ? LIMIT 1""",
        (req['scope']['table'].split('.')[-1].lower(), batch['start'], batch['end'])).fetchone()


def finished(batch, result):
    if batch.get('rolling'):
        try:
            start = date.fromisoformat(result.get('window_start'))
            end = date.fromisoformat(result.get('window_end'))
        except (ValueError,TypeError):
            return False
        return (result.get('terminal') is True and result.get('task_completed') is True
                and bool(result.get('run_id')) and result.get('started') is True
                and start.isoformat() <= batch['start'] <= batch['end'] <= end.isoformat()
                and (end-start).days < 92)
    return (result.get('terminal') is True and result.get('task_completed') is True
            and result.get('window_start') == batch['start'] and result.get('window_end') == batch['end']
            and bool(result.get('run_id')) and result.get('started') is True)


def apply_result(db, req, gap, info, state, attempts, due, reason, notification):
    """Share one outcome, including cooldown. Never write availability or invent daily successes."""
    batch = spec(req)
    for key, ledger in batch['members'].items():
        if int(key) == gap['id']:
            continue
        db.execute("""UPDATE gap SET state=CASE WHEN state='recovered' THEN state ELSE ? END,
            attempts=attempts+?, due=?, detail=?, notified=coalesce(notified,?)
            WHERE id=? AND ledger=? AND state IN ('waiting','recovered')
              AND substr(json_extract(payload,'$.reported_at'),1,10)=?""",
            (state, attempts-gap['attempts'], due, reason, notification, key, ledger, req['automatic_report_day']))
    # If the lead recovers between attempts, a remaining member inherits the
    # same source turn and repair budget, not a fresh allowance.
    if state == 'waiting':
        # Keep a small reference, not 29 extra copies of the source's full response.
        shared = {k:info[k] for k in ('repair_attempts','repair_rounds','access_failure','confirmed_defect',
                  'd_isolation_failed','source_turn','d_slot','access_before_start') if k in info}
        shared['batch_ref']=req['ref']
        shared['d_batch' if req.get('d_batch') else 'shopee_batch']=True
        for key in batch['members']:
            if int(key) != gap['id']:
                db.execute("""INSERT INTO history SELECT ?,id,'batch_member',?,?
                    FROM gap WHERE id=? AND state='waiting'
                    AND substr(json_extract(payload,'$.reported_at'),1,10)=?""",
                    (req['ref']+'-'+key, json.dumps(shared,ensure_ascii=False),
                     info['batch_ended'], key, req['automatic_report_day']))
