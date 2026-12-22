"""D's VN rolling exports. The dispatch row owns the table until the source finishes."""
import json
from datetime import date, timedelta

from h_dispatch_slots import D_GROUPS, D_VN_SHOPEE
from unknown_watch import report_time


SETTLEMENT = 'voyage:shopee_vn_order_settlement'
AFFILIATE = 'voyage:shopee_vn_affiliate_orders'
RETURNS = 'voyage:shopee_vn_return_refund'
SCRIPTS = {
    SETTLEMENT: 'shopee_settlement_rolling_collector.py',
    AFFILIATE: 'shopee_affiliate_rolling_collector.py',
    RETURNS: 'shopee_return_rolling_collector.py',
}


def rolling_job(row):
    job = row.get('job_code')
    if (job not in SCRIPTS or row.get('source_type') != 'rpa_D' or row.get('period_type') != 'day'
            or (str(row.get('account_id')), row.get('account_name')) != D_VN_SHOPEE
            or row['table_name'].removeprefix('d_root_project_voyager_db.') not in D_GROUPS[job][1]):
        return None
    return job


def candidates(db, report_day, now, indexed):
    """Only the leader competes for admission. Respect the latest cooldown in each window."""
    groups = {}
    for g in db.execute("""
        SELECT g.*, h.evidence, i.gap_id AS indexed_id
        FROM gap g LEFT JOIN indexed_gap i ON i.gap_id=g.id
        LEFT JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id
                                         ORDER BY ended DESC,rowid DESC LIMIT 1)
        WHERE g.source='rpa_D' AND g.tbl LIKE '%shopee_vn_%'
          AND substr(json_extract(g.payload,'$.reported_at'),1,10)=?
          AND json_extract(g.payload,'$.job_code') IN (?,?,?)""", (report_day, *SCRIPTS)):
        row = json.loads(g['payload'])
        if job := rolling_job(row):
            local_day = (report_time(row['reported_at']) - timedelta(hours=1)).date()
            try:
                day = date.fromisoformat(g['period'])
            except (ValueError,TypeError):
                continue
            if day < local_day and (job != SETTLEMENT or (local_day-day).days <= 30):
                groups.setdefault((job,local_day), []).append(g)
    plans = {}
    for (job, local_day), pending in groups.items():
        while pending:
            # Guarded collectors retry the oldest pending --today before today's
            # scheduled export. Use the actual reported range, including resolved days.
            end = max(g['period'] for g in pending)
            anchor = date.fromisoformat(end) + timedelta(days=1)
            # Do not expand unrelated historical archive checks into an
            # arbitrary 30-day export. An older guard anchor needs both ends.
            observed_start = (anchor - timedelta(days=30)).isoformat()
            if job == SETTLEMENT or not any(g['period']==observed_start for g in pending):
                if (local_day - date.fromisoformat(end)).days > 30:
                    break
                anchor = local_day
            first = (anchor - timedelta(days=30)).isoformat()
            last = (anchor - timedelta(days=1)).isoformat()
            covered = [g for g in pending if first <= g['period'] <= last]
            group = [g for g in covered if g['state'] not in ('closed','recovered')]
            pending = [g for g in pending if g['period'] < first]
            # A single historical affiliate/return gap does not establish a
            # rolling export. Keep its existing targeted/archive route.
            if group and (job == SETTLEMENT or len({g['period'] for g in covered}) > 1
                          or any(json.loads(g['evidence'] or '{}').get('shopee_batch') for g in group)):
                _plan(plans, group, job, first, last, now, indexed)
    return plans


def _plan(plans, group, job, first, last, now, indexed):
    plans.update((g['id'], None) for g in group)
    if any(g['state'] != 'waiting' or g['due'] > now or (indexed and not g['indexed_id'])
           for g in group):
        return

    def priority(g):
        prior = json.loads(g['evidence'] or '{}')
        return (g['attempts'], bool(prior.get('confirmed_defect')), bool(prior.get('shopee_batch')),
                -g['id'])

    lead = max(group, key=priority)
    plans[lead['id']] = dict(start=first, end=last, script=SCRIPTS[job],
                             members={str(g['id']):g['ledger'] for g in group})
