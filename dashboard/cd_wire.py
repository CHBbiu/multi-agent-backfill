"""Bounded C/D native protocol. The wire never contains an executable or a command."""
import json
import math
import re
from datetime import date, datetime, timedelta, timezone

VERSION = 'cd-fixed-2'
ZONE = timezone(timedelta(hours=8))
SOURCES = {'rpa_C': 'i_owner', 'rpa_D': 'h_owner'}
BATCHES = ('range_batch','paired_batch','d_batch','shopee_batch')
IDENTITY = ('job_code','table','account_id','account_name')
FIELDS = ('ref','phase','phase_contract','source','scope','period_type','reason','automatic_report_day',
          'baseline_reported','i_owner','h_owner','d_collection','d_exclusive','task_deadline','episode_until',
          'cd_issued','cd_direct','cd_exception','d_archive_only','temu_owner') + BATCHES
FORBIDDEN = ('delivery','pilot','timeout_check','_tracking_only','task_expired','original_ref',
             'creator_lock_review','h_recovery','cd_handoff','window_review')
DANGER = re.compile('export_pending|task_running|账号或密码|密码不匹配|原单在途|尚未结束|下载超时|waiting for event ["\']download',re.I)


def period(value, kind):
    if kind=='day':
        day=date.fromisoformat(value)
        if value==day.isoformat():
            return day
    elif kind=='week' and re.fullmatch(r'\d{4}-W\d{2}',value):
        return date.fromisocalendar(int(value[:4]),int(value[-2:]),1)
    elif kind=='month' and re.fullmatch(r'\d{4}-\d{2}',value):
        return date.fromisoformat(value+'-01')
    raise ValueError('period')


def identity(scope):
    if (set(scope)!=set(IDENTITY+('ledger_id','business_day'))
            or not re.fullmatch(r'[\w:.@-]{1,180}',scope['job_code'])
            or not re.fullmatch(r'(?:\w+\.)?\w{1,128}',scope['table'])
            or type(scope['ledger_id']) is not int or scope['ledger_id']<=0
            or (scope['account_id'] is not None and type(scope['account_id']) is not int)
            or (scope['account_name'] is not None and not re.fullmatch(r'[^\x00-\x1f]{1,255}',scope['account_name']))):
        raise ValueError('identity')


def batch_of(req):
    keys=[k for k in BATCHES if req.get(k)]
    if len(keys)>1:
        raise ValueError('ambiguous batch')
    if not keys:
        return None,{}
    name=keys[0]
    if name in ('d_batch','shopee_batch') and req['source']!='rpa_D':
        raise ValueError('wrong source')
    return name,req[name]


def members(req):
    name,b=batch_of(req)
    if not name:
        return []
    if not b.get('members'):
        raise ValueError('empty batch')
    if name in ('range_batch','paired_batch'):
        return [(int(m['id']),m['ledger']) for m in b['members'].values()]
    return [(int(k),v) for k,v in b['members'].items()]


def validate(req,now):
    peer=req['source']
    if (req['cd_direct']!=VERSION or req['phase']!='execute' or req['phase_contract']!=3
            or not re.fullmatch('[a-f0-9]{32}',req['ref']) or peer not in SOURCES
            or not -10<=now-req['cd_issued']<1800 or any(req.get(k) for k in FORBIDDEN)):
        raise ValueError('admission')
    owner=req[SOURCES[peer]]
    if (owner.get('read_only') or type(owner['ordinary']) is not int or not 1<=owner['ordinary']<=3
            or not 0<=owner.get('repairs',0)<=2):
        raise ValueError('budget')
    for key in ('task_deadline','episode_until'):
        if key in req and (not math.isfinite(req[key]) or req[key]<=now):
            raise ValueError('deadline')
    s=req['scope']
    identity(s)
    today=datetime.fromtimestamp(now,ZONE).date()
    rows=req['cd_targets']
    name,b=batch_of(req)
    if not 1<=len(rows)<=90 or (name and req['period_type']!='day'):
        raise ValueError('targets')
    ids=set()
    days=set()
    tables=set()
    for t in rows:
        rpt=datetime.fromisoformat(t['baseline_reported'])
        if rpt.tzinfo is None:
            rpt=rpt.replace(tzinfo=ZONE)
        report_day=rpt.astimezone(ZONE).date()
        d=period(t['business_day'],req['period_type'])
        if (type(t['ledger_id']) is not int or t['ledger_id']<=0 or t['ledger_id'] in ids
                or d>today or (today-report_day).days not in (0,1) or rpt.timestamp()>now
                or report_day.isoformat()!=req['automatic_report_day']
                or any(t[k]!=s[k] for k in IDENTITY if k!='table' or name!='paired_batch')):
            raise ValueError('member scope')
        ids.add(t['ledger_id'])
        days.add(t['business_day'])
        tables.add(t['table'])
    if dict(s,baseline_reported=req['baseline_reported']) not in rows:
        raise ValueError('lead changed')
    if not name:
        if len(ids)!=1:
            raise ValueError('extra target')
        return
    pairs=members(req)
    if len(ids)!=len(pairs) or ids!={v for k,v in pairs} or len({k for k,v in pairs})!=len(ids):
        raise ValueError('members')
    if name in ('range_batch','paired_batch'):
        index='table' if name=='paired_batch' else 'business_day'
        if any(b['members'][t[index]]['ledger']!=t['ledger_id'] or
               b['members'][t[index]]['reported']!=t['baseline_reported'] for t in rows):
            raise ValueError('member change')
    if name=='paired_batch':
        if len(tables)!=len(ids) or len(days)!=1:
            raise ValueError('paired')
        return
    first,last=period(b['start'],'day'),period(b['end'],'day')
    if (len(days)!=len(ids) or not 0<=(last-first).days<90
            or min(days)<b['start'] or max(days)>b['end'] or last>today):
        raise ValueError('range')
    if name=='d_batch' and b['route']!=s['job_code']:
        raise ValueError('route')
    if name=='range_batch' and (last-first).days+1!=len(days):
        raise ValueError('nonconsecutive')


def exception(req):
    if req.get('temu_owner'):
        return 'Temu 需要同会话官方登录核验与原单审批，保留原审批入口'
    old=req.get('previous') or {}
    last=old.get('result') or {}
    if any(old.get(k) for k in ('order_checkpoint','confirmed_defect','credential_pause',
            'preflight_repair','repair_rounds','repair_attempts','access_failure','access_final',
            'pending_revision','pending_case','inplace_fix','patch','h_round_final','source_finished')):
        return '历史断点、访问异常或修复只能由原执行端接续'
    if DANGER.search(str(req.get('reason',''))):
        return '涉及未确认的原作业、下载或账号问题，需追查原单'
    if last and (last.get('started') is not False or last.get('status') not in ('wait','blocked')
            or any(last.get(k) for k in ('active_backfill_process','scheduled_export_pending',
               'previous_export_pending','pending_write','deployment_pending','pending_job',
               'delayed_retry','queue_count','queued','run_id','runs'))):
        return '有原执行结果待核实，禁止按新单直接运行'
    return ''


def pack(req):
    data={k:req[k] for k in FIELDS if k in req and req[k] is not None}
    name,b=batch_of(data)
    if name:
        batch={k:b[k] for k in ('start','end','route','rolling','exclusive','attempts','indexed') if k in b}
        batch['members']=b['members']
        if name in ('range_batch','paired_batch'):
            batch['members']={key:{k:m[k] for k in ('id','ledger','reported')} for key,m in b['members'].items()}
        data[name]=batch
    data['targets']=[[r[k] for k in ('ledger_id','business_day','baseline_reported','table')]
                     for r in req['cd_targets']]
    return json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False)


def unpack(data,peer,now):
    if data.get('source')!=peer or set(data)-set(FIELDS)-{'targets'}:
        raise ValueError('packet')
    s=data['scope']
    data['cd_targets']=[dict(s,ledger_id=i,business_day=d,baseline_reported=r,table=t)
                        for i,d,r,t in data.pop('targets')]
    validate(data,now)
    if exception(data) and not data.get('cd_exception'):
        raise ValueError('review required')
    return data


def bind(db,req,now):
    # Temu's official approval is tied to the original start_session client id.
    if (req.get('source') not in SOURCES or req.get('phase')!='execute' or req.get('temu_owner')
            or any(req.get(k) for k in FORBIDDEN)):
        return False
    from routes import ledger_account_id
    pairs=members(req)
    if not pairs:
        targets=[dict(req['scope'],baseline_reported=req['baseline_reported'])]
    else:
        targets=[]
        for gap_id,ledger in pairs:
            row=db.execute("SELECT payload FROM gap WHERE id=? AND ledger=? AND state IN ('assigned','waiting')",
                           (gap_id,ledger)).fetchone()
            if not row:
                return False
            r=json.loads(row[0])
            if (r['id']!=ledger or r['source_type']!=req['source'] or r['state']!='UNKNOWN'
                    or r['period_type']!=req['period_type']):
                return False
            targets.append(dict(ledger_id=ledger,business_day=r['period'],table=r['table_name'],
                       job_code=r['job_code'],account_name=r['account_name'],account_id=ledger_account_id(r),
                       baseline_reported=str(r['reported_at'])))
    additions=dict(cd_direct=VERSION,cd_targets=targets,cd_issued=now)
    why=exception(req)
    if why:
        additions['cd_exception']=why
    packet=dict(req,**additions)
    validate(packet,now)
    if len(pack(packet))>15500:
        return False
    req.update(additions)
    return True
