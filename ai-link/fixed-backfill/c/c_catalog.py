"""C source-side catalogue. Only the local, registered production task supplies commands."""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time

if __name__=='__main__':
    sys.path.insert(0,str(Path(__file__).resolve().parent))
import cd_adapter as old
import cd_guard

HERE = Path(__file__).resolve().parent
STATE = HERE / 'c-native-receipts'
NEW = 'd_root_project_new_brand_db'
FIN = 'd_root_project_mid_db_financialanalysis'
MARKETING = 'd_root_project_marketing_db'
ECOM = 'd_root_project_mid_db_ecommerce_development'
AD = 'd_root_project_mid_db_advertisingplanning'
BRAND = 'd_root_project_mid_db_brandcreativity'
DEST = {'newbrand': NEW, 'ecommerce': ECOM, 'brandcreative': BRAND}
PROMO = {'pdd_product_promotion_daily_data': 'promotion',
         'pdd_star_shop_promotion_daily_data': 'star_shop_promotion',
         'pdd_goods_managed_promotion_daily_data': 'goods_managed_promotion'}
JD = {'jd_trade_summary_daily': ('jd_trade_summary',),
      'jd_traffic_source_daily': ('jd_traffic_source',),
      'jd_promotion_daily': ('jd_promotion',)}
JDF = 'jd_financialanalysis'
ORDERS = 'pdd_orders_refresh'
WX = 'weixin-spend'
ALI = 'alimama_reports'
ROUTES = {
    'pdd_promotion': tuple(PROMO),
    'pdd_review': ('pdd_shop_review_daily_data',),
    'pdd_daily': ('pdd_shop_transaction_daily_data', 'pdd_shop_live_daily_data', 'pdd_shop_video_daily_data'),
    ORDERS: ('pdd_sales_order_detail',),
    ALI: ('alimama_universal_campaign_data',),
    JDF: ('jd_promotion_account_section_daily_data',),
    WX: ('wechat_shop_product_managed_daily_data', 'wechat_shop_live_ad_daily_data'),
    **JD,
}
NOT_DAILY = ('pdd_orders', 'pdd_promotion_hourly', 'weixin_managed', 'weixin_orders',
             'tmall_orders', 'tmall_aftersales', 'douyin_orders', 'douyin_aftersales',
             'kuaishou_orders', 'kuaishou_aftersales', 'middle_layer_calculation',
             'jd_trade_summary_hourly', 'jd_promotion_hourly', 'jd_promotion_intraday', 'WIS独立投放')
JD_EXCLUSIONS = frozenset('383724 387423 639616 870137 885112 890434 900941 905067 913975 1023583 '
                          '1171882 1610042 1648604 2041549 2066244 2077253 2347772 2421598 2468400 '
                          '3698567 3721533 4764559 99937792502'.split())
SCOPE_REASON = {
    'pdd_promotion': '本店已结束单日单报表或包含三张的原批次',
    'pdd_review': '仅昨日',
    'pdd_daily': '仅昨日同店三表齐备',
    ORDERS: '仅原店完整14天范围，不含断点续单',
    ALI: '指定店铺单日，原导出待下载时只接续原单',
    JDF: '仅单个在用广告主，不处理汇总身份',
    WX: '仅昨日同店两表齐备',
    'jd_trade_summary_daily': '按本机原队列，独立接管或联动刷新未获授权时退出',
    'jd_promotion_daily': '仅已登记的店铺和推广工具',
    'jd_traffic_source_daily': '仅本机已登记的店铺',
}


class ScopeError(ValueError):
    """An exception before any production attempt; hand off without guessing."""


def require(ok, message):
    if not ok:
        raise ScopeError(message)


def entry(task):
    if task in JD:
        return 'rpa_c_jd_adapter.run'
    if task == WX:
        return 'backfill_weixin_spend.py'
    return 'collector_center.executor.execute_task'


def inventory():
    return dict(routes=[dict(job_code=task, table=table, mode='direct',
                             reason=SCOPE_REASON[task], entry=entry(task))
                        for task, tables in ROUTES.items() for table in tables],
                outside_daily_ledger=list(NOT_DAILY))


def digest(text, length=20):
    return hashlib.sha256(text.encode('utf-8')).hexdigest()[:length]


def identity(s):
    job, account = s['job_code'], s['account_id']
    task = job.partition('.')[0]
    require(task in ROUTES and s['table'] in ROUTES[task], '任务与本机表登记不匹配')
    name = s['account_name'] or ''
    require(name and not name.startswith('-') and not re.search(r'[\x00-\x1f]', name),
            '店铺身份未确认')
    if task == WX:
        require(job == WX+'.'+name and type(account) is int and account > 0, '微信店铺与 UID 不匹配')
        return task, name, str(account)
    m = re.fullmatch(r'([^\[\]]{1,150}) \[([a-zA-Z0-9_-]{1,90})\]', name)
    require(m and m[2].lower() not in ('task', 'all', 'unknown'), '汇总身份或缺失账号，须由原单核实')
    shop, alias = m.groups()
    if task == JDF:
        require(alias.isdecimal() and int(alias) > 0 and alias not in JD_EXCLUSIONS
                and account in (None, int(alias)) and job == task+'.'+digest(alias),
                '广告主未确认或已暂停')
    elif task in JD:
        head = task+'.'+alias+'.'+digest(shop,12)
        require(re.fullmatch('jd-[0-9]+',alias) and type(account) is int and account>0
                and (job in [head+'.'+tool for tool in ('全站营销','站外广告','快车')]
                     if task == 'jd_promotion_daily' else job == head), '京东原队列身份或推广工具未登记')
    else:
        require(account is None and job == task+'.'+digest(shop+'|'+alias), '账号与原任务不匹配')
    return task, shop, alias


def parse(req):
    require(req['source']=='rpa_C' and req['phase']=='execute' and req['period_type']=='day'
            and req.get('phase_contract')==3, '仅接收 C 机已授权日回补')
    require(not req.get('cd_exception') and not req.get('previous')
            and not old.DENIED.search(str(req.get('reason',''))), '存在旧作业、下载、账号或修复异常')
    s, rows = req['scope'], req['cd_targets']
    task, shop, key = identity(s)
    require(rows and len(rows)<=14 and any(all(t[k]==v for k,v in s.items()) for t in rows)
            and all(identity(t)==(task,shop,key) and t['job_code']==s['job_code']
                    and t['account_id']==s['account_id'] and t['account_name']==s['account_name']
                    for t in rows) and len({r['ledger_id'] for r in rows})==len(rows),
            '成员与原派单不一致')
    today=datetime.fromtimestamp(time.time(), old.BJ).date()
    days={date.fromisoformat(t['business_day']) for t in rows}
    day=max(days)
    require(day<today and all(t['business_day']==date.fromisoformat(t['business_day']).isoformat()
                              for t in rows), '业务日尚未结束')
    if task in ('pdd_daily', 'pdd_review', WX):
        require(day==today-timedelta(days=1), '原程序仅支持昨日，须按原单核实历史证据')
    tables={r['table'] for r in rows}
    if task == ORDERS:
        b=req.get('range_batch') or {}
        require(len(rows)==14 and days=={day-timedelta(days=n) for n in range(14)}
                and b.get('start')==str(min(days)) and b.get('end')==str(day),
                '订单原程序需完整14天，单日或断点必须沿原单核实')
    else:
        require(len(days)==1 and len(tables)==len(rows)
                and (tables==set(ROUTES[task]) or (task=='pdd_promotion' and len(tables)==1)),
                '未包含原程序会写入的完整配套表，不扩大范围')
        require(bool(req.get('paired_batch'))==(len(rows)>1), '配套表授权不一致')
    return task, shop, key, day


def inspect_target(req):
    try:
        if req.get('phase')=='inspect':
            req=dict(req,phase='execute',phase_contract=3,
                     cd_targets=[dict(req['scope'],baseline_reported=req['baseline_reported'])])
        task,shop,key,day=parse(req)
        return dict(mode='direct', reason=SCOPE_REASON[task], entry=entry(task))
    except ScopeError as exc:
        return dict(mode='agent', reason=str(exc), entry='')
    except (AttributeError, KeyError, ValueError, TypeError, OverflowError):
        return dict(mode='agent', reason='任务标识、目标日期或成员格式异常', entry='')


def handoff(req, message):
    return dict(ref=req.get('ref'), status='needs_agent', reason=message, started=False,
                confirmed_not_started=True, production_unchanged=True)


def envelope(req):
    return dict(ref=req['ref'], **req['scope'], source_type='rpa_C',
                ledger_ids=[r['ledger_id'] for r in req['cd_targets']])


def wait(req, reason):
    return {**envelope(req), **old.wait(req,reason)}


def execute(req):
    if req.get('phase')!='execute':
        return handoff(req,'仅限原单执行阶段')
    mode=inspect_target(req)
    if mode['mode']!='direct':
        return handoff(req,mode['reason'])
    if (os.environ.get('COMPUTERNAME')!=old.HOST or not re.fullmatch('[a-f0-9]{32}',req['ref'])
            or not old.PYTHON.is_file() or not 0<req['task_deadline']-time.time()<=5405):
        return handoff(req,'本机身份、解释器或派单期限不匹配')
    folder=STATE/req['ref']
    try:
        folder.mkdir(parents=True,exist_ok=False)
    except FileExistsError:
        return old.cached(req,folder)
    try:
        with (folder/'request.json').open('x',encoding='utf8') as f:
            json.dump(req,f,ensure_ascii=False,allow_nan=False)
        proc=subprocess.Popen([str(old.PYTHON),'-B','-I','-X','utf8',str(Path(__file__).resolve()),req['ref']],
                              cwd=old.ROOT,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    except OSError:
        return handoff(req,'未建立本机采集进程')
    try:
        proc.wait(timeout=max(0,req['task_deadline']-time.time()))
    except subprocess.TimeoutExpired:
        return old.uncertain(req)
    return old.cached(req,folder)


JD_ROOT=Path(r'D:\repos\newbrand.data.com')
# Use the independent JD interpreter and its own settings reader. Only a yes/no
# answer crosses processes; never print the account roster or login settings.
JD_BOARD_CHECK="""from pathlib import Path
import sys
root=Path.cwd()
sys.path.insert(0,str(root/'src'))
from newbrand_data_collector.config import load_settings
settings=load_settings('development',root=root)
groups=settings.jd_sales_board_groups
print('board' if any(sys.argv[1] in g.account_ids for g in groups) else 'standalone')
"""


def standalone_trade(key):
    require(re.fullmatch(r'jd-[0-9]+',key), '京东账号格式不匹配')
    result=subprocess.run([str(JD_ROOT/'.venv/Scripts/python.exe'),'-I','-B','-X','utf8',
                           '-c',JD_BOARD_CHECK,key],cwd=JD_ROOT,capture_output=True,
                          stdin=subprocess.DEVNULL,timeout=30,
                          creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    return result.returncode==0 and result.stdout.strip()==b'standalone'


def local_target(backend, req, ident):
    """Resolve the job *again* on this host, without including unrelated inventories."""
    from collector_center.availability_repair import Target
    task, shop, key, day = ident
    s=req['scope']
    common=dict(task=task,job=s['job_code'],tables=list(ROUTES[task]),shop=shop)
    if task in JD:
        if task=='jd_trade_summary_daily':
            require(standalone_trade(key), '京东交易会联动看板拆分行或范围未确认，须按原单核实')
        candidates=[item for item in backend.jd('inventory')['targets']
                    if item['job']==s['job_code'] and item['task']==task and item['backend']=='jd'
                    and item['shop']==shop and item['account']==s['account_id']
                    and tuple(item['tables'])==ROUTES[task]]
        require(len(candidates)==1,'独立队列没有唯一匹配的在用店铺和工具')
        target=Target(**candidates[0])
        return target
    if task==WX:
        with backend.connect() as db,db.cursor() as cur:
            cur.execute("""SELECT COUNT(DISTINCT account_id) n,MAX(account_id) uid
                        FROM d_root_project_task_db.data_availability_status WHERE source_type='rpa_C'
                        AND job_code=%s AND account_name=%s""",(s['job_code'],shop))
            row=cur.fetchone()
            require(row and row['n']==1 and row['uid']==s['account_id'],'微信注册账号有变化')
        return Target(**common,account=s['account_id'],backend='weixin')
    if task==JDF:
        candidates=[t for t in backend.inventory() if t.task==task and t.job==s['job_code']
                    and t.backend=='bridge' and t.parameters.get('advertiser_id')==key
                    and t.shop==shop and s['table'] in t.tables]
        require(len(candidates)==1,'未找到唯一有效的广告主目录记录')
        return candidates[0]
    from collector_center.availability_bridge import catalog
    items=[r for r in catalog(task) if r['shop_name']==shop and
           str(r.get('mall_id') or r.get('state_dir_name') or shop)==key]
    require(len(items)==1,'店铺与本机目录不一致')
    root=items[0].get('root_shop_name') or shop
    if task==ORDERS:
        require(root==shop and sum((r.get('root_shop_name') or r['shop_name'])==root
                                   for r in catalog(task))==1,'根店可能刷新其他店铺，改查原单')
    return Target(**common,parameters={'root_shop_name':root},backend='bridge')


def args_for(backend, target, req, day):
    args=list(backend.arguments(target,day))
    if target.task=='pdd_promotion' and len(req['cd_targets'])==1:
        args.extend(['--report',PROMO[req['scope']['table']]])
    return args


def dbs(task, target):
    if task in JD:
        aliases=target.parameters.get('destinations') or ()
        require(isinstance(aliases,(list,tuple)) and aliases and all(a in DEST for a in aliases),
                '京东目标库不明确')
        return tuple(DEST[name] for name in aliases)
    if task==ALI:
        return (NEW,ECOM,AD)
    return (FIN if task==JDF else MARKETING if task==WX else NEW,)


def collect_count(cur, schema, item):
    task,shop,key=identity(item)
    table,day=item['table'],item['business_day']
    require(schema in (NEW, FIN, ECOM, AD, BRAND, MARKETING), '目标库未登记')
    if task==ORDERS:
        where='shop_name=%s AND deal_time>=%s AND deal_time<DATE_ADD(%s,INTERVAL 1 DAY) AND is_deleted=0'
        values=(shop,day,day)
    else:
        field='shop' if task in JD else 'advertiser_id' if task==JDF else 'shop_name'
        where=f'{field}=%s AND stat_date=%s'
        values=(key if task==JDF else shop,day)
    if task=='jd_promotion_daily':
        where+=' AND promotion_tool=%s'
        values+=(item['job_code'].split('.')[-1],)
    extra=',COUNT(spend_amount) valid' if task==WX else ''
    cur.execute(f'SELECT COUNT(*) n{extra} FROM `{schema}`.`{table}` WHERE {where}',values)
    row=cur.fetchone()
    if task==WX:
        require(row['n']==row['valid'], '微信原表有空金额')
    return row['n']


def snapshot(backend, req, target):
    schemas=dbs(target.task,target)
    tables={r['table'] for r in req['cd_targets']}
    counts={}
    with backend.connect() as db,db.cursor() as cur:
        cur.execute('START TRANSACTION READ ONLY')
        cur.execute("""SELECT id FROM d_root_project_task_db.availability_backfill_job
                       WHERE active=1 AND id<>%s AND (table_name IN %s OR (source_type='rpa_C'
                       AND job_code=%s)) LIMIT 1""",(req['ref'],tuple(tables),target.job))
        require(not cur.fetchone(),'另有同表或同账号原作业')
        for t in req['cd_targets']:
            counts[t['ledger_id']]={schema:collect_count(cur,schema,t) for schema in schemas}
        cur.execute("""SELECT id,source_type,job_code,table_name,account_id,account_name,period,
                      period_type,state,rows_count,reported_at,reason
                      FROM d_root_project_task_db.data_availability_status WHERE id IN %s""",(tuple(counts),))
        rows={r['id']:r for r in cur.fetchall()}
    require(rows.keys()==counts.keys(), '原台账不完整')
    return counts,rows


def clear(req, target, counts, rows):
    for t in req['cd_targets']:
        row=rows[t['ledger_id']]
        require(row['state']=='UNKNOWN' and old.bj(t['baseline_reported'])==old.bj(row['reported_at'])
                and not old.DENIED.search(str(row.get('reason') or '')), '原任务或导出状态已变化')
        if target.task!=ORDERS:
            require(not any(counts[t['ledger_id']].values()),'原表已有部分数据，核对原单后再决定补缺')
    return cd_guard.admitted(req)


def verify_counts(counts, task, expected):
    require(type(expected) is int and expected>=0, '计数格式无效')
    if task==ALI:
        matches=[db for db,n in counts.items() if n==expected]
        require(len(matches)==1 and expected>0, '阿里妈妈原表和目标库尚未唯一核实')
        return matches[0]
    require(counts and all(n==expected for n in counts.values()),'原表与来源记录数不一致')
    return next(iter(counts))


def verified_event(target, event, item, rid, counts):
    task,shop,key=identity(item)
    n=event['count']
    if task==ORDERS and event['state']=='READY':
        n=counts[NEW]
        require(n>0, '原订单明细为空')
    require(event['task_id']==task and event['job']==item['job_code']==target.job
            and event['shop']==shop and str(event['account_key'])==key
            and event['run_id']==rid and event['table']==item['table']
            and str(event['period'])==item['business_day']
            and event['state']==('READY' if n else 'EMPTY'), '同批回执不匹配')
    verify_counts(counts, task, n)


def flush(backend, req, target, bridge, rid):
    """Each run has a private history/outbox. Let the official bridge report only its verified scope."""
    from unittest.mock import patch
    pending=lambda sent: [json.loads(r[0]) for r in bridge.local.execute(
                         'SELECT payload FROM outbox WHERE sent=?',(sent,))]
    # Prepare all days first, so that no day can be reported before all validation succeeds.
    with patch.object(bridge,'flush',return_value=0):
        for day in sorted({t['business_day'] for t in req['cd_targets']}):
            bridge.replay_scope(target.task,target.job,day)
    events=pending(0)
    require(len(events)==len(req['cd_targets']), '原采集回执缺失或超出范围')
    counts,_=snapshot(backend,req,target)
    for t in req['cd_targets']:
        matches=[e for e in events if e.get('table')==t['table'] and str(e.get('period'))==t['business_day']]
        require(len(matches)==1,'原表回执不唯一')
        verified_event(target,matches[0],t,rid,counts[t['ledger_id']])
    require(time.time()<req['task_deadline'] and cd_guard.admitted(req),'上报前原单或期限已变化')
    require(bridge.flush()==len(events) and not pending(0) and len(pending(1))==len(events),
            '未收到全部来源回执')


def terminal(req, target, counts, rows, rid, started):
    details=[]
    require(bool(rid),'无批次号')
    for t in req['cd_targets']:
        i=t['ledger_id']
        r=rows[i]
        task,shop,key=identity(t)
        n=r['rows_count']
        schema=verify_counts(counts[i],task,n)
        require(r['id']==i and r['source_type']=='rpa_C' and r['period_type']=='day'
                and r['job_code']==t['job_code'] and r['table_name']==t['table']
                and str(r['period'])==t['business_day'] and r['account_name']==t['account_name']
                and cd_guard.aid(r)==t['account_id'] and r['state']==('READY' if n else 'EMPTY')
                and old.bj(t['baseline_reported'])<old.bj(r['reported_at'])
                and started-10<=old.bj(r['reported_at']).timestamp()<=time.time()+10,
                '台账与本次原表回执不一致')
        if task!=WX:
            prefix='task_id=' if task in JD else 'run_id='
            require(str(r.get('reason') or '').split(';')[0]==prefix+rid,'不是同一批次')
        else:
            require(n==1, '微信未取得有效金额')
        plan=dict(database=schema,table=t['table'],date_column='deal_time' if task==ORDERS else 'stat_date',
                  account_column='shop' if task in JD else 'advertiser_id' if task==JDF else 'shop_name',
                  account_value=key if task==JDF else shop,entry=entry(task),locking='原任务调度与业务锁')
        details.append(dict(ledger_id=i,table=t['table'],business_day=t['business_day'],database=schema,
                            rows_count=n,availability=r['state'],round_finished=True,platform_empty=not n,
                            plan=plan,affected_business_dates=[t['business_day']],
                            evidence=dict(ledger_state=r['state'],rows_after=n,reported_at=str(r['reported_at'])),
                            reason='原表、来源回执与台账已核实'))
    lead=next(x for x in details if x['ledger_id']==req['scope']['ledger_id'])
    result={**envelope(req),**lead}
    result.update(started=True,terminal=True,activity='backfill',run_id=rid,code_changes=0,
                  repair_used=False,quiescent=True,full_scope_verified=True,
                  status='completed' if any(x['rows_count'] for x in details) else 'empty')
    if req.get('paired_batch'):
        result['table_results']={x['table']:x for x in details}
    if req.get('range_batch'):
        result['daily']={x['business_day']:x for x in details}
        result['affected_business_dates']=sorted(result['daily'])
    return result


def failed(req, rid, message):
    result={**envelope(req), 'status':'failed','started':True,'terminal':True,
            'run_id':str(rid),'round_finished':False,'activity':'backfill',
            'reason':message,'repair_used':False,'code_changes':0}
    for key,index,group in [('paired_batch','table','table_results'),('range_batch','business_day','daily')]:
        if req.get(key):
            result[group]={t[index]:dict(ledger_id=t['ledger_id'],reason=message,round_finished=False,
                                         availability='UNKNOWN') for t in req['cd_targets']}
    return result


def bridge_run(req, backend, target, day, folder, bridge):
    from unittest.mock import patch
    from collector_center.executor import execute_task
    task=target.task
    args=args_for(backend,target,req,day)
    logs=folder/'logs'
    logs.mkdir()
    def deployed(task_id,argv):
        require(task_id==task and list(argv)==args_for(backend,target,req,day),'调用范围有变化')
        return [str(old.EXE),'worker',task,*args]
    with patch('collector_center.history.data_dir',return_value=folder), \
         patch('collector_center.executor.logs_dir',return_value=logs):
        if task==JDF:
            # This is the versioned project worker, not the frozen desktop collector.
            result=execute_task(task,args)
        else:
            with patch('collector_center.executor._worker_command',side_effect=deployed):
                result=execute_task(task,args)
    if (result.get('status')=='failed' and str(result.get('error','')).startswith('资源正在被其他任务使用: ')
            and not result.get('run_id')):
        return wait(req,'原任务锁已占用，未启动')
    rid=result.get('run_id')
    require(isinstance(rid,str) and rid,'缺少正式批次')
    with closing(sqlite3.connect((folder/'collector.sqlite').as_uri()+'?mode=ro',uri=True)) as history:
        history.row_factory=sqlite3.Row
        run=history.execute('SELECT * FROM task_runs WHERE run_id=? AND task_id=?',(rid,task)).fetchone()
        require(run and run['finished_at'] and run['status']==result.get('status'),
                '原任务未结束或回执不一致')
        if run['status']=='failed' and run['exit_code'] not in (None,0):
            # Keep in-flight protection for pending platform exports or missing terminal evidence.
            return old.uncertain(req)
        require(run['status']=='success' and run['exit_code']==0,'原任务不完整')
    flush(backend,req,target,bridge,rid)
    return rid


def queue_run(req,backend,target,ident,folder,started):
    task,shop,key,day=ident
    reply=backend.run(target,day,req['i_owner']['ordinary'])
    status=reply.get('status','')
    if status.startswith('SKIPPED_'):
        if reply.get('pid') or reply.get('task_id'):
            return old.uncertain(req)
        return wait(req,'原定时任务或业务锁占用，执行器拒绝启动')
    if task==WX:
        log=Path(reply['log_path']).resolve()
        require(log.parent==backend.directory.resolve() and log.is_file()
                and log.stat().st_mtime>=started-10 and log.stat().st_size>0
                and reply['business_day']==str(day)
                and reply['command'][-3:]==['--daily','--shop',shop], '微信采集日志不匹配')
        require(reply.get('exit_code')==0 and status=='success', '微信进程未返回完整结果')
        # The official script has no global job id. The private log is unique per invocation.
        rid='wx-'+req['ref']+'-'+hashlib.sha256(log.read_bytes()).hexdigest()[:12]
        return rid
    rid=str(reply['task_id'])
    require(rid.isdecimal() and int(rid)>0, '无京东队列作业号')
    with backend.connect() as db,db.cursor() as cur:
        cur.execute("""SELECT id,task_type,stat_date,shop,account_id,status,task_metadata,finished_at
                    FROM d_root_project_new_brand_db.collector_task WHERE id=%s""",(rid,))
        row=cur.fetchone()
    require(row and row['task_type']==task and str(row['stat_date'])==str(day)
            and row['shop']==shop and row['account_id']==key and row['status']==status
            and row['finished_at'] and old.bj(row['finished_at']).timestamp()>=started-10,
            '京东实际作业不匹配')
    if status=='failed':
        return failed(req,rid,'京东原队列已明确失败，查原任务错误后再处理')
    require(status=='succeeded','京东原队列未成功结束')
    meta=json.loads(row['task_metadata'])
    require(set(meta['destinations'])==set(target.parameters['destinations']),
            '京东任务实际目标库不匹配')
    if task=='jd_promotion_daily':
        require(meta['promotion_tool']==target.job.split('.')[-1],'推广工具不匹配')
    if 'record_count' in meta:
        counts,_=snapshot(backend,req,target)
        verify_counts(counts[req['scope']['ledger_id']],task,meta['record_count'])
    return rid


def worker(req,folder):
    from collector_center.rpa_c_repair_v3 import MachineBackendV3
    from collector_center.availability_bridge import Bridge
    ident=parse(req)
    task,shop,key,day=ident
    backend=MachineBackendV3(day,folder/'guard')
    if not cd_guard.admitted(req):
        return handoff(req,'未确认原请求和台账预留')
    target=local_target(backend,req,ident)
    # No changes to protected production files are allowed between resolution and launch.
    backend.check_protected(create=True)
    bridge=None
    if target.backend=='bridge':
        require(task==JDF or old.EXE.is_file(), '本机采集器不可用')
        bridge=Bridge(folder)
        bridge.export_root=(old.ROOT if task==JDF else old.PROD)/'data'
    try:
        reason=backend.guard(target,day)
        if reason:
            if reason in ('SKIPPED_RUNNING','SKIPPED_SHARED_SCHEDULE_WINDOW','SKIPPED_SCHEDULE_WINDOW',
                          'SKIPPED_UNVERIFIED_LOCK'):
                return wait(req,'原定时任务、档案或业务锁占用，未启动')
            return handoff(req,'原执行器未通过业务范围或计划保护检查')
        if task.startswith('pdd_') and old.busy():
            return wait(req,'拼多多业务锁或原进程仍在使用，未启动')
        backend.check_protected()
        if not clear(req,target,*snapshot(backend,req,target)):
            return handoff(req,'台账状态或原单预留已变化')
        require(parse(req)==ident and time.time()<req['task_deadline'],'任务有效期已变化')
        started=time.time()
        with (folder/'started').open('x',encoding='utf8') as f:
            json.dump(dict(ref=req['ref'],at=started,task=task),f)
        if bridge is not None:
            result=bridge_run(req,backend,target,day,folder,bridge)
        else:
            result=queue_run(req,backend,target,ident,folder,started)
        if isinstance(result,dict):
            return result
        require(time.time()<req['task_deadline'],'原单需要后续核实')
        counts,rows=snapshot(backend,req,target)
        return terminal(req,target,counts,rows,result,started)
    finally:
        if bridge is not None:
            bridge.local.close()


def main(ref):
    if (not re.fullmatch('[a-f0-9]{32}',ref) or os.environ.get('COMPUTERNAME')!=old.HOST
            or Path(sys.executable).resolve()!=old.PYTHON.resolve()):
        return
    folder=STATE/ref
    req=json.loads((folder/'request.json').read_text(encoding='utf8'))
    if req.get('ref')!=ref:
        return
    (folder/'claimed').touch(exist_ok=False)
    root=old.ROOT if req['scope']['job_code'].partition('.')[0]==JDF else old.PROD
    os.environ.update(ENV='prod',D_COLLECTOR_DATA_DIR=str(root/'data'),D_COLLECTOR_CONFIG_DIR=str(root/'config'))
    sys.path.insert(1,str(old.ROOT))
    try:
        reply=worker(req,folder)
    except Exception as exc:
        reason=str(exc) if isinstance(exc,ScopeError) else '本机入口检查失败 '+type(exc).__name__
        if (folder/'started').exists():
            reply=old.uncertain(req)
            reply['reason']=reason+'，仅查询原请求'
        else:
            reply=handoff(req,reason)
    old.write_result(folder,reply)


if __name__=='__main__' and len(sys.argv)==2:
    main(sys.argv[1])
