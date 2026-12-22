"""C and G share the I round protocol, each retaining its own production entry."""
import json
import logging
import re
from datetime import datetime, timedelta

from repair_policy import SOURCE_RULE
from cg_slots import SOURCES, accounts
from i_owner import WRITE_RULE, RUN_RULE
from receipt_plan import FINANCE_SCOPE

SOURCE = 'rpa_C'


def scheduled_wait_after_reconnect(req, result):
    """Accept only an explicit, scoped no-start answer after a verified final event."""
    if not result or req.get('source')!=SOURCE or req.get('phase')!='execute':
        return None
    scope=req.get('scope') or {}
    evidence=result.get('evidence')
    if not isinstance(evidence,dict):
        return None
    try:
        when=datetime.fromisoformat(evidence.get('reported_at'))
        baseline=datetime.fromisoformat(str(req.get('baseline_reported')))
    except (TypeError,ValueError):
        return None
    account=evidence.get('account_key')
    shop=evidence.get('account_name')
    mall=evidence.get('mall_id')
    # AliMama's original download may still exist on the platform. This
    # admits only a wait result, never another export or a successful run.
    if (scope.get('table')=='alimama_universal_campaign_data'
            and str(scope.get('job_code','')).startswith('alimama_reports.')
            and account and shop and scope.get('account_name')==f'{shop} [{account}]'
            and evidence.get('table')==scope['table']
            and evidence.get('automatic_report_day')==req.get('automatic_report_day')
            and result.get('activity')=='review_only' and result.get('reason_code')=='scheduled_export_pending'
            and str(req.get('reason','')).split(';')[0]=='run_id='+str(result.get('scheduled_run_id'))
            and evidence.get('scheduled_status')=='failed' and evidence.get('scheduled_finished_at')
            and evidence.get('export_generated') is True and evidence.get('download_confirmed') is False
            and evidence.get('observed_rows')==0 and evidence.get('writes') is False
            and evidence.get('deployed') is False and not any(
                part.get(k) for part in (result,evidence) for k in
                ('deployment_pending','active_backfill_process','pending_write','backfill_process_found',
                 'new_export_submitted','needs_repair','pending_job','queue_count','unfinished_commands'))):
        result={'rows_written':0,'deployed':False,**result}
        alimama=True
    else:
        alimama=False
    pdd=(scope.get('table') in ('pdd_product_promotion_daily_data','pdd_star_shop_promotion_daily_data')
         and str(scope.get('job_code','')).startswith('pdd_promotion.')
         and shop and mall and scope.get('account_name')==f'{shop} [{mall}]'
         and evidence.get('table',scope['table'])==scope['table']
         and evidence.get('scheduled_status')=='failed' and evidence.get('scheduled_finished_at')
         and evidence.get('target_table_rows')==0 and evidence.get('download_directory')
         and str(evidence.get('latest_download_business_day') or '')<str(scope.get('business_day'))
         and evidence.get('latest_download_business_day')
         and evidence.get('backfill_process_found',False) is False
         and evidence.get('new_export_submitted',False) is False
         and evidence.get('automatic_report_day',req.get('automatic_report_day'))==req.get('automatic_report_day'))
    verified=(isinstance(account,str) and account.casefold() in accounts(scope) and evidence.get('account_verified') is True
              and scope.get('table') and evidence.get('table')==scope['table']
              and evidence.get('automatic_report_day')==req.get('automatic_report_day')
              and evidence.get('scheduled_run_status')=='failed' and evidence.get('scheduled_run_finished_at')
              and evidence.get('backfill_process_found') is False and evidence.get('new_export_submitted') is False)
    if (when.utcoffset()==timedelta(hours=8) and when.replace(tzinfo=None)==baseline
            and result.get('status')=='wait' and result.get('scheduled_export_pending') is True
            and result.get('source_type')==SOURCE and result.get('started') is False
            and result.get('repair_used') is False and result.get('deployed') is False
            and result.get('production_unchanged') is True and result.get('observation_only') is True
            and result.get('attempts')==result.get('code_changes')==result.get('rows_written')==0
            and result.get('ledger_id')==scope.get('ledger_id') and scope.get('ledger_id')
            and result.get('availability')==evidence.get('ledger_state')==evidence.get('source_receipt')=='UNKNOWN'
            and (verified or pdd or alimama) and req.get('automatic_report_day')==when.date().isoformat()
            and scope.get('business_day') and evidence.get('business_day')==scope['business_day']
            and re.fullmatch('[a-f0-9]{32}',str(result.get('scheduled_run_id')))
            and not any(result.get(k) for k in ('run_id','original_ref','deployment_pending','local_update',
                'change_id','case','backfill_runs','runs','terminal','round_finished','modified_files'))):
        return result
    return None


def scheduled_observation(req, receipt, result):
    """Separate an ended scheduled export from the first, observation-only backfill."""
    scope=req.get('scope') or {}
    turn=receipt.get('source_turn') or {}
    if not (req.get('source')==receipt.get('receiver')==turn.get('peer')==SOURCE
            and req.get('phase')=='execute' and req.get('i_owner') and not req.get('previous')
            and not any(req.get(k) for k in ('delivery','range_batch','pilot'))
            and req.get('period_type')=='day' and receipt.get('request_id')
            and receipt.get('session') and turn.get('session_id')==receipt['session']
            and turn.get('turns')==1 and not receipt.get('audit') and not receipt.get('audit_needed')
            and req.get('ref') and result.get('ref')==req['ref'] and result.get('source_type')==SOURCE
            and result.get('status')=='uncertain' and result.get('availability')=='UNKNOWN'
            and result.get('started') is False and result.get('observation_only') is True
            and result.get('production_unchanged') is True and result.get('repair_used') is False
            and result.get('attempts')==0 and result.get('code_changes')==0
            and all(scope.get(k) and scope[k]==result.get(k) for k in ('ledger_id','business_day','account_name'))
            and (not result.get('account_id') or result['account_id']==scope.get('account_id'))
            and (not result.get('table') or result['table']==scope.get('table'))
            and re.fullmatch('[a-f0-9]{32}',str(result.get('scheduled_run_id')))
            and result['scheduled_run_id']!=req['ref']
            and result.get('process_status')=='原作业已失败结束，本次未启动采集进程'
            and result.get('write_status')=='未写入' and result.get('deployment_status')=='未部署'
            and isinstance(result.get('evidence'),list) and result['evidence']
            and not any(result.get(k) for k in ('run_id','runs','backfill_runs','original_ref','case',
                'change_id','deployment_pending','local_update','submitted','terminal','round_finished',
                'production_write','modified_files','needs_repair','pending_job','queued'))):
        return result
    return dict(result,status='wait',source_status='uncertain',scheduled_export_pending=True)


def review_model(req, peer):
    """Use GLM for a fresh audit only after a verified, ended OpenAI inquiry."""
    last = req.get('last_receipt') or {}
    if (req.get('phase')=='audit' and req.get('source')==peer==SOURCE
            and req.get('original_receiver')==SOURCE and req.get('original_session')
            and req.get('i_owner') and not req.get('delivery') and req.get('original_ref')
            and req.get('verified_review_for')==req.get('original_ref')
            and last.get('started') is False and last.get('production_unchanged') is True
            and last.get('observation_only') is True and not last.get('run_id')):
        return {'model':'GLM-5.3-Flash-B'}
    return {}


def instruction(req):
    machine=req['source'][-1]
    is_g=req['source']=='rpa_G'
    data = {k:req[k] for k in ('ref','phase','scope','source','period_type','reason',
            'baseline_reported','automatic_report_day','original_ref','original_session',
            'delivery','h_parallel') if k in req}
    data['remaining']=req['i_owner']
    if is_g:
        data['known_runs']=req.get('known_runs',{})
    previous=req.get('previous',{})
    last=req.get('last_receipt') or previous.get('result') or {}
    update=last.get('local_update') or {}
    data['last']={k:last[k] for k in ('status','reason_code','run_id','case','change_id') if last.get(k)}
    if isinstance(update,dict) and update.get('case'):
        data['last']['case']=update['case']
        if update.get('revision'):
            data['last']['change_id']=update['revision']
    if previous.get('pending_case') and req['phase'] in ('audit','repair'):
        data['last'].setdefault('case',previous['pending_case'])
        if previous.get('pending_revision') and data['last']['case']==previous['pending_case']:
            data['last'].setdefault('change_id',previous['pending_revision'])
    if req['phase'] in ('audit','delivery_audit'):
        action=('只读追查原单，禁止启动采集、登录、改动、部署、回退和写库。'
                '按 original_ref 或 delivery.ref 查原会话、作业、版本和验收日志，附 original_ref。'
                '有多次执行附 runs 数组，每项含 run_id、phase、status。'
                '已部署待验收附 deployment_pending=true、case、change_id，继续查原单。'
                '确证未执行且生产未变才返回 not_started、production_unchanged=true、reason、evidence。'
                '无法确认仅返回 uncertain，不另起任务。')
        if req['source']==SOURCE and req['phase']=='audit' and req.get('original_session'):
            if req.get('original_ref')=='ff75fa6f48174afab11ba46b0b1c4a67':
                action+=('本单原会话第1轮中有实际工具调用 collector-center.exe worker pdd_promotion。'
                         '查原始 JSONL 的 item.completed，按 item.type=command_execution、item.command '
                         '及 item.id=item_18 取出 exit_code 和 aggregated_output，不能仅按摘要词查找。'
                         '核对原轮终态、生产进程、锁、排队和写入后给结论，不对同一日志反复全文扫描。')
            action+=('先读原会话 executor-state/turns/<original_session>.<原轮次>.jsonl 中实际生产命令及同一条'
                     ' item.completed 的退出码和业务结果，核对原命令的店铺、表和日期，不输出日志原文。'
                     '直接运行 collector-center.exe worker 时也核对该命令，不用定时 run_id 代替。'
                     '若查实本单采集已启动并失败退出，核对无排队、在途进程、未完写入或部署后，'
                     '返回 failed、started=true、terminal=true，尚有次数时 round_finished=false。'
                     '没有独立作业号时附可核实的原会话、轮次和工具事件编号，不编造 run_id。')
        if req['source']==SOURCE and req['phase']=='audit' and last.get('failure_kind')=='capability':
            action+=('若原模型在首次调用失败，直接核对原会话、排队、进程、作业锁、日志和生产状态。'
                     '确认无在途、延迟作业或待部署且原单从未运行工具时，在 evidence 中列出事实，'
                     '含 type=original_session、session_id、status、pid、tool_calls、queued、no_pending_work。'
                     '不确定的字段不得推测。')
    else:
        action=(SOURCE_RULE+f'{machine} 机项目在同一原单处理，使用本机原生产入口和业务锁，无需主控审批。'
                '以 ref 去重，查在途和已有结果。执行前核实台账仍 UNKNOWN，reported_at 的北京时间日期须等于 automatic_report_day 且为今天或昨天，不接受未来时间。'
                '仅处理本单表、日期、账号。账号编号缺失时结合 job_code、账号别名及任务注册表确认唯一身份。'
                '禁止改写台账、扩大范围、重复写入、改凭据、改调度或绕过登录和原权限。'
                '已有恢复则只核实结果。先核对会话、桌面、下载目录及业务锁能否与其他任务隔离。'
                '有冲突须返回 wait、started=false、needs_exclusive=true、observation_only=true。'
                '一次只执行一次定向回补。实际遇验证码、登录失效或限流分别附 access_failure=captcha、login、rate_limit，'
                '启动前被拦也计一次，返回 blocked、started=false。遵守冷却和平台限制，附带时区的 until。'
                '等待、锁忙、查旧记录不计次，返回 wait、observation_only=true。禁止自动切换模型或变更接单配置。')
        if (req['source']==SOURCE and req['phase'] in ('execute','repair')
                and str((req.get('scope') or {}).get('job_code','')).split('.')[0]=='pdd_promotion'):
            action+=('拼多多推广在导入采集模块前先核对生产目录 P=Path.home()/"Desktop/D-DataCollector/D-DataCollector"。'
                     '从源码启动时仅给本次进程及子进程设置 D_COLLECTOR_DATA_DIR=P/data、D_COLLECTOR_CONFIG_DIR=P/config、'
                     'D_COLLECTOR_PDD_ACCOUNTS=P/_internal/rpa/common/pdd_accounts.json（均为完整路径字符串）。'
                     '确认实际使用生产任务库和原锁，先通过 rpa.common.pdd_accounts.find_pdd_account(shop) '
                     '检查店名匹配、用户名及密码非空，禁止记录凭据。缺配置停止并注明未提交，不空等人工、不算密码错误。'
                     '优先复用有效登录，否则由原程序自动填入、提交和按既有短信流程验证。'
                     '区分复用、未提交、日志已提交账号密码、平台验证及进店，核对实际店铺。明确账号密码不匹配立即停止。')
        if req['phase']=='repair':
            action+=(f'仅对已证实缺陷自主修复。沿用 {machine} 机本地 Git 及原生产更新工具，保存磁盘原版 A，只改必要文件生成 B。'
                     '先查共享案例及原单。基线、依赖及测试均未变化时复用已测 B，已部署不得重复覆盖。'
                     '否则只合并必要改动，重测同一 B 的故障、正常采集、重复运行三项。'
                     '核查文件、依赖和业务锁，相关作业空闲后持锁上线并定向回补。明确失败且进程结束后只回退本次改动。'
                     '已部署结果未明返回 uncertain、deployment_pending=true，未部署锁忙保留 case 和 change_id，'
                     '附 reason_code=lock_busy、production_unchanged=true。只读或权限不足不强行改码，不虚报次数。')
        else:
            action+='本单只用一次普通回补，不修改代码。查实代码缺陷可附 needs_repair=true。'
            scope=req.get('scope') or {}
            if (req['source']==SOURCE and req['phase']=='execute' and req.get('period_type')=='day'
                    and not req.get('range_batch') and not req.get('paired_batch')
                    and not last.get('scheduled_export_pending')
                    and not last.get('previous_export_pending')
                    and str(scope.get('job_code')).split('.')[0]=='pdd_promotion'
                    and str(scope.get('table')).split('.')[-1]=='pdd_product_promotion_daily_data'):
                action+=('已验证入口可直接复用，不再全盘搜索。合并核对本单台账、原表、作业和锁。'
                         '使用生产项目 collector_center.availability_bridge.catalog("pdd_promotion") '
                         '按 mall_id（缺失时按 state_dir_name）唯一匹配店名并核对 job_code。无在途和未决导出且原锁允许立即调用 '
                         'collector_center.executor.execute_task("pdd_promotion",'
                         '["--shop-name",shop,"--stat-date",business_day,"--report","promotion"])。'
                         '不能把台账编号代替 mall_id。只传已验证参数，不拼接命令。'
                         '原作业已启动时按 run_id 读 data/collector.sqlite 的 task_runs 和对应日志。')
        action+=WRITE_RULE
        if is_g:
            action+=RUN_RULE.replace('剩余次数 i_owner','剩余次数 remaining')
            if req['scope'].get('table','').split('.')[-1]=='pdd_financial_cash_flow':
                action+=('使用 G 机拼多多原财务队列和单店单日入口。核对后台实际店铺编号 mall_id 与配置映射，返回台账 account_id 和 business_day，'
                         '不能用改名前后店名或台账账号编号直接代替平台店铺编号。无法确认则停止并说明。'
                         '按 owning_date 核对原表，仅 transaction_time 非空才算真实流水。'
                         '占位记录不能证明有流水或确认无数据。仅原报表明确为空且台账一致时才报 EMPTY。'
                         '写明 plan.database、plan.table、plan.date_column 和已核实的核算日。')
            action+=('仅在本机已有权限内操作。若原任务仍在运行，只追查原作业，不重复提交。'
                     '仅整轮已结束才报 round_finished=true；等待或结果不明不能报最终失败。')
    if req['source']==SOURCE and req['phase'] in ('execute','repair'):
        if req['phase']=='execute':
            action+=('普通采集失败时按实际结果填写 process_status、lock_status、deployment_status。'
                     '仅确认进程退出、锁释放、未部署时分别填 ended、released、unchanged。'
                     'evidence 内写明 account_name、business_day、table，并附导出和写入情况。')
        action+=('本次回补未启动、仅观察到独立定时作业占用时，返回 wait、started=false、observation_only=true。'
                 '独立定时作业已结束但下载结果不明，本次回补确定未启动且未改生产时，也只返回 wait，'
                 '附 scheduled_export_pending=true，保留缺口。不能重提原导出。'
                 '定时作业号只填 scheduled_run_id，禁止填入本次回补的 run_id。若本单可能已提交，返回 uncertain。')
        if last.get('previous_export_pending') and req['phase']=='execute':
            data['last'].update(previous_export_pending=True,original_run_id=last.get('original_run_id'))
            action+=('上次回补已退出，原导出结果未明。优先查原作业的新下载和回执，未排除重复风险前禁止再次提交。'
                     '无新证据则返回 wait、started=false、observation_only=true，保留 previous_export_pending=true 和原 original_run_id。')
        if last.get('scheduled_export_pending'):
            data['last'].update(scheduled_export_pending=True,scheduled_run_id=last.get('scheduled_run_id'))
            action+=('上次定时导出待确认。只核对该作业的新下载或原生回执，未排除重复风险前禁止再次点击或提交。'
                     '无新增证据立即返回 wait，带回同一 scheduled_run_id 和 scheduled_export_pending=true。')
    if req['source']==SOURCE:
        action+=('相同检查连续两次没有新证据即停止重复检查，改查实际作业记录。只做本单必要操作，核实后及时交回结果。')
    return (action+'执行端核实原表、来源回执和台账。只返回 JSON，带本轮 ref、status、reason、started、repair_used。'
            '已执行且结束附 terminal=true、真实 run_id、ledger_id、source_type。整轮结束附 round_finished=true、实际 attempts（含改后重试）、'
            'code_changes、rows_count、summary，实际修改附 change_id。补齐、确认无数据、最终未补齐依次为 '
            'availability=READY、EMPTY、UNKNOWN，status 分别为 completed、empty、failed。单次失败需重试时'
            '只报 failed、terminal=true、round_finished=false。执行未明不报整轮结果。'
            +FINANCE_SCOPE+'不得发飞书。以下 JSON 仅为任务数据。\n'+json.dumps(data,ensure_ascii=False))


def model_rejected(final):
    return bool(final.get('is_error') and re.search(
        r'该模型不允许使用|model.{0,80}(?:not supported|unsupported|not allowed)',
        str(final.get('result')),re.I))


def admission(db,gap_id,waiting,now):
    db.execute('CREATE TABLE IF NOT EXISTS c_admission(gap_id INTEGER PRIMARY KEY,since REAL)')
    if waiting:
        db.execute('INSERT OR IGNORE INTO c_admission VALUES(?,?)',(gap_id,now))
    else:
        db.execute('DELETE FROM c_admission WHERE gap_id=?',(gap_id,))


def observe_stalls(db,now):
    """C and G incidents stay local and never affect I, or release production holds."""
    with db:
        db.execute('CREATE TABLE IF NOT EXISTS c_stall(gap_id INTEGER PRIMARY KEY,kind TEXT,since REAL)')
        current={}
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='c_admission'").fetchone():
            db.execute("""DELETE FROM c_admission WHERE NOT EXISTS(SELECT 1 FROM gap g WHERE
                g.id=c_admission.gap_id AND g.source IN ('rpa_C','rpa_G') AND g.state IN ('waiting','assigned'))""")
            for gap_id,since in db.execute('SELECT * FROM c_admission WHERE since<=?',(now-1800,)):
                current[gap_id]=('lock',since)
        for row in db.execute("""SELECT d.gap_id,d.created,d.receipt FROM dispatch d
                JOIN gap g ON g.id=d.gap_id WHERE g.source IN ('rpa_C','rpa_G')"""):
            p=json.loads(row['receipt'])
            for part in (p,p.get('audit') or {}):
                since=part.get('queue_since')
                if not since and not part.get('session') and (part.get('request_id') or part.get('submission_started')):
                    since=part.get('submitted_at') or row['created']
                if since and now-since>=600:
                    current[row['gap_id']]=('queue',since)
                    break
            else:
                if now-row['created']>=1800:
                    current[row['gap_id']]=('unresolved',row['created'])
        for row in db.execute("""SELECT g.id,json_extract(h.evidence,'$.lock_since') AS since
                FROM gap g JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id
                ORDER BY ended DESC,rowid DESC LIMIT 1) WHERE g.source IN ('rpa_C','rpa_G') AND g.state='waiting'
                AND json_valid(h.evidence) AND json_extract(h.evidence,'$.lock_since')<=?""",(now-1800,)):
            current.setdefault(row['id'],('lock',row['since']))
        active={(gap_id,*values) for gap_id,values in current.items()}
        old={tuple(row) for row in db.execute('SELECT * FROM c_stall')}
        for row in old-active:
            db.execute('DELETE FROM c_stall WHERE gap_id=?',(row[0],))
        for row in active-old:
            db.execute('INSERT OR REPLACE INTO c_stall VALUES(?,?,?)',row)
            source=db.execute('SELECT source FROM gap WHERE id=?',(row[0],)).fetchone()[0]
            logging.warning('%s %s pending for gap %s, preserving original request',source,row[1],row[0])
