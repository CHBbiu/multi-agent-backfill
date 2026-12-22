"""Two consecutive no-start window yields. The D finance trial is the sole enabled scope."""
import json
from datetime import datetime
import task_budget
from repair_policy import repair_deferred

TARGETS={'481568':'2026-12-15','496683':'2026-12-16','511687':'2026-12-17'}
JOB='voyage:tiktok_vn_finance_transactions'
TABLE='ttvn_wis_tiktok_finance_transaction_order_detail_record'
CANDIDATE='768654f3006e10c32a2aa456aac6367595c6fa5fbed0826f0e8da22ebd7912ea'
DEPLOYED='2380d48e04aff9e43ff5ec71180273aa3e300d6b4bda37e3d180c482ab5a535b'
FOLDER='var/finance_repair_e30bdf10245747b397fb15d8041653f2'
YIELDS={'insufficient_schedule_window','scheduled_window_insufficient','scheduled_resource_conflict',
        'safe_lock_window_unconfirmed','scheduled_desktop_conflict'}


def yielded_twice(db,gid,ref):
    logs=db.execute("""SELECT id,phase,evidence FROM history WHERE gap_id=?
                       ORDER BY ended DESC,rowid DESC LIMIT 2""",(gid,)).fetchall()
    if len(logs)!=2 or logs[0]['id']!=ref:
        return False
    for entry in logs:
        info=json.loads(entry['evidence'])
        r=info.get('result') or {}
        if (entry['phase']!='execute' or r.get('status')!='wait' or r.get('started') is not False
                or r.get('ref')!=entry['id'] or r.get('reason_code') not in YIELDS
                or r.get('run_id') or r.get('runs') or task_budget.in_flight(r)
                or any(info.get(k) for k in ('access_failure','credential_pause','access_final',
                    'confirmed_defect','inplace_fix','repair_rounds','repair_attempts','h_round_final'))):
            return False
    return True


def trial(rows):
    if len(rows)!=3 or {str(g['ledger']):g['period'] for g in rows}!=TARGETS:
        return False
    for g in rows:
        row=json.loads(g['payload'])
        if (g['source']!='rpa_D' or g['tbl']!=TABLE or row.get('job_code')!=JOB or g['attempts']
                or row.get('account_name')!='WIS.VN' or str(row.get('account_id'))!='7495805375576902554'
                or row.get('period_type')!='day' or row.get('state')!='UNKNOWN'
                or repair_deferred(row,{},'repair')):
            return False
    return True


def can_prepare(db,rows,req,answer):
    if (not isinstance(answer,dict) or answer.get('status')!='wait' or not trial(rows)
            or answer.get('reason_code') not in YIELDS|{'timeout_recovery_unconfirmed'}
            or answer.get('ref')!=req['ref'] or answer.get('original_ref')!=req['original_ref']
            or answer.get('source')!='rpa_D' or answer.get('targets')!=TARGETS
            or req['timeout_check']['targets']!=TARGETS or answer.get('started') is not False
            or any(answer.get(k) is not True for k in ('original_ended','no_inflight','permission_ok'))
            or any(answer.get(k) for k in ('run_id','runs','access_failure','external_blocker','failure_kind'))
            or task_budget.in_flight(answer) or not answer.get('evidence')):
        return False
    leader=min(rows,key=lambda g:g['period'])
    return (all(g['original']==req['original_ref'] for g in rows)
            and yielded_twice(db,leader['id'],req['original_ref']))


def required(db,gid):
    row=db.execute("SELECT evidence FROM timeout_queue WHERE gap_id=? AND status='ready'",(gid,)).fetchone()
    return bool(row and row[0] and json.loads(row[0]).get('window_review_only') is True)


def reserved(db):
    return db.execute("""SELECT 1 FROM timeout_queue q JOIN gap g ON q.gap_id=g.id
        WHERE g.source='rpa_D' AND q.status='ready' AND json_extract(q.evidence,'$.window_review_only')=1
        UNION ALL SELECT 1 FROM dispatch WHERE (machine='rpa_D' OR machine GLOB 'rpa_D#*')
        AND (json_extract(receipt,'$.req.window_review')=1
             OR (json_extract(receipt,'$.req.d_exclusive')=1
                 AND json_extract(receipt,'$.req.previous.result.change_id') IN (?,?)))
        LIMIT 1""",(CANDIDATE,DEPLOYED)).fetchone() is not None


def approaching(db,now):
    """Drain only new low-priority D reviews for ten minutes before the trial."""
    rows=db.execute("""SELECT g.*,h.evidence FROM eligible_gap g
        JOIN timeout_queue q ON q.gap_id=g.id
        JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id
                                  ORDER BY ended DESC,rowid DESC LIMIT 1)
        WHERE g.source='rpa_D' AND g.tbl=? AND g.state='waiting' AND q.status='running'
          AND g.due BETWEEN ? AND ? AND q.until_at>? AND g.ledger IN (481568,496683,511687)
        ORDER BY g.period""",(TABLE,now-600,now+600,now)).fetchall()
    return (trial(rows) and
            (json.loads(rows[0]['evidence']).get('result') or {}).get('change_id') in (CANDIDATE,DEPLOYED))


def appointment(answer,ended):
    """Only the verified no-export deployment can replace the observation delay."""
    from unknown_watch import COOLDOWN
    if (answer.get('status')!='blocked' or answer.get('started') is not False
            or answer.get('activity')!='review_only' or answer.get('change_id')!=DEPLOYED
            or answer.get('reason_code')!='scheduled_resource_conflict'
            or answer.get('repair_used') is not True or answer.get('deployed') is not True
            or any(answer.get(k) for k in ('run_id','runs','failure_kind','needs_repair',
                    'external_blocker','access_failure','credential_pause','restore_verified'))
            or answer.get('restore_verified') is False or task_budget.in_flight(answer)):
        return None
    slot=answer.get('next_window')
    if not isinstance(slot,dict) or not slot.get('evidence') or slot.get('required_seconds')!=720:
        return None
    try:
        start,end=(datetime.fromisoformat(slot[k]) for k in ('start','end'))
        if (start.tzinfo and end.tzinfo and answer.get('until')==slot['start']
                and end.timestamp()-start.timestamp()>=720
                and ended+COOLDOWN<=start.timestamp()<ended+1800):
            return start.timestamp()
    except (KeyError,ValueError,TypeError,OSError,OverflowError):
        return None


def restore_appointment(db,now):
    """Resume a saved appointment on upgrade. Never change a timeout or a later hold."""
    with db:
        db.execute('BEGIN IMMEDIATE')
        rows=db.execute("""SELECT g.*,h.id ref,h.evidence,h.ended,t.deadline,q.until_at
            FROM eligible_gap g JOIN timeout_queue q ON q.gap_id=g.id
            JOIN task_clock t ON t.gap_id=g.id
            JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id
                        ORDER BY ended DESC,rowid DESC LIMIT 1)
            WHERE g.source='rpa_D' AND g.tbl=? AND g.state='waiting' AND q.status='running'
              AND g.ledger IN (481568,496683,511687) AND g.due=h.ended+1800 AND g.due>?
            ORDER BY g.period""",(TABLE,now)).fetchall()
        if not trial(rows):
            return False
        lead=rows[0]
        info=json.loads(lead['evidence'])
        result=info.get('result') or {}
        due=appointment(result,lead['ended'])
        if (not due or due<=now or result.get('ref')!=lead['ref'] or info.get('repair_rounds')!=2
                or not info.get('d_exclusive') or info.get('h_round_final')
                or not isinstance(info.get('d_batch'),dict)
                or info['d_batch'].get('members')!={str(g['id']):g['ledger'] for g in rows}
                or any(min(g['deadline'],g['until_at'])<due+720 or g['ended']!=lead['ended']
                       or json.loads(g['evidence']).get('batch_ref')!=lead['ref'] for g in rows)):
            return False
        db.executemany('UPDATE gap SET due=? WHERE id=?',[(due,g['id']) for g in rows])
        return True


def matches_batch(req):
    batch=req.get('d_batch') or {}
    scope=req.get('scope') or {}
    return (req.get('source')=='rpa_D' and req.get('d_exclusive')
            and not req.get('pilot') and not req.get('h_parallel')
            and scope.get('table')==TABLE and scope.get('job_code')==batch.get('route')==JOB
            and str(scope.get('account_id'))=='7495805375576902554' and scope.get('account_name')=='WIS.VN'
            and batch.get('start')=='2026-12-15' and batch.get('end')=='2026-12-17'
            and len(batch.get('members',{}))==3
            and {str(x) for x in batch.get('members',{}).values()}==set(TARGETS))


def execution(req):
    prior=(req.get('previous') or {}).get('result') or {}
    owner=req.get('h_owner') or {}
    return (matches_batch(req) and req.get('phase')=='execute'
            and owner.get('ordinary')==3 and owner.get('repairs')==0 and not owner.get('repair_paused')
            and prior.get('deployed') is True and prior.get('change_id')==DEPLOYED
            and prior.get('started') is False and not task_budget.in_flight(prior))


EXECUTE=(
    '本单复用已通过正式页面核验的中文已结算版本，实际运行一次普通三日回补。两次修复已用完，禁止改码。'
    '上轮未提交导出。本轮不重复离线测试，复核版本、范围、原单、正式身份和实时冲突后直接用原生产入口。'
    '浏览器阶段需720秒，另留清理和入库上报时间。检查实际正在运行的店铺、作业进程、锁及下一次共用时间。'
    '达人订单需查 var/scheduled_recovery/tiktok_creator.json 的 shops、实际子进程和 scheduled_collection_guard.py 的重试逻辑。'
    '区分已过期的记录、真实在途和后续重试，未证实隔离仍让行。定时优先，不强解锁。'
    '短暂冲突可不持锁原地复核到明确结束，时间足够才执行。只运行一次，不改动账号、调度、权限或重复提交。'
    '按原表、作业记录、台账逐日核实并返回真实作业号与各日条数，未启动写清具体冲突和下一时段。')


def continuation(req):
    prev=req.get('previous') or {}
    prior=prev.get('result') or {}
    owner=req.get('h_owner') or {}
    return (matches_batch(req) and req.get('phase')=='repair'
            and owner.get('repairs')==1 and not owner.get('repair_paused')
            and prior.get('started') is False and prior.get('production_unchanged') is True
            and prior.get('deployed') is False and prior.get('change_id')==CANDIDATE
            and prior.get('candidate_directory')==FOLDER+'/candidate')


CONTINUE=(
    '本批独占专项排查续办，主控已确认第7轮候选版本，用户要求真正跑通这三天。沿用此前候选目录 '
    +FOLDER+'/candidate，先复核基线。本单仍须保留登录、业务锁、整批事务和清理保护。'
    '主控已在本机同级 controller_lab 目录用相同 Playwright 1.64.0 和独立测试浏览器验证解决下载保存超时的方法。'
    'guarded_transfer.py 的 SHA256 为 bcc4f08ab5cf66191ab04459fa34c32e5a49b47989c2214ff9cdac7d574c7dd7。'
    '查看 before.log、after.log、cdp.log 和 cdp_lab.py，原保存方式复现超时，候选版正常、慢下载取消确认、重复正常、无迟到文件均通过。'
    '仅作已验证的隔离参考，核查实现与驱动版本，在候选代码内适配，生产不得直接引用实验目录。'
    '导出前先检查驱动能力。保存使用单调时钟剩余预算并留清理时间，超时仅取消本单本文件并确认终态。'
    '无法确认则保留单据追查，不重试、不发布半文件。保留原180秒报表等待和90秒下载事件等待。'
    '将浏览器阶段各步骤纳入统一明确预算，分阶段复核剩余时长，勿以入库操作占用桌面时长。'
    '确认原整批锁保留到上报结束，浏览器操作结束且文件落地、关好本单页面后，正常交还桌面和店铺档案。'
    '耗时的离线表格解析和数据库写入在原业务和写入保护下完成。对缺失档案、慢写入、故障、正常、重复验证。'
    '严格核对档案和店铺身份。测试通过后空闲持原锁部署。用授权的实际页面预检确认是否恢复，勿只等待历史成功记录。'
    '本次可在不持锁时等下一段经核实的足够空档，到点复核，留足整单剩余时间后实际运行一次原定向三日入口，'
    '不改定时、不强杀、不另排后台、不触碰其他店。验证真实入库、原生回执和上报，记录真实作业号、行数与版本。'
    '如果技术上仍不能执行，明确具体原因及验证结论，不能以模拟测试替代。')


def bind(db,req):
    batch=req.get('d_batch') or {}
    members=batch.get('members') or {}
    owner=req.get('h_owner') or {}
    if (req['source']!='rpa_D' or req['phase']!='execute' or req.get('pilot')
            or db.execute("SELECT 1 FROM timeout_probe WHERE source='rpa_D'").fetchone()
            or batch.get('route')!=JOB or len(members)!=3 or not owner.get('repairs')
            or owner.get('repair_paused') or not all(required(db,i) for i in members)):
        return False
    rows=db.execute('SELECT * FROM eligible_gap WHERE id IN (?,?,?)',tuple(members)).fetchall()
    if not trial(rows) or not yielded_twice(db,min(rows,key=lambda g:g['period'])['id'],
                                          req['previous']['result']['ref']):
        return False
    req.update(phase='repair',window_review=True,d_exclusive=True)
    return True


INSTRUCTION=(
    '用户已要求针对本批连续让行开展专项排查，先离线定位和测试，不能因采集空档不够跳过开发。'
    '这是D机本项目h_owner独占修复单，限定WIS.VN财务交易12月15日至17日，台账481568、496683、511687。'
    '原6轮未启动回补。检查当前真实入口 tiktok_vn_finance_transactions_collector.py 的 run_once、'
    'service/tiktok_vn_finance_sync.py 的 sync_finance 和 model/sql/tiktok_vn_finance_import.py。'
    '主控发现浏览器上下文及店铺锁覆盖无须浏览器的数据库事务，且浏览器各步骤超时被合并为同一错误。'
    '对照实际锁和代码用模拟慢写入、下载超时复现，查清超时所在步骤。查实后在原授权目录最小化修复。'
    '优先复用已验证的独立入口。否则下载完整校验并安全清理本单自有页面后正常交还桌面及档案，'
    '原整批作业互斥贯穿到底，保持写入锁、事务、去重、原生上报、原导出超时和定时优先。'
    '浏览器阶段必须有可验证的持锁时限及清理余量，禁止强杀、强解锁、放弃在途下载或中断入库。'
    '测试故障、正常、重复运行及锁隔离。通过后空闲持原锁部署。核对正式交互式身份、原页面响应和实际排期，'
    '同批无在途、原阻碍已解除且时间足够时，用原正式入口单次运行整个范围并验证台账和原表。'
    '可以不持锁等一段已经核实的安全时段，须留够本轮剩余时间。不能执行时给出缺失的具体证据、'
    '修改版本、测试、每阶段耗时依据和下一段候选时段。不能把离线测试、模拟写入或历史数据算作真实执行。')
