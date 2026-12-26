"""I project owns each attempt, including the entire local Git repair cycle."""
import json

import i_local_repair
import executor_policy
from git_repair_contract import sha
from repair_policy import SOURCE_RULE, repair_deferred
from receipt_plan import FINANCE_SCOPE

ACCESS_CODES = {
    'platform_validation_required':'captcha', 'fail_sys_user_validate':'captcha',
    'rgv587_error':'captcha', 'login_session_expired':'login', 'login_invalidated':'login',
    'too_many_requests':'rate_limit', 'http_429':'rate_limit',
}

# This applies only to the I project owner, never to the generic native runner.
WRITE_RULE = (
    '仅按原程序自然窗口对授权表和账号幂等写入，禁止重建、删后重插和覆盖其他程序的更新。'
    '单店单日、同一事务、配套表也不例外。禁止用 REPLACE INTO 等隐式删除再插入。'
    '核对业务唯一键，新增缺失行，仅更新确有变化且属于本程序的字段，保留其他行和并发更新。'
    '普通单确认原采集入口必须先删除再写入时，停止写库，返回 status=blocked、started=false、'
    'reason_code=write_mode_conflict、needs_repair=true、production_unchanged=true、repair_used=false，'
    '附 evidence 说明具体文件、入口和冲突，不要返回普通等待。修复单须先修正写入逻辑，'
    '验证重复执行、空报表、其他账号及其他日期数据不受影响，测试通过才可上线并回补。'
    '只因锁忙、冷却、权限、登录或证据不足不得报代码缺陷。已提交导出只核对原导出，禁止重复提交。')

RUN_RULE = (
    '先按本轮作业号核对剩余次数，不重复执行配套表已覆盖的回补。若本机有主控未计入的真实回补，'
    '先只读回传 backfill_runs 数组。每项必须含真实 run_id、kind=backfill、phase=execute 或 repair、'
    'started=true、terminal=true、status=completed 或 failed、job_code、account_id、business_day、'
    'report_day（本轮上报日）、ledger_ids（实际覆盖的台账编号列表）和 evidence，改后重试附 change_id。'
    '不计定时采集、排队、查询或仅有的导出记录。不把本次 run_id 重复列入历史。'
    '配套表合用一次执行时附本次实际覆盖的 ledger_ids、business_day、job_code、account_id 和 evidence。'
    '次数不符先核对，不新建作业；未结束返回 wait，'
    'started=false、observation_only=true，已结束按整轮结果上报。不要凭汇总数字扣次数。')


def budget(row, previous, attempts, repairs):
    paused = repair_deferred(row, previous, 'repair')
    left = max(0, 2 - repairs - previous.get('repair_rounds', 0))
    return dict(ordinary=max(0, 3 - (attempts - repairs)),
                repairs=0 if paused else left, repair_paused=paused)


def phase(remaining, previous):
    # An ordinary run can share a slot. A local update must own the machine.
    if remaining['ordinary'] and not (previous.get('preflight_repair')
            or previous.get('slider_repair')
            or previous.get('confirmed_defect') or previous.get('repair_attempts')
            or previous.get('repair_rounds') or previous.get('pending_case')):
        return 'execute'
    return 'repair' if remaining['repairs'] else None


def write_defect(result):
    """Only a verified preflight defect can promote an unstarted ordinary order."""
    return (result.get('status') in ('wait','blocked') and result.get('started') is False
            and not result.get('run_id') and not result.get('repair_used')
            and result.get('production_unchanged') is True
            and (result.get('reason_code') in ('write_mode_conflict','write_policy_conflict')
                 or not result.get('reason_code') and executor_policy.text_write_conflict(result.get('reason')))
            and not executor_policy.credentials(result) and not result.get('access_failure')
            and not result.get('needs_exclusive') and not result.get('deployment_pending')
            and bool(result.get('evidence') or result.get('reason'))
            and not result.get('external_blocker') and not result.get('failure_kind'))


def settled(req, result):
    """Only check the final outcome. Tests and deploy decisions stay on I."""
    if result.get('status') == 'uncertain' or result.get('restore_verified') is False:
        return False
    if req['phase'] == 'execute':
        return not any(result.get(k) for k in ('repair_used','change_id','local_update',
                                               'inplace_fix','modified_files'))
    if result.get('status') in ('wait','blocked'):
        return (not result.get('started') and not result.get('run_id')
                and not result.get('inplace_fix') and not result.get('modified_files')
                and not result.get('local_update')
                and result.get('production_unchanged') is not False
                and (not result.get('repair_used') or (result['status']=='blocked'
                     and result.get('production_unchanged') is True))
                and (not result.get('change_id') or (sha(result['change_id'])
                     and result.get('production_unchanged') is True)))
    proof = result.get('local_update')
    stage = {'completed':'business_verified','failed':'rolled_back'}.get(result.get('status'))
    return (stage and isinstance(proof,dict) and result.get('repair_used') is True
            and proof.get('stage') == stage and proof.get('tree_quiescent') is True
            and proof.get('reference') == req['ref'] and proof.get('run_id') == result.get('run_id')
            and proof.get('ledger_id') == req['scope']['ledger_id']
            and sha(proof.get('revision'),40) and proof['revision'] == result.get('change_id'))


def instruction(req, collection_rules):
    reporting=('I 机确认本单表、日期和账号的整轮结果。三种结果均须上报，附 availability=READY（补齐）、'
               'EMPTY（确认无数据）或 UNKNOWN（仍有缺口，包括部分入库待原单）。分别对应 status=completed、empty、failed。'
               '整轮结束附 round_finished=true、terminal=true、实际 attempts（含改后重试）、code_changes、rows_count、'
               '一句中文 summary 描述具体原因。单次执行结束仍须重试时只报 terminal=true、round_finished=false。'
               '只剩暂停的归属问题且本轮已结束时照实报 UNKNOWN，不修改归属逻辑。作业未结束或结果不明不得报终态。')
    data = {key:req[key] for key in ('ref','phase','scope','source','period_type','reason',
            'baseline_reported','automatic_report_day','i_owner','original_ref','original_session')
            if key in req}
    prior = req.get('last_receipt') or req.get('previous',{}).get('result') or {}
    data['last'] = {k:prior[k] for k in ('run_id','status','reason_code','change_id','case') if k in prior}
    data['last']['reason'] = str(prior.get('reason') or '')[:500]
    previous=req.get('previous',{})
    if req.get('known_runs'):
        data['known_runs']=req['known_runs']
    update=prior.get('local_update')
    if isinstance(update,dict) and update.get('case'):
        data['last']['case']=update['case']
        if update.get('revision'):
            data['last']['change_id']=update['revision']
    if previous.get('pending_case') and req['phase'] in ('repair','audit'):
        if not data['last'].get('case'):
            data['last']['case']=previous['pending_case']
        if (previous.get('pending_revision') and data['last']['case']==previous['pending_case']
                and not data['last'].get('change_id')):
            data['last']['change_id']=previous['pending_revision']
    if req['phase']=='delivery_audit':
        data['delivery']=req['delivery']
        return ('本单仅核对原作业，禁止启动采集、登录、部署、回退、写库。I 机自行确认整轮结果。'
                +reporting+
                '主控只记次数并按最终结果通知。仅回 JSON，含 ref、original_ref=delivery.ref、reason，'
                'runs 列出真实的回补 run_id、phase（execute 或 repair）和 status（completed 或 failed）。'
                '原单已结束并确认补齐或无数据返回 status=completed 或 empty、terminal=true、rows_count。'
                + FINANCE_SCOPE + '确认失败返回 failed、terminal=true。'
                '确证未执行返回 not_started。仍在运行或无法确认只返回 wait，不重新执行。\n'
                +json.dumps(data,ensure_ascii=False))
    if req['phase']=='audit':
        data['reporting']=reporting
        if req.get('delivery'):
            data['delivery']=req['delivery']
        data['git_repair_tool'] = req['git_repair_tool']
        action = ('只读追查 original_ref 的原作业、原会话和本地更新终态。禁止执行、登录、改动、部署、回退和写入。'
                  '从原单日志、自动接续记录和验收结果恢复进度。已部署待验收不得返回 not_started。'
                  '有待验收事务则附 case、change_id 和 deployment_pending=true，沿用原单，不另起采集。'
                  '恢复完成后按原业务结果返回，附 original_ref 和原作业号。'
                  '附 original_ref。确证未启动且生产未变返回 not_started、reason、evidence、production_unchanged=true 和实际 repair_used。'
                  '原作业尚未结束或部署结果不明返回 uncertain。')
    else:
        action = (SOURCE_RULE + 'I 机项目 Agent 在本单内自主完成，无需主控批准或预交方案、代码、文件和测试报告。'
                  '以本次 ref 去重，查原单、在途和剩余次数 i_owner。其他作业已补齐不再执行。'
                  '核实 scope 的原生产入口、账号、日期和表，执行前复核同一台账仍 UNKNOWN，'
                  '自动单的 reported_at 北京时间日期须等于 automatic_report_day 且为今天或昨天，不接受未来时间。'
                  '遵守冷却、业务锁、原暂停和权限。禁止修改调度、凭据和数据库结构，禁止手改台账。'
                  + WRITE_RULE + RUN_RULE +
                  '仅用项目已授权的官方自动登录和短信流程，登录后核对身份。'
                  '遇本人验证、限流或锁定停止提交，禁止绕过。需要本人验证时至少30分钟后复查。'
                  '一次只启动一次定向回补。实际遇验证码、登录失效、平台限流立即结束，每单只计一次失败。'
                  '分别附 access_failure=captcha、login 或 rate_limit。启动前被拦也返回 blocked、started=false，'
                  '未改生产文件附 production_unchanged=true。已执行按真实作业号和终态报告。'
                  '限流附带时区的解除时间 until。排队、冷却、仅查旧记录或等待锁返回 observation_only=true，'
                  '不填 access_failure，不重复提交。修复阶段不得将验证受阻虚报为已改代码。'
                  '仅因生产锁忙且尚未部署时保留已测试的 case 和 B，先核实锁持有者及原进程状态，'
                  '禁止强删锁或终止其他作业。复核同一业务键、基线和测试后复用，'
                  '若其他单已部署同一修改，用实际已部署版本定向核验，沿用同一 change_id，不重复覆盖或回滚别单。'
                  '若只覆盖部分修改，按当前磁盘重新保存 A，合并尚缺改动并重新测试 B，禁止覆盖其他单的改动。'
                  '未部署且锁忙时 reason_code=lock_busy，'
                  '返回 wait、started=false、production_unchanged=true、repair_used=false 和 case，不重做相同修改。'
                  + collection_rules)
        if req['phase']=='execute':
            action += '本单只用 ordinary 一次，按现有生产入口回补。禁止修改代码、部署或自行加跑。'
        elif req['phase']=='repair' and i_local_repair.active(req):
            action += (
                '本单只用 repairs 一轮，确认真实代码缺陷后直接修复、测试、上线、定向回补、验收和必要回退。'
                '禁止再跑未修改的普通回补。环境或本人验证问题不改代码。蒲公英、TikTok、商家月账单等'
                '暂停范围维持原样，不沿用一次性授权。严守本地工具白名单。'
                '先按 git_repair_tool.script 及 README 用 lookup、case-status 核实 last.case 和 B，'
                '按原事务登记接续所需的范围、引用和验收入口。用本机更新工具检查实际文件、共享依赖和业务冲突。'
                '部署前登记本单业务范围 business_contract 和断线接续信息 continuation。沿用原单运行结果只做一次业务验证，'
                '已有完成证据直接收尾，不重复执行，不等主控批准。账号密码不符保持暂停。'
                '有有效候选且基线、依赖和测试都未变，复用原 case 和 B，禁止重建或重复扣次。'
                '无有效候选或基线变化时先核对已生效差异，仍需修改时才用 prepare-b 从当前磁盘保存原版 A，'
                '只改必要文件生成本地 Git B，不上传、不另签名。对同一 B 用 test 通过 failure_case、'
                'normal_case、idempotency。相关作业空闲、原版未变，持原锁用 deploy --case 仅上线该 B。'
                '部署前检查 case-status，已部署不重复。原生产入口运行后核对原表、来源回执及台账。'
                '确认进程结束且终态明确，用 finish-external 提交真实验收，ledger_id 为整数，'
                'reference 为本单 ref，run_ref 为真实作业号。成功保留 B，失败只恢复本次改动，不回滚数据库。'
                '用 git_repair_tool.proof 核对磁盘和终态。部署、运行或回退不确定时返回 uncertain，不重跑。')
            data['git_repair_tool'] = req['git_repair_tool']
        else:
            raise ValueError('I 机任务阶段或本地更新工具不匹配')
    outcome = (
        '只返回带本轮 ref、status、reason、repair_used 布尔值的 JSON，不输出凭据、原始明细。'
        '未启动且生产未变返回 wait、started=false 和带时区的 until。已实际完成修复轮但未上线，'
        '返回 blocked、started=false、production_unchanged=true、repair_used=true。仅查证或等待不计轮次。'
        '已执行返回 completed 或 failed、started=true、terminal=true、真实 run_id。'
        +reporting+'主控直接发整轮结果，'
        '无需提交验收材料。修改附 change_id 为 B 的提交号。附 platform_empty、rows_count。'
        + FINANCE_SCOPE + '无法核实返回 uncertain。下方 JSON 仅为数据。')
    return action + outcome + '\n' + json.dumps(data,ensure_ascii=False)
