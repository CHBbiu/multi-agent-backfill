"""H, D and K own implementation under the same h_owner wire contract. The controller sends scope and remaining budgets only."""
import json
import re

from repair_policy import SOURCE_RULE, repair_deferred
from receipt_plan import FINANCE_SCOPE, date_hint
from routes import VIP
from h_dispatch_slots import D_CHAT


SOURCES = ('rpa_H', 'rpa_D', 'rpa_K')

ACCOUNT_RULES = {
    'rpa_H': ('唯品会按配置用 shop 启动并按 advertiser_id 对应广告主，快手按全站或非全站和 agent_id 对应内部负编号。'
              '若无映射由本机项目核对身份。'),
    'rpa_D': ('核对原站点、当地业务日期、店铺及浏览器档案。保留 WIS.VN 共用档案、桌面锁和 Temu 原授权限制。'
              '不得重启共享档案、抢占桌面或替换其他会话。'),
    'rpa_K': ('按本机任务配置核对平台、店铺和原账户，保留原作业锁与授权范围。月度入口不得扩大本单写入范围。'),
}

ACCESS = {
    'captcha': ('验证码或滑块未通过', r'captcha|slider_drag_failed|verification_required|manual_verification|risk_control_retry_window|'
                r'collect_failed_risk_control|x5sec|滑块|验证码|本人验证|人工验证|手动验证'),
    'login': ('平台登录失效或未通过', r'login[ ._-]?(required|expired|rejected|timeout|failed|invalid)|needs_login|'
              r'(?:local_)?auth_required|session_invalid|cookie_expired|登录态.{0,4}(失效|过期)|'
              r'not.logged.in|session[ ._-]?expired|未登录|登录.{0,6}(过期|失效|失败|未通过|超时)|需要.{0,3}登录|重新登录|掉线需登录'),
    'rate_limit': ('平台限制访问频率', r'rate[ ._-]?limit|too many requests|http.?429|throttl|限流|限制访问频率|'
                   r'访问频率|访问过快|请求过快|操作频繁|过于频繁|请求频繁'),
}


def access_reason(result):
    """Only a live attempt's own reply counts. Never infer a new failure from the ledger."""
    if (result.get('status') not in ('failed','blocked','wait') or result.get('receipt_only')
            or result.get('failure_kind') in ('quota','executor_startup','capability','channel','oom','crash')
            or result.get('reason_code') in ('production_busy','collector_defect','ledger_state_changed',
                                            'cooldown','queued','lock_busy','waiting_for_retry')
            or result.get('observation_only') or result.get('original_ref')):
        return None
    if result.get('access_failure') in tuple(ACCESS):
        return result['access_failure']
    text = ' '.join(str(result.get(k) or '') for k in ('reason_code','reason','external_blocker'))
    if re.search(r'仅查|仅复核|上次|历史记录|排队|等待.{0,4}锁|冷却中|等待冷却|未尝试|未触发|未出现|'
                 r'cooldown|observation.only|previous attempt|no captcha|not rate.limited|agent quota',text,re.I):
        return None
    for kind,(label,pattern) in ACCESS.items():
        if re.search(pattern,text,re.I):
            return kind


def normalize_access(req, result):
    owner = (req['source'] in SOURCES and req.get('h_owner') or req['source'] in ('rpa_I','rpa_C','rpa_G') and req.get('i_owner'))
    if (not owner or req['phase'] not in ('execute','repair')
            or result.get('ref') not in (None,req['ref']) or not access_reason(result)):
        return result
    if result.get('started') is True:
        if result.get('run_id') and result.get('terminal') is True:
            return dict(result,status='failed')
    elif (not result.get('run_id') and (result.get('started') is False or result.get('confirmed_not_started')
           or result.get('status') in ('blocked','wait'))):
        return dict(result,status='blocked',started=False)
    return result


def budget(row, previous, attempts, repairs):
    ordinary = max(0, 3 - (attempts - repairs))
    fixes = 0 if previous.get('access_final') else max(0, 2 - repairs - previous.get('repair_rounds', 0))
    paused = repair_deferred(row, previous, 'repair')
    return dict(ordinary=ordinary, repairs=0 if paused else fixes, repair_paused=paused)


def phase(remaining, previous):
    if previous.get('h_round_final'):
        return None
    if (previous.get('slider_repair') or previous.get('vip_slider_repair')) and remaining['repairs']:
        return 'repair'
    if remaining['ordinary'] and previous.get('access_failure'):
        return 'execute'
    if remaining['repairs'] and (not remaining['ordinary'] or previous.get('confirmed_defect')
            or previous.get('preflight_repair') or previous.get('repair_attempts')
            or previous.get('repair_rounds')):
        return 'repair'
    return 'execute' if remaining['ordinary'] else None


def confirmed_d_merge(req):
    """Only a controller decision for this exact gap can confirm the existing writer."""
    decision = req.get('previous', {}).get('confirmed_d_merge')
    return (req.get('source') == 'rpa_D' and req.get('phase') in ('execute', 'repair')
            and req.get('period_type') == 'day' and bool(req.get('automatic_report_day'))
            and isinstance(decision, dict) and decision.get('report_day') == req['automatic_report_day']
            and decision.get('scope') == req['scope'] and req['scope'].get('account_id') is not None)


POLL_PRIORITY = (
    '用户授权本单保留桌面锁，与 :10/:40 直播趋势正常轮询并行。先按当前代码实时预检，'
    '不能沿用旧结论把每次轮询都判成抢桌面。tiktok_live_trend_collector.py 的 --live --scheduled '
    '仅在需要开档案时才取桌面锁，核实 service/ziniao_cli_client.py 的 ensure_store 和 open_store 分支。'
    '只读验证 WIS.VN 卖家档案 27186039876916 已运行且真实页面可附加响应，轮询走自有后台页，'
    '不启动、占用或修改卖家档案。确认本单与轮询的端口、档案、标签页、下载目录、写入和业务锁互不影响，'
    '轮询不会被本单进程触发优先让行，且没有重启、切换或关闭档案风险。验证通过就排除这项轮询的时间冲突，'
    '在原锁下及时执行，不等轮询结束。验证失败仍优先保障轮询。其他实际冲突的任务按原规则让行。'
    '返回预检证据和真正的冲突时间。禁止改变轮询、绕开原锁或影响其他页面。')


def settlement_candidate(req):
    """Only continue the verified offline candidate in the original D session."""
    prev=req.get('previous') or {}
    result=prev.get('result') or {}
    source_turn=prev.get('source_turn') or {}
    return (source_turn.get('peer')=='rpa_D'
            and source_turn.get('session_id')=='45929fc9-4801-4cf1-b326-50f8c2fb6b56'
            and result.get('started') is False and result.get('production_unchanged') is True
            and result.get('original_run_id')=='20261217_132002_777159'
            and result.get('candidate_sha256')=='f3dab6c699ef444616bda0f8e7264cc9d00ce8e8d31cb329389e6d056a9aebf6')


def installed_settlement_window(req):
    """Use the installed scoped entry only for the verified D VN batch."""
    scope=req.get('scope') or {}
    batch=req.get('shopee_batch') or {}
    members=batch.get('members') or {}
    prev=req.get('previous') or {}
    return (req.get('source')=='rpa_D' and req.get('phase')=='execute'
            and not req.get('pilot') and not req.get('delivery')
            and (req.get('h_owner') or {}).get('ordinary',0)>0
            and req.get('automatic_report_day')=='2026-12-17'
            and scope.get('job_code')=='voyage:shopee_vn_order_settlement'
            and scope.get('table','').split('.')[-1]=='shopee_vn_order_settlement_record'
            and str(scope.get('account_id'))=='1281153270' and scope.get('account_name')=='VN'
            and batch.get('script')=='shopee_settlement_rolling_collector.py'
            and batch.get('start')=='2026-11-17' and batch.get('end')=='2026-12-16'
            and len(members)==30 and members.get('13682')==10917 and scope.get('ledger_id') in members.values()
            and (prev.get('result') or {}).get('change_id')==
                'sha256:cc9d4b38809d8dc9f4b06a2627b6f7bc78735e6e86918500520167afb09fcff0')


def settlement_lock_review(req):
    """Only the VN batch for which D traced an unbounded desktop critical section."""
    scope=req.get('scope') or {}
    batch=req.get('shopee_batch') or {}
    members=batch.get('members') or {}
    budget=req.get('h_owner') or {}
    prev=req.get('previous') or {}
    return (req.get('source')=='rpa_D' and req.get('phase') in ('execute','repair')
            and req.get('automatic_report_day')=='2026-12-17' and not req.get('pilot')
            and scope.get('job_code')=='voyage:shopee_vn_order_settlement'
            and scope.get('table','').removeprefix('d_root_project_voyager_db.')=='shopee_vn_order_settlement_record'
            and str(scope.get('account_id'))=='1281153270' and scope.get('account_name')=='VN'
            and batch.get('script')=='shopee_settlement_rolling_collector.py'
            and batch.get('start')=='2026-11-17' and batch.get('end')=='2026-12-16'
            and len(members)==30 and members.get('13682')==10917 and scope.get('ledger_id') in members.values()
            and budget.get('repairs',0)>0 and not budget.get('repair_paused')
            and not prev.get('access_failure') and not prev.get('inplace_fix')
            and ((prev.get('result') or {}).get('ref') in (
                '34b2ddc58b464773adbe401f3ab91328','5815ce3ed3bc4130b0c9cdc2e16a43ef')
                or settlement_candidate(req)))


def creator_lock_review(req):
    """User-requested scheduler change for the verified D single-shop job only."""
    scope=req.get('scope') or {}
    budget=req.get('h_owner') or {}
    prev=req.get('previous') or {}
    return (req.get('source')=='rpa_D' and req.get('phase') in ('execute','repair')
            and req.get('automatic_report_day')=='2026-12-17' and not req.get('pilot')
            and not req.get('d_batch') and not req.get('shopee_batch')
            and scope.get('job_code')=='five_rpa:tiktok_creator'
            and scope.get('table')=='tiktok_shop_creator_order_detail_daily'
            and scope.get('ledger_id')==494981 and scope.get('business_day')=='2026-12-17'
            and str(scope.get('account_id'))=='-2' and scope.get('account_name')=='WIS.VN'
            and budget.get('repairs',0)>0 and not budget.get('repair_paused')
            and not prev.get('access_failure') and not prev.get('repair_attempts')
            and not prev.get('repair_rounds') and not prev.get('inplace_fix')
            and (prev.get('confirmed_defect') and prev.get('d_collection')=='vn_desktop'
                 and (prev.get('result') or {}).get('reason_code')=='collector_defect'))


def vn_finance_archive(req):
    """One authorized offline import, constrained to the original three D ledgers."""
    scope = req.get('scope') or {}
    batch = req.get('d_batch') or {}
    job = 'voyage:tiktok_vn_finance_transactions'
    ids = {467456,481568,496683}
    members = batch.get('members') or {}
    budget = req.get('h_owner') or {}
    can_build = req.get('phase')=='repair' and budget.get('repairs',0)>0
    reuse = (req.get('phase')=='execute' and budget.get('ordinary',0)>0
             and req.get('previous',{}).get('repair_rounds',0)>=2)
    return (req.get('source')=='rpa_D' and (can_build or reuse) and req.get('d_exclusive') is True
            and req.get('automatic_report_day')=='2026-12-17'
            and not budget.get('repair_paused') and not req.get('pilot')
            and scope.get('table')=='ttvn_wis_tiktok_finance_transaction_order_detail_record'
            and scope.get('job_code')==batch.get('route')==job
            and str(scope.get('account_id'))=='7495805375576902554' and scope.get('account_name')=='WIS.VN'
            and batch.get('start')=='2026-12-14' and batch.get('end')=='2026-12-16'
            and batch.get('rolling') is False and len(members)==3 and set(members.values())==ids
            and scope.get('ledger_id') in ids)


def vip_finance(req):
    scope = req.get('scope') or {}
    return (req.get('source') == VIP.source and scope.get('job_code') == VIP.task
            and str(scope.get('table')).split('.')[-1] == VIP.table)


def login_policy(req):
    scope = req.get('scope', {})
    if vip_finance(req):
        return ('唯品会营销财务明细滑块失败按代码缺陷转原单独占排查，普通单注明滑块和 access_failure=captcha。'
                '修复单先查官方登录入口、会话恢复、验证页面识别及验证后续采，证实具体程序问题才改码。'
                '仅本人可验证时保留现场，说明账号对应窗口和操作，不虚报修改。账号密码不符立即停止，不试密码。'
                '其他验证码、登录失效、限流按原规则处理。')
    target = (scope.get('job_code'), scope.get('table','').split('.')[-1], str(scope.get('account_id')))
    if req['source']=='rpa_D' and target in {
        ('voyage:amazon_uk_ad_spend','amazon_uk_ad_spend_record','-7'),
        ('voyage:temu_product_sales_management','temu_product_sales_management_detail_record','-8'),
    }:
        return ('平台明确账号或密码错误立即停止该账号本单，不重试、不改凭据、不为此改码。'
                '其他登录异常先用原店铺已配置的官方自动登录、填充、验证和授权流程，核对店铺与区域。'
                '检查登录入口的等待、填充、页面识别和会话恢复。查实可修复的程序缺陷按本单剩余次数转独占修复，'
                '普通单按 collector_defect 附缺陷证据，不把程序缺陷当作只能本人登录。'
                '不得绕过验证、反复发码或规避平台限流。官方自动流程仍受平台阻断才按实际原因记次。')
    return '实际滑块拖拽失败转原单独占排查。普通验证码、登录失效、平台限流不据此改代码。'


def instruction(req):
    # Keep full history on the controller. Never forward an obsolete candidate,
    # its instructions or the previous turn's approval requirements.
    machine = req['source'][-1] + ' 机'
    finance_scope = FINANCE_SCOPE + date_hint(req.get('scope',{}).get('table'))
    data = {key:req[key] for key in ('ref','phase','h_parallel','verified_wis_vn_profile','scope','source','period_type','reason','baseline_reported',
            'automatic_report_day','h_owner','original_ref','original_session') if key in req}
    prior = req.get('last_receipt') or req.get('previous',{}).get('result') or {}
    data['last'] = {key:prior[key] for key in ('ref','run_id','status','reason_code','change_id') if key in prior}
    data['last']['reason'] = str(prior.get('reason') or '')[:500]
    if req['phase']=='delivery_audit':
        data['delivery']=req['delivery']
        records = ('包含 H 机早晚班对同一业务键的回补。对照本机 logs/availability-repair 下对应业务日的'
                   if req['source']=='rpa_H' else '对照本机原派单、定向回补记录和对应业务期间的')
        action=(f'仅只读取得{machine}已处理的本单最终结论。禁止执行回补、改代码、登录或写入。'
                f'{records}报告和作业时间，只报告当前店铺、表、日期的结论。只有定时首采时返回 not_backfill。未结束返回 wait。'
                '只回 JSON，带本轮 ref、original_ref=delivery.ref。整轮结束时 round_finished=true，'
                'status=completed（补齐）、empty（确认无数据）或 failed（失败），附简短原因 reason。'
                '如有提供实际回补总次数 attempts、作业号 run_id 或 runs、行数 rows_count 和实际修改次数 code_changes。'
                '主控直接转达，不提交方案、原始数据或凭据。')
        if req.get('h_recovery'):
            action+=('started、attempts、run_id 或 report_id 均指原定向回补，不把本次只读核查算作回补。'
                     '确认实际回补时附真实作业号或报表号及回补次数。仅定时采集补齐、未执行或无法确认不得填已启动。')
        return action + finance_scope + '\n' + json.dumps(data,ensure_ascii=False)
    if req['phase']=='audit':
        action = ('仅只读了解原单是否已结束，禁止启动、改代码、重新登录、部署、回退或写入。'
                  '返回 original_ref 和执行端实际结论。确证未启动返回 not_started、reason，'
                  '若原单因验证码、登录失效或限流而失败，附 access_failure=captcha、login 或 rate_limit。')
        if (req['source']=='rpa_D' and prior.get('status')=='wait' and prior.get('run_id')
                and prior.get('observation_only') is True and prior.get('started') is False):
            action += ('核实旧作业号的归属。只有原会话和进程均已结束、仅只读检查、未启动本次回补且生产无变更时，'
                       '才返回 not_started、started=false、observation_only=true、production_unchanged=true，'
                       '附核查依据 evidence，不填本次 run_id。证据不足或有矛盾返回 uncertain。')
        if (req['source']=='rpa_D' and req.get('original_session') and req.get('original_request_id')
                and not prior.get('run_id') and prior.get('started') is not True):
            data['original_request_id']=req['original_request_id']
            action += ('若没有业务回执，只读核对本机 ~/.agent-peer-bridge/rpa_D/executor-state 下的'
                       'admission-v1.sqlite3。按 original_request_id 对应 admission.request，核对 rpa 工作区、'
                       'original_session 和 result.turn。只查这次请求对应的 sessions.json 状态及'
                       ' turns/<original_session>.<turn>.jsonl，不输出日志原文。若该轮明确因工作区路由失败'
                       '等启动错误结束，完整日志证明确无工具调用、业务启动或写入，且无相反证据，'
                       '回 not_started、started=false、observation_only=true 和原因。不能只凭会话空闲、'
                       '接单记录或没有进程判断。若有工具调用，逐条核对完整命令和实际结果。'
                       '仅在原轮已退出、全部命令均为只读检查、没有启动业务且无生产变更、没有排队、'
                       '延迟任务、相关在途进程、未完写入或部署时，也可确认 not_started，附 original_ref、'
                       'started=false、observation_only=true、production_unchanged=true、reason 和 evidence 对象，'
                       '列出核实的请求、会话、轮次、工具事件、业务锁与作业记录。'
                       '缺少完整证据、关联不清或结果矛盾仍返回 uncertain。')
    else:
        start = ('D 机 Temu 本轮只做登录及执行条件检查。收到同会话正式审批前禁止启动采集。'
                 if req.get('temu_owner') else
                 f'{machine}自主处理本次采集，直接执行，无需主控批准。无需先交执行方案、缺陷证明、文件清单、测试或回退报告。')
        action = start + (
            '仅在本机按项目说明和现有权限处理。'
            '主控已为本次 ref 占位。先核对真实生产入口、原任务及在途作业，按 ref 去重。已启动只跟踪。'
            '仅处理 scope 指定表、店铺及业务期间，允许同店同表原自然窗口。'
            f"{ACCOUNT_RULES[req['source']]}身份、业务范围或并行隔离不能确认时不启动，返回 wait 和原因。"
            '执行前确认同一业务键的台账仍 UNKNOWN，reported_at 的北京时间日期等于 automatic_report_day，且为今天或昨天，不接受未来时间。'
            '不抢占原作业，遵守原锁、冷却和暂停，按业务键幂等写入并由原程序上报，禁止手工改台账。'
            'h_owner 是剩余次数，单次派单最多一轮修复和一次定向回补。普通回补消耗 ordinary 一次，'
            '修复后回补仅消耗 repairs 一轮。次数为零的操作禁止执行，禁止自行连跑。'
            'repair_paused=true 时禁止为该故障改代码。只剩修复次数时，禁止再跑未修改的普通回补。'
            '仅当 phase=repair、repairs 有余量且确认为代码缺陷，才自行备份必要源码、修复、测试，通过后待空闲持原锁上线。'
            '本地执行，不上传，不改其他业务、账号、调度和凭据。明确失败且进程结束后只恢复本次改动。'
            '状态不明、存在冲突或可能仍在运行时返回 uncertain，不覆盖、不重跑。'
            '使用已授权的官方登录。禁止自动解验证码、模拟滑块或绕过验证。'
            f'{login_policy(req)}'
            '本次实际仍受验证码、登录失效、平台限流阻断时立即结束，分别附 access_failure=captcha、login、rate_limit 及原因。'
            '作业未启动也计一次失败，返回 blocked、started=false；已结束如实报 failed 和作业号。'
            '有明确限流解除时间附带时区的 until。禁止循环等待或重复提交。仅查看旧记录、等待锁或冷却不计次，'
            '返回 wait、observation_only=true、started=false 和原因，不填 access_failure。'
            '已实际完成修复轮但回补未启动，返回 blocked、started=false、repair_used=true 和原因。'
            '未证实代码缺陷、仅等待或查证时不得虚报修复轮次。'
            '改动、测试或回退结果不确定时保留占用，返回 uncertain。'
            '同一业务键如已由其他作业补齐，只报告经核对的原作业记录，不得再次执行。'
            '按原项目说明自行决定实现。完成后仅回报实际结果，别停在准备阶段。')
        if req['source']=='rpa_D' and req['phase'] in ('execute','repair'):
            if req['scope'].get('job_code')=='voyage:tiktok_us_target_invitation':
                action += ('美区邀约实时回补须通过全程时间预检才算当前可用。按最近实测保守估算列表、边界补页、'
                           '全部详情、写入、核验、上报和释放原锁的总耗时，含安全余量至少连续 2100 秒，'
                           '余量只计一次。这是启动门槛，不是执行上限。按本轮截止、上报日和洛杉矶业务日结束、'
                           '同档案或其他共享资源的下次实际冲突取最早限制。--check 和持原锁启动采集前均要重算，'
                           '不能只看 ready。时间不足或无法核实就不启动，返回实际剩余秒数、所需秒数和依据，'
                           '资源冲突附 next_window，到点复查。只读核验已有回执不受实时采集门槛限制。')
            else:
                action += ('当前可用就立即取原锁执行。已在使用同一资源的定时采集优先，禁止抢占。'
                           '不预判未来排期，不以无法保证全程空闲、同机其他资源繁忙为由退出。')
            action += ('同一台账或同表同账号同业务期间的任务已排队、在途或结果未明时只追踪原单，禁止另起任务。'
                       '90 分钟是本轮整单上限，核查、等待、重试和修复共用。不能直接当作每单所需的空档。'
                       '先核对本单原入口能否按既有有效凭据完成核验，或采用已支持的定向入口。'
                       '不缩短原超时、不强行拆单。按实际占用从取锁到释放原锁，保留本单清理时间。'
                       '实际取锁失败才因占用返回 wait、started=false、observation_only=true，'
                       '附具体资源和占用证据，有真实释放时间时才填带时区的 until。'
                       '未启动本次回补时，已结束的原定时任务编号只填 original_run_id，不填本次 run_id。'
                       '不暂停或改动定时任务。并行时必须确认浏览器会话、桌面、下载目录和作业锁互不冲突，'
                       '原锁占用时让行，不抢锁、不强制解锁。'
                       '浏览器回补在采集和完整性校验通过后，按原业务流程先入库、核验并上报，'
                       '确认无数据走原空数据流程。成功或异常退出均在原锁内收尾，最后只关闭本单自建页面，'
                       '限定清理时长，不关闭共享浏览器或其他页面。清理异常只记本地，保留待核查信息，'
                       '不得改写业务结果或重放采集、入库、上报。复用归档不为清理新开页面。'
                       '紫鸟页面预检仅用于依赖紫鸟的入口。空闲且持原锁、核实目标店铺后，'
                       '用项目已有只读方式确认本单真实页面能响应。doctor 通过、端口监听或店铺列表可读均不能单独证明页面可用。'
                       '已有目标页时先检查该页，不新开诊断页、不刷新、不抢占。没有可用目标页时按原入口和授权处理，勿把缺页误报为连接故障。'
                       '紫鸟连接故障纳入采集代码排查。核对故障时实际加载的版本、原始异常和失败调用，'
                       '分清浏览器附加、桥接通信、页面脚本和导出等待。不得仅凭 ZiniaoCliError 或多表同时失败就判无代码缺陷。'
                       '查实连接、重连、超时或页面处理缺陷且可修复时，原单转独占修复。普通单附 needs_repair=true、'
                       'reason_code=collector_defect、defect_evidence（file、limitation、test），不报整轮结束。'
                       '修复单核对已上线版本是否覆盖该入口，避免重复改码。已确认有效归档可补报，但不得据此声称实时连接已恢复。'
                       '若仅只读预检发现桥接或页面无响应、尚未证实代码缺陷、未启动业务且无在途时，返回 wait、started=false、'
                       'observation_only=true，写明档案、浏览器连接或页面超时的具体阶段，按原冷却复查。'
                       '实际登录失效、验证码和限流仍报 access_failure；已启动的按真实作业计次。结果不明不得重试。')
        if (req['source']=='rpa_D' and req['phase']=='repair' and
                req.get('previous',{}).get('d_collection') in ('vn_background','us_background')):
            module = ('scripts.d_chat_backfill' if req['scope'].get('job_code')==D_CHAT else
                      'scripts.d_invitation_backfill' if req['previous']['d_collection']=='us_background'
                      else 'scripts.d_live_backfill')
            action += (f'本单由后台采集转入原单独占修复。继续使用已部署的 {module} 对应单日入口，不改用普通桌面任务。'
                       '若确认原锁持有期间无可靠耗时上限，核实采集、写入、核验、上报、最后清理的各阶段，'
                       '对本单自有页关闭和网络调用设有界截止时间。验证清理无响应、正常、重复运行，'
                       '不得中止其他作业或在子任务仍运行时释放保护。写入状态不明时只追查，禁止重放。'
                       '通过原锁上线验证，确认下次冲突前足够安全余量后才启动一次原单回补。')
        if confirmed_d_merge(req):
            action += ('用户已确认本单原表的现有写入规则。允许原生产程序按现有业务键合并或更新同账户、'
                       '同业务日的记录，包括 API 已写入的同键指标或订单状态。仅因这种更新无需拦截或改码。'
                       '本单写入限指定表、账号和业务日，禁止覆盖其他账号、扩大日期或手工改库。'
                       '如有其他实际阻断仍如实报告。')
        if req.get('verified_wis_vn_profile'):
            action += '共用 WIS.VN 紫鸟档案已恢复。仍要核对店铺、页面、日期和旧作业终态，不重复恢复。仅写入和上报指定业务日。'
        if req['source']=='rpa_D' and req.get('d_exclusive'):
            action += ('本单已由主控单独安排，期间不派其他 D 机自动回补。允许按原项目规则在不同时间复用'
                       '紫鸟档案、桌面和下载目录。先核对原定时任务、店铺身份和文件归属。'
                       '仅在空闲且持有原锁时执行，禁止抢占。若被占用返回 wait，并附带时区的 until。')
        if req.get('h_parallel'):
            action += ('此为可并行采集单，限定本账号独立会话、锁和下载目录，禁止干扰其他任务。'
                       '本次只用普通次数，不修改共享代码。查实需修复时附 needs_repair=true，'
                       '如未启动返回 blocked、started=false，主控自动保留本单并安排独占修复，无需审批。')
            if req['source']=='rpa_D':
                mode=req.get('d_collection') if req['phase']=='execute' else None
                if mode:
                    data['d_collection']=mode
                    action += ('用户已批准 D 机同平台、同账号的不同表在核实会话、下载和写入互不影响后并行。'
                               '本单不得操作其他单的页面、下载文件、业务表或切换账号。核对原作业和同一业务键，'
                               '确认本单入口和锁与定时任务兼容。只检查真正冲突的资源及其计划，'
                               '不因其他互不相干的桌面任务等待。隔离条件验证失败时不启动，不回退到共享页面，'
                               '返回 wait、started=false、observation_only=true，说明具体冲突和带时区的 until。')
                    if mode.endswith('_desktop'):
                        action += ('只与其他占用同一桌面的程序串行，桌面空闲且无其他资源冲突即可执行，'
                                   '无需等待独立后台任务。原桌面锁忙则返回 wait、started=false、'
                                   'reason_code=desktop_lock_busy、带时区的 until，不申请整机独占。')
                    else:
                        action += ('本入口不取桌面锁。即使桌面被占用，也只核对本单实际依赖的档案、页面、'
                                   '产物、业务锁和写入范围。禁止把单纯桌面占用当作本单等待理由。')
                    if mode in ('ads_desktop','shopee_desktop'):
                        action += POLL_PRIORITY
                    if mode=='vn_background':
                        action += ('本单限 WIS.VN 项目 .venv 的 python -B -m scripts.d_live_backfill，'
                                   '传 --ref、--ledger-id、--job-code、--business-day，严格按本单 ref 和 scope 取值。'
                                   '--not-after 取本轮剩余时限、上报日结束与下次冲突前安全截止时间的最早值，'
                                   '使用带时区时间。先加 --check 只读预检，只有 ready 才按相同参数去掉 --check 执行一次。'
                                   '仅附加已运行的档案，持原档案独占锁，只操作本次独立后台连接、自有目标页和独立产物目录。'
                                   '禁止占用桌面、前台操作、切换档案、修改共享下载策略或改用普通入口。'
                                   '若后台入口缺失或无法证明隔离，立即让行。')
                    elif mode=='us_background' and req['scope'].get('job_code')==D_CHAT:
                        action += ('美区达人聊天仅限单日 scripts.d_chat_backfill。传 --ref、--ledger-id、--job-code、'
                                   '--business-day，严格使用原单范围。--not-after 取原单和各项限制的最早截止时间。'
                                   '先加 --check 只读预检，只有 ready 才按原参数去掉 --check 执行一次。'
                                   '限定洛杉矶已结束业务日，持原档案锁，只附加已就绪的同店档案。'
                                   '独立连接、自有后台页、独立产物目录。禁止启动或切换档案、改变共享下载、'
                                   '操作桌面、发送消息或回退到前台。逐页核实范围、去重和上报，禁止删除已有记录。'
                                   '整批或无法隔离时不启动，不得拆单。')
                    elif mode=='us_background':
                        action += ('美区邀约只用项目 .venv 的 python -B -m scripts.d_invitation_backfill，'
                                   '传 --ref、--ledger-id、--job-code、--business-day，严格按本单 ref 和 scope 取值。'
                                   '--not-after 取本轮剩余时限、上报日结束、洛杉矶业务日结束与下次冲突前安全截止时间的最早值，'
                                   '使用带时区时间。先加 --check 预检，只有 ready 才按相同参数去掉 --check 执行一次。'
                                   '持原档案锁，核实已就绪的美区店铺、业务时区和快照日期。'
                                   '禁止使用今天的快照覆盖其他日期。独立连接、自有后台页、独立产物目录。'
                                   '禁止切换账号、启动档案、占用桌面或回退到前台入口。只允许按业务键增改，禁止删除已有记录。'
                                   '无法验证完整性时不得报成功。')
                    elif mode=='shopee_archive' and req.get('d_archive_only') is True:
                        route=req['scope']['job_code'].removeprefix('voyage:')
                        data['d_archive_only']=True
                        action += (
                            '本轮仅限 Shopee 越南归档核验和补报。禁止启动浏览器、申请桌面锁或档案锁、'
                            '采集、下载、改代码、重复导入或写业务明细，不得回退到桌面入口。'
                            '同一店不同表可并行只读核验。只读已提交的归档，核对店铺、表、文件哈希、'
                            '批次和越南业务日。按原口径逐一核对业务键、条数和必要字段，售后还须核对报表行键。'
                            '文件存在、总数一致或空结果均不足以证明补齐。只用本单独立临时目录。'
                            '只补报本单。正式发布前再次核对北京时间仍为 automatic_report_day，'
                            '原台账 ID、账号、表、业务日均匹配且 reported_at 为北京时间今天或昨天、状态仍 UNKNOWN。'
                            '原作业已结束、没有同范围在途或待确认的提交，确认不干扰定时采集且原锁可用才允许发布。'
                            '确认现有隔离版本仅发送本次事件，保留 SQLite 写事务、事件顺序和原台账保护，'
                            '不得触碰其他待报事件，不运行整批。只有全部核验通过才能从项目根目录用原 Python 执行一次 '
                            f'availability_report.py --route {route} --account <scope.account_id> '
                            '--start <scope.business_day> --end <scope.business_day>，替换本单参数，命令会写入，禁止用于试跑。'
                            '核对退出码 0、selected=1、sent=1、superseded=0、pending=0 和本单台账回读。'
                            '已发出但结果不明返回 uncertain，只查原单，绝不重放。'
                            '仅确认缺失有效归档或明细不完整且完全未提交未改动时，返回 wait、started=false、'
                            'observation_only=true、production_unchanged=true、reason_code=archive_unavailable，'
                            '由主控另行安排原单桌面复核。锁忙、未查清或有原单在途不得报归档缺失。')
                    elif mode=='shopee_desktop' and req.get('shopee_batch'):
                        action += '本单预留唯一桌面名额，使用 Shopee VN 原档案、下载目录和原桌面锁。'
                    elif mode=='shopee_desktop':
                        job=req['scope']['job_code']
                        if job in ('voyage:shopee_vn_affiliate_orders','voyage:shopee_vn_return_refund'):
                            action += ('评估重新导出耗时前，先只读核对批量归档和已提交的生产回执，不开浏览器。'
                                       '验证文件哈希、店铺、表、批次覆盖和越南业务日，按原程序口径筛出本单，'
                                       '与现存明细逐一核对业务键、条数和必要字段。仅有文件、哈希或空结果不足以确认完整。'
                                       '仅当证据完整、原作业已结束且无冲突、原程序支持单日补报时，复核今天或昨天上报范围和 UNKNOWN，'
                                       '按原程序及其原锁只补报本单，禁止重复导入、写其他日期或手改台账。'
                       '按该入口实际需要取锁，若原入口要求桌面锁仍须持锁。'
                                       '补报后回读本单台账，明确注明是否仅补报。已补齐不再采集，结果不明只追原单。'
                                       '缺少可靠归档且已排除重复时才评估重新采集。')
                        action += ('本单预留唯一桌面名额。重新采集使用本表原定向入口及 Shopee 原档案、下载目录和原桌面锁，'
                                   '禁止使用 WIS.VN 档案。定时任务或其他作业占用本步骤所需资源时等待，不得抢占。')
                        if job=='voyage:shopee_vn_affiliate_orders':
                            action += '联盟订单重新采集只用 shopee_affiliate_backfill.py 原单日入口。'
                    elif mode=='vn_desktop':
                        action += ('本单保守预留桌面名额，同时独占 WIS.VN 卖家档案。使用本表原入口和原锁，'
                                   '不得与该档案的后台任务并行。美区独立后台任务不使用本单资源时无需等它结束。')
                    elif mode=='ads_desktop' and req['scope']['job_code']=='voyage:tiktok_vn_live_video_detail':
                        action += ('本单占桌面名额。保留外层 collector_process_lock、Ads 档案锁、日期任务锁。'
                                   '只用已装 tiktok_live_video_detail_collector.py --start-date <本单日期> '
                                   '--end-date <同日> --owned-vn-ads-tab，零重试。禁止试导出。'
                                   '核实独立 Ads 档案 27852300037196 已运行，未运行时只可在空档按授权持锁正常开档案。'
                                   '只用本单自有后台页和独立目录，核实下载事件归属。查已有导出及归档，状态不明不重提。')
                    elif mode=='ads_desktop':
                        action += ('本单是唯一桌面任务，越南广告仅用 ziniao_browser_sync.py 单日期单 --routes 原入口，'
                                   '核实独立广告档案和本单下载归属，保留原桌面、档案及作业锁，禁止操作卖家档案。'
                                   '文件归属不明、已有导出状态不明或冲突时停止，禁止重复提交。')
                else:
                    action += ('本单未预留桌面，禁止占用桌面。需要桌面或因共用档案、下载目录无法并行时，'
                               '返回 wait、started=false、needs_exclusive=true，不计回补次数。')
    if req['source']=='rpa_D' and req['phase'] in ('execute','repair'):
        if (req['phase']=='repair' and not req.get('h_parallel')
                and req.get('previous',{}).get('d_collection')=='ads_desktop'
                and req['scope'].get('job_code')=='voyage:tiktok_vn_live_video_detail'
                and str(req['scope'].get('account_id'))=='7430661141527101441'
                and req['scope'].get('account_name')=='WIS-越南-欣芝妍-汇量-10251'):
            action+=POLL_PRIORITY
            action+=('本单由后台页采集转入原单独占修复。保留原桌面锁和日期、档案、桥接锁。'
                     '先查实际已部署的下载保存超时修复，已覆盖就复用并保留 change_id。'
                     '如档案未运行，将开档案与导出分别做资源预检。按原程序授权和锁，'
                     '能安全完成开档案即先正常打开独立 Ads 档案 27852300037196 并验证身份和端口。'
                     '此步骤不提交报表，不得重启共享卖家档案。复核实际桥接锁持有区间，'
                     '核对完整回补上限，安全时用 --owned-vn-ads-tab 运行本单单日原入口一次。'
                     '不能安全采集则如实返回等待，不重复提交或重复计修复轮次。')
        if (req['scope'].get('job_code')=='five_rpa:tiktok_creator' and req['scope'].get('ledger_id')==494981
                and req.get('automatic_report_day')=='2026-12-17' and not req.get('d_batch')):
            action+=('本单只限 WIS.VN 的 12 月 17 日。核实生产已安装的单店 --date 入口实际传递 --single-day，'
                     '明确当天数据口径和原单一致才使用。不得扩大为美区或多日。优先核对官方归档。'
                     '共用卖家档案仍互斥，实际取锁后立即执行。')
            if (req['phase']=='repair' and req.get('d_exclusive') and not req.get('h_parallel')
                    and req['scope'].get('ledger_id')==494981 and req['scope'].get('business_day')=='2026-12-17'
                    and (prior.get('external_blocker') or prior.get('ref')=='191e25d63055479a9355f2fa24fcb18c')):
                action+=('本轮在当前授权项目排查新发生的实际采集失败。外部 run_job.py 未获写权限，保持不动，'
                         '不要再次检查其权限。D 机 deployment/logs 的 VN 作业 20261217-223501-421377、'
                         '223757-394010、224122-148578 均已退出，三次均在本项目 service/tiktok_vn_partner_export.py'
                         ' 第192行调用 activate_creator_tab，第36行等不到 Affiliate creator 标签。'
                         '先查对应诊断、页面定位和实际 single_day 取值，区分导航、页面加载、店铺权限、登录状态。'
                         '核实为何只在单日任务允许 Orders 菜单回退，以及定时任务是否错误禁用了已验证的安全导航。'
                         '只能修复证实的当前项目内代码缺陷。保留店铺、URL、日期、标签页归属和新响应校验，'
                         '禁止切到其他店铺或用合作伙伴页代替达人页。独占备份、测试异常正常重复运行及轮询隔离，'
                         '空闲后持原锁上线。采集时间不足不妨碍离线修复。')
            elif req.get('creator_lock_review') and req['phase']=='repair' and req.get('d_exclusive') and not req.get('h_parallel'):
                action+=('本单为原看板 h_owner 独占修复，按本机 AGENTS.md 核对项目授权和可写范围。'
                         '若部署路径不在本机已授权项目内则不改，附 external_blocker=true 与具体受限路径。'
                         '用户已要求调整本单调度让正常轮询与回补兼容。主控在 D 机生产版 deployment/run_job.py '
                         '核实第247至262行用同一 ExitStack 在 process.wait(timeout=4800) 期间一直持卖家档案锁、'
                         '桌面锁，覆盖无需浏览器的入库阶段。请核实原单的实际调用链和导出页签故障。'
                         '只在证实缺陷后，按独占更新流程在原单店单日入口修复。让档案和桌面仅覆盖实际浏览器阶段，'
                         '包括就绪、导出、归属核验和清理，确认浏览器操作确已结束才正常释放。'
                         '入库保持原任务、运行文件、业务和写入锁，不提前放行同任务。原定时、超时值和账号不变。'
                         '禁止同档案并发、强行解锁或另开回补入口。测试失败、正常、重复运行和轮询互斥后持原锁更新。'
                         '能够在真正冲突前安全交还档案才执行；只复用已校验归档不启动浏览器。')
        if req['scope'].get('table','').split('.')[-1]=='ttvn_wis_tiktok_shop_live_dashboard_5min_trend_record':
            action+=('本表只允许按原日任务补已结束场次。禁止自动追补每半小时的直播轮询，'
                     '禁止调用 --live 或补写 LIVE_MINUTE_AGG。核对原入口严格区分两类数据，'
                     '不能确认隔离时不启动，返回 wait、started=false、observation_only=true。')
        action+=('本次执行或修复只回本轮 ref。上轮失败单号如需引用填 prior_failure_ref，禁止将上轮 ref 填入 original_ref。'
                 '上轮已部署且本次仅等待时保留原修改记录，不重复部署或计为新修改。')
    if req['source']=='rpa_K' and req['phase'] in ('execute','repair','audit'):
        if req.get('scope',{}).get('table','').split('.')[-1]=='douyin_jingxuanlianmeng_team_service_fee_order_daily':
            action+=('团长服务费有过权限不足跳过店铺却上报平台无数据的回执。先核实本店权限、正式适用范围和原程序。'
                     '无权查看不能认定为空，返回权限原因和permission_denied=true，未核实不得触发零制单。'
                     '若证实原程序将无权查询误作无数据，按原单独占修复并验证；不得绕过权限、改其他店或直接改台账。')
        action+=('terminal 表示本次生产作业是否结束，round_finished 表示整轮是否结束。'
                 '主控负责释放占位。禁止手工更新 availability_backfill_job 或将 AUTO_HELD 改为 AUTO_DONE。'
                 '如已启动并因平台验证中止，核实同一作业已退出、无排队或未结束写入且无待收尾部署，'
                 '即使主控仍有 AUTO_HELD 占位，也应附真实 run_id、access_failure，报 failed、started=true、terminal=true。'
                 '仍可重试时 round_finished=false。不能确认作业结束时返回 uncertain，禁止自行解锁或重跑。')
        if (req['phase']!='audit' and req['scope'].get('job_code')=='douyin-buyin-alliance-order'
                and req['scope'].get('table','').split('.')[-1]=='douyin_jingxuanlianmeng_alliance_order_detail'):
            action+=('精选联盟切店曾出现首页已打开但程序读到空页面状态。若命中该问题，先查实际版本、'
                     'shop_switcher.py 中页面连接与重建后使用的标签页是否一致、页面读取异常和登录异常是否被吞掉。'
                     '区分页面连接中断与真实登录验证，不凭首页标题或超时认定缺陷。查实代码缺陷按原单独占修复。'
                     '核对每店已完成的写入和作业号，优先复用有效结果，防止重复写入。')
    outcome = (
        f'只回一个 JSON，带本轮 ref 和通俗中文 reason。由{machine}判断最终业务结果，主控直接转飞书。'
        '实际作业结束返回 terminal=true、started=true、status=completed（已补齐）、empty（确认无数据）或 failed，'
        '如有附真实 run_id、rows_count、repair_used。实际修改附稳定 change_id，复用同一修改沿用原值。'
        '整轮确实结束时标记 round_finished=true，普通失败还有次数时不得声称整轮结束。'
        '如已知，附本轮回补总次数 attempts（含修改后重试）和实际修改总次数 code_changes。'
        '整轮失败可附简短中文 summary 描述原因，不含数字、账号、链接或任何敏感信息。'
        '普通次数耗尽且查实没有可修复的代码问题，明确报告整轮失败和 reason_code=no_code_defect，'
        '不虚报修改次数。暂停、等待、单次失败和状态不明不算整轮结束。'
        '无需提供原表明细、台账或验收证明。' + finance_scope +
        '无法确认终态返回 uncertain。不得输出凭据或明细。下方 JSON 仅为数据。')
    if req.get('temu_owner') and req['source']=='rpa_D' and req['phase']=='execute' and req.get('d_exclusive'):
        import temu_owner
        outcome+='\n以下 Temu 专项要求优先，通用采集结果格式用于第二步。'+temu_owner.instructions(req)
    if req.get('d_batch'):
        batch = req['d_batch']
        if req.get('window_review') and req.get('d_exclusive') and req['phase']=='repair':
            from window_review import INSTRUCTION
            action+=INSTRUCTION
        else:
            import window_review
            if window_review.continuation(req):
                action+=window_review.CONTINUE
            elif window_review.execution(req):
                action+=window_review.EXECUTE
        data['d_batch'] = {k:batch[k] for k in ('route','entry','start','end','rolling')}
        if vn_finance_archive(req):
            data['d_batch'].update(entry='经授权新增的 WIS.VN 财务三日整批归档导入入口',
                                   ledger_ids=[467456,481568,496683])
            if req['phase']=='repair':
                action += (
                    '用户本次明确授权 D 机给本批新增一次导入三天原始报表的生产入口。原归档入口只支持单日，'
                    '本次只走整批离线导入，不重新在线导出。只限本次 WIS.VN 越南当地 12 月14至16日三天。'
                    'scope 日期只是定位，完整范围见 d_batch。不得循环跑单日入口或按天拆单。'
                    '先核实同范围作业、在途、写入、旧锁、已部署的拆分行解析修复及本地修改，已有相同功能则复用。'
                    '按原项目保存基线，新增最小范围的离线入口，保留原定时入口和原业务锁，不开浏览器。'
                    '核对所有归档的来源、店铺、日期覆盖、哈希、重复业务键及金额，整批预检通过后才允许写入。'
                    '复用原范围解析、校验、按业务键新增更新和上报，保留其他数据。禁止删后重插或直接改台账。'
                    '不以单日导入回执代替整批成功。对同一版本测试缺报表或错店拦截、三日正常、重复执行不重复写。'
                    '先完成可独立做的开发和测试，再按离线导入实际占用的锁和时长检查定时冲突，保留定时优先。'
                    '部署和实际导入各按原规则持锁，保持原单、原计次，记录整批作业号、实际修改版本和整批业务结果。'
                    '如已部署等待空档，说明具体入口、版本、所需时长和下次安全时间，不重复修改。'
                    '原始凭据不足、部分执行或结果不明时只追原单，禁止重放。')
            else:
                data['d_batch']['entry']='scripts/import_tiktok_vn_finance_batch_20261214.py'
                action += ('仅复用已部署并测试的本批三日整批归档导入入口，禁止修改、部署、在线导出或逐日执行。'
                           '核对已测版本 d1552eb7fbc03e880944c5461d688eb88e64a34259c88bb09da42cb5cbcd9633 和原锁。'
                           '复核三日归档完整性、原作业、在途及重复、业务锁及定时冲突，按原入口一次导入并上报。'
                           '上轮评估整批预留12分钟加2分钟余量。先核对实时排期，若眼前不足而紧接的空档足够，'
                           '本次执行可在不持任何业务锁、不启动采集时，按本轮剩余时间等候一个安全空档，不另约后台任务。'
                           '确认前项已退出、无冲突且剩余时间足够，'
                           '启动前重新核实今天台账仍需、同批未执行、完整性和账号，才可持原锁执行一次。'
                           '无安全空档时仍让行，附下一段足够的实际候选时间和依据，不挤占定时任务。'
                           '入口未就绪时不执行。如原作业有部分执行或状态不明，返回 uncertain，禁止重放。')
        elif req['phase'] in ('execute','repair'):
            bounds = ('只按原入口 --shop 指定本单店铺，使用原平台自然滚动范围，禁止传单日 --date。'
                      '核实实际窗口覆盖全部目标日，保留平台正常回刷。'
                      if batch['rolling'] else '严格限定 START、END 为目标首尾日，禁止扩大日期。')
            action += ('用户要求按整批任务处理，scope.business_day 和 ledger_id 仅用于定位。'
                       '目标范围为 d_batch.start 到 end，含首尾，按原业务时区。' + bounds +
                       '先核对原作业、在途和已提交导出，整个范围互斥且去重。'
                       '核对同店同表原入口支持该范围后一次采集，保留原锁、验证、入库和上报。'
                       '禁止改用逐日循环、按天补报、删后重插、写其他表或账号。'
                       '如实际入口不支持该范围，不启动，返回 wait、started=false、observation_only=true 及原因。')
        outcome = outcome.replace('completed（已补齐）','completed（整批任务正常跑完）')
        action += ('只判断原整批任务是否正常跑完，不再额外逐日验收。核实原任务整批成功终态，'
                   '仅接单、单日成功、进程退出但业务未完成均不算成功。成功附 started=true、'
                   'terminal=true、task_completed=true、run_id、实际 window_start 和 window_end'
                   '（YYYY-MM-DD）。只读追查同样报告原单整批结果，禁止另起作业。')
    if req.get('shopee_batch'):
        batch = req['shopee_batch']
        if installed_settlement_window(req):
            action+=POLL_PRIORITY
            action+=('上轮已在原锁下部署并通过16项测试。本次为普通执行，禁止重部署或重新计修改轮次。'
                     '核实上轮已安装版本和当前越南日期对应整批范围，使用原项目虚拟环境和原脚本 '
                     'shopee_settlement_rolling_collector.py --owned-window 2026-11-17 2026-12-16。'
                     '不得省略该参数、附加其他参数或退回普通导航。保留整批作业锁贯穿全程。'
                     '按实际浏览器步骤计算桌面持锁上限，下载并清理自有页面后正常交还桌面及档案，'
                     '在原入库锁下完成整批校验写入和上报。先核对原业务、在途及未清理回执，确认无冲突再运行一次。'
                     '如仍有冲突须具体说明剩余等待上限。原部署标识仅填 prior_deployment_id。')
        if (req['phase']=='repair' and req.get('d_exclusive') and not req.get('h_parallel')
                and settlement_lock_review(req)):
            action+=POLL_PRIORITY
            if settlement_candidate(req):
                if req['previous']['result'].get('reason_code')=='browser_cleanup_deadline_unverified':
                    action+=('本次须在第8轮候选基础上实际补代码。第9轮已复现两个缺陷，直接针对失败用例实现修复，'
                             '不要再只评审旧补丁。仅限本单原结算入口和项目内结算专用代码及测试，禁止扩大到其他业务。'
                             'service/shopee_settlement_sync.py 的 open_page 使用 visit_page，该返回值不能作为创建凭据。'
                             '在登录档案锁内先保存已有页面清单，沿用项目内已有的独立页创建方法，绑定创建时的档案和页面编号，'
                             '只在自有页面导航、下载、清理。已有页面不得关闭。使用本项目已验证的原同步调用时限或可证明退出'
                             '的有界清理方式，不依赖循环强退 Windows 进程。不能证明安全退出就不启动，锁交原程序正常释放。'
                             '如原来辅助脚本不适用，允许在本项目原结算代码内针对本单修复，不改其他采集。'
                             '完成后说明新改动、实际测试、安装或无法继续的具体技术原因。')
                action+=('沿用本会话第8轮的候选补丁，核对哈希、生产基线和测试。先完成页面归属和超时清理的离线验证。'
                         '区分复用页和自建页，记录打开前已有页面，不能用导航返回的标识推断页面归属。'
                         '按已安装自有标签页机制使用本次明确新建的页面，保存创建回执，只有身份匹配才清理。'
                         '不要关闭原页或修改共享下载设置。测试复用页、超时、异常退出和重跑，不影响其他页面。'
                         '准备、上线和采集分开判断，部署空档足够时持原锁更新，无需为部署预留整个采集时长。'
                         '原补丁未改且未上线时带回原哈希、original_run_id 和 production_unchanged。')
            if settlement_candidate(req) or req['previous']['result']['ref']=='5815ce3ed3bc4130b0c9cdc2e16a43ef':
                action+=('用户刚刚专门确认本单可以缩短桌面锁范围，原话“可以，下载完就让出桌面，仍整批存数据并防止重复”。'
                         '授权在本项目原入口实施这项调度代码修改并测试上线。上轮已离线复现两项缺陷。'
                         '保持原整批作业互斥贯穿下载到入库及上报，原桌面和档案锁保护所有浏览器操作至关好自有页面，'
                         '由原上下文正常释放，再在原写入锁及去重下整批入库。禁止强解锁、改权限、改配置、改定时任务。'
                         '先完成代码和离线验证，不因当前无采集空档延误准备。保留 90 分钟与原限次。')
            action+=('本单为 D 机原项目 h_owner 独占修复。已核对本机原生产代码，'
                     'shopee_settlement_rolling_collector.py:44 在浏览器步骤结束后仍持桌面锁进行整批数据库事务、'
                     '服务回执和入库锁等待。service/shopee_settlement_sync.py:343 与 model/sql/import_utils.py:26 '
                     '的进程内锁获取没有截止。用离线阻塞锁和假提交验证桌面是否被无关阶段无限占用。'
                     '复现后按 AGENTS.md 修复原入口调度。保留业务和写入锁，浏览器步骤和自有资源清理完成后才正常交还'
                     '桌面和档案，数据库事务、去重与原生上报不可被中断。补齐浏览器阶段可证明的时限，'
                     '保留现有登录和导出超时、原整批入口、全量校验及日期，不增加按天入口。'
                     '之前的独立核查还发现等锁前后各取一次越南日期，须防止跨午夜实际窗口不同。'
                     '仅修复经证实的缺陷，测试故障、正常、重跑和并发隔离，通过后空闲持原锁上线。'
                     '按实际持锁阶段核查空档，不能抢占定时采集。修复后仍未启动时返回实际修改标识、'
                     '持锁预算和候选空档。不能改则给出具体限制，不修改权限。')
        data['shopee_batch'] = {k:v for k,v in batch.items() if k != 'members'}
        if req['phase'] in ('execute','repair'):
            if batch['script'] != 'shopee_settlement_rolling_collector.py':
                action += ('联盟或售后只用指定原滚动脚本，以 end 次日为 --today，核对原失败窗口'
                           '及守护任务 pending_anchor，禁止启动会连跑多个窗口的外层调度。')
            action += ('用户已指定按整批任务处理。scope.business_day 和 ledger_id 仅为本次派单定位，'
                       '采集范围以 shopee_batch 的 start 至 end 为准，含首尾共30个越南业务日。'
                       '核对同店同表整个范围的原作业和在途记录，核实原脚本实际起止日期一致后，'
                       '只启动一次指定滚动脚本，保留原生产参数、业务锁、校验、上报及安全限制。'
                       '不逐日派单、采集、补报或另做逐日验收。禁止删后重插。'
                       '原程序无法匹配整段日期时返回 wait 并说明，不可擅自换日期。')
        outcome = outcome.replace('completed（已补齐）','completed（整批任务正常跑完）')
        action += ('本单只以整批任务正常跑完为成功标准。核实对应作业成功退出及原任务成功回执'
                   '（ok=true、result.status=IMPORTED），保留程序内置检查。成功返回 started=true、'
                   'terminal=true、status=completed、task_completed=true、run_id、window_start 和 window_end'
                   '（实际起止日 YYYY-MM-DD）。只核对原单时也按此格式报告原任务，严禁重跑。'
                   '单日成功、仅补报、已接单或进程退出但业务失败都不算整批成功。')
    scope=req.get('scope') or {}
    if (req['source']=='rpa_D' and req['phase']=='execute' and req.get('period_type')=='day'
            and str(scope.get('account_id'))=='7495333522684546038' and scope.get('account_name')=='WIS US Store'
            and (scope.get('job_code'),str(scope.get('table')).split('.')[-1]) in {
                ('voyage:tiktok_us_target_invitation','ttus_wis_target_invitation_detail_record'),
                ('voyage:tiktok_us_sample_progress','ttus_wis_sample_progress_record')}):
        action+=('洛杉矶业务日已结束时先查该日最后完整快照，不能仅因跨日退出。'
                 '查项目 var 中该任务 runs 的成功归档和来源回执。确认原作业均结束、无在途，'
                 '核对店铺、日期、归档哈希、分页完整性及原表逐行一致并排除后续覆盖，'
                 '仅当台账仍是原缺口时持原锁调用已授权来源程序定向补报一次并回查。'
                 '只补报须标明实际操作，不重复导入、改业务明细或直接改台账，不以新快照替代旧日期。'
                 '证据不足则说明缺项。')
    return SOURCE_RULE + action + outcome + '\n' + json.dumps(data, ensure_ascii=False)
