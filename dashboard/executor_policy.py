"""Shared rules for automatic collection jobs. Never use a timeout as proof of a failed write."""
import re

RULE = (
    '所有执行端遵守：平台明确账号或密码不匹配时立即停止该账号本单，禁止重试密码、改凭据、改码、部署，'
    '保留真实结果，回传 reason_code=invalid_credentials 和实际启动情况，不回传密码。'
    '本单实际拖拽滑块失败回传 access_failure=captcha、reason_code=slider_drag_failed，转原单独占排查。'
    '仅修官方登录、页面识别及会话恢复等已证实缺陷，禁止绕过验证。短信、本人验证、登录过期和限流按原规则区分。'
    '本轮整单从首次实际执行起最多90分钟，首次排队不计。重连、等待、核查、重试和修复共用原截止时间。'
    '将同一截止时间传给子程序、临时脚本和接续入口，禁止另定更短的整单时限或重新计时。'
    '查询修复经验也共用此时限。即使次数未用完，到期也不得重开同一缺口，只读追查并安全收尾。'
    '进度回报时间只用于查原单，不能作为停止条件。保留接口超时、平台限制、定时优先和生产锁。'
    '临近截止停止新操作，安全收尾并让出名额，'
    '回传原作业号、进程和写入、部署状态。不得强解锁、停止其他作业或把未明结果报为成功。'
    '相同查询连续两次无新证据，改查具体作业记录或返回明确阻断，禁止循环搜索文件。'
    '已证实代码缺陷直接转修复，附 needs_repair=true、defect_evidence（file、limitation、test），'
    '只读或普通单不越权改码。原入口必须删后重插时禁止写入，生产未变且未启动时附 '
    'reason_code=write_mode_conflict、started=false、production_unchanged=true。'
    '异常退出追查原单、原会话、进程、写入和部署，未确认不得重派。'
    '飞书仅由主控原最终队列发整轮回补和收支单生成结果，执行端不得自行推送。')
AUDIT = (
    '只读核对原接单进程、模型报错、原会话及其生产进程、写库和部署。'
    '有确切证据表明原会话已结束且未启动生产、无在途进程、未写库和未变更生产时，'
    '返回原 original_ref、status=not_started、started=false、production_unchanged=true、'
    'reason 和非空 evidence。存在运行或未收尾部署时返回 uncertain，不得解锁、重派或修改。')
PAUSE = '账号或密码不匹配，暂停该账号本单，保留真实结果，不重试或改码'


def audit_instruction(req):
    watch=req.get('expired_turn')
    if not watch:
        return AUDIT
    scope=('执行单已超时，只核对这一次执行。原会话 %s，第 %s 轮，开始时间戳 %s。'
           '先查执行端 executor-state/sessions.json 与 turns/对应会话.轮次.jsonl，核对完整调用、'
           '未结束的命令和进程树。检查实际生产目录的作业、写入与部署记录。'
           '不要循环遍历源码，不得仅凭会话停止、进程不存在或未找到作业认定没启动。'
           '遇到证据冲突回 uncertain 并列明缺项。' % (watch['session'],watch['turn'],watch['since']))
    if req['source']=='rpa_C':
        scope+=('优先查看本机 .agent-peer-bridge/rpa_C/executor-state。核对原命令中的实际运行目录，'
                '区分工作目录和桌面 D-DataCollector/D-DataCollector。以只读方式查相关 data/collector.sqlite '
                '的 task_runs。核实该时段该任务有无启动、未结束作业和对应子进程。'
                '证据带原轮日志摘要、命令分类、作业查询和进程结论，不得输出凭据。')
    if req['source']=='rpa_G':
        scope+=('核对 .agent-peer-bridge/rpa_G/executor-state 对应原轮和 G 机生产队列，'
                '查原任务号、店铺映射、业务日、写入及上报日志，不输出凭据。')
    return AUDIT+scope


def credentials(result):
    if not isinstance(result,dict) or result.get('status') in ('completed','empty'):
        return False
    code=str(result.get('reason_code') or '').strip().lower()
    if code in ('invalid_credentials','login.invalid_credentials','invalid_password',
                'incorrect_password','wrong_password','account_password_mismatch'):
        return True
    text=str(result.get('reason') or '')
    # Remove only the negated finding. A later explicit platform error still counts.
    text=re.sub(r'(?:未发现|未检测到|未见)[ \t]*(?:平台)?(?:明确)?(?:提示|显示|返回)?'
                r'[ \t:：“"]*(?:账[户号]|帐[户号]|用户名|密码|口令)'
                r'(?:或密码|和密码|密码|与密码|/密码)?(?:输入|填写|校验)?'
                r'(?:有误|不正确|不匹配|错误|不符)', '', text)
    if re.search(r'未确认|未证实|不是|并非|排除|未出现|可能|疑似|无法确定|上次|历史|已恢复|已修复|not invalid',text,re.I):
        return False
    return bool(re.search(r'\b(?:login\.)?invalid_credentials\b|'
                          r'(?:账[户号]|帐[户号]|用户名|密码|口令)(?:或密码|和密码|密码|与密码|/密码)?'
                          r'(?:输入|填写|校验)?(?:有误|不正确|不匹配|错误|不符)|'
                          r'\b(?:incorrect|wrong|invalid) (?:password|username or password)\b',text,re.I))


HEXI_HOLD = '用户暂停 I 机赫系聚光和蒲公英指定账号采集、重试及回补，保留原业务结果'


def hexi_collection_paused(row):
    if row.get('source_type')!='rpa_I':
        return False
    table=str(row.get('table_name','')).split('.')[-1]
    if table in ('xhs_juguang_collection_log','xhs_juguang_account_flow_daily'):
        code,account='hexi_181','-296168002517050651'
    elif table in ('xhs_pgy_order_batch','xhs_pgy_order_detail'):
        code,account='pg003','-91590456755470358'
    else:
        return False
    # Shared pg001 also includes 赫系 in its display text. Match exact identifiers only.
    return (str(row.get('account_id'))==account or
            any(str(row.get(k) or '').strip().lower()==code for k in ('source_account_code','account_code')) or
            bool(re.search(r'\b'+code+r'\b',str(row.get('account_name') or ''),re.I)))


def pause_reason(row):
    return HEXI_HOLD if hexi_collection_paused(row) else PAUSE


def pause(row,previous):
    if hexi_collection_paused(row):
        return True
    return credentials(row) or credentials(previous.get('result')) or previous.get('credential_pause')


def text_write_conflict(reason):
    """Only an explicit, mandatory delete/insert in the current entry is evidence."""
    text=str(reason or '')
    text=re.sub(r'禁止.{0,3}(?:先删除后插入|删除后重插|删后重插|先删后插)','',text)
    if re.search(r'禁止|已改为|已修复|已移除|已取消|可能|疑似|不确定|无法确认|不需要|无需|不再|并非|'
                 r'未发现|未使用|没有使用|假如|如果|权限不足|未采用|未执行删除|只读权限|登录失效|'
                 r'锁忙|等待锁|等待冷却|排队|不采用|不执行|未执行先|不使用|没有采用|待确认|未确认|'
                 r'不应|不能|不得|避免|无需|能否|是否|不允许|不可|不必|不支持|不要求',text):
        return False
    return bool(re.search(r'(?:生产入口|现有入口|原入口|生产程序|原程序|当前程序|现有程序|写入逻辑|入库逻辑|采集入口|原采集程序)'
                          r'[^。；\n]{0,40}?(?:必须|强制|执行|采用|使用|仍为|仍是|只能|需要|为)'
                          r'\s*(?:先删(?:除)?(?:后|再)(?:重新|重)?(?:插入?|写入)|删(?:除)?后重插|'
                          r'delete\s*(?:后|再|然后|->|\+)\s*(?:重新)?\s*insert|replace\s+into)',text,re.I))
