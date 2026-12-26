"""D WIS US: bind one official Temu approval to a verified desktop reservation."""
import json
import re
import time
from contextlib import closing
from datetime import datetime
from uuid import NAMESPACE_URL, uuid5

import task_budget
import temu_auto_approval as policy


def permitted(req, now):
    scope=req.get('scope') or {}
    today=datetime.fromtimestamp(now,policy.BEIJING).date().isoformat()
    return (req.get('source')==policy.SOURCE and req.get('phase')=='execute'
            and req.get('phase_contract')==3 and req.get('period_type')=='day'
            and not req.get('pilot') and not req.get('delivery') and not req.get('range_batch')
            and not req.get('d_batch') and req.get('automatic_report_day')==today
            and scope.get('business_day')==today and scope.get('table')==policy.BUSINESS_TABLE
            and scope.get('job_code')==policy.TASK and scope.get('account_name')==policy.ACCOUNT_NAME
            and scope.get('account_id')==policy.ACCOUNT_ID and type(scope.get('ledger_id')) is int
            and scope['ledger_id']>0 and isinstance(req.get('h_owner'),dict)
            and type(req['h_owner'].get('ordinary')) is int
            and 0<req['h_owner']['ordinary']<=3 and not task_budget.expired(req,now))


def approval_id(ref):
    return uuid5(NAMESPACE_URL,f'data-availability/{policy.PROTOCOL}/{ref}').hex


def build(req, packet, row, now):
    if (not permitted(req,now) or not req.get('temu_owner') or not req.get('d_exclusive')
            or req.get('h_parallel') or not packet.get('guard') or not packet.get('submission_started')
            or packet.get('receiver')!=policy.SOURCE or not policy.current_scope(row,now)
            or row['id']!=req['scope']['ledger_id'] or row['state']!='UNKNOWN'
            or policy.classify(row)[0]!='failed' or not req.get('baseline_reported')):
        return None
    stamp=policy.report_time(row.get('reported_at'))
    if (not stamp or stamp!=policy.report_time(req['baseline_reported'])
            or stamp.date().isoformat()!=row['period']
            or now-stamp.replace(tzinfo=policy.BEIJING).timestamp()<policy.GRACE):
        return None
    if (not re.fullmatch('[a-f0-9]{32}',req.get('ref') or '')
            or not re.fullmatch('req_[a-f0-9]{32}',packet.get('request_id') or '')
            or not re.fullmatch('[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}',packet.get('session') or '')):
        return None
    return dict(protocol=policy.PROTOCOL,decision='approved',check_id=approval_id(req['ref']),
                delivery_ref=req['ref'],session_id=packet['session'],delivery_request_id=packet['request_id'],
                source_type=policy.SOURCE,caller=policy.CALLER,target_database=policy.DATABASE,
                ziniao_store_id=policy.STORE_ID,region=policy.REGION,reported_at=str(stamp),
                table=policy.BUSINESS_TABLE,job_code=policy.TASK,account_name=policy.ACCOUNT_NAME,
                account_id=policy.ACCOUNT_ID,business_day=row['period'],ledger_id=row['id'])


def verified_approval(req,packet):
    with closing(policy.connect(policy.ENV,readonly=True)) as conn:
        row=policy.one(conn,f'SELECT {policy.LEDGER_COLUMNS} FROM {policy.TABLE} WHERE id=%s',
                       (req['scope']['ledger_id'],))
        data=build(req,packet,row,time.time())
        if not data:
            return None
        held=policy.one(conn,f"""SELECT id FROM {policy.JOB_TABLE}
            WHERE id=%s AND source_type=%s AND job_code=%s AND table_name=%s AND period=%s
            AND account_id=%s AND account_name=%s AND state='AUTO_HELD' AND active=1""",
            (req['ref'],policy.SOURCE,policy.TASK,policy.BUSINESS_TABLE,row['period'],
             policy.ACCOUNT_ID,policy.ACCOUNT_NAME))
        if (not held or held['id']!=req['ref'] or policy.target_rows(conn,row['period'])['rows_count']
                or policy.one(conn,f"""SELECT id FROM {policy.JOB_TABLE} WHERE id<>%s AND active=1
                        AND (source_type=%s OR (table_name=%s AND period=%s)) LIMIT 1""",
                        (req['ref'],policy.SOURCE,policy.BUSINESS_TABLE,row['period']))):
            return None
        return data


def _unique(pairs):
    if len(dict(pairs))!=len(pairs):
        raise ValueError('duplicate reply field')
    return dict(pairs)


def readiness(req):
    return dict(ref=req['ref'],status='wait',started=False,reason_code='temu_ready',
                ledger_id=req['scope']['ledger_id'],no_inflight=True,resources_free=True,login_ready=True)


def approve(client,req,packet,info,save):
    """Only a matching no-start reply may progress. A lost send is tracked, never repeated."""
    last=info.get('last_result') or {}
    if (packet.get('temu_delivery') or not req.get('temu_owner') or not permitted(req,time.time())
            or packet.get('audit') or packet.get('audit_needed') or packet.get('task_expired')
            or packet.get('stop_requested') or (packet.get('execution_watch') or {}).get('stop_requested')
            or not isinstance(last,dict) or type(info.get('turns')) is not int
            or type(info.get('queued')) is not int or type(last.get('exit_code')) is not int
            or info.get('session_id')!=packet.get('session') or info.get('turns')!=1
            or info.get('status')!='idle' or info.get('queued')!=0 or last.get('is_error')
            or last.get('exit_code')!=0):
        return False
    try:
        ready=json.loads(last.get('result',''),object_pairs_hook=_unique)
    except (TypeError,ValueError):
        return False
    expected=readiness(req)
    if ready!=expected or any(type(ready[key]) is not type(val) for key,val in expected.items()):
        return False
    approval=verified_approval(req,packet)
    if not approval or not permitted(req,time.time()):
        return False
    packet['temu_delivery']=dict(request_id=packet['request_id'],session=packet['session'],
                                 check_id=approval['check_id'],since=time.time())
    if packet.get('execution_watch'):
        packet['prior_watch']=packet.pop('execution_watch')
    packet.pop('observed_end',None)
    save(packet)
    if not permitted(req,time.time()):
        # No network call was made. Preserve the terminal evidence for the first turn.
        packet.pop('temu_delivery')
        if packet.get('prior_watch'):
            packet['execution_watch']=packet.pop('prior_watch')
        packet['observed_end']=time.time()
        save(packet)
        return False
    response=client.tool('send_message',peer=policy.SOURCE,session_id=packet['session'],
                         client_id=approval['check_id'],text=policy.approval_text(approval))
    if (response.get('id') and not response.get('error') and not response.get('is_error')
            and (response.get('result') or {}).get('session_id') in (None,packet['session'])):
        packet['temu_delivery']['approval_request_id']=response['id']
        save(packet)
    return True


def instructions(req):
    check=approval_id(req['ref'])
    ledger=req['scope']['ledger_id']
    ready=readiness(req)
    day=req['scope']['business_day']
    # episode_until bounds all rounds. It cannot replace this round's 90-minute budget.
    until=int(req.get('task_deadline') or 0)
    deadline=str(until) if until else 'FIRST_TURN_DEADLINE'
    return (
        '本单是 D 机 WIS US 的 Temu 当日快照。分两步处理，本轮只检查，禁止启动回补。'
        '独占桌面，先核实业务日、台账、定时冲突、无在途，确认安全后在原交互桌面运行下列登录检查一次。'
        '如有 FIRST_TURN_DEADLINE 占位符，只能替换为本轮首次实际开始时间加90分钟的 Unix 秒数。'
        '沿用更早的已知截止时间，无法确认时不要启动。\n'
        r"& 'D:\oversea.data.collector\.venv\Scripts\python.exe' -B "
        r"'D:\oversea.data.collector\temu_wis_us_preflight.py' "
        f'--day {day} --until {deadline}\n'
        '仅退出码0且有 WIS_US_LOGIN=identity_verified 才证明登录、店铺、区域已核实。'
        '检查成功不算回补成功。invalid_credentials 按账号密码错误立即停止本单。'
        'owner_login_pending 或 password_not_filled 并不代表密码错误。核对原档案、授权弹窗和紫鸟自动填充流程，'
        '本次预检不得重复提交或反复发码。已证实自动登录程序缺陷时按原单返回 collector_defect 和证据，'
        '在原授权及剩余修复次数内独占修复，保留采集前审批。仅平台确需本人验证时保留官方页面，'
        '按原规则返回真实阻断，不得代过。无权限或资源冲突返回具体原因。'
        '仅在上述检查通过且可以执行时，第一步只回以下完整 JSON，不附说明：'
        +json.dumps(ready,separators=(',',':'))+
        '。第二步仅在同一会话收到原看板发来的单行 TEMU_AUTO_APPROVAL= 消息且核对全部字段后，'
        '复核登录、台账、资源和剩余时间，按原锁使用下列已安装入口一次，入口仍须验真，禁止自行构造审批。'
        '以消息里的 session_id 替换 SESSION。最后按原派单 ref 和规范返回单次真实结果，'
        '注明 started、terminal、run_id、availability，失败不重放，结果不明只跟原单。\n'
        r"& 'D:\oversea.data.collector\.venv\Scripts\python.exe' -B "
        r"'D:\oversea.data.collector\temu_product_sales_daily_collector.py' "
        f'--repair-ledger-id {ledger} --ref {check} '
        r"--runtime-root 'D:\oversea.data.collector' --approval-session SESSION" + '\n')
