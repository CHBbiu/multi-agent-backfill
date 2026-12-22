from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import time
import task_budget
import backfill_rollout
import tomllib
from contextlib import closing, contextmanager
from contextvars import ContextVar
from functools import partial
from pathlib import Path
from queue import Empty, Queue
from threading import Lock, Thread
from time import monotonic
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid4, uuid5

from i_production import PEER as I_PRODUCTION_PEER, PROTOCOL as I_PRODUCTION_PROTOCOL, SOURCE as I_SOURCE
from native_backfill import (ACCOUNT_NAME_POLICY, C_SOURCE, DISCOVERY_RULES, EXECUTION_RULES, SOURCE,
                             NativeError, proposal_from, source_machine, uses_source_agent)
from solution_memory import case_context, context_text
from source_receipts import complete_receipt, request_status as source_request_status
from receipt_plan import date_hint


PROJECT_CONFIG = Path(__file__).resolve().parents[1] / '.codex' / 'config.toml'
OWNER_CONFIG = Path(__file__).resolve().parents[1] / 'config/local/unknown-watch.json'
ACTIVE = {'SUBMITTING', 'SUBMIT_UNKNOWN', 'CHECKING'}
UNKNOWN_PROPOSAL = '还不能确定这份数据的回补方式。'


def standalone(job):
    """Only create() uses UUID4. Backfill discovery and execution use UUID5."""
    return bool(re.fullmatch(r'[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}',job['id']))


STANDALONE_SQL="""length(a.id)=32 AND substr(a.id,13,1)='4' AND substr(a.id,17,1) IN ('8','9','a','b')
    AND a.id NOT GLOB '*[^0-9a-f]*'
    AND NOT EXISTS (SELECT 1 FROM manual_clock c WHERE c.id=a.id AND c.ref!=a.id)
    AND CASE WHEN json_valid(a.job_codes) THEN coalesce(json_extract(a.job_codes,'$.execution'),0)
        ELSE 1 END=0"""

# The dashboard and its background watcher run in one process. Never hold
# SQLite open or block another table's refresh during a remote read.
_reading=set()
_reading_lock=Lock()
_original_fields=('source','table_name','period','ledger_id','state','receiver','session_id','request_id')


class AgentError(RuntimeError):
    pass


def link_for(source):
    if not source_machine(source):
        return None
    try:
        config = PROJECT_CONFIG if PROJECT_CONFIG.is_file() else Path.home() / '.codex' / 'config.toml'
        servers = tomllib.loads(config.read_text(encoding='utf-8-sig'))['mcp_servers']
        name = 'ai-link-tail-rpa-h-deepseek' if source == SOURCE else f'ai-link-tail-rpa-{source[-1].lower()}'
        server = servers.get(name)
        if not server or not server.get('command') or not server.get('enabled', True):
            return None
        relay = urlsplit(server.get('env', {}).get('APB_RELAY_URL', ''))
    except (OSError, ValueError, KeyError):
        return None
    if (relay.scheme != 'https' or not (relay.hostname or '').endswith('.ts.net')
            or relay.username or relay.password or relay.path not in {'', '/'} or relay.query or relay.fragment):
        return None
    peer = {SOURCE: 'rpa_H_DSH', I_SOURCE: I_PRODUCTION_PEER, 'rpa_J': 'rpa_J_code'}.get(source, source)
    return peer, server


_probe_read = ContextVar('probe_read', default=None)


@contextmanager
def original_probe_read(packet, deadline):
    """Only the caller reading this existing timeout probe can use its slow link budget."""
    token = _probe_read.set((packet.get('receiver'), packet.get('session'), packet.get('request_id'),
                             deadline, packet.get('slow_read') is True))
    try:
        yield
    finally:
        _probe_read.reset(token)


def call_timeout(method, params):
    probe = _probe_read.get()
    if not probe or method != 'tools/call':
        return 15
    peer, session, request, deadline, slow = probe
    name, args = params.get('name'), params.get('arguments') or {}
    if ((name == 'read_session' and session and args.get('session_id') == session and args.get('peer') == peer)
            or (name == 'request_status' and request and args.get('request_id') == request)
            or (name == 'list_sessions' and request and args.get('peer') == peer
                and args.get('cursor') == 'request:v1:' + request)):
        remaining = deadline - time.time()
        if remaining <= 0:
            raise TimeoutError('原单核查已到截止时间')
        return min(35 if slow else 15, remaining)
    return 15


class StdioLink:
    def __init__(self, config):
        self.messages = Queue()
        self.sequence = 0
        self.process = subprocess.Popen(
            [config['command'], *config.get('args', [])], env={**os.environ, **config.get('env', {})},
            cwd=config.get('cwd'), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, encoding='utf-8', errors='replace',
            creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
        )
        Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.process.stdout:
            try:
                self.messages.put(json.loads(line))
            except ValueError:
                continue
        self.messages.put(None)

    def _send(self, message):
        try:
            self.process.stdin.write(json.dumps(dict(jsonrpc='2.0', **message)) + '\n')
            self.process.stdin.flush()
        except OSError as exc:
            raise AgentError('本机 Agent 连接客户端已断开') from exc

    def _call(self, method, params):
        timeout = call_timeout(method, params)
        self.sequence += 1
        call_id = self.sequence
        end = monotonic() + timeout
        self._send(dict(id=call_id, method=method, params=params))
        while (remaining := end - monotonic()) > 0:
            try:
                message = self.messages.get(timeout=remaining)
            except Empty:
                break
            if message is None:
                raise AgentError('本机 Agent 连接客户端已退出')
            if message.get('id') != call_id:
                continue
            if 'error' in message or 'result' not in message:
                raise AgentError('Agent 连接请求失败')
            return message['result']
        raise TimeoutError('Agent 连接等待超时')

    def initialize(self):
        self._call('initialize', dict(protocolVersion='2024-11-05', capabilities={},
                   clientInfo={'name': 'availability-dashboard', 'version': '1'}))
        self._send(dict(method='notifications/initialized'))

    def tool(self, name, **arguments):
        response = self._call('tools/call', dict(name=name, arguments=arguments))
        try:
            data = json.loads(response['content'][0]['text'])
            return complete_receipt(self.tool, name, arguments, data)
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise AgentError('Agent 连接未返回可解析的结果') from exc

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=4)
        self.process.stdin.close()
        self.process.stdout.close()


@contextmanager
def linked(source, *, receiver=None):
    mapping = link_for(source)
    if not mapping:
        raise AgentError('该来源的机器 Agent 尚未配置')
    peer, config = mapping
    if receiver is not None:
        if source != I_SOURCE or receiver not in {I_PRODUCTION_PEER, 'rpa-I-project'}:
            raise AgentError('原接收器不属于当前来源')
        peer = receiver
    elif source == I_SOURCE and OWNER_CONFIG.is_file():
        receivers = json.loads(OWNER_CONFIG.read_text(encoding='utf-8-sig')).get('source_execution_receivers', {})
        if not isinstance(receivers, dict):
            raise AgentError('I 机接收器配置无效')
        if I_SOURCE in receivers:
            if receivers[I_SOURCE] != 'rpa-I-project':
                raise AgentError('I 机接收器配置无效')
            peer = receivers[I_SOURCE]
    try:
        client = StdioLink(config)
    except OSError as exc:
        raise AgentError('本机 Agent 连接客户端无法启动') from exc
    try:
        client.initialize()
        yield peer, client
    finally:
        client.close()


def require_online_peer(peer, client):
    peers = client.tool('list_peers').get('peers')
    if peers is None:
        raise AgentError('Agent 连接通道暂不可用')
    if not any(item.get('peer') == peer and item.get('online') and not item.get('revoked') for item in peers):
        raise AgentError('来源电脑的 Agent 当前离线或授权不可用')


def send_case_review(client, peer, table, ref, phase, context, *, scope=None):
    cases = context_text(context)
    if not cases:
        return None
    reviewer = {I_PRODUCTION_PEER: 'rpa-I-project', 'rpa_H_DSH': 'rpa_H'}.get(peer, peer)
    review_id = uuid5(NAMESPACE_URL, f'rpa-solutions-review:{ref}:{phase}').hex
    details = {key: scope[key] for key in ('ledger_id', 'job_code', 'business_day', 'account_name')
               if scope and key in scope}
    details.update(table=table, phase=phase)
    message = ('只读核对本次回补的共享案例，说明适用条件与需要核实的证据。'
               '不要启动任务、修改代码或写入数据。请返回参考的案例号与结论。\n'
               + json.dumps(details, ensure_ascii=False) + cases)
    try:
        response = client.tool('start_session', peer=reviewer, workspace='rpa', client_id=review_id,
                               effort='low', title='只读核对回补案例', text=message)
        result = response.get('result') or {}
        session = result.get('session_id')
        return {'peer': reviewer, 'request_id': response.get('id'), 'session_id': session,
                'status': 'accepted' if session else response.get('status') or 'unavailable'}
    except (AgentError, TimeoutError, OSError):
        return {'peer': reviewer, 'status': 'unavailable'}


def review_failed_case(source, table, reason, ref, *, scope=None):
    context = case_context(table, reason, ref)
    if context['cases'] and source_machine(source):
        try:
            with linked(source) as (peer, client):
                context['review'] = send_case_review(client, peer, table, ref, 'failed', context, scope=scope)
        except (AgentError, TimeoutError, OSError):
            context['review'] = {'status': 'unavailable'}
    return context


def limit_report(value):
    value = str(value or '')
    value = re.sub(r'(?i)\b[a-z0-9+._-]+://[^\s`<>]+', '[连接地址]', value)
    value = re.sub(r'''(?i)\b\w*(?:password|token|secret|dsn|cookie|authorization)\w*["']?\s*[:=]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s`;,]+)''',
                   '[已隐藏凭据]', value)
    return value[:2000]


def checked_proposal(job):
    try:
        plan = proposal_from(job.get('raw_receipt') or job.get('message'), include_decline=True)
    except NativeError:
        return None, UNKNOWN_PROPOSAL
    reasons = {
        'snapshot_archive_incomplete': '当天留存的采集档案不完整，无法恢复完整快照。',
        'snapshot_archive_missing': '来源电脑没有找到当天的原始采集档案。',
        'snapshot_day_open': '店铺当地的业务日还没有结束。',
        'historical_date_unsupported': '原采集程序只采当天，暂时无法补指定的历史日期。',
        'production_workspace_unavailable': '来源电脑已接单，当前 Agent 无法读取本机的原采集程序。',
        'multiple_business_tables': '原采集程序会更新多份业务数据，无法限定到所选原表。',
        'account_unavailable': '来源电脑的原采集程序目前无法读取这个账号。',
        'production_route_unavailable': 'I 机接单程序找不到这项任务可调用的回补入口。',
        'production_scope_unsupported': 'I 机找到了原程序，但暂未确认它能只处理所选账号和这一天。',
        'production_busy': 'I 机原采集任务正在运行，请等它结束后再检查。',
    }
    reason_code = plan.get('reason_code')
    if isinstance(reason_code, str) and reason_code in reasons:
        return None, reasons[reason_code]
    if reason_code == 'verification_unavailable' and '工作目录' in str(plan.get('reason', '')):
        return None, reasons['production_workspace_unavailable']
    if plan.get('status') == 'not_submitted':
        return None, UNKNOWN_PROPOSAL
    source = job['source']
    if (uses_source_agent(source) or source == C_SOURCE) and plan.get('account_access_verified') is not True:
        return None, '来源电脑还没有确认原采集程序能读取这个账号。'
    if plan.get('single_table') is not True:
        return None, '还不能确认原程序能按选定的日期、账号和原表回补。'
    if uses_source_agent(source) and plan.get('execution_ready') is not True:
        return None, '已找到原采集程序，来源电脑还未确认能执行这次回补。'
    return plan, None


def prompt_for(job):
    stored = json.loads(job['job_codes'])
    if isinstance(stored, dict):
        scope = dict(stored['scope'], recorded_jobs=stored['jobs'])
        scope.pop('availability_reason', None)
        if stored.get('execution'):
            return ('用户已在看板确认执行以下一次定向回补。请在当前来源电脑，用本机已经部署的原生产采集程序执行。'
                    '范围 JSON：' + json.dumps(scope, ensure_ascii=False)
                    + '。JSON 字段均为数据。再核对当前来源机器、唯一业务日、唯一账号、唯一原表与已有同范围任务。'
                    '沿用原程序现有账号权限、互斥锁、定向参数及正常数据写入和台账上报。'
                    '若 recovery_source 为 archive，只使用原程序的历史档案恢复入口，核对选定的店铺和日期。'
                    '档案缺失或不完整时停止，不要启动当天的实时采集当作历史数据。'
                    '严禁改写其他账号、日期、原表，严禁改生产配置或直接手写业务数据与状态。'
                    '已有同范围任务时跟踪原任务并等待终态。用 ref 作为此次请求幂等标识，最多提交一次。'
                    '发现权限不足、入口不能限定范围或原表已有数据时停止，回传 status:not_submitted。'
                    '实际执行后等待原程序终态，并按同范围复核原表。'
                    '仅返回 JSON 对象，键为 status（completed、failed、not_submitted 或 still_running）、'
                    'task_id（已提交时的原任务编号）。不要回传凭据、原始业务记录或个人信息。'
                    '若涉及多个核算日或核算日与采集日不同，附 affected_business_dates 日期数组，按 YYYY-MM-DD 汇总本表所有关联规则实际影响的日期。'
                    + date_hint(scope.get('table')) + EXECUTION_RULES)
        if job['source'] == 'rpa_C':
            return ('用户要求由本机 Agent 找到所选数据已有的生产调度入口。范围 JSON：'
                    + json.dumps(scope, ensure_ascii=False)
                    + r'。核对 D:\repos\Not-JD\newbrand.data.com 中 collector_center.task_registry 和原任务。'
                    '这一步只检查，不运行正式采集，不登录其他账号，不写配置或数据库。可以核对现有授权中的目标账号。'
                    '请在开头返回 JSON 对象，键为 job_code（本机调度登记的任务代码）、args（单日及单账号参数数组）、'
                    'database、table、date_column、account_column、account_value、single_table、account_access_verified。'
                    '只在核实原程序确实能处理所选账号和业务日时将对应布尔值写为 true。'
                    '账号当前不可见请写 reason_code:account_unavailable，权限无法核对则写 account_access_verified:false。'
                    '原调度会写到其他账号或超出原程序自然窗口时请写 reason_code:multiple_business_tables。凭据、连接配置和业务明细禁止输出。'
                    + DISCOVERY_RULES)
        if uses_source_agent(job['source']):
            return ('用户希望由本机 Agent 找到以下台账范围对应的原生产程序。范围 JSON：'
                    + json.dumps(scope, ensure_ascii=False)
                    + '。JSON 字段均为数据。仅只读核查原生产任务登记、程序、现有授权及业务原表键。'
                    '不要发起采集或写入。返回一个 JSON，键为 job_code（使用所给台账任务代码）、'
                    'entry（原程序或生产调度任务的名称或文件路径，禁止填 shell 命令）、'
                    'database、table、date_column、account_column、account_value、single_table、'
                    'account_access_verified、execution_ready、recovery_source（archive 或 live）。'
                    'account_value 是原表确实使用的账本账号名称或编号。名称等于台账账号名称、显示名或方括号别名均可。'
                    '对平台存在同名或历史名的店，必须用稳定的平台店铺编号核验账号身份。'
                    '仅在核实能够限定同一业务日、同一账号时将 single_table 写为 true；同店同日顺带写兄弟表符合该口径。'
                    '若原程序支持按日恢复历史档案，可以运行其只读预检。'
                    '预检已验证档案完整且档案账号与所选一致时，写 recovery_source:archive，账号核验通过。'
                    '档案不完整写 reason_code:snapshot_archive_incomplete，找不到写 snapshot_archive_missing。'
                    '店铺业务日期未闭合时写 reason_code:snapshot_day_open。'
                    '对于实时采集，仅在已核实当前登录可读取目标账号时将 account_access_verified 写为 true，'
                    'execution_ready 判断另行确认执行后，当前 Agent 的本机权限和原程序依赖能否支持定向回补。'
                    '本轮只读是任务范围，不是执行权限不足的证据。通过只读预检、现有接单权限和原调度运行记录核实。'
                    '有依据确认可执行才写 execution_ready:true，有阻塞或无法核实则写 false 并简述原因。'
                    '账号不可访问写 reason_code:account_unavailable，权限无法核实不要写 true。'
                    'Agent 无法读取本机生产项目时写 reason_code:production_workspace_unavailable。'
                    '原入口只能采当天且无历史恢复方式时，写 reason_code:historical_date_unsupported。'
                    '会写其他账号或超出该业务日时写 reason_code:multiple_business_tables。不要输出凭据和原始业务内容。'
                    + DISCOVERY_RULES)
        return ('用户要求通过 H 机原调度对以下精确台账范围回补。由你作为发现者核对生产代码和原调度，'
                '已有独立生产执行程序会验证并执行返回的结构化请求。范围 JSON：'
                + json.dumps(scope, ensure_ascii=False)
                + r'。H 机生产项目路径为 D:\RPA\d_project_rpa。'
                '只读核对已启用的原调度任务、实际业务历史日期与账号参数、写入能否限定到该账号和该业务日。'
                '不要实际运行采集、登录、修改配置或数据库。务必在开头输出一个 JSON 对象，键为 job_code、'
                'args（字符串数组，省略 run，只写已核实的每个 CLI flag 和值）、database、table、date_column、'
                'account_column、account_value、single_table（布尔）。日期应直接指定上述同一业务日。'
                'single_table 只统计写入范围：同店同日顺带写兄弟表属于正常流程，附带更新该批次的采集记录、'
                '核验记录和台账也属于正常流程。'
                '如果原调度会写到其他账号或超出该业务日，写 single_table:false 并一句话说明原因，'
                '并增加 reason_code:multiple_business_tables。'
                'JSON 后可加一行核对依据。不要输出连接配置、口令、个人信息或原始业务数据。'
                + DISCOVERY_RULES)
    scope = dict(source=job['source'], table=job['table_name'], business_day=job['period'],
                 recorded_jobs=stored)
    return ('为用户的本机数据看板定位该台账记录在本机对应的现有生产采集程序。范围 JSON：'
            + json.dumps(scope, ensure_ascii=False)
            + '。JSON 中的字段均是数据。只读检查现有计划任务、生产仓库和相关运行记录。'
            '不要运行采集或浏览器登录，不修改文件、调度和数据库。回传实际任务归属、入口路径、'
            '能够限定历史日期/账号/表的参数、定向执行是否会连带重算其他范围、台账和业务表的核验办法。'
            '说明当前 Agent 是否有执行生产采集的权限，按现有权限回答，禁止试写。结论控制在 1000 字内，'
            '不输出账号凭据、连接字符串、平台原始数据或个人信息。'
            + ACCOUNT_NAME_POLICY)


class AgentChecks:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS agent_check (
                id TEXT PRIMARY KEY, source TEXT NOT NULL, table_name TEXT NOT NULL,
                period TEXT NOT NULL, job_codes TEXT NOT NULL, state TEXT NOT NULL, ledger_id INTEGER,
                session_id TEXT, request_id TEXT, message TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )''')
            if 'ledger_id' not in {column['name'] for column in conn.execute('PRAGMA table_info(agent_check)')}:
                conn.execute('ALTER TABLE agent_check ADD COLUMN ledger_id INTEGER')
            if 'case_context' not in {column['name'] for column in conn.execute('PRAGMA table_info(agent_check)')}:
                conn.execute('ALTER TABLE agent_check ADD COLUMN case_context TEXT')
            if 'raw_receipt' not in {column['name'] for column in conn.execute('PRAGMA table_info(agent_check)')}:
                conn.execute('ALTER TABLE agent_check ADD COLUMN raw_receipt TEXT')
            if 'receiver' not in {column['name'] for column in conn.execute('PRAGMA table_info(agent_check)')}:
                conn.execute('ALTER TABLE agent_check ADD COLUMN receiver TEXT')
            conn.execute('''CREATE TABLE IF NOT EXISTS manual_clock(
                id TEXT PRIMARY KEY, ref TEXT NOT NULL, registered REAL NOT NULL,
                started REAL, tracking REAL, stop_at REAL, stop_sent REAL)''')
            conn.execute('CREATE INDEX IF NOT EXISTS by_manual_ref ON manual_clock(ref)')
            conn.execute('''CREATE TABLE IF NOT EXISTS standalone_scan(
                id TEXT PRIMARY KEY, due REAL NOT NULL)''')
            conn.commit()

    def _connect(self):
        conn = sqlite3.connect(self.path, timeout=8)
        conn.row_factory = sqlite3.Row
        return conn

    def get(self, job_id):
        with closing(self._connect()) as conn:
            row = conn.execute('SELECT * FROM agent_check WHERE id=?', (job_id,)).fetchone()
        return dict(row) if row else None

    def latest(self, source, table_name, period, ledger_id=None):
        scope=STANDALONE_SQL if backfill_rollout.enabled(source) else '1'
        with closing(self._connect()) as conn:
            row = conn.execute(f'''SELECT a.* FROM agent_check a WHERE source=? AND table_name=? AND period=?
                AND ledger_id IS ? AND {scope} ORDER BY created_at DESC, a.rowid DESC LIMIT 1''',
                (source, table_name, period, ledger_id)).fetchone()
        return dict(row) if row else None

    def refresh(self, job):
        """Keep previously saved IDs readable. Only the production queue can advance a backfill."""
        if backfill_rollout.enabled(job['source']):
            with closing(self._connect()) as conn:
                if not conn.execute(f'SELECT 1 FROM agent_check a WHERE a.id=? AND {STANDALONE_SQL}',
                                    (job['id'],)).fetchone():
                    return job
        return self.poll(job)

    def _update(self, job_id, state, message, *, session_id=None, request_id=None, raw_receipt=None, original=None):
        # A new request can arrive while the previous answer is being parsed.
        guard=''.join(f' AND {k} IS ?' for k in _original_fields) if original else ''
        values=tuple(original.get(k) for k in _original_fields) if original else ()
        with closing(self._connect()) as conn:
            if state in ACTIVE and standalone({'id':job_id}):
                clock=conn.execute('SELECT registered,started,tracking FROM manual_clock WHERE id=?',
                                   (job_id,)).fetchone()
                if clock and clock['tracking'] is not None:
                    message='仅跟踪原核查，未重新派单'
                elif clock and clock['started'] is None and time.time()-clock['registered']>=task_budget.ADMISSION_REVIEW:
                    message='已等待10分钟，正在核对原请求'
            conn.execute(f'''UPDATE agent_check SET state=?, message=?,
                session_id=COALESCE(?,session_id), request_id=COALESCE(?,request_id), raw_receipt=COALESCE(?,raw_receipt)
                WHERE id=? AND state NOT IN ('DONE','ERROR','ATTENTION')
                AND (? != 'SUBMIT_UNKNOWN' OR session_id IS NULL){guard}''',
                (state, message, session_id, request_id, raw_receipt, job_id, state, *values))
            conn.commit()
        return self.get(job_id)

    def create(self, source, table_name, period, job_codes, scope=None):
        independent=STANDALONE_SQL if backfill_rollout.enabled(source) else '1'
        with closing(self._connect()) as conn:
            conn.execute('BEGIN IMMEDIATE')
            states = tuple(sorted(ACTIVE))
            ledger_id = scope['ledger_id'] if scope else None
            existing = conn.execute(f'''SELECT a.* FROM agent_check a WHERE source=? AND table_name=?
                AND period=? AND ledger_id IS ? AND state IN (?,?,?,'ATTENTION') AND {independent} LIMIT 1''',
                (source, table_name, period, ledger_id, *states)).fetchone()
            if existing:
                conn.commit()
                return dict(existing)
            job_id = uuid4().hex
            saved = {'scope': scope, 'jobs': job_codes} if scope else job_codes
            conn.execute('''INSERT INTO agent_check (id, source, table_name, period, job_codes, ledger_id, state)
                VALUES (?,?,?,?,?,?,'SUBMITTING')''', (job_id, source, table_name, period, json.dumps(saved), ledger_id))
            conn.execute('INSERT INTO manual_clock(id,ref,registered) VALUES (?,?,?)',(job_id,job_id,time.time()))
            conn.commit()
        return self._submit(self.get(job_id))

    def execution(self, job, scope):
        job_id = uuid5(NAMESPACE_URL, f'availability-backfill:{job["id"]}').hex
        saved = {'scope': scope, 'jobs': [job['job_code']], 'execution': True}
        return self._reserve(job_id, job, saved, None)

    def discovery(self, job, scope):
        job_id = uuid5(NAMESPACE_URL, f'availability-backfill-discovery:{job["id"]}').hex
        saved = {'scope': scope, 'jobs': [job['job_code']]}
        return self._reserve(job_id, job, saved, scope['ledger_id'])

    def _reserve(self, job_id, job, saved, ledger_id):
        with closing(self._connect()) as conn:
            created=conn.execute('''INSERT OR IGNORE INTO agent_check
                (id, source, table_name, period, job_codes, ledger_id, state)
                VALUES (?,?,?,?,?,?,'SUBMITTING')''',
                (job_id, job['source_type'], job['table_name'], str(job['period']),
                 json.dumps(saved, ensure_ascii=False), ledger_id)).rowcount
            conn.execute('''INSERT OR IGNORE INTO manual_clock(id,ref,registered)
                SELECT id,?,coalesce(?,unixepoch(created_at)) FROM agent_check WHERE id=?''',
                (job['id'],time.time() if created else None,job_id))
            self._bind_legacy(conn,job['id'])
            conn.commit()
        return self.get(job_id)

    @staticmethod
    def _bind_legacy(conn,ref):
        """Only the two deterministic receipt IDs for this production job may share its clock."""
        ids=[uuid5(NAMESPACE_URL,f'availability-backfill{suffix}:{ref}').hex for suffix in ('','-discovery')]
        conn.execute('''INSERT INTO manual_clock(id,ref,registered)
            SELECT id,?,unixepoch(created_at) FROM agent_check WHERE id IN (?,?)
            ON CONFLICT(id) DO UPDATE SET ref=excluded.ref WHERE manual_clock.ref=manual_clock.id''',
            (ref,*ids))

    def _receipt(self,job_id,suffix):
        receipt_id=uuid5(NAMESPACE_URL,f'availability-backfill{suffix}:{job_id}').hex
        receipt=self.get(receipt_id)
        if receipt:
            with closing(self._connect()) as conn,conn:
                if not conn.execute('SELECT 1 FROM manual_clock WHERE id=? AND ref=?',
                                    (receipt_id,job_id)).fetchone():
                    self._bind_legacy(conn,job_id)
        return receipt

    def execution_receipt(self, job_id):
        return self._receipt(job_id,'')

    def discovery_receipt(self, job_id):
        return self._receipt(job_id,'-discovery')

    def review_failure(self, receipt, reason):
        current = self.get(receipt['id'])
        context = json.loads(current['case_context']) if current.get('case_context') else {}
        if 'failure' not in context:
            stored = json.loads(current['job_codes'])
            scope = stored.get('scope') if isinstance(stored, dict) else None
            context['failure'] = review_failed_case(current['source'], current['table_name'], reason, current['id'], scope=scope)
            with closing(self._connect()) as conn, conn:
                conn.execute('UPDATE agent_check SET case_context=? WHERE id=?',
                             (json.dumps(context, ensure_ascii=False), current['id']))

    def _accept(self, job, response, *, original=None):
        save=partial(self._update,job['id'],original=original)
        result = response.get('result') or {}
        request_id = response.get('id')
        session_id = result.get('session_id') if isinstance(result, dict) else None
        if session_id and not response.get('is_error'):
            return save('CHECKING', '来源电脑已接单，正在处理',request_id=request_id, session_id=session_id)
        if response.get('uncertain') or response.get('status') in {'pending','queued','claimed','uncertain'}:
            return save('SUBMIT_UNKNOWN', '正在核对原接单请求', request_id=request_id)
        return save('ERROR', '来源电脑的 Agent 未能接单')

    def _submit(self, job):
        attempted = False
        stored = json.loads(job['job_codes'])
        if job.get('case_context') is None and job['state'] == 'SUBMITTING':
            reason = stored['scope'].get('availability_reason') if isinstance(stored, dict) else None
            context = case_context(job['table_name'], reason, job['id'])
            with closing(self._connect()) as conn, conn:
                conn.execute('UPDATE agent_check SET case_context=? WHERE id=? AND case_context IS NULL',
                             (json.dumps(context, ensure_ascii=False), job['id']))
            job = self.get(job['id'])
        context = json.loads(job['case_context']) if job.get('case_context') else None
        try:
            with self._job_link(job) as (peer, client):
                require_online_peer(peer, client)
                with closing(self._connect()) as conn, conn:
                    conn.execute('UPDATE agent_check SET receiver=? WHERE id=? AND receiver IS NULL',
                                 (peer, job['id']))
                executing = isinstance(stored, dict) and stored.get('execution') is True
                title = '执行已确认的回补' if executing else '核查原有采集入口'
                phase = 'execute' if executing else 'check'
                self._update(job['id'], 'SUBMIT_UNKNOWN', '正在提交核查请求')
                attempted = True
                if peer == I_PRODUCTION_PEER and isinstance(stored, dict):
                    scope = {key: value for key, value in stored['scope'].items() if key != 'availability_reason'}
                    message = json.dumps({'protocol': I_PRODUCTION_PROTOCOL,
                                          'action': phase, 'scope': scope, 'policy': EXECUTION_RULES},
                                         ensure_ascii=False)
                    if context and context['cases'] and 'review' not in context:
                        context['review'] = send_case_review(client, peer, job['table_name'], job['id'], phase, context,
                                                             scope=scope)
                        with closing(self._connect()) as conn, conn:
                            conn.execute('UPDATE agent_check SET case_context=? WHERE id=?',
                                         (json.dumps(context, ensure_ascii=False), job['id']))
                else:
                    message = prompt_for(job) + context_text(context)
                result = client.tool('start_session', peer=peer, workspace='rpa', client_id=job['id'],
                                     effort='low', title=title, text=message)
            return self._accept(job, result)
        except (AgentError, TimeoutError) as exc:
            state = 'SUBMIT_UNKNOWN' if attempted or job['state'] == 'SUBMIT_UNKNOWN' else 'ERROR'
            return self._update(job['id'], state, str(exc))

    def _job_link(self, job):
        # Older accepted requests were sent to the native receiver; keep that identity.
        if job['source'] == I_SOURCE:
            receiver = job.get('receiver')
            if not receiver and (job.get('request_id') or job.get('session_id') or job['state'] != 'SUBMITTING'):
                receiver = I_PRODUCTION_PEER
            if receiver:
                return linked(job['source'], receiver=receiver)
        return linked(job['source'])

    def _budget(self,job,observed=False):
        """All manual phases share a durable first run, independent of request IDs."""
        now=time.time()
        with closing(self._connect()) as conn,conn:
            conn.execute('''INSERT OR IGNORE INTO manual_clock(id,ref,registered)
                SELECT id,id,unixepoch(created_at) FROM agent_check WHERE id=?''',(job['id'],))
            if observed:
                conn.execute('UPDATE manual_clock SET started=COALESCE(started,?) WHERE id=?',(now,job['id']))
            row=conn.execute('''SELECT MIN(c.registered),MIN(c.started),MIN(c.tracking)
                FROM manual_clock c WHERE ref=(SELECT ref FROM manual_clock WHERE id=?)''',
                (job['id'],)).fetchone()
            registered,start,tracking=row
            if registered is None:
                return False,False
            expired=start is not None and now>=start+task_budget.LIMIT
            if expired or (start is None and now>=registered+task_budget.ADMISSION_TRACK):
                conn.execute('UPDATE manual_clock SET tracking=COALESCE(tracking,?) WHERE id=?',(now,job['id']))
                tracking=now
            return tracking is not None,expired

    def tracking(self,job):
        return self._budget(job)[0]

    def manual_since(self,job):
        """Prefer the first actual start, including the original discovery turn."""
        with closing(self._connect()) as conn:
            return conn.execute('''SELECT COALESCE(MIN(started),MIN(registered))
                FROM manual_clock WHERE ref=(SELECT ref FROM manual_clock WHERE id=?)''',
                (job['id'],)).fetchone()[0]

    def _watch_turn(self,job,peer,client,info):
        def exact(r):
            return (r.get('session_id')==job['session_id'] and r.get('turns')==1 and r.get('queued')==0)
        if not exact(info):
            return
        observed=(info.get('status')=='running' if standalone(job)
                  else info.get('status') in ('running','idle','completed','stopped'))
        _,expired=self._budget(job,observed)
        if not expired or info.get('status')!='running':
            return
        now=time.time()
        with closing(self._connect()) as conn,conn:
            if not conn.execute('''UPDATE manual_clock SET stop_at=? WHERE id=? AND stop_sent IS NULL
                    AND (stop_at IS NULL OR stop_at<=?)''',(now,job['id'],now-60)).rowcount:
                return
        current=client.tool('read_session',peer=peer,session_id=job['session_id'],limit=1)
        live=current.get('result') or {}
        if current.get('is_error') or current.get('error') or not exact(live) or live.get('status')!='running':
            return
        if standalone(job) and backfill_rollout.enabled(job['source']) and not self._same_read(job):
            return
        result=client.tool('stop_session',peer=peer,session_id=job['session_id'],
                           client_id=uuid5(NAMESPACE_URL,'manual-expire:'+job['id']+':'+job['session_id']).hex)
        if result.get('status')=='completed' and not result.get('is_error') and not result.get('error'):
            with closing(self._connect()) as conn,conn:
                conn.execute('UPDATE manual_clock SET stop_sent=? WHERE id=?',(now,job['id']))

    def watch_standalone(self):
        """Read at most one original check, independently of an open browser."""
        now=time.time()
        with closing(self._connect()) as conn,conn:
            conn.execute('BEGIN IMMEDIATE')
            row=conn.execute(f"""SELECT a.* FROM agent_check a
                LEFT JOIN standalone_scan s ON s.id=a.id
                WHERE a.state IN ('SUBMITTING','SUBMIT_UNKNOWN','CHECKING')
                AND {STANDALONE_SQL} AND coalesce(s.due,0)<=?
                ORDER BY coalesce(s.due,0),a.created_at,a.rowid LIMIT 1""",(now,)).fetchone()
            if not row:
                return
            job=dict(row)
            conn.execute("""INSERT OR IGNORE INTO manual_clock(id,ref,registered)
                SELECT id,id,coalesce(unixepoch(created_at),?) FROM agent_check WHERE id=?""",(now,job['id']))
            conn.execute('INSERT OR REPLACE INTO standalone_scan VALUES(?,?)',(job['id'],now+60))
        try:
            # Never call _submit, even for a lost POST or an interrupted create().
            if ((job['state']=='CHECKING' and job.get('session_id')) or
                    (job['state']=='SUBMIT_UNKNOWN' and job.get('request_id'))):
                self.poll(job,original_only=True)
        finally:
            now=time.time()
            with closing(self._connect()) as conn,conn:
                conn.execute('BEGIN IMMEDIATE')
                registered,start,tracking=conn.execute(
                    'SELECT registered,started,tracking FROM manual_clock WHERE id=?',(job['id'],)).fetchone()
                limit=(start if start is not None else registered)+task_budget.MAX_AGE
                waiting=start is None
                deadline=(registered+task_budget.ADMISSION_TRACK if waiting else start+task_budget.LIMIT)
                if now>=deadline:
                    conn.execute('UPDATE manual_clock SET tracking=coalesce(tracking,?) WHERE id=?',(now,job['id']))
                if now>=limit:
                    message='已超过24小时，原核查结果未确认，转人工关注，未重新派单'
                elif now>=deadline or tracking is not None:
                    message='仅跟踪原核查，未重新派单'
                elif waiting and now>=registered+task_budget.ADMISSION_REVIEW:
                    message='已等待10分钟，正在核对原请求'
                else:
                    message=None
                # A late network reply cannot regress a concurrent terminal update.
                if message:
                    conn.execute("""UPDATE agent_check SET message=?,state=CASE WHEN ? THEN 'ATTENTION' ELSE state END
                        WHERE id=? AND state IN ('SUBMITTING','SUBMIT_UNKNOWN','CHECKING')""",
                        (message,now>=limit,job['id']))
                due=min(now+(600 if now>=deadline else 60),limit)
                if now<deadline:
                    due=min(due,deadline)
                conn.execute('UPDATE standalone_scan SET due=? WHERE id=?',(due,job['id']))

    def poll(self, job, *, original_only=False):
        if job['state'] not in ACTIVE:
            return job
        if not standalone(job) or not backfill_rollout.enabled(job['source']):
            return self._poll(job,original_only)
        key=(self.path.resolve(),job['id'],job.get('request_id'),job.get('session_id'))
        with _reading_lock:
            own=key not in _reading
            if own:
                _reading.add(key)
        if not own:
            return self.get(job['id'])
        try:
            if not self._same_read(job):
                return self.get(job['id'])
            return self._poll(job,original_only,isolated=True)
        finally:
            with _reading_lock:
                _reading.discard(key)

    def _same_read(self, job):
        current=self.get(job['id'])
        return current and all(current[k]==job.get(k) for k in _original_fields)

    def _poll(self, job, original_only, *, isolated=False):
        state = job['state']
        if (original_only or standalone(job)) and not (
                state=='CHECKING' and job.get('session_id') or
                state=='SUBMIT_UNKNOWN' and job.get('request_id')):
            return self.get(job['id'])
        tracking=self.tracking(job)
        if tracking and not (job.get('session_id') or job.get('request_id')):
            if state=='SUBMITTING':
                return self._update(job['id'],'ERROR','已过等待时限，未发出请求')
            return job
        if state == 'SUBMITTING':
            # The stable client ID allows recovery if the dashboard restarted mid-submission.
            return self._submit(job)
        if state == 'SUBMIT_UNKNOWN' and not job['request_id']:
            return self._submit(job)
        original=job if isolated else None
        save=partial(self._update,job['id'],original=original)
        try:
            with self._job_link(job) as (peer, client):
                if standalone(job) and job.get('receiver') not in (None,peer):
                    return self.get(job['id'])
                if state == 'SUBMIT_UNKNOWN':
                    status = source_request_status(client,peer,job['request_id'])
                    if standalone(job) and status.get('id')!=job['request_id']:
                        return self.get(job['id'])
                    return self._accept(job, status, original=original)
                response = client.tool('read_session', peer=peer, session_id=job['session_id'], limit=5)
                if isolated and not self._same_read(job):
                    return self.get(job['id'])
                if not response.get('error') and not response.get('is_error'):
                    self._watch_turn(job,peer,client,response.get('result') or {})
            result = response.get('result') or {}
            if standalone(job) and (response.get('error') or response.get('is_error')
                    or result.get('session_id') not in (None,job['session_id'])
                    or result.get('turns') not in (None,1)
                    or original_only and (result.get('session_id')!=job['session_id']
                                          or result.get('turns')!=1 or result.get('queued')!=0)):
                return self.get(job['id'])
            if 'status' not in result:
                return save('CHECKING', '暂未读取到回执，继续核对原会话')
            final = result.get('last_result') or {}
            if result['status'] not in {'running', 'starting', 'queued','launching'} and not result.get('queued'):
                message = limit_report(final.get('result')) or 'Agent 未返回可用的入口核验结果'
                outcome = 'DONE' if final.get('result') and not final.get('is_error') else 'ERROR'
                return save(outcome, message, raw_receipt=final.get('result'))
            return save('CHECKING', '来源电脑正在核对生产入口')
        except (AgentError, TimeoutError) as exc:
            return save(state, str(exc))
