"""Contract for new I-machine repairs. Existing isolated jobs keep their own contract."""
import re
from pathlib import PureWindowsPath

from git_repair_contract import sha

MODE = 'local-tested-v1'
ROOT = PureWindowsPath('D:/RPA-audit/safe-update-v2-20261212')
TOOL = dict(mode=MODE, script=str(ROOT/'Update-RpaCode.ps1'),
            python_entry=str(ROOT/'tools/safe_update.py'), proof=str(ROOT/'tools/dispatch_proof.py'))
TESTS = ('failure_case', 'normal_case', 'idempotency')


def active(req):
    return (req.get('source') == 'rpa_I' and req.get('git_repair_required') is True
            and req.get('git_repair_tool') == TOOL)


def select_tool(packet, default):
    if packet['source'] != 'rpa_I':
        return default
    patch = packet['previous'].get('patch')
    if packet['phase'] == 'prepare_repair' or (isinstance(patch, dict)
                                               and patch.get('local_update')):
        return TOOL.copy()
    return default


def prepared(req, result):
    if not isinstance(result, dict) or result.get('status') != 'prepared':
        return False
    proof, tests = result.get('local_update'), result.get('tests')
    if not isinstance(proof, dict) or proof.get('mode') != MODE or not isinstance(tests, dict):
        return False
    case = proof.get('case')
    if not sha(case, 32) or not re.fullmatch('[a-z_]+', str(proof.get('project') or '')):
        return False
    scope = req['scope']
    plan = req['previous'].get('plan') or result.get('plan')
    if (not isinstance(plan, dict) or plan.get('account_value') in (None, '')
            or proof.get('account') != str(plan['account_value'])
            or proof.get('project') in ('pgy','tiktok')
            or proof.get('table') != scope['table'].split('.')[-1]
            or proof['table'] == 'xhs_merchant_monthly_bill_detail'
            or proof.get('period') != str(scope['business_day'])
            or proof.get('ledger_id') != scope['ledger_id']
            or proof.get('stage') != 'tests_passed'
            or not isinstance(result.get('patch_root'), str)
            or PureWindowsPath(result['patch_root']) != ROOT/'private/candidates'/case/'repository'):
        return False
    files, hashes = result.get('files'), proof.get('hashes')
    if (not isinstance(files,list) or not files or not all(isinstance(f,str) for f in files)
            or not isinstance(hashes,dict) or set(hashes)!=set(files) or len(hashes)!=len(files)):
        return False
    for pair in hashes.values():
        if (not isinstance(pair,dict) or not sha(pair.get('before'),64)
                or not sha(pair.get('after'),64) or pair['before']==pair['after']):
            return False
    for key in TESTS:
        test = tests.get(key)
        if (not isinstance(test,dict) or test.get('revision') != result.get('revision')
                or test.get('tree_quiescent') is not True or test.get('result') != 'PASS'
                or type(test.get('exit_code')) is not int or test['exit_code'] != 0
                or not sha(test.get('driver_sha256'),64)):
            return False
    return True


def terminal_proof(req, result):
    patch = req['previous']['patch']
    proof = result.get('local_update')
    stage = {'completed':'business_verified','failed':'rolled_back'}.get(result.get('status'))
    if not stage or not isinstance(proof,dict) or not prepared(req,patch):
        return False
    original = patch['local_update']
    side = 'after' if stage=='business_verified' else 'before'
    return (all(proof.get(k)==original[k] for k in
                ('mode','case','project','ledger_id','account','table','period'))
            and proof.get('stage') == stage and proof.get('tree_quiescent') is True
            and proof.get('base') == patch['base'] and proof.get('revision') == patch['revision']
            and proof.get('reference') == req['ref'] and proof.get('run_id') == result.get('run_id')
            and proof.get('disk') == {k:v[side] for k,v in original['hashes'].items()})


PREPARE = (
    'I 机本轮只准备本地 Git 修复，不改生产文件、不运行采集。先复现代码缺陷，环境故障不要造补丁。'
    '用 git_repair_tool.script 的 lookup 和 prepare-b 保存当前原版 A、生成最小修复提交 B。'
    'PowerShell 不可用时按该脚本的 Python 参数运行 python_entry。用实际表名、业务日和 plan.account_value。'
    '无需人工分类旧批次，不上传 Git，不要求独立签名。蒲公英、TikTok 和商家月账单暂缓。'
    '按 README 对同一 B 用 test 验证 failure_case、normal_case、idempotency。'
    '通过后运行 Python -I -S -B 加 git_repair_tool.proof 路径和 --case 编号 --ledger 台账编号，'
    '原样合并输出字段，另附 ref、reason、defect_evidence、plan（含 database、table、account_column、'
    'account_value、date_column、entry、locking）。没有真实证据不得声明 prepared。'
)
EXECUTE = (
    'I 机本轮只允许部署 previous.patch.local_update.case 指定的本地 Git B，不重新修码、不上传、不另行签名。'
    '先核实历史次数、在途作业、登录、目标和上次执行记录，复用同 ref 作业。核对 case-status 和原版未变，'
    '再用 git_repair_tool.script 的 deploy --case 编号。任务占锁而未部署返回 wait、started=false；'
    '已部署不得重复上线。按原生产入口只运行一次，核对来源记录、原表和新台账。'
    '确认终态且进程结束后，按 README 用 finish-external 提交真实验收 JSON，另含整数 ledger_id、'
    'reference=本轮 ref 和 run_ref=实际 run_id。失败只恢复本次文件，不回滚数据库。'
    '用 Python -I -S -B 加 git_repair_tool.proof 路径和 --case 编号 --ledger 台账编号读取终态，'
    '原样附 local_update。已部署但执行、核验或恢复结论不明时只返回 uncertain，禁止重跑。'
)
AUDIT = (
    'I 机只读核对 previous.patch.local_update.case 和原作业。用 Python -I -S -B 加 git_repair_tool.proof '
    '路径和 --case 编号 --ledger 台账编号读取原 local_update，reference 必须是 original_ref。'
    '禁止重新执行或回退。已部署但结果未确认、证明缺失或有冲突时返回 uncertain。'
)
