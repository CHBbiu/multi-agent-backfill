"""Evidence required for opted-in isolated Git repairs; legacy routes remain unchanged."""
import re
from pathlib import PurePosixPath, PureWindowsPath


def sha(value, length=40):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{'+str(length)+'}', value) is not None


def command_proof(record, revision, *, success=False):
    return (isinstance(record,dict) and record.get('revision')==revision
            and record.get('stage')=='terminal' and record.get('tree_quiescent') is True
            and type(record.get('exit_code')) is int and sha(record.get('log_sha256'),64)
            and (not success or record['exit_code']==0 and record.get('result')=='PASS'))


def valid_prepared(result):
    proof = result.get('git_repair')
    if not isinstance(proof, dict) or proof.get('protocol') != 'git-repair/v1':
        return False
    if proof.get('stage') != 'prepared' or proof.get('source_unchanged') is not True:
        return False
    for key in ('base', 'revision', 'patch_root', 'files', 'tests'):
        if proof.get(key) != result.get(key):
            return False
    if not sha(proof.get('base')) or not sha(proof.get('revision')) or proof['base'] == proof['revision']:
        return False
    if not isinstance(proof.get('tests'),dict) or not all(
            command_proof(proof['tests'].get(k),proof['revision'],success=True)
            for k in ('failure_case','normal_case','idempotency')):
        return False
    source = proof.get('source_root')
    if not isinstance(source, str) or not any(p.is_absolute() for p in (PurePosixPath(source), PureWindowsPath(source))):
        return False
    files, manifest = proof.get('files'), proof.get('file_manifest')
    if (not isinstance(files, list) or not files or not all(isinstance(f, str) for f in files)
            or len(set(files)) != len(files) or not isinstance(manifest, dict) or set(files) != set(manifest)):
        return False
    snapshots, original = proof.get('snapshot_files'), proof.get('source_sha256')
    if (not isinstance(snapshots, list) or not all(isinstance(f,str) for f in snapshots)
            or len(set(snapshots)) != len(snapshots) or not isinstance(original,dict)
            or set(snapshots) != set(original) or not set(files) <= set(original)
            or not all(sha(h,64) for h in original.values())
            or any(not isinstance(manifest[f],dict) or manifest[f].get('before_sha256') != original[f] for f in files)):
        return False
    return all(isinstance(m, dict) and sha(m.get('before_sha256'), 64) and sha(m.get('after_sha256'), 64)
               for m in manifest.values())


def terminal_proof(req, result):
    if not req.get('git_repair_required') or not req.get('previous', {}).get('patch'):
        return True
    prepared = req['previous']['patch']
    if not valid_prepared(prepared):
        return False
    original, actual = prepared['git_repair'], result.get('git_repair')
    if not isinstance(actual, dict) or actual.get('protocol') != 'git-repair/v1' or actual.get('source_unchanged') is not True:
        return False
    if any(actual.get(k) != original.get(k) for k in
           ('base', 'revision', 'source_root', 'patch_root', 'files', 'file_manifest', 'snapshot_files', 'source_sha256')):
        return False
    if actual.get('reference') != req.get('ref'):
        return False
    for phase in ('business','verification'):
        record = actual.get(phase)
        if not command_proof(record,original['revision']):
            return False
    if result.get('status') == 'completed':
        return actual.get('stage') == 'kept' and all(actual[p]['exit_code']==0 for p in ('business','verification'))
    if result.get('status') != 'failed' or actual.get('stage') != 'rolled_back':
        return False
    rollback = actual.get('rollback')
    return (isinstance(rollback, dict) and sha(rollback.get('commit'))
            and rollback['commit'] not in {original['base'], original['revision']}
            and rollback.get('tree_verified') is True
            and rollback.get('restored_sha256') == original['source_sha256'])


PREPARE_RULES = (
    '先按git_repair_tool核对已安装工具路径和SHA256，使用其指定Python；缺失或不匹配不执行，不另造工具。'
    '本单启用 git-repair/v1。禁止原地热修，禁止 stash/reset/clean 或提交别人工作区的改动。'
    '先核对现有Git状态，采用隔离worktree或只含明确代码清单的working_tree_snapshot作为基线；'
    '生产原目录、索引、分支和权限不改，凭据、配置、日志、报表不得提交。'
    '仅已复现代码缺陷进入修复；缺原单、网络或平台出数问题不能制造补丁。'
    '本轮不得生产写入。使用已安装的git_repair.py先snapshot留存明确代码清单的基线，'
    '在隔离目录生成单个修复提交，再prepare登记该提交，再逐项test执行failure_case、normal_case、idempotency。'
    '三项真实测试全部通过后读取status返回证明；测试不得使用生产写入。'
    '核实隔离运行仍复用原配置、登录Profile、业务锁、库表和账户日期绑定，不得新建绕过锁的入口。'
    '测试通过返回status=prepared、base、revision、patch_root、files、tests、plan、defect_evidence，'
    '并附git_repair=工具完整prepared状态，含source_root/source_unchanged、file_manifest。'
    'prepared只证明修复可运行，不表示已回补。后续失败只在该隔离目录git revert本次提交；'
    'HEAD或文件被别人改过、进程未静止、还原不完整均保留占位，不覆盖冲突。'
)

EXECUTE_RULES = (
    '本单使用previous.patch的git-repair/v1修复。必须调用共用git_repair.py的run，'
    '以本轮ref去重；实际命令只能是已核实的原定向入口，工作目录为隔离patch。'
    '执行前验证原登录Profile、业务锁和配置绑定；不满足则不启动。'
    '另外提供只读业务验收命令，必须核对原表缺口、来源运行记录和原台账，不能只看进程退出码。'
    '成功保留隔离Git修复提交；生产推广另行持原锁核对文件版本，不能覆盖原目录未提交修改。'
    '明确失败且完整进程树已结束时，由工具git revert本次隔离提交，并核对完整基线tree及文件哈希。'
    '此revert是本阶段唯一允许的代码变更。断线/未知/仍在运行不回退、不重复执行、不释放占位。'
    '返回git_repair工具完整kept或rolled_back状态；rolled_back须含rollback.commit/tree_verified/restored_sha256。'
    '若工具停在uncertain或冲突，返回uncertain，不得声称已还原。业务写入不会随Git回退，按原业务键另行核验。'
)
