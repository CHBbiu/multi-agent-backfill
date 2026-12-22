"""Code-only repair snapshots. Never mutates or deploys to the source project.

Protocol: git-repair/v1. Only an owned Windows Job proves execution quiescence;
other platforms support snapshot/prepare/status but fail closed for execution.
Manifests, durable journals and command logs live OUTSIDE the tracked patch.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import ctypes
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import time
import uuid


PROTOCOL = 'git-repair/v1'
TEST_NAMES = ('failure_case', 'normal_case', 'idempotency')
CODE_SUFFIXES = {'.py', '.js', '.ts', '.tsx', '.jsx', '.go', '.rs', '.java', '.cs',
                 '.c', '.h', '.cpp', '.hpp', '.sh', '.ps1', '.sql'}
FORBIDDEN = re.compile(r'(^|[._-])(config|settings|secret|secrets|credential|credentials|'
                       r'password|token|tokens|env|data|cache|logs?|backup|profile)([._-]|$)', re.I)


class RepairError(RuntimeError):
    pass


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _atomic(path, value):
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    with temporary.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _env():
    result = {k: v for k, v in os.environ.items() if not k.upper().startswith('GIT_')}
    result.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                  GIT_OPTIONAL_LOCKS='0', PYTHONDONTWRITEBYTECODE='1')
    return result


def _git(root, *args, check=True):
    result = subprocess.run(['git', '-c', 'user.name=Isolated Repair', '-c',
        'user.email=isolated-repair@invalid', '-c', 'commit.gpgsign=false', '-c',
        'core.autocrlf=false', '-c', 'core.hooksPath=' + os.devnull,
        '-C', str(root), *args], env=_env(), capture_output=True)
    if check and result.returncode:
        raise RepairError('Git command failed: ' + result.stderr.decode('utf-8', 'replace'))
    return result


def _git_text(root, *args):
    return _git(root, *args).stdout.decode('utf-8').strip()


def _no_links(path):
    for item in (path, *path.parents):
        if item.is_symlink() or (hasattr(item, 'is_junction') and item.is_junction()):
            raise RepairError('Symlink/junction paths are forbidden')


def _relative(value):
    if not isinstance(value, str) or not value or '\\' in value or ':' in value:
        raise RepairError('Expected a portable relative code path')
    path = PurePosixPath(value)
    if path.is_absolute() or str(path) != value or any(p in ('..', '.') or p.startswith('.') for p in path.parts):
        raise RepairError('Unsafe path')
    if path.suffix.lower() not in CODE_SUFFIXES or any(FORBIDDEN.search(p) for p in path.parts):
        raise RepairError('Only explicit code paths; configuration, secrets and data are forbidden')
    return value


def _files(root, names):
    result = {}
    for name in names:
        _relative(name)
        path = root / name
        _no_links(path)
        if not path.is_file() or not path.resolve().is_relative_to(root.resolve()):
            raise RepairError('Code file missing or outside root: ' + name)
        result[name] = _sha(path.read_bytes())
    return result


def _source_git(root):
    head = _git(root, 'rev-parse', '--verify', 'HEAD', check=False)
    index = _git(root, 'rev-parse', '--git-path', 'index', check=False)
    index_path = None
    if not index.returncode:
        index_path = Path(index.stdout.decode().strip())
        if not index_path.is_absolute():
            index_path = root / index_path
    return {'head': head.stdout.decode().strip() if not head.returncode else None,
            'index_sha256': _sha(index_path.read_bytes()) if index_path and index_path.is_file() else None}


def _source_unchanged(state):
    try:
        source = Path(state['source_root'])
        return (_files(source, state['snapshot_files']) == state['source_sha256'] and
                _source_git(source) == state['source_git'])
    except (OSError, RepairError):
        return False


def _isolated_repository(patch):
    git_dir = patch / '.git'
    _no_links(git_dir)
    if not git_dir.is_dir():
        raise RepairError('Isolated repository must own its .git directory')
    for root, directories, files in os.walk(git_dir, followlinks=False):
        for name in directories + files:
            _no_links(Path(root) / name)
    if (git_dir / 'objects' / 'info' / 'alternates').exists():
        raise RepairError('External Git object stores are forbidden')
    top = Path(_git_text(patch, 'rev-parse', '--show-toplevel')).resolve()
    actual_git = Path(_git_text(patch, 'rev-parse', '--absolute-git-dir')).resolve()
    if top != patch.resolve() or actual_git != git_dir.resolve():
        raise RepairError('Git repository redirects outside isolated patch')


def _load(patch_root):
    patch = Path(patch_root).absolute()
    _no_links(patch)
    if patch.name != 'patch' or not re.fullmatch('[0-9a-f]{32}', patch.parent.name):
        raise RepairError('Expected isolated <32hex>/patch')
    try:
        state = json.loads((patch.parent / 'manifest.json').read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise RepairError('Missing/invalid isolated manifest') from exc
    if state.get('protocol') != PROTOCOL or Path(state.get('patch_root', '')).resolve() != patch.resolve():
        raise RepairError('Manifest identity mismatch')
    if patch.resolve().is_relative_to(Path(state['source_root']).resolve()):
        raise RepairError('Patch must be outside source project')
    _isolated_repository(patch)
    return patch, state


def _save(patch, state):
    state['source_unchanged'] = _source_unchanged(state)
    _atomic(patch.parent / 'manifest.json', state)


@contextmanager
def _lock(patch):
    path = patch.parent / 'operation.lock'
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError as exc:
        raise RepairError('Operation active or crashed; inspect journal before recovery') from exc
    try:
        os.write(descriptor, str(os.getpid()).encode())
        os.fsync(descriptor)
        yield
    finally:
        os.close(descriptor)
        path.unlink()


def snapshot(source_root, storage_root, files):
    source = Path(source_root).absolute()
    storage = Path(storage_root).absolute()
    _no_links(source)
    _no_links(storage)
    if not source.is_dir() or storage.resolve().is_relative_to(source.resolve()):
        raise RepairError('Snapshot storage must be outside source project')
    names = sorted(files)
    if not names or len(set(names)) != len(names):
        raise RepairError('Explicit nonempty unique code allowlist required')
    hashes = _files(source, names)
    source_git = _source_git(source)
    patch = storage / uuid.uuid4().hex / 'patch'
    patch.mkdir(parents=True, exist_ok=False)
    for name in names:
        target = patch / name
        target.parent.mkdir(parents=True, exist_ok=True)
        data = (source / name).read_bytes()
        if _sha(data) != hashes[name]:
            raise RepairError('Source changed during snapshot')
        target.write_bytes(data)
    _git(patch, 'init')
    _git(patch, 'add', '--', *names)
    _git(patch, 'commit', '-m', 'Baseline of current source bytes; pre-existing changes are not this repair')
    base = _git_text(patch, 'rev-parse', 'HEAD')
    state = {'protocol': PROTOCOL, 'source_root': str(source.resolve()), 'patch_root': str(patch.resolve()),
             'source_head': source_git['head'], 'source_git': source_git, 'source_sha256': hashes,
             'source_check_scope': 'snapshot_files, git_head, git_index_bytes; no source writes',
             'snapshot_files': names, 'base': base, 'revision': None, 'files': [], 'file_manifest': {},
             'tests': {}, 'stage': 'snapshot', 'rollback': {'commit': None, 'tree_verified': False,
             'restored_sha256': {}}, 'source_unchanged': True}
    _save(patch, state)
    return state


def _verify(patch, state, changed_files=None):
    _isolated_repository(patch)
    base = state.get('base')
    if not isinstance(base, str) or not re.fullmatch('[a-f0-9]{40,64}', base):
        raise RepairError('Missing/invalid baseline')
    baseline = _git(patch, 'cat-file', '-t', base, check=False)
    if baseline.returncode or baseline.stdout.strip() != b'commit':
        raise RepairError('Baseline commit does not exist')
    if _git_text(patch, 'status', '--porcelain=v1', '--untracked-files=all', '--ignored'):
        raise RepairError('Patch worktree must be completely clean')
    revision = _git_text(patch, 'rev-parse', 'HEAD')
    if _git_text(patch, 'show', '-s', '--format=%P', revision) != base:
        raise RepairError('Exactly one repair commit with baseline as sole parent required')
    names = _git(patch, 'diff', '--name-only', '--no-renames', '-z', base, revision).stdout.decode().split('\0')[:-1]
    names.sort()
    expected = sorted(changed_files if changed_files is not None else state['files'])
    if not names or names != expected or len(set(expected)) != len(expected):
        raise RepairError('Exact changed file allowlist mismatch')
    if any(name not in state['snapshot_files'] for name in names):
        raise RepairError('Repair must only change files in source snapshot')
    current_hashes = _files(patch, state['snapshot_files'])
    tree_files = _git(patch, 'ls-tree', '-r', '--name-only', '-z', revision).stdout.decode().split('\0')[:-1]
    if sorted(tree_files) != state['snapshot_files']:
        raise RepairError('Snapshot file inventory changed')
    manifest = {}
    for name in state['snapshot_files']:
        baseline_hash = _sha(_git(patch, 'show', base + ':' + name).stdout)
        if baseline_hash != state['source_sha256'][name]:
            raise RepairError('Baseline does not contain original source bytes')
        revision_hash = _sha(_git(patch, 'show', revision + ':' + name).stdout)
        if current_hashes[name] != revision_hash:
            raise RepairError('Snapshot file bytes differ from committed revision: ' + name)
        if name in names:
            manifest[name] = {'before_sha256': baseline_hash,
                              'after_sha256': revision_hash}
    if state.get('revision') is not None:
        if state['revision'] != revision or state.get('file_manifest') != manifest:
            raise RepairError('Prepared revision or file manifest changed')
    if not _source_unchanged(state):
        raise RepairError('Source changed since snapshot')
    return revision, names, manifest


def prepare(patch_root, changed_files):
    patch, state = _load(patch_root)
    with _lock(patch):
        if (patch.parent / 'run.json').exists() or state['stage'] not in ('snapshot', 'prepared'):
            raise RepairError('Snapshot already ran or has unfinished/conflicting execution')
        revision, names, manifest = _verify(patch, state, changed_files)
        if state.get('revision') != revision:
            state['tests'] = {}
        state.update(revision=revision, files=names, file_manifest=manifest, stage='prepared')
        _save(patch, state)
    return state


def _argv(value):
    if not isinstance(value, (list, tuple)) or not value or not all(isinstance(x, str) and x and '\0' not in x for x in value):
        raise RepairError('Command must be explicit nonempty argv, never a shell string')
    result = list(value)
    executable = shutil.which(result[0])
    if not executable:
        raise RepairError('Command executable does not exist')
    result[0] = executable
    return result


def _execute(patch, state, label, command):
    # No timeout, kill-on-close, tree termination, or parent-exit shortcut.
    if os.name != 'nt':
        raise RepairError('Execution requires owned Windows Job quiescence proof')
    import local_process as owned
    import _winapi
    command = _argv(command)
    log_path = patch.parent / (label + '-' + uuid.uuid4().hex + '.log')
    record = {'command': subprocess.list2cmdline(command), 'argv': command, 'cwd': str(patch),
              'revision': state['revision'], 'stage': 'starting', 'pid': None,
              'exit_code': None, 'result': 'UNKNOWN', 'tree_quiescent': False, 'log': str(log_path)}
    state[label] = record
    _save(patch, state)
    job = owned._create_job(None, None)
    owned._require(job)
    try:
        with open(os.devnull, 'rb') as stdin, log_path.open('wb') as log:
            with owned._suspended_process(command, patch, _env(), (stdin, log, log)) as (child, thread):
                get_pid = owned._function('GetProcessId', owned.wintypes.DWORD, owned.wintypes.HANDLE)
                record.update(pid=get_pid(child), stage='running')
                state['stage'] = 'running' if label in ('business', 'verification') else 'testing'
                _save(patch, state)
                # Failure leaves a suspended/uncertain child, never executes unowned.
                owned._require(owned._assign_process(job, child))
                owned._require(owned._resume_thread(thread) == 1)
                if _winapi.WaitForSingleObject(child, _winapi.INFINITE) != _winapi.WAIT_OBJECT_0:
                    raise RepairError('Process wait did not prove parent exit')
                record['exit_code'] = _winapi.GetExitCodeProcess(child)
                accounting = owned._Accounting()
                while True:
                    owned._require(owned._query_job(job, owned.JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION,
                        ctypes.byref(accounting), ctypes.sizeof(accounting), None))
                    if accounting.active_processes == 0:
                        break
                    time.sleep(0.025)
                record.update(tree_quiescent=True, stage='terminal',
                              result='PASS' if record['exit_code'] == 0 else 'FAIL')
            log.flush()
            os.fsync(log.fileno())
        record['log_sha256'] = _sha(log_path.read_bytes())
        _save(patch, state)
        return record
    except BaseException as exc:
        state.update(stage='uncertain', error=str(exc))
        record['stage'] = 'uncertain'
        _save(patch, state)
        raise
    finally:
        _winapi.CloseHandle(job)


def run_test(patch_root, name, argv):
    if name not in TEST_NAMES:
        raise RepairError('Required test names: ' + ', '.join(TEST_NAMES))
    patch, state = _load(patch_root)
    with _lock(patch):
        if (patch.parent / 'run.json').exists() or state['stage'] == 'uncertain':
            raise RepairError('Snapshot already ran or has an uncertain process')
        revision, _, _ = _verify(patch, state)
        if state['revision'] != revision:
            raise RepairError('Prepared revision changed')
        record = _execute(patch, state, 'test_' + name, argv)
        state['tests'][name] = record
        try:
            _verify(patch, state)
            state['stage'] = 'prepared'
        except RepairError as exc:
            record.update(result='FAIL', error=str(exc))
            state['stage'] = 'conflict'
        _save(patch, state)
    return state


def _revert(patch, state):
    try:
        revision, _, _ = _verify(patch, state)
        if revision != state['revision']:
            raise RepairError('HEAD changed; automatic rollback refused')
        _git(patch, 'revert', '--no-edit', state['revision'])
        restored = _files(patch, state['snapshot_files'])
        rollback_commit = _git_text(patch, 'rev-parse', 'HEAD')
        state['rollback'].update(commit=rollback_commit, restored_sha256=restored)
        if (_git_text(patch, 'rev-parse', 'HEAD^{tree}') != _git_text(patch, 'rev-parse', state['base'] + '^{tree}')
                or restored != state['source_sha256'] or _git_text(patch, 'status', '--porcelain=v1', '--ignored')):
            raise RepairError('Full baseline tree restoration was not proved')
        state['rollback']['tree_verified'] = True
        state['stage'] = 'rolled_back'
    except RepairError as exc:
        state.update(stage='conflict', error=str(exc))


def run(patch_root, reference, business_argv, verification_argv):
    patch, state = _load(patch_root)
    with _lock(patch):
        if not isinstance(reference, str) or not reference.strip():
            raise RepairError('Unique business reference required')
        run_path = patch.parent / 'run.json'
        if run_path.exists() or state['stage'] != 'prepared':
            raise RepairError('Business attempt already claimed or snapshot not ready')
        revision, _, _ = _verify(patch, state)
        if revision != state['revision']:
            raise RepairError('Prepared revision changed')
        for name in TEST_NAMES:
            evidence = state['tests'].get(name, {})
            if (evidence.get('result') != 'PASS' or evidence.get('exit_code') != 0 or
                    evidence.get('revision') != revision or not evidence.get('tree_quiescent')):
                raise RepairError('All three current-revision tests must pass before business run')
        business = _argv(business_argv)
        verification = _argv(verification_argv)
        if os.name != 'nt':
            raise RepairError('Execution requires owned Windows Job quiescence proof')
        state.update(stage='starting', reference=reference)
        _atomic(run_path, {'reference': reference, 'stage': 'starting', 'runner_pid': os.getpid()})
        _save(patch, state)
        try:
            business_result = _execute(patch, state, 'business', business)
            verification_result = _execute(patch, state, 'verification', verification)
            if business_result['exit_code'] == 0 and verification_result['exit_code'] == 0:
                current, _, _ = _verify(patch, state)
                if current != revision:
                    raise RepairError('HEAD changed after business run')
                state['stage'] = 'kept'
            else:
                _revert(patch, state)
        except BaseException as exc:
            state.update(stage='uncertain', error=str(exc))
        _save(patch, state)
        _atomic(run_path, {'reference': reference, 'stage': state['stage'], 'runner_pid': os.getpid()})
    return state


def status(patch_root):
    _, state = _load(patch_root)
    state['source_unchanged'] = _source_unchanged(state)
    return state


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest='action', required=True)
    snap = subs.add_parser('snapshot')
    snap.add_argument('--source-root', required=True)
    snap.add_argument('--storage-root', required=True)
    snap.add_argument('--file', action='append', required=True)
    for action in ('prepare', 'test', 'run', 'status'):
        sub = subs.add_parser(action)
        sub.add_argument('--patch-root', required=True)
        if action == 'prepare':
            sub.add_argument('--file', action='append', required=True)
        elif action == 'test':
            sub.add_argument('--name', required=True, choices=TEST_NAMES)
            sub.add_argument('--argv-json', required=True)
        elif action == 'run':
            sub.add_argument('--reference', required=True)
            sub.add_argument('--business-argv-json', required=True)
            sub.add_argument('--verification-argv-json', required=True)
    args = parser.parse_args(argv)
    try:
        if args.action == 'snapshot':
            result = snapshot(args.source_root, args.storage_root, args.file)
        elif args.action == 'prepare':
            result = prepare(args.patch_root, args.file)
        elif args.action == 'test':
            result = run_test(args.patch_root, args.name, json.loads(args.argv_json))
        elif args.action == 'run':
            result = run(args.patch_root, args.reference, json.loads(args.business_argv_json),
                         json.loads(args.verification_argv_json))
        else:
            result = status(args.patch_root)
        print(json.dumps(result, ensure_ascii=False))
        if args.action == 'test' and result['tests'][args.name]['result'] != 'PASS':
            return 2
        return 0 if result['stage'] not in ('uncertain', 'conflict', 'rolled_back') else 2
    except (RepairError, OSError, ValueError) as exc:
        print(json.dumps({'protocol': PROTOCOL, 'error': str(exc)}, ensure_ascii=False))
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
