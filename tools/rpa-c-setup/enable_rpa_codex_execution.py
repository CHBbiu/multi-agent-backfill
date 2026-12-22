"""Update a locally owned Gary AI Link Codex executor configuration."""

import argparse
import copy
import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
import uuid
from pathlib import Path


PROJECTS = {
    "rpa_G": r"D:\project\platform.report.rpa.fandow.com-feat-new",
    "rpa_C": r"D:\repos\Not-JD\newbrand.data.com",
    "rpa_H": r"D:\RPA\d_project_rpa",
}
CALLER = "local-codex"
WORKSPACE = "rpa"
READ_ONLY = "read-only"
WORKSPACE_WRITE = "workspace-write"
OLD_CHECK = 'config["callers"][caller]["permission"]["sandbox"] != "read-only"'
NEW_CHECK = 'config["callers"][caller]["permission"]["sandbox"] not in {"read-only", "workspace-write"}'
NETWORK_CONFIG_KEY = "sandbox_workspace_write.network_access="


def atomic_write(path, contents):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        handle.write(contents)
    try:
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def change_launcher(contents):
    old = OLD_CHECK.encode()
    new = NEW_CHECK.encode()
    if contents.count(new) == 1 and old not in contents:
        return contents
    if contents.count(old) != 1 or new in contents:
        raise ValueError("The launcher does not match the expected Codex startup guard.")
    result = contents.replace(old, new, 1)
    compile(result, "start-ai-link.py", "exec")
    return result


def change_config(config, project, additional_projects, network):
    callers = config.get("callers", {})
    workspaces = config.get("workspaces", {})
    if config.get("backend") != "codex" or set(callers) != {CALLER} or set(workspaces) != {WORKSPACE}:
        raise ValueError("Expected one Codex caller (local-codex) and one workspace (rpa).")

    caller = callers[CALLER]
    options = config["backend_options"]
    permission = caller["permission"]
    if (caller.get("workspaces") != [WORKSPACE] or options.get("sandbox") != READ_ONLY
            or permission.get("sandbox") not in {READ_ONLY, WORKSPACE_WRITE}):
        raise ValueError("The existing executor has a different permission layout.")

    args = list(options.get("extra_args", []))
    if network:
        settings = [entry for entry in args if entry.startswith(NETWORK_CONFIG_KEY)]
        enabled = NETWORK_CONFIG_KEY + "true"
        if settings and settings != [enabled]:
            raise ValueError("Review the existing Codex network override before applying changes.")
        if not settings:
            args.extend(["-c", enabled])
    for folder in additional_projects:
        value = str(folder)
        if ("--add-dir", value) not in zip(args, args[1:]):
            args.extend(["--add-dir", value])

    workspaces[WORKSPACE] = str(project)
    permission["sandbox"] = WORKSPACE_WRITE
    if args:
        options["extra_args"] = args
    return config


def commit_changes(changes):
    backup_id = uuid.uuid4().hex[:12]
    backups = {}
    for path in changes:
        backup = path.with_name(f"{path.name}.before-workspace-write-{backup_id}")
        shutil.copy2(path, backup)
        backups[path] = backup

    written = []
    try:
        for path, contents in changes.items():
            atomic_write(path, contents)
            written.append(path)
    except OSError:
        for path in reversed(written):
            atomic_write(path, backups[path].read_bytes())
        raise
    return backups


def windows_process(pid):
    command = (
        "$target = Get-CimInstance Win32_Process -Filter "
        "('ProcessId = ' + $env:AILINK_EXECUTOR_TARGET_PID) -ErrorAction Stop; "
        "$target | Select-Object ExecutablePath,CommandLine,CreationDate | ConvertTo-Json -Compress"
    )
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
        capture_output=True, timeout=12, check=True,
        env={**os.environ, "AILINK_EXECUTOR_TARGET_PID": str(pid)},
    )
    return json.loads(result.stdout) if result.stdout.strip() else None


def check_executor(root, config_file, state_directory):
    if os.name != "nt":
        raise ValueError("Executor restart is supported on Windows only.")

    sessions_file = state_directory / "sessions.json"
    if sessions_file.exists():
        sessions = json.loads(sessions_file.read_text(encoding="utf-8-sig"))
        if any(item.get("status") in {"running", "queued", "launching"} or item.get("queue")
               for item in sessions.values()):
            raise ValueError("The executor has pending work. Wait for it to finish and retry.")

    pid = int((root / "executor.pid").read_text(encoding="utf-8-sig").strip())
    if pid <= 0:
        raise ValueError("The executor PID is invalid.")
    process = windows_process(pid)
    command = process.get("CommandLine") if process else None
    match = re.search(r'(?:^|\s)--config\s+(?:"([^"]+)"|(\S+))', command or "")
    if (not match or not re.search(r"(?:^|\s)-m\s+apb\.executor(?:\s|$)", command)
            or Path(match[1] or match[2]).resolve() != config_file.resolve()
            or not process.get("ExecutablePath")):
        raise ValueError("The PID file does not identify the expected executor process.")
    return pid, process


def stop_executor(pid, identity):
    if windows_process(pid) != identity:
        raise ValueError("The executor process changed during verification.")
    os.kill(pid, signal.SIGTERM)
    for _ in range(10):
        if windows_process(pid) != identity:
            return
        time.sleep(0.2)
    raise OSError("The previous executor did not exit.")


def start_executor(root, config_file, executable):
    env = dict(os.environ)
    no_proxy = env.get("NO_PROXY", "")
    env["NO_PROXY"] = ",".join(filter(None, [no_proxy, "127.0.0.1", "localhost"]))
    with (root / "executor.out.log").open("ab") as out, (root / "executor.err.log").open("ab") as err:
        worker = subprocess.Popen(
            [executable, "-B", "-m", "apb.executor", "--config", str(config_file)],
            cwd=root / "source", env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
            creationflags=subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP,
        )
    time.sleep(3)
    if worker.poll() is not None:
        raise OSError("The executor exited during startup. See executor.err.log.")
    try:
        atomic_write(root / "executor.pid", str(worker.pid).encode("ascii"))
    except OSError:
        worker.terminate()
        worker.wait(timeout=10)
        raise
    return worker.pid


def apply_and_restart(root, config_file, state_directory, changes):
    pid, identity = check_executor(root, config_file, state_directory)
    backups = commit_changes(changes)
    stopped = False
    try:
        stop_executor(pid, identity)
        stopped = True
        replacement = start_executor(root, config_file, identity["ExecutablePath"])
    except (OSError, ValueError, subprocess.SubprocessError):
        for path, backup in reversed(list(backups.items())):
            atomic_write(path, backup.read_bytes())
        if stopped:
            start_executor(root, config_file, identity["ExecutablePath"])
        raise
    return backups, replacement


def existing_directory(value):
    path = Path(value).expanduser().resolve(strict=True)
    if not path.is_dir():
        raise ValueError(f"Expected a directory at {path}")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("peer", choices=tuple(PROJECTS))
    parser.add_argument("--executor-dir", type=Path)
    parser.add_argument("--project", type=Path)
    parser.add_argument("--additional-project", action="append", default=[])
    parser.add_argument("--network", action="store_true", help="Allow network in Codex workspace-write mode")
    parser.add_argument("--apply", action="store_true", help="Write the update and retain backups")
    parser.add_argument("--restart", action="store_true", help="Restart the verified Windows executor after applying")
    args = parser.parse_args()
    if args.restart and not args.apply:
        parser.error("--restart requires --apply")

    try:
        root = existing_directory(args.executor_dir or Path.home() / ".agent-peer-bridge" / args.peer)
        project = existing_directory(args.project or PROJECTS[args.peer])
        extra = [existing_directory(value) for value in args.additional_project]
        launcher = root / "start-ai-link.py"
        config_file = root / "executor.json"
        launcher_original = launcher.read_bytes()
        config_original = json.loads(config_file.read_text(encoding="utf-8-sig"))
        updated_config = change_config(copy.deepcopy(config_original), project, extra, args.network)
        updated_launcher = change_launcher(launcher_original)

        changes = {}
        if launcher_original != updated_launcher:
            changes[launcher] = updated_launcher
        if config_original != updated_config:
            changes[config_file] = (json.dumps(updated_config, ensure_ascii=False, indent=2) + "\n").encode("utf-8")

        print(f"{args.peer} / {CALLER} / {WORKSPACE_WRITE} / {project}")
        if args.network:
            print("Network access requested for Codex workspace-write sessions.")
        for folder in extra:
            print(f"Additional writable project: {folder}")
        if args.restart:
            state = existing_directory(config_original["state_dir"])
            backups, pid = apply_and_restart(root, config_file, state, changes)
            for backup in backups.values():
                print(f"Backup: {backup}")
            print(f"Executor restarted with PID {pid}. Verify execution with a new AI Link session.")
        elif changes and args.apply:
            for backup in commit_changes(changes).values():
                print(f"Backup: {backup}")
            print("Configuration saved. Restart the existing executor from its local owner session.")
        elif changes:
            for path in changes:
                print(f"Would update: {path}")
        else:
            print("Configuration already matches the requested settings.")
    except (OSError, ValueError, KeyError, TypeError, SyntaxError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{type(error).__name__}: {error}\n")


if __name__ == "__main__":
    main()
