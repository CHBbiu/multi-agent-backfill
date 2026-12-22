"""Run DeepSeek Harness one-shot turns as a dedicated AI Link backend."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryFile


class DeepSeekHarness:
    name = "deepseek-harness"
    preassigns_ids = False
    supports_fork = False
    permission_keys = {}

    def __init__(self, options):
        self.binary = Path(options["binary"]).resolve(strict=True)
        self.profile_patch = Path(options["profile_patch"]).resolve(strict=True)
        self.timeout = 90 * 60

    def command(self, **request):
        return [sys.executable, str(Path(__file__).resolve()), "--turn",
                str(self.binary), str(self.profile_patch), str(self.timeout),
                str(request.get('native_id') or '')], {}

    @staticmethod
    def prompt(text, rules):
        return f"[Source computer rules]\n{rules}\n[Dashboard request]\n{text}"

    @staticmethod
    def native_id_from(record):
        return record.get('harness_session') if record.get('type')=='bridge-final' else None

    @staticmethod
    def events(record):
        if record.get("type") == "bridge-final":
            return [{"role": "result", "is_error": not record["ok"], "text": record["text"]}]
        return []

    @staticmethod
    def native_sessions(cwd):
        return []

    @staticmethod
    def native_records(cwd, native_id):
        return []

    @staticmethod
    def clean_env():
        return dict(os.environ, DSH_PERMISSION_MODE="read-only")


def finish(ok, text, session=None):
    print(json.dumps({"type": "bridge-final", "ok": ok, "text": text, "harness_session": session}))
    return 0 if ok else 1


def run_harness(command, prompt, timeout=240):
    # The Windows launcher starts descendants that can inherit its handles.
    # File-backed stdio lets wait() enforce the deadline without waiting for pipe EOF.
    with TemporaryFile() as request, TemporaryFile() as stdout, TemporaryFile() as stderr:
        request.write(prompt.encode("utf-8"))
        request.seek(0)
        process = subprocess.Popen(command, stdin=request, stdout=stdout, stderr=stderr)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            if os.name == "nt" and process.poll() is None:
                try:
                    subprocess.run(["taskkill.exe", "/T", "/F", "/PID", str(process.pid)],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=6,
                                   creationflags=subprocess.CREATE_NO_WINDOW)
                except (OSError, subprocess.TimeoutExpired):
                    pass
            if process.poll() is None:
                process.kill()
            process.wait(timeout=3)
            stdout.seek(0)
            exc.output=stdout.read().decode('utf-8',errors='replace')
            raise
        stdout.seek(0)
        return code, stdout.read().decode("utf-8", errors="replace")


def taobao_native_request(prompt):
    _, separator, content = prompt.partition("\n[Dashboard request]\n")
    if not separator:
        return None
    try:
        data = json.loads(content)
    except ValueError:
        return None
    if not isinstance(data, dict) or data.get("protocol") != "rpa.h-taobao-affiliate.v1":
        return None
    return data


def run_taobao_native(data):
    action, ledger, ref = data.get("action"), data.get("ledger"), data.get("ref")
    policy = data.get("policy")
    if policy is not None and (not isinstance(policy, str) or len(policy) > 4000):
        return finish(False, "H 回补请求格式无效")
    fields = {"protocol", "action", "ledger", "ref"}
    if policy is not None:
        fields.add("policy")
    if action == "check" and "shared_cases" in data:
        fields.add("shared_cases")
    if (set(data) != fields
            or action not in ("check", "execute", "audit") or type(ledger) is not int or ledger < 1
            or not isinstance(ref, str) or not re.fullmatch(r"[0-9a-f]{32}", ref)):
        return finish(False, "H 回补请求格式无效")
    cases = data.get("shared_cases", [])
    if (not isinstance(cases, list) or len(cases) > 2 or any(
            not isinstance(case, dict) or set(case) != {"case_id", "notes"}
            or not isinstance(case["case_id"], str) or not re.fullmatch(r"[0-9a-f]{32}", case["case_id"])
            or not isinstance(case["notes"], str) or len(case["notes"]) > 2100 for case in cases)):
        return finish(False, "H 回补参考案例格式无效")
    if os.environ.get("DSH_PERMISSION_MODE") != "danger-full-access":
        return finish(False, "调用方未获 H 机生产执行权限")
    helper = Path(__file__).with_name("h_taobao_repair.py")
    python = Path("D:/RPA/d_project_rpa/.venv/Scripts/python.exe")
    if not helper.is_file() or not python.is_file():
        return finish(False, "H 机定向回补入口尚未安装")
    command = [str(python), str(helper), "--ledger", str(ledger), "--ref", ref]
    flag = {"execute": "--execute", "audit": "--read-receipt"}.get(action)
    if flag:
        command.append(flag)
    if cases:
        command.append("--shared-cases")
    code, output = run_harness(command, json.dumps(cases) if cases else "",
                               timeout=90 * 60 if action == 'execute' else 240)
    try:
        result = json.loads(output.rstrip().rsplit("\n", 1)[-1]) if not code and output.strip() else None
    except ValueError:
        result = None
    if not isinstance(result, dict) or not isinstance(result.get("status"), str):
        return finish(False, "H 机生产入口未返回有效终态")
    return finish(True, json.dumps(result, ensure_ascii=False))


def harness_events(output):
    session,final=None,None
    for line in str(output or '').splitlines():
        try:
            event=json.loads(line)
        except ValueError:
            continue
        if not isinstance(event,dict):
            continue
        if event.get('type')=='session':
            session=event.get('sessionId')
        if event.get('type')=='final':
            final=event
    return session,final


def run_turn(binary, profile_patch, timeout=5400, native_id=''):
    prompt = sys.stdin.read()
    try:
        native = taobao_native_request(prompt)
        if native is not None:
            return run_taobao_native(native)
        command=[binary, '--profile', 'headless', '--patch', profile_patch, '--json']
        if native_id:
            command.extend(['--session-id',native_id])
        # Already-running launchers may still pass the old 1800-second default.
        seconds = 5400 if int(timeout) == 1800 else min(int(timeout), 5400)
        code, output = run_harness([*command,'-'], prompt, timeout=seconds)
    except subprocess.TimeoutExpired as exc:
        session,_=harness_events(exc.output)
        return finish(False, 'DeepSeek Harness: TimeoutExpired', session or native_id or None)
    except OSError as exc:
        return finish(False, f"DeepSeek Harness: {type(exc).__name__}")
    session,final=harness_events(output)
    session=session or native_id
    if code != 0 or not session or not final:
        return finish(False, f"DeepSeek Harness 未完成（退出码 {code}）", session)
    answer = final.get("text") or final.get("answer") or final.get("result")
    if not isinstance(answer, str) or not answer.strip():
        return finish(False, "DeepSeek Harness 没有返回核查结论", session)
    return finish(True, answer, session)


if __name__ == "__main__":
    if len(sys.argv) in (4,6) and sys.argv[1] == "--turn":
        raise SystemExit(run_turn(*sys.argv[2:]))
    from apb import executor

    executor.BACKENDS[DeepSeekHarness.name] = DeepSeekHarness
    executor.main()
