"""Apply the verified orders SMS form behavior to I's after-sales collector."""

from __future__ import annotations

import argparse
import ast
from hashlib import sha256
from pathlib import Path

if __package__:
    from .i_xhs_order_sms_patch import FORM_METHODS, replace_once
else:
    from i_xhs_order_sms_patch import FORM_METHODS, replace_once


SOURCE = Path(r'D:\RPA代码\xhs_runtime\d_project_rpa\scripts\xhs_aftersale_collect.py')
BASE_VERSION = '83f98dce94de70d3cf75d64ccd2378d3e7beb5e3cf87c48dff2af5e47de2f3c1'

OLD_SMS_FLOW = '''\
        page = Page(tab)
        with sms_request_slot(credential.login_account):
            observed = datetime.now(SHANGHAI)
            previous = client.snapshot_fingerprints(credential.login_account, observed)
            # Exclude old codes after waiting for the shared-phone request slot.
            requested = datetime.now(SHANGHAI) - timedelta(seconds=10)
            page.request_code(credential.login_account)
        for _ in range(10):
            if _js(tab, "return document.body.innerText.includes('请求频率过高')"):
                raise CollectionFailure("stage=login reason=sms_rate_limited")
            time.sleep(0.2)
        _solve_slider_if_present(tab, credential.brand)
        code = client.wait_for_code(credential.login_account, requested, previous)
        page.submit_code(code)
'''

SMS_FLOW = '''\
        page = AftersaleSmsLoginPage(tab)
        with sms_request_slot(credential.login_account):
            observed = datetime.now(SHANGHAI)
            previous = client.snapshot_fingerprints(credential.login_account, observed)
            requested = datetime.now(SHANGHAI) - timedelta(seconds=30)
            page.request_code(credential.login_account)
        feedback = "no_explicit_acknowledgement"
        for _ in range(10):
            text = str(_js(tab, "return document.body?.innerText || ''") or "")
            if any(marker in text for marker in
                   ("请求频率过高", "发送过于频繁", "操作过于频繁")):
                raise CollectionFailure("stage=login reason=sms_rate_limited")
            if any(marker in text for marker in ("验证码发送失败", "短信发送失败")):
                raise CollectionFailure("stage=login reason=sms_send_failed")
            if page.login_state() == "captcha":
                raise CollectionFailure("stage=login reason=manual_verification_required")
            if any(marker in text for marker in
                   ("验证码已发送", "短信已发送", "验证码发送成功", "短信发送成功")):
                feedback = "confirmed_by_page"
                break
            time.sleep(0.2)
        if page.login_state() == "captcha":
            raise CollectionFailure("stage=login reason=manual_verification_required")
        print(json.dumps({"brand": credential.brand, "stage": "sms_send_feedback",
                          "result": feedback}, ensure_ascii=False), flush=True)
        code = client.wait_for_code(credential.login_account, requested, previous)
        page.submit_code(code)
'''

OLD_LOGIN_WAIT = '''\
        _solve_slider_if_present(tab, credential.brand)
        if credential.mode == "sms" and Page(tab).login_state() == "invalid_code":
            raise CollectionFailure("stage=login reason=sms_code_rejected")
'''

LOGIN_WAIT = '''\
        if credential.mode == "sms":
            state = page.login_state()
            if state == "captcha":
                raise CollectionFailure("stage=login reason=manual_verification_required")
            if state == "invalid_code":
                raise CollectionFailure("stage=login reason=sms_code_rejected")
        else:
            _solve_slider_if_present(tab, credential.brand)
'''


def revised_source(source):
    module = ast.parse(source)
    login = next(node for node in module.body if isinstance(node, ast.FunctionDef)
                 and node.name == '_login')
    lines = source.splitlines(keepends=True)
    original = ''.join(lines[login.lineno - 1:login.end_lineno])
    revised = replace_once(original, OLD_SMS_FLOW, SMS_FLOW)
    revised = replace_once(revised, OLD_LOGIN_WAIT, LOGIN_WAIT)
    lines[login.lineno - 1:login.end_lineno] = [
        'class AftersaleSmsLoginPage(Page):\n', FORM_METHODS, '\n\n', revised,
    ]
    result = ''.join(lines)
    compile(result, SOURCE.name, 'exec')
    return result


def install(*, check=False):
    raw = SOURCE.read_bytes()
    backup = SOURCE.with_suffix('.py.before-aftersale-sms-ui')
    baseline = backup.read_bytes() if backup.exists() else raw
    if sha256(baseline).hexdigest() != BASE_VERSION:
        raise ValueError('Production after-sales script has an unexpected version')
    new = revised_source(baseline.decode('utf-8-sig').replace('\r\n', '\n')).encode('utf-8')
    if raw not in (baseline, new):
        raise ValueError('Production after-sales script changed since the last deployment')
    if check or raw == new:
        return sha256(new).hexdigest()
    staging = SOURCE.with_suffix('.py.sms-ui-staging')
    if not backup.exists():
        with backup.open('xb') as stream:
            stream.write(baseline)
    with staging.open('xb') as stream:
        stream.write(new)
    staging.replace(SOURCE)
    return sha256(SOURCE.read_bytes()).hexdigest()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    print(install(check=parser.parse_args().check))
