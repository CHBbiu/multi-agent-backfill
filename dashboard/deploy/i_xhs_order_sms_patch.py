"""Deploy the browser form fix to I's original Xiaohongshu orders script."""

from __future__ import annotations

import ast
from hashlib import sha256
from pathlib import Path
from textwrap import dedent, indent


SOURCE = Path(r'D:\RPA代码\xhs_runtime\d_project_rpa\scripts\backfill_xhs_merchant_orders.py')
BASE_VERSION = '40a6bc15219d4be8d1106a7986d8f620b00e48c818b87878b7c232814bacd07a'

FORM_METHODS = '''
    @staticmethod
    def _one_sms_control(controls, name):
        visible = [control for control in controls if control.states.is_displayed]
        if len(visible) != 1 or not visible[0].states.is_enabled:
            raise RuntimeError(f'Xiaohongshu SMS {name} is missing, ambiguous or disabled')
        return visible[0]

    @staticmethod
    def _click_sms_control(control, name):
        if not control.click(by_js=False, timeout=4):
            raise RuntimeError(f'Xiaohongshu SMS {name} could not be clicked')

    def request_code(self, phone):
        self.check_origin()
        tab = self.tab
        selector = 'css:input[placeholder="手机号"]'
        fields = tab.eles(selector, timeout=2)
        if not any(field.states.is_displayed for field in fields):
            sms_tab = self._one_sms_control(
                tab.eles('xpath://div[normalize-space(text())="短信登录"]', timeout=5), 'tab')
            self._click_sms_control(sms_tab, 'tab')
            fields = tab.eles(selector, timeout=5)
        field = self._one_sms_control(fields, 'phone field')
        field.input(phone, clear=True)
        tab.actions.key_down('TAB').key_up('TAB')
        if field.property('value') != phone:
            raise RuntimeError('Xiaohongshu SMS phone field did not retain the configured value')

        checkboxes = tab.eles('css:input[type="checkbox"]', timeout=5)
        if len(checkboxes) != 1:
            raise RuntimeError('Xiaohongshu SMS agreement checkbox is missing or ambiguous')
        checkbox = checkboxes[0]
        if not checkbox.states.is_checked:
            if checkbox.states.is_displayed and checkbox.states.is_enabled:
                agreement = checkbox
            else:
                labels = tab.eles(
                    'xpath://label[.//input[@type="checkbox"] or '
                    '@for=//input[@type="checkbox"]/@id]', timeout=3)
                agreement = self._one_sms_control(labels, 'agreement label')
            self._click_sms_control(agreement, 'agreement')
        if not checkbox.states.is_checked:
            raise RuntimeError('Xiaohongshu SMS agreement was not checked')

        if self.login_state() == 'captcha':
            raise RuntimeError('Xiaohongshu requires manual verification before sending SMS')
        send = self._one_sms_control(
            tab.eles('xpath://*[self::div or self::button or @role="button"]'
                     '[normalize-space(text())="发送验证码" or normalize-space(text())="重新发送"]',
                     timeout=5), 'send button')
        self._click_sms_control(send, 'send button')
'''

RECORD = '''
        login_page.request_code(account.account)
        clicked_at = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
'''

ACK = '''
    if login_page.login_state() == 'captcha':
        feedback = 'manual_verification_required'
        break
    if any(marker in page_text for marker in ('验证码已发送', '短信已发送', '验证码发送成功', '短信发送成功')):
        feedback = 'confirmed_by_page'
        break
'''


def replace_once(source, original, revised):
    if source.count(original) != 1:
        raise ValueError('Original login code changed')
    return source.replace(original, revised, 1)


def revised_source(source):
    module = ast.parse(source)
    login_page = next(node for node in module.body if isinstance(node, ast.ClassDef)
                      and node.name == 'OrderLoginPage')
    if any(isinstance(node, ast.FunctionDef) and node.name == 'request_code' for node in login_page.body):
        raise ValueError('Order login already defines its own request flow')
    lines = source.splitlines(keepends=True)
    insert_at = login_page.end_lineno
    lines[insert_at:insert_at] = ['\n', FORM_METHODS]
    source = ''.join(lines)
    source = replace_once(source, '        login_page.request_code(account.account)\n', RECORD.lstrip('\n'))
    source = replace_once(source, "'at': sent_at.isoformat(), 'meaning': 'button_clicked_only'",
                          "'at': clicked_at.isoformat(), 'meaning': 'browser_click_completed'")
    source = replace_once(source, "                feedback = 'send_failed'\n                break\n            time.sleep(.2)\n",
                          "                feedback = 'send_failed'\n                break\n"
                          + indent(dedent(ACK).strip('\n'), '            ') + '\n            time.sleep(.2)\n')
    source = replace_once(source,
                          "        if login_page.login_state() == 'captcha' and not _solve_captcha(page.tab, account.brand):\n"
                          "            raise RuntimeError('Unsupported slider verification after requesting SMS')\n",
                          "        if feedback == 'manual_verification_required' or login_page.login_state() == 'captcha':\n"
                          "            raise RuntimeError('Xiaohongshu requires manual verification after sending SMS')\n")
    compile(source, SOURCE.name, 'exec')
    return source


def install():
    raw = SOURCE.read_bytes()
    backup = SOURCE.with_suffix('.py.before-order-sms-ui')
    baseline = backup.read_bytes() if backup.exists() else raw
    if sha256(baseline).hexdigest() != BASE_VERSION:
        raise ValueError('Production orders script has an unexpected version')
    new = revised_source(baseline.decode('utf-8-sig').replace('\r\n', '\n'))
    previous = new.replace("tab.actions.key_down('TAB').key_up('TAB')",
                           'field.input(chr(0xE004))  # WebDriver Tab key commits the field and moves focus.')
    if raw not in (baseline, previous.encode('utf-8'), new.encode('utf-8')):
        raise ValueError('Production orders script changed since the last deployment')
    if raw == new.encode('utf-8'):
        return
    staging = SOURCE.with_suffix('.py.staging')
    staging.write_bytes(new.encode('utf-8'))
    if not backup.exists():
        backup.write_bytes(baseline)
    staging.replace(SOURCE)


if __name__ == '__main__':
    install()
