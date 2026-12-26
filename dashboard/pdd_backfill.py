"""Dispatch a single cash-flow scope through G's existing production queue."""
from __future__ import annotations

import argparse
import re
import sys
from datetime import date
from pathlib import Path
from time import monotonic, sleep, time

import pymysql

from storage import TASK_DB, today

ENTRY = Path('src/main/python/crawler/pdd/tasking/runtime.py')
SHOP_NAME = '可麦慕可专卖店'
SHOP_CODE = f'{SHOP_NAME}财务'
ACCOUNT_LABEL = f'拼多多{SHOP_NAME}'
ACCOUNT_ID = '1479478262292443451'
MALL_ID = '304464734'
ITEM = 'financial_cash_flow'
REVIEW_EXIT = 75
UNCONFIRMED = '请先在 G 机核对可麦慕可专卖店的登录身份。'


def check_account(root):
    repo = str(root)
    if repo not in sys.path:
        sys.path.insert(0, repo)
    from src.main.python.crawler.pdd.config.financial_accounts import load_financial_accounts

    matches = [account for account in load_financial_accounts() if account.get('shop_id') == SHOP_CODE]
    if len(matches) != 1:
        raise ValueError('G 机找不到唯一的目标财务账号')
    account = matches[0]
    if (account.get('enabled') is not True or str(account.get('mall_id')) != MALL_ID
            or account.get('shop_name') not in {SHOP_NAME, ACCOUNT_LABEL}):
        raise ValueError('G 机财务账号绑定与目标店铺不一致')


def connect_task_queue():
    from src.main.python.models.sql.db import get_engine

    engine = get_engine()
    args, options = engine.dialect.create_connect_args(engine.url)
    if engine.url.drivername != 'mysql+pymysql' or args:
        raise ValueError('G 机任务库连接未使用已核对的 MySQL 驱动')
    options.pop('db', None)
    options.update(database=TASK_DB, cursorclass=pymysql.cursors.DictCursor, charset='utf8mb4',
                   connect_timeout=5, read_timeout=10, write_timeout=10, autocommit=True)
    return pymysql.connect(**options)


def terminal_code(status):
    if status == 'success':
        return 0
    if status in {'dead', 'failed', 'cancelled'}:
        return 1
    return None


def production_history_status(task_id):
    from sqlalchemy import text
    from src.main.python.models.sql.db import get_engine

    with get_engine().connect() as conn:
        return conn.execute(text(f'''SELECT status FROM {TASK_DB}.rpa_pdd_task_execution_history
            WHERE task_id=:task_id ORDER BY id DESC LIMIT 1'''), {'task_id': task_id}).scalar()


def run_scope(service, shop, day, request_id, *, timeout=90 * 60, history_status=None):
    from native_backfill import backfill_end
    if shop != SHOP_CODE or day >= today() or not re.fullmatch(r'[a-f0-9]{32}', request_id):
        raise ValueError('G 机回补范围无效')
    end = backfill_end()
    deadline = monotonic() + min(timeout, 90 * 60, end - time())
    if deadline <= monotonic():
        return REVIEW_EXIT
    period = day.isoformat()
    try:
        task_id = service.enqueue_task(item_name=ITEM, shop_id=shop,
                                       params={'begin_time': period, 'end_time': period},
                                       dedupe_key=f'availability-backfill:{request_id}')
    except Exception:
        # The production queue may have accepted the request before the reply was lost.
        return REVIEW_EXIT
    if not task_id:
        return REVIEW_EXIT
    while monotonic() < deadline and time() < end:
        try:
            task = service.repository.get(task_id)
        except Exception:
            task = None
        status = getattr(task.status, 'value', task.status) if task is not None else None
        result = terminal_code(status)
        if result is None and history_status is not None:
            try:
                result = terminal_code(history_status(task_id))
            except Exception:
                # History may be temporarily unavailable while the source task keeps running.
                pass
        if result is not None:
            return result
        sleep(max(0, min(5, deadline - monotonic(), end - time())))
    return REVIEW_EXIT


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--shop', required=True)
    parser.add_argument('--date', required=True, type=date.fromisoformat)
    parser.add_argument('--request-id', required=True)
    args = parser.parse_args()
    check_account(Path.cwd())
    from src.main.python.crawler.pdd.tasking.runtime import build_task_service_from_path

    return run_scope(build_task_service_from_path(), args.shop, args.date, args.request_id,
                     history_status=production_history_status)


if __name__ == '__main__':
    raise SystemExit(main())
