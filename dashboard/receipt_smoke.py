"""Explicit single-table integration run. Reuse the same batch to resume."""
import argparse
import json
import os
import re
import time
from contextlib import closing

from receipt_backfills import Client, TARGET_DB, TEST_ORIGIN, advance, register
from unknown_dispatch import config, notify_recovery, service_lock
from unknown_watch import RUNTIME, open_state


def run(batch, notify=False, wait=90):
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,48}', batch):
        raise ValueError('Invalid test batch')
    root = RUNTIME.parent / 'receipt-tests'
    root.mkdir(parents=True, exist_ok=True)
    ref = 'recovery-job-test-' + batch
    client = Client(TEST_ORIGIN, os.environ['BACKFILL_TOKEN'])
    with service_lock(root / (batch + '.lock')), closing(open_state(root / (batch + '.sqlite3'))) as db:
        with db:
            register(db, ref, dict(database=TARGET_DB, table='pdd_order_detail', date_column='confirm_date'),
                     '2026-12-06', time.time(), summary='【测试环境联调】拼多多订单明细｜2026-12-06')
        until = time.monotonic() + wait
        while True:
            advance(db, client, time.time())
            event = db.execute('SELECT * FROM receipt_event WHERE ref=?', (ref,)).fetchone()
            if event['outcome'] or time.monotonic() >= until:
                break
            time.sleep(max(0.1, min(10, event['due'] - time.time())))
        if notify and event['outcome']:
            notify_recovery(db, None, config(), time.time())
        notice = db.execute('SELECT body,receipt FROM notification WHERE id=?', (ref,)).fetchone()
        return dict(eventId=event['event_id'], outcome=event['outcome'], retryCount=event['failures'],
                    notice=notice['body'] if notice else None, delivered=bool(notice and notice['receipt']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch', required=True)
    parser.add_argument('--notify', action='store_true')
    args = parser.parse_args()
    print(json.dumps(run(args.batch, args.notify), ensure_ascii=False))
