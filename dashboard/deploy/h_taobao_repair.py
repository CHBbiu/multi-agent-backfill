"""Reconcile one H-machine Taobao Affiliate shop/day using production archives."""
import argparse
from collections import Counter
import copy
import json
import re
from contextlib import contextmanager
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
import sys

import pymysql

PRODUCTION = Path("D:/财报系统的代码/财报系统的代码")
DAILY = PRODUCTION / "tools/daily_sync"
sys.path.insert(0, str(DAILY))
import attribution_repair as repair
import availability as publisher
import config
import importer

TABLE = "taobao_affiliate_order_detail"
JOB = "taobao-affiliate-order-daily"
TASK = "d_root_project_task_db"


def connect():
    db = config.load(None)["database"]
    if db["schema"] != publisher.FINANCIAL_DB:
        raise ValueError("unexpected production schema")
    return pymysql.connect(host=db["host"], port=db["port"], user=db["user"], password=db["password"],
                           database=db["schema"], charset="utf8mb4", connect_timeout=20,
                           read_timeout=120, init_command="SET time_zone='+08:00'")


def reserved(cursor, ledger, ref, *, unknown=True):
    if ref is None:
        return True
    condition = " AND s.state='UNKNOWN'" if unknown else ""
    cursor.execute(f"""SELECT 1 FROM {TASK}.availability_backfill_job j
        JOIN {TASK}.data_availability_status s ON s.id=%s AND s.job_code=j.job_code
         AND s.table_name=j.table_name AND s.period=j.period AND s.account_id=j.account_id
         AND s.source_type=j.source_type{condition}
        WHERE j.id=%s AND j.active=1 AND j.state='AUTO_HELD'""", (ledger, ref))
    return cursor.fetchone() is not None


class ScopedPublisher:
    """Allow the production writer to upsert only the reserved ledger key."""

    def __init__(self, connection, account, day):
        self.connection = connection
        self.key = (JOB, TABLE, account, "rpa_H", "day", day)

    def __getattr__(self, name):
        return getattr(self.connection, name)

    @contextmanager
    def cursor(self):
        with self.connection.cursor() as cursor:
            yield PublisherCursor(cursor, self.key)


class PublisherCursor:
    def __init__(self, cursor, key):
        self.cursor = cursor
        self.key = key

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    def executemany(self, sql, payload):
        if sql != publisher._UPSERT_SQL:
            raise ValueError("unexpected production availability writer")
        selected = [row for row in payload
                    if (row[0], row[2], row[3], *row[5:7], str(row[7])) == self.key]
        if len(selected) != 1:
            raise ValueError("production receipt lacks one exact ledger key")
        return self.cursor.executemany(sql, selected)


def archive(day, shop):
    folder = (PRODUCTION / "exports/daily" / day).resolve()
    manifest = json.loads((folder / "manifest_taobao.json").read_text(encoding="utf-8-sig"))
    receipt = json.loads((folder / "run_receipt_taobao.json").read_text(encoding="utf-8-sig"))
    sources = receipt["sources"]["taobao"]
    scope = [item for item in sources["shops"] if item["shop_name"] == shop]
    if len(scope) != 1 or scope[0]["status"] != "ok" or str(receipt["window"]["end"]) != day:
        raise ValueError("no successful exact-shop production receipt")
    entries = manifest if isinstance(manifest, list) else manifest["entries"]
    keys = set()
    count = 0
    for entry in entries:
        if entry.get("shop_name") != shop:
            continue
        if entry["identity_verified"] is not True or entry["query_end_date"] != day:
            raise ValueError("unverified archived report identity or date")
        raw = Path(entry["file"])
        path = (raw if raw.is_absolute() else PRODUCTION / raw).resolve(strict=True)
        if not path.is_relative_to(folder) or path.suffix.lower() != ".csv":
            raise ValueError("archived CSV outside the requested production report")
        for _, record in importer.read_csv(path):
            row = importer.normalize_row(record, shop, entry["report_type"])
            keys.add(row["row_key"])
            count += 1
    if not keys or count != int(scope[0]["source_rows"]) or len(keys) != count:
        raise ValueError("archived row keys did not match the production receipt")
    scoped_receipt = copy.deepcopy(receipt)
    scoped_receipt["sources"] = {"taobao": {**sources, "shops": scope}}
    return keys, scoped_receipt


def coverage(cursor, keys, shop, day):
    found = {}
    keys = sorted(keys)
    for start in range(0, len(keys), 150):
        part = keys[start:start + 150]
        placeholders = ",".join(["%s"] * len(part))
        cursor.execute(f"""SELECT row_key, query_end_date, attribution_status, attribution_source
            FROM {TABLE} WHERE row_key IN ({placeholders}) AND shop_name=%s""", (*part, shop))
        for key, period, status, source in cursor.fetchall():
            found[key] = (str(period), status, source)
    pending = Counter(period for period, status, source in found.values()
                      if status != "classified" or source not in ("达播", "非达播"))
    return dict(archived=len(keys), present=len(found),
                later=sum(period > day for period, _, _ in found.values()),
                current=sum(period == day for period, _, _ in found.values()),
                unclassified=pending.pop(day, 0), later_pending=dict(pending))


def tracked_later_pending(cursor, account, evidence):
    for period in evidence["later_pending"]:
        cursor.execute(f"""SELECT 1 FROM {TASK}.data_availability_status
            WHERE source_type='rpa_H' AND job_code=%s AND table_name=%s AND period=%s
              AND period_type='day' AND account_id=%s AND state='UNKNOWN'
              AND reason LIKE 'ATTRIBUTION_INCOMPLETE:%%' LIMIT 1""", (JOB, TABLE, period, account))
        if not cursor.fetchone():
            return False
    return True


def original_rows(cursor, shop, day):
    cursor.execute(f"""SELECT COUNT(*),COUNT(*)-COUNT(CASE WHEN attribution_status='classified'
        AND attribution_source IN ('达播','非达播') THEN 1 END)
        FROM {TABLE} WHERE query_end_date=%s AND shop_name=%s""", (day, shop))
    return cursor.fetchone()


def ledger_report(cursor, ledger):
    cursor.execute(f"""SELECT account_id,account_name,period,state,rows_count,reported_at,reason
        FROM {TASK}.data_availability_status WHERE id=%s AND source_type='rpa_H' AND table_name=%s
         AND job_code=%s AND period_type='day'""", (ledger, TABLE, JOB))
    return cursor.fetchone()


def completed(ref, evidence):
    return dict(status="completed", run_id=ref, started=True, terminal=True, full_scope_verified=True,
                reason="归档全量仍在原表，目标窗口归因已齐，后续窗口的欠缺另有台账，已通过原入口更新同店同日台账",
                evidence=evidence,
                solution={"cause": "滚动维权窗口使用同一行键更新原表归属，旧台账仍保留前次统计。",
                          "applicability": "淘宝联盟历史台账显示归因未全，原生产回执显示当日导出成功。",
                          "steps": ["按归档导出的行键核对同店原表，核实滚动维权报表里的键归属于哪一个窗口。",
                                    "只对目标店铺和窗口复用生产归因例程，核对归档键全覆盖及本窗口归因完整。迁到后续窗口的待归因行应有独立台账。",
                                    "以留存生产回执调用原上报函数，再回查原表与该店该日台账。"]})


def recover_legacy_publisher_receipt(ledger, ref, path, result):
    """Verify a committed publication misclassified by the original row-count check."""
    if result.get("run_id") != ref or result.get("reason") != "原台账上报未确认成功":
        return result
    with connect() as conn, conn.cursor() as cursor:
        report = ledger_report(cursor, ledger)
        if not report or not reserved(cursor, ledger, ref, unknown=False):
            return result
        account, shop, day, state, ledger_rows, reported, _ = report
        receipt_time = datetime.fromtimestamp(path.stat().st_mtime, timezone(timedelta(hours=8)))
        if (state != "READY" or not reported
                or not -2 <= (receipt_time.replace(tzinfo=None) - reported).total_seconds() <= 30):
            return result
        keys, _ = archive(day, shop)
        evidence = coverage(cursor, keys, shop, day)
        rows, pending = original_rows(cursor, shop, day)
        if (pending or not rows or rows != ledger_rows or evidence["present"] != evidence["archived"]
                or evidence["unclassified"] or evidence["current"] + evidence["later"] != evidence["archived"]
                or not tracked_later_pending(cursor, account, evidence)):
            return result
        return completed(ref, {**evidence, "rows": rows, "reconciled_publisher_receipt": True})


class ShopCursor:
    """Apply the production attribution routine to a subset of its report window."""

    def __init__(self, cursor, shop):
        self.cursor = cursor
        self.shop = shop

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    def execute(self, sql, args=None):
        if sql.startswith(f"SELECT shop_name, parent_order_id, row_key, attribution_source, attribution_status FROM `{TABLE}`"):
            condition = "WHERE `query_end_date`=%s"
            if sql.count(condition) != 1:
                raise ValueError("unexpected production attribution SQL")
            sql = sql.replace(condition, condition + " AND shop_name=%s")
            args = (*args, self.shop)
        return self.cursor.execute(sql, args)


def compare_cases(cases, reason):
    symptom = re.sub(r'\b\d+/\d+\b', '#', reason.split(maxsplit=1)[0].casefold())
    result = {"matching_symptom": [], "other_cases": []}
    for case in cases:
        match = re.search(r'(?m)^## 现象[ \t]*\r?\n([^\r\n]+)', case["notes"])
        case_symptom = match[1].strip().casefold() if match else None
        kind = "matching_symptom" if case_symptom == symptom else "other_cases"
        result[kind].append(case["case_id"])
    return result


def work(ledger, ref, execute, shared_cases=()):
    with connect() as conn, conn.cursor() as cursor:
        cursor.execute(f"""SELECT account_id,account_name,period,rows_count,reason,reported_at FROM {TASK}.data_availability_status
            WHERE id=%s AND source_type='rpa_H' AND table_name=%s AND job_code=%s AND period_type='day'
            AND state='UNKNOWN'""", (ledger, TABLE, JOB))
        row = cursor.fetchone()
        if not row or not reserved(cursor, ledger, ref):
            return dict(status="blocked", reason="台账业务键或中央回补占位已变化")
        account, shop, day, _, reason, baseline_reported = row
        if date.fromisoformat(day) >= datetime.now(timezone(timedelta(hours=8))).date():
            return dict(status="blocked", reason="业务日尚未关闭")
        if not reason or not reason.startswith("ATTRIBUTION_INCOMPLETE:"):
            return dict(status="blocked", reason="异常类型与淘宝联盟归因核对不匹配")
        keys, receipt = archive(day, shop)
        before = coverage(cursor, keys, shop, day)
        if before["present"] != before["archived"] or before["current"] + before["later"] != before["archived"]:
            return dict(status="blocked", reason="原报表存在缺失或比本次窗口更早的原表键", evidence=before)
        if not tracked_later_pending(cursor, account, before):
            return dict(status="blocked", reason="归档中后续窗口的待归因行没有对应异常台账", evidence=before)
        plan = repair.recompute(ShopCursor(cursor, shop), "taobao", day, apply=False)
        if not execute and plan["pending"]:
            current_count, pending = original_rows(cursor, shop, day)
            if reason.split(" ", 1)[0] == f"ATTRIBUTION_INCOMPLETE:{pending}/{current_count}":
                return dict(status="blocked", reason="台账已准确记录仍缺归属的明细", evidence=before)
        if not execute:
            preview = dict(status="ready", database=publisher.FINANCIAL_DB, table=TABLE,
                        account_column="shop_name", account_value=shop, date_column="query_end_date",
                        entry="复用留存原报表，定向运行原 recompute 和 report_receipt",
                        locking="中央回补占位与原生产归因的行锁，另检查同店同日互斥", evidence=before)
            if shared_cases:
                preview['shared_case_comparison'] = compare_cases(shared_cases, reason)
            return preview
        if not ref:
            raise ValueError("execution requires a reserved flight")
        name = f"availability:h-taobao:{account}:{day}"
        cursor.execute("SELECT GET_LOCK(%s,0)", (name,))
        if cursor.fetchone()[0] != 1:
            return dict(status="blocked", reason="同店同日归因回补正在执行")
        try:
            conn.commit()
            if not reserved(cursor, ledger, ref):
                return dict(status="blocked", reason="执行前台账或占位已变更")
            written = repair.recompute(ShopCursor(cursor, shop), "taobao", day, apply=True)
            after = coverage(cursor, keys, shop, day)
            n, missing = original_rows(cursor, shop, day)
            if (after["present"] != after["archived"] or after["current"] != n
                    or after["current"] + after["later"] != after["archived"] or after["unclassified"] != missing
                    or n < 1 or not tracked_later_pending(cursor, account, after)):
                conn.rollback()
                return dict(status="failed", run_id=ref, started=True, terminal=True, reason="归因或归档键覆盖尚未通过核验")
            conn.commit()
            publisher.report_receipt(lambda: ScopedPublisher(connect(), account, day), receipt)
            with connect() as readback, readback.cursor() as report_cursor:
                report = ledger_report(report_cursor, ledger)
            expected = "UNKNOWN" if missing else "READY"
            if (not report or not report[5] or (baseline_reported and report[5] <= baseline_reported)
                    or report[3] != expected or report[4] != n
                    or (missing and (report[6] or "").split(" ", 1)[0] != f"ATTRIBUTION_INCOMPLETE:{missing}/{n}")):
                return dict(status="failed", run_id=ref, started=True, terminal=True, reason="原台账上报未确认成功")
            if missing:
                return dict(status="failed", run_id=ref, started=True, terminal=True,
                            reported_pending=missing, reported_rows=n, reason=f"已重报，仍有 {missing} 条原单归属未就绪")
            return completed(ref, {**after, "rows": n, "updated_attribution": written["changed"]})
        finally:
            cursor.execute("SELECT RELEASE_LOCK(%s)", (name,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ledger", type=int, required=True)
    parser.add_argument("--ref")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--read-receipt", action="store_true")
    parser.add_argument("--shared-cases", action="store_true")
    args = parser.parse_args()
    try:
        if args.shared_cases and (args.execute or args.read_receipt):
            raise ValueError("shared cases are supported by the read-only preview")
        shared_cases = json.loads(sys.stdin.read(28000)) if args.shared_cases else ()
        if args.ref is not None and (len(args.ref) != 32 or any(c not in "0123456789abcdef" for c in args.ref)):
            raise ValueError("invalid flight")
        path = Path(__file__).resolve().parent / "taobao-receipts" / f"{args.ledger}-{args.ref}.json"
        if (args.execute or args.read_receipt) and not args.ref:
            raise ValueError("execution and receipt lookup require the reserved flight ID")
        if (args.execute or args.read_receipt) and path.exists():
            result = json.loads(path.read_text(encoding="utf-8"))
            if args.read_receipt:
                result = recover_legacy_publisher_receipt(args.ledger, args.ref, path, result)
        elif args.read_receipt:
            result = dict(status="uncertain", reason="未找到原执行回执")
        else:
            result = work(args.ledger, args.ref, args.execute, shared_cases)
            if args.execute and result.get("terminal") is True:
                path.parent.mkdir(exist_ok=True)
                pending = path.with_suffix(".tmp")
                pending.write_text(json.dumps(result,ensure_ascii=False),encoding="utf-8")
                pending.replace(path)
    except Exception as error:
        result = dict(status="uncertain" if args.execute else "blocked", reason=type(error).__name__+": "+str(error)[:180])
    print(json.dumps(result,ensure_ascii=True),flush=True)
