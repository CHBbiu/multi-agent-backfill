"""Read final backfill results and actual receipt tasks. Only the dispatcher sends cards."""

from __future__ import annotations

import json
import logging
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pymysql
import yaml
from hourly_bot import secrets
from receipt_backfills import ERRORS, SOURCES
from storage import BEIJING, JOB_TABLE, connect, query
from unknown_watch import ENV

# The existing dispatcher's generic text retry loop excludes recovery-*.
PREFIX = "recovery-hourly-"
LOG = logging.getLogger(__name__)
QUEUE = "finance_center_receipt_queue_v2"
DATABASE = "数据库回补失败"
RECEIPT = "回补生成收支单失败"
HOUR = 3600


def local_time(stamp):
    return datetime.fromtimestamp(stamp, BEIJING).replace(tzinfo=None)


def automatic_failures(db, start, end):
    # A gap may recover later. Bind to its final outbox verdict and the run that
    # produced it, never to today's mutable gap state or the time Feishu replied.
    rows = db.execute(
        """
        SELECT g.tbl,g.period,h.evidence,n.body
        FROM notification n JOIN json_each(n.gaps) j
        JOIN gap g ON g.id=j.value
        JOIN history h ON h.rowid=(
            SELECT x.rowid FROM history x WHERE x.gap_id=g.id
              AND (n.tried IS NULL OR x.ended<=n.tried)
              AND coalesce(json_extract(x.evidence,'$.result.status'),'') NOT IN ('completed','empty')
            ORDER BY x.ended DESC,x.rowid DESC LIMIT 1)
        WHERE h.ended>=? AND h.ended<? AND n.body<>''
          AND n.id NOT LIKE 'recovery-%' AND n.id NOT LIKE 'i-fault-%'
          AND (n.receipt IS NULL OR n.receipt LIKE 'om_%')
    """,
        (start, end),
    )
    for row in rows:
        headline = row["body"].splitlines()[0]
        if not headline.endswith(
            (
                "本轮处理结束：数据仍未补齐",
                "机本轮处理结束，执行端报告未补齐",
                "机报告本轮处理结束，UNKNOWN｜尚未确认补齐",
            )
        ):
            continue
        evidence = json.loads(row["evidence"])
        result = evidence.get("result") or {}
        plan = result.get("plan") or evidence.get("plan") or {}
        table = row["tbl"]
        if (
            isinstance(plan, dict)
            and plan.get("database")
            and "." not in table
            and plan.get("table", table) == table
        ):
            table = plan["database"] + "." + table
        yield table, DATABASE, row["period"], "整轮未补齐"


def manual_failures(conn, start, end):
    # AUTO_HELD reservations have no worker start. Their final verdict is above.
    times = tuple(datetime.fromtimestamp(t, timezone.utc).replace(tzinfo=None) for t in (start, end))
    for job in query(
        conn,
        f"""SELECT table_name,period FROM {JOB_TABLE}
            WHERE active IS NULL AND state='FAILED' AND started_at IS NOT NULL
            AND completed_at>=%s AND completed_at<%s""",
        times,
    ):
        yield job["table_name"], DATABASE, str(job["period"]), "手动回补失败"


def finance_accounts():
    path = (
        Path.home()
        / "Desktop/财分中枢系统/finance-center-platform/backend/config/finance.production.yaml"
    )
    primary = yaml.safe_load(path.read_text(encoding="utf-8-sig"))["databases"]["receipt"]
    if primary["database"].lower() != "fd-172731-daily_income_expense":
        raise ValueError("收支业务库不符")
    business = {k: primary[k] for k in ("host", "port", "user", "password", "database")}
    return business, dict(business, user=QUEUE, password=secrets()["queue_password"], database=QUEUE)


def finance_rows(account, sql, params):
    with closing(
        pymysql.connect(
            **account,
            charset="utf8mb4",
            connect_timeout=5,
            read_timeout=15,
            cursorclass=pymysql.cursors.DictCursor,
        )
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("START TRANSACTION READ ONLY")
        return query(conn, sql, params)


def failed_events(start, end):
    # Separate production accounts. Never join the stale pre-migration task
    # table in the business database or match tasks on date/rule alone.
    business, queue = finance_accounts()
    times = local_time(start), local_time(end)
    failed = finance_rows(
        queue,
        """SELECT id,status FROM fca_receipt_generation_tasks
        WHERE completed_at>=%s AND completed_at<%s
        AND (status IN ('failed','interrupted') OR (status='completed' AND failed_rule_count>0))""",
        times,
    )
    status = {row["id"]: row["status"] for row in failed}
    tasks = list(status)
    events = finance_rows(
        business,
        """SELECT event_id,business_date FROM fca_receipt_backfill_events
        WHERE status='failed' AND updated_at>=%s AND updated_at<%s""",
        times,
    )
    for row in events:
        yield row["event_id"], str(row["business_date"]), "提交失败"
    for offset in range(0, len(tasks), 200):
        batch = tasks[offset : offset + 200]
        marks = ",".join(["%s"] * len(batch))
        events = finance_rows(
            business,
            f"""SELECT event_id,business_date,task_id
            FROM fca_receipt_backfill_events WHERE status='submitted' AND task_id IN ({marks})""",
            batch,
        )
        for row in events:
            reason = {
                "completed": "部分规则生成失败",
                "failed": "生成任务失败",
                "interrupted": "生成任务中断",
            }[status[row["task_id"]]]
            yield row["event_id"], str(row["business_date"]), reason


def receipt_failures(db, start, end):
    # Only this dispatcher's event IDs. A request may be much older than its task.
    failures = {(event, day): reason for event, day, reason in failed_events(start, end)}
    for (event, day), reason in failures.items():
        row = db.execute("SELECT request FROM receipt_event WHERE event_id=?", (event,)).fetchone()
        if row:
            for change in json.loads(row["request"]).get("changes", []):
                if day in change["businessDates"]:
                    yield change["tableName"], RECEIPT, day, reason, change["sourceDatabaseId"]

    # Invalid scopes and rejected POSTs can have no record in the finance DB.
    # A no_match, pending request or network timeout is not a proven failure.
    rows = db.execute(
        """SELECT e.*,g.tbl,g.period,t.http_status AS code,t.method AS last_method
        FROM receipt_event e LEFT JOIN receipt_trace t ON t.rowid=(
            SELECT r.rowid FROM receipt_trace r WHERE r.event_id=e.event_id
            ORDER BY r.requested DESC,r.rowid DESC LIMIT 1)
        LEFT JOIN notification n ON n.id=e.ref
        LEFT JOIN gap g ON g.id=coalesce(json_extract(n.gaps,'$[0]'),
            CASE WHEN e.ref GLOB 'recovery-[0-9]*' THEN CAST(substr(e.ref,10) AS INTEGER) END)
        WHERE e.outcome IS NOT NULL AND coalesce(t.requested,e.created)>=?
          AND coalesce(t.requested,e.created)<?""",
        (start, end),
    )
    for row in rows:
        if row["outcome"].startswith("收支单未提交"):
            table = row["tbl"] or row["summary"].partition("数据表：")[2].strip()
            day = row["period"] or row["summary"].partition("｜")[2].split("\n")[0]
            yield table or "表名待核实", RECEIPT, day or "日期待核实", "未能提交", None
        elif row["last_method"] == "POST" and row["code"] in ERRORS:
            confirmed = json.loads(row["results"])
            for change in json.loads(row["request"])["changes"]:
                for day in change["businessDates"]:
                    if day not in confirmed and (row["event_id"], day) not in failures:
                        yield change["tableName"], RECEIPT, day, "提交失败", change["sourceDatabaseId"]


def collect(db, cfg, start, end):
    from dashboard import physical_tables

    sources = {**SOURCES, **cfg.get("receipt_source_ids", {})}
    items = list(automatic_failures(db, start, end))
    for table, kind, day, reason, alias in receipt_failures(db, start, end):
        names = [name for name, value in sources.items() if value == alias]
        if len(names) == 1:
            table = names[0] + "." + table
        items.append((table, kind, day, reason))
    with closing(connect(ENV, readonly=True)) as conn:
        items.extend(manual_failures(conn, start, end))
        names = physical_tables(conn, [t for t, *_ in items if "." not in t])
    rows = set()
    for table, kind, day, reason in items:
        if "." not in table and len(names.get(table, [])) == 1:
            table = names[table][0] + "." + table
        rows.add((table, kind, day, reason))
    return sorted(rows)


def metric(value, label, primary=False):
    color = "red" if value else "green"
    number = f"## <font color='{color}'>{value}</font>" if primary else f"**{value}**"
    return {
        "tag": "column",
        "width": "weighted",
        "weight": 2 if primary else 1,
        "background_style": f"{color}-50" if primary else "grey-50",
        "padding": "12px",
        "vertical_align": "center",
        "elements": [
            {"tag": "markdown", "text_align": "center", "content": number},
            {
                "tag": "markdown",
                "text_align": "center",
                "text_size": "notation",
                "content": f"<font color='grey'>{label}</font>",
            },
        ],
    }


def cards(items, start):
    if items is None:
        raise ValueError("本小时检查未完成")
    metrics = [
        metric(len({r[0] for r in items}), "失败涉及表数（去重）", True),
        metric(len({r[0] for r in items if r[1] == DATABASE}), "数据库回补失败"),
        metric(len({r[0] for r in items if r[1] == RECEIPT}), "收支单生成失败"),
    ]
    fields = [
        ("table", "数据库表", "40%"),
        ("kind", "失败类型", "24%"),
        ("day", "业务日期", "16%"),
        ("reason", "结果", "20%"),
    ]
    columns = [
        {"name": name, "display_name": label, "data_type": "text", "width": width}
        for name, label, width in fields
    ]
    rows = [{"table": t, "kind": k, "day": d, "reason": r} for t, k, d, r in items]
    pages = []
    page = []
    size = 0
    for row in rows:
        length = len(json.dumps(row, ensure_ascii=False).encode("utf-8")) + 1
        if page and (size + length > 20000 or len(page) >= 50):
            pages.append(page)
            page, size = [], 0
        page.append(row)
        size += length
    pages.append(page)
    window = f"{local_time(start):%Y-%m-%d %H:%M} — {local_time(start + HOUR):%Y-%m-%d %H:%M}"
    result = []
    for index, chunk in enumerate(pages, 1):
        part = f"（{index}/{len(pages)}）" if len(pages) > 1 else ""
        card = {
            "schema": "2.0",
            "config": {"width_mode": "fill", "update_multi": True},
            "header": {
                "template": "red" if items else "green",
                "title": {
                    "tag": "plain_text",
                    "content": "回补失败小时汇总" + part if items else "回补小时汇总 · 本小时无异常",
                },
                "subtitle": {"tag": "plain_text", "content": "北京时间 " + window},
            },
            "body": {
                "direction": "vertical",
                "padding": "12px",
                "vertical_spacing": "12px",
                "elements": [
                    {
                        "tag": "column_set",
                        "flex_mode": "none",
                        "horizontal_spacing": "12px",
                        "columns": metrics,
                    },
                    {"tag": "markdown", "content": "**失败明细**"},
                    {
                        "tag": "table",
                        "page_size": 10,
                        "row_height": "auto",
                        "row_max_height": "240px",
                        "freeze_first_column": True,
                        "columns": columns,
                        "rows": chunk,
                        "header_style": {"text_align": "left", "background_style": "grey", "bold": True},
                    },
                    {
                        "tag": "markdown",
                        "text_size": "notation",
                        "content": (
                            "<font color='grey'>按失败发生时间汇总。同一张表可能涉及两类失败，"
                            "总数只算一次。收支单按核算日期列出。</font>"
                        ),
                    },
                ],
            },
        }
        if not items:
            card["body"]["elements"][1:] = [
                {"tag": "markdown", "content": "本小时未发现数据库回补失败或回补后生成收支单失败。"}
            ]
        payload = json.dumps(card, ensure_ascii=False, separators=(",", ":"))
        if len(payload.encode("utf-8")) > 28000:
            raise ValueError("卡片超过大小限制")
        result.append(payload)
    return result


def run(db, cfg, now, send):
    """Caller holds the hourly process lock. Persist cards and cursor atomically."""
    end = int(now // HOUR) * HOUR
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS hourly_failure_cursor(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), next_hour INTEGER NOT NULL)""")
        db.execute("INSERT OR IGNORE INTO hourly_failure_cursor VALUES(1,?)", (end - HOUR,))
    start = db.execute("SELECT next_hour FROM hourly_failure_cursor WHERE singleton=1").fetchone()[0]
    while start < end:
        items = collect(db, cfg, start, start + HOUR)
        pages = cards(items, start)
        with db:
            for number, body in enumerate(pages, 1):
                ref = f"{PREFIX}{start}-{number}"
                db.execute("INSERT INTO notification(id,gaps,body) VALUES(?,'[]',?)", (ref, body))
            db.execute("UPDATE hourly_failure_cursor SET next_hour=? WHERE singleton=1", (start + HOUR,))
        LOG.info("Hour %s: %d rows, %d cards queued", local_time(start), len(items), len(pages))
        start += HOUR
    pending = db.execute(
        """SELECT id,body FROM notification WHERE id GLOB ?
                            AND receipt IS NULL ORDER BY rowid""",
        (PREFIX + "*",),
    ).fetchall()
    for ref, body in pending:
        with db:
            db.execute("UPDATE notification SET tried=? WHERE id=?", (now, ref))
        send(db, cfg, ref, body, hourly_card=True)
        if not db.execute("SELECT receipt FROM notification WHERE id=?", (ref,)).fetchone()[0]:
            raise RuntimeError("群卡片回执待确认")
        LOG.info("Delivered %s", ref)
