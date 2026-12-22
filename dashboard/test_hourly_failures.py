import json
import unittest
from datetime import datetime
from unittest.mock import patch

import hourly_bot as bot
import hourly_failures as hourly
import unknown_dispatch as dispatch
from unknown_watch import BEIJING, open_state

START = int(datetime(2026, 12, 15, 23, tzinfo=BEIJING).timestamp())
END = START + 3600
ROW = ("shop_db.orders", hourly.DATABASE, "2026-12-01", "整轮未补齐")


class HourlyFailures(unittest.TestCase):
    def setUp(self):
        self.db = open_state(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("""INSERT INTO gap
              (id,ledger,identity,source,tbl,period,payload,observed,due,state)
              VALUES(1,7,'test','rpa_D','orders','2026-12-01','{}',0,0,'recovered')""")
        self.db.commit()

    def final(self, body, receipt=None):
        with self.db:
            self.db.execute(
                "INSERT INTO notification VALUES('d-result-1','[1]',?,?,?)", (body, receipt, END + 50)
            )
            for i, at in enumerate((START - 10, START, END + 30)):
                info = {
                    "result": {
                        "status": "completed" if i == 2 else "failed",
                        "plan": {"database": "shop_db", "table": "orders"},
                    }
                }
                self.db.execute(
                    "INSERT INTO history VALUES(?,1,'execute',?,?)", (str(i), json.dumps(info), at)
                )

    def test_finished_hour_not_feishu_time_or_recovery_time(self):
        self.final("D 机本轮处理结束，执行端报告未补齐\n店铺隐私", "om_123")
        self.assertEqual(list(hourly.automatic_failures(self.db, START, END)), [ROW])
        self.assertFalse(list(hourly.automatic_failures(self.db, END, END + 3600)))
        self.assertFalse(list(hourly.automatic_failures(self.db, START - 3600, START)))

    def test_only_final_failure_verdict(self):
        self.final("本轮处理结束：数据仍未补齐", "suppressed_intermediate")

        def read():
            return list(hourly.automatic_failures(self.db, START, END))

        self.assertEqual(read(), [])
        for title, expected in [
            ("I 机报告本轮处理结束，UNKNOWN｜尚未确认补齐", [ROW]),
            ("本轮处理结束：数据仍未补齐", [ROW]),
            ("D 机本轮处理结束，执行端报告已补齐", []),
            ("等待重试", []),
            ("I 机报告本轮处理结束，EMPTY｜确认无数据", []),
        ]:
            self.db.execute("UPDATE notification SET body=?,receipt=NULL", (title,))
            self.assertEqual(read(), expected)

    def test_manual_uses_utc_worker_time(self):
        with patch.object(hourly, "query", return_value=[]) as query:
            list(hourly.manual_failures(None, START, END))
        _, sql, bounds = query.call_args.args
        self.assertIn("state='FAILED'", sql)
        self.assertIn("started_at IS NOT NULL", sql)
        self.assertEqual(tuple(map(str, bounds)), ("2026-12-15 15:00:00", "2026-12-15 16:00:00"))

    def receipt(self, outcome, created=START):
        request = {
            "changes": [
                {
                    "sourceDatabaseId": "order",
                    "tableName": "orders",
                    "businessDates": ["2026-12-01", "2026-12-02"],
                }
            ]
        }
        self.db.execute(
            """INSERT INTO receipt_event(ref,event_id,request,summary,due,created,outcome)
                     VALUES('recovery-1','event',?,'',0,?,?)""",
            (json.dumps(request), created, outcome),
        )

    def test_task_and_submission_failures_join_only_local_event_and_day(self):
        self.receipt("收支单已提交生成", START - 90000)
        tasks = [{"id": "t1", "status": "completed"}, {"id": "t2", "status": "interrupted"}]
        failed = [{"event_id": "event", "business_date": "2026-12-01"}]
        submitted = [
            {"event_id": "event", "business_date": "2026-12-02", "task_id": "t1"},
            {"event_id": "foreign", "business_date": "2026-12-02", "task_id": "t2"},
        ]
        with (
            patch.object(hourly, "finance_accounts", return_value=("biz", "queue")),
            patch.object(hourly, "finance_rows", side_effect=[tasks, failed, submitted]) as query,
        ):
            rows = list(hourly.receipt_failures(self.db, START, END))
        self.assertEqual([r[3] for r in rows], ["提交失败", "部分规则生成失败"])
        self.assertEqual(query.call_args_list[0].args[0], "queue")
        self.assertIn("failed_rule_count>0", query.call_args_list[0].args[1])
        self.assertEqual(query.call_args_list[-1].args[2], ["t1", "t2"])

    @patch.object(hourly, "failed_events", return_value=[])
    def test_no_match_unconfirmed_and_waits_silent(self, _):
        self.receipt(None)
        for outcome in (
            None,
            "收支单已提交生成",
            "收支单提交结果未确认",
            "收支单未生成，未匹配到生成规则",
        ):
            self.db.execute("UPDATE receipt_event SET outcome=?", (outcome,))
            self.assertEqual(list(hourly.receipt_failures(self.db, START, END)), [])
        self.db.execute("UPDATE receipt_event SET outcome='收支单未提交，日期需核实'")
        (row,) = hourly.receipt_failures(self.db, START, END)
        self.assertEqual(row, ("orders", hourly.RECEIPT, "2026-12-01", "未能提交", None))

    @patch.object(hourly, "failed_events", return_value=[])
    def test_rejected_post_only_unconfirmed_days(self, _):
        self.receipt("收支单未生成，提交失败", START - 3600)
        self.db.execute("UPDATE receipt_event SET results=?", (json.dumps({"2026-12-01": "已提交"}),))
        self.db.execute(
            """INSERT INTO receipt_trace(event_id,requested,method,http_status)
                           VALUES('event',?,'POST',422)""",
            (START,),
        )
        (row,) = hourly.receipt_failures(self.db, START, END)
        self.assertEqual(row[2:4], ("2026-12-02", "提交失败"))

    def test_deduplicate_and_group_by_table_kind_and_date(self):
        with (
            patch.object(hourly, "connect"),
            patch("dashboard.physical_tables", return_value={"orders": ["shop_db"]}),
            patch.object(hourly, "automatic_failures", return_value=[("orders", *ROW[1:]), ROW]),
            patch.object(hourly, "manual_failures", return_value=[]),
            patch.object(
                hourly,
                "receipt_failures",
                return_value=[("orders", hourly.RECEIPT, ROW[2], "提交失败", "test")],
            ),
        ):
            rows = hourly.collect(self.db, {"receipt_source_ids": {"shop_db": "test"}}, START, END)
        self.assertEqual(len(rows), 2)
        card = json.loads(hourly.cards(rows, START)[0])
        self.assertIn("2026-12-16 00:00", card["header"]["subtitle"]["content"])
        self.assertEqual(card["header"]["template"], "red")
        metrics, _, table, _ = card["body"]["elements"]
        for col in metrics["columns"]:
            self.assertIn("1", col["elements"][0]["content"])
        self.assertEqual({r["kind"] for r in table["rows"]}, {hourly.DATABASE, hourly.RECEIPT})
        self.assertEqual({r["table"] for r in table["rows"]}, {"shop_db.orders"})

    def test_pagination_keeps_every_row(self):
        rows = [("db." + "长" * 120 + str(n), *ROW[1:]) for n in range(145)]
        pages = hourly.cards(rows, START)
        self.assertGreater(len(pages), 1)
        self.assertTrue(all(len(p.encode()) < 28000 for p in pages))
        result = [r["table"] for p in pages for r in json.loads(p)["body"]["elements"][2]["rows"]]
        self.assertEqual(result, [r[0] for r in rows])

    def test_missing_ack_retry_and_group_only(self):
        with (
            patch.object(hourly, "collect", return_value=[ROW]) as collect,
            patch.object(bot, "access_token", return_value="mock"),
            patch.object(
                bot,
                "request",
                side_effect=[{"data": {"message_id": ""}}, {"data": {"message_id": "om_ok"}}],
            ) as request,
            patch.object(dispatch.subprocess, "run") as private,
        ):
            with self.assertRaises(RuntimeError):
                hourly.run(self.db, {}, END + 60, dispatch.send_outbox)
            dispatch.notify(self.db, None, {})
            hourly.run(self.db, {}, END + 180, dispatch.send_outbox)
            hourly.run(self.db, {}, END + 200, dispatch.send_outbox)
            private.assert_not_called()
        self.assertEqual(collect.call_count, 1)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(request.call_args_list[0], request.call_args_list[1])
        payload = request.call_args.args[1]
        self.assertEqual(payload["receive_id"], "oc_1d82e403cb9811b25e1e2afdae6d513b")
        self.assertEqual(payload["msg_type"], "interactive")
        self.assertEqual(self.db.execute("SELECT receipt FROM notification").fetchone()[0], "om_ok")

    def test_empty_hour_sends_one_green_card_without_empty_table(self):
        with (
            patch.object(hourly, "collect", return_value=[]) as collect,
            patch.object(bot, "deliver", return_value="om_green") as deliver,
        ):
            hourly.run(self.db, {}, END + 60, dispatch.send_outbox)
            hourly.run(self.db, {}, END + 120, dispatch.send_outbox)
        collect.assert_called_once()
        deliver.assert_called_once()
        ref, body = deliver.call_args.args
        self.assertEqual(ref, f"{hourly.PREFIX}{START}-1")
        card = json.loads(body)
        self.assertEqual(card["header"]["template"], "green")
        self.assertIn("本小时无异常", card["header"]["title"]["content"])
        self.assertIn("2026-12-16 00:00", card["header"]["subtitle"]["content"])
        metrics, note = card["body"]["elements"]
        self.assertEqual(metrics["columns"][0]["background_style"], "green-50")
        for col in metrics["columns"]:
            self.assertIn("0", col["elements"][0]["content"])
        self.assertIn("收支单", note["content"])

    def test_incomplete_scan_does_not_send_green_card(self):
        with self.assertRaises(ValueError):
            hourly.cards(None, START)

    def test_interrupted_scan_resumes_each_hour_once(self):
        with (
            patch.object(hourly, "collect", side_effect=[OSError(), [], [], []]) as collect,
            patch.object(bot, "deliver", return_value="om_green") as deliver,
        ):
            with self.assertRaises(OSError):
                hourly.run(self.db, {}, END + 60, dispatch.send_outbox)
            deliver.assert_not_called()
            hourly.run(self.db, {}, END + 7201, dispatch.send_outbox)
        self.assertEqual([c.args[2] for c in collect.call_args_list], [START, START, END, END + 3600])
        self.assertEqual(len({call.args[0] for call in deliver.call_args_list}), 3)
