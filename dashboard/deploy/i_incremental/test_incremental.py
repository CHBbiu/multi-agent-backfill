"""Exercise generated production functions with an in-memory SQL database only."""
import ast
import datetime as dt
import hashlib
import json
from decimal import Decimal
from pathlib import Path
import sqlite3
import subprocess
import unittest
from types import SimpleNamespace

import build

DAY = dt.date(2026, 12, 10)
AT = dt.datetime(2026, 12, 10, 11, 30)
REFS = {
    "jd": "origin/feat/jd-merchant-reconciliation-20261110:jdRPA/jd_rpa/mysql_store.py",
    "jg": "origin/feature/xhsjg-rpa-20261110:xhsjgRPA/xhsjg/financial.py",
    "orders": "origin/xhs_merchant_orders_hourly:src/platforms/xhs_merchant_orders/repository.py",
}
ORDER_COLS = ("brand", "order_id", "sku_spec_id", "order_created_at", "amount")
sqlite3.register_adapter(dt.date, lambda d: d.isoformat())
sqlite3.register_adapter(dt.datetime, lambda t: t.isoformat(" "))
sqlite3.register_converter("date", lambda raw: dt.date.fromisoformat(raw.decode()))
sqlite3.register_converter("timestamp", lambda raw: dt.datetime.fromisoformat(raw.decode()))


def original(name):
    if all(p.exists() for p in build.SOURCES.values()):
        return build.SOURCES[name].read_text(encoding="utf-8-sig")
    text = subprocess.check_output(["git", "-C", r"D:\RPA代码\d_project_rpa",
                                    "show", REFS[name]]).decode("utf-8-sig").replace("\r\n", "\n")
    # Local branch has the identical function at EOF in a split-out repository.
    return text + ("\n\ndef take_lock(): pass\n" if name == "orders" else "")


def collector(name, db):
    text = build.convert(name, original(name))
    tree = ast.parse(text)
    keep = {"verify_rows", "write_snapshot", "FinancialRepository", "prepare_rows",
            "replace_day", "dumps", "optional"}
    tree.body = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef))
                 and (n.name in keep or n.name.startswith("_inc_") or n.name == "_IncReview")]
    if name == "jg":
        repo = next(n for n in tree.body if n.name == "FinancialRepository")
        repo.body = [n for n in repo.body if getattr(n, "name", "") in ("publish", "_verify")]
    else:
        tree.body = [n for n in tree.body if n.name != "prepare_rows"]
    code = ast.unparse(tree).upper()
    assert "DELETE FROM" not in code and "REPLACE INTO" not in code
    from collections import Counter
    env = dict(dt=dt, date=dt.date, connect=lambda: db, TABLE="orders", DB_COLUMNS=ORDER_COLS,
               assert_contract=lambda c: None, TABLES={"pending": "pending", "settled": "settled"},
               RpaError=RuntimeError, DATABASE="isolated", ROOT=Path("."), now=lambda: AT,
               validate_schema=lambda *a: None, write_json=lambda *a: None, json=json,
               hashlib=hashlib, Decimal=Decimal, Counter=Counter, EMPTY=("", None), DETAIL="flows")
    exec(compile(tree, name, "exec"), env)
    return SimpleNamespace(**env)


class Memory:
    def __init__(self):
        self.db = sqlite3.connect(":memory:", detect_types=sqlite3.PARSE_DECLTYPES)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("GET_LOCK", 2, lambda *_: 1)
        self.db.create_function("RELEASE_LOCK", 1, lambda *_: 1)
        self.db.executescript("""
            CREATE TABLE orders(brand, order_id, sku_spec_id, order_created_at timestamp, amount);
            CREATE TABLE flows(id INTEGER PRIMARY KEY, account_id, account_name,
                delivery_date date, settlement_customer_name, operation_type, business_type,
                fund_type, occurred_amount INTEGER, occurred_at timestamp, remark, transaction_id,
                account_code, login_account, brand, account_note, row_hash, duplicate_seq,
                sync_batch_id, source_file, source_file_sha256, source_row_no, raw_row_json,
                collected_at timestamp, operate_date AS (date(occurred_at)) STORED,
                UNIQUE(account_id,operate_date,row_hash,duplicate_seq));
        """)
        for table in ("pending", "settled"):
            self.db.execute(f"""CREATE TABLE {table}(id INTEGER PRIMARY KEY, shop_code, order_date date,
                record_type, order_no, business_document_no, product_no, settlement_item, fee_name,
                fee_category, fee_amount, settlement_total, income_total, expense_total, source_row_no,
                sync_batch_id, UNIQUE(shop_code,order_date,record_type,source_row_no))""")
        self.cur = self.db.cursor()
        self.writes = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def cursor(self):
        return self

    def close(self):
        pass

    def begin(self):
        self.db.execute("BEGIN")

    def commit(self):
        self.db.commit()

    def rollback(self):
        self.db.rollback()

    @property
    def rowcount(self):
        return self.cur.rowcount

    def execute(self, sql, params=()):
        if not sql.startswith("SELECT"):
            self.writes.append(sql)
        self.cur.execute(sql.replace("%s", "?").replace(" FOR UPDATE", ""),
                         tuple(int(v) if isinstance(v, Decimal) else v for v in params))

    def executemany(self, sql, rows):
        for row in rows:
            self.execute(sql, row)

    def fetchone(self):
        return dict(self.cur.fetchone())

    def fetchall(self):
        return list(map(dict, self.cur.fetchall()))


def order(sku="A", amount=8):
    return ("shop", "order", sku, AT, amount)


def fee(number="x", position=1, amount=10, batch="one"):
    return dict(shop_code="shop", order_date=DAY, record_type="fee_detail", order_no=number,
                business_document_no=None, product_no="p", settlement_item="s", fee_name="fee",
                fee_category="c", fee_amount=amount, settlement_total=None, income_total=None,
                expense_total=None, source_row_no=position, sync_batch_id=batch)


def flow(amount, tx=None):
    return SimpleNamespace(raw={}, delivery_date=DAY, operation_type="expense", fund_type="cash",
                           occurred_amount=Decimal(amount), occurred_at=AT, remark=None,
                           transaction_id=tx, source_row=2)


class TestIncremental(unittest.TestCase):
    def setUp(self):
        self.db = Memory()
        self.addCleanup(self.db.db.close)
        self.rows = self.db.db.execute

    def orders(self, *items, dry=False):
        return collector("orders", self.db).replace_day("shop", DAY, list(items), dry_run=dry)

    def jd(self, pending, settled=None, rollback=False):
        return collector("jd", self.db).write_snapshot(
            dict(shop="shop", order_date=str(DAY), batch_id="b"),
            {"pending": pending, "settled": settled or []}, rollback_test=rollback)

    def jg(self, *items, batch="first"):
        repo = collector("jg", self.db).FinancialRepository()
        repo._finish = lambda *args: None
        evidence = dict(query_start=str(DAY), query_end=str(DAY), query_success=True,
                        query_total=len(items), confirmed_empty=not items)
        repo.publish(self.db, dict(observed_identity=dict(id="id", name="name"),
                     operate_date=str(DAY), operate_date_to=str(DAY), batch_id=batch,
                     status="success" if items else "no_data"),
                     dict(code="test", username="user"), items, evidence, batch, "sha")
        return evidence["incremental"]

    def test_three_originals_guarded(self):
        for name in REFS:
            with self.assertRaises(ValueError):
                build.convert(name, original(name).replace(build.BLOCKS[name][0],
                                                           build.BLOCKS[name][0] + "#changed"))

    def test_order_sku_isolation_and_rerun(self):
        self.orders(order(), order("B"))
        self.db.writes.clear()
        self.orders(order("B"), order())
        self.assertEqual(self.db.writes, [])
        self.orders(order("B", 11), order(), order("C"))
        self.assertEqual(len(self.db.writes), 2)
        self.assertEqual([tuple(r) for r in self.rows("SELECT sku_spec_id,amount FROM orders")],
                         [("A", 8), ("B", 11), ("C", 8)])

    def test_missing_order_kept_for_review(self):
        self.orders(order(), order("B"))
        result = self.orders(order("B", 20))
        self.assertEqual(result["database_rows"], 2)
        self.assertEqual(result["incremental"]["retained_for_review"], 1)
        self.assertEqual(self.rows("SELECT amount FROM orders WHERE sku_spec_id='A'").fetchone()[0], 8)

    def test_empty_cannot_erase_history(self):
        self.orders(order())
        with self.assertRaisesRegex(RuntimeError, "empty_with_existing"):
            self.orders()
        self.assertEqual(self.rows("SELECT count(*) FROM orders").fetchone()[0], 1)

    def test_invalid_key_and_day(self):
        for row in (order(""), ("shop", "order", "A", AT + dt.timedelta(days=1), 8)):
            with self.assertRaises(RuntimeError):
                self.orders(row)
        with self.assertRaisesRegex(RuntimeError, "nonunique"):
            self.orders(order(), order())
        self.assertEqual(self.db.writes, [])

    def test_dry_run(self):
        self.assertEqual(self.orders(order(), dry=True)["status"], "dry_run")
        self.assertEqual(self.db.writes, [])

    def test_readback_failure_rolls_back(self):
        self.rows("CREATE TRIGGER corrupt AFTER INSERT ON orders BEGIN UPDATE orders SET amount=0; END")
        with self.assertRaisesRegex(RuntimeError, "readback_mismatch"):
            self.orders(order())
        self.assertEqual(self.rows("SELECT count(*) FROM orders").fetchone()[0], 0)

    def test_jd_row_reorder(self):
        self.jd([fee(), fee("y", 2)])
        self.db.writes.clear()
        self.jd([fee("y", 1, batch="two"), fee("x", 2, batch="two")])
        self.assertEqual(self.db.writes, [])
        self.jd([fee("y", 1, 11), fee("x", 2)])
        self.assertEqual(tuple(self.rows("SELECT id,fee_amount FROM pending WHERE order_no='y'").fetchone()), (2, 11))

    def test_jd_duplicate_fee(self):
        self.jd([fee(), fee(position=2)])
        self.db.writes.clear()
        self.jd([fee(), fee(position=2)])
        self.assertEqual(self.db.writes, [])
        with self.assertRaisesRegex(RuntimeError, "ambiguous"):
            self.jd([fee(), fee(position=2, amount=12)])

    def test_jd_occupied_slot(self):
        self.jd([fee()])
        with self.assertRaisesRegex(RuntimeError, "occupied_export_position"):
            self.jd([fee("y")])
        self.assertEqual(self.rows("SELECT order_no FROM pending").fetchone()[0], "x")

    def test_jd_atomic_rollback(self):
        self.jd([fee()], [fee()])
        with self.assertRaisesRegex(RuntimeError, "intentional"):
            self.jd([fee(amount=22)], [fee(amount=33)], rollback=True)
        for table in ("pending", "settled"):
            self.assertEqual(self.rows(f"SELECT fee_amount FROM {table}").fetchone()[0], 10)

    def test_jg_amount_changes_without_id(self):
        self.jg(flow(10))
        self.db.writes.clear()
        self.jg(flow(10), batch="rerun")
        self.assertEqual(self.db.writes, [])
        self.jg(flow(12), batch="changed")
        self.assertEqual(tuple(self.rows("SELECT id,occurred_amount,sync_batch_id FROM flows").fetchone()),
                         (1, 12, "changed"))

    def test_jg_transaction_ids(self):
        self.jg(flow(10, "a"), flow(10, "b"))
        report = self.jg(flow(10, "a"), flow(22, "c"))
        self.assertEqual((report["inserted"], report["retained_for_review"]), (1, 1))
        self.assertEqual(self.rows("SELECT count(*) FROM flows").fetchone()[0], 3)

    def test_jg_duplicate_without_id(self):
        self.jg(flow(10), flow(10))
        self.db.writes.clear()
        self.jg(flow(10), flow(10), batch="rerun")
        self.assertEqual(self.db.writes, [])
        with self.assertRaisesRegex(RuntimeError, "ambiguous_change"):
            self.jg(flow(10), flow(12))


if __name__ == "__main__":
    unittest.main()
