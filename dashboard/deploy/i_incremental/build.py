"""Generate isolated I-machine source candidates from verified original functions."""
from hashlib import sha256
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SOURCES = {
    "jd": Path(r"D:\RPA代码\d_project_rpa-jd-reconciliation\jdRPA\jd_rpa\mysql_store.py"),
    "jg": Path(r"C:\Users\2024\Documents\Codex\2026-11-10\https-codeup-aliyun-com-60097e91640593207be31b6b-autoapi\d_project_rpa\xhsjgRPA\xhsjg\financial.py"),
    "orders": Path(r"D:\RPA代码\xhs_runtime\d_project_rpa\scripts\xhs_merchant_orders_hourly.py"),
}
BLOCKS = {
    "jd": ("def verify_rows(", "def import_manifest(",
           "4e5cbc7847502ce62d9b8233ef9c14f96c995dcdbe8e3ce494c9cf0ceaa56afa"),
    "jg": ("    def publish(", "",
           "1e354beaba4084ab90fe184f914ea1c043e6a9183ddc627ddadf02e54635ad45"),
    "orders": ("def replace_day(", "def take_lock(",
               "d6d356f7419ae8b15926e2753dea4ed7c8b35c69e1d93a11606fb61e13fd4d8e"),
}


def jd(block):
    verify = '''def verify_rows(cursor, state, rows, shop, day):
    found, audit = _inc_verify(cursor, "jd", TABLES[state],
                               "shop_code=%s AND order_date=%s", (shop, day), rows)
'''
    write = '''                if any(row["shop_code"] != shop or row["order_date"] != day for row in rows):
                    raise RpaError("mysql_outside_scope")
                counts, _, _ = _inc_write(cursor, "jd", TABLES[state],
                                           "shop_code=%s AND order_date=%s", (shop, day), rows)
                if rollback_test and state == list(prepared)[-1]:
                    raise RpaError("intentional_mysql_rollback_test")
                report["states"][state] = verify_rows(cursor, state, rows, shop, day)
                report["states"][state]["incremental"] = counts
'''
    group = block[block.index("    cursor.execute(f'SELECT record_type,COUNT"):block.index("                cursor.execute(f'DELETE")]
    group = group.replace("'all_fields_readback_verified': True,",
                          "'business_fields_verified': True, 'retained_for_review': audit['retained_for_review'],")
    tail = block[block.index("            connection.commit()"):]
    return verify + group + write + tail


def jg(block):
    head = block[:block.index('                cur.execute(f"DELETE')]
    write = '''                for item in prepared:
                    stamp = item["collected_at"]
                    item["collected_at"] = stamp.replace(microsecond=(stamp.microsecond // 1000) * 1000)
                changes, _, _ = _inc_write(
                    cur, "jg", DETAIL, "account_id=%s AND operate_date BETWEEN %s AND %s",
                    (identity["id"], start, end), prepared)
                evidence["incremental"] = changes
'''
    tail = block[block.index("                self._verify("):block.index("    def _verify(")]
    tail = tail.replace("        except Exception:\n            try:\n                db.rollback()",
                        "        except Exception as failure:\n            try:\n                db.rollback()")
    tail = tail.replace('            if committing:',
                        '            if isinstance(failure, _IncReview):\n'
                        '                raise RpaError(str(failure)) from failure\n'
                        '            if committing:')
    verify = '''    def _verify(self, cur, result, prepared, amount):
        found, audit = _inc_verify(
            cur, "jg", DETAIL, "account_id=%s AND operate_date BETWEEN %s AND %s",
            (result["observed_identity"]["id"], result["operate_date"], result["operate_date_to"]),
            prepared)
        # Only the current export contributes to this batch's total.
        from collections import Counter
        available = Counter((r["row_hash"], r["duplicate_seq"], r["occurred_amount"]) for r in found)
        expected = Counter((r["row_hash"], r["duplicate_seq"], r["occurred_amount"]) for r in prepared)
        if (expected - available or len(found) != len(prepared) + audit["retained_for_review"]
                or sum((r["occurred_amount"] for r in prepared), Decimal("0.00")) != amount):
            raise RpaError("database.readback_mismatch")
'''
    return head + write + tail + verify


def orders(block):
    return '''def replace_day(brand: str, day: dt.date, rows: list[tuple], *, dry_run: bool) -> dict:
    """Merge one validated export, keeping missing items for separate review."""
    import hashlib
    if any(len(row) != len(DB_COLUMNS) for row in rows):
        raise _IncReview("incremental.incomplete_order")
    incoming = [dict(zip(DB_COLUMNS, row)) for row in rows]
    if any(r["brand"] != brand or r["order_created_at"].date() != day for r in incoming):
        raise _IncReview("incremental.outside_order_scope")
    lock = "xhs-order:" + hashlib.sha256(f"{brand}:{day}".encode()).hexdigest()[:48]
    connection = connect()
    try:
        with connection.cursor() as cursor:
            assert_contract(cursor)
            # This table has no unique index. Serialize even the first insert of a day.
            if not dry_run:
                cursor.execute("SELECT GET_LOCK(%s, 0) AS acquired", (lock,))
                if cursor.fetchone()["acquired"] != 1:
                    raise RuntimeError("incremental.orders_busy")
                connection.begin()
            changes, previous, actual = _inc_write(
                cursor, "orders", TABLE,
                "brand=%s AND order_created_at >= %s AND order_created_at < %s",
                (brand, day, day + dt.timedelta(days=1)), incoming, dry_run=dry_run)
        if dry_run:
            connection.rollback()
        else:
            connection.commit()
        status = "dry_run" if dry_run else ("ok" if incoming else "no_data")
        return {"previous_rows": previous, "database_rows": actual, "status": status,
                "incremental": changes}
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()  # The dedicated connection owns the named lock.
'''


def convert(name, text):
    start, stop, digest = BLOCKS[name]
    if text.count(start) != 1 or (stop and text.count(stop) != 1):
        raise ValueError("Unexpected function boundaries in " + name)
    i = text.index(start)
    j = text.index(stop, i) if stop else len(text)
    block = text[i:j]
    if sha256(block.strip().encode()).hexdigest() != digest:
        raise ValueError("Source changed, review required for " + name)
    new = {"jd": jd, "jg": jg, "orders": orders}[name](block)
    helper = (HERE / "incremental.py").read_text(encoding="utf-8")
    helper = helper[helper.index("class _IncReview"):]
    result = text[:i] + new.rstrip() + "\n\n\n" + helper.rstrip() + "\n\n\n" + text[j:]
    compile(result, str(SOURCES[name]), "exec")
    return result


def build(output, sources=SOURCES):
    candidates = {}
    for name, path in sources.items():
        raw = path.read_bytes()
        bom = b"\xef\xbb\xbf" if raw.startswith(b"\xef\xbb\xbf") else b""
        text = raw.decode("utf-8-sig").replace("\r\n", "\n")
        new = convert(name, text)
        if b"\r\n" in raw:
            new = new.replace("\n", "\r\n")
        candidates[SOURCES[name].name] = bom + new.encode()
    output.mkdir(parents=True, exist_ok=False)
    for filename, raw in candidates.items():
        with (output / filename).open("xb") as handle:
            handle.write(raw)


if __name__ == "__main__":
    build(Path(sys.argv[1]))
