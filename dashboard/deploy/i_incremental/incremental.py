"""Included in each collector by build.py. Uses the caller's transaction and lock."""


class _IncReview(RuntimeError):
    pass


def _inc_key(kind, row):
    def required(name):
        value = row[name]
        if value is None or str(value).strip() in ("", "-", "--"):
            raise _IncReview("incremental.missing_key:" + name)
        return value

    if kind == "orders":
        return required("brand"), required("order_id"), required("sku_spec_id")
    if kind == "jd":
        return (required("shop_code"), row["order_date"], required("record_type"),
                required("order_no"), row["business_document_no"], row["product_no"],
                row["settlement_item"], row["fee_name"], row["fee_category"])
    if kind != "jg":
        raise ValueError(kind)
    base = required("account_id"), row["occurred_at"].date()
    if str(row["transaction_id"] or "").strip() not in ("", "-", "--"):
        return base + ("transaction", row["transaction_id"])
    return base + ("fallback", row["occurred_at"], required("operation_type"),
                   row["fund_type"], row["delivery_date"], row["business_type"],
                   row["settlement_customer_name"])


def _inc_project(row, columns):
    return tuple(row[c] for c in columns)


def _inc_plan(kind, old, incoming):
    from collections import defaultdict, deque
    import hashlib

    metadata = {"source_row_no", "source_sheet", "source_file", "source_file_sha256",
                "collected_at", "sync_batch_id", "raw_row_json", "raw_export_json",
                "row_hash", "duplicate_seq"}
    if kind == "jg":
        metadata.update(("login_account", "account_note", "account_code", "brand"))
    if old and not incoming:
        raise _IncReview("incremental.empty_with_existing_rows:" + str(len(old)))
    columns = tuple(incoming[0]) if incoming else ()
    if any(row.keys() != incoming[0].keys() for row in incoming):
        raise _IncReview("incremental.column_mismatch")
    business = tuple(c for c in columns if c not in metadata)
    groups = defaultdict(lambda: ([], []))
    for side, rows in enumerate((old, incoming)):
        for row in rows:
            groups[_inc_key(kind, row)][side].append(row)
    inserts, updates, retained, unchanged = [], [], [], []
    for key, (prior, new) in groups.items():
        multiple = max(len(prior), len(new)) > 1
        if multiple and (kind == "orders" or (kind == "jg" and key[2] == "transaction")):
            raise _IncReview("incremental.nonunique_identifier")
        # Multiple fees can legitimately be identical. Match each occurrence once.
        index = defaultdict(deque)
        for row in prior:
            index[_inc_project(row, business)].append(row)
        unmatched = []
        for row in new:
            matches = index[_inc_project(row, business)]
            if matches:
                unchanged.append(matches.popleft())
            else:
                unmatched.append(row)
        remaining = [row for bucket in index.values() for row in bucket]
        if remaining and unmatched:
            if multiple:
                raise _IncReview("incremental.ambiguous_change")
            before, after = remaining[0], unmatched[0].copy()
            if kind == "jd":
                # A spreadsheet position is a unique storage slot, never a business ID.
                after["source_row_no"] = before["source_row_no"]
            changes = {c: v for c, v in after.items() if before[c] != v}
            updates.append((before, changes))
        else:
            inserts.extend(unmatched)
            retained.extend(remaining)
    if kind == "jd":
        slots = {(r["record_type"], r["source_row_no"]) for r in old}
        for row in inserts:
            slot = row["record_type"], row["source_row_no"]
            if slot in slots:
                raise _IncReview("incremental.occupied_export_position")
            slots.add(slot)
    report = dict(inserted=len(inserts), updated=len(updates), unchanged=len(unchanged),
                  retained_for_review=len(retained),
                  review_keys=[hashlib.sha256(repr(_inc_key(kind, r)).encode()).hexdigest()[:20]
                               for r in retained])
    return columns, inserts, updates, unchanged + retained, report


def _inc_read(cur, table, where, params, lock=False):
    cur.execute(f"SELECT * FROM `{table}` WHERE {where}" + (" FOR UPDATE" if lock else ""), params)
    return list(cur.fetchall())


def _inc_write(cur, kind, table, where, params, incoming, *, dry_run=False):
    from collections import Counter
    import json

    old = _inc_read(cur, table, where, params, lock=not dry_run)
    columns, inserts, updates, kept, report = _inc_plan(kind, old, incoming)
    if dry_run:
        return report, len(old), len(old)
    locator = ("brand", "order_id", "sku_spec_id") if kind == "orders" else ("id",)
    predicate = " AND ".join(f"`{c}`=%s" for c in locator)
    for previous, changes in updates:
        sets = ",".join(f"`{c}`=%s" for c in changes)
        cur.execute(f"UPDATE `{table}` SET {sets} WHERE {where} AND {predicate}",
                    tuple(changes.values()) + params + _inc_project(previous, locator))
        if cur.rowcount != 1:
            raise _IncReview("incremental.update_count")
    if inserts:
        fields = ",".join(f"`{c}`" for c in columns)
        values = ",".join(["%s"] * len(columns))
        for i in range(0, len(inserts), 100):
            cur.executemany(f"INSERT INTO `{table}` ({fields}) VALUES ({values})",
                            [_inc_project(r, columns) for r in inserts[i:i + 100]])

    def fingerprint(row):
        values = []
        for c in columns:
            v = row[c]
            if c in ("raw_export_json", "raw_row_json") and v is not None:
                v = json.dumps(json.loads(v), sort_keys=True)
            if c == "collected_at" and v is not None:
                # MySQL DATETIME(3) can round fractional milliseconds.
                v = v.replace(microsecond=(v.microsecond // 1000) * 1000)
            values.append(v)
        return tuple(values)

    expected = kept + [dict(before, **changes) for before, changes in updates] + inserts
    actual = _inc_read(cur, table, where, params, lock=True)
    if Counter(map(fingerprint, expected)) != Counter(map(fingerprint, actual)):
        raise _IncReview("incremental.readback_mismatch")
    return report, len(old), len(actual)


def _inc_verify(cur, kind, table, where, params, incoming):
    found = _inc_read(cur, table, where, params)
    _, inserts, updates, _, report = _inc_plan(kind, found, incoming)
    if inserts or updates:
        raise _IncReview("incremental.business_readback_mismatch")
    return found, report
