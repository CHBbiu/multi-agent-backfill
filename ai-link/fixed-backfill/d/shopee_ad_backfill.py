"""D 机 Shopee 越南广告单日回补。仅由原调度器持有业务资源后调用。"""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from decimal import Decimal, InvalidOperation


ROUTE = "shopee_vn_ad_spend"
TABLE = "shopee_vn_ad_spend_record"
SHOP = "1281153270"
KEY = ("stat_date", "ad_name", "ads_type", "product_id", "start_date", "placement", "creative")
NULLABLE = ("ads_type", "product_id", "placement", "creative")
INPUTS = ("expense", "impression", "clicks", "broad_gmv", "direct_gmv", "broad_order", "direct_order")


def _validate_source(aggregate, day):
    # 原转换器会把部分缺失指标折算为 0。回补时必须确认这些值来自 API。
    if not isinstance(aggregate, dict) or not aggregate:
        raise ValueError("广告 API 未返回可验证的汇总，保留原日数据")
    for name in ("date", "stat_date", "start_date", "end_date"):
        if name in aggregate and str(aggregate[name]) not in (
            day.isoformat(), day.strftime("%d-%m-%Y"), day.strftime("%Y%m%d")
        ):
            raise ValueError("广告报告日期不符")
    if str(aggregate.get("shop_id", SHOP)) != SHOP:
        raise ValueError("广告报告店铺不符")
    for key in INPUTS:
        try:
            value = Decimal(str(aggregate.get(key)))
        except InvalidOperation:
            raise ValueError(f"广告汇总缺少有效的 {key}") from None
        if not value.is_finite() or value < 0:
            raise ValueError(f"广告汇总的 {key} 无效")


def _merge(model, day, rows, importer):
    if (model.__tablename__ != TABLE or tuple(model.DEDUPE_FIELDS) != KEY
            or tuple(model.NULLABLE_DEDUPE_FIELDS) != NULLABLE):
        raise ValueError("广告表或唯一键发生变化")
    iso = day.isoformat()
    identity = dict(stat_date=iso, start_date=iso, end_date=iso, status="API",
                    ad_name="Shopee Open API 全店汇总", sequence_no="1", ads_type="ALL",
                    placement="ALL", product_id=None, creative=None, bidding_method=None)
    if len(rows) != 1 or any(k not in rows[0] or rows[0][k] != v for k, v in identity.items()):
        raise ValueError("只支持一家店一天一条广告 API 汇总")
    row = rows[0]
    fields = [c.name for c in model.__table__.columns
              if c.name not in ("id", "is_deleted", "record_update_at")]
    if set(row) != set(fields) or row.get("expense") in (None, "") or any(
        v is not None and (not isinstance(v, str) or len(v) > 255) for v in row.values()
    ):
        raise ValueError("广告字段或长度异常，拒绝截断写入")
    for name, value in row.items():
        if name not in identity and value is not None:
            try:
                numeric = Decimal(value)
            except InvalidOperation:
                raise ValueError("广告汇总含无效数值") from None
            if not numeric.is_finite():
                raise ValueError("广告汇总含无效数值")

    def verify_scope(session):
        # import_row_source 在原表锁内调用。旧文件明细和新汇总不能同时计费。
        old = session.query(model).filter(model.stat_date == iso).limit(2).all()
        if len(old) > 1:
            raise ValueError("当日广告已有多行，需要核对明细和重复记录")
        if old:
            current = old[0]
            if current.is_deleted != 0 or any(getattr(current, k) != v for k, v in identity.items()):
                raise ValueError("原行并非有效的同店同日 API 汇总，保留原记录")
            if any(getattr(current, k) not in (None, "") and row[k] is None for k in fields):
                raise ValueError("本次报告缺少原记录已有的指标，保留原记录")

    payload = dict(row, is_deleted=0, record_update_at=datetime.now())
    counts = importer(
        model, f"shopee-open-api://{TABLE}/{iso}",
        rows=[(1, payload)], matched_headers={k: k for k in payload}, payload_builder=dict,
        business_fields=fields, dedupe_fields=KEY, nullable_dedupe_fields=NULLABLE,
        duplicate_in_file_strategy="error", required_fields=("stat_date", "ad_name", "expense"),
        verify_scope=verify_scope, update_existing=True, change_ignored_fields=("record_update_at",),
        truncate=False, dry_run=False,
    )
    if (counts.get("error_count") != 0 or counts.get("valid_rows") != 1
            or counts.get("deleted_rows") != 0 or counts.get("truncated_value_count") != 0
            or sum(counts.get(k, 0) for k in ("inserted_rows", "updated_rows", "unchanged_rows")) != 1):
        raise RuntimeError("广告入库计数不符，须查原作业和目标表")
    return counts


def collect(day, api, tracking, importer):
    if not tracking.enabled() or tracking.ACTIVE.get():
        raise RuntimeError("当前无法独立记录广告采集回执")
    client = api.create_live_client()
    if str(client.credentials.shop_id) != SHOP:
        raise ValueError("当前登录店铺不在广告回补范围")

    @tracking.tracked("@shopee_api")
    def ingest(route_key, business_date, *, client):
        aggregate = api.fetch_ad_aggregate_for_day(client, business_date)
        _validate_source(aggregate, business_date)
        rows = api.build_ad_api_rows(business_date, aggregate)
        if (len(rows) != 1 or rows[0].get("expense") in (None, "")
                or Decimal(str(rows[0]["expense"])) != Decimal(str(aggregate["expense"]))):
            raise ValueError("广告汇总行数或消耗与来源不符")
        counts = _merge(api.ShopeeVnAdSpendRecord, business_date, rows, importer)
        iso = business_date.isoformat()
        return dict(route=route_key, selected_date=iso, target_table=TABLE,
                    status="IMPORTED", source="shopee_open_api", dry_run=False,
                    validation={"aggregate_row_count": 1}, import_result=counts,
                    _availability={"expected_counts": {iso: 1}})

    result = ingest(ROUTE, day, client=client)
    report = result.get("availability_reporting")
    if not isinstance(report, dict) or report.get("error") or report.get("pending"):
        raise RuntimeError("广告已处理，回执待核实，请只追踪原单")
    return result


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    day = date.fromisoformat(args.date)
    if day.isoformat() != args.date:
        parser.error("日期格式必须是 YYYY-MM-DD")
    from model.sql.import_utils import import_row_source
    from service import data_availability, shopee_open_api_sync_service

    result = collect(day, shopee_open_api_sync_service, data_availability, import_row_source)
    print(json.dumps(dict(business_date=day.isoformat(), results=[result]), ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
