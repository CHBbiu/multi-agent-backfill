"""Only in-memory stand-ins. No Shopee, journal, database, or D project imports."""
import io
import json
import runpy
import sys
import unittest
from contextlib import redirect_stdout
from copy import deepcopy
from datetime import date
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

import shopee_ad_backfill as ad


DAY = date(2026, 12, 20)


class DayField:
    def __eq__(self, value):
        return ("day", value)


class AdBackfillTest(unittest.TestCase):
    def setUp(self):
        self.rows = []
        self.events = []
        self.row = dict(stat_date=DAY.isoformat(), start_date=DAY.isoformat(),
                        end_date=DAY.isoformat(), status="API", sequence_no="1",
                        ad_name="Shopee Open API 全店汇总", ads_type="ALL", placement="ALL",
                        product_id=None, creative=None, bidding_method=None,
                        expense="127", clicks="3", items_sold="1")
        self.model = NS(
            __tablename__="shopee_vn_ad_spend_record", stat_date=DayField(),
            DEDUPE_FIELDS=("stat_date", "ad_name", "ads_type", "product_id",
                           "start_date", "placement", "creative"),
            NULLABLE_DEDUPE_FIELDS=("ads_type", "product_id", "placement", "creative"),
            __table__=NS(columns=[NS(name=k) for k in (*self.row, "id", "is_deleted", "record_update_at")]),
        )
        self.client = NS(credentials=NS(shop_id=1281153270))
        self.data = dict(expense=127, impression=55, clicks=3, broad_gmv=19,
                         direct_gmv=17, broad_order=1, direct_order=1)
        self.api = NS(
            ShopeeVnAdSpendRecord=self.model, create_live_client=Mock(return_value=self.client),
            fetch_ad_aggregate_for_day=Mock(return_value=self.data),
            build_ad_api_rows=Mock(return_value=[self.row]),
        )
        self.report = dict(pending=0)
        self.tracking = NS(enabled=lambda: True, ACTIVE=NS(get=lambda: False), tracked=self.tracked)

    def tracked(self, key):
        self.assertEqual(key, "@shopee_api")

        def decorate(fn):
            def wrapped(route_key, day, *, client):
                self.assertEqual((route_key, day), ("shopee_vn_ad_spend", DAY))
                self.assertIs(client, self.client)
                self.events.append("start")
                try:
                    value = fn(route_key, day, client=client)
                    self.assertEqual(value.pop("_availability"), {"expected_counts": {"2026-12-20": 1}})
                    self.assertEqual(value["status"], "IMPORTED")
                except Exception:
                    self.events.append("failure")
                    raise
                self.events.append("success")
                value["availability_reporting"] = self.report
                return value
            return wrapped
        return decorate

    def import_rows(self, model, path, **kwargs):
        self.assertIs(model, self.model)
        self.assertIsNone(kwargs.get("replace_existing_where"))
        self.assertFalse(kwargs["truncate"] or kwargs["dry_run"])
        self.assertTrue(kwargs["update_existing"])
        self.assertEqual(kwargs["dedupe_fields"], model.DEDUPE_FIELDS)
        self.assertEqual(kwargs["nullable_dedupe_fields"], model.NULLABLE_DEDUPE_FIELDS)
        self.assertEqual(kwargs["change_ignored_fields"], ("record_update_at",))
        session = Mock()
        query = session.query.return_value.filter.return_value.limit.return_value
        scoped = [x for x in self.rows if x.stat_date == DAY.isoformat()]
        query.all.return_value = scoped[:2]
        self.events.append("scope")
        kwargs["verify_scope"](session)
        session.query.return_value.filter.assert_called_once_with(("day", DAY.isoformat()))
        payload = kwargs["payload_builder"](kwargs["rows"][0][1])
        if not scoped:
            self.rows.append(NS(id=7, **payload))
            action = "inserted_rows"
        elif any(getattr(scoped[0], k) != v for k, v in payload.items()
                 if k not in kwargs["change_ignored_fields"]):
            vars(scoped[0]).update(payload)
            action = "updated_rows"
        else:
            action = "unchanged_rows"
        return dict(error_count=0, deleted_rows=0, valid_rows=1, truncated_value_count=0, **{action: 1})

    def execute(self):
        return ad.collect(DAY, self.api, self.tracking, self.import_rows)["import_result"]

    def test_insertion_update_repeat_preserve_id_and_other_dates(self):
        other = NS(id=5, stat_date="2026-12-19", expense="50")
        self.rows.append(other)
        self.assertEqual(self.execute()["inserted_rows"], 1)
        self.api.fetch_ad_aggregate_for_day.assert_called_once_with(self.client, DAY)
        self.assertEqual(self.events, ["start", "scope", "success"])
        self.row["expense"] = "0"
        self.data["expense"] = 0
        self.assertEqual(self.execute()["updated_rows"], 1)
        snapshot = deepcopy(self.rows)
        self.assertEqual(self.execute()["unchanged_rows"], 1)
        self.assertEqual(snapshot, self.rows)
        self.assertEqual([(x.id, x.expense) for x in self.rows], [(5, "50"), (7, "0")])

    def test_reject_file_rows_and_soft_deletes(self):
        for key, value in (("product_id", "12"), ("creative", "旧广告"), ("status", "旧表"),
                           ("ad_name", "文件明细"), ("is_deleted", 1)):
            with self.subTest(key=key):
                original = NS(id=3, is_deleted=0, **self.row)
                setattr(original, key, value)
                self.rows = [deepcopy(original)]
                with self.assertRaises(ValueError):
                    self.execute()
                self.assertEqual(self.rows, [original])
                self.assertEqual(self.events[-2:], ["scope", "failure"])

    def test_reject_existing_duplicates_and_loss_of_a_metric(self):
        self.execute()
        self.rows.append(deepcopy(self.rows[0]))
        with self.assertRaises(ValueError):
            self.execute()
        self.rows.pop()
        self.row["items_sold"] = None
        with self.assertRaises(ValueError):
            self.execute()
        self.assertEqual(self.rows[0].items_sold, "1")

    def test_empty_or_incomplete_is_not_zero(self):
        for source in ({}, None, dict(self.data, date="2026-12-17"), dict(self.data, shop_id=11),
                       dict(self.data, expense=None), dict(self.data, expense="NaN"),
                       dict(self.data, clicks=-1), {"expense": 0}):
            with self.subTest(data=source):
                self.api.fetch_ad_aggregate_for_day.return_value = source
                with self.assertRaises(ValueError):
                    self.execute()
                self.assertEqual(self.events[-2:], ["start", "failure"])
        self.assertFalse(self.rows)

    def test_reject_invalid_shapes_and_key_changes(self):
        for rows in ([], [self.row, self.row], [dict(self.row, stat_date="2026-12-19")],
                     [dict(self.row, id=8)], [dict(self.row, expense="1" * 256)]):
            self.api.build_ad_api_rows.return_value = rows
            with self.assertRaises(ValueError):
                self.execute()
        self.api.build_ad_api_rows.return_value = [self.row]
        self.model.DEDUPE_FIELDS = ("ad_name",)
        with self.assertRaises(ValueError):
            self.execute()
        self.assertFalse(self.rows)

    def test_reject_wrong_account_and_missing_tracking(self):
        self.client.credentials.shop_id = 20
        with self.assertRaises(ValueError):
            self.execute()
        self.tracking.enabled = lambda: False
        with self.assertRaises(RuntimeError):
            self.execute()
        self.api.fetch_ad_aggregate_for_day.assert_not_called()

    def test_uncertain_commit_or_receipt_never_retries(self):
        writer = Mock(side_effect=TimeoutError())
        with self.assertRaises(TimeoutError):
            ad.collect(DAY, self.api, self.tracking, writer)
        writer.assert_called_once()
        self.assertEqual(self.events, ["start", "failure"])
        self.report = dict(pending=1, error="TimeoutError")
        with self.assertRaises(RuntimeError):
            self.execute()
        self.assertEqual(len(self.rows), 1)
        self.assertEqual(self.api.fetch_ad_aggregate_for_day.call_count, 2)

    def test_import_proof_requires_one_row(self):
        for invalid in (dict(error_count=1), dict(valid_rows=0), dict(deleted_rows=1),
                        dict(truncated_value_count=1), dict(unchanged_rows=1)):
            counts = dict(error_count=0, valid_rows=1, inserted_rows=1, deleted_rows=0,
                          truncated_value_count=0)
            counts.update(invalid)
            writer = Mock(return_value=counts)
            with self.assertRaises(RuntimeError):
                ad.collect(DAY, self.api, self.tracking, writer)
            writer.assert_called_once()
            self.assertEqual(self.events[-1], "failure")

    def test_cli_runpy_without_project_or_credentials(self):
        modules = {
            "service": NS(data_availability=self.tracking, shopee_open_api_sync_service=self.api),
            "model.sql.import_utils": NS(import_row_source=self.import_rows),
        }
        stream = io.StringIO()
        with patch.dict(sys.modules, modules), redirect_stdout(stream), patch.object(
                sys, "argv", ["-c", "--date", DAY.isoformat()]):
            runpy.run_path(ad.__file__, run_name="__main__")
        result = json.loads(stream.getvalue())["results"][0]
        self.assertEqual(result["target_table"], "shopee_vn_ad_spend_record")
        self.assertEqual(result["selected_date"], DAY.isoformat())
        self.assertEqual(result["import_result"]["inserted_rows"], 1)


if __name__ == "__main__":
    unittest.main()
