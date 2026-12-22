import importlib.util
from datetime import datetime
from pathlib import Path
import sys
from types import ModuleType
import unittest
from unittest.mock import MagicMock, patch


def load_helper():
    path = Path(__file__).with_name('deploy') / 'h_taobao_repair.py'
    spec = importlib.util.spec_from_file_location('h_taobao_repair', path)
    module = importlib.util.module_from_spec(spec)
    imports = {name: ModuleType(name) for name in ('attribution_repair', 'availability', 'config', 'importer')}
    with patch.dict(sys.modules, imports), patch.object(sys, 'path', list(sys.path)):
        spec.loader.exec_module(module)
    return module


class TaobaoPartialReport(unittest.TestCase):
    def setUp(self):
        self.module = load_helper()
        self.connection = MagicMock()
        self.connection.__enter__.return_value = self.connection
        self.cursor = self.connection.cursor.return_value.__enter__.return_value
        self.baseline = datetime(2026, 12, 9, 7, 7)
        self.cursor.fetchone.side_effect = [
            (25, '赫系', '2026-12-08', 130, 'ATTRIBUTION_INCOMPLETE:4/130', self.baseline), (1,),
        ]
        self.coverage = dict(archived=130, present=130, current=130, later=0,
                             unclassified=1, later_pending={})
        self.writer = MagicMock(return_value=1)
        self.module.publisher.report_receipt = self.writer
        self.module.repair.recompute = MagicMock(return_value=dict(pending=1, changed=3))
        self.reported_at = datetime(2026, 12, 9, 15, 13)

    def run_work(self, after, execute, shared_cases=()):
        with (patch.object(self.module, 'connect', return_value=self.connection),
              patch.object(self.module, 'reserved', return_value=True),
              patch.object(self.module, 'archive', return_value=({'key'}, {'receipt': True})),
              patch.object(self.module, 'coverage', side_effect=[self.coverage, after]),
              patch.object(self.module, 'tracked_later_pending', return_value=True),
              patch.object(self.module, 'original_rows', return_value=(130, 1)),
              patch.object(self.module, 'ledger_report', return_value=(
                  25, '赫系', '2026-12-08', 'UNKNOWN', 130, self.reported_at, 'ATTRIBUTION_INCOMPLETE:1/130',
              ))):
            return self.module.work(374864, 'a' * 32, execute, shared_cases)

    def test_read_only_preview_compares_same_and_different_case_symptoms(self):
        self.module.publisher.FINANCIAL_DB = 'd_root_project_mid_db_financialanalysis'
        cases = [dict(case_id='a' * 32, notes='## 现象\nATTRIBUTION_INCOMPLETE:#\n'),
                 dict(case_id='b' * 32, notes='## 现象\nCOLLECT_FAILED\n')]
        result = self.run_work(self.coverage, False, cases)
        self.assertEqual(result['shared_case_comparison'],
                         {'matching_symptom': ['a' * 32], 'other_cases': ['b' * 32]})
        self.assertFalse(self.module.repair.recompute.call_args.kwargs['apply'])
        self.writer.assert_not_called()

    def test_republishes_stale_failure_count_and_retains_real_failure(self):
        result = self.run_work(self.coverage, True)

        self.writer.assert_called_once()
        self.assertEqual(result['reported_pending'], 1)
        self.assertEqual(result['status'], 'failed')

    def test_never_republishes_when_archive_loses_a_key(self):
        result = self.run_work(dict(self.coverage, present=129), True)

        self.writer.assert_not_called()
        self.assertNotIn('reported_pending', result)

    def test_already_accurate_alert_is_left_in_place(self):
        self.cursor.fetchone.side_effect = [
            (25, '赫系', '2026-12-08', 130, 'ATTRIBUTION_INCOMPLETE:1/130', self.baseline),
        ]

        result = self.run_work(self.coverage, False)

        self.assertEqual(result['status'], 'blocked')
        self.writer.assert_not_called()

    def test_fresh_database_state_confirms_report_without_publisher_count(self):
        self.writer.return_value = 0

        result = self.run_work(self.coverage, True)

        self.assertEqual(result['reported_pending'], 1)

    def test_stale_database_state_does_not_confirm_report(self):
        self.reported_at = self.baseline

        result = self.run_work(self.coverage, True)

        self.assertNotIn('reported_pending', result)
