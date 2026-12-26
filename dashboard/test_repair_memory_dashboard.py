"""Read the local public report only. Never start the worker, AI Link or the database."""
import json
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from fastapi.testclient import TestClient

import dashboard
import repair_review


class RepairMemoryDashboard(TestCase):
    def setUp(self):
        tmp = self.enterContext(TemporaryDirectory())
        self.root = Path(tmp)
        self.path = self.root / 'runtime' / 'repair-memory' / 'report.json'
        self.path.parent.mkdir(parents=True)
        self.enterContext(patch.object(dashboard, 'connect', side_effect=AssertionError('No production connection')))
        with patch.object(dashboard, 'AgentChecks'):
            self.client = TestClient(dashboard.create_app(None), base_url='http://127.0.0.1:8765')
        self.addCleanup(self.client.close)
        self.enterContext(patch.object(dashboard, 'APP_DIR', self.root))

    def test_read_only_daily_report_without_private_details(self):
        metrics = dict(adopted=2, success=1, lookups=10, recurrences=0)
        changes = dict(metrics, added=1, optimized=0)
        case = dict(metrics, case_id='a' * 32, title='重试', cause='文件不完整', steps=['等待文件写完'],
                    source='rpa_I', table='sample', status='待验证', level='专项', cross=1,
                    last_verified=None, advice='跟进', raw_receipt='private', scheduled=2, failed=0,
                    published=True, applicability='完整导出', verification='原表核对通过')
        report = dict(day='2026-12-24', generated_at='2026-12-24 23:30:01',
                      summary=dict(changes, total=1, pending_publish=0, skipped=0),
                      cases=[case], daily=[dict(changes, day='2026-12-24')], notes=['缺少后续证据'],
                      private_detail='private')
        self.path.write_text(json.dumps(report, ensure_ascii=False), encoding='utf-8')
        response = self.client.get('/api/repair-memory')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers['cache-control'], 'no-store')
        self.assertNotIn('private', response.text)
        self.assertEqual(response.json()['cases'][0]['cause'], '文件不完整')
        self.assertEqual(response.json()['cases'][0]['scheduled'], 2)
        self.assertEqual(response.json()['cases'][0]['verification'], '原表核对通过')
        self.assertEqual(response.json()['daily'][0]['adopted'], 2)
        self.assertEqual(self.client.post('/api/repair-memory').status_code, 405)

    def test_missing_or_invalid_report_is_not_reported_as_zero(self):
        self.assertEqual(self.client.get('/api/repair-memory').status_code, 404)
        for payload in ('not-json-private', '{"private_key":1}', '[]'):
            with self.subTest(payload=payload):
                self.path.write_text(payload, encoding='utf-8')
                response = self.client.get('/api/repair-memory')
                self.assertEqual(response.status_code, 503)
                self.assertNotIn('private', response.text)

    def test_daily_review_and_generalized_cases_fit_public_contract(self):
        now = time.time()
        rows = [dict(source=source, table=table, ref=source, time=now, status='success',
                     cause='下载不完整', applicability='能核对完整性', steps=['核对文件大小'],
                     verification='核对通过') for source, table in [('rpa_C', 'pdd_sample'), ('rpa_D', 'amazon_sample')]]
        cases, report = repair_review.build(rows, {}, now)
        self.path.write_text(json.dumps(dict(report, cases=cases)), encoding='utf-8')
        response = self.client.get('/api/repair-memory')
        self.assertEqual(response.status_code, 200)
        self.assertEqual({c['level'] for c in response.json()['cases']}, {'专项', '通用'})
        self.assertEqual(response.json()['daily'][0]['day'], report['day'])
        for private in ('refs', 'file_hash', 'adopted_case_ids'):
            self.assertNotIn(private, response.json()['cases'][0])
