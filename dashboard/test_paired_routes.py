"""Eligibility tests with synthetic ledgers only. No production calls."""
import unittest

import c_owner
import paired_routes as routes


def request(source='rpa_I', job='jd-merchant-settlement', phase='execute'):
    table = routes.ROUTES[source][job][0]
    scope = dict(table=table, job_code=job, ledger_id=41, account_id=-263089846178628494,
                 account_name='京东对账 wis', business_day='2026-12-20')
    if source == 'rpa_C':
        if job == 'weixin-spend':
            scope.update(job_code='weixin-spend.店铺', account_name='店铺', account_id=2)
        else:
            scope.update(job_code=job+'.'+'a'*20, account_name='店铺 [pdd_demo]', account_id=None)
    if source == 'rpa_K':
        scope.update(business_day='2026-11')
    req = dict(source=source, phase=phase, phase_contract=3, scope=scope,
               period_type='month' if source == 'rpa_K' else 'day', automatic_report_day='2026-12-21')
    req['i_owner' if source in ('rpa_I', 'rpa_C') else 'h_owner'] = dict(ordinary=3, repairs=2)
    return req


def ledger(req, table, ledger_id):
    scope = req['scope']
    return dict(source_type=req['source'], state='UNKNOWN', table_name=table, id=ledger_id,
                job_code=scope['job_code'], account_id=scope['account_id'], account_name=scope['account_name'],
                period=scope['business_day'], period_type=req['period_type'], reported_at='2026-12-21 07:00:00')


class PairedRoutes(unittest.TestCase):
    def test_all_registered_members_can_lead_in_both_phases(self):
        for source, jobs in routes.ROUTES.items():
            for job, family in jobs.items():
                for phase in ('execute', 'repair'):
                    req = request(source, job, phase)
                    for anchor in family:
                        req['scope']['table'] = anchor
                        with self.subTest(source=source, job=job, phase=phase, anchor=anchor):
                            self.assertEqual(routes.tables(req), family)
                            batch = dict(req, paired_batch={'members': {}})
                            for i, table in enumerate(family):
                                row = ledger(req, table, 41 if table == anchor else 42+i)
                                self.assertTrue(routes.matches(row, req))
                                self.assertTrue(routes.matches(row, batch))

    def test_exact_scope_and_beijing_time(self):
        req = request()
        row = ledger(req, routes.tables(req)[1], 42)
        self.assertTrue(routes.matches(dict(row, reported_at='2026-12-20T16:00:00+00:00'), req))
        for key, value in (('id', 41), ('account_id', -263089846178628480), ('account_name', '另一店'),
                           ('source_type', 'rpa_C'), ('period_type', 'week'), ('period', '2026-12-19'),
                           ('job_code', 'other'), ('reported_at', '2026-12-20T15:59:59+00:00'),
                           ('reported_at', 'bad time'), ('state', 'EMPTY'), ('state', 'READY'),
                           ('table_name', 'other.' + row['table_name']), ('table_name', req['scope']['table']),
                           ('reason', 'business_day_open'), ('reason', 'run_id=f;task_running'),
                           ('reason', '平台明确账号或密码不匹配')):
            with self.subTest(key=key, value=value):
                self.assertFalse(routes.matches(dict(row, **{key:value}), req))

    def test_unknown_routes_and_cross_source_are_not_opt_in(self):
        req = request()
        for source in ('rpa_A','rpa_B','rpa_C','rpa_D','rpa_E','rpa_F','rpa_G','rpa_H','rpa_J','rpa_K','api'):
            self.assertFalse(routes.tables(dict(req, source=source, h_owner=req['i_owner'])))
        for source, job, table in (
            ('rpa_H', 'kuaishou-agent-account-analysis', 'kuaishou_agent_account_full_site_daily'),
            ('rpa_K', 'jd-logistics', 'jd_logistics_arrival_order_detail'),
            ('rpa_I', 'xhs-merchant-monthly-bill', 'xhs_merchant_monthly_bill_detail')):
            scope = dict(req['scope'], job_code=job, table=table)
            self.assertFalse(routes.tables(dict(req, source=source, h_owner=req['i_owner'], scope=scope)))

    def test_no_pilot_pending_export_or_old_contract(self):
        req = request()
        for changes in (dict(phase='audit'), dict(phase='check'), dict(phase_contract=2),
                        dict(pilot=True), dict(delivery={'ref':'old'}), dict(range_batch={'start':'2026-12-20'}),
                        dict(i_owner={'read_only':True}), dict(i_owner={'ordinary':0}),
                        dict(previous={'credential_pause':True}),
                        dict(previous={'result':{'scheduled_export_pending':True}}),
                        dict(previous={'result':{'previous_export_pending':True}})):
            with self.subTest(changes=changes):
                self.assertFalse(routes.tables(dict(req, **changes)))

    def test_account_holds_and_attribution(self):
        for task, account in (('xhs-juguang-account-flow','hexi_181'), ('xhs-pgy-order','pg003')):
            req = request(job=task)
            row = ledger(req, routes.tables(req)[1], 42)
            self.assertFalse(routes.matches(dict(row, source_account_code=account), req))
            req['scope'].update(account_name=f'账号 {account}')
            self.assertFalse(routes.tables(req))
        req = request(job='xhs-pgy-order')
        req['scope'].update(account_name='赫系 pg001')
        self.assertTrue(routes.tables(req))
        req = request(job='kuaishou-after-sale')
        self.assertFalse(routes.tables(dict(req, reason='attribution_incomplete=2/3')))
        req['scope']['table'] = 'kuaishou_after_sale_rpa_batch'
        row = ledger(req, 'kuaishou_after_sale_rpa_detail', 42)
        self.assertFalse(routes.matches(dict(row, reason='达播订单未归属'), req))

    def test_c_job_suffix_and_alias_are_both_part_of_identity(self):
        req = request('rpa_C', 'pdd_daily')
        row = ledger(req, routes.tables(req)[1], 42)
        self.assertFalse(routes.matches(dict(row, job_code='pdd_daily.'+'b'*20), req))
        self.assertFalse(routes.matches(dict(row, account_name='店铺 [pdd_other]'), req))
        for account_name in ('店铺', '店铺 [task]', '店铺 [all]', '店铺 [unknown]'):
            self.assertFalse(routes.tables(dict(req, scope=dict(req['scope'], account_name=account_name))))
        self.assertFalse(routes.tables(dict(req, scope=dict(req['scope'], job_code='pdd_daily.test'))))
        req = request('rpa_C', 'weixin-spend')
        req['scope'].update(account_name='另一店')
        self.assertFalse(routes.tables(req))

    def test_c_single_report_hint_is_restored_after_split(self):
        req = request('rpa_C', 'pdd_promotion')
        self.assertIn('--report', c_owner.instruction(req))
        self.assertNotIn('--report', c_owner.instruction(dict(req, paired_batch={'members':{}})))
        self.assertIn('--report', c_owner.instruction(dict(req, previous={'pair_split':True})))

    def test_rebate_only_allows_closed_month(self):
        req = request('rpa_K', 'jd-self-operated-rebate')
        self.assertTrue(routes.tables(req))
        for period in ('2026-12', '2027-01', '2026-11-01', '2026-00'):
            self.assertFalse(routes.tables(dict(req, scope=dict(req['scope'], business_day=period))))
        self.assertFalse(routes.tables(dict(req, period_type='day')))
