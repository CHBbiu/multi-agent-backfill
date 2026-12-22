import unittest
from scoped_pdd import arguments, require_login

class SingleDailyReport(unittest.TestCase):
    def test_credentials_required_for_the_exact_shop(self):
        account=dict(shop_name='WIS',username='dummy',password='dummy')
        require_login('WIS',account)
        for bad in [None,{},dict(account,username=' '),dict(account,password=''),dict(account,shop_name='KONO')]:
            with self.assertRaises(ValueError):
                require_login('WIS',bad)
    def test_shop_job_and_date_must_match(self):
        scope=dict(table='pdd_product_promotion_daily_data',business_day='2026-12-17',
                   account_name='拼多多KONO洗护旗舰店 [510021521]',job_code='pdd_promotion.fb934c65e4a1ca570d99')
        catalog=[dict(shop_name='拼多多KONO洗护旗舰店',mall_id='510021521')]
        self.assertEqual(arguments(scope,catalog),['--shop-name','拼多多KONO洗护旗舰店',
            '--stat-date','2026-12-17','--report','promotion','--login-timeout','60'])
        for bad in [dict(table='pdd_orders'),dict(job_code='pdd_promotion.999'),
                    dict(account_name='另一店 [510021521]'),dict(business_day='bad')]:
            with self.assertRaises(ValueError):
                arguments(dict(scope,**bad),catalog)
        with self.assertRaises(ValueError):
            arguments(scope,catalog+catalog)
