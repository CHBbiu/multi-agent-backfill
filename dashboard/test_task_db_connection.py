import os
import unittest
from unittest.mock import Mock, patch

import storage


class TaskConnection(unittest.TestCase):
    def setUp(self):
        self.env = {'TASK_DB_URL': 'mysql://db.example', 'TASK_MYSQL_BIND_ADDRESS': '192.0.2.4'}
        env = patch.dict(os.environ, {'DAS_TASK_DB_URL': ''})
        env.start()
        self.addCleanup(env.stop)
        settings = patch.object(storage, 'env_file', return_value=self.env)
        settings.start()
        self.addCleanup(settings.stop)

    @patch.object(storage.pymysql, 'connect')
    def test_bind_falls_back_only_before_query(self, connect):
        conn = Mock()
        connect.side_effect = [storage.pymysql.OperationalError(2003, 'unavailable'), conn]
        self.assertIs(storage.connect('local'), conn)
        first, second = connect.call_args_list
        self.assertEqual(first.kwargs, dict(second.kwargs, bind_address='192.0.2.4'))
        self.assertEqual(second.kwargs['host'], 'db.example')

    @patch.object(storage.pymysql, 'connect')
    def test_auth_failure_is_not_retried(self, connect):
        connect.side_effect = storage.pymysql.OperationalError(1045, 'denied')
        with self.assertRaises(storage.pymysql.OperationalError):
            storage.connect('local')
        connect.assert_called_once()

    @patch.object(storage.time, 'sleep')
    @patch.object(storage.pymysql, 'connect')
    def test_transient_default_network_failure_retries_connection_only(self, connect, sleep):
        conn = Mock()
        connect.side_effect = [
            storage.pymysql.OperationalError(2003, 'timeout'),
            storage.pymysql.OperationalError(2013, 'lost'),
            conn,
        ]
        self.env.pop('TASK_MYSQL_BIND_ADDRESS')
        self.assertIs(storage.connect('local'), conn)
        self.assertEqual(connect.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    @patch.object(storage.pymysql, 'connect')
    def test_override_and_unconfigured_use_system_default(self, connect):
        with patch.dict(os.environ, {'DAS_TASK_DB_URL': 'mysql://override.example'}):
            storage.connect('local')
        del self.env['TASK_MYSQL_BIND_ADDRESS']
        storage.connect('local')
        self.assertEqual([c.kwargs['host'] for c in connect.call_args_list], ['override.example', 'db.example'])
        self.assertTrue(all('bind_address' not in c.kwargs for c in connect.call_args_list))
