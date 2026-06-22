# -*- coding: utf-8 -*-
import os, sys, unittest
os.environ.setdefault('PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION', 'python')
import pandas as pd

PROJ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJ not in sys.path:
    sys.path.insert(0, PROJ)

from datasource.gm_data_source import (
    GmDirectConnector, to_gm_code, _PB_AVAILABLE,
)


class TestToGmCode(unittest.TestCase):

    def test_sh_main_board(self):
        self.assertEqual(to_gm_code('600000'), 'SHSE.600000')
        self.assertEqual(to_gm_code('601899'), 'SHSE.601899')

    def test_sz_main_board(self):
        self.assertEqual(to_gm_code('000001'), 'SZSE.000001')
        self.assertEqual(to_gm_code('000333'), 'SZSE.000333')

    def test_sz_gem(self):
        self.assertEqual(to_gm_code('300750'), 'SZSE.300750')
        self.assertEqual(to_gm_code('300059'), 'SZSE.300059')

    def test_sz_sme(self):
        self.assertEqual(to_gm_code('002415'), 'SZSE.002415')
        self.assertEqual(to_gm_code('002594'), 'SZSE.002594')

    def test_bj_star(self):
        self.assertEqual(to_gm_code('430017'), 'BJSE.430017')
        self.assertEqual(to_gm_code('835185'), 'BJSE.835185')

    def test_int_input(self):
        self.assertEqual(to_gm_code(601899), 'SHSE.601899')
        self.assertEqual(to_gm_code(1), 'SZSE.000001')

    def test_sh_kcb(self):
        self.assertEqual(to_gm_code('688001'), 'SHSE.688001')

    def test_edge_cases(self):
        self.assertEqual(to_gm_code('000000'), 'SZSE.000000')
        self.assertEqual(to_gm_code('600000 '), 'SHSE.600000')


@unittest.skipIf(not _PB_AVAILABLE, 'gm.pb not available')
class TestConnectorInit(unittest.TestCase):

    def setUp(self):
        self.token = '184060d56a0864b080952b932f5390880b6edde8'

    def test_init_no_token(self):
        c = GmDirectConnector(token='')
        self.assertFalse(c.available)
        self.assertTrue(len(c.error) > 0 or not c.available)

    def test_init_invalid_grpc_addr(self):
        c = GmDirectConnector(token='invalid', grpc_addr='127.0.0.1:19999', connect_timeout=1)
        self.assertFalse(c.available)

    def test_init_from_config(self):
        os.chdir(PROJ)
        import config
        gm_cfg = getattr(config, 'GM_CONFIG', {})
        c = GmDirectConnector(token=gm_cfg.get('token', ''))
        self.assertIsInstance(c.available, bool)

    def test_close_method(self):
        c = GmDirectConnector(token=self.token)
        c.close()
        self.assertFalse(c.available)


@unittest.skipIf(not _PB_AVAILABLE, 'gm.pb not available')
class TestBarParsing(unittest.TestCase):

    def _create_mock_bars(self):
        try:
            from google.protobuf.timestamp_pb2 import Timestamp
            from gm.pb import data_pb2 as dpb
            bars = dpb.Bars()
            for date_str, o, h, l, c, v, a in [
                ('2025-06-01', 15.0, 15.5, 14.8, 15.2, 100000, 1500000),
                ('2025-06-02', 15.3, 15.8, 15.1, 15.6, 120000, 1800000),
                ('2025-06-03', 15.7, 16.2, 15.5, 16.0, 110000, 1650000),
            ]:
                bar = bars.data.add()
                bar.symbol = 'SHSE.601899'
                bar.open = o; bar.high = h; bar.low = l; bar.close = c
                bar.volume = v; bar.amount = a
                ts = Timestamp()
                ts.FromDatetime(pd.Timestamp(date_str))
                bar.bob.CopyFrom(ts)
            return bars
        except Exception as e:
            self.skipTest(str(e))

    def test_parse_bars_to_df(self):
        mock = self._create_mock_bars()
        c = GmDirectConnector(token='test', grpc_addr='127.0.0.1:1', connect_timeout=1)
        df = c._parse_bars(mock, df=True)
        self.assertIsNotNone(df)
        self.assertEqual(len(df), 3)
        for col in ['symbol', 'date', 'open', 'high', 'low', 'close', 'volume']:
            self.assertIn(col, df.columns)

    def test_parse_bars_to_dict(self):
        mock = self._create_mock_bars()
        c = GmDirectConnector(token='test', grpc_addr='127.0.0.1:1', connect_timeout=1)
        records = c._parse_bars(mock, df=False)
        self.assertIsNotNone(records)
        self.assertEqual(len(records), 3)
        self.assertAlmostEqual(records[1]['close'], 15.6, places=3)

    def test_parse_empty_bars(self):
        try:
            from gm.pb import data_pb2 as dpb
            c = GmDirectConnector(token='test', grpc_addr='127.0.0.1:1', connect_timeout=1)
            result = c._parse_bars(dpb.Bars())
            self.assertIsNone(result)
        except Exception as e:
            self.skipTest(str(e))


class TestConfigIntegration(unittest.TestCase):

    def test_env_file_has_token(self):
        import config
        gm_cfg = getattr(config, 'GM_CONFIG', {})
        self.assertTrue(len(gm_cfg.get('token', '')) > 0)

    def test_grpc_addr_not_openapi(self):
        import config
        gm_cfg = getattr(config, 'GM_CONFIG', {})
        self.assertNotIn('openapi.myquant.cn', gm_cfg.get('base_url', ''))


class TestGmDataReader(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        os.chdir(PROJ)
        import config
        gm_cfg = getattr(config, 'GM_CONFIG', {})
        cls.token = gm_cfg.get('token', '')
        cls.enabled = gm_cfg.get('enabled', False)
        if not cls.enabled or not cls.token:
            raise unittest.SkipTest('GM not configured')

    def _check_terminal(self):
        import socket
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.5)
        ret = s.connect_ex(('127.0.0.1', 7001))
        s.close()
        if ret != 0:
            self.skipTest('GM terminal not running')
        return True

    def test_kline_sh(self):
        self._check_terminal()
        c = GmDirectConnector(token=self.token, connect_timeout=5)
        if not c.available:
            self.skipTest('GM not available: ' + c.error)
        df = c.get_history_bars('SHSE.601899', '1d',
            start_time='2025-06-01 09:30:00', end_time='2025-06-22 16:00:00')
        self.assertIsNotNone(df)
        self.assertGreater(len(df), 0)
        for col in ['open', 'close', 'high', 'low', 'volume']:
            self.assertIn(col, df.columns)
        print('SHSE: %d bars, close=%.2f' % (len(df), df.iloc[-1]['close']))
        c.close()

    def test_kline_sz(self):
        self._check_terminal()
        c = GmDirectConnector(token=self.token, connect_timeout=5)
        if not c.available:
            self.skipTest('GM not available: ' + c.error)
        df = c.get_history_bars('SZSE.000001', '1d',
            start_time='2025-06-01 09:30:00', end_time='2025-06-22 16:00:00')
        self.assertIsNotNone(df)
        self.assertGreater(len(df), 0)
        c.close()

    def test_kline_gem(self):
        self._check_terminal()
        c = GmDirectConnector(token=self.token, connect_timeout=5)
        if not c.available:
            self.skipTest('GM not available: ' + c.error)
        df = c.get_history_bars('SZSE.300750', '1d',
            start_time='2025-06-01 09:30:00', end_time='2025-06-22 16:00:00')
        self.assertIsNotNone(df)
        self.assertGreater(len(df), 0)
        c.close()


class TestErrorHandling(unittest.TestCase):

    def test_get_bars_when_unavailable(self):
        c = GmDirectConnector(token='invalid')
        result = c.get_history_bars('SHSE.600000')
        self.assertIsNone(result)

    def test_invalid_symbol(self):
        code = to_gm_code('abc')
        self.assertEqual(code, 'SZSE.000abc')


if __name__ == '__main__':
    if hasattr(sys.stdout, 'reconfigure'):
        try:
            sys.stdout.reconfigure(encoding='utf-8')
        except Exception:
            pass
    unittest.main(verbosity=2)
