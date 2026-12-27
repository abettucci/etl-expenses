import json
from datetime import date
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_finance_balance import ApiBalanceTests as Base  # noqa: E402
from test_income_routes import FakeTable  # noqa: E402

FX = {'usd_converted_ars': 0, 'quotes_used': None, 'skipped_currencies': 0, 'source': {}}


class PeriodRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        Base.setUpClass()
        cls.api = Base.api
        cls.owner_check = staticmethod(Base.api._owner_bigquery)

    def setUp(self):
        self.table = FakeTable()
        self.queried = []
        client = Mock()
        client.get_table.return_value.schema = []
        client.query.return_value.result.return_value = []
        rows = [{'month_start': '2026-01-01', 'merchant': 'a', 'category': 'b', 'amount': 10}]
        for item in [patch.object(self.api, 'table', self.table), patch.object(self.api, 'ensure_profile', return_value={}),
                     patch.object(self.api, 'put_audit'), patch.object(self.api, 'connections_table', None),
                     patch.object(self.api, 'FORECAST_ENABLED', True), patch.object(self.api, 'FORECAST_OWNER_SUB', 'owner'),
                     patch.object(self.api, '_forecast_bigquery_client', return_value=(client, Mock())),
                     patch.object(self.api, '_owner_bigquery', return_value=(client, Mock())),
                     patch.object(self.api, '_fx_series', return_value={}),
                     patch.object(self.api.fx_rates, 'house_series', return_value={'blue': [(date(2026, 1, 30), 1500.0)]}), patch.object(self.api, 'FORECAST_GCP_PROJECT_ID', 'demo-project'),
                     patch.object(self.api.fx_rates, 'convert_rows', return_value={'rows': [], **FX, 'skipped': 0}),
                     patch.object(self.api, '_monthly_expense_rows', side_effect=lambda _c, _b, start, end: self.queried.append((start, end)) or (rows, FX))]:
            item.start()
            self.addCleanup(item.stop)

    def call(self, path, params=None, method='GET'):
        result = self.api.lambda_handler({'rawPath': path, 'queryStringParameters': params, 'body': '{}',
                                          'requestContext': {'http': {'method': method}, 'authorizer': {'jwt': {'claims': {'sub': 'owner'}}}}}, None)
        return result['statusCode'], json.loads(result['body'])

    def test_insights_and_comparisons_accept_a_period(self):
        params = {'from': '2026-01', 'to': '2026-02'}
        status, body = self.call('/v1/finance/insights', params)
        self.assertEqual((status, body['latest']['month']), (200, '2026-01'))
        status, body = self.call('/v1/finance/comparisons', params)
        self.assertEqual(status, 200, body)
        self.assertEqual((status, body['comparisons']['selected']), (200, ['2026-01', '2026-02']))
        self.assertEqual(self.queried[-1][1].isoformat(), '2026-02-28')

    def test_expense_detail_route_returns_rows_and_sources(self):
        row = {'expense_date': date(2026, 1, 5), 'merchant': 'a', 'category': 'b', 'divisa': 'ARS', 'amount': 10.0,
               'source': 'mp_data', 'method': 'available_money', 'product': None, 'detail': 'nota'}
        converted = {'rows': [{**row, 'amount_ars': 10.0}], **FX, 'skipped': 0}
        with patch.object(self.api, '_run_bigquery', return_value=[row]), patch.object(self.api.fx_rates, 'convert_rows', return_value=converted):
            status, body = self.call('/v1/finance/expenses/detail', {'from': '2026-01', 'to': '2026-01'})
        self.assertEqual(status, 200, body)
        self.assertEqual((body['total_ars'], body['sources'][0]['label'], body['rows'][0]['note']), (10.0, 'Mercado Pago · dinero en cuenta', 'nota'))

    def test_correction_routes_search_save_and_revert(self):
        row = {'source': 'mp_data', 'transaction_key': 'k', 'day': date(2026, 1, 5), 'merchant': 'a', 'raw_merchant': 'a', 'category': 'b',
               'product': None, 'note': None, 'amount': 10.0, 'currency': 'ARS', 'kind': 'gasto', 'corrected': False, 'total': 1}
        with patch.object(self.api, '_run_bigquery', return_value=[row]) as run:
            status, body = self.call('/v1/finance/corrections', {'q': 'a'})
            self.assertEqual((status, body['rows'][0]['key'], body['total']), (200, 'k', 1), body)
            payload = {'items': [{'source': 'mp_data', 'key': 'k'}], 'changes': {'category': 'Comida'}}
            for path in ('/v1/finance/corrections', '/v1/finance/corrections/revert'):
                result = self.api.lambda_handler({'rawPath': path, 'body': json.dumps(payload),
                    'requestContext': {'http': {'method': 'POST'}, 'authorizer': {'jwt': {'claims': {'sub': 'owner'}}}}}, None)
                self.assertEqual(result['statusCode'], 200, result['body'])
            self.assertIn(('category', 'STRING', 'Comida'), run.call_args_list[1].args[3])
        with patch.object(self.api, '_owner_bigquery', self.owner_check):
            other = self.api.lambda_handler({'rawPath': '/v1/finance/corrections', 'body': json.dumps(payload),
                'requestContext': {'http': {'method': 'POST'}, 'authorizer': {'jwt': {'claims': {'sub': 'otra'}}}}}, None)
        self.assertEqual(other['statusCode'], 403)

    def test_reimbursement_nets_one_expense_and_is_refused_when_it_cannot_be(self):
        def send(amount, found, user='owner'):
            payload = {'source': 'bank_payments', 'key': 'k', 'amount': amount}
            with patch.object(self.api, '_run_bigquery', side_effect=[found, []]) as run:
                result = self.api.lambda_handler({'rawPath': '/v1/finance/corrections/reimbursement', 'body': json.dumps(payload),
                    'requestContext': {'http': {'method': 'POST'}, 'authorizer': {'jwt': {'claims': {'sub': user}}}}}, None)
            return result['statusCode'], json.loads(result['body']), run
        status, body, run = send('462000', [{'gross': 693000.0, 'lines': 1, 'currency': 'ARS'}])
        self.assertEqual((status, body['net'], body['reimbursed']), (200, 231000.0, 462000.0), body)
        self.assertIn(('amount', 'FLOAT64', 462000.0), run.call_args_list[1].args[3])
        self.assertEqual(send('700000', [{'gross': 693000.0, 'lines': 1, 'currency': 'ARS'}])[0], 400)
        self.assertEqual(send('1', [{'gross': 10.0, 'lines': 3, 'currency': 'ARS'}])[0], 400)
        self.assertEqual(send('1', [{'gross': None, 'lines': 0, 'currency': None}])[0], 404)

    def test_names_created_by_hand_show_up_in_the_options_and_can_be_removed(self):
        def post(path, payload, user='owner'):
            result = self.api.lambda_handler({'rawPath': path, 'body': json.dumps(payload),
                'requestContext': {'http': {'method': 'POST'}, 'authorizer': {'jwt': {'claims': {'sub': user}}}}}, None)
            return result['statusCode'], json.loads(result['body'])
        client = Mock()
        client.query.return_value.result.return_value = []
        with patch.object(self.api, 'MERCHANT_MAPPING_ENABLED', True), patch.object(self.api, 'MERCHANT_MAPPING_OWNER_SUB', 'owner'), \
                patch.object(self.api, '_forecast_bigquery_client', return_value=(client, Mock())), \
                patch.object(self.api, '_merchant_fqn', return_value='t'):
            self.assertEqual(post('/v1/finance/catalog', {'kind': 'category', 'name': '  Mascotas '})[0], 201)
            status, options = self.call('/v1/finance/merchant-mapping/options')
            self.assertEqual((status, options['categories'], options['custom']['categories']), (200, ['Mascotas'], ['Mascotas']), options)
            self.assertEqual(post('/v1/finance/catalog', {'kind': 'otro', 'name': 'x'})[0], 400)
            self.assertEqual(post('/v1/finance/catalog', {'kind': 'category', 'name': 'x'}, 'otra')[0], 403)
            status, after = post('/v1/finance/catalog/delete', {'kind': 'category', 'name': 'mascotas'})
            self.assertEqual((status, after['custom']['categories']), (200, []))

    def test_invalid_periods_are_refused(self):
        for params in [{'from': '2026-02', 'to': '2026-01'}, {'from': 'x', 'to': '2026-01'}, {'from': '2026-01'},
                       {'from': '2099-01', 'to': '2099-01'}, {'from': '2020-01', 'to': '2026-01'}]:
            self.assertEqual(self.call('/v1/finance/insights', params)[0], 400, params)

    def test_uploaded_payslips_show_up_as_income_and_leave_with_the_payslip(self):
        self.table.put_item(Item={'pk': 'USER#owner', 'sk': 'PAYSLIP#2026-01', 'period': '2026-01',
                                  'period_label': 'Enero 2026', 'pay_date': None, 'net': 500, 'gross': 600, 'deductions': 100,
                                  'descuentos': [], 'haberes': []})
        self.assertEqual(self.api._payslip_rates({'2026-01'}), {'blue': {'2026-01': {'rate': 1500.0, 'date': '2026-01-30'}}})
        status, body = self.call('/v1/finance/income-entries')
        self.assertEqual(status, 200, body)
        self.assertEqual([(e['month'], e['amount'], e['source']) for e in body['entries']], [('2026-01', 500.0, 'payslip')])
        self.table.put_item(Item={'pk': 'USER#owner', 'sk': 'INCOME_ENTRY#2026-01#payslip-2026-01', 'date': '2026-01-28',
                                  'amount': '500.00', 'type': 'salary', 'source': 'payslip'})
        self.assertEqual(len(self.call('/v1/finance/income-entries')[1]['entries']), 1)
        self.call('/v1/finance/payslips/2026-01', method='DELETE')
        self.assertEqual(self.table.items, {})


if __name__ == '__main__':
    unittest.main()
