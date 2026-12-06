import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_finance_balance import ApiBalanceTests as Base  # noqa: E402


class FakeTable:
    def __init__(self):
        self.items = {}

    def put_item(self, Item):
        self.items[(Item['pk'], Item['sk'])] = dict(Item)

    def delete_item(self, Key):
        self.items.pop((Key['pk'], Key['sk']), None)

    def query(self, **kwargs):
        key = kwargs['KeyConditionExpression'].get_expression()['values']
        pk = key[0].get_expression()['values'][1]
        prefix = key[1].get_expression()['values'][1]
        return {'Items': [dict(v) for (p, s), v in self.items.items() if p == pk and s.startswith(prefix)]}


class IncomeRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        Base.setUpClass()
        cls.api = Base.api

    def setUp(self):
        self.table = FakeTable()
        for item in [patch.object(self.api, 'table', self.table), patch.object(self.api, 'ensure_profile', return_value={}),
                     patch.object(self.api, 'connections_table', None), patch.object(self.api, 'put_audit'),
                     patch.object(self.api, 'FORECAST_ENABLED', True), patch.object(self.api, 'FORECAST_OWNER_SUB', 'owner')]:
            item.start()
            self.addCleanup(item.stop)

    def call(self, method, path, body=None, user='owner'):
        result = self.api.lambda_handler({'rawPath': path, 'requestContext': {'http': {'method': method}, 'authorizer': {'jwt': {'claims': {'sub': user}}}},
                                          'body': json.dumps(body or {})}, None)
        return result['statusCode'], json.loads(result['body'])

    def test_add_list_and_delete(self):
        body = {'date': '2026-01-15', 'amount': '1000.00', 'type': 'payment', 'description': 'Cobro'}
        status, listed = self.call('POST', '/v1/finance/income-entries', body)
        self.assertEqual(status, 201, listed)
        entry = listed['entries'][0]
        self.assertEqual((entry['amount'], entry['month'], entry['source']), (1000.0, '2026-01', 'manual'))
        status, listed = self.call('DELETE', f"/v1/finance/income-entries/{entry['month']}/{entry['id']}")
        self.assertEqual((status, listed['entries']), (200, []))

    def test_the_old_monthly_total_can_be_removed(self):
        self.table.put_item(Item={'pk': 'USER#owner', 'sk': 'FINANCE_INCOME#2026-01', 'amount': '5.00'})
        status, listed = self.call('DELETE', '/v1/finance/income-entries/2026-01/total')
        self.assertEqual((status, listed['monthly_totals']), (200, []))

    def test_another_account_cannot_read_or_write(self):
        self.assertEqual(self.call('GET', '/v1/finance/income-entries', user='other')[0], 403)
        self.assertEqual(self.call('POST', '/v1/finance/income-entries', {}, user='other')[0], 403)
        self.assertEqual(self.table.items, {})

    def test_invalid_entry_is_refused(self):
        status, body = self.call('POST', '/v1/finance/income-entries', {'date': '2026-01-15', 'amount': '0', 'type': 'payment'})
        self.assertEqual(status, 400, body)
        self.assertEqual(self.table.items, {})


if __name__ == '__main__':
    unittest.main()
